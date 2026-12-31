# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A live helper for races between processes on the Postgres store. It is not
a test module.

:func:`race_store` provisions a fresh store and binds it only as the
coordinator's own login role. Each contender is an OS process that opens its
own registry on it, spawned by ``ccs.testing.process_harness``.

A barrier starts contenders together but proves no overlap, and on the
shipped store a race that never overlapped ends just like one that did. So
:func:`race_behind` forces the overlap: an owner transaction holds what every
contender needs, each contender is seen waiting for it from the server's side,
and only then does the transaction commit. A contender that returns while the
lock is held refutes the test, and one never seen waiting cannot tell; both
fail. :func:`held_in_turn` does the same for calls that must arrive one after
the other.

:func:`weaken` removes one leg of the shipped commit decision from a store, and
:func:`weaken_held_commit` one check of the commit under a write grant. The
shipped binding runs on it unchanged, so a test can show that the leg, and not
something else, refuses a write. :func:`weaken_sweep` takes the anchor's lock
from the store's sweep.
"""

from __future__ import annotations

import os
import re
import time
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import astuple, dataclass
from functools import partial
from typing import Any, NamedTuple
from uuid import UUID, uuid4

import pytest

from ccs.coordinator.postgres._arbitration import _TransitionFlags
from ccs.coordinator.postgres._vocab import (
    _EPOCH_LOCK_KEY_SQL,
    _STORE_CLOCK_SQL,
    GRANT_TRANSITION_FUNCTION,
    _epoch_check,
)
from ccs.coordinator.postgres.provisioning import DECIDE_FUNCTION, render_provisioning_sql
from ccs.coordinator.postgres.registry import PostgresArtifactRegistry, PostgresRegistryConfig
from ccs.coordinator.registry_protocol import HeldCommitRequest
from ccs.core.states import MESIState
from ccs.core.types import Artifact, CommitAllEntry, EpochClaim, MultiCommitConflict, MultiCommitResult
from ccs.testing.process_harness import ContenderSpec, ProcessRaceHarness, run_in_subprocess
from tests.coordinator._pg_app_role import AppRoleStore, app_role_store, owner_dsn

TENANT = "races"
SEED_HASH = "h0"
# What the store records in place of a won version for a token that never wins.
_CANCELLED = 0
# Long enough that no contender gives up while the others start and queue.
_PATIENT_MS = 30_000
_SEEN_WAITING_WITHIN_SEC = 30.0

# --- the three legs of the commit decision, as the shipped function has them -------------

VERSION_LEG = """\
    IF p_expected_version < v_version THEN
        outcome := 'version_mismatch'; RETURN;
    END IF;
"""
GRANT_LEG = """\
    PERFORM 1 FROM agent_states s
        WHERE s.tenant_id = p_tenant_id
          AND s.artifact_id = p_artifact_id
          AND s.agent <> p_agent
          AND s.state IN ('MODIFIED', 'EXCLUSIVE')
        FOR UPDATE;
    IF FOUND THEN
        outcome := 'other_holder'; current_version := v_version; RETURN;
    END IF;
"""
FENCE_LEG = """\
    IF captured_generation IS NOT NULL AND captured_generation < owner_gen THEN
        outcome := 'stale_read_generation'; RETURN;
    END IF;
"""
# The statement with which a sweep and the transition it calls lock the anchor,
# and the same one taking no lock.
ANCHOR_WRITE = """\
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
"""
ANCHOR_READ = """\
    PERFORM 1 FROM anchor
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
"""
UNLOCKED_TRANSITION = f"{GRANT_TRANSITION_FUNCTION}_unlocked"
# The indent of the coordinator epoch's comparison in each of the store's commits.
_EPOCH_CHECK_AT = {DECIDE_FUNCTION: 4, "commit_held": 4, "commit_all": 8}


def shipped_function(name: str, schema: str) -> str:
    """One function's statement, cut from the script the library renders."""
    script = render_provisioning_sql(schema, "ccs_app")
    start = script.index(f"CREATE FUNCTION {schema}.{name}(")
    return script[start : script.index("$ccs$;", start) + len("$ccs$;")]


def shipped_decision(schema: str) -> str:
    """The commit decision's statement."""
    return shipped_function(DECIDE_FUNCTION, schema)


def decision_without(leg: str, schema: str) -> str:
    """The shipped decision with ``leg`` removed and nothing else changed,
    replacing the one in the schema."""
    return _without(leg, shipped_decision(schema))


def function_without_epoch_check(name: str, schema: str) -> str:
    """One of the store's commits as shipped, without its comparison of the
    coordinator epoch, replacing the one in the schema."""
    indent = _EPOCH_CHECK_AT[name]
    return _without(" " * indent + _epoch_check(schema, indent) + "\n", shipped_function(name, schema))


def _without(leg: str, shipped: str) -> str:
    return with_instead("", leg, shipped)


def with_instead(new: str, leg: str, shipped: str) -> str:
    """The shipped function with ``new`` where it has ``leg``, replacing the one
    in the schema."""
    found = shipped.count(leg)
    if found != 1:
        raise ValueError(f"the leg is in the shipped function {found} times, not once")
    return shipped.replace(leg, new).replace("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION", 1)


def signs_of_life_in_the_senders_time(schema: str) -> str:
    """The store's record of a sign of life as shipped, with the time that the
    coordinator sent where the store puts its own."""
    kept = "VALUES (p_tenant_id, p_agent, {0})\n        ON CONFLICT (tenant_id, agent) DO UPDATE SET last_tick = {0};"
    shipped = shipped_function("record_heartbeat", schema)
    return with_instead(kept.format("p_tick"), kept.format(_STORE_CLOCK_SQL), shipped)


def look_up_that_forgets(schema: str) -> str:
    """The store's answer to what became of a commit as shipped, except that it
    says of every one that it never came."""
    told = "CASE WHEN won_version IS NULL THEN 'cancelled' ELSE 'recorded' END"
    return with_instead("'cancelled'", told, shipped_function("cancel_commit", schema))


# --- the store -------------------------------------------------------------------------


class Rows(NamedTuple):
    """What the store holds for one artifact, read by its owner."""

    version: int
    generation: int
    content_hash: str
    writer: UUID | None
    states: dict[UUID, str]
    refusals: dict[tuple[UUID, str], int]
    anchor_writes: int
    # The version each recorded commit token won, whether the artifact row
    # carries the token of its own version, and how many tokens were cancelled.
    won_versions: list[int]
    token_is_current: bool
    cancelled: int = 0


@dataclass(frozen=True)
class RaceStore:
    """One provisioned schema, its coordinator role, and the binding that its
    registries use."""

    roles: AppRoleStore
    binding: type[PostgresArtifactRegistry] = PostgresArtifactRegistry

    def opener(self, name: str = "", **config: int) -> Callable[[], PostgresArtifactRegistry]:
        """A picklable call that binds as the coordinator's role, its
        connection named ``name``."""
        waits = {"lock_timeout_ms": _PATIENT_MS, "statement_timeout_ms": _PATIENT_MS, **config}
        dsn = self.roles.url(application_name=name) if name else self.roles.url()
        return partial(
            self.binding,
            PostgresRegistryConfig(dsn=dsn, schema=self.roles.schema, tenant=TENANT, require_app_role=True, **waits),
        )

    @contextmanager
    def registry(self, name: str = "", **config: int) -> Iterator[PostgresArtifactRegistry]:
        """A registry in this process, closed on exit."""
        registry = self.opener(name, **config)()
        try:
            yield registry
        finally:
            registry.close()

    @contextmanager
    def owner(self, *, autocommit: bool = True) -> Iterator[Any]:
        """An owner connection, rolled back unless the body committed it."""
        import psycopg  # noqa: PLC0415 - the live half needs the extra

        conn = psycopg.connect(self.roles.owner_dsn, autocommit=autocommit)
        try:
            yield conn
        finally:
            conn.close()

    def seed(self, state: MESIState | None = None, agents: Sequence[UUID] = ()) -> UUID:
        """A fresh artifact at version 1, each agent holding it in ``state``."""
        artifact = uuid4()
        with self.registry() as registry:
            registry.register_artifact(
                Artifact(id=artifact, name=f"{artifact.hex}.md", version=1, content_hash=SEED_HASH), ""
            )
            for agent in agents:
                if state is MESIState.MODIFIED:
                    registry.set_agent_state(artifact, agent, MESIState.EXCLUSIVE, trigger="write")
                trigger = {MESIState.SHARED: "fetch", MESIState.MODIFIED: "commit"}.get(state, "write")
                registry.set_agent_state(artifact, agent, state, trigger=trigger)
        return artifact

    def rows(self, artifact: UUID) -> Rows:
        sch, key = self.roles.schema, (TENANT, artifact.hex)
        where = "WHERE tenant_id = %s AND artifact_id = %s"
        with self.owner() as conn:
            version, generation, content_hash, writer, token = conn.execute(
                f"SELECT version, owner_generation, content_hash, last_writer_id, commit_token "
                f"FROM {sch}.artifacts {where}", key
            ).fetchone()
            states = conn.execute(f"SELECT agent, state FROM {sch}.agent_states {where}", key).fetchall()
            refusals = conn.execute(
                f"SELECT agent, reason, count FROM {sch}.conflict_counters {where}", key
            ).fetchall()
            (anchor_writes,) = conn.execute(f"SELECT forced_writes FROM {sch}.anchor {where}", key).fetchone()
            tokens = conn.execute(
                f"SELECT won_version, commit_token FROM {sch}.commit_tokens {where} ORDER BY won_version", key
            ).fetchall()
        return Rows(
            version, generation, content_hash, None if writer is None else UUID(writer),
            {UUID(agent): state for agent, state in states},
            {(UUID(agent), reason): count for agent, reason, count in refusals},
            anchor_writes, [won for won, _ in tokens if won != _CANCELLED], (version, token) in tokens,
            sum(won == _CANCELLED for won, _ in tokens),
        )

    def everything(self) -> dict[str, list[str]]:
        """Every row of every table in the schema, to show a call left no trace."""
        with self.owner() as conn:
            tables = conn.execute(
                "SELECT tablename FROM pg_tables WHERE schemaname = %s ORDER BY 1", (self.roles.schema,)
            ).fetchall()
            return {
                table: [row for (row,) in conn.execute(
                    f"SELECT t::text FROM {self.roles.schema}.{table} t ORDER BY 1"
                ).fetchall()]
                for (table,) in tables
            }

    def function_bodies(self) -> dict[str, str]:
        """Every function the schema has, by signature."""
        with self.owner() as conn:
            return dict(conn.execute(
                "SELECT p.oid::regprocedure::text, p.prosrc FROM pg_proc p "
                "JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = %s", (self.roles.schema,)
            ).fetchall())


@contextmanager
def race_store() -> Iterator[RaceStore]:
    """A fresh store, dropped with its roles afterwards; a skip without a server."""
    with app_role_store(owner_dsn()) as roles:
        yield RaceStore(roles)


def weaken(store: RaceStore, leg: str) -> None:
    """Remove ``leg`` from the store's own commit decision."""
    with store.owner() as conn:
        conn.execute(decision_without(leg, store.roles.schema))


def weaken_held_commit(store: RaceStore, refusal: str) -> None:
    """Remove from the store's commit under a write grant the one check that
    answers ``refusal``."""
    shipped = shipped_function("commit_held", store.roles.schema)
    check = rf"    IF [^;]* THEN\n        outcome := '{refusal}'; RETURN;\n    END IF;\n"
    (found,) = re.findall(check, shipped)
    with store.owner() as conn:
        conn.execute(_without(found, shipped))


def weaken_epoch_check(store: RaceStore, function: str) -> None:
    """Remove from one of the store's commits the comparison of the coordinator epoch."""
    with store.owner() as conn:
        conn.execute(function_without_epoch_check(function, store.roles.schema))


def weaken_sweep(store: RaceStore) -> None:
    """Let the store's sweep read the anchor where it writes it, so that the
    anchor's lock no longer makes it wait. The transition it calls writes the
    anchor too, so the sweep gets a copy that does not; every other caller
    keeps the shipped one."""
    schema, transition = store.roles.schema, GRANT_TRANSITION_FUNCTION
    unlocked = with_instead(ANCHOR_READ, ANCHOR_WRITE, shipped_function(transition, schema))
    sweep = with_instead(ANCHOR_READ, ANCHOR_WRITE, shipped_function("sweep_pair", schema))
    with store.owner() as conn:
        conn.execute(with_instead(f"{schema}.{UNLOCKED_TRANSITION}(", f"{schema}.{transition}(", unlocked))
        conn.execute(with_instead(f"PERFORM {UNLOCKED_TRANSITION}(", f"PERFORM {transition}(", sweep))


# --- contenders ------------------------------------------------------------------------


class Answer(NamedTuple):
    """What one contender's call answered, and the process that made it."""

    pid: int
    value: Any


@dataclass(frozen=True)
class Commit:
    """Read the artifact, wait this contender's delay, and commit off the
    version read. The content hash is the committer's own id, so the stored
    hash names the writer whose content is the current one."""

    artifact: UUID
    agent: UUID

    def __call__(self, ctx: Any, registry: PostgresArtifactRegistry) -> Any:
        read = registry.get_artifact(self.artifact)
        ctx.delay()
        return registry.commit_cas(
            artifact_id=self.artifact, agent_id=self.agent, expected_version=read.version, content="",
            content_hash=self.agent.hex,
        )


COMMIT_CALLS = ("commit_cas", "commit_cas_if_basis", "commit_all", "commit_held")


@dataclass(frozen=True)
class CommitCall:
    """A commit of one file through one of the store's four calls, off version
    1 unless said otherwise."""

    call: str
    artifact: UUID
    agent: UUID
    claim: EpochClaim | None = None
    version: int = 1
    size: int | None = None

    def send(self, registry: PostgresArtifactRegistry) -> Any:
        """The version it landed, or the refusal the call answered. A refusal
        that the binding raises is raised."""
        answer = self.answer(registry)
        return self.version + 1 if self.call == "commit_held" else version_or_refusal(answer, self.artifact)

    def answer(self, registry: PostgresArtifactRegistry) -> Any:
        """What the registry returned."""
        target = {"artifact_id": self.artifact, "agent_id": self.agent}
        given = {"expected_version": self.version, "content_hash": "new", "size_tokens": self.size}
        if self.call == "commit_held":
            request = HeldCommitRequest(**target, identity=self.agent, **given)
            return registry.commit_held(request, epoch_claim=self.claim)
        if self.call == "commit_all":
            return registry.commit_all(self.agent, {self.artifact: CommitAllEntry(**given)}, epoch_claim=self.claim)
        if self.call == "commit_cas_if_basis":
            basis = {self.artifact: self.version}
            return registry.commit_cas_if_basis(basis, **target, **given, epoch_claim=self.claim)
        return registry.commit_cas(**target, **given, epoch_claim=self.claim)


def version_or_refusal(answer: Any, artifact: UUID) -> Any:
    """What a commit answered for one file: the version it landed, or its refusal."""
    if isinstance(answer, MultiCommitResult):
        return answer.versions[artifact]
    if isinstance(answer, MultiCommitConflict):
        return answer.per_artifact[artifact]
    return answer[0].version if isinstance(answer, tuple) else answer


@dataclass(frozen=True)
class WriteGrant:
    """A write grant to an agent that has no row on the artifact."""

    artifact: UUID
    agent: UUID

    def __call__(self, ctx: Any, registry: PostgresArtifactRegistry) -> None:
        ctx.delay()
        registry.set_agent_state(self.artifact, self.agent, MESIState.EXCLUSIVE, trigger="write")


Call = Callable[[Any, PostgresArtifactRegistry], Any]


def contend(ctx: Any, open_registry: Callable[[], PostgresArtifactRegistry], call: Call) -> Answer:
    """One contender: open a registry of its own, meet the others, call."""
    registry = open_registry()
    try:
        ctx.barrier_wait()
        return Answer(os.getpid(), call(ctx, registry))
    finally:
        registry.close()


def is_win(answer: Answer) -> bool:
    """Whether a commit answered that it landed: the new artifact and the
    agents it invalidated, where every refusal is one typed value."""
    return isinstance(answer.value, tuple)


def assert_one_winner(got: Sequence[Answer]) -> int:
    """The place of the only commit told that it won."""
    winners = [place for place, answer in enumerate(got) if is_win(answer)]
    assert len(winners) == 1, f"{len(winners)} of {len(got)} writers were told they won"
    return winners[0]


def run(specs: list[ContenderSpec]) -> list[Any]:
    """What each contender returned, from a process of its own. One that
    raises breaks the barrier for the others, so its error is the one raised
    here and theirs only when there is no other."""
    if len(specs) == 1:
        return [run_in_subprocess(specs[0])]
    result = ProcessRaceHarness().race(specs)
    errors = [outcome.error for outcome in result.errors]
    if errors:
        raise min(errors, key=lambda error: "BrokenBarrierError" in error.exc_repr)
    return [outcome.value for outcome in result.outcomes]


# --- the forced order --------------------------------------------------------------------


class Hold(NamedTuple):
    """The statement an owner transaction runs and keeps open."""

    statement: str
    params: tuple[object, ...]


def anchor_of(store: RaceStore, artifact: UUID) -> Hold:
    """The artifact's anchor row, which every write to the artifact takes first."""
    return Hold(
        f"SELECT 1 FROM {store.roles.schema}.anchor WHERE tenant_id = %s AND artifact_id = %s FOR UPDATE",
        (TENANT, artifact.hex),
    )


def version_row_of(store: RaceStore, artifact: UUID) -> Hold:
    """The artifact's own row, which a commit writes when it writes its version."""
    return Hold(
        f"SELECT 1 FROM {store.roles.schema}.artifacts WHERE tenant_id = %s AND artifact_id = %s FOR UPDATE",
        (TENANT, artifact.hex),
    )


def agent_row_of(store: RaceStore, artifact: UUID, agent: UUID) -> Hold:
    """The agent's row on the artifact. A commit reads another holder's row
    only after it wrote the anchor."""
    return Hold(
        f"SELECT 1 FROM {store.roles.schema}.agent_states "
        "WHERE tenant_id = %s AND artifact_id = %s AND agent = %s FOR UPDATE",
        (TENANT, artifact.hex, agent.hex),
    )


def epoch_lock_of(store: RaceStore) -> Hold:
    """The lock that an advance of the coordinator epoch holds. A commit that
    names a number, or has to, takes it after its other checks and before it
    writes the new version. Any other commit does not take it, and no sweep
    does."""
    key = _EPOCH_LOCK_KEY_SQL.format(sch=store.roles.schema).replace("p_tenant_id", "%s::text")
    return Hold(f"SELECT pg_advisory_xact_lock({key})", (TENANT,))


def commit_by(store: RaceStore, artifact: UUID, agent: UUID) -> Hold:
    """The agent's commit off version 1, as :class:`Commit` makes it."""
    return Hold(
        f"SELECT outcome FROM {store.roles.schema}.commit_cas(%s, %s, %s, 1, %s, %s, NULL, NULL, false)",
        (TENANT, artifact.hex, agent.hex, agent.hex, uuid4().hex),
    )


def is_locked(store: RaceStore, hold: Hold) -> bool:
    """Whether another transaction holds the row that ``hold`` would lock."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with store.owner() as conn:
        try:
            conn.execute(f"{hold.statement} NOWAIT", hold.params)
        except psycopg.errors.LockNotAvailable:
            return True
    return False


def write_grant_to(store: RaceStore, artifact: UUID, agent: UUID) -> Hold:
    """A write grant to ``agent``, with the flags the binding sends."""
    return _moved_by_a_write(store.roles.schema, MESIState.EXCLUSIVE, (artifact, agent))


def write_grant_taken_from(store: RaceStore, artifact: UUID, agent: UUID) -> Hold:
    """What a write by someone else does to ``agent``, the artifact's holder,
    before it takes the grant for itself."""
    return _moved_by_a_write(store.roles.schema, MESIState.INVALID, (artifact, agent))


def _moved_by_a_write(schema: str, state: MESIState, row: tuple[UUID, UUID]) -> Hold:
    flags = astuple(_TransitionFlags.for_trigger("write"))
    return Hold(
        f"SELECT {schema}.set_agent_state(%s, %s, %s, %s, 'write', 0, %s, %s, %s, %s)",
        (TENANT, *(key.hex for key in row), state.name, *flags),
    )


def race_behind(store: RaceStore, hold: Hold, calls: Sequence[Call]) -> list[Answer]:
    """Each call from a process of its own, all of them seen waiting behind
    ``hold`` before it commits. Answers come back in the order of ``calls``."""
    tag = f"race_{uuid4().hex[:12]}"
    names = [f"{tag}_{place}" for place in range(len(calls))]
    # The held lock forces the overlap. The delays only vary who arrives when.
    specs = [
        ContenderSpec(contend, (store.opener(name), call), delay_seconds=0.01 * place)
        for place, (name, call) in enumerate(zip(names, calls, strict=True))
    ]
    # The pool is the outer block, so a failure drops the lock before it waits
    # for the contenders.
    with ThreadPoolExecutor(1) as pool, store.owner(autocommit=False) as holder:
        holder.execute(*hold)
        race = pool.submit(run, specs)
        require_waiting_behind(store, holder, names, race)
        holder.commit()
        return race.result()


@contextmanager
def held_in_turn(store: RaceStore, hold: Hold, calls: Sequence[Call]) -> Iterator[list[Future]]:
    """Each call from a process of its own, sent once the one before it is seen
    waiting behind ``hold``. All of them wait while the body runs. Then
    ``hold`` commits, and each future has its call's :class:`Answer`."""
    names = [f"turn{place}_{uuid4().hex[:12]}" for place in range(len(calls))]
    with ThreadPoolExecutor(len(calls)) as pool, store.owner(autocommit=False) as holder:
        holder.execute(*hold)
        sent: list[Future] = []
        for name, call in zip(names, calls, strict=True):
            sent.append(pool.submit(run_alone, store, call, name))
            require_waiting_behind(store, holder, names[: len(sent)], sent[-1])
        yield sent
        holder.commit()


def run_alone(store: RaceStore, call: Call, name: str = "") -> Answer:
    """One call from a process of its own, its connection named ``name``."""
    (answer,) = run([ContenderSpec(contend, (store.opener(name), call))])
    return answer


def require_waiting_behind(store: RaceStore, holder: Any, names: list[str], race: Future) -> None:
    """Go on only once the server shows every named connection waiting for
    what the ``holder`` connection's transaction holds."""
    holder_pid = holder.info.backend_pid
    with store.owner() as monitor:
        require_all_waiting(lambda: waiting_behind(_lock_waits(monitor, names), holder_pid), set(names), race)


def require_all_waiting(
    waiting_now: Callable[[], set[str]], names: set[str], race: Any, within_sec: float = _SEEN_WAITING_WITHIN_SEC
) -> None:
    """Three verdicts: every contender waits behind the holder (go on), the
    race ended while the lock was held (refuted), or neither in time."""
    deadline = time.monotonic() + within_sec
    waiting = waiting_now()
    while waiting != names:
        if race.done():
            pytest.fail(f"refuted: the contenders answered {race.result()} while the lock was held")
        if time.monotonic() > deadline:
            pytest.fail(f"cannot tell: {len(waiting)} of {len(names)} contenders were seen waiting")
        time.sleep(0.01)
        waiting = waiting_now()


class LockWait(NamedTuple):
    """One connection that waits for a lock, and the backends in its way."""

    name: str
    pid: int
    blockers: list[int]


def _lock_waits(monitor: Any, names: list[str]) -> list[LockWait]:
    rows = monitor.execute(
        "SELECT application_name, pid, pg_blocking_pids(pid) FROM pg_stat_activity "
        "WHERE application_name = ANY(%s) AND wait_event_type = 'Lock'",
        (names,),
    ).fetchall()
    return [LockWait(*row) for row in rows]


def waiting_behind(waits: Sequence[LockWait], holder_pid: int) -> set[str]:
    """The connections whose wait leads to the holder, directly or through
    others that wait behind it."""
    behind = {holder_pid}
    for _ in waits:
        behind |= {wait.pid for wait in waits if behind.intersection(wait.blockers)}
    return {wait.name for wait in waits if wait.pid in behind}
