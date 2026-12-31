# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A sweep that ends a write grant, raced against the holder's own commit.

A sweep that reclaims a grant moves the artifact's owner generation, and a
commit compares the generation it was granted under. Both lock the artifact's
anchor row before they read its version or its generation, so one of them comes
second and sees all that the first one did. On the shipped store every race
ends in one of two ways, as if the calls had been made one after the other, for
each of the four commit calls.

The forced races stop the first call half-way and see the second one waiting
behind it. A commit is stopped before it writes its new version: at the
artifact's own row, with every check behind it, or, where it names a coordinator
epoch, at the lock on that epoch, with only that check to come. In the rounds
that leave the order open, half of the commits name the epoch and half do not.
The epoch itself never moves here.

A control takes the anchor's lock, and nothing else, from the store's sweep.
The stopped commit then lands after the reclaim, under the grant that the
reclaim ended. That is a third way to end, and the check that accepts the other
two fails on it.

In the races the two calls come from separate processes, on one machine,
through the shipped binding and as the coordinator's own role. One more test
makes its calls in this process: a commit and a reclaim land after every
statement of a reader, and the version and the generation it reads must be a
pair the store held.

A running coordinator sends only one of these two calls at a time. So they meet
only when a second coordinator runs on the same tenant, which is not supported,
or when a call whose connection was lost is still running on the server. A
release and a handoff move the generation too, and are not raced here. Every
commit is of one file, also through ``commit_all``.

The tests need ``CCS_TEST_PG_DSN`` and the ``coherent-row`` extra.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from typing import Any, NamedTuple
from uuid import UUID, uuid4

import pytest

from ccs.coordinator.postgres._vocab import GRANT_TRANSITION_FUNCTION
from ccs.coordinator.postgres.registry import PostgresArtifactRegistry
from ccs.coordinator.registry_protocol import LivenessThresholds
from ccs.core.exceptions import CommitNotAllowed
from ccs.core.states import MESIState
from ccs.core.types import ConflictDetail, EpochClaim
from ccs.testing.process_harness import ContenderSpec
from tests.conformance import _pg_races as races

pytestmark = pytest.mark.real_substrate

_EACH_CALL = pytest.mark.parametrize("call", races.COMMIT_CALLS)
_ORDERS = ("commit first", "reclaim first")
# The call that a forced race stops half-way, and the order that this makes.
_STOPPED = {"commit": "commit first", "commit-naming-the-epoch": "commit first", "reclaim": "reclaim first"}

# Long enough for every test, so a grant is due only because its holder never
# sent a heartbeat.
_THRESHOLDS = LivenessThresholds(transient_timeout=600, heartbeat_timeout=600, max_hold=3600)
_RECLAIMED = "reclaim_heartbeat"

_ROUNDS = 60
# How much earlier than the commit the sweep is sent, in seconds. The rounds go
# through this list again and again. The longer leads let each call come first
# in turn, and the shorter ones keep both calls open at once.
_HEAD_STARTS_SEC = (-0.002, -0.001, 0.0, 0.001, 0.002)


@pytest.fixture
def store() -> Iterator[races.RaceStore]:
    with races.race_store() as fresh:
        yield fresh


# --- the two calls -----------------------------------------------------------------------


class _Grant(NamedTuple):
    """A write grant that the next sweep ends: its holder sent no heartbeat."""

    artifact: UUID
    holder: UUID


def _a_due_grant(store: races.RaceStore) -> _Grant:
    holder = uuid4()
    return _Grant(store.seed(MESIState.EXCLUSIVE, [holder]), holder)


class _Refused(NamedTuple):
    """Why a commit was refused, and the two generations the refusal names."""

    reason: str
    captured: int | None
    owner: int | None


class _Commit(races.CommitCall):
    """The holder's commit off version 1. Answers the version it landed, or the refusal."""

    def __call__(self, ctx: Any, registry: PostgresArtifactRegistry) -> Any:
        try:
            answer = self.send(registry)
        except CommitNotAllowed as refused:
            return _Refused("commit_not_allowed", refused.captured_generation, refused.owner_generation)
        if isinstance(answer, ConflictDetail):
            return _Refused(answer.reason, answer.captured_generation, answer.owner_generation)
        return answer


@dataclass(frozen=True)
class _Sweep:
    """The sweep's one store call for the grant. Answers why it ended the
    grant, or None when it left it alone."""

    grant: _Grant

    def __call__(self, ctx: Any, registry: PostgresArtifactRegistry) -> str | None:
        return registry.sweep_pair(*self.grant, _THRESHOLDS)


# --- how a race may end --------------------------------------------------------------------


class _End(NamedTuple):
    """What both calls were told, and what the store then holds about the
    file. Only these fields are compared: the size and the times are not."""

    commit: Any
    sweep: str | None
    version: int
    generation: int
    content: str
    written_by_holder: bool
    holder: tuple[Any, ...]
    refusals: dict[str, int]
    won: list[int]
    token_is_current: bool


def _end_of(store: races.RaceStore, grant: _Grant, answers: tuple[Any, str | None]) -> _End:
    """``answers`` are the commit's and the sweep's, whichever came first."""
    rows = store.rows(grant.artifact)
    refusals = {reason: count for (_, reason), count in rows.refusals.items()}
    return _End(
        *answers, rows.version, rows.generation, rows.content_hash, rows.writer == grant.holder,
        _row_of(store, grant), refusals, rows.won_versions, rows.token_is_current,
    )


def _row_of(store: races.RaceStore, grant: _Grant) -> tuple[Any, ...]:
    """The holder's state, the generation it holds under, the last version it
    was given, and what a sweep last ended its grant for."""
    with store.owner() as conn:
        return conn.execute(
            "SELECT state, read_generation, last_observed_version, last_reclaim_trigger "
            f"FROM {store.roles.schema}.agent_states WHERE tenant_id = %s AND artifact_id = %s AND agent = %s",
            (races.TENANT, grant.artifact.hex, grant.holder.hex),
        ).fetchone()


def _in_order(call: str) -> dict[str, _End]:
    """How the race ends when the commit comes first, and when the reclaim does."""
    won = _End(2, None, 2, 0, "new", True, ("SHARED", 0, 2, None), {}, [2], True)
    lost = _End(
        _Refused("stale_read_generation", 0, 1), _RECLAIMED, 1, 1, races.SEED_HASH, False,
        ("INVALID", 0, 1, _RECLAIMED), {"stale_read_generation": 1}, [], False,
    )
    if call == "commit_held":
        # This commit keeps its grant, so a sweep that comes after it still
        # finds one to end. And it asks whether the grant is still there before
        # it compares the generation, a refusal that the store does not count.
        won = won._replace(sweep=_RECLAIMED, generation=1, holder=("INVALID", 0, 2, _RECLAIMED))
        lost = lost._replace(commit=_Refused("commit_not_allowed", 0, 1), refusals={})
    return dict(zip(_ORDERS, (won, lost), strict=True))


def _order_of(call: str, end: _End) -> str:
    """Which call came first, or a failure when neither order ends like this."""
    for order, legal in _in_order(call).items():
        if end == legal:
            return order
    pytest.fail(f"refuted: no order of the two calls ends like this: {end}")


# --- each order, forced ----------------------------------------------------------------------


def _forced(store: races.RaceStore, call: str, stopped: str) -> tuple[_Grant, races.Hold, list[races.Call]]:
    """The grant, what stops the first call half-way, and both calls in order."""
    grant = _a_due_grant(store)
    if stopped == "reclaim":
        # The sweep writes the holder's row last, after it moved the generation.
        return grant, races.agent_row_of(store, *grant), [_Sweep(grant), _Commit(call, *grant)]
    if stopped == "commit":
        return grant, races.version_row_of(store, grant.artifact), [_Commit(call, *grant), _Sweep(grant)]
    commit = _Commit(call, *grant, _the_current_epoch(store))
    return grant, races.epoch_lock_of(store), [commit, _Sweep(grant)]


def _the_current_epoch(store: races.RaceStore) -> EpochClaim:
    with store.registry() as registry:
        return EpochClaim(registry.coordinator_epoch, required=True)


@pytest.mark.parametrize("stopped", _STOPPED)
@_EACH_CALL
def test_a_call_that_waited_sees_all_that_the_first_one_did(store: races.RaceStore, call: str, stopped: str) -> None:
    grant, hold, calls = _forced(store, call, stopped)

    with races.held_in_turn(store, hold, calls) as sent, store.registry() as reader:
        found, generation = reader.get_artifact_and_generation(grant.artifact)
        assert (found.version, generation) == (1, 0), "a call that has not ended shows"

    first, second = (future.result().value for future in sent)
    answers = (second, first) if stopped == "reclaim" else (first, second)
    assert _end_of(store, grant, answers) == _in_order(call)[_STOPPED[stopped]]


# --- the order left open ---------------------------------------------------------------------


class _Timed(NamedTuple):
    """One answer, and when its call was sent and answered."""

    value: Any
    sent: float
    answered: float


@dataclass(frozen=True)
class _Rounds:
    """One process's calls, one a round: meet the other process, wait, call."""

    calls: list[races.Call]
    waits: list[float]

    def __call__(self, ctx: Any, registry: PostgresArtifactRegistry) -> list[_Timed]:
        return [self._round(ctx, registry, place) for place in range(len(self.calls))]

    def _round(self, ctx: Any, registry: PostgresArtifactRegistry, place: int) -> _Timed:
        ctx.barrier_wait()
        time.sleep(self.waits[place])
        sent = time.monotonic()
        value = self.calls[place](ctx, registry)
        return _Timed(value, sent, time.monotonic())


def _raced(store: races.RaceStore, commits: list[_Commit]) -> list[tuple[_Timed, _Timed]]:
    """Every commit against a sweep of its grant, by two processes that meet each round."""
    sweeps = [_Sweep(_Grant(commit.artifact, commit.agent)) for commit in commits]
    leads = [_HEAD_STARTS_SEC[place % len(_HEAD_STARTS_SEC)] for place in range(len(commits))]
    sides = [
        _Rounds(commits, [max(0.0, lead) for lead in leads]),
        _Rounds(sweeps, [max(0.0, -lead) for lead in leads]),
    ]
    got = races.run([ContenderSpec(races.contend, (store.opener(), side)) for side in sides])
    return list(zip(*(answer.value for answer in got), strict=True))


@_EACH_CALL
def test_bump_vs_arbitration_two_serialisations_only(store: races.RaceStore, call: str) -> None:
    """Every round ends as one of the two orders. Rounds that never showed
    both, or never had both calls open at once, prove nothing and fail."""
    claims = (None, _the_current_epoch(store))
    commits = [_Commit(call, *_a_due_grant(store), claims[place % 2]) for place in range(_ROUNDS)]
    rounds = _raced(store, commits)

    orders = [
        _order_of(call, _end_of(store, _Grant(sent.artifact, sent.agent), (commit.value, sweep.value)))
        for sent, (commit, sweep) in zip(commits, rounds, strict=True)
    ]

    for half, path in enumerate(("names no epoch", "names the epoch")):
        met = sum(a.sent < b.answered and b.sent < a.answered for a, b in rounds[half::2])
        seen = {order: orders[half::2].count(order) for order in _ORDERS}
        assert all(seen.values()) and met, f"cannot tell: where the commit {path}, {seen}, {met} rounds overlapped"


# --- a sweep that does not lock the anchor -----------------------------------------------------


def _a_reclaim_undone(call: str) -> _End:
    """The commit landed after the sweep had ended its grant, and the sweep
    said so. The holder has the grant again after ``commit_held``."""
    row = ("MODIFIED", 1, 2, None) if call == "commit_held" else ("SHARED", 0, 2, _RECLAIMED)
    return _End(2, _RECLAIMED, 2, 1, "new", True, row, {}, [2], True)


def _take_the_lock_from_the_sweep(store: races.RaceStore) -> None:
    """And show that the store's functions differ from the shipped ones by that alone."""
    shipped = store.function_bodies()
    races.weaken_sweep(store)
    changed = {name: body for name, body in store.function_bodies().items() if shipped.get(name) != body}

    put_back = {
        name.replace(races.UNLOCKED_TRANSITION, GRANT_TRANSITION_FUNCTION): body.replace(
            races.ANCHOR_READ, races.ANCHOR_WRITE
        ).replace(races.UNLOCKED_TRANSITION, GRANT_TRANSITION_FUNCTION)
        for name, body in changed.items()
    }
    assert len(put_back) == 2 and put_back.items() <= shipped.items()


@_EACH_CALL
def test_mutant_unserialised_bump_admits_zombie(store: races.RaceStore, call: str) -> None:
    """On a store whose sweep does not lock the anchor, the sweep answers while
    the commit is stopped, and the commit then lands under the grant that the
    sweep ended. It is stopped at the epoch's lock, since this sweep would
    still wait at the artifact's row, which it writes too."""
    _take_the_lock_from_the_sweep(store)
    grant, hold, (commit, sweep) = _forced(store, call, "commit-naming-the-epoch")

    with races.held_in_turn(store, hold, [commit]) as sent:
        swept = races.run_alone(store, sweep).value
    end = _end_of(store, grant, (sent[0].result().value, swept))

    assert end == _a_reclaim_undone(call)
    with pytest.raises(pytest.fail.Exception, match="refuted"):
        _order_of(call, end)


@_EACH_CALL
def test_the_forced_race_refutes_a_sweep_that_takes_no_lock(store: races.RaceStore, call: str) -> None:
    """On the shipped store a race that let go before it saw the second call
    waiting ends the same way, so only this shows that it looks."""
    races.weaken_sweep(store)
    _, hold, calls = _forced(store, call, "commit-naming-the-epoch")

    with pytest.raises(pytest.fail.Exception, match=f"refuted: .*{_RECLAIMED}"):
        with races.held_in_turn(store, hold, calls):
            pass


# --- the version and the generation, read as one pair ------------------------------------------


class _Overtaken(PostgresArtifactRegistry):
    """The shipped binding, with ``overtake`` called after each statement it sends."""

    overtake: Callable[[], None] | None = None

    def _run(self, call: Any) -> Any:
        rows = super()._run(call)
        if self.overtake is not None:
            self.overtake()
        return rows


@dataclass
class _Writer:
    """Lands a commit and then a reclaim, and keeps every pair the store held."""

    store: races.RaceStore
    registry: PostgresArtifactRegistry
    artifact: UUID

    def __post_init__(self) -> None:
        self.held = [(1, 0)]

    def __call__(self) -> None:
        version, holder = self.held[-1][0], uuid4()
        self.registry.set_agent_state(self.artifact, holder, MESIState.EXCLUSIVE, trigger="write")
        commit = _Commit("commit_held", self.artifact, holder, None, version)
        for call in (commit, _Sweep(_Grant(self.artifact, holder))):
            call(None, self.registry)
            rows = self.store.rows(self.artifact)
            self.held.append((rows.version, rows.generation))


def test_pair_untearable_under_race(store: races.RaceStore) -> None:
    """A commit and a reclaim land after every statement of the reader. The
    pair it reads is one that the store held. The same two values read by two
    calls are not."""
    artifact = store.seed()
    with replace(store, binding=_Overtaken).registry() as reader, store.registry() as other:
        reader.overtake = writer = _Writer(store, other, artifact)
        for _ in range(3):
            found, generation = reader.get_artifact_and_generation(artifact)
            assert (found.version, generation) in writer.held

        torn = (reader.get_artifact(artifact).version, reader.get_owner_generation(artifact))

    assert writer.held[:5] == [(1, 0), (2, 0), (2, 1), (3, 1), (3, 2)]
    assert torn not in writer.held
