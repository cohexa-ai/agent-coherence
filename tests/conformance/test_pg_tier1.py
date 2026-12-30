# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Races between processes on the Postgres store, through its binding.

In a race every contender is a process with its own registry, bound as the
coordinator's own role, and the server shows all of them waiting before any may
go on. Three groups differ. The timeout tests, the tests of one write grant or
one commit, whole or not at all, and the tests that queue one call behind
another make their calls in this process. The tests that put one coordinator's
step inside another's run each in a process of its own and order the steps with
a barrier.

The scenarios both registries share run in ``tests/coordinator/test_registry_parity.py``;
there the two writers of a race are threads of one process, each with a
registry of its own. Here each is a process.

The tests need ``CCS_TEST_PG_DSN`` and the ``coherent-row`` extra.
"""

from __future__ import annotations

import os
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import dataclass, replace
from functools import partial
from types import SimpleNamespace
from typing import Any, NamedTuple
from uuid import UUID, uuid4

import pytest

from ccs.coordinator.postgres.registry import PostgresArtifactRegistry
from ccs.coordinator.registry_protocol import HeldCommitRequest
from ccs.coordinator.service import CoordinatorService
from ccs.core.exceptions import (
    CasRetryable,
    CoherenceError,
    CommitNotAllowed,
    CommitUnconfirmed,
    GiverFenced,
    OtherHolder,
    StaleReadGeneration,
)
from ccs.core.states import MESIState
from ccs.core.types import Artifact, ConflictDetail
from ccs.testing.process_harness import ContenderSpec
from tests.conformance import _pg_races as races

pytestmark = pytest.mark.real_substrate


@pytest.fixture
def store() -> Iterator[races.RaceStore]:
    with races.race_store() as fresh:
        yield fresh


def _two_writers(store: races.RaceStore) -> tuple[UUID, list[races.Answer]]:
    """Two writers read version 1, one of them is delayed, and both commit.
    Each has read before either may write, since every write waits for the
    artifact's anchor."""
    artifact = store.seed()
    commits = [races.Commit(artifact, uuid4()) for _ in range(2)]
    return artifact, races.race_behind(store, races.anchor_of(store, artifact), commits)


def test_contenders_are_separate_processes(store: races.RaceStore) -> None:
    """Two processes commit off one version: one wins, and the other is told
    the version it lost to."""
    artifact, answers = _two_writers(store)

    assert len({os.getpid(), *(answer.pid for answer in answers)}) == 3
    won = races.assert_one_winner(answers)
    assert answers[1 - won].value == ConflictDetail("version_mismatch", 2)
    assert store.rows(artifact).content_hash == answers[won].value[0].content_hash


def test_a_race_that_nothing_held_back_is_refuted(store: races.RaceStore) -> None:
    """Behind a lock that neither writer needs, the race ends while the lock
    is held, and the runner fails it instead of returning its answers."""
    artifact, unrelated = store.seed(), store.seed()
    commits = [races.Commit(artifact, uuid4()) for _ in range(2)]

    with pytest.raises(pytest.fail.Exception, match="refuted"):
        races.race_behind(store, races.anchor_of(store, unrelated), commits)


class _ReadsThenWrites(PostgresArtifactRegistry):
    """A binding that decides a commit on its own side: it reads the version,
    compares, and writes without asking the store to compare again."""

    def commit_cas(  # noqa: PLR0913 - the shipped signature
        self, *, artifact_id: UUID, agent_id: UUID, expected_version: int, content: str, content_hash: str, **_: Any
    ) -> Any:
        current = self.get_artifact(artifact_id)
        if current.version != expected_version:
            return ConflictDetail("version_mismatch", current.version)
        landed = replace(current, version=expected_version + 1, content_hash=content_hash)
        self.set_artifact_and_content(artifact_id, landed, content, last_writer=agent_id)
        return landed, []


def test_read_then_write_binding_is_caught(store: races.RaceStore) -> None:
    """The race the shipped binding passes fails one that decides on its own
    side: both writers are told they won, and one of them lost its content."""
    artifact, answers = _two_writers(replace(store, binding=_ReadsThenWrites))

    with pytest.raises(AssertionError, match="2 of 2 writers were told they won"):
        races.assert_one_winner(answers)
    assert [answer.value[0].version for answer in answers] == [2, 2]
    assert store.rows(artifact).version == 2


# --- a new write grant against a commit in flight ---------------------------------------


def _expect_grant_first(rows: races.Rows, committer: UUID, newcomer: UUID) -> None:
    assert (rows.version, rows.content_hash, rows.won_versions) == (1, races.SEED_HASH, [])
    assert rows.states == {newcomer: "EXCLUSIVE"}
    assert rows.refusals == {(committer, "other_holder"): 1}


def _expect_commit_first(rows: races.Rows, committer: UUID, newcomer: UUID) -> None:
    assert (rows.version, rows.content_hash, rows.won_versions) == (2, committer.hex, [2])
    assert rows.states == {committer: "SHARED", newcomer: "EXCLUSIVE"}
    assert rows.refusals == {}


@pytest.mark.parametrize("order", ["grant-first", "commit-first", "both-queued"])
def test_race_phantom_grant_insert_vs_committer(store: races.RaceStore, order: str) -> None:
    """An agent with no row on the artifact is granted the write while a
    commit is in flight. A grant that lands first refuses the commit, which
    then changes neither the artifact nor any agent's state. A commit that
    lands first keeps version 2 and ends as a reader, and the grant follows."""
    artifact, committer, newcomer = store.seed(), uuid4(), uuid4()
    commit, grant = races.Commit(artifact, committer), races.WriteGrant(artifact, newcomer)
    if order == "grant-first":
        (answer,) = races.race_behind(store, races.write_grant_to(store, artifact, newcomer), [commit])
        committed = races.is_win(answer)
        assert answer.value == ConflictDetail("other_holder", 1)
    elif order == "commit-first":
        races.race_behind(store, races.commit_by(store, artifact, committer), [grant])
        committed = True
    else:
        answer, _ = races.race_behind(store, races.anchor_of(store, artifact), [commit, grant])
        committed = races.is_win(answer)
        assert committed or answer.value == ConflictDetail("other_holder", 1)

    expect = _expect_commit_first if committed else _expect_grant_first
    expect(store.rows(artifact), committer, newcomer)


# --- the statement timeout ----------------------------------------------------------------


def test_a_commit_cancelled_while_it_waits_for_the_anchor_moves_nothing(store: races.RaceStore) -> None:
    """The statement timeout ends a commit that waits its turn: the caller is
    told it may retry, no row anywhere changed, and the retry on the same
    registry wins."""
    artifact, agent = store.seed(), uuid4()
    commit = {"artifact_id": artifact, "agent_id": agent, "expected_version": 1, "content": "", "content_hash": "h1"}
    before = store.everything()
    with store.registry(statement_timeout_ms=300) as registry:
        with store.owner(autocommit=False) as holder:
            holder.execute(*races.anchor_of(store, artifact))
            with pytest.raises(CasRetryable) as refused:
                registry.commit_cas(**commit)
        assert refused.value.cause == "57014"
        assert store.everything() == before
        landed, _ = registry.commit_cas(**commit)
    assert (landed.version, store.rows(artifact).content_hash) == (2, "h1")
    assert store.everything() != before


def test_a_commit_cancelled_after_it_wrote_the_anchor_takes_that_write_back(store: races.RaceStore) -> None:
    """The commit has written the anchor and waits for a holder's row when the
    timeout ends it. The anchor's count goes back with the rest."""
    holding, agent = uuid4(), uuid4()
    artifact = store.seed(MESIState.EXCLUSIVE, [holding])
    before = store.everything()
    name = f"cancelled_{artifact.hex[:12]}"
    with store.registry(name, statement_timeout_ms=4000) as registry, ThreadPoolExecutor(1) as pool:
        with store.owner(autocommit=False) as holder:
            holder.execute(*races.agent_row_of(store, artifact, holding))
            commit = pool.submit(
                registry.commit_cas,
                artifact_id=artifact, agent_id=agent, expected_version=1, content="", content_hash="h1",
            )
            races.require_waiting_behind(store, holder, [name], commit)
            assert races.is_locked(store, races.anchor_of(store, artifact)), "it waits before it wrote the anchor"
            with pytest.raises(CasRetryable) as refused:
                commit.result()
        assert refused.value.cause == "57014"
        assert store.everything() == before


# --- a call that waited behind the write that preempted its writer -------------------------
#
# A coordinator that commits in several calls sends the persist, which writes the
# new version, and later the promotion, which marks its writer MODIFIED. The
# shipped one sends neither: its commit is one call. The store still has both, and
# once another writer has taken the grant it refuses whichever has not been made.


def _refusal(call: Callable[[], object]) -> type[Exception] | None:
    """The type a call was refused with, or None when it was admitted."""
    try:
        call()
    except CoherenceError as refused:
        return type(refused)
    return None


def _persist(registry: PostgresArtifactRegistry, artifact: UUID, agent: UUID) -> None:
    """Write version 2 as the coordinator does, with the agent's own id for a hash."""
    landing = Artifact(id=artifact, name=f"{artifact.hex}.md", version=2, content_hash=agent.hex)
    registry.set_artifact_and_content(artifact, landing, "", last_writer=agent, fence_agent_id=agent)


def _promote(registry: PostgresArtifactRegistry, artifact: UUID, agent: UUID) -> None:
    registry.set_agent_state(artifact, agent, MESIState.MODIFIED, trigger="commit")


class _Late(NamedTuple):
    """The call that comes too late, how the store refuses it, and the
    versions that landed once the next writer has committed too."""

    send: Callable[[PostgresArtifactRegistry, UUID, UUID], None]
    refused_with: type[Exception]
    won_versions: list[int]


_PERSIST = _Late(_persist, CommitNotAllowed, [2])
_PROMOTION = _Late(_promote, CommitUnconfirmed, [2, 3])


@dataclass(frozen=True)
class _LateCall:
    """One call of the agent's commit, in a process of its own."""

    send: Callable[[PostgresArtifactRegistry, UUID, UUID], None]
    artifact: UUID
    agent: UUID

    def __call__(self, ctx: Any, registry: PostgresArtifactRegistry) -> type[Exception] | None:
        return _refusal(lambda: self.send(registry, self.artifact, self.agent))


def _write_and_commit(service: CoordinatorService, artifact: UUID, agent: UUID) -> None:
    """Take the artifact from whoever holds it, and commit the agent's own id."""
    service.write(agent_id=agent, artifact_id=artifact)
    service.commit(agent_id=agent, artifact_id=artifact, content="", content_hash=agent.hex)


def _expect_the_next_writers_commit(rows: races.Rows, writers: tuple[UUID, UUID], won_versions: list[int]) -> None:
    preempted, following = writers
    assert (rows.version, rows.content_hash, rows.writer) == (won_versions[-1], following.hex, following)
    assert (rows.won_versions, rows.token_is_current) == (won_versions, True)
    assert rows.states == {preempted: "INVALID", following: "MODIFIED"}


@pytest.mark.parametrize("late", [_PERSIST, _PROMOTION], ids=["persist", "promotion"])
def test_a_call_that_waited_for_a_preemption_is_judged_after_it(store: races.RaceStore, late: _Late) -> None:
    """The writer still holds the grant when its call reaches the store, and
    the call waits while another write takes that grant away. It is refused by
    what it finds after the wait, and nothing it carried lands. One coordinator
    never has both open. It takes a second one, which is not supported, or a
    call whose own coordinator was killed: the store can still run that one,
    and nobody hears its answer."""
    preempted, following = uuid4(), uuid4()
    artifact = store.seed(MESIState.EXCLUSIVE, [preempted])
    with store.registry() as registry:
        if late is _PROMOTION:
            _persist(registry, artifact, preempted)
        taken = races.write_grant_taken_from(store, artifact, preempted)
        (answer,) = races.race_behind(store, taken, [_LateCall(late.send, artifact, preempted)])
        _write_and_commit(CoordinatorService(registry), artifact, following)

    assert answer.value is late.refused_with
    _expect_the_next_writers_commit(store.rows(artifact), (preempted, following), late.won_versions)


# --- two coordinators on one tenant -----------------------------------------------------
#
# More than one coordinator per tenant is not supported. These tests record three
# cases that the store decides however many there are: which writer gets a free
# file, what a giver may write once its handoff has landed, and what a commit may
# end. The store takes a write, and a commit under it, in one call each, so
# nothing lands in between. Each case has a control in which the coordinator makes
# several calls, as it does on the registries whose own lock spans them.


class _AsksInSteps(PostgresArtifactRegistry):
    """The shipped binding, naming none of the calls its store takes whole, so
    the coordinator checks and grants by itself. Its writes in steps carry no
    coordinator epoch, so it does not say that it compares one."""

    one_step_operations = frozenset()
    compares_coordinator_epoch = False


@dataclass(frozen=True)
class _Write:
    """One coordinator, asked for a write. Answers the holder it was refused
    for, the type of any other refusal, or None once the file is the agent's."""

    artifact: UUID
    agent: UUID
    if_unheld: bool = True

    def __call__(self, ctx: Any, registry: PostgresArtifactRegistry) -> UUID | type[CoherenceError] | None:
        ctx.delay()
        try:
            CoordinatorService(registry).write(
                agent_id=self.agent, artifact_id=self.artifact, if_unheld=self.if_unheld
            )
        except OtherHolder as refused:
            return refused.holder_agent_id
        except CoherenceError as refused:
            return type(refused)
        return None


@dataclass(frozen=True)
class _WriteAndCommit:
    """One coordinator, asked for a write and then for the commit under it."""

    artifact: UUID
    agent: UUID

    def __call__(self, _ctx: Any, registry: PostgresArtifactRegistry) -> None:
        _write_and_commit(CoordinatorService(registry), self.artifact, self.agent)


@dataclass(frozen=True)
class _HeldCommit:
    """One coordinator, asked to commit under the agent's write grant. Answers
    the version it landed, a retry's cause, or the type of any other refusal."""

    artifact: UUID
    agent: UUID
    content_hash: str = "new"

    def __call__(self, _ctx: Any, registry: PostgresArtifactRegistry) -> int | str | type[CoherenceError]:
        try:
            landed, _ = CoordinatorService(registry).commit(
                agent_id=self.agent, artifact_id=self.artifact, content="", content_hash=self.content_hash
            )
        except CasRetryable as refused:
            return refused.cause
        except CoherenceError as refused:
            return type(refused)
        return landed.version


@dataclass(frozen=True)
class _SentLate:
    """``call``, whose first use of the registry's ``held`` is sent only once
    the other coordinator's whole step has landed."""

    call: Callable[[Any, PostgresArtifactRegistry], Any]
    held: str

    def __call__(self, ctx: Any, registry: PostgresArtifactRegistry) -> Any:
        send = getattr(registry, self.held)

        def wait_then_send(*args: Any, **kwargs: Any) -> Any:
            setattr(registry, self.held, send)
            ctx.barrier_wait()
            ctx.barrier_wait()
            return send(*args, **kwargs)

        setattr(registry, self.held, wait_then_send)
        return self.call(ctx, registry)


@dataclass(frozen=True)
class _Meanwhile:
    """The other coordinator, whose ``step`` runs while a late call waits."""

    step: Callable[[Any, PostgresArtifactRegistry], Any]

    def __call__(self, ctx: Any, registry: PostgresArtifactRegistry) -> Any:
        ctx.barrier_wait()
        answer = self.step(ctx, registry)
        ctx.barrier_wait()
        return answer


@dataclass(frozen=True)
class _HandOff:
    """The giver's file, handed on to ``successor``."""

    artifact: UUID
    giver: UUID
    successor: UUID

    def __call__(self, _ctx: Any, registry: PostgresArtifactRegistry) -> None:
        (outcome,) = CoordinatorService(registry).transfer(
            giver=self.giver, successor=self.successor, holders={self.artifact: self.giver}, successor_known=True
        )
        assert outcome.transferred, outcome


def _across(store: races.RaceStore, late: _SentLate, step: Callable[..., Any]) -> tuple[Any, Any]:
    """What the late call and the step that landed in front of it answered."""
    late_answer, step_answer = races.run([
        ContenderSpec(races.contend, (store.opener(), call)) for call in (late, _Meanwhile(step))
    ])
    return late_answer.value, step_answer.value


def test_two_coordinators_asked_at_once_give_a_free_file_to_one_writer(store: races.RaceStore) -> None:
    """Both are seen waiting for the artifact's anchor before either may go
    on. One is admitted. The other is told who holds the file, and leaves no
    row behind."""
    artifact, agents = store.seed(), [uuid4(), uuid4()]
    asked = [_Write(artifact, agent) for agent in agents]

    answers = [answer.value for answer in races.race_behind(store, races.anchor_of(store, artifact), asked)]

    winner = agents[answers.index(None)]
    assert sorted(answers, key=str) == sorted([None, winner], key=str)
    assert (store.rows(artifact).version, store.rows(artifact).states) == (1, {winner: "EXCLUSIVE"})


def test_a_write_that_arrives_after_another_coordinators_is_refused_naming_its_writer(store: races.RaceStore) -> None:
    artifact, late, first = store.seed(), uuid4(), uuid4()

    write = _SentLate(_Write(artifact, late), held="acquire_write")
    assert _across(store, write, _Write(artifact, first)) == (first, None)

    assert store.rows(artifact).states == {first: "EXCLUSIVE"}
    with store.registry() as registry:
        CoordinatorService(registry).commit(agent_id=first, artifact_id=artifact, content="new")
    assert (store.rows(artifact).version, store.rows(artifact).writer) == (2, first)


def test_a_holder_check_in_a_call_of_its_own_admits_both_writers(store: races.RaceStore) -> None:
    """The control: the late write has made its check when the other lands, and
    its first change follows, so each is told the file is its own. The later
    grant is the one that stands."""
    artifact, late, first = store.seed(), uuid4(), uuid4()
    in_steps = replace(store, binding=_AsksInSteps)

    write = _SentLate(_Write(artifact, late), held="set_agent_transient")
    assert _across(in_steps, write, _Write(artifact, first)) == (None, None)

    assert store.rows(artifact).states == {late: "EXCLUSIVE", first: "INVALID"}


def _handoff_label(store: races.RaceStore, artifact: UUID) -> tuple[str, UUID | None]:
    with store.registry() as registry:
        record, _ = registry.get_transfer_record(artifact)
    return record.status, record.counterparty


def test_a_giver_is_refused_when_its_handoff_landed_through_another_coordinator(store: races.RaceStore) -> None:
    """The giver's write reaches the store after the handoff, and is refused
    as the giver's. The successor then writes and commits."""
    giver, successor = uuid4(), uuid4()
    artifact = store.seed(MESIState.EXCLUSIVE, [giver])

    late = _SentLate(_Write(artifact, giver, if_unheld=False), held="acquire_write")
    assert _across(store, late, _HandOff(artifact, giver, successor)) == (GiverFenced, None)

    assert (store.rows(artifact).states, _handoff_label(store, artifact)) == ({giver: "INVALID"}, ("pending", None))
    with store.registry() as registry:
        _write_and_commit(CoordinatorService(registry), artifact, successor)
    rows = store.rows(artifact)
    assert (rows.version, rows.writer, rows.states) == (2, successor, {giver: "INVALID", successor: "MODIFIED"})
    assert _handoff_label(store, artifact) == ("completed", None)


def test_a_giver_check_in_a_call_of_its_own_admits_the_giver_after_its_handoff(store: races.RaceStore) -> None:
    """The control: the giver is checked, its handoff lands, and it is granted
    the write all the same. Neither side can commit then: the giver handed the
    file off, and the successor does not hold it."""
    giver, successor = uuid4(), uuid4()
    artifact = store.seed(MESIState.EXCLUSIVE, [giver])
    in_steps = replace(store, binding=_AsksInSteps)

    late = _SentLate(_Write(artifact, giver, if_unheld=False), held="set_agent_transient")
    assert _across(in_steps, late, _HandOff(artifact, giver, successor)) == (None, None)

    assert store.rows(artifact).states == {giver: "EXCLUSIVE"}
    with store.registry() as registry:
        service = CoordinatorService(registry)
        for agent, refusal in ((giver, GiverFenced), (successor, CommitNotAllowed)):
            assert _refusal(lambda who=agent: service.commit(agent_id=who, artifact_id=artifact, content="x")) is refusal
    assert store.rows(artifact).version == 1


@dataclass(frozen=True)
class _Read:
    """The other coordinator, which reads the artifact for ``agent``."""

    artifact: UUID
    agent: UUID

    def __call__(self, _ctx: Any, registry: PostgresArtifactRegistry) -> int:
        with registry.abort_guard():
            registry.set_agent_state(self.artifact, self.agent, MESIState.SHARED, trigger="fetch")
            return registry.get_artifact(self.artifact).version


def _a_write_with_a_reader(store: races.RaceStore) -> tuple[UUID, UUID, UUID]:
    """An artifact, the agent that holds it for writing, and one admitted to
    read version 1 while that write is in flight."""
    writer, reader = uuid4(), uuid4()
    artifact = store.seed(MESIState.EXCLUSIVE, [writer])
    with store.registry() as registry:
        registry.set_agent_state(artifact, reader, MESIState.SHARED, trigger="fetch")
    return artifact, writer, reader


_AT_ONCE = SimpleNamespace(delay=lambda: None)


def _in_turn(store: races.RaceStore, lock: races.Hold, calls: Sequence[Callable[..., Any]]) -> list[Any]:
    """What each call answered. The calls go to coordinators of their own, each
    sent once the one before it waits, and the first waits for ``lock``."""
    names = [f"turn{place}_{uuid4().hex[:12]}" for place in range(len(calls))]
    with ExitStack() as opened, ThreadPoolExecutor(len(calls)) as pool, store.owner(autocommit=False) as holder:
        registries = [opened.enter_context(store.registry(name)) for name in names]
        holder.execute(*lock)
        sent = []
        for place, (call, registry) in enumerate(zip(calls, registries, strict=True), start=1):
            sent.append(pool.submit(call, _AT_ONCE, registry))
            races.require_waiting_behind(store, holder, names[:place], sent[-1])
        holder.commit()
        return [answer.result() for answer in sent]


# What another coordinator does while a commit is on its way: the step, what it
# answers, and the state it leaves its own agent.
_OTHERS_STEPS = {
    "write": (partial(_Write, if_unheld=False), None, "EXCLUSIVE"),
    "read": (_Read, 2, "SHARED"),
}

# Where the commit waits when that step arrives: to end the reader, or to mark its
# writer. At each, a commit in several calls would let the step land in between.
_ARRIVES_AT = {"write": "reader", "read": "writer"}


@pytest.mark.parametrize("step", _OTHERS_STEPS)
def test_a_step_that_arrives_during_a_commit_waits_for_all_of_it(store: races.RaceStore, step: str) -> None:
    """The commit has written its version and waits for a row it has yet to
    change when the other step arrives. The step is made only after the whole
    commit, so what it took is still there at the end."""
    artifact, writer, reader = _a_write_with_a_reader(store)
    call, answer, state = _OTHERS_STEPS[step]
    other = uuid4()

    row = races.agent_row_of(store, artifact, reader if _ARRIVES_AT[step] == "reader" else writer)
    assert _in_turn(store, row, [_HeldCommit(artifact, writer), call(artifact, other)]) == [2, answer]

    rows = store.rows(artifact)
    assert (rows.version, rows.content_hash, rows.writer, rows.won_versions) == (2, "new", writer, [2])
    assert (rows.states[reader], rows.states[other]) == ("INVALID", state)


@pytest.mark.parametrize("step", _OTHERS_STEPS)
def test_a_commit_in_several_calls_ends_what_was_taken_after_its_version_landed(
    store: races.RaceStore, step: str
) -> None:
    """The control: the version has landed when the other step does, and the
    commit then ends every copy it finds. A writer that took the file loses it
    unasked, and a reader of the new version is told it is out of date."""
    artifact, writer, _ = _a_write_with_a_reader(store)
    call, answer, _ = _OTHERS_STEPS[step]
    other = uuid4()

    late = _SentLate(_HeldCommit(artifact, writer), held="get_state_map")
    told = _across(replace(store, binding=_AsksInSteps), late, call(artifact, other))

    assert told == (CommitUnconfirmed if step == "write" else 2, answer)
    assert (store.rows(artifact).version, store.rows(artifact).states[other]) == (2, "INVALID")
    with store.registry() as registry:
        assert _HeldCommit(artifact, other)(None, registry) is CommitNotAllowed


# What another writer did before a commit arrived, and what it left: the version
# and its own state.
_OTHER_WRITERS = {
    "took-it": (partial(_Write, if_unheld=False), 1, "EXCLUSIVE"),
    "committed": (_WriteAndCommit, 2, "MODIFIED"),
}


@pytest.mark.parametrize("before", _OTHER_WRITERS)
def test_a_commit_that_arrives_after_another_writer_is_refused_and_ends_nothing(
    store: races.RaceStore, before: str
) -> None:
    """The writer is told that it lost its grant, also when the version it
    read has moved as well."""
    artifact, writer, _ = _a_write_with_a_reader(store)
    call, version, state = _OTHER_WRITERS[before]
    other = uuid4()

    late = _SentLate(_HeldCommit(artifact, writer), held="commit_held")
    assert _across(store, late, call(artifact, other)) == (CommitNotAllowed, None)

    assert (store.rows(artifact).version, store.rows(artifact).states[other]) == (version, state)
    with store.registry() as registry:
        assert _HeldCommit(artifact, other)(None, registry) == version + 1


def test_a_commit_that_waited_for_another_writer_is_judged_after_it(store: races.RaceStore) -> None:
    """The commit is sent while its writer still holds the file, and waits
    behind the write that takes it away."""
    artifact, writer, _ = _a_write_with_a_reader(store)
    other = uuid4()

    calls = [_Write(artifact, other, if_unheld=False), _HeldCommit(artifact, writer)]
    assert _in_turn(store, races.anchor_of(store, artifact), calls) == [None, CommitNotAllowed]

    assert (store.rows(artifact).version, store.rows(artifact).states[other]) == (1, "EXCLUSIVE")


@pytest.mark.parametrize("read", [3, None], ids=["above", "none"])
def test_a_commit_from_a_version_the_store_never_had_is_refused(store: races.RaceStore, read: int | None) -> None:
    """The store is asked directly: the binding sends no commit without a
    version, and the coordinator reads the one it sends from the same store."""
    agent = uuid4()
    artifact = store.seed(MESIState.EXCLUSIVE, [agent])
    before = _besides_the_anchor(store)

    with store.owner() as conn:
        answer = conn.execute(
            f"SELECT outcome, current_version FROM {store.roles.schema}.commit_held("
            "%s, %s, %s, %s, %s, 'late', 1, %s, NULL, false)",
            (races.TENANT, artifact.hex, agent.hex, agent.hex, read, uuid4().hex),
        ).fetchone()

    assert answer == ("version_mismatch", 1)
    assert _besides_the_anchor(store) == before


def test_an_agents_second_commit_from_one_version_lands_once_it_is_sent_again(store: races.RaceStore) -> None:
    """Two commits of one agent read the same version, and the grant stands
    for both. The later one is told that the version moved and is not sent
    again for the agent. Its next commit needs no new read."""
    artifact, writer, _ = _a_write_with_a_reader(store)

    late = _SentLate(_HeldCommit(artifact, writer, "second"), held="commit_held")
    assert _across(store, late, _HeldCommit(artifact, writer, "first")) == ("commit_version_moved", 2)

    assert (store.rows(artifact).content_hash, store.rows(artifact).states[writer]) == ("first", "MODIFIED")
    with store.registry() as registry:
        assert _HeldCommit(artifact, writer, "second")(None, registry) == 3
    assert (store.rows(artifact).content_hash, store.rows(artifact).won_versions) == ("second", [2, 3])


# --- one write grant, whole or not at all -----------------------------------------------


def _besides_the_anchor(store: races.RaceStore) -> dict[str, list[str]]:
    return {table: rows for table, rows in store.everything().items() if table != "anchor"}


@pytest.mark.parametrize("refused_with", [GiverFenced, OtherHolder])
def test_a_refused_write_changes_nothing_but_the_anchors_count(
    store: races.RaceStore, refused_with: type[CoherenceError]
) -> None:
    giver, successor, reader, holder = (uuid4() for _ in range(4))
    artifact = store.seed(MESIState.SHARED, [giver, reader])
    with store.registry() as registry:
        service = CoordinatorService(registry)
        service.transfer(giver=giver, successor=successor, holders={artifact: giver}, successor_known=True)
        if refused_with is OtherHolder:
            service.write(agent_id=holder, artifact_id=artifact)
        writer = giver if refused_with is GiverFenced else reader
        before, counted = _besides_the_anchor(store), store.rows(artifact).anchor_writes

        assert _refusal(lambda: service.write(agent_id=writer, artifact_id=artifact, if_unheld=True)) is refused_with

    assert _besides_the_anchor(store) == before
    assert store.rows(artifact).anchor_writes == counted + 1


def test_a_write_cut_off_at_its_last_step_changes_nothing(store: races.RaceStore) -> None:
    """The label on the handoff record is the last thing a write sets. A call
    that cannot set it takes back the grant and every copy it ended."""
    giver, successor, holder = uuid4(), uuid4(), uuid4()
    artifact = store.seed(MESIState.SHARED, [giver])
    with store.registry(lock_timeout_ms=200) as registry, store.owner(autocommit=False) as blocker:
        service = CoordinatorService(registry)
        service.transfer(giver=giver, successor=successor, holders={artifact: giver}, successor_known=True)
        service.write(agent_id=holder, artifact_id=artifact)
        before = store.everything()
        blocker.execute(f"SELECT 1 FROM {store.roles.schema}.transfer_records FOR UPDATE")

        assert _refusal(lambda: service.write(agent_id=successor, artifact_id=artifact)) is CasRetryable
        blocker.rollback()
        assert store.everything() == before
        service.write(agent_id=successor, artifact_id=artifact)
    assert store.rows(artifact).states[successor] == "EXCLUSIVE"
    assert _handoff_label(store, artifact) == ("completed", None)


# --- one commit under a grant, whole or not at all ----------------------------------------


@pytest.mark.parametrize("blocked", ["reader", "writer"])
def test_a_commit_cut_off_after_its_version_was_written_changes_nothing(store: races.RaceStore, blocked: str) -> None:
    """The commit is cancelled where it waits to end the reader's copy, or once
    it has ended that copy and waits to mark its writer. It takes back the
    version with the rest, and the same commit lands when it is sent again."""
    artifact, writer, reader = _a_write_with_a_reader(store)
    before, name = store.everything(), f"cut_{artifact.hex[:12]}"
    with store.registry(name) as registry, ThreadPoolExecutor(1) as pool:
        with store.owner(autocommit=False) as holder:
            holder.execute(*races.agent_row_of(store, artifact, reader if blocked == "reader" else writer))
            commit = pool.submit(_HeldCommit(artifact, writer), None, registry)
            races.require_waiting_behind(store, holder, [name], commit)
            assert races.is_locked(store, races.version_row_of(store, artifact)), "it waits before its version"
            if blocked == "writer":
                assert races.is_locked(store, races.agent_row_of(store, artifact, reader)), "the copy has not ended"
            holder.execute("SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE application_name = %s", (name,))
            assert commit.result() == "57014"
        assert store.everything() == before
        assert _HeldCommit(artifact, writer)(None, registry) == 2
    assert store.rows(artifact).states == {writer: "MODIFIED", reader: "INVALID"}


# Each check of the commit, by its refusal. The setup leaves only that check to
# refuse the commit, and answers the version the commit names as the one read.


def _handed_off(store: races.RaceStore, artifact: UUID, agent: UUID) -> int:
    """The agent handed the file on, and holds it for writing all the same."""
    with store.registry() as registry:
        _HandOff(artifact, agent, uuid4())(None, registry)
        registry.set_agent_state(artifact, agent, MESIState.EXCLUSIVE, trigger="write")
    return 1


def _taken(store: races.RaceStore, artifact: UUID, agent: UUID) -> int:
    """Another agent took the file, and the agent has read it since."""
    with store.registry() as registry:
        CoordinatorService(registry).write(agent_id=uuid4(), artifact_id=artifact)
        return _Read(artifact, agent)(None, registry)


def _behind(store: races.RaceStore, artifact: UUID, _agent: UUID) -> int:
    """The generation moved past the agent's claim, whose row still stands."""
    with store.owner() as conn:
        conn.execute(
            f"UPDATE {store.roles.schema}.artifacts SET owner_generation = owner_generation + 1 "
            "WHERE artifact_id = %s", (artifact.hex,)
        )
    return 1


def _moved(store: races.RaceStore, artifact: UUID, agent: UUID) -> int:
    """The agent committed since it read the version, and another read it."""
    with store.registry() as registry:
        assert _HeldCommit(artifact, agent)(None, registry) == 2
        assert _Read(artifact, uuid4())(None, registry) == 2
    return 1


_CHECKS = {
    "handed_off": (_handed_off, GiverFenced),
    "not_held": (_taken, CommitNotAllowed),
    "stale_read_generation": (_behind, StaleReadGeneration),
    "version_mismatch": (_moved, CasRetryable),
}


@pytest.mark.parametrize("check", _CHECKS)
def test_each_check_of_a_commit_refuses_what_a_store_without_it_admits(store: races.RaceStore, check: str) -> None:
    """The refusal changes nothing, so the copy another agent holds stands."""
    set_up, refused_with = _CHECKS[check]
    artifact, agent, _ = _a_write_with_a_reader(store)
    request = HeldCommitRequest(
        artifact_id=artifact, agent_id=agent, identity=agent,
        expected_version=set_up(store, artifact, agent), content_hash="late",
    )
    before, held = _besides_the_anchor(store), store.rows(artifact)
    assert {"EXCLUSIVE", "SHARED"} & {state for who, state in held.states.items() if who != agent}
    with store.registry() as registry:
        with pytest.raises(refused_with):
            registry.commit_held(request)
        assert _besides_the_anchor(store) == before

        races.weaken_held_commit(store, check)
        registry.commit_held(request)
    landed = store.rows(artifact)
    assert (landed.version, landed.content_hash) == (held.version + 1, "late")
    assert landed.states == {**dict.fromkeys(held.states, "INVALID"), agent: "MODIFIED"}
