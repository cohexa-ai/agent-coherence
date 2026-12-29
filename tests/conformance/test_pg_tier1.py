# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Races between processes on the Postgres store, through its binding.

In a race every contender is a process with its own registry, bound as the
coordinator's own role, and the server shows all of them waiting before any may
go on. Two groups differ. The timeout tests make their one commit in this
process. The tests with two coordinators run each in a process of its own and
order their steps with a barrier.

The scenarios both registries share run in ``tests/coordinator/test_registry_parity.py``;
there the two writers of a race are threads of one process, each with a
registry of its own. Here each is a process.

The tests need ``CCS_TEST_PG_DSN`` and the ``coherent-row`` extra.
"""

from __future__ import annotations

import os
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from typing import Any, NamedTuple
from uuid import UUID, uuid4

import pytest

from ccs.coordinator.postgres.registry import PostgresArtifactRegistry
from ccs.coordinator.service import CoordinatorService
from ccs.core.exceptions import (
    CasRetryable,
    CoherenceError,
    CommitNotAllowed,
    CommitUnconfirmed,
    GiverFenced,
    OtherHolder,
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
# A commit under a write grant is several calls. The persist writes the new
# version, and the promotion, a later one, marks its writer MODIFIED. Once another
# writer has taken the grant, the store refuses whichever has not been made.


def _refusal(call: Callable[[], object]) -> type[Exception] | None:
    """The type a call was refused with, or None when it was admitted."""
    try:
        call()
    except CoherenceError as refused:
        return type(refused)
    return None


class _Late(NamedTuple):
    """The call that comes too late, how the store refuses it, and the
    versions that landed once the next writer has committed too."""

    call: str
    refused_with: type[Exception]
    won_versions: list[int]


_PERSIST = _Late("set_artifact_and_content", CommitNotAllowed, [2])
_PROMOTION = _Late("set_agent_state", CommitUnconfirmed, [2, 3])


@dataclass(frozen=True)
class _LateCall:
    """One call of the agent's commit of version 2, sent as the coordinator
    sends it. The content hash is the agent's own id."""

    artifact: UUID
    agent: UUID
    call: str

    def __call__(self, ctx: Any, registry: PostgresArtifactRegistry) -> type[Exception] | None:
        send = self._persist if self.call == _PERSIST.call else self._promote
        return _refusal(lambda: send(registry))

    def _persist(self, registry: PostgresArtifactRegistry) -> None:
        landing = Artifact(id=self.artifact, name=f"{self.artifact.hex}.md", version=2, content_hash=self.agent.hex)
        registry.set_artifact_and_content(
            self.artifact, landing, "", last_writer=self.agent, fence_agent_id=self.agent
        )

    def _promote(self, registry: PostgresArtifactRegistry) -> None:
        registry.set_agent_state(self.artifact, self.agent, MESIState.MODIFIED, trigger="commit")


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
            assert _LateCall(artifact, preempted, _PERSIST.call)(None, registry) is None
        taken = races.write_grant_taken_from(store, artifact, preempted)
        (answer,) = races.race_behind(store, taken, [_LateCall(artifact, preempted, late.call)])
        _write_and_commit(CoordinatorService(registry), artifact, following)

    assert answer.value is late.refused_with
    _expect_the_next_writers_commit(store.rows(artifact), (preempted, following), late.won_versions)


# --- two coordinators on one tenant -----------------------------------------------------
#
# More than one coordinator per tenant is not supported. The two tests below
# record what happens today when there are two, so that a change is noticed.
# They promise nothing.


@dataclass(frozen=True)
class _Coordinator:
    """One coordinator service in a process of its own, and the agent it
    writes for. Each answers how its commit ended and how a further
    ``write(if_unheld=True)`` did, once nothing is forced any more."""

    artifact: UUID
    agent: UUID

    def _write(self, service: CoordinatorService) -> None:
        service.write(agent_id=self.agent, artifact_id=self.artifact, if_unheld=True)

    def _commit_and_write_again(self, ctx: Any, service: CoordinatorService) -> tuple:
        ctx.barrier_wait()
        committed = _refusal(lambda: service.commit(agent_id=self.agent, artifact_id=self.artifact, content="new"))
        ctx.barrier_wait()
        return committed, _refusal(lambda: self._write(service))


@dataclass(frozen=True)
class _Interrupted(_Coordinator):
    """Its ``check`` passes, and the other coordinator's whole step lands
    before the write goes on to its grant."""

    check: str

    def __call__(self, ctx: Any, registry: PostgresArtifactRegistry) -> tuple:
        service = CoordinatorService(registry)
        check = getattr(service, self.check)

        def pass_then_wait(*args: UUID) -> None:
            check(*args)
            ctx.barrier_wait()
            ctx.barrier_wait()

        setattr(service, self.check, pass_then_wait)
        self._write(service)
        setattr(service, self.check, check)
        return self._commit_and_write_again(ctx, service)


@dataclass(frozen=True)
class _InBetween(_Coordinator):
    """Its whole step runs inside the other's: a write of its own, or taking
    the artifact over from ``giver``."""

    giver: UUID | None = None

    def __call__(self, ctx: Any, registry: PostgresArtifactRegistry) -> tuple:
        service = CoordinatorService(registry)
        ctx.barrier_wait()
        if self.giver is None:
            self._write(service)
        else:
            (outcome,) = service.transfer(
                giver=self.giver, successor=self.agent, holders={self.artifact: self.giver}, successor_known=True
            )
            assert outcome.transferred, outcome
        ctx.barrier_wait()
        return self._commit_and_write_again(ctx, service)


def _two_coordinators(store: races.RaceStore, *coordinators: _Coordinator) -> list[tuple]:
    answers = races.run([
        ContenderSpec(races.contend, (store.opener(), coordinator)) for coordinator in coordinators
    ])
    return [answer.value for answer in answers]


def test_two_coordinators_can_both_be_told_a_file_is_free(store: races.RaceStore) -> None:
    """Today, and in a setup that is not supported: a coordinator checks that
    nobody holds the file, a second one admits its own writer, and the first
    admits one too. The one admitted last keeps the grant. The other finds out
    at its commit, which lands nothing."""
    artifact, first, second = store.seed(), uuid4(), uuid4()

    ended = _two_coordinators(
        store, _Interrupted(artifact, first, "_refuse_other_holder"), _InBetween(artifact, second)
    )

    assert ended == [(None, None), (CommitNotAllowed, OtherHolder)]
    rows = store.rows(artifact)
    assert (rows.version, rows.writer, rows.won_versions) == (2, first, [2])
    assert rows.states[second] == "INVALID"


def test_a_handoff_through_a_second_coordinator_can_meet_the_givers_write(store: races.RaceStore) -> None:
    """Today, and in a setup that is not supported: a coordinator checks that
    the agent handed nothing off, the agent's handoff lands through a second
    one, and the first admits the agent's write all the same. Neither side can
    commit then, until that write grant ends."""
    giver, successor = uuid4(), uuid4()
    artifact = store.seed(MESIState.EXCLUSIVE, [giver])

    ended = _two_coordinators(
        store,
        _Interrupted(artifact, giver, "_refuse_bucket_giver"),
        _InBetween(artifact, successor, giver=giver),
    )

    assert ended == [(GiverFenced, GiverFenced), (CommitNotAllowed, OtherHolder)]
    rows = store.rows(artifact)
    assert (rows.version, rows.content_hash, rows.won_versions) == (1, races.SEED_HASH, [])
    assert rows.states == {giver: "EXCLUSIVE"}
    with store.registry() as registry:
        record, _ = registry.get_transfer_record(artifact)
    assert (record.giver, record.successor, record.status) == (giver, successor, "overtaken")
