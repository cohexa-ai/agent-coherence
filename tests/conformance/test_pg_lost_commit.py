# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A commit whose answer the Postgres store sent, or would have sent, and nobody
received.

The link between the registry and the server is broken at a chosen request: after
the server did it, before it arrived, or while the server still works on it (see
:mod:`tests.conformance._pg_link`). The registry sees the same thing each time, a
connection that closed. It asks the store on a new one, and its caller gets the
answer of a commit that landed, the answer of the same commit sent again, or
:class:`~ccs.core.exceptions.CasIndeterminate` when the store could not say.

Whatever the caller is told is final. A test that holds the first request back,
and lets it reach the server after the caller has its answer, shows that it
changes nothing.

Everything runs in this process, through the shipped binding and as the
coordinator's own role. The tests need ``CCS_TEST_PG_DSN`` and the
``coherent-row`` extra.
"""

from __future__ import annotations

import random
import threading
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from typing import Any
from uuid import UUID, uuid4

import pytest

from ccs.coordinator.postgres import _lost_commit
from ccs.coordinator.postgres.registry import PostgresArtifactRegistry
from ccs.coordinator.registry_protocol import BasisMoved, HeldCommitRequest, WriteRequest
from ccs.coordinator.service import CoordinatorService
from ccs.core.exceptions import (
    CasIndeterminate,
    CasRetryable,
    CommitNotAllowed,
    EpochRefused,
    OccCallerTransientError,
)
from ccs.core.states import MESIState
from ccs.core.types import CommitAllEntry, ConflictDetail, EpochClaim, MultiCommitConflict
from tests.conformance import _pg_races as races
from tests.conformance._pg_link import FaultyLink, Loss, faulty_link

pytestmark = pytest.mark.real_substrate

_EACH_CALL = pytest.mark.parametrize("call", races.COMMIT_CALLS)
_CANCELLED = "CC011"
_ASKED = "cancel_commit"
# So long that no test runs into one of them on a slow machine. A test of a
# limit sets its own.
_NO_HURRY = {"lock_timeout_ms": 20_000, "statement_timeout_ms": 25_000, "lost_commit_timeout_ms": 30_000}


@pytest.fixture
def store() -> Iterator[races.RaceStore]:
    with races.race_store() as fresh:
        yield fresh


def _state_to_commit_from(call: str) -> MESIState:
    return MESIState.EXCLUSIVE if call == "commit_held" else MESIState.SHARED


def _commit_of_a_fresh_file(store: races.RaceStore, call: str) -> races.CommitCall:
    """A commit through ``call`` that wins when it is sent."""
    agent = uuid4()
    return races.CommitCall(call, store.seed(_state_to_commit_from(call), [agent]), agent)


@contextmanager
def _over_a_faulty_link(
    store: races.RaceStore, **config: int
) -> Iterator[tuple[PostgresArtifactRegistry, FaultyLink]]:
    with faulty_link(store) as (through, link), through.registry(**{**_NO_HURRY, **config}) as registry:
        yield registry, link


def _take_for_writing(registry: PostgresArtifactRegistry, artifact: UUID, agent: UUID) -> None:
    registry.acquire_write(WriteRequest(artifact_id=artifact, agent_id=agent, identity=agent))


def _peer_commits(store: races.RaceStore, artifact: UUID, times: int = 1) -> None:
    """Another agent takes the file for writing and commits it, ``times`` times."""
    peer = uuid4()
    with store.registry() as registry:
        for _ in range(times):
            version = registry.get_artifact(artifact).version
            _take_for_writing(registry, artifact, peer)
            races.CommitCall("commit_held", artifact, peer, version=version).send(registry)


# --- the store cancels a token -------------------------------------------------------------


def _raw(store: races.RaceStore, commit: races.CommitCall, token: str) -> races.Hold:
    """The commit's own statement, with a token the test knows."""
    sch, target = store.roles.schema, (races.TENANT, commit.artifact.hex, commit.agent.hex)
    if commit.call == "commit_held":
        return races.Hold(
            f"SELECT outcome FROM {sch}.commit_held(%s, %s, %s, %s, 1, 'new', NULL, %s, NULL, false)",
            (*target, commit.agent.hex, token),
        )
    if commit.call == "commit_all":
        return races.Hold(
            f"SELECT outcome FROM {sch}.commit_all(%s, %s, ARRAY[%s], ARRAY[1], ARRAY['new'], ARRAY[NULL::bigint], "
            "ARRAY[%s], ARRAY[false], NULL, false)",
            (races.TENANT, commit.agent.hex, commit.artifact.hex, token),
        )
    if commit.call == "commit_cas_if_basis":
        return races.Hold(
            f"SELECT outcome FROM {sch}.commit_cas_if_basis(%s, %s, %s, 1, 'new', %s, NULL, ARRAY[%s], ARRAY[1], "
            "NULL, false)",
            (*target, token, commit.artifact.hex),
        )
    return races.Hold(
        f"SELECT outcome FROM {sch}.commit_cas(%s, %s, %s, 1, 'new', %s, NULL, NULL, false)", (*target, token)
    )


def _cancel(store: races.RaceStore, artifact: UUID, token: str) -> races.Hold:
    return races.Hold(
        f"SELECT outcome, won_version FROM {store.roles.schema}.cancel_commit(%s, %s, %s)",
        (races.TENANT, artifact.hex, token),
    )


def _outcome(conn: Any, asked: races.Hold) -> Any:
    """What the store answered, or the SQLSTATE it refused with."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    try:
        return conn.execute(*asked).fetchone()
    except psycopg.Error as refused:
        return refused.sqlstate


@_EACH_CALL
def test_a_commit_that_landed_cannot_be_cancelled(store: races.RaceStore, call: str) -> None:
    commit, token = _commit_of_a_fresh_file(store, call), uuid4().hex
    with store.owner() as conn:
        assert _outcome(conn, _raw(store, commit, token)) == ("win",)
        landed = store.everything()
        asked = [_outcome(conn, _cancel(store, commit.artifact, token)) for _ in range(2)]
    assert asked == [("recorded", 2)] * 2
    assert store.everything() == landed


@_EACH_CALL
def test_a_cancelled_commit_never_lands(store: races.RaceStore, call: str) -> None:
    commit, token = _commit_of_a_fresh_file(store, call), uuid4().hex
    with store.owner() as conn:
        asked = [_outcome(conn, _cancel(store, commit.artifact, token)) for _ in range(2)]
        cancelled = store.everything()
        assert _outcome(conn, _raw(store, commit, token)) == _CANCELLED
        assert store.everything() == cancelled
        assert _outcome(conn, _raw(store, commit, uuid4().hex)) == ("win",)
    assert asked == [("cancelled", None)] * 2


_ROUNDS = 60


@_EACH_CALL
def test_a_commit_and_its_cancel_agree_on_what_happened(store: races.RaceStore, call: str) -> None:
    """Sent at the same moment from two connections, in either order: the store
    says recorded only for a commit that landed, and cancelled only for one that
    did not."""
    shifts = random.Random(76)
    ends: dict[tuple[Any, ...], int] = {}
    with store.owner() as committing, store.owner() as cancelling:
        for _ in range(_ROUNDS):
            commit, token = _commit_of_a_fresh_file(store, call), uuid4().hex
            told: dict[str, Any] = {}
            start = threading.Barrier(2)
            head_start = shifts.uniform(-0.0012, 0.0012)

            def send(
                conn: Any = committing, asked: races.Hold = _raw(store, commit, token), told: dict[str, Any] = told,
                start: threading.Barrier = start, wait: float = max(0.0, head_start),
            ) -> None:
                start.wait()
                time.sleep(wait)
                told["commit"] = _outcome(conn, asked)

            sender = threading.Thread(target=send)
            sender.start()
            start.wait()
            time.sleep(max(0.0, -head_start))
            told["cancel"] = _outcome(cancelling, _cancel(store, commit.artifact, token))
            sender.join(30)
            end = (told["commit"], told["cancel"], store.rows(commit.artifact).version)
            ends[end] = ends.get(end, 0) + 1
    assert set(ends) == {(("win",), ("recorded", 2), 2), (_CANCELLED, ("cancelled", None), 1)}, ends


def test_a_cancel_waits_for_a_removal_and_leaves_no_token_behind(store: races.RaceStore) -> None:
    commit = _commit_of_a_fresh_file(store, "commit_cas")
    with store.owner(autocommit=False) as removing, store.owner() as cancelling, ThreadPoolExecutor(1) as pool:
        removing.execute(
            f"SELECT {store.roles.schema}.remove_artifact(%s, %s)", (races.TENANT, commit.artifact.hex)
        )
        asked = pool.submit(_outcome, cancelling, _cancel(store, commit.artifact, uuid4().hex))
        _until(lambda: _is_waiting(store, cancelling.info.backend_pid))
        removing.commit()
        assert asked.result(30) == ("missing", None)
    assert store.everything()["commit_tokens"] == []


def test_a_cancel_is_durable_whatever_the_session_asks(store: races.RaceStore) -> None:
    commit = _commit_of_a_fresh_file(store, "commit_cas")
    with store.owner() as conn:
        conn.execute("SET synchronous_commit = off")
        with conn.transaction():
            assert _outcome(conn, _cancel(store, commit.artifact, uuid4().hex)) == ("cancelled", None)
            assert conn.execute("SELECT current_setting('synchronous_commit')").fetchone() == ("on",)
        assert conn.execute("SELECT current_setting('synchronous_commit')").fetchone() == ("off",)


def _until(is_so: Callable[[], bool], within_sec: float = 30.0) -> None:
    deadline = time.monotonic() + within_sec
    while not is_so():
        assert time.monotonic() < deadline, "it never came to that"
        time.sleep(0.005)


def _is_waiting(store: races.RaceStore, pid: int) -> bool:
    with store.owner() as conn:
        (waits,) = conn.execute("SELECT count(*) FROM pg_locks WHERE pid = %s AND NOT granted", (pid,)).fetchone()
    return waits > 0


# --- what the caller is told ---------------------------------------------------------------


@_EACH_CALL
def test_a_commit_that_landed_is_a_win_when_its_answer_is_lost(store: races.RaceStore, call: str) -> None:
    commit = _commit_of_a_fresh_file(store, call)
    with _over_a_faulty_link(store) as (registry, link):
        link.lose(call, Loss.ANSWER)
        assert commit.send(registry) == 2
    assert link.commits() == [call, _ASKED]
    rows = store.rows(commit.artifact)
    assert (rows.version, rows.won_versions, rows.token_is_current, rows.refusals) == (2, [2], True, {})
    assert rows.cancelled == 0


@_EACH_CALL
def test_landed_then_peer_wrote_on_top(store: races.RaceStore, call: str) -> None:
    """The caller won version 2, whatever was written since, and is not refused
    by its own commit or by the one after it."""
    commit = _commit_of_a_fresh_file(store, call)
    with _over_a_faulty_link(store) as (registry, link):
        link.lose(call, Loss.ANSWER, lambda: _peer_commits(store, commit.artifact))
        assert commit.send(registry) == 2
        assert registry.get_agent_state(commit.artifact, commit.agent) is MESIState.INVALID
    assert link.commits() == [call, _ASKED]
    assert store.rows(commit.artifact).won_versions == [2, 3]


@pytest.mark.parametrize("trigger", ["reclaim_heartbeat", "handoff"])
def test_a_commit_that_landed_is_a_win_after_its_grant_ended(store: races.RaceStore, trigger: str) -> None:
    commit = _commit_of_a_fresh_file(store, "commit_held")

    def end_the_grant() -> None:
        with store.registry() as other:
            other.set_agent_state(commit.artifact, commit.agent, MESIState.INVALID, trigger=trigger)

    with _over_a_faulty_link(store) as (registry, link):
        link.lose("commit_held", Loss.ANSWER, end_the_grant)
        assert commit.send(registry) == 2


@_EACH_CALL
def test_a_commit_that_never_arrived_is_sent_again_and_wins(store: races.RaceStore, call: str) -> None:
    commit = _commit_of_a_fresh_file(store, call)
    with _over_a_faulty_link(store) as (registry, link):
        link.lose(call, Loss.REQUEST)
        assert commit.send(registry) == 2
    assert link.commits() == [call, _ASKED, call]
    rows = store.rows(commit.artifact)
    assert (rows.won_versions, rows.cancelled) == ([2], 1)


@pytest.mark.parametrize("peer_commits", [1, 2])
@_EACH_CALL
def test_lost_race_after_unknown_is_typed_loss(store: races.RaceStore, call: str, peer_commits: int) -> None:
    """The refusal is the store's own, so it has everything that a refusal of a
    commit whose answer arrived has."""
    commit = _commit_of_a_fresh_file(store, call)
    with _over_a_faulty_link(store) as (registry, link):
        link.lose(call, Loss.REQUEST, lambda: _peer_commits(store, commit.artifact, peer_commits))
        told = _told(commit, registry)
        assert _told(commit, registry) == told
    assert link.commits() == [call, _ASKED, call, call]
    current = 1 + peer_commits
    if call == "commit_cas_if_basis":
        assert told == BasisMoved(moved={commit.artifact: current})
    elif call == "commit_held":
        assert told is CommitNotAllowed
    else:
        assert isinstance(told, ConflictDetail)
        assert (told.reason, told.current_version) == ("version_mismatch", current)
    assert store.rows(commit.artifact).content_hash == "new"
    assert store.rows(commit.artifact).writer != commit.agent


@_EACH_CALL
def test_a_commit_sent_again_names_the_epoch_its_caller_named(store: races.RaceStore, call: str) -> None:
    """The epoch is advanced while the answer is lost, and the registry reads the
    new number as it connects again."""
    commit = _commit_of_a_fresh_file(store, call)
    with store.registry() as other, _over_a_faulty_link(store) as (registry, link):
        named = replace(commit, claim=EpochClaim(registry.coordinator_epoch, required=True))
        link.lose(call, Loss.REQUEST, lambda: other.advance_epoch("a test"))
        try:
            refused = named.send(registry)
        except EpochRefused as raised:
            refused = raised
        assert refused.reason == "epoch_stale"
        assert registry.coordinator_epoch != named.claim.token
    assert link.commits() == [call, _ASKED, call]
    assert store.rows(commit.artifact).version == 1


def _told(commit: races.CommitCall, registry: PostgresArtifactRegistry) -> Any:
    """What the commit answered, or the type of the refusal it raised."""
    try:
        return commit.send(registry)
    except CommitNotAllowed as refused:
        return type(refused)


def test_a_basis_that_moved_while_the_answer_was_lost_is_named_in_full(store: races.RaceStore) -> None:
    commit = _commit_of_a_fresh_file(store, "commit_cas_if_basis")
    read, removed, unmoved = (store.seed() for _ in range(3))

    def move_the_basis() -> None:
        _peer_commits(store, read)
        with store.registry() as other:
            other.remove_artifact(removed)

    with _over_a_faulty_link(store) as (registry, link):
        link.lose("commit_cas_if_basis", Loss.REQUEST, move_the_basis)
        answer = registry.commit_cas_if_basis(
            {read: 1, removed: 1, unmoved: 1}, commit.artifact, commit.agent, expected_version=1, content_hash="new"
        )
    assert answer == BasisMoved(moved={read: 2, removed: None})
    assert store.rows(commit.artifact).version == 1


def test_a_batch_whose_answer_was_lost_lands_whole_or_not_at_all(store: races.RaceStore) -> None:
    agent, files = uuid4(), [store.seed() for _ in range(3)]
    batch = {artifact: CommitAllEntry(expected_version=1, content_hash="new") for artifact in files}
    with _over_a_faulty_link(store) as (registry, link):
        link.lose("commit_all", Loss.ANSWER)
        assert registry.commit_all(agent, batch).versions == dict.fromkeys(files, 2)
        following = {artifact: replace(entry, expected_version=2) for artifact, entry in batch.items()}
        link.lose("commit_all", Loss.REQUEST, lambda: _peer_commits(store, files[1]))
        refused = registry.commit_all(agent, following)
    assert isinstance(refused, MultiCommitConflict)
    assert [(artifact, detail.current_version) for artifact, detail in refused.per_artifact.items()] == [(files[1], 3)]
    assert [store.rows(artifact).version for artifact in files] == [2, 3, 2]


@_EACH_CALL
def test_a_win_that_was_lost_says_what_a_win_that_arrived_says(store: races.RaceStore, call: str) -> None:
    agent, readers = uuid4(), sorted((uuid4() for _ in range(3)), key=lambda reader: reader.hex)
    answers = []
    for loss in (None, Loss.ANSWER):
        for size in (None, 7):
            artifact = store.seed(_state_to_commit_from(call), [agent])
            with _over_a_faulty_link(store) as (registry, link):
                for reader in readers:
                    registry.set_agent_state(artifact, reader, MESIState.SHARED, trigger="fetch")
                if loss:
                    link.lose(call, loss)
                answers.append(_anonymous(races.CommitCall(call, artifact, agent, size=size).answer(registry), artifact))
    assert answers[:2] == answers[2:]
    assert all(str(reader) in str(answer) for reader in readers for answer in answers)


@_EACH_CALL
def test_a_late_win_names_neither_its_committer_nor_a_later_size(store: races.RaceStore, call: str) -> None:
    """Another agent took the file and committed it since, which ended the
    committer's own copy."""
    commit, peer = _commit_of_a_fresh_file(store, call), uuid4()

    def write_on_top() -> None:
        with store.registry() as other:
            _take_for_writing(other, commit.artifact, peer)
            other.commit_held(
                HeldCommitRequest(
                    artifact_id=commit.artifact, agent_id=peer, identity=peer,
                    expected_version=2, content_hash="newer", size_tokens=99,
                )
            )

    with _over_a_faulty_link(store) as (registry, link):
        link.lose(call, Loss.ANSWER, write_on_top)
        answer = str(commit.answer(registry))
    assert str(commit.agent) not in answer
    assert "size_tokens=99" not in answer


def _anonymous(answer: Any, artifact: UUID) -> str:
    return repr(answer).replace(str(artifact), "the file").replace(artifact.hex, "the file")


# --- the first attempt is over -------------------------------------------------------------


@_EACH_CALL
def test_a_commit_that_arrives_after_the_answer_lands_nothing(store: races.RaceStore, call: str) -> None:
    """The second attempt is refused for another agent's write grant, and by the
    time the first one arrives that grant is gone: nothing but its cancel stands
    in its way."""
    commit, peer = _commit_of_a_fresh_file(store, call), uuid4()
    with store.registry() as other, _over_a_faulty_link(store) as (registry, link):
        link.lose(call, Loss.LATE, lambda: _take_for_writing(other, commit.artifact, peer))
        assert _told(commit, registry) != 2
        other.set_agent_state(commit.artifact, peer, MESIState.SHARED, trigger="fetch")
        if call == "commit_held":
            _take_for_writing(other, commit.artifact, commit.agent)
        answered = store.everything()
        assert _CANCELLED.encode() in link.deliver()
        assert store.everything() == answered
        assert commit.send(other) == 2
    assert link.commits() == [call, _ASKED, call]


@_EACH_CALL
def test_a_commit_that_arrives_after_the_next_one_won_lands_nothing(store: races.RaceStore, call: str) -> None:
    """It is off an old version by then. The store refuses it for that, and
    counts it where it counts any such refusal, before it looks at the token."""
    commit = _commit_of_a_fresh_file(store, call)
    with _over_a_faulty_link(store) as (registry, link):
        link.lose(call, Loss.LATE)
        assert commit.send(registry) == 2
        answered = store.rows(commit.artifact)
        assert _CANCELLED.encode() not in link.deliver()
    counted = {(commit.agent, "version_mismatch"): 1} if call in ("commit_cas", "commit_all") else {}
    after = store.rows(commit.artifact)
    assert after == answered._replace(refusals=counted, anchor_writes=after.anchor_writes)


@_EACH_CALL
def test_a_commit_still_waiting_on_the_server_is_cancelled_at_once(store: races.RaceStore, call: str) -> None:
    """The first attempt waits behind another transaction, on a server that goes
    on with it. The cancel waits for neither, and the second attempt gets the
    version."""
    commit = _commit_of_a_fresh_file(store, call)
    others_write = races.Hold(
        f"UPDATE {store.roles.schema}.anchor SET forced_writes = forced_writes WHERE artifact_id = %s",
        (commit.artifact.hex,),
    )
    with store.owner(autocommit=False) as holder, _over_a_faulty_link(store) as (registry, link):
        holder.execute(*others_write)
        link.lose(call, Loss.LINK, lambda: _until(lambda: _waiting_calls(store, call) == 1))
        with ThreadPoolExecutor(1) as pool:
            sent = pool.submit(commit.send, registry)
            _until(lambda: _waiting_calls(store, call) == 2)
            holder.commit()
            assert sent.result(30) == 2
        assert _CANCELLED.encode() in link.answer_nobody_read()
    assert link.commits() == [call, _ASKED, call]
    rows = store.rows(commit.artifact)
    assert (rows.won_versions, rows.cancelled) == ([2], 1)


@_EACH_CALL
def test_a_commit_about_to_land_is_waited_for(store: races.RaceStore, call: str) -> None:
    """The first attempt has written its version and its token, and waits to end
    a reader's copy."""
    commit, reader = _commit_of_a_fresh_file(store, call), uuid4()
    with store.registry() as other:
        other.set_agent_state(commit.artifact, reader, MESIState.SHARED, trigger="fetch")
    with store.owner(autocommit=False) as holder:
        holder.execute(*races.agent_row_of(store, commit.artifact, reader))
        with _over_a_faulty_link(store) as (registry, link):
            link.lose(call, Loss.LINK, lambda: _until(lambda: _waiting_calls(store, call) == 1))
            with ThreadPoolExecutor(1) as pool:
                sent = pool.submit(commit.send, registry)
                _until(lambda: _waiting_calls(store, _ASKED) == 1)
                holder.commit()
                assert sent.result(30) == 2
    assert link.commits() == [call, _ASKED]
    assert store.rows(commit.artifact).states[reader] == "INVALID"


def _waiting_calls(store: races.RaceStore, function: str) -> int:
    """How many connections of the store's role wait for a lock in a call of ``function``."""
    with store.owner() as conn:
        (count,) = conn.execute(
            "SELECT count(*) FROM pg_stat_activity WHERE usename = %s AND wait_event_type = 'Lock' AND query LIKE %s",
            (store.roles.app_role, f"%.{function}(%"),
        ).fetchone()
    return count


def test_another_call_waits_until_the_lost_commit_is_decided(store: races.RaceStore) -> None:
    """It would otherwise read the version from before the commit, or send its
    own statement on the connection the cancel has just opened."""
    commit, reads = _commit_of_a_fresh_file(store, "commit_cas"), []
    with ThreadPoolExecutor(1) as pool, _over_a_faulty_link(store) as (registry, link):

        def read_meanwhile() -> None:
            reads.append(pool.submit(registry.get_artifact, commit.artifact))
            time.sleep(0.1)  # let it reach the registry's lock

        link.lose("commit_cas", Loss.REQUEST, read_meanwhile)
        assert commit.send(registry) == 2
        assert reads[0].result(30).version == 2


@_EACH_CALL
def test_every_answer_on_the_way_may_be_lost(store: races.RaceStore, call: str) -> None:
    commit = _commit_of_a_fresh_file(store, call)
    with _over_a_faulty_link(store) as (registry, link):
        link.lose(call, Loss.REQUEST)
        link.lose(_ASKED, Loss.ANSWER)
        link.lose(_ASKED, Loss.REQUEST)
        link.lose(call, Loss.ANSWER)
        assert commit.send(registry) == 2
    assert link.commits() == [call, _ASKED, _ASKED, _ASKED, call, _ASKED]
    rows = store.rows(commit.artifact)
    assert (rows.won_versions, rows.cancelled) == ([2], 1)


def test_a_commit_refused_as_cancelled_on_a_live_link_says_that_nothing_landed(
    store: races.RaceStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    commit, token = _commit_of_a_fresh_file(store, "commit_cas"), uuid4()
    with store.owner() as conn:
        assert _outcome(conn, _cancel(store, commit.artifact, token.hex)) == ("cancelled", None)
    monkeypatch.setattr(_lost_commit, "uuid4", lambda: token)
    with store.registry() as registry, pytest.raises(CasRetryable) as refused:
        commit.send(registry)
    assert (refused.value.artifact_id, refused.value.cause) == (commit.artifact, "commit_cancelled")
    assert store.rows(commit.artifact).version == 1


# --- the store cannot say ------------------------------------------------------------------


@_EACH_CALL
def test_reread_failure_surfaces_typed_unavailable_not_deny_not_spin(store: races.RaceStore, call: str) -> None:
    commit = _commit_of_a_fresh_file(store, call)
    with _over_a_faulty_link(store, lost_commit_timeout_ms=500) as (registry, link):
        link.lose(call, Loss.ANSWER, link.refuse)
        started, before = time.monotonic(), link.connections
        with pytest.raises(CasIndeterminate) as unknown:
            commit.send(registry)
        assert 0.5 <= time.monotonic() - started < 4
    assert unknown.value.cause == "connection_lost"
    assert 2 <= link.connections - before <= 10


def _hold_the_file(store: races.RaceStore, holder: Any, artifact: UUID) -> Callable[[], None]:
    """Makes the next cancel wait until ``holder`` commits."""
    return lambda: holder.execute(*races.anchor_of(store, artifact))


def test_a_busy_store_is_asked_no_longer_than_the_time_and_one_step(store: races.RaceStore) -> None:
    """How long the registry's lock is held after an answer was lost."""
    commit = _commit_of_a_fresh_file(store, "commit_cas")
    with store.owner(autocommit=False) as holder:
        with _over_a_faulty_link(store, lost_commit_timeout_ms=600, lock_timeout_ms=400) as (registry, link):
            link.lose("commit_cas", Loss.REQUEST, _hold_the_file(store, holder, commit.artifact))
            started = time.monotonic()
            with pytest.raises(CasIndeterminate):
                commit.send(registry)
            assert 0.6 <= time.monotonic() - started < 0.6 + 0.4 + 3
    assert set(link.commits()[1:]) == {_ASKED}


def test_a_commit_cancelled_when_the_time_is_over_is_not_sent_again(store: races.RaceStore) -> None:
    commit = _commit_of_a_fresh_file(store, "commit_cas")
    with store.owner(autocommit=False) as holder, ThreadPoolExecutor(1) as pool:
        with _over_a_faulty_link(store, lost_commit_timeout_ms=2000) as (registry, link):
            link.lose("commit_cas", Loss.REQUEST, _hold_the_file(store, holder, commit.artifact))
            sent = pool.submit(commit.send, registry)
            _until(lambda: _waiting_calls(store, _ASKED) == 1)
            time.sleep(2.1)
            holder.commit()
            with pytest.raises(CasRetryable) as told:
                sent.result(30)
    assert (told.value.cause, link.commits()) == ("commit_cancelled", ["commit_cas", _ASKED])
    assert store.rows(commit.artifact).version == 1


def test_the_time_is_counted_from_the_first_lost_answer(store: races.RaceStore) -> None:
    """The second answer is lost when most of the time is gone, and the store
    cannot be reached from then on."""
    commit = _commit_of_a_fresh_file(store, "commit_cas")
    with store.owner(autocommit=False) as holder, ThreadPoolExecutor(1) as pool:
        with _over_a_faulty_link(store, lost_commit_timeout_ms=4000) as (registry, link):
            link.lose("commit_cas", Loss.REQUEST, _hold_the_file(store, holder, commit.artifact))
            link.lose("commit_cas", Loss.ANSWER, link.refuse)
            started = time.monotonic()
            sent = pool.submit(commit.send, registry)
            _until(lambda: _waiting_calls(store, _ASKED) == 1)
            time.sleep(max(0.0, started + 2.5 - time.monotonic()))
            holder.commit()
            with pytest.raises(CasIndeterminate):
                sent.result(30)
            assert 4 <= time.monotonic() - started < 2.5 + 4
    assert link.commits() == ["commit_cas", _ASKED, "commit_cas"]


def test_a_server_that_accepts_and_says_nothing_is_waited_for_once(store: races.RaceStore) -> None:
    """The one connect that is open when the time ends has two seconds, the
    least the driver gives one, whatever the config allows a connect."""
    commit = _commit_of_a_fresh_file(store, "commit_cas")
    with _over_a_faulty_link(store, lost_commit_timeout_ms=300, connect_timeout_s=60) as (registry, link):
        link.lose("commit_cas", Loss.ANSWER, link.go_silent)
        started = time.monotonic()
        with pytest.raises(CasIndeterminate):
            commit.send(registry)
        assert 1.5 <= time.monotonic() - started < 0.3 + 2 + 3
    assert link.connections == 2


@pytest.mark.parametrize(
    "changed",
    [
        "UPDATE {sch}.coordinator_epochs SET epoch = 1",
        "UPDATE {sch}.artifacts SET commit_token = gen_random_uuid()::text WHERE tenant_id = '__ccs_store__'",
        "DROP FUNCTION {sch}.cancel_commit(text, text, text)",
    ],
    ids=["an-older-epoch", "another-store", "a-store-without-the-call"],
)
def test_a_store_the_registry_does_not_accept_is_not_believed(store: races.RaceStore, changed: str) -> None:
    """It is asked once, and the caller hears of the lost answer, not of this."""

    def change() -> None:
        with store.owner() as conn:
            conn.execute(changed.format(sch=store.roles.schema))

    commit = _commit_of_a_fresh_file(store, "commit_cas")
    with _over_a_faulty_link(store) as (registry, link):
        link.lose("commit_cas", Loss.ANSWER, change)
        with pytest.raises(CasIndeterminate) as unknown:
            commit.send(registry)
    assert unknown.value.artifact_id == commit.artifact
    assert (link.commits(), link.connections) == (["commit_cas"], 2)


@_EACH_CALL
def test_a_file_removed_since_leaves_the_outcome_unknown(store: races.RaceStore, call: str) -> None:
    commit = _commit_of_a_fresh_file(store, call)

    def remove() -> None:
        with store.registry() as other:
            other.remove_artifact(commit.artifact)

    with _over_a_faulty_link(store) as (registry, link):
        link.lose(call, Loss.ANSWER, remove)
        with pytest.raises(CasIndeterminate):
            commit.send(registry)
    assert link.commits() == [call, _ASKED]
    assert store.everything()["commit_tokens"] == []


def test_a_batch_of_which_a_file_was_removed_since_leaves_the_outcome_unknown(store: races.RaceStore) -> None:
    """The store says that the batch landed, but no longer what it did to the
    second file."""
    agent, files = uuid4(), [store.seed() for _ in range(2)]
    batch = {artifact: CommitAllEntry(expected_version=1, content_hash="new") for artifact in files}
    with store.registry() as other, _over_a_faulty_link(store) as (registry, link):
        link.lose("commit_all", Loss.ANSWER, lambda: other.remove_artifact(files[1]))
        with pytest.raises(CasIndeterminate):
            registry.commit_all(agent, batch)
    assert link.commits() == ["commit_all", _ASKED]


# --- the caller has given up ---------------------------------------------------------------


@_EACH_CALL
def test_nothing_is_sent_again_after_the_caller_gave_up(store: races.RaceStore, call: str) -> None:
    commit, abort = _commit_of_a_fresh_file(store, call), threading.Event()
    with _over_a_faulty_link(store) as (registry, link):
        link.lose(call, Loss.REQUEST, abort.set)
        with registry.abort_guard(abort), registry.abort_guard(), pytest.raises(CasRetryable) as told:
            commit.send(registry)
        assert (told.value.cause, link.commits()) == ("commit_cancelled", [call, _ASKED])
        assert store.rows(commit.artifact).version == 1
        link.lose(call, Loss.REQUEST)
        assert commit.send(registry) == 2


def test_a_commit_that_landed_is_a_win_after_the_caller_gave_up(store: races.RaceStore) -> None:
    commit, abort = _commit_of_a_fresh_file(store, "commit_cas"), threading.Event()
    with _over_a_faulty_link(store) as (registry, link):
        link.lose("commit_cas", Loss.ANSWER, abort.set)
        with registry.abort_guard(abort):
            assert commit.send(registry) == 2


# --- through the coordinator's service -----------------------------------------------------


@pytest.mark.parametrize("call", ["commit_cas", "commit_held"])
def test_a_late_win_does_not_make_the_committer_current_again(store: races.RaceStore, call: str) -> None:
    """It won version 2 and another agent has written version 3 since. What the
    service does after the win leaves its copy ended, last seen at version 2, so
    its next read is told so and its next commit is refused."""
    commit = _commit_of_a_fresh_file(store, call)
    target = {"agent_id": commit.agent, "artifact_id": commit.artifact}
    with _over_a_faulty_link(store) as (registry, link):
        service = CoordinatorService(registry)
        link.lose(call, Loss.ANSWER, lambda: _peer_commits(store, commit.artifact))
        if call == "commit_held":
            won, _ = service.commit(**target, content="", content_hash="new")
        else:
            won, _ = service.commit_cas(**target, expected_version=1, content_hash="new")
        assert won.version == 2

        assert registry.get_artifact(commit.artifact).version == 3
        assert registry.get_agent_state(commit.artifact, commit.agent) is MESIState.INVALID
        assert registry.last_observed_version_for(commit.artifact, commit.agent) == 2
        with pytest.raises(CommitNotAllowed):
            service.commit(**target, content="", content_hash="newer")
        with pytest.raises(OccCallerTransientError):
            service.commit_cas(**target, expected_version=2, content_hash="newer")
        # And with the mark gone that the write left on the copy it ended.
        registry.clear_agent_transient(commit.artifact, commit.agent)
        refused = service.commit_cas(**target, expected_version=2, content_hash="newer")
        assert (refused.reason, refused.current_version) == ("version_mismatch", 3)
    assert store.rows(commit.artifact).version == 3
