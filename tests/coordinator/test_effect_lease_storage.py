# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What a leased effect key keeps on disk, and what a store answers when a
commit raised, when it was reopened, closed, or opened without its lock.

The rule under test everywhere: an end this process does not know is never an
expired one. A lease the store cannot answer for is not confirmed, or it runs
one full length from when it is next asked about.
"""

from __future__ import annotations

import hashlib
import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

import pytest

from ccs.coordinator.sqlite_registry import ReadOnlyMutationError, SqliteArtifactRegistry
from ccs.core.exceptions import (
    EFFECT_ALREADY_SETTLED_REASON,
    EFFECT_ATTEMPT_REPLACED_REASON,
    EFFECT_NOT_OWNER_REASON,
    EFFECT_OWNER_LIVE_REASON,
    EffectLeaseUnsupported,
)
from ccs.core.types import (
    EFFECT_STATE_CONFIRMED,
    EFFECT_STATE_UNKNOWN,
    EffectLeaseNotConfirmed,
    EffectLeaseRenewed,
    EffectSettled,
    EffectTakenOver,
)
from tests.effect_lease_helpers import (
    KEY,
    NOT_AN_ATTEMPT,
    OTHER,
    OWNER,
    TAKER,
    TTL,
    Clock,
    begin_leased,
    begin_plain,
    leased,
    settle_attempt,
    settle_plain,
    taken_over,
    use_clock,
)

_LEASE_COLUMNS = "lease_attempt_sha256, lease_holder, lease_takeovers, lease_seconds"


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "leases.db"


@pytest.fixture
def store(path: Path, clock: Clock) -> Iterator[SqliteArtifactRegistry]:
    with SqliteArtifactRegistry(path) as registry:
        yield use_clock(registry, clock)


class _FaultyConnection:
    """The store's connection, with some statements made to fail: ``before``
    raises instead of running the statement, ``after`` once it has run."""

    def __init__(self, inner: sqlite3.Connection, before: set[str], after: set[str]) -> None:
        self.inner, self.before, self.after = inner, before, after
        self.statements: list[str] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    def execute(self, statement: str, *parameters: Any) -> Any:
        self.statements.append(statement)
        if statement in self.before:
            raise sqlite3.OperationalError(f"{statement} did not run")
        result = self.inner.execute(statement, *parameters)
        if statement in self.after:
            raise sqlite3.OperationalError(f"{statement} ran, and its answer was lost")
        return result


@contextmanager
def _failing(registry: Any, *, before: tuple[str, ...] = (), after: tuple[str, ...] = ()) -> Iterator[Any]:
    """While open, the named statements of ``registry`` fail."""
    real = registry._conn  # noqa: SLF001 -- the fault is below the public surface
    faulty = _FaultyConnection(real, set(before), set(after))
    registry._conn = faulty  # noqa: SLF001
    try:
        yield faulty
    finally:
        registry._conn = real  # noqa: SLF001


_LANDED = {"after": ("COMMIT",)}
_NOT_LANDED = {"before": ("COMMIT",)}
_LEFT_OPEN = {"before": ("COMMIT", "ROLLBACK")}


def _lease_columns(registry: Any, key: str = KEY) -> tuple[Any, ...]:
    return tuple(
        registry._conn.execute(  # noqa: SLF001
            f"SELECT {_LEASE_COLUMNS} FROM effect_records WHERE key = ?", (key,)
        ).fetchone()
    )


class TestRow:
    def test_a_leased_key_keeps_its_holder_and_never_the_attempt_id(self, store, path, clock) -> None:
        first = leased(store)
        assert _lease_columns(store) == (hashlib.sha256(first.attempt_id.encode()).hexdigest(), OWNER.hex, 0, TTL)
        clock.now += 31
        second = taken_over(store)
        assert _lease_columns(store) == (hashlib.sha256(second.attempt_id.encode()).hexdigest(), TAKER.hex, 1, TTL)
        settle_attempt(store, second.attempt_id)
        assert _lease_columns(store)[1:] == (TAKER.hex, 1, TTL), "a settled key stays leased"

        store.close()
        files = [file.read_bytes() for file in path.parent.iterdir()]
        assert files and not any(
            attempt.attempt_id.encode() in content for attempt in (first, second) for content in files
        )

    def test_a_key_without_a_lease_keeps_none(self, store) -> None:
        begin_plain(store)
        assert _lease_columns(store) == (None, None, None, None)
        settle_plain(store)
        assert _lease_columns(store) == (None, None, None, None)


class TestRestart:
    def test_the_holder_keeps_its_key_over_a_restart(self, path, clock) -> None:
        with SqliteArtifactRegistry(path) as registry:
            former = leased(use_clock(registry, clock))
            clock.now += 31
            attempt = taken_over(registry)
        clock.now += 300
        with SqliteArtifactRegistry(path) as registry:
            use_clock(registry, clock).serve_effect_leases()
            refused = registry.effect_takeover(KEY, taker=OTHER)
            assert (refused.reason, refused.lease_remaining) == (EFFECT_OWNER_LIVE_REASON, TTL)
            assert registry.effect_renew(KEY, attempt_id=former.attempt_id).reason == EFFECT_ATTEMPT_REPLACED_REASON
            assert registry.effect_renew(KEY, attempt_id=attempt.attempt_id) == EffectLeaseRenewed(TTL)
            assert isinstance(settle_attempt(registry, attempt.attempt_id), EffectSettled)

    def test_a_dead_holders_key_is_free_one_full_lease_after_the_restart(self, path, clock) -> None:
        with SqliteArtifactRegistry(path) as registry:
            leased(use_clock(registry, clock))
        with SqliteArtifactRegistry(path) as registry:
            use_clock(registry, clock).serve_effect_leases()
            clock.now += 29.5
            assert registry.effect_takeover(KEY, taker=TAKER).lease_remaining == 0.5
            clock.now += 0.5
            assert taken_over(registry).token == 1


class TestSettleThatRaised:
    def test_when_it_landed_the_next_renewal_says_settled(self, store) -> None:
        attempt = leased(store)
        with _failing(store, **_LANDED), pytest.raises(sqlite3.OperationalError):
            settle_attempt(store, attempt.attempt_id)
        assert store.effect_renew(KEY, attempt_id=attempt.attempt_id).reason == EFFECT_ALREADY_SETTLED_REASON
        assert store.get_effect_record(KEY).state == EFFECT_STATE_CONFIRMED

    def test_when_it_did_not_land_the_holder_goes_on(self, store) -> None:
        attempt = leased(store)
        with _failing(store, **_NOT_LANDED), pytest.raises(sqlite3.OperationalError):
            settle_attempt(store, attempt.attempt_id)
        assert store.effect_renew(KEY, attempt_id=attempt.attempt_id) == EffectLeaseRenewed(TTL)
        assert isinstance(settle_attempt(store, attempt.attempt_id), EffectSettled)

    def test_a_takeover_after_it_meets_one_full_lease(self, store, clock) -> None:
        """The lease this process forgot is not an expired one."""
        attempt = leased(store)
        clock.now += 29
        with _failing(store, **_NOT_LANDED), pytest.raises(sqlite3.OperationalError):
            settle_attempt(store, attempt.attempt_id)
        clock.now += 29
        assert store.effect_takeover(KEY, taker=TAKER).lease_remaining == TTL
        clock.now += 30
        assert isinstance(store.effect_takeover(KEY, taker=TAKER), EffectTakenOver)

    def test_a_refused_settle_forgets_no_lease(self, store, clock) -> None:
        """Else a caller that keeps asking would keep a dead holder's lease alive."""
        leased(store)
        clock.now += 20
        settle_attempt(store, None)
        settle_attempt(store, NOT_AN_ATTEMPT)
        assert store.effect_takeover(KEY, taker=TAKER).lease_remaining == 10.0


class TestTakeoverThatRaised:
    def test_when_it_landed_the_former_holder_is_replaced(self, store, clock) -> None:
        former = leased(store)
        clock.now += 31
        with _failing(store, **_LANDED), pytest.raises(sqlite3.OperationalError):
            store.effect_takeover(KEY, taker=TAKER)
        assert store.effect_renew(KEY, attempt_id=former.attempt_id).reason == EFFECT_ATTEMPT_REPLACED_REASON
        assert settle_attempt(store, former.attempt_id).reason == EFFECT_ATTEMPT_REPLACED_REASON

    def test_when_it_landed_the_next_taker_waits_for_the_new_holder(self, store, clock) -> None:
        """The end the former lease had must not count for the new holder."""
        leased(store)
        clock.now += 31
        with _failing(store, **_LANDED), pytest.raises(sqlite3.OperationalError):
            store.effect_takeover(KEY, taker=TAKER)
        assert store.effect_takeover(KEY, taker=OTHER).lease_remaining == TTL
        clock.now += 30
        assert taken_over(store, taker=OTHER).token == 2

    def test_when_it_did_not_land_the_former_holder_goes_on(self, store, clock) -> None:
        former = leased(store)
        clock.now += 31
        with _failing(store, **_NOT_LANDED), pytest.raises(sqlite3.OperationalError):
            store.effect_takeover(KEY, taker=TAKER)
        assert store.effect_renew(KEY, attempt_id=former.attempt_id) == EffectLeaseRenewed(TTL)
        assert isinstance(settle_attempt(store, former.attempt_id), EffectSettled)

    def test_while_it_commits_no_renewal_of_the_key_is_confirmed(self, store, clock) -> None:
        former = leased(store)
        other = leased(store, "other")
        clock.now += 31
        during: list[Any] = []
        real = store._conn  # noqa: SLF001

        class _AskDuringCommit(_FaultyConnection):
            def execute(self, statement: str, *parameters: Any) -> Any:
                if statement == "COMMIT":
                    during.append(store.effect_renew(KEY, attempt_id=former.attempt_id))
                    during.append(store.effect_renew("other", attempt_id=other.attempt_id))
                return super().execute(statement, *parameters)

        store._conn = _AskDuringCommit(real, set(), set())  # noqa: SLF001
        try:
            taken_over(store)
        finally:
            store._conn = real  # noqa: SLF001
        assert during == [EffectLeaseNotConfirmed(), EffectLeaseRenewed(TTL)]


class TestTransactionLeftOpen:
    """The commit failed and so did the rollback. What this connection reads
    may never be stored."""

    @pytest.fixture(params=["settle", "takeover"])
    def left_open(self, request, store, clock) -> dict[str, Any]:
        attempt, other = leased(store), leased(store, "other")
        if request.param == "takeover":
            clock.now += 31
        with _failing(store, **_LEFT_OPEN), pytest.raises(sqlite3.OperationalError):
            if request.param == "settle":
                settle_attempt(store, attempt.attempt_id)
            else:
                store.effect_takeover(KEY, taker=TAKER)
        assert store._conn.in_transaction  # noqa: SLF001
        return {"attempt": attempt, "other": other}

    def test_no_lease_is_confirmed_and_no_row_is_read(self, store, left_open) -> None:
        with _failing(store) as connection:
            for key, holder in ((KEY, left_open["attempt"]), ("other", left_open["other"])):
                assert store.effect_renew(key, attempt_id=holder.attempt_id) == EffectLeaseNotConfirmed()
                assert store.effect_takeover(key, taker=OTHER) == EffectLeaseNotConfirmed()
            store.serve_effect_leases()
        assert connection.statements == []

    def test_nothing_more_is_written(self, store, left_open) -> None:
        basis = store.get_effect_record("other").basis
        for call in (
            lambda: settle_attempt(store, left_open["other"].attempt_id, "other"),
            lambda: begin_leased(store, "third", basis_members=basis),
        ):
            with pytest.raises(RuntimeError, match="already open"):
                call()
        assert store.get_effect_record("third") is None
        assert store.get_effect_record("other").state == EFFECT_STATE_UNKNOWN

    def test_reopened_it_answers_from_what_was_stored(self, store, path, clock, left_open) -> None:
        store._conn.execute("ROLLBACK")  # noqa: SLF001 -- what SQLite does when the process ends
        clock.now += 300
        assert store.effect_takeover("other", taker=OTHER) == EffectLeaseNotConfirmed(), "not before it is reopened"
        store.close()
        with SqliteArtifactRegistry(path) as reopened:
            use_clock(reopened, clock)
            attempt_id = left_open["attempt"].attempt_id
            assert reopened.effect_renew(KEY, attempt_id=attempt_id) == EffectLeaseRenewed(TTL)
            assert reopened.get_effect_record(KEY).state == EFFECT_STATE_UNKNOWN


class TestStoreThatCannotLease:
    def test_a_closed_store_confirms_no_renewal(self, store, path, clock) -> None:
        """Its lock is free: another process may already hand the key on."""
        attempt = leased(store)
        store.close()
        assert store.effect_renew(KEY, attempt_id=attempt.attempt_id) == EffectLeaseNotConfirmed()
        assert store.offers_effect_leases is False
        with pytest.raises(EffectLeaseUnsupported):
            store.effect_takeover(KEY, taker=TAKER)

    @pytest.mark.parametrize("verb", ["begin", "settle", "takeover"])
    def test_a_store_that_closes_as_a_verb_starts_refuses_it(self, store, monkeypatch, verb) -> None:
        attempt = leased(store)
        call = {
            "begin": lambda: begin_leased(store, "next"),
            "settle": lambda: settle_attempt(store, attempt.attempt_id),
            "takeover": lambda: store.effect_takeover(KEY, taker=TAKER),
        }[verb]
        guard = store._guard_effect_leases  # noqa: SLF001

        def allowed_then_closed() -> None:
            guard()
            store.close()

        monkeypatch.setattr(store, "_guard_effect_leases", allowed_then_closed)
        with pytest.raises(EffectLeaseUnsupported):
            call()

    def test_a_close_during_a_renewal_leaves_it_not_confirmed(self, store, monkeypatch) -> None:
        """The table does not hold the key, and the store closes before its row
        is read."""
        attempt = leased(store)
        leases = store._effect_leases  # noqa: SLF001
        leases.drop(KEY)
        renew = leases.renew

        def answered_then_closed(*asked: Any) -> Any:
            answer = renew(*asked)
            store.close()
            return answer

        monkeypatch.setattr(leases, "renew", answered_then_closed)
        assert store.effect_renew(KEY, attempt_id=attempt.attempt_id) == EffectLeaseNotConfirmed()

    def test_the_leases_stop_before_the_lock_is_free(self, store, monkeypatch) -> None:
        attempt = leased(store)
        free_the_lock = store._release_writer_lock  # noqa: SLF001
        answers: list[Any] = []

        def ask_then_free() -> None:
            answers.append(store.effect_renew(KEY, attempt_id=attempt.attempt_id))
            free_the_lock()

        monkeypatch.setattr(store, "_release_writer_lock", ask_then_free)
        store.close()
        assert answers == [EffectLeaseNotConfirmed()]

    def test_a_renewal_that_waits_while_the_store_closes_is_not_confirmed(self, store) -> None:
        """The close sets its state in one hold of the lease lock, so a renewal
        lands before it, and ends within one lease, or is not confirmed."""
        attempt = leased(store)
        leases = store._effect_leases  # noqa: SLF001
        answers: list[Any] = []
        renewal = threading.Thread(
            target=lambda: answers.append(store.effect_renew(KEY, attempt_id=attempt.attempt_id))
        )

        class _LockARenewalWaitsFor:
            def __init__(self, inner: Any) -> None:
                self.inner = inner

            def __enter__(self) -> None:
                self.inner.acquire()
                if renewal.ident is None:  # the close holds the lock first
                    renewal.start()
                    renewal.join(0.2)
                    answers.append("still waiting" if renewal.is_alive() else "did not wait")

            def __exit__(self, *_exc: Any) -> None:
                self.inner.release()

        leases._lock = _LockARenewalWaitsFor(leases._lock)  # noqa: SLF001
        store.close()
        renewal.join(10)
        assert answers == ["still waiting", EffectLeaseNotConfirmed()]

    @pytest.mark.parametrize("step", ["PRAGMA wal_checkpoint(TRUNCATE)", "close"])
    def test_a_close_that_raised_part_way_never_confirms_again(self, store, monkeypatch, step) -> None:
        attempt = leased(store)

        class _CloseFails(_FaultyConnection):
            def execute(self, statement: str, *parameters: Any) -> Any:
                if statement == step:
                    raise OSError("the disk went away")
                return super().execute(statement, *parameters)

            def close(self) -> None:
                raise OSError("the disk went away")

        real = store._conn  # noqa: SLF001
        monkeypatch.setattr(store, "_conn", _CloseFails(real, set(), set()))
        with pytest.raises(OSError, match="went away"):
            store.close()
        monkeypatch.undo()

        store.serve_effect_leases()
        assert store.effect_renew(KEY, attempt_id=attempt.attempt_id) == EffectLeaseNotConfirmed()
        assert store.offers_effect_leases is False
        with pytest.raises(EffectLeaseUnsupported):
            begin_leased(store, "next", basis_members=())

    def test_a_file_opened_without_its_lock_leases_nothing(self, path, two_writer_store) -> None:
        with SqliteArtifactRegistry(path) as registry:
            assert registry.offers_effect_leases is False
            for call in (
                lambda: begin_leased(registry),
                lambda: settle_attempt(registry, NOT_AN_ATTEMPT),
                lambda: registry.effect_takeover(KEY, taker=TAKER),
                lambda: registry.effect_renew(KEY, attempt_id=NOT_AN_ATTEMPT),
            ):
                with pytest.raises(EffectLeaseUnsupported):
                    call()
            registry.serve_effect_leases()
            assert registry.get_effect_record(KEY) is None
            begin_plain(registry)
            assert isinstance(settle_plain(registry), EffectSettled)

    def test_a_read_only_open_leases_nothing(self, store, path) -> None:
        attempt = leased(store)
        with SqliteArtifactRegistry(path, read_only=True) as reader:
            assert reader.offers_effect_leases is False
            for call in (
                lambda: begin_leased(reader, basis_members=()),
                lambda: settle_attempt(reader, attempt.attempt_id),
                lambda: reader.effect_takeover(KEY, taker=TAKER),
                lambda: reader.effect_renew(KEY, attempt_id=attempt.attempt_id),
            ):
                with pytest.raises(ReadOnlyMutationError):
                    call()
            reader.serve_effect_leases()

    def test_a_store_in_memory_is_private_and_leases(self, tmp_path, monkeypatch) -> None:
        monkeypatch.chdir(tmp_path)
        with SqliteArtifactRegistry(":memory:") as registry:
            assert registry.offers_effect_leases is True
            attempt = leased(registry)
            assert registry.effect_renew(KEY, attempt_id=attempt.attempt_id) == EffectLeaseRenewed(TTL)
        assert registry.offers_effect_leases is False


class TestWriteFences:
    """Each write names the holder it was decided for, so a decision made on
    another holder changes nothing."""

    def _with_wrong_holder(self, store: Any, monkeypatch: pytest.MonkeyPatch, holder: Any) -> None:
        monkeypatch.setattr(store, "_read_effect_holder", lambda _key: holder)

    def test_the_plain_settle(self, store, monkeypatch) -> None:
        leased(store)
        assert settle_plain(store).reason == EFFECT_NOT_OWNER_REASON
        self._with_wrong_holder(store, monkeypatch, None)
        with pytest.raises(RuntimeError):
            settle_plain(store)
        assert store.get_effect_record(KEY).state == EFFECT_STATE_UNKNOWN

    def test_the_settle_and_the_takeover_by_attempt(self, store, monkeypatch, clock) -> None:
        former = leased(store)
        replaced = store._read_effect_holder(KEY)  # noqa: SLF001
        clock.now += 31
        taken_over(store)
        columns = _lease_columns(store)
        clock.now += 31
        self._with_wrong_holder(store, monkeypatch, replaced)
        with pytest.raises(RuntimeError):
            settle_attempt(store, former.attempt_id)
        store._effect_leases.hold(KEY, replaced)  # noqa: SLF001
        clock.now += 31
        with pytest.raises(RuntimeError):
            store.effect_takeover(KEY, taker=OTHER)
        assert store.get_effect_record(KEY).state == EFFECT_STATE_UNKNOWN
        assert _lease_columns(store) == columns

    def test_the_takeover_of_a_settled_key(self, store, monkeypatch, clock) -> None:
        attempt = leased(store)
        unsettled = store.get_effect_record(KEY)
        settle_attempt(store, attempt.attempt_id)
        settled = store.get_effect_record(KEY)
        columns = _lease_columns(store)
        clock.now += 31
        with monkeypatch.context() as patch:
            patch.setattr(store, "_read_effect_record", lambda _key: unsettled)
            assert store.effect_takeover(KEY, taker=TAKER).lease_remaining == TTL
            clock.now += 31
            with pytest.raises(RuntimeError):
                store.effect_takeover(KEY, taker=TAKER)
        assert store.get_effect_record(KEY) == settled
        assert settled.state != EFFECT_STATE_UNKNOWN
        assert _lease_columns(store) == columns


def test_a_begin_whose_commit_raised_leaves_the_key_held(store, clock) -> None:
    """The caller does not know its attempt id, so the key waits one full lease
    and is then taken over."""
    leased(store, "other")  # registers the basis while commits still work
    with _failing(store, **_LANDED), pytest.raises(sqlite3.OperationalError):
        begin_leased(store)
    clock.now += 300
    assert store.effect_takeover(KEY, taker=TAKER).lease_remaining == TTL
    clock.now += 30
    assert taken_over(store).token == 1


def test_a_renewal_writes_nothing_and_reads_nothing(store) -> None:
    attempt = leased(store)
    with _failing(store) as connection:
        assert store.effect_renew(KEY, attempt_id=attempt.attempt_id) == EffectLeaseRenewed(TTL)
    assert connection.statements == []


def test_another_open_transaction_stops_a_takeover_and_nothing_else(store, clock) -> None:
    attempt = leased(store)
    clock.now += 300
    store._conn.execute("BEGIN IMMEDIATE")  # noqa: SLF001
    assert store.effect_takeover(KEY, taker=TAKER) == EffectLeaseNotConfirmed()
    store._conn.execute("ROLLBACK")  # noqa: SLF001
    assert store.effect_renew(KEY, attempt_id=attempt.attempt_id) == EffectLeaseRenewed(TTL)
