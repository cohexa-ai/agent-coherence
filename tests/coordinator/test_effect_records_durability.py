# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The effect-outcome record on SQLite is on disk before a begin or a settle
answers.

A caller runs its external effect on a begin's admission, so an admission a
crash could take back lets the retry fire the effect a second time. Pinned
here:

- the effect write commits at ``synchronous=FULL``, set before ``BEGIN
  IMMEDIATE`` (SQLite refuses to change the level inside a transaction), and
  the connection's previous level comes back once the transaction ends. A kill
  cannot tell FULL from NORMAL, so the order of the statements and the level
  read inside the transaction are what pin it;
- on macOS, where a plain fsync leaves the drive's write cache unflushed, the
  write also runs under ``fullfsync`` and every checkpoint under
  ``checkpoint_fullfsync``;
- the durable transaction refuses to run inside one already open: it would
  neither change the level nor own its commit;
- a read-only open reads a record and refuses the begin and the settle;
- the begin reads its basis inside its own transaction, after ``BEGIN
  IMMEDIATE`` and before the insert, and a stale basis runs no insert and
  leaves no transaction open;
- the exactly-one backstop: a begin whose in-transaction read missed the
  key's record conflicts on insert, raises and rolls back, and the first
  owner's record stands;
- the settle's fence: a settle whose in-transaction read returned a stale
  ``unknown`` record changes no row, raises and rolls back, and the settled
  record stands;
- a settle with no evidence digest, and a begin or a settle with a timestamp
  outside its bound, runs no statement at all;
- killed right after it acknowledges a begin, or a settle, the store answers
  the next caller from the acknowledged record, and a named reconciler settles
  the key the dead owner began;
- the named divergence: a fresh in-memory registry admits the same key again,
  where a reopened SQLite store refuses it, and an admission's ``durable``
  says which one a store is: a SQLite store kept in memory reports ``False``.
"""

from __future__ import annotations

import hashlib
import math
import signal
import sqlite3
import sys
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest

from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.sqlite_registry import ReadOnlyMutationError, SqliteArtifactRegistry
from ccs.core.basis import EffectBasisMember
from ccs.core.exceptions import (
    EFFECT_ALREADY_SETTLED_REASON,
    EFFECT_BASIS_STALE_REASON,
    EFFECT_NOT_OWNER_REASON,
    EFFECT_OUTCOME_UNKNOWN_REASON,
    EFFECT_RECONCILER_ONLY_REASON,
    EffectInputInvalid,
)
from ccs.core.types import (
    EFFECT_STATE_CONFIRMED,
    EFFECT_STATE_REJECTED,
    EffectBeginAdmitted,
    EffectBeginRefused,
    EffectSettled,
    EffectSettleRefused,
)
from ccs.testing.process_harness import ContenderSpec, run_kill_after_ack
from tests.effect_basis_helpers import BasisInput, current_basis

_KEY = "deploy-release-9"
_DIGEST = hashlib.sha256(b"deploy release 9 to production").hexdigest()
_OWNER = UUID(int=71)
_OTHER_OWNER = UUID(int=72)
_RECONCILER = UUID(int=73)
# The input the decision reads, as the store holds it at the begin.
_INPUT = BasisInput("release/9.json", 4, with_generation=True)
_BEGUN_AT = 1_700_000_100.0
_SETTLED_AT = 1_700_000_160.5
_EVIDENCE_DIGEST = hashlib.sha256(b'{"deployment": "d-9", "status": "live"}').hexdigest()
_KEY_SHA256 = hashlib.sha256(_KEY.encode("utf-8")).hexdigest()

_WRITE_PREFIX = {"begin": "INSERT INTO effect_records", "settle": "UPDATE effect_records"}

_IS_MACOS = sys.platform == "darwin"
_NEEDS_SIGKILL = pytest.mark.skipif(
    not hasattr(signal, "SIGKILL"),
    reason=f"no SIGKILL on {sys.platform}, so no process can be killed mid-life",
)


def _basis(registry: Any) -> tuple[EffectBasisMember, ...]:
    return current_basis(registry, _INPUT)


def _begin(
    registry: Any,
    *,
    owner: UUID = _OWNER,
    basis: tuple[EffectBasisMember, ...] | None = None,
    begun_at: object = _BEGUN_AT,
) -> EffectBeginAdmitted | EffectBeginRefused:
    return registry.effect_begin(
        _KEY,
        payload_digest=_DIGEST,
        basis_members=_basis(registry) if basis is None else basis,
        owner=owner,
        begun_at=begun_at,
    )


def _register_input(registry: Any) -> tuple[EffectBasisMember, ...]:
    """Register the input and read its member back before a watched window,
    and hand the member to the verb, so the window holds the verb's
    statements alone."""
    return _basis(registry)


def _settle(
    registry: Any,
    *,
    settler: UUID = _OWNER,
    reconciler: UUID | None = None,
    settled_as: str = EFFECT_STATE_CONFIRMED,
    evidence_digest: object = _EVIDENCE_DIGEST,
    settled_at: object = _SETTLED_AT,
) -> EffectSettled | EffectSettleRefused:
    return registry.effect_settle(
        _KEY,
        settler=settler,
        settled_as=settled_as,
        evidence_digest=evidence_digest,
        settled_at=settled_at,
        reconciler=reconciler,
    )


def _pragma(registry: SqliteArtifactRegistry, name: str) -> int:
    return registry._conn.execute(f"PRAGMA {name}").fetchone()[0]  # noqa: SLF001


def _row_count(registry: SqliteArtifactRegistry, key: str = _KEY) -> int:
    return registry._conn.execute(  # noqa: SLF001
        "SELECT COUNT(*) FROM effect_records WHERE key = ?", (key,)
    ).fetchone()[0]


class _ReadsTheLevelAtTheWrite:
    """The registry's connection, which reads its own safety settings at the
    moment the effect row is written, inside whatever transaction is open."""

    def __init__(self, inner: sqlite3.Connection) -> None:
        self._inner = inner
        self.at_the_write: list[dict[str, Any]] = []

    def execute(self, sql: str, *args: Any) -> sqlite3.Cursor:
        if sql.lstrip().startswith(tuple(_WRITE_PREFIX.values())):
            self.at_the_write.append(
                {
                    "synchronous": self._inner.execute("PRAGMA synchronous").fetchone()[0],
                    "fullfsync": self._inner.execute("PRAGMA fullfsync").fetchone()[0],
                    "in_transaction": self._inner.in_transaction,
                }
            )
        return self._inner.execute(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


@contextmanager
def _watched(
    registry: SqliteArtifactRegistry,
) -> Iterator[tuple[list[str], _ReadsTheLevelAtTheWrite]]:
    """Every statement the connection runs, in order, and the safety settings
    read at the effect write, through the registry's real entry points."""
    real = registry._conn  # noqa: SLF001 -- the seam under test
    probe = _ReadsTheLevelAtTheWrite(real)
    statements: list[str] = []
    real.set_trace_callback(statements.append)
    registry._conn = probe  # noqa: SLF001
    try:
        yield statements, probe
    finally:
        registry._conn = real  # noqa: SLF001
        real.set_trace_callback(None)


def _last_before(statements: list[str], end: int, wanted: Callable[[str], bool]) -> int:
    return max(index for index in range(end) if wanted(statements[index]))


def _write_index(statements: list[str], verb: str) -> int:
    return next(i for i, s in enumerate(statements) if s.lstrip().startswith(_WRITE_PREFIX[verb]))


def _run_verb(
    registry: SqliteArtifactRegistry, verb: str, basis: tuple[EffectBasisMember, ...]
) -> object:
    return _begin(registry, basis=basis) if verb == "begin" else _settle(registry)


# ---------------------------------------------------------------------------
# The level the write commits at
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("verb", ["begin", "settle"])
@pytest.mark.parametrize(("previous", "previous_level"), [("NORMAL", 1), ("EXTRA", 3)])
def test_the_effect_write_commits_at_full_and_the_previous_level_comes_back(
    tmp_path: Path, verb: str, previous: str, previous_level: int
) -> None:
    with SqliteArtifactRegistry(tmp_path / "level.db") as registry:
        basis = _register_input(registry)
        registry._conn.execute(f"PRAGMA synchronous={previous}")  # noqa: SLF001
        if verb == "settle":
            assert isinstance(_begin(registry, basis=basis), EffectBeginAdmitted)

        with _watched(registry) as (statements, probe):
            outcome = _run_verb(registry, verb, basis)

        assert isinstance(outcome, (EffectBeginAdmitted, EffectSettled))
        write = _write_index(statements, verb)
        begin = _last_before(statements, write, "BEGIN IMMEDIATE".__eq__)
        level_set = _last_before(
            statements, begin, lambda s: s.startswith("PRAGMA synchronous=")
        )
        commit = statements.index("COMMIT", write)
        assert statements[level_set] == "PRAGMA synchronous=FULL", statements
        assert f"PRAGMA synchronous={previous}" in statements[commit + 1 :], statements
        assert [(a["synchronous"], a["in_transaction"]) for a in probe.at_the_write] == [(2, True)]
        assert _pragma(registry, "synchronous") == previous_level


def test_a_refused_begin_leaves_the_previous_level(tmp_path: Path) -> None:
    with SqliteArtifactRegistry(tmp_path / "refused.db") as registry:
        _begin(registry)

        outcome = _begin(registry, owner=_OTHER_OWNER)

        assert isinstance(outcome, EffectBeginRefused)
        assert _pragma(registry, "synchronous") == 1


def test_a_body_that_raises_is_rolled_back_and_the_level_comes_back(tmp_path: Path) -> None:
    class _Boom(Exception):
        pass

    with SqliteArtifactRegistry(tmp_path / "rollback.db") as registry:
        with pytest.raises(_Boom):
            with registry._durable_txn():  # noqa: SLF001 -- the seam under test
                registry._conn.execute(  # noqa: SLF001
                    "INSERT INTO effect_records (key, key_sha256, payload_digest, state, owner, "
                    "basis, basis_digest, begun_at) VALUES (?, ?, ?, 'unknown', ?, '[]', ?, 1.0)",
                    (_KEY, _KEY_SHA256, _DIGEST, _OWNER.hex, _DIGEST),
                )
                raise _Boom

        assert not registry._conn.in_transaction  # noqa: SLF001
        assert _row_count(registry) == 0
        assert _pragma(registry, "synchronous") == 1
        assert _pragma(registry, "fullfsync") == 0


@pytest.mark.skipif(
    not _IS_MACOS,
    reason="fullfsync and checkpoint_fullfsync act only on macOS, whose plain fsync "
    "leaves the drive's write cache unflushed; elsewhere FULL alone is the barrier",
)
@pytest.mark.parametrize("verb", ["begin", "settle"])
def test_on_macos_the_effect_write_and_every_checkpoint_use_the_full_sync_barrier(
    tmp_path: Path, verb: str
) -> None:
    with SqliteArtifactRegistry(tmp_path / "barrier.db") as registry:
        basis = _register_input(registry)
        assert _pragma(registry, "checkpoint_fullfsync") == 1
        assert _pragma(registry, "fullfsync") == 0
        if verb == "settle":
            _begin(registry, basis=basis)

        with _watched(registry) as (statements, probe):
            _run_verb(registry, verb, basis)

        begin = _last_before(statements, _write_index(statements, verb), "BEGIN IMMEDIATE".__eq__)
        assert "PRAGMA fullfsync=ON" in statements[:begin], statements
        assert [(a["fullfsync"], a["in_transaction"]) for a in probe.at_the_write] == [(1, True)]
        assert _pragma(registry, "fullfsync") == 0


def test_the_durable_transaction_refuses_to_join_one_already_open(tmp_path: Path) -> None:
    """Joined, it could not raise the level (SQLite refuses inside a
    transaction), and its rollback would discard the outer one's work."""
    with SqliteArtifactRegistry(tmp_path / "nested.db") as registry:
        conn = registry._conn  # noqa: SLF001
        statements: list[str] = []
        basis = _basis(registry)
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO effect_records (key, key_sha256, payload_digest, state, owner, basis, "
            "basis_digest, begun_at) VALUES ('outer', ?, ?, 'unknown', ?, '[]', ?, 1.0)",
            (hashlib.sha256(b"outer").hexdigest(), _DIGEST, _OWNER.hex, _DIGEST),
        )
        conn.set_trace_callback(statements.append)
        try:
            with pytest.raises(RuntimeError, match="already open"):
                _begin(registry, basis=basis)
        finally:
            conn.set_trace_callback(None)

        assert conn.in_transaction
        assert statements == []
        conn.execute("COMMIT")
        assert _row_count(registry, "outer") == 1
        assert _row_count(registry) == 0
        assert _pragma(registry, "synchronous") == 1


def test_a_read_only_open_reads_a_record_and_refuses_the_writers(tmp_path: Path) -> None:
    db = tmp_path / "read-only.db"
    with SqliteArtifactRegistry(db) as registry:
        _begin(registry)
        _settle(registry)
        stored = registry.get_effect_record(_KEY)

    with SqliteArtifactRegistry(db, read_only=True) as read_only:
        assert read_only.get_effect_record(_KEY) == stored
        assert read_only.get_effect_record("never-begun") is None
        with pytest.raises(ReadOnlyMutationError):
            _begin(read_only, owner=_OTHER_OWNER)
        with pytest.raises(ReadOnlyMutationError):
            _settle(read_only)
        assert read_only.get_effect_record(_KEY) == stored


def _is_basis_read(statement: str) -> bool:
    return statement.lstrip().startswith("SELECT") and " FROM artifacts " in f"{statement} "


def _move_version(registry: SqliteArtifactRegistry) -> None:
    (row,) = registry.basis_rows((), (_INPUT.path,))
    won = registry.commit_cas(
        row.artifact_id, UUID(int=99), expected_version=row.version, content_hash="peer", tick=2
    )
    assert isinstance(won, tuple), f"precondition: the peer's commit must win, got {won!r}"


def test_the_begin_reads_its_basis_inside_its_own_transaction(tmp_path: Path) -> None:
    """After ``BEGIN IMMEDIATE`` and before the insert, on the transaction's
    own connection: no writer, in this process or another, lands between the
    compare and the admission."""
    with SqliteArtifactRegistry(tmp_path / "in-txn.db") as registry:
        basis = _basis(registry)

        with _watched(registry) as (statements, _probe):
            outcome = _begin(registry, basis=basis)

        assert isinstance(outcome, EffectBeginAdmitted)
        write = _write_index(statements, "begin")
        begin = _last_before(statements, write, "BEGIN IMMEDIATE".__eq__)
        reads = [index for index, statement in enumerate(statements) if _is_basis_read(statement)]
        assert reads, statements
        assert all(begin < index < write for index in reads), statements


def test_a_stale_begin_runs_no_insert_and_leaves_no_transaction_open(tmp_path: Path) -> None:
    """The basis is compared in the begin's transaction; stale, it ends with
    nothing written, no transaction left open and the level restored."""
    with SqliteArtifactRegistry(tmp_path / "stale.db") as registry:
        basis = _basis(registry)
        _move_version(registry)

        with _watched(registry) as (statements, probe):
            outcome = _begin(registry, basis=basis)

        assert isinstance(outcome, EffectBeginRefused)
        assert outcome.reason == EFFECT_BASIS_STALE_REASON
        assert outcome.stale_members == basis
        assert not any(s.lstrip().startswith(_WRITE_PREFIX["begin"]) for s in statements), statements
        assert probe.at_the_write == []
        begin = statements.index("BEGIN IMMEDIATE")
        assert any(_is_basis_read(s) for s in statements[begin:]), statements
        assert statements[begin + 1 :].count("COMMIT") + statements[begin + 1 :].count("ROLLBACK") == 1
        assert not registry._conn.in_transaction  # noqa: SLF001
        assert _pragma(registry, "synchronous") == 1
        assert _row_count(registry) == 0
        assert registry.get_effect_record(_KEY) is None


def test_an_insert_that_conflicts_raises_and_rolls_back_rather_than_admit_twice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The exactly-one backstop: should the in-transaction read ever miss the
    key's record, the insert's ``ON CONFLICT(key) DO NOTHING`` changes no row,
    and the begin raises and rolls back rather than admit a second owner."""
    with SqliteArtifactRegistry(tmp_path / "backstop.db") as registry:
        basis = _basis(registry)
        assert isinstance(_begin(registry, basis=basis), EffectBeginAdmitted)
        stored = registry.get_effect_record(_KEY)
        level_before = _pragma(registry, "synchronous")

        with monkeypatch.context() as patched, _watched(registry) as (statements, _probe):
            patched.setattr(registry, "_read_effect_record", lambda _key: None)
            with pytest.raises(RuntimeError, match="conflicted on insert"):
                _begin(registry, owner=_OTHER_OWNER, basis=basis)

        insert = _last_before(
            statements, len(statements), lambda sql: sql.lstrip().upper().startswith("INSERT")
        )
        after_insert = [sql.strip().upper() for sql in statements[insert + 1 :]]
        assert "ROLLBACK" in after_insert
        assert not any(sql.startswith("COMMIT") for sql in after_insert)
        assert _row_count(registry) == 1
        assert registry.get_effect_record(_KEY) == stored
        assert stored.owner == _OWNER
        assert not registry._conn.in_transaction  # noqa: SLF001
        assert _pragma(registry, "synchronous") == level_before


def test_a_settle_whose_record_is_no_longer_unknown_raises_and_rolls_back_rather_than_settle_twice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The settle's fence: should the in-transaction read ever return the
    ``unknown`` record of a key already settled, the update ``WHERE state =
    'unknown'`` changes no row, and the settle raises and rolls back rather
    than overwrite the settled record."""
    with SqliteArtifactRegistry(tmp_path / "settle-fence.db") as registry:
        assert isinstance(_begin(registry), EffectBeginAdmitted)
        unknown = registry.get_effect_record(_KEY)
        assert isinstance(_settle(registry), EffectSettled)
        settled = registry.get_effect_record(_KEY)
        level_before = _pragma(registry, "synchronous")

        with monkeypatch.context() as patched, _watched(registry) as (statements, _probe):
            patched.setattr(registry, "_read_effect_record", lambda _key: unknown)
            with pytest.raises(RuntimeError, match="was not unknown"):
                _settle(
                    registry,
                    settled_as=EFFECT_STATE_REJECTED,
                    evidence_digest=hashlib.sha256(b"no deployment").hexdigest(),
                )

        update = _last_before(
            statements, len(statements), lambda sql: sql.lstrip().upper().startswith("UPDATE")
        )
        after_update = [sql.strip().upper() for sql in statements[update + 1 :]]
        assert "ROLLBACK" in after_update
        assert not any(sql.startswith("COMMIT") for sql in after_update)
        assert settled.state == EFFECT_STATE_CONFIRMED
        assert registry.get_effect_record(_KEY) == settled
        assert _row_count(registry) == 1
        assert not registry._conn.in_transaction  # noqa: SLF001
        assert _pragma(registry, "synchronous") == level_before


_BAD_TIMESTAMPS = [None, math.nan, math.inf, -math.inf, True, "1", 2**53 + 1]
_BAD_TIMESTAMP_IDS = ["none", "nan", "plus-inf", "minus-inf", "bool", "string", "int-past-2-53"]


@pytest.mark.parametrize("verb", ["begin", "settle"])
@pytest.mark.parametrize("timestamp", _BAD_TIMESTAMPS, ids=_BAD_TIMESTAMP_IDS)
def test_a_timestamp_outside_its_bound_runs_no_statement(
    tmp_path: Path, verb: str, timestamp: object
) -> None:
    """Refused before any SQL, so neither a NOT NULL failure nor a NaN bound
    as NULL reaches the store: no transaction is opened and no row is read or
    written."""
    with SqliteArtifactRegistry(tmp_path / "timestamp.db") as registry:
        basis = _register_input(registry)
        if verb == "settle":
            assert isinstance(_begin(registry, basis=basis), EffectBeginAdmitted)
        stored = registry.get_effect_record(_KEY)

        with _watched(registry) as (statements, _probe):
            with pytest.raises(EffectInputInvalid) as caught:
                if verb == "begin":
                    _begin(registry, basis=basis, begun_at=timestamp)
                else:
                    _settle(registry, settled_at=timestamp)

        assert caught.value.input_name == ("begun_at" if verb == "begin" else "settled_at")
        assert statements == []
        assert registry.get_effect_record(_KEY) == stored


@pytest.mark.parametrize("settled_as", [EFFECT_STATE_CONFIRMED, EFFECT_STATE_REJECTED])
@pytest.mark.parametrize("evidence_digest", [None, "", _EVIDENCE_DIGEST.upper(), _EVIDENCE_DIGEST[:-1]])
def test_a_settle_without_an_evidence_digest_runs_no_statement(
    tmp_path: Path, settled_as: str, evidence_digest: object
) -> None:
    """Refused before any SQL: no transaction is opened, no level is raised and
    no row is read or written."""
    with SqliteArtifactRegistry(tmp_path / "no-digest.db") as registry:
        _begin(registry)
        stored = registry.get_effect_record(_KEY)

        with _watched(registry) as (statements, _probe):
            with pytest.raises(EffectInputInvalid) as caught:
                _settle(registry, settled_as=settled_as, evidence_digest=evidence_digest)

        assert caught.value.input_name == "evidence_digest"
        assert statements == []
        assert registry.get_effect_record(_KEY) == stored


# ---------------------------------------------------------------------------
# Killed after the acknowledgement
# ---------------------------------------------------------------------------


def _begin_and_ack(ctx: Any, db_path: str) -> None:
    registry = SqliteArtifactRegistry(db_path)
    outcome = _begin(registry)
    ctx.ack(
        {
            "admitted": isinstance(outcome, EffectBeginAdmitted),
            "durable": getattr(outcome, "durable", None),
        }
    )


def _begin_settle_and_ack(ctx: Any, db_path: str) -> None:
    registry = SqliteArtifactRegistry(db_path)
    _begin(registry)
    outcome = _settle(registry)
    ctx.ack({"settled": isinstance(outcome, EffectSettled)})


# Kills and reopens real processes: serial, so they run with -n 0 (tests/conftest.py).
@pytest.mark.serial
@_NEEDS_SIGKILL
def test_a_begin_killed_after_its_acknowledgement_is_settled_by_the_reconciler(
    tmp_path: Path,
) -> None:
    """The acknowledged begin's record is the one the restarted store answers
    from: one row, and the retry refused as possibly fired. The owner's
    process is dead, so a named reconciler settles its key from this one; the
    owner and anyone else are refused while it is named."""
    db = tmp_path / "killed-begin.db"

    acked = run_kill_after_ack(ContenderSpec(fn=_begin_and_ack, args=(str(db),)))

    assert acked == {"admitted": True, "durable": True}
    with SqliteArtifactRegistry(db) as reopened:
        assert _row_count(reopened) == 1
        retry = _begin(reopened)
        assert isinstance(retry, EffectBeginRefused)
        assert retry.reason == EFFECT_OUTCOME_UNKNOWN_REASON
        assert (retry.record.payload_digest, retry.record.owner) == (_DIGEST, _OWNER)
        foreign = _settle(reopened, settler=_OTHER_OWNER)
        assert isinstance(foreign, EffectSettleRefused)
        assert foreign.reason == EFFECT_NOT_OWNER_REASON
        for settler in (_OWNER, _OTHER_OWNER):
            refused = _settle(reopened, settler=settler, reconciler=_RECONCILER)
            assert isinstance(refused, EffectSettleRefused)
            assert refused.reason == EFFECT_RECONCILER_ONLY_REASON
        settled = _settle(
            reopened, settler=_RECONCILER, reconciler=_RECONCILER, settled_as=EFFECT_STATE_REJECTED
        )
        assert isinstance(settled, EffectSettled)
        assert settled.record.state == EFFECT_STATE_REJECTED
        assert (settled.record.owner, settled.record.settled_by) == (_OWNER, _RECONCILER)
        assert _row_count(reopened) == 1
    with SqliteArtifactRegistry(db) as again:
        stored = again.get_effect_record(_KEY)
        assert (stored.state, stored.settled_by, stored.evidence_digest) == (
            EFFECT_STATE_REJECTED,
            _RECONCILER,
            _EVIDENCE_DIGEST,
        )


@pytest.mark.serial
@_NEEDS_SIGKILL
def test_a_settle_killed_after_its_acknowledgement_is_already_settled_on_retry(
    tmp_path: Path,
) -> None:
    db = tmp_path / "killed-settle.db"

    acked = run_kill_after_ack(ContenderSpec(fn=_begin_settle_and_ack, args=(str(db),)))

    assert acked == {"settled": True}
    with SqliteArtifactRegistry(db) as reopened:
        retry = _settle(
            reopened,
            settled_as=EFFECT_STATE_REJECTED,
            evidence_digest=hashlib.sha256(b"retry").hexdigest(),
        )
        assert isinstance(retry, EffectSettleRefused)
        assert retry.reason == EFFECT_ALREADY_SETTLED_REASON
        assert (retry.record.state, retry.record.settled_by, retry.record.evidence_digest) == (
            EFFECT_STATE_CONFIRMED,
            _OWNER,
            _EVIDENCE_DIGEST,
        )
        assert reopened.get_effect_record(_KEY) == retry.record


# ---------------------------------------------------------------------------
# The named divergence
# ---------------------------------------------------------------------------


def test_a_fresh_in_memory_registry_admits_the_key_again_where_a_reopened_store_refuses(
    tmp_path: Path,
) -> None:
    """The in-memory registry keeps its records as long as its instance, and
    says so on every admission; the SQLite store keeps them across a restart."""
    first = _begin(ArtifactRegistry())
    assert isinstance(first, EffectBeginAdmitted)
    assert first.durable is False
    assert isinstance(_begin(ArtifactRegistry()), EffectBeginAdmitted)

    db = tmp_path / "divergence.db"
    with SqliteArtifactRegistry(db) as store:
        admitted = _begin(store)
        assert isinstance(admitted, EffectBeginAdmitted)
        assert admitted.durable is True
    with SqliteArtifactRegistry(db) as reopened:
        refused = _begin(reopened)
        assert isinstance(refused, EffectBeginRefused)
        assert refused.reason == EFFECT_OUTCOME_UNKNOWN_REASON


@pytest.mark.parametrize(
    "path",
    ["store.db", ":memory:", "file::memory:", "file:store?mode=memory"],
    ids=["file", "memory", "uri-memory", "uri-mode-memory"],
)
def test_a_sqlite_admission_is_durable_exactly_when_a_reopened_store_refuses_the_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    """``durable`` is the restart's own answer, never the registry's type. A
    store SQLite keeps in memory forgets the key when it closes: ``:memory:``,
    and a ``file:`` URI naming memory, which a SQLite built to read URI
    filenames opens as one although the writer passes no ``uri=True``. On a
    build that does not, that name is a file, and the key survives."""
    monkeypatch.chdir(tmp_path)  # a relative name opens, and leaves its files, here
    with SqliteArtifactRegistry(path) as store:
        first = _begin(store)
    with SqliteArtifactRegistry(path) as reopened:
        again = _begin(reopened)

    assert isinstance(first, EffectBeginAdmitted)
    assert first.durable is not isinstance(again, EffectBeginAdmitted)


def test_a_sqlite_store_kept_in_memory_admits_with_durable_false(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The guide's guard, ``if not begun.durable``, then refuses to fire on a
    ``:memory:`` store, which admits the same key again after a restart."""
    monkeypatch.chdir(tmp_path)
    with SqliteArtifactRegistry(":memory:") as store:
        outcome = _begin(store)

    assert isinstance(outcome, EffectBeginAdmitted)
    assert outcome.durable is False
