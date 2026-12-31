# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Registry schema v12 — who holds a leased effect key.

The v11 -> v12 step adds four nullable columns to ``effect_records``. Pinned
here, in the house migration shape:

- a v11 store with effect records migrates in place: every row keeps what it
  held, reads as begun without a lease, and still settles;
- the table it ends with is identical to a fresh store's, column order included;
- the re-stamp trap, eighth arming: a v10-origin walk lands the columns (fails
  if ``_migrate_v10_to_v11`` stamps the constant again);
- a failure before the v12 stamp leaves a bootable v11, and a store that
  already has some of the columns completes the step;
- a read-only open of a v11 store refuses it as older and migrates nothing;
- a v12 stamp without one of the columns is refused as foreign-or-corrupt.
"""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest

from ccs.coordinator.sqlite_registry import (
    CrossRuntimeSchemaError,
    SchemaVersionError,
    SqliteArtifactRegistry,
)
from ccs.core.exceptions import EFFECT_NOT_LEASED_REASON
from ccs.core.types import EffectSettled
from tests.coordinator.test_effect_records_schema import (
    _effect_table_shape,
    _revert_to_v10_shape,
    _rows_by_table,
    _user_version,
)
from tests.effect_lease_helpers import KEY, TAKER, begin_plain, leased, settle_plain

#: FROZEN duplicate of the read-only open's older-store reason.
_FROZEN_SCHEMA_OLDER = "schema_older"

LEASE_COLUMNS = ("lease_attempt_sha256", "lease_holder", "lease_takeovers", "lease_seconds")

#: The effect table as a v11 build created it: FROZEN, never read from the code.
_V11_TABLE = """
CREATE TABLE effect_records (
    key             TEXT PRIMARY KEY,
    key_sha256      TEXT NOT NULL,
    payload_digest  TEXT NOT NULL,
    state           TEXT NOT NULL,
    owner           TEXT NOT NULL,
    basis           TEXT NOT NULL,
    basis_digest    TEXT NOT NULL,
    begun_at        REAL NOT NULL,
    settled_at      REAL,
    settled_by      TEXT,
    evidence_digest TEXT
)
"""
_V11_COLUMNS = (
    "key, key_sha256, payload_digest, state, owner, basis, basis_digest, begun_at, "
    "settled_at, settled_by, evidence_digest"
)


def revert_to_v11_shape(db: Path) -> None:
    """A current db rewound to what a v11 build produced: its effect table, with
    the rows it held."""
    with closing(sqlite3.connect(str(db))) as conn:
        conn.execute("ALTER TABLE effect_records RENAME TO newer")
        conn.execute(_V11_TABLE)
        conn.execute(f"INSERT INTO effect_records SELECT {_V11_COLUMNS} FROM newer")
        conn.execute("DROP TABLE newer")
        conn.execute("PRAGMA user_version = 11")
        conn.commit()


def _column_names(db: Path) -> list[str]:
    return [column[1] for column in _effect_table_shape(db)[0]]


@pytest.fixture
def v11_store(tmp_path: Path) -> Path:
    """A v11 store with one unsettled and one settled effect record."""
    db = tmp_path / "v11.db"
    with SqliteArtifactRegistry(db) as reg:
        begin_plain(reg)
        begin_plain(reg, "settled")
        settle_plain(reg, "settled")
    revert_to_v11_shape(db)
    assert _user_version(db) == 11
    assert not set(LEASE_COLUMNS) & set(_column_names(db))
    return db


def test_a_v11_store_keeps_every_record_and_still_settles_it(v11_store: Path) -> None:
    before = _rows_by_table(v11_store)
    assert len(before["effect_records"]) == 2

    with SqliteArtifactRegistry(v11_store) as reg:
        assert reg.migrated_from_version == 11
        after = _rows_by_table(v11_store)
        assert after.pop("effect_records") == [
            (*row, None, None, None, None) for row in before.pop("effect_records")
        ]
        assert after == before
        assert reg.effect_takeover(KEY, taker=TAKER).reason == EFFECT_NOT_LEASED_REASON
        assert isinstance(settle_plain(reg), EffectSettled)
        assert leased(reg, "new").token == 0
    assert _user_version(v11_store) == 12


def test_a_migrated_store_has_the_table_a_fresh_store_has(v11_store: Path, tmp_path: Path) -> None:
    fresh = tmp_path / "fresh.db"
    for db in (fresh, v11_store):
        SqliteArtifactRegistry(db).close()
    assert _effect_table_shape(v11_store) == _effect_table_shape(fresh)
    assert _column_names(fresh)[-4:] == list(LEASE_COLUMNS)


def test_a_v10_origin_walk_lands_the_lease_columns(tmp_path: Path) -> None:
    """THE RE-STAMP TRAP, eighth arming. ``_migrate_v10_to_v11`` was the final
    step and stamped the constant; with the constant at 12 it must stamp its own
    literal 11, or a v10-origin db is stamped 12 without the columns and the
    chained v11->v12 loser-guard no-ops."""
    db, fresh = tmp_path / "v10.db", tmp_path / "fresh.db"
    for path in (db, fresh):
        SqliteArtifactRegistry(path).close()
    _revert_to_v10_shape(db)
    with SqliteArtifactRegistry(db) as reg:
        assert reg.migrated_from_version == 10
    assert _user_version(db) == 12
    assert _effect_table_shape(db) == _effect_table_shape(fresh)


class _Crash(RuntimeError):
    pass


class _CrashingConn:
    def __init__(self, inner: sqlite3.Connection, at: str) -> None:
        self._inner, self._at = inner, at

    def execute(self, sql: str, *args: Any) -> Any:
        if sql.strip() == self._at:
            raise _Crash("simulated kill")
        return self._inner.execute(sql, *args)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


@pytest.mark.parametrize(
    "crash_at",
    ["PRAGMA user_version = 12", "ALTER TABLE effect_records ADD COLUMN lease_seconds REAL"],
    ids=["stamp", "last-column"],
)
def test_a_crash_before_the_v12_stamp_leaves_a_bootable_v11(v11_store: Path, crash_at: str) -> None:
    before = _rows_by_table(v11_store)
    reg = SqliteArtifactRegistry.__new__(SqliteArtifactRegistry)
    real = sqlite3.connect(str(v11_store), isolation_level=None, check_same_thread=False)
    try:
        reg._conn = _CrashingConn(real, crash_at)  # noqa: SLF001 — the seam under test
        reg._db_path = v11_store  # noqa: SLF001
        with pytest.raises(_Crash):
            reg._migrate_v11_to_v12(None)  # noqa: SLF001
    finally:
        real.close()

    assert _user_version(v11_store) == 11
    assert not set(LEASE_COLUMNS) & set(_column_names(v11_store))
    assert _rows_by_table(v11_store) == before
    with SqliteArtifactRegistry(v11_store) as reopened:
        assert reopened.migrated_from_version == 11
    assert _user_version(v11_store) == 12


@pytest.mark.parametrize("already", [LEASE_COLUMNS[:1], LEASE_COLUMNS[:3], LEASE_COLUMNS])
def test_a_store_that_already_has_some_columns_completes_the_step(
    v11_store: Path, already: tuple[str, ...]
) -> None:
    """SQLite has no ADD COLUMN IF NOT EXISTS, so each column is asked for."""
    types = dict(zip(LEASE_COLUMNS, ("TEXT", "TEXT", "INTEGER", "REAL"), strict=True))
    with closing(sqlite3.connect(str(v11_store))) as conn:
        for column in already:
            conn.execute(f"ALTER TABLE effect_records ADD COLUMN {column} {types[column]}")
        conn.commit()
    SqliteArtifactRegistry(v11_store).close()
    assert _user_version(v11_store) == 12
    assert _column_names(v11_store)[-4:] == list(LEASE_COLUMNS)


def test_a_read_only_open_of_a_v11_store_refuses_it_as_older(v11_store: Path) -> None:
    with pytest.raises(SchemaVersionError) as refused:
        SqliteArtifactRegistry(v11_store, read_only=True)

    assert (refused.value.reason, refused.value.found_version) == (_FROZEN_SCHEMA_OLDER, 11)
    assert _user_version(v11_store) == 11
    assert not set(LEASE_COLUMNS) & set(_column_names(v11_store))


@pytest.mark.parametrize("missing", LEASE_COLUMNS)
@pytest.mark.parametrize("read_only", [False, True], ids=["writer", "read-only"])
def test_a_v12_stamp_without_a_lease_column_is_refused(tmp_path: Path, read_only: bool, missing: str) -> None:
    """Served, such a store would settle a leased key without its holder."""
    genuine, forged = tmp_path / "genuine.db", tmp_path / "forged.db"
    for db in (genuine, forged):
        SqliteArtifactRegistry(db).close()
    with closing(sqlite3.connect(str(forged))) as conn:
        conn.execute(f"ALTER TABLE effect_records DROP COLUMN {missing}")
        conn.commit()

    SqliteArtifactRegistry(genuine, read_only=read_only).close()
    with pytest.raises(CrossRuntimeSchemaError, match="lease columns"):
        SqliteArtifactRegistry(forged, read_only=read_only)


def test_a_step_that_finds_the_store_already_migrated_changes_nothing(tmp_path: Path) -> None:
    """Two processes can both read version 11; the second one to get the write
    lock re-reads it, and reports no migration of its own."""
    db = tmp_path / "won.db"
    with SqliteArtifactRegistry(db) as reg:
        leased(reg)
        before = _rows_by_table(db)
        reg._migrate_v11_to_v12(None)  # noqa: SLF001
        assert reg.migrated_from_version is None
    assert _rows_by_table(db) == before
    assert _user_version(db) == 12
