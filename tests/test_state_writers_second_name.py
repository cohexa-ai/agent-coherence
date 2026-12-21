# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A coordinator state file that is replaced or removed leaves no bytes on
another name (a hard link) for it.

A store closed cleanly empties its write-ahead log before SQLite removes it,
and the caller-principal writer empties the file it replaces once the state
directory's name points at the new one.
"""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path

import pytest

from ccs.adapters.claude_code.auth import load_caller_principal, store_caller_principal
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry

_KEY = "0" * 32
_OLD = "a" * 43
_NEW = "b" * 43


class _RecordingConnection:
    """Stands in for a registry's connection: records each statement, and
    raises ``fail`` from a checkpoint when one is given."""

    def __init__(self, conn: sqlite3.Connection, fail: Exception | None = None) -> None:
        self.conn = conn
        self.fail = fail
        self.statements: list[str] = []

    def execute(self, sql: str, *args: object) -> object:
        self.statements.append(sql)
        if self.fail is not None and "wal_checkpoint" in sql:
            raise self.fail
        return self.conn.execute(sql, *args)

    def close(self) -> None:
        self.conn.close()


def _wal(db: Path) -> Path:
    return db.with_name(db.name + "-wal")


def test_a_clean_close_leaves_no_bytes_on_another_name_for_the_write_ahead_log(tmp_path: Path) -> None:
    db = tmp_path / "state.db"
    registry = SqliteArtifactRegistry(db)
    assert _wal(db).stat().st_size > 0
    os.link(_wal(db), tmp_path / "copy")

    registry.close()

    assert (tmp_path / "copy").stat().st_size == 0
    assert not _wal(db).exists()


def test_the_rows_survive_the_emptied_write_ahead_log(tmp_path: Path) -> None:
    db = tmp_path / "state.db"
    SqliteArtifactRegistry(db).close()
    before = sqlite3.connect(db).execute("SELECT count(*) FROM sqlite_master").fetchone()

    SqliteArtifactRegistry(db).close()

    assert before[0] > 0
    assert sqlite3.connect(db).execute("SELECT count(*) FROM sqlite_master").fetchone() == before


def test_a_failed_checkpoint_still_closes_the_store_and_frees_it(tmp_path: Path) -> None:
    db = tmp_path / "state.db"
    registry = SqliteArtifactRegistry(db)
    real = registry._conn
    registry._conn = _RecordingConnection(real, sqlite3.OperationalError("database is locked"))

    registry.close()

    with pytest.raises(sqlite3.ProgrammingError):
        real.execute("SELECT 1")
    SqliteArtifactRegistry(db).close()


def test_a_read_only_store_runs_no_checkpoint(tmp_path: Path) -> None:
    db = tmp_path / "state.db"
    SqliteArtifactRegistry(db).close()
    reader = SqliteArtifactRegistry(db, read_only=True)
    recording = _RecordingConnection(reader._conn)
    reader._conn = recording

    reader.close()

    assert recording.statements == []


def test_a_store_another_connection_is_reading_keeps_its_log_and_still_closes(tmp_path: Path) -> None:
    """The checkpoint waits out the store's busy timeout for a reader, then
    leaves the log, closes the connection and frees the writer lock."""
    db = tmp_path / "state.db"
    registry = SqliteArtifactRegistry(db)
    real = registry._conn
    reader = sqlite3.connect(db)
    reader.execute("BEGIN")
    reader.execute("SELECT count(*) FROM sqlite_master").fetchone()
    try:
        registry.close()

        assert _wal(db).stat().st_size > 0
        with pytest.raises(sqlite3.ProgrammingError):
            real.execute("SELECT 1")
        reopened = SqliteArtifactRegistry(db)
    finally:
        reader.close()
    reopened.close()


def test_a_second_close_is_harmless(tmp_path: Path) -> None:
    db = tmp_path / "state.db"
    registry = SqliteArtifactRegistry(db)
    registry.close()

    assert registry.close() is None


# --- the caller-principal file ------------------------------------------------


@pytest.fixture
def coordinator_root(tmp_path: Path) -> Path:
    (tmp_path / ".coherence").mkdir(mode=0o700)
    return tmp_path


def _principal_path(root: Path) -> Path:
    [path] = [entry for entry in (root / ".coherence").iterdir() if entry.name.endswith(".principal")]
    return path


def test_a_replaced_principal_leaves_no_bytes_on_another_name(coordinator_root: Path) -> None:
    store_caller_principal(coordinator_root, _KEY, _OLD)
    os.link(_principal_path(coordinator_root), coordinator_root / "copy")

    store_caller_principal(coordinator_root, _KEY, _NEW)

    assert load_caller_principal(coordinator_root, _KEY) == _NEW
    assert (coordinator_root / "copy").read_bytes() == b""


def test_a_principal_with_one_name_is_replaced_and_leaves_nothing_behind(coordinator_root: Path) -> None:
    store_caller_principal(coordinator_root, _KEY, _OLD)

    store_caller_principal(coordinator_root, _KEY, _NEW)

    assert load_caller_principal(coordinator_root, _KEY) == _NEW
    assert [entry.name for entry in (coordinator_root / ".coherence").iterdir()] == [
        _principal_path(coordinator_root).name
    ]


def test_a_principal_name_that_is_a_link_empties_nothing_it_points_at(coordinator_root: Path) -> None:
    outside = coordinator_root / "outside.txt"
    outside.write_bytes(b"keep")
    store_caller_principal(coordinator_root, _KEY, _OLD)
    path = _principal_path(coordinator_root)
    path.unlink()
    os.symlink(outside, path)

    store_caller_principal(coordinator_root, _KEY, _NEW)

    assert outside.read_bytes() == b"keep"
    assert not path.is_symlink()
    assert load_caller_principal(coordinator_root, _KEY) == _NEW


def test_a_first_principal_is_stored(coordinator_root: Path) -> None:
    store_caller_principal(coordinator_root, _KEY, _NEW)

    assert load_caller_principal(coordinator_root, _KEY) == _NEW
