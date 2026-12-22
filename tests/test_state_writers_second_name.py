# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A coordinator state file that is replaced or removed leaves no bytes on
another name (a hard link) for it.

A store closed cleanly empties its write-ahead log before SQLite removes it,
and the caller-principal writer empties the file it replaces, when that file is
a principal it stored, once the state directory's name points at the new one.
"""

from __future__ import annotations

import os
import sqlite3
import stat
from pathlib import Path

import pytest

from ccs.adapters.claude_code.auth import (
    _holds_a_stored_principal,
    ensure_mint_nonce,
    ensure_secret,
    load_caller_principal,
    store_caller_principal,
)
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
    """Even a private file shaped like a principal keeps its bytes when the
    principal's name is a link to it: the replaced file is opened without
    following a link."""
    outside = coordinator_root / "outside.txt"
    outside.write_bytes(b"keep")
    outside.chmod(0o600)
    store_caller_principal(coordinator_root, _KEY, _OLD)
    path = _principal_path(coordinator_root)
    path.unlink()
    os.symlink(outside, path)

    store_caller_principal(coordinator_root, _KEY, _NEW)

    assert outside.read_bytes() == b"keep"
    assert not path.is_symlink()
    assert load_caller_principal(coordinator_root, _KEY) == _NEW


def _name_as_principal(root: Path, content: bytes, mode: int) -> Path:
    """Give the principal's name to a new file holding ``content`` at ``mode``,
    as another name for it, and return that file's own name."""
    store_caller_principal(root, _KEY, _OLD)
    path = _principal_path(root)
    path.unlink()
    other = root / "other.txt"
    other.write_bytes(content)
    other.chmod(mode)
    os.link(other, path)
    return other


@pytest.mark.parametrize(
    ("content", "mode"),
    [
        (b"workspace notes\n", 0o600),
        ((_OLD + "\n").encode(), 0o644),
        (_OLD.encode() + b"\n" + b" " * 8 + b"notes\n", 0o600),
    ],
)
def test_a_replaced_file_that_is_not_a_stored_principal_keeps_its_bytes(
    coordinator_root: Path, content: bytes, mode: int
) -> None:
    """Only a file shown to be a principal the writer stored is emptied: the
    process's own private file holding a principal value or part of one."""
    other = _name_as_principal(coordinator_root, content, mode)

    store_caller_principal(coordinator_root, _KEY, _NEW)

    assert other.read_bytes() == content
    assert load_caller_principal(coordinator_root, _KEY) == _NEW


@pytest.mark.parametrize("content", [(_OLD + "\n").encode(), _OLD[:20].encode()])
def test_a_replaced_private_principal_or_part_of_one_is_emptied(coordinator_root: Path, content: bytes) -> None:
    other = _name_as_principal(coordinator_root, content, 0o600)

    store_caller_principal(coordinator_root, _KEY, _NEW)

    assert other.read_bytes() == b""


def _mint_nonce(root: Path) -> Path:
    ensure_mint_nonce(root, _KEY)
    [path] = (root / ".coherence").glob("*.nonce")
    return path


def _hook_secret(root: Path) -> Path:
    ensure_secret(root)
    [path] = (root / ".coherence").glob("*.secret")
    return path


@pytest.mark.parametrize("make_state_file", [_mint_nonce, _hook_secret], ids=["mint-nonce", "hook-secret"])
def test_a_replaced_file_that_is_another_state_file_keeps_its_bytes(coordinator_root: Path, make_state_file) -> None:
    """A replaced file is emptied only when no other entry of the state
    directory names it: a state file that also has the principal's name keeps
    its bytes, however much it looks like a principal."""
    store_caller_principal(coordinator_root, _KEY, _OLD)
    state_file = make_state_file(coordinator_root)
    content = state_file.read_bytes()
    path = _principal_path(coordinator_root)
    path.unlink()
    os.link(state_file, path)

    store_caller_principal(coordinator_root, _KEY, _NEW)

    assert state_file.read_bytes() == content
    assert load_caller_principal(coordinator_root, _KEY) == _NEW


@pytest.mark.skipif(os.geteuid() == 0, reason="root lists a directory it cannot read")
def test_a_replaced_file_keeps_its_bytes_when_the_state_directory_cannot_be_listed(coordinator_root: Path) -> None:
    """When the state directory cannot be listed, another state file cannot be
    ruled out, so the replaced file is left as it is."""
    content = (_OLD + "\n").encode()
    other = _name_as_principal(coordinator_root, content, 0o600)
    state_dir = coordinator_root / ".coherence"
    state_dir.chmod(0o300)
    try:
        store_caller_principal(coordinator_root, _KEY, _NEW)
    finally:
        state_dir.chmod(0o700)

    assert other.read_bytes() == content
    assert load_caller_principal(coordinator_root, _KEY) == _NEW


def test_a_replaced_file_another_user_owns_is_not_a_stored_principal() -> None:
    mode = stat.S_IFREG | 0o600
    mine = os.stat_result((mode, 1, 1, 2, os.geteuid(), 0, 44, 0, 0, 0))
    theirs = os.stat_result((mode, 1, 1, 2, os.geteuid() + 1, 0, 44, 0, 0, 0))
    content = (_OLD + "\n").encode()

    assert _holds_a_stored_principal(mine, content) is True
    assert _holds_a_stored_principal(theirs, content) is False


def test_a_first_principal_is_stored(coordinator_root: Path) -> None:
    store_caller_principal(coordinator_root, _KEY, _NEW)

    assert load_caller_principal(coordinator_root, _KEY) == _NEW
