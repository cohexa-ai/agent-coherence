# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Registry schema v11 — the effect-outcome record's table.

The v10 -> v11 step adds the ``effect_records`` table: one row per caller-owned
effect key, keyed across the whole store, with no foreign key, so deleting an
artifact never deletes an effect record. v12 (the table's lease columns)
follows, so every walk here ends at the v12 stamp; its own tests are in
test_effect_lease_schema.py. Pinned here, in the house migration shape:

- a fresh store has the table;
- a v10 store with data migrates in place: every row it held is unchanged, and
  the table it gains is identical to a fresh store's;
- the re-stamp trap, seventh arming: a v9-origin walk lands the table at the
  v11 stamp (fails if ``_migrate_v9_to_v10`` stamps the constant again);
- a failure before the v11 stamp leaves a bootable v10, and the next writer
  open completes the step;
- a read-only open of a v10 store refuses it as older and migrates nothing;
- a v11 stamp without the table is refused as foreign-or-corrupt.
"""

from __future__ import annotations

import secrets
import sqlite3
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from ccs.coordinator.registry_protocol import CheckpointMember
from ccs.coordinator.service import CoordinatorService
from ccs.coordinator.sqlite_registry import (
    SCHEMA_USER_VERSION,
    CrossRuntimeSchemaError,
    SchemaVersionError,
    SqliteArtifactRegistry,
)
from ccs.core.states import MESIState
from ccs.core.substrate import sha256_hex
from tests.coordinator.test_checkpoint_registration_schema import _revert_to_v9_shape

#: FROZEN duplicate of the read-only open's older-store reason.
_FROZEN_SCHEMA_OLDER = "schema_older"

#: The stored shape of one effect record: every field of the record, with the
#: key beside its digest and the basis as canonical JSON beside its digest. A
#: settle stores the settler and an evidence digest. A leased key names its holder
#: and the digest of the holder's attempt id. Neither the payload, nor any raw
#: settle evidence, nor an attempt id is a column.
_EFFECT_COLUMNS = {
    "key",
    "key_sha256",
    "payload_digest",
    "state",
    "owner",
    "basis",
    "basis_digest",
    "begun_at",
    "settled_at",
    "settled_by",
    "evidence_digest",
    "lease_attempt_sha256",
    "lease_holder",
    "lease_takeovers",
    "lease_seconds",
}


def _user_version(db: Path) -> int:
    conn = sqlite3.connect(str(db))
    try:
        return conn.execute("PRAGMA user_version").fetchone()[0]
    finally:
        conn.close()


def _tables(db: Path) -> set[str]:
    conn = sqlite3.connect(str(db))
    try:
        return {
            row[0]
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
    finally:
        conn.close()


def _effect_table_shape(db: Path) -> tuple[list[tuple], list[tuple]]:
    conn = sqlite3.connect(str(db))
    try:
        return (
            conn.execute("PRAGMA table_info(effect_records)").fetchall(),
            conn.execute("PRAGMA foreign_key_list(effect_records)").fetchall(),
        )
    finally:
        conn.close()


def _rows_by_table(db: Path) -> dict[str, list[tuple]]:
    """Every row of every table, each table's rows in a stable order."""
    conn = sqlite3.connect(str(db))
    try:
        names = [
            row[0]
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        ]
        return {
            name: sorted(conn.execute(f'SELECT * FROM "{name}"').fetchall(), key=repr)
            for name in names
        }
    finally:
        conn.close()


def _revert_to_v10_shape(db: Path) -> None:
    """A current db rewound to what a v10 build produced: no effect table."""
    conn = sqlite3.connect(str(db))
    try:
        conn.execute("DROP TABLE IF EXISTS effect_records")
        conn.execute("PRAGMA user_version = 10")
        conn.commit()
    finally:
        conn.close()


def _seed(reg: SqliteArtifactRegistry) -> None:
    """Rows in the tables a v10 store fills: an artifact with retained content
    and a holder, a caller principal, and a checkpoint manifest."""
    service = CoordinatorService(reg)
    artifact = service.register_artifact(name="kept.md", content="v1")
    reg.set_agent_state(artifact.id, uuid4(), MESIState.EXCLUSIVE, trigger="write", tick=1)
    service.claim_caller_principal(identity=uuid4(), mint_nonce=secrets.token_urlsafe(32))
    service.create_workspace_checkpoint(
        name="pre-upgrade",
        owner=uuid4(),
        members=[
            CheckpointMember(
                member_path="notes/plan.md",
                artifact_id=None,
                native_token="7",
                fingerprint=sha256_hex(b"captured"),
                captured_at=1.0,
            )
        ],
        window_min=1.0,
        window_max=1.0,
    )


def test_a_fresh_store_has_the_effect_table(tmp_path: Path) -> None:
    """A fresh store lands the table at the head directly. The effect key alone
    is the primary key, and the table names no foreign key, so nothing that
    removes an artifact can cascade into it."""
    db = tmp_path / "fresh.db"
    with SqliteArtifactRegistry(db):
        pass
    assert SCHEMA_USER_VERSION == 12
    assert _user_version(db) == 12
    columns, foreign_keys = _effect_table_shape(db)
    names = {column[1] for column in columns}
    assert names == _EFFECT_COLUMNS
    assert not {"evidence", "evidence_sha256", "attempt_id"} & names
    assert [column[1] for column in columns if column[5]] == ["key"]
    assert foreign_keys == []


def test_a_v10_store_with_data_migrates_and_keeps_every_row(tmp_path: Path) -> None:
    """A store a v10 build wrote is a genuine Python store one step behind: the
    writer open migrates it, changes none of the rows it held, and gives it the
    same table a fresh store has. Fails if the step touches existing data or
    builds a table that drifts from the fresh one."""
    db, fresh = tmp_path / "v10.db", tmp_path / "fresh.db"
    with SqliteArtifactRegistry(db) as reg:
        _seed(reg)
    _revert_to_v10_shape(db)
    assert _user_version(db) == 10
    assert "effect_records" not in _tables(db)
    before = _rows_by_table(db)

    with SqliteArtifactRegistry(db) as reg:
        assert reg.migrated_from_version == 10

    assert _user_version(db) == 12
    after = _rows_by_table(db)
    assert after.pop("effect_records") == []
    assert after == before
    assert before["artifacts"] and before["caller_principals"]  # the seed landed
    with SqliteArtifactRegistry(fresh):
        pass
    assert _effect_table_shape(db) == _effect_table_shape(fresh)


def test_a_v9_origin_walk_lands_the_effect_table(tmp_path: Path) -> None:
    """THE RE-STAMP TRAP, seventh arming. ``_migrate_v9_to_v10`` was the final
    step and stamped the constant; with the constant past 10 it must stamp its
    own literal 10, or a v9-origin db is stamped 11 without the effect table
    and the chained v10->v11 loser-guard no-ops. Fails if that literal is
    reverted."""
    db = tmp_path / "v9.db"
    with SqliteArtifactRegistry(db):
        pass
    _revert_to_v9_shape(db)
    assert _user_version(db) == 9
    assert "effect_records" not in _tables(db)

    with SqliteArtifactRegistry(db):
        pass

    assert _user_version(db) == 12
    assert "effect_records" in _tables(db)


def test_a_crash_before_the_v11_stamp_leaves_a_bootable_v10(tmp_path: Path) -> None:
    """The DDL and the stamp share one transaction: a failure between them
    rolls the table back with the stamp, and the next writer open re-runs the
    step from v10."""
    db = tmp_path / "crash.db"
    with SqliteArtifactRegistry(db):
        pass
    _revert_to_v10_shape(db)

    class _Crash(RuntimeError):
        pass

    class _CrashingConn:
        def __init__(self, inner: sqlite3.Connection) -> None:
            self._inner = inner

        def execute(self, sql: str, *args: Any) -> Any:
            if sql.strip() == "PRAGMA user_version = 11":
                raise _Crash("simulated kill before the stamp")
            return self._inner.execute(sql, *args)

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

    reg = SqliteArtifactRegistry.__new__(SqliteArtifactRegistry)
    real = sqlite3.connect(str(db), isolation_level=None, check_same_thread=False)
    try:
        reg._conn = _CrashingConn(real)  # noqa: SLF001 — the seam under test
        reg._db_path = db  # noqa: SLF001
        with pytest.raises(_Crash):
            reg._migrate_v10_to_v11(None)  # noqa: SLF001
    finally:
        real.close()

    assert _user_version(db) == 10
    assert "effect_records" not in _tables(db)
    with SqliteArtifactRegistry(db) as reopened:
        assert reopened.migrated_from_version == 10
    assert _user_version(db) == 12
    assert "effect_records" in _tables(db)


def test_a_read_only_open_of_a_v10_store_refuses_it_as_older(tmp_path: Path) -> None:
    """Read-only mode never migrates: a v10 store is refused as older, with its
    version, and is left exactly as it was."""
    db = tmp_path / "v10.db"
    with SqliteArtifactRegistry(db):
        pass
    _revert_to_v10_shape(db)

    with pytest.raises(SchemaVersionError) as refused:
        SqliteArtifactRegistry(db, read_only=True)

    assert refused.value.reason == _FROZEN_SCHEMA_OLDER
    assert refused.value.found_version == 10
    assert _user_version(db) == 10
    assert "effect_records" not in _tables(db)


@pytest.mark.parametrize("stamp", [11, 12])
@pytest.mark.parametrize("read_only", [False, True], ids=["writer", "read-only"])
def test_a_v11_or_later_stamp_without_the_effect_table_is_refused(
    tmp_path: Path, read_only: bool, stamp: int
) -> None:
    """No ledger this build recognizes stamps 11 or later without the table, so
    both opens fail closed rather than serve a store whose schema they cannot
    trust — with a control that a genuine store opens."""
    genuine, forged = tmp_path / "genuine.db", tmp_path / "forged.db"
    for db in (genuine, forged):
        with SqliteArtifactRegistry(db):
            pass
    conn = sqlite3.connect(str(forged))
    try:
        conn.execute("DROP TABLE IF EXISTS effect_records")
        conn.execute(f"PRAGMA user_version = {stamp}")
        conn.commit()
    finally:
        conn.close()

    SqliteArtifactRegistry(genuine, read_only=read_only).close()
    with pytest.raises(CrossRuntimeSchemaError, match="without the effect_records table"):
        SqliteArtifactRegistry(forged, read_only=read_only)
