# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The shipped registry tests for sessions, checkpoints and transfer records,
run unchanged against the SQLite registry and the Postgres binding.

Each function in ``_COLLECTED`` is imported from the module that owns it and
collected here a second time, under this module's ``registry`` fixture, which
``registry_factory`` builds for each backend: same assertions, two backends.
The conformance kit's session scenarios take the factory itself. The Postgres
arm carries the ``real_substrate`` mark and skips unless ``CCS_TEST_PG_DSN``
names an owner DSN and the ``coherent-row`` extra (psycopg) is installed. It
provisions its own ``ccs_parity_it`` schema for each test and drops it
afterwards, so run it with ``-n 0`` against a server no other run is using.
The binding does not host artifact registration yet, so the Postgres arm's
registry registers an artifact by writing its rows through the owner
connection.

The SQLite suite has no registry-level session tests outside the conformance
kit; the binding's own session tests are in ``test_postgres_registry.py``.

Left out, with the reason each cannot run on the binding as written:

- ``test_the_invalid_move_is_logged_under_the_handoff_trigger``,
  ``test_a_supersession_moves_no_row_and_logs_nothing`` and
  ``test_a_raise_mid_apply_rolls_every_path_back``: they observe or inject
  faults through a state log, and the binding keeps none.
- ``test_a_principal_binding_or_a_grant_row_makes_a_successor_known``: the
  binding does not host caller principals yet.
- ``test_a_stored_cause_this_build_does_not_know_is_read_back``,
  ``test_sqlite_eviction_ages_from_the_artifacts_last_update_when_later``,
  ``test_a_record_survives_close_and_reopen``,
  ``test_a_read_only_handle_serves_the_record_and_refuses_the_mutators`` and
  ``test_a_migrated_table_enforces_the_cascade``: SQLite internals, reopen,
  read-only handles or artifact removal; the binding's own tests cover the
  unknown cause and the aging rule.
- ``test_v3_to_v4_to_v5_walk_lands_v5_ddl_at_v5_stamp``,
  ``test_v4_to_v5_preserves_existing_data``,
  ``test_sigkill_mid_v4_to_v5_migration_leaves_bootable_pre_state`` and
  ``test_sqlite_checkpoint_survives_reopen``: SQLite migrations and reopen.
- ``test_memory_eviction_ages_from_the_records_own_update_alone``,
  ``test_inmemory_checkpoints_are_process_scoped`` and
  ``test_parity_same_sequence_same_observable_state``: they build in-memory
  registries themselves.
- The other registration-claim tests in ``test_workspace_registration.py``:
  they create the checkpoint through the coordinator service; the binding's
  own test races two claimants.
- The kit's restart-survival scenario: its surviving branch needs a store
  file and served bytes, and the binding is hash-only, so a session read goes
  to the data plane. The binding's own tests read one session from two
  registries.
"""

from __future__ import annotations

import importlib
import os
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

from tests.backend_conformance import kit

_SCHEMA = "ccs_parity_it"
_TENANT = "parity"

_COLLECTED = {
    "tests.coordinator.test_transfer_record": (
        "test_a_transfer_records_the_session_level_giver_and_the_holding_composite",
        "test_get_answers_none_for_a_path_never_handed_off",
        "test_a_write_shape_handoff_moves_the_epoch_and_a_read_shape_does_not",
        "test_the_givers_second_transfer_supersedes_its_live_record",
        "test_a_late_resend_of_the_superseded_tuple_never_supersedes_back",
        "test_another_givers_transfer_of_a_live_path_is_refused_naming_the_pair",
        "test_an_exact_resend_of_a_live_record_answers_its_status_and_moves_nothing",
        "test_an_exact_resend_with_no_intervening_read_is_still_answered_transferred",
        "test_an_exact_resend_after_decline_or_withdraw_answers_that_status",
        "test_an_ended_record_does_not_stand_in_for_the_hold_check",
        "test_a_giver_that_re_read_hands_the_path_on_again_after_a_withdraw",
        "test_a_resend_after_the_version_moved_answers_not_held",
        "test_a_supersession_still_meets_the_self_unknown_and_write_holder_refusals",
        "test_a_path_the_presented_composite_does_not_hold_is_refused",
        "test_an_unknown_artifact_is_refused_as_not_held",
        "test_not_held_wins_over_a_foreign_write_holder",
        "test_a_read_under_a_foreign_write_holder_is_refused",
        "test_an_unconfirmed_version_is_refused_and_writes_no_record",
        "test_a_transfer_to_the_callers_own_session_is_refused",
        "test_an_unresolved_successor_with_no_binding_or_grant_row_is_unknown",
        "test_a_mixed_request_commits_the_admitted_path_and_leaves_the_refused_one",
        "test_liveness_at_the_transfer_version_follows_the_ended_statuses",
        "test_a_record_whose_version_moved_is_not_live_whatever_its_label",
        "test_the_status_write_sets_status_counterparty_and_updated_at",
        "test_the_status_write_refuses_a_status_no_row_may_carry",
        "test_a_transfer_deciding_a_cause_outside_the_vocabulary_stores_nothing",
        "test_the_status_write_on_a_path_with_no_record_raises",
        "test_eviction_removes_an_ended_record_once_older_than_the_age",
        "test_eviction_never_removes_a_live_record_whatever_its_age",
        "test_eviction_removes_a_pending_record_whose_version_moved",
    ),
    "tests.coordinator.test_workspace_checkpoints": (
        "test_create_and_read_roundtrip",
        "test_unknown_checkpoint_reads_empty",
        "test_list_checkpoints_ordered_by_created_at",
        "test_duplicate_checkpoint_id_rejected",
        "test_duplicate_member_path_rejects_whole_manifest",
        "test_owner_absent_fail_closed",
        "test_restore_status_update_roundtrip",
        "test_restore_status_unknown_checkpoint_raises",
        "test_member_restore_progress_roundtrip",
        "test_member_restore_unknown_member_raises",
        "test_member_pin_update_preserves_tier_when_none",
        "test_member_pin_failure_downgrades_tier_loudly",
        "test_member_pin_unknown_member_raises",
        "test_pin_refcount_inc_dec_roundtrip",
        "test_pin_refcount_never_negative",
        "test_pin_refcount_unknown_checkpoint_raises",
    ),
    "tests.coordinator.test_workspace_registration": ("test_registry_refuses_a_pre_registered_header",),
}

for _module_name, _names in _COLLECTED.items():
    _module = importlib.import_module(_module_name)
    for _name in _names:
        globals()[_name] = getattr(_module, _name)


@dataclass
class _SqliteArm:
    """Mints SQLite registries on one file under the test's ``tmp_path``."""

    tmp_path: Path
    _handles: list[Any] = field(default_factory=list)

    def __call__(self) -> Any:
        from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry  # noqa: PLC0415

        handle = SqliteArtifactRegistry(self.tmp_path / "registry-parity.db")
        self._handles.append(handle)
        return handle

    def close_all(self) -> None:
        for handle in self._handles:
            handle.close()

    @property
    def db_path(self) -> Path | None:
        return self.tmp_path / "registry-parity.db"


def _seeding_registry_class() -> type:
    """The binding, with registration done by the owner connection: the
    artifact row and its anchor, as the store's functions expect them."""
    import psycopg  # noqa: PLC0415 - the live arm needs the extra

    from ccs.coordinator.postgres.registry import PostgresArtifactRegistry  # noqa: PLC0415

    class _SeedingRegistry(PostgresArtifactRegistry):
        def register_artifact(self, artifact: Any, content: str) -> None:
            cfg = self._config
            with psycopg.connect(cfg.dsn, autocommit=True) as conn, conn.transaction():
                conn.execute(
                    f"INSERT INTO {cfg.schema}.artifacts (tenant_id, artifact_id, name, version, content_hash, "
                    "size_tokens, updated_at) VALUES (%s, %s, %s, %s, %s, %s, now())",
                    (cfg.tenant, artifact.id.hex, artifact.name, artifact.version, artifact.content_hash,
                     artifact.size_tokens),
                )
                conn.execute(
                    f"INSERT INTO {cfg.schema}.anchor (tenant_id, artifact_id) VALUES (%s, %s)",
                    (cfg.tenant, artifact.id.hex),
                )

    return _SeedingRegistry


@dataclass
class _PostgresArm:
    """Mints binding registries on a freshly provisioned schema."""

    dsn: str
    _handles: list[Any] = field(default_factory=list)

    def __post_init__(self) -> None:
        import psycopg  # noqa: PLC0415 - the live arm needs the extra

        from ccs.coordinator.postgres import provisioning  # noqa: PLC0415

        with psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute(f"DROP SCHEMA IF EXISTS {_SCHEMA} CASCADE")
        with psycopg.connect(self.dsn) as conn:
            conn.execute(provisioning.render_provisioning_sql(_SCHEMA, provisioning._PROVISIONING_ROLE))

    def __call__(self) -> Any:
        from ccs.coordinator.postgres.registry import PostgresRegistryConfig  # noqa: PLC0415

        handle = _seeding_registry_class()(PostgresRegistryConfig(dsn=self.dsn, schema=_SCHEMA, tenant=_TENANT))
        self._handles.append(handle)
        return handle

    def close_all(self) -> None:
        import psycopg  # noqa: PLC0415 - the live arm needs the extra

        for handle in self._handles:
            handle.close()
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute(f"DROP SCHEMA IF EXISTS {_SCHEMA} CASCADE")

    @property
    def db_path(self) -> Path | None:
        return None


def _postgres_arm() -> _PostgresArm:
    dsn = os.environ.get("CCS_TEST_PG_DSN")
    if not dsn:
        pytest.skip("set CCS_TEST_PG_DSN (owner DSN) to run the Postgres arm of the parity suite")
    pytest.importorskip("psycopg", reason="the Postgres arm needs the coherent-row extra")
    return _PostgresArm(dsn)


@pytest.fixture(params=["sqlite", pytest.param("postgres", marks=pytest.mark.real_substrate)])
def registry_factory(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Any]:
    """A factory of registries for one backend, closed and cleaned up after
    the test. It is a conformance-kit factory, so kit scenarios take it."""
    factory = _SqliteArm(tmp_path) if request.param == "sqlite" else _postgres_arm()
    try:
        yield factory
    finally:
        factory.close_all()


@pytest.fixture
def registry(registry_factory: Any) -> Any:
    """The registry every collected test takes, from this module's factory."""
    return registry_factory()


def test_capture_never_mixes_a_batch(registry_factory: Any) -> None:
    kit.assert_capture_never_mixes_a_batch(registry_factory)


def test_session_fail_closed_on_foreign_and_reaped(registry_factory: Any) -> None:
    kit.assert_session_fail_closed_on_foreign_and_reaped(registry_factory)
