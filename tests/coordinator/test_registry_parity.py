# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The shipped registry tests for checkpoints, their registration claim and
the coordinator service's restore registration, transfer records, caller
principals, forgetting an agent, foreign-write detection, conflict counts,
the basis commit and the read-generation fence, run unchanged against the
SQLite registry and the Postgres binding, with the conformance kit's commit,
fence, epoch, session, basis, forget and liveness-source scenarios and this
module's own tests of the coordinator's write grant and the commit under it,
heartbeats, reclamation records, holders, preemption notices, the extended
reads and the status snapshot.

Each function in ``_COLLECTED`` is imported from the module that owns it and
collected here a second time, under this module's ``registry`` fixture, which
``registry_factory`` builds for each backend: same assertions, two backends.
The caller-principal module's ``svc`` fixture and the workspace-registration
module's ``service`` fixture come with their tests, under the same names, so
each service is built over this module's registry.
The conformance kit's scenarios take the factory itself. The liveness-source
scenario checks each registry against what its class declares: the SQLite
registry keeps the tick a caller sent, as given, and the binding stamps the
store's clock. This module's own tests take a stamp's expected value from
``_liveness_stamps``, which says which is which apart from those declarations.
The Postgres arm carries the ``real_substrate`` mark and skips unless
``CCS_TEST_PG_DSN`` names an owner DSN and the ``coherent-row`` extra
(psycopg) is installed. Each test gets a schema and roles of its own from
``_pg_app_role``, dropped afterwards. Its registries log in as the role the
provisioning script grants to, and the bind refuses any login that holds more,
so a member that needs a right the script does not grant fails here. What a
test reads or writes past the registry goes through the owner DSN. Run it with
``-n 0`` on a database no other run is using: every test changes that
database's grants, and Postgres refuses two such changes at once.

The SQLite suite has no registry-level session tests outside the conformance
kit; the binding's own session tests are in ``test_postgres_registry.py``.

From ``test_service_acquire_or_fail.py``, ``test_service_handoff.py`` and
``test_commit_landing_service.py`` only tests of taking a file for writing are
collected. The rest cover other calls or the service's own marks, or build
their registries themselves. One of them ends differently on the binding: a
handoff's label that cannot be written leaves the grant standing on the other
registries, and takes the whole write back here
(``tests/conformance/test_pg_tier1.py``).

Left out, with the reason each cannot run on the binding as written:

- ``test_the_invalid_move_is_logged_under_the_handoff_trigger``,
  ``test_a_supersession_moves_no_row_and_logs_nothing`` and
  ``test_a_raise_mid_apply_rolls_every_path_back``: they observe or inject
  faults through a state log, and the binding keeps none.
- ``test_a_stored_cause_this_build_does_not_know_is_read_back``,
  ``test_sqlite_eviction_ages_from_the_artifacts_last_update_when_later``,
  ``test_a_record_survives_close_and_reopen``,
  ``test_a_read_only_handle_serves_the_record_and_refuses_the_mutators`` and
  ``test_a_migrated_table_enforces_the_cascade``: SQLite internals, reopen,
  read-only handles or migrations; the binding's own tests cover the unknown
  cause and the aging rule.
- ``test_fresh_db_is_created_at_the_head_with_the_transfer_table``,
  ``test_a_migrated_transfer_table_equals_a_fresh_one``,
  ``test_v7_origin_walk_lands_the_transfer_table_at_the_head_stamp``,
  ``test_a_crash_before_the_v9_stamp_leaves_a_bootable_v8`` and
  ``test_a_v9_stamp_without_the_transfer_table_is_refused``: SQLite schema
  steps; the binding's tables are the provisioning script's.
- ``test_fresh_v5_init_complete``,
  ``test_v3_to_v4_to_v5_walk_lands_v5_ddl_at_v5_stamp``,
  ``test_v4_to_v5_preserves_existing_data``,
  ``test_sigkill_mid_v4_to_v5_migration_leaves_bootable_pre_state``,
  ``test_v5_stamp_without_checkpoint_tables_is_refused``,
  ``test_node_v3_db_still_refused`` and
  ``test_sqlite_checkpoint_survives_reopen``: SQLite schema steps, migrations
  and reopen.
- ``test_memory_eviction_ages_from_the_records_own_update_alone``,
  ``test_inmemory_checkpoints_are_process_scoped`` and
  ``test_parity_same_sequence_same_observable_state``: they build in-memory
  registries themselves.
- ``test_in_memory_first_observation_race_mints_one_artifact``,
  ``test_concurrent_claimants_have_exactly_one_winner`` and
  ``test_receiver_and_claim_survive_a_restart`` in
  ``test_workspace_registration.py``: they build in-memory or SQLite
  registries themselves, to gate a name scan, race claimants over one
  in-memory registry or one SQLite file, or reopen one. The binding's own
  tests race two registration claimants and two coordinators resolving one
  path.
- ``test_a_restart_forgets_no_committer_on_its_own``,
  ``test_a_forget_that_fails_partway_changes_nothing`` and
  ``test_a_read_only_registry_refuses_to_forget``: they build SQLite
  registries themselves, to reopen one, inject a fault into its connection or
  open it read-only. The binding's forget is one call to the store, which
  rolls the whole call back on any error.
- The shipped notice tests outside ``test_forget_agent.py``: those in
  ``test_claude_code_coordinator_server.py``, ``test_claude_code_lifecycle.py``,
  ``test_session_wire_and_boundary.py`` and ``test_basis_gate_http.py`` build a
  SQLite coordinator themselves, and those in ``test_registry_fold_merge.py``
  need the SQLite registry's fold index. No other shipped test takes a
  ``registry`` fixture for notices, so this module's own notice tests cover
  the five notice members on both backends.

Left out of ``test_caller_principal.py``:

- ``test_a_miss_is_cached_and_this_services_own_claim_replaces_it``,
  ``test_cached_only_never_reads_the_store``,
  ``test_a_bind_attempt_that_raises_drops_a_cached_unbound_answer`` and
  ``test_an_unbound_answer_read_before_a_bind_is_not_cached_after_it``: they
  patch the registry's reads and binds to pin the service's cache over a
  store only one coordinator binds into. The binding declares that other
  coordinators bind into its store, so its service caches bound answers only;
  the binding's own tests run two coordinators on one store.
- ``test_an_unbound_answer_read_before_a_peer_binds_does_not_refuse_the_holder``,
  ``test_an_unbound_answer_read_before_a_peer_binds_does_not_admit_an_absent_principal``
  and ``test_in_memory_binding_is_process_scoped_as_declared``: they build
  in-memory registries themselves.
- ``test_the_bound_predicate_reads_the_durable_store_after_a_restart``,
  ``test_sqlite_binding_survives_a_restart_through_the_durable_tier`` and the
  schema-step tests (``test_fresh_db_is_created_with_the_principal_table``,
  ``test_v7_db_gains_the_principal_table_and_keeps_its_data``,
  ``test_v6_origin_walk_lands_the_table_at_the_head_stamp``,
  ``test_upgraded_and_fresh_principal_tables_are_identical``,
  ``test_a_crash_before_the_v8_stamp_leaves_a_bootable_v7`` and
  ``test_a_v8_stamp_without_the_principal_table_is_refused``): SQLite reopen
  and migrations.
- ``test_mint_nonce_shape_is_pinned_on_both_sides_of_each_bound``,
  ``test_refusal_reasons_are_distinct_and_never_a_hold``,
  ``test_a_route_refusal_carries_exactly_the_two_route_reasons``,
  ``test_the_principal_store_is_a_coordinator_registry_member`` and
  ``test_no_interface_module_owns_a_table``: they take no registry.

From ``test_foreign_write_instrumentation.py``, every test that takes the
``registry`` fixture is collected. Left out:

- ``test_two_runs_against_one_store_produce_two_rows``,
  ``test_counts_and_runs_survive_close_and_reopen`` and
  ``test_reopening_does_not_recount_an_unchanged_divergence``: they reopen a
  SQLite file; the binding's own tests tick a run from each of two handles on
  one store.
- ``test_a_writer_open_creates_every_table``,
  ``test_a_read_only_open_creates_neither_table``,
  ``test_read_only_handle_tolerates_a_pre_instrumentation_store``,
  ``test_a_writer_handle_raises_on_a_missing_detection_table`` and
  ``test_detection_writes_touch_no_artifact_row``: they create, drop or read
  the tables of a SQLite file, or open it read-only; the binding's tables are
  the provisioning script's.
- ``test_outcome_vocabulary_is_exactly_three`` and
  ``test_both_backends_expose_the_same_detection_surface``: they take no
  registry.

From ``test_conflict_instrumentation.py`` and ``test_basis_registry.py``,
every test that takes the ``registry`` fixture is collected. Left out:

- ``test_sqlite_counts_survive_registry_reopen``,
  ``test_base_exception_in_callback_propagates_clean_after_commit`` and
  ``test_base_exception_in_callback_propagates_clean_after_commit_all``: they
  build SQLite registries themselves, to reopen one or keep using one after
  a callback's ``SystemExit``; the binding's own tests read the totals
  through a second handle and after a close and a reopen, and let a
  callback's ``SystemExit`` through each refusing commit.
- ``test_read_only_handle_tolerates_pre_instrumentation_db`` and
  ``test_read_only_handle_serves_persisted_counts``: they open a SQLite file
  read-only, or drop its counter table; the binding has no read-only handle,
  and its table is the provisioning script's.
- ``test_offline_reader_reads_a_closed_db``,
  ``test_offline_reader_missing_file_raises_not_zero``,
  ``test_offline_reader_reports_zero_for_a_conflict_free_db`` and
  ``test_offline_reader_tolerates_a_pre_instrumentation_db``: the offline
  reader reads a SQLite file, never a registry.
- ``test_in_memory_registering_the_same_id_again_mints_a_new_registration``,
  ``test_sqlite_registration_is_the_row_id_and_a_reregistered_path_gets_a_new_one``
  and ``test_in_memory_peer_cannot_land_between_the_basis_compare_and_the_commit``:
  each builds the registry it names; the kit's basis scenario above and the
  binding's own tests cover its registrations and a writer racing a basis
  commit.

From ``test_fencing.py``, every test that takes the ``registry`` fixture is
collected. Its two helpers that move a generation behind the registry's back
write the binding's store through an owner connection, as they write the
SQLite file directly. Left out:

- ``test_conflict_detail_pair_is_compared_but_not_in_repr``,
  ``test_stale_read_generation_treats_a_malformed_pair_as_absent`` and
  ``test_reclaim_trigger_constants_are_equal_across_registries``: they take
  no registry.

From ``test_workspace_registration.py``, every test that takes the
``registry`` or ``service`` fixture is collected; the three it leaves out
build their own registries, as named above.

From ``test_effect_records.py``, every test of ``TestEffectRecordContract``
runs through a subclass defined here, under this module's ``registry``, and
the Protocol-parameter check is collected. The subclass states the binding's
version of one:

- ``test_stated_limit_a_member_without_a_registration_misses_its_input_registered_again``:
  the shipped registries restart a path removed and registered again at the
  owner generation it had, so the member without a registration is admitted.
  The binding continues a removed name's generation one above the last, so on
  the binding that member is refused stale as well.

Four module-level tests that count the store's rows run here with a count
read from either store: ``test_only_the_begins_and_the_settles_change_a_record``,
``test_a_refused_begin_adds_no_row``, ``test_a_stale_begin_adds_no_row`` and
``test_a_begin_race_stores_one_row``. Left out: the tests that read the
SQLite file's columns, the restart-durability check, the in-memory and
SQLite hold and lock checks, and those that build registries themselves; the
binding's own tests read its stored columns, its durable flag and its
racing handles.
"""

from __future__ import annotations

import importlib
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from functools import partial
from itertools import product
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest

from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.registry_protocol import TransferRequest
from ccs.coordinator.service import CoordinatorService
from ccs.core.exceptions import (
    EFFECT_BASIS_STALE_REASON,
    CoherenceError,
    CommitNotAllowed,
    GiverFenced,
    OtherHolder,
)
from ccs.core.states import MESIState, TransientState
from ccs.core.types import (
    Artifact,
    CommitAllEntry,
    EffectBeginRefused,
    EpochClaim,
    MultiCommitConflict,
    MultiCommitResult,
)
from ccs.testing.backend_conformance import kit
from tests import test_effect_records as _effect_records
from tests.conformance._pg_races import shipped_function, with_instead
from tests.coordinator import test_commit_landing_service as _commit_landing
from tests.coordinator._liveness_stamps import stamped
from tests.coordinator._pg_app_role import AppRoleStore, app_role_store, owner_dsn
from tests.coordinator.test_caller_principal import svc as svc  # noqa: F401 - the home module's fixture
from tests.coordinator.test_workspace_registration import service as service  # noqa: F401 - the home module's fixture
from tests.effect_basis_helpers import BasisInput, current_basis
from tests.test_effect_records import TestEffectRecordContract as _SharedEffectRecordContract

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
        "test_the_library_delete_verb_drops_the_record",
        "test_a_principal_binding_or_a_grant_row_makes_a_successor_known",
    ),
    "tests.coordinator.test_caller_principal": (
        "test_first_claim_mints_and_a_second_claim_without_the_nonce_is_refused",
        "test_a_claim_presenting_no_nonce_is_refused_and_binds_nothing",
        "test_a_claim_with_no_nonce_on_a_bound_identity_does_not_become_it",
        "test_a_lost_mint_response_is_recovered_by_the_same_nonce",
        "test_after_a_lost_response_a_different_nonce_still_does_not_become_it",
        "test_concurrent_first_claims_bind_one_principal",
        "test_one_nonce_does_not_carry_across_identities",
        "test_a_peer_naming_another_identity_without_its_principal_is_refused",
        "test_a_well_formed_principal_is_foreign_to_every_identity_but_its_own",
        "test_an_unclaimed_identity_admits_no_principal",
        "test_a_caller_naming_a_peer_session_gets_no_attributed_identity",
        "test_the_binding_is_readable_through_a_public_predicate",
        "test_releasing_a_session_leaves_the_principal_row",
        "test_principals_are_invisible_to_the_session_enumeration_and_count",
        "test_minting_principals_does_not_consume_snapshot_session_slots",
        "test_bind_returns_the_bound_pair_and_never_rebinds",
        "test_bind_keys_by_identity",
        "test_a_session_sweep_past_the_age_ceiling_leaves_the_principal_row",
        "test_a_write_with_a_valid_principal_records_the_composite_writer",
        "test_a_different_principal_records_a_different_writer",
        "test_attribution_admits_no_principal_only_while_the_identity_is_unbound",
        "test_two_subagents_of_one_session_keep_distinct_writers",
        "test_a_grant_reclaimed_by_the_sweep_leaves_the_principal_valid",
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
    "tests.coordinator.test_workspace_registration": (
        "test_empty_writes_typed_empty_never_calls_commit_all",
        "test_unknown_checkpoint_raises_typed_checkpoint_unknown",
        "test_duplicate_paths_and_blank_fingerprint_rejected",
        "test_first_observation_mints_hash_only_at_v1_and_skips",
        "test_known_artifact_commits_forward_and_invalidates_peer",
        "test_hash_identical_member_skipped_no_bump",
        "test_pessimistic_holder_refuses_batch_all_or_nothing",
        "test_superseded_controller_refused_by_fence",
        "test_abort_event_fails_commit_path_closed",
        "test_registered_status_accepted_and_round_trips",
        "test_workspace_member_registered_pure_read_never_mints",
        "test_non_member_path_refused_before_any_mint",
        "test_non_member_path_never_bumps_a_known_artifact",
        "test_member_at_foreign_fingerprint_refused",
        "test_member_captured_without_fingerprint_matches_nothing",
        "test_membership_refusal_is_all_or_nothing",
        "test_owner_authorizes_nothing_any_controller_may_register",
        "test_second_controller_refused_already_registered",
        "test_same_controller_retry_is_idempotent_and_says_so",
        "test_empty_write_set_claims_the_checkpoint",
        "test_named_receiver_binds_the_registration",
        "test_receiver_check_precedes_membership",
        "test_claim_survives_a_held_registration",
        "test_concurrent_claim_loser_refused_before_resolution",
        "test_abort_event_fails_the_claim_closed",
        "test_already_registered_precedes_membership",
        "test_concurrent_own_retry_reports_retry_from_the_claim",
        "test_non_receiver_cannot_drive_restore_progress",
        "test_rival_of_the_registrant_cannot_drive_restore_progress",
        "test_progress_controller_gate_unknown_checkpoint_is_keyerror",
        "test_abort_event_fails_a_gated_progress_write_closed",
        "test_a_claim_cannot_land_between_the_progress_gate_and_its_write",
        "test_registry_claim_first_wins_and_never_rebinds",
        "test_registry_refuses_a_pre_registered_header",
        "test_registering_recorded_content_ends_its_reads",
        "test_a_registration_that_commits_reports_each_read_once",
        "test_each_record_of_a_written_outcome_ends_the_reads",
        "test_a_registration_ends_the_reads_of_a_write_recorded_as_anything_else",
        "test_an_outcome_ends_reads_unless_it_proves_nothing_was_written",
        "test_a_caller_that_ended_the_reads_itself_ends_no_later_one",
        "test_a_restore_leaves_an_admitted_edit_and_ends_a_landed_ones_grant",
        "test_ending_reads_leaves_other_recorded_content_to_the_commit",
        "test_ending_reads_covers_a_file_with_no_recorded_content",
        "test_a_held_registration_still_ends_and_reports_reads",
        "test_ending_reads_again_stops_at_a_version_that_moved",
        "test_ending_reads_of_an_unknown_file_mints_nothing",
        "test_a_member_that_is_no_written_file_ends_no_reads",
        "test_an_abandoned_request_ends_no_reads",
        "test_reads_end_before_the_outcome_is_recorded",
    ),
    "tests.coordinator.test_forget_agent": (
        "test_forgetting_an_ended_identity_removes_its_rows_and_heartbeat",
        "test_forgetting_removes_the_identitys_queued_notices",
        "test_forgetting_leaves_every_other_identitys_records",
        "test_a_transient_with_no_state_counts_as_one_row",
        "test_a_peers_write_grants_do_not_stop_the_forget",
        "test_a_row_that_records_a_reclaim_stays",
        "test_a_reclaim_row_the_identity_read_again_stays_as_invalid",
        "test_an_identity_that_holds_a_write_grant_is_not_forgotten",
        "test_a_forgotten_identitys_commit_is_admitted_on_version_alone",
        "test_the_service_forget_deletes_nothing_once_its_watchdog_has_answered",
        "test_the_liveness_sweep_forgets_the_committer_of_a_session_it_reaps",
        "test_an_effect_gate_forgets_its_committer_when_it_drops_its_session",
        "test_a_dropped_sessions_committer_holding_a_write_grant_is_kept",
        "test_a_fault_in_the_committer_forget_fails_the_sweep",
    ),
    "tests.test_conflict_instrumentation": (
        "test_version_mismatch_increments_exactly_one_cell",
        "test_stale_read_generation_counted_distinctly",
        "test_other_holder_counted_distinctly",
        "test_win_counts_nothing_and_zero_is_the_reported_result",
        "test_counting_leaves_the_deny_and_arbitration_state_byte_stable",
        "test_callbacks_fire_with_typed_fields",
        "test_raising_callback_does_not_alter_the_outcome",
        "test_commit_all_conflicts_are_counted_per_failing_member",
        "test_repeat_conflicts_accumulate",
    ),
    "tests.test_basis_registry": (
        "test_basis_rows_changes_nothing",
        "test_basis_rows_carry_the_recorded_content_hash",
        "test_a_moved_basis_writes_nothing_and_counts_no_conflict",
        "test_a_changed_target_is_a_basis_move",
        "test_an_unchanged_basis_wins_as_commit_cas_does",
        "test_an_unchanged_basis_is_refused_as_commit_cas_refuses",
        "test_a_record_written_only_by_compare_and_swap_works_as_a_member",
        "test_a_target_listed_at_another_version_is_refused",
        "test_more_ids_than_one_statement_binds_are_refused",
    ),
    "tests.test_basis_gate_service": (
        "test_a_member_naming_the_recorded_hash_proceeds_and_commits",
        "test_a_member_built_from_bytes_no_longer_recorded_holds_and_writes_nothing",
        "test_a_hashed_member_of_a_row_recording_no_hash_holds_claim_absent",
        "test_a_commit_naming_no_hash_records_the_hash_of_its_body",
        "test_a_moved_version_keeps_its_reason_whatever_hash_is_named",
        "test_a_version_move_and_a_content_difference_are_both_named_in_request_order",
        "test_a_target_outside_the_basis_naming_another_hash_holds_on_the_target",
    ),
    "tests.test_foreign_write_instrumentation": (
        "test_an_unknown_outcome_is_refused",
        "test_first_observation_of_a_content_counts",
        "test_repeating_the_same_disk_hash_never_recounts",
        "test_a_second_distinct_content_counts_again",
        "test_the_edge_gate_is_per_artifact_not_global",
        "test_a_new_content_under_a_different_outcome_still_counts",
        "test_three_outcome_buckets_are_counted_independently",
        "test_zero_detections_is_an_empty_mapping_not_an_error",
        "test_a_fresh_store_has_no_observation_row",
        "test_a_tick_opens_this_run_and_later_ticks_extend_it",
        "test_distinct_counts_are_not_transposed_between_outcomes",
        "test_a_second_note_on_the_same_run_id_overwrites_rather_than_raising",
        "test_notes_from_separate_runs_come_back_in_observation_order",
    ),
    "tests.test_fencing": (
        "test_parity_owner_generation_bumps_on_reclaim_only",
        "test_parity_read_generation_captured_at_claim",
        "test_parity_commit_cas_fence_rejects_superseded_reader",
        "test_parity_absent_read_generation_admits_version_cas_arbitrates",
        "test_parity_sweep_reclaim_refusal_names_the_lost_token",
        "test_parity_version_mismatch_still_names_the_lost_token",
        "test_parity_other_holder_refusal_carries_an_equal_pair",
        "test_parity_refusal_reports_a_claim_ahead_of_the_owner_as_is",
        "test_parity_pessimistic_fence_raise_carries_the_pair",
        "test_parity_pessimistic_fence_rejects_superseded_committer",
        "test_transient_timeout_eviction_bumps_and_fences",
        "test_commit_fence_raise_clears_mwb_transient",
        "test_parity_version_and_generation_is_one_pair",
        "test_parity_fetch_downgrade_preserves_superseded_read_generation",
        "test_parity_own_fetch_read_captures_current_epoch",
        "test_parity_fetch_regrant_within_me_leaves_read_generation_unchanged",
    ),
    "tests.test_effect_records": ("test_the_registry_is_an_effect_record_store_with_the_protocols_parameters",),
    "tests.test_service_acquire_or_fail": (
        "test_an_exclusive_holder_refuses_an_opted_in_writer_and_nothing_changes",
        "test_a_modified_holder_refuses_and_stays_modified",
        "test_shared_readers_are_not_holders",
        "test_a_holders_own_repeat_is_admitted",
        "test_sibling_subagents_refuse_each_other",
        "test_a_subagent_is_refused_on_a_file_its_parent_holds",
        "test_a_parent_is_refused_on_a_file_its_subagent_holds",
        "test_the_giver_fence_answers_before_the_holder_check",
        "test_a_refused_bystander_leaves_the_records_label_alone",
        "test_a_bystander_on_an_unheld_pending_record_is_admitted_and_overtakes",
        "test_an_ordinary_write_still_displaces_a_holder",
        "test_two_opted_in_writers_held_together_end_with_one_grant",
    ),
    "tests.test_service_handoff": (
        "test_the_givers_pessimistic_acquire_is_refused_and_leaves_the_successor_alone",
        "test_after_a_bystanders_acquire_a_withdraw_or_decline_still_lifts_the_fence",
        "test_an_accept_after_a_bystanders_acquire_answers_overtaken",
        "test_the_successors_acquire_completes_the_record_and_a_read_does_not",
        "test_the_successors_acquire_after_an_overtake_completes_the_record",
    ),
    "tests.coordinator.test_commit_landing_service": (
        "test_a_plain_write_from_another_session_inside_the_window_is_refused_and_changes_nothing",
        "test_the_committers_own_plain_write_is_admitted_whichever_of_its_agents_sends_it",
        "test_a_write_refused_by_another_holder_leaves_an_expired_mark_for_the_next_admit",
        "test_a_probe_taken_after_the_bytes_land_admits_and_clears_the_mark",
        "test_a_write_with_no_probe_is_never_refused",
    ),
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

    def reopen(self, registry: Any) -> Any:
        """The same file on a new handle, the first one closed, as after a restart."""
        registry.close()
        return self()

    def close_all(self) -> None:
        for handle in self._handles:
            handle.close()

    @property
    def db_path(self) -> Path | None:
        return self.tmp_path / "registry-parity.db"


def _counted(name: str, schema: str, counter: str) -> str:
    """The store's function, counting its calls from a client: one of them
    calls another, and that is not a second commit."""
    begin = "\nBEGIN\n"
    count = f"    PERFORM nextval('{counter}') WHERE current_query() LIKE '%.{name}(%';\n"
    return with_instead(begin + count, begin, shipped_function(name, schema))


@dataclass
class _PostgresArm:
    """Mints binding registries that log in as the coordinator's own role."""

    store: AppRoleStore
    # Every call binds the same tenant of the one schema, so the kit races two handles.
    opens_one_store: bool = True
    _handles: list[Any] = field(default_factory=list)

    @property
    def open_registry(self) -> Callable[[], Any]:
        """What opens one registry on the store, in this process or another."""
        from ccs.coordinator.postgres.registry import PostgresArtifactRegistry, PostgresRegistryConfig  # noqa: PLC0415

        config = PostgresRegistryConfig(
            dsn=self.store.url(), schema=self.store.schema, tenant=_TENANT, require_app_role=True,
            # A held commit has to outlast the kit's window on a slow runner too.
            lock_timeout_ms=30_000, statement_timeout_ms=30_000,
        )
        return partial(PostgresArtifactRegistry, config)

    def __call__(self) -> Any:
        handle = self.open_registry()
        self._handles.append(handle)
        return handle

    def reopen(self, registry: Any) -> Any:
        """A new handle bound to the same tenant, the first one closed."""
        registry.close()
        return self()

    @contextmanager
    def hold_basis_write(self, target: UUID) -> Iterator[Callable[[], bool]]:
        """Hold the target's artifact row, which a commit needs for its write
        alone: its basis is compared by then, under every member's anchor. The
        owner holds it, since the registries' own role may lock no row."""
        import psycopg  # noqa: PLC0415 - the live arm needs the extra

        owner = partial(psycopg.connect, self.store.owner_dsn)
        with owner(autocommit=True) as monitor, owner() as holder:
            holder.execute(f"SELECT 1 FROM {self.store.schema}.artifacts WHERE artifact_id = %s FOR UPDATE", (target.hex,))
            waits_there = "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE %s = ANY(pg_blocking_pids(pid)))"
            yield lambda: monitor.execute(waits_there, (holder.info.backend_pid,)).fetchone()[0]

    def count_commits(self) -> Callable[[], int]:
        """Make the store count the commits it is asked to decide, and return
        what reads the count. A sequence keeps it, so that a commit which failed
        and was rolled back counts too."""
        import psycopg  # noqa: PLC0415 - the live arm needs the extra

        schema = self.store.schema
        counter = f"{schema}.commits_decided"
        self.store.run(
            f"CREATE SEQUENCE {counter}", f"GRANT USAGE ON SEQUENCE {counter} TO {self.store.owner_role}",
            *(_counted(name, schema, counter) for name in ("commit_cas", "commit_cas_if_basis", "commit_all")),
        )

        def commits_decided() -> int:
            with psycopg.connect(self.store.owner_dsn) as conn:
                (count, was_used) = conn.execute(f"SELECT last_value, is_called FROM {counter}").fetchone()
            return count if was_used else 0

        return commits_decided

    def store_clock_arm(self) -> kit.StoreClockArm:
        """What lets another process open this store, and a heartbeat be moved
        back in it as its owner."""
        return kit.StoreClockArm(self.open_registry, self._set_heartbeat_back)

    def _set_heartbeat_back(self, agent_id: UUID, seconds: int) -> None:
        self.store.run(
            f"UPDATE {self.store.schema}.heartbeats SET last_tick = last_tick - {seconds} "
            f"WHERE tenant_id = '{_TENANT}' AND agent = '{agent_id.hex}'"
        )

    def close_all(self) -> None:
        for handle in self._handles:
            handle.close()

    @property
    def db_path(self) -> Path | None:
        return None


@contextmanager
def _postgres_arm() -> Iterator[_PostgresArm]:
    """The arm on a store of its own, its registries closed before the store
    and its roles are dropped."""
    with app_role_store(owner_dsn()) as store:
        factory = _PostgresArm(store)
        try:
            yield factory
        finally:
            factory.close_all()


@pytest.fixture(params=["sqlite", pytest.param("postgres", marks=pytest.mark.real_substrate)])
def registry_factory(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Any]:
    """A factory of registries for one backend, closed and cleaned up after
    the test. It is a conformance-kit factory, so kit scenarios take it."""
    if request.param == "postgres":
        with _postgres_arm() as factory:
            yield factory
        return
    factory = _SqliteArm(tmp_path)
    try:
        yield factory
    finally:
        factory.close_all()


@pytest.fixture
def registry(registry_factory: Any) -> Any:
    """The registry every collected test takes, from this module's factory."""
    return registry_factory()


@pytest.fixture
def win() -> Any:
    """The commit a landing test starts from. Its home module tries every
    route to one. The mark it leaves is the service's own, so one does here."""
    return _commit_landing._commit_cas  # noqa: SLF001


def test_capture_never_mixes_a_batch(registry_factory: Any) -> None:
    kit.assert_capture_never_mixes_a_batch(registry_factory)


def test_session_fail_closed_on_foreign_and_reaped(registry_factory: Any) -> None:
    kit.assert_session_fail_closed_on_foreign_and_reaped(registry_factory)


def test_basis_rows_find_rows_by_registration_and_name(registry_factory: Any) -> None:
    kit.assert_basis_rows_find_rows_by_registration_and_name(registry_factory)


def test_moved_basis_reports_every_move_and_writes_nothing(registry_factory: Any) -> None:
    kit.assert_moved_basis_reports_every_move_and_writes_nothing(registry_factory)


def test_forget_agent_forgets_only_an_ended_identity(registry_factory: Any) -> None:
    kit.assert_forget_agent_forgets_only_an_ended_identity(registry_factory)


# These three race writers on handles of their own, and the SQLite arm's
# handles share one file, whose single-writer lock would refuse the second:
# as in the shipped-backends suite, they run without it, so what they prove is
# what the store's own transactions arbitrate.
@pytest.mark.usefixtures("two_writer_store")
def test_cas_arbitration_one_winner(registry_factory: Any) -> None:
    kit.assert_cas_arbitration_one_winner(registry_factory)
    assert len(registry_factory._handles) == 2, "the two writers shared one handle"


@pytest.mark.usefixtures("two_writer_store")
def test_single_writer_under_contention(registry_factory: Any) -> None:
    kit.assert_single_writer_under_contention(registry_factory)


@pytest.mark.usefixtures("two_writer_store")
def test_peer_cannot_land_between_basis_compare_and_commit(registry_factory: Any) -> None:
    kit.assert_peer_cannot_land_between_basis_compare_and_commit(registry_factory)


def test_declared_restart_survival(registry_factory: Any) -> None:
    """Neither registry of this module keeps bodies."""
    kit.assert_declared_restart_survival(registry_factory, kit.RestartDeclaration.SURVIVES_HASH_ONLY)


def test_fence_rejects_superseded_read_generation(registry_factory: Any) -> None:
    kit.assert_fence_rejects_superseded_read_generation(registry_factory)


def test_peer_fetch_does_not_rearm_superseded_read_generation(registry_factory: Any) -> None:
    kit.assert_peer_fetch_does_not_rearm_superseded_read_generation(registry_factory)


def test_epoch_moves_on_voluntary_release(registry_factory: Any) -> None:
    kit.assert_epoch_moves_on_voluntary_release(registry_factory)


def test_epoch_moves_on_handoff(registry_factory: Any) -> None:
    kit.assert_epoch_moves_on_handoff(registry_factory)


def test_sweep_reclaim_records_its_cause(registry_factory: Any) -> None:
    kit.assert_sweep_reclaim_records_its_cause(registry_factory)


def test_version_and_generation_pair_is_untearable(registry_factory: Any) -> None:
    kit.assert_version_and_generation_pair_is_untearable(registry_factory)


def test_fence_admits_absent_read_generation(registry_factory: Any) -> None:
    kit.assert_fence_admits_absent_read_generation(registry_factory)


class _ThroughTheService:
    """A registry whose compare-and-swap goes through the service, as a commit
    that names the registry's own coordinator epoch where one is required."""

    def __init__(self, registry: Any) -> None:
        self._registry = registry
        self._service = CoordinatorService(registry)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._registry, name)

    def commit_cas(self, artifact_id: UUID, agent_id: UUID, *, tick: int, **commit: Any) -> Any:
        return self._service.commit_cas(
            artifact_id=artifact_id, agent_id=agent_id, issued_at_tick=tick,
            epoch_claim=EpochClaim(self._registry.coordinator_epoch, required=True), **commit,
        )


def test_fence_admits_absent_read_generation_beside_a_named_epoch(registry_factory: Any) -> None:
    """The number is about the store. It says nothing about the claim a read
    was taken under, so a commit that names one and has no claim is admitted."""
    kit.assert_fence_admits_absent_read_generation(lambda: _ThroughTheService(registry_factory()))


@pytest.mark.parametrize("claim", [None, EpochClaim()], ids=str)
def test_local_write_without_epoch_token_is_admitted(registry: Any, claim: EpochClaim | None) -> None:
    """Under a grant and by compare-and-swap, on a registry that compares the
    number too: none is required of a client on the coordinator's machine."""
    service, writer = CoordinatorService(registry), uuid4()
    granted, swapped = (service.register_artifact(name=f"{uuid4().hex}.md", content="one").id for _ in range(2))
    service.write(agent_id=writer, artifact_id=granted)
    service.commit(agent_id=writer, artifact_id=granted, content="two", epoch_claim=claim)
    won = service.commit_cas(
        agent_id=writer, artifact_id=swapped, expected_version=1, content_hash="2" * 64, epoch_claim=claim
    )
    assert isinstance(won, tuple), won
    assert [registry.get_artifact(artifact_id).version for artifact_id in (granted, swapped)] == [2, 2]


def test_a_member_that_must_be_new_is_refused_once_it_has_recorded_content(registry: Any) -> None:
    """A path is registered at version 1 without content, and a first read
    records its content at the same version, so the version alone cannot tell
    a new file from one that is recorded."""
    agent = uuid4()
    (fresh, _), (read, reader), (written, _) = (_with_no_content(registry, name) for name in ("a.md", "b.md", "c.md"))
    assert _record_first(registry, read, reader) == (True, "h-read")
    assert isinstance(registry.commit_all(agent, {written: CommitAllEntry(1, "2" * 64)}), MultiCommitResult)
    before = [registry.get_artifact(artifact) for artifact in (fresh, read, written)]

    versions = {fresh: 1, read: 1, written: 2}
    entries = {key: CommitAllEntry(version, "3" * 64, must_be_new=True) for key, version in versions.items()}
    refused = registry.commit_all(agent, entries)
    assert isinstance(refused, MultiCommitConflict)
    assert {key: (one.reason, one.current_version) for key, one in refused.per_artifact.items()} == {
        read: ("version_mismatch", 1), written: ("version_mismatch", 2),
    }
    assert [registry.get_artifact(artifact) for artifact in (fresh, read, written)] == before
    assert registry.conflict_outcome_totals()[(read, agent, "version_mismatch")] == 1

    landed = registry.commit_all(agent, {fresh: entries[fresh], read: CommitAllEntry(1, "4" * 64)})
    assert isinstance(landed, MultiCommitResult) and landed.versions == {fresh: 2, read: 2}


def test_commit_cas_refusals_carry_the_generation_pair(registry_factory: Any) -> None:
    kit.assert_commit_cas_refusals_carry_the_generation_pair(registry_factory)


def test_commit_all_refusals_carry_each_members_generation_pair(registry_factory: Any) -> None:
    kit.assert_commit_all_refusals_carry_each_members_generation_pair(registry_factory)


def test_commit_all_refuses_a_recorded_member_that_must_be_new(registry_factory: Any) -> None:
    kit.assert_commit_all_refuses_a_recorded_member_that_must_be_new(registry_factory)


def test_fenced_persist_raise_carries_the_generation_pair(registry_factory: Any) -> None:
    kit.assert_fenced_persist_raise_carries_the_generation_pair(registry_factory)


def test_commit_refusal_pairs_come_from_the_decision_snapshot(registry_factory: Any) -> None:
    kit.assert_commit_refusal_pairs_come_from_the_decision_snapshot(registry_factory)


def test_fenced_persist_raise_pair_comes_from_the_decision_snapshot(registry_factory: Any) -> None:
    kit.assert_fenced_persist_raise_pair_comes_from_the_decision_snapshot(registry_factory)


def test_declared_liveness_source_matches_contract(registry_factory: Any) -> None:
    reopened = kit.assert_declared_liveness_source_matches_contract(registry_factory)
    assert reopened is kit.ReopenCheck.STAMPS_KEPT


@pytest.mark.real_substrate
def test_no_callers_clock_decides_who_is_alive_on_postgres() -> None:
    """The kit's own scenario for a store that keeps the time, on the shipped
    backend that has one."""
    with _postgres_arm() as factory:
        kit.assert_liveness_is_backend_sourced(factory, factory.store_clock_arm())


@pytest.mark.real_substrate
def test_a_commit_is_decided_once_whatever_the_answer_on_postgres() -> None:
    """The other registries keep no such number in their store."""
    with _postgres_arm() as factory:
        kit.assert_arbitration_path_has_zero_retries(factory, factory.count_commits())


@pytest.mark.real_substrate
def test_no_commit_misses_an_advance_of_the_coordinator_epoch_on_postgres() -> None:
    """Of the registries here, the Postgres one alone compares the number."""
    with _postgres_arm() as factory:
        kit.assert_epoch_stale_rejected_inside_step(factory, factory.open_registry)


@pytest.mark.real_substrate
def test_a_commit_without_an_epoch_is_refused_where_one_is_required_on_postgres() -> None:
    with _postgres_arm() as factory:
        kit.assert_absent_epoch_rejected_on_routed_write(factory)


@pytest.mark.real_substrate
def test_a_number_the_store_never_gave_out_is_refused_on_postgres() -> None:
    with _postgres_arm() as factory:
        kit.assert_unissuable_comparand_is_rejected(factory)


def test_every_kit_scenario_runs_here() -> None:
    """A scenario added to the kit runs on the Postgres registry too."""
    source = Path(__file__).read_text(encoding="utf-8")
    assert [name for name in vars(kit) if name.startswith("assert_") and f"kit.{name}(" not in source] == []


@pytest.mark.real_substrate
def test_a_basis_compared_in_an_earlier_call_is_caught_on_postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    """The hold stops a commit where a peer can still land: held any wider, it
    would keep the peer off itself, and pass a binding that reads the basis in
    one call and commits the target in a later one."""
    from ccs.coordinator.postgres.registry import PostgresArtifactRegistry  # noqa: PLC0415

    def reads_then_commits(self: Any, basis: Mapping[UUID, int], *args: Any, **cas: Any) -> Any:
        assert all(self.get_artifact(member).version == version for member, version in basis.items())
        return self.commit_cas(*args, **cas)

    monkeypatch.setattr(PostgresArtifactRegistry, "commit_cas_if_basis", reads_then_commits)
    # The peer lands well inside it. A slow server must not close the window first.
    monkeypatch.setattr(kit, "_BASIS_WINDOW_WAIT", 5.0)
    with _postgres_arm() as factory:
        with pytest.raises(AssertionError, match="landed between the basis compare and the commit"):
            kit.assert_peer_cannot_land_between_basis_compare_and_commit(factory)


# --- the coordinator's write grant ------------------------------------------------

# What happened to the file before the writer asks for it: who read, wrote,
# committed, handed it on or gave the handoff up. The writer is an agent of the
# session "writer"; every other actor is a session's own agent.
_BEFORE_A_WRITE = (
    "",
    "a reads",
    "a reads, b reads, writer reads",
    "a writes",
    "a writes, a commits",
    "a writes, a commits, b reads",
    "writer writes",
    "writer writes, writer commits",
    "writer writes, writer commits, a reads",
    "writer reads, a writes",
    "writer reads, writer hands to a",
    "writer writes, writer hands to a",
    "writer reads, writer hands to a, a reads",
    "writer reads, writer hands to a, a declines",
    "writer reads, writer hands to a, a writes",
    "writer reads, writer hands to a, a writes, a commits",
    "a reads, a hands to writer",
    "a writes, a hands to writer",
    "a reads, a hands to writer, b writes",
    "a reads, a hands to writer, writer writes",
    "a reads, a hands to b",
    "a reads, a hands to b, b reads",
    "a reads, a hands to b, b writes",
    "a reads, a hands to b, b declines",
    "a reads, a hands to b, writer writes, b writes, b commits",
)

# What happened to the file before the writer commits. A read after a write is
# one that was answered while the write was in flight. An agent loses its grant
# to the sweep, and is marked by a commit of its own that did not finish.
_BEFORE_A_COMMIT = (
    "",
    "writer reads",
    "a writes",
    "writer writes",
    "writer writes, a reads",
    "writer writes, a reads, b reads",
    "a reads, b reads, writer writes, b reads",
    "writer writes, writer commits",
    "writer writes, writer commits, a reads",
    "writer writes, writer marked",
    "writer writes, writer loses",
    "writer writes, writer loses, a writes, a commits",
    "writer writes, writer loses, writer reads",
    "writer writes, a writes",
    "writer writes, a writes, a commits",
    "writer writes, a writes, writer reads",
    "writer reads, writer hands to a",
    "writer writes, writer hands to a",
    "writer writes, writer hands to a, a writes",
    "writer writes, writer hands to a, b writes",
    "writer writes, writer hands to a, a declines",
    "writer writes, writer hands to a, a declines, writer writes",
    "writer writes, writer hands to a, a writes, a commits",
    "a writes, a hands to writer",
    "a writes, a hands to writer, writer writes",
    "a writes, a hands to writer, writer writes, a reads",
    "a reads, a hands to b, writer writes, b reads",
)


class _Cast:
    """The sessions and agents of one case, by name, and one path."""

    def __init__(self, registry: Any, name: str) -> None:
        self.service, self.registry = CoordinatorService(registry), registry
        self.path = self.service.register_artifact(name=name, content="v1").id
        self.sessions = {who: uuid4() for who in ("a", "b", "writer")}
        self.agents = {**self.sessions, "writer": uuid4()}
        self.names = {agent: who for ids in (self.sessions, self.agents) for who, agent in ids.items()}

    def act(self, step: str) -> None:
        who, verb, *rest = step.split()
        agent, session = self.agents[who], self.sessions[who]
        if verb == "reads":
            self.registry.set_agent_state(self.path, agent, MESIState.SHARED, trigger="fetch", tick=1)
        elif verb == "writes":
            self.service.write(agent_id=agent, artifact_id=self.path, caller=session)
        elif verb == "commits":
            self.service.commit(agent_id=agent, artifact_id=self.path, content=f"by {who}", caller=session)
        elif verb == "hands":
            (outcome,) = self.service.transfer(
                giver=session, successor=self.sessions[rest[-1]], holders={self.path: agent}, successor_known=True
            )
            assert outcome.transferred, outcome
        elif verb == "loses":
            self.registry.set_agent_state(self.path, agent, MESIState.INVALID, trigger="reclaim_heartbeat", tick=3)
        elif verb == "marked":
            self.registry.set_agent_transient(self.path, agent, TransientState.MWB, entered_tick=2)
        else:
            assert verb == "declines"
            self.service.decline_transfer(artifact_id=self.path, caller=session)

    def named(self, agent: UUID | None) -> str | None:
        return None if agent is None else self.names[agent]

    def write(self, if_unheld: bool) -> Any:
        """The writer's answer: every signal, or what refused it."""
        try:
            signals = self.service.write(
                agent_id=self.agents["writer"], artifact_id=self.path, caller=self.sessions["writer"],
                if_unheld=if_unheld, issued_at_tick=7,
            )
        except OtherHolder as refused:
            return "held by", self.named(refused.holder_agent_id)
        except GiverFenced as refused:
            return "handed to", self.named(refused.successor), refused.version_at_transfer
        return self._told(signals)

    def _told(self, signals: list[Any]) -> list[tuple[Any, ...]]:
        assert {signal.artifact_id for signal in signals} <= {self.path}
        return sorted(
            (self.named(signal.victim_agent_id), signal.victim_state.name, signal.new_version,
             signal.issued_at_tick, self.named(signal.issuer_agent_id))
            for signal in signals
        )

    def commit_and_tell(self) -> Any:
        """The answer to the writer's commit: the version it wrote and every
        signal, or the refusal in its own words, with what it carries."""
        try:
            landed, signals = self.service.commit(
                agent_id=self.agents["writer"], artifact_id=self.path, content="new", size_tokens=9,
                caller=self.sessions["writer"], issued_at_tick=7,
            )
        except GiverFenced as refused:
            return "handed to", self.named(refused.successor), refused.version_at_transfer
        except CommitNotAllowed as refused:
            return self._in_names(str(refused)), refused.captured_generation, refused.owner_generation
        return replace(landed, id=UUID(int=0)), self._told(signals)

    def _in_names(self, words: str) -> str:
        """A refusal's words, free of what differs between two registries: the
        ids, and the time of the reclaim that each registry recorded."""
        _, reclaimed_at = self.registry.get_last_reclamation(self.agents["writer"], self.path) or ("", None)
        for theirs, name in ((self.agents["writer"], "writer"), (self.path, "path"), (f"at_tick={reclaimed_at}", "then")):
            words = words.replace(str(theirs), name)
        return words

    def left(self) -> dict[str, Any]:
        """What the registry holds for the path once the writer was answered."""
        artifact, generation = self.registry.get_artifact_and_generation(self.path)
        record, live = self.registry.get_transfer_record(self.path) or (None, False)
        return {
            "version": (artifact.version, generation, artifact.content_hash, artifact.size_tokens),
            "states": {self.named(who): state.name for who, state in self.registry.get_state_map(self.path).items()},
            "marks": {self.named(who): mark.name for who, mark in self.registry.get_transient_map(self.path).items()},
            "seen": {who: self.registry.last_observed_version_for(self.path, agent) for who, agent in self.agents.items()},
            "label": record and (record.status, self.named(record.counterparty), live, record.updated_at),
        }

    def commit(self) -> Any:
        """How the writer's commit then ends."""
        try:
            self.act("writer commits")
        except CoherenceError as refused:
            return type(refused).__name__
        return self.registry.get_artifact(self.path).version


def _writes_after(registry: Any, if_unheld: bool, set_clock: Callable[[float], None]) -> dict[str, tuple[Any, ...]]:
    """Every case on a path of its own: the writer's answer, what is left, and
    how its commit ends. The caller's clock has moved on by the write."""
    ended = {}
    for number, before in enumerate(_BEFORE_A_WRITE):
        cast = _Cast(registry, f"write-{number}.md")
        set_clock(1000.5)
        for step in filter(None, before.split(", ")):
            cast.act(step)
        set_clock(2000.5)
        ended[before] = (cast.write(if_unheld), cast.left(), cast.commit())
    return ended


@pytest.mark.parametrize("if_unheld", [False, True], ids=["any", "free-only"])
def test_a_write_ends_as_it_does_on_the_in_memory_registry(
    registry: Any, if_unheld: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The store of the Postgres binding decides a write in one call. Its
    answer, the copies it ends, their marks and the handoff's label with its
    time are those of the sequence the coordinator runs on the other
    registries."""

    def set_clock(now: float) -> None:
        monkeypatch.setattr(time, "time", lambda: now)

    ended = _writes_after(registry, if_unheld, set_clock)
    expected = _writes_after(ArtifactRegistry(), if_unheld, set_clock)

    assert ended == expected
    answers = [answer for answer, _, _ in ended.values()]
    refusals = {answer[0] for answer in answers if isinstance(answer, tuple)}
    assert refusals == ({"handed to", "held by"} if if_unheld else {"handed to"})
    assert {signal[1] for answer in answers if isinstance(answer, list) for signal in answer} >= {"SHARED"}


def _commits_after(registry: Any) -> dict[str, tuple[Any, ...]]:
    """Every case on a path of its own: the answer to the writer's commit, what
    is left, and how its next commit ends."""
    ended = {}
    for number, before in enumerate(_BEFORE_A_COMMIT):
        cast = _Cast(registry, f"commit-{number}.md")
        for step in filter(None, before.split(", ")):
            cast.act(step)
        ended[before] = (cast.commit_and_tell(), cast.left(), cast.commit())
    return ended


def test_a_commit_ends_as_it_does_on_the_in_memory_registry(
    registry: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The store of the Postgres binding takes a commit under a write grant in
    one call. Its answer, the version it writes, the copies it ends and their
    marks are those of the sequence the coordinator runs on the other
    registries."""
    monkeypatch.setattr(time, "time", lambda: 1000.5)
    ended, expected = _commits_after(registry), _commits_after(ArtifactRegistry())

    assert ended == expected
    answers = [answer for answer, _, _ in ended.values()]
    refusals = {answer[0].split(" ")[0] for answer in answers if isinstance(answer[0], str)}
    assert refusals == {"handed", "commit_not_allowed"}
    assert any(answer[0].endswith("reclaimed_by=reclaim_heartbeat then") for answer in answers if isinstance(answer[0], str))
    assert max(len(answer[1]) for answer in answers if isinstance(answer[0], Artifact)) == 2


# --- heartbeats, reclamation records and holders ---------------------------------


def _registered(registry: Any, name: str, artifact_id: UUID | None = None) -> UUID:
    artifact_id = artifact_id or uuid4()
    registry.register_artifact(Artifact(id=artifact_id, name=name, version=1, content_hash="h0"), content="")
    return artifact_id


def _with_no_content(registry: Any, name: str = "first.md") -> tuple[UUID, UUID]:
    """An artifact registered without content, and an agent that read it."""
    artifact_id, reader = registry.resolve_or_register(name, ""), uuid4()
    registry.set_agent_state(artifact_id, reader, MESIState.SHARED, trigger="first_read", tick=1)
    return artifact_id, reader


def _record_first(registry: Any, artifact_id: UUID, reader: UUID, content_hash: str = "h-read") -> tuple[bool, Any]:
    """What the call answered, and the content recorded after it."""
    answered = registry.record_first_content(artifact_id, reader=reader, content_hash=content_hash)
    return answered, registry.get_artifact(artifact_id).content_hash or None


def test_a_read_records_the_first_content_once(registry: Any) -> None:
    """The first read that sends a hash records it, at the version,
    generation, writer and time the artifact has, whatever is held on another
    artifact. No later read replaces it."""
    artifact_id, reader = _with_no_content(registry)
    registry.set_agent_state(_registered(registry, "other.md"), uuid4(), MESIState.EXCLUSIVE, trigger="write", tick=1)
    before = registry.get_artifact_and_generation(artifact_id)
    written = (registry.last_writer_for(artifact_id), registry.get_artifact_updated_at(artifact_id))

    assert _record_first(registry, artifact_id, reader) == (True, "h-read")
    assert _record_first(registry, artifact_id, reader, "h-later") == (False, "h-read")
    after = registry.get_artifact_and_generation(artifact_id)
    assert (after[0].version, after[1]) == (before[0].version, before[1]) == (1, 0)
    assert (registry.last_writer_for(artifact_id), registry.get_artifact_updated_at(artifact_id)) == written


def _end_a_claim(registry: Any, artifact_id: UUID) -> None:
    """One write claim granted, then released without a commit, by an agent
    forgotten since: only the owner generation still tells."""
    editor = uuid4()
    registry.set_agent_state(artifact_id, editor, MESIState.EXCLUSIVE, trigger="write", tick=2)
    registry.set_agent_state(artifact_id, editor, MESIState.INVALID, trigger="invalidate", tick=3)
    assert registry.forget_agent(editor) == 1


@pytest.mark.parametrize("edited", [False, True], ids=["not-edited-since", "edited-since"])
def test_a_name_registered_again_takes_its_first_content_until_it_is_edited(registry: Any, edited: bool) -> None:
    """A store may start a name it removed above owner generation 0. What
    refuses the read's hash is a claim that ended since the registration, not
    the number the name continues from."""
    removed = registry.resolve_or_register("again.md", "h0")
    _end_a_claim(registry, removed)
    registry.remove_artifact(removed)
    artifact_id, reader = _with_no_content(registry, "again.md")
    if edited:
        _end_a_claim(registry, artifact_id)

    assert _record_first(registry, artifact_id, reader) == ((False, None) if edited else (True, "h-read"))


@pytest.mark.parametrize("why", [
    "no-read-grant", "a-revoked-grant", "another-agents-claim", "a-modified-claim", "the-readers-own-claim",
    "a-reclaimed-claim", "a-released-claim", "a-claim-a-fetch-ended", "a-take-over-cut-off", "a-later-version",
    "an-unknown-artifact",
])
def test_a_read_records_no_first_content_when_the_bytes_may_not_be_the_first_version(registry: Any, why: str) -> None:
    artifact_id, reader = _with_no_content(registry)
    editor = reader if why == "the-readers-own-claim" else uuid4()
    if why == "no-read-grant":
        _, reader = _with_no_content(registry, "the-only-one-it-read.md")
    elif why == "a-revoked-grant":
        registry.set_agent_state(artifact_id, reader, MESIState.INVALID, trigger="write", tick=2)
    elif why == "a-later-version":
        artifact_id = uuid4()
        registry.register_artifact(Artifact(id=artifact_id, name="v2.md", version=2, content_hash=None), "")
        registry.set_agent_state(artifact_id, reader, MESIState.SHARED, trigger="first_read", tick=1)
    elif why == "an-unknown-artifact":
        assert registry.record_first_content(uuid4(), reader=reader, content_hash="h-read") is False
        return
    else:
        claim = MESIState.MODIFIED if why == "a-modified-claim" else MESIState.EXCLUSIVE
        registry.set_agent_state(artifact_id, editor, claim, trigger="write", tick=2)
        if why in ("a-reclaimed-claim", "a-released-claim"):
            trigger = "reclaim_heartbeat" if why == "a-reclaimed-claim" else "invalidate"
            registry.set_agent_state(artifact_id, editor, MESIState.INVALID, trigger=trigger, tick=3)
        elif why == "a-claim-a-fetch-ended":
            registry.set_agent_state(artifact_id, editor, MESIState.SHARED, trigger="fetch", tick=3)
        elif why == "a-take-over-cut-off":
            # A take-over ends the claim it replaces and then grants its own,
            # in two calls. This is the state between them.
            registry.set_agent_state(artifact_id, editor, MESIState.INVALID, trigger="write", tick=3)
            assert registry.get_owner_generation(artifact_id) == 0

    assert _record_first(registry, artifact_id, reader) == (False, None)


@pytest.mark.parametrize("read_again", [False, True], ids=["ended-at-once", "read-again-first"])
def test_forgetting_the_editor_a_cut_off_take_over_displaced_keeps_the_sign_of_its_edit(
    registry: Any, read_again: bool
) -> None:
    """The take-over ended the edit and then stopped. The editor's row is all
    that shows an edit was open, so it stays, as INVALID, and no read records
    what the edit left on disk."""
    artifact_id, reader = _with_no_content(registry)
    editor = uuid4()
    registry.set_agent_state(artifact_id, editor, MESIState.EXCLUSIVE, trigger="write", tick=2)
    registry.set_agent_state(artifact_id, editor, MESIState.INVALID, trigger="write", tick=3)
    if read_again:
        registry.set_agent_state(artifact_id, editor, MESIState.SHARED, trigger="first_read", tick=4)

    assert registry.forget_agent(editor) == 0

    assert registry.get_agent_state(artifact_id, editor) == MESIState.INVALID
    assert _record_first(registry, artifact_id, reader) == (False, None)


def test_forgetting_displaced_editors_keeps_only_the_last_sign_of_an_edit(registry: Any) -> None:
    """While the agent that took the file over is there, its own row shows the
    edit, and the ended one's goes. Once its claim is cut off too, its row is
    the last sign and stays."""
    artifact_id, reader = _with_no_content(registry)
    first, second = uuid4(), uuid4()
    registry.set_agent_state(artifact_id, first, MESIState.EXCLUSIVE, trigger="write", tick=2)
    registry.set_agent_state(artifact_id, first, MESIState.INVALID, trigger="write", tick=3)
    registry.set_agent_state(artifact_id, second, MESIState.EXCLUSIVE, trigger="write", tick=3)
    assert registry.forget_agent(first) == 1
    assert registry.get_agent_state(artifact_id, first) is None

    registry.set_agent_state(artifact_id, second, MESIState.INVALID, trigger="write", tick=4)
    assert registry.forget_agent(second) == 0
    assert _record_first(registry, artifact_id, reader) == (False, None)


@pytest.mark.parametrize("version, content_hash", [(1, "h0"), (2, None)], ids=["content-recorded", "a-later-version"])
def test_forgetting_a_displaced_editor_leaves_no_row_once_content_or_a_version_is_recorded(
    registry: Any, version: int, content_hash: str | None
) -> None:
    artifact_id, editor = uuid4(), uuid4()
    registry.register_artifact(Artifact(id=artifact_id, name="a.md", version=version, content_hash=content_hash), "")
    registry.set_agent_state(artifact_id, editor, MESIState.EXCLUSIVE, trigger="write", tick=2)
    registry.set_agent_state(artifact_id, editor, MESIState.INVALID, trigger="write", tick=3)

    assert registry.forget_agent(editor) == 1
    assert registry.get_agent_state(artifact_id, editor) is None


def test_a_late_heartbeat_never_moves_the_stamp_back(registry: Any) -> None:
    """A later, lower tick leaves the stamp where it was, a higher one moves
    it on, and an agent that never sent one reads ``None``. A store that keeps
    the time stamps its own clock whatever the tick.

    Prevents a heartbeat sent late, or from a caller whose clock runs behind,
    dragging a live holder's tick back toward reclaim."""
    agent = uuid4()

    registry.record_heartbeat(agent, 9)
    registry.record_heartbeat(agent, 4)
    assert registry.last_heartbeat_tick(agent) == stamped(registry, 9)

    registry.record_heartbeat(agent, 12)
    assert registry.last_heartbeat_tick(agent) == stamped(registry, 12)
    assert registry.last_heartbeat_tick(uuid4()) is None


def test_a_reclamation_record_lands_on_a_present_row_and_a_missing_pair_is_a_no_op(registry: Any) -> None:
    """The record is read back from the agent's row; an agent with no row on
    the artifact, or an artifact that does not exist, changes nothing and
    raises nothing.

    Prevents an explicit reclamation write failing, or creating a row, for a
    pair the store does not hold."""
    artifact_id, agent, stranger = _registered(registry, "reclaimed.md"), uuid4(), uuid4()
    registry.set_agent_state(artifact_id, agent, MESIState.SHARED, trigger="fetch", tick=1)

    registry.record_last_reclamation(agent, artifact_id, "reclaim_heartbeat", 7)
    registry.record_last_reclamation(stranger, artifact_id, "reclaim_heartbeat", 8)
    registry.record_last_reclamation(agent, uuid4(), "reclaim_heartbeat", 9)

    assert registry.get_last_reclamation(agent, artifact_id) == ("reclaim_heartbeat", stamped(registry, 7))
    assert registry.get_agent_state(artifact_id, agent) == MESIState.SHARED
    assert registry.get_last_reclamation(stranger, artifact_id) is None
    assert registry.get_agent_state(artifact_id, stranger) is None


def test_valid_holders_are_the_agents_not_invalid(registry: Any) -> None:
    """A reader and a writer are holders; an agent left INVALID is not; an
    artifact the store does not hold has none.

    Prevents an invalidated copy counting as a holder of the file."""
    artifact_id, reader, writer, stale = _registered(registry, "held.md"), uuid4(), uuid4(), uuid4()
    registry.set_agent_state(artifact_id, reader, MESIState.SHARED, trigger="fetch", tick=1)
    registry.set_agent_state(artifact_id, writer, MESIState.EXCLUSIVE, trigger="write", tick=2)
    registry.set_agent_state(artifact_id, stale, MESIState.INVALID, tick=3)

    holders = registry.valid_holders(artifact_id)

    assert len(holders) == 2 and set(holders) == {reader, writer}
    assert registry.valid_holders(uuid4()) == []


# --- preemption notices -----------------------------------------------------------


def _notify(registry: Any, victim: UUID, artifact_id: UUID, preempted: tuple[UUID, float]) -> None:
    """Queue a notice for ``victim`` on the artifact: who preempted it, when."""
    preempter, at = preempted
    registry.record_preemption_notice(
        victim_agent_id=victim, artifact_id=artifact_id, preempter_agent_id=preempter, preempted_at_unix_ts=at
    )


def test_a_notice_is_replaced_only_by_a_strictly_newer_one(registry: Any) -> None:
    """A notice with a later timestamp replaces the queued one; an earlier
    one, or one at the same timestamp, leaves it.

    Prevents a late or same-instant preemption overwriting the notice of the
    more recent one."""
    artifact_id, victim = _registered(registry, "replaced.md"), uuid4()
    first, earlier, same_time, later = uuid4(), uuid4(), uuid4(), uuid4()

    _notify(registry, victim, artifact_id, (first, 100.5))
    _notify(registry, victim, artifact_id, (earlier, 50.0))
    _notify(registry, victim, artifact_id, (same_time, 100.5))
    assert registry.peek_preemption_notice(victim, artifact_id) == (first, 100.5)

    _notify(registry, victim, artifact_id, (later, 150.25))
    assert registry.peek_preemption_notice(victim, artifact_id) == (later, 150.25)


def test_a_single_pop_returns_and_deletes_one_pair(registry: Any) -> None:
    """Popping one agent's notice on one artifact returns its preempter and
    time once and leaves the agent's notice on another artifact queued.

    Prevents a notice surfacing twice, or a pop taking a notice it did not
    name."""
    popped, kept = _registered(registry, "popped.md"), _registered(registry, "kept.md")
    victim, preempter, other = uuid4(), uuid4(), uuid4()
    _notify(registry, victim, popped, (preempter, 10.0))
    _notify(registry, victim, kept, (other, 20.0))

    assert registry.pop_preemption_notice(victim, popped) == (preempter, 10.0)
    assert registry.pop_preemption_notice(victim, popped) is None
    assert registry.peek_preemption_notice(victim, kept) == (other, 20.0)


def test_a_capped_pop_returns_every_notice_newest_first_and_deletes_the_first_n(registry: Any) -> None:
    """A pop capped at two returns all three of an agent's notices, newest
    first, and deletes only the first two; an uncapped pop then returns the
    third and deletes it. Another agent's notice stays queued.

    Prevents a capped caller losing notices it never rendered."""
    old, new, middle = (_registered(registry, f"{name}.md") for name in ("old", "new", "middle"))
    victim, bystander = uuid4(), uuid4()
    by_old, by_new, by_middle = uuid4(), uuid4(), uuid4()
    _notify(registry, victim, old, (by_old, 10.0))
    _notify(registry, victim, new, (by_new, 30.0))
    _notify(registry, victim, middle, (by_middle, 20.0))
    _notify(registry, bystander, old, (by_new, 40.0))

    capped = registry.pop_pending_notices(victim, consume_limit=2)

    assert capped == [(new, by_new, 30.0), (middle, by_middle, 20.0), (old, by_old, 10.0)]
    assert registry.pop_pending_notices(victim) == [(old, by_old, 10.0)]
    assert registry.pop_pending_notices(victim) == []
    assert registry.peek_preemption_notice(bystander, old) == (by_new, 40.0)


def test_eviction_deletes_notices_older_than_the_age_and_returns_how_many(registry: Any) -> None:
    """Against the caller's clock, eviction deletes every agent's notice older
    than the age, keeps one exactly at the cutoff and a newer one, and returns
    how many it deleted.

    Prevents the notices of agents that never return piling up."""
    artifact_id, preempter = _registered(registry, "aged.md"), uuid4()
    oldest, older, at_cutoff, recent = uuid4(), uuid4(), uuid4(), uuid4()
    _notify(registry, oldest, artifact_id, (preempter, 100.0))
    _notify(registry, older, artifact_id, (preempter, 200.0))
    _notify(registry, at_cutoff, artifact_id, (preempter, 250.0))
    _notify(registry, recent, artifact_id, (preempter, 300.0))

    assert registry.evict_stale_notices(max_age_sec=150.0, now_unix=400.0) == 2
    assert registry.evict_stale_notices(max_age_sec=150.0, now_unix=400.0) == 0

    assert registry.peek_preemption_notice(oldest, artifact_id) is None
    assert registry.peek_preemption_notice(older, artifact_id) is None
    assert registry.peek_preemption_notice(at_cutoff, artifact_id) == (preempter, 250.0)
    assert registry.peek_preemption_notice(recent, artifact_id) == (preempter, 300.0)


def test_notices_at_one_time_order_by_artifact_id_descending(registry: Any) -> None:
    """Two of an agent's notices with the same timestamp come back highest
    artifact id first, so a pop capped at one consumes that one.

    Prevents a capped pop consuming a different notice on each backend."""
    low, high = sorted((uuid4(), uuid4()), key=lambda artifact_id: artifact_id.hex)
    _registered(registry, "low.md", low)
    _registered(registry, "high.md", high)
    victim, by_low, by_high = uuid4(), uuid4(), uuid4()
    _notify(registry, victim, low, (by_low, 50.0))
    _notify(registry, victim, high, (by_high, 50.0))

    assert registry.pop_pending_notices(victim, consume_limit=1) == [(high, by_high, 50.0), (low, by_low, 50.0)]
    assert registry.peek_preemption_notice(victim, low) == (by_low, 50.0)
    assert registry.peek_preemption_notice(victim, high) is None


# --- extended reads ----------------------------------------------------------------


def test_artifacts_held_by_agent_filters_by_state(registry: Any) -> None:
    """The artifacts the agent holds in any of the states named, from any
    iterable of them; none for no states, and none for an agent with no rows.

    Prevents a session's stop releasing files it only read, or a peer's."""
    written, read, dropped, peers = (_registered(registry, f"{name}.md") for name in ("written", "read", "dropped", "peers"))
    agent, peer = uuid4(), uuid4()
    registry.set_agent_state(written, agent, MESIState.EXCLUSIVE, trigger="write", tick=1)
    registry.set_agent_state(read, agent, MESIState.SHARED, trigger="fetch", tick=2)
    registry.set_agent_state(dropped, agent, MESIState.INVALID, tick=3)
    registry.set_agent_state(peers, peer, MESIState.EXCLUSIVE, trigger="write", tick=4)

    assert registry.artifacts_held_by_agent(agent, [MESIState.MODIFIED, MESIState.EXCLUSIVE]) == [written]
    readable = registry.artifacts_held_by_agent(agent, iter([MESIState.SHARED, MESIState.EXCLUSIVE]))
    assert len(readable) == 2 and set(readable) == {written, read}
    assert registry.artifacts_held_by_agent(agent, []) == []
    assert registry.artifacts_held_by_agent(uuid4(), [MESIState.EXCLUSIVE]) == []


def test_a_prefix_lists_the_names_under_it_and_the_name_itself(registry: Any) -> None:
    """``""``, ``"."`` and ``"./"`` list every name. Any other prefix lists
    the names under it as a directory, a trailing slash ignored and ``%`` and
    ``_`` taken literally, an ASCII letter matching in either case as SQL
    ``LIKE`` matches it on SQLite, plus the name equal to the prefix, matched
    exactly.

    Prevents a search root such as ``100%`` or ``a_b`` reporting tracked files
    it never scans, and a sibling such as ``docsx/`` passing for ``docs/``."""
    names = [
        "docs",
        "docs/a.md",
        "docs/sub/b.md",
        "Docs/c.md",
        "docsx/d.md",
        "100%/e.md",
        "100x/f.md",
        "a_b/g.md",
        "axb/h.md",
        "readme.md",
    ]
    for name in names:
        _registered(registry, name)

    for whole in ("", ".", "./"):
        assert sorted(registry.artifact_names_under_prefix(whole)) == sorted(names)
    for directory in ("docs", "docs/"):
        listed = sorted(registry.artifact_names_under_prefix(directory))
        assert listed == ["Docs/c.md", "docs", "docs/a.md", "docs/sub/b.md"]
    assert registry.artifact_names_under_prefix("100%") == ["100%/e.md"]
    assert registry.artifact_names_under_prefix("a_b") == ["a_b/g.md"]
    assert registry.artifact_names_under_prefix("readme.md") == ["readme.md"]
    assert registry.artifact_names_under_prefix("README.md") == []


def test_updated_at_is_a_float_and_none_for_an_unknown_artifact(registry: Any) -> None:
    """Prevents a caller that compares the stamp with its own float clock
    getting a timestamp object, or a time for an artifact the store does not
    hold."""
    artifact_id = _registered(registry, "stamped.md")

    assert isinstance(registry.get_artifact_updated_at(artifact_id), float)
    assert registry.get_artifact_updated_at(uuid4()) is None


def test_last_writer_for_names_the_last_committer(registry: Any) -> None:
    """Nobody before a commit lands, then whoever committed last; nobody for
    an artifact the store does not hold.

    Prevents a stale-read warning naming the wrong session as the writer."""
    artifact_id, first, second = _registered(registry, "written.md"), uuid4(), uuid4()
    assert registry.last_writer_for(artifact_id) is None

    registry.commit_cas(artifact_id, first, expected_version=1, content_hash="h1")
    assert registry.last_writer_for(artifact_id) == first

    registry.commit_cas(artifact_id, second, expected_version=2, content_hash="h2")
    assert registry.last_writer_for(artifact_id) == second
    assert registry.last_writer_for(uuid4()) is None


# --- the status snapshot -----------------------------------------------------------


@dataclass(frozen=True)
class _StatusScene:
    """The rows the status-snapshot tests seed: a writer holds ``held`` for
    writing, granted with tick 5, with a heartbeat sent at 11; a reader holds
    ``read`` with a reclaim slot; ``handed`` carries a transfer record;
    ``committed`` has a writer on record; an idle agent has a heartbeat sent at
    13 and no row."""

    held: UUID
    read: UUID
    handed: UUID
    committed: UUID
    writer: UUID
    reader: UUID
    idle: UUID


def _seed_status_scene(registry: Any) -> _StatusScene:
    held, read, handed, committed = (
        _registered(registry, f"status/{name}.md") for name in ("held", "read", "handed", "committed")
    )
    writer, reader, idle, handing = uuid4(), uuid4(), uuid4(), uuid4()
    registry.set_agent_state(held, writer, MESIState.EXCLUSIVE, trigger="write", tick=5)
    registry.set_agent_state(read, reader, MESIState.SHARED, trigger="fetch", tick=6)
    registry.record_last_reclamation(reader, read, "reclaim_heartbeat", 7)
    registry.set_agent_state(handed, handing, MESIState.SHARED, trigger="fetch", tick=1)
    handoff = TransferRequest(giver=uuid4(), successor=uuid4(), holders={handed: handing}, successor_known=True)
    registry.transfer_grants(handoff, tick=2, now_unix=1000.0)
    registry.commit_cas(committed, uuid4(), expected_version=1, content_hash="h1")
    registry.record_heartbeat(writer, 11)
    registry.record_heartbeat(idle, 13)
    return _StatusScene(held, read, handed, committed, writer, reader, idle)


def _artifact_rows(registry: Any, with_generation: bool) -> dict[UUID, dict[str, Any]]:
    """Each artifact's metadata as the per-row reads give it."""
    rows: dict[UUID, dict[str, Any]] = {}
    for artifact_id in registry.artifact_ids():
        artifact = registry.get_artifact(artifact_id)
        rows[artifact_id] = {
            "name": artifact.name,
            "version": artifact.version,
            "last_writer_id": registry.last_writer_for(artifact_id),
            "updated_at": registry.get_artifact_updated_at(artifact_id),
        }
        if with_generation:
            rows[artifact_id]["owner_generation"] = registry.get_owner_generation(artifact_id)
    return rows


def _expected_snapshot(registry: Any, scene: _StatusScene, flags: tuple[bool, bool, bool]) -> tuple[Any, ...]:
    """What the per-row reads predict for one flag combination: two elements,
    three with transfers, four with reclamations and five with the grant
    detail, an element whose own flag is off answering empty."""
    transfers, reclamations, grant_detail = flags
    states = {artifact_id: registry.get_state_map(artifact_id) for artifact_id in registry.artifact_ids()}
    answer: list[Any] = [_artifact_rows(registry, grant_detail), states]
    if transfers or reclamations or grant_detail:
        answer.append({scene.handed: registry.get_transfer_record(scene.handed)} if transfers else {})
    if reclamations or grant_detail:
        answer.append({scene.read: {scene.reader: ("reclaim_heartbeat", stamped(registry, 7))}} if reclamations else {})
    if grant_detail:
        heartbeats = {scene.writer: stamped(registry, 11), scene.idle: stamped(registry, 13)}
        answer.append(({scene.held: {scene.writer: stamped(registry, 5)}}, heartbeats))
    return tuple(answer)


def test_each_status_snapshot_flag_combination_answers_its_shape_at_fixed_positions(registry: Any) -> None:
    """Unscoped, each of the eight flag combinations answers what the per-row
    reads give: the artifact rows and the state maps, then the transfer
    records, the reclaim slots and the grant detail, each at its own position
    whatever the other flags, empty when its own flag is off. The grant
    detail adds each artifact's owner generation and lists the heartbeat of
    an agent that has no row.

    Prevents /status reading a transfer record where it expects reclaim
    slots, or losing the heartbeat of an agent that holds nothing."""
    scene = _seed_status_scene(registry)
    assert registry.get_transfer_record(scene.handed) is not None

    for flags in product((False, True), repeat=3):
        transfers, reclamations, grant_detail = flags
        answer = registry.status_snapshot(
            include_transfers=transfers, include_reclamations=reclamations, include_grant_detail=grant_detail
        )
        assert answer == _expected_snapshot(registry, scene, flags), flags


def _narrowed(by_artifact: Mapping[UUID, Mapping[UUID, Any]], agents: set[UUID]) -> dict[UUID, dict[UUID, Any]]:
    """Per-artifact maps cut to the named agents, an artifact left with none
    of them dropped."""
    cut = {artifact_id: {a: v for a, v in inner.items() if a in agents} for artifact_id, inner in by_artifact.items()}
    return {artifact_id: inner for artifact_id, inner in cut.items() if inner}


def test_a_scoped_status_snapshot_narrows_the_agent_rows_and_nothing_else(registry: Any) -> None:
    """Scoped to named agents, the state maps, reclaim slots and grant ticks
    are those agents' alone while every artifact keeps its entry; the artifact
    rows, transfer records and heartbeats are the unscoped ones. An empty
    iterable names no agent, never every agent.

    Prevents the session-start builder rendering another session's holders,
    or an empty scope reading the whole ledger."""
    scene = _seed_status_scene(registry)
    flags = {"include_transfers": True, "include_reclamations": True, "include_grant_detail": True}
    whole = registry.status_snapshot(**flags)

    for scope in ([scene.writer], (scene.reader,), ()):
        named = set(scope)
        artifacts, states, transfers, reclaims, (granted, heartbeats) = registry.status_snapshot(agent_ids=scope, **flags)
        assert (artifacts, transfers, heartbeats) == (whole[0], whole[2], whole[4][1])
        assert states == {aid: {a: s for a, s in inner.items() if a in named} for aid, inner in whole[1].items()}
        assert (reclaims, granted) == (_narrowed(whole[3], named), _narrowed(whole[4][0], named))

    assert registry.status_snapshot(agent_ids=[scene.writer])[1][scene.held] == {scene.writer: MESIState.EXCLUSIVE}
    plain, nobody = registry.status_snapshot(), registry.status_snapshot(agent_ids=iter(()))
    assert nobody == (plain[0], {artifact_id: {} for artifact_id in plain[0]})


# --- effect records --------------------------------------------------------


class TestEffectRecordContract(_SharedEffectRecordContract):
    """The shared effect-record contract, under this module's ``registry``."""

    def test_stated_limit_a_member_without_a_registration_misses_its_input_registered_again(self, registry) -> None:
        """On the binding a path registered again continues its removed
        name's owner generation, so the member that read the old one is
        stale even without a registration: the limit does not apply."""
        from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry  # noqa: PLC0415

        if isinstance(registry, SqliteArtifactRegistry):
            super().test_stated_limit_a_member_without_a_registration_misses_its_input_registered_again(registry)
            return
        read = current_basis(
            registry,
            BasisInput("invoice.md", 5, with_registration=True),
            BasisInput("invoice.md", 5, with_generation=True),
        )
        _effect_records._register_again(registry, "invoice.md")  # noqa: SLF001

        for key, member in zip(("with-registration", "without-registration"), read, strict=True):
            refused = _effect_records._begin(registry, key, basis=(member,))  # noqa: SLF001
            assert isinstance(refused, EffectBeginRefused)
            assert refused.reason == EFFECT_BASIS_STALE_REASON
            assert refused.stale_members == (member,)
            assert registry.get_effect_record(key) is None


def _effect_row_count(registry: Any) -> int:
    """How many effect records the store holds, read past the verbs. The
    binding's role may not read that table, so its owner does."""
    from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry  # noqa: PLC0415

    if isinstance(registry, SqliteArtifactRegistry):
        return registry._conn.execute("SELECT count(*) FROM effect_records").fetchone()[0]  # noqa: SLF001
    import psycopg  # noqa: PLC0415 - the live arm needs the extra

    with psycopg.connect(owner_dsn()) as conn:
        schema = registry._config.schema  # noqa: SLF001
        return conn.execute(f"SELECT count(*) FROM {schema}.effect_records").fetchone()[0]


@pytest.fixture
def _counted_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    """The shared suite's row count, read from either store."""
    monkeypatch.setattr(_effect_records, "_effect_row_count", _effect_row_count)


@pytest.mark.usefixtures("_counted_rows")
def test_only_the_begins_and_the_settles_change_a_record(registry: Any) -> None:
    _effect_records.test_only_the_begins_and_the_settles_change_a_record(registry)


@pytest.mark.usefixtures("_counted_rows")
def test_a_refused_begin_adds_no_row(registry: Any) -> None:
    _effect_records.test_a_refused_begin_adds_no_row(registry)


@pytest.mark.usefixtures("_counted_rows")
def test_a_stale_begin_adds_no_row(registry: Any) -> None:
    _effect_records.test_a_stale_begin_adds_no_row(registry)


@pytest.mark.usefixtures("_counted_rows")
def test_a_begin_race_stores_one_row(registry: Any) -> None:
    _effect_records.test_a_begin_race_stores_one_row(registry)
