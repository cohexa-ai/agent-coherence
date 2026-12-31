# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Tests for tools/real_postgres_guard.py — the gate on the real-Postgres CI job.

The job runs the gated real-substrate tests against a real Postgres server and
hands the guard pytest's JUnit report. A green pytest exit proves little there:
every gated test skips when its environment variable is missing, so a job that
lost its database would pass with every test skipped. The guard instead
requires each named test to have passed, allows exactly three named skips for their stated
reasons, and fails on anything else.

The fixture XML below copies the shapes pytest 9 writes: a skip in setup, a
blank ``pytest.skip()`` (message "Skipped"), a failure, a setup error, a
teardown error after a pass (one testcase with an ``<error>``), a failure plus
a teardown error (the same testcase reported twice), an xfail
(``type="pytest.xfail"``) and a module that skips itself at collection
(``classname=""``, no type). Every case asserts the exit code AND the printed
reason, and "cannot tell" (exit 2) never comes back as a pass.
"""

from __future__ import annotations

import importlib.util
import os
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

_REPO_ROOT = Path(__file__).resolve().parents[1]
_TOOL_PATH = _REPO_ROOT / "tools" / "real_postgres_guard.py"

_ROW = "tests.adapters.test_coherent_row"
_TIERS = "tests.conformance.test_tier_honesty"
_LIVE = "tests.coordinator.test_postgres_liveness"
_PROV = "tests.coordinator.test_postgres_provisioning"
_REG = "tests.coordinator.test_postgres_registry"
_PAR = "tests.coordinator.test_registry_parity"
_SEL = "tests.test_registry_selection"
_XPC = "tests.conformance.test_cross_process_coordinator"
_TIER1 = "tests.conformance.test_pg_tier1"
_LEGS = "tests.conformance.test_pg_three_leg_negative_controls"
_EPOCH = "tests.conformance.test_pg_epoch"
_COMPARE = "tests.conformance.test_pg_epoch_compare"
_BUMP = "tests.conformance.test_pg_generation_bump_race"
_LOST = "tests.conformance.test_pg_lost_commit"
_FAN = "tests.conformance.test_pg_fan_in"
_PAIR = "tests.two_host.test_one_machine"
_EFF = "tests.coordinator.test_registry_parity.TestEffectRecordContract"
# Literal copies of the guard's tables: changing either is a reviewed decision,
# so it has to be made twice.
MUST_PASS = frozenset(
    {
        (_ROW, "test_it_concurrent_lost_update_one_winner_then_converge"),
        (_ROW, "test_it_trigger_authority_ignores_client_new_version"),
        (_ROW, "test_it_foreign_write_moves_version_agent_cas_fails"),
        (_ROW, "test_it_unknown_write_reconciles_on_token_identity"),
        (_ROW, "test_it_xmin_wraparound_is_the_missed_conflict_hazard"),
        (_TIERS, "test_real_postgres_native_cas_conformance"),
        (_PROV, "test_provisioning_is_one_transaction"),
        (_PROV, "test_provisioning_has_no_body_column"),
        (_PROV, "test_tenant_id_is_leading_parameter"),
        (_PROV, "test_function_hardening_search_path_pinned_and_no_public_execute"),
        (_PROV, "test_schema_forbids_two_me_holders"),
        (_PROV, "test_sentinel_rows_present_after_provision"),
        (_PROV, "test_names_and_transients_are_constrained"),
        (_REG, "test_bind_refuses_a_session_not_at_read_committed"),
        (_REG, "test_bind_refuses_a_schema_of_another_version"),
        (_REG, "test_reconnect_refuses_a_different_store_incarnation"),
        (_REG, "test_reads_return_the_rows_keyed_by_uuid"),
        (_REG, "test_reads_stay_inside_the_tenant"),
        (_REG, "test_abort_guard_bounds_its_wait_and_honours_the_abort"),
        (_REG, "test_a_connect_failure_is_retryable"),
        (_REG, "test_a_lost_connection_during_a_read_is_retryable_then_reconnects"),
        (_REG, "test_classifier_maps_real_driver_errors"),
        (_REG, "test_commit_cas_win_bumps_version_and_ends_the_committer_shared"),
        (_REG, "test_commit_cas_behind_is_a_version_mismatch_that_moves_nothing"),
        (_REG, "test_commit_cas_across_a_holder_is_other_holder_that_moves_nothing[EXCLUSIVE]"),
        (_REG, "test_commit_cas_across_a_holder_is_other_holder_that_moves_nothing[MODIFIED]"),
        (_REG, "test_commit_cas_with_a_superseded_claim_is_stale_then_behind"),
        (_REG, "test_commit_cas_admits_an_absent_claim"),
        (_REG, "test_commit_cas_corruption_outranks_a_holder"),
        (_REG, "test_the_pair_read_returns_both_halves_from_one_row"),
        (_REG, "test_commit_cas_on_a_missing_artifact_raises_key_error"),
        (_REG, "test_commit_cas_refuses_a_missing_expected_version_before_sending"),
        (_REG, "test_commit_cas_keeps_the_size_unless_given_and_the_winner_commits_again"),
        (_REG, "test_indeterminate_raises_typed_never_returns"),
        (_REG, "test_a_commit_past_the_lock_timeout_is_retryable_and_lands_nothing"),
        (_REG, "test_commit_cas_grant_leg_outranks_the_fence"),
        (_REG, "test_leaving_a_write_grant_moves_the_owner_generation_only_when_the_trigger_says[invalidate-True]"),
        (_REG, "test_leaving_a_write_grant_moves_the_owner_generation_only_when_the_trigger_says[handoff-True]"),
        (_REG, "test_leaving_a_write_grant_moves_the_owner_generation_only_when_the_trigger_says[reclaim_heartbeat-True]"),
        (_REG, "test_leaving_a_write_grant_moves_the_owner_generation_only_when_the_trigger_says[write-False]"),
        (_REG, "test_leaving_a_write_grant_moves_the_owner_generation_only_when_the_trigger_says[commit-False]"),
        (_REG, "test_a_sweep_reclaim_records_its_cause_and_the_next_acquire_clears_it"),
        (_REG, "test_a_fetch_captures_a_claim_but_a_peer_fetch_never_refreshes_a_holder"),
        (_REG, "test_an_unobserved_transition_keeps_the_observed_version"),
        (_REG, "test_a_second_writer_is_refused_naming_the_holder"),
        (_REG, "test_a_commit_cannot_promote_an_agent_that_no_longer_holds_the_artifact"),
        (_REG, "test_transients_mark_create_and_clear"),
        (_REG, "test_refusal_pairs_come_from_the_deciding_read_under_a_racing_peer"),
        (_REG, "test_a_holder_persists_the_next_version_as_given"),
        (_REG, "test_a_shared_agent_with_a_current_claim_persists_the_unchanged_version"),
        (_REG, "test_the_fence_refuses_a_superseded_claim_first"),
        (_REG, "test_a_preempted_holder_cannot_overwrite_the_preempting_commit"),
        (_REG, "test_a_late_promotion_cannot_take_back_a_preempted_artifact"),
        (_REG, "test_a_persist_on_a_missing_artifact_raises_key_error"),
        (_REG, "test_commit_all_lands_every_member_and_invalidates_each_members_peers"),
        (_REG, "test_one_refused_member_refuses_the_batch_and_names_each_refusal"),
        (_REG, "test_commit_all_corruption_outranks_conflicts_and_a_missing_member_outranks_both"),
        (_REG, "test_commit_all_refuses_a_missing_comparand_and_an_empty_batch"),
        (_REG, "test_commit_all_locks_in_sorted_order"),
        (_REG, "test_opposite_order_batches_never_deadlock"),
        (_REG, "test_a_deadlock_is_retryable_and_lands_nothing"),
        (_REG, "test_a_batch_of_more_than_sixty_four_members_lands_in_one_call"),
        (_REG, "test_an_unchanged_basis_commits_and_a_moved_or_vanished_one_writes_nothing"),
        (_REG, "test_a_basis_listing_the_target_behaves_as_unlisted_and_bad_requests_fail_first"),
        (_REG, "test_racing_basis_commits_on_each_others_basis_have_one_winner"),
        (_REG, "test_a_writer_on_a_basis_member_waits_for_the_basis_commit[commit_cas]"),
        (_REG, "test_a_writer_on_a_basis_member_waits_for_the_basis_commit[commit_all]"),
        (_REG, "test_a_writer_on_a_basis_member_waits_for_the_basis_commit[persist]"),
        (_REG, "test_a_writer_on_a_basis_member_waits_for_the_basis_commit[grant]"),
        (_REG, "test_a_basis_member_moved_before_the_lock_is_seen_moved"),
        (_REG, "test_basis_rows_finds_rows_by_registration_or_name_each_once"),
        (_REG, "test_a_capture_pins_the_cut_and_binds_the_owner"),
        (_REG, "test_a_capture_with_a_missing_artifact_names_the_lowest_and_writes_nothing"),
        (_REG, "test_a_capture_of_nothing_pins_nothing_and_binds_an_owner_only_when_given"),
        (_REG, "test_a_capture_takes_any_iterable_and_pins_each_artifact_once"),
        (_REG, "test_capturing_again_under_a_token_moves_its_pins_and_owner"),
        (_REG, "test_a_capture_never_mixes_a_batch_from_before_and_after_it"),
        (_REG, "test_a_failed_session_read_never_names_the_token"),
        (_REG, "test_every_won_commit_leaves_its_token_with_the_version_it_won"),
        (_REG, "test_a_persist_records_its_token_at_the_version_it_wrote"),
        (_REG, "test_an_absent_claim_still_loses_to_a_peers_commit"),
        (_REG, "test_writes_in_one_tenant_leave_another_tenants_rows_alone"),
        (_REG, "test_a_write_grant_neither_sees_nor_ends_what_another_tenant_holds"),
        (_REG, "test_a_batch_naming_an_artifact_twice_is_refused_and_writes_nothing"),
        (_REG, "test_a_bind_blocked_by_a_locked_table_times_out_as_retryable"),
        (_REG, "test_release_drops_only_the_released_session_and_is_idempotent"),
        (_REG, "test_a_release_that_meets_a_capture_in_flight_leaves_no_pin_unlisted"),
        (_REG, "test_release_removes_pins_captured_without_an_owner"),
        (_REG, "test_enumeration_names_this_registrys_sessions_by_token_and_others_by_handle"),
        (_REG, "test_a_string_that_equals_a_handle_releases_nothing"),
        (_REG, "test_the_session_count_and_enumeration_stay_inside_the_tenant"),
        (_REG, "test_no_token_reaches_the_store"),
        (_REG, "test_independent_member_is_one_transaction"),
        (_REG, "test_a_duplicate_checkpoint_or_member_path_is_refused_whole"),
        (_REG, "test_a_registration_claim_waits_for_a_rival_and_answers_its_holder"),
        (_REG, "test_checkpoints_and_members_list_in_binary_order"),
        (_REG, "test_checkpoints_stay_inside_the_tenant"),
        (_REG, "test_transfer_grants_goes_through_anchor"),
        (_REG, "test_a_transfer_blocked_by_a_held_anchor_is_retryable_and_writes_nothing"),
        (_REG, "test_views_that_move_before_the_apply_are_decided_again"),
        (_REG, "test_views_that_keep_moving_end_retryable_with_nothing_written"),
        (_REG, "test_a_transfer_write_outside_the_request_is_refused"),
        (_REG, "test_a_status_write_takes_the_anchor_and_needs_a_record"),
        (_REG, "test_eviction_ages_from_the_artifacts_last_update_when_later"),
        (_REG, "test_a_record_with_a_cause_this_build_does_not_know_reads_relabels_and_evicts"),
        (_REG, "test_transfer_records_stay_inside_the_tenant"),
        (_REG, "test_a_transfer_that_waited_on_an_anchor_decides_again_from_what_the_peer_committed"),
        (_REG, "test_a_grant_row_in_the_tenant_makes_a_successor_known"),
        (_REG, "test_what_a_forget_keeps_is_decided_inside_the_tenant"),
        (_PAR, "test_a_read_records_the_first_content_once[postgres]"),
        (_PAR, "test_forgetting_displaced_editors_keeps_only_the_last_sign_of_an_edit[postgres]"),
        (
            _PAR,
            "test_forgetting_the_editor_a_cut_off_take_over_displaced_keeps_the_sign_of_its_edit"
            "[postgres-ended-at-once]",
        ),
        (
            _PAR,
            "test_forgetting_the_editor_a_cut_off_take_over_displaced_keeps_the_sign_of_its_edit"
            "[postgres-read-again-first]",
        ),
        (_PAR, "test_forgetting_a_displaced_editor_leaves_no_row_once_content_or_a_version_is_recorded[postgres-a-later-version]"),
        (
            _PAR,
            "test_forgetting_a_displaced_editor_leaves_no_row_once_content_or_a_version_is_recorded"
            "[postgres-content-recorded]",
        ),
        (_PAR, "test_a_name_registered_again_takes_its_first_content_until_it_is_edited[postgres-edited-since]"),
        (_PAR, "test_a_name_registered_again_takes_its_first_content_until_it_is_edited[postgres-not-edited-since]"),
        (_PAR, "test_a_read_records_no_first_content_when_the_bytes_may_not_be_the_first_version[postgres-a-later-version]"),
        (_PAR, "test_a_read_records_no_first_content_when_the_bytes_may_not_be_the_first_version[postgres-a-modified-claim]"),
        (_PAR, "test_a_read_records_no_first_content_when_the_bytes_may_not_be_the_first_version[postgres-a-reclaimed-claim]"),
        (_PAR, "test_a_read_records_no_first_content_when_the_bytes_may_not_be_the_first_version[postgres-a-released-claim]"),
        (_PAR, "test_a_read_records_no_first_content_when_the_bytes_may_not_be_the_first_version[postgres-a-take-over-cut-off]"),
        (_PAR, "test_a_read_records_no_first_content_when_the_bytes_may_not_be_the_first_version[postgres-a-claim-a-fetch-ended]"),
        (_PAR, "test_a_read_records_no_first_content_when_the_bytes_may_not_be_the_first_version[postgres-a-revoked-grant]"),
        (_PAR, "test_a_read_records_no_first_content_when_the_bytes_may_not_be_the_first_version[postgres-an-unknown-artifact]"),
        (_PAR, "test_a_read_records_no_first_content_when_the_bytes_may_not_be_the_first_version[postgres-another-agents-claim]"),
        (_PAR, "test_a_read_records_no_first_content_when_the_bytes_may_not_be_the_first_version[postgres-no-read-grant]"),
        (_PAR, "test_a_read_records_no_first_content_when_the_bytes_may_not_be_the_first_version[postgres-the-readers-own-claim]"),
        (_PAR, "test_a_transfer_records_the_session_level_giver_and_the_holding_composite[postgres]"),
        (_PAR, "test_get_answers_none_for_a_path_never_handed_off[postgres]"),
        (_PAR, "test_a_write_shape_handoff_moves_the_epoch_and_a_read_shape_does_not[postgres-MESIState.EXCLUSIVE-1]"),
        (_PAR, "test_a_write_shape_handoff_moves_the_epoch_and_a_read_shape_does_not[postgres-MESIState.MODIFIED-1]"),
        (_PAR, "test_a_write_shape_handoff_moves_the_epoch_and_a_read_shape_does_not[postgres-MESIState.SHARED-0]"),
        (_PAR, "test_the_givers_second_transfer_supersedes_its_live_record[postgres]"),
        (_PAR, "test_a_late_resend_of_the_superseded_tuple_never_supersedes_back[postgres]"),
        (_PAR, "test_another_givers_transfer_of_a_live_path_is_refused_naming_the_pair[postgres]"),
        (_PAR, "test_an_exact_resend_of_a_live_record_answers_its_status_and_moves_nothing[postgres-pending]"),
        (_PAR, "test_an_exact_resend_of_a_live_record_answers_its_status_and_moves_nothing[postgres-completed]"),
        (_PAR, "test_an_exact_resend_of_a_live_record_answers_its_status_and_moves_nothing[postgres-overtaken]"),
        (_PAR, "test_an_exact_resend_with_no_intervening_read_is_still_answered_transferred[postgres]"),
        (_PAR, "test_an_exact_resend_after_decline_or_withdraw_answers_that_status[postgres-declined]"),
        (_PAR, "test_an_exact_resend_after_decline_or_withdraw_answers_that_status[postgres-withdrawn]"),
        (_PAR, "test_an_ended_record_does_not_stand_in_for_the_hold_check[postgres-declined]"),
        (_PAR, "test_an_ended_record_does_not_stand_in_for_the_hold_check[postgres-withdrawn]"),
        (_PAR, "test_a_giver_that_re_read_hands_the_path_on_again_after_a_withdraw[postgres]"),
        (_PAR, "test_a_resend_after_the_version_moved_answers_not_held[postgres]"),
        (_PAR, "test_a_supersession_still_meets_the_self_unknown_and_write_holder_refusals[postgres]"),
        (_PAR, "test_a_path_the_presented_composite_does_not_hold_is_refused[postgres]"),
        (_PAR, "test_an_unknown_artifact_is_refused_as_not_held[postgres]"),
        (_PAR, "test_not_held_wins_over_a_foreign_write_holder[postgres]"),
        (_PAR, "test_a_read_under_a_foreign_write_holder_is_refused[postgres]"),
        (_PAR, "test_an_unconfirmed_version_is_refused_and_writes_no_record[postgres]"),
        (_PAR, "test_a_transfer_to_the_callers_own_session_is_refused[postgres]"),
        (_PAR, "test_an_unresolved_successor_with_no_binding_or_grant_row_is_unknown[postgres]"),
        (_PAR, "test_a_mixed_request_commits_the_admitted_path_and_leaves_the_refused_one[postgres]"),
        (_PAR, "test_liveness_at_the_transfer_version_follows_the_ended_statuses[postgres-pending-True]"),
        (_PAR, "test_liveness_at_the_transfer_version_follows_the_ended_statuses[postgres-completed-True]"),
        (_PAR, "test_liveness_at_the_transfer_version_follows_the_ended_statuses[postgres-overtaken-True]"),
        (_PAR, "test_liveness_at_the_transfer_version_follows_the_ended_statuses[postgres-declined-False]"),
        (_PAR, "test_liveness_at_the_transfer_version_follows_the_ended_statuses[postgres-withdrawn-False]"),
        (_PAR, "test_a_record_whose_version_moved_is_not_live_whatever_its_label[postgres-pending]"),
        (_PAR, "test_a_record_whose_version_moved_is_not_live_whatever_its_label[postgres-completed]"),
        (_PAR, "test_a_record_whose_version_moved_is_not_live_whatever_its_label[postgres-overtaken]"),
        (_PAR, "test_the_status_write_sets_status_counterparty_and_updated_at[postgres]"),
        (_PAR, "test_the_status_write_refuses_a_status_no_row_may_carry[postgres-superseded]"),
        (_PAR, "test_the_status_write_refuses_a_status_no_row_may_carry[postgres-lapsed]"),
        (_PAR, "test_a_transfer_deciding_a_cause_outside_the_vocabulary_stores_nothing[postgres]"),
        (_PAR, "test_the_status_write_on_a_path_with_no_record_raises[postgres]"),
        (_PAR, "test_eviction_removes_an_ended_record_once_older_than_the_age[postgres]"),
        (_PAR, "test_eviction_never_removes_a_live_record_whatever_its_age[postgres-pending]"),
        (_PAR, "test_eviction_never_removes_a_live_record_whatever_its_age[postgres-completed]"),
        (_PAR, "test_eviction_never_removes_a_live_record_whatever_its_age[postgres-overtaken]"),
        (_PAR, "test_eviction_removes_a_pending_record_whose_version_moved[postgres]"),
        (_PAR, "test_create_and_read_roundtrip[postgres]"),
        (_PAR, "test_unknown_checkpoint_reads_empty[postgres]"),
        (_PAR, "test_list_checkpoints_ordered_by_created_at[postgres]"),
        (_PAR, "test_duplicate_checkpoint_id_rejected[postgres]"),
        (_PAR, "test_duplicate_member_path_rejects_whole_manifest[postgres]"),
        (_PAR, "test_owner_absent_fail_closed[postgres]"),
        (_PAR, "test_restore_status_update_roundtrip[postgres]"),
        (_PAR, "test_restore_status_unknown_checkpoint_raises[postgres]"),
        (_PAR, "test_member_restore_progress_roundtrip[postgres]"),
        (_PAR, "test_member_restore_unknown_member_raises[postgres]"),
        (_PAR, "test_member_pin_update_preserves_tier_when_none[postgres]"),
        (_PAR, "test_member_pin_failure_downgrades_tier_loudly[postgres]"),
        (_PAR, "test_member_pin_unknown_member_raises[postgres]"),
        (_PAR, "test_pin_refcount_inc_dec_roundtrip[postgres]"),
        (_PAR, "test_pin_refcount_never_negative[postgres]"),
        (_PAR, "test_pin_refcount_unknown_checkpoint_raises[postgres]"),
        (_PAR, "test_registry_refuses_a_pre_registered_header[postgres]"),
        (_PAR, "test_capture_never_mixes_a_batch[postgres]"),
        (_PAR, "test_session_fail_closed_on_foreign_and_reaped[postgres]"),
        (_REG, "test_get_content_is_empty_for_a_registered_artifact_and_none_for_an_unknown_one"),
        (_REG, "test_a_fresh_name_starts_at_owner_generation_zero_with_the_version_given"),
        (_REG, "test_reregister_after_delete_does_not_restart_generation"),
        (_REG, "test_a_removed_id_is_refused_writes_nothing_and_leaves_the_name_free"),
        (_REG, "test_a_duplicate_live_id_or_name_is_refused_and_writes_nothing"),
        (_REG, "test_removing_an_unknown_or_removed_id_changes_nothing"),
        (_REG, "test_after_removal_the_artifact_reads_as_gone_and_only_its_own_rows_go"),
        (_REG, "test_a_basis_commit_waits_out_a_remove_in_flight_and_finds_its_basis_vanished"),
        (_REG, "test_a_remove_waits_out_a_commit_holding_the_anchor"),
        (_REG, "test_a_register_waits_out_a_remove_of_its_name_and_continues_the_generation"),
        (_REG, "test_two_resolves_of_one_fresh_name_return_one_id"),
        (_REG, "test_a_resolve_after_its_name_was_removed_mints_a_new_id_above_the_tombstone"),
        (_REG, "test_register_and_resolve_stamp_the_server_clock"),
        (_REG, "test_a_null_registration_argument_is_refused_before_any_write[register-id]"),
        (_REG, "test_a_null_registration_argument_is_refused_before_any_write[register-name]"),
        (_REG, "test_a_null_registration_argument_is_refused_before_any_write[register-version]"),
        (_REG, "test_a_null_registration_argument_is_refused_before_any_write[remove-id]"),
        (_REG, "test_a_null_registration_argument_is_refused_before_any_write[resolve-id]"),
        (_REG, "test_a_null_registration_argument_is_refused_before_any_write[resolve-name]"),
        (_REG, "test_a_null_registration_argument_is_refused_before_any_write[first-content-hash]"),
        (_REG, "test_a_null_registration_argument_is_refused_before_any_write[first-content-id]"),
        (_REG, "test_a_null_registration_argument_is_refused_before_any_write[first-content-reader]"),
        (_REG, "test_a_remove_racing_writers_never_deadlocks[commit]"),
        (_REG, "test_a_remove_racing_writers_never_deadlocks[grant]"),
        (_REG, "test_a_remove_racing_writers_never_deadlocks[release-from-exclusive]"),
        (_REG, "test_a_remove_racing_writers_never_deadlocks[release-from-modified]"),
        (_REG, "test_registration_stays_inside_the_tenant"),
        (_REG, "test_the_upgrade_lets_a_store_already_at_this_version_record_a_first_content"),
        (_REG, "test_a_first_content_waits_out_a_peer_in_flight_and_records_nothing_after_it[claim]"),
        (_REG, "test_a_first_content_waits_out_a_peer_in_flight_and_records_nothing_after_it[commit]"),
        (_REG, "test_a_first_content_waits_out_a_peer_in_flight_and_records_nothing_after_it[remove]"),
        (_REG, "test_a_first_content_is_decided_and_written_inside_the_tenant"),
        (_PAR, "test_the_library_delete_verb_drops_the_record[postgres]"),
        (_PAR, "test_basis_rows_find_rows_by_registration_and_name[postgres]"),
        (_PAR, "test_moved_basis_reports_every_move_and_writes_nothing[postgres]"),
        (_REG, "test_a_principal_bound_through_one_coordinator_is_honoured_by_one_that_looked_first"),
        (_REG, "test_a_first_claim_waited_out_by_a_second_returns_the_first_pair"),
        (_REG, "test_concurrent_first_claims_through_two_bindings_bind_one_principal"),
        (_REG, "test_a_null_bind_argument_is_refused_and_binds_nothing[identity]"),
        (_REG, "test_a_null_bind_argument_is_refused_and_binds_nothing[mint-nonce]"),
        (_REG, "test_a_null_bind_argument_is_refused_and_binds_nothing[principal]"),
        (_REG, "test_principals_stay_inside_the_tenant"),
        (_PAR, "test_a_principal_binding_or_a_grant_row_makes_a_successor_known[postgres]"),
        (_PAR, "test_first_claim_mints_and_a_second_claim_without_the_nonce_is_refused[postgres]"),
        (_PAR, "test_a_claim_presenting_no_nonce_is_refused_and_binds_nothing[postgres]"),
        (_PAR, "test_a_claim_with_no_nonce_on_a_bound_identity_does_not_become_it[postgres]"),
        (_PAR, "test_a_lost_mint_response_is_recovered_by_the_same_nonce[postgres]"),
        (_PAR, "test_after_a_lost_response_a_different_nonce_still_does_not_become_it[postgres]"),
        (_PAR, "test_concurrent_first_claims_bind_one_principal[postgres]"),
        (_PAR, "test_one_nonce_does_not_carry_across_identities[postgres]"),
        (_PAR, "test_a_peer_naming_another_identity_without_its_principal_is_refused[postgres]"),
        (_PAR, "test_a_well_formed_principal_is_foreign_to_every_identity_but_its_own[postgres]"),
        (_PAR, "test_an_unclaimed_identity_admits_no_principal[postgres]"),
        (_PAR, "test_a_caller_naming_a_peer_session_gets_no_attributed_identity[postgres]"),
        (_PAR, "test_the_binding_is_readable_through_a_public_predicate[postgres]"),
        (_PAR, "test_releasing_a_session_leaves_the_principal_row[postgres]"),
        (_PAR, "test_principals_are_invisible_to_the_session_enumeration_and_count[postgres]"),
        (_PAR, "test_minting_principals_does_not_consume_snapshot_session_slots[postgres]"),
        (_PAR, "test_bind_returns_the_bound_pair_and_never_rebinds[postgres]"),
        (_PAR, "test_bind_keys_by_identity[postgres]"),
        (_PAR, "test_a_session_sweep_past_the_age_ceiling_leaves_the_principal_row[postgres-9-0]"),
        (_PAR, "test_a_session_sweep_past_the_age_ceiling_leaves_the_principal_row[postgres-10-1]"),
        (_PAR, "test_forgetting_an_ended_identity_removes_its_rows_and_heartbeat[postgres]"),
        (_PAR, "test_forgetting_leaves_every_other_identitys_records[postgres]"),
        (_PAR, "test_a_transient_with_no_state_counts_as_one_row[postgres]"),
        (_PAR, "test_a_peers_write_grants_do_not_stop_the_forget[postgres]"),
        (_PAR, "test_a_row_that_records_a_reclaim_stays[postgres]"),
        (_PAR, "test_a_reclaim_row_the_identity_read_again_stays_as_invalid[postgres]"),
        (_PAR, "test_an_identity_that_holds_a_write_grant_is_not_forgotten[postgres-MESIState.EXCLUSIVE]"),
        (_PAR, "test_an_identity_that_holds_a_write_grant_is_not_forgotten[postgres-MESIState.MODIFIED]"),
        (_PAR, "test_a_forgotten_identitys_commit_is_admitted_on_version_alone[postgres]"),
        (_PAR, "test_the_service_forget_deletes_nothing_once_its_watchdog_has_answered[postgres]"),
        (_PAR, "test_the_liveness_sweep_forgets_the_committer_of_a_session_it_reaps[postgres]"),
        (_PAR, "test_an_effect_gate_forgets_its_committer_when_it_drops_its_session[postgres-drops-session]"),
        (_PAR, "test_an_effect_gate_forgets_its_committer_when_it_drops_its_session[postgres-keeps-session]"),
        (_PAR, "test_a_dropped_sessions_committer_holding_a_write_grant_is_kept[postgres]"),
        (_PAR, "test_a_fault_in_the_committer_forget_fails_the_sweep[postgres-store-fault]"),
        (_PAR, "test_a_fault_in_the_committer_forget_fails_the_sweep[postgres-value-error-not-the-refusal]"),
        (_PAR, "test_forget_agent_forgets_only_an_ended_identity[postgres]"),
        (_PAR, "test_a_reclamation_record_lands_on_a_present_row_and_a_missing_pair_is_a_no_op[postgres]"),
        (_PAR, "test_valid_holders_are_the_agents_not_invalid[postgres]"),
        (_REG, "test_forget_waits_out_a_write_grant_on_a_file_it_reads_and_then_refuses"),
        (_REG, "test_forget_waits_for_a_notice_being_recorded_and_closes_no_cycle[committed]"),
        (_REG, "test_forget_waits_for_a_notice_being_recorded_and_closes_no_cycle[rolled-back]"),
        (_REG, "test_a_null_liveness_argument_is_refused_before_any_write[forget-agent]"),
        (_REG, "test_a_null_liveness_argument_is_refused_before_any_write[heartbeat-agent]"),
        (_REG, "test_a_null_liveness_argument_is_refused_before_any_write[heartbeat-tick]"),
        (_REG, "test_a_null_liveness_argument_is_refused_before_any_write[reclamation-agent]"),
        (_REG, "test_a_null_liveness_argument_is_refused_before_any_write[reclamation-artifact]"),
        (_REG, "test_a_notice_for_an_unknown_artifact_raises_key_error_where_sqlite_raises_integrity_error"),
        (_REG, "test_capped_pops_through_two_bindings_consume_disjoint_notices"),
        (_REG, "test_two_bindings_popping_one_notice_deliver_it_once"),
        (_REG, "test_a_notice_recorded_while_its_artifact_is_removed_raises_key_error_and_none_survives"),
        (_REG, "test_a_null_notice_argument_is_refused_before_any_write[evict-cutoff]"),
        (_REG, "test_a_null_notice_argument_is_refused_before_any_write[pop-agent]"),
        (_REG, "test_a_null_notice_argument_is_refused_before_any_write[pop-artifact]"),
        (_REG, "test_a_null_notice_argument_is_refused_before_any_write[pop-pending-agent]"),
        (_REG, "test_a_null_notice_argument_is_refused_before_any_write[record-agent]"),
        (_REG, "test_a_null_notice_argument_is_refused_before_any_write[record-artifact]"),
        (_REG, "test_a_null_notice_argument_is_refused_before_any_write[record-preempter]"),
        (_REG, "test_a_null_notice_argument_is_refused_before_any_write[record-time]"),
        (_PAR, "test_forgetting_removes_the_identitys_queued_notices[postgres]"),
        (_PAR, "test_a_notice_is_replaced_only_by_a_strictly_newer_one[postgres]"),
        (_PAR, "test_a_single_pop_returns_and_deletes_one_pair[postgres]"),
        (_PAR, "test_a_capped_pop_returns_every_notice_newest_first_and_deletes_the_first_n[postgres]"),
        (_PAR, "test_eviction_deletes_notices_older_than_the_age_and_returns_how_many[postgres]"),
        (_PAR, "test_notices_at_one_time_order_by_artifact_id_descending[postgres]"),
        (_PAR, "test_an_unknown_outcome_is_refused[postgres]"),
        (_PAR, "test_first_observation_of_a_content_counts[postgres]"),
        (_PAR, "test_repeating_the_same_disk_hash_never_recounts[postgres]"),
        (_PAR, "test_a_second_distinct_content_counts_again[postgres]"),
        (_PAR, "test_the_edge_gate_is_per_artifact_not_global[postgres]"),
        (_PAR, "test_a_new_content_under_a_different_outcome_still_counts[postgres]"),
        (_PAR, "test_three_outcome_buckets_are_counted_independently[postgres]"),
        (_PAR, "test_zero_detections_is_an_empty_mapping_not_an_error[postgres]"),
        (_PAR, "test_a_fresh_store_has_no_observation_row[postgres]"),
        (_PAR, "test_a_tick_opens_this_run_and_later_ticks_extend_it[postgres]"),
        (_PAR, "test_distinct_counts_are_not_transposed_between_outcomes[postgres]"),
        (_PAR, "test_a_second_note_on_the_same_run_id_overwrites_rather_than_raising[postgres]"),
        (_PAR, "test_notes_from_separate_runs_come_back_in_observation_order[postgres]"),
        (_REG, "test_two_handles_on_one_tenant_keep_a_run_each_and_closing_one_writes_nothing"),
        (_REG, "test_a_handle_for_another_tenant_sees_none_of_this_tenants_detection_records"),
        (_REG, "test_clearing_edges_rearms_only_the_named_artifacts_and_never_changes_a_count"),
        (_REG, "test_foreign_write_records_survive_the_removal_of_their_artifact"),
        (_REG, "test_a_null_detection_argument_is_refused_before_any_write[clear-artifacts]"),
        (_REG, "test_a_null_detection_argument_is_refused_before_any_write[foreign-write-artifact]"),
        (_REG, "test_a_null_detection_argument_is_refused_before_any_write[foreign-write-hash]"),
        (_REG, "test_a_null_detection_argument_is_refused_before_any_write[foreign-write-outcome]"),
        (_REG, "test_a_null_detection_argument_is_refused_before_any_write[tick-covered]"),
        (_REG, "test_a_null_detection_argument_is_refused_before_any_write[tick-run]"),
        (_REG, "test_a_null_detection_argument_is_refused_before_any_write[tick-time]"),
        (_REG, "test_a_null_detection_argument_is_refused_before_any_write[uncoverable-reason]"),
        (_REG, "test_a_null_detection_argument_is_refused_before_any_write[uncoverable-run]"),
        (_REG, "test_a_null_detection_argument_is_refused_before_any_write[uncoverable-time]"),
        (_PAR, "test_version_mismatch_increments_exactly_one_cell[postgres]"),
        (_PAR, "test_stale_read_generation_counted_distinctly[postgres]"),
        (_PAR, "test_other_holder_counted_distinctly[postgres]"),
        (_PAR, "test_win_counts_nothing_and_zero_is_the_reported_result[postgres]"),
        (_PAR, "test_counting_leaves_the_deny_and_arbitration_state_byte_stable[postgres]"),
        (_PAR, "test_callbacks_fire_with_typed_fields[postgres]"),
        (_PAR, "test_raising_callback_does_not_alter_the_outcome[postgres]"),
        (_PAR, "test_commit_all_conflicts_are_counted_per_failing_member[postgres]"),
        (_PAR, "test_repeat_conflicts_accumulate[postgres]"),
        (_PAR, "test_basis_rows_changes_nothing[postgres]"),
        (_PAR, "test_basis_rows_carry_the_recorded_content_hash[postgres]"),
        (_PAR, "test_a_moved_basis_writes_nothing_and_counts_no_conflict[postgres]"),
        (_PAR, "test_a_changed_target_is_a_basis_move[postgres-moved-target_in_basis]"),
        (_PAR, "test_a_changed_target_is_a_basis_move[postgres-moved-target_outside_basis]"),
        (_PAR, "test_a_changed_target_is_a_basis_move[postgres-vanished-target_in_basis]"),
        (_PAR, "test_a_changed_target_is_a_basis_move[postgres-vanished-target_outside_basis]"),
        (_PAR, "test_an_unchanged_basis_wins_as_commit_cas_does[postgres]"),
        (_PAR, "test_an_unchanged_basis_is_refused_as_commit_cas_refuses[postgres-other_holder]"),
        (_PAR, "test_an_unchanged_basis_is_refused_as_commit_cas_refuses[postgres-stale_read_generation]"),
        (_PAR, "test_a_record_written_only_by_compare_and_swap_works_as_a_member[postgres]"),
        (_PAR, "test_a_target_listed_at_another_version_is_refused[postgres]"),
        (_PAR, "test_more_ids_than_one_statement_binds_are_refused[postgres]"),
        (_PAR, "test_a_member_naming_the_recorded_hash_proceeds_and_commits[postgres]"),
        (_PAR, "test_a_member_built_from_bytes_no_longer_recorded_holds_and_writes_nothing[postgres]"),
        (_PAR, "test_a_hashed_member_of_a_row_recording_no_hash_holds_claim_absent[postgres-none]"),
        (_PAR, "test_a_hashed_member_of_a_row_recording_no_hash_holds_claim_absent[postgres-empty]"),
        (_PAR, "test_a_hashed_member_of_a_row_recording_no_hash_holds_claim_absent[postgres-sentinel]"),
        (_PAR, "test_a_commit_naming_no_hash_records_the_hash_of_its_body[postgres]"),
        (_PAR, "test_a_moved_version_keeps_its_reason_whatever_hash_is_named[postgres]"),
        (_PAR, "test_a_version_move_and_a_content_difference_are_both_named_in_request_order[postgres]"),
        (_PAR, "test_a_target_outside_the_basis_naming_another_hash_holds_on_the_target[postgres]"),
        (_REG, "test_each_commit_cas_refusal_moves_only_its_own_cell_by_one"),
        (_REG, "test_a_refused_basis_commit_counts_and_a_moved_basis_counts_nothing"),
        (_REG, "test_commit_all_counts_each_refused_member_once_when_the_batch_refuses"),
        (_REG, "test_a_refused_member_then_a_corrupt_one_answers_corruption_and_counts_nothing"),
        (_REG, "test_a_win_a_corruption_and_a_refused_grant_count_nothing_and_fire_nothing"),
        (_REG, "test_every_handle_on_the_tenant_reads_the_same_totals_and_they_survive_close_and_reopen"),
        (_REG, "test_a_refusal_under_one_tenant_is_invisible_to_another_tenants_handle"),
        (_REG, "test_conflict_counts_survive_the_removal_of_their_artifact"),
        (_REG, "test_a_callback_raising_an_exception_is_logged_and_changes_no_refusal"),
        (_REG, "test_a_base_exception_from_a_callback_propagates_with_the_count_already_durable[commit_all]"),
        (_REG, "test_a_base_exception_from_a_callback_propagates_with_the_count_already_durable[commit_cas]"),
        (_REG, "test_a_base_exception_from_a_callback_propagates_with_the_count_already_durable[commit_cas_if_basis]"),
        (_REG, "test_a_refusal_whose_answer_is_lost_is_counted_twice_and_told_once"),
        (_REG, "test_a_status_snapshot_is_one_statement_whatever_its_flags_and_scope"),
        (_REG, "test_a_status_snapshot_reads_only_its_own_tenant"),
        (_REG, "test_bind_refuses_a_store_missing_a_function_it_calls"),
        (_REG, "test_the_owner_binds_unless_the_coordinator_role_is_required"),
        (_REG, "test_the_provisioned_role_binds_and_works_when_the_coordinator_role_is_required"),
        (_REG, "test_the_schema_owner_and_each_grant_beyond_the_scripts_are_refused[column_update_on_artifacts]"),
        (_REG, "test_the_schema_owner_and_each_grant_beyond_the_scripts_are_refused[create_on_schema]"),
        (_REG, "test_the_schema_owner_and_each_grant_beyond_the_scripts_are_refused[delete_on_artifacts]"),
        (_REG, "test_the_schema_owner_and_each_grant_beyond_the_scripts_are_refused[insert_on_artifacts]"),
        (_REG, "test_the_schema_owner_and_each_grant_beyond_the_scripts_are_refused[schema_owner]"),
        (_REG, "test_the_schema_owner_and_each_grant_beyond_the_scripts_are_refused[select_on_session_meta]"),
        (_REG, "test_a_login_with_more_privilege_than_the_app_role_is_refused[column_select_on_session_meta]"),
        (_REG, "test_a_login_with_more_privilege_than_the_app_role_is_refused[owner_member_without_inherit]"),
        (_REG, "test_a_login_with_more_privilege_than_the_app_role_is_refused[superuser_with_role_default]"),
        (_REG, "test_a_login_with_more_privilege_than_the_app_role_is_refused[superuser_with_role_option]"),
        (_REG, "test_a_login_with_more_privilege_than_the_app_role_is_refused[trigger_on_artifacts]"),
        (_REG, "test_a_login_with_more_privilege_than_the_app_role_is_refused[truncate_on_artifacts]"),
        (_REG, "test_a_login_whose_session_runs_as_another_role_is_refused"),
        (_REG, "test_the_privilege_check_finds_a_table_added_after_provisioning"),
        (_REG, "test_a_reconnect_runs_both_bind_checks_again[function_dropped]"),
        (_REG, "test_a_reconnect_runs_both_bind_checks_again[insert_granted]"),
        (_REG, "test_a_call_after_close_is_refused"),
        (_REG, "test_two_coordinators_resolving_one_path_get_one_id"),
        (_REG, "test_two_coordinators_waiting_on_one_new_name_get_one_id"),
        (_PAR, "test_artifacts_held_by_agent_filters_by_state[postgres]"),
        (_PAR, "test_a_prefix_lists_the_names_under_it_and_the_name_itself[postgres]"),
        (_PAR, "test_updated_at_is_a_float_and_none_for_an_unknown_artifact[postgres]"),
        (_PAR, "test_last_writer_for_names_the_last_committer[postgres]"),
        (_PAR, "test_each_status_snapshot_flag_combination_answers_its_shape_at_fixed_positions[postgres]"),
        (_PAR, "test_a_scoped_status_snapshot_narrows_the_agent_rows_and_nothing_else[postgres]"),
        (_PAR, "test_a_write_with_a_valid_principal_records_the_composite_writer[postgres]"),
        (_PAR, "test_a_different_principal_records_a_different_writer[postgres]"),
        (_PAR, "test_attribution_admits_no_principal_only_while_the_identity_is_unbound[postgres]"),
        (_PAR, "test_two_subagents_of_one_session_keep_distinct_writers[postgres]"),
        (_PAR, "test_a_grant_reclaimed_by_the_sweep_leaves_the_principal_valid[postgres]"),
        (_REG, "test_every_member_implemented"),
        (_PAR, "test_parity_owner_generation_bumps_on_reclaim_only[postgres]"),
        (_PAR, "test_parity_read_generation_captured_at_claim[postgres]"),
        (_PAR, "test_parity_commit_cas_fence_rejects_superseded_reader[postgres]"),
        (_PAR, "test_parity_absent_read_generation_admits_version_cas_arbitrates[postgres]"),
        (_PAR, "test_parity_sweep_reclaim_refusal_names_the_lost_token[postgres]"),
        (_PAR, "test_parity_version_mismatch_still_names_the_lost_token[postgres]"),
        (_PAR, "test_parity_other_holder_refusal_carries_an_equal_pair[postgres]"),
        (_PAR, "test_parity_refusal_reports_a_claim_ahead_of_the_owner_as_is[postgres]"),
        (_PAR, "test_parity_pessimistic_fence_raise_carries_the_pair[postgres]"),
        (_PAR, "test_parity_pessimistic_fence_rejects_superseded_committer[postgres]"),
        (_PAR, "test_transient_timeout_eviction_bumps_and_fences[postgres]"),
        (_PAR, "test_commit_fence_raise_clears_mwb_transient[postgres]"),
        (_PAR, "test_parity_version_and_generation_is_one_pair[postgres]"),
        (_PAR, "test_parity_fetch_downgrade_preserves_superseded_read_generation[postgres]"),
        (_PAR, "test_parity_own_fetch_read_captures_current_epoch[postgres]"),
        (_PAR, "test_parity_fetch_regrant_within_me_leaves_read_generation_unchanged[postgres]"),
        (_PAR, "test_empty_writes_typed_empty_never_calls_commit_all[postgres]"),
        (_PAR, "test_unknown_checkpoint_raises_typed_checkpoint_unknown[postgres]"),
        (_PAR, "test_duplicate_paths_and_blank_fingerprint_rejected[postgres]"),
        (_PAR, "test_first_observation_mints_hash_only_at_v1_and_skips[postgres]"),
        (_PAR, "test_known_artifact_commits_forward_and_invalidates_peer[postgres]"),
        (_PAR, "test_hash_identical_member_skipped_no_bump[postgres]"),
        (_PAR, "test_pessimistic_holder_refuses_batch_all_or_nothing[postgres]"),
        (_PAR, "test_superseded_controller_refused_by_fence[postgres]"),
        (_PAR, "test_abort_event_fails_commit_path_closed[postgres]"),
        (_PAR, "test_registered_status_accepted_and_round_trips[postgres]"),
        (_PAR, "test_workspace_member_registered_pure_read_never_mints[postgres]"),
        (_PAR, "test_non_member_path_refused_before_any_mint[postgres]"),
        (_PAR, "test_non_member_path_never_bumps_a_known_artifact[postgres]"),
        (_PAR, "test_member_at_foreign_fingerprint_refused[postgres]"),
        (_PAR, "test_member_captured_without_fingerprint_matches_nothing[postgres]"),
        (_PAR, "test_membership_refusal_is_all_or_nothing[postgres]"),
        (_PAR, "test_owner_authorizes_nothing_any_controller_may_register[postgres]"),
        (_PAR, "test_second_controller_refused_already_registered[postgres]"),
        (_PAR, "test_same_controller_retry_is_idempotent_and_says_so[postgres]"),
        (_PAR, "test_empty_write_set_claims_the_checkpoint[postgres]"),
        (_PAR, "test_named_receiver_binds_the_registration[postgres]"),
        (_PAR, "test_receiver_check_precedes_membership[postgres]"),
        (_PAR, "test_claim_survives_a_held_registration[postgres]"),
        (_PAR, "test_concurrent_claim_loser_refused_before_resolution[postgres]"),
        (_PAR, "test_abort_event_fails_the_claim_closed[postgres]"),
        (_PAR, "test_already_registered_precedes_membership[postgres-non_member]"),
        (_PAR, "test_already_registered_precedes_membership[postgres-fingerprint_mismatch]"),
        (_PAR, "test_concurrent_own_retry_reports_retry_from_the_claim[postgres]"),
        (_PAR, "test_non_receiver_cannot_drive_restore_progress[postgres]"),
        (_PAR, "test_rival_of_the_registrant_cannot_drive_restore_progress[postgres]"),
        (_PAR, "test_progress_controller_gate_unknown_checkpoint_is_keyerror[postgres]"),
        (_PAR, "test_abort_event_fails_a_gated_progress_write_closed[postgres-status]"),
        (_PAR, "test_abort_event_fails_a_gated_progress_write_closed[postgres-member]"),
        (_PAR, "test_a_claim_cannot_land_between_the_progress_gate_and_its_write[postgres-status]"),
        (_PAR, "test_a_claim_cannot_land_between_the_progress_gate_and_its_write[postgres-member]"),
        (_PAR, "test_registry_claim_first_wins_and_never_rebinds[postgres]"),
        (_PAR, "test_registering_recorded_content_ends_its_reads[postgres]"),
        (_PAR, "test_a_registration_that_commits_reports_each_read_once[postgres-no_hash]"),
        (_PAR, "test_a_registration_that_commits_reports_each_read_once[postgres-other_content]"),
        (_PAR, "test_each_record_of_a_written_outcome_ends_the_reads[postgres]"),
        (_PAR, "test_a_registration_ends_the_reads_of_a_write_recorded_as_anything_else[postgres-conflict]"),
        (_PAR, "test_a_registration_ends_the_reads_of_a_write_recorded_as_anything_else[postgres-converged]"),
        (_PAR, "test_a_registration_ends_the_reads_of_a_write_recorded_as_anything_else[postgres-forward_only_skipped]"),
        (_PAR, "test_a_registration_ends_the_reads_of_a_write_recorded_as_anything_else[postgres-held_unconfirmed]"),
        (_PAR, "test_a_registration_ends_the_reads_of_a_write_recorded_as_anything_else[postgres-target_lost]"),
        (_PAR, "test_an_outcome_ends_reads_unless_it_proves_nothing_was_written[postgres-conflict]"),
        (_PAR, "test_an_outcome_ends_reads_unless_it_proves_nothing_was_written[postgres-converged]"),
        (_PAR, "test_an_outcome_ends_reads_unless_it_proves_nothing_was_written[postgres-forward_only_skipped]"),
        (_PAR, "test_an_outcome_ends_reads_unless_it_proves_nothing_was_written[postgres-held_unconfirmed]"),
        (_PAR, "test_an_outcome_ends_reads_unless_it_proves_nothing_was_written[postgres-restored]"),
        (_PAR, "test_an_outcome_ends_reads_unless_it_proves_nothing_was_written[postgres-target_lost]"),
        (_PAR, "test_a_caller_that_ended_the_reads_itself_ends_no_later_one[postgres]"),
        (_PAR, "test_a_restore_leaves_an_admitted_edit_and_ends_a_landed_ones_grant[postgres]"),
        (_PAR, "test_ending_reads_leaves_other_recorded_content_to_the_commit[postgres]"),
        (_PAR, "test_ending_reads_covers_a_file_with_no_recorded_content[postgres]"),
        (_PAR, "test_a_held_registration_still_ends_and_reports_reads[postgres]"),
        (_PAR, "test_ending_reads_again_stops_at_a_version_that_moved[postgres]"),
        (_PAR, "test_ending_reads_of_an_unknown_file_mints_nothing[postgres]"),
        (_PAR, "test_a_member_that_is_no_written_file_ends_no_reads[postgres-object]"),
        (_PAR, "test_a_member_that_is_no_written_file_ends_no_reads[postgres-captured_absent]"),
        (_PAR, "test_an_abandoned_request_ends_no_reads[postgres]"),
        (_PAR, "test_reads_end_before_the_outcome_is_recorded[postgres]"),
        (_PAR, "test_cas_arbitration_one_winner[postgres]"),
        (_PAR, "test_single_writer_under_contention[postgres]"),
        (_PAR, "test_peer_cannot_land_between_basis_compare_and_commit[postgres]"),
        (_PAR, "test_declared_restart_survival[postgres]"),
        (_PAR, "test_fence_rejects_superseded_read_generation[postgres]"),
        (_PAR, "test_peer_fetch_does_not_rearm_superseded_read_generation[postgres]"),
        (_PAR, "test_epoch_moves_on_voluntary_release[postgres]"),
        (_PAR, "test_epoch_moves_on_handoff[postgres]"),
        (_PAR, "test_sweep_reclaim_records_its_cause[postgres]"),
        (_PAR, "test_version_and_generation_pair_is_untearable[postgres]"),
        (_PAR, "test_fence_admits_absent_read_generation[postgres]"),
        (_PAR, "test_commit_cas_refusals_carry_the_generation_pair[postgres]"),
        (_PAR, "test_commit_all_refusals_carry_each_members_generation_pair[postgres]"),
        (_PAR, "test_commit_all_refuses_a_recorded_member_that_must_be_new[postgres]"),
        (_PAR, "test_fenced_persist_raise_carries_the_generation_pair[postgres]"),
        (_PAR, "test_commit_refusal_pairs_come_from_the_decision_snapshot[postgres]"),
        (_PAR, "test_fenced_persist_raise_pair_comes_from_the_decision_snapshot[postgres]"),
        (_PAR, "test_declared_liveness_source_matches_contract[postgres]"),
        (_PROV, "test_every_cascading_foreign_key_has_an_index_leading_with_its_columns"),
        (_SEL, "test_a_password_in_the_url_is_refused[userinfo]"),
        (_SEL, "test_a_password_in_the_url_is_refused[query_password]"),
        (_SEL, "test_a_password_in_the_url_is_refused[keyword_password]"),
        (_SEL, "test_a_password_in_the_url_is_refused[query_passfile]"),
        (_SEL, "test_a_password_in_the_url_is_refused[query_service]"),
        (_SEL, "test_a_password_in_the_url_is_refused[query_sslpassword]"),
        (_SEL, "test_a_url_libpq_cannot_parse_is_refused_without_its_text[missing_equals]"),
        (_SEL, "test_a_url_libpq_cannot_parse_is_refused_without_its_text[unknown_key]"),
        (_SEL, "test_a_url_libpq_cannot_parse_is_refused_without_its_text[unencodable]"),
        (_SEL, "test_a_percent_encoded_colon_in_the_user_name_is_accepted"),
        (_SEL, "test_the_transport_rule_reads_the_url_as_libpq_does[no_sslmode]"),
        (_SEL, "test_the_transport_rule_reads_the_url_as_libpq_does[require]"),
        (_SEL, "test_the_transport_rule_reads_the_url_as_libpq_does[one_of_a_list]"),
        (_SEL, "test_the_transport_rule_reads_the_url_as_libpq_does[routable_hostaddr]"),
        (_SEL, "test_the_transport_rule_reads_the_url_as_libpq_does[last_sslmode_wins]"),
        (_SEL, "test_the_transport_rule_reads_the_url_as_libpq_does[ipv6_loopback]"),
        (_SEL, "test_the_transport_rule_reads_the_url_as_libpq_does[default_socket]"),
        (_SEL, "test_the_transport_rule_reads_the_url_as_libpq_does[encoded_socket]"),
        (_SEL, "test_the_transport_rule_reads_the_url_as_libpq_does[verify_full]"),
        (_SEL, "test_postgres_is_selected_when_configured"),
        (_SEL, "test_a_first_postgres_start_pins_a_minted_tenant_and_a_second_start_serves_on_it"),
        (_SEL, "test_a_pin_copied_into_another_root_is_refused_as_moved"),
        (_SEL, "test_a_postgres_start_the_store_refuses_at_bind_writes_no_pin"),
        (_SEL, "test_a_postgres_start_through_the_lifecycle_classifies_a_disk_that_folds_nothing_and_serves"),
        (_SEL, "test_a_postgres_backed_gate_proceeds_once_a_read_has_sent_the_files_hash"),
        (_SEL, "test_a_postgres_backed_status_names_the_store_at_every_tier_and_degrades_once_it_is_closed"),
        (_SEL, "test_a_detached_start_on_a_store_it_cannot_reach_prints_the_refusal_well_inside_the_port_wait"),
        (_SEL, "test_a_start_with_a_password_in_the_url_exits_2_and_prints_the_password_nowhere"),
        (_SEL, "test_a_postgres_selected_spawner_refuses_to_join_a_sqlite_coordinator"),
        (_SEL, "test_unreachable_postgres_fails_to_bind_never_falls_back"),
        (_SEL, "test_a_pinned_start_on_another_schema_is_refused_and_records_nothing_there"),
        (_SEL, "test_a_pinned_start_on_a_store_provisioned_in_another_database_is_refused"),
        (_SEL, "test_a_pinned_start_on_its_schema_provisioned_again_is_refused"),
        (_SEL, "test_a_pinned_store_restored_from_a_dump_into_another_database_serves_what_it_held[plain]"),
        (_SEL, "test_a_pinned_store_restored_from_a_dump_into_another_database_serves_what_it_held[custom]"),
        (_SEL, "test_a_first_start_pins_the_store_id_the_guides_query_reads_as_the_coordinator_login"),
        (_XPC, "test_two_client_processes_racing_commits_exactly_one_wins_on_postgres"),
        (_XPC, "test_pessimistic_holder_blocks_occ_committer_with_other_holder_on_postgres"),
        (_XPC, "test_zombie_fence_version_unmoved_stale_read_generation_on_postgres"),
        (_XPC, "test_zombie_after_peer_commit_sees_version_mismatch_on_postgres"),
        (_XPC, "test_coordinator_killed_mid_run_yields_typed_unavailable_on_postgres"),
        (_TIER1, "test_contenders_are_separate_processes"),
        (_TIER1, "test_a_race_that_nothing_held_back_is_refuted"),
        (_TIER1, "test_read_then_write_binding_is_caught"),
        (_TIER1, "test_race_phantom_grant_insert_vs_committer[grant-first]"),
        (_TIER1, "test_race_phantom_grant_insert_vs_committer[commit-first]"),
        (_TIER1, "test_race_phantom_grant_insert_vs_committer[both-queued]"),
        (_TIER1, "test_a_commit_cancelled_while_it_waits_for_the_anchor_moves_nothing"),
        (_TIER1, "test_a_commit_cancelled_after_it_wrote_the_anchor_takes_that_write_back"),
        (_TIER1, "test_a_call_that_waited_for_a_preemption_is_judged_after_it[persist]"),
        (_TIER1, "test_a_call_that_waited_for_a_preemption_is_judged_after_it[promotion]"),
        (_TIER1, "test_two_coordinators_asked_at_once_give_a_free_file_to_one_writer"),
        (_TIER1, "test_a_write_that_arrives_after_another_coordinators_is_refused_naming_its_writer"),
        (_TIER1, "test_a_holder_check_in_a_call_of_its_own_admits_both_writers"),
        (_TIER1, "test_a_giver_is_refused_when_its_handoff_landed_through_another_coordinator"),
        (_TIER1, "test_a_giver_check_in_a_call_of_its_own_admits_the_giver_after_its_handoff"),
        (_TIER1, "test_a_refused_write_changes_nothing_but_the_anchors_count[GiverFenced]"),
        (_TIER1, "test_a_refused_write_changes_nothing_but_the_anchors_count[OtherHolder]"),
        (_TIER1, "test_a_write_cut_off_at_its_last_step_changes_nothing"),
        (_TIER1, "test_a_step_that_arrives_during_a_commit_waits_for_all_of_it[write]"),
        (_TIER1, "test_a_step_that_arrives_during_a_commit_waits_for_all_of_it[read]"),
        (_TIER1, "test_a_commit_in_several_calls_ends_what_was_taken_after_its_version_landed[write]"),
        (_TIER1, "test_a_commit_in_several_calls_ends_what_was_taken_after_its_version_landed[read]"),
        (_TIER1, "test_an_agents_second_commit_from_one_version_lands_once_it_is_sent_again"),
        (_TIER1, "test_a_commit_cut_off_after_its_version_was_written_changes_nothing[reader]"),
        (_TIER1, "test_a_commit_cut_off_after_its_version_was_written_changes_nothing[writer]"),
        (_TIER1, "test_each_check_of_a_commit_refuses_what_a_store_without_it_admits[handed_off]"),
        (_TIER1, "test_each_check_of_a_commit_refuses_what_a_store_without_it_admits[not_held]"),
        (_TIER1, "test_each_check_of_a_commit_refuses_what_a_store_without_it_admits[stale_read_generation]"),
        (_TIER1, "test_each_check_of_a_commit_refuses_what_a_store_without_it_admits[version_mismatch]"),
        (_TIER1, "test_a_commit_that_arrives_after_another_writer_is_refused_and_ends_nothing[took-it]"),
        (_TIER1, "test_a_commit_that_arrives_after_another_writer_is_refused_and_ends_nothing[committed]"),
        (_TIER1, "test_a_commit_that_waited_for_another_writer_is_judged_after_it"),
        (_TIER1, "test_a_commit_from_a_version_the_store_never_had_is_refused[above]"),
        (_TIER1, "test_a_commit_from_a_version_the_store_never_had_is_refused[none]"),
        (_LEGS, "test_real_binding_passes_both_controls[version]"),
        (_LEGS, "test_real_binding_passes_both_controls[fence]"),
        (_LEGS, "test_real_binding_passes_both_controls[grant]"),
        (_LEGS, "test_fence_only_mutant_loses_an_occ_update"),
        (_LEGS, "test_cas_only_mutant_admits_reclaim_zombie"),
        (_LEGS, "test_grantless_mutant_commits_over_a_live_grant"),
        (_LEGS, "test_a_single_update_commits_over_a_live_grant"),
        (_FAN, "test_n_sessions_one_artifact_exactly_one_winner[8]"),
        (_FAN, "test_n_sessions_one_artifact_exactly_one_winner[16]"),
        (_FAN, "test_fan_in_with_pessimistic_holder_all_losers_other_holder[EXCLUSIVE]"),
        (_FAN, "test_fan_in_with_pessimistic_holder_all_losers_other_holder[MODIFIED]"),
        (_FAN, "test_n_writers_that_ask_for_a_free_artifact_one_is_given_it[8]"),
        (_FAN, "test_n_writers_that_ask_for_a_free_artifact_one_is_given_it[16]"),
        (_PROV, "test_effect_begin_apply_admits_once_and_answers_recorded_or_moved"),
        (_PROV, "test_effect_functions_refuse_malformed_input_and_write_nothing"),
        (_PROV, "test_effect_records_checks_refuse_rows_written_around_the_functions"),
        (_REG, "test_effect_begins_racing_on_two_handles_admit_exactly_one"),
        (_REG, "test_effect_settles_racing_on_two_handles_settle_once"),
        (_REG, "test_a_settle_that_loses_its_fence_is_decided_again_from_the_winner"),
        (_REG, "test_an_input_moved_between_the_view_and_the_apply_refuses_the_begin_stale"),
        (_REG, "test_a_key_recorded_while_the_begin_waits_on_an_anchor_answers_by_its_record"),
        (_REG, "test_no_row_takes_or_leaves_a_basis_path_while_the_begin_waits_to_insert"),
        (_REG, "test_a_key_recorded_between_the_read_and_the_view_answers_by_its_record"),
        (_REG, "test_an_effect_store_that_keeps_moving_ends_retryable_with_nothing_written[begin]"),
        (_REG, "test_an_effect_store_that_keeps_moving_ends_retryable_with_nothing_written[settle]"),
        (_REG, "test_a_recorded_key_answers_while_its_basis_anchor_is_held"),
        (_REG, "test_a_lost_answer_after_the_commit_is_indeterminate_and_the_record_is_there[begin]"),
        (_REG, "test_a_lost_answer_after_the_commit_is_indeterminate_and_the_record_is_there[settle]"),
        (_REG, "test_an_apply_ended_while_it_waits_is_indeterminate_and_a_retry_is_decided[begin]"),
        (_REG, "test_an_apply_ended_while_it_waits_is_indeterminate_and_a_retry_is_decided[settle]"),
        (_REG, "test_no_effect_error_repeats_the_key"),
        (_REG, "test_effect_records_are_per_tenant"),
        (_REG, "test_the_per_call_reconciler_decides_who_settles"),
        (_REG, "test_the_stored_columns_are_the_shared_text_and_digests"),
        (_REG, "test_a_path_registered_again_is_stale_to_a_member_carrying_its_generation"),
        (_REG, "test_an_admission_reports_its_commits_durability"),
        (_REG, "test_the_effect_commit_is_pinned_durable_whatever_the_session_says[begin]"),
        (_REG, "test_the_effect_commit_is_pinned_durable_whatever_the_session_says[settle]"),
        (_PAR, "test_the_registry_is_an_effect_record_store_with_the_protocols_parameters[postgres]"),
        (_PAR, "test_only_settle_can_produce_confirmed[postgres]"),
        (_PAR, "test_a_refused_begin_adds_no_row[postgres]"),
        (_PAR, "test_a_stale_begin_adds_no_row[postgres]"),
        (_PAR, "test_a_begin_race_stores_one_row[postgres]"),
        (_EFF, "test_a_fresh_key_is_admitted_and_recorded_unknown[postgres]"),
        (_EFF, "test_a_begin_on_an_unknown_record_is_refused_outcome_unknown[postgres-same-digest]"),
        (_EFF, "test_a_begin_on_an_unknown_record_is_refused_outcome_unknown[postgres-other-digest]"),
        (
            _EFF,
            "test_a_begin_with_the_same_digest_on_a_settled_record_is_refused[postgres-confirmed-effect_already_confirmed]",
        ),
        (
            _EFF,
            "test_a_begin_with_the_same_digest_on_a_settled_record_is_refused[postgres-rejected-effect_key_rejected]",
        ),
        (_EFF, "test_a_begin_with_another_digest_on_a_settled_record_is_a_payload_mismatch[postgres-confirmed]"),
        (_EFF, "test_a_begin_with_another_digest_on_a_settled_record_is_a_payload_mismatch[postgres-rejected]"),
        (_EFF, "test_two_racing_begins_admit_exactly_one[postgres-same-digest]"),
        (_EFF, "test_two_racing_begins_admit_exactly_one[postgres-other-digest]"),
        (_EFF, "test_the_owner_settles_an_unknown_record_storing_itself_and_the_evidence_digest[postgres-confirmed]"),
        (_EFF, "test_the_owner_settles_an_unknown_record_storing_itself_and_the_evidence_digest[postgres-rejected]"),
        (_EFF, "test_a_settle_of_an_absent_key_is_not_found_and_writes_nothing[postgres]"),
        (_EFF, "test_a_settle_by_another_settler_is_not_owner_and_writes_nothing[postgres]"),
        (_EFF, "test_another_settler_on_a_settled_record_is_not_owner_before_already_settled[postgres-confirmed]"),
        (_EFF, "test_another_settler_on_a_settled_record_is_not_owner_before_already_settled[postgres-rejected]"),
        (_EFF, "test_the_owners_retry_is_already_settled_with_the_stored_state_settler_and_digest[postgres-confirmed]"),
        (_EFF, "test_the_owners_retry_is_already_settled_with_the_stored_state_settler_and_digest[postgres-rejected]"),
        (_EFF, "test_a_named_reconciler_settles_a_key_another_identity_began[postgres-confirmed]"),
        (_EFF, "test_a_named_reconciler_settles_a_key_another_identity_began[postgres-rejected]"),
        (_EFF, "test_while_a_reconciler_is_named_any_other_settler_is_reconciler_only[postgres-owner]"),
        (_EFF, "test_while_a_reconciler_is_named_any_other_settler_is_reconciler_only[postgres-other]"),
        (_EFF, "test_the_reconcilers_retry_is_already_settled_and_the_owner_reconciler_only[postgres-confirmed]"),
        (_EFF, "test_the_reconcilers_retry_is_already_settled_and_the_owner_reconciler_only[postgres-rejected]"),
        (_EFF, "test_either_outcome_without_an_evidence_digest_is_refused_and_writes_nothing[postgres-none-confirmed]"),
        (_EFF, "test_either_outcome_without_an_evidence_digest_is_refused_and_writes_nothing[postgres-none-rejected]"),
        (
            _EFF,
            "test_either_outcome_without_an_evidence_digest_is_refused_and_writes_nothing[postgres-empty-confirmed]",
        ),
        (_EFF, "test_either_outcome_without_an_evidence_digest_is_refused_and_writes_nothing[postgres-empty-rejected]"),
        (
            _EFF,
            "test_either_outcome_without_an_evidence_digest_is_refused_and_writes_nothing[postgres-uppercase-confirmed]",
        ),
        (
            _EFF,
            "test_either_outcome_without_an_evidence_digest_is_refused_and_writes_nothing[postgres-uppercase-rejected]",
        ),
        (
            _EFF,
            "test_either_outcome_without_an_evidence_digest_is_refused_and_writes_nothing[postgres-short-confirmed]",
        ),
        (_EFF, "test_either_outcome_without_an_evidence_digest_is_refused_and_writes_nothing[postgres-short-rejected]"),
        (_EFF, "test_either_outcome_without_an_evidence_digest_is_refused_and_writes_nothing[postgres-long-confirmed]"),
        (_EFF, "test_either_outcome_without_an_evidence_digest_is_refused_and_writes_nothing[postgres-long-rejected]"),
        (_EFF, "test_a_read_of_an_absent_key_is_none_and_a_later_begin_still_admits[postgres]"),
        (_EFF, "test_a_read_of_a_key_outside_its_bound_is_refused_typed[postgres-key-empty]"),
        (_EFF, "test_a_read_of_a_key_outside_its_bound_is_refused_typed[postgres-key-one-past]"),
        (_EFF, "test_a_read_of_a_key_outside_its_bound_is_refused_typed[postgres-key-multibyte-one-past]"),
        (_EFF, "test_a_read_of_a_key_outside_its_bound_is_refused_typed[postgres-key-nul]"),
        (_EFF, "test_a_read_of_a_key_outside_its_bound_is_refused_typed[postgres-key-lone-surrogate]"),
        (_EFF, "test_a_read_of_a_key_outside_its_bound_is_refused_typed[postgres-key-none]"),
        (_EFF, "test_a_basis_of_one_to_the_bound_is_admitted[postgres-1]"),
        (_EFF, "test_a_basis_of_one_to_the_bound_is_admitted[postgres-64]"),
        (_EFF, "test_the_basis_keeps_its_order_and_members_without_a_registration_coexist[postgres]"),
        (_EFF, "test_the_stored_basis_is_the_first_admissions[postgres]"),
        (_EFF, "test_a_begin_whose_input_version_moved_is_refused_stale_and_stores_nothing[postgres]"),
        (_EFF, "test_an_owner_generation_move_with_the_version_unchanged_is_stale[postgres]"),
        (_EFF, "test_a_member_that_read_no_generation_is_not_compared_on_one[postgres]"),
        (_EFF, "test_a_member_whose_record_was_registered_again_is_stale[postgres]"),
        (_EFF, "test_a_member_whose_path_has_no_record_is_stale[postgres]"),
        (_EFF, "test_every_stale_member_is_returned_in_request_order[postgres]"),
        (_EFF, "test_a_recorded_key_answers_by_its_record_whatever_the_basis[postgres-unknown]"),
        (_EFF, "test_a_recorded_key_answers_by_its_record_whatever_the_basis[postgres-confirmed]"),
        (_EFF, "test_a_recorded_key_answers_by_its_record_whatever_the_basis[postgres-rejected]"),
        (_EFF, "test_an_input_a_writer_moves_after_the_callers_read_refuses_the_begin[postgres]"),
        (_EFF, "test_a_stale_begin_leaves_the_key_fresh_for_a_begin_on_the_current_basis[postgres]"),
        (_EFF, "test_a_key_within_its_bound_is_admitted[postgres-one-byte]"),
        (_EFF, "test_a_key_within_its_bound_is_admitted[postgres-at-bound]"),
        (_EFF, "test_a_key_within_its_bound_is_admitted[postgres-multibyte-at-bound]"),
        (_EFF, "test_every_record_carries_the_sha256_of_its_keys_utf8_bytes[postgres-ascii]"),
        (_EFF, "test_every_record_carries_the_sha256_of_its_keys_utf8_bytes[postgres-non-ascii]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-key-empty]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-key-one-past]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-key-multibyte-one-past]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-key-nul]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-key-lone-surrogate]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-key-none]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-digest-uppercase]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-digest-short]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-digest-long]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-digest-not-hex]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-digest-none]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-basis-none]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-basis-empty]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-basis-one-past]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-basis-string]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-basis-gate-member]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-basis-duplicate-path]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-basis-path-lone-surrogate]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-basis-path-nul]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-basis-duplicate-registration]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-owner-string]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-owner-none]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-begun-at-none]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-begun-at-nan]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-begun-at-plus-inf]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-begun-at-minus-inf]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-begun-at-bool]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-begun-at-string]"),
        (_EFF, "test_a_begin_outside_the_bounds_is_refused_typed[postgres-begun-at-int-past-2-53]"),
        (_EFF, "test_a_settle_outside_the_bounds_is_refused_typed_and_writes_nothing[postgres-key-one-past]"),
        (_EFF, "test_a_settle_outside_the_bounds_is_refused_typed_and_writes_nothing[postgres-settler-string]"),
        (_EFF, "test_a_settle_outside_the_bounds_is_refused_typed_and_writes_nothing[postgres-settler-none]"),
        (_EFF, "test_a_settle_outside_the_bounds_is_refused_typed_and_writes_nothing[postgres-reconciler-string]"),
        (_EFF, "test_a_settle_outside_the_bounds_is_refused_typed_and_writes_nothing[postgres-settled-as-unknown]"),
        (
            _EFF,
            "test_a_settle_outside_the_bounds_is_refused_typed_and_writes_nothing[postgres-settled-as-not-attempted]",
        ),
        (_EFF, "test_a_settle_outside_the_bounds_is_refused_typed_and_writes_nothing[postgres-settled-as-uppercase]"),
        (
            _EFF,
            "test_a_settle_outside_the_bounds_is_refused_typed_and_writes_nothing[postgres-evidence-digest-not-hex]",
        ),
        (_EFF, "test_a_settle_outside_the_bounds_is_refused_typed_and_writes_nothing[postgres-evidence-digest-bytes]"),
        (_EFF, "test_a_settle_outside_the_bounds_is_refused_typed_and_writes_nothing[postgres-settled-at-none]"),
        (_EFF, "test_a_settle_outside_the_bounds_is_refused_typed_and_writes_nothing[postgres-settled-at-nan]"),
        (_EFF, "test_a_settle_outside_the_bounds_is_refused_typed_and_writes_nothing[postgres-settled-at-plus-inf]"),
        (_EFF, "test_a_settle_outside_the_bounds_is_refused_typed_and_writes_nothing[postgres-settled-at-minus-inf]"),
        (_EFF, "test_a_settle_outside_the_bounds_is_refused_typed_and_writes_nothing[postgres-settled-at-bool]"),
        (_EFF, "test_a_settle_outside_the_bounds_is_refused_typed_and_writes_nothing[postgres-settled-at-string]"),
        (
            _EFF,
            "test_a_settle_outside_the_bounds_is_refused_typed_and_writes_nothing[postgres-settled-at-int-past-2-53]",
        ),
        (_EFF, "test_a_refused_key_is_never_repeated_by_its_error[postgres-lone-surrogate-begin]"),
        (_EFF, "test_a_refused_key_is_never_repeated_by_its_error[postgres-lone-surrogate-settle]"),
        (_EFF, "test_a_refused_key_is_never_repeated_by_its_error[postgres-lone-surrogate-read]"),
        (_EFF, "test_a_refused_key_is_never_repeated_by_its_error[postgres-nul-begin]"),
        (_EFF, "test_a_refused_key_is_never_repeated_by_its_error[postgres-nul-settle]"),
        (_EFF, "test_a_refused_key_is_never_repeated_by_its_error[postgres-nul-read]"),
        (_EFF, "test_a_refused_key_is_never_repeated_by_its_error[postgres-one-past-begin]"),
        (_EFF, "test_a_refused_key_is_never_repeated_by_its_error[postgres-one-past-settle]"),
        (_EFF, "test_a_refused_key_is_never_repeated_by_its_error[postgres-one-past-read]"),
        (_EFF, "test_a_refused_basis_path_is_never_repeated_by_its_error[postgres-lone-surrogate]"),
        (_EFF, "test_a_refused_basis_path_is_never_repeated_by_its_error[postgres-nul]"),
        (_EFF, "test_stated_limit_a_member_without_a_registration_misses_its_input_registered_again[postgres]"),
        (_PROV, "test_the_upgrade_keeps_every_row_and_matches_a_fresh_store[from-version-1]"),
        (_PROV, "test_the_upgrade_changes_nothing_on_a_store_at_the_current_version"),
        (_PROV, "test_the_upgrade_restores_a_changed_body_and_a_missing_function"),
        (_PROV, "test_a_failure_anywhere_in_the_upgrade_leaves_the_store_as_it_was[from-version-1]"),
        (_PROV, "test_two_concurrent_upgrades_both_end_at_the_current_version[from-version-1]"),
        (_PROV, "test_the_upgrade_refuses_a_store_or_role_it_was_not_rendered_for[no-version]"),
        (_PROV, "test_the_upgrade_refuses_a_store_or_role_it_was_not_rendered_for[version-0]"),
        (_PROV, "test_the_upgrade_refuses_a_store_or_role_it_was_not_rendered_for[a-later-version]"),
        (_PROV, "test_the_upgrade_refuses_a_store_or_role_it_was_not_rendered_for[a-later-versions-table]"),
        (_PROV, "test_the_upgrade_refuses_a_store_or_role_it_was_not_rendered_for[a-role-with-no-grant]"),
        (_PROV, "test_the_upgrade_refuses_a_store_or_role_it_was_not_rendered_for[a-role-that-does-not-exist]"),
        (_PROV, "test_the_upgrade_refuses_a_store_or_role_it_was_not_rendered_for[the-owner-in-place-of-the-role]"),
        (_PROV, "test_the_upgrade_refuses_a_store_or_role_it_was_not_rendered_for[the-owner-in-place-of-two-roles]"),
        (_PROV, "test_the_upgrade_runs_for_the_owner_when_no_other_role_is_granted[from-version-1]"),
        (_PROV, "test_the_upgrade_refuses_a_role_that_only_reaches_the_grant_another_way"),
        (_PROV, "test_the_upgrade_leaves_a_grant_on_an_older_object_alone"),
        (_PROV, "test_the_upgrade_refuses_a_default_privilege_on_a_function_it_creates_again[before-the-upgrade]"),
        (_PROV, "test_the_upgrade_refuses_a_default_privilege_on_a_function_it_creates_again[to-a-step-of-the-upgrade]"),
        (_REG, "test_bind_refuses_an_older_store_naming_the_upgrade_then_binds_after_it[from-version-1]"),
        (_REG, "test_an_upgrade_keeps_the_stores_incarnation_id[from-version-1]"),
        (_REG, "test_a_store_that_lost_a_function_binds_again_after_the_upgrade"),
        (_LIVE, "test_a_due_write_grant_is_reclaimed_once[never-beat-EXCLUSIVE]"),
        (_LIVE, "test_a_due_write_grant_is_reclaimed_once[never-beat-MODIFIED]"),
        (_LIVE, "test_a_due_write_grant_is_reclaimed_once[beat-stale-EXCLUSIVE]"),
        (_LIVE, "test_a_due_write_grant_is_reclaimed_once[beat-stale-MODIFIED]"),
        (_LIVE, "test_a_due_write_grant_is_reclaimed_once[held-too-long-EXCLUSIVE]"),
        (_LIVE, "test_a_due_write_grant_is_reclaimed_once[held-too-long-MODIFIED]"),
        (_LIVE, "test_a_due_write_grant_is_reclaimed_once[both-the-heartbeat-first-EXCLUSIVE]"),
        (_LIVE, "test_a_due_write_grant_is_reclaimed_once[both-the-heartbeat-first-MODIFIED]"),
        (_LIVE, "test_a_due_write_grant_is_reclaimed_once[stale-with-no-grant-time-EXCLUSIVE]"),
        (_LIVE, "test_a_due_write_grant_is_reclaimed_once[stale-with-no-grant-time-MODIFIED]"),
        (_LIVE, "test_a_pair_that_is_not_due_is_neither_listed_nor_moved[exclusive-and-beating]"),
        (_LIVE, "test_a_pair_that_is_not_due_is_neither_listed_nor_moved[modified-and-beating]"),
        (_LIVE, "test_a_pair_that_is_not_due_is_neither_listed_nor_moved[a-reader]"),
        (_LIVE, "test_a_pair_that_is_not_due_is_neither_listed_nor_moved[an-invalid-copy]"),
        (_LIVE, "test_a_pair_that_is_not_due_is_neither_listed_nor_moved[stale-but-mid-transition]"),
        (_LIVE, "test_an_expired_transient_is_ended_without_a_reclaim_record[EXCLUSIVE-1]"),
        (_LIVE, "test_an_expired_transient_is_ended_without_a_reclaim_record[MODIFIED-1]"),
        (_LIVE, "test_an_expired_transient_is_ended_without_a_reclaim_record[SHARED-0]"),
        (_LIVE, "test_an_expired_transient_is_ended_without_a_reclaim_record[INVALID-0]"),
        (_LIVE, "test_a_write_grant_with_no_grant_time_is_reported_not_reclaimed"),
        (_LIVE, "test_a_pair_falls_due_at_its_threshold_and_not_a_second_before[transient_timeout]"),
        (_LIVE, "test_a_pair_falls_due_at_its_threshold_and_not_a_second_before[heartbeat_timeout]"),
        (_LIVE, "test_a_pair_falls_due_at_its_threshold_and_not_a_second_before[max_hold]"),
        (_LIVE, "test_the_pairs_are_listed_in_binary_order_and_only_for_the_bound_tenant"),
        (_LIVE, "test_an_artifact_removed_after_it_was_listed_does_not_stop_the_sweep"),
        (_LIVE, "test_the_stores_clock_reads_whole_seconds_rounded_down"),
        (_LIVE, "test_the_coordinator_role_sweeps_with_no_privilege_but_the_calls"),
        (_LIVE, "test_a_heartbeat_that_lands_while_the_sweep_waits_keeps_the_holder"),
        (_LIVE, "test_a_grant_renewed_while_the_sweep_waits_is_kept"),
        (_LIVE, "test_two_unelected_sweepers_bump_the_generation_once[the-stores-sweep]"),
        (_LIVE, "test_two_unelected_sweepers_bump_the_generation_once[judged-before-the-wait]"),
        (_LIVE, "test_bump_and_transition_are_one_transaction[one-call-released]"),
        (_LIVE, "test_bump_and_transition_are_one_transaction[one-call-cancelled]"),
        (_LIVE, "test_bump_and_transition_are_one_transaction[two-calls-released]"),
        (_LIVE, "test_bump_and_transition_are_one_transaction[two-calls-cancelled]"),
        (_LIVE, "test_a_sweep_that_times_out_waiting_changed_nothing_and_may_be_asked_again"),
        (_LIVE, "test_holder_past_deadline_commits_until_reclaim_applies"),
        (_LIVE, "test_a_session_past_its_lease_commits_until_it_is_reaped"),
        (_LIVE, "test_the_sweep_loop_reclaims_the_silent_holder_and_keeps_the_beating_one"),
        (_PROV, "test_the_upgrade_keeps_every_row_and_matches_a_fresh_store[from-version-2]"),
        (_PROV, "test_the_upgrade_keeps_every_row_and_matches_a_fresh_store[from-the-first-version-2]"),
        (_PROV, "test_a_failure_anywhere_in_the_upgrade_leaves_the_store_as_it_was[from-version-2]"),
        (_PROV, "test_two_concurrent_upgrades_both_end_at_the_current_version[from-version-2]"),
        (_PROV, "test_the_upgrade_refuses_a_store_or_role_it_was_not_rendered_for[the-next-versions-table]"),
        (_PROV, "test_the_upgrade_runs_for_the_owner_when_no_other_role_is_granted[from-version-2]"),
        (_PROV, "test_the_upgrade_refuses_a_default_privilege_that_widens_the_new_objects[select-on-tables-from-version-1]"),
        (_PROV, "test_the_upgrade_refuses_a_default_privilege_that_widens_the_new_objects[select-on-tables-from-version-2]"),
        (_PROV, "test_the_upgrade_refuses_a_default_privilege_that_widens_the_new_objects[select-to-the-role-from-version-1]"),
        (_PROV, "test_the_upgrade_refuses_a_default_privilege_that_widens_the_new_objects[select-to-the-role-from-version-2]"),
        (_PROV, "test_the_upgrade_refuses_a_default_privilege_that_widens_the_new_objects[execute-on-functions-from-version-1]"),
        (_PROV, "test_the_upgrade_refuses_a_default_privilege_that_widens_the_new_objects[execute-on-functions-from-version-2]"),
        (_REG, "test_bind_refuses_an_older_store_naming_the_upgrade_then_binds_after_it[from-version-2]"),
        (_REG, "test_an_upgrade_keeps_the_stores_incarnation_id[from-version-2]"),
        (_LIVE, "test_the_store_refuses_an_unusable_threshold_before_it_writes[null]"),
        (_LIVE, "test_the_store_refuses_an_unusable_threshold_before_it_writes[nan]"),
        (_LIVE, "test_the_store_refuses_an_unusable_threshold_before_it_writes[zero]"),
        (_LIVE, "test_the_store_refuses_an_unusable_threshold_before_it_writes[below-one]"),
        (_LIVE, "test_the_store_refuses_an_unusable_threshold_before_it_writes[infinite]"),
        (_LIVE, "test_the_store_refuses_an_unusable_threshold_before_it_writes[minus-infinite]"),
        (_LIVE, "test_the_store_refuses_an_unusable_threshold_before_it_writes[negative]"),
        (_LIVE, "test_no_deadline_vs_clock_denial[at-a-version]"),
        (_LIVE, "test_no_deadline_vs_clock_denial[on-a-basis]"),
        (_LIVE, "test_no_deadline_vs_clock_denial[in-a-batch]"),
        (_LIVE, "test_no_deadline_vs_clock_denial[through-the-service]"),
        (_PROV, "test_the_upgrade_runs_as_the_schema_owner_and_refuses_any_other_role[from-version-1]"),
        (_PROV, "test_the_upgrade_runs_as_the_schema_owner_and_refuses_any_other_role[from-version-2]"),
        (_LIVE, "test_every_stamp_on_a_row_is_the_stores_clock_whatever_tick_is_sent[far-behind]"),
        (_LIVE, "test_every_stamp_on_a_row_is_the_stores_clock_whatever_tick_is_sent[far-ahead]"),
        (_LIVE, "test_a_grant_is_stamped_when_it_is_taken_and_not_when_it_changes_form"),
        (_LIVE, "test_a_stamp_is_read_once_the_wait_for_the_artifact_is_over[grant]"),
        (_LIVE, "test_a_stamp_is_read_once_the_wait_for_the_artifact_is_over[reclamation]"),
        (_LIVE, "test_a_stamp_is_read_once_the_wait_for_the_artifact_is_over[transient]"),
        (_LIVE, "test_a_heartbeat_that_waited_never_stores_an_earlier_time_than_the_one_it_waited_for"),
        (_LIVE, "test_a_stamp_from_a_clock_that_ran_ahead_lasts_only_until_the_next_heartbeat"),
        (_REG, "test_an_acquire_captures_the_owner_generation_and_stamps_the_grant"),
        (_REG, "test_a_heartbeat_stores_the_stores_clock_whatever_tick_is_sent"),
        (_PAR, "test_a_late_heartbeat_never_moves_the_stamp_back[postgres]"),
        (_LIVE, "test_sweep_reclaims_the_shared_row_forget_left"),
        (_LIVE, "test_sweep_reclaims_a_read_that_waited_for_the_forget_itself"),
        (_LIVE, "test_sweep_keeps_a_session_committers_shared_row"),
        (_LIVE, "test_a_mark_goes_at_its_horizon_unless_the_agent_still_holds_what_it_guards[young]"),
        (_LIVE, "test_a_mark_goes_at_its_horizon_unless_the_agent_still_holds_what_it_guards[at-the-horizon]"),
        (_LIVE, "test_a_mark_goes_at_its_horizon_unless_the_agent_still_holds_what_it_guards[only-an-invalid-copy]"),
        (_LIVE, "test_a_mark_goes_at_its_horizon_unless_the_agent_still_holds_what_it_guards[still-reading]"),
        (_LIVE, "test_a_mark_goes_at_its_horizon_unless_the_agent_still_holds_what_it_guards[mid-transition]"),
        (_LIVE, "test_a_mark_goes_at_its_horizon_unless_the_agent_still_holds_what_it_guards[granted-by-the-horizon]"),
        (_LIVE, "test_a_mark_goes_at_its_horizon_unless_the_agent_still_holds_what_it_guards[modified-by-the-horizon]"),
        (_LIVE, "test_a_mark_goes_at_its_horizon_unless_the_agent_still_holds_what_it_guards[granted-after-it]"),
        (_LIVE, "test_a_mark_goes_at_its_horizon_unless_the_agent_still_holds_what_it_guards[no-grant-time]"),
        (_LIVE, "test_a_write_grant_taken_just_after_the_forget_is_ended_once_a_peer_makes_it_a_read"),
        (_LIVE, "test_a_forgotten_identity_used_again_loses_each_read_at_the_next_sweep"),
        (_LIVE, "test_a_mark_and_the_reads_it_ends_belong_to_one_tenant"),
        (_LIVE, "test_forgetting_twice_keeps_the_later_stamp"),
        (_LIVE, "test_a_refused_forget_leaves_no_mark_and_a_heartbeat_does_not_clear_one"),
        (_LIVE, "test_the_operator_view_and_the_sweeps_log_are_on_the_stores_clock[host-behind]"),
        (_LIVE, "test_the_operator_view_and_the_sweeps_log_are_on_the_stores_clock[host-ahead]"),
        (_LIVE, "test_the_hooks_and_the_detection_pass_judge_a_write_in_flight_by_the_stores_clock[host-behind]"),
        (_LIVE, "test_the_hooks_and_the_detection_pass_judge_a_write_in_flight_by_the_stores_clock[host-ahead]"),
        (_PAR, "test_no_callers_clock_decides_who_is_alive_on_postgres"),
        (_PAR, "test_a_basis_compared_in_an_earlier_call_is_caught_on_postgres"),
        (_PAR, "test_an_exclusive_holder_refuses_an_opted_in_writer_and_nothing_changes[postgres]"),
        (_PAR, "test_a_modified_holder_refuses_and_stays_modified[postgres]"),
        (_PAR, "test_shared_readers_are_not_holders[postgres]"),
        (_PAR, "test_a_holders_own_repeat_is_admitted[postgres]"),
        (_PAR, "test_sibling_subagents_refuse_each_other[postgres]"),
        (_PAR, "test_a_subagent_is_refused_on_a_file_its_parent_holds[postgres]"),
        (_PAR, "test_a_parent_is_refused_on_a_file_its_subagent_holds[postgres]"),
        (_PAR, "test_the_giver_fence_answers_before_the_holder_check[postgres]"),
        (_PAR, "test_a_refused_bystander_leaves_the_records_label_alone[postgres]"),
        (_PAR, "test_a_bystander_on_an_unheld_pending_record_is_admitted_and_overtakes[postgres]"),
        (_PAR, "test_an_ordinary_write_still_displaces_a_holder[postgres]"),
        (_PAR, "test_two_opted_in_writers_held_together_end_with_one_grant[postgres]"),
        (_PAR, "test_the_givers_pessimistic_acquire_is_refused_and_leaves_the_successor_alone[postgres]"),
        (_PAR, "test_after_a_bystanders_acquire_a_withdraw_or_decline_still_lifts_the_fence[postgres-withdraw]"),
        (_PAR, "test_after_a_bystanders_acquire_a_withdraw_or_decline_still_lifts_the_fence[postgres-decline]"),
        (_PAR, "test_an_accept_after_a_bystanders_acquire_answers_overtaken[postgres]"),
        (_PAR, "test_the_successors_acquire_completes_the_record_and_a_read_does_not[postgres]"),
        (_PAR, "test_the_successors_acquire_after_an_overtake_completes_the_record[postgres]"),
        (_PAR, "test_a_plain_write_from_another_session_inside_the_window_is_refused_and_changes_nothing[postgres]"),
        (_PAR, "test_the_committers_own_plain_write_is_admitted_whichever_of_its_agents_sends_it[postgres]"),
        (_PAR, "test_a_write_refused_by_another_holder_leaves_an_expired_mark_for_the_next_admit[postgres]"),
        (_PAR, "test_a_probe_taken_after_the_bytes_land_admits_and_clears_the_mark[postgres]"),
        (_PAR, "test_a_write_with_no_probe_is_never_refused[postgres]"),
        (_PAR, "test_a_write_ends_as_it_does_on_the_in_memory_registry[postgres-any]"),
        (_PAR, "test_a_write_ends_as_it_does_on_the_in_memory_registry[postgres-free-only]"),
        (_PAR, "test_a_commit_ends_as_it_does_on_the_in_memory_registry[postgres]"),
        (_PAR, "test_fence_admits_absent_read_generation_beside_a_named_epoch[postgres]"),
        (_PAR, "test_local_write_without_epoch_token_is_admitted[postgres-None]"),
        (_PAR, "test_local_write_without_epoch_token_is_admitted[postgres-EpochClaim(token=None, required=False)]"),
        (_SEL, "test_a_pinned_start_after_the_upgrade_serves_a_grant_and_settles_a_key_from_before_it"),
        (_SEL, "test_a_pinned_start_serves_once_its_version_1_store_is_upgraded"),
        (_PROV, "test_the_upgrade_refuses_a_store_or_role_it_was_not_rendered_for[a-missing-table]"),
        (_PROV, "test_the_upgrade_refuses_a_store_or_role_it_was_not_rendered_for[a-missing-table-at-version-2]"),
        (_PROV, "test_the_scripts_names_resolve_in_pg_catalog_whatever_the_sessions_path[provisioning]"),
        (_PROV, "test_the_scripts_names_resolve_in_pg_catalog_whatever_the_sessions_path[from-version-1]"),
        (_PROV, "test_the_scripts_names_resolve_in_pg_catalog_whatever_the_sessions_path[from-version-2]"),
        (_PAIR, "test_the_second_root_joins_the_tenant_and_a_copied_pin_is_refused"),
        (_PAIR, "test_one_commit_wins_and_the_other_is_told_version_mismatch"),
        (_PAIR, "test_the_shipped_client_is_told_the_same"),
        (_PAIR, "test_negative_control_loses_a_write_without_the_version_check"),
        (_PAIR, "test_a_stopped_writers_late_commits_are_refused"),
        (_PAIR, "test_an_old_epochs_late_commits_are_refused"),
        (_PAIR, "test_negative_control_lets_a_stopped_writer_in_without_the_generation_check"),
        (_PAIR, "test_negative_control_lets_an_old_epoch_in_without_the_epoch_check"),
        (_PAIR, "test_a_killed_writers_grants_are_taken_back_by_the_other_coordinator"),
        (_PAIR, "test_no_live_grant_ends_early_and_no_dead_one_stays_with_the_clocks_apart[the-second-ahead]"),
        (_PAIR, "test_no_live_grant_ends_early_and_no_dead_one_stays_with_the_clocks_apart[the-second-behind]"),
        (_PAIR, "test_negative_control_keeps_a_dead_grant_when_nobody_looks_for_silent_holders"),
        (_PAIR, "test_negative_control_ends_a_live_grant_early_and_keeps_a_dead_one_by_the_senders_clock"),
        (_PAIR, "test_a_commit_whose_answer_is_lost_is_still_told_as_a_win"),
        (_PAIR, "test_negative_control_refuses_a_commit_that_landed_when_the_look_up_forgets_it"),
        # The coordinator epoch.
        (_EPOCH, "test_the_first_bind_starts_the_epoch_at_the_stores_clock"),
        (_EPOCH, "test_two_first_binds_at_once_start_one_epoch"),
        (_EPOCH, "test_an_advance_changes_nothing_but_the_number_and_its_record"),
        (_EPOCH, "test_the_store_refuses_a_bad_reason_and_keeps_the_number[blank]"),
        (_EPOCH, "test_the_store_refuses_a_bad_reason_and_keeps_the_number[501-characters]"),
        (_EPOCH, "test_every_advance_raises_the_epoch_and_leaves_its_record"),
        (_EPOCH, "test_two_advances_at_once_give_two_numbers"),
        (_EPOCH, "test_an_advance_is_seen_when_it_commits_and_no_read_waits_for_it"),
        (_EPOCH, "test_a_session_carries_an_epoch_another_registry_advanced"),
        (_EPOCH, "test_a_reconnect_and_a_new_process_keep_the_epoch"),
        (_EPOCH, "test_a_store_that_lost_its_epoch_is_refused_and_a_fresh_bind_starts_it_again"),
        (_EPOCH, "test_a_store_put_back_is_refused_until_it_is_advanced"),
        (_EPOCH, "test_one_advance_after_a_restore_is_above_every_number_given_out_since"),
        (_EPOCH, "test_a_burst_of_advances_outruns_the_clock_so_one_after_a_restore_can_fall_short"),
        (_EPOCH, "test_an_advance_waits_for_its_commit_to_be_durable_whatever_the_session_asks"),
        (_EPOCH, "test_a_row_carries_the_epoch_of_its_own_moment"),
        (_EPOCH, "test_two_calls_in_its_place_give_the_old_version_the_new_epoch"),
        (_EPOCH, "test_a_row_reads_the_epoch_another_registry_advanced"),
        (_EPOCH, "test_the_one_statement_rests_on_these_two_settings_of_the_store"),
        (_SEL, "test_a_restarted_coordinator_answers_the_epoch_the_store_was_advanced_to"),
        (_SEL, "test_a_postgres_backed_edit_whose_commit_was_cut_off_is_recorded_when_it_is_reported_again[warn]"),
        (_SEL, "test_a_postgres_backed_edit_whose_commit_was_cut_off_is_recorded_when_it_is_reported_again[strict]"),
        # The upgrade from version 3.
        (_PROV, "test_the_upgrade_keeps_every_row_and_matches_a_fresh_store[from-version-3]"),
        (_PROV, "test_a_failure_anywhere_in_the_upgrade_leaves_the_store_as_it_was[from-version-3]"),
        (_PROV, "test_two_concurrent_upgrades_both_end_at_the_current_version[from-version-3]"),
        (_PROV, "test_the_upgrade_runs_for_the_owner_when_no_other_role_is_granted[from-version-3]"),
        (_PROV, "test_the_upgrade_runs_as_the_schema_owner_and_refuses_any_other_role[from-version-3]"),
        (_PROV, "test_the_scripts_names_resolve_in_pg_catalog_whatever_the_sessions_path[from-version-3]"),
        (
            _PROV,
            "test_the_upgrade_refuses_a_default_privilege_that_widens_the_new_objects"
            "[select-on-tables-from-version-3]",
        ),
        (
            _PROV,
            "test_the_upgrade_refuses_a_default_privilege_that_widens_the_new_objects"
            "[select-to-the-role-from-version-3]",
        ),
        (
            _PROV,
            "test_the_upgrade_refuses_a_default_privilege_that_widens_the_new_objects"
            "[execute-on-functions-from-version-3]",
        ),
        (
            _PROV,
            "test_the_upgrade_refuses_a_store_or_role_it_was_not_rendered_for"
            "[version-4s-table-at-version-3]",
        ),
        (
            _PROV,
            "test_the_upgrade_refuses_a_store_or_role_it_was_not_rendered_for"
            "[a-missing-table-at-version-3]",
        ),
        (_REG, "test_bind_refuses_an_older_store_naming_the_upgrade_then_binds_after_it[from-version-3]"),
        (_REG, "test_an_upgrade_keeps_the_stores_incarnation_id[from-version-3]"),
        (_REG, "test_a_commit_under_a_grant_neither_sees_nor_ends_what_another_tenant_holds"),
        # The upgrade from version 4, and the calls of an earlier version after it.
        (_PROV, "test_the_upgrade_keeps_every_row_and_matches_a_fresh_store[from-version-4]"),
        (_PROV, "test_a_failure_anywhere_in_the_upgrade_leaves_the_store_as_it_was[from-version-4]"),
        (_PROV, "test_two_concurrent_upgrades_both_end_at_the_current_version[from-version-4]"),
        (_PROV, "test_the_upgrade_runs_for_the_owner_when_no_other_role_is_granted[from-version-4]"),
        (_PROV, "test_the_upgrade_runs_as_the_schema_owner_and_refuses_any_other_role[from-version-4]"),
        (_PROV, "test_the_scripts_names_resolve_in_pg_catalog_whatever_the_sessions_path[from-version-4]"),
        (
            _PROV,
            "test_the_upgrade_refuses_a_default_privilege_that_widens_the_new_objects"
            "[execute-on-functions-from-version-4]",
        ),
        (_PROV, "test_the_upgrade_refuses_a_store_or_role_it_was_not_rendered_for[a-missing-table-at-version-4]"),
        (_REG, "test_bind_refuses_an_older_store_naming_the_upgrade_then_binds_after_it[from-version-4]"),
        (_REG, "test_an_upgrade_keeps_the_stores_incarnation_id[from-version-4]"),
        (_PROV, "test_a_second_role_commits_again_once_the_upgrade_has_run_for_it"),
        (_PROV, "test_a_commit_as_an_earlier_version_sends_it_lands_nothing_after_the_upgrade[from-version-2]"),
        (_PROV, "test_a_commit_as_an_earlier_version_sends_it_lands_nothing_after_the_upgrade[from-version-4]"),
        # The coordinator epoch a commit names, compared by the store.
        (_COMPARE, "test_a_commit_that_names_a_number_from_before_an_advance_is_refused[commit_cas]"),
        (_COMPARE, "test_a_commit_that_names_a_number_from_before_an_advance_is_refused[commit_cas_if_basis]"),
        (_COMPARE, "test_a_commit_that_names_a_number_from_before_an_advance_is_refused[commit_all]"),
        (_COMPARE, "test_a_commit_that_names_a_number_from_before_an_advance_is_refused[commit_held]"),
        (_COMPARE, "test_a_commit_that_names_none_is_refused_only_where_one_is_required[commit_cas]"),
        (_COMPARE, "test_a_commit_that_names_none_is_refused_only_where_one_is_required[commit_cas_if_basis]"),
        (_COMPARE, "test_a_commit_that_names_none_is_refused_only_where_one_is_required[commit_all]"),
        (_COMPARE, "test_a_commit_that_names_none_is_refused_only_where_one_is_required[commit_held]"),
        (_COMPARE, "test_the_store_itself_takes_a_missing_word_as_required"),
        (_COMPARE, "test_a_number_the_store_cannot_have_given_out_is_no_old_one[commit_cas]"),
        (_COMPARE, "test_a_number_the_store_cannot_have_given_out_is_no_old_one[commit_cas_if_basis]"),
        (_COMPARE, "test_a_number_the_store_cannot_have_given_out_is_no_old_one[commit_all]"),
        (_COMPARE, "test_a_number_the_store_cannot_have_given_out_is_no_old_one[commit_held]"),
        (_COMPARE, "test_a_number_is_compared_as_a_number"),
        (_COMPARE, "test_every_other_check_comes_before_the_epoch[old-commit_cas]"),
        (_COMPARE, "test_every_other_check_comes_before_the_epoch[old-commit_cas_if_basis]"),
        (_COMPARE, "test_every_other_check_comes_before_the_epoch[old-commit_all]"),
        (_COMPARE, "test_every_other_check_comes_before_the_epoch[old-commit_held]"),
        (_COMPARE, "test_every_other_check_comes_before_the_epoch[none-commit_cas]"),
        (_COMPARE, "test_every_other_check_comes_before_the_epoch[none-commit_cas_if_basis]"),
        (_COMPARE, "test_every_other_check_comes_before_the_epoch[none-commit_all]"),
        (_COMPARE, "test_every_other_check_comes_before_the_epoch[none-commit_held]"),
        (_COMPARE, "test_every_other_check_comes_before_the_epoch[never-given-out-commit_cas]"),
        (_COMPARE, "test_every_other_check_comes_before_the_epoch[never-given-out-commit_cas_if_basis]"),
        (_COMPARE, "test_every_other_check_comes_before_the_epoch[never-given-out-commit_all]"),
        (_COMPARE, "test_every_other_check_comes_before_the_epoch[never-given-out-commit_held]"),
        (_COMPARE, "test_a_batch_is_judged_against_one_number_after_every_members_own_checks"),
        (_COMPARE, "test_a_tenant_without_a_number_takes_no_commit_that_names_or_needs_one[commit_cas]"),
        (_COMPARE, "test_a_tenant_without_a_number_takes_no_commit_that_names_or_needs_one[commit_cas_if_basis]"),
        (_COMPARE, "test_a_tenant_without_a_number_takes_no_commit_that_names_or_needs_one[commit_all]"),
        (_COMPARE, "test_a_tenant_without_a_number_takes_no_commit_that_names_or_needs_one[commit_held]"),
        (_COMPARE, "test_a_commit_behind_an_advance_in_flight_waits_and_is_refused[commit_cas]"),
        (_COMPARE, "test_a_commit_behind_an_advance_in_flight_waits_and_is_refused[commit_cas_if_basis]"),
        (_COMPARE, "test_a_commit_behind_an_advance_in_flight_waits_and_is_refused[commit_all]"),
        (_COMPARE, "test_a_commit_behind_an_advance_in_flight_waits_and_is_refused[commit_held]"),
        (_COMPARE, "test_an_advance_behind_a_commit_in_flight_waits_and_comes_after_it[commit_cas]"),
        (_COMPARE, "test_an_advance_behind_a_commit_in_flight_waits_and_comes_after_it[commit_cas_if_basis]"),
        (_COMPARE, "test_an_advance_behind_a_commit_in_flight_waits_and_comes_after_it[commit_all]"),
        (_COMPARE, "test_an_advance_behind_a_commit_in_flight_waits_and_comes_after_it[commit_held]"),
        (_COMPARE, "test_an_advance_of_an_upgraded_store_waits_for_a_commit_too"),
        (_COMPARE, "test_a_commit_that_names_none_does_not_wait_for_an_advance[commit_cas]"),
        (_COMPARE, "test_a_commit_that_names_none_does_not_wait_for_an_advance[commit_cas_if_basis]"),
        (_COMPARE, "test_a_commit_that_names_none_does_not_wait_for_an_advance[commit_all]"),
        (_COMPARE, "test_a_commit_that_names_none_does_not_wait_for_an_advance[commit_held]"),
        (_COMPARE, "test_an_advance_of_another_tenant_is_not_waited_for"),
        (_COMPARE, "test_a_store_without_the_check_lands_what_it_refuses[commit_cas]"),
        (_COMPARE, "test_a_store_without_the_check_lands_what_it_refuses[commit_cas_if_basis]"),
        (_COMPARE, "test_a_store_without_the_check_lands_what_it_refuses[commit_all]"),
        (_COMPARE, "test_a_store_without_the_check_lands_what_it_refuses[commit_held]"),
        (_COMPARE, "test_a_member_that_must_be_new_sees_the_content_another_coordinator_records"),
        (_COMPARE, "test_first_content_is_not_recorded_over_a_batch_that_lands_it_new"),
        (_PAR, "test_a_member_that_must_be_new_is_refused_once_it_has_recorded_content[postgres]"),
        # The operator's command on a real store.
        (_EPOCH, "test_the_command_advances_the_pinned_tenant_while_its_coordinator_serves"),
        (_EPOCH, "test_the_command_advances_nothing_in_a_store_the_workspace_is_not_pinned_to"),
        (_EPOCH, "test_a_command_held_up_by_an_open_advance_says_so_and_its_query_names_the_holder"),
        # A restore's registration under the number its status call answered.
        (_COMPARE, "test_a_restore_from_before_an_advance_registers_nothing"),
        (_COMPARE, "test_the_stores_commit_refuses_a_restore_that_an_advance_overtakes"),
        # A sweep that ends a write grant, against the holder's own commit.
        (_BUMP, "test_a_call_that_waited_sees_all_that_the_first_one_did[commit_cas-commit]"),
        (_BUMP, "test_a_call_that_waited_sees_all_that_the_first_one_did[commit_cas-commit-naming-the-epoch]"),
        (_BUMP, "test_a_call_that_waited_sees_all_that_the_first_one_did[commit_cas-reclaim]"),
        (_BUMP, "test_a_call_that_waited_sees_all_that_the_first_one_did[commit_cas_if_basis-commit]"),
        (_BUMP, "test_a_call_that_waited_sees_all_that_the_first_one_did[commit_cas_if_basis-commit-naming-the-epoch]"),
        (_BUMP, "test_a_call_that_waited_sees_all_that_the_first_one_did[commit_cas_if_basis-reclaim]"),
        (_BUMP, "test_a_call_that_waited_sees_all_that_the_first_one_did[commit_all-commit]"),
        (_BUMP, "test_a_call_that_waited_sees_all_that_the_first_one_did[commit_all-commit-naming-the-epoch]"),
        (_BUMP, "test_a_call_that_waited_sees_all_that_the_first_one_did[commit_all-reclaim]"),
        (_BUMP, "test_a_call_that_waited_sees_all_that_the_first_one_did[commit_held-commit]"),
        (_BUMP, "test_a_call_that_waited_sees_all_that_the_first_one_did[commit_held-commit-naming-the-epoch]"),
        (_BUMP, "test_a_call_that_waited_sees_all_that_the_first_one_did[commit_held-reclaim]"),
        (_BUMP, "test_bump_vs_arbitration_two_serialisations_only[commit_cas]"),
        (_BUMP, "test_bump_vs_arbitration_two_serialisations_only[commit_cas_if_basis]"),
        (_BUMP, "test_bump_vs_arbitration_two_serialisations_only[commit_all]"),
        (_BUMP, "test_bump_vs_arbitration_two_serialisations_only[commit_held]"),
        (_BUMP, "test_mutant_unserialised_bump_admits_zombie[commit_cas]"),
        (_BUMP, "test_mutant_unserialised_bump_admits_zombie[commit_cas_if_basis]"),
        (_BUMP, "test_mutant_unserialised_bump_admits_zombie[commit_all]"),
        (_BUMP, "test_mutant_unserialised_bump_admits_zombie[commit_held]"),
        (_BUMP, "test_the_forced_race_refutes_a_sweep_that_takes_no_lock[commit_cas]"),
        (_BUMP, "test_the_forced_race_refutes_a_sweep_that_takes_no_lock[commit_cas_if_basis]"),
        (_BUMP, "test_the_forced_race_refutes_a_sweep_that_takes_no_lock[commit_all]"),
        (_BUMP, "test_the_forced_race_refutes_a_sweep_that_takes_no_lock[commit_held]"),
        (_BUMP, "test_pair_untearable_under_race"),
        # a commit whose answer from the store is lost
        (_LOST, "test_a_commit_that_landed_cannot_be_cancelled[commit_cas]"),
        (_LOST, "test_a_commit_that_landed_cannot_be_cancelled[commit_cas_if_basis]"),
        (_LOST, "test_a_commit_that_landed_cannot_be_cancelled[commit_all]"),
        (_LOST, "test_a_commit_that_landed_cannot_be_cancelled[commit_held]"),
        (_LOST, "test_a_cancelled_commit_never_lands[commit_cas]"),
        (_LOST, "test_a_cancelled_commit_never_lands[commit_cas_if_basis]"),
        (_LOST, "test_a_cancelled_commit_never_lands[commit_all]"),
        (_LOST, "test_a_cancelled_commit_never_lands[commit_held]"),
        (_LOST, "test_a_commit_and_its_cancel_agree_on_what_happened[commit_cas]"),
        (_LOST, "test_a_commit_and_its_cancel_agree_on_what_happened[commit_cas_if_basis]"),
        (_LOST, "test_a_commit_and_its_cancel_agree_on_what_happened[commit_all]"),
        (_LOST, "test_a_commit_and_its_cancel_agree_on_what_happened[commit_held]"),
        (_LOST, "test_a_cancel_waits_for_a_removal_and_leaves_no_token_behind"),
        (_LOST, "test_a_cancel_is_durable_whatever_the_session_asks"),
        (_LOST, "test_a_commit_that_landed_is_a_win_when_its_answer_is_lost[commit_cas]"),
        (_LOST, "test_a_commit_that_landed_is_a_win_when_its_answer_is_lost[commit_cas_if_basis]"),
        (_LOST, "test_a_commit_that_landed_is_a_win_when_its_answer_is_lost[commit_all]"),
        (_LOST, "test_a_commit_that_landed_is_a_win_when_its_answer_is_lost[commit_held]"),
        (_LOST, "test_landed_then_peer_wrote_on_top[commit_cas]"),
        (_LOST, "test_landed_then_peer_wrote_on_top[commit_cas_if_basis]"),
        (_LOST, "test_landed_then_peer_wrote_on_top[commit_all]"),
        (_LOST, "test_landed_then_peer_wrote_on_top[commit_held]"),
        (_LOST, "test_a_commit_that_landed_is_a_win_after_its_grant_ended[reclaim_heartbeat]"),
        (_LOST, "test_a_commit_that_landed_is_a_win_after_its_grant_ended[handoff]"),
        (_LOST, "test_a_commit_that_never_arrived_is_sent_again_and_wins[commit_cas]"),
        (_LOST, "test_a_commit_that_never_arrived_is_sent_again_and_wins[commit_cas_if_basis]"),
        (_LOST, "test_a_commit_that_never_arrived_is_sent_again_and_wins[commit_all]"),
        (_LOST, "test_a_commit_that_never_arrived_is_sent_again_and_wins[commit_held]"),
        (_LOST, "test_lost_race_after_unknown_is_typed_loss[commit_cas-1]"),
        (_LOST, "test_lost_race_after_unknown_is_typed_loss[commit_cas-2]"),
        (_LOST, "test_lost_race_after_unknown_is_typed_loss[commit_cas_if_basis-1]"),
        (_LOST, "test_lost_race_after_unknown_is_typed_loss[commit_cas_if_basis-2]"),
        (_LOST, "test_lost_race_after_unknown_is_typed_loss[commit_all-1]"),
        (_LOST, "test_lost_race_after_unknown_is_typed_loss[commit_all-2]"),
        (_LOST, "test_lost_race_after_unknown_is_typed_loss[commit_held-1]"),
        (_LOST, "test_lost_race_after_unknown_is_typed_loss[commit_held-2]"),
        (_LOST, "test_a_commit_sent_again_names_the_epoch_its_caller_named[commit_cas]"),
        (_LOST, "test_a_commit_sent_again_names_the_epoch_its_caller_named[commit_cas_if_basis]"),
        (_LOST, "test_a_commit_sent_again_names_the_epoch_its_caller_named[commit_all]"),
        (_LOST, "test_a_commit_sent_again_names_the_epoch_its_caller_named[commit_held]"),
        (_LOST, "test_a_basis_that_moved_while_the_answer_was_lost_is_named_in_full"),
        (_LOST, "test_a_batch_whose_answer_was_lost_lands_whole_or_not_at_all"),
        (_LOST, "test_a_win_that_was_lost_says_what_a_win_that_arrived_says[commit_cas]"),
        (_LOST, "test_a_win_that_was_lost_says_what_a_win_that_arrived_says[commit_cas_if_basis]"),
        (_LOST, "test_a_win_that_was_lost_says_what_a_win_that_arrived_says[commit_all]"),
        (_LOST, "test_a_win_that_was_lost_says_what_a_win_that_arrived_says[commit_held]"),
        (_LOST, "test_a_late_win_names_neither_its_committer_nor_a_later_size[commit_cas]"),
        (_LOST, "test_a_late_win_names_neither_its_committer_nor_a_later_size[commit_cas_if_basis]"),
        (_LOST, "test_a_late_win_names_neither_its_committer_nor_a_later_size[commit_all]"),
        (_LOST, "test_a_late_win_names_neither_its_committer_nor_a_later_size[commit_held]"),
        (_LOST, "test_a_commit_that_arrives_after_the_answer_lands_nothing[commit_cas]"),
        (_LOST, "test_a_commit_that_arrives_after_the_answer_lands_nothing[commit_cas_if_basis]"),
        (_LOST, "test_a_commit_that_arrives_after_the_answer_lands_nothing[commit_all]"),
        (_LOST, "test_a_commit_that_arrives_after_the_answer_lands_nothing[commit_held]"),
        (_LOST, "test_a_commit_that_arrives_after_the_next_one_won_lands_nothing[commit_cas]"),
        (_LOST, "test_a_commit_that_arrives_after_the_next_one_won_lands_nothing[commit_cas_if_basis]"),
        (_LOST, "test_a_commit_that_arrives_after_the_next_one_won_lands_nothing[commit_all]"),
        (_LOST, "test_a_commit_that_arrives_after_the_next_one_won_lands_nothing[commit_held]"),
        (_LOST, "test_a_commit_still_waiting_on_the_server_is_cancelled_at_once[commit_cas]"),
        (_LOST, "test_a_commit_still_waiting_on_the_server_is_cancelled_at_once[commit_cas_if_basis]"),
        (_LOST, "test_a_commit_still_waiting_on_the_server_is_cancelled_at_once[commit_all]"),
        (_LOST, "test_a_commit_still_waiting_on_the_server_is_cancelled_at_once[commit_held]"),
        (_LOST, "test_a_commit_about_to_land_is_waited_for[commit_cas]"),
        (_LOST, "test_a_commit_about_to_land_is_waited_for[commit_cas_if_basis]"),
        (_LOST, "test_a_commit_about_to_land_is_waited_for[commit_all]"),
        (_LOST, "test_a_commit_about_to_land_is_waited_for[commit_held]"),
        (_LOST, "test_another_call_waits_until_the_lost_commit_is_decided"),
        (_LOST, "test_every_answer_on_the_way_may_be_lost[commit_cas]"),
        (_LOST, "test_every_answer_on_the_way_may_be_lost[commit_cas_if_basis]"),
        (_LOST, "test_every_answer_on_the_way_may_be_lost[commit_all]"),
        (_LOST, "test_every_answer_on_the_way_may_be_lost[commit_held]"),
        (_LOST, "test_a_commit_refused_as_cancelled_on_a_live_link_says_that_nothing_landed"),
        (_LOST, "test_reread_failure_surfaces_typed_unavailable_not_deny_not_spin[commit_cas]"),
        (_LOST, "test_reread_failure_surfaces_typed_unavailable_not_deny_not_spin[commit_cas_if_basis]"),
        (_LOST, "test_reread_failure_surfaces_typed_unavailable_not_deny_not_spin[commit_all]"),
        (_LOST, "test_reread_failure_surfaces_typed_unavailable_not_deny_not_spin[commit_held]"),
        (_LOST, "test_a_busy_store_is_asked_no_longer_than_the_time_and_one_step"),
        (_LOST, "test_a_commit_cancelled_when_the_time_is_over_is_not_sent_again"),
        (_LOST, "test_the_time_is_counted_from_the_first_lost_answer"),
        (_LOST, "test_a_server_that_accepts_and_says_nothing_is_waited_for_once"),
        (_LOST, "test_a_store_the_registry_does_not_accept_is_not_believed[an-older-epoch]"),
        (_LOST, "test_a_store_the_registry_does_not_accept_is_not_believed[another-store]"),
        (_LOST, "test_a_store_the_registry_does_not_accept_is_not_believed[a-store-without-the-call]"),
        (_LOST, "test_a_file_removed_since_leaves_the_outcome_unknown[commit_cas]"),
        (_LOST, "test_a_file_removed_since_leaves_the_outcome_unknown[commit_cas_if_basis]"),
        (_LOST, "test_a_file_removed_since_leaves_the_outcome_unknown[commit_all]"),
        (_LOST, "test_a_file_removed_since_leaves_the_outcome_unknown[commit_held]"),
        (_LOST, "test_a_batch_of_which_a_file_was_removed_since_leaves_the_outcome_unknown"),
        (_LOST, "test_nothing_is_sent_again_after_the_caller_gave_up[commit_cas]"),
        (_LOST, "test_nothing_is_sent_again_after_the_caller_gave_up[commit_cas_if_basis]"),
        (_LOST, "test_nothing_is_sent_again_after_the_caller_gave_up[commit_all]"),
        (_LOST, "test_nothing_is_sent_again_after_the_caller_gave_up[commit_held]"),
        (_LOST, "test_a_commit_that_landed_is_a_win_after_the_caller_gave_up"),
        (_LOST, "test_a_late_win_does_not_make_the_committer_current_again[commit_cas]"),
        (_LOST, "test_a_late_win_does_not_make_the_committer_current_again[commit_held]"),
        (_PAR, "test_a_commit_is_decided_once_whatever_the_answer_on_postgres"),
        # the coordinator epoch: the kit's scenarios, and clients of a coordinator
        (_PAR, "test_no_commit_misses_an_advance_of_the_coordinator_epoch_on_postgres"),
        (_PAR, "test_a_commit_without_an_epoch_is_refused_where_one_is_required_on_postgres"),
        (_PAR, "test_a_number_the_store_never_gave_out_is_refused_on_postgres"),
        (
            _XPC,
            "test_clients_that_name_the_number_they_were_answered_with_on_postgres"
            "[no_epoch_refusal_without_an_advance]",
        ),
        (
            _XPC,
            "test_clients_that_name_the_number_they_were_answered_with_on_postgres"
            "[refused_after_an_advance_until_read_again]",
        ),
        (
            _XPC,
            "test_clients_that_name_the_number_they_were_answered_with_on_postgres"
            "[a_batch_names_the_number_its_session_began_under]",
        ),
        (_XPC, "test_clients_land_every_commit_while_an_operator_advances_on_postgres"),
        (_XPC, "test_a_denied_read_carries_what_the_next_commit_needs_on_postgres"),
    }
)
LIMITED_ROLE = (_ROW, "test_it_limited_role_cannot_disable_the_trigger")
REAL_S3 = (_TIERS, "test_real_s3_native_cas_conformance")
SCRAM_LOGIN = (_SEL, "test_a_password_file_authenticates_a_scram_login")
ALLOWED_SKIP = {
    LIMITED_ROLE: "CCS_TEST_PG_LIMITED_DSN",
    REAL_S3: "CCS_REAL_S3_BUCKET",
    SCRAM_LOGIN: "CCS_TEST_PG_SCRAM_DSN",
}
SKIP_MESSAGES = {
    LIMITED_ROLE: "set CCS_TEST_PG_LIMITED_DSN (non-owner coherence role) to run this test",
    REAL_S3: "set CCS_REAL_S3_BUCKET (a real, non-Moto bucket) to run the real S3 arm",
    SCRAM_LOGIN: "set CCS_TEST_PG_SCRAM_DSN (owner DSN on a server that asks for SCRAM passwords) to run this test",
}
FOREIGN_WRITE = (_ROW, "test_it_foreign_write_moves_version_agent_cas_fails")
DSN_SKIP = "set CCS_TEST_PG_DSN (owner DSN) to run real Postgres tests"
# The files the real-Postgres job runs; the workflow structure test pins the
# job's command to the same files.
JOB_FILES = (
    "tests/adapters/test_coherent_row.py",
    "tests/conformance/test_cross_process_coordinator.py",
    "tests/conformance/test_pg_epoch.py",
    "tests/conformance/test_pg_epoch_compare.py",
    "tests/conformance/test_pg_fan_in.py",
    "tests/conformance/test_pg_generation_bump_race.py",
    "tests/conformance/test_pg_lost_commit.py",
    "tests/conformance/test_pg_three_leg_negative_controls.py",
    "tests/conformance/test_pg_tier1.py",
    "tests/conformance/test_tier_honesty.py",
    "tests/coordinator/test_postgres_liveness.py",
    "tests/coordinator/test_postgres_provisioning.py",
    "tests/coordinator/test_postgres_registry.py",
    "tests/coordinator/test_registry_parity.py",
    "tests/test_registry_selection.py",
    "tests/two_host/test_one_machine.py",
)

PASSED = ""
FAILURE = '<failure message="assert 1 == 2">E   assert 1 == 2</failure>'
SETUP_ERROR = '<error message="failed on setup with &quot;RuntimeError: boom&quot;">E   RuntimeError</error>'
TEARDOWN_ERROR = '<error message="failed on teardown with &quot;RuntimeError: boom&quot;">E   RuntimeError</error>'
XFAIL = '<skipped type="pytest.xfail" message="known" />'


def _skip(message: str) -> str:
    return f'<skipped type="pytest.skip" message="{message}">tests/x.py:1: {message}</skipped>'


def _untyped_skip(message: str) -> str:
    return f'<skipped message="{message}">tests/x.py:1: {message}</skipped>'


Case = tuple[tuple[str, str], str]


def _healthy() -> list[Case]:
    """Every must-pass test passing and the three allowed skips, as the job's real
    run reports them."""
    passes = [(key, PASSED) for key in sorted(MUST_PASS)]
    return passes + [(key, _skip(SKIP_MESSAGES[key])) for key in sorted(ALLOWED_SKIP)]


def _replace(cases: list[Case], key: tuple[str, str], child: str) -> list[Case]:
    return [(case_key, child if case_key == key else case_child) for case_key, case_child in cases]


def _without(cases: list[Case], key: tuple[str, str]) -> list[Case]:
    return [case for case in cases if case[0] != key]


def _write_report(path: Path, cases: list[Case]) -> Path:
    body = "".join(
        f'<testcase classname="{classname}" name="{name}" time="0.001">{child}</testcase>'
        for (classname, name), child in cases
    )
    path.write_text(
        '<?xml version="1.0" encoding="utf-8"?><testsuites name="pytest tests">'
        f'<testsuite name="pytest" tests="{len(cases)}">{body}</testsuite></testsuites>',
        encoding="utf-8",
    )
    return path


def _import_guard():
    spec = importlib.util.spec_from_file_location("real_postgres_guard", _TOOL_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def guard():
    return _import_guard()


@pytest.fixture
def judge(guard, tmp_path, capsys):
    """Run the guard on a report holding the given cases; return its exit code and printed lines."""

    def run(cases: list[Case]) -> tuple[int, list[str]]:
        report = _write_report(tmp_path / "junit.xml", cases)
        exit_code = guard.main(["--junit-xml", str(report)])
        return exit_code, capsys.readouterr().out.splitlines()

    return run


def _node(key: tuple[str, str]) -> str:
    return f"{key[0]}::{key[1]}"


def test_the_tables_are_the_pinned_literal_copies(guard):
    assert guard.MUST_PASS == MUST_PASS
    assert dict(guard.ALLOWED_SKIP) == ALLOWED_SKIP
    assert len(guard.ALLOWED_SKIP) == 3


def test_every_gated_pass_and_the_expected_skips_pass(judge):
    exit_code, lines = judge(_healthy())
    assert exit_code == 0
    assert lines[0].startswith("PASS")
    assert f"{len(MUST_PASS)} passed" in lines[0]
    assert "3 skipped" in lines[0]


@pytest.mark.parametrize("key", sorted(MUST_PASS))
def test_a_must_pass_test_that_skipped_fails_naming_it(judge, key):
    cases = _replace(_healthy(), key, _skip(DSN_SKIP))
    exit_code, lines = judge(cases)
    assert exit_code == 1
    assert lines[0].startswith("FAIL")
    assert any(_node(key) in line and "skipped" in line and DSN_SKIP in line for line in lines)


@pytest.mark.parametrize(
    ("child", "outcome"),
    [(FAILURE, "failed"), (SETUP_ERROR, "error"), (TEARDOWN_ERROR, "error"), (XFAIL, "xfail")],
    ids=["failure", "setup-error", "teardown-error-after-pass", "xfail"],
)
def test_a_must_pass_test_that_did_not_pass_fails_naming_it(judge, child, outcome):
    cases = _replace(_healthy(), FOREIGN_WRITE, child)
    exit_code, lines = judge(cases)
    assert exit_code == 1
    assert lines[0].startswith("FAIL")
    assert any(_node(FOREIGN_WRITE) in line and outcome in line for line in lines)


def test_a_failure_plus_a_teardown_error_fails_on_both_reports(judge):
    cases = _replace(_healthy(), FOREIGN_WRITE, FAILURE) + [(FOREIGN_WRITE, TEARDOWN_ERROR)]
    exit_code, lines = judge(cases)
    assert exit_code == 1
    assert any(_node(FOREIGN_WRITE) in line and "reported 2 times" in line for line in lines)
    assert any(_node(FOREIGN_WRITE) in line and "failed" in line for line in lines)


def test_a_test_reported_twice_fails_even_when_both_reports_passed(judge):
    cases = _healthy() + [(FOREIGN_WRITE, PASSED)]
    exit_code, lines = judge(cases)
    assert exit_code == 1
    assert any(_node(FOREIGN_WRITE) in line and "reported 2 times" in line for line in lines)


@pytest.mark.parametrize("key", sorted(MUST_PASS | set(ALLOWED_SKIP)))
def test_a_table_entry_missing_from_the_report_fails_naming_it(judge, key):
    exit_code, lines = judge(_without(_healthy(), key))
    assert exit_code == 1
    assert lines[0].startswith("FAIL")
    assert any(_node(key) in line and "missing" in line for line in lines)


@pytest.mark.parametrize("key", sorted(ALLOWED_SKIP))
@pytest.mark.parametrize(
    ("child", "outcome"),
    [
        (PASSED, "passed"),
        (FAILURE, "failed"),
        (_skip("set SOMETHING_ELSE to run this test"), "SOMETHING_ELSE"),
        (_skip("Skipped"), "Skipped"),
    ],
    ids=["passed", "failed", "other-reason", "blank-skip"],
)
def test_an_allowed_skip_that_did_not_skip_for_its_reason_fails_naming_it(judge, key, child, outcome):
    exit_code, lines = judge(_replace(_healthy(), key, child))
    assert exit_code == 1
    assert lines[0].startswith("FAIL")
    assert any(_node(key) in line and outcome in line and ALLOWED_SKIP[key] in line for line in lines)


@pytest.mark.parametrize(
    "child",
    [
        f'<skipped type="pytest.xfail" message="{SKIP_MESSAGES[REAL_S3]}" />',
        _untyped_skip(SKIP_MESSAGES[REAL_S3]),
    ],
    ids=["xfail", "untyped"],
)
def test_an_allowed_skip_with_its_reason_but_not_a_plain_skip_fails(judge, child):
    exit_code, lines = judge(_replace(_healthy(), REAL_S3, child))
    assert exit_code == 1
    assert any(_node(REAL_S3) in line for line in lines[1:])


def test_an_unclassified_test_fails_naming_it(judge):
    newcomer = (_ROW, "test_it_a_new_gated_test")
    exit_code, lines = judge(_healthy() + [(newcomer, PASSED)])
    assert exit_code == 1
    assert any(_node(newcomer) in line and "unclassified" in line for line in lines)


def test_a_module_that_skipped_itself_at_collection_fails_as_unclassified(judge):
    module = ("", "tests.adapters.test_coherent_row")
    cases = _healthy() + [(module, _untyped_skip("collection skipped"))]
    exit_code, lines = judge(cases)
    assert exit_code == 1
    assert any("tests.adapters.test_coherent_row" in line and "unclassified" in line for line in lines)


def test_named_tests_are_capped_with_a_count_of_the_rest(guard, judge):
    extras = [((_ROW, f"test_extra_{index:02d}"), PASSED) for index in range(guard.MAX_NAMED + 5)]
    exit_code, lines = judge(_healthy() + extras)
    assert exit_code == 1
    assert sum("test_extra_" in line for line in lines) == guard.MAX_NAMED
    assert any("and 5 more" in line for line in lines)


@pytest.mark.parametrize(
    ("content", "reason"),
    [
        (None, "no JUnit report"),
        ("<testsuites><testsuite>", "unreadable"),
        ('<?xml version="1.0"?><testsuites><testsuite name="pytest" tests="0"/></testsuites>', "no testcases"),
    ],
    ids=["no-file", "unparseable", "zero-testcases"],
)
def test_a_report_that_proves_nothing_cannot_tell(guard, tmp_path, capsys, content, reason):
    report = tmp_path / "junit.xml"
    if content is not None:
        report.write_text(content, encoding="utf-8")
    exit_code = guard.main(["--junit-xml", str(report)])
    lines = capsys.readouterr().out.splitlines()
    assert exit_code == 2
    assert lines[0].startswith("CANNOT TELL")
    assert reason in lines[0]


@pytest.mark.parametrize(
    ("cases", "expected"),
    [
        (_healthy(), 0),
        (_replace(_healthy(), FOREIGN_WRITE, FAILURE), 1),
        (None, 2),
    ],
    ids=["pass", "fail", "cannot-tell"],
)
def test_the_cli_on_a_bare_interpreter_returns_the_same_codes(tmp_path, cases, expected):
    report = tmp_path / "junit.xml"
    if cases is not None:
        _write_report(report, cases)
    # -I -S: no site-packages and no user paths, as on the runner's system python3.
    result = subprocess.run(
        [sys.executable, "-I", "-S", str(_TOOL_PATH), "--junit-xml", str(report)],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert result.returncode == expected, result.stdout + result.stderr
    assert result.stdout.splitlines()[0].split(":")[0] in {"PASS", "FAIL", "CANNOT TELL"}


@pytest.fixture(scope="module")
def report_without_credentials(tmp_path_factory) -> Path:
    """The job's pytest command over its files, run with no ``CCS_*`` variable set.

    Every gated test then skips, and its skip message says which variable it
    waited for: enough to check the guard's tables against the tests that
    exist, without a database or psycopg."""
    report = tmp_path_factory.mktemp("no-credentials") / "junit.xml"
    env = {name: value for name, value in os.environ.items() if not name.startswith("CCS_")}
    cmd = [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-m", "real_substrate", "-n", "0"]
    proc = subprocess.run(
        [*cmd, f"--junitxml={report}", *JOB_FILES],
        cwd=_REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    return report


def test_the_drift_run_covers_the_files_the_job_runs():
    """A file named in the job's pytest step but not here would reach the job with
    its tests unclassified: red there, but never in the default suite."""
    workflow = yaml.safe_load((_REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text())
    steps = workflow["jobs"]["real-postgres"]["steps"]
    (run,) = [step["run"] for step in steps if step.get("name") == "Run the gated tests against Postgres"]
    assert sorted(token for token in run.split() if token.startswith("tests/")) == sorted(JOB_FILES)

def test_the_tables_name_exactly_the_gated_tests_the_job_collects(guard, report_without_credentials):
    keys = [report.key for report in guard.read_reports(report_without_credentials)]
    assert len(keys) == len(set(keys))
    assert set(keys) == guard.MUST_PASS | guard.ALLOWED_SKIP.keys()


def test_each_gated_test_waits_for_the_variable_its_table_expects(guard, report_without_credentials):
    """A must-pass test that skips without the owner DSN needs the database the
    job provides; an allowed skip names the variable the job never sets."""
    for report in guard.read_reports(report_without_credentials):
        expected = guard.ALLOWED_SKIP.get(report.key, "CCS_TEST_PG_DSN")
        assert report.outcome == "skipped", report
        assert expected in report.message, report


def test_the_guard_fails_a_run_without_a_database_naming_each_must_pass_test(
    guard, report_without_credentials, capsys
):
    assert guard.main(["--junit-xml", str(report_without_credentials)]) == 1
    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == f"FAIL: {len(guard.MUST_PASS)} problem(s) with the gated tests"
    named = {line.strip().split(": ")[0] for line in lines[1:]}
    assert named == {f"{classname}::{name}" for classname, name in guard.MUST_PASS}
