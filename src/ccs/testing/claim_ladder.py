# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The machine-checked claim ladder (guarantee-ladder plan U7, R-6/KTD-10).

Every guarantee the project claims is a RUNG: a stable slug, the guarantee
text, the exact claim-phrases it backs (string-pinned; they live in the "What
it guarantees" section of ``docs/guide.md``, which the README links to), and
the pytest node-ids of the tests that would fail without it. The repo-side
meta-test (``tests/conformance/test_claim_ladder.py``) resolves every node-id
at collection time and drift-guards the pins against that section in BOTH
directions — a claim without a proving test, or a proving test naming a rung
nobody claims, fails CI with the rung named.

The registry ships in the package so a foreign consumer of the conformance
kit sees the rungs and guarantee text; the node-id resolution lives in the
repo test tree only, so importing the kit never inherits repo-local test
references.

**There is deliberately NO cross-host rung.** The single-coordinator boundary
is the ladder's ceiling today; the meta-test asserts the absence so a
cross-host claim can only ever be added together with the tests that earn it.
"""

from __future__ import annotations

from dataclasses import dataclass

__all__ = ["CLAIM_LADDER", "ClaimRung"]


@dataclass(frozen=True)
class ClaimRung:
    """One claimed guarantee level.

    - ``rung`` — stable slug (add rungs, never rename one).
    - ``guarantee`` — the claim, in the same honest wording the guide carries.
    - ``readme_pins`` — exact substrings that must appear in the guide's "What
      it guarantees" text (the name dates from when that text was the README);
      each claim-table row lead must be some rung's pin (the two-way drift
      guard).
    - ``proving_tests`` — repo-relative pytest node-ids that would fail if the
      guarantee regressed. Resolved by the repo meta-test, opaque to foreign
      consumers.
    """

    rung: str
    guarantee: str
    readme_pins: tuple[str, ...]
    proving_tests: tuple[str, ...]


CLAIM_LADDER: tuple[ClaimRung, ...] = (
    ClaimRung(
        rung="sequential-single-host",
        guarantee=(
            "Single host, cooperative writers, one coordinator: a sequentially "
            "stale read-then-write is denied fail-closed on managed paths by "
            "CoherentVolume and the MCP swg_write tool (the writer must "
            "re-read), and by the Claude Code hooks only in strict mode; "
            "multi-artifact reads serve from a pinned consistent cut "
            "(no read-skew inside a session); a dead owner's grant is "
            "reclaimed by the heartbeat/TTL sweep so the fleet never blocks "
            "forever."
        ),
        readme_pins=(
            "Stale-read overwrite",
            "Torn multi-artifact read (read-skew)",
            "Dead owner blocks the fleet",
        ),
        proving_tests=(
            "tests/test_coherent_volume_demo.py::test_fixed_denies_stale_write_then_recovers",
            "tests/integration/test_strict_mode.py::test_pre_edit_strict_tracked_stale_denies",
            "tests/test_snapshot_cut_capture.py::TestConsistentCut::"
            "test_peer_commit_between_reads_does_not_taint_cut",
            "tests/test_crash_recovery.py::test_heartbeat_stale_exclusive_is_reclaimed",
        ),
    ),
    ClaimRung(
        rung="concurrent-single-host-occ-fence",
        guarantee=(
            "Concurrent same-key writers on one host: exactly one commit-CAS "
            "winner, the loser gets a typed conflict (never a silent drop); a "
            "sweep-reclaimed zombie's commit is rejected by the "
            "read-generation fence even with the version unmoved; the same "
            "zombie's escaping effect is HELD at the gate() boundary on the "
            "(version, ownership-generation) pair — and so is the effect of "
            "a holder whose grant a peer's write-acquire preempted at an "
            "UNCHANGED pair (no commit, no epoch bump): the gate also "
            "re-checks that the caller's grant still stands at re-validate; "
            "and the REVOKE direction "
            "is pinned too — a peer-issued invalidation minted before a grant "
            "existed is dropped as obsolete against the target's last "
            "observed version, and every revoke-class ending of a write "
            "claim (a sweep reclaim or a release) moves the ownership "
            "epoch, so a voluntary release cannot disarm the fence."
        ),
        readme_pins=(
            "Concurrent lost update",
            "Reclaim-zombie write",
            "Reclaim-zombie effect",
            "Zombie revoke",
        ),
        proving_tests=(
            "tests/test_registry.py::test_commit_cas_version_mismatch_no_mutation",
            "tests/test_fencing.py::test_parity_commit_cas_fence_rejects_superseded_reader",
            "tests/adapters/test_effect_gate_wrapper.py::"
            "test_escaping_effect_held_when_grant_reclaimed_version_unchanged",
            "tests/adapters/test_effect_gate_wrapper.py::"
            "test_escaping_effect_held_when_grant_preempted_at_unchanged_pair",
            "tests/test_zombie_revoke.py::"
            "test_invalidate_rejects_issuer_from_a_superseded_generation",
            "tests/test_zombie_revoke.py::"
            "test_release_by_invalidate_arms_the_fence_like_a_sweep_reclaim",
            "tests/test_self_release_reader.py::"
            "test_a_write_claim_captured_before_the_release_cannot_commit_after_it",
            "tests/backend_conformance/test_shipped_backends.py::"
            "test_epoch_moves_on_voluntary_release",
            "tests/test_zombie_revoke.py::"
            "test_adapter_concurrent_publish_does_not_revoke_a_fresher_grant",
            "tests/test_fetch_peer_leg_fence.py::"
            "test_peer_fetch_does_not_rearm_a_reclaimed_holders_fence",
        ),
    ),
    ClaimRung(
        rung="cross-process-single-host",
        guarantee=(
            "The single-host guarantees hold across OS PROCESS boundaries, "
            "not just threads: racing writers in separate spawned processes "
            "get exactly one winner (substrate CAS and coordinator commit "
            "alike), the zombie fence rejects across processes with the "
            "version unmoved, and an acknowledged sqlite commit survives "
            "SIGKILL of its writer (process-crash durability grade; deeper "
            "grades are declared exemptions)."
        ),
        readme_pins=("plain files shared across processes",),
        proving_tests=(
            "tests/conformance/test_cross_process_substrate.py::"
            "test_two_contenders_native_cas_exactly_one_winner",
            "tests/conformance/test_cross_process_coordinator.py::"
            "test_two_client_processes_racing_commits_exactly_one_wins",
            "tests/conformance/test_cross_process_coordinator.py::"
            "test_zombie_fence_version_unmoved_stale_read_generation",
            "tests/conformance/test_durability_regime.py::"
            "test_sqlite_acknowledged_commit_survives_sigkill",
        ),
    ),
    ClaimRung(
        rung="basis-gate-single-host",
        guarantee=(
            "Single host, cooperative writers, the Python coordinator on its "
            "in-memory and SQLite registries: a commit under a basis "
            "(commit_if_basis, POST /basis/commit) writes its one target only "
            "while every compared input and the target are at the version, "
            "and the registration when one was recorded, that the caller "
            "read. Every input is classified once under the coordinator's "
            "session and registry locks, and every resolved input's version "
            "is compared again inside the registry's own transaction for the "
            "target, so a move that lands between the two is never written "
            "over, and one the registry's compare sees is a hold naming it, "
            "never a version_mismatch refusal; a hold names every moved "
            "input and writes nothing; a "
            "commit the watchdog answered is never reported as having run "
            "nothing; a win writes the target alone; a check's proceed is "
            "true at its one instant only."
        ),
        readme_pins=("Stale-basis commit",),
        proving_tests=(
            "tests/test_basis_gate_service.py::"
            "test_a_move_inside_the_commit_transaction_is_labelled_by_the_classifier",
            "tests/test_basis_gate_service.py::"
            "test_a_target_changed_inside_the_commit_transaction_holds_as_a_basis_move",
            "tests/test_basis_gate_service.py::"
            "test_a_member_registered_again_inside_the_commit_transaction_reads_as_vanished",
            "tests/test_basis_registry.py::test_a_changed_target_is_a_basis_move",
            "tests/test_basis_registry.py::"
            "test_a_moved_basis_writes_nothing_and_counts_no_conflict",
            "tests/test_basis_registry.py::"
            "test_sqlite_compares_the_basis_and_commits_in_one_transaction",
            "tests/backend_conformance/test_shipped_backends.py::"
            "test_peer_cannot_land_between_basis_compare_and_commit[sqlite]",
            "tests/backend_conformance/test_shipped_backends.py::"
            "test_moved_basis_reports_every_move_and_writes_nothing",
            "tests/test_basis_gate_service.py::"
            "test_the_basis_compare_and_the_commit_share_one_outermost_hold",
            "tests/test_basis_gate_service.py::"
            "test_a_peer_forced_between_classification_and_commit_lands_after_it[memory]",
            "tests/test_basis_gate_service.py::"
            "test_a_peer_commit_forced_into_the_check_lands_after_it",
            "tests/test_basis_gate_service.py::"
            "test_two_moved_members_are_both_named_in_request_order",
            "tests/test_basis_gate_service.py::"
            "test_a_resolve_hook_answers_unmanaged_vanished_and_replaced",
            "tests/test_basis_gate_service.py::"
            "test_a_member_registered_again_before_a_resolved_commit_holds_replaced",
            "tests/test_basis_gate_service.py::"
            "test_a_win_moves_only_the_target_and_invalidates_peers_only_on_it",
            "tests/test_basis_gate_http.py::"
            "test_a_commit_abandoned_inside_its_hold_answers_outcome_unknown",
        ),
    ),
)
