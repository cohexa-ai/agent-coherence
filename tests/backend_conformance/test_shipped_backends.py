# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Run the Tier-1 conformance kit over the two SHIPPED registries (plan Unit 5).

SQLite is verified at **Tier-1** (the full R9 tuple under one ``BEGIN IMMEDIATE``
transaction, plus durable restart-survival). The in-memory registry is verified
at its OWN honest declared tier: it passes every MUST-MATCH scenario (it hosts
the whole atomic boundary GIL-atomically under one process) but declares restart
**LOSS** — a fresh instance is a fresh, empty store, which is NOT a Tier-1 / HA
claim. The kit asserts the in-memory arm's declared restart-loss *as declared*,
never as a bug.

The MUST-MATCH vs BACKEND-DEFINED split is expressed in the test parametrization,
mirroring the kit API: the must-match tests take only the ``factory`` fixture and
run the SAME assertion on both arms; the backend-defined test takes the arm's
declared :class:`~ccs.testing.backend_conformance.kit.RestartDeclaration` too, and the
SAME kit function verifies each arm against ITS OWN declaration (sqlite SURVIVES,
in-memory LOST) — never against each other.

Fixtures use isolated ``tmp_path`` databases and close every handle at teardown;
they never bump ``PRAGMA user_version`` (Node-shared, currently v4) and never
write foreign lineage markers.
"""

from __future__ import annotations

from pathlib import Path
from typing import Iterator

import pytest

from ccs.testing.backend_conformance import kit
from ccs.testing.backend_conformance.kit import (
    InMemoryFactory,
    RegistryFactory,
    RestartDeclaration,
    SqliteFactory,
)

# What the kit can say about each arm's stamps across a reopen: an in-memory
# store has nothing to open again.
_REOPEN = {
    "in_memory": kit.ReopenCheck.NOT_APPLICABLE,
    "sqlite": kit.ReopenCheck.STAMPS_KEPT,
}

# Arm id → (factory builder, declared restart disposition). The declaration is
# the arm's HONEST tier statement: sqlite re-homes session_meta/pins durably
# (SURVIVES); in-memory is process-scoped (LOST — NOT a Tier-1/HA claim).
_ARMS = {
    "in_memory": RestartDeclaration.LOST,
    "sqlite": RestartDeclaration.SURVIVES,
}


@pytest.fixture(params=sorted(_ARMS))
def factory(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[RegistryFactory]:
    """A registry factory for one arm. The sqlite arm mints handles over an
    isolated ``tmp_path`` db and closes them all at teardown; the in-memory arm
    holds no OS resource. Every scenario runs against BOTH arms via this fixture's
    parametrization — that is where the MUST-MATCH universality lives."""
    arm: str = request.param
    fac: RegistryFactory = InMemoryFactory() if arm == "in_memory" else SqliteFactory(tmp_path)
    try:
        yield fac
    finally:
        fac.close_all()


@pytest.fixture
def declared_restart(request: pytest.FixtureRequest) -> RestartDeclaration:
    """The DECLARED restart disposition for the current ``factory`` arm — resolved
    from the same parametrization so the backend-defined test verifies each arm
    against its own declaration."""
    # The active ``factory`` param is the arm id carried on the request node.
    arm = request.node.callspec.params["factory"]
    return _ARMS[arm]


# ---------------------------------------------------------------------------
# MUST-MATCH scenarios — the SAME assertion, both arms (identical property).
# ---------------------------------------------------------------------------


def test_cas_arbitration_one_winner(factory: RegistryFactory) -> None:
    kit.assert_cas_arbitration_one_winner(factory)


def test_single_writer_under_contention(factory: RegistryFactory) -> None:
    kit.assert_single_writer_under_contention(factory)


def test_fence_rejects_superseded_read_generation(factory: RegistryFactory) -> None:
    kit.assert_fence_rejects_superseded_read_generation(factory)


def test_peer_fetch_does_not_rearm_superseded_read_generation(factory: RegistryFactory) -> None:
    kit.assert_peer_fetch_does_not_rearm_superseded_read_generation(factory)


def test_epoch_moves_on_voluntary_release(factory: RegistryFactory) -> None:
    kit.assert_epoch_moves_on_voluntary_release(factory)


def test_epoch_moves_on_handoff(factory: RegistryFactory) -> None:
    kit.assert_epoch_moves_on_handoff(factory)


def test_sweep_reclaim_records_its_cause(factory: RegistryFactory) -> None:
    kit.assert_sweep_reclaim_records_its_cause(factory)


def test_version_and_generation_pair_is_untearable(factory: RegistryFactory) -> None:
    kit.assert_version_and_generation_pair_is_untearable(factory)


def test_fence_admits_absent_read_generation(factory: RegistryFactory) -> None:
    kit.assert_fence_admits_absent_read_generation(factory)


def test_commit_cas_refusals_carry_the_generation_pair(factory: RegistryFactory) -> None:
    kit.assert_commit_cas_refusals_carry_the_generation_pair(factory)


def test_commit_all_refusals_carry_each_members_generation_pair(factory: RegistryFactory) -> None:
    kit.assert_commit_all_refusals_carry_each_members_generation_pair(factory)


def test_commit_all_refuses_a_recorded_member_that_must_be_new(factory: RegistryFactory) -> None:
    kit.assert_commit_all_refuses_a_recorded_member_that_must_be_new(factory)


def test_fenced_persist_raise_carries_the_generation_pair(factory: RegistryFactory) -> None:
    kit.assert_fenced_persist_raise_carries_the_generation_pair(factory)


def test_commit_refusal_pairs_come_from_the_decision_snapshot(factory: RegistryFactory) -> None:
    kit.assert_commit_refusal_pairs_come_from_the_decision_snapshot(factory)


def test_fenced_persist_raise_pair_comes_from_the_decision_snapshot(factory: RegistryFactory) -> None:
    kit.assert_fenced_persist_raise_pair_comes_from_the_decision_snapshot(factory)


def test_session_fail_closed_on_foreign_and_reaped(factory: RegistryFactory) -> None:
    kit.assert_session_fail_closed_on_foreign_and_reaped(factory)


def test_forget_agent_forgets_only_an_ended_identity(factory: RegistryFactory) -> None:
    kit.assert_forget_agent_forgets_only_an_ended_identity(factory)


def test_basis_rows_find_rows_by_registration_and_name(factory: RegistryFactory) -> None:
    kit.assert_basis_rows_find_rows_by_registration_and_name(factory)


def test_moved_basis_reports_every_move_and_writes_nothing(factory: RegistryFactory) -> None:
    kit.assert_moved_basis_reports_every_move_and_writes_nothing(factory)


def test_peer_cannot_land_between_basis_compare_and_commit(factory: RegistryFactory) -> None:
    kit.assert_peer_cannot_land_between_basis_compare_and_commit(factory)


def test_capture_never_mixes_a_batch(factory: RegistryFactory) -> None:
    kit.assert_capture_never_mixes_a_batch(factory)


# ---------------------------------------------------------------------------
# R18 — declared liveness source matches the contract + observed behavior.
# ---------------------------------------------------------------------------


def test_declared_liveness_source_matches_contract(factory: RegistryFactory, request: pytest.FixtureRequest) -> None:
    reopened = kit.assert_declared_liveness_source_matches_contract(factory)
    assert reopened is _REOPEN[request.node.callspec.params["factory"]]


# ---------------------------------------------------------------------------
# BACKEND-DEFINED — each arm verified against ITS OWN declared disposition.
# (No cross-arm identity assertion: sqlite SURVIVES, in-memory LOST.)
# ---------------------------------------------------------------------------


def test_declared_restart_survival(
    factory: RegistryFactory, declared_restart: RestartDeclaration
) -> None:
    kit.assert_declared_restart_survival(factory, declared_restart)


def test_these_registries_are_exempt_from_the_epoch_scenarios(factory: RegistryFactory) -> None:
    """Neither compares the coordinator epoch a commit names: it labels each
    store with a value that nothing advances, and has one coordinator, which no
    other can outlive. What would let one in by accident is a declaration, so
    this fails with it, and the three scenarios are owed from then on."""
    registry = factory()
    assert not getattr(registry, "compares_coordinator_epoch", False)
    assert not hasattr(registry, "advance_epoch")
