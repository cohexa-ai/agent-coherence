# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What the Postgres binding declares about itself, by value.

A declaration is only worth something if a change to it is noticed, so one test
compares the whole record with a literal: a field added, removed or changed
fails there. Others tie a field to the code it describes. None needs a
database.

What only a server can prove shows up here as a skip that names its tests. A
plain ``pytest -q`` leaves those tests out, with ``CCS_TEST_PG_DSN`` set or
not, and says nothing about them.
"""

from __future__ import annotations

import os
import re
import runpy
import subprocess
import sys
from dataclasses import asdict
from pathlib import Path

import pytest

from ccs.coordinator.backend_contract import LivenessSource, Tier
from ccs.coordinator.postgres._connection import _SQL_BIND_CHECK
from ccs.coordinator.postgres.registry import PostgresArtifactRegistry
from ccs.core.substrate import DurabilityRegime
from ccs.testing.process_harness import ProcessRaceHarness
from tests.conformance import _pg_races as races
from tests.test_ci_workflow_structure import REAL_PG_IMAGE

_RECORD = PostgresArtifactRegistry.tier_record

_DECLARED = {
    "tier": Tier.TIER_1,
    "engine": "PostgreSQL",
    "engine_version": "17.12",
    "isolation_level": "READ COMMITTED",
    "locking_discipline": (
        "A commit, and every change of an agent's state on an artifact, first writes the artifact's anchor row and "
        "reads what it decides on in later statements, so such calls on one artifact go one at a time. One of them "
        "locks before it writes: commit_cas_if_basis locks the anchors of its target and its basis, in the order "
        "of their ids, compares, and then commits as commit_cas does. No advisory lock orders a commit or a change "
        "of an agent's state. The store does use them for other calls: to register, resolve or remove a name, to "
        "capture or release a session, for one agent's notices, and for an upgrade of the schema."
    ),
    "granularity": (
        "One artifact of one tenant. A commit that names the version it read decides the artifact's version, its "
        "one writer and its owner generation together, and a refused one moves none of them. commit_all decides "
        "each of its artifacts so, and lands all or none."
    ),
    "leg_order": ("corruption", "version_mismatch", "other_holder", "stale_read_generation"),
    "holder_check": "predicate",
    "holder_check_limit": None,
    "holder_key": (
        "The artifact's agent rows in a writing state, other than the caller's, read after the anchor is written. "
        "The unique one-writer index is built on the same states, so at most one row matches."
    ),
    "time_regime": "clock_authoritative",
    "caller_timed": (
        "effect records",
        "session creation",
        "transfer records",
        "checkpoints",
        "preemption notices",
        "foreign-write detection",
    ),
    "server_nodes_tested": 1,
    "durability_regime": DurabilityRegime.OS_CRASH,
    "durability_facts": ("fsync=on", "synchronous_commit=on", "full_page_writes=on"),
    "post_state_visible_before_durable": (
        ("pg_cancel_backend", None),
        ("pg_terminate_backend, or a client that disconnects", None),
        ("statement_timeout or lock_timeout", None),
        ("a restart of the server", None),
    ),
    "session": {
        "lock_timeout_ms": 1500,
        "statement_timeout_ms": 3500,
        "connect_timeout_s": 5,
        "tcp": (
            ("keepalives", 1),
            ("keepalives_idle", 10),
            ("keepalives_interval", 5),
            ("keepalives_count", 3),
            ("tcp_user_timeout", 5500),
        ),
        "needs_direct_connection": True,
    },
    "throughput": {
        "non_goal": (
            "Commits to one artifact are decided one at a time, each taking its turn on one row in the store. More "
            "writers or coordinators add refused commits, not commits in parallel."
        ),
        "writers": 10,
        "offered_cycles_per_s": (10, 100),
        "cycle_p50_ms": 6,
        "cycle_p99_ms": (47, 127),
        "full_speed_writers": (4, 8, 32, 90),
        "full_speed_cycles_per_s": (650, 830),
        "full_speed_wins_per_s": ((1, 206), (10, 40), (90, 7.5)),
        "neighbour_p99_ms": (53, 90),
        "provisional": True,
        "conditions": (
            (
                "2026-11-22, one PostgreSQL 16.16 server with no standby, on a loaded laptop's virtual machine "
                "with 4 CPUs"
            ),
            (
                "pgbench inside the server's own container: no network, no coordinator, no lock timeout, and not "
                "through this registry"
            ),
            "an earlier commit function; a win also released the grant and added one to a counter",
            "at an offered rate, a cycle's time may count from when it was due and not from when it started",
            "at full speed 1 writer reached 206 cycles a second, 2 reached 459 and 10 reached 494",
            "2 writers won 287 a second at full speed, and had a p99 of 176 ms at 10 cycles a second",
            "the other artifact had 2 writers at 10 cycles a second in all, and 90 writers were beside it",
            (
                "20 seconds a run, and 24 for the 90 writers beside the other artifact, which gave the highest rate; "
                "each p99 rests on 187 to 1983 cycles; one writer's run gave 206 once and 103 once"
            ),
        ),
    },
    "exemptions": (
        (
            "a commit under a write grant, as one step",
            (
                "It is several calls: one writes the new version, others end the readers' copies, and the last "
                "marks its writer. The first refuses a writer whose claim is out of date or whose row is INVALID, "
                "admits one left with a read copy or with no row, and compares no version. If a later call is "
                "refused or its answer is lost, the version has moved. The coordinator tells its clients that the "
                "write may have landed; the registry's own error speaks only for the call that failed."
            ),
        ),
        (
            "session leases",
            (
                "When a session was last heard from is kept in the coordinator's memory. The store keeps its "
                "owner, its start and its pins."
            ),
        ),
        (
            "coordinator_epoch as a rising number",
            (
                "It is the store's id, read when a connection opens. A store provisioned again gets another id, "
                "and ids have no order."
            ),
        ),
        (
            "more than one coordinator on a tenant",
            (
                "Not supported. Each call is decided in the store, and what a coordinator does in several calls is "
                "not. The next two entries are cases a test records; there are others."
            ),
        ),
        (
            "two coordinators on one tenant, each asked for a free file",
            (
                "The holder check and the grant are separate calls, so both can admit a writer. The store keeps "
                "the later grant and refuses the other writer's commit."
            ),
        ),
        (
            "two coordinators on one tenant, one of them handing a file off",
            (
                "The giver check and the grant are separate calls, so the giver can be admitted after its handoff. "
                "Neither side can commit until that grant or the handoff ends."
            ),
        ),
        (
            "another server version",
            "The tests run on the version named here only, and the bind does not check the server's.",
        ),
        (
            "a second database server",
            (
                "The tests run one. Nothing is checked while a server is replaced by another. The bind does not "
                "check that the server it reached takes writes, so a read could be answered by a standby that is "
                "behind."
            ),
        ),
        (
            "a crash of the server's operating system",
            (
                "Not tested. What a commit survives rests on the settings named here, and nothing holds the server "
                "to them. The bind reads fsync and synchronous_commit, not full_page_writes, refuses none, and "
                "warns only when fsync is off. A commit follows the synchronous_commit of its session, which the "
                "server can set to off for a role or a database."
            ),
        ),
        (
            "a commit that is cut off",
            "Whether its result can be read before it is durable was not measured, for any of the ways named here.",
        ),
        (
            "a pooler in front of the server",
            (
                "Not tested. The bind refuses one that drops the timeouts, and does not notice one that moves a "
                "session to another server connection."
            ),
        ),
        (
            "a link that stops answering",
            "The settings are checked, and no test cuts a live link. tcp_user_timeout works on Linux only.",
        ),
    ),
}


def test_tier_declaration_fields_by_value() -> None:
    assert asdict(_RECORD) == _DECLARED
    # The class holds it, so it is read without a store, and it cannot change.
    assert vars(PostgresArtifactRegistry)["tier_record"] is _RECORD
    assert isinstance(hash(_RECORD), int)


def test_the_declared_version_is_the_one_ci_runs() -> None:
    assert re.match(r"postgres:([\d.]+)", REAL_PG_IMAGE).group(1) == _RECORD.engine_version


@pytest.mark.parametrize("function", [races.DECIDE_FUNCTION, "commit_all"])
def test_the_declared_order_of_the_refusals_is_the_shipped_one(function: str) -> None:
    """``commit_all`` decides its members in a copy of its own."""
    answers = re.findall(r"outcome := '(\w+)'", races.shipped_function(function, "ccs_legs"))
    assert answers == [*_RECORD.leg_order, "win"]


def test_the_time_regime_agrees_with_the_liveness_record() -> None:
    assert _RECORD.time_regime == "clock_authoritative"
    assert PostgresArtifactRegistry.liveness_record.source is LivenessSource.BACKEND_SOURCED


def test_nothing_holds_the_server_to_the_declared_durability_facts() -> None:
    """The exemption for a crash says so: the bind reads two of the three, and
    no commit sets ``synchronous_commit`` for itself."""
    declared = {fact.partition("=")[0] for fact in _RECORD.durability_facts}
    assert declared & set(re.findall(r"current_setting\('(\w+)'\)", _SQL_BIND_CHECK)) == {
        "fsync", "synchronous_commit",
    }
    for function in ("commit_cas", "commit_cas_if_basis", "commit_all", "set_artifact_and_content"):
        assert "synchronous_commit" not in races.shipped_function(function, "ccs_legs")


# --- what only a server can prove ---------------------------------------------------------

_REPO_ROOT = Path(__file__).resolve().parents[2]
_RACES = "tests/conformance/test_pg_tier1.py"
_FAN_IN = "tests/conformance/test_pg_fan_in.py"
_LEGS = "tests/conformance/test_pg_three_leg_negative_controls.py"
_REGISTRY = "tests/coordinator/test_postgres_registry.py"
_SHARED = "tests/coordinator/test_registry_parity.py"

_PROVED_ON_A_SERVER = {
    "one-winner-among-processes": (
        f"{_RACES}::test_contenders_are_separate_processes",
        f"{_FAN_IN}::test_n_sessions_one_artifact_exactly_one_winner",
    ),
    "a-holder-refuses-every-other-commit": (
        f"{_FAN_IN}::test_fan_in_with_pessimistic_holder_all_losers_other_holder",
    ),
    "a-grant-lands-during-a-commit": (f"{_RACES}::test_race_phantom_grant_insert_vs_committer",),
    "a-call-that-waited-is-judged-after-the-wait": (
        f"{_RACES}::test_a_call_that_waited_for_a_preemption_is_judged_after_it",
    ),
    "a-basis-is-compared-inside-the-commit": (
        f"{_SHARED}::test_peer_cannot_land_between_basis_compare_and_commit",
        f"{_SHARED}::test_a_basis_compared_in_an_earlier_call_is_caught_on_postgres",
    ),
    "a-reclaimed-writer-is-refused": (f"{_LEGS}::test_real_binding_passes_both_controls",),
    "the-order-of-refusals": (
        f"{_REGISTRY}::test_commit_cas_corruption_outranks_a_holder",
        f"{_REGISTRY}::test_commit_cas_grant_leg_outranks_the_fence",
    ),
    "a-given-up-grant-moves-the-generation": (
        f"{_SHARED}::test_epoch_moves_on_voluntary_release",
        f"{_SHARED}::test_epoch_moves_on_handoff",
    ),
    "a-cancelled-commit-moves-nothing": (
        f"{_RACES}::test_a_commit_cancelled_while_it_waits_for_the_anchor_moves_nothing",
        f"{_RACES}::test_a_commit_cancelled_after_it_wrote_the_anchor_takes_that_write_back",
    ),
    "the-stores-clock-decides-who-is-alive": (
        f"{_SHARED}::test_no_callers_clock_decides_who_is_alive_on_postgres",
    ),
}


def _must_pass() -> set[str]:
    """The tests the Real Postgres job must pass, without their parameters."""
    guard = runpy.run_path(str(_REPO_ROOT / "tools" / "real_postgres_guard.py"))
    return {f"{module.replace('.', '/')}.py::{name.partition('[')[0]}" for module, name in guard["MUST_PASS"]}


@pytest.mark.parametrize(("claim", "tests"), _PROVED_ON_A_SERVER.items(), ids=_PROVED_ON_A_SERVER)
def test_a_claim_only_a_server_proves_is_exempt(claim: str, tests: tuple[str, ...]) -> None:
    """Never passes. It fails when the Real Postgres job does not have to pass
    a test named for the claim, and skips otherwise."""
    unproved = set(tests) - _must_pass()
    assert tests and not unproved, f"the Real Postgres job does not prove {claim}: {sorted(unproved)}"
    harness = ProcessRaceHarness()
    harness.declare_exemption(
        subject=PostgresArtifactRegistry.__name__,
        clause=claim,
        reason=f"not proved here; set CCS_TEST_PG_DSN and run pytest -m real_substrate {' '.join(tests)}",
    )
    pytest.skip(harness.report()[0])


def test_a_plain_run_passes_no_such_claim() -> None:
    """Not with the variable set either, since the default selection leaves
    the live tests out all the same."""
    claims = f"{__file__}::{test_a_claim_only_a_server_proves_is_exempt.__name__}"
    run = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-n", "0", "-p", "no:cacheprovider", "--color=no", claims],
        cwd=_REPO_ROOT,
        env={**os.environ, "CCS_TEST_PG_DSN": "postgresql://unused", "PYTEST_ADDOPTS": ""},
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    assert run.stdout.splitlines()[-1].startswith(f"{len(_PROVED_ON_A_SERVER)} skipped"), run.stdout + run.stderr
