# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A control for each leg of the Postgres store's commit decision.

A commit passes three legs: the expected version is current, no other agent
holds the artifact for writing, and the committer's claim was not reclaimed.
For each leg one race, forced into its harmful order, runs on the shipped store
and on a store whose decision lacks that leg and nothing else. The shipped
store refuses the write; the other admits it, by value. So the refusal comes
from the leg, and a store that lost one would fail here.

The contenders are separate processes on the shipped binding, bound as the
coordinator's own role. The live tests need ``CCS_TEST_PG_DSN`` and the
``coherent-row`` extra; those that read the shipped statement need neither.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Callable, Iterator
from typing import NamedTuple
from uuid import UUID, uuid4

import pytest

from ccs.core.states import MESIState
from ccs.core.types import ConflictDetail
from tests.conformance import _pg_races as races

# The answer each leg gives when it refuses, which no other part of the
# decision gives.
_LEGS = {
    "version": (races.VERSION_LEG, "version_mismatch"),
    "grant": (races.GRANT_LEG, "other_holder"),
    "fence": (races.FENCE_LEG, "stale_read_generation"),
}


def _answers_of(statement: str) -> Counter[str]:
    """Every answer the statement can set, and how often it does."""
    return Counter(re.findall(r"outcome := '(\w+)'", statement))


@pytest.mark.parametrize(("leg", "refusal"), _LEGS.values(), ids=_LEGS)
def test_each_weakened_decision_loses_one_leg_and_nothing_else(leg: str, refusal: str) -> None:
    """The weakened statement can no longer give the leg's refusal and still
    gives every other answer. What is left is the shipped statement, unbroken
    on either side of the leg."""
    shipped = races.shipped_decision("ccs_legs")
    weakened = races.decision_without(leg, "ccs_legs")

    assert _answers_of(shipped) - _answers_of(weakened) == Counter([refusal])
    assert _answers_of(weakened)["win"] == 1 and _answers_of(weakened)["corruption"] == 1
    before, after = shipped.split(leg)
    assert weakened == f"{before}{after}".replace("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION", 1)


def test_a_leg_the_shipped_decision_does_not_have_is_refused() -> None:
    with pytest.raises(ValueError, match="0 times, not once"):
        races.decision_without("    IF false THEN\n", "ccs_legs")


# --- one race per leg ------------------------------------------------------------------


@pytest.fixture
def store() -> Iterator[races.RaceStore]:
    with races.race_store() as fresh:
        yield fresh


class Ended(NamedTuple):
    """How a race ended: each committer's answer, in the order they were
    named, what the store holds, and the agents in it."""

    answers: list[races.Answer]
    rows: races.Rows
    agents: tuple[UUID, ...]


def _two_commits_from_one_version(store: races.RaceStore) -> Ended:
    """Two agents that read version 1 commit off it, both queued at once."""
    agents = (uuid4(), uuid4())
    artifact = store.seed()
    commits = [races.Commit(artifact, agent) for agent in agents]
    answers = races.race_behind(store, races.anchor_of(store, artifact), commits)
    return Ended(answers, store.rows(artifact), agents)


def _a_commit_behind_the_sweep(store: races.RaceStore) -> Ended:
    """A holder with no heartbeat is reclaimed while its commit waits. The
    sweep ends the holder's claim and leaves the version where it was."""
    holder = uuid4()
    artifact = store.seed(MESIState.EXCLUSIVE, [holder])
    sweep = races.Hold(
        f"SELECT {store.roles.schema}.sweep_pair(%s, %s, %s, 600, 600, 3600)",
        (races.TENANT, artifact.hex, holder.hex),
    )
    answers = races.race_behind(store, sweep, [races.Commit(artifact, holder)])
    return Ended(answers, store.rows(artifact), (holder,))


def _a_commit_behind_a_new_grant(store: races.RaceStore) -> Ended:
    """An agent with no row is granted the write while a commit waits."""
    committer, holder = uuid4(), uuid4()
    artifact = store.seed()
    grant = races.write_grant_to(store, artifact, holder)
    answers = races.race_behind(store, grant, [races.Commit(artifact, committer)])
    return Ended(answers, store.rows(artifact), (committer, holder))


# --- what the shipped store does with each -------------------------------------------------


def _one_commit_lands(ended: Ended) -> None:
    won = races.assert_one_winner(ended.answers)
    winner, loser = ended.agents[won], ended.agents[1 - won]
    assert ended.answers[1 - won].value == ConflictDetail("version_mismatch", 2)
    rows = ended.rows
    assert (rows.version, rows.content_hash, rows.writer) == (2, winner.hex, winner)
    assert (rows.states, rows.won_versions, rows.token_is_current) == ({winner: "SHARED"}, [2], True)
    assert rows.refusals == {(loser, "version_mismatch"): 1}


def _the_reclaimed_commit_is_refused(ended: Ended) -> None:
    (holder,), (answer,) = ended.agents, ended.answers
    assert answer.value == ConflictDetail("stale_read_generation", 1, captured_generation=0, owner_generation=1)
    rows = ended.rows
    assert (rows.version, rows.generation, rows.content_hash) == (1, 1, races.SEED_HASH)
    assert (rows.states, rows.won_versions) == ({holder: "INVALID"}, [])
    assert rows.refusals == {(holder, "stale_read_generation"): 1}


def _the_new_holder_keeps_its_grant(ended: Ended) -> None:
    (committer, holder), (answer,) = ended.agents, ended.answers
    assert answer.value == ConflictDetail("other_holder", 1)
    rows = ended.rows
    assert (rows.version, rows.content_hash) == (1, races.SEED_HASH)
    assert (rows.states, rows.won_versions) == ({holder: "EXCLUSIVE"}, [])
    assert rows.refusals == {(committer, "other_holder"): 1}


class Control(NamedTuple):
    """The race that needs a leg, and what the shipped store makes of it."""

    leg: str
    race: Callable[[races.RaceStore], Ended]
    holds: Callable[[Ended], None]


_CONTROLS = {
    "version": Control(races.VERSION_LEG, _two_commits_from_one_version, _one_commit_lands),
    "fence": Control(races.FENCE_LEG, _a_commit_behind_the_sweep, _the_reclaimed_commit_is_refused),
    "grant": Control(races.GRANT_LEG, _a_commit_behind_a_new_grant, _the_new_holder_keeps_its_grant),
}


@pytest.mark.real_substrate
@pytest.mark.parametrize("control", _CONTROLS.values(), ids=_CONTROLS)
def test_real_binding_passes_both_controls(store: races.RaceStore, control: Control) -> None:
    """The shipped store refuses each write, and the refused writer changes
    nothing but the count of its refusal."""
    control.holds(control.race(store))


def _without(leg: str, store: races.RaceStore) -> Ended:
    """The leg's race on a store that lacks it. Only the commit decision
    changed there, and what the shipped store is held to fails."""
    control = _CONTROLS[leg]
    shipped = store.function_bodies()
    races.weaken(store, control.leg)
    weakened = store.function_bodies()
    (changed,) = [name for name in shipped if weakened[name] != shipped[name]]
    assert races.DECIDE_FUNCTION in changed and len(weakened) == len(shipped)
    assert weakened[changed] == shipped[changed].replace(control.leg, "")

    ended = control.race(store)
    with pytest.raises(AssertionError):
        control.holds(ended)
    return ended


@pytest.mark.real_substrate
def test_fence_only_mutant_loses_an_occ_update(store: races.RaceStore) -> None:
    """Without the version leg both commits land, one on top of the other: the
    writer told it won version 2 has its content replaced, and nobody is told."""
    ended = _without("version", store)

    landed = {answer.value[0].version: answer.value[0].content_hash for answer in ended.answers}
    assert set(landed) == {2, 3} and landed[2] != landed[3]
    rows = ended.rows
    assert (rows.version, rows.content_hash, rows.won_versions) == (3, landed[3], [2, 3])
    assert rows.refusals == {}


@pytest.mark.real_substrate
def test_cas_only_mutant_admits_reclaim_zombie(store: races.RaceStore) -> None:
    """Without the fence leg an agent whose claim was reclaimed still commits,
    since a reclaim moves no version."""
    ended = _without("fence", store)

    (holder,), (answer,) = ended.agents, ended.answers
    artifact, invalidated = answer.value
    assert (artifact.version, artifact.content_hash, invalidated) == (2, holder.hex, [])
    rows = ended.rows
    assert (rows.version, rows.generation, rows.writer, rows.won_versions) == (2, 1, holder, [2])
    assert rows.refusals == {}


@pytest.mark.real_substrate
def test_grantless_mutant_commits_over_a_live_grant(store: races.RaceStore) -> None:
    """Without the grant leg a commit lands while another agent holds the
    artifact for writing, and takes that grant away."""
    ended = _without("grant", store)

    (committer, holder), (answer,) = ended.agents, ended.answers
    artifact, invalidated = answer.value
    assert (artifact.version, artifact.content_hash, invalidated) == (2, committer.hex, [holder])
    rows = ended.rows
    assert (rows.version, rows.writer, rows.won_versions) == (2, committer, [2])
    assert (rows.states, rows.refusals) == ({committer: "SHARED", holder: "INVALID"}, {})
