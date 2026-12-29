# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Many sessions committing to one artifact on the Postgres store at once.

Each session is a process with its own registry, all of them queued at the
artifact's anchor before the first may go on. One commit lands and every other
session gets a typed answer. At the default lock timeout of 1.5 seconds a long
queue can also answer ``CasRetryable``; these tests wait longer, so they say
nothing about how many writers the default settings serve.

The tests need ``CCS_TEST_PG_DSN`` and the ``coherent-row`` extra.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from uuid import UUID

import pytest

from ccs.adapters.claude_code.coordinator_server import session_to_agent_id
from ccs.core.states import MESIState
from ccs.core.types import ConflictDetail
from tests.conformance import _pg_races as races

pytestmark = pytest.mark.real_substrate


@pytest.fixture
def store() -> Iterator[races.RaceStore]:
    with races.race_store() as fresh:
        yield fresh


def _sessions(count: int) -> list[UUID]:
    return [session_to_agent_id(f"session-{number}") for number in range(count)]


def _all_commit_at_once(store: races.RaceStore, artifact: UUID, agents: list[UUID]) -> list[races.Answer]:
    answers = races.race_behind(
        store, races.anchor_of(store, artifact), [races.Commit(artifact, agent) for agent in agents]
    )
    assert len({answer.pid for answer in answers} | {os.getpid()}) == len(agents) + 1
    return answers


@pytest.mark.parametrize("count", [8, 16])
def test_n_sessions_one_artifact_exactly_one_winner(store: races.RaceStore, count: int) -> None:
    """Every session read version 1 and commits off it. One wins version 2.
    Each of the others is told so and leaves two counts behind, its refusal
    and its turn at the anchor. An artifact beside this one does not move."""
    agents = _sessions(count)
    artifact, beside = (store.seed(MESIState.SHARED, agents) for _ in range(2))
    before, untouched = store.rows(artifact), store.rows(beside)

    answers = _all_commit_at_once(store, artifact, agents)

    won = races.assert_one_winner(answers)
    winner, losers = agents[won], agents[:won] + agents[won + 1 :]
    refused = [answer.value for answer in answers if not races.is_win(answer)]
    assert {(answer.reason, answer.current_version) for answer in refused} == {("version_mismatch", 2)}
    landed, invalidated = answers[won].value
    assert (landed.version, landed.content_hash, set(invalidated)) == (2, winner.hex, set(losers))
    rows = store.rows(artifact)
    assert (rows.version, rows.generation, rows.content_hash, rows.writer) == (2, 0, winner.hex, winner)
    assert (rows.won_versions, rows.token_is_current) == ([2], True)
    assert rows.states == {winner: "SHARED", **dict.fromkeys(losers, "INVALID")}
    assert rows.refusals == {(loser, "version_mismatch"): 1 for loser in losers}
    assert rows.anchor_writes == before.anchor_writes + count
    assert store.rows(beside) == untouched


@pytest.mark.parametrize("held", [MESIState.EXCLUSIVE, MESIState.MODIFIED], ids=lambda state: state.name)
def test_fan_in_with_pessimistic_holder_all_losers_other_holder(store: races.RaceStore, held: MESIState) -> None:
    """Seven sessions commit while an eighth, in this process, holds the
    artifact for writing. All seven are refused, and only the counts of their
    refusals and of turns at the anchor move. The round has no winner until
    the holder commits, and that commit wins."""
    holder, *others = _sessions(8)
    artifact = store.seed(held, [holder])
    before = store.rows(artifact)

    answers = _all_commit_at_once(store, artifact, others)

    assert [answer.value for answer in answers] == [ConflictDetail("other_holder", 1)] * 7
    refusals = {(other, "other_holder"): 1 for other in others}
    assert store.rows(artifact) == before._replace(refusals=refusals, anchor_writes=before.anchor_writes + 7)
    with store.registry() as registry:
        landed, invalidated = registry.commit_cas(
            artifact_id=artifact, agent_id=holder, expected_version=1, content="", content_hash="from the holder"
        )
    rows = store.rows(artifact)
    assert (landed.version, rows.version, invalidated) == (2, 2, [])
    assert (rows.content_hash, rows.writer, rows.won_versions) == ("from the holder", holder, [2])
    assert rows.refusals == refusals
