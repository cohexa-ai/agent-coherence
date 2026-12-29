# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The race helper's own verdicts, without a server.

A race on the shipped Postgres store ends the same way whether its contenders
overlapped or ran one after the other, so no live race would notice a helper
that let go too early. These tests would.
"""

from __future__ import annotations

from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

import pytest

from ccs.core.types import ConflictDetail
from ccs.testing.process_harness import ContenderError, ContenderSpec
from tests.conformance import _pg_races as races

_HOLDER = 100
_BOTH = {"first", "second"}


def _race(done: bool, result: Any = None) -> Any:
    return SimpleNamespace(done=lambda: done, result=lambda: result)


def _seen_in_turn(*looks: set[str]) -> Callable[[], set[str]]:
    """What each look at the server answers, the last one repeated."""
    left = list(looks)
    return lambda: left.pop(0) if len(left) > 1 else left[0]


def test_the_wait_goes_on_until_every_contender_is_seen() -> None:
    looks = _seen_in_turn(set(), {"first"}, _BOTH, {"a look too many"})

    races.require_all_waiting(looks, _BOTH, _race(done=False))

    assert looks() == {"a look too many"}, "it let go before it saw both"


def test_one_contender_of_two_cannot_tell() -> None:
    with pytest.raises(pytest.fail.Exception, match="cannot tell: 1 of 2"):
        races.require_all_waiting(lambda: {"first"}, _BOTH, _race(done=False), within_sec=0.05)


def test_a_race_that_ends_while_the_lock_is_held_is_refuted() -> None:
    with pytest.raises(pytest.fail.Exception, match="refuted: .*both landed"):
        races.require_all_waiting(set, _BOTH, _race(done=True, result="both landed"))


def test_a_race_that_failed_reports_its_own_error() -> None:
    def raises() -> None:
        raise ConnectionError("no such server")

    race = SimpleNamespace(done=lambda: True, result=raises)
    with pytest.raises(ConnectionError, match="no such server"):
        races.require_all_waiting(set, _BOTH, race)


def _meets_the_others(ctx: Any) -> None:
    ctx.barrier_wait()


def _finds_no_server(_: Any) -> None:
    raise ConnectionError("no such server")


def test_a_contender_that_fails_is_reported_ahead_of_those_it_left_waiting() -> None:
    """Its failure breaks the barrier for the others, whatever their order."""
    with pytest.raises(ContenderError, match="no such server"):
        races.run([ContenderSpec(_meets_the_others), ContenderSpec(_finds_no_server)])


@pytest.mark.parametrize(
    ("second_waits_for", "expected"),
    [([_HOLDER], _BOTH), ([1], _BOTH), ([999], {"first"}), ([], {"first"})],
    ids=["on-the-holder", "behind-the-first", "on-another-lock", "on-nobody"],
)
def test_only_a_wait_that_leads_to_the_holder_counts(second_waits_for: list[int], expected: set[str]) -> None:
    second = races.LockWait("second", 2, second_waits_for)
    first = races.LockWait("first", 1, [_HOLDER])

    assert races.waiting_behind([second, first], _HOLDER) == expected


@pytest.mark.parametrize("wins", [0, 2])
def test_one_winner_is_neither_none_nor_two(wins: int) -> None:
    landed, refused = ("artifact", []), ConflictDetail("version_mismatch", 2)
    values = [landed] * wins + [refused] * (3 - wins)

    with pytest.raises(AssertionError, match=f"{wins} of 3 writers were told they won"):
        races.assert_one_winner([races.Answer(1, value) for value in values])


def test_the_winners_place_is_returned() -> None:
    values = [ConflictDetail("version_mismatch", 2), ("artifact", [])]
    assert races.assert_one_winner([races.Answer(1, value) for value in values]) == 1
