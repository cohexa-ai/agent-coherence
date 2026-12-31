# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The two hosts' own clocks in a run that moves one of them, and the verdict on
each move. Not a test module.

Only the second host's clock is ever moved. The first host's is the store's, and
every other one is compared with it. It is compared itself with the
runner's, by how much time has passed on both.

``_move_clock.py`` holds a clock where it was moved to, and puts it right when
its input ends or its time is up. So nothing that this module fails to do can
leave one wrong for longer than ``_HELD_AT_MOST_SEC``.
"""

from __future__ import annotations

import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass

from tests.two_host._fence import first_missing
from tests.two_host._hosts import Agent, CannotTell, Host, HostFailed, check_time_left
from tests.two_host._race import CANNOT_TELL, PASSED, Verdict, settle

# More than a leg may take.
_HELD_AT_MOST_SEC = 330
# A host shuts itself down at a time of day, and lets nobody in for the five
# minutes before it. So this is what the longest move ahead still leaves room for.
_LEFT_BEFORE_A_MOVE_SEC = 900
_IN_STEP_WITHIN_SEC = 60
_APART_MS = 2_000


@dataclass(frozen=True)
class Moved:
    """One move of the second host's clock.

    ``by_sec``    how far it was to go
    ``ahead_ms``  how far it was ahead of the first host's clock before the move,
                  right after it, and once it was put right
    ``drift_ms``  how far the first host's clock and the runner's came apart since the run began
    ``ended``     what put it right: that it was ``told`` to, or its own ``limit``
    ``exit``      how the helper ended
    ``in_step``   whether the service that keeps the clock then said that it is right
    """

    by_sec: int
    ahead_ms: list[int]
    drift_ms: int
    ended: str
    exit: int
    in_step: bool


def judge_moved(move: Moved) -> Verdict:
    """A clock that was not where it had to be spoils a run. It never refutes one."""
    before, moved, after = move.ahead_ms
    missing = first_missing((
        (abs(before) <= _APART_MS, "the two hosts' clocks were apart before the move"),
        (abs(moved - move.by_sec * 1000) <= _APART_MS, "the clock did not go where it had to"),
        (move.exit == 0, "the helper that moved the clock failed"),
        (abs(after) <= _APART_MS, "the clock was not put right"),
        (move.in_step, "the clock was not kept in step again"),
        (move.drift_ms <= _APART_MS, "the first host's clock did not stay as it was"),
    ))
    return Verdict(CANNOT_TELL, missing) if missing else Verdict(PASSED, "")


class HostClocks:
    """An agent on each host that reads its clock. ``moves`` is every move so far."""

    def __init__(self, hosts: tuple[Host, Host]) -> None:
        self._hosts, self.moves = hosts, []
        self._first, self._second = (Agent(host, "host") for host in hosts)
        self._began = self._read(self._first), time.monotonic()

    @staticmethod
    def _read(agent: Agent) -> float:
        return agent.ask("clock")["clock"]

    def _ahead_ms(self) -> int:
        before = self._read(self._first)
        second = self._read(self._second)
        return round((second - (before + self._read(self._first)) / 2) * 1000)

    def _drift_ms(self) -> int:
        passed, waited = self._read(self._first) - self._began[0], time.monotonic() - self._began[1]
        return round(abs(passed - waited) * 1000)

    @contextmanager
    def moved(self, by: int, limit: float = _HELD_AT_MOST_SEC, ended: str = "told") -> Iterator[None]:
        """The second host's clock ``by`` so many seconds ahead. With ``ended``
        as ``limit`` nobody tells the helper to put it right."""
        check_time_left(self._hosts, _LEFT_BEFORE_A_MOVE_SEC)
        before = self._ahead_ms()
        if abs(before) > _APART_MS:
            raise CannotTell("the two hosts' clocks are apart, so none is moved")
        if not self._second.ask("move", by=by, limit=limit)["moved"]:
            raise HostFailed("host-b: its clock could not be moved")
        ahead = [before, before]
        try:
            ahead[1] = self._ahead_ms()
            yield
        finally:
            done = self._second.ask("put_right", wait=ended == "limit")["exit"]
            ahead.append(self._ahead_ms())
            self.moves.append(Moved(by, ahead, self._drift_ms(), ended, done, self._in_step()))
        # Not above: it would take the place of what a leg has to say.
        settle(judge_moved(self.moves[-1]))

    def _in_step(self) -> bool:
        end = time.monotonic() + _IN_STEP_WITHIN_SEC
        while not (seen := self._second.ask("in_step")["in_step"]) and time.monotonic() < end:
            time.sleep(1)
        return seen

    def close(self) -> None:
        self._second.close()
        self._first.close()
