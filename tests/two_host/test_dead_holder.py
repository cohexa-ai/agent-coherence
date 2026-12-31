# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A writer and its coordinator are killed, and the coordinator on another
machine takes the writer's grants back.

The store and one coordinator run on the first machine. The second machine has a
coordinator of its own and both writers. One of them takes two write grants
through its own machine's coordinator, the other one through the first. The test
then ends the first writer and the coordinator beside it with SIGKILL, and
requires:

- The coordinator that is left takes the dead writer's grants back within the
  time that its settings say, with nobody told that anything ended.
- It leaves the live writer's grant alone until the limit that ends every grant.
- A new process that comes back in the dead writer's place, with the session,
  versions and epoch numbers it had, is refused on both commit routes.
- All of that also holds with the clocks far apart: that of the second machine
  two minutes ahead and the first coordinator's two minutes behind, and the
  other way round.
- A writer whose commit landed is told so when the store's answer to its
  coordinator is lost on the way.

It then requires three of these to fail on purpose. A coordinator that never
looks for silent holders keeps the dead writer's grants. A store that stamps a
sign of life with the sender's time, not its own, keeps a dead writer's grant
for too long and ends a live one's too soon. A store that has forgotten
the commit has the writer refused because of its own work.

What this does not show:

- Two coordinators on one tenant are NOT a supported setup.
- No machine is lost. Two processes end and their machine stays up, so its
  kernel closes their connections to the store at once.
- A holder that is stopped and not ended is in ``test_commit_fence.py``. A link
  that stays cut while its holder lives is not run here.
- A silent holder loses its grant after about 6 s here, with at most 0.6 s
  between two sweeps, and any holder after about 18 s. As shipped these are
  600 s, 5 s and 1800 s, so the times seen here are no promise.
- The first machine's own clock is the store's and is never moved. The
  coordinator there reads a wrong clock in its own process only.
- Wall clocks are moved. The one that counts from the start of a machine cannot be.
- The lost answer is one whole answer that a relay on the writer's machine
  reads and never passes on. The relay then closes that connection, and the next
  one works at once.
- The coordinator epoch does not move.

CI never runs it: every test here skips without a second machine. An operator
runs it with ``tools/run_two_host.py dead-holder``, which also judges the run.
``_run.py`` says what the hosts need. This one also needs ``sudo`` without a
password on the second host, ``openssl`` there, and one of the services
``chrony`` and ``systemd-timesyncd``. That host's clock is put right after each
move, also when the run ends or is killed, and after five and a half minutes at
the latest. Only a helper that is itself killed on that host cannot do it: it
has stopped that service, so the clock stays wrong until somebody starts the
service again or restarts the host.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import closing, nullcontext
from typing import Any, NamedTuple

import pytest

from tests.conformance._pg_races import look_up_that_forgets, signs_of_life_in_the_senders_time
from tests.two_host import _dead_holder, _lost_answer, _report
from tests.two_host._clocks import HostClocks
from tests.two_host._dead_holder import LEGS, Killed, Stage
from tests.two_host._hosts import Agent, Hidden, check_time_left
from tests.two_host._lost_answer import CutStage
from tests.two_host._race import REFUTED, Verdict, judge_leg, play_leg, settle
from tests.two_host._run import LEG_SEC, Run, needs_two_machines, store_of
from tests.two_host._setup import Coordinators, Store, changed_functions, execute, mint, provision

pytestmark = needs_two_machines("dead-holder", "a-dead-writers-grant-is-taken-back-from-another-machine")

A_SMALL_MOVE_SEC = 5
ITS_OWN_LIMIT_SEC = 3
Server = tuple[Agent, Hidden]


class Play(NamedTuple):
    """What the report calls a leg. A control has a label too, and may replace
    some of the store's own functions."""

    name: str
    label: str = ""
    instead: dict[str, Callable[[str], str]] = {}

    @property
    def judge(self) -> Callable[[Any], Verdict]:
        return _report.KINDS["dead-holder"].legs[self.name].judge


SENDERS_TIME = Play(
    "senders_time", _report.SENDER_CONTROL, {"record_heartbeat": signs_of_life_in_the_senders_time}
)


@pytest.fixture(scope="module")
def clocks(run: Run) -> Iterator[HostClocks]:
    """Both hosts' clocks, once a small move was undone in both ways. Nothing moves a clock far before that."""
    with closing(HostClocks(run.hosts)) as both:
        with both.moved(A_SMALL_MOVE_SEC):
            pass
        with both.moved(A_SMALL_MOVE_SEC, limit=ITS_OWN_LIMIT_SEC, ended="limit"):
            pass
        yield both


@pytest.fixture(scope="module")
def server(run: Run, clocks: HostClocks) -> Iterator[Server]:
    """The store's server, with certificates that are valid on a host whose clock is behind."""

    def mint_behind(hosts: Any) -> None:
        with clocks.moved(-_dead_holder.APART_SEC):
            mint((hosts[1], hosts[0]))

    with store_of(run, mint_behind) as store:
        yield store


def _fresh(server: Server, play: Play) -> Store:
    """A store of its own for this leg, with the functions that the leg says."""
    owner, store = server[0], provision(*server)
    for statement in play.instead.values():
        execute(owner, statement(store.schema))
    _has_its_functions(owner, store, play)
    return store


def _has_its_functions(owner: Agent, store: Store, play: Play) -> None:
    """Asked again after a leg, once that leg is judged: a host that is gone by
    then must not hide a refuted round."""
    assert changed_functions(owner, store.schema) == set(play.instead)


def _is_refuted(play: Play, rounds: list[Any]) -> bool:
    """A refuted round is the last one of its leg."""
    return play.judge(rounds[-1]).word == REFUTED


def _keep(run: Run, play: Play, rounds: list[Any]) -> None:
    played = _report.as_rounds(rounds)
    changed = {"label": play.label, "changed": sorted(play.instead), "rounds": played}
    run.report[play.name] = changed if play.label else played


def _private(two: Coordinators) -> list[Hidden]:
    pin = two.pin
    secrets = [one.hello["secret"] for one in two.coordinators.values()]
    return [*secrets, two.store.password, Hidden(pin["tenant"]), Hidden(pin["store"])]


class Tables:
    """What every leg of a killed writer needs."""

    def __init__(self, run: Run, server: Server, clocks: HostClocks) -> None:
        self._run, self._server, self._clocks = run, server, clocks

    def play(self, play: Play) -> list[Killed]:
        """The rounds of one leg, on a store and coordinators of its own."""
        run, leg, owner = self._run, LEGS[play.name], self._server[0]
        by, store = leg.clocks.host, _fresh(self._server, play)
        check_time_left(run.hosts, LEG_SEC)
        with self._clocks.moved(by) if by else nullcontext():
            with closing(Coordinators(run.hosts, store, tls=True)) as two:
                rounds = play_leg(Stage(two, owner, leg).killed, play.judge, _dead_holder.ROUNDS)
                run.private += _private(two)
            _keep(run, play, rounds)
        if not _is_refuted(play, rounds):
            _has_its_functions(owner, store, play)
        return rounds


def play_apart(tables: Tables) -> dict[str, list[Killed]]:
    """The two legs with the clocks apart. A refuted one is the last: what fails
    in the next one must not hide it."""
    played: dict[str, list[Killed]] = {}
    for play in (Play("second_clock_ahead"), Play("second_clock_behind")):
        played[play.name] = tables.play(play)
        if _is_refuted(play, played[play.name]):
            break
    return played


@pytest.fixture(scope="module")
def tables(run: Run, server: Server, clocks: HostClocks) -> Tables:
    return Tables(run, server, clocks)


@pytest.fixture(scope="module")
def apart(tables: Tables) -> dict[str, list[Killed]]:
    """Two tests judge these legs, each for one of the two writers."""
    return play_apart(tables)


def _judged(rounds: list[Any], judge: Callable[[Any], Verdict]) -> None:
    settle(judge_leg(rounds, judge, _dead_holder.ROUNDS))


def test_two_machines_run_the_commits_code(run: Run) -> None:
    """The fixture refuses anything else. This writes down which two they were."""
    run.write_down_the_hosts()
    run.report["limits_ms"] = _dead_holder.LIMITS.in_ms()


def test_a_killed_writers_grants_are_taken_back_by_the_other_coordinator(tables: Tables) -> None:
    leg = LEGS["clocks_alike"]
    _judged(tables.play(Play("clocks_alike")), lambda played: _dead_holder.judge_both(played, leg))


def test_no_live_grant_ends_early_with_the_clocks_apart(apart: dict[str, list[Killed]]) -> None:
    for name, rounds in apart.items():
        _judged(rounds, lambda played, leg=LEGS[name]: _dead_holder.judge_live(played, leg))


def test_a_dead_grant_is_still_taken_back_with_the_clocks_apart(apart: dict[str, list[Killed]]) -> None:
    for name, rounds in apart.items():
        _judged(rounds, lambda played, leg=LEGS[name]: _dead_holder.judge_dead(played, leg))


def _lose(run: Run, server: Server, play: Play) -> None:
    owner, store = server[0], _fresh(server, play)
    check_time_left(run.hosts, LEG_SEC)
    with closing(Coordinators(run.hosts, store, tls=True)) as two:
        rounds = play_leg(CutStage(two, owner).lost, play.judge, _lost_answer.ROUNDS)
        run.private += _private(two)
    _keep(run, play, rounds)
    settle(judge_leg(rounds, play.judge, _lost_answer.ROUNDS))
    _has_its_functions(owner, store, play)


def test_a_commit_whose_answer_is_lost_is_still_told_as_a_win(run: Run, server: Server) -> None:
    _lose(run, server, Play("answer_lost"))


def test_negative_control_keeps_a_dead_grant_when_nobody_looks_for_silent_holders(tables: Tables) -> None:
    rounds = tables.play(Play("nobody_looks", _report.SWEEP_CONTROL))
    _judged(rounds, lambda played: _dead_holder.judge_without_a_sweep(played, LEGS["nobody_looks"]))


def test_negative_control_ends_a_live_grant_early_and_keeps_a_dead_one_by_the_senders_clock(tables: Tables) -> None:
    rounds = tables.play(SENDERS_TIME)
    _judged(rounds, lambda played: _dead_holder.judge_senders_time(played, LEGS["senders_time"]))


def test_negative_control_refuses_a_commit_that_landed_when_the_look_up_forgets_it(run: Run, server: Server) -> None:
    _lose(run, server, Play("look_up_forgets", _report.LOOK_UP_CONTROL, {"cancel_commit": look_up_that_forgets}))


def test_every_move_of_the_clock_was_undone(run: Run, clocks: HostClocks) -> None:
    run.report["clock_moves"] = _report.as_rounds(clocks.moves)
    leg = _report.KINDS["dead-holder"].legs["clock_moves"]
    settle(judge_leg(clocks.moves, leg.judge, leg.rounds))


def test_the_report_is_written(run: Run) -> None:
    run.write_the_report("dead-holder")
