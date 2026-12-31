# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The parts of the dead holder test, on one machine and without a database: how
its rounds are judged, how processes are ended, how a clock is moved and put
right, and how the relay passes an encrypted login on."""

from __future__ import annotations

import os
import signal
import socket
import ssl
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest

from tests.conformance._pg_link import FaultyLink, Tls
from tests.tls_cert_helpers import requires_openssl
from tests.two_host import _agent, _clocks, _dead_holder, _lost_answer
from tests.two_host import test_dead_holder as scenario
from tests.two_host._clocks import HostClocks, judge_moved
from tests.two_host._dead_holder import (
    DEAD,
    LEGS,
    Look,
    Moment,
    judge_both,
    judge_dead,
    judge_live,
    silent_from,
    tenure,
)
from tests.two_host._fence import LANDED, LANDED_CHECKED, OLD_GENERATION, Outcome
from tests.two_host._hosts import Agent, CannotTell, Hidden, Host, HostFailed
from tests.two_host._race import CANNOT_TELL, PASSED, REFUTED, Refuted, Verdict
from tests.two_host._samples import (
    FORGOTTEN,
    KILLED,
    LOST,
    MOVED,
    NOBODY_LOOKED,
    SENDERS_TIME,
    with_clocks,
    with_commits,
    with_grants,
)
from tests.two_host._setup import Store, mint

AS_IT_MUST = Verdict(PASSED, "")
ALIKE = LEGS["clocks_alike"]
on_linux = pytest.mark.skipif(sys.platform != "linux", reason="reads a process's state from /proc (Linux)")


# --- the verdict on a killed writer -----------------------------------------------------


def test_the_clocks_of_a_leg_are_apart_in_opposite_ways_and_far_beyond_its_limits() -> None:
    far = {name: leg for name, leg in LEGS.items() if any(leg.clocks)}
    assert far.keys() == {"second_clock_ahead", "second_clock_behind", "senders_time"}
    for leg in far.values():
        first, second, on_host = leg.clocks
        assert (first, on_host) == (-second, second)
        assert abs(second) > 6 * leg.limits.hold or (abs(second), leg.limits.hold) == (120, 60)
    assert [LEGS[name].clocks.second for name in far] == [120, -120, 120]


def test_the_bound_comes_from_the_settings() -> None:
    limits = _dead_holder.Limits(silence=3, sweep=0.5, hold=9, spare=2)
    assert [limits.ends_by(limit) for limit in (limits.silence, limits.hold)] == [5.5, 11.5]
    assert limits.config() == {"grant_heartbeat_timeout_sec": 3, "sweep_interval_sec": 0.5, "grant_max_hold_sec": 9}
    assert limits.config(sweeps=False) == {**limits.config(), "sweep_interval_sec": 3_600}
    longer = ALIKE._replace(limits=ALIKE.limits._replace(silence=7))
    stands = with_grants(KILLED, checked={"stood_ms": 7_700, "gone_ms": 7_900})
    assert (judge_dead(stands, ALIKE).word, judge_dead(stands, longer).word) == (REFUTED, CANNOT_TELL)


def _life(who: str, **more: int) -> dict[str, Any]:
    return {"life": {**KILLED.life, who: replace(KILLED.life[who], **more)}}


def test_the_rounds_of_every_leg_are_judged_as_they_must_be() -> None:
    assert judge_both(KILLED, ALIKE) == AS_IT_MUST
    assert _dead_holder.judge_without_a_sweep(NOBODY_LOOKED, LEGS["nobody_looks"]) == AS_IT_MUST
    assert _dead_holder.judge_senders_time(SENDERS_TIME, LEGS["senders_time"]) == AS_IT_MUST


NOT_ENDED = "the writer and its coordinator were not both seen to end by the kill"


@pytest.mark.parametrize(
    ("changed", "why"),
    [
        ({"grants": with_grants(KILLED, checked={"given": False}).grants}, "a writer was not given its write grant"),
        ({"clocks": {**KILLED.clocks, "first": [-400, 2_100]}}, "a clock was not where this leg puts it"),
        ({"clocks": {**KILLED.clocks, "host": [-2_100, 0]}}, "a clock was not where this leg puts it"),
        ({"drift_ms": 2_001}, "the store's clock and the runner's came apart"),
        ({"epoch_moved": True}, "the coordinator epoch moved"),
        ({"held_ms": 12_001}, "the longest hold may have ended the dead writer's grants first"),
        (_life("dead", answered=4), "a sign of life was not answered"),
        (_life("live", sent=0, answered=0), "a sign of life was not answered"),
        (_life("live", gap_ms=5_000), "a writer was silent for too long"),
        ({"sweeps": {**KILLED.sweeps, "second": 2}}, "the second coordinator did not look for silent holders"),
        ({"states": {**KILLED.states, "writer": ["S", "S"]}}, NOT_ENDED),
        ({"states": {**KILLED.states, "coordinator": ["", ""]}}, NOT_ENDED),
        ({"states": {**KILLED.states, "coordinator": ["Z", "Z"]}}, NOT_ENDED),
        ({"connected": [2, 1]}, "the killed coordinator stayed connected to the store"),
        ({"connected": [0, 0]}, "the killed coordinator stayed connected to the store"),
    ],
)
def test_without_a_sign_that_the_round_went_right_nothing_is_told(changed: dict[str, Any], why: str) -> None:
    """Not even when a grant ended too soon and a late commit landed."""
    faulty = with_commits(with_grants(KILLED, live={"gone_ms": 900}), checked=LANDED_CHECKED)
    for played in (KILLED, faulty):
        assert judge_both(replace(played, **changed), ALIKE) == Verdict(CANNOT_TELL, why)


NOT_COUNTED = {"taken": {"reclaim_heartbeat": 0, "reclaim_max_hold": 0}}
STANDS = {"stood_ms": 7_601, "gone_ms": None, "stamped_ms": None, "trigger": None, "generation": 0}


@pytest.mark.parametrize(
    ("grants", "why"),
    [
        ({"checked": STANDS}, "the dead writer's grant stood longer than the bound"),
        ({"ordinary": STANDS, "checked": STANDS}, "the dead writer's grant stood longer than the bound"),
        ({"ordinary": {"stood_ms": 7_700, "gone_ms": 7_900}}, "the dead writer's grant stood longer than the bound"),
        ({"ordinary": {"stood_ms": 4_000, "gone_ms": 4_200}}, "the dead writer's grant ended before its time"),
        ({"live": {"gone_ms": 16_900}}, "the live writer's grant ended before its time"),
        ({"live": {"stood_ms": None, "gone_ms": 200}}, "the live writer's grant ended before its time"),
        ({"live": {"stood_ms": 19_700, "gone_ms": 19_900}}, "the live writer's grant stood longer than the bound"),
    ],
)
@pytest.mark.parametrize("trigger", ["reclaim_heartbeat", "reclaim_max_hold", "preempted", None])
def test_a_grant_that_ends_too_soon_or_too_late_refutes_whoever_ended_it(
    grants: dict[str, dict[str, Any]], why: str, trigger: str | None
) -> None:
    for more in ({}, NOT_COUNTED, {"sweeps": {"first": 0, "second": 3, "after": 0, "back": 9}}):
        ended = {name: {**how, "trigger": trigger} for name, how in grants.items()}
        assert judge_both(with_grants(replace(KILLED, **more), **ended), ALIKE) == Verdict(REFUTED, why)


def test_what_is_judged_too_soon_leaves_room_for_the_last_sign_of_life_and_whole_seconds() -> None:
    dead, live = KILLED.grants["checked"].unsure_ms, KILLED.grants["live"].unsure_ms
    for name, at in (("checked", 5_000 - dead), ("live", 17_000 - live)):
        for gone, word in ((at, CANNOT_TELL), (at - 1, REFUTED)):
            played = with_grants(KILLED, **{name: {"stood_ms": gone - 100, "gone_ms": gone}})
            assert judge_both(played, ALIKE).word == word, (name, gone)


DEADS, LIVES = "the dead writer's grant", "the live writer's grant"


TOO_FEW = "the store counted too few seconds of silence before it ended the dead writer's grant"


LOOKED_AGAIN = "the second coordinator looked for silent holders after it was back"


def _ended(name: str, **how: Any) -> dict[str, Any]:
    return {"grants": with_grants(KILLED, **{name: how}).grants}


def _taken(silent: int, held: int) -> dict[str, Any]:
    return {"taken": {"reclaim_heartbeat": silent, "reclaim_max_hold": held}}


@pytest.mark.parametrize(
    ("changed", "why"),
    [
        ({"sweeps": {**KILLED.sweeps, "first": 2}}, "the first coordinator did not look while both lived"),
        ({"sweeps": {**KILLED.sweeps, "back": 1}}, LOOKED_AGAIN),
        (_taken(1, 1), f"the first coordinator does not say that it ended {DEADS}"),
        (_taken(3, 1), f"the first coordinator does not say that it ended {DEADS}"),
        (_taken(2, 0), f"the first coordinator does not say that it ended {LIVES}"),
        (_life("dead", stamped_ms=-2_641), "the last sign of life is not stamped with the time it came"),
        (_life("live", stamped_ms=1), "the last sign of life is not stamped with the time it came"),
        (_ended("checked", trigger="reclaim_max_hold"), f"{DEADS} ended for another reason"),
        (_ended("live", trigger="reclaim_heartbeat"), f"{LIVES} ended for another reason"),
        (_ended("ordinary", generation=2), f"{DEADS} did not end in one new generation"),
        (_ended("ordinary", stamped_ms=6_151), f"the store's stamp says something else of {DEADS}"),
        (_ended("live", stamped_ms=16_000), f"the store's stamp says something else of {LIVES}"),
        (_ended("live", stamped_ms=None), f"the store's stamp says something else of {LIVES}"),
        # Too late, but nobody looked between the bound and the end.
        (_ended("ordinary", gone_ms=11_000, stamped_ms=10_100), f"the store's stamp says something else of {DEADS}"),
        (_ended("live", gone_ms=25_000, stamped_ms=24_000), f"the store's stamp says something else of {LIVES}"),
        # Too soon, but the kill took so long that it may have been in time.
        (_ended("checked", unsure_ms=4_900, stood_ms=60, gone_ms=160, stamped_ms=-900), TOO_FEW),
        (_ended("ordinary", stood_ms=4_900, gone_ms=5_150, stamped_ms=4_100), TOO_FEW),
        (_ended("live", **{**STANDS, "stood_ms": 9_000}), f"nobody saw {LIVES} end"),
        ({"commits": {**KILLED.commits, "again": Outcome("none")}}, "the commit under a new grant did not land"),
    ],
)
def test_a_grant_that_ended_in_time_is_not_enough_without_who_ended_it(changed: dict[str, Any], why: str) -> None:
    assert judge_both(replace(KILLED, **changed), ALIKE) == Verdict(CANNOT_TELL, why)


@pytest.mark.parametrize(
    ("commits", "word"),
    [
        ({"checked": LANDED_CHECKED}, REFUTED),
        ({"ordinary": LANDED}, REFUTED),
        ({"checked": replace(OLD_GENERATION, content="its own")}, REFUTED),
        ({"checked": Outcome("version_mismatch")}, REFUTED),
        ({"ordinary": Outcome("none")}, CANNOT_TELL),
        ({"ordinary": Outcome("none"), "checked": LANDED_CHECKED}, REFUTED),
    ],
)
def test_the_late_commits_of_the_process_that_came_back_are_judged_too(commits: dict[str, Outcome], word: str) -> None:
    """In every leg, and with the count of what was taken back not even looked at."""
    for played in (KILLED, replace(KILLED, **NOT_COUNTED)):
        assert judge_dead(with_commits(played, **commits), ALIKE).word == word
    assert judge_live(with_commits(KILLED, **commits), ALIKE) == AS_IT_MUST


def test_each_judge_looks_at_its_own_writers_grants() -> None:
    dead = with_grants(KILLED, checked=STANDS)
    live = with_grants(KILLED, live={"gone_ms": 900})
    assert (judge_dead(dead, ALIKE).word, judge_live(dead, ALIKE)) == (REFUTED, AS_IT_MUST)
    assert (judge_dead(live, ALIKE), judge_live(live, ALIKE).word) == (AS_IT_MUST, REFUTED)


# --- the verdict on a control -----------------------------------------------------------


def test_a_control_passes_only_for_the_fault_it_is_about() -> None:
    looks, senders = LEGS["nobody_looks"], LEGS["senders_time"]
    early = with_grants(NOBODY_LOOKED, **dict.fromkeys(DEAD, {"stood_ms": 900, "gone_ms": 1_000}))
    judge = _dead_holder.judge_without_a_sweep
    assert judge(KILLED, looks).word == CANNOT_TELL
    assert judge(with_commits(NOBODY_LOOKED, ordinary=Outcome("none")), looks).word == CANNOT_TELL
    assert judge(early, looks) == Verdict(
        REFUTED, "the judge did not see the fault of the control: the dead writer's grant ended before its time"
    )
    judge = _dead_holder.judge_senders_time
    lasts = with_grants(SENDERS_TIME, live={"stood_ms": 60_900, "gone_ms": 61_000, "stamped_ms": 60_500})
    gone = with_grants(SENDERS_TIME, **dict.fromkeys(DEAD, {"stood_ms": 5_900, "gone_ms": 6_100}))
    for played in (lasts, gone):
        assert judge(played, senders).word != PASSED
        assert "did not see the fault" in judge(played, senders).why
    right = replace(SENDERS_TIME, life=KILLED.life)
    assert judge(right, senders) == Verdict(CANNOT_TELL, "a sign of life does not carry its sender's time")


def test_a_control_that_stands_for_another_reason_tells_nothing() -> None:
    """In both controls a dead writer's grant stands for too long. In one nobody
    looked, and in the other one somebody did and was misled."""
    for looked in ("first", "after"):
        played = replace(NOBODY_LOOKED, sweeps={**NOBODY_LOOKED.sweeps, looked: 1})
        assert _dead_holder.judge_without_a_sweep(played, LEGS["nobody_looks"]) == Verdict(
            CANNOT_TELL, "the first coordinator looked for silent holders"
        )
    unswept = replace(SENDERS_TIME, sweeps={**SENDERS_TIME.sweeps, "after": 0})
    assert _dead_holder.judge_senders_time(unswept, LEGS["senders_time"]) == Verdict(
        CANNOT_TELL, "the first coordinator did not look for silent holders after the kill"
    )


# --- from looks at the store to how long a grant stood ----------------------------------


def _look(clock: float, state: str, **more: Any) -> Look:
    return Look(**{"state": state, "trigger": None, "ended": None, "sign": 90, "generation": 0, "clock": clock, **more})


def test_a_grant_stands_until_the_first_look_that_does_not_show_it() -> None:
    held = [_look(100.5, "EXCLUSIVE"), _look(103, "MODIFIED")]
    gone = _look(103.4, "INVALID", trigger="reclaim_heartbeat", ended=103, generation=1)
    # What the process that came back did to the file later is not this grant's.
    later = _look(105, "EXCLUSIVE", trigger="reclaim_heartbeat", ended=103, generation=1)
    since = Moment(101, 0.25)

    seen = tenure([*held, gone, later], since, given=True)

    assert seen == _dead_holder.Tenure(True, 250, 2_000, 2_400, 2_000, "reclaim_heartbeat", 1)
    assert tenure(held, since, given=True) == _dead_holder.Tenure(True, 250, 2_000, None, None, None, 0)
    assert tenure([gone], since, given=False) == replace(seen, given=False, stood_ms=None)


def test_a_long_silence_before_the_last_sign_of_life_leaves_the_time_of_the_kill_as_sure_as_it_was() -> None:
    before, after = _look(100, "EXCLUSIVE"), _look(100.5, "EXCLUSIVE")
    assert silent_from(before, after, {"since": 0.25, "gap": 1.75}) == Moment(100.5, 0.75)


# --- the verdict on a lost answer -------------------------------------------------------


def _cut(name: str, **more: Any) -> Any:
    return replace(LOST, cuts={**LOST.cuts, name: replace(LOST.cuts[name], **more)})


@pytest.mark.parametrize("name", ["ordinary", "checked"])
@pytest.mark.parametrize(
    "more",
    [
        {"met": False},
        {"version": 0, "content": "before"},
        {"version": 2},
        {"content": "other"},
        {"logged": False},
        {"early": 1},
        {"kept_ms": 2_000},
        {"looked_ms": 61},
    ],
    ids=lambda more: next(iter(more)) + str(next(iter(more.values()))),
)
def test_a_lost_answer_counts_only_when_the_store_was_seen_to_hold_the_commit(name: str, more: dict[str, Any]) -> None:
    for played in (_cut(name, **more), with_commits(_cut(name, **more), checked=_lost_answer.REFUSED_ITS_OWN)):
        found = _lost_answer.judge_lost(played)
        assert (found.word, name in found.why) == (CANNOT_TELL, True)


@pytest.mark.parametrize(
    ("commits", "word"),
    [
        ({}, PASSED),
        ({"checked": _lost_answer.REFUSED_ITS_OWN}, REFUTED),
        ({"ordinary": Outcome("commit_not_allowed", version=1, content="its own")}, REFUTED),
        ({"checked": replace(LANDED_CHECKED, version=2)}, REFUTED),
        ({"checked": replace(LANDED_CHECKED, numbers={"version": False})}, REFUTED),
        ({"ordinary": replace(LANDED, told="none")}, CANNOT_TELL),
        ({"ordinary": replace(LANDED, told="none", version=2)}, REFUTED),
    ],
)
def test_a_writer_whose_answer_was_lost_is_told_that_it_won_once(commits: dict[str, Outcome], word: str) -> None:
    assert _lost_answer.judge_lost(with_commits(LOST, **commits)).word == word


@pytest.mark.parametrize(
    "calls", [["commit_cas"], ["commit_cas"] * 2, ["commit_cas", "cancel_commit", "cancel_commit"]]
)
def test_a_win_without_one_question_about_the_commit_is_not_enough(calls: list[str]) -> None:
    assert _lost_answer.judge_lost(_cut("checked", calls=calls)).word == CANNOT_TELL


def test_the_control_of_a_lost_answer_passes_only_for_a_writer_refused_because_of_itself() -> None:
    judge = _lost_answer.judge_forgetful
    assert judge(FORGOTTEN) == AS_IT_MUST
    assert judge(LOST).word == REFUTED
    assert judge(with_commits(FORGOTTEN, checked=replace(LANDED_CHECKED, version=2))).word == REFUTED
    assert judge(replace(FORGOTTEN, cuts=_cut("checked", met=False).cuts)).word == CANNOT_TELL


# --- ending processes -------------------------------------------------------------------


@pytest.fixture
def here(tmp_path: Path) -> Host:
    """This machine as a host."""
    return Host("host-b", tmp_path / "agents.log", python=sys.executable, folder=str(tmp_path))


def _named(agent: Agent) -> dict[str, Any]:
    return {name: agent.hello[name] for name in ("pid", "started")}


@on_linux
def test_only_the_processes_with_the_named_start_times_are_ended(here: Host) -> None:
    with closing(Agent(here, "host")) as beside, closing(Agent(here, "look")) as one, closing(Agent(here, "look")) as other:
        strangers = [{**_named(other), "started": started} for started in ("1", "")]
        assert beside.ask("kill", processes=strangers) == {"before": ["", ""], "after": ["", ""]}
        said = beside.ask("kill", processes=[_named(one), strangers[0]])
        assert said["before"][0] not in ("", "Z")
        assert said["after"][0] in ("", "Z")
        assert _agent.state_of(other.hello["pid"], other.hello["started"]) not in ("", "Z")


@on_linux
def test_a_process_that_would_ignore_a_request_to_end_is_ended_all_the_same(here: Host) -> None:
    """The one that ends a writer must leave it no moment to act."""
    stubborn = "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); print(flush=True); time.sleep(60)"
    with subprocess.Popen([sys.executable, "-c", stubborn], stdout=subprocess.PIPE) as victim:
        assert victim.stdout.readline()
        named = {"pid": victim.pid, "started": _agent.process_state(victim.pid)[1]}
        with closing(Agent(here, "host")) as beside:
            assert beside.ask("kill", processes=[named])["after"] == ["Z"]
    assert victim.returncode == -signal.SIGKILL


# --- moving a clock ---------------------------------------------------------------------


@pytest.fixture
def helper(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A ``sudo`` that moves nothing: it writes down what it was to run, and
    then lasts until its input ends or for its last argument in seconds."""
    said, sudo = tmp_path / "said", tmp_path / "bin" / "sudo"
    sudo.parent.mkdir()
    sudo.write_text(
        f"#!{sys.executable} -I\n"
        "import select, sys\n"
        f"said = open({str(said)!r}, 'a', buffering=1)\n"
        "print(*sys.argv[1:], file=said)\n"
        "print('moved', flush=True)\n"
        "told = select.select([sys.stdin], [], [], float(sys.argv[-1]))[0]\n"
        "print('told' if told else 'limit', file=said)\n"
    )
    sudo.chmod(0o755)
    monkeypatch.setenv("PATH", f"{sudo.parent}:{os.environ['PATH']}")
    return said


def test_a_clock_is_put_right_when_told_and_when_its_time_is_up(here: Host, helper: Path) -> None:
    with closing(Agent(here, "host")) as beside:
        assert beside.ask("move", by=-120, limit=30) == {"moved": True}
        assert beside.ask("put_right") == {"exit": 0}
        assert beside.ask("move", by=5, limit=0.2) == {"moved": True}
        assert beside.ask("put_right", wait=True) == {"exit": 0}
    first, told, second, limit = helper.read_text().splitlines()
    program = f"-n {sys.executable} -I -B {_agent.TREE / 'tests/two_host/_move_clock.py'}"
    assert [first, second] == [f"{program} -120 30", f"{program} 5 0.2"]
    assert (told, limit) == ("told", "limit")


def test_a_clock_is_put_right_when_the_agent_that_moved_it_ends(here: Host, helper: Path) -> None:
    for end in (Agent.close, lambda agent: agent._process.kill()):
        helper.unlink(missing_ok=True)
        agent = Agent(here, "host")
        assert agent.ask("move", by=-120, limit=30) == {"moved": True}
        end(agent)
        until = time.monotonic() + 10
        while "told" not in helper.read_text() and time.monotonic() < until:
            time.sleep(0.02)
        assert helper.read_text().endswith("told\n")
        agent.close()


class _FakeHost:
    """An agent on a host whose clock is ``ahead`` seconds ahead, and does what it is told."""

    ahead = 0.0

    def __init__(self, host: Any, _: str) -> None:
        self._host, self.asked, self.faults = host, [], {}
        self.returns_to = 0.0

    def ask(self, do: str, **more: Any) -> dict[str, Any]:
        if do == "clock":
            return {"clock": 1_000_000 + time.monotonic() + self.ahead}
        self.asked.append((do, more))
        if do == "move":
            self.ahead = more["by"]
            return {"moved": True}
        if do == "put_right":
            self.ahead = self.returns_to
        return {"exit": 0, "in_step": True, **self.faults}

    def close(self) -> None:
        self.asked.append(("close", {}))


@pytest.fixture
def clocks(monkeypatch: pytest.MonkeyPatch) -> Iterator[HostClocks]:
    monkeypatch.setattr(_clocks, "Agent", _FakeHost)
    monkeypatch.setattr(_clocks, "check_time_left", lambda *_: None)
    monkeypatch.setattr(_clocks, "_IN_STEP_WITHIN_SEC", 0)
    yield HostClocks((None, None))


def test_a_move_is_written_down_with_how_it_was_undone(clocks: HostClocks) -> None:
    with clocks.moved(-120):
        assert clocks._second.asked == [("move", {"by": -120, "limit": 330})]
    with clocks.moved(5, limit=3, ended="limit"):
        pass
    assert [name for name, _ in clocks._second.asked[1:]] == ["put_right", "in_step", "move", "put_right", "in_step"]
    assert [more["wait"] for name, more in clocks._second.asked if name == "put_right"] == [False, True]
    assert [(move.by_sec, move.ended, judge_moved(move)) for move in clocks.moves] == [
        (-120, "told", AS_IT_MUST),
        (5, "limit", AS_IT_MUST),
    ]


def test_a_clock_that_is_not_right_again_ends_the_run_before_the_next_move(clocks: HostClocks) -> None:
    clocks._second.returns_to = 5.0
    with pytest.raises(CannotTell, match="was not put right"):
        with clocks.moved(5):
            pass
    with pytest.raises(CannotTell, match="so none is moved"):
        with clocks.moved(120):
            pytest.fail("a clock was moved from a wrong place")
    assert len(clocks.moves) == 1


def test_a_clock_is_put_right_after_a_leg_that_failed_and_does_not_hide_why(clocks: HostClocks) -> None:
    clocks._second.faults = {"exit": 1}
    with pytest.raises(Refuted, match="^the leg$"):
        with clocks.moved(-120):
            raise Refuted("the leg")
    assert ("put_right", {"wait": False}) in clocks._second.asked
    assert judge_moved(clocks.moves[0]).word == CANNOT_TELL


def test_a_clock_is_put_right_when_the_look_at_it_after_the_move_fails(
    clocks: HostClocks, monkeypatch: pytest.MonkeyPatch
) -> None:
    looks = iter([0, HostFailed("host-a: gone"), 0])

    def look(_: HostClocks) -> int:
        if isinstance(seen := next(looks), HostFailed):
            raise seen
        return seen

    monkeypatch.setattr(HostClocks, "_ahead_ms", look)
    with pytest.raises(HostFailed, match="host-a: gone"):
        with clocks.moved(-120):
            pytest.fail("a leg was played without a look at the clock")
    assert ("put_right", {"wait": False}) in clocks._second.asked


@pytest.mark.parametrize(
    "more",
    [
        {"ahead_ms": [2_001, 120_000, 0]},
        {"ahead_ms": [0, 3, 0]},
        {"ahead_ms": [0, -120_000, 0]},
        {"ahead_ms": [0, 120_000, 5_000]},
        {"exit": 1},
        {"in_step": False},
        {"drift_ms": 2_001},
    ],
)
def test_a_wrong_clock_spoils_a_run_and_never_refutes_one(more: dict[str, Any]) -> None:
    assert judge_moved(MOVED) == AS_IT_MUST
    assert judge_moved(replace(MOVED, **more)).word == CANNOT_TELL


# --- signs of life ----------------------------------------------------------------------


class _AtOnce:
    """A thread that runs where it is started, until the answers or the pauses are used up."""

    def __init__(self, target: Any, args: tuple[Any, ...], daemon: bool) -> None:
        self._run = lambda: target(*args)

    def start(self) -> None:
        with pytest.raises(StopIteration):
            self._run()


class _Clock:
    """A time that stands still but for what a request takes, and a pause."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, takes: list[Any], pauses: list[float]) -> None:
        self.now, self._takes, self._pauses = 100.0, iter(takes), iter(pauses)
        monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
        monkeypatch.setattr("ccs.cli._coherence_client.post", self._answer)
        monkeypatch.setattr(_agent.time, "monotonic", lambda: self.now)
        monkeypatch.setattr(_agent.time, "sleep", self._sleep)
        monkeypatch.setattr(_agent.threading, "Thread", _AtOnce)

    def _answer(self, *_: Any) -> dict[str, Any]:
        took, said = next(self._takes)
        self.now += took
        return said

    def _sleep(self, _: float) -> None:
        self.now += next(self._pauses)

    def lived(self, writer: _agent.Drive) -> list[float]:
        said = writer.lived({})
        return [said["sent"], said["answered"], round(said["gap"], 3), round(said["since"], 3)]


FRESH = {"status": "fresh"}


def _lives() -> _agent.Drive:
    """A writer that took a grant and then showed life."""
    writer = _agent.Drive({"address": "127.0.0.1", "port": 9, "secret": "none"})
    writer.edit({"path": "one.md"})
    writer.live({"path": "one.md", "hash": "h", "every": 1})
    return writer


def test_the_longest_silence_runs_from_one_sign_sent_to_the_next_one_answered(monkeypatch: pytest.MonkeyPatch) -> None:
    """The coordinator can have taken a sign the moment it was sent, and the next one only as it answered."""
    clock = _Clock(monkeypatch, [(took, FRESH) for took in (0.1, 0.1, 0.4, 0.1)], [1.0, 2.0])
    writer = _lives()
    assert clock.lived(writer) == [3, 3, 2.5, 0.1]
    clock.now += 1
    assert clock.lived(writer) == [3, 3, 2.5, 1.1]
    clock.now += 4
    assert clock.lived(writer) == [3, 3, 5.1, 5.1]


def test_a_sign_of_life_that_is_still_on_its_way_ends_no_silence(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = _Clock(monkeypatch, [(0.1, FRESH), (0.1, FRESH)], [1.0])
    writer = _lives()
    # The second one was sent now, and nobody has answered it.
    clock.now += 0.5
    assert clock.lived(writer) == [1, 1, 1.6, 1.6]


@pytest.mark.parametrize("said", [{**FRESH, "degraded": True}, {"ok": False, "reason": "internal: Error"}, {}])
def test_only_a_sign_of_life_that_was_taken_down_counts_as_one(
    monkeypatch: pytest.MonkeyPatch, said: dict[str, Any]
) -> None:
    clock = _Clock(monkeypatch, [(0.1, FRESH), (0.1, FRESH), (0.1, said), (0.1, {"status": "stale"})], [1.0, 1.0])
    assert clock.lived(_lives()) == [3, 2, 2.3, 0.1]


def test_a_sign_of_life_that_nobody_answers_is_not_counted_as_one(here: Host) -> None:
    """In a process of its own, since nothing but its end stops the signs."""
    with closing(Agent(here, "drive", address="127.0.0.1", port=9, secret="none")) as writer:
        writer.ask("live", path="one.md", hash="h", every=0.01)
        until = time.monotonic() + 10
        while (said := writer.ask("lived"))["sent"] < 2 and time.monotonic() < until:
            time.sleep(0.01)
    assert said["sent"] >= 2
    assert said["answered"] == 0


# --- the order of the legs --------------------------------------------------------------


TOO_SOON = with_grants(KILLED, live={"stood_ms": 700, "gone_ms": 900})


class _Legs:
    """What plays a leg, where each one shows what it is told to."""

    def __init__(self, **shows: Any) -> None:
        self._shows, self.played = shows, []

    def play(self, play: scenario.Play) -> list[Any]:
        self.played.append(play.name)
        if isinstance(shown := self._shows[play.name], Exception):
            raise shown
        return shown


def test_a_leg_that_fails_does_not_hide_a_refuted_one_before_it() -> None:
    passed = with_clocks(LEGS["second_clock_ahead"].clocks)
    with pytest.raises(HostFailed):
        scenario.play_apart(_Legs(second_clock_ahead=[passed], second_clock_behind=HostFailed("gone")))
    refuted = replace(passed, grants=TOO_SOON.grants)
    legs = _Legs(second_clock_ahead=[refuted], second_clock_behind=HostFailed("gone"))
    assert scenario.play_apart(legs) == {"second_clock_ahead": [refuted]}
    assert legs.played == ["second_clock_ahead"]


def _tables(monkeypatch: pytest.MonkeyPatch, shown: Any) -> scenario.Tables:
    """Every round shows the same, and the store's host is gone after the leg."""
    looks = iter([set()])
    fakes = {
        "provision": lambda *_: SimpleNamespace(schema="one"),
        "check_time_left": lambda *_: None,
        "changed_functions": lambda *_: next(looks),
        "Coordinators": lambda *_, **__: SimpleNamespace(close=lambda: None),
        "Stage": lambda *_: SimpleNamespace(killed=lambda _: shown),
        "_private": lambda _: [],
    }
    for name, fake in fakes.items():
        monkeypatch.setattr(scenario, name, fake)
    return scenario.Tables(SimpleNamespace(hosts=(None, None), private=[], report={}), (None, None), None)


def test_the_stores_host_is_asked_again_only_after_a_leg_that_was_not_refuted(monkeypatch: pytest.MonkeyPatch) -> None:
    """It may be gone by then, and that must not take the place of what was seen."""
    assert _tables(monkeypatch, TOO_SOON).play(scenario.Play("clocks_alike")) == [TOO_SOON]
    with pytest.raises(StopIteration):
        _tables(monkeypatch, KILLED).play(scenario.Play("clocks_alike"))


# --- the relay --------------------------------------------------------------------------


def _typed(kind: bytes, body: bytes) -> bytes:
    return kind + (len(body) + 4).to_bytes(4, "big") + body


_ASKS, _PASSWORD, _FIRST, _LAST, _DONE = 10, 11, 12, 0, _typed(b"Z", b"I")


def _login(kind: int) -> bytes:
    return _typed(b"R", kind.to_bytes(4, "big"))


def _read(sock: Any, size: int) -> bytes:
    data = b""
    while len(data) < size:
        data += sock.recv(size - len(data)) or pytest.fail("the connection ended")
    return data


def _frame(sock: Any) -> bytes:
    head = _read(sock, 5)
    return head + _read(sock, int.from_bytes(head[1:], "big") - 4)


@pytest.fixture
def certificates(here: Host) -> Path:
    first, second = (replace(here, folder=str(Path(here.folder) / name), address=Hidden("127.0.0.1")) for name in "ab")
    for host in (first, second):
        Path(host.folder).mkdir()
    mint((first, second))
    return Path(second.folder) / "certs"


def _serve_one(plain: socket.socket, context: ssl.SSLContext, seen: list[bytes]) -> None:
    """Ask for TLS and for a password in two steps, and then answer one query."""
    _read(plain, 8)
    plain.sendall(b"S")
    try:
        client = context.wrap_socket(plain, server_side=True)
    except OSError:  # the relay did not trust it
        return
    with client:
        start = _read(client, 4)
        seen.append(_read(client, int.from_bytes(start, "big") - 4))
        for ask in (_ASKS, _PASSWORD):
            client.sendall(_login(ask))
            seen.append(_frame(client))
        client.sendall(_login(_FIRST) + _login(_LAST) + _typed(b"S", b"a\0b\0") + _DONE)
        seen.append(_frame(client))
        client.sendall(_typed(b"C", b"SELECT 1\0") + _DONE)


@pytest.fixture
def server(certificates: Path) -> Iterator[Any]:
    """Where a server for one connection listens, and what it was sent."""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(certificates / "server.pem", certificates / "server.key")
    listener = socket.create_server(("127.0.0.1", 0))
    seen: list[bytes] = []

    def serve() -> None:
        plain, _ = listener.accept()
        with plain:
            _serve_one(plain, context, seen)

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    yield listener.getsockname(), seen
    listener.close()
    thread.join(5)


def _log_in(port: int, ca: Path) -> bytes:
    """What a client gets for one query, after a login with a password through the relay."""
    context = ssl.create_default_context(cafile=ca)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    with socket.create_connection(("127.0.0.1", port), timeout=10) as plain:
        plain.sendall(bytes.fromhex("0000000804d2162f"))
        assert _read(plain, 1) == b"S"
        with context.wrap_socket(plain, server_hostname="127.0.0.1") as link:
            link.sendall((12).to_bytes(4, "big") + b"startup!")
            assert _frame(link) == _login(_ASKS)
            link.sendall(_typed(b"p", b"first"))
            assert _frame(link) == _login(_PASSWORD)
            link.sendall(_typed(b"p", b"second"))
            assert [_frame(link) for _ in range(4)][-1] == _DONE
            link.sendall(_typed(b"Q", b"SELECT 1\0"))
            return _frame(link) + _frame(link)


@pytest.mark.parametrize(("query", "tls"), [("", False), ("sslmode=verify-full&sslrootcert=%s&", True)])
def test_a_coordinator_behind_the_relay_asks_for_nothing_that_the_relay_does_not_speak(query: str, tls: bool) -> None:
    """With a Kerberos ticket at hand it would ask for that encryption first."""
    behind = Store("one", Hidden(f"postgresql://app@10.0.0.1:5499/db?{query}")).behind("127.0.0.1", 6000)
    at = urlsplit(behind.url.reveal())
    assert (at.netloc, behind.tls) == ("app@127.0.0.1:6000", tls)
    assert parse_qs(at.query)["gssencmode"] == ["disable"]


@requires_openssl
def test_the_relay_passes_an_encrypted_login_with_a_password_on(server: Any, certificates: Path) -> None:
    at, seen = server
    tls = Tls(str(certificates / "server.pem"), str(certificates / "server.key"), str(certificates / "ca.pem"))
    link = FaultyLink(at, tls=tls)
    try:
        assert _log_in(link.port, certificates / "ca.pem") == _typed(b"C", b"SELECT 1\0") + _DONE
    finally:
        link.close()
    assert seen == [b"startup!", _typed(b"p", b"first"), _typed(b"p", b"second"), _typed(b"Q", b"SELECT 1\0")]


@requires_openssl
def test_the_relay_does_not_hide_that_it_cannot_trust_the_server(server: Any, certificates: Path, here: Host) -> None:
    other = replace(here, folder=str(Path(here.folder) / "other"), address=Hidden("127.0.0.1"))
    Path(other.folder).mkdir()
    second = replace(other, folder=f"{other.folder}/2")
    Path(second.folder).mkdir()
    mint((other, second))
    tls = Tls(str(certificates / "server.pem"), str(certificates / "server.key"), f"{other.folder}/certs/ca.pem")
    link = FaultyLink(server[0], tls=tls)
    with pytest.raises((OSError, pytest.fail.Exception)):
        _log_in(link.port, certificates / "ca.pem")
    with pytest.raises(ssl.SSLCertVerificationError):
        link.close()


def test_the_relay_is_shipped_and_starts_without_pytest(here: Host) -> None:
    """The hosts have none. A role that imported it would only fail there."""
    assert "tests/conformance/_pg_link.py" in dict(_agent.shipped_files(_agent.TREE))
    alone = "import sys; sys.modules['pytest'] = None; sys.path[:0] = ['.', 'src']; import tests.conformance._pg_link"
    here.run(f"cd {_agent.TREE} && {sys.executable} -B -c \"{alone}\"")
