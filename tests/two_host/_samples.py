# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Invented rounds of the commit fence and the dead holder tests, and an invented
report of a run of each that passed. Not a test module."""

from __future__ import annotations

import json
from dataclasses import replace
from functools import cache
from typing import Any

from tests.two_host import _dead_holder, _fence, _lost_answer, _report
from tests.two_host._clocks import Moved
from tests.two_host._dead_holder import LEGS, Clocks, Killed, Life, Tenure
from tests.two_host._fence import HELD, LANDED, LANDED_CHECKED, RECLAIMED, Advanced, Outcome, Stopped
from tests.two_host._lost_answer import Cut, Lost
from tests.two_host._race import SEED

STOPPED = Stopped(
    states=["T", "T"],
    early=0,
    beats=[24, 24],
    waited_ms=9_000,
    drift_ms=3,
    epoch_moved=False,
    held={"ordinary": HELD, "checked": HELD},
    reclaimed={"ordinary": RECLAIMED, "checked": RECLAIMED, "neighbour": HELD},
    commits={
        "ordinary": _fence.NO_LONGER_HELD,
        "checked": _fence.OLD_GENERATION,
        "neighbour": LANDED,
        "again": LANDED,
    },
)
ADVANCED = Advanced(
    exit=0,
    rows=1,
    newest="its own",
    epoch="later",
    epoch_moved=False,
    held=HELD,
    client_file=SEED,
    commits={
        "before": LANDED_CHECKED,
        "ordinary": _fence.OLD_EPOCH,
        "checked": _fence.OLD_EPOCH_CHECKED,
        "client": _fence.OLD_EPOCH_CLIENT,
        "again": LANDED_CHECKED,
    },
)


def with_commits(played: Any, **commits: Outcome) -> Any:
    """The same round, where the named commits ended otherwise."""
    return replace(played, commits={**played.commits, **commits})


STOPPED_CONTROL = with_commits(STOPPED, checked=LANDED_CHECKED)
ADVANCED_CONTROL = replace(
    with_commits(ADVANCED, ordinary=LANDED, checked=LANDED_CHECKED, client=LANDED_CHECKED), client_file="its own"
)

_SWEPT = Tenure(True, 700, 5_900, 6_150, 5_100, "reclaim_heartbeat", 1)
KILLED = Killed(
    clocks={"first": [-400, -700], "second": [-300, -800], "host": [2, 3]},
    drift_ms=4,
    epoch_moved=False,
    held_ms=2_400,
    sweeps={"first": 4, "second": 3, "after": 9, "back": 0},
    states={"writer": ["S", "Z"], "coordinator": ["S", ""]},
    connected=[2, 0],
    life={"dead": Life(5, 5, 640, -900), "live": Life(30, 30, 660, -400)},
    grants={
        "ordinary": _SWEPT,
        "checked": _SWEPT,
        "live": Tenure(True, 30, 17_900, 18_100, 17_800, "reclaim_max_hold", 1),
    },
    taken={"reclaim_heartbeat": 2, "reclaim_max_hold": 1},
    commits={"ordinary": _fence.NO_LONGER_HELD, "checked": _fence.OLD_GENERATION, "again": LANDED},
)
_STANDS = Tenure(True, 700, 8_200, None, None, None, 0)
NOBODY_LOOKED = replace(
    KILLED,
    sweeps={"first": 0, "second": 3, "after": 0, "back": 0},
    grants={**dict.fromkeys(_dead_holder.DEAD, _STANDS), "live": Tenure(True, 30, 20_100, None, None, None, 0)},
    taken={"reclaim_heartbeat": 0, "reclaim_max_hold": 0},
    commits={"ordinary": LANDED, "checked": Outcome("commit_cas_not_allowed"), "again": LANDED},
)
SENDERS_TIME = replace(
    NOBODY_LOOKED,
    clocks={"first": [-120_400, -120_700], "second": [119_700, 119_200], "host": [120_002, 120_003]},
    sweeps={"first": 4, "second": 3, "after": 9, "back": 0},
    life={"dead": Life(5, 5, 640, 119_100), "live": Life(30, 30, 660, -120_400)},
    grants={**NOBODY_LOOKED.grants, "live": Tenure(True, 30, 40, 300, 200, "reclaim_heartbeat", 1)},
    taken={"reclaim_heartbeat": 1, "reclaim_max_hold": 0},
)


def with_grants(played: Killed, **grants: dict[str, Any]) -> Killed:
    """The same round, where the named grants stood otherwise."""
    changed = {name: replace(played.grants[name], **how) for name, how in grants.items()}
    return replace(played, grants={**played.grants, **changed})


def with_clocks(clocks: Clocks) -> Killed:
    """The round that passed, with the clocks where a leg puts them."""
    ahead = clocks._asdict()
    moved = {name: [ms + ahead[name] * 1000 for ms in seen] for name, seen in KILLED.clocks.items()}
    return replace(KILLED, clocks=moved)


def _cut(function: str) -> Cut:
    calls = [function, "cancel_commit"]
    return Cut(met=True, kept_ms=60, looked_ms=40, version=1, content="its own", logged=True, early=0, calls=calls)


LOST = Lost(
    cuts={"ordinary": _cut("commit_held"), "checked": _cut("commit_cas")},
    commits={"ordinary": LANDED, "checked": LANDED_CHECKED},
)
FORGOTTEN = with_commits(
    replace(LOST, cuts={name: replace(cut, calls=[*cut.calls, cut.calls[0]]) for name, cut in LOST.cuts.items()}),
    ordinary=replace(LANDED, told="none"),
    checked=_lost_answer.REFUSED_ITS_OWN,
)
MOVED = Moved(by_sec=120, ahead_ms=[3, 120_050, 12], drift_ms=5, ended="told", exit=0, in_step=True)


def head(kind: str, run: str) -> dict[str, Any]:
    """What a report of any kind says of its run."""
    return {
        "scope": _report.KINDS[kind].scope,
        "run": run,
        "date": "2026-12-29",
        "commit": "a" * 40,
        "postgres": 170012,
        "schema": 2,
        "hosts": {
            "host-a": {"machine": "1" * 16, "boot": "2" * 16},
            "host-b": {"machine": "3" * 16, "boot": "4" * 16},
        },
    }


@cache
def _fence_text(run: str) -> str:
    def rounds(played: Any) -> list[dict[str, Any]]:
        return _report.as_rounds([played] * _fence.ROUNDS)

    report = {
        **head("commit-fence", run),
        "window_sec": 10,
        "stopped_writer": rounds(STOPPED),
        "old_epoch": rounds(ADVANCED),
        "generation_check_removed": {
            "label": _report.STOPPED_CONTROL,
            "changed": ["decide_commit_cas"],
            "rounds": rounds(STOPPED_CONTROL),
        },
        "epoch_check_removed": {
            "label": _report.ADVANCED_CONTROL,
            "changed": ["commit_held", "decide_commit_cas"],
            "rounds": rounds(ADVANCED_CONTROL),
        },
    }
    return json.dumps(report)


def fence_report(run: str) -> dict[str, Any]:
    """A new one for every caller, to change as it likes."""
    return json.loads(_fence_text(run))


def _moves() -> list[Moved]:
    far = (-_dead_holder.APART_SEC, *(leg.clocks.host for leg in LEGS.values() if leg.clocks.host))
    small = [replace(MOVED, by_sec=5, ahead_ms=[3, 5_050, 12], ended=ended) for ended in ("told", "limit")]
    return [*small, *(replace(MOVED, by_sec=by, ahead_ms=[3, by * 1000, 12]) for by in far)]


@cache
def _dead_text(run: str) -> str:
    def rounds(played: Any) -> list[dict[str, Any]]:
        return _report.as_rounds([played] * _dead_holder.ROUNDS)

    def control(label: str, changed: list[str], played: Any) -> dict[str, Any]:
        return {"label": label, "changed": changed, "rounds": rounds(played)}

    alike = ("clocks_alike", "second_clock_ahead", "second_clock_behind")
    report = {
        **head("dead-holder", run),
        "limits_ms": _dead_holder.LIMITS.in_ms(),
        "clock_moves": _report.as_rounds(_moves()),
        **{name: rounds(with_clocks(LEGS[name].clocks)) for name in alike},
        "answer_lost": rounds(LOST),
        "nobody_looks": control(_report.SWEEP_CONTROL, [], NOBODY_LOOKED),
        "senders_time": control(_report.SENDER_CONTROL, ["record_heartbeat"], SENDERS_TIME),
        "look_up_forgets": control(_report.LOOK_UP_CONTROL, ["cancel_commit"], FORGOTTEN),
    }
    return json.dumps(report)


def dead_report(run: str) -> dict[str, Any]:
    """A new one for every caller, to change as it likes."""
    return json.loads(_dead_text(run))
