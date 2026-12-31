# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The report of a two-host run, and the judge that reads it. Not a test module.

A report says what each round showed, never where. Every field has a closed
pattern and there is no free text, so an address, a host name, an id, a
tenant or a secret has nowhere to go. :func:`problems` also judges every
recorded round again, so a report cannot claim more than its rounds show.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Iterable, Iterator
from dataclasses import asdict
from functools import partial
from typing import Any, NamedTuple

from ccs.coordinator.postgres.provisioning import DECIDE_FUNCTION
from tests.two_host import _capture, _clocks, _dead_holder, _fence, _lost_answer, _race
from tests.two_host._hosts import CannotTell, Hidden
from tests.two_host._race import CANNOT_TELL, PASSED, Round, Verdict

CONTROL = "NEGATIVE CONTROL: the store's version check removed, so a write is lost"
STOPPED_CONTROL = "NEGATIVE CONTROL: the store's generation check removed, so a late write is let in"
ADVANCED_CONTROL = "NEGATIVE CONTROL: the store's epoch check removed, so late writes are let in"
SWEEP_CONTROL = "NEGATIVE CONTROL: nobody looks for silent holders, so a dead one keeps its grant"
SENDER_CONTROL = "NEGATIVE CONTROL: a sign of life has its sender's time, so a live grant ends early and a dead one stays"
LOOK_UP_CONTROL = "NEGATIVE CONTROL: the store forgets a commit, so its writer is refused because of it"
HOSTS = ("host-a", "host-b")

_COUNT, _VERSION, _STEP = range(10_000_000), range(1, 10), range(-9, 10)
_MS = range(-10_000_000, 10_000_000)
_WHOSE = (*HOSTS, None)
_YES_OR_NO = (True, False)


class Either(tuple):
    """Any one of several shapes."""


class Some(dict):
    """An object that may leave keys out, but has no others."""


_ANSWER = Either(
    (
        {"ok": (True,), "version": _VERSION},
        {"ok": (False,), "reason": re.compile(r"[a-z][a-z_]{0,40}"), "current_version": _VERSION},
        {"answer": ("none",)},
    )
)
_ROUND = {
    "answers": dict.fromkeys(HOSTS, _ANSWER),
    "stored_version": _VERSION,
    "stored_from": _WHOSE,
    "refusals": _COUNT,
    "waited_ms": Some(dict.fromkeys(HOSTS, _COUNT)),
    "reads": dict.fromkeys(HOSTS, (_race.AS_STORED, "other")),
    "files": Some(dict.fromkeys(HOSTS, ("its own", _race.SEED, "other"))),
}
_STATE = re.compile(r"[A-Za-z]?")
_TRIGGER = Either((re.compile(r"[a-z][a-z_]{0,40}"), (None,)))
_GRANT = {
    "state": re.compile(r"[A-Za-z]{1,20}"),
    "trigger": _TRIGGER,
    **dict.fromkeys(("claim", "generation", "version"), _STEP),
}
_REFUSALS = ("version_mismatch", "other_holder", "stale_read_generation", "epoch_stale", "epoch_required", "cas_unissuable")
_NUMBERS = ("version", "current_version", "captured_generation", "owner_generation", "named", "store")
_OUTCOME = {
    "told": re.compile(r"[a-z][a-z_]{0,40}"),
    "named": ("as read", "other", "none"),
    "numbers": Some(dict.fromkeys(_NUMBERS, _YES_OR_NO)),
    "reclaimed": _YES_OR_NO,
    "version": _STEP,
    "generation": _STEP,
    "content": ("before", "its own", "other"),
    "counted": Some(dict.fromkeys(_REFUSALS, _COUNT)),
    "claims_kept": _YES_OR_NO,
}
_STOPPED = {
    "states": [_STATE],
    "early": _COUNT,
    "beats": [_COUNT],
    "waited_ms": _COUNT,
    "drift_ms": _COUNT,
    "epoch_moved": _YES_OR_NO,
    "held": dict.fromkeys(("ordinary", "checked"), _GRANT),
    "reclaimed": dict.fromkeys(("ordinary", "checked", "neighbour"), _GRANT),
    "commits": dict.fromkeys(("ordinary", "checked", "neighbour", "again"), _OUTCOME),
}
_ADVANCED = {
    "exit": range(-64, 256),
    "rows": _STEP,
    "newest": ("its own", "other"),
    "epoch": ("later", "same", "earlier"),
    "epoch_moved": _YES_OR_NO,
    "held": _GRANT,
    "client_file": ("its own", _race.SEED, "other"),
    "commits": dict.fromkeys(("before", "ordinary", "checked", "client", "again"), _OUTCOME),
}
_MS_OR_NONE = Either((_MS, (None,)))
_TENURE = {
    "given": _YES_OR_NO,
    "unsure_ms": _MS,
    **dict.fromkeys(("stood_ms", "gone_ms", "stamped_ms"), _MS_OR_NONE),
    "trigger": _TRIGGER,
    "generation": _STEP,
}
_LIFE = {**dict.fromkeys(("sent", "answered", "gap_ms"), _COUNT), "stamped_ms": _MS}
_KILLED = {
    "clocks": dict.fromkeys(_dead_holder.Clocks._fields, [_MS]),
    "drift_ms": _COUNT,
    "epoch_moved": _YES_OR_NO,
    "held_ms": _COUNT,
    "sweeps": dict.fromkeys(("first", "second", "after", "back"), _COUNT),
    "states": dict.fromkeys(("writer", "coordinator"), [_STATE]),
    "connected": [_COUNT],
    "life": dict.fromkeys(("dead", "live"), _LIFE),
    "grants": dict.fromkeys((*_dead_holder.DEAD, "live"), _TENURE),
    "taken": dict.fromkeys(("reclaim_heartbeat", "reclaim_max_hold"), _STEP),
    "commits": dict.fromkeys((*_dead_holder.DEAD, "again"), _OUTCOME),
}
_LOST = {
    "cuts": dict.fromkeys(
        _lost_answer.CALLS,
        {
            **dict.fromkeys(("met", "logged"), _YES_OR_NO),
            **dict.fromkeys(("kept_ms", "looked_ms"), _COUNT),
            "version": _STEP,
            "content": ("before", "its own", "other"),
            "early": _COUNT,
            "calls": [(*_lost_answer.CALLS.values(), _lost_answer.LOOK_UP)],
        },
    ),
    "commits": dict.fromkeys(_lost_answer.CALLS, _OUTCOME),
}
_MOVED = {
    "by_sec": range(-_dead_holder.APART_SEC, _dead_holder.APART_SEC + 1),
    "ahead_ms": [_MS],
    "drift_ms": _COUNT,
    "ended": ("told", "limit"),
    "exit": range(-64, 256),
    "in_step": _YES_OR_NO,
}


def _control(label: str, changed: list[str], played: dict[str, Any]) -> dict[str, Any]:
    return {"label": (label,), "changed": (changed,), "rounds": [played]}


class Leg(NamedTuple):
    """How the rounds of one leg are judged and read back, and how many it has."""

    judge: Callable[[Any], Verdict]
    read: Callable[[dict[str, Any]], Any]
    rounds: int


class Kind(NamedTuple):
    """What one kind of report has beside the parts that all have."""

    scope: str
    shape: dict[str, Any]
    legs: dict[str, Leg]


def _race_leg(judge: Callable[[Round], Verdict]) -> Leg:
    return Leg(judge, lambda raw: Round(**raw), _race.ROUNDS)


def _fence_leg(judge: Callable[[Any], Verdict], kind: type) -> Leg:
    return Leg(judge, partial(_fence.read_back, kind), _fence.ROUNDS)


def _killed_leg(name: str, judge: Callable[[Any, _dead_holder.Leg], Verdict]) -> Leg:
    return Leg(partial(judge, leg=_dead_holder.LEGS[name]), _dead_holder.read_back, _dead_holder.ROUNDS)


def _lost_leg(judge: Callable[[Any], Verdict]) -> Leg:
    return Leg(judge, _lost_answer.read_back, _lost_answer.ROUNDS)


# Two small moves, the one that the certificates are made in, and one for each leg with the clocks apart.
_MOVES = 3 + sum(leg.clocks.host != 0 for leg in _dead_holder.LEGS.values())

KINDS = {
    "commit-race": Kind(
        "One run of a test. More than one coordinator on a tenant is not supported, and this file promises nothing.",
        {
            "forced_overlap": [_ROUND],
            "shipped_client": [_ROUND],
            "version_check_removed": _control(CONTROL, [DECIDE_FUNCTION], _ROUND),
            "capture": dict.fromkeys(_capture.Captured.__dataclass_fields__, _COUNT),
        },
        {
            "forced_overlap": _race_leg(_race.judge_forced),
            "shipped_client": _race_leg(_race.judge_client),
            "version_check_removed": _race_leg(_race.judge_control),
        },
    ),
    "commit-fence": Kind(
        "One run of a test, with a window made short for it. This file promises nothing.",
        {
            "window_sec": range(1, 600),
            "stopped_writer": [_STOPPED],
            "old_epoch": [_ADVANCED],
            "generation_check_removed": _control(STOPPED_CONTROL, [DECIDE_FUNCTION], _STOPPED),
            "epoch_check_removed": _control(ADVANCED_CONTROL, sorted(_fence.EPOCH_CHECKED_IN), _ADVANCED),
        },
        {
            "stopped_writer": _fence_leg(_fence.judge_stopped, _fence.Stopped),
            "old_epoch": _fence_leg(_fence.judge_advanced, _fence.Advanced),
            "generation_check_removed": _fence_leg(_fence.judge_stopped_control, _fence.Stopped),
            "epoch_check_removed": _fence_leg(_fence.judge_advanced_control, _fence.Advanced),
        },
    ),
    "dead-holder": Kind(
        "One run of a test, with limits made short for it. Two processes were ended and no machine was lost. The second"
        " machine's clock was moved, the first coordinator's in its own process only. More than one coordinator on a"
        " tenant is not supported, and this file promises nothing.",
        {
            "limits_ms": {name: (value,) for name, value in _dead_holder.LIMITS.in_ms().items()},
            "clock_moves": [_MOVED],
            **dict.fromkeys(("clocks_alike", "second_clock_ahead", "second_clock_behind"), [_KILLED]),
            "answer_lost": [_LOST],
            "nobody_looks": _control(SWEEP_CONTROL, [], _KILLED),
            "senders_time": _control(SENDER_CONTROL, ["record_heartbeat"], _KILLED),
            "look_up_forgets": _control(LOOK_UP_CONTROL, [_lost_answer.LOOK_UP], _LOST),
        },
        {
            "clock_moves": Leg(_clocks.judge_moved, lambda raw: _clocks.Moved(**raw), _MOVES),
            **{
                name: _killed_leg(name, _dead_holder.judge_both)
                for name in ("clocks_alike", "second_clock_ahead", "second_clock_behind")
            },
            "answer_lost": _lost_leg(_lost_answer.judge_lost),
            "nobody_looks": _killed_leg("nobody_looks", _dead_holder.judge_without_a_sweep),
            "senders_time": _killed_leg("senders_time", _dead_holder.judge_senders_time),
            "look_up_forgets": _lost_leg(_lost_answer.judge_forgetful),
        },
    ),
}
_HASH = re.compile(r"[0-9a-f]{16}")
_HEAD = {
    "run": re.compile(r"[0-9a-f]{8}"),
    "date": re.compile(r"20\d\d-[01]\d-[0-3]\d"),
    "commit": re.compile(r"[0-9a-f]{40}"),
    "postgres": range(160_000, 300_000),
    "schema": range(1, 1000),
    "hosts": dict.fromkeys(HOSTS, {"machine": _HASH, "boot": _HASH}),
}


def misfits(value: Any, shape: Any, at: str = "report") -> Iterator[str]:
    """Where a value leaves its shape. It names the place, never the value."""
    if isinstance(shape, Either):
        fits = any(not list(misfits(value, one, at)) for one in shape)
    elif isinstance(shape, dict):
        same = isinstance(value, dict) and (value.keys() <= shape.keys() if isinstance(shape, Some) else value.keys() == shape.keys())
        if same:
            for key, inner in value.items():
                yield from misfits(inner, shape[key], f"{at}.{key}")
        fits = same
    elif isinstance(shape, list):
        fits = isinstance(value, list)
        for number, inner in enumerate(value if fits else ()):
            yield from misfits(inner, shape[0], f"{at}[{number}]")
    elif isinstance(shape, range):
        fits = type(value) is int and value in shape
    elif isinstance(shape, re.Pattern):
        fits = isinstance(value, str) and shape.fullmatch(value) is not None
    else:
        fits = any(type(value) is type(one) and value == one for one in shape)
    if not fits:
        yield f"{at} is not what it must be"


def blurred(name: str, value: str, salt: str) -> str:
    """An id as a report shows it: no two runs show the same one alike."""
    return hashlib.sha256(f"{salt} {name} {value}".encode()).hexdigest()[:16]


def verdicts(report: dict[str, Any], kind: str) -> dict[str, Verdict]:
    """Every leg judged from its recorded rounds, and a capture from its counts."""
    judged = {}
    for name, leg in KINDS[kind].legs.items():
        played = report[name]["rounds"] if isinstance(report[name], dict) else report[name]
        judged[name] = _race.judge_leg([leg.read(one) for one in played], leg.judge, leg.rounds)
    if "capture" in report:
        judged["capture"] = _capture.judge(_capture.Captured(**report["capture"]))
    return judged


def problems(report: Any, run: str, kind: str) -> list[Verdict]:
    """Everything that keeps a report from standing for the run it names."""
    found = list(misfits(report, {"scope": (KINDS[kind].scope,), **_HEAD, **KINDS[kind].shape}))
    if not found and report["run"] != run:
        found = ["report.run is another run's"]
    if found:
        return [Verdict(CANNOT_TELL, why) for why in found]
    one, other = (report["hosts"][label] for label in HOSTS)
    shared = [Verdict(CANNOT_TELL, f"the hosts share one {name} id") for name in one if one[name] == other[name]]
    legs = [Verdict(seen.word, f"{leg}: {seen.why}") for leg, seen in verdicts(report, kind).items() if seen.word != PASSED]
    return shared + legs


def written(report: dict[str, Any], private: Iterable[Hidden]) -> str:
    """The report as text, or an error when any value it must not hold is in it."""
    text = json.dumps(report, indent=1, sort_keys=True) + "\n"
    if any(value.reveal() and value.reveal() in text for value in private):
        raise CannotTell("the report holds a value that must stay private")
    return text


def as_rounds(rounds: list[Any]) -> list[dict[str, Any]]:
    return [asdict(one) for one in rounds]
