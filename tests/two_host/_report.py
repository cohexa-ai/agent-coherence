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
from collections.abc import Iterable, Iterator
from dataclasses import asdict
from typing import Any

from tests.two_host import _capture, _race
from tests.two_host._hosts import CannotTell, Hidden
from tests.two_host._race import CANNOT_TELL, PASSED, ROUNDS, Round, Verdict

SCOPE = "One run of a test. More than one coordinator on a tenant is not supported, and this file promises nothing."
CONTROL = "NEGATIVE CONTROL: the store's version check removed, so a write is lost"
HOSTS = ("host-a", "host-b")
LEGS = {
    "forced_overlap": _race.judge_forced,
    "shipped_client": _race.judge_client,
    "version_check_removed": _race.judge_control,
}

_COUNT, _VERSION = range(10_000_000), range(1, 10)
_WHOSE = (*HOSTS, None)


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
_HASH = re.compile(r"[0-9a-f]{16}")
SHAPE = {
    "scope": (SCOPE,),
    "run": re.compile(r"[0-9a-f]{8}"),
    "date": re.compile(r"20\d\d-[01]\d-[0-3]\d"),
    "commit": re.compile(r"[0-9a-f]{40}"),
    "postgres": range(160_000, 300_000),
    "schema": range(1, 1000),
    "hosts": dict.fromkeys(HOSTS, {"machine": _HASH, "boot": _HASH}),
    "forced_overlap": [_ROUND],
    "shipped_client": [_ROUND],
    "version_check_removed": {"label": (CONTROL,), "changed": (["decide_commit_cas"],), "rounds": [_ROUND]},
    "capture": dict.fromkeys(_capture.Captured.__dataclass_fields__, _COUNT),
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


def rounds_of(report: dict[str, Any], leg: str) -> list[Round]:
    played = report[leg]["rounds"] if leg == "version_check_removed" else report[leg]
    return [Round(**one) for one in played]


def verdicts(report: dict[str, Any]) -> dict[str, Verdict]:
    """Every leg judged from its recorded rounds, and the capture from its counts."""
    legs = {leg: _race.judge_leg(rounds_of(report, leg), judge, ROUNDS) for leg, judge in LEGS.items()}
    return {**legs, "capture": _capture.judge(_capture.Captured(**report["capture"]))}


def problems(report: Any, run: str) -> list[Verdict]:
    """Everything that keeps a report from standing for the run it names."""
    found = list(misfits(report, SHAPE))
    if not found and report["run"] != run:
        found = ["report.run is another run's"]
    if found:
        return [Verdict(CANNOT_TELL, why) for why in found]
    one, other = (report["hosts"][label] for label in HOSTS)
    shared = [Verdict(CANNOT_TELL, f"the hosts share one {name} id") for name in one if one[name] == other[name]]
    legs = [Verdict(seen.word, f"{leg}: {seen.why}") for leg, seen in verdicts(report).items() if seen.word != PASSED]
    return shared + legs


def written(report: dict[str, Any], private: Iterable[Hidden]) -> str:
    """The report as text, or an error when any value it must not hold is in it."""
    text = json.dumps(report, indent=1, sort_keys=True) + "\n"
    if any(value.reveal() and value.reveal() in text for value in private):
        raise CannotTell("the report holds a value that must stay private")
    return text


def as_rounds(rounds: list[Round]) -> list[dict[str, Any]]:
    return [asdict(one) for one in rounds]
