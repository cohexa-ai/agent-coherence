# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Invented rounds of the commit fence test, and an invented report of a run
that passed. Not a test module."""

from __future__ import annotations

import json
from dataclasses import replace
from functools import cache
from typing import Any

from tests.two_host import _fence, _report
from tests.two_host._fence import HELD, LANDED, LANDED_CHECKED, RECLAIMED, Advanced, Outcome, Stopped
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
