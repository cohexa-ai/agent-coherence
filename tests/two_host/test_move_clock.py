# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The process that holds a machine's clock wrong puts it right again.

Nothing here moves this computer's clock or touches its services: the process
runs with a stand-in for both, which writes down what it was told.
"""

from __future__ import annotations

import signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from tests.two_host._hosts import REPO_ROOT

_MOVED_SEC, _NOT_YET_SEC, _SOON_SEC = 120, 60, 10
# The wall clock only ever moves in this process's own head.
_STAND_IN = """
import os, pathlib, signal, subprocess, sys, time, types
sys.path.insert(0, {tree!r})
from tests.two_host import _move_clock as it

log, moved = pathlib.Path({log!r}), [0]
real_get = time.clock_gettime_ns

def write(line):
    with log.open("a") as out:
        out.write(line + "\\n")
    if {nagged!r} and not line.startswith("is-active"):
        os.kill(os.getpid(), signal.SIGTERM)

def get(which):
    return real_get(which) + (moved[0] if which == time.CLOCK_REALTIME else 0)

def put(which, now):
    assert which == time.CLOCK_REALTIME
    moved[0] = now - real_get(which)
    write(f"clock {{round(moved[0] / 1e9)}}")

def run(command, **_):
    _, verb, _, service = command
    write(f"{{verb}} {{service}}")
    fine = service in {services!r} if verb == "is-active" else verb not in {broken!r}
    return types.SimpleNamespace(returncode=0 if fine else 1)

it.time = types.SimpleNamespace(clock_gettime_ns=get, clock_settime_ns=put, CLOCK_REALTIME=time.CLOCK_REALTIME,
    CLOCK_MONOTONIC=time.CLOCK_MONOTONIC)
it.subprocess = types.SimpleNamespace(run=run, DEVNULL=subprocess.DEVNULL)
it.hold(int(sys.argv[1]), float(sys.argv[2]))
"""
CHRONY = "chrony.service"
_ASKED = ["is-active chrony.service", "is-active systemd-timesyncd.service"]
_WHOLE = [*_ASKED, "stop chrony.service", "clock 120", "clock 0", "start chrony.service"]


class Held:
    """The process, once it has moved the pretended clock, or has ended."""

    def __init__(self, log: Path, **more: object) -> None:
        self._log = log
        said = {"services": [CHRONY], "broken": [], "nagged": False, "limit": _NOT_YET_SEC, **more}
        script = _STAND_IN.format(tree=str(REPO_ROOT), log=str(log), **said)
        command = [sys.executable, "-c", script, str(_MOVED_SEC), str(said["limit"])]
        self.process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.said = self.process.stdout.readline()

    def did(self) -> list[str]:
        self.process.wait(_SOON_SEC)
        return self._log.read_text().splitlines()

    def close(self) -> None:
        self.process.kill()
        self.process.wait()
        for pipe in (self.process.stdin, self.process.stdout, self.process.stderr):
            pipe.close()


@pytest.fixture
def held(tmp_path: Path) -> Iterator[Callable[..., Held]]:
    started: list[Held] = []

    def start(**more: object) -> Held:
        started.append(Held(tmp_path / f"did-{len(started)}", **more))
        return started[-1]

    yield start
    for one in started:
        one.close()


@pytest.mark.parametrize("ending", ["its input ends", "SIGTERM", "SIGINT", "SIGHUP"])
def test_the_clock_is_put_right_when_the_process_is_told_to_end(ending: str, held: Callable[..., Held]) -> None:
    moved = held()
    assert moved.said == b"moved\n"

    if ending == "its input ends":
        moved.process.stdin.close()
    else:
        moved.process.send_signal(signal.Signals[ending])

    assert moved.did() == _WHOLE


def test_the_clock_is_put_right_after_the_limit_with_the_input_still_open(held: Callable[..., Held]) -> None:
    began = time.monotonic()
    moved = held(limit=0.5)

    assert moved.did() == _WHOLE
    assert time.monotonic() - began >= 0.5
    assert not moved.process.stdin.closed


def test_no_signal_comes_between_the_move_and_the_way_back(held: Callable[..., Held]) -> None:
    assert held(nagged=True).did() == _WHOLE


def test_the_service_that_runs_is_the_one_that_is_stopped_and_started(held: Callable[..., Held]) -> None:
    moved = held(services=["systemd-timesyncd.service"], limit=0)

    service = "systemd-timesyncd.service"
    assert moved.did()[2:] == [f"stop {service}", "clock 120", "clock 0", f"start {service}"]


@pytest.mark.parametrize("services", [[], [CHRONY, "systemd-timesyncd.service"]])
def test_no_clock_is_moved_without_the_one_service_that_would_put_it_right(
    services: list[str], held: Callable[..., Held]
) -> None:
    refused = held(services=services)

    assert refused.said == b""
    assert [line for line in refused.did() if not line.startswith("is-active")] == []
    assert refused.process.returncode == 1


def test_a_service_that_does_not_stop_is_started_again_and_the_clock_stays(held: Callable[..., Held]) -> None:
    refused = held(broken=["stop"])

    assert refused.said == b""
    assert refused.did()[2:] == ["stop chrony.service", "clock 0", "start chrony.service"]
