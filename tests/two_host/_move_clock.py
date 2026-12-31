# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Hold this machine's wall clock wrong, and put it right again. Not a test module.

``_agent.py`` runs this file as root, on a machine that is there for the test::

    sudo -n python3 _move_clock.py <seconds to move it by> <seconds to hold it at most>

It stops the service that keeps the clock right, moves the clock, prints
``moved`` and waits. The clock is put right when its input ends, on SIGTERM,
and after the limit, whichever comes first. So it is right again when the runner,
the agent or the connection between them is gone, and the limit covers a
connection that hangs without an end. The limit is counted on the monotonic
clock, so the move does not change it.

Right is where the clock would be had nobody moved it, which the monotonic
clock says. No program can set that one, and it does not jump. The service is
stopped and never disabled, so a boot starts it. A boot is also what puts the
clock right after a SIGKILL of this process, which nothing here sends.
"""

from __future__ import annotations

import os
import select
import signal
import subprocess
import sys
import time

# What keeps the time on the machines this was written for. One of them runs.
SERVICES = ("chrony.service", "systemd-timesyncd.service")


def _wall_ahead_ns() -> int:
    """How far the wall clock is ahead of the monotonic one."""
    return time.clock_gettime_ns(time.CLOCK_REALTIME) - time.clock_gettime_ns(time.CLOCK_MONOTONIC)


def _set_wall_ahead_ns(ahead: int) -> None:
    time.clock_settime_ns(time.CLOCK_REALTIME, time.clock_gettime_ns(time.CLOCK_MONOTONIC) + ahead)


def _service(verb: str, service: str) -> bool:
    command = ["systemctl", verb, "--quiet", service]
    return subprocess.run(command, stdin=subprocess.DEVNULL, check=False).returncode == 0


def _told_to_end() -> int:
    """A descriptor that a signal to end makes readable. No signal raises here,
    so none can come between the move and the way back."""
    readable, written = os.pipe()
    os.set_blocking(written, False)
    signal.set_wakeup_fd(written)
    for each in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(each, lambda *_: None)
    return readable


def hold(moved_by_sec: int, at_most_sec: float) -> None:
    """Move the clock and wait. It is right again when this returns or raises."""
    running = [service for service in SERVICES if _service("is-active", service)]
    if len(running) != 1:
        # Nothing would then put right what is left over at the end.
        raise SystemExit(f"{len(running)} of {', '.join(SERVICES)} run here, not one")
    told, right = _told_to_end(), _wall_ahead_ns()
    try:
        # The service would step the clock back.
        if not _service("stop", running[0]):
            raise SystemExit(f"{running[0]} does not stop")
        _set_wall_ahead_ns(right + moved_by_sec * 10**9)
        print("moved", flush=True)
        select.select([sys.stdin, told], [], [], at_most_sec)
    finally:
        try:
            _set_wall_ahead_ns(right)
        finally:
            _service("start", running[0])


if __name__ == "__main__":
    hold(int(sys.argv[1]), float(sys.argv[2]))
