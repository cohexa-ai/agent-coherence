# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The hosts of a run, and the agents that run on them. Not a test module.

pytest runs on the operator's machine and speaks to one ``_agent.py`` process
per role over a pipe, one JSON line each way, each with a deadline. A host is
a command prefix: ``ssh`` with a config file, or nothing for this machine.

What must not be printed is held in :class:`Hidden`, whose repr is a fixed
word, since pytest prints the values of a failed check.
"""

from __future__ import annotations

import contextlib
import io
import ipaddress
import json
import queue
import re
import secrets
import subprocess
import tarfile
import threading
from collections.abc import Iterable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from tests.two_host._agent import SHIPPED, tree_digest

REPO_ROOT = Path(__file__).resolve().parents[2]
ANSWER_WITHIN_SEC = 30.0
_RUN_FOLDER = re.compile(r"/[\w./-]+/two-host-runs/[0-9a-f]{16}", re.ASCII)
# What an agent says about its host, its coordinator's secret and the tenant.
_PRIVATE = frozenset({"machine", "boot", "address", "secret", "pin", "code"})


class Hidden:
    """A value that no repr, assertion or traceback shows."""

    __slots__ = ("_value",)

    def __init__(self, value: Any) -> None:
        self._value = value

    def reveal(self) -> Any:
        return self._value

    def __repr__(self) -> str:
        return "<hidden>"

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Hidden) and self._value == other._value

    def __hash__(self) -> int:
        return hash(self._value)


class CannotTell(RuntimeError):
    """The run shows nothing either way. Never a verdict on the store."""


class HostFailed(CannotTell):
    """A host or an agent did not answer."""


class Refused(CannotTell):
    """The run must not go on: what it would report would not be true."""


@dataclass(frozen=True)
class Host:
    """One host of a run. ``folder`` is this run's own directory there, and
    ``log`` the private file here that keeps what its commands complain about."""

    label: str
    log: Path
    prefix: Hidden = Hidden(())
    python: str = "python3"
    folder: str = ""
    tree: str = str(REPO_ROOT)
    address: Hidden = Hidden("127.0.0.1")
    # What every agent of this host must say of itself, once it is known.
    identity: Hidden | None = None

    def command(self, script: str) -> list[str]:
        prefix = self.prefix.reveal()
        return [*prefix, script] if prefix else ["/bin/sh", "-c", script]

    def run(self, script: str, data: bytes = b"", within: float = 60) -> bytes:
        """The output of a shell script, or :class:`HostFailed` with its exit code and nothing it printed."""
        try:
            done = subprocess.run(self.command(script), input=data, capture_output=True, timeout=within, check=False)
        except subprocess.TimeoutExpired:
            raise HostFailed(f"{self.label}: no answer within {within:.0f} s") from None
        with self.log.open("ab") as log:
            log.write(done.stderr)
        if done.returncode:
            raise HostFailed(f"{self.label}: exit {done.returncode} from {script.split()[0]}")
        return done.stdout


class Agent:
    """One role on one host, for as long as its input stays open."""

    def __init__(self, host: Host, role: str, **arg: Any) -> None:
        self.name, self._log = f"{role} on {host.label}", host.log.open("ab")
        script = f"exec {host.python} -I -B {host.tree}/tests/two_host/_agent.py"
        # Its own session: Ctrl-C is for pytest, which then ends its agents in order.
        self._process = subprocess.Popen(
            host.command(script),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self._log,
            start_new_session=True,
        )
        self._answers: queue.Queue[bytes] = queue.Queue()
        threading.Thread(target=self._listen, daemon=True).start()
        self.send(role=role, **arg)
        self.hello = {key: Hidden(value) if key in _PRIVATE else value for key, value in self.answer().items()}
        if host.identity not in (None, identity_of(self.hello)):
            self.close()
            raise Refused(f"{self.name}: another machine or other code than the run began with")

    def _listen(self) -> None:
        for line in self._process.stdout:
            self._answers.put(line)
        self._answers.put(b"")

    def send(self, **ask: Any) -> None:
        try:
            self._process.stdin.write(json.dumps(ask).encode() + b"\n")
            self._process.stdin.flush()
        except OSError:
            raise HostFailed(f"{self.name}: gone") from None

    def answer(self, within: float = ANSWER_WITHIN_SEC) -> dict[str, Any]:
        try:
            line = self._answers.get(timeout=within)
        except queue.Empty:
            # A late answer would be taken for the answer to the next question.
            self._process.kill()
            raise HostFailed(f"{self.name}: no answer within {within:.0f} s") from None
        if not line:
            self._answers.put(b"")
            raise HostFailed(f"{self.name}: ended")
        said = json.loads(line)
        if "error" in said:
            raise HostFailed(f"{self.name}: {said['error']}")
        return said

    def unread(self) -> int:
        """How many answers have come that nobody has taken."""
        return self._answers.qsize()

    def ask(self, do: str, **more: Any) -> dict[str, Any]:
        self.send(do=do, **more)
        return self.answer()

    def close(self) -> None:
        """Ends the input, which ends the agent, and the process itself if that is not enough."""
        try:
            self._process.stdin.close()
            self._process.wait(15)
        except (OSError, subprocess.TimeoutExpired):
            self._process.kill()
            self._process.wait()
        self._log.close()


def identity_of(hello: dict[str, Any]) -> Hidden:
    """Which machine an agent runs on, and which code it loaded."""
    return Hidden((*(hello[name].reveal() for name in ("machine", "boot", "code")), hello["digest"]))


def address_of(hello: dict[str, Any]) -> Hidden:
    """Where a host says it is, once that is an address: the other host's scripts name it."""
    said = hello["address"].reveal()
    try:
        return Hidden(str(ipaddress.IPv4Address(said)))
    except ValueError:
        raise Refused("a host did not name an IPv4 address of its own") from None


def check_two_machines(first: dict[str, Any], second: dict[str, Any]) -> None:
    """Refuse a pair that is not two machines, or that cannot show that it is.
    Containers on one machine have ids of their own and one boot id, unless
    something is mounted over it."""
    for name in ("machine", "boot"):
        ids = first[name].reveal(), second[name].reveal()
        if not all(ids):
            raise Refused(f"cannot tell whether these are two machines: no {name} id")
        if ids[0] == ids[1]:
            raise Refused(f"one machine, not two: the same {name} id")
    if first["boot_is_mounted"] or second["boot_is_mounted"]:
        raise Refused("cannot tell whether these are two machines: the boot id is mounted over")


def check_code(hello: dict[str, Any], tree: str, digest: str) -> None:
    """Refuse an agent that runs anything but the shipped tree."""
    loaded = hello["code"].reveal(), hello["digest"]
    if loaded != (f"{tree}/src/ccs", digest):
        raise Refused("an agent runs other code than the commit it was sent")


def look(host: Host) -> dict[str, Any]:
    """What one agent says of a host."""
    agent = Agent(host, "look")
    agent.close()
    return agent.hello


def check_time_left(hosts: Iterable[Host], needed: float) -> None:
    """Refuse a leg that a host would end by shutting itself down."""
    for host in hosts:
        left = look(host)["seconds_left"]
        if left is not None and left < needed:
            raise Refused(f"{host.label} shuts itself down in {left} s, before this leg could end")


def _git(*args: str) -> bytes:
    done = subprocess.run(["git", "-C", str(REPO_ROOT), *args], capture_output=True, check=False)
    if done.returncode:
        raise Refused(f"git {args[0]} failed in the checkout")
    return done.stdout


def clean_commit() -> str:
    """The checkout's commit, or a refusal when the checkout holds anything else."""
    if _git("status", "--porcelain").strip():
        raise Refused("the checkout has changes that are not committed: the report could not name the code")
    return _git("rev-parse", "HEAD").decode().strip()


def archive(commit: str) -> tuple[bytes, str]:
    """The shipped part of a commit as a tar file, and its digest."""
    data = _git("archive", "--format=tar", commit, "--", *SHIPPED)
    with tarfile.open(fileobj=io.BytesIO(data)) as tar:
        files = [(entry.name, tar.extractfile(entry).read()) for entry in tar if entry.isfile()]
    return data, tree_digest(files)


def _own_folder(folder: str) -> str:
    """The folder, once it is one that a run made. Every script uses it unquoted."""
    if not _RUN_FOLDER.fullmatch(folder):
        raise Refused("not a directory that a run made, or one with unusual characters in its path")
    return folder


def remove(hosts: Iterable[Host]) -> None:
    """Delete this run's own directory on every host, with the keys and the capture in it."""
    left = []
    for host in hosts:
        try:
            host.run(f"rm -rf {_own_folder(host.folder)}")
        except HostFailed:
            left.append(host.label)
    if left:
        raise HostFailed(f"the run's directory is still on {' and '.join(left)}, in ~/two-host-runs")


def ship(host: Host, data: bytes) -> Host:
    """The host with a new private directory for this run that holds the tree."""
    name = f"two-host-runs/{secrets.token_hex(8)}"
    unpack = f"umask 077 && mkdir -p ~/{name}/tree && tar -C ~/{name}/tree -xf - && cd ~/{name} && pwd -P"
    try:
        folder = _own_folder(host.run(unpack, data).decode().rstrip("\n"))
    except CannotTell:
        # Nobody else learns of the directory. A host that is gone keeps it.
        with contextlib.suppress(HostFailed):
            host.run(f"rm -rf ~/{name}")
        raise
    return replace(host, folder=folder, tree=f"{folder}/tree")
