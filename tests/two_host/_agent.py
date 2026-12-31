# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""One role of a run between two hosts, in a process of its own. It is not a test module.

The runner starts this file as a script on a host, writes one JSON object per
line to it and reads one back for each. The first line names the role and what
it needs, secrets included, so no secret is ever in an argument or an
environment variable. The first answer carries :func:`facts`: which machine
this is and which code it loaded.

Roles:

``look``    nothing but the first answer
``serve``   a coordinator, until its input ends
``drive``   the documented routes of one coordinator
``volume``  the shipped client, on a workspace of its own
``hold``    the store's owner, beside the database
``park``    stops the process of another role on its host, and lets it go on
``host``    ends processes of its host, and reads and moves its clock
``relay``   a link to the store that loses the answer to a commit
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import uuid
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any

TREE = Path(__file__).resolve().parents[2]
# What the runner sends to a host, and what a digest covers.
SHIPPED = ("src", "tests/two_host", "tests/conformance/_pg_link.py", "examples/cross_host")
SCHEDULED_SHUTDOWN = Path("/run/systemd/shutdown/scheduled")
# The store gives a waiting commit 1.5 s, so the hold ends well inside that.
_HOLD_AFTER_FIRST_SEC = 1.0
_HOLD_WITH_NOBODY_SEC = 3.0
_POLL_SEC = 0.005
# Park lets the process that it stopped go on after this long.
_STOPPED_AT_MOST_SEC = 60.0
_STOPS_WITHIN_SEC = 5.0
_ENDS_WITHIN_SEC = 5.0
# A coordinator gives one request 4 s, and the store is asked again within that.
_ANSWER_KEPT_SEC = 2.0


def tree_digest(files: Iterable[tuple[str, bytes]]) -> str:
    """One digest over names and contents, whatever order they come in."""
    lines = sorted(f"{name} {hashlib.sha256(data).hexdigest()}\n" for name, data in files)
    return hashlib.sha256("".join(lines).encode()).hexdigest()


def shipped_files(tree: Path) -> Iterator[tuple[str, bytes]]:
    for part in SHIPPED:
        for path in (tree / part, *(tree / part).rglob("*")):
            if path.is_file() and "__pycache__" not in path.parts:
                yield path.relative_to(tree).as_posix(), path.read_bytes()


def _text(path: str) -> str:
    try:
        return Path(path).read_text().strip()
    except OSError:
        return ""


def process_state(pid: int) -> tuple[str, str]:
    """A process's state letter and start time, or two empty strings when it
    cannot be seen. An id is given out again, an id with its start time is not."""
    fields = _text(f"/proc/{pid}/stat").rpartition(") ")[2].split()
    return (fields[0], fields[19]) if len(fields) > 19 else ("", "")


def state_of(pid: int, started: str) -> str:
    """The state of the one process that this id and start time name, or nothing when it is gone."""
    state, began = process_state(pid)
    return state if began == started else ""


def own_address() -> str:
    """The address this host sends from, or nothing on a machine with no
    network. Connecting a datagram socket sends nothing."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
        try:
            probe.connect(("192.0.2.1", 9))
        except OSError:
            return ""
        return probe.getsockname()[0]


def seconds_left() -> int | None:
    """Until this host shuts itself down, or ``None`` when nothing is scheduled."""
    fields = dict(line.split("=", 1) for line in _text(str(SCHEDULED_SHUTDOWN)).splitlines() if "=" in line)
    return round(int(fields["USEC"]) / 1e6 - time.time()) if "USEC" in fields else None


def facts() -> dict[str, Any]:
    import ccs  # noqa: PLC0415 - after the path is set

    return {
        "machine": _text("/etc/machine-id"),
        "boot": _text("/proc/sys/kernel/random/boot_id"),
        "boot_is_mounted": "random/boot_id" in _text("/proc/self/mountinfo"),
        "address": own_address(),
        "seconds_left": seconds_left(),
        "code": str(Path(ccs.__file__).resolve().parent),
        "digest": tree_digest(shipped_files(TREE)),
        "pid": os.getpid(),
        "started": process_state(os.getpid())[1],
    }


class Look:
    """Only :func:`facts`."""

    def __init__(self, _: dict[str, Any]) -> None:
        self.hello: dict[str, Any] = {}


def _put_ahead(seconds: float) -> None:
    """Move the wall clock that this process reads, and nothing else on its host."""
    right = time.time
    time.time = lambda: right() + seconds


class Serve:
    """A coordinator of its own root, reachable for as long as this process reads input.

    ``first`` is another coordinator's pin. With it this root joins that
    coordinator's tenant, which is NOT supported: a tenant has one coordinator.
    The race does it to reach the store's own arbitration. ``config`` sets fields
    of its ``LifecycleConfig``, such as how long a silent holder keeps its
    grant. No command has an option for that one. ``ahead`` moves the wall
    clock of this process alone, by so many seconds. A coordinator takes the
    time it sends to the store from there.
    """

    def __init__(self, arg: dict[str, Any]) -> None:
        from ccs.adapters.claude_code import backend_pin  # noqa: PLC0415
        from ccs.adapters.claude_code.lifecycle import LifecycleConfig, ensure_coordinator_handle  # noqa: PLC0415
        from ccs.core.exceptions import BackendBindRefused  # noqa: PLC0415

        os.environ.update(arg["environment"])
        if arg.get("ahead"):
            _put_ahead(arg["ahead"])
        self._count_sweeps()
        self._root = Path(arg["root"])
        self._root.mkdir(parents=True, exist_ok=True)
        self._root = self._root.resolve()
        if arg.get("password"):
            os.environ["CCS_REGISTRY_PASSWORD_FILE"] = _private_file(self._root.parent / "store-password", arg["password"])
        if arg.get("first"):
            backend_pin.write_pin(self._root, self._pin(arg["first"], copied=arg.get("copied", False)))
        config = LifecycleConfig(idle_shutdown_sec=0, **arg.get("config", {}))
        try:
            self._handle = ensure_coordinator_handle(self._root, config=config, **self._routed(arg))
        except BackendBindRefused as refused:
            self.hello = {"refused": refused.cause}
            return
        pin = backend_pin.read_pin(self._root)
        self.hello = {
            "outcome": self._handle.outcome.value,
            "port": self._handle.port,
            "secret": _text(str(self._root / ".coherence" / "hook.secret")),
            "pin": {"tenant": pin.tenant, "root": pin.root, "host": pin.host, "store": pin.store} if pin else None,
        }

    def _count_sweeps(self) -> None:
        """No route says how often the sweep has looked, only what it took back."""
        from ccs.coordinator.service import CoordinatorService  # noqa: PLC0415

        sweep, self._sweeps = CoordinatorService.enforce_liveness, 0

        def counted(*args: Any, **more: Any) -> int:
            taken = sweep(*args, **more)
            self._sweeps += 1
            return taken

        CoordinatorService.enforce_liveness = counted

    def clock(self, _: dict[str, Any]) -> dict[str, Any]:
        """What the coordinator's own clock says, read where it reads it, and
        how many sweeps it has finished."""
        from ccs.core.clock import monotonic_seconds  # noqa: PLC0415

        return {"clock": monotonic_seconds(), "sweeps": self._sweeps}

    def advance(self, ask: dict[str, Any]) -> dict[str, Any]:
        """Advance the epoch as an operator does, with the shipped command. The
        store's settings are in this process's environment. The command must come
        from the tree, since no host has the package installed. Its standard output
        names the store, and this process's own is its answers, so that one is
        dropped and only the exit code is answered."""
        command = [sys.executable, "-P", "-B", "-m", "ccs.cli.coherence_coordinator", "--root", str(self._root)]
        done = subprocess.run(
            [*command, "--advance-epoch", "--reason", ask["reason"]],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            env={**os.environ, "PYTHONPATH": str(TREE / "src")},
            check=False,
        )
        return {"exit": done.returncode}

    def _pin(self, first: dict[str, str], *, copied: bool) -> Any:
        from ccs.adapters.claude_code import backend_pin  # noqa: PLC0415

        if copied:
            return backend_pin.BackendPin("postgres", first["tenant"], first["root"], first["host"], first["store"])
        root, host = backend_pin.native_spelling(self._root), backend_pin.host_stamp()
        return backend_pin.BackendPin("postgres", first["tenant"], root, host, first["store"])

    @staticmethod
    def _routed(arg: dict[str, Any]) -> dict[str, Any]:
        from ccs.adapters.claude_code.server_tls import TlsServerConfig  # noqa: PLC0415

        if not arg.get("certificate"):
            return {}
        return {"bind_host": arg["bind"], "tls": TlsServerConfig(arg["certificate"], arg["key"])}

    def close(self) -> None:
        from ccs.adapters.claude_code.lifecycle import stop_coordinator  # noqa: PLC0415

        if "refused" not in self.hello:
            stop_coordinator(self._root)


def _private_file(path: Path, text: str) -> str:
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as handle:
        handle.write(text)
    return str(path)


def _endpoint(arg: dict[str, Any]) -> Any:
    from ccs.cli._coherence_client import resolve_remote_endpoint  # noqa: PLC0415

    os.environ["CCS_REMOTE_COORDINATOR"] = "1"
    scheme = "https" if arg.get("ca") else "http"
    return resolve_remote_endpoint(arg["address"], arg["port"], arg["secret"], scheme=scheme, ca_file=arg.get("ca"))


class Drive:
    """The documented routes. ``requests`` counts what was sent, one connection
    each. ``session`` and ``epochs`` are what an earlier process of this session
    remembered, for one that comes back in its place."""

    def __init__(self, arg: dict[str, Any]) -> None:
        self._endpoint, self._address = _endpoint(arg), (arg["address"], arg["port"])
        self._session, self._requests = arg.get("session") or str(uuid.uuid4()), 0
        self._epochs: dict[str, str] = arg.get("epochs") or {}
        self._sent_at, self._signs = 0.0, (0, 0, 0.0, 0.0)
        self.hello: dict[str, Any] = {}

    def memory(self, _: dict[str, Any]) -> dict[str, Any]:
        """What this session's process has to know to come back."""
        return {"session": self._session, "epochs": self._epochs}

    def _answer(self, route: str, body: dict[str, Any]) -> dict[str, Any]:
        """What was answered, or nothing: the request may have been carried out
        all the same, and what the store then holds is still worth a look."""
        from ccs.cli._coherence_client import CoordinatorUnavailable  # noqa: PLC0415

        try:
            return self._post(route, body)
        except (CoordinatorUnavailable, urllib.error.HTTPError):
            return {}

    def _post(self, route: str, body: dict[str, Any]) -> dict[str, Any]:
        from ccs.cli._coherence_client import post  # noqa: PLC0415

        self._requests += 1
        self._sent_at = time.monotonic()
        return post(self._endpoint, route, body)

    def status(self, _: dict[str, Any]) -> dict[str, Any]:
        from ccs.cli._coherence_client import get  # noqa: PLC0415

        self._requests += 1
        said = get(self._endpoint, "/status")
        return {"backend": said.get("registry_backend"), "reclaims": said.get("sweep_reclaims_by_trigger")}

    def read(self, ask: dict[str, Any]) -> dict[str, Any]:
        """The version the coordinator holds, and whether it differs from
        ``hash``. The coordinator epoch in the answer goes back with a commit."""
        session = str(uuid.uuid4()) if ask.get("fresh") else self._session
        body = {"session_id": session, "path": ask["path"], "content_hash": ask["hash"], "want_coordinator_epoch": True}
        got = self._post("/hooks/pre-read", body)
        self._epochs[ask["path"]] = got["coordinator_epoch"]
        summary = got.get("summary") or {}
        version = got.get("version", summary.get("current_version"))
        return {"version": version, "differs": got.get("hash_differs", summary.get("hash_differs"))}

    def edit(self, ask: dict[str, Any]) -> dict[str, Any]:
        """Ask for the write grant on a path."""
        return self._named("/hooks/pre-edit", ask["path"])

    def beat(self, ask: dict[str, Any]) -> dict[str, Any]:
        """Show that this session is alive, with a read that changes nothing else."""
        body = {"session_id": self._session, "path": ask["path"], "content_hash": ask["hash"], "verify_only": True}
        return {"answer": self._answer("/hooks/pre-read", body)}

    def live(self, ask: dict[str, Any]) -> dict[str, Any]:
        """From now on send such a read ``every`` so many seconds, for as long as
        this process runs. What was sent before it is the first sign of life."""
        self._signs = 0, 0, 0.0, self._sent_at
        threading.Thread(target=self._live, args=(ask,), daemon=True).start()
        return {}

    def _live(self, ask: dict[str, Any]) -> None:
        while True:
            sent, answered, longest, last = self._signs
            said = self.beat(ask)["answer"]
            # Such a read is also answered when the coordinator could not take it down.
            seen = "status" in said and not said.get("degraded")
            longest = max(longest, time.monotonic() - last)
            self._signs = sent + 1, answered + seen, longest, self._sent_at if seen else last
            time.sleep(ask["every"])

    def lived(self, _: dict[str, Any]) -> dict[str, Any]:
        """The signs of life so far, how long ago the last one that was answered was
        sent, and the longest time that the coordinator can have gone without one:
        from the moment one was sent until the next was answered."""
        sent, answered, longest, last = self._signs
        since = time.monotonic() - last
        return {"sent": sent, "answered": answered, "since": since, "gap": max(longest, since)}

    def leave(self, _: dict[str, Any]) -> dict[str, Any]:
        """End the turn, which gives back every write grant of this session."""
        return {"answer": self._answer("/hooks/session-stop", {"session_id": self._session})}

    def finish(self, ask: dict[str, Any]) -> dict[str, Any]:
        """Commit on the ordinary route, which relies on the grant."""
        return self._named("/hooks/post-edit", ask["path"], success=True, content_hash=ask["hash"])

    def commit(self, ask: dict[str, Any]) -> dict[str, Any]:
        """Commit on the route that names the version it expects."""
        body = {"success": True, "expected_version": ask["expected"], "content_hash": ask["hash"]}
        return self._named("/hooks/post-edit-cas", ask["path"], **body)

    def _named(self, route: str, path: str, **body: Any) -> dict[str, Any]:
        """Send the epoch number of this path's last read along, and say which one it was."""
        number = self._epochs.get(path)
        named = {} if number is None else {"epoch_token": number}
        answer = self._answer(route, {"session_id": self._session, "path": path, **body, **named})
        return {"answer": answer, "sent": number}

    def requests(self, _: dict[str, Any]) -> dict[str, Any]:
        return {"requests": self._requests}

    def decoy(self, ask: dict[str, Any]) -> dict[str, Any]:
        """A bearer in the clear, as a client without TLS would send it."""
        with socket.create_connection(self._address, timeout=5) as plain:
            plain.sendall(b"GET /status HTTP/1.1\r\nAuthorization: Bearer " + ask["bearer"].encode() + b"\r\n\r\n")
        return {"sent": True}


class Volume:
    """``CoherentVolume`` over the same connection a user would configure.
    ``requests`` counts its calls, each of which sends one request or more."""

    def __init__(self, arg: dict[str, Any]) -> None:
        from ccs.adapters.coherent_volume import CoherentVolume  # noqa: PLC0415

        self._root = Path(arg["root"])
        self._root.mkdir(parents=True, exist_ok=True)
        self._volume, self._calls = CoherentVolume(self._root, on_error="strict", remote_endpoint=_endpoint(arg)), 0
        self.hello: dict[str, Any] = {}

    def seed(self, ask: dict[str, Any]) -> dict[str, Any]:
        file = self._root / ask["path"]
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(ask["body"])
        self._calls += 1
        body, version = self._volume.read_with_version(ask["path"])
        return {"body": body.decode(), "version": version}

    def commit(self, ask: dict[str, Any]) -> dict[str, Any]:
        from ccs.core.exceptions import CasVersionConflict, CoherenceError  # noqa: PLC0415

        self._calls += 1
        try:
            won = self._volume.write_cas_at(ask["path"], ask["expected"], ask["body"].encode())
            answer: dict[str, Any] = {"ok": True, "version": won.version}
        except CasVersionConflict as lost:
            answer = {"ok": False, "reason": lost.reason, "current_version": lost.current_version}
        except CoherenceError:
            answer = {}
        return {"answer": answer, "body": (self._root / ask["path"]).read_text()}

    def held(self, ask: dict[str, Any]) -> dict[str, Any]:
        """The epoch number this client would name for a path at a version. Its
        error names none, so what it held is read from inside."""
        volume = self._volume
        return {"number": volume._epochs.for_version(volume._key_of(ask["path"]), ask["expected"])}

    def requests(self, _: dict[str, Any]) -> dict[str, Any]:
        return {"requests": self._calls}


class Hold:
    """The owner's connection, and a second one that can hold one artifact's anchor row."""

    def __init__(self, arg: dict[str, Any]) -> None:
        import psycopg  # noqa: PLC0415 - only the database's host needs it for this role

        # A runner that vanishes must not leave a lock behind.
        waits = "-c lock_timeout=5s -c idle_in_transaction_session_timeout=10s"
        self._connect = lambda **more: psycopg.connect(arg["owner"], options=waits, **more)
        self._watch = self._connect(autocommit=True)
        self.hello: dict[str, Any] = {"server": self._watch.info.server_version}

    def sql(self, ask: dict[str, Any]) -> dict[str, Any]:
        cursor = self._watch.execute(ask["sql"], ask.get("params"))
        rows = cursor.fetchall() if cursor.description else []
        return {"rows": [[value if value is None else str(value) for value in row] for row in rows]}

    def hold(self, ask: dict[str, Any]) -> dict[str, Any]:
        """Lock the anchor row a commit needs, then let go when both named
        connections wait on it inside ``commit_cas``, or when time is up. The
        answer says who was seen waiting, from which address, and when."""
        with self._connect() as holder:
            where = "tenant_id = %s AND artifact_id = %s"
            found = holder.execute(f"SELECT 1 FROM {ask['schema']}.anchor WHERE {where} FOR UPDATE", ask["row"])
            if len(found.fetchall()) != 1:
                return {"held": False, "waiting": {}}
            _say({"held": True})
            return {"held": True, "waiting": self._until_waiting(ask, holder.info.backend_pid)}

    def _until_waiting(self, ask: dict[str, Any], holder: int) -> dict[str, list[Any]]:
        began, first, waiting = time.monotonic(), None, {}
        while set(waiting) != set(ask["names"]):
            now = time.monotonic()
            if now > began + _HOLD_WITH_NOBODY_SEC or (first and now > first + _HOLD_AFTER_FIRST_SEC):
                break
            for name, address in self._behind(ask, holder):
                first = first or now
                waiting.setdefault(name, [address, round((now - began) * 1000)])
            time.sleep(_POLL_SEC)
        return waiting

    def _behind(self, ask: dict[str, Any], holder: int) -> list[tuple[str, str]]:
        """The named connections stuck in a commit behind the holder, directly or in its queue."""
        rows = self._watch.execute(
            "SELECT pid, pg_blocking_pids(pid), application_name, host(client_addr), query"
            " FROM pg_stat_activity WHERE application_name = ANY(%s) AND wait_event_type = 'Lock'",
            (ask["names"],),
        ).fetchall()
        behind = {holder}
        for _ in rows:
            behind |= {pid for pid, blockers, *_ in rows if behind & set(blockers)}
        call = f"{ask['schema']}.commit_cas("
        return [(name, address) for pid, _, name, address, query in rows if pid in behind and call in query]


class Park:
    """Stops one process of this host, which keeps its memory, its files and its
    connections, and lets it go on: when told to, when this process's input
    ends, when nobody reads its answers, on SIGTERM, and after ``limit`` seconds.
    SIGKILL of this process, or another signal that ends it without its cleanup,
    leaves the other one stopped."""

    def __init__(self, arg: dict[str, Any]) -> None:
        self._pid, self._started = arg["pid"], arg["started"]
        self._timer = threading.Timer(arg.get("limit", _STOPPED_AT_MOST_SEC), self._go_on)
        self._timer.daemon = True
        signal.signal(signal.SIGTERM, self._ended)
        self.hello: dict[str, Any] = {}

    def _state(self) -> str:
        return state_of(self._pid, self._started)

    def stop(self, _: dict[str, Any]) -> dict[str, Any]:
        if self._state():
            self._timer.start()
            os.kill(self._pid, signal.SIGSTOP)
            until = time.monotonic() + _STOPS_WITHIN_SEC
            while self._state() != "T" and time.monotonic() < until:
                time.sleep(0.001)
        return {"state": self._state()}

    def resume(self, _: dict[str, Any]) -> dict[str, Any]:
        was = self._state()
        self.close()
        return {"was": was}

    def _go_on(self) -> None:
        if self._state():
            with contextlib.suppress(ProcessLookupError):
                os.kill(self._pid, signal.SIGCONT)

    def _ended(self, *_: Any) -> None:
        # Not close(): this can land inside the timer's own cancel(), which is not re-entrant.
        self._go_on()
        sys.exit(1)

    def close(self) -> None:
        self._go_on()
        self._timer.cancel()


class OnHost:
    """What is done to a host itself. Its clock is moved as root, by
    ``_move_clock.py``, which puts it right when this process or its input ends."""

    def __init__(self, _: dict[str, Any]) -> None:
        self._mover: subprocess.Popen[bytes] | None = None
        self.hello: dict[str, Any] = {}

    def kill(self, ask: dict[str, Any]) -> dict[str, Any]:
        """End processes with SIGKILL, which none of them can act on, and say
        which state each was in before and is in after. One that ended and that
        its parent has not collected is in ``Z``."""
        whom = [(one["pid"], one["started"]) for one in ask["processes"]]
        before = [state_of(*one) for one in whom]
        for (pid, _), state in zip(whom, before, strict=True):
            if state:
                os.kill(pid, signal.SIGKILL)
        until = time.monotonic() + _ENDS_WITHIN_SEC
        while any(state_of(*one) not in ("", "Z") for one in whom) and time.monotonic() < until:
            time.sleep(0.001)
        return {"before": before, "after": [state_of(*one) for one in whom]}

    def clock(self, _: dict[str, Any]) -> dict[str, Any]:
        """What this host's clock says."""
        return {"clock": time.clock_gettime(time.CLOCK_REALTIME)}

    def move(self, ask: dict[str, Any]) -> dict[str, Any]:
        """Move the clock ``by`` so many seconds, for ``limit`` seconds at most."""
        program = ["sudo", "-n", sys.executable, "-I", "-B", str(TREE / "tests/two_host/_move_clock.py")]
        command = [*program, str(ask["by"]), str(ask["limit"])]
        self._mover = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        return {"moved": self._mover.stdout.readline() == b"moved\n"}

    def put_right(self, ask: dict[str, Any]) -> dict[str, Any]:
        """Have the clock put right, or with ``wait`` see it done after the limit alone."""
        if not ask.get("wait"):
            self._mover.stdin.close()
        return {"exit": self._mover.wait(20)}

    def in_step(self, _: dict[str, Any]) -> dict[str, Any]:
        """Whether the service that keeps the clock says that it is right."""
        command = ["timedatectl", "show", "-p", "NTPSynchronized", "--value"]
        return {"in_step": subprocess.run(command, capture_output=True, check=False).stdout == b"yes\n"}

    def close(self) -> None:
        if self._mover:
            self._mover.stdin.close()
            self._mover.wait()


class Relay:
    """``FaultyLink`` on this host, in front of the store's server. A lost
    answer is kept until it is let go, or for ``_ANSWER_KEPT_SEC``, and then the
    link closes."""

    def __init__(self, arg: dict[str, Any]) -> None:
        sys.path.append(str(TREE))
        from tests.conformance._pg_link import FaultyLink, Loss, Tls  # noqa: PLC0415

        tls = Tls(**arg["tls"]) if arg.get("tls") else None
        self._link, self._loss = FaultyLink(tuple(arg["server"]), arg["listen"], tls), Loss.ANSWER
        self._met, self._go_on, self._gone = threading.Event(), threading.Event(), threading.Event()
        self._kept, self._from = 0.0, 0
        self.hello: dict[str, Any] = {"port": self._link.port}

    def lose(self, ask: dict[str, Any]) -> dict[str, Any]:
        """Lose the store's answer to the next call of ``function``."""
        for event in (self._met, self._go_on, self._gone):
            event.clear()
        self._link.to_lose.clear()
        self._from = len(self._link.commits())
        self._link.lose(ask["function"], self._loss, self._keep)
        return {}

    def _keep(self) -> None:
        began = time.monotonic()
        self._met.set()
        self._go_on.wait(_ANSWER_KEPT_SEC)
        self._kept = time.monotonic() - began
        self._gone.set()

    def met(self, _: dict[str, Any]) -> dict[str, Any]:
        """Whether the call came, and the store's answer to it is kept here now."""
        return {"met": self._met.wait(10)}

    def let_go(self, _: dict[str, Any]) -> dict[str, Any]:
        """Close the link with the answer unsent, and say how long it was kept."""
        self._go_on.set()
        return {"kept": self._kept if self._gone.wait(1) else None}

    def seen(self, _: dict[str, Any]) -> dict[str, Any]:
        """The commits and the questions about one since the last ``lose``, in order."""
        return {"calls": self._link.commits()[self._from :]}

    def close(self) -> None:
        self._link.close()


ROLES = {
    "look": Look,
    "serve": Serve,
    "drive": Drive,
    "volume": Volume,
    "hold": Hold,
    "park": Park,
    "host": OnHost,
    "relay": Relay,
}


def _say(answer: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(answer) + "\n")
    sys.stdout.flush()


def main() -> None:
    first = json.loads(sys.stdin.readline())
    role = ROLES[first["role"]](first)
    _say({**facts(), **role.hello})
    try:
        for line in sys.stdin:
            ask = json.loads(line)
            try:
                _say(getattr(role, ask["do"])(ask))
            except Exception as error:  # noqa: BLE001 - the runner judges it: no answer is not a verdict
                _say({"error": type(error).__name__})
    finally:
        if isinstance(role, (Serve, Park, OnHost, Relay)):
            role.close()


if __name__ == "__main__":
    sys.path[:0] = [str(TREE / "src")]
    main()
