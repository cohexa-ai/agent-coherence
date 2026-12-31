# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""``agent-coherence-coordinator --serve``: a coordinator run in the foreground
by a service manager, and what its mark in ``.coherence`` keeps clients from
doing while it is down.

What a signal, an exit code or a readiness message does shows only in a real
process, so most tests start one. Every process signalled here is a child the
test started and reaps."""

from __future__ import annotations

import getpass
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace

import pytest

from ccs.adapters.claude_code import lifecycle
from ccs.adapters.claude_code.lifecycle import (
    LifecycleConfig,
    ensure_coordinator,
    read_port_from_file,
    stop_coordinator,
)
from ccs.adapters.claude_code.store_check import StoreCheckOutcome, check_store
from ccs.adapters.coherent_volume import CoherentVolume
from ccs.adapters.substrate import SubstrateCoordinatorSession
from ccs.cli import _serve, coherence_coordinator, coherence_status
from ccs.cli._coherence_client import CoordinatorUnavailable, get, resolve_endpoint
from ccs.coordinator.sqlite_registry import SchemaVersionError, SqliteArtifactRegistry
from ccs.core.exceptions import (
    BIND_CAUSE_STORE_REFUSED,
    BIND_CAUSE_STORE_UNAVAILABLE,
    BackendBindRefused,
    CoherenceDegradedWarning,
    CoherenceError,
    CoordinatorUnreachable,
)

_SRC_DIR = Path(__file__).resolve().parents[1] / "src"
_COMMAND = ("-P", "-m", "ccs.cli.coherence_coordinator")

#: Loaded by every child before its own code; each part is switched on by a
#: variable the test sets.
_SHIM = """\
import os
import sys
import time

if os.environ.get("SHIM_BINDS"):
    def note_bind(event, args, path=os.environ["SHIM_BINDS"]):
        if event == "socket.bind" and isinstance(args[1], tuple):
            with open(path, "a") as handle:
                handle.write(f"{args[1][0]}\\n")
    sys.addaudithook(note_bind)
if os.environ.get("SHIM_LONG_IDLE"):
    from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer
    CoordinatorHTTPServer.idle_seconds = property(lambda self: 3600.0)
    real_sleep = time.sleep
    time.sleep = lambda seconds: real_sleep(min(seconds, 0.02))
if os.environ.get("SHIM_STOP_RAISES_ONCE"):
    from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer
    real_shutdown = CoordinatorHTTPServer.shutdown
    failed = []
    def shutdown(self):
        real_shutdown(self)
        if not failed:
            failed.append(True)
            raise OSError("the first stop fails")
    CoordinatorHTTPServer.shutdown = shutdown
if os.environ.get("SHIM_STOP_IN_THE_DISK_PROBE"):
    import signal
    real_open = os.open
    def open_then_stop(path, *args, **options):
        fd = real_open(path, *args, **options)
        if "fold-probe-" in os.fspath(path):
            os.open = real_open
            os.kill(os.getpid(), signal.SIGTERM)
        return fd
    os.open = open_then_stop
if os.environ.get("SHIM_STOP_ORDER"):
    import atexit
    from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
    order = []
    def note(name, target, attribute):
        real = getattr(target, attribute)
        def noted(*args, **options):
            order.append(name)
            return real(*args, **options)
        setattr(target, attribute, noted)
    real_init = SqliteArtifactRegistry.__init__
    def init(self, *args, **options):
        real_init(self, *args, **options)
        note("leases stopped", self._effect_leases, "stop")
        note("lock freed", self, "_release_writer_lock")
    SqliteArtifactRegistry.__init__ = init
    def write_order():
        with open(os.environ["SHIM_STOP_ORDER"], "w") as handle:
            handle.write(", ".join(order))
    # Set after the start's own exit hooks, so it runs before them.
    from ccs.cli import _serve
    real_run = _serve.run_until_stopped
    def run_until_stopped(root):
        atexit.register(write_order)
        real_run(root)
    _serve.run_until_stopped = run_until_stopped
if os.environ.get("SHIM_STOP_IN_THE_STORE_CHECK"):
    import signal
    from ccs.cli import _serve
    def stop_in_the_check(root):
        os.kill(os.getpid(), signal.SIGTERM)
        raise AssertionError("the signal was not taken")
    _serve.check_store = stop_in_the_check
"""


class _Child:
    """A command run as a process of its own, with both of its streams kept."""

    def __init__(self, folder: Path, args: list[str], env: dict[str, str], ignore_sigint: bool) -> None:
        folder.mkdir()
        self._out, self._err = folder / "out", folder / "err"
        with open(self._out, "wb") as out, open(self._err, "wb") as errors:
            self.process = subprocess.Popen(
                [sys.executable, *_COMMAND, *args], env=env, stdin=subprocess.DEVNULL, stdout=out, stderr=errors,
                preexec_fn=(lambda: signal.signal(signal.SIGINT, signal.SIG_IGN)) if ignore_sigint else None,
            )

    @property
    def out(self) -> str:
        return self._out.read_text(encoding="utf-8")

    @property
    def err(self) -> str:
        return self._err.read_text(encoding="utf-8")

    def port(self) -> int:
        """The port it prints once it serves."""
        _wait_for(lambda: self.out.endswith("\n") or self.process.poll() is not None, "the port line")
        assert self.out.startswith("port="), f"exit {self.process.poll()}: {self.err}"
        return int(self.out.removeprefix("port="))

    def exit_code(self) -> int:
        return self.process.wait(timeout=30)


@pytest.fixture
def run_command(tmp_path: Path) -> Iterator[Callable[..., _Child]]:
    shim = tmp_path / "shim"
    shim.mkdir()
    (shim / "sitecustomize.py").write_text(_SHIM, encoding="utf-8")
    children: list[_Child] = []

    def run(*args: str, ignore_sigint: bool = False, **variables: str) -> _Child:
        env = {key: value for key, value in os.environ.items() if not key.startswith("CCS_")}
        env.update(PYTHONPATH=os.pathsep.join([str(shim), str(_SRC_DIR)]), **variables)
        child = _Child(tmp_path / f"child-{len(children)}", list(args), env, ignore_sigint)
        children.append(child)
        return child

    yield run
    for child in children:
        if child.process.poll() is None:
            child.process.kill()
        child.process.wait(timeout=30)


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    root = tmp_path / "workspace"
    root.mkdir()
    return root.resolve()


def _wait_for(condition: Callable[[], object], what: str, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.02)


def _answers(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.settimeout(2.0)
        return probe.connect_ex(("127.0.0.1", port)) == 0


def _mark(workspace: Path) -> Path:
    return workspace / ".coherence" / "service"


def _assert_stopped(workspace: Path) -> None:
    assert read_port_from_file(workspace / ".coherence" / "server.pid") is None
    assert check_store(workspace).outcome is StoreCheckOutcome.CURRENT, "the workspace lock or the store is not free"
    assert not (workspace / ".coherence" / "state.db-wal").exists(), "the store was not closed"


# --- running ----------------------------------------------------------------


def test_a_served_coordinator_outlives_the_idle_stop(run_command, tmp_path: Path, workspace: Path) -> None:
    """The control is the worker the command starts by default: with the same
    clock, an hour without a request, it stops."""
    other = tmp_path / "other"
    other.mkdir()
    served = run_command("--serve", "--root", str(workspace), SHIM_LONG_IDLE="1")
    port = served.port()
    worker = run_command("--_daemonized", "--root", str(other), SHIM_LONG_IDLE="1")

    assert worker.exit_code() == 0
    time.sleep(0.5)

    assert served.process.poll() is None
    assert _answers(port)


def test_serve_binds_loopback_whatever_the_environment_allows(run_command, tmp_path: Path, workspace: Path) -> None:
    binds = tmp_path / "binds"
    served = run_command(
        "--serve", "--root", str(workspace), SHIM_BINDS=str(binds),
        CCS_REMOTE_COORDINATOR="1", CCS_SERVE_TLS_CERT_FILE="/absent.pem", CCS_SERVE_TLS_KEY_FILE="/absent.key",
    )
    served.port()

    assert set(binds.read_text(encoding="utf-8").split()) == {"127.0.0.1"}


@pytest.mark.parametrize("stop_signal", [signal.SIGTERM, signal.SIGINT], ids=["SIGTERM", "SIGINT"])
def test_a_signal_stops_it_cleanly_with_exit_0(run_command, workspace: Path, stop_signal: signal.Signals) -> None:
    """Started with SIGINT ignored, as a shell starts a background job."""
    served = run_command("--serve", "--root", str(workspace), ignore_sigint=True)
    port = served.port()

    served.process.send_signal(stop_signal)

    assert served.exit_code() == 0, served.err
    assert not _answers(port)
    assert "Traceback" not in served.err
    _assert_stopped(workspace)


def test_a_signal_closes_the_store_before_the_process_exits(run_command, tmp_path: Path, workspace: Path) -> None:
    """The writer lock is kept until the process has ended when nothing closes
    the store, and its exit hooks do not."""
    order = tmp_path / "order"
    served = run_command("--serve", "--root", str(workspace), SHIM_STOP_ORDER=str(order))
    served.port()

    served.process.send_signal(signal.SIGTERM)

    assert served.exit_code() == 0, served.err
    assert order.read_text(encoding="utf-8") == "leases stopped, lock freed"


@pytest.mark.parametrize("ended_by", [signal.SIGTERM, signal.SIGKILL], ids=["stop", "crash"])
def test_a_start_right_after_the_last_one_ended_serves_or_is_to_be_retried(
    run_command, workspace: Path, ended_by: signal.Signals
) -> None:
    """As a service manager restarts it, without waiting for the locks."""
    first = run_command("--serve", "--root", str(workspace))
    first.port()
    first.process.send_signal(ended_by)

    for _attempt in range(10):
        served = run_command("--serve", "--root", str(workspace))
        _wait_for(lambda child=served: child.out or child.process.poll() is not None, "a port or an exit")
        if served.out:
            break
        assert served.exit_code() == 3, served.err

    assert _answers(served.port()), served.err


def test_a_signal_lost_in_the_start_still_stops_it(run_command, workspace: Path) -> None:
    """The start's disk probe removes what it made, and that removal fails here
    while the signal's exception passes: the failure takes its place."""
    served = run_command("--serve", "--root", str(workspace), SHIM_STOP_IN_THE_DISK_PROBE="1")

    assert served.exit_code() == 0, served.err
    assert "fold-probe-" in str(os.listdir(workspace / ".coherence")), "the signal did not come in the probe"
    assert "Traceback" not in served.err
    _assert_stopped(workspace)


def test_a_signal_while_a_failed_start_is_explained_stops_it_with_exit_0(run_command, workspace: Path) -> None:
    (workspace / ".coherence").mkdir(mode=0o700)
    _no_store(workspace / ".coherence")

    served = run_command("--serve", "--root", str(workspace), SHIM_STOP_IN_THE_STORE_CHECK="1")

    assert served.exit_code() == 0, served.err
    assert "Traceback" not in served.err


def test_a_drain_stops_it_with_exit_0(run_command, workspace: Path) -> None:
    served = run_command("--serve", "--root", str(workspace))
    served.port()

    drain = run_command("--root", str(workspace), "--prepare-for-migration")

    assert drain.exit_code() == 0, drain.err
    assert served.exit_code() == 0
    _assert_stopped(workspace)


@pytest.mark.parametrize("stopped_by", ["signal", "drain"])
def test_a_stop_that_fails_once_is_repeated(run_command, workspace: Path, stopped_by: str) -> None:
    """A stop that raises keeps the workspace lock. With no idle watcher to
    repeat it, the process would hold the lock for good."""
    served = run_command("--serve", "--root", str(workspace), SHIM_STOP_RAISES_ONCE="1")
    served.port()

    if stopped_by == "signal":
        served.process.send_signal(signal.SIGTERM)
    else:
        run_command("--root", str(workspace), "--prepare-for-migration")

    assert served.exit_code() == 0, served.err
    assert "the first stop fails" in served.err, "the stop did not fail, so nothing was repeated"
    _assert_stopped(workspace)


def test_the_service_manager_is_told_once_the_coordinator_answers(run_command, workspace: Path) -> None:
    # Not under tmp_path: its length can pass the limit on a socket's path.
    folder = Path(tempfile.mkdtemp(prefix="ccs-"))
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as manager:
            manager.bind(str(folder / "notify"))
            manager.settimeout(30)
            run_command("--serve", "--root", str(workspace), NOTIFY_SOCKET=str(folder / "notify"))
            message = manager.recv(1024)
            port = read_port_from_file(workspace / ".coherence" / "server.pid")
            assert message == b"READY=1"
            assert port is not None and _answers(port)
    finally:
        shutil.rmtree(folder)


def test_quiet_serve_prints_no_port(run_command, workspace: Path) -> None:
    served = run_command("--serve", "--quiet", "--root", str(workspace))
    _wait_for(lambda: "coordinator spawned" in served.err, "the start")

    served.process.send_signal(signal.SIGTERM)

    assert served.exit_code() == 0
    assert served.out == ""


# --- what a refused start tells the service manager ---------------------------


def test_a_second_serve_exits_3_and_leaves_the_first_running(run_command, workspace: Path) -> None:
    first = run_command("--serve", "--root", str(workspace))
    port = first.port()

    second = run_command("--serve", "--root", str(workspace))

    assert second.exit_code() == 3
    assert f"pid {first.process.pid}, port {port}" in second.err
    assert "--prepare-for-migration" in second.err
    assert second.out == ""
    assert first.process.poll() is None and _answers(port)


def _newer_store(state_dir: Path) -> None:
    with sqlite3.connect(state_dir / "state.db") as connection:
        connection.execute("CREATE TABLE artifacts (id TEXT)")
        connection.execute("PRAGMA user_version = 9999")
    connection.close()


def _no_store(state_dir: Path) -> None:
    (state_dir / "state.db").write_bytes(b"not a database, and longer than a header. " * 40)


def _linked_key(state_dir: Path) -> None:
    (state_dir / "hook.secret").symlink_to(state_dir.parent / "elsewhere")


@pytest.mark.parametrize("damage", [_newer_store, _no_store, _linked_key])
def test_a_start_that_cannot_succeed_later_exits_2_with_one_line_and_no_mark(
    run_command, workspace: Path, damage: Callable[[Path], None]
) -> None:
    state_dir = workspace / ".coherence"
    state_dir.mkdir(mode=0o700)
    damage(state_dir)

    served = run_command("--serve", "--root", str(workspace))

    assert served.exit_code() == 2, served.err
    refusals = [line for line in served.err.splitlines() if line.startswith("agent-coherence-coordinator: ")]
    assert len(refusals) == 1 and str(state_dir) in refusals[0]
    assert "Traceback" not in served.err
    assert not _mark(workspace).exists()


def test_a_link_at_the_name_of_the_mark_is_refused_and_not_followed(run_command, workspace: Path) -> None:
    (workspace / ".coherence").mkdir(mode=0o700)
    _mark(workspace).symlink_to(workspace / "elsewhere")

    served = run_command("--serve", "--root", str(workspace))

    assert served.exit_code() == 2, served.err
    assert str(_mark(workspace)) in served.err
    assert _mark(workspace).is_symlink() and not (workspace / "elsewhere").exists()


_as_root = pytest.mark.skipif(os.geteuid() == 0, reason="root may use every file")


@_as_root
@pytest.mark.parametrize("mode", [0o500, 0o600, 0o000], ids=oct)
def test_a_workspace_this_user_cannot_write_exits_2_on_one_line(run_command, workspace: Path, mode: int) -> None:
    workspace.chmod(mode)
    try:
        served = run_command("--serve", "--root", str(workspace))

        assert served.exit_code() == 2, served.err
        assert f"this user may not use {workspace};" in served.err
        assert "Traceback" not in served.err
    finally:
        workspace.chmod(0o700)


@_as_root
@pytest.mark.parametrize("name", ["server.pid", "state.db", "state.db.writer-lock", "hook.secret"])
def test_a_state_file_this_user_cannot_open_exits_2_and_names_the_cause(
    run_command, workspace: Path, name: str
) -> None:
    """Each stands for a file that a start or a key rotation as another user left."""
    first = run_command("--serve", "--root", str(workspace))
    first.port()
    first.process.send_signal(signal.SIGTERM)
    assert first.exit_code() == 0
    (workspace / ".coherence" / name).chmod(0)

    served = run_command("--serve", "--root", str(workspace))

    assert served.exit_code() == 2, served.err
    assert f"this user may not use {workspace / '.coherence' / name};" in served.err
    assert "Traceback" not in served.err


@_as_root
def test_a_read_only_disk_is_not_taken_for_another_users(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], own_signal_handlers: None, workspace: Path
) -> None:
    """Nobody may write there, the owner included, until the disk is writable again."""
    monkeypatch.setattr(os, "statvfs", lambda _path: SimpleNamespace(f_flag=os.ST_RDONLY))
    workspace.chmod(0o500)
    try:
        assert coherence_coordinator.main(["--serve", "--root", str(workspace)]) == 3
        assert "may not use" not in capsys.readouterr().err
    finally:
        workspace.chmod(0o700)


@_as_root
@pytest.mark.parametrize("fails", [True, False], ids=["raises", "starts_none"])
def test_a_start_on_postgres_does_not_blame_a_state_db_it_never_opens(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], own_signal_handlers: None,
    workspace: Path, fails: bool,
) -> None:
    (workspace / ".coherence").mkdir(mode=0o700)
    (workspace / ".coherence" / "state.db").touch(mode=0)

    def start_nothing(*_args: object, **_options: object) -> None:
        if fails:
            raise OSError("the disk is full")

    monkeypatch.setattr(_serve, "ensure_coordinator_handle", start_nothing)
    monkeypatch.setenv("CCS_REGISTRY_URL", "postgresql://ccs_app@db.internal/ccs")

    assert coherence_coordinator.main(["--serve", "--root", str(workspace)]) == (1 if fails else 3)
    assert "state.db" not in capsys.readouterr().err


@_as_root
@pytest.mark.parametrize("mode", [["--serve"], ["--print-unit", getpass.getuser()]], ids=["serve", "print-unit"])
def test_a_workspace_this_user_cannot_reach_exits_2_on_one_line(
    run_command, tmp_path: Path, mode: list[str]
) -> None:
    closed = tmp_path / "closed"
    (closed / "workspace").mkdir(parents=True)
    closed.chmod(0)
    try:
        command = run_command(*mode, "--root", str(closed / "workspace"))

        assert command.exit_code() == 2, command.err
        assert "or this user may not enter it" in command.err
        assert "Traceback" not in command.err
    finally:
        closed.chmod(0o700)


def test_a_missing_workspace_exits_2_and_is_not_created(run_command, tmp_path: Path) -> None:
    served = run_command("--serve", "--root", str(tmp_path / "absent"))

    assert served.exit_code() == 2
    assert not (tmp_path / "absent").exists()


def test_a_store_another_program_holds_exits_3(run_command, workspace: Path) -> None:
    state_dir = workspace / ".coherence"
    state_dir.mkdir(mode=0o700)
    holder = SqliteArtifactRegistry(state_dir / "state.db")
    try:
        served = run_command("--serve", "--root", str(workspace))
        assert served.exit_code() == 3, served.err
    finally:
        holder.close()


@pytest.fixture
def own_signal_handlers() -> Iterator[None]:
    """The mode keeps its handlers, since its process ends with it; run in this
    process they must not outlive the test."""
    before = {number: signal.getsignal(number) for number in (signal.SIGTERM, signal.SIGINT)}
    yield
    for number, handler in before.items():
        signal.signal(number, handler)


@pytest.mark.parametrize(
    ("failure", "exit_code"),
    [
        (BackendBindRefused(BIND_CAUSE_STORE_UNAVAILABLE, "no answer"), 3),
        (BackendBindRefused(BIND_CAUSE_STORE_REFUSED, "wrong store"), 2),
        (SchemaVersionError("another schema"), 2),
        (RuntimeError("anything else"), 1),
    ],
    ids=["store_unavailable", "store_refused", "schema", "unexpected"],
)
def test_each_kind_of_failed_start_has_its_exit_code(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], own_signal_handlers: None,
    workspace: Path, failure: Exception, exit_code: int,
) -> None:
    def refuse(*_args: object, **_options: object) -> None:
        raise failure

    monkeypatch.setattr(_serve, "ensure_coordinator_handle", refuse)

    assert coherence_coordinator.main(["--serve", "--root", str(workspace)]) == exit_code
    assert str(failure) in capsys.readouterr().err


def test_a_signal_whose_exception_a_failing_start_replaced_exits_0(
    monkeypatch: pytest.MonkeyPatch, own_signal_handlers: None, workspace: Path
) -> None:
    def fail_while_it_passes(*_args: object, **_options: object) -> None:
        try:
            signal.raise_signal(signal.SIGTERM)
        except KeyboardInterrupt:
            raise RuntimeError("a cleanup failed") from None

    monkeypatch.setattr(_serve, "ensure_coordinator_handle", fail_while_it_passes)

    assert coherence_coordinator.main(["--serve", "--root", str(workspace)]) == 0


def test_an_unexpected_failure_on_postgres_prints_no_driver_text(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], own_signal_handlers: None, workspace: Path,
) -> None:
    def refuse(*_args: object, **_options: object) -> None:
        raise RuntimeError("connection to db.internal as ccs_app failed")

    monkeypatch.setattr(_serve, "ensure_coordinator_handle", refuse)
    monkeypatch.setenv("CCS_REGISTRY_URL", "postgresql://ccs_app@db.internal/ccs")

    assert coherence_coordinator.main(["--serve", "--root", str(workspace)]) == 1
    err = capsys.readouterr().err
    assert "RuntimeError" in err and "db.internal" not in err


@pytest.mark.parametrize("mode", [["--serve"], ["--print-unit", "nobody"]], ids=["serve", "print-unit"])
@pytest.mark.parametrize(
    "other",
    [
        ["--check-store"], ["--rotate-secret"], ["--advance-epoch", "--reason", "x"], ["--prepare-for-migration"],
        ["--no-detach"], ["--_daemonized"], ["--tls-cert", "c.pem"], ["--tls-key", "k.pem"],
        ["--bind-host", "10.0.0.1"], ["--bind-host", "localhost"],
    ],
    ids=lambda flags: "=".join(flags),
)
def test_a_service_mode_with_another_mode_or_address_is_a_usage_error(
    workspace: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch,
    mode: list[str], other: list[str],
) -> None:
    monkeypatch.setattr(coherence_coordinator, "run_serve", lambda *_a, **_k: pytest.fail("served"))
    with pytest.raises(SystemExit) as excinfo:
        coherence_coordinator.main(["--root", str(workspace), *mode, *other])

    assert excinfo.value.code == 2
    assert mode[0] in capsys.readouterr().err
    assert not (workspace / ".coherence").exists()


@pytest.mark.parametrize("mode", [["--serve"], ["--print-unit", "nobody"]], ids=["serve", "print-unit"])
def test_a_service_mode_needs_the_workspace_named(
    capsys: pytest.CaptureFixture[str], mode: list[str]
) -> None:
    with pytest.raises(SystemExit) as excinfo:
        coherence_coordinator.main(mode)

    assert excinfo.value.code == 2
    assert f"{mode[0]} requires --root" in capsys.readouterr().err


# --- the mark, while the service is down ---------------------------------------


@pytest.fixture
def stopped_service(run_command, workspace: Path) -> Path:
    """A workspace whose service ran and is down."""
    served = run_command("--serve", "--root", str(workspace))
    served.port()
    served.process.send_signal(signal.SIGTERM)
    assert served.exit_code() == 0
    return workspace


_FAST = LifecycleConfig(idle_shutdown_sec=0, sweep_interval_sec=0)


def _open_volume(root: Path) -> None:
    CoherentVolume(root, managed=("**",), config=_FAST).close()


def _open_session(root: Path) -> None:
    SubstrateCoordinatorSession(root, managed=("**",), config=_FAST)


@pytest.mark.parametrize("open_client", [_open_volume, _open_session], ids=["volume", "substrate_session"])
def test_a_client_starts_nothing_and_writes_nothing_while_the_service_is_down(
    stopped_service: Path, open_client: Callable[[Path], None]
) -> None:
    """A coordinator started inside a client would hold the workspace lock, and
    the service could not start again until that client ends."""
    state_dir = stopped_service / ".coherence"
    before = sorted(os.listdir(state_dir))

    try:
        with pytest.raises(CoordinatorUnreachable, match="runs as a service"):
            open_client(stopped_service)
    finally:
        stop_coordinator(stopped_service)

    assert sorted(os.listdir(state_dir)) == before


def test_no_other_start_is_made_while_the_service_is_down(
    stopped_service: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(coherence_coordinator, "_spawn_detached", lambda *_a, **_k: pytest.fail("spawned a worker"))

    try:
        assert ensure_coordinator(stopped_service, config=_FAST) == -1
        assert coherence_coordinator.main(["--root", str(stopped_service)]) == 2
    finally:
        stop_coordinator(stopped_service)

    assert str(_mark(stopped_service)) in capsys.readouterr().err


def test_a_degrading_volume_works_without_a_coordinator_while_the_service_is_down(stopped_service: Path) -> None:
    before = sorted(os.listdir(stopped_service / ".coherence"))

    try:
        with pytest.warns(CoherenceDegradedWarning, match="runs as a service"):
            volume = CoherentVolume(stopped_service, managed=("**",), config=_FAST, on_error="degrade")
        assert not volume.is_attached
        volume.close()
    finally:
        stop_coordinator(stopped_service)

    assert sorted(os.listdir(stopped_service / ".coherence")) == before


def _open_volume_on_another_address(root: Path) -> None:
    CoherentVolume(root, managed=("**",), config=_FAST, bind_host="127.0.0.2").close()


def _open_session_on_another_address(root: Path) -> None:
    SubstrateCoordinatorSession(root, managed=("**",), config=_FAST, bind_host="127.0.0.2")


@pytest.mark.parametrize("open_client", [_open_volume_on_another_address, _open_session_on_another_address])
def test_a_client_of_another_address_is_told_where_the_service_listens(
    stopped_service: Path, open_client: Callable[[Path], None]
) -> None:
    """The service can be up: a client that looks elsewhere cannot tell."""
    with pytest.raises(CoordinatorUnreachable, match="listens on 127.0.0.1 only and not on 127.0.0.2") as refused:
        open_client(stopped_service)

    assert "does not answer" not in str(refused.value)


def test_the_command_for_another_address_says_where_the_service_listens(
    stopped_service: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    # Such an address needs a certificate, which this test has no use for.
    monkeypatch.setattr(coherence_coordinator, "_checked_tls", lambda _args: None)
    assert coherence_coordinator.main(["--root", str(stopped_service), "--bind-host", "10.0.0.1"]) == 2
    assert "listens on 127.0.0.1 only and not on 10.0.0.1" in capsys.readouterr().err
    assert coherence_coordinator.main(["--root", str(stopped_service), "--bind-host", "localhost"]) == 2
    assert "start the service" in capsys.readouterr().err


def test_a_command_that_finds_no_coordinator_says_to_start_the_service(
    stopped_service: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(CoordinatorUnavailable, match="; start its service$"):
        resolve_endpoint(stopped_service)

    assert coherence_status.main(["--self-test", "--root", str(stopped_service)]) == 3
    err = capsys.readouterr().err
    assert "start its service" in err and "agent-coherence-coordinator" not in err


@pytest.mark.parametrize("key", [None, b"", b"\xff\xfe"], ids=["missing", "empty", "not_text"])
def test_a_command_that_finds_no_usable_key_says_to_restart_the_service(
    run_command, workspace: Path, key: bytes | None
) -> None:
    run_command("--serve", "--root", str(workspace)).port()
    secret = workspace / ".coherence" / "hook.secret"
    secret.unlink()
    if key is not None:
        secret.write_bytes(key)

    with pytest.raises(CoordinatorUnavailable, match="restart its service$"):
        resolve_endpoint(workspace)


def test_a_refused_client_leaves_the_lock_free_for_the_service(run_command, stopped_service: Path) -> None:
    assert ensure_coordinator(stopped_service, config=_FAST) == -1

    served = run_command("--serve", "--root", str(stopped_service))

    assert _answers(served.port())


def test_a_rotation_in_a_served_workspace_says_to_start_the_service(
    stopped_service: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert coherence_coordinator.main(["--rotate-secret", "--root", str(stopped_service)]) == 0
    assert "(start the service)" in capsys.readouterr().out


def test_deleting_the_mark_lets_clients_start_a_coordinator_again(stopped_service: Path) -> None:
    _mark(stopped_service).unlink()

    try:
        _open_volume(stopped_service)
        assert not _mark(stopped_service).exists()
    finally:
        stop_coordinator(stopped_service)


def test_a_client_joins_the_running_service(run_command, workspace: Path) -> None:
    state_dir = workspace / ".coherence"
    state_dir.mkdir(mode=0o700)
    for policy in ("tracked.yaml", "strict_mode.yaml"):
        (state_dir / policy).write_text('- "**"\n', encoding="utf-8")
    port = run_command("--serve", "--root", str(workspace)).port()

    _open_volume(workspace)

    assert resolve_endpoint(workspace).port == port
    assert get(resolve_endpoint(workspace), "/status").get("ok") is not False


def test_a_volume_whose_glob_the_service_does_not_enforce_names_both_policy_files(
    run_command, workspace: Path
) -> None:
    """Told to stop the coordinator, as elsewhere, its user would meet the same
    refusal after every restart."""
    run_command("--serve", "--root", str(workspace)).port()

    with pytest.raises(CoherenceError) as refused:
        _open_volume(workspace)

    words = str(refused.value)
    assert ".coherence/tracked.yaml and .coherence/strict_mode.yaml, then restart the service" in words
    assert "Stop it" not in words


def test_the_mark_is_there_before_a_client_can_find_the_port(
    monkeypatch: pytest.MonkeyPatch, workspace: Path
) -> None:
    """Else a client served in the gap would start a coordinator of its own
    were the service to fail right then."""
    marked_at_publish: list[bool] = []
    publish = lifecycle._write_pidfile

    def note_then_publish(fd: int, pid: int, port: int) -> None:
        marked_at_publish.append(_mark(workspace).exists())
        publish(fd, pid, port)

    monkeypatch.setattr(lifecycle, "_write_pidfile", note_then_publish)
    try:
        lifecycle.ensure_coordinator_handle(workspace, config=_FAST, as_service=True)
    finally:
        stop_coordinator(workspace)

    assert marked_at_publish == [True]


def test_a_link_at_the_name_of_the_mark_is_replaced_and_not_followed(tmp_path: Path) -> None:
    from ccs.adapters.claude_code.service_mark import write_service_mark

    target = tmp_path / "target"
    target.write_text("kept", encoding="utf-8")
    (tmp_path / "service").symlink_to(target)

    write_service_mark(tmp_path)

    assert target.read_text(encoding="utf-8") == "kept"
    assert not (tmp_path / "service").is_symlink()
    assert (tmp_path / "service").stat().st_mode & 0o777 == 0o600
    assert sorted(os.listdir(tmp_path)) == ["service", "target"]
