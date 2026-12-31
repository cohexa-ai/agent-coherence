# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Tests for the four agent-coherence-* console scripts (Unit 6).

Covers happy paths, argparse + path validation, graceful-no-coordinator
behavior, and HTTP error propagation. End-to-end smoke (real spawned
coordinator) is exercised by the lifecycle tests; here we mostly hit the
control-flow / output-rendering paths.
"""

from __future__ import annotations

import dataclasses
import errno
import hashlib
import http.server
import json
import os
import secrets
import signal
import socket
import stat
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Sequence

import pytest

from ccs.adapters.claude_code import lifecycle
from ccs.adapters.claude_code import stale_worker as stale_worker_module
from ccs.adapters.claude_code.auth import ensure_secret, load_secret
from ccs.adapters.claude_code.backend_pin import BackendPin, pin_path, read_pin, write_pin
from ccs.adapters.claude_code.lifecycle import (
    LifecycleConfig,
    ensure_coordinator,
    read_port_from_file,
    stop_coordinator,
)
from ccs.adapters.claude_code.stale_worker import confirmed_worker_pid
from ccs.adapters.claude_code.store_check import StoreCheckOutcome, check_store
from ccs.cli import (
    coherence_coordinator,
    coherence_handoff,
    coherence_status,
    coherence_track,
    coherence_untrack,
)
from ccs.cli._coherence_client import (
    CoordinatorEndpoint,
    CoordinatorUnavailable,
    PrincipalClaim,
    caller_principal_headers,
    claim_caller_principal,
    escape_nonprintable,
    get,
    post,
    post_with_stored_principal,
    resolve_endpoint,
)
from ccs.coordinator import backend_selection
from ccs.coordinator.backend_selection import POSTGRES_BACKEND
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.core.exceptions import TlsConfigError, TlsVerificationFailed
from tests.coherence_link_helpers import plant_link, target_snapshot
from tests.pid_lock_helpers import (
    hold_coordinator_lock,
    release_coordinator_lock,
    write_coordinator_pid_file,
)
from tests.test_registry_selection import _Calls, _stand_in_parser, _stub_backend
from tests.workspace_pin_helpers import pin_for


@pytest.fixture
def fast_cfg() -> LifecycleConfig:
    return LifecycleConfig(
        idle_shutdown_sec=0,
        sweep_interval_sec=0,
        port_file_retry_attempts=10,
        port_file_retry_interval_sec=0.05,
        connect_retry_attempts=10,
        connect_retry_interval_sec=0.05,
        spawn_self_probe_attempts=20,
    )


@pytest.fixture
def git_workspace(tmp_path: Path) -> Path:
    """A tmp_path with a minimal .git/ marker so find_coordinator_root resolves it."""
    (tmp_path / ".git").mkdir()
    return tmp_path


@pytest.fixture
def live_coordinator(git_workspace: Path, fast_cfg: LifecycleConfig):
    """Spawn a real coordinator and yield (workspace, port)."""
    port = ensure_coordinator(git_workspace, config=fast_cfg)
    assert port > 0
    yield git_workspace, port
    stop_coordinator(git_workspace)


# ----------------------------------------------------------------------
# coherence_coordinator
# ----------------------------------------------------------------------


def test_coordinator_not_in_git_repo_exits_1(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Edge case: no .git/ ancestor → exit 1 with a clear message.

    Uses ``monkeypatch.chdir`` (not raw ``os.chdir``) so the working
    directory is restored on test teardown — otherwise the leak breaks
    every subsequent test that relies on relative paths or tmp_path.
    """
    no_git = tmp_path / "no_git"
    no_git.mkdir()
    monkeypatch.chdir(no_git)
    rc = coherence_coordinator.main([])
    captured = capsys.readouterr()
    assert rc == 1
    # ce-review P2 fix #15: errors now go to stderr (was stdout)
    assert "not in a git repository" in captured.err


def test_coordinator_spawns_and_prints_port(
    git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Happy path: agent-coherence-coordinator --root <git> --no-detach
    → exits 0, prints 'port=NNNN'. Uses --no-detach to keep the
    coordinator in-process so the test's stop_coordinator can find it."""
    try:
        rc = coherence_coordinator.main([
            "--root", str(git_workspace), "--no-detach",
        ])
        captured = capsys.readouterr()
        assert rc == 0
        assert captured.out.startswith("port=")
        port = int(captured.out.strip().split("=")[1])
        assert 1024 <= port <= 65535
    finally:
        stop_coordinator(git_workspace)


def test_coordinator_quiet_flag_suppresses_port_line(
    git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """--quiet suppresses stdout but still exits 0."""
    try:
        rc = coherence_coordinator.main([
            "--root", str(git_workspace), "--quiet", "--no-detach",
        ])
        captured = capsys.readouterr()
        assert rc == 0
        assert captured.out == ""
    finally:
        stop_coordinator(git_workspace)


def test_coordinator_detached_spawn_survives_parent_exit(
    git_workspace: Path,
) -> None:
    """The load-bearing smoke-finding regression: a real detached subprocess
    must keep the coordinator alive after the launching CLI exits, so a
    subsequent agent-coherence-status invocation can reach it. This was
    broken in the initial Unit 6 implementation — coordinator was a
    daemon thread that died with its parent."""
    import subprocess
    import sys

    # Run the real CLI as a subprocess (not in-process) — replicates
    # what a user invocation does.
    proc = subprocess.run(
        [sys.executable, "-m", "ccs.cli.coherence_coordinator",
         "--root", str(git_workspace)],
        capture_output=True, text=True, timeout=30,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout!r} stderr={proc.stderr!r}"
    assert proc.stdout.startswith("port="), proc.stdout
    port = int(proc.stdout.strip().split("=")[1])

    # Critical assertion: the port must be reachable AFTER the launching
    # process has exited. This is the regression case.
    import socket as _s
    sock = _s.socket(_s.AF_INET, _s.SOCK_STREAM)
    sock.settimeout(1.0)
    try:
        sock.connect(("127.0.0.1", port))
        sock.close()
        reachable = True
    except OSError as exc:
        reachable = False
        pytest.fail(
            f"detached coordinator at port {port} not reachable after "
            f"parent exit (errno={exc.errno})"
        )

    # Clean up the detached process by reading its pid + killing it.
    pid_file = git_workspace / ".coherence" / "server.pid"
    if pid_file.exists():
        lines = pid_file.read_text().splitlines()
        if lines:
            try:
                pid = int(lines[0])
                os.kill(pid, 15)  # SIGTERM — daemon exits cleanly
            except (ValueError, ProcessLookupError):
                pass


def test_coordinator_second_invocation_reuses_existing(
    git_workspace: Path,
) -> None:
    """Once a coordinator is live, a second `agent-coherence-coordinator`
    invocation must short-circuit to its port without re-forking. The
    existing-coordinator probe in main() does the TCP check."""
    import subprocess
    import sys

    # First invocation — detached spawn.
    proc1 = subprocess.run(
        [sys.executable, "-m", "ccs.cli.coherence_coordinator",
         "--root", str(git_workspace)],
        capture_output=True, text=True, timeout=30,
    )
    assert proc1.returncode == 0
    port_1 = int(proc1.stdout.strip().split("=")[1])

    try:
        # Second invocation — must return same port via short-circuit.
        proc2 = subprocess.run(
            [sys.executable, "-m", "ccs.cli.coherence_coordinator",
             "--root", str(git_workspace)],
            capture_output=True, text=True, timeout=10,
        )
        assert proc2.returncode == 0
        port_2 = int(proc2.stdout.strip().split("=")[1])
        assert port_2 == port_1, "second invocation must reuse the live coordinator's port"
    finally:
        # Clean up
        pid_file = git_workspace / ".coherence" / "server.pid"
        if pid_file.exists():
            try:
                pid = int(pid_file.read_text().splitlines()[0])
                os.kill(pid, 15)
            except (ValueError, ProcessLookupError, IndexError):
                pass


def _capture_probe(seen: dict, *, reachable: bool):
    """Stub for a port probe (``lifecycle.tcp_probe``, or the CLI's own
    ``_tcp_probe`` on the migration path) that records bind_host."""
    def probe(port: int, cfg: LifecycleConfig, *, bind_host: str = "127.0.0.1") -> bool:
        seen["bind_host"] = bind_host
        return reachable
    return probe


def _write_port_file(workspace: Path, port: int) -> Path:
    pid_file = workspace / ".coherence" / "server.pid"
    pid_file.parent.mkdir(exist_ok=True)
    pid_file.write_text(f"999\n{port}\n", encoding="utf-8")
    hold_coordinator_lock(pid_file)
    return pid_file


def _write_coherence_files(workspace: Path, port: int) -> Path:
    """pid file + hook.secret, enough for the real resolve_endpoint to succeed."""
    pid_file = _write_port_file(workspace, port)
    (workspace / ".coherence" / "hook.secret").write_text("test-token\n", encoding="utf-8")
    return pid_file


def test_coordinator_reuse_probe_targets_routed_bind_host(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Routed-bind regression: the existing-coordinator probe in main()
    must poll the --bind-host address, not loopback. Before the fix it
    dropped the kwarg, so a coordinator bound to 10.0.0.5 looked dead
    from 127.0.0.1 and every non-loopback invocation re-forked."""
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    _write_port_file(git_workspace, 54321)
    seen: dict = {}
    monkeypatch.setattr(lifecycle, "tcp_probe", _capture_probe(seen, reachable=True))
    monkeypatch.setattr(coherence_coordinator.subprocess, "Popen", _fail_on_call("a spawn"))

    # What a routed start must be given is not this test's question.
    monkeypatch.setattr(coherence_coordinator, "_checked_tls", lambda _args: None)
    rc = coherence_coordinator.main([
        "--root", str(git_workspace), "--bind-host", "10.0.0.5", "--quiet",
    ])

    assert rc == 0
    assert seen["bind_host"] == "10.0.0.5"


def test_spawn_detached_probe_targets_routed_bind_host(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Routed-bind regression: _spawn_detached's port-file poll must probe
    the child's bind host. Before the fix it polled 127.0.0.1, collected
    ECONNREFUSED for the full 10s window, exited 2 — and left the live
    daemon orphaned behind the port file."""
    _write_port_file(git_workspace, 54321)
    seen: dict = {}
    monkeypatch.setattr(lifecycle, "tcp_probe", _capture_probe(seen, reachable=True))
    monkeypatch.setattr(
        coherence_coordinator.subprocess, "Popen",
        lambda *a, **kw: None,  # the pre-written port file stands in for the child
    )

    rc = coherence_coordinator._spawn_detached(
        git_workspace, quiet=True, bind_host="10.0.0.5",
    )

    assert rc == 0
    assert seen["bind_host"] == "10.0.0.5"


def test_spawn_detached_routed_bind_reports_loopback_conflict(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """When a loopback-bound coordinator already holds the workspace, a
    routed spawn can never converge: the child joins the existing
    coordinator via the flock loser path and no routed listener appears.
    The detach wait must detect the mismatch and exit 2 immediately with
    a message naming it — not stall through the whole window with a
    generic 'did not become reachable'."""
    _write_port_file(git_workspace, 54321)

    def split_probe(port, cfg, *, bind_host="127.0.0.1"):
        return bind_host == "127.0.0.1"  # loopback answers, routed host doesn't

    monkeypatch.setattr(lifecycle, "tcp_probe", split_probe)
    monkeypatch.setattr(
        coherence_coordinator.subprocess, "Popen", lambda *a, **kw: None,
    )

    start = time.monotonic()
    rc = coherence_coordinator._spawn_detached(
        git_workspace, quiet=True, bind_host="10.0.0.5",
    )
    elapsed = time.monotonic() - start

    captured = capsys.readouterr()
    assert rc == 2
    assert "already running" in captured.err
    assert "127.0.0.1" in captured.err
    assert elapsed < 2.0, f"conflict detection took {elapsed:.1f}s — stalled through the window"


def test_spawn_detached_wait_is_wall_clock_bounded(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The detach wait must be a wall-clock deadline, not an attempt count.
    Attempt counting multiplies with the probe's internal retry budget: a
    SYN-dropping routed host makes each probe slow, inflating the '10s'
    window to minutes inside a SessionStart hook. A slow probe here must
    still hit the deadline on schedule."""
    _write_port_file(git_workspace, 54321)
    monkeypatch.setattr(coherence_coordinator, "_DETACH_PORT_WAIT_TIMEOUT_SEC", 0.5)

    def slow_dead_probe(port, cfg, *, bind_host="127.0.0.1"):
        time.sleep(0.2)  # stand-in for the probe's own retry budget
        return False

    monkeypatch.setattr(lifecycle, "tcp_probe", slow_dead_probe)
    monkeypatch.setattr(
        coherence_coordinator.subprocess, "Popen", lambda *a, **kw: _Worker(),
    )

    start = time.monotonic()
    rc = coherence_coordinator._spawn_detached(
        git_workspace, quiet=True, bind_host="127.0.0.1",
    )
    elapsed = time.monotonic() - start

    assert rc == 2
    assert "did not become reachable" in capsys.readouterr().err
    assert elapsed < 2.0, (
        f"wait ran {elapsed:.1f}s — attempt-counting, not the 0.5s wall-clock deadline"
    )


@pytest.mark.parametrize("target_exists", [True, False], ids=["existing_target", "dangling"])
def test_coordinator_names_a_symlinked_pid_file_without_spawning(
    git_workspace: Path, tmp_path_factory: pytest.TempPathFactory,
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], target_exists: bool,
) -> None:
    """#464: the detached worker refuses the link too, but its stderr is /dev/null,
    so the user would wait out the window and read only "did not become reachable".
    Prevents that: the parent names the link, exits 2 and spawns nothing."""
    target = tmp_path_factory.mktemp("outside") / "target"
    if target_exists:
        target.write_bytes(b"keep\n")
    coherence = git_workspace / ".coherence"
    coherence.mkdir(mode=0o700)
    (coherence / "server.pid").symlink_to(target)

    def spawn(*args: object, **kwargs: object) -> None:
        pytest.fail("spawned a detached worker")

    monkeypatch.setattr(coherence_coordinator.subprocess, "Popen", spawn)

    rc = coherence_coordinator.main(["--root", str(git_workspace)])

    assert rc == 2
    err = capsys.readouterr().err
    assert ".coherence/server.pid: it is a symlink" in err
    assert "mount a directory" in err
    assert (coherence / "server.pid").is_symlink()
    assert (target.read_bytes() == b"keep\n") if target_exists else not target.exists()


def _fail_on_call(what: str):
    def fail(*args: object, **kwargs: object) -> None:
        pytest.fail(f"{what} ran before the .coherence check refused")
    return fail


def test_coordinator_refuses_a_symlinked_pid_file_that_names_a_live_coordinator(
    git_workspace: Path, tmp_path_factory: pytest.TempPathFactory,
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """#498: a committed ``server.pid`` link that names a live coordinator used to
    be joined, because the reuse probe ran before the link refusal. Prevents a
    clone joining another workspace's coordinator through it: the CLI refuses
    before it probes a port or spawns, and names the way out."""
    target = tmp_path_factory.mktemp("outside") / "server.pid"
    target.write_text("999\n54321\n", encoding="utf-8")
    coherence = git_workspace / ".coherence"
    coherence.mkdir(mode=0o700)
    (coherence / "server.pid").symlink_to(target)
    monkeypatch.setattr(coherence_coordinator, "_tcp_probe", _fail_on_call("a port probe"))
    monkeypatch.setattr(lifecycle, "tcp_probe", _fail_on_call("a port probe"))
    monkeypatch.setattr(coherence_coordinator.subprocess, "Popen", _fail_on_call("a spawn"))

    rc = coherence_coordinator.main(["--root", str(git_workspace)])

    captured = capsys.readouterr()
    assert rc == 2
    assert ".coherence/server.pid: it is a symlink" in captured.err
    assert "mount a directory" in captured.err
    assert "port=" not in captured.out


def _plant_cli_link(root: Path, name: str, factory: pytest.TempPathFactory) -> tuple[Path, Path]:
    """The link and its target: ``.coherence`` itself linked to a directory
    outside the workspace, or a file link of that name inside it."""
    coherence = root / ".coherence"
    if name == ".coherence":
        target = factory.mktemp("outside")
        coherence.symlink_to(target, target_is_directory=True)
        return coherence, target
    return coherence / name, plant_link(coherence, name, "existing")


@pytest.mark.parametrize(
    "name",
    [".coherence", "hook.secret", "state.db", "tracked.yaml", "notes.txt", "evil\x1b[2Jname"],
    ids=[".coherence", "hook.secret", "state.db", "tracked.yaml", "notes.txt", "escape_sequence"],
)
def test_coordinator_refuses_a_link_in_coherence_before_any_probe_or_spawn(
    git_workspace: Path, tmp_path_factory: pytest.TempPathFactory,
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], name: str,
) -> None:
    """#498: any link in ``.coherence``, or ``.coherence`` itself as a link, is
    refused on one stderr line that names it with its control characters escaped,
    before the CLI reads the pid file, probes a port or spawns a worker. Prevents
    the refusal reaching the user only after a probe, or as a worker's silence."""
    link, target = _plant_cli_link(git_workspace, name, tmp_path_factory)
    before = (target_snapshot(target), sorted(os.listdir(link.parent)))
    for step, owner in (("_read_port_from_file", coherence_coordinator),
                        ("_tcp_probe", coherence_coordinator),
                        ("Popen", coherence_coordinator.subprocess)):
        monkeypatch.setattr(owner, step, _fail_on_call(step))

    rc = coherence_coordinator.main(["--root", str(git_workspace)])

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.out == ""
    assert len(captured.err.splitlines()) == 1, captured.err
    shown = escape_nonprintable(str(git_workspace.resolve() / link.relative_to(git_workspace)))
    assert f"refusing {shown}: it is a symlink" in captured.err
    assert "\x1b" not in captured.err
    assert (target_snapshot(target), sorted(os.listdir(link.parent))) == before


@pytest.mark.parametrize("name", ["tracked.yaml", "hook.secret"])
def test_the_detached_worker_refuses_a_link_the_parent_did_not_see(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch, name: str,
) -> None:
    """#498 through ``--_daemonized``, the entry the CLI spawns, for links at
    names other than the pid file. Prevents a worker starting over a link made
    after the parent's check, which would read or write the file it names."""
    coherence = git_workspace / ".coherence"
    target = plant_link(coherence, name, "existing")
    before = target_snapshot(target)

    def started(root: Path) -> None:
        stop_coordinator(root)
        pytest.fail("the worker started a coordinator over a link in .coherence")

    # A worker that binds then waits forever: fail a regression instead of hanging.
    monkeypatch.setattr("ccs.adapters.claude_code.lifecycle.wait_for_shutdown", started)

    rc = coherence_coordinator.main(["--root", str(git_workspace), "--_daemonized"])

    assert rc == 2
    assert target_snapshot(target) == before
    assert sorted(os.listdir(coherence)) == [name]


def test_no_detach_names_the_link_it_refuses(
    git_workspace: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    """#498: ``--no-detach`` used to report only that the coordinator "could not
    be spawned". Prevents that: it names the link and the way out."""
    coherence = git_workspace / ".coherence"
    plant_link(coherence, "hook.secret", "existing")

    try:
        rc = coherence_coordinator.main(["--root", str(git_workspace), "--no-detach"])
    finally:
        stop_coordinator(git_workspace)

    err = capsys.readouterr().err
    assert rc == 2
    assert ".coherence/hook.secret: it is a symlink" in err
    assert "mount a directory" in err
    assert "could not be spawned" not in err


@pytest.mark.parametrize("mode", ["--no-detach", "--_daemonized"])
def test_a_link_made_after_the_cli_checked_is_still_refused_and_named(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], mode: str,
) -> None:
    """#498: a link made after the CLI's own check reaches the start, which raises
    the refusal. Prevents that refusal escaping as a traceback and exit 1, which
    reads as "not in a git repository": it is printed, with exit 2."""
    coherence = git_workspace / ".coherence"
    plant_link(coherence, "hook.secret", "existing")
    cli_checks: list[Path] = []

    def checked_before_the_link(root: Path) -> None:
        # Stands in for a link made after the CLI's check ran.
        cli_checks.append(root)

    monkeypatch.setattr(coherence_coordinator, "check_coherence_dir", checked_before_the_link)

    def started(root: Path) -> None:
        stop_coordinator(root)
        pytest.fail("the worker started a coordinator over a link in .coherence")

    monkeypatch.setattr("ccs.adapters.claude_code.lifecycle.wait_for_shutdown", started)

    try:
        rc = coherence_coordinator.main(["--root", str(git_workspace), mode])
    finally:
        stop_coordinator(git_workspace)

    # The stand-in ran, so the refusal is the start's, not the CLI's own check.
    assert len(cli_checks) == 1
    assert rc == 2
    assert ".coherence/hook.secret: it is a symlink" in capsys.readouterr().err


def test_prepare_for_migration_refuses_a_linked_pid_file_and_posts_nothing(
    git_workspace: Path, tmp_path_factory: pytest.TempPathFactory,
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """#498: ``--prepare-for-migration`` resolves the coordinator from the pid
    file and POSTs a drain, so a linked pid file aims it at another workspace's
    coordinator. Prevents draining that coordinator's grants: the CLI refuses
    before it resolves or posts anything."""
    target = tmp_path_factory.mktemp("outside") / "server.pid"
    target.write_text("999\n54321\n", encoding="utf-8")
    coherence = git_workspace / ".coherence"
    coherence.mkdir(mode=0o700)
    (coherence / "server.pid").symlink_to(target)
    for step in ("resolve_endpoint", "post"):
        monkeypatch.setattr(f"ccs.cli._coherence_client.{step}", _fail_on_call(step))
    monkeypatch.setattr("urllib.request.urlopen", _fail_on_call("an HTTP request"))

    rc = coherence_coordinator.main(["--root", str(git_workspace), "--prepare-for-migration"])

    assert rc == 2
    assert ".coherence/server.pid: it is a symlink" in capsys.readouterr().err
    assert target.read_text(encoding="utf-8") == "999\n54321\n"


@pytest.mark.skipif(
    not hasattr(os, "geteuid") or os.geteuid() == 0, reason="root searches a mode-000 directory"
)
def test_coordinator_still_spawns_when_it_cannot_search_coherence(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ``.coherence`` the user cannot search (another user's, or one that lost its
    x bit) makes ``Path.is_symlink`` raise. Prevents the link check crashing the CLI
    with a traceback and exit 1, which means "not in a git repository": the worker
    repairs a mode the user owns, and reports any other failure as exit 2."""
    coherence = git_workspace / ".coherence"
    coherence.mkdir(mode=0o700)
    spawned: list[Path] = []
    monkeypatch.setattr(
        coherence_coordinator, "_spawn_detached", lambda root, **kwargs: spawned.append(root) or 0,
    )

    coherence.chmod(0)
    try:
        rc = coherence_coordinator.main(["--root", str(git_workspace)])
    finally:
        coherence.chmod(0o700)

    assert rc == 0
    assert len(spawned) == 1


def test_the_detached_worker_refuses_a_symlinked_pid_file(
    git_workspace: Path, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#464 through the entry the CLI spawns, ``--_daemonized``. Prevents a worker
    writing through a link the parent's check did not see, such as one made after
    that check ran."""
    target = tmp_path_factory.mktemp("outside") / "target"
    target.write_bytes(b"keep\n")
    coherence = git_workspace / ".coherence"
    coherence.mkdir(mode=0o700)
    (coherence / "server.pid").symlink_to(target)

    def started(root: Path) -> None:
        stop_coordinator(root)
        pytest.fail("the worker started a coordinator over a symlinked pid file")

    # A worker that binds then waits forever: fail a regression instead of hanging.
    monkeypatch.setattr("ccs.adapters.claude_code.lifecycle.wait_for_shutdown", started)

    rc = coherence_coordinator.main(["--root", str(git_workspace), "--_daemonized"])

    assert rc == 2
    assert target.read_bytes() == b"keep\n"
    assert (coherence / "server.pid").is_symlink()


def test_wildcard_bind_host_rejected_before_any_dial(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """--bind-host 0.0.0.0 is documented as rejected, but validation used
    to run only inside the forked child: the parent dialed the raw string,
    where 0.0.0.0 aliases to localhost and laundered to exit 0. The CLI
    entry must reject it before any probe dials."""
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    _write_port_file(git_workspace, 54321)

    def must_not_dial(port, cfg, *, bind_host="127.0.0.1"):
        pytest.fail(f"probe dialed {bind_host!r} before bind-host validation")

    monkeypatch.setattr(coherence_coordinator, "_tcp_probe", must_not_dial)
    monkeypatch.setattr(lifecycle, "tcp_probe", must_not_dial)

    rc = coherence_coordinator.main([
        "--root", str(git_workspace), "--bind-host", "0.0.0.0",
    ])

    captured = capsys.readouterr()
    assert rc == 2
    assert "wildcard" in captured.err


def test_prepare_for_migration_targets_routed_bind_host(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Routed-bind regression: --prepare-for-migration must aim BOTH its
    release POST and its shutdown poll at the --bind-host address. The
    local resolver only reads port + secret files and always reports
    loopback, so the CLI has to rebuild the endpoint from the flag —
    exercised here through the real resolve_endpoint, not a fabricated
    CoordinatorEndpoint."""
    import ccs.cli._coherence_client as client_mod

    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    pid_file = _write_coherence_files(git_workspace, 54321)
    posted: dict = {}

    def fake_post(endpoint, path, payload, **kw):
        posted["host"] = endpoint.host
        release_coordinator_lock(pid_file)  # the stand-in stops, as asked
        return {"ok": True, "released": 1, "errors": []}

    monkeypatch.setattr(client_mod, "post", fake_post)
    seen: dict = {}
    monkeypatch.setattr(
        coherence_coordinator, "_tcp_probe", _capture_probe(seen, reachable=False)
    )

    rc = coherence_coordinator.main([
        "--root", str(git_workspace), "--prepare-for-migration",
        "--bind-host", "10.0.0.5",
    ])

    assert rc == 0, capsys.readouterr()
    assert posted["host"] == "10.0.0.5"
    assert seen["bind_host"] == "10.0.0.5"


def test_prepare_for_migration_default_stays_loopback(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Without --bind-host the migration path must be byte-unchanged:
    POST and poll both target the resolver's loopback endpoint."""
    import ccs.cli._coherence_client as client_mod

    pid_file = _write_coherence_files(git_workspace, 54321)
    posted: dict = {}

    def fake_post(endpoint, path, payload, **kw):
        posted["host"] = endpoint.host
        release_coordinator_lock(pid_file)  # the stand-in stops, as asked
        return {"ok": True, "released": 0, "errors": []}

    monkeypatch.setattr(client_mod, "post", fake_post)
    seen: dict = {}
    monkeypatch.setattr(
        coherence_coordinator, "_tcp_probe", _capture_probe(seen, reachable=False)
    )

    rc = coherence_coordinator.main([
        "--root", str(git_workspace), "--prepare-for-migration",
    ])

    assert rc == 0, capsys.readouterr()
    assert posted["host"] == "127.0.0.1"
    assert seen["bind_host"] == "127.0.0.1"


def test_prepare_for_migration_unreachable_post_exits_2_cleanly(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A connection failure at the release POST must map to the documented
    exit 2 with an operator message — not escape as a CoordinatorUnavailable
    traceback (interpreter exit 1, grants silently left live)."""
    import ccs.cli._coherence_client as client_mod
    from ccs.cli._coherence_client import CoordinatorUnavailable

    _write_coherence_files(git_workspace, 54321)

    def refused_post(endpoint, path, payload, **kw):
        raise CoordinatorUnavailable("could not reach coordinator at http://127.0.0.1:54321")

    monkeypatch.setattr(client_mod, "post", refused_post)

    rc = coherence_coordinator.main([
        "--root", str(git_workspace), "--prepare-for-migration",
    ])

    captured = capsys.readouterr()
    assert rc == 2
    assert "could not reach coordinator" in captured.err


# ----------------------------------------------------------------------
# coherence_status
# ----------------------------------------------------------------------


def test_status_no_coordinator_exits_0_with_graceful_message(
    git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Edge case: no coordinator running → exit 0 (NOT an error)."""
    rc = coherence_status.main(["--root", str(git_workspace)])
    captured = capsys.readouterr()
    assert rc == 0
    # ce-review P2 fix #15: graceful-no-coordinator message now goes to stderr
    assert "no coordinator running" in captured.err


def test_status_renders_table_against_live_coordinator(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """Happy path: agent-coherence-status against a live coordinator → table."""
    workspace, port = live_coordinator
    rc = coherence_status.main(["--root", str(workspace)])
    captured = capsys.readouterr()
    assert rc == 0
    assert "Coordinator:" in captured.out
    assert f"pid={os.getpid()}" in captured.out
    # Status now shows policy state and disambiguates empty-registry from empty-policy.
    assert "Policy:" in captured.out
    assert (
        "No artifacts observed yet" in captured.out
        or "Observed artifacts:" in captured.out
        or "No tracked artifacts (policy is empty)" in captured.out
    )


def test_render_table_keeps_version_on_same_line_as_long_path(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Regression: a long tracked path used to pad every row past the screen
    edge, soft-wrapping the version onto its own line ("number below the
    filename"). Each row must now fit the terminal — long paths middle-elide,
    the version stays inline — and a legend must explain the version column."""
    monkeypatch.setenv("COLUMNS", "80")
    long_path = (
        ".claude/worktrees/feat_crash_recovery/docs/plans/"
        "2026-05-28-001-feat-c-flip-crash-recovery-default-on-plan.md"
    )
    payload = {
        "tracked_artifacts": [
            {"path": "plan.md", "version": 2},
            {"path": long_path, "version": 13},
        ],
        "sessions": [],
        "policy_summary": {},
        "coordinator_pid": 0,
    }
    coherence_status._render_table(payload)
    out = capsys.readouterr().out

    # Legend describes what the version column means.
    assert "version = artifact revision" in out
    assert "committed edit" in out

    lines = out.splitlines()
    # No row exceeds the terminal width → nothing soft-wraps.
    assert all(len(line) <= 80 for line in lines), [l for l in lines if len(l) > 80]

    # The long path is middle-elided but its filename tail survives, and its
    # version sits on the SAME line (not orphaned below it).
    long_row = next(line for line in lines if line.rstrip().endswith("13"))
    assert "…" in long_row
    assert "plan.md" in long_row

    # The short path keeps its version inline too.
    short_row = next(
        line for line in lines
        if line.strip().startswith("plan.md") and line.rstrip().endswith("2")
    )
    assert short_row  # found


def test_status_json_mode_emits_raw_payload(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """--json mode prints the raw response so external tools can parse it."""
    workspace, port = live_coordinator
    rc = coherence_status.main(["--root", str(workspace), "--json"])
    captured = capsys.readouterr()
    assert rc == 0
    data = json.loads(captured.out)
    assert "tracked_artifacts" in data
    assert "sessions" in data
    assert data["coordinator_pid"] == os.getpid()


def test_status_detail_metrics_renders_counter_block(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """KTD-J (Unit 8): --detail metrics returns the counter block only —
    no artifact/session walk in the output."""
    workspace, port = live_coordinator
    rc = coherence_status.main([
        "--root", str(workspace), "--detail", "metrics",
    ])
    captured = capsys.readouterr()
    assert rc == 0
    assert "Coordinator metrics:" in captured.out
    assert "backend=python" in captured.out
    # Endpoint counter block must be present (zero-valued is fine on a
    # fresh coordinator with no hook traffic yet).
    assert "Counters:" in captured.out
    assert "pre_read_total" in captured.out
    assert "intra_task_acquire_release_total" in captured.out
    # No artifact/session block in metrics mode.
    assert "Observed artifacts" not in captured.out
    assert "Sessions:" not in captured.out


def test_status_detail_minimal_includes_pid_redacts_abs_root(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """--detail minimal shows coordinator_pid (P1 #7: pid is public on
    POSIX and operators rely on it). The absolute workspace root stays
    sentinel'd to ``.`` so $HOME / directory layout never leaks at this
    tier."""
    workspace, port = live_coordinator
    rc = coherence_status.main([
        "--root", str(workspace), "--detail", "minimal",
    ])
    captured = capsys.readouterr()
    assert rc == 0
    assert "Coordinator:" in captured.out
    # P1 #7: pid IS in the minimal tier header.
    assert f"pid={os.getpid()}" in captured.out
    # Absolute root must NOT leak at this tier.
    assert str(workspace) not in captured.out


def test_status_default_table_includes_counters_below_sessions(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """The default table rendering includes a Counters section after the
    artifacts/sessions block: the counters ride every tier, the default one
    included."""
    workspace, port = live_coordinator
    rc = coherence_status.main(["--root", str(workspace)])
    captured = capsys.readouterr()
    assert rc == 0
    assert "Counters:" in captured.out
    assert "pre_read_total" in captured.out


def _spy_status_requests(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, dict[str, str]]]:
    """Record each GET the status CLI sends (path, extra headers), still
    sending it to the live coordinator."""
    seen: list[tuple[str, dict[str, str]]] = []
    real_get = coherence_status.get

    def spy(endpoint, path, *, extra_headers=None):
        seen.append((path, dict(extra_headers or {})))
        return real_get(endpoint, path, extra_headers=extra_headers)

    monkeypatch.setattr(coherence_status, "get", spy)
    return seen


@pytest.mark.parametrize(("detail_args", "expected_path", "sends_operator_header"), [
    ([], "/status", False),
    (["--detail", "minimal"], "/status?detail=minimal", False),
    (["--detail", "metrics"], "/status?detail=metrics", False),
    (["--detail", "full"], "/status?detail=full", True),
])
def test_status_sends_the_operator_header_only_for_an_explicit_detail_full(
    detail_args: list[str], expected_path: str, sends_operator_header: bool,
    live_coordinator, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A bare ``agent-coherence-status`` asks for the default tier exactly as
    the Claude Code plugin's Node CLI does (``GET /status``, no opt-in
    header), so the same command prints the same tier whichever CLI the
    plugin's shim runs. Only ``--detail full`` sends
    ``Coherence-Local-Operator: true``. Prevents the bare command printing
    session names and the absolute workspace root into an agent's
    transcript."""
    workspace, _ = live_coordinator
    seen = _spy_status_requests(monkeypatch)

    rc = coherence_status.main(["--root", str(workspace), *detail_args])

    capsys.readouterr()
    assert rc == 0
    assert seen == [(
        expected_path,
        {"Coherence-Local-Operator": "true"} if sends_operator_header else {},
    )]


def _named_session(workspace: Path) -> str:
    """Pre-read plan.md as a fresh session, so the coordinator names it and
    lists its read; returns the raw session id."""
    session_id = str(uuid.uuid4())
    post(resolve_endpoint(workspace), "/hooks/pre-read", {
        "session_id": session_id, "path": "plan.md", "content_hash": "a" * 64,
    })
    return session_id


def test_status_default_withholds_session_names_and_the_absolute_root(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """With no ``--detail``, neither the table nor ``--json`` carries a
    session name (it embeds the raw session id) or the absolute workspace
    root; the session's agent id and held states still show."""
    workspace, _ = live_coordinator
    session_id = _named_session(workspace)

    assert coherence_status.main(["--root", str(workspace)]) == 0
    table = capsys.readouterr().out
    assert coherence_status.main(["--root", str(workspace), "--json"]) == 0
    raw = capsys.readouterr().out

    for out in (table, raw):
        assert session_id not in out
        assert "claude-session-" not in out
        assert str(workspace) not in out
    payload = json.loads(raw)
    assert payload["detail"] == "minimal"
    assert payload["coordinator_root"] == "."
    (row,) = payload["sessions"]
    assert row["agent_name"] is None
    assert list(row["states"]) == ["plan.md"]
    assert row["agent_id"][:8] in table


def test_status_detail_full_shows_session_names_and_the_absolute_root(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """``--detail full`` is the operator view: the session name and the
    absolute workspace root are in it."""
    workspace, _ = live_coordinator
    session_id = _named_session(workspace)

    assert coherence_status.main([
        "--root", str(workspace), "--detail", "full", "--json",
    ]) == 0

    payload = json.loads(capsys.readouterr().out)
    assert payload["detail"] == "full"
    assert payload["coordinator_root"] == str(workspace)
    assert [row["agent_name"] for row in payload["sessions"]] == [
        f"claude-session-{session_id}"
    ]


@pytest.mark.parametrize("detail_args", [
    [], ["--detail", "minimal"], ["--detail", "metrics"],
])
@pytest.mark.parametrize("json_args", [[], ["--json"]])
def test_show_policy_below_the_operator_tier_is_a_usage_error(
    detail_args: list[str], json_args: list[str], live_coordinator,
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """``--show-policy`` lists user-added patterns, which only the operator
    tier carries; below it every pattern would read as observed and the CLI
    would print "none". It exits 2 with a usage error naming
    ``--detail full`` and sends nothing."""
    workspace, _ = live_coordinator
    seen = _spy_status_requests(monkeypatch)

    with pytest.raises(SystemExit) as excinfo:
        coherence_status.main([
            "--root", str(workspace), "--show-policy", *detail_args, *json_args,
        ])

    assert excinfo.value.code == 2
    assert "--show-policy needs --detail full" in capsys.readouterr().err
    assert seen == []


def test_self_test_passes_against_live_coordinator(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """KTD-J --self-test smoke: full pre-read → pre-edit → post-edit →
    stale pre-read chain must report OK against a healthy coordinator."""
    workspace, port = live_coordinator
    rc = coherence_status.main(["--root", str(workspace), "--self-test"])
    captured = capsys.readouterr()
    assert rc == 0, (
        f"--self-test failed unexpectedly: stdout={captured.out!r} "
        f"stderr={captured.err!r}"
    )
    assert "OK" in captured.out
    assert "pre-read STALE" in captured.out


def test_self_test_returns_3_when_no_coordinator_running(
    git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """If the coordinator isn't running, --self-test exits 3 with an
    actionable diagnostic — operators can distinguish 'no coordinator'
    from 'coordinator broken'."""
    rc = coherence_status.main([
        "--root", str(git_workspace), "--self-test",
    ])
    captured = capsys.readouterr()
    assert rc == 3
    assert "coordinator unreachable" in captured.err or "coordinator" in captured.err


# ----------------------------------------------------------------------
# Unit 8 — agent-coherence-coordinator --prepare-for-migration
# ----------------------------------------------------------------------


def test_prepare_for_migration_help_says_it_converts_no_store_and_names_no_runbook() -> None:
    """The flag drains and stops the Python coordinator and converts no
    store, and each coordinator refuses a store the other created, so the
    help says that instead of telling operators to run it before moving a
    workspace between the Python and Node coordinators, and names no
    runbook (there is none)."""
    action = next(
        a for a in coherence_coordinator.build_parser()._actions
        if "--prepare-for-migration" in a.option_strings
    )
    text = action.help.lower()

    assert "converts no store" in text
    assert "python coordinator" in text
    assert "switching" not in text
    assert "runbook" not in text
    assert "--prepare-for-migration" in coherence_coordinator.build_parser().format_help()


def test_prepare_for_migration_no_coordinator_running_is_noop(
    git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Idempotent: --prepare-for-migration on a workspace with no
    .coherence/server.pid is a no-op exit 0 so it's safe to script
    as a drain step that may not always find a live coordinator."""
    rc = coherence_coordinator.main([
        "--root", str(git_workspace), "--prepare-for-migration",
    ])
    captured = capsys.readouterr()
    assert rc == 0
    assert "no coordinator running" in captured.out


def test_prepare_for_migration_releases_grants_and_shuts_down(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """Decision 1 contract: with an EXCLUSIVE grant held by some agent
    on some tracked artifact, --prepare-for-migration releases the
    grant (state transitions away from M/E) and the coordinator's HTTP
    server is no longer reachable when the command returns."""
    import socket
    workspace, port = live_coordinator

    # Set up an EXCLUSIVE grant via the real HTTP path so registry
    # state matches what a real client would have written.
    from ccs.cli._coherence_client import post as _post
    from ccs.cli._coherence_client import resolve_endpoint
    endpoint = resolve_endpoint(workspace)
    sid = "11111111-2222-4111-8111-aaaaaaaaaaaa"
    _post(endpoint, "/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})

    # Now drive the migration helper.
    rc = coherence_coordinator.main([
        "--root", str(workspace), "--prepare-for-migration",
    ])
    captured = capsys.readouterr()
    assert rc == 0, (
        f"prepare-for-migration failed: stdout={captured.out!r} "
        f"stderr={captured.err!r}"
    )
    # Output should report at least one released grant.
    assert "released" in captured.out

    # Coordinator must no longer be TCP-reachable.
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(0.5)
    try:
        sock.connect(("127.0.0.1", port))
        sock.close()
        pytest.fail(
            f"coordinator at port={port} still accepting connections after "
            "--prepare-for-migration"
        )
    except OSError:
        pass  # expected — connection refused after shutdown
    # A closed port is not a stopped coordinator (#510): the command says
    # "clean" only once the workspace lock is free, so a start can follow.
    _assert_stopped_so_a_start_can_follow(workspace)


def test_prepare_for_migration_route_alone_frees_the_workspace_for_the_next_start(
    live_coordinator,
) -> None:
    """Prevents a client that calls the route directly, with no CLI to wait
    for it, from leaving a worker that holds the workspace lock and its port
    line after the port has closed (#510)."""
    workspace, _port = live_coordinator
    answer = post(
        resolve_endpoint(workspace), "/admin/prepare-for-migration", {},
        extra_headers={"Coherence-Local-Operator": "true"},
    )
    assert answer.get("draining") is True, answer
    deadline = time.monotonic() + 15.0
    while check_store(workspace).outcome is StoreCheckOutcome.LIVE:
        assert time.monotonic() < deadline, (
            "the workspace lock is still held 15s after prepare-for-migration: "
            "the port closed but the coordinator's owner never finished stopping it"
        )
        time.sleep(0.05)
    _assert_stopped_so_a_start_can_follow(workspace)


def test_prepare_for_migration_does_not_say_clean_while_the_workspace_lock_is_held(
    live_coordinator, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """Prevents a clean report from a closed port alone while the coordinator
    keeps the workspace lock and no start can follow, as a coordinator
    without the #510 fix does."""
    workspace, _port = live_coordinator
    coordinator = lifecycle._SPAWNED_REGISTRY[str(workspace.resolve())].coordinator
    # Stop as such a coordinator does: close the port, keep the lock.
    coordinator.install_shutdown_sequence(coordinator.shutdown)
    monkeypatch.setattr(coherence_coordinator, "_LOCK_RELEASE_TIMEOUT_SEC", 0.5)

    rc = coherence_coordinator.main(["--root", str(workspace), "--prepare-for-migration"])

    captured = capsys.readouterr()
    assert rc == 2, captured
    assert "still holds the workspace lock" in captured.err
    assert "clean" not in captured.out


def test_prepare_for_migration_does_not_say_clean_when_the_lock_cannot_be_checked(
    live_coordinator, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """Prevents a lock probe that fails from reading as a free lock and a
    clean stop: here server.pid turns into a link as the port closes."""
    workspace, _port = live_coordinator
    coordinator = lifecycle._SPAWNED_REGISTRY[str(workspace.resolve())].coordinator
    pid_file = workspace / ".coherence" / "server.pid"

    def stop_and_hide_the_lock() -> None:
        coordinator.shutdown()
        moved = pid_file.with_name("server.pid.moved")
        pid_file.rename(moved)
        pid_file.symlink_to(moved)

    coordinator.install_shutdown_sequence(stop_and_hide_the_lock)
    monkeypatch.setattr(coherence_coordinator, "_LOCK_RELEASE_TIMEOUT_SEC", 0.5)

    rc = coherence_coordinator.main(["--root", str(workspace), "--prepare-for-migration"])

    captured = capsys.readouterr()
    assert rc == 2, captured
    assert "could not be checked" in captured.err
    assert "clean" not in captured.out


def test_prepare_for_migration_waits_for_the_lock_when_the_pid_file_has_no_port(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """Prevents a pid file whose port is gone while its lock is still held,
    as a stop stuck after dropping its port leaves it, from reading as a
    clean stop."""
    coherence = git_workspace / ".coherence"
    coherence.mkdir()
    pid_file = coherence / "server.pid"
    pid_file.write_text(f"{os.getpid()}\n", encoding="utf-8")
    (coherence / "hook.secret").write_text("test-token\n", encoding="utf-8")
    hold_coordinator_lock(pid_file)
    monkeypatch.setattr(coherence_coordinator, "_LOCK_RELEASE_TIMEOUT_SEC", 0.5)

    rc = coherence_coordinator.main(["--root", str(git_workspace), "--prepare-for-migration"])

    captured = capsys.readouterr()
    assert rc == 2, captured
    assert "still holds the workspace lock" in captured.err
    assert "treating as clean" not in captured.out


def _assert_stopped_so_a_start_can_follow(workspace: Path) -> None:
    """server.pid names no port, its lock is free, and a fresh start in
    this workspace binds a coordinator that answers."""
    assert read_port_from_file(workspace / ".coherence" / "server.pid") is None, (
        "server.pid still names the stopped coordinator's port"
    )
    assert check_store(workspace).outcome is not StoreCheckOutcome.LIVE, (
        "the workspace lock is still held"
    )
    port = ensure_coordinator(workspace, config=LifecycleConfig(idle_shutdown_sec=0, sweep_interval_sec=0))
    assert port > 0
    assert get(resolve_endpoint(workspace), "/status").get("ok") is not False


# ----------------------------------------------------------------------
# A coordinator that kept the workspace lock after its port closed, as the
# --prepare-for-migration of 0.16.1 and earlier leaves one. Every such process
# is a child this test starts and reaps; the shim stops a real coordinator as
# those releases did, and the stand-ins each fail one identity check.
# ----------------------------------------------------------------------

_SRC_DIR = Path(__file__).resolve().parents[1] / "src"
_WORKER_ARGS = ("-m", "ccs.cli.coherence_coordinator", "--_daemonized", "--root")
_SHIM = """\
import fcntl
import os
import signal
import time
from pathlib import Path

from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer

# Stop on the migration request as 0.16.1 and earlier did: the port closes and
# the worker keeps the workspace lock.
CoordinatorHTTPServer.install_shutdown_sequence = lambda self, sequence: None
if os.environ.get("SHIM_IGNORE_TERM"):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
if os.environ.get("SHIM_HOLD"):
    fd = os.open(os.environ["SHIM_HOLD"], os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX)
    os.ftruncate(fd, 0)
    os.write(fd, f"{os.getpid()}\\n{os.environ['SHIM_PORT']}\\n".encode())
Path(os.environ["SHIM_READY"]).touch()
if os.environ.get("SHIM_SLEEP"):
    time.sleep(600)
    os._exit(0)
"""


@pytest.fixture
def start_child(tmp_path: Path):
    """Start a Python child with the shim; at teardown kill each child still
    running and reap every one. Only these children are ever signalled."""
    shim = tmp_path / "shim"
    shim.mkdir()
    (shim / "sitecustomize.py").write_text(_SHIM, encoding="utf-8")
    children: list[subprocess.Popen[bytes]] = []

    def start(args: Sequence[str], **shim_env: str) -> subprocess.Popen[bytes]:
        ready = tmp_path / f"child-{len(children)}.ready"
        env = {key: value for key, value in os.environ.items() if key != "CCS_REGISTRY_URL"}
        env.update(PYTHONPATH=os.pathsep.join([str(shim), str(_SRC_DIR)]), SHIM_READY=str(ready), **shim_env)
        child = subprocess.Popen(
            [sys.executable, *args], env=env,
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        children.append(child)
        _wait_for(lambda: ready.exists() or child.poll() is not None, "the child to start")
        assert child.poll() is None, f"the child exited at start with {child.returncode}"
        return child

    yield start
    for child in children:
        if child.poll() is None:
            child.kill()
        child.wait(timeout=30)


def _wait_for(condition: Any, what: str, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.05)


def _port_refuses(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(1.0)
        try:
            sock.connect(("127.0.0.1", port))
        except ConnectionRefusedError:
            return True
        except OSError:
            return False
    return False


def _closed_port() -> int:
    """A loopback port nothing listens on."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _new_workspace(tmp_path: Path, *, secret: bool = False) -> Path:
    workspace = tmp_path / "ws"
    (workspace / ".coherence").mkdir(parents=True)
    if secret:
        (workspace / ".coherence" / "hook.secret").write_text("test-token\n", encoding="utf-8")
    return workspace.resolve()


def _start_worker(start_child: Any, workspace: Path, *args: str, **shim_env: str) -> subprocess.Popen[bytes]:
    """A real detached-worker coordinator for ``workspace``, once it serves."""
    worker = start_child([*_WORKER_ARGS, str(workspace), *args], **shim_env)
    pid_file = workspace / ".coherence" / "server.pid"
    _wait_for(
        lambda: (port := read_port_from_file(pid_file)) is not None and not _port_refuses(port),
        "the coordinator to serve",
    )
    return worker


def _stop_as_older_releases_did(workspace: Path) -> int:
    """Send the migration request; once the port refuses connections while
    the workspace lock stays held, return the port."""
    pid_file = workspace / ".coherence" / "server.pid"
    port = read_port_from_file(pid_file)
    assert port is not None
    post(
        resolve_endpoint(workspace), "/admin/prepare-for-migration", {},
        extra_headers={"Coherence-Local-Operator": "true"},
    )
    _wait_for(lambda: _port_refuses(port), "the port to close")
    assert check_store(workspace).outcome is StoreCheckOutcome.LIVE, "the workspace lock was freed"
    return port


@pytest.fixture
def stale_worker(tmp_path: Path, start_child: Any) -> tuple[Path, subprocess.Popen[bytes], int]:
    workspace = _new_workspace(tmp_path)
    worker = _start_worker(start_child, workspace, "--bind-host", "127.0.0.1")
    return workspace, worker, _stop_as_older_releases_did(workspace)


@pytest.mark.parametrize("bind_args", [("--bind-host", "127.0.0.1"), ()], ids=["bind-host", "no-bind-host"])
def test_prepare_for_migration_ends_a_coordinator_that_kept_the_lock_after_its_port_closed(
    tmp_path: Path, start_child: Any, capsys: pytest.CaptureFixture[str], bind_args: tuple[str, ...],
) -> None:
    """Prevents the upgrade wedge: a coordinator stopped by the
    --prepare-for-migration of 0.16.1 or earlier keeps the workspace lock with
    its port closed, this command could not reach it, and no start could
    follow. Releases up to 0.10.0 started the worker with no --bind-host."""
    workspace = _new_workspace(tmp_path)
    worker = _start_worker(start_child, workspace, *bind_args)
    port = _stop_as_older_releases_did(workspace)

    rc = coherence_coordinator.main(["--root", str(workspace), "--prepare-for-migration"])

    captured = capsys.readouterr()
    assert rc == 0, captured
    assert f"ended pid {worker.pid}" in captured.out
    assert f"port {port}" in captured.out
    assert worker.wait(timeout=10) == -signal.SIGTERM
    assert check_store(workspace).outcome is not StoreCheckOutcome.LIVE


def test_prepare_for_migration_ends_a_coordinator_that_keeps_the_lock_when_the_request_closes_its_port(
    tmp_path: Path, start_child: Any, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Prevents this command, run against a serving coordinator of 0.16.1 or
    earlier, from giving up on the lock its own request left held."""
    workspace = _new_workspace(tmp_path)
    worker = _start_worker(start_child, workspace, "--bind-host", "127.0.0.1")
    monkeypatch.setattr(coherence_coordinator, "_LOCK_RELEASE_TIMEOUT_SEC", 1.0)

    rc = coherence_coordinator.main(["--root", str(workspace), "--prepare-for-migration"])

    captured = capsys.readouterr()
    assert rc == 0, captured
    assert "released 0 grant(s)" in captured.out
    assert f"ended pid {worker.pid}" in captured.out
    assert worker.wait(timeout=10) == -signal.SIGTERM


def test_start_names_a_coordinator_that_kept_the_lock_after_its_port_closed(
    stale_worker: tuple[Path, subprocess.Popen[bytes], int], monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Prevents a start from waiting out its port window and saying only that
    its worker did not become reachable, when the workspace lock is held by a
    coordinator whose port is closed."""
    workspace, worker, port = stale_worker

    def no_spawn(*args: object, **kwargs: object) -> None:
        pytest.fail("a start spawned a worker while another held the workspace lock")

    monkeypatch.setattr(coherence_coordinator.subprocess, "Popen", no_spawn)

    rc = coherence_coordinator.main(["--root", str(workspace)])

    captured = capsys.readouterr()
    assert rc == 2, captured
    assert f"pid {worker.pid}" in captured.err
    assert f"port {port}" in captured.err
    assert "0.16.1 or earlier" in captured.err
    assert "--prepare-for-migration" in captured.err
    assert worker.poll() is None, "a start names the coordinator and leaves it running"


def test_check_store_names_a_coordinator_that_kept_the_lock_after_its_port_closed(
    stale_worker: tuple[Path, subprocess.Popen[bytes], int], capsys: pytest.CaptureFixture[str],
) -> None:
    """Prevents check-store from saying a start joins a coordinator whose port
    is closed. The outcome, its exit code and its reason stay those of live."""
    workspace, worker, port = stale_worker

    rc = coherence_coordinator.main(["--root", str(workspace), "--check-store", "--json"])

    answer = json.loads(capsys.readouterr().out)
    assert rc == 15
    assert (answer["outcome"], answer["reason"]) == ("live", "coordinator_running")
    assert f"pid {worker.pid}" in answer["message"]
    assert f"port {port}" in answer["message"]
    assert "0.16.1 or earlier" in answer["message"]
    assert "a start joins it" not in answer["message"]
    assert worker.poll() is None


def test_check_store_does_not_name_a_serving_coordinator(
    tmp_path: Path, start_child: Any, capsys: pytest.CaptureFixture[str],
) -> None:
    """Prevents a coordinator whose port answers from being reported as one
    left behind with its port closed."""
    workspace = _new_workspace(tmp_path)
    _start_worker(start_child, workspace, "--bind-host", "127.0.0.1")

    rc = coherence_coordinator.main(["--root", str(workspace), "--check-store"])

    out = capsys.readouterr().out
    assert rc == 15
    assert "a start joins it" in out
    assert "0.16.1" not in out


def test_prepare_for_migration_does_not_end_a_lock_holder_that_is_not_a_coordinator(
    tmp_path: Path, start_child: Any, capsys: pytest.CaptureFixture[str],
) -> None:
    """Prevents ending a process whose command line is not the detached
    coordinator's, even when it holds the workspace lock that server.pid
    names it for."""
    workspace = _new_workspace(tmp_path, secret=True)
    pid_file = workspace / ".coherence" / "server.pid"
    holder = start_child(
        ["-c", "import time; time.sleep(600)"], SHIM_HOLD=str(pid_file), SHIM_PORT=str(_closed_port()),
    )

    rc = coherence_coordinator.main(["--root", str(workspace), "--prepare-for-migration"])

    captured = capsys.readouterr()
    assert rc == 2, captured
    assert "its command line is not a detached coordinator's" in captured.err
    assert f"kill {holder.pid}" in captured.err
    assert holder.poll() is None


_TLS_WORKER_OPTIONS = ("--bind-host", "127.0.0.1", "--tls-cert", "/certs/server.pem", "--tls-key", "/certs/server.key")


def test_prepare_for_migration_ends_a_worker_started_with_a_certificate(
    tmp_path: Path, start_child: Any, capsys: pytest.CaptureFixture[str],
) -> None:
    """The command line of a worker that serves https is a detached
    coordinator's too."""
    workspace = _new_workspace(tmp_path, secret=True)
    holder = start_child(
        [*_WORKER_ARGS, str(workspace), *_TLS_WORKER_OPTIONS],
        SHIM_HOLD=str(workspace / ".coherence" / "server.pid"), SHIM_PORT=str(_closed_port()), SHIM_SLEEP="1",
    )
    assert confirmed_worker_pid(workspace) == holder.pid

    rc = coherence_coordinator.main(["--root", str(workspace), "--prepare-for-migration"])

    assert rc == 0, capsys.readouterr()
    assert holder.wait(timeout=10) == -signal.SIGTERM


@pytest.mark.parametrize(
    "options",
    [
        _TLS_WORKER_OPTIONS[:4],
        (*_TLS_WORKER_OPTIONS[:2], *_TLS_WORKER_OPTIONS[4:]),
        (*_TLS_WORKER_OPTIONS[2:], *_TLS_WORKER_OPTIONS[:2]),
        (*_TLS_WORKER_OPTIONS[:2], *_TLS_WORKER_OPTIONS[4:], *_TLS_WORKER_OPTIONS[2:4]),
        _TLS_WORKER_OPTIONS[:-1],
        (*_TLS_WORKER_OPTIONS, "--quiet"),
    ],
    ids=["no-key", "no-certificate", "bind-host-last", "key-first", "no-key-path", "one-more"],
)
def test_a_worker_command_line_no_start_writes_is_not_confirmed(
    tmp_path: Path, start_child: Any, options: tuple[str, ...]
) -> None:
    workspace = _new_workspace(tmp_path, secret=True)
    start_child(
        [*_WORKER_ARGS, str(workspace), *options],
        SHIM_HOLD=str(workspace / ".coherence" / "server.pid"), SHIM_PORT=str(_closed_port()), SHIM_SLEEP="1",
    )
    assert confirmed_worker_pid(workspace) is None


def test_a_serving_worker_is_confirmed_and_its_workspace_without_one_is_not(
    tmp_path: Path, start_child: Any
) -> None:
    workspace = _new_workspace(tmp_path)
    assert confirmed_worker_pid(workspace) is None
    worker = _start_worker(start_child, workspace, "--bind-host", "127.0.0.1")
    assert confirmed_worker_pid(workspace) == worker.pid


def test_prepare_for_migration_does_not_end_the_coordinator_of_another_workspace(
    tmp_path: Path, start_child: Any, capsys: pytest.CaptureFixture[str],
) -> None:
    """Prevents ending another workspace's coordinator, whose root path
    starts with this workspace's, when it holds this workspace's lock."""
    workspace = _new_workspace(tmp_path, secret=True)
    other = Path(f"{workspace}-other")
    other.mkdir()
    holder = start_child(
        [*_WORKER_ARGS, str(other), "--bind-host", "127.0.0.1"],
        SHIM_HOLD=str(workspace / ".coherence" / "server.pid"), SHIM_PORT=str(_closed_port()), SHIM_SLEEP="1",
    )

    rc = coherence_coordinator.main(["--root", str(workspace), "--prepare-for-migration"])

    captured = capsys.readouterr()
    assert rc == 2, captured
    assert "is not this workspace" in captured.err
    assert holder.poll() is None


def test_prepare_for_migration_does_not_end_a_coordinator_that_does_not_hold_the_lock(
    tmp_path: Path, start_child: Any, capsys: pytest.CaptureFixture[str],
) -> None:
    """Prevents ending a process server.pid names when another process holds
    the workspace lock, even with this workspace's coordinator command line."""
    workspace = _new_workspace(tmp_path, secret=True)
    sleeper = start_child([*_WORKER_ARGS, str(workspace), "--bind-host", "127.0.0.1"], SHIM_SLEEP="1")
    write_coordinator_pid_file(workspace / ".coherence", _closed_port(), pid=sleeper.pid)

    rc = coherence_coordinator.main(["--root", str(workspace), "--prepare-for-migration"])

    captured = capsys.readouterr()
    assert rc == 2, captured
    assert "it does not have" in captured.err
    assert sleeper.poll() is None


def test_prepare_for_migration_fails_when_the_ended_coordinator_keeps_the_lock(
    tmp_path: Path, start_child: Any, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Prevents reporting a stop before the workspace lock is free: this
    coordinator ignores SIGTERM."""
    workspace = _new_workspace(tmp_path)
    worker = _start_worker(start_child, workspace, "--bind-host", "127.0.0.1", SHIM_IGNORE_TERM="1")
    _stop_as_older_releases_did(workspace)
    monkeypatch.setattr(coherence_coordinator, "_LOCK_RELEASE_TIMEOUT_SEC", 0.5)

    rc = coherence_coordinator.main(["--root", str(workspace), "--prepare-for-migration"])

    captured = capsys.readouterr()
    assert rc == 2, captured
    assert "still holds the workspace lock" in captured.err
    assert "ended pid" not in captured.out
    assert worker.poll() is None


def test_prepare_for_migration_does_not_end_a_worker_named_by_a_pid_out_of_range(
    stale_worker: tuple[Path, subprocess.Popen[bytes], int], capsys: pytest.CaptureFixture[str],
) -> None:
    """Prevents a server.pid pid beyond the pid range from being checked as
    the process it wraps to on macOS and then passed to os.kill unwrapped."""
    workspace, worker, port = stale_worker
    out_of_range = 2**32 + worker.pid
    # Rewritten in place, so the worker keeps its lock on the file.
    with (workspace / ".coherence" / "server.pid").open("r+", encoding="utf-8") as pid_file:
        pid_file.write(f"{out_of_range}\n{port}\n")
        pid_file.truncate()

    rc = coherence_coordinator.main(["--root", str(workspace), "--prepare-for-migration"])

    captured = capsys.readouterr()
    assert rc == 2, captured
    assert f"pid {out_of_range} is not a process id" in captured.err
    assert worker.poll() is None


@pytest.mark.parametrize(
    "pid_of, reason",
    [
        (lambda: 1, "belongs to the system"),
        (os.getpid, "it is this process"),
        (os.getppid, "started this command"),
        (lambda: 2**32 + os.getpid(), "is not a process id"),
    ],
    ids=["pid-1", "own-pid", "parent-pid", "out-of-range"],
)
def test_a_stale_coordinator_check_refuses_a_reserved_pid(
    tmp_path: Path, pid_of: Any, reason: str,
) -> None:
    """Prevents a server.pid that names pid 1, this process, its parent or a
    number beyond the pid range from reaching a signal."""
    from ccs.adapters.claude_code.stale_worker import find_stale_worker

    workspace = _new_workspace(tmp_path)
    write_coordinator_pid_file(workspace / ".coherence", _closed_port(), pid=pid_of())

    found = find_stale_worker(workspace)

    assert found is not None and found.refusal is not None
    assert reason in found.refusal


def _point_pid_file_at(workspace: Path, port: int) -> None:
    """Rewrite the port line of server.pid in place, so its coordinator keeps
    the lock it holds on that open file."""
    with (workspace / ".coherence" / "server.pid").open("r+", encoding="utf-8") as pid_file:
        lines = pid_file.read().splitlines()
        lines[1] = str(port)
        pid_file.seek(0)
        pid_file.write("\n".join(lines) + "\n")
        pid_file.truncate()


@pytest.fixture
def serving_worker_named_with_a_closed_port(
    tmp_path: Path, start_child: Any,
) -> tuple[Path, subprocess.Popen[bytes], int]:
    """A real coordinator that serves on its port while server.pid names a
    port nothing listens on. Returns the workspace, the worker and the port
    it serves on."""
    workspace = _new_workspace(tmp_path)
    worker = _start_worker(start_child, workspace, "--bind-host", "127.0.0.1")
    pid_file = workspace / ".coherence" / "server.pid"
    serving = read_port_from_file(pid_file)
    assert serving is not None
    inode = pid_file.stat().st_ino
    closed = _closed_port()
    _point_pid_file_at(workspace, closed)
    # Without these, the test passes for the wrong reason: a port that times
    # out is no evidence, and a file replaced by a new inode frees the lock.
    assert pid_file.stat().st_ino == inode
    assert _port_refuses(closed)
    assert not _port_refuses(serving)
    assert check_store(workspace).outcome is StoreCheckOutcome.LIVE
    return workspace, worker, serving


def test_prepare_for_migration_does_not_end_a_serving_coordinator_whose_pid_file_names_a_closed_port(
    serving_worker_named_with_a_closed_port: tuple[Path, subprocess.Popen[bytes], int],
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Prevents ending a coordinator that still serves because server.pid
    names a port nothing listens on: the coordinator listens on another."""
    workspace, worker, serving = serving_worker_named_with_a_closed_port

    rc = coherence_coordinator.main(["--root", str(workspace), "--prepare-for-migration"])

    captured = capsys.readouterr()
    assert rc == 2, captured
    assert "ended pid" not in captured.out
    assert "nothing listens" not in captured.err
    with pytest.raises(subprocess.TimeoutExpired):
        worker.wait(timeout=0.5)
    assert not _port_refuses(serving)


def test_start_does_not_name_a_serving_coordinator_whose_pid_file_names_a_closed_port(
    serving_worker_named_with_a_closed_port: tuple[Path, subprocess.Popen[bytes], int],
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """Prevents a start from naming a serving coordinator as one left with
    its port closed, and from sending the user to end it."""
    workspace, worker, _serving = serving_worker_named_with_a_closed_port

    def no_spawn(*args: object, **kwargs: object) -> None:
        raise OSError(errno.EAGAIN, "spawn stubbed by the test")

    monkeypatch.setattr(coherence_coordinator.subprocess, "Popen", no_spawn)

    rc = coherence_coordinator.main(["--root", str(workspace)])

    captured = capsys.readouterr()
    assert rc == 2, captured
    assert "could not spawn detached worker" in captured.err and "spawn stubbed by the test" in captured.err
    assert "0.16.1 or earlier" not in captured.err
    assert f"pid {worker.pid}" not in captured.err
    assert worker.poll() is None


def test_check_store_does_not_name_a_serving_coordinator_whose_pid_file_names_a_closed_port(
    serving_worker_named_with_a_closed_port: tuple[Path, subprocess.Popen[bytes], int],
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Prevents check-store from telling the user to end a serving
    coordinator because server.pid names a port nothing listens on."""
    workspace, worker, _serving = serving_worker_named_with_a_closed_port

    rc = coherence_coordinator.main(["--root", str(workspace), "--check-store", "--json"])

    answer = json.loads(capsys.readouterr().out)
    assert rc == 15
    assert answer["outcome"] == "live"
    assert "0.16.1" not in answer["message"]
    assert f"pid {worker.pid}" not in answer["message"]
    assert worker.poll() is None


# Whether a process listens on TCP, read from the kernel.

_LISTEN_THEN_READY = """\
import socket, sys, time
from pathlib import Path
host, listen, ready = sys.argv[1], sys.argv[2] == "listen", Path(sys.argv[3])
family = socket.AF_INET6 if ":" in host else socket.AF_INET
tcp = socket.socket(family, socket.SOCK_STREAM)
tcp.bind((host, 0))
if listen:
    tcp.listen()
udp = socket.socket(family, socket.SOCK_DGRAM)
udp.bind((host, 0))
ready.write_text(str(tcp.getsockname()[1]))
time.sleep(600)
"""

_HAS_LISTENING_READER = sys.platform == "darwin" or sys.platform.startswith("linux")


def _ipv6_loopback() -> bool:
    try:
        with socket.socket(socket.AF_INET6, socket.SOCK_STREAM) as sock:
            sock.bind(("::1", 0))
    except OSError:
        return False
    return True


def _start_socket_child(start_child: Any, tmp_path: Path, host: str, *, listen: bool) -> subprocess.Popen[bytes]:
    ready = tmp_path / f"socket-child-{uuid.uuid4().hex}.port"
    child = start_child(["-c", _LISTEN_THEN_READY, host, "listen" if listen else "bound", str(ready)])
    _wait_for(lambda: ready.exists() or child.poll() is not None, "the socket child to bind")
    assert child.poll() is None
    return child


@pytest.mark.skipif(not _HAS_LISTENING_READER, reason="no socket reader on this platform")
@pytest.mark.parametrize(
    "host",
    ["127.0.0.1", pytest.param("::1", marks=pytest.mark.skipif(not _ipv6_loopback(), reason="no IPv6 loopback"))],
    ids=["ipv4", "ipv6"],
)
def test_the_listening_reader_tells_a_listening_process_from_one_that_only_binds(
    tmp_path: Path, start_child: Any, host: str,
) -> None:
    """Prevents a coordinator that serves from being read as not listening,
    and a process with only a bound TCP socket from being read as listening."""
    listening = _start_socket_child(start_child, tmp_path, host, listen=True)
    bound_only = _start_socket_child(start_child, tmp_path, host, listen=False)

    assert stale_worker_module._LISTENING(listening.pid) is True
    assert stale_worker_module._LISTENING(bound_only.pid) is False


@pytest.mark.skipif(not _HAS_LISTENING_READER, reason="no socket reader on this platform")
def test_the_listening_reader_raises_for_a_process_that_ended(start_child: Any) -> None:
    """Prevents a pid with no process from reading as one that does not
    listen, which find_stale_worker would take as stale."""
    child = start_child(["-c", "import time; time.sleep(600)"])
    child.kill()
    child.wait(timeout=30)

    with pytest.raises(OSError):
        stale_worker_module._LISTENING(child.pid)


def test_a_coordinator_whose_sockets_cannot_be_listed_is_not_ended(
    stale_worker: tuple[Path, subprocess.Popen[bytes], int], monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Prevents a socket listing the kernel refuses from reading as a
    coordinator that listens on nothing."""
    workspace, worker, _port = stale_worker

    def refused(pid: int) -> bool:
        raise PermissionError(errno.EPERM, "Operation not permitted")

    monkeypatch.setattr(stale_worker_module, "_LISTENING", refused)

    rc = coherence_coordinator.main(["--root", str(workspace), "--prepare-for-migration"])

    captured = capsys.readouterr()
    assert rc == 2, captured
    assert "its sockets cannot be listed (Operation not permitted)" in captured.err
    assert f"kill {worker.pid}" in captured.err
    assert worker.poll() is None


# A process pin keeps the signal on the process that was checked.

_SLEEP = ["-c", "import time; time.sleep(600)"]


def test_a_process_pin_does_not_signal_a_process_that_took_the_pinned_pid(start_child: Any) -> None:
    """Prevents the SIGTERM meant for a confirmed coordinator from reaching
    another process that has its pid by the time the signal is sent. The
    kernel hands out no chosen pid, so the second child is paired with the
    first's pin as if it had the first's pid."""
    first = start_child(_SLEEP)
    with stale_worker_module._pinned(first.pid) as pin:
        first.kill()
        first.wait(timeout=30)
        second = start_child(_SLEEP)
        took_the_pid = dataclasses.replace(pin, pid=second.pid)

        assert stale_worker_module._signal_through(took_the_pid, signal.SIGTERM) is False

    with pytest.raises(subprocess.TimeoutExpired):
        second.wait(timeout=0.5)


def test_a_process_pin_of_a_process_that_ended_sends_no_signal(start_child: Any) -> None:
    """Prevents a pin from reporting a signal sent to a process that has
    ended, or from raising for it."""
    child = start_child(_SLEEP)
    with stale_worker_module._pinned(child.pid) as pin:
        child.kill()
        child.wait(timeout=30)

        assert stale_worker_module._signal_through(pin, signal.SIGTERM) is False


def test_a_process_pin_signals_the_process_it_pinned(start_child: Any) -> None:
    """Prevents a pin that never delivers: the process it pinned, still
    running, gets the signal."""
    child = start_child(_SLEEP)
    with stale_worker_module._pinned(child.pid) as pin:
        assert stale_worker_module._signal_through(pin, signal.SIGTERM) is True

    assert child.wait(timeout=10) == -signal.SIGTERM


def test_ending_a_stale_coordinator_checks_it_again_before_the_signal(
    tmp_path: Path, start_child: Any,
) -> None:
    """Prevents a signal sent on the strength of an earlier check: the
    coordinator named here serves on the port server.pid names."""
    workspace = _new_workspace(tmp_path)
    worker = _start_worker(start_child, workspace, "--bind-host", "127.0.0.1")

    refusal = stale_worker_module.end_stale_worker(workspace, worker.pid)

    assert refusal is not None
    with pytest.raises(subprocess.TimeoutExpired):
        worker.wait(timeout=0.5)


def test_ending_a_stale_coordinator_signals_only_the_pid_it_was_asked_to_end(
    stale_worker: tuple[Path, subprocess.Popen[bytes], int], start_child: Any,
) -> None:
    """Prevents the signal from reaching another pid than the one confirmed:
    server.pid names the stale coordinator, and the caller asks to end a
    different process."""
    workspace, worker, _port = stale_worker
    other = start_child(_SLEEP)

    refusal = stale_worker_module.end_stale_worker(workspace, other.pid)

    assert refusal is not None
    with pytest.raises(subprocess.TimeoutExpired):
        other.wait(timeout=0.5)
    assert worker.poll() is None


@pytest.mark.parametrize(
    "pid_of, reason",
    [(lambda: 1, "belongs to the system"), (lambda: 2**32 + os.getpid(), "is not a process id")],
    ids=["pid-1", "out-of-range"],
)
def test_ending_a_stale_coordinator_refuses_a_reserved_pid_before_pinning_it(
    tmp_path: Path, pid_of: Any, reason: str,
) -> None:
    """Prevents a pin of pid 1, or of a number beyond the pid range, which
    macOS reads as the process it wraps to and reports as ended."""
    workspace = _new_workspace(tmp_path)

    refusal = stale_worker_module.end_stale_worker(workspace, pid_of())

    assert refusal is not None and reason in refusal


def test_ending_a_stale_coordinator_pins_it_before_checking_it_again(
    stale_worker: tuple[Path, subprocess.Popen[bytes], int], monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Prevents a pin taken after the check, which leaves the pid free to
    change hands between the check and the pin."""
    workspace, worker, _port = stale_worker
    events: list[str] = []
    real = (stale_worker_module._pinned, stale_worker_module._COMMAND_LINE, stale_worker_module._signal_through)

    def pinned(pid: int) -> Any:
        events.append("pin")
        return real[0](pid)

    def command_line(pid: int) -> list[str]:
        events.append("check")
        return real[1](pid)

    def signal_through(pin: Any, signum: int) -> bool:
        events.append("signal")
        return real[2](pin, signum)

    monkeypatch.setattr(stale_worker_module, "_pinned", pinned)
    monkeypatch.setattr(stale_worker_module, "_COMMAND_LINE", command_line)
    monkeypatch.setattr(stale_worker_module, "_signal_through", signal_through)

    assert stale_worker_module.end_stale_worker(workspace, worker.pid) is None

    assert events == ["pin", "check", "signal"], events
    assert worker.wait(timeout=10) == -signal.SIGTERM


@pytest.mark.skipif(sys.platform != "darwin", reason="the macOS pin is the process start time")
def test_a_process_pin_does_not_signal_a_process_that_started_a_microsecond_later(start_child: Any) -> None:
    """Prevents a start-time pin compared to the second only, which two
    processes started in the same second with one pid would both match."""
    child = start_child(_SLEEP)
    with stale_worker_module._pinned(child.pid) as pin:
        seconds, micros = pin.handle
        later = dataclasses.replace(pin, handle=(seconds, micros + 1))

        assert stale_worker_module._signal_through(later, signal.SIGTERM) is False

    with pytest.raises(subprocess.TimeoutExpired):
        child.wait(timeout=0.5)


def test_a_coordinator_that_cannot_be_pinned_is_not_ended(
    stale_worker: tuple[Path, subprocess.Popen[bytes], int], monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Prevents a fallback to a signal by pid alone when the kernel refuses a
    pin, as a Linux older than 5.3 or a seccomp filter refuses pidfd_open."""
    workspace, worker, _port = stale_worker

    def refused(pid: int) -> object:
        raise OSError(errno.ENOSYS, "Function not implemented")

    monkeypatch.setattr(stale_worker_module, "_PIN_OPEN", refused)

    rc = coherence_coordinator.main(["--root", str(workspace), "--prepare-for-migration"])

    captured = capsys.readouterr()
    assert rc == 2, captured
    assert "cannot be pinned (Function not implemented)" in captured.err
    assert f"kill {worker.pid}" in captured.err
    assert worker.poll() is None


# ----------------------------------------------------------------------
# coherence_track + coherence_untrack — validation + happy path
# ----------------------------------------------------------------------


@pytest.mark.parametrize("bad_path,reason_substr", [
    # /etc/passwd is absolute AND outside the workspace — error message
    # changed 2026-05-26 from "must be relative" to "outside workspace root"
    # because absolute paths INSIDE the workspace are now auto-normalized
    # (operator-UX fix: skill template passes absolute paths verbatim).
    ("/etc/passwd", "outside workspace root"),
    ("../../../etc/passwd", "'..'"),
    ("", "empty"),
])
def test_track_rejects_invalid_paths_without_network(
    git_workspace: Path, capsys: pytest.CaptureFixture[str],
    bad_path: str, reason_substr: str,
) -> None:
    """Pre-validation: invalid paths exit 1 without a network round-trip."""
    rc = coherence_track.main(["--root", str(git_workspace), bad_path])
    captured = capsys.readouterr()
    assert rc == 1
    # ce-review P2 fix #15: rejection messages go to stderr
    assert reason_substr in captured.err


def test_track_accepts_absolute_path_inside_workspace(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """Operator-UX fix 2026-05-26: skill template passes absolute paths verbatim
    (`/agent-coherence:track /abs/path/file.md`); CLI must auto-normalize to
    workspace-relative form before validation + before send-to-coordinator.
    Tracked.yaml must contain the WORKSPACE-RELATIVE form, never the absolute
    path — otherwise tracked.yaml drifts across machines / worktrees."""
    workspace, port = live_coordinator
    target = workspace / "docs" / "plan.md"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("plan v1")

    rc = coherence_track.main(["--root", str(workspace), str(target)])
    captured = capsys.readouterr()
    assert rc == 0, f"expected 0, got {rc}; stderr: {captured.err}"
    # Success message uses the workspace-relative form (operator sees clean output)
    assert "tracked docs/plan.md" in captured.out
    # tracked.yaml contains workspace-relative — NO absolute path leak
    tracked_yaml = workspace / ".coherence" / "tracked.yaml"
    content = tracked_yaml.read_text()
    assert "docs/plan.md" in content
    assert str(target) not in content, (
        "absolute path leaked into tracked.yaml — file is now machine-specific. "
        f"content: {content!r}"
    )


def test_untrack_accepts_absolute_path_inside_workspace(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """Same defense-in-depth fix for the sibling untrack CLI."""
    workspace, port = live_coordinator
    target = workspace / "docs" / "draft.md"

    rc = coherence_untrack.main(["--root", str(workspace), str(target)])
    captured = capsys.readouterr()
    assert rc == 0, f"expected 0, got {rc}; stderr: {captured.err}"
    assert "untracked docs/draft.md" in captured.out
    ignored_yaml = workspace / ".coherence" / "ignored.yaml"
    content = ignored_yaml.read_text()
    assert "docs/draft.md" in content
    assert str(target) not in content


def test_track_accepts_a_root_spelled_in_another_case(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """An absolute path whose workspace root is typed in another case than the
    disk's (``REPO`` for ``Repo``) is tracked relative to the root, as the hook
    client sends it, whichever of the two spellings carries the other case."""
    workspace, _ = live_coordinator
    other_case = workspace.parent / workspace.name.swapcase()
    if not other_case.exists():
        pytest.skip("the temporary disk keeps two spellings apart, so no other spelling reaches the root")
    (workspace / "docs").mkdir()
    (workspace / "docs" / "plan.md").write_text("plan")
    (workspace / "docs" / "notes.md").write_text("notes")

    rc = coherence_track.main(["--root", str(workspace), str(other_case / "docs" / "plan.md")])
    captured = capsys.readouterr()
    assert rc == 0, captured.err
    assert "tracked docs/plan.md" in captured.out

    rc = coherence_track.main(["--root", str(other_case), str(workspace / "docs" / "notes.md")])
    captured = capsys.readouterr()
    assert rc == 0, captured.err
    assert "tracked docs/notes.md" in captured.out


def test_track_refuses_a_link_that_does_not_resolve_without_network(
    git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A dangling link is refused before any request, not tracked under the
    missing target's path: once the target exists, that would be a second
    name for the file the link names."""
    (git_workspace / "data").mkdir()
    (git_workspace / "data" / "dangle.md").symlink_to("nope.md")

    rc = coherence_track.main(["--root", str(git_workspace), str(git_workspace / "data" / "dangle.md")])
    captured = capsys.readouterr()
    assert rc == 1
    assert "link does not resolve" in captured.err


def test_track_no_coordinator_running_exits_2(
    git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Valid path but coordinator down → exit 2."""
    rc = coherence_track.main(["--root", str(git_workspace), "docs/plan.md"])
    captured = capsys.readouterr()
    assert rc == 2
    # ce-review P2 fix #15: coordinator-unavailable message goes to stderr
    assert "no coordinator running" in captured.err


def test_track_against_live_coordinator(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """Happy path: track a valid path → exit 0, /policy/track returns added."""
    workspace, port = live_coordinator
    # Create the file so the "does not exist on disk yet" warning doesn't fire
    target = workspace / "docs" / "plan.md"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("plan v1")

    rc = coherence_track.main(["--root", str(workspace), "docs/plan.md"])
    captured = capsys.readouterr()
    assert rc == 0
    assert "tracked docs/plan.md" in captured.out
    # tracked.yaml should now exist with the path
    tracked_yaml = workspace / ".coherence" / "tracked.yaml"
    assert tracked_yaml.is_file()
    assert "docs/plan.md" in tracked_yaml.read_text()


def test_track_warns_on_path_not_on_disk(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """Happy-ish path: tracking a path that doesn't exist on disk yet warns
    but still exits 0 (path will be seeded on first Read)."""
    workspace, port = live_coordinator
    rc = coherence_track.main(["--root", str(workspace), "docs/future.md"])
    captured = capsys.readouterr()
    assert rc == 0
    # Success ("tracked docs/future.md") on stdout; warning ("does not exist
    # on disk yet") on stderr per ce-review P2 fix #15.
    assert "tracked docs/future.md" in captured.out
    assert "does not exist on disk yet" in captured.err


def test_untrack_against_live_coordinator(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """Happy path: untrack a path → ignored.yaml updated, response carries removed list."""
    workspace, port = live_coordinator
    rc = coherence_untrack.main(["--root", str(workspace), "docs/draft.md"])
    captured = capsys.readouterr()
    assert rc == 0
    assert "untracked docs/draft.md" in captured.out
    ignored_yaml = workspace / ".coherence" / "ignored.yaml"
    assert ignored_yaml.is_file()
    assert "docs/draft.md" in ignored_yaml.read_text()


def test_untrack_of_a_strict_path_is_refused_with_its_own_exit_code(
    git_workspace: Path, fast_cfg: LifecycleConfig, capsys: pytest.CaptureFixture[str]
) -> None:
    """#261: the coordinator refuses to untrack a path it enforces in strict
    mode (typed reason ``untrack_strict_path``, nothing written). The CLI
    classifies the refusal by that reason, names the strict pattern, says how
    to untrack it (restart without the strict entry), and exits 3 — distinct
    from a transport error (2)."""
    coherence_dir = git_workspace / ".coherence"
    coherence_dir.mkdir()
    (coherence_dir / "tracked.yaml").write_text("- data/**\n")
    (coherence_dir / "strict_mode.yaml").write_text("- data/**\n")
    assert ensure_coordinator(git_workspace, config=fast_cfg) > 0
    try:
        rc = coherence_untrack.main(["--root", str(git_workspace), "data/a.txt", "notes.md"])
        captured = capsys.readouterr()
        assert rc == 3, captured
        assert "refused 'data/a.txt': enforced in strict mode by data/**" in captured.err
        assert "restart the coordinator" in captured.err
        assert captured.out == ""
        assert not (coherence_dir / "ignored.yaml").exists(), "the request wrote nothing"
    finally:
        stop_coordinator(git_workspace)


@pytest.mark.parametrize("bad_path,reason_substr", [
    # See test_track_rejects_invalid_paths_without_network for rationale on
    # the 2026-05-26 message change from "must be relative" to "outside
    # workspace root" — sibling normalization fix applies to untrack too.
    ("/etc/passwd", "outside workspace root"),
    ("../escape", "'..'"),
    ("", "empty"),
])
def test_untrack_rejects_invalid_paths_without_network(
    git_workspace: Path, capsys: pytest.CaptureFixture[str],
    bad_path: str, reason_substr: str,
) -> None:
    rc = coherence_untrack.main(["--root", str(git_workspace), bad_path])
    captured = capsys.readouterr()
    assert rc == 1
    # ce-review P2 fix #15: rejection messages go to stderr
    assert reason_substr in captured.err


# ----------------------------------------------------------------------
# coherence_status --show-policy
# ----------------------------------------------------------------------


def test_show_policy_renders_pending_section_when_path_not_yet_observed(
    live_coordinator, capsys: pytest.CaptureFixture[str],
) -> None:
    """A user-added path that has never been pre-read must appear under
    'Tracked (pending first read):' — it is in user_added_patterns but
    not yet in tracked_artifacts."""
    workspace, port = live_coordinator
    from ccs.cli._coherence_client import post as _post
    from ccs.cli._coherence_client import resolve_endpoint
    endpoint = resolve_endpoint(workspace)

    # Add a path via /policy/track so it enters user_added_patterns.
    path = "pending_first_read_test.md"
    resp = _post(endpoint, "/policy/track", {"paths": [path]})
    assert path in resp.get("added", []), f"track failed: {resp}"

    rc = coherence_status.main([
        "--root", str(workspace), "--detail", "full", "--show-policy",
    ])
    captured = capsys.readouterr()
    assert rc == 0
    assert "Tracked (pending first read):" in captured.out
    assert path in captured.out


def test_show_policy_renders_none_after_path_is_observed(
    live_coordinator, capsys: pytest.CaptureFixture[str],
) -> None:
    """Once a pre-read fires for every user-added path, the pending list
    is empty and the 'none' branch renders."""
    workspace, port = live_coordinator
    import uuid as _uuid

    from ccs.cli._coherence_client import post as _post
    from ccs.cli._coherence_client import resolve_endpoint
    endpoint = resolve_endpoint(workspace)

    path = "observed_test.md"
    _post(endpoint, "/policy/track", {"paths": [path]})

    # Fire a pre-read to seed the artifact into tracked_artifacts.
    sid = str(_uuid.uuid4())
    _post(endpoint, "/hooks/pre-read", {
        "session_id": sid,
        "path": path,
        "content_hash": "a" * 64,
    })

    rc = coherence_status.main([
        "--root", str(workspace), "--detail", "full", "--show-policy",
    ])
    captured = capsys.readouterr()
    assert rc == 0
    assert "Tracked (pending first read): none" in captured.out


def test_show_policy_json_injects_pending_first_read_key(
    live_coordinator, capsys: pytest.CaptureFixture[str],
) -> None:
    """--show-policy --json injects 'policy_pending_first_read' into the
    payload so agent callers get the same data as the table renderer."""
    workspace, port = live_coordinator
    from ccs.cli._coherence_client import post as _post
    from ccs.cli._coherence_client import resolve_endpoint
    endpoint = resolve_endpoint(workspace)

    path = "json_pending_test.md"
    _post(endpoint, "/policy/track", {"paths": [path]})

    rc = coherence_status.main([
        "--root", str(workspace), "--detail", "full", "--show-policy", "--json",
    ])
    captured = capsys.readouterr()
    assert rc == 0
    data = json.loads(captured.out)
    assert "policy_pending_first_read" in data, (
        "--json --show-policy must inject 'policy_pending_first_read' key"
    )
    assert path in data["policy_pending_first_read"]


# ----------------------------------------------------------------------
# _coherence_client — endpoint resolution edge cases
# ----------------------------------------------------------------------


def test_resolve_endpoint_missing_pid_file(git_workspace: Path) -> None:
    """No port file → CoordinatorUnavailable with operator-friendly message."""
    with pytest.raises(CoordinatorUnavailable) as excinfo:
        resolve_endpoint(git_workspace)
    assert "no coordinator running" in str(excinfo.value)


def test_resolve_endpoint_missing_secret_file(git_workspace: Path) -> None:
    """Port file present but hook.secret missing → CoordinatorUnavailable."""
    (git_workspace / ".coherence").mkdir(parents=True, exist_ok=True, mode=0o700)
    write_coordinator_pid_file(git_workspace / ".coherence", 50000)
    with pytest.raises(CoordinatorUnavailable) as excinfo:
        resolve_endpoint(git_workspace)
    assert "authentication unavailable" in str(excinfo.value)


def test_resolve_endpoint_empty_secret(git_workspace: Path) -> None:
    """hook.secret exists but is empty → CoordinatorUnavailable."""
    coh = git_workspace / ".coherence"
    coh.mkdir(parents=True, exist_ok=True, mode=0o700)
    write_coordinator_pid_file(coh, 50000)
    (coh / "hook.secret").write_text("")
    with pytest.raises(CoordinatorUnavailable) as excinfo:
        resolve_endpoint(git_workspace)
    assert "empty" in str(excinfo.value)


@pytest.mark.parametrize(
    "content",
    [b"SENTINEL-\nTOKEN", b"SENTINEL-\r\nTOKEN", b"SENTINEL-\tTOKEN", b"SENTINEL-\xffTOKEN", "SENTINEL-\u20acTOKEN".encode()],
    ids=["lf", "crlf", "tab", "not_utf8", "non_ascii"],
)
def test_resolve_endpoint_refuses_a_secret_that_is_not_one_printable_line(
    git_workspace: Path, content: bytes
) -> None:
    """hook.secret that a header cannot carry → CoordinatorUnavailable naming
    the file, holding no part of the secret."""
    coh = git_workspace / ".coherence"
    coh.mkdir(parents=True, exist_ok=True, mode=0o700)
    write_coordinator_pid_file(coh, 50000)
    (coh / "hook.secret").write_bytes(content)
    with pytest.raises(CoordinatorUnavailable) as excinfo:
        resolve_endpoint(git_workspace)
    refusal = excinfo.value
    assert "hook.secret is not printable ASCII" in str(refusal)
    assert refusal.__context__ is None and refusal.__cause__ is None
    assert "SENTINEL" not in repr(refusal.args)


def test_render_table_marks_a_holder_with_no_known_name(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A holder whose grant outlived the coordinator that issued it arrives
    with ``agent_name: null``. The renderer must say so, not print "None" —
    and must not reuse the "no held grants" line, which means the opposite."""
    monkeypatch.setenv("COLUMNS", "80")
    payload = {
        "tracked_artifacts": [{"path": "docs/plan.md", "version": 2}],
        "sessions": [
            {
                "agent_name": None,
                "agent_id": "4c9625da-356c-527f-b5d7-027f181f7748",
                "states": {"docs/plan.md": "EXCLUSIVE"},
            },
        ],
        "policy_summary": {},
        "coordinator_pid": 0,
    }
    coherence_status._render_table(payload)
    out = capsys.readouterr().out

    assert "None" not in out
    assert "name unknown" in out
    assert "4c9625da" in out
    assert "docs/plan.md" in out and "EXCLUSIVE" in out
    assert "No active sessions." not in out


def test_render_table_names_a_sweep_reclaim_beside_held_states(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """#195: the operator tier's ``reclaimed`` map renders under the session,
    labelled as a reclaim with its trigger and time — not as a held state, and
    not as the "no held grants" line a clean release prints."""
    monkeypatch.setenv("COLUMNS", "120")
    payload = {
        "tracked_artifacts": [{"path": "docs/plan.md", "version": 2}],
        "sessions": [
            {
                "agent_name": "claude-session-x",
                "agent_id": "4c9625da-356c-527f-b5d7-027f181f7748",
                "states": {"docs/spec.md": "SHARED"},
                "reclaimed": {
                    "docs/plan.md": {"trigger": "reclaim_heartbeat", "reclaimed_at_unix_ts": 1789558656}
                },
            },
            {
                "agent_name": "claude-session-y",
                "agent_id": "5c9625da-356c-527f-b5d7-027f181f7748",
                "states": {},
                "reclaimed": {},
            },
        ],
        "policy_summary": {},
        "coordinator_pid": 0,
        "sweep_reclaims_total": 1,
    }
    coherence_status._render_table(payload)
    out = capsys.readouterr().out

    assert "reclaimed (reclaim_heartbeat at 1789558656)" in out
    assert "docs/spec.md" in out and "SHARED" in out
    # The released session (y) still reads as holding nothing.
    assert out.count("(no held grants)") == 1
    assert "sweep_reclaims_total" in out


def test_render_table_keeps_full_paths_beside_a_reclaim_at_80_columns(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """#195: a reclaim label is far wider than a state name. At the 80-column
    fallback an agent's shell tool gets, it must not shrink the path column
    until two different paths print the same."""
    monkeypatch.delenv("COLUMNS", raising=False)
    plan_a, plan_b = "docs/plans/2026-10-a-rollout-plan.md", "docs/plans/2026-10-b-rollout-plan.md"
    payload = {
        "tracked_artifacts": [{"path": plan_a, "version": 2}, {"path": plan_b, "version": 1}],
        "sessions": [
            {
                "agent_name": "claude-session-x",
                "agent_id": "4c9625da-356c-527f-b5d7-027f181f7748",
                "states": {plan_a: "SHARED", plan_b: "EXCLUSIVE"},
                "reclaimed": {plan_a: {"trigger": "reclaim_heartbeat", "reclaimed_at_unix_ts": 1789558656}},
            },
        ],
        "policy_summary": {},
        "coordinator_pid": 0,
    }
    coherence_status._render_table(payload)
    session_lines = capsys.readouterr().out.split("Sessions:", 1)[1].splitlines()

    assert any(plan_a in ln and "reclaimed (reclaim_heartbeat" in ln for ln in session_lines)
    assert any(plan_b in ln and "EXCLUSIVE" in ln for ln in session_lines)


def test_render_table_keeps_a_reread_state_beside_its_reclaim(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """#195: a reclaimed session that re-read the path holds it SHARED and is
    still listed under ``reclaimed``. The line shows both, so the read it holds
    does not vanish behind the reclaim label."""
    monkeypatch.setenv("COLUMNS", "120")
    payload = {
        "tracked_artifacts": [{"path": "docs/plan.md", "version": 2}],
        "sessions": [
            {
                "agent_name": "claude-session-x",
                "agent_id": "4c9625da-356c-527f-b5d7-027f181f7748",
                "states": {"docs/plan.md": "SHARED"},
                "reclaimed": {
                    "docs/plan.md": {"trigger": "reclaim_heartbeat", "reclaimed_at_unix_ts": 1789558656}
                },
            },
        ],
        "policy_summary": {},
        "coordinator_pid": 0,
    }
    coherence_status._render_table(payload)
    out = capsys.readouterr().out

    [line] = [ln for ln in out.splitlines() if "docs/plan.md" in ln and "reclaimed" in ln]
    assert "SHARED" in line
    assert "reclaimed (reclaim_heartbeat at 1789558656)" in line


def test_render_table_prints_a_bare_reclaim_label_for_a_path_the_session_no_longer_holds(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A reclaimed path the session holds nothing on prints the label alone,
    with no state ahead of it, and an entry missing its fields prints ``?``
    for each rather than failing. A session listed only for reclaims is not
    one that holds nothing, so neither prints the "no held grants" line."""
    monkeypatch.setenv("COLUMNS", "120")
    payload = {
        "tracked_artifacts": [{"path": "docs/plan.md", "version": 2}],
        "sessions": [
            {
                "agent_name": None,
                "agent_id": "4c9625da-356c-527f-b5d7-027f181f7748",
                "states": {},
                "reclaimed": {
                    "docs/plan.md": {"trigger": "reclaim_max_hold", "reclaimed_at_unix_ts": 1789558656}
                },
            },
            {
                "agent_name": "claude-session-z",
                "agent_id": "6c9625da-356c-527f-b5d7-027f181f7748",
                "states": {},
                "reclaimed": {"docs/spec.md": {}},
            },
        ],
        "policy_summary": {},
        "coordinator_pid": 0,
    }
    coherence_status._render_table(payload)
    session_lines = capsys.readouterr().out.split("Sessions:", 1)[1].splitlines()

    [line] = [ln for ln in session_lines if "docs/plan.md" in ln]
    assert line.split() == ["docs/plan.md", "reclaimed", "(reclaim_max_hold", "at", "1789558656)"]
    [line] = [ln for ln in session_lines if "docs/spec.md" in ln]
    assert line.split() == ["docs/spec.md", "reclaimed", "(?", "at", "?)"]
    assert "(no held grants)" not in "\n".join(session_lines)


# ----------------------------------------------------------------------
# coherence_status — the handoffs block (#185)
# ----------------------------------------------------------------------

_GIVER_AGENT = "4c9625da-356c-527f-b5d7-027f181f7748"
_SUCCESSOR_AGENT = "0f3e1a2b-5c6d-5e7f-8a9b-0c1d2e3f4a5b"


def _status_payload(**plan_entry_extra: object) -> dict:
    """A ``/status`` payload with two tracked artifacts and one session; the
    ``plan.md`` entry gains ``plan_entry_extra`` (the ``handoff`` key)."""
    return {
        "coordinator_pid": 4242,
        "coordinator_uptime_seconds": 12.0,
        "coordinator_backend": "python",
        "coordinator_version": "9.9.9",
        "policy_summary": {
            "default_pattern_count": 3, "user_added_pattern_count": 0, "ignored_pattern_count": 0,
        },
        "tracked_artifacts": [
            {"path": "plan.md", "version": 2, **plan_entry_extra},
            {"path": "spec.md", "version": 1},
        ],
        "sessions": [
            {"agent_id": _GIVER_AGENT, "agent_name": "claude-session-x", "states": {"spec.md": "SHARED"}},
        ],
    }


#: Today's text rendering of :func:`_status_payload` with no handoff key, at 80
#: columns, written out by hand.
_STATUS_TEXT_WITHOUT_HANDOFF = (
    "Coordinator: pid=4242 uptime=12s backend=python version=9.9.9\n"
    "\n"
    "Policy: 3 default pattern(s), 0 user-added, 0 ignored\n"
    "\n"
    "Observed artifacts:\n"
    "  version = artifact revision: starts at 1, +1 on every committed edit\n"
    "  (a read is flagged stale when its version is behind the current one)\n"
    "\n"
    "  path     version\n"
    "  -------  -------\n"
    "  plan.md        2\n"
    "  spec.md        1\n"
    "\n"
    "Sessions:\n"
    "  4c9625da  claude-session-x\n"
    "    spec.md  SHARED\n"
)


@pytest.mark.parametrize(("rejected", "policy_line"), [
    (2, "Policy: 3 default pattern(s), 0 user-added, 0 ignored, 2 rejected"),
    (0, "Policy: 3 default pattern(s), 0 user-added, 0 ignored"),
])
def test_status_text_counts_rejected_patterns_only_when_there_are_any(
    capsys: pytest.CaptureFixture[str], rejected: int, policy_line: str
) -> None:
    """A policy file that loads as no entries counts as a rejected pattern
    (#284), and the Policy line says how many there are, so an operator sees
    an emptied tracked.yaml instead of a workspace that merely has no user
    patterns. With none, the line is exactly what it was."""
    payload = _status_payload()
    payload["policy_summary"]["rejected_pattern_count"] = rejected

    coherence_status._render_table(payload)

    assert policy_line in capsys.readouterr().out.splitlines()


def _handoff_key(**extra: object) -> dict:
    return {
        "giver": _GIVER_AGENT, "successor": _SUCCESSOR_AGENT, "version_at_transfer": 2,
        "hold_shape": "SHARED", "status": "pending", "live": True, **extra,
    }


def test_status_text_lists_a_handoff_after_the_artifacts_table(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """An entry carrying the ``handoff`` key gets one line in a handoffs
    block printed right after the artifacts table: the path, giver and
    successor as short session-level agent ids, the version at transfer, the
    status and the record's age from its created timestamp. Everything else
    is today's output. Prevents a pending handoff being visible only in
    ``--json``, so an operator reading the table sees a fenced giver as an
    ordinary holder."""
    monkeypatch.setenv("COLUMNS", "80")
    payload = _status_payload(handoff=_handoff_key(created_at_unix_ts=time.time() - 125))

    coherence_status._render_table(payload)

    handoffs_block = (
        "Handoffs:\n"
        "  giver → successor, by session agent id (first 8 characters, as under Sessions)\n"
        "  plan.md: 4c9625da → 0f3e1a2b at version 2 (pending, 2m ago)\n"
        "\n"
    )
    expected = _STATUS_TEXT_WITHOUT_HANDOFF.replace("\nSessions:\n", "\n" + handoffs_block + "Sessions:\n")
    assert capsys.readouterr().out == expected


def test_status_text_lists_changes_made_outside_the_coordinator_after_the_artifacts(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """#278: an entry carrying ``foreign_writes`` (the operator tier) gets one
    line in a block after the artifacts table: the changes the detector found
    on disk with no commit behind them, and the ones it excused as a write
    still landing. A mediated count alone is no news and prints nothing.
    Prevents a detected out-of-band change being visible only in --json."""
    monkeypatch.setenv("COLUMNS", "80")
    payload = _status_payload(foreign_writes={"foreign": 2, "lag_suppressed": 1, "mediated": 3})
    payload["tracked_artifacts"][1]["foreign_writes"] = {"mediated": 4}

    coherence_status._render_table(payload)

    block = (
        "Changes made outside the coordinator (counted by the foreign-write detector):\n"
        "  plan.md: 2 foreign, 1 excused as a write still landing\n"
        "\n"
    )
    expected = _STATUS_TEXT_WITHOUT_HANDOFF.replace("\nSessions:\n", "\n" + block + "Sessions:\n")
    assert capsys.readouterr().out == expected


def test_status_counters_print_the_hash_mismatch_counts(
    capsys: pytest.CaptureFixture[str]
) -> None:
    """#278: the two counters that move when a reader's bytes differ from the
    recorded content print in the counter block, which shows them in the
    table and in --detail metrics alike; they used to reach only --json."""
    coherence_status._render_counter_block({
        "fresh_shared_hash_mismatch_total": 3,
        "shared_foreign_lag_suppressed_total": 1,
    })

    lines = capsys.readouterr().out.splitlines()
    assert f"  {'fresh_shared_hash_mismatch_total':<40}  3" in lines
    assert f"  {'shared_foreign_lag_suppressed_total':<40}  1" in lines


def test_status_text_is_byte_identical_to_today_when_no_entry_carries_a_handoff(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """With no ``handoff`` key on any entry the table is today's output,
    byte for byte, with no empty handoffs heading. Prevents every workspace
    that never hands a path off seeing its status output change."""
    monkeypatch.setenv("COLUMNS", "80")

    coherence_status._render_table(_status_payload())

    assert capsys.readouterr().out == _STATUS_TEXT_WITHOUT_HANDOFF


def test_status_text_renders_a_handoff_without_an_age_when_the_entry_has_no_timestamp(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The default tier's ``handoff`` key carries no created timestamp (only the
    operator tier does): the line is printed without an age rather than with
    a made-up one. Prevents a ``--detail minimal`` table inventing how long a
    handoff has been pending."""
    monkeypatch.setenv("COLUMNS", "80")
    payload = _status_payload(handoff=_handoff_key(status="completed"))

    coherence_status._render_table(payload)

    lines = capsys.readouterr().out.splitlines()
    assert "  plan.md: 4c9625da → 0f3e1a2b at version 2 (completed)" in lines
    assert not any("ago" in line for line in lines)


def test_status_text_marks_a_handoff_that_has_ended_although_its_label_still_reads_pending(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A record ends when the path's version moves, and a write can move it
    without changing the label, so an ended record can still read
    ``pending``. The line says it has ended. Prevents an operator reading the
    table as a giver still fenced and acting on a handoff that is over."""
    monkeypatch.setenv("COLUMNS", "80")
    payload = _status_payload(handoff=_handoff_key(live=False))

    coherence_status._render_table(payload)

    lines = capsys.readouterr().out.splitlines()
    assert "  plan.md: 4c9625da → 0f3e1a2b at version 2 (pending, ended)" in lines


# ----------------------------------------------------------------------
# coherence_status — the registry schema version in the header (#294)
# ----------------------------------------------------------------------


def test_status_text_header_shows_the_registry_schema_version_after_the_version(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A coordinator that sends ``registry_schema_version`` gets it in the
    table's header line as ``schema=N`` right after ``version=``, and nothing
    else in the table changes. Prevents an operator having to switch to
    ``--json`` to see whether an older release can still open the store."""
    monkeypatch.setenv("COLUMNS", "80")

    coherence_status._render_table({**_status_payload(), "registry_schema_version": 10})

    expected = _STATUS_TEXT_WITHOUT_HANDOFF.replace(
        "version=9.9.9\n", "version=9.9.9 schema=10\n", 1
    )
    assert capsys.readouterr().out == expected


def test_status_metrics_line_shows_the_registry_schema_version_after_the_version(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """``--detail metrics`` prints the schema number in its summary line too,
    after the version. Prevents a scraper reading the metrics text from
    missing the store format the JSON already carries."""
    coherence_status._render_metrics({**_status_payload(), "registry_schema_version": 10})

    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == "Coordinator metrics: backend=python version=9.9.9 schema=10"


@pytest.mark.parametrize("schema_field", [{}, {"registry_schema_version": None}], ids=["absent", "null"])
def test_status_header_and_metrics_line_are_unchanged_without_a_schema_version(
    schema_field: dict, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """An older coordinator sends no ``registry_schema_version``, nor the
    Node coordinator's ``schema_version``: the table and the metrics line are byte for
    byte what they were, with no ``schema=`` placeholder. Prevents a guessed or
    empty schema number standing in for one the coordinator never sent."""
    monkeypatch.setenv("COLUMNS", "80")
    payload = {**_status_payload(), **schema_field}

    coherence_status._render_table(payload)
    assert capsys.readouterr().out == _STATUS_TEXT_WITHOUT_HANDOFF

    coherence_status._render_metrics(payload)
    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == "Coordinator metrics: backend=python version=9.9.9"


def test_status_header_shows_the_schema_version_a_live_coordinator_sends(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """Against a real coordinator, the table header and the metrics line end
    with the ``registry_schema_version`` the coordinator's own ``--json``
    answer carries. Prevents the command reading a key the coordinator does
    not send, which the stub-payload tests cannot see."""
    workspace, _ = live_coordinator
    assert coherence_status.main(["--root", str(workspace), "--detail", "metrics", "--json"]) == 0
    schema = json.loads(capsys.readouterr().out)["registry_schema_version"]
    assert type(schema) is int

    assert coherence_status.main(["--root", str(workspace)]) == 0
    [header] = [ln for ln in capsys.readouterr().out.splitlines() if ln.startswith("Coordinator: ")]
    assert header.endswith(f" schema={schema}")

    assert coherence_status.main(["--root", str(workspace), "--detail", "metrics"]) == 0
    assert capsys.readouterr().out.splitlines()[0].endswith(f" schema={schema}")


# ----------------------------------------------------------------------
# coherence_status -- the backend and version of a Node coordinator (#518)
# ----------------------------------------------------------------------

#: The Node coordinator's default-tier ``/status`` body as a 0.6.0 build
#: answers it: it names its version and schema in ``version`` and
#: ``schema_version``, and sends no ``coordinator_*`` key.
_NODE_STATUS_BODY = {
    "backend": "node",
    "coordinator_uptime_seconds": 27,
    "counts": {"sessions": 0, "tracked_artifacts": 0},
    "fold_profile": "caseless",
    "fold_table_unicode": "17.0.0",
    "policy_summary": {
        "coordinator_root": ".", "default_pattern_count": 9, "ignored_pattern_count": 0,
        "rejected_pattern_count": 0, "strict_mode_pattern_count": 1, "user_added_pattern_count": 1,
    },
    "schema_version": 5,
    "sessions": [],
    "status": "ok",
    "tracked_artifacts": [],
    "version": "0.6.0",
}

#: The same build's ``/status?detail=metrics`` body.
_NODE_METRICS_BODY = {
    "backend": "node", "counters": {}, "fold_profile": "caseless",
    "fold_table_unicode": "17.0.0", "version": "0.6.0",
}


def _status_against(workspace: Path, body: dict, detail: str | None = None) -> int:
    """``agent-coherence-status``'s exit code for ``workspace`` at ``detail``
    while the stub coordinator answers ``/status`` with ``body``."""
    _StubCoordinator.answers = {"/status": (200, body)}
    detail_args = [] if detail is None else ["--detail", detail]
    return coherence_status.main(["--root", str(workspace), *detail_args])


def test_status_names_the_node_coordinator_and_its_version(
    stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """Against a coordinator whose pid file says ``backend=node`` and whose
    body carries Node's ``version`` and ``schema_version`` but no
    ``coordinator_*`` key, the table header says ``backend=node`` with that
    version and schema, and the metrics line says ``backend=node`` with that
    version. Prevents the command calling the Node coordinator ``python`` with
    an empty version, when a refusal sends the operator here to see the
    coordinator's version."""
    workspace, port = stub_coordinator
    (workspace / ".coherence" / "server.pid").write_text(f"999\n{port}\nbackend=node\n")

    assert _status_against(workspace, _NODE_STATUS_BODY) == 0
    table = capsys.readouterr().out.splitlines()
    assert _status_against(workspace, _NODE_METRICS_BODY, "metrics") == 0
    metrics = capsys.readouterr().out.splitlines()

    assert table[0] == "Coordinator: uptime=27s backend=node version=0.6.0 schema=5"
    assert metrics[0] == "Coordinator metrics: backend=node version=0.6.0"


@pytest.mark.parametrize(
    "body",
    [_status_payload(), {k: v for k, v in _status_payload().items() if k != "coordinator_backend"}],
    ids=["names-its-backend", "names-no-backend"],
)
def test_status_output_against_the_python_coordinator_is_unchanged(
    body: dict, stub_coordinator, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """With the Python coordinator's pid file, which has no backend line, and
    a body that names its version in ``coordinator_version``, the table and
    the metrics line are byte for byte what they were, ``backend=python``
    included whether or not the body names its backend. Prevents reading
    Node's keys, or the backend from the pid file, changing what an operator
    of the Python coordinator sees."""
    workspace, _ = stub_coordinator
    monkeypatch.setenv("COLUMNS", "80")

    assert _status_against(workspace, body) == 0
    assert capsys.readouterr().out == _STATUS_TEXT_WITHOUT_HANDOFF
    assert _status_against(workspace, body, "metrics") == 0
    assert capsys.readouterr().out.splitlines()[0] == "Coordinator metrics: backend=python version=9.9.9"


# ----------------------------------------------------------------------
# coherence_handoff — the four handoff verbs (#185)
# ----------------------------------------------------------------------

_SESSION_VAR = "CLAUDE_CODE_SESSION_ID"

#: The verbs' exit codes, pinned by number; 3 is the status self-test's.
_EXIT_DONE, _EXIT_USAGE, _EXIT_FAILED, _EXIT_NOT_SERVED = 0, 1, 2, 4

_NOT_HELD_HINT = (
    "hint: this session holds no claim on plan.md: an earlier transfer of it "
    "may have landed, another session may have taken or changed it since this "
    "session read it, or this session may never have read it. Check the path's "
    "handoff in agent-coherence-status output first: a handoff from this "
    "session to that successor made at the version it held, live or ended, "
    "means it landed, so do not transfer again, and if it shows another "
    "session's handoff, ask before transferring; otherwise have the giver "
    "session read plan.md, then transfer it again (on a strict-mode path, when "
    "another session took or changed plan.md after this session read it, the "
    "first read is denied and grants nothing: a Claude Code session reads "
    "plan.md again with the Read tool, which grants it once the file holds the "
    "last committed bytes, and a volume calls reacquire())"
)

_VERB_RUNS = {
    "transfer": lambda argv: coherence_handoff.transfer_main(["--successor", str(uuid.uuid4()), *argv]),
    "accept": coherence_handoff.accept_main,
    "decline": coherence_handoff.decline_main,
    "withdraw": coherence_handoff.withdraw_main,
}


def _session_agent(session_id: str) -> str:
    """A session's session-level agent id, by the derivation docs/guide.md
    states -- computed here, never read back from the code under test."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"ccs-agent:claude-session-{session_id}"))


def _hook(workspace: Path, route: str, body: dict) -> dict:
    """One hook event for the session ``body`` names, sent as the hook client
    sends it: presenting the session's stored principal, which its first
    event claims and stores."""
    return post_with_stored_principal(resolve_endpoint(workspace), workspace, route, body)


def _known_successor(workspace: Path) -> str:
    """A fresh session that has made one hook event, so it has claimed a
    principal and the coordinator knows it; its session-level agent id."""
    sid = str(uuid.uuid4())
    _hook(workspace, "/hooks/pre-read", {"session_id": sid, "path": "spec.md"})
    return _session_agent(sid)


def _operator_status(workspace: Path) -> dict:
    return get(
        resolve_endpoint(workspace), "/status?detail=full",
        extra_headers={"Coherence-Local-Operator": "true"},
    )


def _handoff_on(workspace: Path, path: str) -> dict | None:
    for entry in _operator_status(workspace)["tracked_artifacts"]:
        if entry["path"] == path:
            return entry.get("handoff")
    return None


def _principal_files(workspace: Path, suffix: str = "") -> list[Path]:
    return sorted((workspace / ".coherence").glob(f"caller-principal-*{suffix}"))


def _principal_file(workspace: Path, session_id: str, suffix: str) -> Path:
    key = uuid.UUID(_session_agent(session_id)).hex
    return workspace / ".coherence" / f"caller-principal-{key}{suffix}"


class _StubCoordinator(http.server.BaseHTTPRequestHandler):
    """A coordinator of another build: answers each route (the path without
    its query) from ``answers`` -- route -> (status, body) or (status, body,
    reason phrase); a ``bytes`` body is sent as is and any other as JSON, and
    a 3xx carries a ``Location`` -- every other route 404 as a coordinator
    answers an unknown one, and records each request's path in ``seen``."""

    answers: dict[str, tuple[Any, ...]] = {}
    seen: list[str] = []

    def do_POST(self) -> None:  # noqa: N802 - stdlib name
        self.rfile.read(int(self.headers.get("Content-Length", "0")))
        self._answer()

    def do_GET(self) -> None:  # noqa: N802 - stdlib name
        self._answer()

    def _answer(self) -> None:
        self.seen.append(self.path)
        route = self.path.split("?", 1)[0]
        status, body, *reason = self.answers.get(route, (404, {"error": "unknown route"}))
        raw = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(status, *reason)
        if 300 <= status < 400:
            self.send_header("Location", "http://127.0.0.1:9/elsewhere")
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def log_message(self, *_args: Any) -> None:
        return


@pytest.fixture
def stub_coordinator(git_workspace: Path):
    """A workspace wired to a :class:`_StubCoordinator` whose pid file has no
    backend line (the Python coordinator's format); yields (workspace, port)."""
    coherence = git_workspace / ".coherence"
    coherence.mkdir(mode=0o700)
    httpd = http.server.HTTPServer(("127.0.0.1", 0), _StubCoordinator)
    threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
    port = httpd.server_address[1]
    write_coordinator_pid_file(coherence, port, pid=999)
    (coherence / "hook.secret").write_text("test-secret")
    _StubCoordinator.answers, _StubCoordinator.seen = {}, []
    try:
        yield git_workspace, port
    finally:
        httpd.shutdown()
        httpd.server_close()


def test_transfer_with_no_session_flag_acts_as_the_session_the_harness_variable_names(
    live_coordinator, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """In a hook session's shell, with no ``--session``, the
    transfer acts as the session ``CLAUDE_CODE_SESSION_ID`` names: the
    coordinator records that session as the giver, the verb prints the
    session-level id it acted as (the giver id the answer returns) and that
    the variable named the session, and the raw session id is printed
    nowhere. The status table then lists the handoff. Prevents the default
    resolving to some other identity with nothing on screen to show it."""
    workspace, _ = live_coordinator
    giver = str(uuid.uuid4())
    successor_agent = _known_successor(workspace)
    _hook(workspace, "/hooks/pre-read", {"session_id": giver, "path": "plan.md"})
    monkeypatch.setenv(_SESSION_VAR, giver)

    rc = coherence_handoff.transfer_main([
        "--root", str(workspace), "--successor", successor_agent, "plan.md",
    ])

    captured = capsys.readouterr()
    assert rc == _EXIT_DONE, captured.err
    giver_agent = _session_agent(giver)
    assert (
        f"agent-coherence-transfer: acting as session agent {giver_agent} "
        f"(session from CLAUDE_CODE_SESSION_ID)"
    ) in captured.out
    assert giver not in captured.out + captured.err
    handoff = _handoff_on(workspace, "plan.md")
    assert handoff is not None
    assert (handoff["giver"], handoff["successor"], handoff["status"]) == (
        giver_agent, successor_agent, "pending")

    # The record's age is in the operator view only.
    assert coherence_status.main(["--root", str(workspace), "--detail", "full"]) == 0
    status_out = capsys.readouterr().out
    assert f"  plan.md: {giver_agent[:8]} → {successor_agent[:8]} at version 1 (pending, " in status_out


@pytest.mark.parametrize("verb", sorted(_VERB_RUNS))
def test_a_verb_with_no_session_flag_and_no_harness_variable_is_a_usage_error_that_sends_nothing(
    verb: str, live_coordinator, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """With neither ``--session`` nor ``CLAUDE_CODE_SESSION_ID``
    the verb refuses rather than guessing: exit 1 with its usage, and nothing
    reaches the coordinator -- no claim, no verb request, no caller-principal
    file. Prevents a verb run outside a Claude Code session acting as an
    identity it made up."""
    workspace, _ = live_coordinator
    monkeypatch.delenv(_SESSION_VAR, raising=False)
    before = _operator_status(workspace)["endpoint_counters"]

    rc = _VERB_RUNS[verb](["--root", str(workspace), "plan.md"])

    captured = capsys.readouterr()
    assert rc == _EXIT_USAGE
    assert f"usage: agent-coherence-{verb}" in captured.err
    assert "--session" in captured.err and _SESSION_VAR in captured.err
    after = _operator_status(workspace)["endpoint_counters"]
    for counter in ("principal_claim_total", f"handoff_{verb}_total"):
        assert after[counter] == before[counter], counter
    assert _principal_files(workspace) == []


def test_a_malformed_command_line_exits_1_not_argparse_2(
    git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Exit 1 is usage. argparse's own exit for a bad command line is 2,
    which these verbs mean as a coordinator failure, so a transfer missing its
    successor exits 1. Prevents a script reading a typo as an unreachable
    coordinator."""
    with pytest.raises(SystemExit) as exc:
        coherence_handoff.transfer_main([
            "--root", str(git_workspace), "--session", str(uuid.uuid4()), "plan.md",
        ])
    assert exc.value.code == _EXIT_USAGE
    assert "--successor" in capsys.readouterr().err


@pytest.mark.parametrize("source", ["flag", "variable"])
@pytest.mark.parametrize("verb", sorted(_VERB_RUNS))
def test_each_verb_prints_the_session_agent_id_it_acted_as_and_where_the_session_came_from(
    verb: str, source: str, live_coordinator, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Every verb prints the session-level agent id it acted as and
    whether ``--session`` or ``CLAUDE_CODE_SESSION_ID`` named the session (the
    flag winning over the variable), and never the raw session id. Prevents a
    shell whose variable names another session acting as that session with
    nothing on screen to show it."""
    workspace, _ = live_coordinator
    acting, other = str(uuid.uuid4()), str(uuid.uuid4())
    if source == "flag":
        monkeypatch.setenv(_SESSION_VAR, other)
        argv, named_by = ["--root", str(workspace), "--session", acting, "plan.md"], "--session"
    else:
        monkeypatch.setenv(_SESSION_VAR, acting)
        argv, named_by = ["--root", str(workspace), "plan.md"], _SESSION_VAR

    _VERB_RUNS[verb](argv)

    captured = capsys.readouterr()
    assert (
        f"agent-coherence-{verb}: acting as session agent {_session_agent(acting)} "
        f"(session from {named_by})"
    ) in captured.out
    printed = captured.out + captured.err
    assert acting not in printed
    assert other not in printed and _session_agent(other) not in printed


def test_a_verb_presents_the_stored_principal_of_a_session_its_hooks_already_claimed(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """The verb presents the named session's stored caller principal, as
    that session's hook events do, and the require-class route admits it on
    the first request: no principal refusal, no claim, the stored files
    untouched. Prevents the verb sending no principal for a bound session,
    which every require-class route refuses."""
    workspace, _ = live_coordinator
    giver = str(uuid.uuid4())
    successor_agent = _known_successor(workspace)
    _hook(workspace, "/hooks/pre-read", {"session_id": giver, "path": "plan.md"})
    stored = {p.name: p.read_bytes() for p in _principal_files(workspace)}
    before = _operator_status(workspace)

    rc = coherence_handoff.transfer_main([
        "--root", str(workspace), "--session", giver, "--successor", successor_agent, "plan.md",
    ])

    assert rc == _EXIT_DONE, capsys.readouterr().err
    after = _operator_status(workspace)
    assert after["caller_principal_refused_total"] == before["caller_principal_refused_total"]
    claims = "principal_claim_total"
    assert after["endpoint_counters"][claims] == before["endpoint_counters"][claims]
    assert {p.name: p.read_bytes() for p in _principal_files(workspace)} == stored


def test_a_verb_for_a_session_with_no_principal_mints_claims_and_stores_it_as_a_first_hook_event_would(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """The fact docs/security.md states for the handoff CLI: for a named
    session with no stored principal and no binding, the verb creates the
    session's mint nonce, claims, and stores the principal -- both files
    exist afterwards, and the stored principal is the bound one -- and the
    route then answers on its own terms. Prevents the verb binding the
    session under a nonce it keeps nowhere, which would lock that session's
    own hook events out."""
    workspace, _ = live_coordinator
    session = str(uuid.uuid4())

    rc = coherence_handoff.withdraw_main(["--root", str(workspace), "--session", session, "plan.md"])

    captured = capsys.readouterr()
    assert rc == _EXIT_FAILED
    assert "(handoff_not_live)" in captured.err
    nonce_file = _principal_file(workspace, session, ".nonce")
    principal_file = _principal_file(workspace, session, ".principal")
    assert _principal_files(workspace) == [nonce_file, principal_file]
    # The session's next require-class hook event, presenting the stored
    # principal, is admitted: the binding is the one the files hold.
    answer = post(
        resolve_endpoint(workspace), "/hooks/pre-edit", {"session_id": session, "path": "plan.md"},
        extra_headers=caller_principal_headers(principal_file.read_text().strip()),
    )
    assert answer.get("ok") is True


def test_a_verb_for_a_session_bound_under_another_nonce_is_refused_and_never_re_mints(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """A session bound under ANOTHER mint nonce -- claimed first by
    a direct claim, standing in for a live volume's or MCP session's id --
    cannot be acted for. Withdrawing that session's live handoff reports the
    caller-principal refusal and exits 2, stores no principal file, presents
    the same stored nonce on a second run rather than minting a new one, and
    leaves the transfer record as it was. Prevents the CLI withdrawing a
    handoff in the name of a writer it is not, and re-minting, which would
    reopen the first-claim gate."""
    workspace, _ = live_coordinator
    endpoint = resolve_endpoint(workspace)
    volume = str(uuid.uuid4())
    claim = claim_caller_principal(endpoint, volume, secrets.token_urlsafe(32))
    assert claim.outcome == "bound"
    headers = caller_principal_headers(claim.principal)
    successor_agent = _known_successor(workspace)
    post(endpoint, "/hooks/pre-read", {"session_id": volume, "path": "plan.md"}, extra_headers=headers)
    handed = post(endpoint, "/handoff/transfer", {
        "session_id": volume, "successor": successor_agent, "grants": [{"path": "plan.md"}],
    }, extra_headers=headers)
    assert handed["ok"] is True
    record = _handoff_on(workspace, "plan.md")
    nonce_file = _principal_file(workspace, volume, ".nonce")

    nonces = []
    for _ in range(2):
        rc = coherence_handoff.withdraw_main([
            "--root", str(workspace), "--session", volume, "plan.md",
        ])
        captured = capsys.readouterr()
        assert rc == _EXIT_FAILED
        assert "(caller_principal_absent)" in captured.err
        assert "different mint nonce" in captured.err
        assert claim.principal not in captured.out + captured.err
        assert not _principal_file(workspace, volume, ".principal").exists()
        nonces.append(nonce_file.read_bytes())
    assert nonces[0] == nonces[1]
    assert _handoff_on(workspace, "plan.md") == record
    assert (record["status"], record["live"]) == ("pending", True)


def test_a_transfer_of_a_read_a_peer_made_stale_is_not_held_with_a_hint_and_a_pre_read_makes_it_transferable(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """A hook session's turn end (its session-stop) leaves it a read of its
    file (#513), and a peer's pre-edit then makes that read stale, so a
    transfer run afterwards answers not held: the verb prints the wire
    reason unchanged, adds the client-side hint (have the giver session read
    the path, then transfer) and exits 2. After the giver session's pre-read
    the same transfer goes through, giving up a SHARED claim. Prevents an
    operator meeting a bare refusal with no way forward."""
    workspace, _ = live_coordinator
    giver, peer = str(uuid.uuid4()), str(uuid.uuid4())
    successor_agent = _known_successor(workspace)
    _hook(workspace, "/hooks/pre-edit", {"session_id": giver, "path": "plan.md"})
    _hook(workspace, "/hooks/post-edit", {
        "session_id": giver, "path": "plan.md", "content_hash": "b" * 64, "success": True,
    })
    _hook(workspace, "/hooks/session-stop", {"session_id": giver})
    _hook(workspace, "/hooks/pre-edit", {"session_id": peer, "path": "plan.md"})
    _hook(workspace, "/hooks/session-stop", {"session_id": peer})
    argv = ["--root", str(workspace), "--session", giver, "--successor", successor_agent, "plan.md"]

    rc = coherence_handoff.transfer_main(argv)

    captured = capsys.readouterr()
    assert rc == _EXIT_FAILED
    assert "agent-coherence-transfer: plan.md not transferred (handoff_not_held)" in captured.err
    assert f"agent-coherence-transfer: {_NOT_HELD_HINT}" in captured.err
    assert _handoff_on(workspace, "plan.md") is None

    _hook(workspace, "/hooks/pre-read", {"session_id": giver, "path": "plan.md"})
    rc = coherence_handoff.transfer_main(argv)

    captured = capsys.readouterr()
    assert rc == _EXIT_DONE, captured.err
    assert (
        f"agent-coherence-transfer: transferred plan.md to {successor_agent} "
        f"at version 2 (gave up SHARED; status pending)"
    ) in captured.out
    handoff = _handoff_on(workspace, "plan.md")
    assert handoff is not None
    assert (handoff["hold_shape"], handoff["version_at_transfer"]) == ("SHARED", 2)


@pytest.mark.parametrize(("verb", "party", "taken", "status"), [
    ("accept", "successor", "accepted", "completed"),
    ("decline", "successor", "declined", "declined"),
    ("withdraw", "giver", "withdrew", "withdrawn"),
])
def test_a_settling_verb_that_lands_exits_0_and_says_what_it_did(
    live_coordinator, capsys: pytest.CaptureFixture[str],
    verb: str, party: str, taken: str, status: str,
) -> None:
    """Against a live coordinator, after a real transfer, accept and decline
    run as the successor and withdraw as the giver: each exits 0, prints the
    one line saying what it did with the record's new status, and the record
    reads that status. Fails if a verb reports success with another verb's
    wording (a decline that tells the model it accepted) or with a wrong
    exit code."""
    workspace, _ = live_coordinator
    giver, successor = str(uuid.uuid4()), str(uuid.uuid4())
    _hook(workspace, "/hooks/pre-read", {"session_id": successor, "path": "spec.md"})
    _hook(workspace, "/hooks/pre-read", {"session_id": giver, "path": "plan.md"})
    assert coherence_handoff.transfer_main([
        "--root", str(workspace), "--session", giver,
        "--successor", _session_agent(successor), "plan.md",
    ]) == _EXIT_DONE
    capsys.readouterr()

    acting = giver if party == "giver" else successor
    rc = _VERB_RUNS[verb](["--root", str(workspace), "--session", acting, "plan.md"])

    captured = capsys.readouterr()
    assert rc == _EXIT_DONE, captured.err
    assert (
        f"agent-coherence-{verb}: {taken} the handoff of plan.md (status {status})"
    ) in captured.out.splitlines(), captured.out
    assert _handoff_on(workspace, "plan.md")["status"] == status


def test_the_subagent_flag_transfers_a_grant_the_subagent_holds(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """A grant a subagent holds is its composite's, not the main thread's,
    and a subagent's shell names the parent session -- so without
    ``--subagent-id`` the transfer finds nothing held, and with it the
    subagent's claim is handed on, the record naming the SESSION as giver.
    Prevents a subagent's grant being out of the CLI's reach."""
    workspace, _ = live_coordinator
    giver = str(uuid.uuid4())
    successor_agent = _known_successor(workspace)
    _hook(workspace, "/hooks/pre-read", {"session_id": giver, "agent_id": "worker-1", "path": "plan.md"})
    argv = ["--root", str(workspace), "--session", giver, "--successor", successor_agent, "plan.md"]

    assert coherence_handoff.transfer_main(argv) == _EXIT_FAILED
    assert "plan.md not transferred (handoff_not_held)" in capsys.readouterr().err

    rc = coherence_handoff.transfer_main([*argv, "--subagent-id", "worker-1"])

    assert rc == _EXIT_DONE, capsys.readouterr().err
    handoff = _handoff_on(workspace, "plan.md")
    assert handoff is not None
    assert (handoff["giver"], handoff["hold_shape"]) == (_session_agent(giver), "SHARED")


@pytest.mark.parametrize("verb", sorted(_VERB_RUNS))
def test_a_verb_against_a_pid_file_naming_the_node_backend_exits_4_without_a_round_trip(
    verb: str, stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """The Node coordinator does not serve the four routes and its pid
    file says so on the backend line, so the verb exits 4 -- not on this
    backend -- before sending anything: no claim, no verb request, no
    caller-principal file. Prevents a Node workspace paying a round trip, and
    leaving principal files, for an answer the pid file already gave."""
    workspace, port = stub_coordinator
    (workspace / ".coherence" / "server.pid").write_text(f"999\n{port}\nbackend=node\n")

    rc = _VERB_RUNS[verb](["--root", str(workspace), "--session", str(uuid.uuid4()), "plan.md"])

    captured = capsys.readouterr()
    assert rc == _EXIT_NOT_SERVED
    assert "does not serve" in captured.err and "Python coordinator" in captured.err
    assert _StubCoordinator.seen == []
    assert _principal_files(workspace) == []


@pytest.mark.parametrize(("answers", "expected_rc"), [
    ({"/principal/claim": (200, {"ok": True, "principal": "P" * 43})}, _EXIT_NOT_SERVED),
    ({"/handoff/withdraw": (200, {"ok": True, "status": "withdrawn"})}, _EXIT_DONE),
], ids=["claim-served-verb-404", "claim-404-verb-served"])
def test_with_no_backend_line_not_served_is_the_verb_routes_own_404_never_the_claim_routes(
    answers: dict, expected_rc: int, stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """With no backend line in the pid file, 'not served' is decided by
    the verb route's own 404 and never by the claim route's answer: a
    coordinator that issues principals but answers the withdraw 404 exits 4,
    and one that answers the claim 404 but serves the withdraw is answered by
    the withdraw. Prevents a coordinator without the verb reading as an
    ordinary HTTP error, and a coordinator without principals reading as one
    without the verb."""
    workspace, _ = stub_coordinator
    _StubCoordinator.answers = answers

    rc = coherence_handoff.withdraw_main([
        "--root", str(workspace), "--session", str(uuid.uuid4()), "plan.md",
    ])

    assert rc == expected_rc, capsys.readouterr().err
    assert "/handoff/withdraw" in _StubCoordinator.seen


_CLAIM_SERVED = {"/principal/claim": (200, {"ok": True, "principal": "P" * 43})}


@pytest.mark.parametrize("verb", ["transfer", "accept", "decline", "withdraw"])
def test_an_unconfirmed_answer_exits_2_saying_the_outcome_is_unknown(
    verb: str, stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """A verb the coordinator's watchdog cut short may still have landed. The
    command says the outcome is unknown and where to look before acting
    again, and exits 2. Prevents an unconfirmed transfer exiting 0, which a
    script would read as done, or reading as a refusal that changed
    nothing."""
    workspace, _ = stub_coordinator
    reason = f"handoff_{verb}_unconfirmed"
    _StubCoordinator.answers = {
        **_CLAIM_SERVED,
        f"/handoff/{verb}": (200, {"ok": False, "degraded": True, "reason": reason}),
    }

    rc = _VERB_RUNS[verb](["--root", str(workspace), "--session", str(uuid.uuid4()), "plan.md"])

    err = capsys.readouterr().err
    assert rc == _EXIT_FAILED, err
    assert (
        f"agent-coherence-{verb}: the coordinator could not confirm the {verb} ({reason}); "
        "its outcome is unknown: check the path's handoff in agent-coherence-status "
        "before acting again"
    ) in err


def test_a_transfer_answer_that_omits_a_named_path_exits_2_naming_it(
    stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """A transfer answer with no grant entry for a named path reports
    nothing about that path, so the command cannot say it transferred: it
    names the path and exits 2, even when the answer says ``ok``. Prevents
    a path the answer left out reading as handed on."""
    workspace, _ = stub_coordinator
    _StubCoordinator.answers = {
        **_CLAIM_SERVED,
        "/handoff/transfer": (200, {"ok": True, "grants": []}),
    }

    rc = _VERB_RUNS["transfer"](["--root", str(workspace), "--session", str(uuid.uuid4()), "plan.md"])

    err = capsys.readouterr().err
    assert rc == _EXIT_FAILED, err
    assert "agent-coherence-transfer: plan.md: the answer reports no outcome for it" in err


def test_a_request_the_coordinator_cannot_read_exits_2_naming_what_to_check(
    live_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """An HTTP error other than the verb route's 404 exits 2. A session
    id that is not a UUID is answered 400, and the verb says what the
    coordinator could not read rather than a bare status. Prevents a
    mistyped ``--session`` reading as a coordinator fault with no lead."""
    workspace, _ = live_coordinator

    rc = coherence_handoff.withdraw_main(["--root", str(workspace), "--session", "not-a-session", "plan.md"])

    assert rc == _EXIT_FAILED
    assert (
        "agent-coherence-withdraw: HTTP 400: the coordinator could not read the request; "
        "check the session id, the subagent id and the paths"
    ) in capsys.readouterr().err


# ----------------------------------------------------------------------
# #245 -- coordinator text printed escaped, and one error path (exit 2)
# ----------------------------------------------------------------------

#: One coordinator string carrying each kind of character the commands must
#: not print raw: C0 controls (ESC opening a colour sequence, CR, LF, NUL), the
#: C1 CSI, a bidi override and a bidi isolate, a lone surrogate (a JSON string
#: can carry one) and an ideographic space.
_HOSTILE = "a\x1b[31m\r\n\x00\x9b\u202e\u2066\ud800\u3000z"
#: :data:`_HOSTILE` as the commands print it: each of those characters written
#: as ``repr`` writes it, without the quotes.
_PRINTED = r"a\x1b[31m\r\n\x00\x9b\u202e\u2066\ud800\u3000z"
_RAW_CHARACTERS = ("\x1b", "\r", "\x00", "\x9b", "\u202e", "\u2066", "\ud800", "\u3000")


def _raw_characters_in(text: str) -> list[str]:
    return [c for c in _RAW_CHARACTERS if c in text]


def _hostile_status_body() -> dict:
    """An operator-tier ``/status`` body with :data:`_HOSTILE` in every value
    the table prints, each behind a marker naming the field."""
    return {
        "coordinator_pid": f"pid{_HOSTILE}",
        "coordinator_uptime_seconds": 12.0,
        "coordinator_backend": f"backend{_HOSTILE}",
        "coordinator_version": f"version{_HOSTILE}",
        "registry_schema_version": f"schema{_HOSTILE}",
        "policy_summary": {
            "default_pattern_count": f"dflt{_HOSTILE}", "user_added_pattern_count": f"user{_HOSTILE}",
            "ignored_pattern_count": f"ign{_HOSTILE}",
            "user_added_patterns": [f"pattern{_HOSTILE}"],
        },
        "tracked_artifacts": [{
            "path": f"path{_HOSTILE}", "version": f"ver{_HOSTILE}",
            "handoff": {
                "giver": "\x1b\u202e\ud800giver-agent", "successor": "\x9b\r\nsucc-agent",
                "version_at_transfer": f"vat{_HOSTILE}", "status": f"status{_HOSTILE}", "live": True,
            },
        }],
        "sessions": [{
            "agent_id": "\x1b[31m\u202e4c9625da", "agent_name": f"name{_HOSTILE}",
            "states": {f"held{_HOSTILE}": f"state{_HOSTILE}"},
            "reclaimed": {f"lost{_HOSTILE}": {"trigger": f"trigger{_HOSTILE}", "reclaimed_at_unix_ts": f"reclaimed_at{_HOSTILE}"}},
        }],
        "endpoint_counters": {"pre_read_total": f"count{_HOSTILE}"},
        "sweep_reclaims_total": f"sweep{_HOSTILE}",
    }


def test_status_prints_every_coordinator_string_with_its_control_characters_escaped(
    stub_coordinator, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Every string the status table takes from the coordinator -- the header,
    the policy counts, a pending pattern, a path and its version, the handoff
    line, a session's id and name, a held path and its state, a reclaim's path,
    trigger and time, and a counter -- prints with ESC, CR, LF, NUL, the C1
    CSI, bidi controls, a lone surrogate and an ideographic space escaped as
    ``repr`` writes them, each on its own line, and the command exits 0.
    Prevents a coordinator answer
    driving the operator's terminal (colours, a cursor move, a reordered line)
    or crashing the print on a surrogate."""
    workspace, _ = stub_coordinator
    monkeypatch.setenv("COLUMNS", "300")
    _StubCoordinator.answers = {"/status": (200, _hostile_status_body())}

    rc = coherence_status.main(["--root", str(workspace), "--detail", "full", "--show-policy"])

    captured = capsys.readouterr()
    assert rc == 0, captured.err
    lines = captured.out.splitlines()
    assert (
        f"Coordinator: pid=pid{_PRINTED} uptime=12s backend=backend{_PRINTED} version=version{_PRINTED} "
        f"schema=schema{_PRINTED}"
    ) in lines
    assert (
        f"Policy: dflt{_PRINTED} default pattern(s), user{_PRINTED} user-added, ign{_PRINTED} ignored"
    ) in lines
    assert f"  pattern{_PRINTED}" in lines
    assert any(f"path{_PRINTED}" in ln and ln.endswith(f"ver{_PRINTED}") for ln in lines)
    assert (
        f"  path{_PRINTED}: \\x1b\\u202e\\ud800giver → \\x9b\\r\\nsucc- at version vat{_PRINTED} "
        f"(status{_PRINTED})"
    ) in lines
    assert f"  \\x1b[31m\\u202e4c  name{_PRINTED}" in lines
    assert any(f"held{_PRINTED}" in ln and ln.endswith(f"state{_PRINTED}") for ln in lines)
    assert any(
        f"lost{_PRINTED}" in ln and ln.endswith(f"reclaimed (trigger{_PRINTED} at reclaimed_at{_PRINTED})")
        for ln in lines
    )
    assert any(ln.startswith("  pre_read_total") and ln.endswith(f"count{_PRINTED}") for ln in lines)
    assert any(ln.startswith("  sweep_reclaims_total") and ln.endswith(f"sweep{_PRINTED}") for ln in lines)
    assert _raw_characters_in(captured.out + captured.err) == []


def test_status_metrics_prints_the_coordinators_backend_and_version_escaped(
    stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """``--detail metrics`` prints the coordinator's backend, version and schema
    version in its header line, and its counters, with their control
    characters escaped.
    Prevents a coordinator answer driving a scraper's terminal through the
    metrics header."""
    workspace, _ = stub_coordinator
    _StubCoordinator.answers = {"/status": (200, _hostile_status_body())}

    rc = coherence_status.main(["--root", str(workspace), "--detail", "metrics"])

    captured = capsys.readouterr()
    assert rc == 0, captured.err
    lines = captured.out.splitlines()
    assert lines[0] == (
        f"Coordinator metrics: backend=backend{_PRINTED} version=version{_PRINTED} schema=schema{_PRINTED}"
    )
    assert any(ln.startswith("  pre_read_total") and ln.endswith(f"count{_PRINTED}") for ln in lines)
    assert _raw_characters_in(captured.out + captured.err) == []


def test_status_elides_an_escaped_long_path_and_keeps_its_columns_aligned(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A long path carrying an ESC is middle-elided on its escaped text, so the
    escape's four characters count toward the column: every row of the
    artifacts table is the same width within the terminal, the version stays
    on the path's line, and the session's state column starts at one offset.
    Prevents a widened escape pushing its row past the screen edge or out of
    line with the rest."""
    monkeypatch.setenv("COLUMNS", "80")
    long_path = "docs/" + "x" * 70 + "\x1b[31m.md"
    payload = {
        "tracked_artifacts": [{"path": "plan.md", "version": 2}, {"path": long_path, "version": 13}],
        "sessions": [{
            "agent_id": _GIVER_AGENT, "agent_name": "claude-session-x",
            "states": {"plan.md": "SHARED", long_path: "EXCLUSIVE"},
        }],
        "policy_summary": {},
        "coordinator_pid": 0,
    }

    coherence_status._render_table(payload)

    out = capsys.readouterr().out
    lines = out.splitlines()
    assert _raw_characters_in(out) == []
    assert all(len(ln) <= 80 for ln in lines), [ln for ln in lines if len(ln) > 80]
    table = lines[lines.index("  path" + " " * 64 + "  version"):][:4]
    assert len({len(row) for row in table}) == 1, table
    long_row = table[3]
    assert "…" in long_row and long_row.endswith(r"x\x1b[31m.md       13")
    held = [ln for ln in lines if ln.endswith(("  SHARED", "  EXCLUSIVE"))]
    assert len(held) == 2
    assert {len(ln) - len(ln.split()[-1]) for ln in held} == {4 + 64 + 2}, held
    assert any(r"\x1b[31m.md" in ln for ln in held)


def test_track_prints_coordinator_paths_escaped_and_a_rejected_path_quoted(
    stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """A tracked path the coordinator names prints escaped on the success line
    and on the not-on-disk warning; printable text, spaces, quotes, backslashes
    and non-ASCII letters included, prints unchanged, while a no-break space and
    a zero-width joiner print escaped. A path the coordinator rejects prints in
    the quoted ``repr`` form of the command's own rejections, with its reason
    escaped. Prevents a coordinator's answer writing control characters to the
    terminal through track's output."""
    workspace, _ = stub_coordinator
    printable = "docs/a b'c\\d\"é日.md"
    _StubCoordinator.answers = {"/policy/track": (200, {
        "added": [f"docs/{_HOSTILE}.md", printable, "docs/nb\u00a0sp\u200d.md"],
        "rejected": [{"path": f"r{_HOSTILE}", "reason": f"why{_HOSTILE}"}],
    })}

    rc = coherence_track.main(["--root", str(workspace), "docs/plan.md"])

    captured = capsys.readouterr()
    assert rc == 0, captured.err
    assert captured.out.splitlines() == [
        f"agent-coherence-track: tracked docs/{_PRINTED}.md",
        f"agent-coherence-track: tracked {printable}",
        "agent-coherence-track: tracked docs/nb\\xa0sp\\u200d.md",
    ]
    assert captured.err.splitlines() == [
        f"agent-coherence-track: warning: docs/{_PRINTED}.md does not exist on disk yet",
        f"agent-coherence-track: warning: {printable} does not exist on disk yet",
        "agent-coherence-track: warning: docs/nb\\xa0sp\\u200d.md does not exist on disk yet",
        f"agent-coherence-track: rejected 'r{_PRINTED}': why{_PRINTED}",
    ]


def test_untrack_prints_coordinator_paths_escaped(
    stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """An untracked path the coordinator names prints escaped on the success
    line. Prevents a coordinator's answer writing control characters to the
    terminal through untrack's output."""
    workspace, _ = stub_coordinator
    _StubCoordinator.answers = {"/policy/untrack": (200, {"removed": [f"docs/{_HOSTILE}.md"]})}

    rc = coherence_untrack.main(["--root", str(workspace), "docs/plan.md"])

    captured = capsys.readouterr()
    assert rc == 0, captured.err
    assert captured.out == f"agent-coherence-untrack: untracked docs/{_PRINTED}.md\n"
    assert captured.err == ""


def test_untrack_prints_a_strict_refusal_quoted_with_its_patterns_escaped(
    stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """A strict refusal's path prints in the quoted ``repr`` form and its strict
    patterns escaped, with the strict exit code. Prevents the refusal writing
    control characters to the terminal."""
    workspace, _ = stub_coordinator
    _StubCoordinator.answers = {"/policy/untrack": (409, {
        "reason": "untrack_strict_path",
        "refused": [{"path": f"p{_HOSTILE}", "strict_patterns": [f"g{_HOSTILE}", "data/**"]}],
    })}

    rc = coherence_untrack.main(["--root", str(workspace), "data/a.txt"])

    captured = capsys.readouterr()
    assert rc == 3, captured.err
    assert captured.err.splitlines()[0] == (
        f"agent-coherence-untrack: refused 'p{_PRINTED}': enforced in strict mode by g{_PRINTED}, data/**"
    )
    assert _raw_characters_in(captured.err) == []


#: Strict refusals whose ``refused`` entries do not each name a path and its
#: strict patterns as strings.
_UNREADABLE_STRICT_REFUSALS: dict[str, dict[str, Any]] = {
    "refused-absent": {},
    "refused-a-string": {"refused": "data/a.txt"},
    "refused-empty": {"refused": []},
    "entry-a-string": {"refused": ["data/a.txt"]},
    "bare-string-beside-a-good-entry": {
        "refused": ["data/a.txt", {"path": "data/b.txt", "strict_patterns": ["data/**"]}],
    },
    "path-a-number": {"refused": [{"path": 5, "strict_patterns": ["data/**"]}]},
    "path-absent": {"refused": [{"strict_patterns": ["data/**"]}]},
    "patterns-a-number": {"refused": [{"path": "data/b.txt", "strict_patterns": 5}]},
    "patterns-a-string": {"refused": [{"path": "data/b.txt", "strict_patterns": "data/**"}]},
    "patterns-empty": {"refused": [{"path": "data/b.txt", "strict_patterns": []}]},
    "patterns-absent": {"refused": [{"path": "data/b.txt"}]},
    "pattern-an-object": {"refused": [{"path": "data/b.txt", "strict_patterns": [{"p": "data/**"}]}]},
}


@pytest.mark.parametrize("refusal", sorted(_UNREADABLE_STRICT_REFUSALS))
def test_untrack_reads_a_strict_refusal_of_the_wrong_shape_as_an_http_error(
    refusal: str, stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """A refusal carrying the strict-mode reason whose ``refused`` entries do
    not each name a path and its strict patterns as strings exits 2 with the
    one HTTP error line, the coordinator's error text escaped, as every answer
    of the wrong shape does. Prevents such a refusal reaching exit 1 with a
    traceback, or exit 3 with advice that names no path while the
    coordinator's own explanation is dropped."""
    workspace, _ = stub_coordinator
    _StubCoordinator.answers = {"/policy/untrack": (409, {
        "reason": "untrack_strict_path", "error": f"refusing{_HOSTILE}",
        **_UNREADABLE_STRICT_REFUSALS[refusal],
    })}

    rc = coherence_untrack.main(["--root", str(workspace), "data/a.txt"])

    captured = capsys.readouterr()
    assert rc == 2, captured.err
    assert captured.err == f"agent-coherence-untrack: HTTP 409: refusing{_PRINTED}\n"
    assert captured.out == ""


#: The commands the error path covers: each one's route, module and how it is
#: run against a workspace (a valid path, and a session for the handoff verb).
_ERROR_PATH_COMMANDS: dict[str, tuple[str, Any, Any]] = {
    "status": ("/status", coherence_status, lambda ws: coherence_status.main(["--root", str(ws)])),
    "track": ("/policy/track", coherence_track,
              lambda ws: coherence_track.main(["--root", str(ws), "docs/plan.md"])),
    "untrack": ("/policy/untrack", coherence_untrack,
                lambda ws: coherence_untrack.main(["--root", str(ws), "docs/plan.md"])),
    "withdraw": ("/handoff/withdraw", coherence_handoff, lambda ws: coherence_handoff.withdraw_main(
        ["--root", str(ws), "--session", str(uuid.uuid4()), "plan.md"])),
}


@pytest.mark.parametrize(("command", "answer"), [
    ("track", {"added": 5}),
    ("track", {"added": "abc"}),
    ("track", {"added": {"a.md": 1}}),
    ("track", {"rejected": ["docs/plan.md"]}),
    ("track", {"added": ["a.md"], "rejected": ["x"]}),
    ("untrack", {"removed": 5}),
    ("untrack", {"removed": "a.md"}),
], ids=[
    "track-added-not-a-list", "track-added-a-string", "track-added-an-object",
    "track-rejected-entry-not-an-object", "track-good-added-beside-a-bad-rejected",
    "untrack-removed-not-a-list", "untrack-removed-a-string",
])
def test_a_policy_answer_with_fields_of_the_wrong_type_exits_2_with_one_line(
    command: str, answer: dict, stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """A track or untrack answer whose lists are not lists of the expected
    entries -- a number, a string or an object where a list belongs, or a
    rejected entry that is not an object -- exits 2 with one line naming the
    answer's shape and prints nothing on stdout, not even a path read before
    the bad field. Prevents a coordinator answer reaching exit 1 with a
    traceback, or a string printing one "tracked" line per character and
    exiting 0."""
    workspace, _ = stub_coordinator
    _StubCoordinator.answers = {f"/policy/{command}": (200, answer)}

    rc = _ERROR_PATH_COMMANDS[command][2](workspace)

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.err == f"agent-coherence-{command}: unexpected /policy/{command} answer shape\n"
    assert captured.out == ""


def test_track_reports_a_path_too_long_to_stat_as_not_on_disk(
    stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """A tracked path the coordinator names that is too long for the
    filesystem to look up prints as tracked with the not-on-disk warning, and
    the command exits 0: the lookup only picks the warning. Prevents an
    over-long path in the answer reaching exit 1 with a traceback."""
    workspace, _ = stub_coordinator
    long_path = "a" * 5000
    _StubCoordinator.answers = {"/policy/track": (200, {"added": [long_path]})}

    rc = coherence_track.main(["--root", str(workspace), "docs/plan.md"])

    captured = capsys.readouterr()
    assert rc == 0, captured.err
    assert captured.out == f"agent-coherence-track: tracked {long_path}\n"
    assert captured.err == f"agent-coherence-track: warning: {long_path} does not exist on disk yet\n"


@pytest.mark.parametrize(("verb", "answer", "expected_rc", "expected_line"), [
    ("transfer", {"ok": True, "grants": [{
        "path": "plan.md", "transferred": True, "successor": f"s{_HOSTILE}",
        "version_at_transfer": f"v{_HOSTILE}", "hold_shape": f"h{_HOSTILE}", "status": f"st{_HOSTILE}",
    }]}, 0, (
        f"agent-coherence-transfer: transferred plan.md to s{_PRINTED} at version v{_PRINTED} "
        f"(gave up h{_PRINTED}; status st{_PRINTED})"
    )),
    ("transfer", {"ok": False, "grants": [{
        "path": "plan.md", "transferred": False, "reason": f"r{_HOSTILE}", "status": f"st{_HOSTILE}",
    }]}, 2, f"agent-coherence-transfer: plan.md not transferred (r{_PRINTED}, status st{_PRINTED})"),
    ("accept", {"ok": True, "status": f"st{_HOSTILE}", "counterparty": f"c{_HOSTILE}"}, 0, (
        f"agent-coherence-accept: accepted the handoff of plan.md "
        f"(status st{_PRINTED}, counterparty c{_PRINTED})"
    )),
    ("decline", {"ok": False, "reason": f"r{_HOSTILE}", "status": f"st{_HOSTILE}"}, 2, (
        f"agent-coherence-decline: plan.md: refused (r{_PRINTED}, status st{_PRINTED})"
    )),
    ("withdraw", {"ok": False, "degraded": True, "reason": f"r{_HOSTILE}"}, 2, (
        f"agent-coherence-withdraw: the coordinator could not confirm the withdraw (r{_PRINTED}); "
        "its outcome is unknown: check the path's handoff in agent-coherence-status before acting again"
    )),
], ids=["transferred", "not-transferred", "accepted", "declined-refused", "withdraw-unconfirmed"])
def test_a_handoff_verb_prints_the_answers_fields_escaped(
    verb: str, answer: dict, expected_rc: int, expected_line: str,
    stub_coordinator, capsys: pytest.CaptureFixture[str],
) -> None:
    """Each field a handoff verb prints from the coordinator's answer -- the
    successor, version, hold shape, status, counterparty and reason -- prints
    escaped, on stdout for a verb taken and stderr for one refused or
    unconfirmed. Prevents a coordinator answer writing control characters to
    the terminal through a handoff verb."""
    workspace, _ = stub_coordinator
    _StubCoordinator.answers = {f"/handoff/{verb}": (200, answer)}

    rc = _VERB_RUNS[verb](["--root", str(workspace), "--session", str(uuid.uuid4()), "plan.md"])

    captured = capsys.readouterr()
    assert rc == expected_rc, captured.err
    assert expected_line in (captured.out + captured.err).splitlines()
    assert _raw_characters_in(captured.out + captured.err) == []


#: Answers every command meets with exit 2 and one line: (status, body[,
#: reason phrase]) and the line after the command's name.
_ONE_LINE_FAILURES = {
    "error-body-a-list": ((500, ["x"]), "HTTP 500"),
    "error-body-a-string": ((500, "x"), "HTTP 500"),
    "error-body-a-number": ((500, 7), "HTTP 500"),
    "error-body-null": ((500, None), "HTTP 500"),
    "error-body-not-json-hostile-reason-phrase": ((500, b"<html>oops</html>", "Bad\x1b[31m"), "HTTP 500"),
    "error-string-with-esc-and-lf": ((500, {"error": "boom\x1b[31m\nsecond"}), r"HTTP 500: boom\x1b[31m\nsecond"),
    "error-a-number": ((500, {"error": 5}), "HTTP 500"),
    "error-a-list": ((500, {"error": ["boom"]}), "HTTP 500"),
    "redirect": ((302, {}), "the coordinator redirected the request (HTTP 302); not followed"),
    "ok-body-a-list": ((200, ["x"]), "the coordinator's answer is not a JSON object"),
    "strict-reason-naming-no-path": (
        (409, {"reason": "untrack_strict_path", "refused": ["data/a.txt"], "error": "e"}), "HTTP 409: e"
    ),
}


def _assert_one_failure_line(command: str, captured: Any) -> None:
    """Exactly one stderr line from the command; on stdout nothing, or for the
    handoff verb only the line naming the session it acted as."""
    assert captured.err.count("\n") == 1, captured.err
    assert "Traceback" not in captured.err
    if command == "withdraw":
        assert captured.out.startswith("agent-coherence-withdraw: acting as session agent ")
        assert captured.out.count("\n") == 1
    else:
        assert captured.out == ""


@pytest.mark.parametrize("failure", sorted(_ONE_LINE_FAILURES))
@pytest.mark.parametrize("command", sorted(_ERROR_PATH_COMMANDS))
def test_a_coordinator_failure_exits_2_with_one_line(
    command: str, failure: str, stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """An error body that is not a JSON object (a list, string, number, null
    or not JSON at all) or whose ``error`` is not a string (a number, a list),
    an error string carrying ESC and LF, a redirect and a
    200 body that is not an object each make every command exit 2 with one
    line: ``HTTP {code}``, plus the escaped ``error`` only when it is a string
    -- never the status line's reason phrase, which is the server's text too.
    Prevents a coordinator answer reaching exit 1 with a traceback, or a
    terminal escape reaching the screen through an error line."""
    workspace, _ = stub_coordinator
    route, _module, run = _ERROR_PATH_COMMANDS[command]
    answer, expected = _ONE_LINE_FAILURES[failure]
    _StubCoordinator.answers = {route: answer}

    rc = run(workspace)

    captured = capsys.readouterr()
    assert rc == 2, captured.err
    assert captured.err == f"agent-coherence-{command}: {expected}\n"
    _assert_one_failure_line(command, captured)


#: 200 bodies the client cannot decode: no body at all, not JSON at all, an
#: integer past the interpreter's 4300-digit conversion limit, and arrays
#: nested past the recursion limit.
_UNDECODABLE_BODIES = {
    "empty": b"",
    "not-json": b"<html>not json</html>",
    "integer-of-5000-digits": b'{"n": ' + b"1" * 5000 + b"}",
    "nested-past-the-recursion-limit": b"[" * 100_000,
}


@pytest.mark.parametrize("body", sorted(_UNDECODABLE_BODIES))
@pytest.mark.parametrize("command", sorted(_ERROR_PATH_COMMANDS))
def test_a_200_answer_that_does_not_decode_exits_2_with_one_line(
    command: str, body: str, stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """A 200 answer whose body does not decode as JSON makes every command
    exit 2 with one line; status's line says the answer is not a JSON object.
    Prevents a running coordinator's broken answer reading as no coordinator
    at all (status's exit 0), or the decode failure reaching exit 1 with a
    traceback."""
    workspace, _ = stub_coordinator
    route, _module, run = _ERROR_PATH_COMMANDS[command]
    _StubCoordinator.answers = {route: (200, _UNDECODABLE_BODIES[body])}

    rc = run(workspace)

    captured = capsys.readouterr()
    assert rc == 2, captured.err
    _assert_one_failure_line(command, captured)
    if command == "status":
        assert captured.err == "agent-coherence-status: the coordinator's answer is not a JSON object\n"


@pytest.mark.parametrize("command", sorted(set(_ERROR_PATH_COMMANDS) - {"status"}))
def test_an_empty_200_answer_exits_2_saying_the_answer_was_empty(
    command: str, stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """A 200 answer with no body makes track, untrack and the handoff verb
    exit 2 with one line saying the answer was empty. Prevents an empty
    answer reading as an empty object: track and untrack printing nothing and
    exiting 0 as though the request had been carried out, or a handoff verb
    reporting a refusal the coordinator never sent."""
    workspace, _ = stub_coordinator
    route, _module, run = _ERROR_PATH_COMMANDS[command]
    _StubCoordinator.answers = {route: (200, b"")}

    rc = run(workspace)

    captured = capsys.readouterr()
    assert rc == 2, captured.err
    assert captured.err == f"agent-coherence-{command}: coordinator returned an empty response\n"
    _assert_one_failure_line(command, captured)


@pytest.mark.parametrize("command", sorted(_ERROR_PATH_COMMANDS))
def test_a_tls_failure_exits_2_with_one_line(
    command: str, stub_coordinator, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A TLS failure exits 2 with one line. The commands resolve a loopback
    http endpoint today, so each is handed an https one whose CA bundle does
    not exist, and the client's own TLS factory refuses it before any byte is
    sent. Prevents a TLS refusal reaching exit 1 with a traceback."""
    workspace, port = stub_coordinator
    _route, module, run = _ERROR_PATH_COMMANDS[command]
    https = CoordinatorEndpoint(
        port=port, bearer="test-secret", scheme="https", ca_file=str(tmp_path / "missing-ca.pem"),
    )
    monkeypatch.setattr(module, "resolve_endpoint", lambda _root: https)

    rc = run(workspace)

    captured = capsys.readouterr()
    assert rc == 2, captured.err
    assert captured.err.startswith(f"agent-coherence-{command}: CCS_REMOTE_CA_FILE ")
    _assert_one_failure_line(command, captured)
    assert _StubCoordinator.seen == []


#: TLS failures whose text carries :data:`_HOSTILE`: a certificate that did not
#: verify (its detail is the TLS library's text) and an unusable TLS setup.
_HOSTILE_TLS_FAILURES = {
    "verification": lambda: TlsVerificationFailed("127.0.0.1", f"certificate verify failed: {_HOSTILE}"),
    "config": lambda: TlsConfigError(f"the CA bundle is not usable: {_HOSTILE}"),
}


@pytest.mark.parametrize("failure", sorted(_HOSTILE_TLS_FAILURES))
@pytest.mark.parametrize("command", sorted(_ERROR_PATH_COMMANDS))
def test_a_tls_failure_prints_its_text_escaped_on_one_line(
    command: str, failure: str, stub_coordinator, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A TLS failure whose text carries ESC, CR and LF, a bidi override and a
    lone surrogate exits 2 with that text escaped on one stderr line. Prevents
    the failure's text driving or reordering the terminal, splitting the line,
    or crashing the print."""
    workspace, _ = stub_coordinator
    _route, module, run = _ERROR_PATH_COMMANDS[command]
    exc = _HOSTILE_TLS_FAILURES[failure]()

    def refuse(_root: Path) -> CoordinatorEndpoint:
        raise exc

    monkeypatch.setattr(module, "resolve_endpoint", refuse)

    rc = run(workspace)

    captured = capsys.readouterr()
    assert rc == 2, captured.err
    assert captured.err == f"agent-coherence-{command}: {str(exc).replace(_HOSTILE, _PRINTED)}\n"
    _assert_one_failure_line(command, captured)
    assert _raw_characters_in(captured.out + captured.err) == []


@pytest.mark.parametrize("command", sorted(_ERROR_PATH_COMMANDS))
def test_no_coordinator_in_a_workspace_whose_path_has_control_characters_prints_it_escaped(
    command: str, tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    """With no coordinator running, the line naming the workspace's pid file
    prints the path's ESC and bidi override escaped, on one stderr line: exit 0
    for status (no coordinator is a normal state), 2 for the others. Prevents a
    directory name driving or reordering the terminal through that line."""
    workspace = tmp_path / "ws\x1b[31m\N{RIGHT-TO-LEFT OVERRIDE}"
    (workspace / ".git").mkdir(parents=True)
    _route, _module, run = _ERROR_PATH_COMMANDS[command]

    rc = run(workspace)

    captured = capsys.readouterr()
    assert rc == (0 if command == "status" else 2), captured.err
    assert "ws\\x1b[31m\\u202e" in captured.err
    _assert_one_failure_line(command, captured)
    assert _raw_characters_in(captured.out + captured.err) == []


def test_a_self_test_claim_that_did_not_bind_prints_its_detail_escaped(
    stub_coordinator, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """``--self-test`` stops at a caller-principal claim that did not bind and
    prints the claim's detail escaped on one line. The detail can carry this
    client's own transport message, which names the workspace, so a control
    character there must not drive or reorder the terminal."""
    workspace, _ = stub_coordinator
    monkeypatch.setattr(coherence_status, "coordinator_backend", lambda _root: "python")
    monkeypatch.setattr(
        coherence_status,
        "claim_caller_principal",
        lambda *_args: PrincipalClaim("unconfirmed", detail=f"transport failed {_HOSTILE}"),
    )

    rc = coherence_status.main(["--root", str(workspace), "--self-test"])

    captured = capsys.readouterr()
    assert rc == 3, captured.err
    assert f"(unconfirmed: transport failed {_PRINTED})" in captured.err
    assert captured.err.count("\n") == 1, captured.err
    assert _raw_characters_in(captured.out + captured.err) == []


@pytest.mark.parametrize("step", ["resolve", "hook", "status"])
def test_a_self_test_coordinator_failure_prints_its_text_escaped(
    step: str, stub_coordinator, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """``--self-test`` exits 3 printing a coordinator failure's text escaped,
    whether finding the coordinator, a hook step or the closing ``/status``
    read fails. Prevents that text -- a workspace path or the operating
    system's error -- driving or reordering the terminal, or crashing the
    print."""
    workspace, _ = stub_coordinator
    failure = CoordinatorUnavailable(f"unreachable {_HOSTILE}")

    def fail(*_args: Any, **_kwargs: Any) -> Any:
        raise failure

    # What a working coordinator answers each hook step: a fresh first read,
    # an admitted edit and commit, then a stale re-read naming the path.
    reads = iter([
        {"status": "fresh"},
        {"status": "stale", "hookSpecificOutput": {"additionalContext": "plan.md changed"}},
    ])

    def answer(_endpoint: Any, name: str, _body: Any, **_kwargs: Any) -> dict[str, Any]:
        return next(reads) if name == "/hooks/pre-read" else {"ok": True}

    if step == "resolve":
        monkeypatch.setattr(coherence_status, "resolve_endpoint", fail)
    elif step == "hook":
        monkeypatch.setattr(coherence_status, "post", fail)
    else:
        monkeypatch.setattr(coherence_status, "post", answer)
        monkeypatch.setattr(coherence_status, "get", fail)

    rc = coherence_status.main(["--root", str(workspace), "--self-test"])

    captured = capsys.readouterr()
    assert rc == 3, captured.err
    assert f"unreachable {_PRINTED}" in captured.err
    assert captured.err.count("\n") == 1, captured.err
    assert _raw_characters_in(captured.out + captured.err) == []


@pytest.mark.parametrize("change", [
    {"coordinator_uptime_seconds": "12"},
    {"sessions": [{
        "agent_id": _GIVER_AGENT, "agent_name": "claude-session-x", "states": {"spec.md": "SHARED"},
        "reclaimed": {"plan.md": "reclaim_heartbeat"},
    }]},
    {"coordinator_uptime_seconds": 10**400},
    {"tracked_artifacts": _status_payload(handoff=_handoff_key(created_at_unix_ts=float("-inf")))[
        "tracked_artifacts"]},
    {"tracked_artifacts": _status_payload(handoff=_handoff_key(created_at_unix_ts=10**400))[
        "tracked_artifacts"]},
], ids=[
    "uptime-not-a-number", "reclaim-cause-not-an-object", "uptime-out-of-float-range",
    "handoff-created-at-minus-infinity", "handoff-created-at-out-of-float-range",
])
def test_a_status_body_with_fields_of_the_wrong_type_exits_2_with_one_line(
    change: dict, stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """A ``/status`` body whose fields have the wrong types, or numbers out of
    the range the table can print (-Infinity, a 401-digit integer), exits 2
    with "unexpected /status shape" and prints none of the table -- not the
    half rendered before the bad field. Prevents a malformed answer reaching
    exit 1 with a traceback, or a partial table reading as the workspace's
    state."""
    workspace, _ = stub_coordinator
    _StubCoordinator.answers = {"/status": (200, {**_status_payload(), **change})}

    rc = coherence_status.main(["--root", str(workspace)])

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.err == "agent-coherence-status: unexpected /status shape\n"
    assert captured.out == ""


def test_detail_help_says_the_minimal_tier_redacts_absolute_paths() -> None:
    """Below the operator tier the coordinator reports the workspace root as
    ``.`` both at the top level and in ``policy_summary``, so the ``--detail``
    help says the minimal tier redacts absolute paths and no longer warns
    that the nested root is absolute. Prevents the help contradicting what
    the default view now sends."""
    action = next(a for a in coherence_status.build_parser()._actions if "--detail" in a.option_strings)

    assert "redacts absolute paths" in action.help
    assert "still an absolute path" not in action.help


# ----------------------------------------------------------------------
# #238 -- a degraded /status answer is "cannot tell" (exit 2)
# ----------------------------------------------------------------------

#: FROZEN duplicate of the line the status table prints on a degraded answer.
_DEGRADED_STATUS_LINE = (
    "agent-coherence-status: the coordinator's registry is busy (lock contention), "
    "so tracked artifacts and sessions are unavailable; try again shortly\n"
)


def _degraded_status_body() -> dict:
    """An operator-tier ``/status`` answer whose registry read timed out: the
    normal key set, with ``policy_summary`` (counts and a user-added pattern)
    and the counters, both lists null, and ``degraded: true``."""
    return {
        **_status_payload(),
        "policy_summary": {
            "default_pattern_count": 3, "user_added_pattern_count": 1, "ignored_pattern_count": 0,
            "user_added_patterns": ["notes/**"],
        },
        "tracked_artifacts": None,
        "sessions": None,
        "endpoint_counters": {"pre_read_total": 4, "status_total": 2},
        "watchdog_timeouts_total": 1,
        "degraded": True,
    }


@pytest.mark.parametrize("flags", [[], ["--detail", "full", "--show-policy"], ["--detail", "minimal"]],
                         ids=["table", "show-policy", "minimal"])
def test_status_table_on_a_degraded_answer_exits_2_with_one_line_naming_registry_contention(
    flags: list[str], stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """A degraded ``/status`` -- the coordinator could not read its registry in
    time, so both lists are null -- prints nothing on stdout and one stderr
    line naming registry contention, and exits 2, with or without
    ``--show-policy``. Prevents a busy registry reading as an empty workspace
    ("No artifacts observed yet", "No active sessions.") or as a malformed
    answer."""
    workspace, _ = stub_coordinator
    _StubCoordinator.answers = {"/status": (200, _degraded_status_body())}

    rc = coherence_status.main(["--root", str(workspace), *flags])

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.err == _DEGRADED_STATUS_LINE
    assert captured.out == ""
    assert "No active sessions." not in captured.out
    assert "No artifacts observed yet" not in captured.out


@pytest.mark.parametrize(
    "flags", [["--json"], ["--json", "--detail", "full", "--show-policy"]], ids=["json", "json-show-policy"]
)
def test_status_json_on_a_degraded_answer_prints_the_body_unchanged_and_exits_2(
    flags: list[str], stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """``--json`` prints a degraded body as the coordinator sent it and exits 2;
    with ``--show-policy`` it adds no ``policy_pending_first_read``, which
    cannot be computed without the artifact list. Prevents a script reading a
    degraded answer as a successful one, or a pending list computed against
    no observed paths."""
    workspace, _ = stub_coordinator
    body = _degraded_status_body()
    _StubCoordinator.answers = {"/status": (200, body)}

    rc = coherence_status.main(["--root", str(workspace), *flags])

    captured = capsys.readouterr()
    assert rc == 2
    assert json.loads(captured.out) == body
    assert "policy_pending_first_read" not in captured.out
    assert captured.err == ""


def test_status_table_on_an_answer_without_its_lists_and_no_marker_exits_2_as_a_bad_shape(
    stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """The lists not being lists is what makes an answer "cannot tell"; the
    ``degraded`` marker only picks the message. An answer that omits both
    lists without the marker exits 2 with the shape line and prints no table.
    Prevents an answer with no lists rendering as an empty workspace."""
    workspace, _ = stub_coordinator
    body = {k: v for k, v in _degraded_status_body().items()
            if k not in ("tracked_artifacts", "sessions", "degraded")}
    _StubCoordinator.answers = {"/status": (200, body)}

    rc = coherence_status.main(["--root", str(workspace)])

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.err == "agent-coherence-status: unexpected /status shape\n"
    assert captured.out == ""


@pytest.mark.parametrize("degraded", [True, False], ids=["marked-degraded", "unmarked"])
@pytest.mark.parametrize("lists", [
    {"tracked_artifacts": None, "sessions": []},
    {"tracked_artifacts": [], "sessions": None},
], ids=["artifacts-null", "sessions-null"])
def test_status_table_on_an_answer_with_one_list_null_exits_2(
    lists: dict, degraded: bool, stub_coordinator, capsys: pytest.CaptureFixture[str]
) -> None:
    """Either list not being a list makes an answer "cannot tell", not only
    both: with the other list empty, the table prints nothing on stdout and
    exits 2 with one line -- registry contention when the answer is marked
    ``degraded``, else the shape line. Prevents one null list rendering as an
    empty workspace ("No artifacts observed yet", "No active sessions.")."""
    workspace, _ = stub_coordinator
    body = {**_status_payload(), **lists, **({"degraded": True} if degraded else {})}
    _StubCoordinator.answers = {"/status": (200, body)}

    rc = coherence_status.main(["--root", str(workspace)])

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.err == (
        _DEGRADED_STATUS_LINE if degraded else "agent-coherence-status: unexpected /status shape\n"
    )
    assert captured.out == ""


# ----------------------------------------------------------------------
# #345 -- agent-coherence-coordinator --check-store
# ----------------------------------------------------------------------

#: FROZEN duplicate of the --check-store exit-code contract a host hard-codes:
#: 0 for a store a start opens unchanged, 10-17 for the rest, clear of 1 (not
#: a git repo) and 2 (usage) and of 3-9, which spawn mode may still claim.
_CHECK_STORE_EXIT_CODES = {
    "current": 0,
    "fresh": 10,
    "will_migrate": 11,
    "newer": 12,
    "foreign": 13,
    "unusable": 14,
    "live": 15,
    "cannot_tell": 16,
    "coherence_dir_refused": 17,
}

#: FROZEN duplicate of the --check-store --json object's key set. No bare
#: ``schema_version``: the store's and this build's registry schema versions
#: are named apart, so neither can be read as the other.
_CHECK_STORE_JSON_KEYS = {
    "kind", "outcome", "exit_code", "db_path", "coordinator_backend",
    "registry_schema_version", "store_registry_schema_version", "reason", "message",
}


def _lay_store(shape: str, workspace: Path) -> None:
    """One store shape under ``workspace`` (the store-check test's builders,
    plus an orphan WAL with no store beside it and a ``state.db`` linked to a
    v7 store outside ``.coherence``)."""
    from tests.test_claude_code_store_check import _build

    if shape == "orphan_wal":
        coherence_dir = workspace / ".coherence"
        coherence_dir.mkdir(mode=0o700)
        (coherence_dir / "state.db-wal").write_bytes(b"\x00" * 4096)
        return
    if shape == "linked_store":
        elsewhere = workspace / "elsewhere"
        _build("v7", elsewhere)
        coherence_dir = workspace / ".coherence"
        coherence_dir.mkdir(mode=0o700)
        (coherence_dir / "state.db").symlink_to(elsewhere / ".coherence" / "state.db")
        return
    _build(shape, workspace)


@pytest.mark.parametrize(
    ("shape", "outcome", "found"),
    [
        ("v10", "current", 11),
        ("absent", "fresh", None),
        ("v7", "will_migrate", 7),
        ("v12", "newer", 12),
        ("node_stamp", "foreign", None),
        ("text", "unusable", None),
        ("orphan_wal", "cannot_tell", None),
        ("linked_store", "coherence_dir_refused", None),
    ],
)
def test_check_store_json_prints_one_object_and_exits_with_the_outcomes_code(
    shape: str, outcome: str, found: int | None,
    git_workspace: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    """``--check-store --json`` prints exactly one JSON object — the outcome,
    its exit code, the store path, the backend it speaks for, this build's
    and the store's registry schema versions under distinct keys, the reason
    and a message — and exits with that outcome's code. Prevents a host that
    pins the binary (or a TS host that can only run it) parsing prose, or
    reading the store's schema version as the build's."""
    _lay_store(shape, git_workspace)

    rc = coherence_coordinator.main(["--root", str(git_workspace), "--check-store", "--json"])

    captured = capsys.readouterr()
    assert captured.err == ""
    [line] = captured.out.splitlines()
    body = json.loads(line)
    assert set(body) == _CHECK_STORE_JSON_KEYS
    assert "schema_version" not in body
    assert (body["kind"], body["outcome"], body["coordinator_backend"]) == (
        "store_check", outcome, "python",
    )
    assert rc == body["exit_code"] == _CHECK_STORE_EXIT_CODES[outcome]
    assert body["registry_schema_version"] == 11
    assert body["store_registry_schema_version"] == found
    assert body["db_path"] == str(git_workspace.resolve() / ".coherence" / "state.db")
    assert body["message"]


def test_check_store_against_a_running_coordinator_exits_live(
    git_workspace: Path, fast_cfg: LifecycleConfig, capsys: pytest.CaptureFixture[str]
) -> None:
    """With a coordinator running for the workspace, the check exits with the
    ``live`` code and names the running coordinator as the reason. Prevents a
    host asking consent for a migration a start would never run (it joins
    the running coordinator)."""
    assert ensure_coordinator(git_workspace, config=fast_cfg) > 0
    try:
        rc = coherence_coordinator.main(
            ["--root", str(git_workspace), "--check-store", "--json"]
        )
    finally:
        stop_coordinator(git_workspace)

    body = json.loads(capsys.readouterr().out)
    assert rc == body["exit_code"] == _CHECK_STORE_EXIT_CODES["live"]
    assert (body["outcome"], body["reason"]) == ("live", "coordinator_running")


@pytest.mark.parametrize(
    ("shape", "outcome"), [("v10", "current"), ("v7", "will_migrate"), ("text", "unusable")]
)
def test_check_store_without_json_prints_one_line_that_quiet_suppresses(
    shape: str, outcome: str, git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Without ``--json`` the check prints one plain line naming the outcome;
    ``--quiet`` prints nothing and keeps the exit code. Prevents a shell
    script needing the JSON to read the answer, or ``--quiet`` changing it."""
    _lay_store(shape, git_workspace)

    rc = coherence_coordinator.main(["--root", str(git_workspace), "--check-store"])
    loud = capsys.readouterr()
    quiet_rc = coherence_coordinator.main(
        ["--root", str(git_workspace), "--check-store", "--quiet"]
    )
    quiet = capsys.readouterr()

    assert rc == quiet_rc == _CHECK_STORE_EXIT_CODES[outcome]
    [line] = loud.out.splitlines()
    assert outcome in line
    assert (quiet.out, quiet.err) == ("", "")


def test_check_store_json_still_prints_under_quiet(
    git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """``--quiet`` silences only the plain line; ``--json`` still prints its
    one object and keeps the exit code. Prevents a host that adds ``--quiet``
    getting an empty stdout (a JSON parse failure) and losing the store's
    schema version and the reason."""
    _lay_store("v7", git_workspace)
    args = ["--root", str(git_workspace), "--check-store", "--json"]

    rc = coherence_coordinator.main(args)
    loud = capsys.readouterr()
    quiet_rc = coherence_coordinator.main([*args, "--quiet"])
    quiet = capsys.readouterr()

    assert rc == quiet_rc == _CHECK_STORE_EXIT_CODES["will_migrate"]
    assert (quiet.out, quiet.err) == (loud.out, "")
    assert json.loads(quiet.out)["store_registry_schema_version"] == 7


#: An object name that sets the terminal title, then turns the text red.
_TERMINAL_CONTROL_NAME = "\x1b]0;title\x07\x1b[31mred"


def _lay_store_naming_an_object(workspace: Path, name: str) -> None:
    """A store whose schema holds a malformed table named ``name``, so a
    writer open fails with SQLite's ``malformed database schema (<name>)``."""
    import sqlite3

    coherence_dir = workspace / ".coherence"
    coherence_dir.mkdir(mode=0o700)
    conn = sqlite3.connect(str(coherence_dir / "state.db"))
    try:
        conn.execute("CREATE TABLE t (x)")
        conn.execute("PRAGMA writable_schema = ON")
        conn.execute(
            "INSERT INTO sqlite_master (type, name, tbl_name, rootpage, sql) "
            "VALUES ('table', ?, ?, 0, 'not sql')",
            (name, name),
        )
        conn.commit()
    finally:
        conn.close()


def test_check_store_plain_line_escapes_control_characters_from_the_store(
    git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The plain line prints a store's own text (here an object name SQLite
    quotes in its error) with each control character escaped, while
    ``--json`` keeps the message as it is (JSON escapes it). Prevents a
    crafted store, the kind the check exists to inspect before a start,
    retitling or recoloring the terminal of whoever checks it."""
    _lay_store_naming_an_object(git_workspace, _TERMINAL_CONTROL_NAME)

    rc = coherence_coordinator.main(["--root", str(git_workspace), "--check-store"])
    plain = capsys.readouterr()
    json_rc = coherence_coordinator.main(
        ["--root", str(git_workspace), "--check-store", "--json"]
    )
    body = json.loads(capsys.readouterr().out)

    assert rc == json_rc == _CHECK_STORE_EXIT_CODES["unusable"]
    assert "\x1b" not in plain.out
    assert "\x07" not in plain.out
    assert r"\x1b]0;title\x07\x1b[31mred" in plain.out
    assert _TERMINAL_CONTROL_NAME in body["message"]


def test_check_store_on_a_sequence_number_that_is_not_an_integer_exits_unusable(
    git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A store whose ``registry_meta`` sequence number is not an integer
    reads ``unusable`` (``registry_meta_incomplete``) with exit 14 and one
    JSON object. Prevents the check crashing with exit 1 and an empty stdout,
    which a host cannot parse, on a store a start refuses."""
    _lay_store("seq_text", git_workspace)

    rc = coherence_coordinator.main(
        ["--root", str(git_workspace), "--check-store", "--json"]
    )

    body = json.loads(capsys.readouterr().out)
    assert rc == body["exit_code"] == _CHECK_STORE_EXIT_CODES["unusable"]
    assert (body["outcome"], body["reason"]) == ("unusable", "registry_meta_incomplete")


def test_check_store_on_an_absent_store_creates_no_coherence_dir(
    git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Checking a workspace with no store reads ``fresh`` and leaves it with
    no ``.coherence/`` — the check never runs the spawn's directory setup.
    Prevents a check leaving the workspace looking initialized."""
    rc = coherence_coordinator.main(["--root", str(git_workspace), "--check-store", "--json"])

    assert rc == _CHECK_STORE_EXIT_CODES["fresh"]
    assert json.loads(capsys.readouterr().out)["store_registry_schema_version"] is None
    assert not (git_workspace / ".coherence").exists()


@pytest.mark.parametrize("name", [".coherence", "state.db", "hook.secret"])
def test_check_store_and_a_start_agree_on_a_link(
    git_workspace: Path, tmp_path_factory: pytest.TempPathFactory,
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], name: str,
) -> None:
    """#511's contract: for a workspace a start refuses (#498), ``--check-store
    --json`` answers ``coherence_dir_refused`` with exit 17, and the start
    exits 2 printing the same refusal, which names the same path. Prevents a
    host reading ``fresh``, ``current`` or ``unusable`` from the check and
    then watching the start refuse."""
    link, _target = _plant_cli_link(git_workspace, name, tmp_path_factory)
    monkeypatch.setattr(coherence_coordinator.subprocess, "Popen", _fail_on_call("a spawn"))

    check_rc = coherence_coordinator.main(["--root", str(git_workspace), "--check-store", "--json"])
    body = json.loads(capsys.readouterr().out)
    start_rc = coherence_coordinator.main(["--root", str(git_workspace)])
    start = capsys.readouterr()

    assert check_rc == body["exit_code"] == _CHECK_STORE_EXIT_CODES["coherence_dir_refused"]
    assert (body["outcome"], body["reason"]) == ("coherence_dir_refused", "coherence_link")
    assert body["store_registry_schema_version"] is None
    shown = git_workspace.resolve() / link.relative_to(git_workspace)
    assert body["message"].startswith(f"refusing {shown}: it is a symlink")
    assert start_rc == 2
    assert start.err == f"agent-coherence-coordinator: {escape_nonprintable(body['message'])}\n"


def test_check_store_on_a_linked_coherence_changes_nothing_in_its_target(
    git_workspace: Path, tmp_path_factory: pytest.TempPathFactory,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """#511: a ``.coherence`` linked to an outside 0755 directory that holds a
    store answers ``coherence_dir_refused``, and the check leaves that
    directory's mode, its listing and the store as they were. Prevents the
    check running a start's directory setup through the link, which would
    tighten the target to 0700 or create files in it."""
    outside = tmp_path_factory.mktemp("outside")
    _lay_store("v10", outside)
    target = outside / ".coherence"
    target.chmod(0o755)
    (git_workspace / ".coherence").symlink_to(target, target_is_directory=True)
    before = (target_snapshot(target), target_snapshot(target / "state.db"))

    rc = coherence_coordinator.main(["--root", str(git_workspace), "--check-store", "--json"])

    assert rc == _CHECK_STORE_EXIT_CODES["coherence_dir_refused"]
    assert json.loads(capsys.readouterr().out)["outcome"] == "coherence_dir_refused"
    assert (target_snapshot(target), target_snapshot(target / "state.db")) == before
    assert (git_workspace / ".coherence").is_symlink()


def test_check_store_ignores_the_bind_host_it_never_binds(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The check runs before the bind-host validation: it binds nothing and
    dials nothing, so a bind host spawn mode would refuse does not turn the
    answer into a usage error. Prevents a host's routed-bind configuration
    breaking its pre-start check."""
    monkeypatch.delenv("CCS_REMOTE_COORDINATOR", raising=False)

    rc = coherence_coordinator.main(
        ["--root", str(git_workspace), "--check-store", "--bind-host", "0.0.0.0"]
    )

    assert rc == _CHECK_STORE_EXIT_CODES["fresh"]
    assert capsys.readouterr().err == ""


def test_json_without_check_store_is_a_usage_error(
    git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """``--json`` only shapes the check's answer, so alone it is a usage
    error (exit 2) naming ``--check-store``, and nothing is spawned.
    Prevents a host's ``--json`` spawn call silently starting a coordinator
    and printing prose."""
    with pytest.raises(SystemExit) as excinfo:
        coherence_coordinator.main(["--root", str(git_workspace), "--json"])

    assert excinfo.value.code == 2
    assert "--json requires --check-store" in capsys.readouterr().err
    assert not (git_workspace / ".coherence").exists()


@pytest.mark.parametrize("mode_flag", ["--prepare-for-migration", "--no-detach", "--_daemonized"])
def test_check_store_with_a_spawn_or_shutdown_mode_is_a_usage_error(
    mode_flag: str, git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """``--check-store`` never starts or stops a coordinator, so combining it
    with a mode that does is a usage error (exit 2) and nothing runs.
    Prevents a check that drains grants, or one that spawns."""
    with pytest.raises(SystemExit) as excinfo:
        coherence_coordinator.main(["--root", str(git_workspace), "--check-store", mode_flag])

    assert excinfo.value.code == 2
    assert f"--check-store cannot be combined with {mode_flag}" in capsys.readouterr().err
    assert not (git_workspace / ".coherence").exists()


def test_the_check_store_exit_map_covers_every_outcome_and_avoids_1_and_2() -> None:
    """The exit map is the frozen contract: one code per outcome, every
    outcome mapped, no code shared, and none equal to 1 (not a git repo) or
    2 (usage). Prevents a new outcome exiting with a code a host reads as
    another, or as a usage error."""
    from ccs.adapters.claude_code.store_check import StoreCheckOutcome

    codes = {
        outcome.value: code
        for outcome, code in coherence_coordinator._CHECK_STORE_EXIT_CODES.items()
    }
    assert codes == _CHECK_STORE_EXIT_CODES
    assert set(codes) == {outcome.value for outcome in StoreCheckOutcome}
    assert len(set(codes.values())) == len(codes)
    assert not set(codes.values()) & {1, 2}


# --- rotating the workspace key ------------------------------------------------


def _key_digest(workspace: Path) -> str:
    """The key file's SHA-256: tests compare digests, never keys, so a failing
    assertion cannot print a key."""
    return hashlib.sha256((workspace / ".coherence" / "hook.secret").read_bytes()).hexdigest()


def _carries_a_key(text: str, *keys: str | None) -> bool:
    return any(key and key in text for key in keys)


@pytest.mark.parametrize("quiet", [False, True])
def test_rotate_secret_writes_a_new_key_and_says_how_a_coordinator_starts_again(
    quiet: bool, git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    old_key = ensure_secret(git_workspace)
    before = _key_digest(git_workspace)

    rc = coherence_coordinator.main(
        ["--root", str(git_workspace), "--rotate-secret", *(["--quiet"] if quiet else [])]
    )

    captured = capsys.readouterr()
    assert rc == 0
    assert _key_digest(git_workspace) != before
    new_key = load_secret(git_workspace)
    leaked = _carries_a_key(captured.out + captured.err, old_key, new_key)
    assert not leaked, "a key appears in the command's output"
    assert captured.err == ""
    if quiet:
        assert captured.out == ""
        return
    lines = captured.out.splitlines()
    assert len(lines) == 1
    assert str(git_workspace / ".coherence" / "hook.secret") in lines[0]
    assert "Claude Code session" in lines[0]
    assert "agent-coherence-coordinator" in lines[0]


def test_rotate_secret_outside_a_git_repository_exits_1(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    no_git = tmp_path / "no_git"
    no_git.mkdir()
    monkeypatch.chdir(no_git)
    assert coherence_coordinator.main(["--rotate-secret"]) == 1
    assert "not in a git repository" in capsys.readouterr().err
    assert not (no_git / ".coherence").exists()


@pytest.mark.parametrize("quiet", [False, True])
def test_rotate_secret_refuses_a_workspace_no_coordinator_has_served(
    quiet: bool, git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    rc = coherence_coordinator.main(
        ["--root", str(git_workspace), "--rotate-secret", *(["--quiet"] if quiet else [])]
    )
    assert rc == 2
    assert "cause=no_workspace_state" in capsys.readouterr().err
    assert not (git_workspace / ".coherence").exists()


def test_rotate_secret_that_cannot_write_exits_2_and_keeps_the_old_key(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    key = ensure_secret(git_workspace)
    before = _key_digest(git_workspace)

    def refuse(*_args: object) -> None:
        raise OSError(errno.EIO, "injected")

    monkeypatch.setattr(os, "replace", refuse)
    rc = coherence_coordinator.main(["--root", str(git_workspace), "--rotate-secret"])
    monkeypatch.undo()

    captured = capsys.readouterr()
    leaked = _carries_a_key(captured.out + captured.err, key)
    assert not leaked, "a key appears in the command's output"
    assert rc == 2
    assert "could not write a new key" in captured.err
    assert captured.out == ""
    assert _key_digest(git_workspace) == before


def test_rotate_secret_that_cannot_confirm_exits_2_and_says_the_new_key_is_in_place(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # SecretRotationUnconfirmed is not a refusal, but the command exits 2 for
    # it as for one: exit 0 would say that no coordinator kept the old key.
    key = ensure_secret(git_workspace)
    before = _key_digest(git_workspace)
    pid_file = git_workspace / ".coherence" / "server.pid"
    real_replace = os.replace

    def replace_pid_file_then_rename(source: object, target: object) -> None:
        pid_file.unlink(missing_ok=True)
        pid_file.write_text("")
        real_replace(source, target)

    monkeypatch.setattr(os, "replace", replace_pid_file_then_rename)
    rc = coherence_coordinator.main(["--root", str(git_workspace), "--rotate-secret"])
    monkeypatch.undo()

    captured = capsys.readouterr()
    new_key = (git_workspace / ".coherence" / "hook.secret").read_text().strip()
    leaked = _carries_a_key(captured.out + captured.err, key, new_key)
    assert not leaked, "a key appears in the command's output"
    assert rc == 2
    assert captured.out == ""
    assert captured.err.startswith("agent-coherence-coordinator: secret_rotation_unconfirmed: ")
    assert len(captured.err.splitlines()) == 1
    assert "wrote a new key" in captured.err
    assert "may still accept the old key" in captured.err
    assert _key_digest(git_workspace) != before, "the new key is not in place"


def test_rotate_secret_refuses_a_linked_state_directory_with_exit_2(
    git_workspace: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    elsewhere = tmp_path / "elsewhere"
    ensure_secret(elsewhere)
    (git_workspace / ".coherence").symlink_to(elsewhere / ".coherence")
    before = _key_digest(elsewhere)

    rc = coherence_coordinator.main(["--root", str(git_workspace), "--rotate-secret"])

    captured = capsys.readouterr()
    # Checked first: a failing assert on the text below would print it.
    leaked = _carries_a_key(captured.out + captured.err, load_secret(elsewhere))
    assert not leaked, "a key appears in the command's output"
    assert rc == 2
    assert ".coherence" in captured.err
    assert "Traceback" not in captured.err
    assert _key_digest(elsewhere) == before


def test_rotate_secret_refuses_while_a_detached_coordinator_serves_and_names_its_stop(
    tmp_path: Path, start_child: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    workspace = _new_workspace(tmp_path)
    worker = _start_worker(start_child, workspace)
    key = load_secret(workspace)
    before = _key_digest(workspace)

    rc = coherence_coordinator.main(["--root", str(workspace), "--rotate-secret"])

    captured = capsys.readouterr()
    # Checked first: a failing assert on the text below would print it.
    leaked = _carries_a_key(captured.out + captured.err, key)
    assert not leaked, "a key appears in the command's output"
    assert rc == 2
    assert f"pid {worker.pid}" in captured.err
    assert f"ps -p {worker.pid} -o command=" in captured.err
    assert "--prepare-for-migration" in captured.err
    assert captured.out == ""
    assert _key_digest(workspace) == before


@pytest.mark.parametrize(
    "mode_flag", ["--check-store", "--json", "--prepare-for-migration", "--no-detach", "--_daemonized"]
)
def test_rotate_secret_with_another_mode_is_a_usage_error(
    mode_flag: str, git_workspace: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as excinfo:
        coherence_coordinator.main(["--root", str(git_workspace), "--rotate-secret", mode_flag])

    assert excinfo.value.code == 2
    assert f"--rotate-secret cannot be combined with {mode_flag}" in capsys.readouterr().err
    assert not (git_workspace / ".coherence").exists()


# --- one writer per store (#453) ------------------------------------------------


def test_coordinator_no_detach_names_a_store_another_writer_holds(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """A start that still finds another read-write handle on state.db after its
    wait exits 2 with one line naming it, never a traceback."""
    monkeypatch.setattr(
        lifecycle, "_DEFAULT_CONFIG", LifecycleConfig(store_holder_wait_sec=0.1)
    )
    try:
        with SqliteArtifactRegistry(git_workspace / ".coherence" / "state.db"):
            rc = coherence_coordinator.main(["--root", str(git_workspace), "--no-detach"])
    finally:
        stop_coordinator(git_workspace)
    captured = capsys.readouterr()
    assert rc == 2
    assert "open for writing by another handle" in captured.err
    assert "Traceback" not in captured.err


def test_spawn_detached_names_a_held_store_when_its_wait_ends(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """The detached worker's stderr is /dev/null, so when the wait ends the
    parent probes the store's lock itself and names a holder, instead of the
    bare 'did not become reachable'."""
    monkeypatch.setattr(coherence_coordinator, "_DETACH_PORT_WAIT_TIMEOUT_SEC", 0.3)
    monkeypatch.setattr(coherence_coordinator.subprocess, "Popen", lambda *a, **kw: _Worker())
    with SqliteArtifactRegistry(git_workspace / ".coherence" / "state.db"):
        rc = coherence_coordinator._spawn_detached(git_workspace, quiet=True)
    err = capsys.readouterr().err
    assert rc == 2
    assert "open for writing by another handle" in err
    assert "did not become reachable" not in err


def test_the_coordinator_command_starts_one_rather_than_report_an_exited_ones_port(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """#503: a stranger listening on a dead coordinator's port is not a running
    coordinator, so the command starts one instead of printing that port."""
    import socket
    import subprocess
    import sys

    stranger = socket.socket()
    stranger.bind(("127.0.0.1", 0))
    stranger.listen()
    child = subprocess.Popen([sys.executable, "-c", "pass"])
    child.wait(60)
    coherence = git_workspace / ".coherence"
    coherence.mkdir(mode=0o700, exist_ok=True)
    (coherence / "server.pid").write_text(f"{child.pid}\n{stranger.getsockname()[1]}\n")
    stranger_port = stranger.getsockname()[1]
    spawned: list[Path] = []
    monkeypatch.setattr(
        coherence_coordinator, "_spawn_detached", lambda root, **_kw: spawned.append(root) or 0
    )
    try:
        assert coherence_coordinator.main(["--root", str(git_workspace)]) == 0
    finally:
        stranger.close()
    assert [path.resolve() for path in spawned] == [git_workspace.resolve()]
    assert f"port={stranger_port}" not in capsys.readouterr().out


def test_the_detached_start_waits_for_its_own_coordinator_not_an_exited_ones_port(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """#503: while the detached worker starts, ``server.pid`` still names the
    exited coordinator and a stranger listens on its port. The command waits
    for the worker's own lines and prints the worker's port, never the
    stranger's."""
    import socket
    import subprocess
    import sys
    import threading

    from tests.pid_lock_helpers import write_coordinator_pid_file

    stranger, worker = socket.socket(), socket.socket()
    for listener in (stranger, worker):
        listener.bind(("127.0.0.1", 0))
        listener.listen()
    stranger_port, worker_port = stranger.getsockname()[1], worker.getsockname()[1]
    exited = subprocess.Popen([sys.executable, "-c", "pass"])
    exited.wait(60)
    coherence = git_workspace / ".coherence"
    coherence.mkdir(mode=0o700, exist_ok=True)
    (coherence / "server.pid").write_text(f"{exited.pid}\n{stranger_port}\n")

    def start_worker(*_args: object, **_kwargs: object) -> _Worker:
        threading.Timer(
            0.3, write_coordinator_pid_file, (coherence, worker_port, os.getpid())
        ).start()
        return _Worker()

    monkeypatch.setattr(coherence_coordinator.subprocess, "Popen", start_worker)
    try:
        assert coherence_coordinator._spawn_detached(git_workspace, quiet=False) == 0
    finally:
        stranger.close()
        worker.close()
    assert capsys.readouterr().out.strip() == f"port={worker_port}"


# --- the registry backend a start selects -----------------------------------------

_SELECTION_VARIABLES = (
    "CCS_REGISTRY_URL",
    "CCS_REGISTRY_SCHEMA",
    "CCS_REGISTRY_PASSWORD_FILE",
    "PGPASSWORD",
    "PGSERVICE",
)
_STORE_URL = "postgresql://ccs_app@store.invalid:6543/ccs"
_UNREACHABLE_LINE = "backend_bind_refused cause=store_unavailable: could not reach the store or log in to it"


class _Worker:
    """A stand-in for the detached worker's process: ``poll`` answers
    ``exit_code``, None while it runs."""

    def __init__(self, pid: int = 4242, exit_code: int | None = None) -> None:
        self.pid = pid
        self.exit_code = exit_code

    def poll(self) -> int | None:
        return self.exit_code


@pytest.fixture
def no_selection(monkeypatch: pytest.MonkeyPatch) -> None:
    """No registry backend selected, whatever the shell running the tests sets."""
    for name in _SELECTION_VARIABLES:
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def no_driver(monkeypatch: pytest.MonkeyPatch) -> None:
    """psycopg made unimportable, as on an install without the extra."""
    monkeypatch.setitem(sys.modules, "psycopg", None)
    monkeypatch.setitem(sys.modules, "psycopg.conninfo", None)


def _select_postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CCS_REGISTRY_URL", _STORE_URL)
    monkeypatch.setenv("CCS_REGISTRY_SCHEMA", "ccs_cli_it")


def _pin_to_postgres(workspace: Path) -> BackendPin:
    """Pin ``workspace`` as a first Postgres start there would have."""
    pin = pin_for(workspace)
    write_pin(workspace, pin)
    return pin


def _spawn_fails_the_test(monkeypatch: pytest.MonkeyPatch) -> None:
    def spawn(*args: object, **kwargs: object) -> None:
        pytest.fail("spawned a detached worker")

    monkeypatch.setattr(coherence_coordinator.subprocess, "Popen", spawn)


def _spawn_as(monkeypatch: pytest.MonkeyPatch, worker: _Worker) -> None:
    monkeypatch.setattr(coherence_coordinator.subprocess, "Popen", lambda *a, **kw: worker)


def _record_refusal(workspace: Path, pid: int, message: str) -> None:
    """A refusal record as a detached worker with ``pid`` leaves it."""
    coherence = workspace / ".coherence"
    coherence.mkdir(mode=0o700, exist_ok=True)
    (coherence / "start-refusal").write_text(f"{pid} {message}\n", encoding="utf-8")


def _no_wait_after_a_start(monkeypatch: pytest.MonkeyPatch) -> None:
    """A worker that binds then waits forever: fail a regression instead of hanging."""

    def started(root: Path) -> None:
        stop_coordinator(root)
        pytest.fail("the worker started a coordinator the start should have refused")

    monkeypatch.setattr("ccs.adapters.claude_code.lifecycle.wait_for_shutdown", started)


def _one_line(text: str) -> str:
    (line,) = text.splitlines()
    return line


def test_a_start_on_a_postgres_pinned_workspace_without_the_url_is_refused_before_a_worker_spawns(
    no_selection: None, git_workspace: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """A hook starting the coordinator from a shell without the URL on a
    workspace Postgres served: the CLI itself refuses on one stderr line
    naming the variable, before it spawns a worker or opens ``state.db``.
    Prevents the refusal vanishing into a detached worker's /dev/null."""
    pin = _pin_to_postgres(git_workspace)
    _spawn_fails_the_test(monkeypatch)

    rc = coherence_coordinator.main(["--root", str(git_workspace)])

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.out == ""
    line = _one_line(captured.err)
    assert line.startswith("agent-coherence-coordinator: backend_bind_refused cause=backend_pinned: ")
    assert "CCS_REGISTRY_URL" in line
    assert not (git_workspace / ".coherence" / "state.db").exists()
    assert read_pin(git_workspace) == pin


def test_a_pin_in_the_earlier_format_is_refused_by_the_cli_before_a_worker_spawns(
    no_selection: None, git_workspace: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """A pin a development build wrote before pins recorded their store: the
    CLI itself refuses it on one line naming the format change and the
    remedy, and spawns no worker that would refuse it unseen."""
    pin = pin_for(git_workspace)
    earlier = {"kind": pin.kind, "tenant": pin.tenant, "root": pin.root, "host": pin.host}
    path = pin_path(git_workspace)
    path.parent.mkdir(mode=0o700)
    path.write_text(json.dumps(earlier))
    _spawn_fails_the_test(monkeypatch)

    rc = coherence_coordinator.main(["--root", str(git_workspace)])

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.out == ""
    line = _one_line(captured.err)
    assert line.startswith("agent-coherence-coordinator: backend_bind_refused cause=pin_unreadable: ")
    assert "earlier pin format" in line and "after draining" in line
    assert pin.tenant not in line and pin.host not in line
    assert json.loads(path.read_bytes()) == earlier


def test_a_url_without_the_driver_is_refused_by_the_cli_before_a_worker_spawns(
    no_selection: None, no_driver: None, git_workspace: Path,
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    _select_postgres(monkeypatch)
    _spawn_fails_the_test(monkeypatch)

    rc = coherence_coordinator.main(["--root", str(git_workspace)])

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.out == ""
    line = _one_line(captured.err)
    assert "cause=driver_missing" in line and "coherent-row" in line
    for value in (_STORE_URL, "store.invalid", "6543"):
        assert value not in line and value not in repr(line)
    assert not (git_workspace / ".coherence" / "state.db").exists()


def test_prepare_for_migration_drains_a_pinned_workspace_from_a_shell_without_the_url(
    no_selection: None, live_coordinator, capsys: pytest.CaptureFixture[str],
) -> None:
    """The start checks never run before a drain: a shell without the URL
    can still drain and stop a pinned workspace's running coordinator. A
    SQLite coordinator started before the pin was written stands in for it."""
    workspace, _port = live_coordinator
    _pin_to_postgres(workspace)

    rc = coherence_coordinator.main(["--root", str(workspace), "--prepare-for-migration"])

    captured = capsys.readouterr()
    assert rc == 0, captured.err
    assert "coordinator shutdown clean" in captured.out


def test_a_join_on_a_pinned_workspace_prints_the_running_port_without_the_start_checks(
    no_selection: None, live_coordinator, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """The start checks run only where this invocation would start a
    coordinator; joining one that runs starts nothing."""
    workspace, port = live_coordinator
    _pin_to_postgres(workspace)
    _spawn_fails_the_test(monkeypatch)

    rc = coherence_coordinator.main(["--root", str(workspace)])

    assert rc == 0
    assert capsys.readouterr().out == f"port={port}\n"


def test_no_detach_on_a_postgres_pinned_workspace_without_the_url_prints_one_line_and_exits_2(
    no_selection: None, git_workspace: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    _pin_to_postgres(git_workspace)

    try:
        rc = coherence_coordinator.main(["--root", str(git_workspace), "--no-detach"])
    finally:
        stop_coordinator(git_workspace)

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.out == ""
    assert "cause=backend_pinned" in _one_line(captured.err)
    assert not (git_workspace / ".coherence" / "state.db").exists()


def test_no_detach_prints_a_backend_refusal_the_start_raises_after_the_cli_checked(
    no_selection: None, git_workspace: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """A pin written after the CLI's own check reaches the start, which
    refuses it. Prevents that refusal escaping as a traceback and exit 1,
    which reads as "not in a git repository": it is printed, with exit 2."""
    checked: list[Path] = []

    def pinned_after_the_check(root: Path, _bind_host: str) -> None:
        checked.append(root)
        _pin_to_postgres(root)

    monkeypatch.setattr(coherence_coordinator, "_precheck_start", pinned_after_the_check)
    _no_wait_after_a_start(monkeypatch)

    try:
        rc = coherence_coordinator.main(["--root", str(git_workspace), "--no-detach"])
    finally:
        stop_coordinator(git_workspace)

    captured = capsys.readouterr()
    assert len(checked) == 1
    assert rc == 2
    assert "cause=backend_pinned" in _one_line(captured.err)


def _plant_malformed_reconciler_file(root: Path) -> Path:
    """A reconciler file a start cannot read as one reconciler: no identity."""
    path = root.resolve() / ".coherence" / "effect-reconciler.json"
    path.parent.mkdir(mode=0o700, exist_ok=True)
    path.write_text('{"format": 1}')
    return path


def test_a_start_over_a_malformed_reconciler_file_is_refused_before_a_worker_spawns(
    no_selection: None, git_workspace: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """The detached worker's stderr is /dev/null, so the CLI reads the file
    itself where it would spawn one: its refusal reaches the user on one line,
    and nothing starts. Prevents a start that only times out."""
    path = _plant_malformed_reconciler_file(git_workspace)
    _spawn_fails_the_test(monkeypatch)

    rc = coherence_coordinator.main(["--root", str(git_workspace)])

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.out == ""
    assert _one_line(captured.err).startswith(
        f"agent-coherence-coordinator: refusing {path}: it is not in the form this release reads"
    )
    assert sorted(os.listdir(path.parent)) == ["effect-reconciler.json"]


@pytest.mark.parametrize("mode", ["--no-detach", "--_daemonized"])
def test_a_start_over_a_malformed_reconciler_file_prints_its_refusal_and_exits_2(
    no_selection: None, git_workspace: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], mode: str,
) -> None:
    path = _plant_malformed_reconciler_file(git_workspace)
    _no_wait_after_a_start(monkeypatch)

    try:
        rc = coherence_coordinator.main(["--root", str(git_workspace), mode])
    finally:
        stop_coordinator(git_workspace)

    captured = capsys.readouterr()
    assert rc == 2
    assert f"refusing {path}: it is not in the form this release reads" in _one_line(captured.err)
    assert not (path.parent / "state.db").exists()


def test_the_detached_worker_records_its_refusal_as_the_line_the_parent_prints(
    no_selection: None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """Spawned detached, the worker's stderr is /dev/null, so it leaves its
    refusal in ``.coherence/start-refusal``: its pid and the message, escaped,
    on one line only its user can read. The parent that spawned it prints that
    line once it exits refused."""
    workspace = tmp_path / "evil\x1b[2Jname"
    (workspace / ".git").mkdir(parents=True)
    _pin_to_postgres(workspace)
    _no_wait_after_a_start(monkeypatch)

    rc = coherence_coordinator.main(["--root", str(workspace), "--_daemonized"])

    printed = capsys.readouterr().err
    coherence = workspace / ".coherence"
    record = coherence / "start-refusal"
    text = record.read_text(encoding="utf-8")
    pid, _, message = text.partition(" ")
    assert rc == 2
    assert stat.S_ISREG(record.lstat().st_mode) and stat.S_IMODE(record.lstat().st_mode) == 0o600
    assert pid == str(os.getpid())
    assert message.startswith("backend_bind_refused cause=backend_pinned: ") and "CCS_REGISTRY_URL" in message
    assert message.endswith("\n") and message.count("\n") == 1
    assert "\x1b" not in text and "\\x1b[2J" in text
    assert printed == f"agent-coherence-coordinator: {message}"
    assert not [name for name in os.listdir(coherence) if name.endswith(".tmp")]

    _spawn_as(monkeypatch, _Worker(pid=os.getpid(), exit_code=2))
    assert coherence_coordinator._spawn_detached(workspace, quiet=False) == 2
    assert capsys.readouterr().err == printed


def _select_a_store_reporting(monkeypatch: pytest.MonkeyPatch, store: str) -> None:
    """Select Postgres, with stand-ins for the URL parse and for the binding,
    which reports ``store`` as its store's id."""
    _stand_in_parser(monkeypatch, {"user": "ccs_app", "host": "store.invalid", "dbname": "ccs", "sslmode": "verify-full"})
    binding = _stub_backend(_Calls(), store_incarnation=store)
    monkeypatch.setitem(backend_selection._BACKENDS, POSTGRES_BACKEND, lambda: binding)  # noqa: SLF001
    _select_postgres(monkeypatch)


def test_a_start_pinned_to_another_store_spawns_and_prints_the_workers_store_refusal(
    no_selection: None, git_workspace: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """Only the worker binds the store, so only it can see that the store is
    not the one the pin records: the CLI's own check spawns it, and prints the
    ``store_refused`` line the worker leaves. Prevents a store refusal that
    never reaches the user who started the workspace, and a check before the
    spawn that refuses a store it has not bound."""
    write_pin(git_workspace, pin_for(git_workspace, store="a" * 32))
    pinned = pin_path(git_workspace).read_bytes()
    _select_a_store_reporting(monkeypatch, "b" * 32)
    _no_wait_after_a_start(monkeypatch)
    try:
        assert coherence_coordinator.main(["--root", str(git_workspace), "--_daemonized"]) == 2
    finally:
        stop_coordinator(git_workspace)
    record = (git_workspace / ".coherence" / "start-refusal").read_text(encoding="utf-8")
    capsys.readouterr()
    spawned: list[object] = []

    def spawn(*args: object, **kwargs: object) -> _Worker:
        spawned.append(args)
        (git_workspace / ".coherence" / "start-refusal").write_text(record, encoding="utf-8")
        return _Worker(pid=os.getpid(), exit_code=2)

    monkeypatch.setattr(coherence_coordinator.subprocess, "Popen", spawn)
    rc = coherence_coordinator.main(["--root", str(git_workspace)])

    line = _one_line(capsys.readouterr().err)
    assert (rc, len(spawned)) == (2, 1)
    assert line.startswith("agent-coherence-coordinator: backend_bind_refused cause=store_refused: ")
    assert "a" * 32 not in line and "b" * 32 not in line
    assert pin_path(git_workspace).read_bytes() == pinned


def test_the_detached_workers_refusal_record_carries_no_url(
    no_selection: None, no_driver: None, git_workspace: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _select_postgres(monkeypatch)
    _no_wait_after_a_start(monkeypatch)

    rc = coherence_coordinator.main(["--root", str(git_workspace), "--_daemonized"])

    text = (git_workspace / ".coherence" / "start-refusal").read_text(encoding="utf-8")
    assert rc == 2
    assert "cause=driver_missing" in text
    for value in (_STORE_URL, "store.invalid", "6543", "ccs_app"):
        assert value not in text and value not in repr(text)


def test_the_wait_ends_at_once_when_the_worker_exits_refused_with_a_record_for_its_pid(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """The parent prints the record of the worker it spawned as soon as that
    worker exits nonzero, instead of waiting out the port window past a hook's
    timeout. The record's text is escaped as it is printed."""
    _record_refusal(git_workspace, 4242, f"{_UNREACHABLE_LINE}\x1b[2J")
    _spawn_as(monkeypatch, _Worker(pid=4242, exit_code=2))
    monkeypatch.setattr(coherence_coordinator, "_DETACH_PORT_WAIT_TIMEOUT_SEC", 3.0)

    started = time.monotonic()
    rc = coherence_coordinator._spawn_detached(git_workspace, quiet=False)
    elapsed = time.monotonic() - started

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.out == ""
    assert captured.err == f"agent-coherence-coordinator: {_UNREACHABLE_LINE}\\x1b[2J\n"
    assert elapsed < 1.0, f"the wait ran {elapsed:.1f}s past the worker's refused exit"


def test_a_refusal_record_another_process_left_does_not_end_the_wait(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    _record_refusal(git_workspace, 4243, _UNREACHABLE_LINE)
    _spawn_as(monkeypatch, _Worker(pid=4242, exit_code=2))
    monkeypatch.setattr(coherence_coordinator, "_DETACH_PORT_WAIT_TIMEOUT_SEC", 0.5)

    rc = coherence_coordinator._spawn_detached(git_workspace, quiet=True)

    err = capsys.readouterr().err
    assert rc == 2
    assert "did not become reachable" in err
    assert "store_unavailable" not in err


def test_a_worker_that_exits_refused_without_a_record_leaves_the_wait_to_a_port_that_appears(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """A worker that lost a start race to a sibling can exit nonzero with no
    record while the sibling's port is about to appear: the parent keeps
    waiting, and prints that port."""
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    port = listener.getsockname()[1]
    coherence = git_workspace / ".coherence"
    coherence.mkdir(mode=0o700)
    sibling = threading.Timer(0.3, write_coordinator_pid_file, (coherence, port, os.getpid()))
    _spawn_as(monkeypatch, _Worker(exit_code=2))

    sibling.start()
    try:
        rc = coherence_coordinator._spawn_detached(git_workspace, quiet=False)
    finally:
        sibling.cancel()
        listener.close()

    assert rc == 0
    assert capsys.readouterr().out == f"port={port}\n"


def test_a_worker_that_exits_0_after_joining_has_the_port_it_joined_printed(
    git_workspace: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """A worker that finds a coordinator another start runs joins it and
    exits 0; the parent reads the port once more and prints it."""
    _write_port_file(git_workspace, 54321)
    answers = iter([False])  # the turn before the worker's exit finds no port yet

    def probe(port: int, cfg: LifecycleConfig, *, bind_host: str = "127.0.0.1") -> bool:
        return next(answers, True)

    monkeypatch.setattr(lifecycle, "tcp_probe", probe)
    _spawn_as(monkeypatch, _Worker(exit_code=0))

    rc = coherence_coordinator._spawn_detached(git_workspace, quiet=False)

    assert rc == 0
    assert capsys.readouterr().out == "port=54321\n"


@pytest.mark.parametrize(
    ("answer", "wording"),
    [
        ((200, {"ok": True, "version": "0.0.0"}), "the running coordinator serves this workspace from SQLite"),
        ((500, {"error": "boom"}), "cannot tell which store the running coordinator serves from"),
    ],
    ids=["names_no_backend", "unreadable"],
)
def test_a_postgres_selected_cli_refuses_to_join_a_coordinator_whose_status_does_not_name_postgres(
    no_selection: None, stub_coordinator, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], answer: tuple[int, dict], wording: str,
) -> None:
    """With the URL set, the port the reuse probe found is reported only
    once that coordinator's ``/status`` names Postgres: a workspace a
    spawner without the URL started on SQLite is never joined, and a
    ``/status`` that cannot be read is no match."""
    workspace, _port = stub_coordinator
    _StubCoordinator.answers = {"/status": answer}
    _select_postgres(monkeypatch)
    _spawn_fails_the_test(monkeypatch)

    rc = coherence_coordinator.main(["--root", str(workspace)])

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.out == ""
    line = _one_line(captured.err)
    assert "cause=backend_mismatch" in line and "CCS_REGISTRY_URL" in line and wording in line
    assert _StubCoordinator.seen == ["/status"]


@pytest.mark.parametrize("selected", [True, False], ids=["postgres_selected", "nothing_selected"])
def test_a_cli_joins_a_coordinator_named_as_postgres_and_reads_no_status_without_a_selection(
    no_selection: None, stub_coordinator, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], selected: bool,
) -> None:
    workspace, port = stub_coordinator
    _StubCoordinator.answers = {"/status": (200, {"registry_backend": "postgres"})}
    if selected:
        _select_postgres(monkeypatch)

    rc = coherence_coordinator.main(["--root", str(workspace)])

    assert rc == 0
    assert capsys.readouterr().out == f"port={port}\n"
    assert _StubCoordinator.seen == (["/status"] if selected else [])


def test_a_postgres_selected_wait_refuses_a_port_its_worker_joined_on_sqlite(
    no_selection: None, stub_coordinator, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """The worker may join a running coordinator rather than start one, so
    the port the wait reads is checked as the reuse probe's is."""
    workspace, _port = stub_coordinator
    _StubCoordinator.answers = {"/status": (200, {"ok": True})}
    _select_postgres(monkeypatch)
    _spawn_as(monkeypatch, _Worker())

    rc = coherence_coordinator._spawn_detached(workspace, quiet=False)

    captured = capsys.readouterr()
    assert rc == 2
    assert captured.out == ""
    assert "cause=backend_mismatch" in _one_line(captured.err)
