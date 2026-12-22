# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Tests for rotating a workspace's access key, ``.coherence/hook.secret``.

No assertion compares a key to a value directly: a failing comparison would
print the key, so each test reduces keys to booleans or digests first. Every
process a test holds a lock with is a child it starts and reaps itself.
"""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import logging
import os
import pickle
import re
import shlex
import stat
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from urllib import error as urlerror
from urllib import request as urlrequest

import pytest

from ccs.adapters.claude_code import secret_rotation
from ccs.adapters.claude_code.auth import ensure_secret, load_secret
from ccs.adapters.claude_code.lifecycle import LifecycleConfig, ensure_coordinator, stop_coordinator
from ccs.adapters.claude_code.secret_rotation import rotate_secret
from ccs.adapters.claude_code.store_check import store_writer_lock_held
from ccs.coordinator.sqlite_registry import writer_lock_path
from ccs.core.exceptions import (
    ROTATION_CAUSE_COORDINATOR_RUNNING,
    ROTATION_CAUSE_NO_WORKSPACE_STATE,
    ROTATION_CAUSE_NODE_COORDINATOR_RUNNING,
    ROTATION_CAUSE_UNSUPPORTED_PLATFORM,
    ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE,
    CoherenceDirRefused,
    SecretRotationRefused,
    SecretRotationUnconfirmed,
)

KEY_SHAPE = re.compile(rb"[0-9a-f]{64}\n")

# Holds an exclusive flock on argv[1] until stdin closes. With argv[2], first
# writes it to the file with "{pid}" replaced by this process's pid.
_LOCK_HOLDER = """
import fcntl, os, sys
fd = os.open(sys.argv[1], os.O_RDWR | os.O_CREAT, 0o600)
fcntl.flock(fd, fcntl.LOCK_EX)
if len(sys.argv) > 2:
    os.ftruncate(fd, 0)
    os.write(fd, sys.argv[2].replace("{pid}", str(os.getpid())).encode())
print("ready", flush=True)
sys.stdin.read()
"""
_SLEEPER = """
import sys
print("ready", flush=True)
sys.stdin.read()
"""


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    return tmp_path


@pytest.fixture
def keyed(workspace: Path) -> Path:
    """A workspace whose ``.coherence`` holds a key and no coordinator runs."""
    ensure_secret(workspace)
    return workspace


@pytest.fixture
def fast_cfg() -> LifecycleConfig:
    return LifecycleConfig(
        idle_shutdown_sec=0,
        sweep_interval_sec=0.1,
        port_file_retry_attempts=20,
        port_file_retry_interval_sec=0.05,
        connect_retry_attempts=10,
        connect_retry_interval_sec=0.05,
    )


@pytest.fixture
def children() -> Iterator[list[subprocess.Popen[str]]]:
    """Child processes a test starts; each is ended and reaped afterwards."""
    started: list[subprocess.Popen[str]] = []
    yield started
    for child in started:
        if child.stdin is not None:
            child.stdin.close()
        try:
            child.wait(timeout=10)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait(timeout=10)


def _start(children: list[subprocess.Popen[str]], script: str, *args: str) -> subprocess.Popen[str]:
    child = subprocess.Popen(
        [sys.executable, "-I", "-c", script, *args],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    children.append(child)
    assert child.stdout is not None
    assert child.stdout.readline().strip() == "ready"
    return child


def _dead_pid() -> int:
    child = subprocess.Popen([sys.executable, "-I", "-c", "pass"])
    child.wait(timeout=10)
    return child.pid


def _request(port: int, key: str) -> tuple[int, dict[str, object]]:
    request = urlrequest.Request(
        f"http://127.0.0.1:{port}/status?detail=metrics",
        method="GET",
        headers={"Authorization": f"Bearer {key}", "Host": "127.0.0.1"},
    )
    try:
        with urlrequest.urlopen(request, timeout=10) as response:
            return response.status, json.loads(response.read().decode("utf-8"))
    except urlerror.HTTPError as exc:
        return exc.code, {}


def _digests(workspace: Path) -> dict[str, str]:
    """The SHA-256 of each state file a refusal must leave as it was. An
    absent file reads as empty: taking the workspace lock creates an empty
    ``server.pid``, which names no coordinator, as a start does."""
    coherence = workspace / ".coherence"
    out: dict[str, str] = {}
    for name in ("hook.secret", "server.pid"):
        path = coherence / name
        out[name] = hashlib.sha256(path.read_bytes() if path.exists() else b"").hexdigest()
    return out


def _temporaries(workspace: Path) -> list[str]:
    return sorted(p.name for p in (workspace / ".coherence").iterdir() if p.name.endswith(".tmp"))


def _refused(workspace: Path) -> SecretRotationRefused:
    before = _digests(workspace)
    with pytest.raises(SecretRotationRefused) as refused:
        rotate_secret(workspace)
    assert _digests(workspace) == before
    return refused.value


# ----------------------------------------------------------------------
# The write
# ----------------------------------------------------------------------


def test_a_rotation_writes_a_new_key_at_mode_0600(keyed: Path) -> None:
    old = (keyed / ".coherence" / "hook.secret").read_bytes()
    rotate_secret(keyed)
    path = keyed / ".coherence" / "hook.secret"
    new = path.read_bytes()
    changed = new != old
    well_formed = KEY_SHAPE.fullmatch(new) is not None
    assert changed, "the rotation left the old key in place"
    assert well_formed, "the new key is not 64 lowercase hex digits and a newline"
    mode = os.lstat(path).st_mode
    assert stat.S_ISREG(mode)
    assert stat.S_IMODE(mode) == 0o600
    assert _temporaries(keyed) == []


def test_a_rotation_writes_mode_0600_under_a_narrow_umask(keyed: Path) -> None:
    previous = os.umask(0o277)
    try:
        rotate_secret(keyed)
    finally:
        os.umask(previous)
    assert stat.S_IMODE(os.lstat(keyed / ".coherence" / "hook.secret").st_mode) == 0o600


def test_a_failed_rename_keeps_the_old_key_and_leaves_no_temporary_file(
    keyed: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = _digests(keyed)["hook.secret"]

    def refuse(*_args: object) -> None:
        raise OSError(errno.EIO, "injected")

    monkeypatch.setattr(os, "replace", refuse)
    with pytest.raises(OSError, match="injected"):
        rotate_secret(keyed)
    monkeypatch.undo()
    assert _digests(keyed)["hook.secret"] == before
    assert _temporaries(keyed) == []
    # The lock was released: a second rotation goes through.
    rotate_secret(keyed)
    assert _digests(keyed)["hook.secret"] != before


@pytest.mark.parametrize("step", ["_write_all", "_flush_to_disk"])
def test_a_failed_write_keeps_the_old_key_and_leaves_no_temporary_file(
    keyed: Path, monkeypatch: pytest.MonkeyPatch, step: str
) -> None:
    before = _digests(keyed)["hook.secret"]

    def refuse(*_args: object) -> None:
        raise OSError(errno.EIO, "injected")

    monkeypatch.setattr(secret_rotation, step, refuse)
    with pytest.raises(OSError, match="injected"):
        rotate_secret(keyed)
    assert _digests(keyed)["hook.secret"] == before
    assert _temporaries(keyed) == []


def test_a_failed_directory_sync_after_the_rename_keeps_the_new_key_and_warns(
    keyed: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="ccs")
    before = _digests(keyed)["hook.secret"]

    def refuse(_directory: Path) -> None:
        raise OSError(errno.EINVAL, "injected")

    monkeypatch.setattr(secret_rotation, "_sync_directory", refuse)
    rotate_secret(keyed)
    assert _digests(keyed)["hook.secret"] != before
    assert _temporaries(keyed) == []
    new_key = load_secret(keyed)
    messages = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    leaked = any(new_key and new_key in message for message in messages)
    assert not leaked, "the warning carries the key"
    assert len(messages) == 1
    assert "power loss" in messages[0]
    assert str(keyed / ".coherence") in messages[0]


def _fail_closing_server_pid(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the close of the rotation's ``server.pid`` descriptor fail after
    it has really closed, as a close that reports a deferred write error does."""
    real_open, real_close = secret_rotation._open_pidfile, os.close
    opened: list[int] = []

    def recording_open(path: Path) -> int | None:
        fd = real_open(path)
        if fd is not None:
            opened.append(fd)
        return fd

    def failing_close(fd: int) -> None:
        real_close(fd)
        if fd in opened:
            opened.remove(fd)
            raise OSError(errno.EIO, "injected")

    monkeypatch.setattr(secret_rotation, "_open_pidfile", recording_open)
    monkeypatch.setattr(os, "close", failing_close)


def test_a_failed_close_of_server_pid_after_the_rename_keeps_the_new_key_and_warns(
    keyed: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="ccs")
    before = _digests(keyed)["hook.secret"]
    _fail_closing_server_pid(monkeypatch)
    rotate_secret(keyed)
    assert _digests(keyed)["hook.secret"] != before
    new_key = load_secret(keyed)
    messages = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    leaked = any(new_key and new_key in message for message in messages)
    assert not leaked, "the warning carries the key"
    assert len(messages) == 1
    assert str(keyed / ".coherence" / "server.pid") in messages[0]


def test_a_failed_close_of_server_pid_keeps_the_refusal(
    keyed: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="ccs")
    _fail_closing_server_pid(monkeypatch)
    monkeypatch.setattr(fcntl, "flock", _no_lock_support)
    refusal = _refused(keyed)
    assert refusal.cause == ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE
    messages = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert len(messages) == 1
    assert str(keyed / ".coherence" / "server.pid") in messages[0]


def test_a_failed_write_keeps_its_own_error_when_closing_the_temporary_file_fails(
    keyed: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = _digests(keyed)["hook.secret"]
    real_close = os.close
    written: list[int] = []

    def full_disk(fd: int, _payload: bytes) -> None:
        written.append(fd)
        raise OSError(errno.ENOSPC, "injected")

    def failing_close(fd: int) -> None:
        real_close(fd)
        if fd in written:
            written.remove(fd)
            raise OSError(errno.EIO, "injected")

    monkeypatch.setattr(secret_rotation, "_write_all", full_disk)
    monkeypatch.setattr(os, "close", failing_close)
    with pytest.raises(OSError) as raised:
        rotate_secret(keyed)
    assert written == [], "the temporary file's close did not run"
    assert raised.value.errno == errno.ENOSPC
    assert _digests(keyed)["hook.secret"] == before
    assert _temporaries(keyed) == []


def test_a_rotation_removes_a_temporary_key_file_an_interrupted_rotation_left(keyed: Path) -> None:
    coherence = keyed / ".coherence"
    left = coherence / "hook.secret.0123456789abcdef.tmp"
    left.write_bytes(b"0" * 64 + b"\n")
    other = coherence / "hook.secret.notes.tmp"
    other.write_text("kept")
    rotate_secret(keyed)
    assert not left.exists()
    assert other.read_text() == "kept"


def test_a_rotation_syncs_the_key_file_and_then_its_directory(
    keyed: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_flush = secret_rotation._flush_to_disk
    flushed: list[str] = []

    def recording_flush(fd: int) -> None:
        flushed.append("directory" if stat.S_ISDIR(os.fstat(fd).st_mode) else "file")
        real_flush(fd)

    monkeypatch.setattr(secret_rotation, "_flush_to_disk", recording_flush)
    rotate_secret(keyed)
    assert flushed == ["file", "directory"]


def test_a_workspace_without_a_key_gets_one(workspace: Path) -> None:
    (workspace / ".coherence").mkdir(mode=0o700)
    rotate_secret(workspace)
    path = workspace / ".coherence" / "hook.secret"
    assert KEY_SHAPE.fullmatch(path.read_bytes()) is not None
    assert stat.S_IMODE(os.lstat(path).st_mode) == 0o600


# ----------------------------------------------------------------------
# What the next coordinator accepts
# ----------------------------------------------------------------------


def test_after_a_rotation_the_next_coordinator_refuses_the_old_key(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    assert ensure_coordinator(workspace, config=fast_cfg) > 0
    try:
        old_key = load_secret(workspace)
    finally:
        stop_coordinator(workspace)

    rotate_secret(workspace)
    new_key = load_secret(workspace)
    keys_differ = old_key is not None and new_key is not None and new_key != old_key
    assert keys_differ, "the rotation left the old key in place"

    port = ensure_coordinator(workspace, config=fast_cfg)
    assert port > 0
    try:
        # Each status is bound first: a failing assert on the call itself
        # would print the key it was called with.
        old_status = _request(port, old_key)[0]
        assert old_status == 401
        status, body = _request(port, new_key)
        assert status == 200
        assert body["auth_401_total"] == 1
    finally:
        stop_coordinator(workspace)


def test_a_start_after_a_rotation_reuses_the_rotated_key(keyed: Path, fast_cfg: LifecycleConfig) -> None:
    rotate_secret(keyed)
    rotated = _digests(keyed)["hook.secret"]
    rotated_key = load_secret(keyed)
    assert ensure_coordinator(keyed, config=fast_cfg) > 0
    try:
        assert _digests(keyed)["hook.secret"] == rotated
        reused = ensure_secret(keyed) == rotated_key
        assert reused, "a start replaced the rotated key"
    finally:
        stop_coordinator(keyed)


# ----------------------------------------------------------------------
# Refusals
# ----------------------------------------------------------------------


def test_a_rotation_refuses_while_a_coordinator_in_this_process_serves(
    workspace: Path, fast_cfg: LifecycleConfig
) -> None:
    assert ensure_coordinator(workspace, config=fast_cfg) > 0
    try:
        refusal = _refused(workspace)
    finally:
        stop_coordinator(workspace)
    assert refusal.cause == ROTATION_CAUSE_COORDINATOR_RUNNING
    assert "stop_coordinator" in refusal.detail


def test_a_rotation_refuses_while_another_process_holds_the_lock(
    keyed: Path, children: list[subprocess.Popen[str]]
) -> None:
    pid_file = keyed / ".coherence" / "server.pid"
    holder = _start(children, _LOCK_HOLDER, str(pid_file), "{pid}\n40999\n")
    started = time.monotonic()
    refusal = _refused(keyed)
    waited = time.monotonic() - started
    assert refusal.cause == ROTATION_CAUSE_COORDINATOR_RUNNING
    assert f"pid {holder.pid}, port 40999" in refusal.detail
    assert f"ps -p {holder.pid} -o command=" in refusal.detail
    assert "--prepare-for-migration" in refusal.detail
    assert secret_rotation.LOCK_BUDGET_SEC <= waited < secret_rotation.LOCK_BUDGET_SEC + 2.0


@pytest.mark.parametrize("contents", ["", "{pid}\n40999\n"], ids=["starting", "serving"])
def test_a_rotation_names_a_stop_that_runs_for_a_root_with_a_space(
    tmp_path: Path, children: list[subprocess.Popen[str]], contents: str
) -> None:
    workspace = tmp_path / "work space"
    workspace.mkdir()
    ensure_secret(workspace)
    _start(children, _LOCK_HOLDER, str(workspace / ".coherence" / "server.pid"), contents)
    refusal = _refused(workspace)
    assert refusal.cause == ROTATION_CAUSE_COORDINATOR_RUNNING
    assert ("starting or stopping" in refusal.detail) == (contents == "")
    stop = next(part for part in refusal.detail.split("`") if part.startswith("agent-coherence-coordinator"))
    assert shlex.split(stop) == ["agent-coherence-coordinator", "--root", str(workspace), "--prepare-for-migration"]


def test_a_rotation_names_a_locked_node_coordinator_and_its_stop(
    keyed: Path, children: list[subprocess.Popen[str]]
) -> None:
    pid_file = keyed / ".coherence" / "server.pid"
    holder = _start(children, _LOCK_HOLDER, str(pid_file), "{pid}\n40999\nbackend=node\n")
    refusal = _refused(keyed)
    assert refusal.cause == ROTATION_CAUSE_NODE_COORDINATOR_RUNNING
    assert f"ps -p {holder.pid} -o command=" in refusal.detail
    assert f"kill {holder.pid}" in refusal.detail
    assert "--prepare-for-migration" not in refusal.detail


def test_a_rotation_refuses_an_unlocked_node_coordinator_pid_and_says_how_to_check_it(
    keyed: Path, children: list[subprocess.Popen[str]]
) -> None:
    # The live pid is a plain process, not a Node coordinator: the refusal
    # must not tell anyone to kill it without checking first.
    sleeper = _start(children, _SLEEPER)
    (keyed / ".coherence" / "server.pid").write_text(f"{sleeper.pid}\n40999\nbackend=node\n")
    refusal = _refused(keyed)
    assert refusal.cause == ROTATION_CAUSE_NODE_COORDINATOR_RUNNING
    check = refusal.detail.index(f"If `ps -p {sleeper.pid} -o command=`")
    assert check < refusal.detail.index(f"kill {sleeper.pid}")
    assert "stopped uncleanly" in refusal.detail
    assert "--prepare-for-migration" not in refusal.detail


def test_a_rotation_refuses_while_a_process_holds_the_store_writer_lock(
    keyed: Path, children: list[subprocess.Popen[str]]
) -> None:
    # A coordinator whose server.pid was removed while it ran keeps the store.
    _start(children, _LOCK_HOLDER, str(writer_lock_path(keyed / ".coherence" / "state.db")))
    refusal = _refused(keyed)
    assert refusal.cause == ROTATION_CAUSE_COORDINATOR_RUNNING
    assert "state.db" in refusal.detail


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads a file of mode 000")
def test_a_rotation_refuses_when_it_cannot_tell_whether_the_store_writer_lock_is_held(keyed: Path) -> None:
    lock_file = writer_lock_path(keyed / ".coherence" / "state.db")
    lock_file.touch(mode=0o000)
    try:
        assert store_writer_lock_held(keyed) is None
        refusal = _refused(keyed)
    finally:
        lock_file.chmod(0o600)
    assert refusal.cause == ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE
    assert "cannot tell" in refusal.detail


@pytest.mark.parametrize(
    "contents", [b"not a pid\n40999\n", b"0\n40999\nbackend=node\n", b"1\n" * 3000], ids=["text", "zero", "oversized"]
)
def test_a_rotation_refuses_a_server_pid_that_does_not_read_as_a_coordinators(keyed: Path, contents: bytes) -> None:
    (keyed / ".coherence" / "server.pid").write_bytes(contents)
    refusal = _refused(keyed)
    assert refusal.cause == ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE
    assert "empty it" in refusal.detail


def test_a_rotation_refuses_a_workspace_with_no_state_directory(workspace: Path) -> None:
    with pytest.raises(SecretRotationRefused) as refused:
        rotate_secret(workspace)
    assert refused.value.cause == ROTATION_CAUSE_NO_WORKSPACE_STATE
    assert not os.path.lexists(workspace / ".coherence")


@pytest.mark.parametrize("linked", [".coherence", ".coherence/hook.secret"])
def test_a_rotation_refuses_a_linked_state_entry(tmp_path: Path, linked: str) -> None:
    workspace, other = tmp_path / "ws", tmp_path / "other"
    workspace.mkdir()
    ensure_secret(other)
    if linked == ".coherence/hook.secret":
        (workspace / ".coherence").mkdir(mode=0o700)
    target = other / linked
    (workspace / linked).symlink_to(target)
    before = _digests(other)
    with pytest.raises(CoherenceDirRefused):
        rotate_secret(workspace)
    assert os.readlink(workspace / linked) == str(target)
    assert _digests(other) == before


def test_a_rotation_refuses_on_a_platform_without_flock(keyed: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(secret_rotation, "fcntl", None)
    assert _refused(keyed).cause == ROTATION_CAUSE_UNSUPPORTED_PLATFORM


def test_a_rotation_refuses_on_a_platform_without_o_nofollow(keyed: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delattr(os, "O_NOFOLLOW")
    assert _refused(keyed).cause == ROTATION_CAUSE_UNSUPPORTED_PLATFORM


def _no_lock_support(*_args: object) -> None:
    raise OSError(errno.ENOLCK, "no locks available")


def _unreadable(*_args: object) -> bytes:
    raise OSError(errno.EIO, "injected")


@pytest.mark.parametrize(
    ("target", "name", "replacement", "says"),
    [
        (fcntl, "flock", _no_lock_support, "cannot be locked"),
        (secret_rotation, "_open_pidfile", lambda _path: None, "cannot be opened"),
        (os, "pread", _unreadable, "cannot be read"),
    ],
    ids=["lock-error", "open-error", "read-error"],
)
def test_a_rotation_refuses_when_the_workspace_lock_or_server_pid_cannot_be_used(
    keyed: Path, monkeypatch: pytest.MonkeyPatch, target: object, name: str, replacement: object, says: str
) -> None:
    monkeypatch.setattr(target, name, replacement)
    refusal = _refused(keyed)
    assert refusal.cause == ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE
    assert says in refusal.detail


def test_a_rotation_refuses_when_server_pid_is_replaced_while_it_locks(
    keyed: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pid_file = keyed / ".coherence" / "server.pid"
    real_open = secret_rotation._open_pidfile

    def open_then_replace(path: Path) -> int | None:
        fd = real_open(path)
        os.unlink(path)
        path.write_text("")
        return fd

    monkeypatch.setattr(secret_rotation, "_open_pidfile", open_then_replace)
    before = _digests(keyed)["hook.secret"]
    with pytest.raises(SecretRotationRefused) as refused:
        rotate_secret(keyed)
    assert refused.value.cause == ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE
    assert _digests(keyed)["hook.secret"] == before
    assert pid_file.read_bytes() == b""


def _replace(pid_file: Path) -> None:
    """What a start sees after ``server.pid`` is removed: a new file, a new inode."""
    os.unlink(pid_file)
    pid_file.write_text("")


def test_a_rotation_refuses_and_keeps_the_old_key_when_server_pid_is_replaced_while_it_writes(
    keyed: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A coordinator can lock the replacement and read the old key before the
    # rename, so the rotation must not put the new key in place.
    pid_file = keyed / ".coherence" / "server.pid"
    real_write_all = secret_rotation._write_all

    def replace_then_write(fd: int, payload: bytes) -> None:
        _replace(pid_file)
        real_write_all(fd, payload)

    monkeypatch.setattr(secret_rotation, "_write_all", replace_then_write)
    before = _digests(keyed)["hook.secret"]
    with pytest.raises(SecretRotationRefused) as refused:
        rotate_secret(keyed)
    assert refused.value.cause == ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE
    assert "was replaced while the rotation wrote" in refused.value.detail
    assert _digests(keyed)["hook.secret"] == before
    assert _temporaries(keyed) == []


def test_a_rotation_does_not_report_success_when_server_pid_is_replaced_as_it_renames(
    keyed: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pid_file = keyed / ".coherence" / "server.pid"
    real_replace = os.replace

    def replace_pid_file_then_rename(source: object, target: object) -> None:
        _replace(pid_file)
        real_replace(source, target)

    monkeypatch.setattr(os, "replace", replace_pid_file_then_rename)
    before = _digests(keyed)["hook.secret"]
    with pytest.raises(SecretRotationUnconfirmed) as unconfirmed:
        rotate_secret(keyed)
    monkeypatch.undo()
    new_key = (keyed / ".coherence" / "hook.secret").read_bytes()
    key_written = KEY_SHAPE.fullmatch(new_key) is not None and _digests(keyed)["hook.secret"] != before
    assert key_written, "the new key is not in place"
    leaked = new_key.strip().decode() in str(unconfirmed.value)
    assert not leaked, "the error carries the key"
    assert str(pid_file) in unconfirmed.value.detail
    assert _temporaries(keyed) == []
    assert pickle.loads(pickle.dumps(unconfirmed.value)).detail == unconfirmed.value.detail


def _rewrite_in_place(pid_file: Path, text: str) -> None:
    """What the plugin's Node coordinator does when it runs without the lock:
    truncate ``server.pid`` and write its lines on the same inode, taking no
    lock."""
    fd = os.open(pid_file, os.O_WRONLY | os.O_NOFOLLOW)
    try:
        os.ftruncate(fd, 0)
        os.write(fd, text.encode())
        os.fsync(fd)
    finally:
        os.close(fd)


def _inode(path: Path) -> tuple[int, int]:
    st = path.stat()
    return (st.st_dev, st.st_ino)


@pytest.mark.parametrize(
    ("lines", "cause", "says"),
    [
        ("{pid}\n40999\nbackend=node\n", ROTATION_CAUSE_NODE_COORDINATOR_RUNNING, "kill {pid}"),
        ("{pid}\n40999\n", ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE, "was written while the rotation held"),
        ("not a pid file\n", ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE, "was written while the rotation held"),
        ("0\n40999\nbackend=node\n", ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE, "was written while the rotation held"),
    ],
    ids=["node", "python-lines", "garbage", "zero"],
)
def test_a_rotation_refuses_and_keeps_the_old_key_when_server_pid_is_written_while_it_writes(
    keyed: Path, monkeypatch: pytest.MonkeyPatch, lines: str, cause: str, says: str
) -> None:
    # A coordinator that runs without the lock can read the old key and then
    # publish on the very inode the rotation locked, so the inode check alone
    # passes; the content it wrote is what gives it away.
    pid_file = keyed / ".coherence" / "server.pid"
    pid = _dead_pid()
    real_write_all = secret_rotation._write_all

    def publish_then_write(fd: int, payload: bytes) -> None:
        _rewrite_in_place(pid_file, lines.replace("{pid}", str(pid)))
        real_write_all(fd, payload)

    pid_file.write_text("")
    inode = _inode(pid_file)
    monkeypatch.setattr(secret_rotation, "_write_all", publish_then_write)
    before = _digests(keyed)["hook.secret"]
    with pytest.raises(SecretRotationRefused) as refused:
        rotate_secret(keyed)
    assert refused.value.cause == cause
    assert says.replace("{pid}", str(pid)) in refused.value.detail
    assert _digests(keyed)["hook.secret"] == before
    assert _temporaries(keyed) == []
    assert _inode(pid_file) == inode


def test_a_rotation_refuses_and_keeps_the_old_key_when_server_pid_cannot_be_read_before_the_rename(
    keyed: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_pread = os.pread
    staged: list[bool] = []
    real_write_all = secret_rotation._write_all

    def write_then_arm(fd: int, payload: bytes) -> None:
        real_write_all(fd, payload)
        staged.append(True)

    def pread_failing_once_staged(fd: int, length: int, offset: int) -> bytes:
        if staged:
            raise OSError(errno.EIO, "injected")
        return real_pread(fd, length, offset)

    monkeypatch.setattr(secret_rotation, "_write_all", write_then_arm)
    monkeypatch.setattr(os, "pread", pread_failing_once_staged)
    before = _digests(keyed)["hook.secret"]
    with pytest.raises(SecretRotationRefused) as refused:
        rotate_secret(keyed)
    assert refused.value.cause == ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE
    assert "cannot be read" in refused.value.detail
    assert _digests(keyed)["hook.secret"] == before
    assert _temporaries(keyed) == []


@pytest.mark.parametrize("left", ["", "{dead}\n40998\n"], ids=["empty", "dead-coordinator-lines"])
def test_a_rotation_refuses_and_keeps_the_old_key_when_server_pid_is_written_before_it_is_emptied(
    keyed: Path, monkeypatch: pytest.MonkeyPatch, left: str
) -> None:
    # A coordinator that runs without the lock can publish after the serving
    # check has read server.pid. Emptying the file then would erase the only
    # sign of it, so the rotation reads it again first.
    pid_file = keyed / ".coherence" / "server.pid"
    pid = _dead_pid()
    published = f"{pid}\n40999\nbackend=node\n"
    real_check = secret_rotation.store_writer_lock_held

    def publish_then_check(root: Path) -> bool | None:
        _rewrite_in_place(pid_file, published)
        return real_check(root)

    real_stage = secret_rotation._stage_new_key
    staged: list[bool] = []

    def recording_stage(coherence_dir: Path) -> Path:
        staged.append(True)
        return real_stage(coherence_dir)

    pid_file.write_text(left.replace("{dead}", str(_dead_pid())))
    inode = _inode(pid_file)
    monkeypatch.setattr(secret_rotation, "store_writer_lock_held", publish_then_check)
    monkeypatch.setattr(secret_rotation, "_stage_new_key", recording_stage)
    before = _digests(keyed)["hook.secret"]
    with pytest.raises(SecretRotationRefused) as refused:
        rotate_secret(keyed)
    assert refused.value.cause == ROTATION_CAUSE_NODE_COORDINATOR_RUNNING
    assert f"kill {pid}" in refused.value.detail
    assert _digests(keyed)["hook.secret"] == before
    assert pid_file.read_text() == published
    assert _inode(pid_file) == inode
    assert staged == [], "the refusal came after a new key was staged"
    assert _temporaries(keyed) == []


def test_a_rotation_leaves_an_empty_server_pid_alone_so_a_later_write_is_still_seen(
    keyed: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A write that lands just after the rotation's read and before it would
    # empty the file survives only if the rotation does not empty a file that
    # is already empty.
    pid_file = keyed / ".coherence" / "server.pid"
    pid = _dead_pid()
    real_written_since = secret_rotation._written_since
    reads: list[bool] = []

    def read_then_publish(lock_fd: int, seen: bytes) -> object:
        written = real_written_since(lock_fd, seen)
        if not reads:
            _rewrite_in_place(pid_file, f"{pid}\n40999\nbackend=node\n")
        reads.append(True)
        return written

    pid_file.write_text("")
    monkeypatch.setattr(secret_rotation, "_written_since", read_then_publish)
    before = _digests(keyed)["hook.secret"]
    with pytest.raises(SecretRotationRefused) as refused:
        rotate_secret(keyed)
    assert refused.value.cause == ROTATION_CAUSE_NODE_COORDINATOR_RUNNING
    assert _digests(keyed)["hook.secret"] == before
    assert _temporaries(keyed) == []


def _unconfirmed_with_the_new_key(keyed: Path) -> SecretRotationUnconfirmed:
    before = _digests(keyed)["hook.secret"]
    with pytest.raises(SecretRotationUnconfirmed) as unconfirmed:
        rotate_secret(keyed)
    new_key = (keyed / ".coherence" / "hook.secret").read_bytes()
    key_written = KEY_SHAPE.fullmatch(new_key) is not None and _digests(keyed)["hook.secret"] != before
    assert key_written, "the new key is not in place"
    leaked = new_key.strip().decode() in str(unconfirmed.value)
    assert not leaked, "the error carries the key"
    assert _temporaries(keyed) == []
    return unconfirmed.value


@pytest.mark.parametrize(
    ("lines", "names_pid"),
    [("{pid}\n40999\nbackend=node\n", True), ("not a pid file\n", False)],
    ids=["node", "garbage"],
)
def test_a_rotation_does_not_report_success_when_server_pid_is_written_after_the_rename(
    keyed: Path, monkeypatch: pytest.MonkeyPatch, lines: str, names_pid: bool
) -> None:
    pid_file = keyed / ".coherence" / "server.pid"
    pid = _dead_pid()
    real_sync = secret_rotation._sync_after_rename

    def sync_then_publish(coherence_dir: Path) -> None:
        real_sync(coherence_dir)
        _rewrite_in_place(pid_file, lines.replace("{pid}", str(pid)))

    pid_file.write_text("")
    inode = _inode(pid_file)
    monkeypatch.setattr(secret_rotation, "_sync_after_rename", sync_then_publish)
    unconfirmed = _unconfirmed_with_the_new_key(keyed)
    assert "while the rotation held the workspace lock" in unconfirmed.detail
    assert ("(pid " in unconfirmed.detail) == names_pid
    assert (f"(pid {pid})" in unconfirmed.detail) == names_pid
    assert _inode(pid_file) == inode


def test_a_rotation_does_not_report_success_when_server_pid_cannot_be_read_after_the_rename(
    keyed: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_pread = os.pread
    renamed: list[bool] = []
    real_sync = secret_rotation._sync_after_rename

    def sync_then_arm(coherence_dir: Path) -> None:
        real_sync(coherence_dir)
        renamed.append(True)

    def pread_failing_once_renamed(fd: int, length: int, offset: int) -> bytes:
        if renamed:
            raise OSError(errno.EIO, "injected")
        return real_pread(fd, length, offset)

    monkeypatch.setattr(secret_rotation, "_sync_after_rename", sync_then_arm)
    monkeypatch.setattr(os, "pread", pread_failing_once_renamed)
    unconfirmed = _unconfirmed_with_the_new_key(keyed)
    assert "cannot be read after the rename" in unconfirmed.detail


# ----------------------------------------------------------------------
# The workspace lock
# ----------------------------------------------------------------------


def test_a_rotation_waits_out_a_brief_shared_probe(keyed: Path) -> None:
    pid_file = keyed / ".coherence" / "server.pid"
    fd = os.open(pid_file, os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(fd, fcntl.LOCK_SH)
    release = threading.Timer(0.2, lambda: (fcntl.flock(fd, fcntl.LOCK_UN), os.close(fd)))
    release.start()
    before = _digests(keyed)["hook.secret"]
    try:
        rotate_secret(keyed)
    finally:
        release.join()
    assert _digests(keyed)["hook.secret"] != before


def test_while_it_writes_the_rotation_holds_the_lock_and_server_pid_names_no_port(
    keyed: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pid_file = keyed / ".coherence" / "server.pid"
    pid_file.write_text(f"{_dead_pid()}\n40999\n")
    seen: dict[str, object] = {}
    real_write = secret_rotation._stage_new_key

    def observing_write(coherence_dir: Path) -> Path:
        fd = os.open(pid_file, os.O_RDONLY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            seen["contended"] = False
        except OSError:
            seen["contended"] = True
        finally:
            os.close(fd)
        seen["server.pid"] = pid_file.read_bytes()
        return real_write(coherence_dir)

    monkeypatch.setattr(secret_rotation, "_stage_new_key", observing_write)
    rotate_secret(keyed)
    assert seen == {"contended": True, "server.pid": b""}


@pytest.mark.parametrize("backend_line", ["", "backend=node\n"])
def test_a_rotation_empties_a_server_pid_a_dead_coordinator_left(keyed: Path, backend_line: str) -> None:
    pid_file = keyed / ".coherence" / "server.pid"
    pid_file.write_text(f"{_dead_pid()}\n40999\n{backend_line}")
    before = _digests(keyed)["hook.secret"]
    rotate_secret(keyed)
    assert pid_file.read_bytes() == b""
    assert _digests(keyed)["hook.secret"] != before


# ----------------------------------------------------------------------
# No key in any message
# ----------------------------------------------------------------------


def test_no_log_record_or_refusal_carries_a_key(
    keyed: Path, children: list[subprocess.Popen[str]], caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger="ccs")
    old_key = load_secret(keyed)
    rotate_secret(keyed)
    new_key = load_secret(keyed)
    _start(children, _LOCK_HOLDER, str(keyed / ".coherence" / "server.pid"), "{pid}\n40999\n")
    refusal = _refused(keyed)
    texts = [record.getMessage() for record in caplog.records] + [str(refusal), refusal.detail]
    leaked = any(key and key in text for text in texts for key in (old_key, new_key))
    assert not leaked, "a key appears in a log record or a refusal"


def test_the_refusal_pickles_whole_and_rejects_an_unknown_cause() -> None:
    refusal = SecretRotationRefused(ROTATION_CAUSE_COORDINATOR_RUNNING, "detail")
    back = pickle.loads(pickle.dumps(refusal))
    assert type(back) is SecretRotationRefused
    assert (back.cause, back.detail, str(back)) == (refusal.cause, refusal.detail, str(refusal))
    with pytest.raises(ValueError, match="unknown secret rotation refusal cause"):
        SecretRotationRefused("elsewhere", "detail")
