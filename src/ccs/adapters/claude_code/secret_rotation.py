# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Rotate a workspace's access key, ``.coherence/hook.secret``.

Every client sends this key as its bearer, and a coordinator reads it once,
when it starts. :func:`rotate_secret` writes a new key while no coordinator
serves the workspace, so the next coordinator to start accepts only the new
key. It never stops, restarts or signals a coordinator: while one serves, it
refuses with :class:`~ccs.core.exceptions.SecretRotationRefused`, naming the
step that stops it.

The write happens under the workspace lock, the exclusive ``flock`` on
``.coherence/server.pid`` that a coordinator takes before it reads the key,
so no coordinator that takes the lock can start between the check and the
write. ``server.pid`` is emptied under the lock, so no client dials a port a
stopped coordinator left in it. A ``server.pid`` replaced or removed meanwhile
no longer excludes a start, and a coordinator that runs without the lock
writes its lines into the very file the rotation locked. So on each side of
the rename the rotation checks that ``server.pid`` is still that file and
still empty: before the rename, it refuses; after it, it raises
:class:`~ccs.core.exceptions.SecretRotationUnconfirmed`. Before emptying
``server.pid`` the rotation reads it again: lines a coordinator without the
lock published since the rotation checked that no coordinator serves make it
refuse rather than be erased, and an already empty file is left alone, so the
checks around the rename still see a later write. Two writes by such a
coordinator are not seen: one that lands between that
read and the emptying of lines a stopped coordinator left, and one made only
after the check that follows the rename. The new key goes to a private temporary file
at mode 0600, is synced to disk, and is renamed over ``hook.secret``; the
directory is synced after the rename. A failure before the rename keeps the
old key and tries to remove any temporary file it wrote; the next rotation
that passes its checks removes the temporary key files earlier ones left.
Once the rename returns the new key is in
place, so a failed directory sync or a failed close of ``server.pid`` after
it is logged as a warning, not raised.

Code the host runs during a rotation can still raise out of it, before or
after the rename: a signal handler (``KeyboardInterrupt`` among them), an
audit hook, or the logging setup (a filter, handler or record factory) while
the rotation logs a warning; so can a ``MemoryError`` or ``RecursionError``.
One raised just as the temporary file is created leaves that file for the
next rotation. Once ``server.pid`` is open, the warning about a failed close
of it comes last, so an exception raised from it replaces the one in flight,
:class:`~ccs.core.exceptions.SecretRotationRefused` and
:class:`~ccs.core.exceptions.SecretRotationUnconfirmed` included. A return or
``SecretRotationUnconfirmed`` says the key was replaced, and
``SecretRotationRefused`` or :class:`~ccs.core.exceptions.CoherenceDirRefused`
that it was not; any other exception says neither.
"""

from __future__ import annotations

import contextlib
import logging
import os
import re
import secrets
import shlex
import sys
import time
from pathlib import Path

from ccs.adapters.claude_code.auth import SECRET_BYTES, SECRET_FILENAME
from ccs.adapters.claude_code.coordinator_pin import (
    PID_FILE_MAX_BYTES,
    PID_FILE_NAME,
    PidFileLines,
    lines_of,
    parse_pid_file,
    pid_is_alive,
    read_pid_file,
)
from ccs.adapters.claude_code.lifecycle import _inode_matches, _open_pidfile
from ccs.adapters.claude_code.state_dir import check_coherence_dir
from ccs.adapters.claude_code.store_check import store_writer_lock_held
from ccs.coordinator.sqlite_registry import LOCK_CONTENDED_ERRNOS
from ccs.core.exceptions import (
    ROTATION_CAUSE_COORDINATOR_RUNNING,
    ROTATION_CAUSE_NO_WORKSPACE_STATE,
    ROTATION_CAUSE_NODE_COORDINATOR_RUNNING,
    ROTATION_CAUSE_UNSUPPORTED_PLATFORM,
    ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE,
    SecretRotationRefused,
    SecretRotationUnconfirmed,
)

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows has no flock
    fcntl = None  # type: ignore[assignment]

#: How long a rotation keeps trying for the workspace lock. Clients probe the
#: lock with a brief shared hold, so one contended attempt may be a probe
#: rather than a coordinator; a coordinator holds it for as long as it runs.
LOCK_BUDGET_SEC = 1.0
_LOCK_RETRY_INTERVAL_SEC = 0.02

#: The name a rotation gives its temporary key file. Only a rotation creates
#: it, and only while it holds the workspace lock.
_TEMPORARY_KEY_NAME = re.compile(rf"{re.escape(SECRET_FILENAME)}\.[0-9a-f]{{16}}\.tmp")

logger = logging.getLogger(__name__)


def rotate_secret(coordinator_root: Path) -> None:
    """Replace ``coordinator_root``'s ``hook.secret`` with a new random key.

    Run it while no coordinator serves the workspace: the next coordinator to
    start reads the new key and refuses the old one. A missing ``hook.secret``
    gets a key. Neither key appears in any message.

    Raises :class:`~ccs.core.exceptions.SecretRotationRefused` with the old
    key in place; its ``cause`` is one of
    :data:`~ccs.core.exceptions.SECRET_ROTATION_CAUSES`:

    - ``coordinator_running``: the workspace lock stays held and
      ``server.pid`` names this process or does not name the plugin's Node
      coordinator, as while a Python coordinator serves, or while a
      coordinator starts or stops with no Node coordinator's lines in
      ``server.pid``; or a process holds the store's writer lock though
      ``server.pid`` names no running coordinator;
    - ``node_coordinator_running``: ``server.pid`` names the plugin's Node
      coordinator while the lock stays held, or under a live pid while the
      lock is free; or lines naming it were written to ``server.pid`` while
      the rotation held the lock;
    - ``no_workspace_state``: the workspace has no ``.coherence``, so nothing
      has served it;
    - ``workspace_lock_unavailable``: ``server.pid`` cannot be opened, locked
      or read, or does not read as a coordinator's pid file; it was replaced,
      emptied, or written with lines that do not name the plugin's Node
      coordinator while the rotation held the lock; or the rotation cannot
      tell whether a process holds the store's writer lock;
    - ``unsupported_platform``: the platform has no ``flock``.

    A ``.coherence`` the state check refuses raises
    :class:`~ccs.core.exceptions.CoherenceDirRefused`, and a failed write
    raises ``OSError``; both leave the old key in place. Raises
    :class:`~ccs.core.exceptions.SecretRotationUnconfirmed`, with the new key
    in place, when the check after the rename finds that ``server.pid`` is no
    longer the empty file the rotation locked, or cannot read it.
    """
    root = Path(coordinator_root)
    if fcntl is None or not hasattr(os, "O_NOFOLLOW"):
        raise SecretRotationRefused(
            ROTATION_CAUSE_UNSUPPORTED_PLATFORM,
            "this platform has no flock, so a rotation cannot keep a coordinator from starting while it writes",
        )
    check_coherence_dir(root)
    coherence_dir = root / ".coherence"
    if not coherence_dir.is_dir():
        raise SecretRotationRefused(
            ROTATION_CAUSE_NO_WORKSPACE_STATE,
            f"{coherence_dir} does not exist; a coordinator start creates it and its key",
        )
    pid_file = coherence_dir / PID_FILE_NAME
    fd = _open_pidfile(pid_file)
    if fd is None:
        raise SecretRotationRefused(ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE, f"{pid_file} cannot be opened")
    try:
        _lock_or_refuse(fd, root, pid_file)
        seen = _refuse_while_serving(fd, root, pid_file)
        _empty_pid_file(fd, pid_file, seen)
        _remove_temporary_keys(coherence_dir)
        _install_new_key(coherence_dir, fd, pid_file)
    finally:
        with contextlib.suppress(OSError):
            fcntl.flock(fd, fcntl.LOCK_UN)
        _close_pid_file(fd, pid_file)


def _close_pid_file(fd: int, pid_file: Path) -> None:
    """Runs last once ``server.pid`` is open: after a success, a refusal, a
    failed write or :class:`~ccs.core.exceptions.SecretRotationUnconfirmed`. So a failed close
    is logged rather than raised: raising would report a rotation that happened
    as failed, or replace the error that says what happened. A logging filter
    or handler that raises out of the warning still replaces that error."""
    try:
        os.close(fd)
    except OSError as exc:
        logger.warning("rotate-secret: closing %s failed (%s)", pid_file, exc.strerror or exc)


def _lock_or_refuse(fd: int, root: Path, pid_file: Path) -> None:
    deadline = time.monotonic() + LOCK_BUDGET_SEC
    while True:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            break
        except OSError as exc:
            if exc.errno not in LOCK_CONTENDED_ERRNOS:
                raise SecretRotationRefused(
                    ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE, f"{pid_file} cannot be locked: {exc.strerror}"
                ) from exc
        if time.monotonic() >= deadline:
            raise _holder_refusal(root, pid_file)
        time.sleep(_LOCK_RETRY_INTERVAL_SEC)
    if not _inode_matches(fd, pid_file):
        raise SecretRotationRefused(
            ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE,
            f"{pid_file} was replaced while the rotation took its lock; rotate again",
        )


def _refuse_while_serving(fd: int, root: Path, pid_file: Path) -> bytes:
    """Under the lock: refuse when a coordinator that takes no lock still
    serves, as the plugin's Node coordinator does off macOS when neither of
    its flock helpers takes the lock for it, or when a process holds the SQLite store's writer lock, as a
    coordinator whose ``server.pid`` was removed while it ran still does. A
    store in Postgres takes no writer lock, so such a coordinator is not seen
    there. A check that cannot tell refuses too. Returns what ``server.pid``
    held."""
    data, lines = _locked_pid_lines(fd, pid_file)
    if lines.backend is not None and lines.pid is not None and pid_is_alive(lines.pid):
        refusal = _unlocked_node_refusal(pid_file, lines.pid)
        raise SecretRotationRefused(ROTATION_CAUSE_NODE_COORDINATOR_RUNNING, refusal)
    store_held = store_writer_lock_held(root)
    if store_held is None:
        raise SecretRotationRefused(ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE, _store_unreadable_refusal(root))
    if store_held:
        raise SecretRotationRefused(ROTATION_CAUSE_COORDINATOR_RUNNING, _held_store_refusal(root, pid_file))
    return data


def _locked_pid_lines(fd: int, pid_file: Path) -> tuple[bytes, PidFileLines]:
    """``server.pid`` as read through the locked ``fd``. Empty, or the lines a
    coordinator writes; anything else may name a coordinator this cannot see,
    so it refuses."""
    try:
        data = os.pread(fd, PID_FILE_MAX_BYTES + 1, 0)
    except OSError as exc:
        raise SecretRotationRefused(
            ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE, f"{pid_file} cannot be read: {exc.strerror}"
        ) from exc
    lines = parse_pid_file(data.decode("utf-8", errors="replace"))
    if len(data) > PID_FILE_MAX_BYTES or (data.strip() and lines.pid is None):
        raise SecretRotationRefused(
            ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE,
            f"{pid_file} does not read as a coordinator's pid file, so the rotation cannot tell whether it "
            "names one that still serves. Once no coordinator serves this workspace, empty it, then rotate again",
        )
    return data, lines


def _empty_pid_file(fd: int, pid_file: Path, seen: bytes) -> None:
    """Empty ``server.pid`` so no client dials a port a stopped coordinator
    left in it. A coordinator that runs without the lock writes its lines into
    this same file, and emptying them would hide it from the checks around the
    rename. So the file is read again first: a change since the serving check
    refuses, and a file that is still empty is left alone. Only the lines a
    stopped coordinator left are emptied, and a write that lands between that
    read and the truncate is lost."""
    _refuse_if_written(fd, pid_file, seen)
    if seen:
        os.ftruncate(fd, 0)


def _holder_refusal(root: Path, pid_file: Path) -> SecretRotationRefused:
    lines = lines_of(read_pid_file(pid_file.parent))
    if lines.pid == os.getpid():
        return SecretRotationRefused(ROTATION_CAUSE_COORDINATOR_RUNNING, _this_process_refusal(root, pid_file))
    if lines.backend is not None and lines.pid is not None:
        return SecretRotationRefused(ROTATION_CAUSE_NODE_COORDINATOR_RUNNING, _node_refusal(pid_file, lines.pid))
    return SecretRotationRefused(ROTATION_CAUSE_COORDINATOR_RUNNING, _python_refusal(root, pid_file, lines))


def _this_process_refusal(root: Path, pid_file: Path) -> str:
    return (
        f"a coordinator running in this process holds {pid_file} and serves {root}; "
        f"stop it with stop_coordinator({str(root)!r}), then rotate again"
    )


def _python_refusal(root: Path, pid_file: Path, lines: PidFileLines) -> str:
    stop = f"agent-coherence-coordinator --root {shlex.quote(str(root))} --prepare-for-migration"
    if lines.pid is None:
        return (
            f"a coordinator that is starting or stopping holds {pid_file}; wait for it, or stop it with "
            f"`{stop}`, then rotate again"
        )
    where = f"pid {lines.pid}" if lines.port is None else f"pid {lines.pid}, port {lines.port}"
    return (
        f"a coordinator holds {pid_file} and serves this workspace ({where}). "
        f"If `ps -p {lines.pid} -o command=` shows `-m ccs.cli.coherence_coordinator`, stop it with "
        f"`{stop}`; if it shows another program, "
        "that program runs the coordinator in its own process: close it. Then rotate again"
    )


def _node_refusal(pid_file: Path, pid: int) -> str:
    return (
        f"{pid_file} names the plugin's Node coordinator (pid {pid}), which holds it and serves this workspace. "
        f"If `ps -p {pid} -o command=` shows its coordinator.js, stop it with `kill {pid}`, then rotate again"
    )


def _unlocked_node_refusal(pid_file: Path, pid: int) -> str:
    return (
        f"{pid_file} names the plugin's Node coordinator (pid {pid}), which runs without the workspace lock. "
        f"If `ps -p {pid} -o command=` shows its coordinator.js, stop it with `kill {pid}`, then rotate again. "
        f"If it shows another program, a Node coordinator that stopped uncleanly left {pid_file} and pid {pid} "
        f"was reused: empty {pid_file}, then rotate again"
    )


def _store_unreadable_refusal(root: Path) -> str:
    return (
        f"cannot tell whether a process holds the writer lock of {_store_file(root)}; "
        "check that this user can read .coherence, then rotate again"
    )


def _held_store_refusal(root: Path, pid_file: Path) -> str:
    return (
        f"a process holds the writer lock of {_store_file(root)} though {pid_file} names no "
        "running coordinator: a coordinator whose server.pid was removed while it ran may still serve the old "
        "key. Stop every coordinator for this workspace, then rotate again"
    )


def _store_file(root: Path) -> Path:
    return root / ".coherence" / "state.db"


def _remove_temporary_keys(coherence_dir: Path) -> None:
    """Remove the temporary key files an earlier rotation left behind, killed
    before its rename or unable to remove its own; under the workspace lock no
    other rotation is writing one."""
    with os.scandir(coherence_dir) as entries:
        leftovers = [
            entry.path
            for entry in entries
            if _TEMPORARY_KEY_NAME.fullmatch(entry.name) and entry.is_file(follow_symlinks=False)
        ]
    for path in leftovers:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(path)


def _install_new_key(coherence_dir: Path, lock_fd: int, pid_file: Path) -> None:
    """Rename a new key over ``hook.secret`` while ``server.pid`` is still the
    empty file the rotation locked. Once it is replaced or removed, the lock
    excludes no start: a coordinator can lock the new file and read the old
    key. Once something is written to it, a coordinator that runs without the
    lock has published in it. Before the rename either refuses with the old key
    in place; after it the rotation cannot tell whether such a coordinator read
    the old key, so it raises rather than report success."""
    key_file = coherence_dir / SECRET_FILENAME
    temporary = _stage_new_key(coherence_dir)
    try:
        if not _inode_matches(lock_fd, pid_file):
            raise SecretRotationRefused(
                ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE,
                f"{pid_file} was replaced while the rotation wrote the new key, so a coordinator may have "
                "started; the old key stays. Rotate again",
            )
        _refuse_if_written(lock_fd, pid_file, b"")
        os.replace(temporary, key_file)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(temporary)
        raise
    _sync_after_rename(coherence_dir)
    if not _inode_matches(lock_fd, pid_file):
        raise SecretRotationUnconfirmed(
            f"wrote a new key to {key_file}, but {pid_file} was replaced while the rotation ran, so a "
            "coordinator that started meanwhile may still accept the old key. Stop every coordinator for this "
            "workspace, then start one"
        )
    _unconfirmed_if_written(lock_fd, pid_file, key_file)


def _written_since(lock_fd: int, seen: bytes) -> PidFileLines | None:
    """``server.pid`` read through the locked ``lock_fd``: None while it still
    holds ``seen``, what the rotation last read or left there. No coordinator
    that takes the lock can write it while the rotation holds the lock, so a
    change comes from one that runs without it. A failed read raises
    ``OSError``."""
    data = os.pread(lock_fd, PID_FILE_MAX_BYTES + 1, 0)
    return None if data == seen else parse_pid_file(data.decode("utf-8", errors="replace"))


def _refuse_if_written(lock_fd: int, pid_file: Path, seen: bytes) -> None:
    try:
        written = _written_since(lock_fd, seen)
    except OSError as exc:
        raise SecretRotationRefused(
            ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE, f"{pid_file} cannot be read: {exc.strerror}"
        ) from exc
    if written is None:
        return
    if written.backend is not None and written.pid is not None:
        refusal = _written_node_refusal(pid_file, written.pid)
        raise SecretRotationRefused(ROTATION_CAUSE_NODE_COORDINATOR_RUNNING, refusal)
    raise SecretRotationRefused(
        ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE,
        f"{pid_file} was written while the rotation held the workspace lock, so a coordinator that runs without "
        "the lock may have started and read the old key; the old key stays. Stop every coordinator for this "
        "workspace, then rotate again",
    )


def _written_node_refusal(pid_file: Path, pid: int) -> str:
    return (
        f"the plugin's Node coordinator (pid {pid}) wrote {pid_file} while the rotation held the workspace lock: "
        "it runs without the lock and may have read the old key, so the old key stays. "
        f"If `ps -p {pid} -o command=` shows its coordinator.js, stop it with `kill {pid}`, then rotate again"
    )


def _unconfirmed_if_written(lock_fd: int, pid_file: Path, key_file: Path) -> None:
    try:
        written = _written_since(lock_fd, b"")
    except OSError as exc:
        raise SecretRotationUnconfirmed(
            f"wrote a new key to {key_file}, but {pid_file} cannot be read after the rename ({exc.strerror}), so "
            "the rotation cannot tell whether a coordinator that runs without the workspace lock started "
            "meanwhile with the old key. Stop every coordinator for this workspace, then start one"
        ) from exc
    if written is None:
        return
    who = "a coordinator" if written.pid is None else f"a coordinator (pid {written.pid})"
    raise SecretRotationUnconfirmed(
        f"wrote a new key to {key_file}, but {who} wrote {pid_file} while the rotation held the workspace lock: "
        "it runs without the lock and may still accept the old key. Stop every coordinator for this workspace, "
        "then start one"
    )


def _stage_new_key(coherence_dir: Path) -> Path:
    """Write a new key to a private temporary file, synced to disk, and
    return its path; on a failure once it is open, try to remove it, then
    raise."""
    payload = (secrets.token_hex(SECRET_BYTES) + "\n").encode("ascii")
    temporary = coherence_dir / f"{SECRET_FILENAME}.{secrets.token_hex(8)}.tmp"
    fd = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        try:
            # The umask may have narrowed the mode the open asked for.
            os.fchmod(fd, 0o600)
            _write_all(fd, payload)
            _flush_to_disk(fd)
        except BaseException:
            # The write's own error says why; a failed close must not replace it.
            with contextlib.suppress(OSError):
                os.close(fd)
            raise
        os.close(fd)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(temporary)
        raise
    return temporary


def _sync_after_rename(coherence_dir: Path) -> None:
    """The new key is in place once the rename returns, so a failed sync
    does not report a failed rotation; it says what a power loss could undo."""
    try:
        _sync_directory(coherence_dir)
    except OSError as exc:
        logger.warning(
            "rotate-secret: the new key is in %s, but syncing %s failed (%s); after a power loss the old key "
            "could come back, so rotate again once the volume is healthy",
            coherence_dir / SECRET_FILENAME,
            coherence_dir,
            exc.strerror or exc,
        )


def _write_all(fd: int, payload: bytes) -> None:
    written = 0
    while written < len(payload):
        written += os.write(fd, payload[written:])


def _sync_directory(directory: Path) -> None:
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        _flush_to_disk(fd)
    finally:
        os.close(fd)


def _flush_to_disk(fd: int) -> None:
    """Sync ``fd`` to stable storage. On macOS ``fsync`` leaves the data in
    the drive's cache, so a power loss could bring back a retired key;
    ``F_FULLFSYNC`` flushes it, and a volume that refuses it gets ``fsync``."""
    if sys.platform == "darwin" and _full_fsync(fd):
        return
    os.fsync(fd)


def _full_fsync(fd: int) -> bool:
    try:
        fcntl.fcntl(fd, fcntl.F_FULLFSYNC)
    except OSError:
        return False
    return True
