# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""``agent-coherence-coordinator --serve``: run the workspace's coordinator in
the foreground, for a service manager.

It listens on 127.0.0.1 only and has no idle stop. SIGTERM and SIGINT stop it
as an idle stop does: requests in progress are finished and the workspace lock
is let go. It never joins a coordinator that already runs, since a service that
joined one would end at once and leave nothing running when that one stops.

A start leaves the mark of a served workspace
(:mod:`ccs.adapters.claude_code.service_mark`), so no client starts a
coordinator of its own while the service is down.
"""

from __future__ import annotations

import logging
import os
import shlex
import signal
import socket
import sys
from collections.abc import Iterator
from pathlib import Path
from types import FrameType
from typing import NoReturn

from ccs.adapters.claude_code.auth import EnsureSecretError
from ccs.adapters.claude_code.lifecycle import (
    CoordinatorHandle,
    LifecycleConfig,
    SpawnOutcome,
    ensure_coordinator_handle,
    run_until_stopped,
    stop_coordinator,
)
from ccs.adapters.claude_code.store_check import StoreCheckOutcome, check_store
from ccs.cli._coherence_client import err, escape_nonprintable
from ccs.coordinator.backend_selection import POSTGRES_BACKEND, selected_backend_kind
from ccs.coordinator.sqlite_registry import SchemaVersionError, StoreHeldError
from ccs.core.exceptions import BIND_CAUSE_STORE_UNAVAILABLE, BackendBindRefused, CoherenceDirRefused

logger = logging.getLogger(__name__)

_PROGRAM = "agent-coherence-coordinator"
#: The exit codes of this mode, fixed once released: a unit file names them.
#: REFUSED is the one after which a new start does not help.
STOPPED, FAILED, REFUSED, NOT_NOW = 0, 1, 2, 3

_STOP_SIGNALS = (signal.SIGTERM, signal.SIGINT)
#: What :func:`check_store` says of a store that no start of this release opens.
_UNOPENABLE_STORES = frozenset(
    {StoreCheckOutcome.NEWER, StoreCheckOutcome.FOREIGN, StoreCheckOutcome.UNUSABLE}
)


def run_serve(root: Path, *, quiet: bool) -> int:
    """Serve ``root``'s workspace until a signal or a drain stops it, and
    return this mode's exit code."""
    # os.path: Path.is_dir raises where this user may not look.
    if not os.path.isdir(root):
        return _say(REFUSED, f"{root} is not a directory, or this user may not enter it")
    logging.basicConfig(
        level=logging.INFO, stream=sys.stderr, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    stop = _StopRequest()
    try:
        stop.listen()
        return _serve_or_refuse(root, stop, quiet=quiet)
    except KeyboardInterrupt:
        # Raised once: both signals are ignored from then on. A start it
        # interrupted has undone itself. One attempt is enough even if it
        # raises, since the lock goes with the process.
        stop_coordinator(root)
        return STOPPED


def _serve_or_refuse(root: Path, stop: _StopRequest, *, quiet: bool) -> int:
    try:
        return _serve(root, stop, quiet=quiet)
    except Exception as exc:  # noqa: BLE001 — the boundary: one line and a code, whatever a start raises
        stop.raise_if_made()
        stop_coordinator(root)
        return _refusal(root, exc)


def _serve(root: Path, stop: _StopRequest, *, quiet: bool) -> int:
    handle = ensure_coordinator_handle(root, config=LifecycleConfig(idle_shutdown_sec=0), as_service=True)
    stop.raise_if_made()
    if handle is None:
        closed = _closed_to_this_user(root)
        if closed is not None:
            return _say(REFUSED, _no_rights(closed))
        return _say(NOT_NOW, f"no coordinator could be started for {root}; the warning above says why")
    if handle.outcome is not SpawnOutcome.BOUND:
        return _say(NOT_NOW, _already_served(root, handle))
    if not quiet:
        print(f"port={handle.port}", flush=True)
    _notify_ready()
    run_until_stopped(root)
    return STOPPED


class _StopRequest:
    """SIGTERM or SIGINT, raised as ``KeyboardInterrupt`` in the main thread
    once, and remembered. An exception alone can get lost in a start: a cleanup
    that fails while it passes raises its own in its place."""

    def __init__(self) -> None:
        self._made = False

    def listen(self) -> None:
        """Take both signals. SIGINT is set too: a process started in the
        background can inherit it ignored, and process 1 of a container ignores
        a SIGTERM nobody handles."""
        for stop_signal in _STOP_SIGNALS:
            signal.signal(stop_signal, self._take)

    def raise_if_made(self) -> None:
        if self._made:
            raise KeyboardInterrupt

    def _take(self, _signum: int, _frame: FrameType | None) -> NoReturn:
        self._made = True
        for stop_signal in _STOP_SIGNALS:
            signal.signal(stop_signal, signal.SIG_IGN)
        raise KeyboardInterrupt


def _notify_ready() -> None:
    """Tell the service manager that started this process, if it asked to be
    told, that the coordinator answers (the ``sd_notify`` protocol)."""
    address = os.environ.pop("NOTIFY_SOCKET", "")
    if not address:
        return
    # A leading @ names a socket in the abstract namespace.
    target = f"\0{address[1:]}" if address.startswith("@") else address
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as notify:
            notify.connect(target)
            notify.sendall(b"READY=1")
    except OSError as exc:
        logger.warning("could not tell the service manager that the coordinator is ready: %s", exc)


def _already_served(root: Path, handle: CoordinatorHandle) -> str:
    holder = f"port {handle.port}" if handle.binder_pid is None else f"pid {handle.binder_pid}, port {handle.port}"
    return (
        f"another coordinator serves this workspace ({holder}). Stop it with "
        f"`{_PROGRAM} --root {shlex.quote(str(root))} --prepare-for-migration`, then start the service"
    )


def _closed_to_this_user(root: Path) -> Path | None:
    """What a start needs and this user has no rights to, as after a start or a
    key rotation by another user. Waiting does not change that. On a disk
    mounted read-only nobody has the rights, which can change by itself."""
    lacking = (path for path, rights in _needed(root) if os.path.exists(path) and not os.access(path, rights))
    closed = next(lacking, None)
    if closed is None or os.statvfs(closed).f_flag & os.ST_RDONLY:
        return None
    return closed


def _needed(root: Path) -> Iterator[tuple[Path, int]]:
    """What a start opens or writes in, where it exists, with the rights it needs."""
    state_dir = root / ".coherence"
    if not os.path.isdir(state_dir):
        yield root, os.W_OK | os.X_OK
        return
    yield state_dir, os.R_OK | os.W_OK | os.X_OK
    yield state_dir / "server.pid", os.R_OK | os.W_OK
    yield state_dir / "hook.secret", os.R_OK
    # A state.db from before a move to Postgres stays, and no start opens it.
    if selected_backend_kind() != POSTGRES_BACKEND:
        for name in ("state.db", "state.db-wal", "state.db-shm", "state.db.writer-lock"):
            yield state_dir / name, os.R_OK | os.W_OK


def _no_rights(closed: Path) -> str:
    return (
        f"this user may not use {closed}; check its owner and mode: the service and every client "
        "have to run as the one user that owns the workspace"
    )


def _refusal(root: Path, exc: Exception) -> int:
    """Say on one line why the start failed, and return the code that tells a
    service manager whether to try again."""
    if isinstance(exc, StoreHeldError):
        return _say(NOT_NOW, str(exc))
    if isinstance(exc, BackendBindRefused):
        return _say(NOT_NOW if exc.cause == BIND_CAUSE_STORE_UNAVAILABLE else REFUSED, str(exc))
    if isinstance(exc, (CoherenceDirRefused, SchemaVersionError)):
        return _say(REFUSED, str(exc))
    # Before the key's own error, which takes a key it may not read for an empty one.
    closed = _closed_to_this_user(root)
    if closed is not None:
        return _say(REFUSED, _no_rights(closed))
    if isinstance(exc, EnsureSecretError):
        return _say(REFUSED, str(exc))
    logger.debug("the start failed", exc_info=exc)
    if selected_backend_kind() == POSTGRES_BACKEND:
        # The driver's text can name the host and the login.
        return _say(FAILED, f"the start failed: {type(exc).__name__}")
    store = check_store(root)
    if store.outcome in _UNOPENABLE_STORES:
        return _say(REFUSED, store.message)
    return _say(FAILED, f"the start failed: {type(exc).__name__}: {exc}")


def _say(exit_code: int, message: str) -> int:
    err(f"{_PROGRAM}: {escape_nonprintable(message)}")
    return exit_code
