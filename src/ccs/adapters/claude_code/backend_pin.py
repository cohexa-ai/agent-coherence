# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The workspace's backend pin, its host stamp, and the checks a coordinator
start runs before it builds its registry.

Once a workspace has served from Postgres, ``.coherence/registry-backend.json``
fixes its backend and its tenant. It holds exactly four keys: ``kind``
(``postgres``), ``tenant`` (``ws-`` and a random UUID's hex, minted by the
first Postgres start), ``root`` (the workspace root as the disk spells it) and
``host`` (the host stamp). It is written atomically at mode 0600, and only
once a first Postgres start has passed every check.

The host stamp is the SHA-256 hex of the machine id (``/etc/machine-id`` where
present, else empty) and the hostname. A ``.coherence`` copied to another
root, or to another machine at the same path, carries a pin whose root or
stamp is not this start's; starting there would share the original's live
tenant, so it is refused.

:func:`check_start` runs the checks in order: a state-log sink with Postgres;
the pin's root and stamp, whichever backend is selected; a start without
Postgres on a pinned workspace; and, with Postgres, a running Node coordinator
named in ``server.pid``. Postgres opens no ``state.db``, so without that last
check nothing would stop it serving beside the plugin's Node coordinator.
Every refusal is a :class:`~ccs.core.exceptions.BackendBindRefused` whose line
names a file but none of the pin's contents. A refusal about the pin says to
remove it after draining; none suggests deleting a store.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import secrets
import socket
from dataclasses import asdict, dataclass
from pathlib import Path
from uuid import uuid4

from ccs.adapters.claude_code.coordinator_pin import PID_FILE_NAME, lines_of, pid_is_alive, read_pid_file
from ccs.adapters.claude_code.regular_file import ReadStatus, read_state_file
from ccs.adapters.claude_code.state_dir import check_coherence_dir
from ccs.coordinator.backend_selection import (
    POSTGRES_BACKEND,
    REGISTRY_SCHEMA_ENV,
    REGISTRY_URL_ENV,
    STATE_LOG_REFUSED,
)
from ccs.core.disk_spelling import native_spelling
from ccs.core.exceptions import (
    BIND_CAUSE_BACKEND_PINNED,
    BIND_CAUSE_OTHER_RUNTIME,
    BIND_CAUSE_PIN_UNREADABLE,
    BIND_CAUSE_STATE_LOG,
    BIND_CAUSE_WORKSPACE_MOVED,
    BackendBindRefused,
)

PIN_FILE_NAME = "registry-backend.json"
#: Far above any pin this module writes; a larger file is not one.
PIN_MAX_BYTES = 16384
MACHINE_ID_FILE = Path("/etc/machine-id")

_PIN_KEYS = frozenset({"kind", "tenant", "root", "host"})
# The shape every minted tenant has: the binding refuses some other strings.
_TENANT_SHAPE = re.compile(r"ws-[0-9a-f]{32}")
_TENANT_PREFIX = "ws-"


@dataclass(frozen=True)
class BackendPin:
    """The pin's four fields."""

    kind: str
    tenant: str
    root: str
    host: str


@dataclass(frozen=True)
class HostIdentity:
    """What the host stamp is taken from."""

    machine_id: str
    hostname: str


@dataclass(frozen=True)
class StartPlan:
    """What the start checks allow: the tenant a Postgres start binds under,
    and the pin to write once every later check passed (``None`` when the
    workspace is already pinned, or the start is not on Postgres)."""

    tenant: str | None = None
    pin_to_write: BackendPin | None = None


def pin_path(coordinator_root: Path) -> Path:
    return Path(coordinator_root) / ".coherence" / PIN_FILE_NAME


def read_host_identity() -> HostIdentity:
    """This host's machine id and hostname: the one place the host stamp
    reads them, so a test can present another host."""
    return HostIdentity(_read_machine_id(MACHINE_ID_FILE), socket.gethostname())


def _read_machine_id(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        return ""


def stamp_of(identity: HostIdentity) -> str:
    """The SHA-256 hex of ``identity``. A hostname holds no newline, so the
    two parts cannot run into each other."""
    return hashlib.sha256(f"{identity.machine_id}\n{identity.hostname}".encode()).hexdigest()


def host_stamp() -> str:
    """This host's stamp."""
    return stamp_of(read_host_identity())


def mint_tenant() -> str:
    return f"{_TENANT_PREFIX}{uuid4().hex}"


def read_pin(coordinator_root: Path) -> BackendPin | None:
    """The workspace's pin, ``None`` when there is none, or
    :class:`BackendBindRefused` (``pin_unreadable``) for anything else at its
    name: a link, not a regular file, too large, unreadable, not JSON, or not
    exactly the four keys with string values, kind ``postgres`` and a minted
    tenant. A pin that cannot be read is never guessed at."""
    path = pin_path(coordinator_root)
    read = read_state_file(path.parent, PIN_FILE_NAME, max_bytes=PIN_MAX_BYTES)
    if read.status is ReadStatus.ABSENT:
        return None
    pin = _parse_pin(read.data) if read.status is ReadStatus.READ else None
    if pin is None:
        raise BackendBindRefused(BIND_CAUSE_PIN_UNREADABLE, _unreadable_refusal(path))
    return pin


def _parse_pin(data: bytes | None) -> BackendPin | None:
    """``None`` rather than a raise from inside the handler, so a refusal
    keeps no context: a decode error holds the file's bytes."""
    try:
        fields = json.loads(data or b"")
    except (ValueError, RecursionError):
        return None
    if not isinstance(fields, dict) or fields.keys() != _PIN_KEYS:
        return None
    if not all(isinstance(value, str) for value in fields.values()):
        return None
    pin = BackendPin(**fields)
    if pin.kind != POSTGRES_BACKEND or not _TENANT_SHAPE.fullmatch(pin.tenant):
        return None
    return pin


def write_pin(coordinator_root: Path, pin: BackendPin) -> None:
    """Write ``pin`` at mode 0600 through a private temporary file renamed
    into place, so a reader sees no pin or the whole pin. Both the file and
    the rename are synced: the pin is the workspace's only record of its
    tenant."""
    check_coherence_dir(coordinator_root)
    path = pin_path(coordinator_root)
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = path.with_name(f"{PIN_FILE_NAME}.{secrets.token_hex(8)}.tmp")
    fd = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(json.dumps(asdict(pin), sort_keys=True).encode() + b"\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(temporary)
        raise
    _sync_directory(path.parent)


def _sync_directory(directory: Path) -> None:
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def check_start(coordinator_root: Path, kind: str, feeds_state_log: bool) -> StartPlan:
    """Every check a start on backend ``kind`` runs before its registry is
    built, in order, or :class:`BackendBindRefused`. A start without Postgres
    on an unpinned workspace reads only that there is no pin."""
    postgres = kind == POSTGRES_BACKEND
    if postgres and feeds_state_log:
        # The factory's own words: it refuses the same pairing.
        raise BackendBindRefused(BIND_CAUSE_STATE_LOG, STATE_LOG_REFUSED)
    pin = read_pin(coordinator_root)
    if pin is not None:
        _refuse_moved_pin(coordinator_root, pin)
        if not postgres:
            raise BackendBindRefused(BIND_CAUSE_BACKEND_PINNED, _pinned_refusal(pin_path(coordinator_root)))
    if not postgres:
        return StartPlan()
    _refuse_running_node_coordinator(coordinator_root)
    if pin is not None:
        return StartPlan(tenant=pin.tenant)
    minted = BackendPin(POSTGRES_BACKEND, mint_tenant(), native_spelling(coordinator_root), host_stamp())
    return StartPlan(tenant=minted.tenant, pin_to_write=minted)


def _refuse_moved_pin(coordinator_root: Path, pin: BackendPin) -> None:
    if pin.root != native_spelling(coordinator_root) or pin.host != host_stamp():
        raise BackendBindRefused(BIND_CAUSE_WORKSPACE_MOVED, _moved_refusal(pin_path(coordinator_root)))


def _refuse_running_node_coordinator(coordinator_root: Path) -> None:
    """Refuse when ``server.pid`` carries a ``backend=`` line and names a pid
    that runs. A start leaves such a file as it is, and a pid another process
    reused refuses too, which fails closed."""
    coherence_dir = Path(coordinator_root) / ".coherence"
    lines = lines_of(read_pid_file(coherence_dir))
    if lines.backend is None or lines.pid is None or not pid_is_alive(lines.pid):
        return
    refusal = _other_runtime_refusal(coherence_dir / PID_FILE_NAME, lines.pid)
    raise BackendBindRefused(BIND_CAUSE_OTHER_RUNTIME, refusal)


def _moved_refusal(path: Path) -> str:
    return (
        f"{path} was written at another workspace root or on another host, so this .coherence was copied "
        "or moved here, and a start could share another workspace's Postgres tenant; "
        f"remove {path} after draining to start this workspace on a new tenant"
    )


def _pinned_refusal(path: Path) -> str:
    return (
        f"{path} pins this workspace to Postgres, and {REGISTRY_URL_ENV} is not set: "
        f"set {REGISTRY_URL_ENV} and {REGISTRY_SCHEMA_ENV} to start it, "
        f"or remove {path} after draining to start it on SQLite"
    )


def _unreadable_refusal(path: Path) -> str:
    return (
        f"{path} is not a backend pin this coordinator can read, and it fixes this workspace's backend "
        f"and tenant; restore it, or remove {path} after draining"
    )


def _other_runtime_refusal(pid_file: Path, pid: int) -> str:
    return (
        f"{pid_file} names the plugin's Node coordinator (pid {pid}), which is running and serves this "
        f"workspace from SQLite; stop it before starting with {REGISTRY_URL_ENV} set"
    )
