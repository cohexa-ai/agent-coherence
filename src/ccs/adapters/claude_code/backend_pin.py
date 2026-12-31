# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The workspace's backend pin, its host stamp, and the checks a coordinator
start runs before it builds its registry and once its store is bound.

Once a workspace has served from Postgres, ``.coherence/registry-backend.json``
fixes its backend, its tenant and its store. It holds exactly six keys:
``format`` (the JSON integer 1), ``kind`` (``postgres``), ``tenant`` (``ws-``
and a random UUID's hex, minted by the first Postgres start), ``root`` (the
workspace root as the disk spells it), ``host`` (the host stamp) and
``store`` (the bound store's incarnation id, 32 lowercase hex digits). It is
written at mode 0600 without replacing an existing pin, and only once a
first Postgres start has passed every check. On the hard-link path the
publish is atomic. On a file system that refuses hard links the pin is
created exclusively at its final name and then written, so a reader can
briefly see an empty file while it is written; :func:`read_pin` retries an
empty pin briefly before refusing it. The writer refuses any pin its own
reader would not read back, so no pin that records no store is ever written.

Within a format the pin is read exactly: a key named twice, a key missing or
extra, or a value of the wrong type or shape leaves it unreadable. A release
that changes the pin raises ``format`` and still reads every format released
before it. A pin in the four-key shape development builds wrote before pins
recorded their store, and a pin whose format a later release wrote, are each
refused in words of their own; neither is filled in or guessed at.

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
:func:`settle_store` runs once a Postgres start's store is bound, before
anything else the start does: a first start's pin records the bound store's
id; a pinned start bound to any store but the one its pin records is refused,
whether the URL or the schema names another database or another schema, or
the pinned schema was provisioned again; and a store that reports no usable
id is refused on either.
Every refusal is a :class:`~ccs.core.exceptions.BackendBindRefused` whose line
names a file but none of the pin's contents. A refusal about the pin says to
remove it after draining; none suggests deleting a store.
"""

from __future__ import annotations

import contextlib
import errno
import hashlib
import json
import os
import re
import secrets
import socket
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from uuid import uuid4

from ccs.adapters.claude_code.auth import is_loopback_host
from ccs.adapters.claude_code.coordinator_pin import PID_FILE_NAME, lines_of, pid_is_alive, read_pid_file
from ccs.adapters.claude_code.regular_file import ReadStatus, read_state_file
from ccs.adapters.claude_code.state_dir import check_coherence_dir
from ccs.coordinator.backend_selection import (
    POSTGRES_BACKEND,
    REGISTRY_SCHEMA_ENV,
    REGISTRY_URL_ENV,
    STATE_LOG_REFUSED,
    backend_compares_epoch,
)
from ccs.core.disk_spelling import native_spelling
from ccs.core.exceptions import (
    BIND_CAUSE_BACKEND_PINNED,
    BIND_CAUSE_CONFIG,
    BIND_CAUSE_OTHER_RUNTIME,
    BIND_CAUSE_PIN_UNREADABLE,
    BIND_CAUSE_STATE_LOG,
    BIND_CAUSE_STORE_REFUSED,
    BIND_CAUSE_WORKSPACE_MOVED,
    BackendBindRefused,
)

PIN_FILE_NAME = "registry-backend.json"
#: Far above any pin this module writes; a larger file is not one.
PIN_MAX_BYTES = 16384
MACHINE_ID_FILE = Path("/etc/machine-id")
#: The pin format this module writes, and the only one it reads.
PIN_FORMAT = 1
#: Short bounded retry for a reader that sees the fallback pin mid-write.
_EMPTY_PIN_READ_RETRIES = 5
_EMPTY_PIN_READ_SLEEP_SEC = 0.02

_PIN_KEYS = frozenset({"format", "kind", "tenant", "root", "host", "store"})
_EARLIER_PIN_KEYS = frozenset({"kind", "tenant", "root", "host"})
# The shape every minted tenant has: the binding refuses some other strings.
_TENANT_SHAPE = re.compile(r"ws-[0-9a-f]{32}")
_STORE_SHAPE = re.compile(r"[0-9a-f]{32}")
_TENANT_PREFIX = "ws-"
_ABSENT = object()
_Refusal = Callable[[Path], str]


@dataclass(frozen=True)
class BackendPin:
    """The pin's six fields."""

    kind: str
    tenant: str
    root: str
    host: str
    store: str
    format: int = PIN_FORMAT


@dataclass(frozen=True)
class HostIdentity:
    """What the host stamp is taken from."""

    machine_id: str
    hostname: str


@dataclass(frozen=True)
class StartPlan:
    """What the start checks allow. A Postgres start sets the tenant it binds
    under and exactly one of the other two: ``pin_to_write`` on a first
    start, the pin it minted, whose ``store`` :func:`settle_store` fills in
    once the store is bound; ``pinned_store`` on a pinned start, the store
    the pin records. A start without Postgres sets none of them."""

    tenant: str | None = None
    pin_to_write: BackendPin | None = None
    pinned_store: str | None = None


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
    name: a link, not a regular file, too large, unreadable, not JSON, a key
    named twice, a format this module does not read, or not exactly the six
    keys with an integer format of 1, string values, kind ``postgres``, a
    minted tenant and a store id. A pin that cannot be read is never guessed
    at."""
    path = pin_path(coordinator_root)
    read = read_state_file(path.parent, PIN_FILE_NAME, max_bytes=PIN_MAX_BYTES)
    for _ in range(_EMPTY_PIN_READ_RETRIES):
        if read.status is not ReadStatus.READ or read.data:
            break
        time.sleep(_EMPTY_PIN_READ_SLEEP_SEC)
        read = read_state_file(path.parent, PIN_FILE_NAME, max_bytes=PIN_MAX_BYTES)
    if read.status is ReadStatus.ABSENT:
        return None
    outcome = _parse_pin(read.data) if read.status is ReadStatus.READ else _unreadable_refusal
    if isinstance(outcome, BackendPin):
        return outcome
    raise BackendBindRefused(BIND_CAUSE_PIN_UNREADABLE, outcome(path))


def _parse_pin(data: bytes | None) -> BackendPin | _Refusal:
    """The pin ``data`` holds, or the refusal to raise for it: returned, not
    raised from inside a handler, so a refusal keeps no context, as a decode
    error holds the file's bytes."""
    fields = strict_json_object(data)
    if fields is None:
        return _unreadable_refusal
    pin_format = fields.get("format", _ABSENT)
    if pin_format is _ABSENT:
        return _earlier_refusal if _is_earlier_pin(fields) else _unreadable_refusal
    # JSON true and 1.0 both compare equal to 1: only an integer is a format.
    if type(pin_format) is not int:
        return _unreadable_refusal
    if pin_format > PIN_FORMAT:
        return _later_refusal
    pin = _format_one_pin(fields) if pin_format == PIN_FORMAT else None
    return _unreadable_refusal if pin is None else pin


def strict_json_object(data: bytes | None) -> dict[str, object] | None:
    """The JSON object ``data`` holds, or ``None`` for anything else: not
    JSON, not an object, nested past the parser's depth, or a key named
    twice. A state file is read exactly, so a parse that would keep the last
    of two values is no answer."""
    try:
        fields = json.loads(data or b"", object_pairs_hook=_unique_keys)
    except (ValueError, RecursionError):
        return None
    return fields if isinstance(fields, dict) else None


def _unique_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """An object's keys and values, refusing a key named twice: the parse
    would keep the last one, and the pin is read exactly."""
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("a key is named twice")
    return fields


def _is_earlier_pin(fields: dict[str, object]) -> bool:
    """Whether ``fields`` is exactly a pin a development build wrote before
    pins recorded their store; anything else without a format is
    unreadable."""
    if not _exactly_string_fields(fields, _EARLIER_PIN_KEYS):
        return False
    return fields["kind"] == POSTGRES_BACKEND and bool(_TENANT_SHAPE.fullmatch(str(fields["tenant"])))


def _format_one_pin(fields: dict[str, object]) -> BackendPin | None:
    """A format-1 pin: exactly the six keys, every value but the format a
    string, kind ``postgres``, a minted tenant and a store id."""
    if not _exactly_string_fields(fields, _PIN_KEYS):
        return None
    pin = BackendPin(**{key: value for key, value in fields.items() if key != "format"})
    if pin.kind != POSTGRES_BACKEND or not _TENANT_SHAPE.fullmatch(pin.tenant):
        return None
    return pin if _STORE_SHAPE.fullmatch(pin.store) else None


def _exactly_string_fields(fields: dict[str, object], keys: frozenset[str]) -> bool:
    """Whether ``fields`` has exactly ``keys``, each a string but the
    format."""
    if fields.keys() != keys:
        return False
    return all(isinstance(value, str) for key, value in fields.items() if key != "format")


def write_pin(coordinator_root: Path, pin: BackendPin) -> None:
    """Write ``pin`` at mode 0600 through a private temporary file published
    into place without replacing an existing pin, so two first starts cannot
    both pin the workspace. On the hard-link path a reader sees no pin or the
    whole pin. On a file system that refuses hard links the pin is created
    exclusively at its final name and written, so a reader can briefly see an
    empty file; :func:`read_pin` retries that window briefly. Both the file
    and its directory are synced: the pin is the workspace's only record of
    its tenant. A pin :func:`read_pin` would not read back as itself raises
    ``ValueError`` before anything is created. A pin already at the path
    raises :class:`BackendBindRefused` (``store_refused``) and is left
    unchanged."""
    data = json.dumps(asdict(pin), sort_keys=True).encode() + b"\n"
    if _parse_pin(data) != pin:
        raise ValueError("refusing to write a backend pin this module would not read back")
    check_coherence_dir(coordinator_root)
    path = pin_path(coordinator_root)
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = path.with_name(f"{PIN_FILE_NAME}.{secrets.token_hex(8)}.tmp")
    fd = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        _publish_new_pin(temporary, path, data)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(temporary)
        raise
    _sync_directory(path.parent)


def _publish_new_pin(temporary: Path, path: Path, data: bytes) -> None:
    """Make the finished ``temporary`` pin appear at ``path`` without replacing
    a pin already there. A hard link is the no-clobber publish; on a file
    system that refuses links, an exclusive create at the final name is the
    fallback. An existing pin refuses the start: another first start pinned
    the workspace first."""
    exists = False
    linked = False
    try:
        os.link(temporary, path)
        linked = True
    except FileExistsError:
        exists = True
    except OSError as error:
        if error.errno not in (errno.EPERM, errno.EACCES, errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOSYS):
            raise
    if exists:
        raise _pin_already_written(path)
    if linked:
        with contextlib.suppress(OSError):
            os.unlink(temporary)
        return
    try:
        _create_new_pin(path, data)
    finally:
        with contextlib.suppress(OSError):
            os.unlink(temporary)


def _create_new_pin(path: Path, data: bytes) -> None:
    """Fallback publish for a file system that refuses hard links: create the
    final name exclusively, so an existing pin is never replaced. The open and
    write sit inside the cleanup so an interrupt cannot leave an empty file."""
    fd = -1
    exists = False
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
        with os.fdopen(fd, "wb") as handle:
            fd = -1
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
    except FileExistsError:
        exists = True
    except BaseException:
        if fd >= 0:
            with contextlib.suppress(OSError):
                os.unlink(path)
        raise
    if exists:
        raise _pin_already_written(path)


def _pin_already_written(path: Path) -> BackendBindRefused:
    return BackendBindRefused(BIND_CAUSE_STORE_REFUSED, _lost_first_start_refusal(path))


def _lost_first_start_refusal(path: Path) -> str:
    return (
        f"{path} was written by another first Postgres start before this one, under another tenant; "
        "this start will not serve. Start again: the next start serves from the pinned tenant"
    )


def _sync_directory(directory: Path) -> None:
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def refuse_uncompared_epoch(kind: str, bind_host: str) -> None:
    """Refuse (cause ``config``) a start beyond loopback on a backend whose
    commits do not compare the coordinator epoch they name. There every client
    names one with each commit, and such a store would take an old one."""
    if is_loopback_host(bind_host) or backend_compares_epoch(kind):
        return
    raise BackendBindRefused(
        BIND_CAUSE_CONFIG,
        "a coordinator beyond loopback needs a store that compares the coordinator epoch a commit names, and "
        f"the selected one ({kind}) does not; set {REGISTRY_URL_ENV} and {REGISTRY_SCHEMA_ENV} to a Postgres store. "
        "A workspace that is not pinned to Postgres can serve on 127.0.0.1 instead",
    )


def check_start(coordinator_root: Path, kind: str, feeds_state_log: bool) -> StartPlan:
    """Every check a start on backend ``kind`` runs before its registry is
    built, in order, or :class:`BackendBindRefused`. A start without Postgres
    on an unpinned workspace reads only that there is no pin. A Postgres
    start's later refusals come in this order: the bind's own, then the
    store check :func:`settle_store` runs, then the disk's."""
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
        return StartPlan(tenant=pin.tenant, pinned_store=pin.store)
    minted = BackendPin(POSTGRES_BACKEND, mint_tenant(), native_spelling(coordinator_root), host_stamp(), store="")
    return StartPlan(tenant=minted.tenant, pin_to_write=minted)


def pinned_plan(coordinator_root: Path) -> StartPlan | None:
    """The tenant and the store a pinned workspace is served from, for a
    command that starts nothing, or ``None`` without a pin. It refuses a pin
    written elsewhere, as a start does. It mints no tenant, and a coordinator
    of either runtime may be running."""
    pin = read_pin(coordinator_root)
    if pin is None:
        return None
    _refuse_moved_pin(coordinator_root, pin)
    return StartPlan(tenant=pin.tenant, pinned_store=pin.store)


def settle_store(coordinator_root: Path, plan: StartPlan, bound_store: object) -> BackendPin | None:
    """Run once a start's store is bound, with ``bound_store`` the id the
    Postgres binding reports for it. A first start gets the pin it writes,
    recording that id; a pinned start bound to the store its pin records gets
    none. A store whose id no pin can record, or a pinned start bound to any
    other store, is refused (``store_refused``). A start not on Postgres
    settles nothing."""
    if plan.pin_to_write is None and plan.pinned_store is None:
        return None
    store = _store_id(bound_store)
    if plan.pin_to_write is not None:
        return replace(plan.pin_to_write, store=store)
    if store != plan.pinned_store:
        raise BackendBindRefused(BIND_CAUSE_STORE_REFUSED, _other_store_refusal(pin_path(coordinator_root)))
    return None


def _store_id(bound_store: object) -> str:
    """``bound_store`` when it is a store id as a pin records one; else the
    refusal, since a start never pins a store it cannot name."""
    if isinstance(bound_store, str) and _STORE_SHAPE.fullmatch(bound_store):
        return bound_store
    raise BackendBindRefused(BIND_CAUSE_STORE_REFUSED, _NO_STORE_ID)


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


def _other_store_refusal(path: Path) -> str:
    return (
        f"{path} pins this workspace to the Postgres store it was written against, and {REGISTRY_URL_ENV} "
        f"and {REGISTRY_SCHEMA_ENV} select another: another database, another schema, or the same schema "
        "provisioned again; set them to select the pinned store, or, if that store was provisioned again or "
        f"is gone, remove {path} after draining, and the next start pins a new, empty tenant"
    )


def _unreadable_refusal(path: Path) -> str:
    return (
        f"{path} is not a backend pin this coordinator can read, and it fixes this workspace's backend "
        f"and tenant; restore it, or remove {path} after draining"
    )


def _earlier_refusal(path: Path) -> str:
    return (
        f"{path} is in an earlier pin format, written by a development build before pins recorded the "
        f"store they were written against, and this coordinator does not read it; remove {path} after "
        "draining, and the next start pins a new tenant on the store it binds"
    )


def _later_refusal(path: Path) -> str:
    return (
        f"{path} was written by a later release, in a pin format this coordinator does not read; start "
        f"this workspace with that release, or remove {path} after draining to start it on a new tenant"
    )


_NO_STORE_ID = (
    "the Postgres binding reports no store id a workspace pin can record, so this start cannot pin, "
    "or check, the store it serves from"
)


def _other_runtime_refusal(pid_file: Path, pid: int) -> str:
    return (
        f"{pid_file} names the plugin's Node coordinator (pid {pid}), which is running and serves this "
        f"workspace from SQLite; stop it before starting with {REGISTRY_URL_ENV} set"
    )
