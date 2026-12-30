# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Which registry backend the coordinator uses, read from its own process
environment and never from a workspace file: a file in a cloned repository
could point the coordinator at a host its author controls.

``CCS_REGISTRY_URL`` unset or empty selects SQLite, and the database driver is
never imported. Set and non-empty, it selects Postgres, and the selection is
refused rather than served when the driver is missing, libpq cannot parse the
URL, the URL or the environment carries a credential, the store is reached
over the network without libpq verifying its certificate,
``CCS_REGISTRY_SCHEMA`` is not a schema the store can use, or
``CCS_REGISTRY_PASSWORD_FILE`` breaks its rules. A password comes only from
that file. A store is reached locally through a Unix socket, ``localhost`` or
a loopback address; any other needs ``sslmode`` ``verify-full`` or
``verify-ca``, unless ``CCS_REGISTRY_INSECURE`` acknowledges a link secured
another way.

:func:`open_selected_registry` is the one path through which the server
builds its registry. It looks the selected backend up in a fixed table
(SQLite and the Postgres binding) and runs every backend through a gate that
no argument or variable skips. Before construction the gate reads the class:
every member of the registry contract (the effect-record verbs are not
required), the server's two extra reads ``holds_writer_lock`` and
``fold_index_profile``, ``complete = True`` declared in the class hierarchy,
``is_principal_store_shared`` declared as a bool and ``liveness_record`` as a
whole record of whose clock the registry's stamps are on; every backend must
declare all three. A class that fails is refused with
:class:`BackendIncomplete` before any connection. After construction and bind, the registry must
satisfy the three registry protocols and, when it holds the single-writer
lock, offer the fold members the server then calls; one that does not is
closed and refused. A Postgres bind failure is refused with its cause, never
answered by building SQLite. A Postgres start then checks the bound store
against the workspace's pin through ``store_incarnation``, which only the
binding has; that check is the server's, not the gate's, and a binding
without the member is refused there.

Refusal messages are built from fixed words and variable names only. They are
left unescaped here; whoever prints one escapes it.
"""

from __future__ import annotations

import ipaddress
import logging
import os
import stat
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, NoReturn
from uuid import UUID

from ccs.coordinator.backend_contract import MEMBER_CLASSIFICATION, is_liveness_record
from ccs.coordinator.postgres._vocab import SCHEMA_VERSION as _POSTGRES_SCHEMA_VERSION
from ccs.coordinator.postgres._vocab import _validate_schema
from ccs.coordinator.registry_protocol import ForeignWriteDetection, RegistryBase, SqliteExtended
from ccs.core.exceptions import (
    BIND_CAUSE_BACKEND_MISMATCH,
    BIND_CAUSE_CONFIG,
    BIND_CAUSE_DRIVER_MISSING,
    BIND_CAUSE_STATE_LOG,
    BIND_CAUSE_STORE_REFUSED,
    BIND_CAUSE_STORE_UNAVAILABLE,
    BackendBindRefused,
    BackendIncomplete,
    CasRetryable,
)

logger = logging.getLogger(__name__)

REGISTRY_URL_ENV = "CCS_REGISTRY_URL"
REGISTRY_SCHEMA_ENV = "CCS_REGISTRY_SCHEMA"
REGISTRY_PASSWORD_FILE_ENV = "CCS_REGISTRY_PASSWORD_FILE"
REGISTRY_INSECURE_ENV = "CCS_REGISTRY_INSECURE"

SQLITE_BACKEND = "sqlite"
POSTGRES_BACKEND = "postgres"

# URL keys that carry a password or name a file or service entry that can.
_CREDENTIAL_KEYS = ("password", "passfile", "service", "sslpassword")
# libpq reads these from the environment unchecked. PGPASSFILE stays allowed:
# libpq ignores a password file that group or others can read.
_CREDENTIAL_ENV = ("PGPASSWORD", "PGSERVICE")
_PASSWORD_ONLY_FROM_FILE = f"a password comes only from the file {REGISTRY_PASSWORD_FILE_ENV} names"
# libpq checks the server's certificate only in these two modes. ``require``
# encrypts, but sends the password to whichever server answers.
_VERIFYING_SSLMODES = frozenset({"verify-ca", "verify-full"})
_TRUTHY_VALUES = frozenset({"1", "true", "yes", "on"})
_UNVERIFIED_TRANSPORT = (
    f"{REGISTRY_URL_ENV} names a store on another host without sslmode=verify-full or verify-ca, so the "
    "password and the registry's state would reach a server whose certificate nothing checks; set "
    "sslmode=verify-full and sslrootcert in the URL, or PGSSLMODE when the URL sets no sslmode, "
    f"or set {REGISTRY_INSECURE_ENV}=1 if the link is secured another way"
)
_DRIVER_MISSING = (
    f"{REGISTRY_URL_ENV} selects Postgres, but the database driver is not installed: "
    "pip install 'agent-coherence[coherent-row]'"
)
# One cause for every connect failure: the driver's text is the only thing
# that tells a wrong password from an unreachable host, and it never leaves.
_STORE_UNAVAILABLE = "could not reach the store or log in to it"
STATE_LOG_REFUSED = (
    f"{REGISTRY_URL_ENV} selects Postgres, which feeds no state log; "
    f"start without the state-log sink or unset {REGISTRY_URL_ENV}"
)
_JOINED_SQLITE = (
    f"{REGISTRY_URL_ENV} selects Postgres, but the running coordinator serves this workspace from SQLite; "
    f"drain and stop it (--prepare-for-migration) before starting with {REGISTRY_URL_ENV} set, "
    f"or unset {REGISTRY_URL_ENV} to join it"
)
_JOIN_CANNOT_TELL = (
    f"{REGISTRY_URL_ENV} selects Postgres, and this cannot tell which store the running coordinator "
    "serves from: its /status could not be read"
)


@dataclass(frozen=True)
class BackendSelection:
    """The backend the environment selects. For Postgres, the URL and the
    password are kept out of the repr, and the password is never joined into
    the URL."""

    kind: str
    url: str | None = field(default=None, repr=False)
    schema: str | None = None
    password: str | None = field(default=None, repr=False)


def selected_backend_kind(environ: Mapping[str, str] | None = None) -> str:
    """Only which backend is selected, without checking the selection or
    importing the driver."""
    env = os.environ if environ is None else environ
    return POSTGRES_BACKEND if env.get(REGISTRY_URL_ENV) else SQLITE_BACKEND


def check_joined_backend(status: Mapping[str, object] | None, environ: Mapping[str, str] | None = None) -> None:
    """Refuse (``backend_mismatch``) a join, when this process selects
    Postgres, to a coordinator whose ``/status`` body does not name Postgres
    as its ``registry_backend``. ``status`` is ``None`` when the body could
    not be read, which is cannot-tell, never a match. Only the selection's
    kind is read: a joiner neither parses the URL nor loads the driver."""
    if selected_backend_kind(environ) != POSTGRES_BACKEND:
        return
    if status is None:
        raise BackendBindRefused(BIND_CAUSE_BACKEND_MISMATCH, _JOIN_CANNOT_TELL)
    # Absent means SQLite: a SQLite body never carries the key.
    if status.get("registry_backend") != POSTGRES_BACKEND:
        raise BackendBindRefused(BIND_CAUSE_BACKEND_MISMATCH, _JOINED_SQLITE)


def read_backend_selection(environ: Mapping[str, str] | None = None) -> BackendSelection:
    """The checked selection, or :class:`BackendBindRefused`."""
    env = os.environ if environ is None else environ
    if selected_backend_kind(env) == SQLITE_BACKEND:
        return BackendSelection(kind=SQLITE_BACKEND)
    url = env[REGISTRY_URL_ENV]
    params = _parse_url(url)
    _refuse_credentials(params, env)
    _refuse_unverified_transport(params, env)
    schema = _checked_schema(env.get(REGISTRY_SCHEMA_ENV, ""))
    password_file = env.get(REGISTRY_PASSWORD_FILE_ENV, "")
    password = read_password_file(password_file) if password_file else None
    return BackendSelection(kind=POSTGRES_BACKEND, url=url, schema=schema, password=password)


def _parse_url(url: str) -> dict[str, str]:
    """The URL's keys as libpq reads them: its own parser, so no second
    parser can disagree with what is dialled."""
    conninfo_to_dict, parse_error = _url_parser()
    try:
        return conninfo_to_dict(url)
    except (parse_error, UnicodeEncodeError):
        pass
    # Raised outside the handler so the driver's error, which quotes the URL,
    # is not kept as this one's context.
    raise BackendBindRefused(BIND_CAUSE_CONFIG, f"{REGISTRY_URL_ENV} is not a connection string libpq accepts")


def _url_parser() -> tuple[Callable[[str], dict[str, str]], type[Exception]]:
    try:
        from psycopg import ProgrammingError  # noqa: PLC0415 - deferred so SQLite needs no driver
        from psycopg.conninfo import conninfo_to_dict  # noqa: PLC0415
    except ImportError:
        raise BackendBindRefused(BIND_CAUSE_DRIVER_MISSING, _DRIVER_MISSING) from None
    return conninfo_to_dict, ProgrammingError


def _refuse_credentials(params: Mapping[str, str], env: Mapping[str, str]) -> None:
    for key in _CREDENTIAL_KEYS:
        if key in params:
            raise BackendBindRefused(BIND_CAUSE_CONFIG, f"{REGISTRY_URL_ENV} sets {key}; {_PASSWORD_ONLY_FROM_FILE}")
    for name in _CREDENTIAL_ENV:
        if name in env:
            raise BackendBindRefused(BIND_CAUSE_CONFIG, f"{name} is set; unset it, {_PASSWORD_ONLY_FROM_FILE}")


def _refuse_unverified_transport(params: Mapping[str, str], env: Mapping[str, str]) -> None:
    """Refuse a store reached over the network unless libpq verifies its
    certificate, or the operator acknowledges a link secured another way."""
    # libpq's order: the URL's key, then the variable, then its default, prefer.
    if (params.get("sslmode") or env.get("PGSSLMODE") or "prefer") in _VERIFYING_SSLMODES:
        return
    if all(_is_local_host(host) for host in _dialled_hosts(params, env)):
        return
    if env.get(REGISTRY_INSECURE_ENV, "").strip().lower() not in _TRUTHY_VALUES:
        raise BackendBindRefused(BIND_CAUSE_CONFIG, _UNVERIFIED_TRANSPORT)
    logger.warning(
        "%s is set: the store's server certificate is not verified; the link to it must be secured another way",
        REGISTRY_INSECURE_ENV,
    )


def _dialled_hosts(params: Mapping[str, str], env: Mapping[str, str]) -> list[str]:
    # libpq dials host[i] or hostaddr[i] position by position, so every entry
    # of both lists is read and none is skipped. An absent key falls back to
    # the variable, and an empty entry means the default Unix socket.
    hosts = params.get("host", env.get("PGHOST", ""))
    addresses = params.get("hostaddr", env.get("PGHOSTADDR", ""))
    return [*hosts.split(","), *addresses.split(",")]


def _is_local_host(host: str) -> bool:
    """A Unix socket, ``localhost`` or a loopback address. Any other name is
    not: libpq resolves it when it connects, to whatever address it names."""
    if not host or host.startswith(("/", "@")) or host.lower() == "localhost":
        return True
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    # An IPv4-mapped address counts as another host: whether ``is_loopback``
    # sees through the mapping has differed across Python patch releases.
    return getattr(address, "ipv4_mapped", None) is None and address.is_loopback


def _checked_schema(schema: str) -> str:
    if not schema:
        raise BackendBindRefused(BIND_CAUSE_CONFIG, f"{REGISTRY_SCHEMA_ENV} must be set when {REGISTRY_URL_ENV} is")
    try:
        return _validate_schema(schema)  # the provisioning script's own rule, so the two never disagree
    except ValueError:
        pass
    raise BackendBindRefused(
        BIND_CAUSE_CONFIG,
        f"{REGISTRY_SCHEMA_ENV} is not a schema the store can use: lowercase letters, digits and underscores, "
        "at most 63 bytes, not public and not starting with pg_",
    )


def read_password_file(path: str) -> str:
    """The first line of the password file, without its newline, or
    :class:`BackendBindRefused`. The file must be an absolute path to a regular
    file the effective user owns that no group or other user can access; a
    symlink is refused. It is opened once and read through that descriptor."""
    if not os.path.isabs(path):
        _refuse_password_file("must be an absolute path")
    fd = _open_without_following(path)
    if fd is None:
        _refuse_password_file("could not be opened (a symlink is refused)")
    try:
        _check_password_file(os.fstat(fd))
        with os.fdopen(fd, "rb", closefd=False) as handle:
            password = _utf8_or_none(handle.readline().removesuffix(b"\n"))
    finally:
        os.close(fd)
    if password is None:
        _refuse_password_file("is not UTF-8 text")
    if not password:
        _refuse_password_file("has an empty first line")
    return password


# The two helpers below answer None rather than raise from inside a handler,
# so a refusal keeps no context: the OS error names the path, and a decode
# error holds the file's bytes.
def _open_without_following(path: str) -> int | None:
    # O_NONBLOCK: a FIFO with no writer would hold the open until one appears;
    # with it, the open returns and the regular-file check refuses the FIFO.
    try:
        return os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except OSError:
        return None


def _utf8_or_none(raw: bytes) -> str | None:
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return None


def _check_password_file(found: os.stat_result) -> None:
    if not stat.S_ISREG(found.st_mode):
        _refuse_password_file("is not a regular file")
    if found.st_uid != os.geteuid():
        _refuse_password_file("is owned by another user")
    if found.st_mode & 0o077:
        _refuse_password_file(f"is open to group or others (mode {found.st_mode & 0o777:o}); make it 0600")


def _refuse_password_file(rule: str) -> NoReturn:
    raise BackendBindRefused(BIND_CAUSE_CONFIG, f"{REGISTRY_PASSWORD_FILE_ENV} {rule}")


# --- the bind gate and the registry it opens ---------------------------------


@dataclass(frozen=True)
class RegistryArguments:
    """The server's arguments for its registry. SQLite is built with all of
    them. Postgres takes none of them, and a state-log sink refuses it."""

    db_path: Path
    state_log: Callable[[dict[str, Any]], None] | None = None
    agent_names: dict[UUID, str] | None = None
    instance_id: str | None = None
    on_migrated: Callable[[int], None] | None = None


def _sqlite_backend() -> type:
    from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry  # noqa: PLC0415

    return SqliteArtifactRegistry


def _postgres_backend() -> type:
    # Deferred so a SQLite start never loads the binding.
    from ccs.coordinator.postgres.registry import PostgresArtifactRegistry  # noqa: PLC0415

    return PostgresArtifactRegistry


# The only backends the server is built on; each passes the gate below.
_BACKENDS: dict[str, Callable[[], type]] = {SQLITE_BACKEND: _sqlite_backend, POSTGRES_BACKEND: _postgres_backend}
# What the server reads from its registry beyond the registry protocols.
_SERVER_READS = ("holds_writer_lock", "fold_index_profile")
_PROTOCOLS = (RegistryBase, SqliteExtended, ForeignWriteDetection)
# What the server calls on a registry that holds the single-writer lock.
_FOLD_MEMBERS = ("file_rows_for_fold", "build_fold_index", "merge_fold_group")
_ABSENT = object()


def backend_compares_epoch(kind: str) -> bool:
    """Whether the commits of backend ``kind`` compare the coordinator epoch
    they name, as its class declares it. Nothing is built or reached."""
    return _declared(_BACKENDS[kind](), "compares_coordinator_epoch") is True


def open_selected_registry(
    selection: BackendSelection, arguments: RegistryArguments, tenant: str | None = None
) -> SqliteExtended:
    """The server's registry on the selected backend, bound under ``tenant``
    for Postgres, once it passed the gate; otherwise
    :class:`BackendBindRefused`, :class:`BackendIncomplete` for a backend the
    gate refuses. Every backend must declare ``complete = True``,
    ``is_principal_store_shared`` and ``liveness_record``. Postgres is bound
    requiring the coordinator's own role and is never asked to retain
    versions."""
    if selection.kind == POSTGRES_BACKEND and arguments.state_log is not None:
        raise BackendBindRefused(BIND_CAUSE_STATE_LOG, STATE_LOG_REFUSED)
    backend = _BACKENDS[selection.kind]()
    missing = _class_gaps(backend)
    if missing:
        raise BackendIncomplete(missing)
    if selection.kind == POSTGRES_BACKEND:
        registry = _bind_postgres(backend, selection, tenant)
    else:
        registry = _build_sqlite(backend, arguments)
    missing = _instance_gaps(registry)
    if missing:
        close = getattr(registry, "close", None)
        if callable(close):
            close()
        raise BackendIncomplete(missing)
    return registry


def _class_gaps(backend: type) -> tuple[str, ...]:
    """What the class lacks or misdeclares, read before anything is built.
    It checks names, not ``issubclass``: a runtime protocol with a property
    member cannot take ``issubclass``."""
    missing = [name for name in (*MEMBER_CLASSIFICATION, *_SERVER_READS) if _declared(backend, name) is _ABSENT]
    if _declared(backend, "complete") is not True:
        missing.append("complete")
    if not isinstance(_declared(backend, "is_principal_store_shared"), bool):
        missing.append("is_principal_store_shared")
    if not is_liveness_record(_declared(backend, "liveness_record")):
        missing.append("liveness_record")
    return tuple(missing)


def _declared(backend: type, name: str) -> object:
    """``name`` as the nearest class in the hierarchy declares it, or
    ``_ABSENT``: a value set only on instances is no declaration."""
    for klass in backend.__mro__:
        if name in vars(klass):
            return vars(klass)[name]
    return _ABSENT


def _instance_gaps(registry: Any) -> tuple[str, ...]:
    """What the built registry lacks. Python 3.11's ``isinstance`` reads
    every protocol member, properties included, so it runs on a bound one."""
    missing = [protocol.__name__ for protocol in _PROTOCOLS if not isinstance(registry, protocol)]
    if registry.holds_writer_lock:
        missing += [name for name in _FOLD_MEMBERS if not hasattr(registry, name)]
    return tuple(missing)


def _build_sqlite(backend: type, arguments: RegistryArguments) -> Any:
    return backend(
        arguments.db_path,
        state_log=arguments.state_log,
        agent_names=arguments.agent_names,
        instance_id=arguments.instance_id,
        on_migrated=arguments.on_migrated,
    )


def store_schema_version(kind: str) -> int:
    """The schema version of the store ``kind`` serves from, as ``/status``
    reports it: the SQLite store's own ledger number, or the Postgres
    binding's. A bound store is at that version, or its bind was refused."""
    if kind == POSTGRES_BACKEND:
        return _POSTGRES_SCHEMA_VERSION
    from ccs.coordinator.sqlite_registry import SCHEMA_USER_VERSION  # noqa: PLC0415

    return SCHEMA_USER_VERSION


def store_faults() -> tuple[type[Exception], ...]:
    """What a registry read raises when its store failed it, whichever
    backend serves: ``CasRetryable``, and the Postgres binding's refusal, which
    a closed registry or a reconnect its bind check refuses raises. The
    binding's type loads without the driver, and only when asked for, so the
    server names it without importing the binding."""
    from ccs.coordinator.postgres._wire import PostgresBindingError  # noqa: PLC0415

    return (CasRetryable, PostgresBindingError)


def _bind_postgres(backend: type, selection: BackendSelection, tenant: str | None) -> Any:
    """The binding, bound as the coordinator's own role, or a refusal. Each
    refusal is raised outside its handler, so it keeps no driver error."""
    from ccs.coordinator.postgres._wire import PostgresBindingError, PostgresRegistryConfig  # noqa: PLC0415

    config = PostgresRegistryConfig(
        dsn=selection.url, schema=selection.schema, tenant=tenant, password=selection.password, require_app_role=True
    )
    try:
        return backend(config)
    except CasRetryable:
        refusal = BackendBindRefused(BIND_CAUSE_STORE_UNAVAILABLE, _STORE_UNAVAILABLE)
    except PostgresBindingError as exc:
        # The binding's own words, which name no URL, user or driver text.
        refusal = BackendBindRefused(BIND_CAUSE_STORE_REFUSED, str(exc))
    except ImportError:
        refusal = BackendBindRefused(BIND_CAUSE_DRIVER_MISSING, _DRIVER_MISSING)
    raise refusal
