# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Which registry backend the coordinator uses, read from its own process
environment and never from a workspace file: a file in a cloned repository
could point the coordinator at a host its author controls.

``CCS_REGISTRY_URL`` unset or empty selects SQLite, and the database driver is
never imported. Set and non-empty, it selects Postgres, and the selection is
refused rather than served when the driver is missing, libpq cannot parse the
URL, the URL or the environment carries a credential, ``CCS_REGISTRY_SCHEMA``
is not a schema the store can use, or ``CCS_REGISTRY_PASSWORD_FILE`` breaks
its rules. A password comes only from that file.

Refusal messages are built from fixed words and variable names only. They are
left unescaped here; whoever prints one escapes it.
"""

from __future__ import annotations

import os
import stat
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import NoReturn

from ccs.coordinator.postgres._vocab import _validate_schema
from ccs.core.exceptions import BIND_CAUSE_CONFIG, BIND_CAUSE_DRIVER_MISSING, BackendBindRefused

REGISTRY_URL_ENV = "CCS_REGISTRY_URL"
REGISTRY_SCHEMA_ENV = "CCS_REGISTRY_SCHEMA"
REGISTRY_PASSWORD_FILE_ENV = "CCS_REGISTRY_PASSWORD_FILE"

SQLITE_BACKEND = "sqlite"
POSTGRES_BACKEND = "postgres"

# URL keys that carry a password or name a file or service entry that can.
_CREDENTIAL_KEYS = ("password", "passfile", "service", "sslpassword")
# libpq reads these from the environment unchecked. PGPASSFILE stays allowed:
# libpq ignores a password file that group or others can read.
_CREDENTIAL_ENV = ("PGPASSWORD", "PGSERVICE")
_PASSWORD_ONLY_FROM_FILE = f"a password comes only from the file {REGISTRY_PASSWORD_FILE_ENV} names"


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


def read_backend_selection(environ: Mapping[str, str] | None = None) -> BackendSelection:
    """The checked selection, or :class:`BackendBindRefused`."""
    env = os.environ if environ is None else environ
    if selected_backend_kind(env) == SQLITE_BACKEND:
        return BackendSelection(kind=SQLITE_BACKEND)
    url = env[REGISTRY_URL_ENV]
    _refuse_credentials(_parse_url(url), env)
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
        raise BackendBindRefused(
            BIND_CAUSE_DRIVER_MISSING,
            f"{REGISTRY_URL_ENV} selects Postgres, but the database driver is not installed: "
            "pip install 'agent-coherence[coherent-row]'",
        ) from None
    return conninfo_to_dict, ProgrammingError


def _refuse_credentials(params: Mapping[str, str], env: Mapping[str, str]) -> None:
    for key in _CREDENTIAL_KEYS:
        if key in params:
            raise BackendBindRefused(BIND_CAUSE_CONFIG, f"{REGISTRY_URL_ENV} sets {key}; {_PASSWORD_ONLY_FROM_FILE}")
    for name in _CREDENTIAL_ENV:
        if name in env:
            raise BackendBindRefused(BIND_CAUSE_CONFIG, f"{name} is set; unset it, {_PASSWORD_ONLY_FROM_FILE}")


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
    try:
        return os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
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
