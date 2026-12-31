# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Which registry backend the coordinator selects, the gate every backend
passes before it is served, the workspace pin a server start checks, and the
refusals raised instead of falling back.

Module-level tests run in the default suite and need no driver: where a test
reaches the URL parse it installs a stand-in for psycopg's parser, and where
it reaches the Postgres binding's connect it installs a fake driver or a
stand-in backend, and where such a server gets as far as its disk probe it
installs a stand-in disk too. Each test that needs libpq's own parser or a live store
carries its own ``real_substrate`` mark and skips unless ``CCS_TEST_PG_DSN``
is set and the ``coherent-row`` extra (psycopg) is installed; one that starts
a server on Postgres also needs a workspace disk that folds no names, so it
runs on Linux only. Every selection test passes its environment as a mapping;
a test that starts a server sets the process's own through ``monkeypatch``.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import logging
import math
import os
import pickle
import re
import shutil
import socket
import stat
import subprocess
import sys
import threading
import time
import types
import urllib.request
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from functools import partial
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest

from ccs.adapters.base import CoherenceAdapterCore
from ccs.adapters.claude_code import coordinator_server, fs_profile, lifecycle
from ccs.adapters.claude_code.auth import load_secret
from ccs.adapters.claude_code.backend_pin import (
    BackendPin,
    HostIdentity,
    _other_store_refusal,
    host_stamp,
    pin_path,
    read_pin,
    stamp_of,
    write_pin,
)
from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer
from ccs.adapters.claude_code.fs_profile import FoldProfileResult
from ccs.adapters.claude_code.lifecycle import (
    LifecycleConfig,
    SpawnOutcome,
    ensure_coordinator_handle,
    stop_coordinator,
)
from ccs.adapters.coherent_volume import CoherentVolume
from ccs.adapters.substrate import SubstrateCoordinatorSession
from ccs.coordinator import backend_selection
from ccs.coordinator.backend_contract import (
    EFFECT_CLASSIFICATION,
    MEMBER_CLASSIFICATION,
    R18_LIVENESS_SOURCE,
    LivenessSource,
)
from ccs.coordinator.backend_selection import (
    POSTGRES_BACKEND,
    SQLITE_BACKEND,
    BackendSelection,
    RegistryArguments,
    check_joined_backend,
    open_selected_registry,
    read_backend_selection,
    read_password_file,
    selected_backend_kind,
)
from ccs.coordinator.postgres import provisioning
from ccs.coordinator.postgres._vocab import SCHEMA_VERSION, SENTINEL_TENANT_ID
from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.core.disk_spelling import native_spelling
from ccs.core.exceptions import (
    BACKEND_BIND_REFUSED_REASON,
    BACKEND_INCOMPLETE_REASON,
    BIND_CAUSE_BACKEND_MISMATCH,
    BIND_CAUSE_BACKEND_PINNED,
    BIND_CAUSE_CONFIG,
    BIND_CAUSE_DRIVER_MISSING,
    BIND_CAUSE_FOLD_PROFILE,
    BIND_CAUSE_OTHER_RUNTIME,
    BIND_CAUSE_STATE_LOG,
    BIND_CAUSE_STORE_REFUSED,
    BIND_CAUSE_STORE_UNAVAILABLE,
    BIND_CAUSE_WORKSPACE_MOVED,
    BIND_REFUSAL_CAUSES,
    BackendBindRefused,
    BackendIncomplete,
    CasRetryable,
    CoherenceError,
)
from ccs.core.types import Artifact, EffectSettled
from tests.coordinator import _pg_client_tools as pg_client_tools
from tests.coordinator._pg_app_role import AppRoleStore, app_role_store, owner_dsn
from tests.coordinator._pg_client_tools import (
    CUSTOM,
    PLAIN,
    dump_schema,
    require_client_tool,
    restore,
    scratch_database,
)
from tests.coordinator.test_postgres_provisioning import _kept_script
from tests.workspace_pin_helpers import PINNED_STORE, pin_for

_URL = "postgresql://app@db.invalid/ccs?sslmode=verify-full"
_SCHEMA = "ccs_sel_it"
_SECRET = "s3cret-hunter2"


def _postgres_env(**extra: str) -> dict[str, str]:
    return {"CCS_REGISTRY_URL": _URL, "CCS_REGISTRY_SCHEMA": _SCHEMA, **extra}


def _refusal(env: dict[str, str]) -> BackendBindRefused:
    with pytest.raises(BackendBindRefused) as info:
        read_backend_selection(env)
    return info.value


def _assert_not_echoed(err: BaseException, *values: str) -> None:
    for value in values:
        assert value not in str(err)
        assert value not in repr(err)


@pytest.fixture
def no_driver(monkeypatch: pytest.MonkeyPatch) -> None:
    """psycopg made unimportable, as on an install without the extra."""
    monkeypatch.setitem(sys.modules, "psycopg", None)
    monkeypatch.setitem(sys.modules, "psycopg.conninfo", None)


def _stand_in_parser(monkeypatch: pytest.MonkeyPatch, answer: dict[str, str]) -> list[str]:
    """A stand-in for psycopg's URL parser that answers ``answer`` for any
    URL; returns the URLs it was asked to parse."""
    parsed: list[str] = []

    def conninfo_to_dict(url: str) -> dict[str, str]:
        parsed.append(url)
        return dict(answer)

    package = types.ModuleType("psycopg")
    package.ProgrammingError = type("ProgrammingError", (Exception,), {})  # type: ignore[attr-defined]
    conninfo = types.ModuleType("psycopg.conninfo")
    conninfo.conninfo_to_dict = conninfo_to_dict  # type: ignore[attr-defined]
    package.conninfo = conninfo  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "psycopg", package)
    monkeypatch.setitem(sys.modules, "psycopg.conninfo", conninfo)
    return parsed


@pytest.fixture
def stand_in_driver(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The stand-in parser, answering a credential-free URL to a store on
    another host whose certificate libpq verifies."""
    answer = {"user": "app", "host": "db.invalid", "dbname": "ccs", "sslmode": "verify-full"}
    return _stand_in_parser(monkeypatch, answer)


@pytest.fixture
def live_driver() -> None:
    """libpq's own parser: the extra installed, in a run that names a store."""
    if not os.environ.get("CCS_TEST_PG_DSN"):
        pytest.skip("set CCS_TEST_PG_DSN to run the live selection tests")
    pytest.importorskip("psycopg", reason="the live selection tests need the coherent-row extra")


# --- the selection ------------------------------------------------------------


@pytest.mark.parametrize("env", [{}, {"CCS_REGISTRY_URL": ""}], ids=["unset", "empty"])
def test_an_unset_or_empty_url_selects_sqlite_without_the_driver(no_driver: None, env: dict[str, str]) -> None:
    selection = read_backend_selection({**env, "CCS_REGISTRY_SCHEMA": _SCHEMA, "PGPASSWORD": _SECRET})
    assert selection == BackendSelection(kind=SQLITE_BACKEND)
    assert (selection.url, selection.schema, selection.password) == (None, None, None)


@pytest.mark.parametrize(
    ("env", "kind"),
    [
        ({}, SQLITE_BACKEND),
        ({"CCS_REGISTRY_URL": ""}, SQLITE_BACKEND),
        ({"CCS_REGISTRY_URL": _URL}, POSTGRES_BACKEND),
        ({"CCS_REGISTRY_URL": "not a url at all"}, POSTGRES_BACKEND),
        ({"CCS_REGISTRY_URL": " "}, POSTGRES_BACKEND),
    ],
    ids=["unset", "empty", "url", "unparseable", "blank"],
)
def test_the_kind_read_answers_postgres_only_for_a_non_empty_url(
    no_driver: None, env: dict[str, str], kind: str
) -> None:
    assert selected_backend_kind(env) == kind


@pytest.mark.parametrize(
    "status",
    [None, {}, {"registry_backend": "postgres"}],
    ids=["unreadable", "names_no_backend", "postgres"],
)
def test_a_join_without_postgres_selected_checks_nothing(no_driver: None, status: dict[str, object] | None) -> None:
    check_joined_backend(status, {})


def test_a_postgres_selected_join_to_a_postgres_coordinator_passes(no_driver: None) -> None:
    check_joined_backend({"registry_backend": "postgres"}, _postgres_env())


@pytest.mark.parametrize(
    "status",
    [{}, {"registry_backend": "sqlite"}, {"registry_backend": None}],
    ids=["names_no_backend", "names_sqlite", "null"],
)
def test_a_postgres_selected_join_to_a_coordinator_not_on_postgres_is_refused(
    no_driver: None, status: dict[str, object]
) -> None:
    with pytest.raises(BackendBindRefused) as info:
        check_joined_backend(status, _postgres_env())
    assert info.value.cause == BIND_CAUSE_BACKEND_MISMATCH
    assert "CCS_REGISTRY_URL" in str(info.value) and "SQLite" in str(info.value)
    _assert_not_echoed(info.value, _URL, "db.invalid")


def test_a_postgres_selected_join_whose_status_cannot_be_read_is_refused_as_cannot_tell(no_driver: None) -> None:
    with pytest.raises(BackendBindRefused) as info:
        check_joined_backend(None, _postgres_env())
    assert info.value.cause == BIND_CAUSE_BACKEND_MISMATCH
    assert "cannot tell which store the running coordinator serves from" in str(info.value)
    assert "CCS_REGISTRY_URL" in str(info.value)
    _assert_not_echoed(info.value, _URL, "db.invalid")


def test_a_url_without_the_driver_is_refused_naming_the_extra(no_driver: None) -> None:
    err = _refusal(_postgres_env())
    assert err.cause == BIND_CAUSE_DRIVER_MISSING
    assert "coherent-row" in str(err)
    _assert_not_echoed(err, _URL, "db.invalid")


@pytest.mark.parametrize("schema", [None, "", "public", "pg_x"], ids=["unset", "empty", "public", "pg_prefix"])
def test_a_missing_or_unusable_schema_is_refused(stand_in_driver: list[str], schema: str | None) -> None:
    env = {"CCS_REGISTRY_URL": _URL} if schema is None else _postgres_env(CCS_REGISTRY_SCHEMA=schema)
    err = _refusal(env)
    assert err.cause == BIND_CAUSE_CONFIG
    assert "CCS_REGISTRY_SCHEMA" in str(err)


@pytest.mark.parametrize("name", ["PGPASSWORD", "PGSERVICE"])
def test_a_libpq_credential_variable_is_refused(stand_in_driver: list[str], name: str) -> None:
    err = _refusal(_postgres_env(**{name: _SECRET}))
    assert err.cause == BIND_CAUSE_CONFIG
    assert name in str(err)
    _assert_not_echoed(err, _SECRET)


def test_a_libpq_password_file_variable_is_accepted(stand_in_driver: list[str]) -> None:
    selection = read_backend_selection(_postgres_env(PGPASSFILE="/nonexistent/pgpass"))
    assert selection.kind == POSTGRES_BACKEND


def test_a_postgres_selection_keeps_the_url_and_password_out_of_its_repr(
    stand_in_driver: list[str], tmp_path: Path
) -> None:
    password_file = tmp_path / "registry.password"
    password_file.write_text(f"{_SECRET}\n")
    password_file.chmod(0o600)
    selection = read_backend_selection(_postgres_env(CCS_REGISTRY_PASSWORD_FILE=str(password_file)))
    assert stand_in_driver == [_URL]
    assert (selection.kind, selection.url, selection.schema, selection.password) == (
        POSTGRES_BACKEND,
        _URL,
        _SCHEMA,
        _SECRET,
    )
    _assert_not_echoed(selection, _URL, _SECRET)


# --- the password file --------------------------------------------------------


def _private_file(directory: Path, content: bytes = f"{_SECRET}\n".encode(), mode: int = 0o600) -> Path:
    path = directory / "registry.password"
    path.write_bytes(content)
    path.chmod(mode)
    return path


def _relative(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    _private_file(tmp_path)
    monkeypatch.chdir(tmp_path)
    return "registry.password"


def _symlink(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    link = tmp_path / "link.password"
    link.symlink_to(_private_file(tmp_path))
    return str(link)


def _directory(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    # Private, so only the regular-file rule refuses it.
    directory = tmp_path / "registry.password.d"
    directory.mkdir(mode=0o700)
    return str(directory)


def _other_owner(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    path = _private_file(tmp_path)
    inode = path.stat().st_ino
    real_fstat = os.fstat

    def fstat(fd: int) -> os.stat_result:
        found = real_fstat(fd)
        if found.st_ino != inode:
            return found
        fields = list(found[:10])
        fields[stat.ST_UID] = found.st_uid + 1
        return os.stat_result(fields)

    monkeypatch.setattr(os, "fstat", fstat)
    return str(path)


_REFUSED_FILES: dict[str, Callable[[Path, pytest.MonkeyPatch], str]] = {
    "relative": _relative,
    "symlink": _symlink,
    "directory": _directory,
    "mode_0640": lambda tmp, _mp: str(_private_file(tmp, mode=0o640)),
    "mode_0604": lambda tmp, _mp: str(_private_file(tmp, mode=0o604)),
    "empty": lambda tmp, _mp: str(_private_file(tmp, content=b"")),
    "empty_first_line": lambda tmp, _mp: str(_private_file(tmp, content=f"\n{_SECRET}\n".encode())),
    "not_utf8": lambda tmp, _mp: str(_private_file(tmp, content=b"\xff" + _SECRET.encode())),
    "other_owner": _other_owner,
}


@pytest.mark.parametrize("case", list(_REFUSED_FILES))
def test_a_password_file_outside_the_rules_is_refused(
    case: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _REFUSED_FILES[case](tmp_path, monkeypatch)
    with pytest.raises(BackendBindRefused) as info:
        read_password_file(path)
    assert info.value.cause == BIND_CAUSE_CONFIG
    assert "CCS_REGISTRY_PASSWORD_FILE" in str(info.value)
    _assert_not_echoed(info.value, _SECRET)


@pytest.mark.parametrize("mode", [0o600, 0o400], ids=["0600", "0400"])
def test_a_private_password_file_yields_its_first_line(mode: int, tmp_path: Path) -> None:
    path = _private_file(tmp_path, content=f"{_SECRET}\nsecond line\n".encode(), mode=mode)
    assert read_password_file(str(path)) == _SECRET


def test_a_refused_password_file_refuses_the_selection(stand_in_driver: list[str], tmp_path: Path) -> None:
    path = _private_file(tmp_path, mode=0o640)
    err = _refusal(_postgres_env(CCS_REGISTRY_PASSWORD_FILE=str(path)))
    assert err.cause == BIND_CAUSE_CONFIG
    _assert_not_echoed(err, _SECRET)


def _read_password_into(path: str, outcome: list[BackendBindRefused]) -> None:
    try:
        read_password_file(path)
    except BackendBindRefused as exc:
        outcome.append(exc)


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="needs named pipes")
def test_a_fifo_password_file_is_refused_without_waiting_for_a_writer(tmp_path: Path) -> None:
    """A plain open of a FIFO with no writer waits until one appears, so the
    start would hang instead of refusing."""
    path = tmp_path / "registry.password"
    os.mkfifo(path, 0o600)
    outcome: list[BackendBindRefused] = []
    reader = threading.Thread(target=_read_password_into, args=(str(path), outcome), daemon=True)
    reader.start()
    reader.join(timeout=5)
    if reader.is_alive():
        os.close(os.open(path, os.O_WRONLY | os.O_NONBLOCK))  # releases the waiting open
        reader.join(timeout=5)
        pytest.fail("opening the password file waited for a writer")
    assert [exc.cause for exc in outcome] == [BIND_CAUSE_CONFIG]
    assert "is not a regular file" in str(outcome[0])


# --- the transport: a store on another host must be verified -----------------


@pytest.mark.parametrize(
    "params",
    [
        {"host": "db.invalid"},
        {"host": "db.invalid", "sslmode": "prefer"},
        {"host": "db.invalid", "sslmode": "require"},
        {"host": "db.invalid", "sslmode": "disable"},
        {"host": "db.invalid", "sslmode": "VERIFY-FULL"},
        {"host": "10.0.0.5"},
        {"host": "::ffff:10.0.0.5"},
        {"host": "::ffff:127.0.0.1"},
        {"hostaddr": "10.0.0.5"},
        {"host": "localhost", "hostaddr": "10.0.0.5"},
        {"host": "127.0.0.1,db.invalid"},
        {"host": "/var/run/postgresql,db.invalid"},
        {"host": "localhost.db.invalid"},
        {"host": "db.localhost"},
    ],
    ids=[
        "no_sslmode",
        "prefer",
        "require",
        "disable",
        "uppercase",
        "routable_ip",
        "mapped_routable_ip",
        "mapped_loopback",
        "hostaddr_only",
        "hostaddr_beside_localhost",
        "one_of_a_list",
        "beside_a_socket",
        "name_beginning_with_localhost",
        "name_ending_in_localhost",
    ],
)
def test_a_store_on_another_host_without_certificate_verification_is_refused(
    monkeypatch: pytest.MonkeyPatch, params: dict[str, str]
) -> None:
    """Refused before the password file is opened: the file below does not
    exist, and the refusal names the transport, not the file."""
    _stand_in_parser(monkeypatch, params)
    err = _refusal(_postgres_env(CCS_REGISTRY_PASSWORD_FILE="/nonexistent/ccs-password"))
    assert err.cause == BIND_CAUSE_CONFIG
    assert "sslmode=verify-full" in err.detail and "CCS_REGISTRY_INSECURE" in err.detail
    _assert_not_echoed(err, "db.invalid", "10.0.0.5", "CCS_REGISTRY_PASSWORD_FILE")


@pytest.mark.parametrize(
    "params",
    [
        {},
        {"host": ""},
        {"host": "/var/run/postgresql"},
        {"host": "@ccs"},
        {"host": "localhost"},
        {"host": "LocalHost"},
        {"host": "127.0.0.1"},
        {"host": "127.8.9.10"},
        {"host": "::1"},
        {"host": ",/tmp,localhost"},
        {"hostaddr": "127.0.0.1"},
        {"host": "db.invalid", "hostaddr": "10.0.0.5", "sslmode": "verify-ca"},
        {"host": "db.invalid", "sslmode": "verify-full"},
        {"host": "db.invalid", "sslmode": "verify-ca"},
    ],
    ids=[
        "default_socket",
        "empty_host",
        "socket_directory",
        "abstract_socket",
        "localhost",
        "localhost_any_case",
        "loopback_ip",
        "loopback_range",
        "ipv6_loopback",
        "list_of_local",
        "hostaddr_loopback",
        "verify_ca_with_hostaddr",
        "verify_full",
        "verify_ca",
    ],
)
def test_a_local_or_verified_store_is_accepted(monkeypatch: pytest.MonkeyPatch, params: dict[str, str]) -> None:
    _stand_in_parser(monkeypatch, params)
    assert read_backend_selection(_postgres_env()).kind == POSTGRES_BACKEND


@pytest.mark.parametrize(
    ("params", "variables", "accepted"),
    [
        ({"host": "db.invalid"}, {"PGSSLMODE": "verify-full"}, True),
        ({"host": "db.invalid", "sslmode": "require"}, {"PGSSLMODE": "verify-full"}, False),
        ({}, {"PGHOST": "db.invalid"}, False),
        ({}, {"PGHOSTADDR": "10.0.0.5"}, False),
        ({"host": "localhost"}, {"PGHOST": "db.invalid"}, True),
        ({}, {"PGHOST": "db.invalid", "PGSSLMODE": "verify-ca"}, True),
    ],
    ids=["pgsslmode_verifies", "url_sslmode_wins", "pghost", "pghostaddr", "url_host_wins", "pghost_verified"],
)
def test_the_libpq_variables_count_only_where_the_url_sets_no_key(
    monkeypatch: pytest.MonkeyPatch, params: dict[str, str], variables: dict[str, str], accepted: bool
) -> None:
    _stand_in_parser(monkeypatch, params)
    env = _postgres_env(**variables)
    if accepted:
        assert read_backend_selection(env).kind == POSTGRES_BACKEND
    else:
        assert _refusal(env).cause == BIND_CAUSE_CONFIG


@pytest.mark.parametrize("value", ["1", "true", "YES", " on "], ids=["one", "true", "upper", "padded"])
def test_the_insecure_acknowledgement_admits_an_unverified_store_with_a_warning(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, value: str
) -> None:
    _stand_in_parser(monkeypatch, {"host": "db.invalid"})
    with caplog.at_level(logging.WARNING, logger="ccs.coordinator.backend_selection"):
        selection = read_backend_selection(_postgres_env(CCS_REGISTRY_INSECURE=value))
    assert selection.kind == POSTGRES_BACKEND
    warned = [record.getMessage() for record in caplog.records]
    assert len(warned) == 1, warned
    assert "CCS_REGISTRY_INSECURE" in warned[0] and "not verified" in warned[0]
    assert "db.invalid" not in warned[0]


@pytest.mark.parametrize("value", ["", "0", "no", "off", "2"], ids=["empty", "zero", "no", "off", "other"])
def test_an_insecure_acknowledgement_that_is_not_truthy_refuses(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    _stand_in_parser(monkeypatch, {"host": "db.invalid"})
    assert _refusal(_postgres_env(CCS_REGISTRY_INSECURE=value)).cause == BIND_CAUSE_CONFIG


def test_the_acknowledgement_warns_only_where_it_admits_an_unverified_store(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _stand_in_parser(monkeypatch, {"host": "localhost"})
    with caplog.at_level(logging.WARNING, logger="ccs.coordinator.backend_selection"):
        read_backend_selection(_postgres_env(CCS_REGISTRY_INSECURE="1"))
    assert caplog.records == []


# --- the refusal family -------------------------------------------------------


def test_the_cause_set_is_closed_at_eleven() -> None:
    assert BIND_REFUSAL_CAUSES == frozenset(
        {
            "config",
            "driver_missing",
            "state_log",
            "backend_pinned",
            "workspace_moved",
            "pin_unreadable",
            "other_runtime",
            "store_unavailable",
            "store_refused",
            "fold_profile",
            "backend_mismatch",
        }
    )
    assert len(BIND_REFUSAL_CAUSES) == 11
    with pytest.raises(ValueError):
        BackendBindRefused("not_a_cause", "a line")


def test_a_bind_refusal_carries_its_reason_and_cause() -> None:
    err = BackendBindRefused("store_unavailable", "could not reach the store or log in to it")
    assert isinstance(err, CoherenceError)
    assert (err.reason, err.cause) == (BACKEND_BIND_REFUSED_REASON, "store_unavailable")
    assert "could not reach the store or log in to it" in str(err)


def test_an_incomplete_backend_refusal_names_what_is_missing() -> None:
    err = BackendIncomplete(("coordinator_epoch", "complete"))
    assert isinstance(err, BackendBindRefused)
    assert err.reason == BACKEND_INCOMPLETE_REASON
    assert err.cause in BIND_REFUSAL_CAUSES
    assert err.missing == ("coordinator_epoch", "complete")
    assert "coordinator_epoch" in str(err) and "complete" in str(err)


@pytest.mark.parametrize(
    "err",
    [BackendBindRefused("backend_pinned", "the workspace is pinned"), BackendIncomplete(("holds_writer_lock",))],
    ids=["bind_refused", "incomplete"],
)
def test_a_refusal_round_trips_through_pickle(err: BackendBindRefused) -> None:
    # The library's errors pickle whole so they can cross a process boundary;
    # the bytes unpickled here are the ones this test just produced.
    back = pickle.loads(pickle.dumps(err))
    assert type(back) is type(err)
    assert (back.reason, back.cause, str(back)) == (err.reason, err.cause, str(err))
    assert vars(back) == vars(err)


# --- the bind gate and the registry it opens ----------------------------------

_TENANT = "tenant_sel"
# A store the fake driver below fails to reach, and the words its error
# carries, as libpq's would; none of them may reach a refusal.
_STORE_USER = "ccs_sel_login"
_STORE_HOST = "store.invalid"
_STORE_PORT = "6543"
_STORE_URL = f"postgresql://{_STORE_USER}@{_STORE_HOST}:{_STORE_PORT}/ccs"
_DRIVER_TEXT = "password authentication failed"
_FOLD_MEMBERS = ("file_rows_for_fold", "build_fold_index", "merge_fold_group")
# A stub declares a name with this value to leave the name out.
_LEFT_OUT = object()


def _arguments(tmp_path: Path, **extra: object) -> RegistryArguments:
    return RegistryArguments(db_path=tmp_path / ".coherence" / "state.db", **extra)  # type: ignore[arg-type]


def _selection(kind: str) -> BackendSelection:
    if kind == SQLITE_BACKEND:
        return BackendSelection(kind=SQLITE_BACKEND)
    return BackendSelection(kind=POSTGRES_BACKEND, url=_STORE_URL, schema=_SCHEMA, password=_SECRET)


@dataclass
class _Calls:
    """What a stub backend was asked to do."""

    constructed: list[tuple[tuple[object, ...], dict[str, object]]] = field(default_factory=list)
    closed: list[object] = field(default_factory=list)


def _member(self: object, *args: object, **kwargs: object) -> None:
    return None


# What a complete backend declares beyond the registry members.
_DECLARATIONS = {
    "holds_writer_lock": False,
    "fold_index_profile": None,
    "complete": True,
    "is_principal_store_shared": False,
    "liveness_record": R18_LIVENESS_SOURCE,
}


def _stub_backend(calls: _Calls, **declared: object) -> type:
    """A backend class with every registry member and every declaration the
    gate reads, then ``declared`` over them (``_LEFT_OUT`` drops a name). It
    has none of the effect-record verbs. Its constructor and ``close`` record
    into ``calls``."""
    namespace: dict[str, object] = {name: _member for name in MEMBER_CLASSIFICATION}
    namespace["close"] = lambda self: calls.closed.append(self)
    namespace.update(_DECLARATIONS)
    namespace.update(declared)
    namespace = {name: value for name, value in namespace.items() if value is not _LEFT_OUT}
    namespace["__init__"] = lambda self, *args, **kwargs: calls.constructed.append((args, kwargs))
    return type("StubBackend", (), namespace)


@pytest.fixture
def swap_backend(monkeypatch: pytest.MonkeyPatch) -> Callable[[str, type], None]:
    """Puts a class in the backend table under ``kind`` for one test."""

    def swap(kind: str, backend: type) -> None:
        monkeypatch.setitem(backend_selection._BACKENDS, kind, lambda: backend)  # noqa: SLF001

    return swap


class _DriverError(Exception):
    sqlstate: str | None = None


@dataclass
class _RefusingConnection:
    """A connection whose bind statement fails with ``sqlstate``."""

    sqlstate: str
    closed: bool = False

    def cursor(self) -> _RefusingConnection:
        return self

    def __enter__(self) -> _RefusingConnection:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, *args: object) -> None:
        error = _DriverError(f"permission denied for schema {_SCHEMA} on {_STORE_HOST}")
        error.sqlstate = self.sqlstate
        raise error

    def close(self) -> None:
        self.closed = True


@dataclass
class _FakeDriver:
    """psycopg as the binding calls it. ``connect`` records each call, then
    fails as an unreachable store does or, given ``bind_sqlstate``, answers
    a connection whose bind statement fails with it."""

    bind_sqlstate: str | None = None
    connects: list[tuple[tuple[object, ...], dict[str, object]]] = field(default_factory=list)

    def connect(self, *args: object, **kwargs: object) -> _RefusingConnection:
        self.connects.append((args, kwargs))
        if self.bind_sqlstate is None:
            raise _DriverError(
                f'connection to server at "{_STORE_HOST}", port {_STORE_PORT} failed: '
                f'FATAL: {_DRIVER_TEXT} for user "{_STORE_USER}" ({_SECRET})'
            )
        return _RefusingConnection(self.bind_sqlstate)


@pytest.fixture
def fake_driver(monkeypatch: pytest.MonkeyPatch) -> _FakeDriver:
    driver = _FakeDriver()
    module = types.ModuleType("psycopg")
    module.Error = _DriverError  # type: ignore[attr-defined]
    module.InterfaceError = type("InterfaceError", (_DriverError,), {})  # type: ignore[attr-defined]
    module.connect = driver.connect  # type: ignore[attr-defined]
    module.conninfo = types.SimpleNamespace(conninfo_to_dict=lambda dsn: {})  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "psycopg", module)
    return driver


def test_sqlite_is_selected_when_no_url_is_set(no_driver: None, tmp_path: Path) -> None:
    db_path = tmp_path / ".coherence" / "state.db"
    registry = open_selected_registry(read_backend_selection({}), RegistryArguments(db_path=db_path))
    try:
        assert type(registry) is SqliteArtifactRegistry
        assert db_path.is_file()
    finally:
        registry.close()


def test_the_sqlite_registry_declares_what_the_gate_reads() -> None:
    """Plain class constants, never properties: Python 3.11's ``isinstance``
    reads every member of a runtime protocol."""
    assert vars(SqliteArtifactRegistry)["complete"] is True
    assert vars(SqliteArtifactRegistry)["is_principal_store_shared"] is False


def test_sqlite_is_built_with_the_servers_arguments(swap_backend: Callable[[str, type], None], tmp_path: Path) -> None:
    calls = _Calls()
    swap_backend(SQLITE_BACKEND, _stub_backend(calls))
    passed: dict[str, object] = {
        "state_log": [].append,
        "agent_names": {},
        "instance_id": "inst",
        "on_migrated": lambda version: None,
    }
    arguments = _arguments(tmp_path, **passed)
    registry = open_selected_registry(_selection(SQLITE_BACKEND), arguments)
    assert calls.constructed == [((arguments.db_path,), passed)]
    assert calls.closed == [] and registry is not None


def test_postgres_is_built_from_the_selection_requiring_the_coordinator_role(
    swap_backend: Callable[[str, type], None], tmp_path: Path
) -> None:
    calls = _Calls()
    swap_backend(POSTGRES_BACKEND, _stub_backend(calls))
    open_selected_registry(_selection(POSTGRES_BACKEND), _arguments(tmp_path, instance_id="inst"), tenant=_TENANT)
    ((args, kwargs),) = calls.constructed
    # Nothing but the config: retaining versions is never asked of this store.
    assert kwargs == {}
    (config,) = args
    assert (config.dsn, config.schema, config.tenant, config.password) == (_STORE_URL, _SCHEMA, _TENANT, _SECRET)
    assert config.require_app_role is True
    assert not (tmp_path / ".coherence").exists()


_INCOMPLETE: dict[str, tuple[str, object]] = {
    **{f"missing_{name}": (name, _LEFT_OUT) for name in sorted(MEMBER_CLASSIFICATION)},
    "missing_holds_writer_lock": ("holds_writer_lock", _LEFT_OUT),
    "missing_fold_index_profile": ("fold_index_profile", _LEFT_OUT),
    "complete_false": ("complete", False),
    "complete_absent": ("complete", _LEFT_OUT),
    "complete_one": ("complete", 1),
    "is_principal_store_shared_absent": ("is_principal_store_shared", _LEFT_OUT),
    "is_principal_store_shared_one": ("is_principal_store_shared", 1),
    "liveness_record_absent": ("liveness_record", _LEFT_OUT),
    "liveness_record_none": ("liveness_record", None),
    "liveness_record_bare_source": ("liveness_record", LivenessSource.CALLER_TICKS),
    "liveness_record_half_stated": (
        "liveness_record", replace(R18_LIVENESS_SOURCE, survives_authority_failover=None),
    ),
}


@pytest.mark.parametrize("case", list(_INCOMPLETE))
def test_an_incomplete_backend_is_refused_before_any_connection(
    case: str, swap_backend: Callable[[str, type], None], tmp_path: Path
) -> None:
    name, value = _INCOMPLETE[case]
    calls = _Calls()
    swap_backend(SQLITE_BACKEND, _stub_backend(calls, **{name: value}))
    with pytest.raises(BackendIncomplete) as info:
        open_selected_registry(_selection(SQLITE_BACKEND), _arguments(tmp_path))
    assert info.value.missing == (name,)
    assert calls.constructed == []


@pytest.mark.parametrize("kind", [SQLITE_BACKEND, POSTGRES_BACKEND])
def test_a_stub_swapped_into_the_backend_table_is_refused_through_the_servers_call(
    kind: str, swap_backend: Callable[[str, type], None], fake_driver: _FakeDriver, tmp_path: Path
) -> None:
    calls = _Calls()
    swap_backend(kind, _stub_backend(calls, complete=_LEFT_OUT))
    with pytest.raises(BackendIncomplete) as info:
        open_selected_registry(_selection(kind), _arguments(tmp_path), tenant=_TENANT)
    assert info.value.missing == ("complete",)
    assert calls.constructed == [] and fake_driver.connects == []


@pytest.mark.parametrize("inherited", [False, True], ids=["declared_on_the_class", "inherited"])
def test_a_backend_without_the_effect_record_verbs_passes_the_gate(
    inherited: bool, swap_backend: Callable[[str, type], None], tmp_path: Path
) -> None:
    calls = _Calls()
    backend = _stub_backend(calls)
    backend = type("DerivedBackend", (backend,), {}) if inherited else backend
    assert not any(hasattr(backend, verb) for verb in EFFECT_CLASSIFICATION)
    swap_backend(SQLITE_BACKEND, backend)
    registry = open_selected_registry(_selection(SQLITE_BACKEND), _arguments(tmp_path))
    assert type(registry) is backend
    assert len(calls.constructed) == 1 and calls.closed == []


def test_the_in_memory_registry_is_refused_by_the_class_step(
    swap_backend: Callable[[str, type], None], tmp_path: Path
) -> None:
    swap_backend(SQLITE_BACKEND, ArtifactRegistry)
    with pytest.raises(BackendIncomplete) as info:
        open_selected_registry(_selection(SQLITE_BACKEND), _arguments(tmp_path))
    # Declarations only the class step reads, and members of the extended surface.
    assert {"complete", "is_principal_store_shared", "holds_writer_lock", "close", "status_snapshot"} <= set(
        info.value.missing
    )


@pytest.mark.parametrize(
    ("declared", "missing"),
    [
        ({"commit_cas": None}, ("RegistryBase", "SqliteExtended")),
        ({"record_foreign_write": None}, ("ForeignWriteDetection",)),
        ({"holds_writer_lock": True}, _FOLD_MEMBERS),
    ],
    ids=["base_member_none", "detection_member_none", "writer_lock_without_fold_members"],
)
def test_a_backend_that_fails_after_construction_is_closed_and_refused(
    declared: dict[str, object],
    missing: tuple[str, ...],
    swap_backend: Callable[[str, type], None],
    tmp_path: Path,
) -> None:
    """Each name resolves on the class, so only the check on the built
    registry can refuse it: ``isinstance`` against the three registry
    protocols, and, when it holds the single-writer lock, the fold members
    the server then calls."""
    calls = _Calls()
    swap_backend(SQLITE_BACKEND, _stub_backend(calls, **declared))
    with pytest.raises(BackendIncomplete) as info:
        open_selected_registry(_selection(SQLITE_BACKEND), _arguments(tmp_path))
    assert info.value.missing == missing
    assert len(calls.constructed) == 1 and len(calls.closed) == 1


def _write_strict_mode_files(root: Path) -> None:
    coherence = root / ".coherence"
    coherence.mkdir()
    for name in ("tracked.yaml", "strict_mode.yaml"):
        (coherence / name).write_text('- "**/*.md"\n')


@pytest.mark.parametrize("strict_files", [False, True], ids=["no_policy_files", "strict_mode_files"])
def test_a_state_log_sink_with_postgres_is_refused_with_no_registry_built(
    strict_files: bool, fake_driver: _FakeDriver, tmp_path: Path
) -> None:
    if strict_files:
        _write_strict_mode_files(tmp_path)
    emitted: list[dict] = []
    arguments = _arguments(tmp_path, state_log=emitted.append, instance_id="inst")
    with pytest.raises(BackendBindRefused) as info:
        open_selected_registry(_selection(POSTGRES_BACKEND), arguments, tenant=_TENANT)
    assert info.value.cause == BIND_CAUSE_STATE_LOG
    assert "CCS_REGISTRY_URL" in str(info.value)
    assert fake_driver.connects == []
    assert not arguments.db_path.exists() and emitted == []


def _assert_bind_refusal(err: BackendBindRefused, cause: str) -> None:
    assert err.cause == cause
    _assert_not_echoed(err, _STORE_USER, _STORE_HOST, _STORE_PORT, _SECRET, _DRIVER_TEXT, _STORE_URL)
    # The driver's error is not kept either, so no traceback can print it.
    assert err.__context__ is None and err.__cause__ is None


def test_a_store_that_cannot_be_reached_is_refused_never_falling_back(
    fake_driver: _FakeDriver, tmp_path: Path
) -> None:
    with pytest.raises(BackendBindRefused) as info:
        open_selected_registry(_selection(POSTGRES_BACKEND), _arguments(tmp_path), tenant=_TENANT)
    _assert_bind_refusal(info.value, BIND_CAUSE_STORE_UNAVAILABLE)
    assert "could not reach the store or log in to it" in str(info.value)
    assert len(fake_driver.connects) == 1
    assert not (tmp_path / ".coherence").exists()


def test_a_store_that_refuses_the_bind_is_refused_in_the_bindings_own_words(
    fake_driver: _FakeDriver, tmp_path: Path
) -> None:
    fake_driver.bind_sqlstate = "42501"
    with pytest.raises(BackendBindRefused) as info:
        open_selected_registry(_selection(POSTGRES_BACKEND), _arguments(tmp_path), tenant=_TENANT)
    _assert_bind_refusal(info.value, BIND_CAUSE_STORE_REFUSED)
    assert info.value.detail == "the store failed the bind check (sqlstate 42501)"
    assert not (tmp_path / ".coherence").exists()


def test_a_driver_missing_at_construction_is_refused_naming_the_extra(no_driver: None, tmp_path: Path) -> None:
    with pytest.raises(BackendBindRefused) as info:
        open_selected_registry(_selection(POSTGRES_BACKEND), _arguments(tmp_path), tenant=_TENANT)
    _assert_bind_refusal(info.value, BIND_CAUSE_DRIVER_MISSING)
    assert "coherent-row" in str(info.value)


def test_service_imports_no_postgres_symbol() -> None:
    """The coordinator service stays backend-neutral: the server builds its
    registry through the selection, and the service never names the
    binding or its driver."""
    import ccs.coordinator.service as service  # noqa: PLC0415

    text = Path(service.__file__).read_text(encoding="utf-8").lower()
    for name in ("postgres", "psycopg", "backend_selection"):
        assert name not in text, name


def test_the_framework_adapters_keep_the_in_memory_registry_whatever_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CCS_REGISTRY_URL", _URL)
    monkeypatch.setenv("CCS_REGISTRY_SCHEMA", _SCHEMA)
    core = CoherenceAdapterCore()
    assert type(core.registry) is ArtifactRegistry



# --- the server's start: the backend and tenant the workspace pin fixes -----

# A pid no process can have: past every platform's pid limit.
_NO_SUCH_PID = 2**30
_SELECTION_VARIABLES = (
    "CCS_REGISTRY_URL",
    "CCS_REGISTRY_SCHEMA",
    "CCS_REGISTRY_PASSWORD_FILE",
    "PGPASSWORD",
    "PGSERVICE",
)


@pytest.fixture
def select_backend(monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest) -> Callable[[str], None]:
    """Sets the coordinator's own environment to select ``kind``; for
    Postgres, the URL parse is the stand-in's. Nothing is selected until it
    is called, whatever the shell running the tests sets."""
    for name in _SELECTION_VARIABLES:
        monkeypatch.delenv(name, raising=False)

    def select(kind: str) -> None:
        if kind == POSTGRES_BACKEND:
            request.getfixturevalue("stand_in_driver")
            monkeypatch.setenv("CCS_REGISTRY_URL", _STORE_URL)
            monkeypatch.setenv("CCS_REGISTRY_SCHEMA", _SCHEMA)

    return select


@pytest.fixture
def postgres_stub(swap_backend: Callable[[str, type], None]) -> _Calls:
    """A complete stand-in for the Postgres binding: a server starts on it,
    and each construction records the config, so the tenant it was bound
    under. It reports :data:`PINNED_STORE` as its store's id."""
    calls = _Calls()
    swap_backend(POSTGRES_BACKEND, _stub_backend(calls, store_incarnation=PINNED_STORE))
    return calls


_FOLDS_NOTHING = FoldProfileResult(profile="none", status="classified")


@dataclass
class _Disk:
    """The workspace disk as the stand-in probe answers it: ``answer`` when
    the start holds a lock; without one, the real probe's answer, which runs
    no vector. ``lock_states`` records the lock state of each probe."""

    answer: FoldProfileResult = _FOLDS_NOTHING
    lock_states: list[str] = field(default_factory=list)


@pytest.fixture
def stand_in_disk(monkeypatch: pytest.MonkeyPatch) -> _Disk:
    """A workspace disk that folds no names until a test says otherwise,
    whatever disk the tests run on."""
    disk = _Disk()
    real_probe = fs_profile.probe_fold_profile

    def probe(probe_input: fs_profile.FoldProbeInput) -> FoldProfileResult:
        disk.lock_states.append(probe_input.lock_state)
        return disk.answer if probe_input.lock_state == "held" else real_probe(probe_input)

    monkeypatch.setattr(fs_profile, "probe_fold_profile", probe)
    return disk


def _bound_tenants(calls: _Calls) -> list[str]:
    return [args[0].tenant for args, _ in calls.constructed]


def _start(root: Path, **kwargs: object) -> CoordinatorHTTPServer:
    """A server started at ``root`` and shut down at once: it only has to
    get through construction."""
    server = CoordinatorHTTPServer(root, port=0, **kwargs)
    server.shutdown()
    return server


def _refused_start(root: Path, **kwargs: object) -> BackendBindRefused:
    with pytest.raises(BackendBindRefused) as info:
        _start(root, **kwargs)
    return info.value


def _assert_pin_line(err: BackendBindRefused, root: Path, pin: BackendPin) -> None:
    """The line names the pin and says to remove it after draining; it never
    suggests deleting a store, and carries nothing the pin holds."""
    assert str(pin_path(root)) in err.detail and "after draining" in err.detail
    assert not any(word in err.detail.lower() for word in ("delete", "drop", "state.db"))
    _assert_not_echoed(err, pin.tenant, pin.host)


def _pre_read(server: CoordinatorHTTPServer) -> tuple[int, dict[str, object]]:
    """One pre-read of a tracked file, as a hook sends it."""
    return _pre_read_at(server.coordinator_root, server.port)


def _pre_read_at(root: Path, port: int) -> tuple[int, dict[str, object]]:
    """One pre-read of a tracked file from the coordinator serving ``root``
    on ``port``."""
    return _post_at(root, port, "/hooks/pre-read", {"path": "CLAUDE.md", "content_hash": "0" * 64})


def _post_at(root: Path, port: int, route: str, body: dict[str, object]) -> tuple[int, dict[str, object]]:
    """``body`` posted to ``route`` of the coordinator serving ``root`` on
    ``port``, from a session of its own unless it names one."""
    data = json.dumps({"session_id": str(uuid4()), **body}).encode()
    return _answer(
        urllib.request.Request(f"http://127.0.0.1:{port}{route}", data=data, method="POST", headers=_hook_headers(root))
    )


def _status_at(root: Path, port: int) -> tuple[int, dict[str, object]]:
    """``/status`` from the coordinator serving ``root`` on ``port``."""
    return _answer(urllib.request.Request(f"http://127.0.0.1:{port}/status", headers=_hook_headers(root)))


def _hook_headers(root: Path) -> dict[str, str]:
    return {"Authorization": f"Bearer {load_secret(root)}", "Host": "127.0.0.1", "Content-Type": "application/json"}


def _answer(request: urllib.request.Request) -> tuple[int, dict[str, object]]:
    with urllib.request.urlopen(request, timeout=10) as response:
        return response.status, json.loads(response.read())


def test_a_server_with_no_url_and_no_pin_serves_from_sqlite_as_before(
    select_backend: Callable[[str], None], no_driver: None, tmp_path: Path
) -> None:
    server = CoordinatorHTTPServer(tmp_path, port=0, instance_id="as-before")
    try:
        server.serve_in_thread()
        assert _pre_read(server) == (200, {"status": "fresh", "version": 1})
        assert type(server.registry) is SqliteArtifactRegistry
        assert server.registry_backend == SQLITE_BACKEND
    finally:
        server.shutdown()
    assert (tmp_path / ".coherence" / "state.db").is_file()
    assert not pin_path(tmp_path).exists()


def test_a_sqlite_start_on_a_postgres_pinned_workspace_is_refused_before_its_store_exists(
    select_backend: Callable[[str], None], tmp_path: Path
) -> None:
    pin = pin_for(tmp_path)
    write_pin(tmp_path, pin)
    err = _refused_start(tmp_path)
    assert err.cause == BIND_CAUSE_BACKEND_PINNED
    assert "CCS_REGISTRY_URL" in err.detail
    _assert_pin_line(err, tmp_path, pin)
    assert not (tmp_path / ".coherence" / "state.db").exists()
    assert read_pin(tmp_path) == pin


@pytest.mark.parametrize("kind", [POSTGRES_BACKEND, SQLITE_BACKEND], ids=["url_set", "url_unset"])
@pytest.mark.parametrize("moved", ["another_host", "another_root"])
def test_a_pin_written_on_another_host_or_at_another_root_is_refused_as_moved(
    kind: str,
    moved: str,
    select_backend: Callable[[str], None],
    postgres_stub: _Calls,
    tmp_path: Path,
) -> None:
    select_backend(kind)
    elsewhere = {
        "another_host": {"host": stamp_of(HostIdentity("0" * 32, "another-host"))},
        "another_root": {"root": native_spelling(tmp_path / "original")},
    }[moved]
    pin = pin_for(tmp_path, **elsewhere)
    write_pin(tmp_path, pin)
    err = _refused_start(tmp_path)
    assert err.cause == BIND_CAUSE_WORKSPACE_MOVED
    _assert_pin_line(err, tmp_path, pin)
    assert postgres_stub.constructed == []
    assert not (tmp_path / ".coherence" / "state.db").exists()
    assert read_pin(tmp_path) == pin


def test_a_first_postgres_start_pins_its_minted_tenant_and_the_next_start_reuses_it(
    select_backend: Callable[[str], None], postgres_stub: _Calls, stand_in_disk: _Disk, tmp_path: Path
) -> None:
    select_backend(POSTGRES_BACKEND)
    first = _start(tmp_path, holds_workspace_lock=True)
    pin = read_pin(tmp_path)
    assert pin == BackendPin(POSTGRES_BACKEND, pin.tenant, native_spelling(tmp_path), host_stamp(), PINNED_STORE)
    assert stat.S_IMODE(pin_path(tmp_path).stat().st_mode) == 0o600
    pinned_bytes = pin_path(tmp_path).read_bytes()
    second = _start(tmp_path, holds_workspace_lock=True)
    assert _bound_tenants(postgres_stub) == [pin.tenant, pin.tenant]
    assert pin_path(tmp_path).read_bytes() == pinned_bytes
    assert first.registry_backend == second.registry_backend == POSTGRES_BACKEND
    assert not (tmp_path / ".coherence" / "state.db").exists()


def test_a_first_postgres_start_pins_the_bound_stores_id_never_the_coordinator_epoch(
    select_backend: Callable[[str], None], swap_backend: Callable[[str, type], None], stand_in_disk: _Disk,
    tmp_path: Path,
) -> None:
    """The pin records the store's incarnation id, read from the binding's
    own member: the coordinator epoch is the registry contract's to change.
    A second start leaves the pin as the first wrote it."""
    calls = _Calls()
    swap_backend(POSTGRES_BACKEND, _stub_backend(calls, coordinator_epoch="c" * 32, store_incarnation="d" * 32))
    select_backend(POSTGRES_BACKEND)
    _start(tmp_path, holds_workspace_lock=True)
    written = json.loads(pin_path(tmp_path).read_bytes())
    assert (written["store"], written["format"], type(written["format"])) == ("d" * 32, 1, int)
    pinned_bytes = pin_path(tmp_path).read_bytes()
    _start(tmp_path, holds_workspace_lock=True)
    assert pin_path(tmp_path).read_bytes() == pinned_bytes


_NO_STORE_ID = {
    "absent": _LEFT_OUT,
    "empty": "",
    "none": None,
    "uppercase": "D" * 32,
    "hyphenated": "dddddddd-dddd-dddd-dddd-dddddddddddd",
}


@pytest.mark.parametrize("case", list(_NO_STORE_ID))
def test_a_first_postgres_start_on_a_store_with_no_usable_id_is_refused_with_nothing_written(
    case: str,
    select_backend: Callable[[str], None],
    swap_backend: Callable[[str, type], None],
    stand_in_disk: _Disk,
    tmp_path: Path,
) -> None:
    """A first start never serves without writing its pin, and never writes
    a pin that records no store: it refuses before the disk probe, the
    secret and the port, and closes the store."""
    calls = _Calls()
    swap_backend(POSTGRES_BACKEND, _stub_backend(calls, store_incarnation=_NO_STORE_ID[case]))
    select_backend(POSTGRES_BACKEND)
    err = _refused_start(tmp_path, holds_workspace_lock=True)
    assert err.cause == BIND_CAUSE_STORE_REFUSED
    assert len(calls.constructed) == 1 and len(calls.closed) == 1
    assert stand_in_disk.lock_states == []
    assert not pin_path(tmp_path).exists()
    assert not (tmp_path / ".coherence" / "hook.secret").exists()
    assert not (tmp_path / ".coherence" / "state.db").exists()


def _pinned_to(root: Path, store: str) -> BackendPin:
    """``root`` pinned, by a first start on this host, to ``store``."""
    pin = pin_for(root, store=store)
    write_pin(root, pin)
    return pin


def _assert_refused_on_another_store(err: BackendBindRefused, root: Path, pin: BackendPin) -> None:
    """The line names the pin, both variables that select a store, the ways
    a store can be another, and removing the pin after draining; it carries
    neither the pin's store nor the bound one."""
    assert err.cause == BIND_CAUSE_STORE_REFUSED
    _assert_pin_line(err, root, pin)
    assert "CCS_REGISTRY_URL" in err.detail and "CCS_REGISTRY_SCHEMA" in err.detail
    assert "provisioned again" in err.detail
    _assert_not_echoed(err, pin.store, "b" * 32, "c" * 32, "d" * 32)


def test_a_pinned_postgres_start_bound_to_another_store_is_refused_before_it_serves(
    select_backend: Callable[[str], None],
    swap_backend: Callable[[str, type], None],
    stand_in_disk: _Disk,
    tmp_path: Path,
) -> None:
    """A URL or schema naming another database, another schema, or the same
    schema provisioned again binds the pinned tenant on a store that does
    not hold it. The start refuses before the disk probe, the secret and the
    port, closes the store, and leaves the pin as it was."""
    pin = _pinned_to(tmp_path, "a" * 32)
    pinned_bytes = pin_path(tmp_path).read_bytes()
    calls = _Calls()
    swap_backend(POSTGRES_BACKEND, _stub_backend(calls, store_incarnation="b" * 32))
    select_backend(POSTGRES_BACKEND)
    err = _refused_start(tmp_path, holds_workspace_lock=True)
    _assert_refused_on_another_store(err, tmp_path, pin)
    assert _bound_tenants(calls) == [pin.tenant] and len(calls.closed) == 1
    assert stand_in_disk.lock_states == []
    assert pin_path(tmp_path).read_bytes() == pinned_bytes
    assert not (tmp_path / ".coherence" / "hook.secret").exists()
    assert not (tmp_path / ".coherence" / "state.db").exists()


def test_the_store_check_runs_before_the_disk_check(
    select_backend: Callable[[str], None],
    swap_backend: Callable[[str, type], None],
    stand_in_disk: _Disk,
    tmp_path: Path,
) -> None:
    """On a disk the start would refuse, the store mismatch is what is
    reported: the store is checked before anything past the bind runs."""
    stand_in_disk.answer = FoldProfileResult(profile="caseless", status="classified")
    pin = _pinned_to(tmp_path, "a" * 32)
    swap_backend(POSTGRES_BACKEND, _stub_backend(_Calls(), store_incarnation="b" * 32))
    select_backend(POSTGRES_BACKEND)
    err = _refused_start(tmp_path, holds_workspace_lock=True)
    _assert_refused_on_another_store(err, tmp_path, pin)
    assert stand_in_disk.lock_states == []


@pytest.mark.parametrize(
    ("pinned", "serves"), [("c" * 32, False), ("d" * 32, True)], ids=["pinned_epoch", "pinned_store"]
)
def test_a_pinned_start_compares_the_bound_stores_id_never_the_coordinator_epoch(
    pinned: str,
    serves: bool,
    select_backend: Callable[[str], None],
    swap_backend: Callable[[str, type], None],
    stand_in_disk: _Disk,
    tmp_path: Path,
) -> None:
    """A binding whose coordinator epoch is ``c``s and whose store is ``d``s:
    a pin holding the epoch is refused, and one holding the store serves and
    is left as it was."""
    pin = _pinned_to(tmp_path, pinned)
    pinned_bytes = pin_path(tmp_path).read_bytes()
    stub = _stub_backend(_Calls(), coordinator_epoch="c" * 32, store_incarnation="d" * 32)
    swap_backend(POSTGRES_BACKEND, stub)
    select_backend(POSTGRES_BACKEND)
    if serves:
        assert _start(tmp_path, holds_workspace_lock=True).registry_backend == POSTGRES_BACKEND
    else:
        _assert_refused_on_another_store(_refused_start(tmp_path, holds_workspace_lock=True), tmp_path, pin)
    assert pin_path(tmp_path).read_bytes() == pinned_bytes


@pytest.mark.parametrize("case", list(_NO_STORE_ID))
def test_a_pinned_postgres_start_on_a_store_with_no_usable_id_is_refused(
    case: str,
    select_backend: Callable[[str], None],
    swap_backend: Callable[[str, type], None],
    stand_in_disk: _Disk,
    tmp_path: Path,
) -> None:
    """A store that cannot be named is never taken for the pinned one, and
    the refusal says the store has no id, not that it is another store."""
    _pinned_to(tmp_path, PINNED_STORE)
    pinned_bytes = pin_path(tmp_path).read_bytes()
    calls = _Calls()
    swap_backend(POSTGRES_BACKEND, _stub_backend(calls, store_incarnation=_NO_STORE_ID[case]))
    select_backend(POSTGRES_BACKEND)
    err = _refused_start(tmp_path, holds_workspace_lock=True)
    assert err.cause == BIND_CAUSE_STORE_REFUSED
    assert "reports no store id" in err.detail and "provisioned again" not in err.detail
    assert len(calls.closed) == 1 and stand_in_disk.lock_states == []
    assert pin_path(tmp_path).read_bytes() == pinned_bytes


def test_a_postgres_start_refused_at_bind_writes_no_pin(
    select_backend: Callable[[str], None], swap_backend: Callable[[str, type], None], tmp_path: Path
) -> None:
    calls = _Calls()

    def unreachable(self: object, *args: object, **kwargs: object) -> None:
        calls.constructed.append((args, kwargs))
        raise CasRetryable(None, "connect")

    swap_backend(POSTGRES_BACKEND, type("UnreachableBackend", (_stub_backend(calls),), {"__init__": unreachable}))
    select_backend(POSTGRES_BACKEND)
    err = _refused_start(tmp_path)
    assert err.cause == BIND_CAUSE_STORE_UNAVAILABLE
    assert len(calls.constructed) == 1
    assert not pin_path(tmp_path).exists()
    assert not (tmp_path / ".coherence" / "state.db").exists()


def test_a_pin_write_that_fails_closes_the_port_and_the_store(
    select_backend: Callable[[str], None],
    postgres_stub: _Calls,
    stand_in_disk: _Disk,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """The pin is written after the port is bound, so a failed write must
    close both: a kept traceback would otherwise hold them open."""
    closed_ports: list[object] = []
    server_close = coordinator_server._ThreadingHTTPServer.server_close  # noqa: SLF001

    def record_close(self: object) -> None:
        closed_ports.append(self)
        server_close(self)

    def fail(*args: object) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(coordinator_server._ThreadingHTTPServer, "server_close", record_close)  # noqa: SLF001
    monkeypatch.setattr(coordinator_server, "write_pin", fail)
    select_backend(POSTGRES_BACKEND)
    with pytest.raises(OSError, match="No space left"):
        CoordinatorHTTPServer(tmp_path, port=0, holds_workspace_lock=True)
    assert len(closed_ports) == 1 and len(postgres_stub.closed) == 1
    assert not pin_path(tmp_path).exists()


@pytest.mark.parametrize("pinned_elsewhere", [False, True], ids=["no_pin", "pin_from_another_host"])
def test_a_server_feeding_a_state_log_with_postgres_selected_is_refused_with_no_registry_built(
    pinned_elsewhere: bool, select_backend: Callable[[str], None], postgres_stub: _Calls, tmp_path: Path
) -> None:
    """The state-log refusal comes first: whatever the workspace holds, the
    configuration cannot be served."""
    if pinned_elsewhere:
        write_pin(tmp_path, pin_for(tmp_path, host=stamp_of(HostIdentity("", "another-host"))))
    select_backend(POSTGRES_BACKEND)
    emitted: list[dict] = []
    err = _refused_start(tmp_path, state_log=emitted.append, instance_id="state-log")
    assert err.cause == BIND_CAUSE_STATE_LOG
    assert postgres_stub.constructed == [] and emitted == []
    assert not (tmp_path / ".coherence" / "state.db").exists()


def _node_pid_file(root: Path, pid: int) -> None:
    coherence = root / ".coherence"
    coherence.mkdir(exist_ok=True)
    (coherence / "server.pid").write_text(f"{pid}\n43123\nbackend=node\n")


def test_a_postgres_start_beside_a_running_node_coordinator_is_refused_before_the_factory(
    select_backend: Callable[[str], None], postgres_stub: _Calls, tmp_path: Path
) -> None:
    _node_pid_file(tmp_path, os.getpid())
    select_backend(POSTGRES_BACKEND)
    err = _refused_start(tmp_path)
    assert err.cause == BIND_CAUSE_OTHER_RUNTIME
    assert "Node coordinator" in err.detail and "server.pid" in err.detail
    assert postgres_stub.constructed == []
    assert not pin_path(tmp_path).exists()


def test_a_node_pid_file_naming_no_running_process_lets_a_postgres_start_through(
    select_backend: Callable[[str], None], postgres_stub: _Calls, stand_in_disk: _Disk, tmp_path: Path
) -> None:
    _node_pid_file(tmp_path, _NO_SUCH_PID)
    select_backend(POSTGRES_BACKEND)
    _start(tmp_path, holds_workspace_lock=True)
    assert len(postgres_stub.constructed) == 1
    assert read_pin(tmp_path) is not None


def test_a_sqlite_start_beside_a_running_node_coordinator_is_unchanged(
    select_backend: Callable[[str], None], tmp_path: Path
) -> None:
    _node_pid_file(tmp_path, os.getpid())
    server = _start(tmp_path, instance_id="beside-node")
    assert server.registry_backend == SQLITE_BACKEND
    assert (tmp_path / ".coherence" / "state.db").is_file()


# --- /status: the store the coordinator serves from ------------------------------

_STATUS_TIERS = {
    "metrics": ("/status?detail=metrics", {}),
    "minimal": ("/status", {}),
    "full": ("/status?detail=full", {"Coherence-Local-Operator": "true"}),
}


def _status_tier_at(root: Path, port: int, tier: str) -> tuple[int, dict[str, object]]:
    """``/status`` at ``tier`` from the coordinator serving ``root`` on ``port``."""
    path, extra = _STATUS_TIERS[tier]
    request = urllib.request.Request(f"http://127.0.0.1:{port}{path}", headers={**_hook_headers(root), **extra})
    return _answer(request)


def test_a_postgres_backed_status_names_its_backend_and_the_bindings_schema_version(
    select_backend: Callable[[str], None], postgres_stub: _Calls, stand_in_disk: _Disk, tmp_path: Path
) -> None:
    """The counters every tier carries name the store the coordinator serves
    from: ``registry_backend`` and the Postgres binding's schema version, not
    the SQLite store's."""
    select_backend(POSTGRES_BACKEND)
    server = CoordinatorHTTPServer(tmp_path, port=0, holds_workspace_lock=True)
    try:
        server.serve_in_thread()
        status, body = _status_tier_at(tmp_path, server.port, "metrics")
    finally:
        server.shutdown()
    assert status == 200, body
    assert body["registry_backend"] == POSTGRES_BACKEND
    assert body["registry_schema_version"] == SCHEMA_VERSION


# --- the server's start: the disk a Postgres store needs ----------------------


def test_a_postgres_start_through_the_lifecycle_probes_its_disk_under_the_workspace_lock(
    select_backend: Callable[[str], None], postgres_stub: _Calls, stand_in_disk: _Disk, tmp_path: Path
) -> None:
    """The lifecycle builds the coordinator while it holds the workspace lock
    and says so; a Postgres store has no writer lock of its own."""
    select_backend(POSTGRES_BACKEND)
    handle = ensure_coordinator_handle(tmp_path)
    try:
        assert handle is not None and handle.outcome is SpawnOutcome.BOUND
        assert stand_in_disk.lock_states == ["held"]
        assert read_pin(tmp_path) is not None
    finally:
        stop_coordinator(tmp_path)


# The settings that leave no sweep running, or one that ends nothing.
_SWEEP_OFF: dict[str, tuple[str, float]] = {
    "interval_zero": ("sweep_interval_sec", 0),
    "interval_negative": ("sweep_interval_sec", -1),
    "heartbeat_timeout": ("grant_heartbeat_timeout_sec", 0),
    "max_hold": ("grant_max_hold_sec", 0),
    "transient_timeout": ("transient_timeout_sec", 0),
}
# On a Postgres store, also the values its sweep cannot use: it refuses a
# threshold that is not a finite number, and no wait can last such an interval.
_STORE_SWEEP_OFF: dict[str, tuple[str, float | None]] = {
    **_SWEEP_OFF,
    "interval_infinite": ("sweep_interval_sec", math.inf),
    "interval_nan": ("sweep_interval_sec", math.nan),
    "interval_too_long_to_wait": ("sweep_interval_sec", 1e11),
    "interval_none": ("sweep_interval_sec", None),
    "heartbeat_timeout_infinite": ("grant_heartbeat_timeout_sec", math.inf),
    "max_hold_infinite": ("grant_max_hold_sec", math.inf),
    "max_hold_nan": ("grant_max_hold_sec", math.nan),
    "max_hold_none": ("grant_max_hold_sec", None),
    "max_hold_bool": ("grant_max_hold_sec", True),
    "transient_timeout_nan": ("transient_timeout_sec", math.nan),
}
_A_DEAD_COORDINATORS_LINES = f"{_NO_SUCH_PID}\n65000\n"


def _start_refused_with(root: Path, config: LifecycleConfig) -> BackendBindRefused:
    try:
        with pytest.raises(BackendBindRefused) as info:
            ensure_coordinator_handle(root, config=config)
    finally:
        stop_coordinator(root)  # stops nothing unless the start served
    return info.value


def _lock_is_free(pid_file: Path) -> bool:
    with pid_file.open("r+") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return False
    return True


@pytest.mark.parametrize("lines", ["", _A_DEAD_COORDINATORS_LINES], ids=["fresh", "after-a-dead-coordinator"])
@pytest.mark.parametrize("case", _STORE_SWEEP_OFF)
def test_postgres_start_refuses_disabled_sweep(
    case: str, lines: str, select_backend: Callable[[str], None], postgres_stub: _Calls, tmp_path: Path
) -> None:
    """Only the sweep ends the grant of an agent that went silent, so a store
    several workspaces may use is not served without one. The refusal comes
    before the coordinator is built, and leaves the lock and the pid file as
    the start found them."""
    setting, value = _STORE_SWEEP_OFF[case]
    pid_file = tmp_path / ".coherence" / "server.pid"
    pid_file.parent.mkdir(mode=0o700)
    pid_file.write_text(lines)
    select_backend(POSTGRES_BACKEND)

    err = _start_refused_with(tmp_path, LifecycleConfig(**{setting: value}))

    _assert_bind_refusal(err, BIND_CAUSE_CONFIG)
    assert err.detail.count(f"{setting} is {value}") == 1 and "CCS_REGISTRY_URL" in err.detail
    assert [other for other, _ in _SWEEP_OFF.values() if other != setting and other in err.detail] == []
    assert pid_file.read_text() == lines and _lock_is_free(pid_file)
    assert postgres_stub.constructed == [] and not pin_path(tmp_path).exists()


def test_a_refused_start_names_every_setting_that_stops_the_sweep(
    select_backend: Callable[[str], None], postgres_stub: _Calls, tmp_path: Path
) -> None:
    select_backend(POSTGRES_BACKEND)
    err = _start_refused_with(tmp_path, LifecycleConfig(**dict(_SWEEP_OFF.values())))
    assert [setting for setting, _ in _SWEEP_OFF.values() if setting not in err.detail] == []
    assert postgres_stub.constructed == []


def test_a_postgres_start_serves_at_the_smallest_settings_the_sweep_can_use(
    select_backend: Callable[[str], None], postgres_stub: _Calls, stand_in_disk: _Disk, tmp_path: Path
) -> None:
    select_backend(POSTGRES_BACKEND)
    smallest = LifecycleConfig(
        sweep_interval_sec=0.5, transient_timeout_sec=1, grant_heartbeat_timeout_sec=1, grant_max_hold_sec=1
    )
    handle = ensure_coordinator_handle(tmp_path, config=smallest)
    try:
        assert handle is not None and handle.outcome is SpawnOutcome.BOUND
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize("case", _SWEEP_OFF)
def test_a_sqlite_start_serves_with_the_sweep_off(
    case: str, select_backend: Callable[[str], None], tmp_path: Path
) -> None:
    select_backend(SQLITE_BACKEND)
    handle = ensure_coordinator_handle(tmp_path, config=LifecycleConfig(idle_shutdown_sec=0, **dict([_SWEEP_OFF[case]])))
    try:
        assert handle is not None and handle.outcome is SpawnOutcome.BOUND
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize(
    ("settings", "reported"),
    [
        ({"sweep_interval_sec": 0, "grant_heartbeat_timeout_sec": None}, (None, None)),
        ({"grant_max_hold_sec": math.inf}, (600, math.inf)),
    ],
    ids=["sweep-off-and-no-timeout", "no-longest-hold"],
)
def test_a_sqlite_start_serves_with_settings_only_a_store_sweep_refuses(
    settings: dict[str, float | None],
    reported: tuple[float | None, float | None],
    select_backend: Callable[[str], None],
    tmp_path: Path,
) -> None:
    select_backend(SQLITE_BACKEND)
    config = LifecycleConfig(idle_shutdown_sec=0, **settings)
    assert lifecycle._published_sweep_thresholds(config) == reported
    handle = ensure_coordinator_handle(tmp_path, config=config)
    try:
        assert handle is not None and handle.outcome is SpawnOutcome.BOUND
    finally:
        stop_coordinator(tmp_path)


def test_a_sweep_off_call_joins_the_postgres_coordinator_that_already_runs(
    select_backend: Callable[[str], None], postgres_stub: _Calls, stand_in_disk: _Disk, tmp_path: Path
) -> None:
    """The settings are the running coordinator's: a call that starts nothing
    has no sweep to turn off."""
    select_backend(POSTGRES_BACKEND)
    started = ensure_coordinator_handle(tmp_path)
    try:
        joined = ensure_coordinator_handle(tmp_path, config=LifecycleConfig(sweep_interval_sec=0))
        assert started is not None and joined is not None
        assert joined.outcome is SpawnOutcome.JOINED_SAME_PROCESS and joined.port == started.port
    finally:
        stop_coordinator(tmp_path)


def _cannot_tell(reason: str) -> FoldProfileResult:
    return FoldProfileResult(profile="none", status="cannot_tell", reason=reason)


# Every answer but a disk classified as folding nothing, with the words the
# refusal must name: the profile, or why the disk could not be classified.
_REFUSED_DISKS: dict[str, tuple[FoldProfileResult, str]] = {
    "caseless": (FoldProfileResult(profile="caseless", status="classified"), "caseless"),
    "nfd": (FoldProfileResult(profile="nfd", status="classified"), "nfd"),
    "unknown_answers": (
        _cannot_tell("answers 10000000000 match no known profile"),
        "answers 10000000000 match no known profile",
    ),
    "stale_entries": (_cannot_tell("stale probe entries left in place"), "stale probe entries left in place"),
    "another_device": (_cannot_tell("coherence dir on another device"), "coherence dir on another device"),
    "failed_step": (_cannot_tell("vector 2 could not be created: EACCES"), "vector 2 could not be created: EACCES"),
}


@pytest.mark.parametrize("case", list(_REFUSED_DISKS))
def test_a_postgres_start_on_a_disk_not_classified_as_folding_nothing_is_refused_and_writes_no_pin(
    case: str, select_backend: Callable[[str], None], postgres_stub: _Calls, stand_in_disk: _Disk, tmp_path: Path
) -> None:
    stand_in_disk.answer, named = _REFUSED_DISKS[case]
    select_backend(POSTGRES_BACKEND)
    err = _refused_start(tmp_path, holds_workspace_lock=True)
    assert err.cause == BIND_CAUSE_FOLD_PROFILE
    assert named in err.detail
    assert stand_in_disk.lock_states == ["held"]
    assert len(postgres_stub.constructed) == 1 and len(postgres_stub.closed) == 1
    assert not pin_path(tmp_path).exists()
    assert not (tmp_path / ".coherence" / "state.db").exists()


def test_a_direct_postgres_construction_without_the_workspace_lock_probes_unlocked_and_is_refused(
    select_backend: Callable[[str], None], postgres_stub: _Calls, stand_in_disk: _Disk, tmp_path: Path
) -> None:
    select_backend(POSTGRES_BACKEND)
    err = _refused_start(tmp_path)
    assert err.cause == BIND_CAUSE_FOLD_PROFILE
    assert "unlocked" in err.detail
    assert stand_in_disk.lock_states == ["unlocked"]
    assert len(postgres_stub.closed) == 1
    assert not pin_path(tmp_path).exists()


def test_a_postgres_start_through_the_lifecycle_on_a_disk_that_folds_case_is_refused_before_serving(
    select_backend: Callable[[str], None], postgres_stub: _Calls, stand_in_disk: _Disk, tmp_path: Path
) -> None:
    """As on a default macOS disk: the start refuses before any port is
    written, and no pin fixes the workspace to Postgres."""
    stand_in_disk.answer = FoldProfileResult(profile="caseless", status="classified")
    select_backend(POSTGRES_BACKEND)
    try:
        with pytest.raises(BackendBindRefused) as info:
            ensure_coordinator_handle(tmp_path)
    finally:
        stop_coordinator(tmp_path)  # stops nothing unless the start served
    assert info.value.cause == BIND_CAUSE_FOLD_PROFILE
    assert stand_in_disk.lock_states == ["held"]
    assert (tmp_path / ".coherence" / "server.pid").read_text() == ""
    assert not pin_path(tmp_path).exists()


@pytest.mark.parametrize("case", ["caseless", "nfd", "unknown_answers"])
def test_a_sqlite_start_serves_on_whatever_disk_its_probe_finds(
    case: str, select_backend: Callable[[str], None], stand_in_disk: _Disk, tmp_path: Path
) -> None:
    stand_in_disk.answer = _REFUSED_DISKS[case][0]
    select_backend(SQLITE_BACKEND)
    server = _start(tmp_path, holds_workspace_lock=True, instance_id="any-disk")
    assert server.fold_profile == stand_in_disk.answer
    assert stand_in_disk.lock_states == ["held"]


@pytest.mark.usefixtures("two_writer_store")
def test_the_workspace_lock_does_not_stand_in_for_a_sqlite_stores_writer_lock(
    select_backend: Callable[[str], None], stand_in_disk: _Disk, tmp_path: Path
) -> None:
    """A SQLite start probes under its store's writer lock or not at all,
    whatever its caller holds."""
    select_backend(SQLITE_BACKEND)
    server = _start(tmp_path, holds_workspace_lock=True, instance_id="no-writer-lock")
    assert stand_in_disk.lock_states == ["unlocked"]
    assert server.fold_profile == FoldProfileResult(profile="none", status="cannot_tell", reason="unlocked")


# --- live: libpq's own parser -------------------------------------------------


@pytest.mark.real_substrate
@pytest.mark.parametrize(
    "url",
    [
        f"postgresql://app:{_SECRET}@db.invalid/ccs",
        f"postgresql://app@db.invalid/ccs?password={_SECRET}",
        f"host=db.invalid dbname=ccs password={_SECRET}",
        f"postgresql://db.invalid/ccs?passfile=/{_SECRET}",
        f"postgresql://db.invalid/ccs?service={_SECRET}",
        f"postgresql://db.invalid/ccs?sslpassword={_SECRET}",
    ],
    ids=["userinfo", "query_password", "keyword_password", "query_passfile", "query_service", "query_sslpassword"],
)
def test_a_password_in_the_url_is_refused(live_driver: None, url: str) -> None:
    err = _refusal(_postgres_env(CCS_REGISTRY_URL=url))
    assert err.cause == BIND_CAUSE_CONFIG
    _assert_not_echoed(err, _SECRET, "db.invalid")


@pytest.mark.real_substrate
@pytest.mark.parametrize(
    "url",
    [
        f"host=db.invalid {_SECRET}",
        f"postgresql://db.invalid/ccs?{_SECRET}=1",
        f"postgresql://db.invalid/{_SECRET}\udcff",
    ],
    ids=["missing_equals", "unknown_key", "unencodable"],
)
def test_a_url_libpq_cannot_parse_is_refused_without_its_text(live_driver: None, url: str) -> None:
    err = _refusal(_postgres_env(CCS_REGISTRY_URL=url))
    assert err.cause == BIND_CAUSE_CONFIG
    _assert_not_echoed(err, _SECRET, "db.invalid")
    # The driver's error is not kept either, so no traceback can print it.
    assert err.__context__ is None and err.__cause__ is None


@pytest.mark.real_substrate
@pytest.mark.parametrize(
    ("url", "accepted"),
    [
        ("postgresql://app@db.invalid/ccs", False),
        ("postgresql://app@db.invalid/ccs?sslmode=require", False),
        ("postgresql://app@127.0.0.1,db.invalid/ccs", False),
        ("host=localhost hostaddr=10.0.0.5 dbname=ccs", False),
        ("postgresql://app@db.invalid/ccs?sslmode=verify-full&sslmode=disable", False),
        ("postgresql://app@[::1]/ccs", True),
        ("postgresql:///ccs", True),
        ("postgresql://app@%2Fvar%2Frun%2Fpostgresql/ccs", True),
        ("postgresql://app@db.invalid/ccs?sslmode=verify-full&sslrootcert=/etc/ccs/root.crt", True),
    ],
    ids=[
        "no_sslmode",
        "require",
        "one_of_a_list",
        "routable_hostaddr",
        "last_sslmode_wins",
        "ipv6_loopback",
        "default_socket",
        "encoded_socket",
        "verify_full",
    ],
)
def test_the_transport_rule_reads_the_url_as_libpq_does(live_driver: None, url: str, accepted: bool) -> None:
    env = _postgres_env(CCS_REGISTRY_URL=url)
    if accepted:
        assert read_backend_selection(env).kind == POSTGRES_BACKEND
    else:
        assert _refusal(env).cause == BIND_CAUSE_CONFIG


@pytest.mark.real_substrate
def test_a_percent_encoded_colon_in_the_user_name_is_accepted(live_driver: None) -> None:
    url = "postgresql://u%3Apw@db.invalid/ccs?sslmode=verify-full"
    selection = read_backend_selection(_postgres_env(CCS_REGISTRY_URL=url))
    assert (selection.kind, selection.url, selection.schema, selection.password) == (
        POSTGRES_BACKEND,
        url,
        _SCHEMA,
        None,
    )



# --- live: the registry the selection opens -------------------------------------


@pytest.mark.real_substrate
def test_postgres_is_selected_when_configured(tmp_path: Path) -> None:
    """Selected through the environment the coordinator reads, the factory
    binds the provisioned store as its coordinator role, under the tenant it
    was given, and builds no SQLite store."""
    dsn = owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    from ccs.coordinator.postgres.registry import PostgresArtifactRegistry  # noqa: PLC0415

    with app_role_store(dsn) as store:
        selection = read_backend_selection({"CCS_REGISTRY_URL": store.url(), "CCS_REGISTRY_SCHEMA": store.schema})
        arguments = _arguments(tmp_path)
        registry = open_selected_registry(selection, arguments, tenant=_TENANT)
        artifact = Artifact(id=uuid4(), name="plan.md", version=1)
        try:
            assert type(registry) is PostgresArtifactRegistry
            registry.register_artifact(artifact, "body")
        finally:
            registry.close()
        with psycopg.connect(dsn) as conn:
            rows = conn.execute(
                f"SELECT tenant_id, name FROM {store.schema}.artifacts WHERE artifact_id = %s", (artifact.id.hex,)
            ).fetchall()
    assert rows == [(_TENANT, "plan.md")]
    assert not arguments.db_path.exists()


@pytest.mark.real_substrate
def test_unreachable_postgres_fails_to_bind_never_falls_back(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A store nothing answers for refuses the start as unreachable, and the
    server neither keeps its state in SQLite instead nor pins the workspace."""
    owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    _hold_the_workspace_lock(tmp_path)
    _select_url(monkeypatch, f"postgresql://ccs_app@127.0.0.1:{_closed_port()}/ccs")
    err = _refused_start(tmp_path, holds_workspace_lock=True)
    assert err.cause == BIND_CAUSE_STORE_UNAVAILABLE
    assert not (tmp_path / ".coherence" / "state.db").exists()
    assert read_pin(tmp_path) is None


_SCRAM_DSN_VARIABLE = "CCS_TEST_PG_SCRAM_DSN"


def _scram_owner_dsn() -> str:
    dsn = os.environ.get(_SCRAM_DSN_VARIABLE)
    if not dsn:
        pytest.skip(f"set {_SCRAM_DSN_VARIABLE} (owner DSN on a server that asks for SCRAM passwords) to run this test")
    pytest.importorskip("psycopg", reason="the coordinator-role tests need the coherent-row extra")
    return dsn


def _scram_verifier_is_stored(store: AppRoleStore) -> bool:
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(store.owner_dsn) as conn:
        query = "SELECT rolpassword LIKE 'SCRAM-SHA-256$%%' FROM pg_catalog.pg_authid WHERE rolname = %s"
        (scram,) = conn.execute(query, (store.app_role,)).fetchone()
    return bool(scram)


@pytest.mark.real_substrate
def test_a_password_file_authenticates_a_scram_login(tmp_path: Path) -> None:
    """On a server that asks every login for a SCRAM password, the
    coordinator's role logs in with the password file's first line, and is
    refused without it."""
    dsn = _scram_owner_dsn()
    password = uuid4().hex
    with app_role_store(dsn) as store:
        store.run(f"ALTER ROLE {store.app_role} PASSWORD '{password}'")
        assert _scram_verifier_is_stored(store)
        env = {"CCS_REGISTRY_URL": store.url(), "CCS_REGISTRY_SCHEMA": store.schema}
        with pytest.raises(BackendBindRefused) as refused:
            open_selected_registry(read_backend_selection(env), _arguments(tmp_path), tenant=_TENANT)
        password_file = _private_file(tmp_path, f"{password}\n".encode())
        selection = read_backend_selection({**env, "CCS_REGISTRY_PASSWORD_FILE": str(password_file)})
        registry = open_selected_registry(selection, _arguments(tmp_path), tenant=_TENANT)
        try:
            registry.register_artifact(Artifact(id=uuid4(), name="plan.md", version=1), "body")
        finally:
            registry.close()
    assert refused.value.cause == BIND_CAUSE_STORE_UNAVAILABLE
    _assert_not_echoed(refused.value, password)
    assert password not in repr(selection)


# --- live: the server on a provisioned store ------------------------------------


def _folds_no_names() -> None:
    """Skip unless the workspace disk can be one that folds no names, which
    a Postgres-backed server needs."""
    if sys.platform != "linux":
        pytest.skip("a Postgres-backed server needs a workspace disk that folds no names (Linux)")


def _hold_the_workspace_lock(root: Path) -> None:
    """Ready ``root`` for a server built with ``holds_workspace_lock`` as
    the lifecycle readies it: it makes ``.coherence``, where the lock's file
    lives, before it builds the server. No other start runs in the test."""
    (root / ".coherence").mkdir(parents=True, mode=0o700)


@contextmanager
def _rows_locked(store: AppRoleStore, table: str, where: str) -> Iterator[None]:
    """Hold a lock on some rows of the store, so that a call which must change
    one of them runs into its lock timeout."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(store.owner_dsn) as conn:
        assert conn.execute(f"SELECT 1 FROM {store.schema}.{table} WHERE {where} FOR UPDATE").fetchall()
        yield


def _select_store(monkeypatch: pytest.MonkeyPatch, store: AppRoleStore) -> None:
    _select_named(monkeypatch, store.url(), store.schema)


def _select_named(monkeypatch: pytest.MonkeyPatch, url: str, schema: str) -> None:
    for name in _SELECTION_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("CCS_REGISTRY_URL", url)
    monkeypatch.setenv("CCS_REGISTRY_SCHEMA", schema)


@pytest.mark.real_substrate
def test_a_first_postgres_start_pins_a_minted_tenant_and_a_second_start_serves_on_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dsn = owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    _folds_no_names()
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    tenants: list[str] = []
    answers: list[tuple[int, dict[str, object]]] = []
    _hold_the_workspace_lock(tmp_path)
    with app_role_store(dsn) as store:
        _select_store(monkeypatch, store)
        for _ in range(2):
            server = CoordinatorHTTPServer(tmp_path, port=0, holds_workspace_lock=True)
            try:
                server.serve_in_thread()
                answers.append(_pre_read(server))
            finally:
                server.shutdown()
            tenants.append(read_pin(tmp_path).tenant)
        with psycopg.connect(dsn) as conn:
            # Every tenant but the store's own reserved one.
            rows = conn.execute(
                f"SELECT DISTINCT tenant_id FROM {store.schema}.artifacts WHERE tenant_id <> %s", (SENTINEL_TENANT_ID,)
            ).fetchall()
    assert tenants[0] == tenants[1] and re.fullmatch(r"ws-[0-9a-f]{32}", tenants[0])
    assert rows == [(tenants[0],)]
    # Both serve. The second start's read is not the file's first
    # registration: it finds what the first start recorded under the tenant.
    assert answers[0] == (200, {"status": "fresh", "version": 1})
    assert answers[1][0] == 200 and answers[1][1] != answers[0][1]
    assert not (tmp_path / ".coherence" / "state.db").exists()


@pytest.mark.real_substrate
def test_a_restarted_coordinator_answers_the_epoch_the_store_was_advanced_to(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dsn = owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    _folds_no_names()
    _hold_the_workspace_lock(tmp_path)
    answered: list[str] = []
    with app_role_store(dsn) as store:
        _select_store(monkeypatch, store)
        for _ in range(2):
            server = CoordinatorHTTPServer(tmp_path, port=0, holds_workspace_lock=True)
            try:
                server.serve_in_thread()
                answered.append(server.registry.coordinator_epoch)
                if len(answered) == 1:
                    answered.append(server.registry.advance_epoch("before the restart"))
            finally:
                server.shutdown()
    started, advanced, restarted = answered
    assert restarted == advanced and int(advanced) > int(started)


@pytest.mark.real_substrate
def test_a_pin_copied_into_another_root_is_refused_as_moved(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    dsn = owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    _folds_no_names()
    original, copy = tmp_path / "original", tmp_path / "copy"
    _hold_the_workspace_lock(original)
    (copy / ".coherence").mkdir(parents=True)
    with app_role_store(dsn) as store:
        _select_store(monkeypatch, store)
        CoordinatorHTTPServer(original, port=0, holds_workspace_lock=True).shutdown()
        shutil.copy2(pin_path(original), pin_path(copy))
        with pytest.raises(BackendBindRefused) as info:
            CoordinatorHTTPServer(copy, port=0)
    assert info.value.cause == BIND_CAUSE_WORKSPACE_MOVED
    assert str(pin_path(copy)) in info.value.detail
    assert read_pin(copy) == read_pin(original)


@pytest.mark.real_substrate
def test_a_postgres_start_the_store_refuses_at_bind_writes_no_pin(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dsn = owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    _folds_no_names()
    with app_role_store(dsn) as store:
        # A privilege the coordinator role is not granted: the bind refuses it.
        store.run(f"GRANT TRUNCATE ON {store.schema}.artifacts TO {store.app_role}")
        _select_store(monkeypatch, store)
        with pytest.raises(BackendBindRefused) as info:
            CoordinatorHTTPServer(tmp_path, port=0)
    assert info.value.cause == BIND_CAUSE_STORE_REFUSED
    assert not pin_path(tmp_path).exists()
    assert not (tmp_path / ".coherence" / "state.db").exists()


@pytest.mark.real_substrate
def test_a_postgres_start_through_the_lifecycle_classifies_a_disk_that_folds_nothing_and_serves(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dsn = owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    _folds_no_names()
    with app_role_store(dsn) as store:
        _select_store(monkeypatch, store)
        handle = ensure_coordinator_handle(tmp_path)
        try:
            assert handle is not None and handle.outcome is SpawnOutcome.BOUND
            answer = _pre_read_at(tmp_path, handle.port)
            status = _status_at(tmp_path, handle.port)
        finally:
            stop_coordinator(tmp_path)
    assert status[0] == 200 and status[1]["fold_profile"] == "none"
    assert answer == (200, {"status": "fresh", "version": 1})
    assert read_pin(tmp_path) is not None
    assert not (tmp_path / ".coherence" / "state.db").exists()


@pytest.mark.real_substrate
def test_a_postgres_backed_gate_proceeds_once_a_read_has_sent_the_files_hash(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A file first read without its hash has no content recorded, and the
    gate holds on it. The next read sends the hash, and the gate proceeds on
    the version and generation that same read reported."""
    dsn = owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    _folds_no_names()
    _hold_the_workspace_lock(tmp_path)
    reader = {"session_id": str(uuid4()), "path": "CLAUDE.md"}
    verdicts = []
    with app_role_store(dsn) as store:
        _select_store(monkeypatch, store)
        server = CoordinatorHTTPServer(tmp_path, port=0, holds_workspace_lock=True)
        try:
            server.serve_in_thread()
            for sent in (None, "a" * 64):
                asked = {**reader, "content_hash": sent, "want_owner_generation": True}
                _, read = _post_at(tmp_path, server.port, "/hooks/pre-read", asked)
                gate = {
                    **reader,
                    "content_hash": "a" * 64,
                    "expected_version": read["version"],
                    "expected_generation": read["owner_generation"],
                }
                verdicts.append(_post_at(tmp_path, server.port, "/hooks/effect-fence", gate))
        finally:
            server.shutdown()
    assert verdicts == [(200, {"verdict": "hold", "reason": "content_claim_absent"}), (200, {"verdict": "proceed"})]


def _edits_and_reads(root: Path, port: int) -> tuple[Callable[..., Any], ...]:
    """A session that edits ``data/notes.md`` and one that reads it, as their
    hooks report each step."""
    writer, reader = (str(uuid4()) for _ in range(2))

    def asked(session: str, route: str, **body: Any) -> dict[str, Any]:
        status, answer = _post_at(root, port, route, {"session_id": session, "path": "data/notes.md", **body})
        assert status == 200, answer
        return answer

    def read(content_hash: str) -> dict[str, Any]:
        return asked(reader, "/hooks/pre-read", content_hash=content_hash)

    def edited(content_hash: str) -> dict[str, Any]:
        return asked(writer, "/hooks/post-edit", content_hash=content_hash, success=True)

    return read, partial(asked, writer, "/hooks/pre-edit"), edited


def _tracks_data(root: Path, strict: bool) -> None:
    for name in ("tracked.yaml", *(["strict_mode.yaml"] if strict else [])):
        (root / ".coherence" / name).write_text('- "data/**"\n')


# What a session that saw version 1 is told when it reads the same bytes again
# after another's edit was recorded as version 2: the same on every registry, but
# for the times and the writer's id.
_TOLD_OF_VERSION_2 = {
    "allow": (
        "\u26a0 Stale read [warning emitted THEN]: data/notes.md was updated by agent WRITER at THEN. Current version "
        "is v2; you previously saw v1. Your worktree's current content also differs from the coordinator's "
        "last-recorded hash, which suggests in-flight local edits or a different branch checkout. Consider "
        "re-reading data/notes.md before acting on stale assumptions."
    ),
    "deny": (
        "Stale read denied: data/notes.md on disk does not match v2, the last version committed through the "
        "coordinator, and no session committed the change, so it was made outside the coordinator. Do not restore or "
        "overwrite data/notes.md: the change may be your user's work. Tell your user that data/notes.md changed "
        "outside the coordinator; the read stays denied until the change is committed through the coordinator. This "
        "denial is structural (v0.2 strict mode); retrying the same operation will produce the same denial."
    ),
}


def _assert_told_of_version_2(answer: dict[str, Any], strict: bool) -> None:
    output, summary = answer["hookSpecificOutput"], answer["summary"]
    decision = output["permissionDecision"]
    words = output["permissionDecisionReason" if strict else "additionalContext"]
    words = re.sub(r"\d{4}-\d\d-\d\dT[\d:.]+\+00:00", "THEN", re.sub(r"agent [0-9a-f]{8}", "agent WRITER", words))
    seen = summary["prior_version_seen_by_session"], summary["current_version"]
    assert (answer["status"], *seen, decision) == ("stale", 1, 2, "deny" if strict else "allow")
    assert words == _TOLD_OF_VERSION_2[decision]


@pytest.mark.parametrize("strict", [False, True], ids=["warn", "strict"])
def test_a_reader_of_the_old_bytes_is_told_of_the_new_version_on_sqlite(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, strict: bool
) -> None:
    """The answer the Postgres test below expects, after a whole commit."""
    for name in _SELECTION_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    (tmp_path / ".coherence").mkdir(mode=0o700)
    _tracks_data(tmp_path, strict)
    old, new = "a" * 64, "b" * 64
    server = CoordinatorHTTPServer(tmp_path, port=0)
    try:
        server.serve_in_thread()
        read, edit, edited = _edits_and_reads(tmp_path, server.port)
        # A strict workspace denies the first read after the edit began.
        _, _, _, admitted = read(old), edit(), read(old), read(old)
        recorded, told = edited(new), read(old)
    finally:
        server.shutdown()
    assert (admitted, recorded) == ({"status": "fresh", "version": 1}, {"ok": True})
    _assert_told_of_version_2(told, strict)


@pytest.mark.real_substrate
@pytest.mark.parametrize("strict", [False, True], ids=["warn", "strict"])
def test_a_postgres_backed_edit_whose_commit_was_cut_off_is_recorded_when_it_is_reported_again(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, strict: bool
) -> None:
    """A reader is admitted while an edit is in flight, and the store cannot
    end the reader's copy when the edit is reported. Nothing is recorded: the
    file is still at version 1, for the reader too. The writer reports the edit
    again under the grant it still holds, with no new read. The reader's next
    read of the old bytes is then told of version 2."""
    dsn = owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    _folds_no_names()
    _hold_the_workspace_lock(tmp_path)
    _tracks_data(tmp_path, strict)
    old, new = "a" * 64, "b" * 64
    with app_role_store(dsn) as store:
        _select_store(monkeypatch, store)
        server = CoordinatorHTTPServer(tmp_path, port=0, holds_workspace_lock=True)
        try:
            server.serve_in_thread()
            read, edit, edited = _edits_and_reads(tmp_path, server.port)
            # A strict workspace denies the first read after the edit began.
            _, _, _, admitted = read(old), edit(), read(old), read(old)
            with _rows_locked(store, "agent_states", "state = 'SHARED'"):
                cut_off = edited(new)
            unchanged, recorded, told = read(old), edited(new), read(old)
        finally:
            server.shutdown()
    at_version_1 = {"status": "fresh", "version": 1}
    assert (admitted, cut_off) == (at_version_1, {"ok": False, "reason": "internal: CasRetryable"})
    assert (unchanged, recorded) == (at_version_1, {"ok": True})
    _assert_told_of_version_2(told, strict)


@pytest.mark.real_substrate
def test_a_postgres_backed_status_names_the_store_at_every_tier_and_degrades_once_it_is_closed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Every tier names the store a joiner and an operator read: ``postgres``
    and the binding's schema version. Once the registry is closed its reads
    refuse, and ``/status`` answers its degraded body rather than 500."""
    dsn = owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    _folds_no_names()
    _hold_the_workspace_lock(tmp_path)
    with app_role_store(dsn) as store:
        _select_store(monkeypatch, store)
        server = CoordinatorHTTPServer(tmp_path, port=0, holds_workspace_lock=True)
        try:
            server.serve_in_thread()
            bodies = {tier: _status_tier_at(tmp_path, server.port, tier) for tier in _STATUS_TIERS}
            server.registry.close()
            closed = _status_tier_at(tmp_path, server.port, "minimal")
        finally:
            server.shutdown()
    for tier, (status, body) in bodies.items():
        assert status == 200, (tier, body)
        assert body["registry_backend"] == "postgres", tier
        # A literal, not the binding's constant: a schema move must be a
        # visible edit here, as it is in the SQLite bodies the corpus pins.
        assert body["registry_schema_version"] == 5, tier
        assert "degraded" not in body, tier
    status, body = closed
    assert status == 200 and body["degraded"] is True, body
    assert body["tracked_artifacts"] is None and body["sessions"] is None
    assert body["registry_backend"] == "postgres"


# --- live: a pinned start on a store other than its own -------------------------

_STORE_ID_SQL = (
    "SELECT replace(commit_token, '-', '') FROM {schema}.artifacts"
    " WHERE tenant_id = '__ccs_store__' AND artifact_id = '__ccs_store_incarnation__'"
)
_FRESH_READ = (200, {"status": "fresh", "version": 1})


def _serve_one_read(root: Path) -> tuple[int, dict[str, object]]:
    """A start of ``root``, readied as the lifecycle readies it, that serves
    one pre-read and stops."""
    (root / ".coherence").mkdir(parents=True, mode=0o700, exist_ok=True)
    server = CoordinatorHTTPServer(root, port=0, holds_workspace_lock=True)
    try:
        server.serve_in_thread()
        return _pre_read(server)
    finally:
        server.shutdown()


def _as_recorded(answer: tuple[int, dict[str, Any]]) -> tuple[int, str, dict[str, Any]]:
    """A stale pre-read's code, status and summary, without the moment the
    warning was made: the rest comes from what the store records, the last
    commit's time included. The warning's prose is built from the summary."""
    code, body = answer
    summary = {key: value for key, value in body["summary"].items() if key != "warning_generated_at_unix_ts"}
    return code, body["status"], summary


def _url_on(store: AppRoleStore, database_dsn: str) -> str:
    """The coordinator login's URL on the database ``database_dsn`` names."""
    return replace(store, owner_dsn=database_dsn).url()


def _provision_for(store: AppRoleStore, database_dsn: str, schema: str) -> None:
    """``schema`` provisioned in the database ``database_dsn`` names by the
    store's owner role, granting to the store's own login, so that nothing
    but the store's id tells it from the store itself."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra
    from psycopg import sql  # noqa: PLC0415

    with psycopg.connect(database_dsn, autocommit=True) as conn:
        database, owner = sql.Identifier(conn.info.dbname), sql.Identifier(store.owner_role)
        conn.execute(sql.SQL("GRANT CREATE ON DATABASE {} TO {}").format(database, owner))
        conn.execute(f"SET ROLE {store.owner_role}")
        conn.execute(provisioning.render_provisioning_sql(schema, store.app_role))


def _rows_under(database_dsn: str, schema: str, tenant: str) -> list[tuple[str, int]]:
    """Each artifact ``schema`` holds under ``tenant``, read by the owner."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(database_dsn) as conn:
        query = f"SELECT name, version FROM {schema}.artifacts WHERE tenant_id = %s ORDER BY name"
        return conn.execute(query, (tenant,)).fetchall()


def _assert_the_pin_refuses_another_store(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, selection: tuple[str, str]
) -> None:
    """The workspace pinned at ``tmp_path / "pinned"`` is refused on the
    store ``selection`` (a URL and a schema) names, in the store check's own
    words and none of the bind check's, its pin untouched; a workspace with
    no pin serves there as a first start, as the same login."""
    pinned, fresh = tmp_path / "pinned", tmp_path / "fresh"
    pinned_bytes = pin_path(pinned).read_bytes()
    _select_named(monkeypatch, *selection)
    err = _refused_start(pinned)
    assert err.cause == BIND_CAUSE_STORE_REFUSED
    assert err.detail == _other_store_refusal(pin_path(pinned))
    assert pin_path(pinned).read_bytes() == pinned_bytes
    assert _serve_one_read(fresh) == _FRESH_READ
    assert read_pin(fresh).store != read_pin(pinned).store


@pytest.mark.real_substrate
def test_a_pinned_start_on_another_schema_is_refused_and_records_nothing_there(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dsn = owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    _folds_no_names()
    with app_role_store(dsn) as store:
        _select_store(monkeypatch, store)
        assert _serve_one_read(tmp_path / "pinned") == _FRESH_READ
        other = f"{store.schema}_other"
        _provision_for(store, dsn, other)
        _assert_the_pin_refuses_another_store(monkeypatch, tmp_path, (store.url(), other))
        rows = _rows_under(dsn, other, read_pin(tmp_path / "pinned").tenant)
    assert rows == []


@pytest.mark.real_substrate
def test_a_pinned_start_on_a_store_provisioned_in_another_database_is_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dsn = owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    _folds_no_names()
    with app_role_store(dsn) as store:
        _select_store(monkeypatch, store)
        assert _serve_one_read(tmp_path / "pinned") == _FRESH_READ
        with scratch_database(dsn) as other_dsn:
            _provision_for(store, other_dsn, store.schema)
            _assert_the_pin_refuses_another_store(monkeypatch, tmp_path, (_url_on(store, other_dsn), store.schema))


@pytest.mark.real_substrate
def test_a_pinned_start_on_its_schema_provisioned_again_is_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dsn = owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    _folds_no_names()
    with app_role_store(dsn) as store:
        _select_store(monkeypatch, store)
        assert _serve_one_read(tmp_path / "pinned") == _FRESH_READ
        store.run(f"DROP SCHEMA {store.schema} CASCADE")
        _provision_for(store, dsn, store.schema)
        _assert_the_pin_refuses_another_store(monkeypatch, tmp_path, (store.url(), store.schema))


@pytest.mark.real_substrate
@pytest.mark.parametrize("dump_format", [PLAIN, CUSTOM], ids=["plain", "custom"])
def test_a_pinned_store_restored_from_a_dump_into_another_database_serves_what_it_held(
    dump_format: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A copy binds as the same store. Dumped after a commit, restored under
    the same schema name into an empty database with its owner and grants,
    and the original dropped, it serves the pinned workspace's tenant what
    the original held."""
    dsn = owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    _folds_no_names()
    with app_role_store(dsn) as store:
        _select_store(monkeypatch, store)
        assert _serve_one_read(tmp_path) == _FRESH_READ
        held = _serve_one_read(tmp_path)
        pin = read_pin(tmp_path)
        dump = dump_schema(dsn, store.schema, dump_format)
        with scratch_database(dsn) as copy_dsn:
            restore(copy_dsn, dump, dump_format)
            store.run(f"DROP SCHEMA {store.schema} CASCADE")
            _select_named(monkeypatch, _url_on(store, copy_dsn), store.schema)
            restored = _serve_one_read(tmp_path)
            rows = _rows_under(copy_dsn, store.schema, pin.tenant)
    assert _as_recorded(held)[:2] == (200, "stale")
    assert _as_recorded(restored) == _as_recorded(held)
    assert rows == [("CLAUDE.md", 1)]
    assert read_pin(tmp_path) == pin


@pytest.mark.real_substrate
def test_a_first_start_pins_the_store_id_the_guides_query_reads_as_the_coordinator_login(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dsn = owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    _folds_no_names()
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with app_role_store(dsn) as store:
        _select_store(monkeypatch, store)
        _serve_one_read(tmp_path)
        with psycopg.connect(store.url()) as conn:
            rows = conn.execute(_STORE_ID_SQL.format(schema=store.schema)).fetchall()
    assert rows == [(read_pin(tmp_path).store,)]


def test_the_guide_gives_the_query_the_live_test_reads_a_stores_id_with() -> None:
    """The query an operator copies from the guide is the one a live test
    runs as the coordinator's login against a first start's pin."""
    guide = (Path(__file__).resolve().parents[1] / "docs" / "guide.md").read_text()
    query = _STORE_ID_SQL.format(schema="<schema>")
    assert " ".join(query.split()) + ";" in " ".join(guide.split())


# --- live: a pinned start on its own store, upgraded -----------------------------


def _pinned_at_version(store: AppRoleStore, version: int, root: Path) -> BackendPin:
    """The store as an earlier build made it at ``version``, and ``root``
    pinned to it. This build refuses such a store before it writes a pin, so
    the pin is written here, with the id the store carries."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    script = _kept_script(version, store.schema, store.app_role)
    store.run(f"DROP SCHEMA {store.schema} CASCADE", f"SET ROLE {store.owner_role}", script)
    with psycopg.connect(store.owner_dsn) as conn:
        (store_id,) = conn.execute(_STORE_ID_SQL.format(schema=store.schema)).fetchone()
    return _pinned_to(root, store_id)


def _upgrade_as_its_owner(store: AppRoleStore) -> None:
    store.run(f"SET ROLE {store.owner_role}", provisioning.render_upgrade_sql(store.schema, store.app_role))


_OPEN_KEY = "order-17"


def _hold_a_file_and_begin_a_key(store: AppRoleStore, tenant: str) -> UUID:
    """In a version-2 store: one agent holding ``CLAUDE.md``, its heartbeat
    and grant stamped with the store's time now, so no sweep is due, and the
    key it began and never settled. Returns the agent."""
    agent, artifact = uuid4(), uuid4().hex
    now = "floor(extract(epoch FROM clock_timestamp()))::bigint"
    key_digest, empty = (hashlib.sha256(text).hexdigest() for text in (_OPEN_KEY.encode(), b"[]"))
    store.run(
        f"SET search_path = {store.schema}",
        "INSERT INTO artifacts (tenant_id, artifact_id, name, version, owner_generation, content_hash) "
        f"VALUES ('{tenant}', '{artifact}', 'CLAUDE.md', 1, 0, 'h0')",
        f"INSERT INTO anchor (tenant_id, artifact_id) VALUES ('{tenant}', '{artifact}')",
        "INSERT INTO agent_states (tenant_id, artifact_id, agent, state, read_generation, granted_at_tick) "
        f"VALUES ('{tenant}', '{artifact}', '{agent.hex}', 'EXCLUSIVE', 0, {now})",
        f"INSERT INTO heartbeats (tenant_id, agent, last_tick) VALUES ('{tenant}', '{agent.hex}', {now})",
        f"SELECT effect_begin_apply('{tenant}', '{_OPEN_KEY}', '{key_digest}', '{empty}', '{agent.hex}', '[]', "
        f"'{empty}', 1.5, ARRAY[]::text[], ARRAY[]::text[], '[]'::jsonb)",
    )
    return agent


@pytest.mark.real_substrate
def test_a_pinned_start_after_the_upgrade_serves_a_grant_and_settles_a_key_from_before_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A workspace pinned to a version-2 store is refused until the upgrade
    is applied, and then starts on the same pin: the grant taken before is
    still held, and the key begun before is settled by the agent that began
    it."""
    dsn = owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    _folds_no_names()
    with app_role_store(dsn) as store:
        _select_store(monkeypatch, store)
        pin = _pinned_at_version(store, 2, tmp_path)
        agent = _hold_a_file_and_begin_a_key(store, pin.tenant)
        refused = _start_refused_with(tmp_path, LifecycleConfig())
        _upgrade_as_its_owner(store)
        handle = ensure_coordinator_handle(tmp_path)
        try:
            assert handle is not None and handle.outcome is SpawnOutcome.BOUND
            code, status = _status_tier_at(tmp_path, handle.port, "full")
        finally:
            stop_coordinator(tmp_path)
        registry = open_selected_registry(read_backend_selection(), _arguments(tmp_path), tenant=pin.tenant)
        try:
            settled = registry.effect_settle(
                _OPEN_KEY, settler=agent, settled_as="confirmed", evidence_digest="e" * 64, settled_at=2.5
            )
        finally:
            registry.close()
    assert refused.cause == BIND_CAUSE_STORE_REFUSED and "render_upgrade_sql" in refused.detail
    assert (code, status["registry_schema_version"]) == (200, SCHEMA_VERSION)
    assert [session["states"] for session in status["sessions"]] == [{"CLAUDE.md": "EXCLUSIVE"}]
    assert isinstance(settled, EffectSettled) and settled.record.state == "confirmed"
    assert read_pin(tmp_path) == pin


@pytest.mark.real_substrate
def test_a_pinned_start_serves_once_its_version_1_store_is_upgraded(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Every step from the first version on, and the store is still the one
    the pin names."""
    dsn = owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    _folds_no_names()
    with app_role_store(dsn) as store:
        _select_store(monkeypatch, store)
        pin = _pinned_at_version(store, 1, tmp_path)
        _upgrade_as_its_owner(store)
        assert _serve_one_read(tmp_path) == _FRESH_READ
    assert read_pin(tmp_path) == pin


def _a_tool_reporting(directory: Path, name: str, version_line: str) -> Path:
    """An executable ``name`` in ``directory`` that prints ``version_line``."""
    tool = directory / name
    tool.write_text(f"#!/bin/sh\necho '{version_line}'\n")
    tool.chmod(0o755)
    return tool


@pytest.mark.parametrize("found", ["missing", "another_major", "no_version"])
def test_a_dump_test_fails_rather_than_skips_without_the_servers_own_client_tool(
    found: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A dump test has found the owner DSN before it looks for its tools,
    so a skip would read as green with no dump ever taken."""
    lines = {"another_major": "pg_dump (PostgreSQL) 16.9", "no_version": "pg_dump"}
    if found in lines:
        _a_tool_reporting(tmp_path, "pg_dump", lines[found])
    monkeypatch.setenv("PATH", str(tmp_path))
    with pytest.raises(BaseException) as raised:
        require_client_tool("pg_dump", 17)
    assert raised.type is pytest.fail.Exception


def test_the_servers_own_client_tool_is_found_on_the_path(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    tool = _a_tool_reporting(tmp_path, "pg_dump", "pg_dump (PostgreSQL) 17.12 (Debian 17.12-1.pgdg13+1)")
    monkeypatch.setenv("PATH", str(tmp_path))
    assert require_client_tool("pg_dump", 17) == str(tool)


_TOOL_PASSWORD = "tool-pw-7f3a"


def _a_tool_recording(directory: Path, name: str) -> None:
    """An executable ``name`` in ``directory``, of major version 17, that
    records its arguments and the password its environment gives it."""
    tool = directory / name
    tool.write_text(
        "#!/bin/sh\n"
        f"if [ \"$1\" = --version ]; then echo '{name} (PostgreSQL) 17.12'; exit 0; fi\n"
        f"printf '%s\\n' \"$@\" > '{directory}/argv'\n"
        f"printf '%s' \"${{PGPASSWORD-unset}}\" > '{directory}/password'\n"
    )
    tool.chmod(0o755)


def _stand_in_conninfo(monkeypatch: pytest.MonkeyPatch, parsed: dict[str, str]) -> None:
    """psycopg's conninfo functions as stand-ins: the parse answers
    ``parsed``, and the build joins what it is given."""
    conninfo = types.ModuleType("psycopg.conninfo")
    conninfo.conninfo_to_dict = lambda dsn: dict(parsed)  # type: ignore[attr-defined]
    conninfo.make_conninfo = lambda base="", **params: " ".join(f"{k}={v}" for k, v in params.items())  # type: ignore[attr-defined]
    package = types.ModuleType("psycopg")
    package.conninfo = conninfo  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "psycopg", package)
    monkeypatch.setitem(sys.modules, "psycopg.conninfo", conninfo)


@pytest.mark.parametrize("tool", ["pg_dump", "psql", "pg_restore"])
def test_a_client_tool_gets_the_store_password_from_its_environment_not_its_arguments(
    tool: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Other users on a machine can read a process's arguments, so a password
    there shows for as long as a dump or a restore runs. Prevents a
    developer's store password reaching the process list."""
    _a_tool_recording(tmp_path, tool)
    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.delenv("PGPASSWORD", raising=False)
    monkeypatch.setattr(pg_client_tools, "server_major", lambda dsn: 17)
    _stand_in_conninfo(monkeypatch, {"host": "db.invalid", "user": "owner", "password": _TOOL_PASSWORD, "dbname": "ccs"})
    dsn = f"postgresql://owner:{_TOOL_PASSWORD}@db.invalid/ccs"
    if tool == "pg_dump":
        dump_schema(dsn, "ccs_it", PLAIN)
    else:
        restore(dsn, b"", PLAIN if tool == "psql" else CUSTOM)
    argv = (tmp_path / "argv").read_text().splitlines()
    assert [arg for arg in argv if arg.startswith("--dbname=")] == ["--dbname=host=db.invalid user=owner dbname=ccs"]
    assert not [arg for arg in argv if _TOOL_PASSWORD in arg]
    assert (tmp_path / "password").read_text() == _TOOL_PASSWORD


# --- live: the coordinator command, started as a hook starts it ----------------


def _run_coordinator_command(root: Path) -> tuple[subprocess.CompletedProcess[str], float]:
    """``agent-coherence-coordinator --root <root>`` in a process of its own,
    with this process's environment, and how long it took."""
    started = time.monotonic()
    proc = subprocess.run(
        [sys.executable, "-m", "ccs.cli.coherence_coordinator", "--root", str(root)],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    return proc, time.monotonic() - started


def _closed_port() -> int:
    """A loopback port nothing listens on."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _select_url(monkeypatch: pytest.MonkeyPatch, url: str) -> None:
    for name in _SELECTION_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("CCS_REGISTRY_URL", url)
    monkeypatch.setenv("CCS_REGISTRY_SCHEMA", _SCHEMA)


@pytest.mark.real_substrate
def test_a_detached_start_on_a_store_it_cannot_reach_prints_the_refusal_well_inside_the_port_wait(
    live_driver: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The detached worker's stderr is /dev/null: its refusal reaches the
    operator through the record the command prints as soon as the worker
    exits, long before its 10 s port wait would run out."""
    port = _closed_port()
    _select_url(monkeypatch, f"postgresql://ccs_app@127.0.0.1:{port}/ccs")

    proc, elapsed = _run_coordinator_command(tmp_path)

    assert proc.returncode == 2, (proc.stdout, proc.stderr)
    assert proc.stdout == ""
    (line,) = proc.stderr.splitlines()
    assert line == (
        "agent-coherence-coordinator: backend_bind_refused cause=store_unavailable: "
        "could not reach the store or log in to it"
    )
    assert elapsed < 7.0, f"the command took {elapsed:.1f}s"
    assert not pin_path(tmp_path).exists()
    assert not (tmp_path / ".coherence" / "state.db").exists()


@pytest.mark.real_substrate
def test_a_start_with_a_password_in_the_url_exits_2_and_prints_the_password_nowhere(
    live_driver: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _select_url(monkeypatch, f"postgresql://app:{_SECRET}@db.invalid/ccs")

    proc, _ = _run_coordinator_command(tmp_path)

    assert proc.returncode == 2, (proc.stdout, proc.stderr)
    assert "cause=config" in proc.stderr
    for stream in (proc.stdout, proc.stderr):
        assert _SECRET not in stream and _SECRET not in repr(stream)
        assert "db.invalid" not in stream


def _assert_the_coordinator_command_refuses_to_join(root: Path) -> None:
    proc, _ = _run_coordinator_command(root)
    assert proc.returncode == 2, (proc.stdout, proc.stderr)
    assert "port=" not in proc.stdout
    (line,) = proc.stderr.splitlines()
    assert "cause=backend_mismatch" in line
    assert "CCS_REGISTRY_URL" in line and "serves this workspace from SQLite" in line


@pytest.mark.real_substrate
def test_a_postgres_selected_spawner_refuses_to_join_a_sqlite_coordinator(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """On a workspace Postgres never served, a spawner without the URL can
    start the coordinator on SQLite first, and no pin shows it. A spawner
    whose environment then selects Postgres refuses to join it."""
    dsn = owner_dsn()  # first: it skips, naming the variable, before the driver is needed
    for name in _SELECTION_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    handle = ensure_coordinator_handle(tmp_path)
    try:
        assert handle is not None and handle.outcome is SpawnOutcome.BOUND
        with app_role_store(dsn) as store:
            _select_store(monkeypatch, store)
            _assert_the_coordinator_command_refuses_to_join(tmp_path)
            # A strict volume joining from this environment refuses the same
            # coordinator. No managed globs, so the policy check cannot refuse first.
            with pytest.raises(BackendBindRefused) as refused:
                CoherentVolume(tmp_path, managed=(), on_error="strict")
            assert refused.value.cause == BIND_CAUSE_BACKEND_MISMATCH
            assert "serves this workspace from SQLite" in str(refused.value)
            # So does a substrate session.
            with pytest.raises(BackendBindRefused) as refused:
                SubstrateCoordinatorSession(tmp_path, managed=())
            assert refused.value.cause == BIND_CAUSE_BACKEND_MISMATCH
            assert "serves this workspace from SQLite" in str(refused.value)
    finally:
        stop_coordinator(tmp_path)


def test_a_first_start_that_loses_the_pin_race_is_refused_and_keeps_the_winner_pin(
    select_backend: Callable[[str], None],
    postgres_stub: _Calls,
    stand_in_disk: _Disk,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    select_backend(POSTGRES_BACKEND)
    winner = pin_for(tmp_path)
    real_write_pin = coordinator_server.write_pin

    def race(root: Path, pin: BackendPin) -> None:
        write_pin(root, winner)
        real_write_pin(root, pin)

    monkeypatch.setattr(coordinator_server, "write_pin", race)
    err = _refused_start(tmp_path, holds_workspace_lock=True)
    assert err.cause == BIND_CAUSE_STORE_REFUSED
    assert str(pin_path(tmp_path)) in err.detail and "pinned tenant" in err.detail
    assert "remove" not in err.detail
    assert len(postgres_stub.closed) == 1
    assert read_pin(tmp_path) == winner
    leftovers = [entry.name for entry in pin_path(tmp_path).parent.iterdir() if entry.name.endswith(".tmp")]
    assert leftovers == []
