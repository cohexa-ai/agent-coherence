# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Which registry backend the coordinator selects, the gate every backend
passes before it is served, and the refusals raised instead of falling back.

Module-level tests run in the default suite and need no driver: where a test
reaches the URL parse it installs a stand-in for psycopg's parser, and where
it reaches the Postgres binding's connect it installs a fake driver. Each
test that needs libpq's own parser or a live store carries its own
``real_substrate`` mark and skips unless ``CCS_TEST_PG_DSN`` is set and the
``coherent-row`` extra (psycopg) is installed. Every selection test passes its
environment as a mapping; the one test that sets the process's own does so
through ``monkeypatch``.
"""

from __future__ import annotations

import os
import pickle
import stat
import sys
import types
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from uuid import uuid4

import pytest

from ccs.adapters.base import CoherenceAdapterCore
from ccs.coordinator import backend_selection
from ccs.coordinator.backend_contract import EFFECT_CLASSIFICATION, MEMBER_CLASSIFICATION
from ccs.coordinator.backend_selection import (
    POSTGRES_BACKEND,
    SQLITE_BACKEND,
    BackendSelection,
    RegistryArguments,
    open_selected_registry,
    read_backend_selection,
    read_password_file,
    selected_backend_kind,
)
from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.core.exceptions import (
    BACKEND_BIND_REFUSED_REASON,
    BACKEND_INCOMPLETE_REASON,
    BIND_CAUSE_CONFIG,
    BIND_CAUSE_DRIVER_MISSING,
    BIND_CAUSE_STATE_LOG,
    BIND_CAUSE_STORE_REFUSED,
    BIND_CAUSE_STORE_UNAVAILABLE,
    BIND_REFUSAL_CAUSES,
    BackendBindRefused,
    BackendIncomplete,
    CoherenceError,
)
from ccs.core.types import Artifact
from tests.coordinator._pg_app_role import app_role_store, owner_dsn

_URL = "postgresql://app@db.invalid/ccs"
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


@pytest.fixture
def stand_in_driver(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """A stand-in for psycopg's URL parser that answers a credential-free
    URL; returns the URLs it was asked to parse."""
    parsed: list[str] = []

    def conninfo_to_dict(url: str) -> dict[str, str]:
        parsed.append(url)
        return {"user": "app", "host": "db.invalid", "dbname": "ccs"}

    package = types.ModuleType("psycopg")
    package.ProgrammingError = type("ProgrammingError", (Exception,), {})  # type: ignore[attr-defined]
    conninfo = types.ModuleType("psycopg.conninfo")
    conninfo.conninfo_to_dict = conninfo_to_dict  # type: ignore[attr-defined]
    package.conninfo = conninfo  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "psycopg", package)
    monkeypatch.setitem(sys.modules, "psycopg.conninfo", conninfo)
    return parsed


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
def test_a_percent_encoded_colon_in_the_user_name_is_accepted(live_driver: None) -> None:
    url = "postgresql://u%3Apw@db.invalid/ccs"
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
