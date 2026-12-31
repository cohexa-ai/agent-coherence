# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The Postgres registry: the coordinator's atomic members on a shared store.

Module-level tests run in the default suite and need no driver. Each test that
needs a live Postgres carries its own ``real_substrate`` mark and skips unless
``CCS_TEST_PG_DSN`` names an owner DSN and the ``coherent-row`` extra (psycopg)
is installed. The live tests provision their own ``ccs_reg_it`` schema, seed
rows through the owner connection, and drop the schema afterwards, so run them
one at a time (``-n 0``) against a server no other run is using. A test that
races two processes opens its registries inside each child.
"""

from __future__ import annotations

import ast
import hashlib
import importlib
import inspect
import json
import logging
import os
import pkgutil
import re
import sys
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from itertools import product
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest

from ccs.coordinator.backend_contract import MEMBER_CLASSIFICATION
from ccs.coordinator.postgres import _epoch, _lost_commit, _vocab, provisioning
from ccs.coordinator.postgres import registry as pg_registry
from ccs.coordinator.postgres._wire import AdvanceStillBehind
from ccs.coordinator.postgres.registry import PostgresArtifactRegistry, PostgresRegistryConfig
from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.registry_protocol import (
    CoordinatorEpochStore,
    ForeignWriteDetection,
    HeldCommitRequest,
    HeldCommitStore,
    LivenessSweepStore,
    RegistryBase,
    SqliteExtended,
    WriteAcquireStore,
    WriteGrant,
    WriteRequest,
)
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.core.basis import EffectBasisMember
from ccs.core.exceptions import (
    CasIndeterminate,
    CasRetryable,
    CasUnissuable,
    CoherenceError,
    CommitNotAllowed,
    EpochRefused,
    ForgetRefused,
    GiverFenced,
    OtherHolder,
    RegistryLockTimeout,
    RetentionNotDeclared,
    StaleReadGeneration,
    WatchdogAbandoned,
)
from ccs.core.states import MESIState, TransientState
from ccs.core.types import EpochClaim, MultiCommitConflict
from tests.coordinator._liveness_stamps import stamped
from tests.coordinator._pg_app_role import AppRoleStore, app_role_store, owner_dsn
from tests.coordinator.test_postgres_provisioning import _from_each_start, _kept_script
from tests.test_registry_lock_coverage import (
    POSTGRES_STORELESS_MEMBERS,
    _assert_member_holds_lock,
    _public_members,
    _synth_value,
    _TrackingRLock,
)

_SCHEMA = "ccs_reg_it"
_TENANT = "tenant_one"
_OTHER_TENANT = "tenant_two"
_FAKE_DSN = "postgresql://ccs:s3cret-password@127.0.0.1:1/ccs"


def _config(dsn: str = _FAKE_DSN, tenant: str = _TENANT, **extra: object) -> PostgresRegistryConfig:
    return PostgresRegistryConfig(dsn=dsn, schema=_SCHEMA, tenant=tenant, **extra)


def _unbound() -> PostgresArtifactRegistry:
    """An instance that never connected: enough for structural checks."""
    return object.__new__(PostgresArtifactRegistry)


def _function_of(member: object) -> Any:
    """The plain function behind a member as the class holds it: a
    property's getter, or the function a decorator such as
    ``contextmanager`` wrapped."""
    if isinstance(member, property):
        member = member.fget
    return inspect.unwrap(member)


# The renderer's modules: the script's assembly, its vocabulary, and every
# ``_ddl_`` family. Every other module of the package is the binding's.
_RENDERER_MODULES = frozenset({"provisioning", "_vocab"})


def _binding_modules() -> list[ModuleType]:
    """Every module of the binding, checked to include each module the
    registry class is built from, so a scan over them cannot miss a family."""
    package = importlib.import_module("ccs.coordinator.postgres")
    names = sorted(info.name for info in pkgutil.iter_modules(package.__path__))
    binding = [name for name in names if name not in _RENDERER_MODULES and not name.startswith("_ddl_")]
    modules = [importlib.import_module(f"{package.__name__}.{name}") for name in binding]
    built_from = {cls.__module__ for cls in PostgresArtifactRegistry.__mro__ if cls is not object}
    assert built_from <= {module.__name__ for module in modules}, "a module the registry is built from goes unscanned"
    return modules


# --- structure and inputs (default suite) ---------------------------------------


def test_module_imports_without_the_driver_and_names_the_extra(monkeypatch) -> None:
    monkeypatch.setitem(sys.modules, "psycopg", None)
    with pytest.raises(ImportError, match="coherent-row"):
        PostgresArtifactRegistry(_config())


def test_class_declares_itself_complete_and_satisfies_every_registry_protocol() -> None:
    """Python 3.11 checks a runtime protocol by reading every member,
    properties included, so the check runs on an instance that never ran
    ``__init__``, as a caller's check on a half-built registry would."""
    reg = _unbound()
    assert PostgresArtifactRegistry.complete is True
    assert isinstance(reg, RegistryBase)
    assert isinstance(reg, SqliteExtended)
    assert isinstance(reg, ForeignWriteDetection)


def test_the_binding_declares_the_servers_two_extra_reads_as_class_constants() -> None:
    """The coordinator's server reads ``holds_writer_lock`` and
    ``fold_index_profile`` from its registry, and the bind gate requires both.
    The binding holds no single-writer lock and keeps no fold index. Each is
    a plain class attribute, never a property, so an instance that never ran
    ``__init__`` still satisfies the three registry protocols on Python 3.11,
    whose ``isinstance`` reads every member."""
    assert vars(PostgresArtifactRegistry)["holds_writer_lock"] is False
    assert vars(PostgresArtifactRegistry)["fold_index_profile"] is None
    reg = _unbound()
    assert (reg.holds_writer_lock, reg.fold_index_profile) == (False, None)
    assert isinstance(reg, RegistryBase)
    assert isinstance(reg, SqliteExtended)
    assert isinstance(reg, ForeignWriteDetection)


def test_only_the_binding_declares_its_principal_store_shared(tmp_path: Path) -> None:
    """Coordinators on other hosts bind principals in this store, so a
    service on it must not cache an identity it found unbound. The service
    reads the declaration with a False default, so a binding that dropped it
    would cache those answers with no other test noticing; the shipped
    registries, each the only writer of its principals, keep the cache."""
    assert PostgresArtifactRegistry.is_principal_store_shared is True
    assert _unbound().is_principal_store_shared is True
    with SqliteArtifactRegistry(tmp_path / "principals.db") as sqlite_registry:
        for shipped in (sqlite_registry, ArtifactRegistry()):
            assert not getattr(shipped, "is_principal_store_shared", False), type(shipped).__name__


def test_every_classified_member_resolves_on_the_class_and_none_is_a_stub() -> None:
    """Each member of the registry contract is defined by one of the
    binding's own modules, not inherited from elsewhere, and none of them
    names ``NotImplementedError``, the error a stub standing in for a member
    raises. The live twin calls every member on a provisioned store."""
    binding = {module.__name__ for module in _binding_modules()}
    for name in sorted(MEMBER_CLASSIFICATION):
        member = _function_of(inspect.getattr_static(PostgresArtifactRegistry, name))
        assert member.__module__ in binding, name
        assert "NotImplementedError" not in member.__code__.co_names, name


@pytest.mark.parametrize("schema", ["public", "PUBLIC", "pg_x", "a;b", "", "a" * 64])
def test_config_refuses_an_unsafe_schema_before_connecting(schema: str) -> None:
    with pytest.raises(ValueError):
        PostgresRegistryConfig(dsn=_FAKE_DSN, schema=schema, tenant=_TENANT)


@pytest.mark.parametrize("tenant", ["", provisioning.SENTINEL_TENANT_ID, "a\x00b", None, 7])
def test_config_refuses_an_unusable_tenant_before_connecting(tenant: object) -> None:
    with pytest.raises(ValueError):
        PostgresRegistryConfig(dsn=_FAKE_DSN, schema=_SCHEMA, tenant=tenant)


def test_config_repr_hides_the_dsn() -> None:
    text = repr(_config())
    assert "s3cret-password" not in text
    assert _SCHEMA in text and _TENANT in text


@pytest.mark.parametrize("value", [True, False, None, 1.0, "1", 2**63, -(2**63) - 1])
def test_int_check_refuses_bools_nulls_and_out_of_range(value: object) -> None:
    with pytest.raises(ValueError):
        pg_registry._require_int("expected_version", value)


@pytest.mark.parametrize("value", [0, 1, 2**63 - 1, -(2**63)])
def test_int_check_accepts_the_bigint_range(value: int) -> None:
    assert pg_registry._require_int("tick", value) == value


def test_keys_are_hex_whatever_the_spelling() -> None:
    artifact = uuid4()
    assert pg_registry._key(artifact) == artifact.hex
    assert pg_registry._key(str(artifact)) == artifact.hex
    assert pg_registry._key(str(artifact).upper()) == artifact.hex
    with pytest.raises(ValueError):
        pg_registry._key("not-a-uuid")


def test_connections_bound_a_link_that_stops_answering() -> None:
    """Keepalives probe an idle socket and the TCP user timeout bounds
    unacknowledged sends just past the server's own statement timeout, so a
    black-holed link fails the call instead of holding the registry lock."""
    bounds = pg_registry._tcp_bounds(_config(statement_timeout_ms=3500))
    assert bounds["keepalives"] == 1
    assert bounds["tcp_user_timeout"] > 3500
    idle_detection_s = bounds["keepalives_idle"] + bounds["keepalives_interval"] * bounds["keepalives_count"]
    assert idle_detection_s <= 60


class _FakeDriverError(Exception):
    sqlstate = None


class _FakeInterfaceError(_FakeDriverError):
    pass


@dataclass
class _DroppingConnection:
    """A connection that opens and then dies during the bind statement."""

    closed: bool = False

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, *args: object) -> None:
        self.closed = True
        raise _FakeDriverError("server closed the connection unexpectedly")


@dataclass
class _ScriptedConnection:
    """A live connection whose bind statement answers ``row`` or fails with
    ``sqlstate``, and whose store holds ``epoch`` as the tenant's number. It
    keeps the name of every function called on it, in order."""

    row: tuple = ()
    sqlstate: str | None = None
    epoch: int = 100
    closed: bool = False
    description: object = "one column"
    called: list[str] = field(default_factory=list)

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, sql: str, *args: object) -> None:
        self.called += re.findall(rf"{_SCHEMA}\.(\w+)\(", sql)
        if self.sqlstate is not None:
            error = _FakeDriverError("canceling statement due to lock timeout")
            error.sqlstate = self.sqlstate
            raise error

    def fetchone(self) -> tuple:
        return self.row

    def fetchall(self) -> list[tuple]:
        return [(None, [], [])] if self.called[-1] == "capture_version_vector" else [(self.epoch,)]

    def close(self) -> None:
        self.closed = True


def _bind_probe() -> PostgresArtifactRegistry:
    reg = _unbound()
    reg._config = _config(lock_timeout_ms=1500, statement_timeout_ms=3500)  # noqa: SLF001
    reg._incarnation = None  # noqa: SLF001
    reg._pg = type("Driver", (), {"Error": _FakeDriverError, "InterfaceError": _FakeInterfaceError})  # noqa: SLF001
    return reg


def test_the_timeouts_ride_on_the_connection_after_the_dsns_own_options() -> None:
    cfg = _config(lock_timeout_ms=1500, statement_timeout_ms=3500)
    timeouts = "-c lock_timeout=1500 -c statement_timeout=3500"
    assert pg_registry._session_options(cfg, None) == timeouts
    assert pg_registry._session_options(cfg, "-c search_path=x") == f"-c search_path=x {timeouts}"


@pytest.mark.parametrize("sqlstate", ["55P03", "57014"])
def test_a_bind_check_that_times_out_is_retryable(sqlstate: str) -> None:
    with pytest.raises(CasRetryable) as raised:
        _bind_probe()._check_session(_ScriptedConnection(sqlstate=sqlstate))  # noqa: SLF001
    assert raised.value.cause == "bind"


def test_a_session_without_the_configured_timeouts_is_refused() -> None:
    from ccs.coordinator.postgres.registry import PostgresBindingError  # noqa: PLC0415

    token = str(UUID(int=5))
    unbounded = _ScriptedConnection(row=("read committed", 0, 0, provisioning.SCHEMA_VERSION, token, True, False, "on", "on"))
    with pytest.raises(PostgresBindingError, match="timeouts"):
        _bind_probe()._check_session(unbounded)  # noqa: SLF001
    bounded = _ScriptedConnection(row=("read committed", 1500, 3500, provisioning.SCHEMA_VERSION, token, True, False, "on", "on"))
    reg = _bind_probe()
    reg._check_session(bounded)  # noqa: SLF001
    assert reg.store_incarnation == UUID(int=5).hex


def _bound_to(token: str) -> PostgresArtifactRegistry:
    """A registry whose bind check read ``token`` as the store's incarnation."""
    reg = _bind_probe()
    reg._check_session(_ScriptedConnection(row=_bind_row(token=token)))  # noqa: SLF001
    return reg


@pytest.mark.parametrize("spelling", [str(UUID(int=5)), str(UUID(int=5)).upper(), UUID(int=5).hex])
def test_the_store_incarnation_is_the_bind_tokens_hex_however_spelled(spelling: str) -> None:
    """The workspace pin records this value, so it is one spelling: 32
    lowercase hex digits, whatever form the store's token took."""
    assert _bound_to(spelling).store_incarnation == UUID(int=5).hex
    assert re.fullmatch(r"[0-9a-f]{32}", UUID(int=5).hex)


def test_the_store_incarnation_does_not_follow_the_coordinator_epoch(monkeypatch) -> None:
    """The coordinator epoch is the registry contract's, free to change what
    it reports; the store's incarnation is read from the bind alone."""
    monkeypatch.setattr(PostgresArtifactRegistry, "coordinator_epoch", property(lambda self: "7" * 32))
    reg = _bound_to(str(UUID(int=5)))
    assert reg.coordinator_epoch == "7" * 32
    assert reg.store_incarnation == UUID(int=5).hex


@pytest.mark.parametrize("token", ["not-a-uuid", "", "5" * 31])
def test_a_malformed_incarnation_token_is_refused_as_a_store_refusal(token: str) -> None:
    """A token the store holds but that is no UUID is a store this binding
    cannot identify: refused with the binding's own words, never the token,
    and carried to the start as a store refusal."""
    from ccs.coordinator.backend_selection import (  # noqa: PLC0415
        BIND_CAUSE_STORE_REFUSED,
        POSTGRES_BACKEND,
        BackendBindRefused,
        BackendSelection,
        _bind_postgres,
    )

    with pytest.raises(pg_registry.PostgresBindingError, match="incarnation") as raised:
        _bound_to(token)
    assert raised.value.__context__ is None and raised.value.__cause__ is None
    if token:
        assert token not in str(raised.value)

    selection = BackendSelection(kind=POSTGRES_BACKEND, url=_PLAIN_DSN, schema=_SCHEMA)
    with pytest.raises(BackendBindRefused) as refused:
        _bind_postgres(lambda config: _bound_to(token), selection, _TENANT)
    assert refused.value.cause == BIND_CAUSE_STORE_REFUSED


# What the two refusals say: the store must be provisioned again, and the
# privilege rule a login broke.
_CATALOG_RULE = "lacks a function this registry calls"
_PRIVILEGE_RULE = "more privilege than the coordinator role"
_PASSWORD = "pw-read-from-a-file"
_PLAIN_DSN = "postgresql://ccs@127.0.0.1:1/ccs"


def _bind_row(
    functions_present: bool = True,
    over_privileged: bool = False,
    token: str = str(UUID(int=5)),
    version: int = provisioning.SCHEMA_VERSION,
) -> tuple:
    """The bind statement's answer for a store at ``version``, the one this
    registry was written for unless given, holding incarnation ``token``, then
    whether every function it calls resolves and whether the login holds more
    than the coordinator role, then the server's fsync and
    synchronous_commit."""
    return ("read committed", 1500, 3500, version, token, functions_present, over_privileged, "on", "on")


@dataclass
class _RecordingDriver:
    """A driver whose connect records its arguments, then hands out a live
    connection answering ``row`` and ``epoch``, or fails when there is no
    row."""

    row: tuple | None = None
    epoch: int = 100
    connects: list[tuple[tuple, dict]] = field(default_factory=list)
    Error = _FakeDriverError
    InterfaceError = _FakeInterfaceError
    conninfo = SimpleNamespace(conninfo_to_dict=lambda dsn: {})

    def connect(self, *args: object, **kwargs: object) -> _ScriptedConnection:
        self.connects.append((args, kwargs))
        if self.row is None:
            raise _FakeDriverError("could not connect to server")
        return _ScriptedConnection(row=self.row, epoch=self.epoch)


def test_the_password_is_its_own_connect_argument_never_part_of_the_dsn() -> None:
    driver = _RecordingDriver(row=_bind_row())
    reg = _bind_probe()
    reg._pg = driver  # noqa: SLF001 - the probe records what the binding dials with
    reg._config = _config(_PLAIN_DSN, password=_PASSWORD)  # noqa: SLF001
    reg._connect()  # noqa: SLF001
    reg._config = _config(_PLAIN_DSN)  # noqa: SLF001
    reg._connect()  # noqa: SLF001

    (with_password, without_password) = driver.connects
    assert with_password[0] == (_PLAIN_DSN,)
    assert with_password[1]["password"] == _PASSWORD
    assert without_password[0] == (_PLAIN_DSN,)
    assert "password" not in without_password[1]


def test_the_config_repr_shows_neither_the_dsn_nor_the_password() -> None:
    config = _config(password=_PASSWORD)
    for text in (repr(config), str(config)):
        assert _PASSWORD not in text and "s3cret-password" not in text and _FAKE_DSN not in text


def _bind_refusal(**changes) -> str:
    with pytest.raises(pg_registry.PostgresBindingError) as raised:
        _bind_probe()._check_session(_ScriptedConnection(row=_bind_row(**changes)))  # noqa: SLF001
    return str(raised.value)


# What rebuilding a store is called: advice to do it would lose the store's id
# and rows, which the upgrade keeps.
_REBUILD_RE = re.compile(r"drop|delet|wipe|provision", re.IGNORECASE)


def test_a_store_missing_a_function_this_registry_calls_is_sent_to_the_upgrade() -> None:
    refusal = _bind_refusal(functions_present=False)
    assert _CATALOG_RULE in refusal
    assert "render_upgrade_sql" in refusal and "--prepare-for-migration" in refusal
    assert not _REBUILD_RE.search(refusal)


def test_a_store_of_an_earlier_version_is_sent_to_the_upgrade() -> None:
    refusal = _bind_refusal(version=provisioning.SCHEMA_VERSION - 1)
    assert f"schema version {provisioning.SCHEMA_VERSION - 1}" in refusal
    assert "render_upgrade_sql" in refusal and "--prepare-for-migration" in refusal
    assert not _REBUILD_RE.search(refusal)


def test_a_store_of_a_later_version_asks_for_a_newer_package() -> None:
    """The upgrade script this package renders would refuse that store too."""
    refusal = _bind_refusal(version=provisioning.SCHEMA_VERSION + 1)
    assert "a later release upgraded this store: upgrade this package" in refusal
    assert "render_upgrade_sql" not in refusal
    assert not _REBUILD_RE.search(refusal)


def test_more_privilege_than_the_coordinator_role_is_refused_only_when_required() -> None:
    lenient = _bind_probe()
    lenient._check_session(_ScriptedConnection(row=_bind_row(over_privileged=True)))  # noqa: SLF001
    assert lenient.store_incarnation == UUID(int=5).hex

    strict = _bind_probe()
    strict._config = _config(require_app_role=True)  # noqa: SLF001
    with pytest.raises(pg_registry.PostgresBindingError, match=_PRIVILEGE_RULE):
        strict._check_session(_ScriptedConnection(row=_bind_row(over_privileged=True)))  # noqa: SLF001
    strict._check_session(_ScriptedConnection(row=_bind_row()))  # noqa: SLF001
    assert strict.store_incarnation == UUID(int=5).hex


def test_a_call_after_close_is_refused_without_dialling() -> None:
    driver = _RecordingDriver()
    reg = _bind_probe()
    reg._pg, reg._lock, reg._conn = driver, threading.RLock(), None  # noqa: SLF001 - a store-less registry

    reg.close()

    with pytest.raises(pg_registry.PostgresBindingError, match="closed"):
        reg.get_state_map(uuid4())
    assert driver.connects == []


def test_every_bind_reads_the_servers_durability_settings(caplog) -> None:
    """Each (re)connect keeps the server's fsync and synchronous_commit as it
    read them, and warns when fsync is off."""
    token = str(UUID(int=5))
    reg = _bind_probe()
    reg._check_session(_ScriptedConnection(row=("read committed", 1500, 3500, provisioning.SCHEMA_VERSION, token, True, False, "on", "off")))  # noqa: SLF001
    assert reg._bind_durability == ("on", "off")  # noqa: SLF001
    assert not caplog.records
    with caplog.at_level(logging.WARNING, logger="ccs.coordinator.postgres.registry"):
        reg._check_session(_ScriptedConnection(row=("read committed", 1500, 3500, provisioning.SCHEMA_VERSION, token, True, False, "off", "on")))  # noqa: SLF001
    assert reg._bind_durability == ("off", "on")  # noqa: SLF001
    assert ["fsync off" in record.getMessage() for record in caplog.records] == [True]


def _bound_registry(driver: _RecordingDriver) -> PostgresArtifactRegistry:
    """A registry bound through ``driver``, as its constructor binds one."""
    reg = _bind_probe()
    reg._pg, reg._lock, reg._captured = driver, threading.RLock(), {}  # noqa: SLF001 - a store-less registry
    reg._conn = reg._connect()  # noqa: SLF001
    return reg


def test_the_first_bind_starts_the_epoch_and_a_reconnect_only_reads_it() -> None:
    """Only a registry that holds no number may ask the store to write one:
    after that the number is read, so a row that went missing is refused
    rather than written again."""
    driver = _RecordingDriver(row=_bind_row(), epoch=100)
    reg = _bound_registry(driver)
    assert (reg._conn.called, reg.coordinator_epoch) == (["schema_version", "start_epoch"], "100")  # noqa: SLF001

    reg._conn.closed, driver.epoch = True, 101  # noqa: SLF001 - the server dropped it, and an advance ran meanwhile
    assert reg.current_epoch() == "101"
    assert reg._conn.called == ["schema_version", "current_epoch", "current_epoch"]  # noqa: SLF001


def test_a_store_that_answers_a_lower_epoch_is_refused_until_it_is_advanced() -> None:
    """A lower number means the store went back to an earlier state. The
    registry refuses every call on it, keeps the number it read, and serves
    again once an advance has put the store above that number."""
    driver = _RecordingDriver(row=_bind_row(), epoch=100)
    reg = _bound_registry(driver)
    reg._conn.closed, driver.epoch = True, 99  # noqa: SLF001
    for _ in range(2):
        with pytest.raises(pg_registry.PostgresBindingError, match="went back to an earlier state") as refused:
            reg.current_epoch()
        told = str(refused.value)
        assert "99" in told and "100" in told and f"SELECT {_SCHEMA}.advance_epoch(" in told
        assert (reg.coordinator_epoch, reg._conn.closed) == ("100", True)  # noqa: SLF001

    driver.epoch = 500
    assert (reg.current_epoch(), reg.coordinator_epoch) == ("500", "500")


def test_a_lower_epoch_on_a_live_connection_is_refused_too() -> None:
    driver = _RecordingDriver(row=_bind_row(), epoch=100)
    reg = _bound_registry(driver)
    reg._conn.epoch = 99  # noqa: SLF001
    with pytest.raises(pg_registry.PostgresBindingError, match="went back to an earlier state"):
        reg.current_epoch()
    assert reg.coordinator_epoch == "100"


def test_an_advance_that_stays_below_the_number_read_before_says_it_was_made() -> None:
    """The store went back, and one advance did not reach the number this
    registry read before. The store has kept the advance, so the caller is
    told so, and can tell this error from one where nothing was written."""
    reg = _bound_registry(_RecordingDriver(row=_bind_row(), epoch=100))
    reg._conn.epoch = 99  # noqa: SLF001
    with pytest.raises(AdvanceStillBehind) as refused:
        reg.advance_epoch("restored from a dump")
    assert str(refused.value).startswith("the advance to 99 was made and recorded, but ")
    assert "below the 100 this registry read before" in str(refused.value)
    assert reg.coordinator_epoch == "100"

    with pytest.raises(pg_registry.PostgresBindingError) as read:
        reg.current_epoch()
    assert "the advance" not in str(read.value) and not isinstance(read.value, AdvanceStillBehind)


def test_a_tenant_without_an_epoch_is_a_typed_refusal() -> None:
    reg = _bound_registry(_RecordingDriver(row=_bind_row()))
    reg._conn.sqlstate = provisioning.MISSING_EPOCH_SQLSTATE  # noqa: SLF001
    for call in (
        reg.current_epoch,
        lambda: reg.advance_epoch("a drill"),
        lambda: reg.get_artifact_generation_and_epoch(uuid4()),
    ):
        with pytest.raises(pg_registry.PostgresBindingError, match="no coordinator epoch") as refused:
            call()
        assert refused.value.sqlstate == provisioning.MISSING_EPOCH_SQLSTATE


@pytest.mark.parametrize("lost", [False, True], ids=["timed-out", "lost"])
def test_a_bind_that_cannot_read_the_epoch_closes_its_connection_and_is_retryable(monkeypatch, lost: bool) -> None:
    """Asking the store to start the number again is safe, so an answer lost
    or timed out there is retryable, as the bind check's own is."""
    opened: list[_ScriptedConnection] = []

    class _FailsOnTheEpoch(_ScriptedConnection):
        def execute(self, sql: str, *args: object) -> None:
            opened.append(self)
            if "start_epoch" in sql and lost:
                self.closed = True
                raise _FakeDriverError("the connection is closed")
            self.sqlstate = "55P03" if "start_epoch" in sql else None
            super().execute(sql, *args)

    monkeypatch.setitem(globals(), "_ScriptedConnection", _FailsOnTheEpoch)
    with pytest.raises(CasRetryable):
        _bound_registry(_RecordingDriver(row=_bind_row()))
    assert opened and all(conn.closed for conn in opened)


def test_reading_the_epoch_property_takes_no_lock_and_sends_nothing() -> None:
    """``begin_session`` reads it once its cut is pinned, where a failed read
    would report an opened session as an error."""
    reg = _bound_registry(_RecordingDriver(row=_bind_row()))
    tracker = _TrackingRLock()
    reg._lock, reg._conn = tracker, _FailingConnection()  # noqa: SLF001
    assert reg.coordinator_epoch == "100"
    assert tracker.events == []


def _answers_a_row(reg: PostgresArtifactRegistry, epoch: int) -> _ScriptedConnection:
    """The registry's connection, which from now on answers any statement but a
    call for the number with one artifact's row and ``epoch``."""
    conn = reg._conn  # noqa: SLF001
    conn.called.clear()
    conn.fetchall = lambda: [("a.md", 3, "0" * 64, 7, 2, epoch)]
    return conn


def test_a_row_and_its_epoch_are_one_statement() -> None:
    reg = _bound_registry(_RecordingDriver(row=_bind_row()))
    conn, sent = _answers_a_row(reg, 101), []
    execute = conn.execute
    conn.execute = lambda sql, *args: (sent.append(sql), execute(sql, *args))
    artifact_id = uuid4()
    row, generation, epoch = reg.get_artifact_generation_and_epoch(artifact_id)
    assert (row.id, row.name, row.version, generation, epoch) == (artifact_id, "a.md", 3, 2, "101")
    assert reg.coordinator_epoch == "101"
    assert len(sent) == 1 and "artifacts" in sent[0] and conn.called == ["current_epoch"]


def test_a_row_that_is_not_there_brings_no_epoch() -> None:
    reg = _bound_registry(_RecordingDriver(row=_bind_row()))
    _answers_a_row(reg, 101).fetchall = list
    assert reg.get_artifact_generation_and_epoch(uuid4()) is None
    assert reg.coordinator_epoch == "100"


def test_a_row_with_a_lower_epoch_is_refused() -> None:
    reg = _bound_registry(_RecordingDriver(row=_bind_row()))
    _answers_a_row(reg, 99)
    with pytest.raises(pg_registry.PostgresBindingError, match="went back to an earlier state"):
        reg.get_artifact_generation_and_epoch(uuid4())
    assert reg.coordinator_epoch == "100"


def test_an_epoch_is_kept_before_another_thread_reads_the_next_one() -> None:
    """Two requests are served at once and an advance lands between their
    reads. Were the first number kept only after the second, a healthy store
    would look as if it had gone back."""
    reg = _bound_registry(_RecordingDriver(row=_bind_row()))
    conn, later, note = _answers_a_row(reg, 100), [], reg._note_epoch  # noqa: SLF001
    other = threading.Thread(target=lambda: later.append(reg.current_epoch()))

    def noted_while_another_reads(epoch: object) -> object:
        if not other.ident:
            conn.fetchall = lambda: [(101,)]
            other.start()
            other.join(0.3)  # long enough for a read that nothing holds back
        return note(epoch)

    reg._note_epoch = noted_while_another_reads  # noqa: SLF001
    assert reg.get_artifact_generation_and_epoch(uuid4())[2] == "100"
    other.join(10)
    assert (later, reg.coordinator_epoch) == (["101"], "101")


def test_a_capture_reads_the_epoch_before_it_takes_the_cut() -> None:
    """In the other order an advance between the two would mark a cut taken
    before it with the number that came after it."""
    driver = _RecordingDriver(row=_bind_row())
    reg = _bound_registry(driver)
    reg._conn.epoch = 101  # noqa: SLF001
    assert reg.capture_version_vector([], "token") == {}
    assert reg._conn.called[-2:] == ["current_epoch", "capture_version_vector"]  # noqa: SLF001
    assert reg.coordinator_epoch == "101"


def test_an_advance_answers_the_new_epoch_and_keeps_it() -> None:
    reg = _bound_registry(_RecordingDriver(row=_bind_row()))
    reg._conn.epoch = 101  # noqa: SLF001
    assert (reg.advance_epoch("the host is gone"), reg.coordinator_epoch) == ("101", "101")
    assert reg._conn.called[-1] == "advance_epoch"  # noqa: SLF001


@pytest.mark.parametrize(
    "reason", [None, 7, b"r", "", " \t\n", "a\x00b", "a\ud800", "r" * (_vocab.EPOCH_REASON_MAX_CHARS + 1)]
)
def test_an_advance_without_a_usable_reason_is_refused_before_the_lock_or_the_store(reason: object) -> None:
    reg = _unbound()
    tracker = _TrackingRLock()
    reg._lock, reg._conn = tracker, _FailingConnection()  # noqa: SLF001
    with pytest.raises(ValueError, match="reason"):
        reg.advance_epoch(reason)
    assert tracker.events == []


def test_an_advance_whose_answer_was_lost_is_reported_as_unknown_and_not_sent_again() -> None:
    reg = _bound_registry(_RecordingDriver(row=_bind_row()))
    reg._conn = lost = _DroppingConnection()  # noqa: SLF001
    with pytest.raises(CasIndeterminate):
        reg.advance_epoch("the host is gone")
    assert lost.closed and reg.coordinator_epoch == "100"


def test_the_query_for_the_locks_holders_keeps_a_quoted_tenant_one_value() -> None:
    query = _epoch.epoch_lock_holders_query("ccs", "o'neil")
    assert "= hashtextextended('ccs:epoch:' || 'o''neil', 0);" in query


def test_only_the_binding_offers_the_epoch_capability(tmp_path: Path) -> None:
    """The shipped registries keep a random label that never moves, so a
    caller finds nothing to advance on them."""
    assert isinstance(_unbound(), CoordinatorEpochStore)
    with SqliteArtifactRegistry(tmp_path / "epoch.db") as sqlite_registry:
        for shipped in (sqlite_registry, ArtifactRegistry()):
            assert not isinstance(shipped, CoordinatorEpochStore), type(shipped).__name__


def test_an_unbound_registry_satisfies_the_protocol_check() -> None:
    """Python 3.11 checks a runtime protocol by reading every member,
    properties included, so the property must answer before __init__."""
    assert _unbound().coordinator_epoch == ""
    assert _unbound().store_incarnation == ""
    assert isinstance(_unbound(), RegistryBase)


def test_retain_versions_refused_at_bind(monkeypatch) -> None:
    """The store keeps content hashes, not bodies, so a registry asked to
    retain versions is refused before the driver is imported or a connection
    is tried: here there is neither a driver nor a reachable server."""
    monkeypatch.setitem(sys.modules, "psycopg", None)
    with pytest.raises(RetentionNotDeclared) as raised:
        PostgresArtifactRegistry(_config(), retain_versions=True)
    assert raised.value.operation == "retain_versions"


@pytest.mark.parametrize("member", ["get_content_at_version", "get_version_record"])
def test_version_reads_refuse_before_the_lock_or_the_store(member: str) -> None:
    """A store that keeps no bodies has no version to read: each version read
    raises the typed retention error, never a not-hosted stub's, and takes
    neither the registry lock nor the connection."""
    reg = _unbound()
    tracker = _TrackingRLock()
    reg._lock = tracker  # noqa: SLF001 - the probe watches the lock
    reg._conn = _FailingConnection()  # noqa: SLF001 - a statement sent on it would raise something else
    with pytest.raises(RetentionNotDeclared) as raised:
        getattr(reg, member)(uuid4(), 1)
    assert not isinstance(raised.value, NotImplementedError)
    assert raised.value.operation == member
    assert tracker.events == []


def test_an_unknown_foreign_write_outcome_is_refused_before_the_lock_or_the_store() -> None:
    """An outcome outside the shipped three-word vocabulary raises
    ``ValueError``, as on the shipped registries, before the registry lock
    is taken or a statement is sent, so it never reaches the store's
    function."""
    reg = _unbound()
    tracker = _TrackingRLock()
    reg._lock = tracker  # noqa: SLF001 - the probe watches the lock
    reg._conn = _FailingConnection()  # noqa: SLF001 - a statement sent on it would raise something else
    with pytest.raises(ValueError, match="probably_foreign"):
        reg.record_foreign_write(uuid4(), "probably_foreign", "a" * 64)
    assert tracker.events == []


def test_retention_meta_declares_no_retention() -> None:
    assert _unbound().retention_meta() == (False, None)


def test_fold_bucket_peers_answers_none_without_the_lock_or_the_store() -> None:
    """The store keeps names exactly as given and builds no fold index, so no
    artifact shares a fold bucket: the answer is empty, and is given without
    taking the registry lock or sending a statement."""
    reg = _unbound()
    tracker = _TrackingRLock()
    reg._lock = tracker  # noqa: SLF001 - the probe watches the lock
    reg._conn = _FailingConnection()  # noqa: SLF001 - a statement sent on it would raise
    assert reg.fold_bucket_peers(uuid4()) == []
    assert tracker.events == []


def test_a_connection_lost_during_the_bind_check_is_retryable() -> None:
    reg = _unbound()
    reg._config = _config()  # noqa: SLF001 - the probe drives the bind check, not a store
    reg._incarnation = None  # noqa: SLF001
    reg._pg = type("Driver", (), {"Error": _FakeDriverError, "InterfaceError": _FakeInterfaceError})  # noqa: SLF001
    with pytest.raises(CasRetryable) as raised:
        reg._check_session(_DroppingConnection())  # noqa: SLF001
    assert raised.value.cause == "bind"
    assert "unexpectedly" not in str(raised.value)


@pytest.mark.parametrize("token", [None, 7, "bearer\x00secret", "bearer\ud800secret"])
def test_session_members_refuse_an_unusable_token_before_sending(token: object) -> None:
    reg = _unbound()
    calls = (
        lambda: reg.capture_version_vector([], token),
        lambda: reg.get_session_cut(token),
        lambda: reg.get_session_meta(token),
        lambda: reg.release_session(token),
    )
    for call in calls:
        with pytest.raises(ValueError, match="unusable session token") as raised:
            call()
        assert repr(token) not in str(raised.value)
        assert "secret" not in str(raised.value)


def test_every_select_is_scoped_to_the_tenant() -> None:
    """Every read a binding module sends names the binding's tenant, except
    the bind check, which reads the sentinel's reserved tenant, the store's
    clock and names, which come from no table; every function call passes the
    tenant as its first argument."""
    constants = [(module.__name__, name, value) for module in _binding_modules() for name, value in vars(module).items()]
    statements = {f"{module}.{name}": (name, value) for module, name, value in constants if name.startswith("_SQL_")}
    calls = {f"{module}.{name}": value for module, name, value in constants if name.startswith("_CALL_")}
    assert statements and calls, "no SQL constants found"
    for where, (name, sql) in statements.items():
        if name == "_SQL_BIND_CHECK":
            assert "tenant_id = %s" in sql
            continue
        if name == "_SQL_STORE_CLOCK":
            assert sql == f"SELECT {_vocab._STORE_CLOCK_SQL}"  # noqa: SLF001 - the vocabulary's own fragment
            continue
        if name == "_SQL_DESCRIBE_STORE":
            assert " FROM " not in sql.replace(_vocab._STORE_CLOCK_SQL, "")  # noqa: SLF001 - as above
            continue
        assert re.search(r"\btenant_id = %s", sql), where
    for where, sql in calls.items():
        assert re.search(r"(?:FROM|SELECT) \{sch\}\.\w+\(%s[,)]", sql), where


def test_session_keys_and_reap_handles_are_digests_of_the_token() -> None:
    """The store is keyed by the token's SHA-256 and lists only the SHA-256
    of that key, so neither value it holds is the bearer token."""
    key = hashlib.sha256(b"bearer-token").hexdigest()
    assert pg_registry._session_key("bearer-token") == key
    assert pg_registry._reap_handle(key) == hashlib.sha256(bytes.fromhex(key)).hexdigest()
    handle = pg_registry.SessionHandle(pg_registry._reap_handle(key))
    assert isinstance(handle, str) and handle == pg_registry._reap_handle(key)


_DIRECT_WRITE = re.compile(r"\b(?:INSERT\s+INTO|DELETE\s+FROM|TRUNCATE|MERGE\s+INTO|COPY\s+\S+\s+FROM|UPDATE\s+\S+\s+SET)\b")
_PROTECTED_ASSIGNMENT = re.compile(
    r"\bSET\s+(?:\w+\s*=\s*[^,]+,\s*)*(?:version|owner_generation|commit_token|state|read_generation)\s*="
)


def _string_text(node: ast.AST) -> str | None:
    """A string literal's text; an f-string's, with each field read as ``{}``."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return "".join(part.value if isinstance(part, ast.Constant) else "{}" for part in node.values)
    return None


def _direct_writes(source: str) -> list[str]:
    """Every string in ``source`` that writes a table or assigns a protected
    column itself, rather than calling one of the store's functions."""
    texts = (_string_text(node) for node in ast.walk(ast.parse(source)))
    return [text for text in texts if text and (_DIRECT_WRITE.search(text) or _PROTECTED_ASSIGNMENT.search(text))]


def test_no_direct_protected_column_mutation() -> None:
    """The binding changes the store only by calling the provisioning script's
    functions: no string it holds writes a table or assigns a version, owner
    generation, commit token, state or claim. The live half is the privilege
    arm in the provisioning tests, where the calling role cannot write."""
    for module in _binding_modules():
        assert _direct_writes(Path(inspect.getfile(module)).read_text()) == [], module.__name__


@pytest.mark.parametrize(
    "source",
    [
        '_SQL = "UPDATE {sch}.artifacts SET version = version + 1 WHERE tenant_id = %s"',
        "_SQL = \"UPDATE {sch}.agent_states SET granted_at_tick = 0, state = 'MODIFIED'\"",
        '_SQL = "INSERT INTO {sch}.session_pins VALUES (%s, %s, %s, %s)"',
        '_SQL = "DELETE FROM {sch}.anchor WHERE tenant_id = %s"',
        '_SQL = "SET commit_token = %s"',
        '_SET = "SET granted_at_tick = 0, version = %s"',
        'sql = f"UPDATE {schema}.{table} SET {column} = %s"',
        '_SQL = (\n    "UPDATE {sch}.artifacts "\n    "SET owner_generation = 0"\n)',
    ],
)
def test_the_mutation_scan_sees_a_direct_write(source: str) -> None:
    assert _direct_writes(source)


@pytest.mark.parametrize(
    "member",
    sorted(
        set(MEMBER_CLASSIFICATION) - {"coordinator_epoch", "retention_meta"} - POSTGRES_STORELESS_MEMBERS
        | {name for name in dir(LivenessSweepStore) if not name.startswith("_")}
        | {name for name in dir(CoordinatorEpochStore) if not name.startswith("_")}
        | {name for name in dir(WriteAcquireStore) if not name.startswith("_")}
        | {name for name in dir(HeldCommitStore) if not name.startswith("_")}
    ),
)
def test_hosted_members_take_the_registry_lock(member: str) -> None:
    reg = _unbound()
    reg._conn = _FailingConnection()  # noqa: SLF001 - the probe drives the body, not the store
    reg._config = _config()  # noqa: SLF001
    reg._incarnation = UUID(int=1).hex  # noqa: SLF001
    reg._pg = None  # noqa: SLF001
    _assert_member_holds_lock(reg, member, _public_members(PostgresArtifactRegistry)[member])


def test_transition_flags_follow_the_shipped_trigger_sets() -> None:
    """The flags the binding sends are computed from the shipped trigger sets,
    for every trigger they name."""
    from ccs.coordinator.registry_protocol import (  # noqa: PLC0415
        CLAIM_CAPTURE_TRIGGERS,
        EPOCH_BUMP_TRIGGERS,
        SWEEP_RECLAIM_TRIGGERS,
    )

    triggers = EPOCH_BUMP_TRIGGERS | SWEEP_RECLAIM_TRIGGERS | CLAIM_CAPTURE_TRIGGERS | {"commit", "write", "unknown"}
    for trigger in sorted(triggers):
        flags = pg_registry._TransitionFlags.for_trigger(trigger)
        assert flags.bumps_epoch is (trigger in EPOCH_BUMP_TRIGGERS), trigger
        assert flags.reclaims is (trigger in SWEEP_RECLAIM_TRIGGERS), trigger
        assert flags.captures_claim is (trigger in CLAIM_CAPTURE_TRIGGERS), trigger
        assert flags.promotes_commit is (trigger == "commit"), trigger


# --- the write grant ---------------------------------------------------------------


def _asking(row: tuple, monkeypatch: pytest.MonkeyPatch) -> tuple[PostgresArtifactRegistry, list[tuple]]:
    """A registry whose store answers ``row`` to every change it is asked for,
    and those changes."""
    reg, sent = _unbound(), []
    reg._lock = threading.RLock()  # noqa: SLF001 - held around a commit and what may follow it
    monkeypatch.setattr(reg, "_mutate", lambda *call: (sent.append(call), [row])[1], raising=False)
    return reg, sent


def _write_row(outcome: str, **fields: object) -> tuple:
    """One row of the store's answer to a write, the fields it does not name
    left out as the store leaves them."""
    names = ("current_version", "holder", "successor", "version_at_transfer", "ended_agents", "ended_states")
    return (outcome, *(fields.pop(name, None) for name in names), *fields)


@pytest.mark.parametrize("if_unheld", [False, True])
def test_a_write_is_one_call_whose_row_is_the_grant(monkeypatch: pytest.MonkeyPatch, if_unheld: bool) -> None:
    artifact, agent, identity, reader, writer = (uuid4() for _ in range(5))
    row = _write_row(
        "win", current_version=3, ended_agents=[reader.hex, writer.hex], ended_states=["SHARED", "MODIFIED"]
    )
    reg, sent = _asking(row, monkeypatch)
    monkeypatch.setattr(time, "time", lambda: 1234.5)

    granted = reg.acquire_write(
        WriteRequest(artifact_id=artifact, agent_id=agent, identity=identity, if_unheld=if_unheld)
    )

    assert granted == WriteGrant(version=3, ended=((reader, MESIState.SHARED), (writer, MESIState.MODIFIED)))
    ((statement, about, params),) = sent
    assert "{sch}.acquire_write(" in statement and about == artifact
    assert params == (artifact.hex, agent.hex, identity.hex, if_unheld, 1234.5)
    assert statement.count("%s") == 1 + len(params)


@pytest.mark.parametrize("tick", ["1", True, 1.0, None])
def test_a_write_with_a_tick_that_is_no_int_asks_the_store_nothing(
    monkeypatch: pytest.MonkeyPatch, tick: object
) -> None:
    """The store does not keep the tick, but the signals carry it."""
    reg, sent = _asking(_write_row("win", current_version=1, ended_agents=[], ended_states=[]), monkeypatch)
    asked = WriteRequest(artifact_id=uuid4(), agent_id=uuid4(), identity=uuid4(), issued_at_tick=tick)
    with pytest.raises(ValueError, match="^issued_at_tick must be an int"):
        reg.acquire_write(asked)
    assert sent == []


def test_a_refused_write_names_what_refused_it(monkeypatch: pytest.MonkeyPatch) -> None:
    artifact, other = uuid4(), uuid4()
    asked = WriteRequest(artifact_id=artifact, agent_id=uuid4(), identity=uuid4())

    given, _ = _asking(_write_row("handed_off", current_version=2, successor=other.hex, version_at_transfer=2), monkeypatch)
    with pytest.raises(GiverFenced) as fenced:
        given.acquire_write(asked)
    assert (fenced.value.artifact_id, fenced.value.successor, fenced.value.version_at_transfer) == (artifact, other, 2)

    held, _ = _asking(_write_row("other_holder", current_version=2, holder=other.hex), monkeypatch)
    with pytest.raises(OtherHolder) as refused:
        held.acquire_write(asked)
    assert (refused.value.artifact_id, refused.value.holder_agent_id) == (artifact, other)


def test_an_answer_this_registry_does_not_know_is_neither_a_grant_nor_a_refusal(monkeypatch: pytest.MonkeyPatch) -> None:
    reg, _ = _asking(_write_row("perhaps"), monkeypatch)
    with pytest.raises(pg_registry.PostgresBindingError, match="perhaps") as raised:
        reg.acquire_write(WriteRequest(artifact_id=uuid4(), agent_id=uuid4(), identity=uuid4()))
    assert not isinstance(raised.value, CoherenceError)


def test_a_write_whose_answer_was_lost_is_reported_as_unknown() -> None:
    """The grant may stand, with every other copy ended."""
    reg = _bound_registry(_RecordingDriver(row=_bind_row()))
    reg._conn = _DroppingConnection()  # noqa: SLF001
    with pytest.raises(CasIndeterminate):
        reg.acquire_write(WriteRequest(artifact_id=uuid4(), agent_id=uuid4(), identity=uuid4()))


def test_the_stores_write_moves_agents_with_the_flags_the_binding_would_send() -> None:
    """The function holds what a write's trigger means, since it moves every
    agent itself. Each move is one call of the store's own transition."""
    from tests.coordinator.test_postgres_provisioning import _function_ddl  # noqa: PLC0415

    ddl = _function_ddl(provisioning.render_provisioning_sql(_SCHEMA, provisioning._PROVISIONING_ROLE), "acquire_write")
    flags = pg_registry._TransitionFlags.for_trigger("write")
    moves = re.findall(r"set_agent_state\(p_tenant_id, p_artifact_id, \w+, '(\w+)', 'write', 0, (\w+), (\w+), (\w+)\)", ddl)
    meant = tuple(str(flag).lower() for flag in (flags.bumps_epoch, flags.reclaims, flags.captures_claim))
    assert moves == [("INVALID", *meant), ("EXCLUSIVE", *meant)] and flags.promotes_commit is False
    assert ddl.index("UPDATE anchor ") < ddl.index("SELECT a.version") < ddl.index("set_agent_transient(")


# --- the commit under it -------------------------------------------------------------


def _commit_row(outcome: str, **fields: object) -> tuple:
    """One row of the store's answer to a commit under a write grant."""
    names = ("captured_generation", "owner_gen", "successor", "version_at_transfer", "held_state",
             "reclaim_trigger", "reclaim_tick", "ended_agents", "ended_states", "store_epoch")
    return (outcome, *(fields.pop(name, None) for name in names), *fields)


def _held_commit(artifact: UUID, agent: UUID, **fields: Any) -> HeldCommitRequest:
    asked = {"identity": agent, "expected_version": 3, "content_hash": "h4", **fields}
    return HeldCommitRequest(artifact_id=artifact, agent_id=agent, **asked)


def test_a_commit_under_a_grant_is_one_call_whose_row_names_what_it_ended(monkeypatch: pytest.MonkeyPatch) -> None:
    artifact, agent, identity, reader = (uuid4() for _ in range(4))
    row = _commit_row("win", captured_generation=1, owner_gen=1, ended_agents=[reader.hex], ended_states=["SHARED"])
    reg, sent = _asking(row, monkeypatch)

    assert reg.commit_held(_held_commit(artifact, agent, identity=identity, size_tokens=9)) == (
        (reader, MESIState.SHARED),
    )
    reg.commit_held(_held_commit(artifact, agent))

    (statement, about, params), (_, _, second) = sent
    assert "{sch}.commit_held(" in statement and about == artifact
    *asked, token, named, needed = params
    assert asked == [artifact.hex, agent.hex, identity.hex, 3, "h4", 9]
    assert (named, needed) == (None, False)
    assert statement.count("%s") == 1 + len(params)
    assert UUID(hex=token).hex == token and second[-3] != token


@pytest.mark.parametrize("value", ["3", True])
@pytest.mark.parametrize("field", ["expected_version", "size_tokens", "issued_at_tick"])
def test_a_commit_under_a_grant_refuses_a_number_that_is_none_before_it_is_sent(
    monkeypatch: pytest.MonkeyPatch, field: str, value: object
) -> None:
    reg, sent = _asking(_commit_row("win", ended_agents=[], ended_states=[]), monkeypatch)
    with pytest.raises(ValueError, match=f"^{field} must be an int"):
        reg.commit_held(_held_commit(uuid4(), uuid4(), **{field: value}))
    assert sent == []


def test_a_refused_commit_under_a_grant_names_what_refused_it(monkeypatch: pytest.MonkeyPatch) -> None:
    artifact, agent, successor = uuid4(), uuid4(), uuid4()

    def refused(outcome: str, **fields: object) -> Exception:
        reg, _ = _asking(_commit_row(outcome, **fields), monkeypatch)
        with pytest.raises(CoherenceError) as raised:
            reg.commit_held(_held_commit(artifact, agent))
        return raised.value

    fenced = refused("handed_off", owner_gen=1, successor=successor.hex, version_at_transfer=3)
    assert isinstance(fenced, GiverFenced)
    assert (fenced.artifact_id, fenced.successor, fenced.version_at_transfer) == (artifact, successor, 3)

    behind = refused("stale_read_generation", captured_generation=1, owner_gen=2, held_state="EXCLUSIVE")
    assert isinstance(behind, StaleReadGeneration)
    assert (behind.captured_generation, behind.owner_generation) == (1, 2)

    moved = refused("version_mismatch", captured_generation=1, owner_gen=1, held_state="EXCLUSIVE")
    assert isinstance(moved, CasRetryable) and (moved.artifact_id, moved.cause) == (artifact, "commit_version_moved")


@pytest.mark.parametrize(
    ("row", "told"),
    [
        ({"owner_gen": 2}, "state=None"),
        ({"captured_generation": 1, "owner_gen": 2, "held_state": "INVALID"}, "state=MESIState.INVALID"),
        (
            {"captured_generation": 1, "owner_gen": 2, "held_state": "SHARED",
             "reclaim_trigger": "reclaim_heartbeat", "reclaim_tick": 77},
            "state=MESIState.SHARED reclaimed_by=reclaim_heartbeat at_tick=77",
        ),
    ],
    ids=["no-row", "ended", "reclaimed-then-read"],
)
def test_a_commit_without_the_grant_is_told_the_state_and_the_reclaim(
    monkeypatch: pytest.MonkeyPatch, row: dict[str, object], told: str
) -> None:
    artifact, agent = uuid4(), uuid4()
    reg, _ = _asking(_commit_row("not_held", **row), monkeypatch)
    with pytest.raises(CommitNotAllowed) as refused:
        reg.commit_held(_held_commit(artifact, agent))
    assert str(refused.value) == f"commit_not_allowed agent={agent} artifact={artifact} {told}"
    pair = (1, 2) if "captured_generation" in row else (None, None)
    assert (refused.value.captured_generation, refused.value.owner_generation) == pair


def _swap_row(outcome: str, **fields: object) -> tuple:
    """One row of the store's answer to a compare-and-swap commit."""
    names = ("current_version", "captured_generation", "owner_gen", "invalidated", "artifact_name",
             "artifact_size_tokens", "store_epoch")
    return (outcome, *(fields.pop(name, None) for name in names), *fields)


def _batch_row(artifact: UUID, outcome: str, epoch: int | None) -> tuple:
    return (artifact.hex, outcome, 1, None, 0, None, epoch)


# Each commit, the row its store answers with, and the call that asks for it.
_COMMIT_CALLS: dict[str, tuple[Callable[..., tuple], Callable[..., Any]]] = {
    "commit_cas": (
        lambda _artifact, outcome, epoch: _swap_row(outcome, current_version=1, owner_gen=0, store_epoch=epoch),
        lambda reg, artifact, agent, **claim: reg.commit_cas(
            artifact, agent, expected_version=1, content_hash="h2", **claim
        ),
    ),
    "commit_cas_if_basis": (
        lambda _artifact, outcome, epoch: (
            *_swap_row(outcome, current_version=1, owner_gen=0, store_epoch=epoch), None, None
        ),
        lambda reg, artifact, agent, **claim: reg.commit_cas_if_basis(
            {artifact: 1}, artifact, agent, expected_version=1, content_hash="h2", **claim
        ),
    ),
    "commit_all": (
        _batch_row, lambda reg, artifact, agent, **claim: reg.commit_all(agent, {artifact: _entry(1)}, **claim)
    ),
    "commit_held": (
        lambda _artifact, outcome, epoch: _commit_row(outcome, store_epoch=epoch),
        lambda reg, artifact, agent, **claim: reg.commit_held(_held_commit(artifact, agent), **claim),
    ),
}
_EACH_COMMIT_CALL = pytest.mark.parametrize(("row", "commit"), _COMMIT_CALLS.values(), ids=_COMMIT_CALLS)


def _sent_epoch(
    monkeypatch: pytest.MonkeyPatch, row: Callable[..., tuple], commit: Callable[..., Any], **claim: object
) -> tuple[object, object]:
    """What ``commit`` sends for the number and for whether one is required,
    read off a store that then refuses it."""
    artifact = uuid4()
    reg, sent = _asking(row(artifact, "cas_unissuable", 7), monkeypatch)
    with pytest.raises(CasUnissuable):
        commit(reg, artifact, uuid4(), **claim)
    ((statement, _, params),) = sent
    assert statement.count("%s") == 1 + len(params)
    return params[-2:]


@_EACH_COMMIT_CALL
@pytest.mark.parametrize(
    ("claim", "sent"),
    [
        ({}, (None, False)),
        ({"epoch_claim": None}, (None, False)),
        ({"epoch_claim": EpochClaim()}, (None, False)),
        ({"epoch_claim": EpochClaim("5")}, ("5", False)),
        ({"epoch_claim": EpochClaim(None, True)}, (None, True)),
        # Neither True nor False is no word, so one is required.
        ({"epoch_claim": EpochClaim("5", None)}, ("5", True)),
        # What is a number is the store's to say, so these go as they are.
        ({"epoch_claim": EpochClaim("", True)}, ("", True)),
        ({"epoch_claim": EpochClaim(" 5", True)}, (" 5", True)),
    ],
    ids=["no-claim", "none", "empty", "named", "needed", "neither-word", "blank", "padded"],
)
def test_each_commit_sends_the_epoch_it_names_and_whether_one_is_required(
    monkeypatch: pytest.MonkeyPatch, row: Callable[..., tuple], commit: Callable[..., Any],
    claim: dict[str, object], sent: tuple[object, object],
) -> None:
    assert _sent_epoch(monkeypatch, row, commit, **claim) == sent


@_EACH_COMMIT_CALL
@pytest.mark.parametrize("token", ["5\x00", "\ud800", "\u0665", "5\u00a0", 5], ids=ascii)
def test_a_text_the_driver_cannot_send_reaches_the_store_as_no_number(
    monkeypatch: pytest.MonkeyPatch, row: Callable[..., tuple], commit: Callable[..., Any], token: object
) -> None:
    """So the store refuses it in its own order, after its other checks."""
    named, needed = _sent_epoch(monkeypatch, row, commit, epoch_claim=EpochClaim(token, True))
    assert needed is True and isinstance(named, str) and named.isascii() and not any(map(str.isdigit, named))


def _refusal(commit: Callable[..., Any], reg: PostgresArtifactRegistry, artifact: UUID, agent: UUID) -> Any:
    """What the commit was refused with, raised or answered."""
    try:
        answer = commit(reg, artifact, agent, epoch_claim=EpochClaim("5", True))
    except EpochRefused as refused:
        return refused
    return answer.per_artifact[artifact] if isinstance(answer, MultiCommitConflict) else answer


@_EACH_COMMIT_CALL
@pytest.mark.parametrize("reason", ["epoch_stale", "epoch_required"])
def test_each_commit_refused_over_the_epoch_carries_both_numbers_and_is_told_to_the_observers(
    monkeypatch: pytest.MonkeyPatch, row: Callable[..., tuple], commit: Callable[..., Any], reason: str
) -> None:
    artifact, agent = uuid4(), uuid4()
    reg, _ = _asking(row(artifact, reason, 7), monkeypatch)
    reg.conflict_callbacks = []
    fired = _recorded(reg)
    refused = _refusal(commit, reg, artifact, agent)
    assert (refused.reason, refused.named_epoch, refused.store_epoch) == (reason, "5", "7")
    assert fired == [(artifact, agent, reason)]


@_EACH_COMMIT_CALL
def test_a_number_the_store_never_gave_out_raises_and_no_observer_hears_of_it(
    monkeypatch: pytest.MonkeyPatch, row: Callable[..., tuple], commit: Callable[..., Any]
) -> None:
    artifact = uuid4()
    reg, _ = _asking(row(artifact, "cas_unissuable", 7), monkeypatch)
    reg.conflict_callbacks = []
    fired = _recorded(reg)
    with pytest.raises(CasUnissuable) as refused:
        commit(reg, artifact, uuid4(), epoch_claim=EpochClaim("8", True))
    assert refused.value.comparand == "epoch_token" and refused.value.artifact_id in (artifact, (artifact,))
    assert fired == []


def test_a_commit_answer_this_registry_does_not_know_is_neither_landed_nor_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reg, _ = _asking(_commit_row("perhaps"), monkeypatch)
    with pytest.raises(pg_registry.PostgresBindingError, match="perhaps") as raised:
        reg.commit_held(_held_commit(uuid4(), uuid4()))
    assert not isinstance(raised.value, CoherenceError)


def test_a_commit_under_a_grant_whose_answer_was_lost_is_reported_as_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The store cannot be reached afterwards either."""
    monkeypatch.setattr(_lost_commit, "_PAUSE_SEC", 0.001)
    driver = _RecordingDriver(row=_bind_row())
    reg = _bound_registry(driver)
    reg._config = replace(reg._config, lost_commit_timeout_ms=120)  # noqa: SLF001
    reg._conn, driver.row = _DroppingConnection(), None  # noqa: SLF001
    with pytest.raises(CasIndeterminate):
        reg.commit_held(_held_commit(uuid4(), uuid4()))
    assert len(driver.connects) > 2, "it asked only once"


def test_a_connect_takes_no_further_step_once_its_time_is_over() -> None:
    reg = _bind_probe()
    reg._pg = _RecordingDriver(row=_bind_row())  # noqa: SLF001
    with pytest.raises(CasRetryable) as late:
        reg._connect(time.monotonic())  # noqa: SLF001
    assert late.value.cause == "out_of_time"


def test_a_commit_that_loses_its_link_every_time_is_not_sent_without_a_pause(monkeypatch: pytest.MonkeyPatch) -> None:
    reg, sent = _bound_registry(_RecordingDriver(row=_bind_row())), []
    reg._config = replace(reg._config, lost_commit_timeout_ms=500)  # noqa: SLF001

    def lose_the_link(_template: str, about: object, _params: object) -> None:
        sent.append(about)
        raise CasIndeterminate(about, "connection_lost")

    monkeypatch.setattr(reg, "_mutate", lose_the_link)
    monkeypatch.setattr(reg, "_ask", lambda *_asked: [("cancelled",)])
    with pytest.raises(CasRetryable) as told:
        reg.commit_held(_held_commit(uuid4(), uuid4()))
    assert told.value.cause == "commit_cancelled"
    assert 2 <= len(sent) <= 0.5 / _lost_commit._PAUSE_SEC + 1  # noqa: SLF001


def test_the_stores_commit_moves_agents_with_the_flags_the_binding_would_send() -> None:
    """The promotion's own check is not asked for: the function has made it
    under the same anchor, before it wrote the version."""
    from tests.coordinator.test_postgres_provisioning import _function_ddl  # noqa: PLC0415

    ddl = _function_ddl(provisioning.render_provisioning_sql(_SCHEMA, provisioning._PROVISIONING_ROLE), "commit_held")
    flags = pg_registry._TransitionFlags.for_trigger("commit")
    moves = re.findall(r"set_agent_state\(p_tenant_id, p_artifact_id, \w+, '(\w+)', 'commit', 0, (\w+), (\w+), (\w+)\)", ddl)
    meant = tuple(str(flag).lower() for flag in (flags.bumps_epoch, flags.reclaims, flags.captures_claim))
    assert moves == [("INVALID", *meant), ("MODIFIED", *meant)]
    steps = ("UPDATE anchor ", "SELECT a.name", "'not_held'", "PERFORM persist_artifact(", "'INVALID', 'commit'", "'MODIFIED', 'commit'")
    assert sorted(steps, key=ddl.index) == list(steps)


class _FailingConnection:
    closed = False

    def cursor(self):
        raise RuntimeError("no store in the lock probe")


# --- live -------------------------------------------------------------------------


@dataclass(frozen=True)
class _Store:
    dsn: str

    def owner(self):
        import psycopg  # noqa: PLC0415 - the live half needs the extra

        return psycopg.connect(self.dsn, autocommit=True)

    def registry(self, tenant: str = _TENANT, **extra: object) -> PostgresArtifactRegistry:
        return PostgresArtifactRegistry(_config(self.dsn, tenant, **extra))


@pytest.fixture
def store() -> Iterator[_Store]:
    """A freshly provisioned ``ccs_reg_it`` schema, dropped afterwards."""
    dsn = os.environ.get("CCS_TEST_PG_DSN")
    if not dsn:
        pytest.skip("set CCS_TEST_PG_DSN (owner DSN) to run the Postgres registry tests")
    psycopg = pytest.importorskip("psycopg", reason="the live registry tests need the coherent-row extra")
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"DROP SCHEMA IF EXISTS {_SCHEMA} CASCADE")
    with psycopg.connect(dsn, autocommit=False) as conn:
        conn.execute(provisioning.render_provisioning_sql(_SCHEMA, provisioning._PROVISIONING_ROLE))
        conn.commit()
    try:
        yield _Store(dsn)
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f"DROP SCHEMA IF EXISTS {_SCHEMA} CASCADE")


def _seed(cur, artifact: UUID, *, tenant: str = _TENANT, version: int = 1, owner_generation: int = 0) -> None:
    """One artifact and its anchor row, keyed as the registry keys them."""
    cur.execute(
        f"INSERT INTO {_SCHEMA}.artifacts (tenant_id, artifact_id, name, version, owner_generation, content_hash) "
        "VALUES (%s, %s, %s, %s, %s, 'h0')",
        (tenant, artifact.hex, f"{artifact.hex}.md", version, owner_generation),
    )
    cur.execute(f"INSERT INTO {_SCHEMA}.anchor (tenant_id, artifact_id) VALUES (%s, %s)", (tenant, artifact.hex))


def _seed_state(cur, artifact: UUID, agent: UUID, columns: dict[str, object], tenant: str = _TENANT) -> None:
    names = ", ".join(columns)
    marks = ", ".join(["%s"] * len(columns))
    cur.execute(
        f"INSERT INTO {_SCHEMA}.agent_states (tenant_id, artifact_id, agent, {names}) VALUES (%s, %s, %s, {marks})",
        (tenant, artifact.hex, agent.hex, *columns.values()),
    )


def _backend_pid(reg: PostgresArtifactRegistry) -> int:
    return reg._conn.info.backend_pid  # noqa: SLF001 - the test terminates or watches exactly this backend


@pytest.mark.real_substrate
def test_bind_refuses_a_session_not_at_read_committed(store) -> None:
    from ccs.coordinator.postgres.registry import PostgresBindingError  # noqa: PLC0415

    sep = "&" if "?" in store.dsn else "?"
    repeatable = f"{store.dsn}{sep}options=-c%20default_transaction_isolation%3Drepeatable%5C%20read"
    with pytest.raises(PostgresBindingError, match="READ COMMITTED"):
        PostgresArtifactRegistry(_config(repeatable))


@pytest.mark.real_substrate
def test_bind_refuses_a_schema_of_another_version(store) -> None:
    from ccs.coordinator.postgres.registry import PostgresBindingError  # noqa: PLC0415

    with store.owner() as conn:
        conn.execute(f"CREATE OR REPLACE FUNCTION {_SCHEMA}.schema_version() RETURNS integer LANGUAGE sql AS 'SELECT 99'")
    with pytest.raises(PostgresBindingError, match="schema version"):
        store.registry()


def _recreate_at(store, version: int) -> str:
    """The store provisioned afresh by the script kept for ``version``; the id
    it was given."""
    with store.owner() as conn:
        conn.execute(f"DROP SCHEMA {_SCHEMA} CASCADE")
        conn.execute(_kept_script(version, _SCHEMA))
        return _stored_incarnation(conn)


def _stored_incarnation(conn) -> str:
    (token,) = conn.execute(
        f"SELECT commit_token FROM {_SCHEMA}.artifacts WHERE tenant_id = %s AND artifact_id = %s",
        (provisioning.SENTINEL_TENANT_ID, provisioning.STORE_INCARNATION_ARTIFACT_ID),
    ).fetchone()
    return UUID(token).hex


def _apply_upgrade(store) -> None:
    with store.owner() as conn:
        conn.execute(provisioning.render_upgrade_sql(_SCHEMA, provisioning._PROVISIONING_ROLE))


@pytest.mark.real_substrate
@_from_each_start
def test_bind_refuses_an_older_store_naming_the_upgrade_then_binds_after_it(store, start: int) -> None:
    """A store at an earlier version is refused at bind, and the refusal names
    the upgrade; once upgraded it binds and admits an effect record."""
    from ccs.coordinator.postgres.registry import PostgresBindingError  # noqa: PLC0415
    from ccs.core.types import EffectBeginAdmitted  # noqa: PLC0415

    _recreate_at(store, start)
    with pytest.raises(PostgresBindingError, match="render_upgrade_sql"):
        store.registry()

    _apply_upgrade(store)
    assert isinstance(_effect_begin(store.registry(), key="after-the-upgrade"), EffectBeginAdmitted)


@pytest.mark.real_substrate
@_from_each_start
def test_an_upgrade_keeps_the_stores_incarnation_id(store, start: int) -> None:
    """An upgraded store is the same store: the id it carried at the earlier
    version is the one the binding reports once it is upgraded, so a
    workspace pinned before the upgrade still starts on it."""
    incarnation = _recreate_at(store, start)
    _apply_upgrade(store)
    assert store.registry().store_incarnation == incarnation


@pytest.mark.real_substrate
def test_a_store_that_lost_a_function_binds_again_after_the_upgrade(store) -> None:
    """A store at the current version that lacks a function is refused at
    bind; the script the refusal names restores it and keeps the store's id."""
    with store.owner() as conn:
        incarnation = _stored_incarnation(conn)
        conn.execute(f"DROP FUNCTION {_signature_of(_SCHEMA, 'record_foreign_write')}")
    with pytest.raises(pg_registry.PostgresBindingError, match=_CATALOG_RULE):
        store.registry()

    _apply_upgrade(store)
    assert store.registry().store_incarnation == incarnation


@pytest.mark.real_substrate
def test_the_upgrade_lets_a_store_already_at_this_version_record_a_first_content(store) -> None:
    """A store a development build made at this version has no function that
    records a first content. It is refused at bind; the upgrade run again adds
    the function, and the next read records the content of a file the store
    held before."""
    before = store.registry()
    artifact, reader = _read_without_content(before)
    before.close()
    with store.owner() as conn:
        conn.execute(f"DROP FUNCTION {_signature_of(_SCHEMA, 'record_first_content')}")
    with pytest.raises(pg_registry.PostgresBindingError, match=_CATALOG_RULE):
        store.registry()

    _apply_upgrade(store)
    reg = store.registry()
    assert reg.record_first_content(artifact, reader=reader, content_hash="h-read") is True
    assert reg.get_artifact(artifact).content_hash == "h-read"


@pytest.mark.real_substrate
def test_reconnect_refuses_a_different_store_incarnation(store) -> None:
    from ccs.coordinator.postgres.registry import PostgresBindingError  # noqa: PLC0415

    reg = store.registry()
    first = reg.store_incarnation
    assert UUID(first).hex == first
    with store.owner() as conn:
        conn.execute("SELECT pg_terminate_backend(%s)", (_backend_pid(reg),))
        conn.execute(f"DROP SCHEMA {_SCHEMA} CASCADE")
        conn.execute(provisioning.render_provisioning_sql(_SCHEMA, provisioning._PROVISIONING_ROLE))
    with pytest.raises(CasRetryable):
        reg.get_state_map(uuid4())
    with pytest.raises(PostgresBindingError, match="incarnation"):
        reg.get_state_map(uuid4())
    assert reg.store_incarnation == first


def _signature_of(schema: str, function: str) -> str:
    """The signature the provisioning script gives ``function``."""
    (signature,) = [sig for sig in provisioning._signatures(schema) if f".{function}(" in sig]
    return signature


@pytest.mark.real_substrate
def test_bind_refuses_a_store_missing_a_function_it_calls(store) -> None:
    """A store provisioned and then stripped of one function by its owner is
    refused at construction, at whatever schema version it reports."""
    with store.owner() as conn:
        conn.execute(f"DROP FUNCTION {_signature_of(_SCHEMA, 'record_foreign_write')}")
    with pytest.raises(pg_registry.PostgresBindingError, match=_CATALOG_RULE):
        store.registry()


@pytest.mark.real_substrate
def test_the_owner_binds_unless_the_coordinator_role_is_required(store) -> None:
    """The tests on ``store`` bind as the owner DSN's superuser, which owns
    the schema: that still binds by default, and is refused once the
    registry requires the coordinator's own role."""
    store.registry().close()
    with pytest.raises(pg_registry.PostgresBindingError, match=_PRIVILEGE_RULE):
        store.registry(require_app_role=True)


@pytest.fixture
def app_store() -> Iterator[AppRoleStore]:
    """A schema provisioned by an owner that cannot log in, granting to a
    fresh login role; the schema and every role are dropped afterwards."""
    with app_role_store(owner_dsn()) as made:
        yield made


def _as_login(store: AppRoleStore, user: str | None = None, **keys: str) -> PostgresArtifactRegistry:
    """A registry requiring the coordinator role, bound as ``user`` (the
    role the script granted to, by default) with any other URL ``keys``."""
    config = PostgresRegistryConfig(dsn=store.url(user, **keys), schema=store.schema, tenant=_TENANT, require_app_role=True)
    return PostgresArtifactRegistry(config)


# A login's setup: it changes the store as the owner DSN, then names the
# login to bind as and any other keys its URL carries.
_LoginSetup = Callable[[AppRoleStore], tuple[str, dict[str, str]]]


def _granted(statement: str) -> _LoginSetup:
    """The provisioned role, after ``statement`` grants it one more privilege."""

    def setup(store: AppRoleStore) -> tuple[str, dict[str, str]]:
        store.run(statement.format(sch=store.schema, app=store.app_role))
        return store.app_role, {}

    return setup


def _schema_owner(store: AppRoleStore) -> tuple[str, dict[str, str]]:
    store.run(f"ALTER ROLE {store.owner_role} LOGIN")
    return store.owner_role, {}


def _owner_member_without_inherit(store: AppRoleStore) -> tuple[str, dict[str, str]]:
    """A login that may switch to the owner role without inheriting it. It
    holds the provisioned role too, which gives it the schema at all, so its
    bind reaches the privilege check instead of failing on the schema."""
    login = store.add_login()
    store.run(f"GRANT {store.app_role} TO {login}", f"GRANT {store.owner_role} TO {login} WITH INHERIT FALSE")
    return login, {}


def _superuser_with_role_option(store: AppRoleStore) -> tuple[str, dict[str, str]]:
    return store.superuser, {"options": f"-c role={store.app_role}"}


def _superuser_with_role_default(store: AppRoleStore) -> tuple[str, dict[str, str]]:
    login = store.add_login("SUPERUSER")
    store.run(f"ALTER ROLE {login} SET role = {store.app_role}")
    return login, {}


_BEYOND_THE_SCRIPTS_GRANTS: dict[str, _LoginSetup] = {
    "schema_owner": _schema_owner,
    "select_on_session_meta": _granted("GRANT SELECT ON {sch}.session_meta TO {app}"),
    "insert_on_artifacts": _granted("GRANT INSERT ON {sch}.artifacts TO {app}"),
    "column_update_on_artifacts": _granted("GRANT UPDATE (content_hash) ON {sch}.artifacts TO {app}"),
    "delete_on_artifacts": _granted("GRANT DELETE ON {sch}.artifacts TO {app}"),
    "create_on_schema": _granted("GRANT CREATE ON SCHEMA {sch} TO {app}"),
}

_MORE_PRIVILEGED_LOGINS: dict[str, _LoginSetup] = {
    "owner_member_without_inherit": _owner_member_without_inherit,
    "superuser_with_role_option": _superuser_with_role_option,
    "superuser_with_role_default": _superuser_with_role_default,
    "truncate_on_artifacts": _granted("GRANT TRUNCATE ON {sch}.artifacts TO {app}"),
    "trigger_on_artifacts": _granted("GRANT TRIGGER ON {sch}.artifacts TO {app}"),
    "column_select_on_session_meta": _granted("GRANT SELECT (tenant_id) ON {sch}.session_meta TO {app}"),
}


@pytest.mark.real_substrate
def test_the_provisioned_role_binds_and_works_when_the_coordinator_role_is_required(app_store) -> None:
    """The role the script grants to binds, and registers, commits and reads
    through what the script grants it and nothing more."""
    reg, artifact, agent = _as_login(app_store), uuid4(), uuid4()
    try:
        reg.register_artifact(_named(artifact, "granted.md"), "")
        won, _ = _commit(reg, artifact, agent, 1)
        assert won.version == 2
        assert reg.get_artifact(artifact).version == 2
    finally:
        reg.close()


@pytest.mark.real_substrate
@pytest.mark.parametrize("login", sorted(_BEYOND_THE_SCRIPTS_GRANTS))
def test_the_schema_owner_and_each_grant_beyond_the_scripts_are_refused(app_store, login: str) -> None:
    user, keys = _BEYOND_THE_SCRIPTS_GRANTS[login](app_store)
    with pytest.raises(pg_registry.PostgresBindingError, match=_PRIVILEGE_RULE) as raised:
        _as_login(app_store, user, **keys)
    assert user not in str(raised.value)


@pytest.mark.real_substrate
@pytest.mark.parametrize("login", sorted(_MORE_PRIVILEGED_LOGINS))
def test_a_login_with_more_privilege_than_the_app_role_is_refused(app_store, login: str) -> None:
    user, keys = _MORE_PRIVILEGED_LOGINS[login](app_store)
    with pytest.raises(pg_registry.PostgresBindingError, match=_PRIVILEGE_RULE) as raised:
        _as_login(app_store, user, **keys)
    assert user not in str(raised.value)


@pytest.mark.real_substrate
def test_a_login_whose_session_runs_as_another_role_is_refused(app_store) -> None:
    """A login holding only the provisioned role, whose URL switches its
    session to that role, has no privilege of its own beyond it: it is
    refused because the session's role is not the login."""
    login = app_store.add_login()
    app_store.run(f"GRANT {app_store.app_role} TO {login}")
    _as_login(app_store, login).close()
    with pytest.raises(pg_registry.PostgresBindingError, match=_PRIVILEGE_RULE):
        _as_login(app_store, login, options=f"-c role={app_store.app_role}")


@pytest.mark.real_substrate
def test_the_privilege_check_finds_a_table_added_after_provisioning(app_store) -> None:
    """A table the owner adds to the schema later and lets the role read
    refuses that role, which only a check that lists the schema's tables
    from the catalog, not from a list of its own, can see."""
    _as_login(app_store).close()
    app_store.run(
        f"SET ROLE {app_store.owner_role}",
        f"CREATE TABLE {app_store.schema}.added_later (note text)",
        f"GRANT SELECT ON {app_store.schema}.added_later TO {app_store.app_role}",
    )
    with pytest.raises(pg_registry.PostgresBindingError, match=_PRIVILEGE_RULE):
        _as_login(app_store)


_RECONNECT_FAULTS: dict[str, tuple[Callable[[AppRoleStore], str], str]] = {
    "function_dropped": (lambda s: f"DROP FUNCTION {_signature_of(s.schema, 'record_foreign_write')}", _CATALOG_RULE),
    "insert_granted": (lambda s: f"GRANT INSERT ON {s.schema}.artifacts TO {s.app_role}", _PRIVILEGE_RULE),
}


@pytest.mark.real_substrate
@pytest.mark.parametrize("fault", sorted(_RECONNECT_FAULTS))
def test_a_reconnect_runs_both_bind_checks_again(app_store, fault: str) -> None:
    """The store changes while the registry's connection is lost between
    two calls: the reconnect refuses it."""
    change, rule = _RECONNECT_FAULTS[fault]
    reg, artifact = _as_login(app_store), uuid4()
    assert reg.get_state_map(artifact) == {}
    app_store.run(f"SELECT pg_terminate_backend({_backend_pid(reg)})", change(app_store))
    with pytest.raises(CasRetryable):
        reg.get_state_map(artifact)
    with pytest.raises(pg_registry.PostgresBindingError, match=rule):
        reg.get_state_map(artifact)


@pytest.mark.real_substrate
def test_reads_return_the_rows_keyed_by_uuid(store) -> None:
    artifact, holder, reader = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact, version=3, owner_generation=2)
        _seed_state(cur, artifact, holder, {
            "state": "EXCLUSIVE", "read_generation": 2, "granted_at_tick": 7, "last_observed_version": 3,
        })
        _seed_state(cur, artifact, reader, {
            "state": "INVALID", "transient_state": "ISG", "transient_tick": 9,
            "last_reclaim_trigger": "reclaim_heartbeat", "last_reclaim_tick": 5,
        })
    reg = store.registry()

    assert reg.get_state_map(artifact) == {holder: MESIState.EXCLUSIVE, reader: MESIState.INVALID}
    assert reg.get_state_map(str(artifact)) == reg.get_state_map(artifact)
    assert reg.get_agent_state(artifact, holder) is MESIState.EXCLUSIVE
    assert reg.get_agent_state(artifact, uuid4()) is None
    assert reg.get_agent_transient(artifact, reader) is TransientState.ISG
    assert reg.get_agent_transient(artifact, holder) is None
    assert reg.get_transient_map(artifact) == {reader: TransientState.ISG}
    assert reg.get_transient_tick(artifact, reader) == 9
    assert reg.get_read_generation(artifact, holder) == 2
    assert reg.get_read_generation(artifact, reader) is None
    assert reg.get_owner_generation(artifact) == 2
    assert reg.granted_at_tick(holder, artifact) == 7
    assert reg.last_observed_version_for(artifact, holder) == 3
    assert reg.get_last_reclamation(reader, artifact) == ("reclaim_heartbeat", 5)
    assert reg.get_last_reclamation(holder, artifact) is None

    got = reg.get_artifact(artifact)
    assert (got.id, got.name, got.version, got.content_hash, got.size_tokens) == (
        artifact, f"{artifact.hex}.md", 3, "h0", None,
    )
    assert reg.get_artifact_and_generation(artifact) == (got, 2)
    assert reg.get_artifact(uuid4()) is None
    assert reg.get_artifact_and_generation(uuid4()) is None
    with pytest.raises(KeyError):
        reg.get_owner_generation(uuid4())
    assert reg.retention_meta() == (False, None)


@pytest.mark.real_substrate
def test_reads_stay_inside_the_tenant(store) -> None:
    artifact, agent = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact, tenant=_OTHER_TENANT)
        _seed_state(cur, artifact, agent, {"state": "MODIFIED", "read_generation": 0}, tenant=_OTHER_TENANT)
        cur.execute(f"INSERT INTO {_SCHEMA}.heartbeats VALUES (%s, %s, 7)", (_OTHER_TENANT, agent.hex))
    reg = store.registry()
    assert reg.get_artifact(artifact) is None
    assert reg.get_state_map(artifact) == {}
    assert reg.get_agent_state(artifact, agent) is None
    assert reg.valid_holders(artifact) == []
    assert reg.last_heartbeat_tick(agent) is None
    with pytest.raises(KeyError):
        reg.get_owner_generation(artifact)


@pytest.mark.real_substrate
def test_get_content_is_empty_for_a_registered_artifact_and_none_for_an_unknown_one(store) -> None:
    """The store keeps content hashes, not bodies: a registered artifact's
    body reads as empty bytes, as on SQLite, and an unknown id as None."""
    artifact = uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
    reg = store.registry()
    assert reg.get_content(artifact) == b""
    assert reg.get_content(uuid4()) is None


@pytest.mark.real_substrate
def test_abort_guard_bounds_its_wait_and_honours_the_abort(store) -> None:
    reg = store.registry()
    held, release = threading.Event(), threading.Event()

    def _hold() -> None:
        with reg.abort_guard():
            held.set()
            release.wait(5)

    holder = threading.Thread(target=_hold)
    holder.start()
    assert held.wait(5)
    try:
        with pytest.raises(RegistryLockTimeout):
            with reg.abort_guard(deadline=time.monotonic() + 0.05):
                pytest.fail("the guard ran its body without the lock")
    finally:
        release.set()
        holder.join(5)
    aborted = threading.Event()
    aborted.set()
    with pytest.raises(WatchdogAbandoned):
        with reg.abort_guard(aborted):
            pytest.fail("the guard ran its body after the abort was set")
    with reg.abort_guard():
        assert reg.get_state_map(uuid4()) == {}


@pytest.mark.real_substrate
def test_a_connect_failure_is_retryable(store) -> None:
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(store.dsn) as conn:
        host, port = conn.info.host, conn.info.port
    with pytest.raises(CasRetryable) as raised:
        PostgresArtifactRegistry(_config(f"postgresql://postgres@{host}:1/postgres", connect_timeout_s=2))
    assert raised.value.cause == "connect"
    assert str(port) not in str(raised.value)


@pytest.mark.real_substrate
def test_a_lost_connection_during_a_read_is_retryable_then_reconnects(store) -> None:
    artifact = uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
    reg = store.registry()
    pid = _backend_pid(reg)
    with store.owner() as conn:
        conn.execute("SELECT pg_terminate_backend(%s)", (pid,))
    with pytest.raises(CasRetryable):
        reg.get_artifact(artifact)
    assert reg.get_artifact(artifact).version == 1
    assert _backend_pid(reg) != pid


@pytest.mark.real_substrate
def test_classifier_maps_real_driver_errors(store) -> None:
    """Errors raised by a real server reach their typed outcome, and none
    carries the driver's message, the DSN, or a chained driver error."""
    import traceback  # noqa: PLC0415

    import psycopg  # noqa: PLC0415 - the live half needs the extra

    cases = {
        "40001": CasRetryable, "40P01": CasRetryable, "57014": CasRetryable, "55P03": CasRetryable,
        provisioning.MISSING_ARTIFACT_SQLSTATE: KeyError, "P0002": KeyError,
        provisioning.NULL_COMPARAND_SQLSTATE: ValueError,
        provisioning.REGISTRATION_REFUSED_SQLSTATE: ValueError,
        "22012": pg_registry.PostgresBindingError, "42883": pg_registry.PostgresBindingError,
        # A server-side failure on a live connection: answered, so known.
        "53100": pg_registry.PostgresBindingError,
    }
    marker = "driver-text-must-not-leak"
    with store.owner() as conn:
        for code, expected in cases.items():
            for kind in (pg_registry._Kind.READ, pg_registry._Kind.MUTATE):
                with pytest.raises(psycopg.Error) as raised:
                    conn.execute(f"DO $$BEGIN RAISE EXCEPTION '{marker}' USING ERRCODE = '{code}'; END$$")
                call = pg_registry._Call(kind, "artifact-x", "SELECT 1", ())
                typed = pg_registry._classify(raised.value, call, False)
                assert isinstance(typed, expected), (code, kind, typed)
                assert marker not in str(typed)
    lost = psycopg.OperationalError("server closed the connection unexpectedly")
    shutdown = psycopg.errors.AdminShutdown("terminating connection due to administrator command")
    for exc in (lost, shutdown):
        for kind, expected in ((pg_registry._Kind.READ, CasRetryable), (pg_registry._Kind.MUTATE, CasIndeterminate)):
            typed = pg_registry._classify(exc, pg_registry._Call(kind, "artifact-x", "SELECT 1", ()), True)
            assert isinstance(typed, expected), (exc, kind)
            assert "closed" not in str(typed) and "administrator" not in str(typed)

    reg = store.registry()
    reg._conn.close()  # noqa: SLF001 - a closed handle reconnects before it sends
    try:
        reg._run(pg_registry._Call(pg_registry._Kind.READ, "x", "SELECT 1/0", ()))  # noqa: SLF001
    except pg_registry.PostgresBindingError as exc:
        formatted = "".join(traceback.format_exception(exc))
        assert "division by zero" not in formatted
        assert "s3cret" not in formatted and store.dsn not in formatted
        assert exc.__cause__ is None and exc.__suppress_context__
    else:
        pytest.fail("a server error was not raised")


# --- commit_cas ----------------------------------------------------------------


def _rows(cur, artifact: UUID, tenant: str = _TENANT) -> tuple:
    """What a refused commit must not move: the artifact row and its agent rows."""
    cur.execute(
        f"SELECT version, owner_generation, content_hash, commit_token, size_tokens, last_writer_id "
        f"FROM {_SCHEMA}.artifacts WHERE tenant_id = %s AND artifact_id = %s",
        (tenant, artifact.hex),
    )
    artifact_row = cur.fetchone()
    cur.execute(
        f"SELECT agent, state, read_generation, granted_at_tick, last_observed_version "
        f"FROM {_SCHEMA}.agent_states WHERE tenant_id = %s AND artifact_id = %s ORDER BY agent",
        (tenant, artifact.hex),
    )
    return artifact_row, tuple(cur.fetchall())


def _commit(reg: PostgresArtifactRegistry, artifact: UUID, agent: UUID, expected: int, **extra: object):
    return reg.commit_cas(artifact, agent, expected_version=expected, content_hash=extra.pop("content_hash", "c1"), **extra)


@pytest.mark.real_substrate
def test_commit_cas_win_bumps_version_and_ends_the_committer_shared(store) -> None:
    artifact, committer, reader, gone = uuid4(), uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
        _seed_state(cur, artifact, reader, {"state": "SHARED", "read_generation": 0})
        _seed_state(cur, artifact, gone, {"state": "INVALID"})
    reg = store.registry()

    won, invalidated = _commit(reg, artifact, committer, 1, size_tokens=42)
    assert (won.id, won.version, won.content_hash, won.size_tokens, won.name) == (
        artifact, 2, "c1", 42, f"{artifact.hex}.md",
    )
    assert invalidated == [reader]
    with store.owner() as conn, conn.cursor() as cur:
        (version, generation, content_hash, token, size, writer), states = _rows(cur, artifact)
    assert (version, generation, content_hash, size, writer) == (2, 0, "c1", 42, committer.hex)
    assert re.fullmatch(r"[0-9a-f]{32}", token)
    assert states == tuple(sorted([
        (committer.hex, "SHARED", None, None, 2),
        (reader.hex, "INVALID", 0, None, None),
        (gone.hex, "INVALID", None, None, None),
    ]))


@pytest.mark.real_substrate
def test_commit_cas_behind_is_a_version_mismatch_that_moves_nothing(store) -> None:
    artifact, a, b = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
    reg = store.registry()
    _commit(reg, artifact, a, 1)
    with store.owner() as conn, conn.cursor() as cur:
        before = _rows(cur, artifact)
    refused = _commit(reg, artifact, b, 1, content_hash="loser")
    assert (refused.reason, refused.current_version) == ("version_mismatch", 2)
    assert (refused.captured_generation, refused.owner_generation) == (None, None)
    with store.owner() as conn, conn.cursor() as cur:
        assert _rows(cur, artifact) == before


@pytest.mark.real_substrate
@pytest.mark.parametrize("holder_state", ["EXCLUSIVE", "MODIFIED"])
def test_commit_cas_across_a_holder_is_other_holder_that_moves_nothing(store, holder_state: str) -> None:
    artifact, holder, committer = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
        _seed_state(cur, artifact, holder, {"state": holder_state, "read_generation": 0})
        _seed_state(cur, artifact, committer, {"state": "SHARED", "read_generation": 0})
        before = _rows(cur, artifact)
    refused = _commit(store.registry(), artifact, committer, 1)
    assert (refused.reason, refused.current_version) == ("other_holder", 1)
    assert (refused.captured_generation, refused.owner_generation) == (0, 0)
    with store.owner() as conn, conn.cursor() as cur:
        assert _rows(cur, artifact) == before


@pytest.mark.real_substrate
def test_commit_cas_with_a_superseded_claim_is_stale_then_behind(store) -> None:
    artifact, zombie, peer = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact, owner_generation=1)
        _seed_state(cur, artifact, zombie, {"state": "INVALID", "read_generation": 0})
        before = _rows(cur, artifact)
    reg = store.registry()
    refused = _commit(reg, artifact, zombie, 1)
    assert (refused.reason, refused.current_version) == ("stale_read_generation", 1)
    assert (refused.captured_generation, refused.owner_generation) == (0, 1)
    with store.owner() as conn, conn.cursor() as cur:
        assert _rows(cur, artifact) == before
    # Once a peer's commit moves the version, the version leg decides first.
    _commit(reg, artifact, peer, 1)
    refused = _commit(reg, artifact, zombie, 1)
    assert (refused.reason, refused.current_version) == ("version_mismatch", 2)
    assert (refused.captured_generation, refused.owner_generation) == (0, 1)


@pytest.mark.real_substrate
def test_commit_cas_grant_leg_outranks_the_fence(store) -> None:
    """A committer whose claim is superseded meets a holder: the grant leg
    decides first, and the refusal still carries the committer's pair."""
    artifact, holder, zombie = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact, owner_generation=1)
        _seed_state(cur, artifact, holder, {"state": "EXCLUSIVE", "read_generation": 1})
        _seed_state(cur, artifact, zombie, {"state": "INVALID", "read_generation": 0})
    refused = _commit(store.registry(), artifact, zombie, 1)
    assert (refused.reason, refused.current_version) == ("other_holder", 1)
    assert (refused.captured_generation, refused.owner_generation) == (0, 1)


@pytest.mark.real_substrate
def test_commit_cas_admits_an_absent_claim(store) -> None:
    artifact, fresh, nulled = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact, owner_generation=3)
        _seed_state(cur, artifact, nulled, {"state": "SHARED", "read_generation": None})
    reg = store.registry()
    won, _ = _commit(reg, artifact, fresh, 1)
    assert won.version == 2
    won, _ = _commit(reg, artifact, nulled, 2)
    assert won.version == 3


@pytest.mark.real_substrate
def test_an_absent_claim_still_loses_to_a_peers_commit(store) -> None:
    """Admitted past the fence, an agent with no claim is refused by the
    version leg once a peer's commit moved the version, never by the fence."""
    artifact, absent, peer = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact, owner_generation=3)
    reg = store.registry()
    _commit(reg, artifact, peer, 1)
    refused = _commit(reg, artifact, absent, 1)
    assert (refused.reason, refused.current_version) == ("version_mismatch", 2)
    assert (refused.captured_generation, refused.owner_generation) == (None, None)


@pytest.mark.real_substrate
def test_commit_cas_corruption_outranks_a_holder(store) -> None:
    artifact, holder, committer = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
        _seed_state(cur, artifact, holder, {"state": "MODIFIED", "read_generation": 0})
        before = _rows(cur, artifact)
    reg = store.registry()
    from ccs.core.types import CasCorruption  # noqa: PLC0415

    assert _commit(reg, artifact, committer, 5) == CasCorruption(1)
    with store.owner() as conn, conn.cursor() as cur:
        assert _rows(cur, artifact) == before


@pytest.mark.real_substrate
def test_the_pair_read_returns_both_halves_from_one_row(store) -> None:
    artifact = uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact, version=4, owner_generation=2)
    got, generation = store.registry().get_artifact_and_generation(artifact)
    assert (got.version, generation) == (4, 2)


@pytest.mark.real_substrate
def test_commit_cas_on_a_missing_artifact_raises_key_error(store) -> None:
    artifact = uuid4()
    reg = store.registry()
    with pytest.raises(KeyError):
        _commit(reg, artifact, uuid4(), 1)
    with store.owner() as conn, conn.cursor() as cur:
        # An anchor with no artifact row: the deciding read finds nothing.
        cur.execute(f"INSERT INTO {_SCHEMA}.anchor (tenant_id, artifact_id) VALUES (%s, %s)", (_TENANT, artifact.hex))
    with pytest.raises(KeyError):
        _commit(reg, artifact, uuid4(), 1)


@pytest.mark.real_substrate
def test_commit_cas_refuses_a_missing_expected_version_before_sending(store) -> None:
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    artifact = uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
        before = _rows(cur, artifact)
    reg = store.registry()
    for bad in (None, True, "1"):
        with pytest.raises(ValueError):
            _commit(reg, artifact, uuid4(), bad)
    with pytest.raises(ValueError):
        _commit(reg, artifact, uuid4(), 1, size_tokens=True)
    with store.owner() as conn, conn.cursor() as cur:
        assert _rows(cur, artifact) == before
        with pytest.raises(psycopg.DatabaseError) as raised:
            cur.execute(
                f"SELECT * FROM {_SCHEMA}.commit_cas(%s, %s, 'w', NULL, 'h', 'k', NULL, NULL, false)", (_TENANT, artifact.hex)
            )
        assert raised.value.sqlstate == provisioning.NULL_COMPARAND_SQLSTATE
        assert _rows(cur, artifact) == before


@pytest.mark.real_substrate
def test_commit_cas_keeps_the_size_unless_given_and_the_winner_commits_again(store) -> None:
    artifact, agent = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
        cur.execute(f"UPDATE {_SCHEMA}.artifacts SET size_tokens = 9 WHERE artifact_id = %s", (artifact.hex,))
        _seed_state(cur, artifact, agent, {"state": "EXCLUSIVE", "read_generation": 0, "granted_at_tick": 4})
    reg = store.registry()
    won, _ = _commit(reg, artifact, agent, 1)
    assert won.size_tokens == 9
    with store.owner() as conn, conn.cursor() as cur:
        _, states = _rows(cur, artifact)
        cur.execute(f"SELECT commit_token FROM {_SCHEMA}.artifacts WHERE artifact_id = %s", (artifact.hex,))
        (first_token,) = cur.fetchone()
    # The committer held EXCLUSIVE: it ends SHARED, its grant tick kept and no epoch move.
    assert states == ((agent.hex, "SHARED", 0, 4, 2),)
    won, _ = _commit(reg, artifact, agent, 2, size_tokens=11)
    assert (won.version, won.size_tokens) == (3, 11)
    with store.owner() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT commit_token, owner_generation FROM {_SCHEMA}.artifacts WHERE artifact_id = %s", (artifact.hex,))
        token, generation = cur.fetchone()
    assert token != first_token and generation == 0


def _waiting_backend(dsn: str, pid: int, deadline: float) -> None:
    """Block until backend ``pid`` waits on a lock, or fail at ``deadline``."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(dsn, autocommit=True) as conn:
        while time.monotonic() < deadline:
            row = conn.execute("SELECT wait_event_type FROM pg_stat_activity WHERE pid = %s", (pid,)).fetchone()
            if row and row[0] == "Lock":
                return
            time.sleep(0.01)
    pytest.fail(f"backend {pid} never waited on a lock")


@pytest.mark.real_substrate
def test_indeterminate_raises_typed_never_returns(store) -> None:
    """A commit that lost its connection while waiting on the store, and could
    not ask in time what became of it, raises CasIndeterminate, returns nothing,
    and the next call reconnects."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    artifact = uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
    reg = store.registry(lock_timeout_ms=30000, lost_commit_timeout_ms=1)
    pid = _backend_pid(reg)
    outcome: list[object] = []

    def _blocked_commit() -> None:
        try:
            outcome.append(_commit(reg, artifact, uuid4(), 1))
        except Exception as exc:  # noqa: BLE001 - the test inspects what was raised
            outcome.append(exc)

    blocker = psycopg.connect(store.dsn, autocommit=False)
    try:
        blocker.execute(f"UPDATE {_SCHEMA}.anchor SET forced_writes = forced_writes WHERE artifact_id = %s", (artifact.hex,))
        worker = threading.Thread(target=_blocked_commit)
        worker.start()
        _waiting_backend(store.dsn, pid, time.monotonic() + 10)
        with store.owner() as conn:
            conn.execute("SELECT pg_terminate_backend(%s)", (pid,))
        worker.join(10)
    finally:
        blocker.rollback()
        blocker.close()
    assert len(outcome) == 1 and isinstance(outcome[0], CasIndeterminate), outcome
    won, _ = _commit(reg, artifact, uuid4(), 1)
    assert won.version == 2


@pytest.mark.real_substrate
def test_a_commit_past_the_lock_timeout_is_retryable_and_lands_nothing(store) -> None:
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    artifact = uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
        before = _rows(cur, artifact)
    reg = store.registry(lock_timeout_ms=200)
    blocker = psycopg.connect(store.dsn, autocommit=False)
    try:
        blocker.execute(f"UPDATE {_SCHEMA}.anchor SET forced_writes = forced_writes WHERE artifact_id = %s", (artifact.hex,))
        with pytest.raises(CasRetryable) as raised:
            _commit(reg, artifact, uuid4(), 1)
    finally:
        blocker.rollback()
        blocker.close()
    assert raised.value.cause == "55P03"
    with store.owner() as conn, conn.cursor() as cur:
        assert _rows(cur, artifact) == before


# --- grant transitions and transients -------------------------------------------


def _agent(cur, artifact: UUID, agent: UUID) -> tuple | None:
    cur.execute(
        f"SELECT state, read_generation, granted_at_tick, last_reclaim_trigger, last_reclaim_tick, "
        f"last_observed_version, transient_state, transient_tick FROM {_SCHEMA}.agent_states "
        "WHERE tenant_id = %s AND artifact_id = %s AND agent = %s",
        (_TENANT, artifact.hex, agent.hex),
    )
    return cur.fetchone()


def _owner_generation(cur, artifact: UUID) -> int:
    cur.execute(
        f"SELECT owner_generation FROM {_SCHEMA}.artifacts WHERE tenant_id = %s AND artifact_id = %s",
        (_TENANT, artifact.hex),
    )
    return cur.fetchone()[0]


@pytest.mark.real_substrate
def test_an_acquire_captures_the_owner_generation_and_stamps_the_grant(store) -> None:
    artifact, agent = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact, version=3, owner_generation=2)
    reg = store.registry()
    reg.set_agent_state(artifact, agent, MESIState.EXCLUSIVE, trigger="write", tick=11)
    with store.owner() as conn, conn.cursor() as cur:
        assert _agent(cur, artifact, agent) == ("EXCLUSIVE", 2, stamped(reg, 11), None, None, 3, None, None)
        assert _owner_generation(cur, artifact) == 2


@pytest.mark.real_substrate
@pytest.mark.parametrize(("trigger", "bumps"), [
    ("invalidate", True), ("handoff", True), ("reclaim_heartbeat", True), ("write", False), ("commit", False),
])
def test_leaving_a_write_grant_moves_the_owner_generation_only_when_the_trigger_says(
    store, trigger: str, bumps: bool
) -> None:
    artifact, agent = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact, owner_generation=4)
    reg = store.registry()
    reg.set_agent_state(artifact, agent, MESIState.EXCLUSIVE, trigger="write", tick=1)
    reg.set_agent_state(artifact, agent, MESIState.INVALID, trigger=trigger, tick=2)
    with store.owner() as conn, conn.cursor() as cur:
        assert _owner_generation(cur, artifact) == (5 if bumps else 4)
        state, claim, granted, *_ = _agent(cur, artifact, agent)
    assert (state, claim, granted) == ("INVALID", 4, None)


@pytest.mark.real_substrate
def test_a_sweep_reclaim_records_its_cause_and_the_next_acquire_clears_it(store) -> None:
    artifact, agent = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
    reg = store.registry()
    reg.set_agent_state(artifact, agent, MESIState.MODIFIED, trigger="write", tick=1)
    reg.set_agent_state(artifact, agent, MESIState.INVALID, trigger="reclaim_max_hold", tick=7)
    assert reg.get_last_reclamation(agent, artifact) == ("reclaim_max_hold", stamped(reg, 7))
    reg.set_agent_state(artifact, agent, MESIState.EXCLUSIVE, trigger="write", tick=9)
    assert reg.get_last_reclamation(agent, artifact) is None
    assert reg.granted_at_tick(agent, artifact) == stamped(reg, 9)


@pytest.mark.real_substrate
def test_a_fetch_captures_a_claim_but_a_peer_fetch_never_refreshes_a_holder(store) -> None:
    artifact, reader, holder = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact, owner_generation=3)
    reg = store.registry()
    reg.set_agent_state(artifact, reader, MESIState.SHARED, trigger="fetch", tick=1)
    assert reg.get_read_generation(artifact, reader) == 3
    reg.set_agent_state(artifact, holder, MESIState.EXCLUSIVE, trigger="write", tick=2)
    with store.owner() as conn, conn.cursor() as cur:
        cur.execute(f"UPDATE {_SCHEMA}.artifacts SET owner_generation = 6 WHERE artifact_id = %s", (artifact.hex,))
    # A peer's fetch downgrades the holder to SHARED: the holder's claim stays.
    reg.set_agent_state(artifact, holder, MESIState.SHARED, trigger="fetch", tick=3)
    assert reg.get_read_generation(artifact, holder) == 3
    # A plain SHARED transition that is not a fetch captures nothing.
    other = uuid4()
    reg.set_agent_state(artifact, other, MESIState.SHARED, trigger="unknown", tick=4)
    assert reg.get_read_generation(artifact, other) is None


@pytest.mark.real_substrate
def test_an_unobserved_transition_keeps_the_observed_version(store) -> None:
    artifact, agent = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact, version=5)
    reg = store.registry()
    reg.set_agent_state(artifact, agent, MESIState.SHARED, trigger="fetch", tick=1, observed=False)
    assert reg.last_observed_version_for(artifact, agent) is None
    reg.set_agent_state(artifact, agent, MESIState.SHARED, trigger="fetch", tick=2)
    assert reg.last_observed_version_for(artifact, agent) == 5
    reg.set_agent_state(artifact, agent, MESIState.INVALID, trigger="write", tick=3)
    assert reg.last_observed_version_for(artifact, agent) == 5


@pytest.mark.real_substrate
def test_a_second_writer_is_refused_naming_the_holder(store) -> None:
    from ccs.core.exceptions import OtherHolder  # noqa: PLC0415

    artifact, holder, intruder = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
    reg = store.registry()
    reg.set_agent_state(artifact, holder, MESIState.MODIFIED, trigger="write", tick=1)
    with store.owner() as conn, conn.cursor() as cur:
        before = _rows(cur, artifact)
    for state in (MESIState.EXCLUSIVE, MESIState.MODIFIED):
        with pytest.raises(OtherHolder) as raised:
            reg.set_agent_state(artifact, intruder, state, trigger="write", tick=2)
        assert raised.value.holder_agent_id == holder
    with store.owner() as conn, conn.cursor() as cur:
        assert _rows(cur, artifact) == before
    # The holder's own moves between MODIFIED and EXCLUSIVE are not refused,
    # and they leave the time it was granted, here moved back to tell them apart.
    with store.owner() as conn, conn.cursor() as cur:
        cur.execute(f"UPDATE {_SCHEMA}.agent_states SET granted_at_tick = 1 WHERE artifact_id = %s", (artifact.hex,))
    reg.set_agent_state(artifact, holder, MESIState.EXCLUSIVE, trigger="write", tick=3)
    reg.set_agent_state(artifact, holder, MESIState.MODIFIED, trigger="write", tick=4)
    assert reg.granted_at_tick(holder, artifact) == 1


@pytest.mark.real_substrate
def test_a_commit_cannot_promote_an_agent_that_no_longer_holds_the_artifact(store) -> None:
    """Revoked (INVALID), downgraded (SHARED) or never granted: a commit's
    promotion is refused as an unconfirmed commit, since the coordinator's
    persist ran first, and nothing moves."""
    from ccs.core.exceptions import CommitNotAllowed, CommitUnconfirmed  # noqa: PLC0415

    artifact, revoked, downgraded, stranger, peer = uuid4(), uuid4(), uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact, owner_generation=2)
    reg = store.registry()
    reg.set_agent_state(artifact, revoked, MESIState.EXCLUSIVE, trigger="write", tick=1)
    reg.set_agent_state(artifact, revoked, MESIState.INVALID, trigger="write", tick=2)
    reg.set_agent_state(artifact, downgraded, MESIState.EXCLUSIVE, trigger="write", tick=1)
    reg.set_agent_state(artifact, downgraded, MESIState.SHARED, trigger="fetch", tick=2)
    with store.owner() as conn, conn.cursor() as cur:
        before = _rows(cur, artifact)
    for agent in (revoked, downgraded, stranger):
        with pytest.raises(CommitUnconfirmed) as raised:
            reg.set_agent_state(artifact, agent, MESIState.MODIFIED, trigger="commit", tick=3)
        assert not isinstance(raised.value, CommitNotAllowed), agent
        assert str(raised.value).startswith("commit_unconfirmed "), agent
    with store.owner() as conn, conn.cursor() as cur:
        assert _rows(cur, artifact) == before
    # From EXCLUSIVE the promotion lands, and a commit may demote a peer.
    reg.set_agent_state(artifact, peer, MESIState.EXCLUSIVE, trigger="write", tick=4)
    reg.set_agent_state(artifact, peer, MESIState.MODIFIED, trigger="commit", tick=5)
    reg.set_agent_state(artifact, peer, MESIState.INVALID, trigger="commit", tick=6)
    with store.owner() as conn, conn.cursor() as cur:
        assert _owner_generation(cur, artifact) == 2


@pytest.mark.real_substrate
def test_transients_mark_create_and_clear(store) -> None:
    artifact, agent, missing = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
    reg = store.registry()
    reg.set_agent_transient(artifact, agent, TransientState.IED, entered_tick=4)
    assert reg.get_agent_state(artifact, agent) is MESIState.INVALID
    assert (reg.get_agent_transient(artifact, agent), reg.get_transient_tick(artifact, agent)) == (
        TransientState.IED, stamped(reg, 4),
    )
    reg.clear_agent_transient(artifact, agent)
    assert reg.get_agent_transient(artifact, agent) is None
    reg.clear_agent_transient(artifact, uuid4())
    reg.clear_agent_transient(missing, agent)
    with pytest.raises(KeyError):
        reg.set_agent_transient(missing, agent, TransientState.ISG, entered_tick=1)
    with store.owner() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM {_SCHEMA}.agent_states WHERE artifact_id = %s", (missing.hex,))
        assert cur.fetchone() == (0,)
    with pytest.raises(ValueError):
        reg.set_agent_transient(artifact, agent, TransientState.ISG, entered_tick=None)


@pytest.mark.real_substrate
def test_refusal_pairs_come_from_the_deciding_read_under_a_racing_peer(store) -> None:
    """A second registry alternates an unrelated agent's sweep reclaim (the
    owner generation moves) with the committer's own fetch (its claim catches
    up) while the committer keeps committing at the current version. Every
    refusal must report a pair the store held when it decided: the claim equal
    to the owner generation or one behind it, and behind it exactly when the
    fence refused. A pair read after the decision can come from a later moment
    and contradict the reason."""
    artifact, committer, unrelated = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
    actor, mutator = store.registry(), store.registry()
    actor.set_agent_state(artifact, committer, MESIState.SHARED, trigger="fetch", tick=0)
    stop = threading.Event()

    def _mutate() -> None:
        tick = 0
        while not stop.is_set():
            tick += 1
            mutator.set_agent_state(artifact, unrelated, MESIState.EXCLUSIVE, trigger="write", tick=tick)
            mutator.set_agent_state(artifact, unrelated, MESIState.INVALID, trigger="reclaim_heartbeat", tick=tick)
            mutator.set_agent_state(artifact, committer, MESIState.SHARED, trigger="fetch", tick=tick)

    worker = threading.Thread(target=_mutate)
    worker.start()
    seen: set[tuple[str, int]] = set()
    current = 1
    try:
        for _ in range(600):
            outcome = _commit(actor, artifact, committer, current)
            if isinstance(outcome, tuple):
                current = outcome[0].version
                continue
            seen.add((outcome.reason, outcome.owner_generation - outcome.captured_generation))
            current = outcome.current_version
    finally:
        stop.set()
        worker.join(10)
    for reason, gap in seen:
        assert gap in (0, 1), f"a {reason} refusal reported a pair the store never held: gap {gap}"
        if reason == "stale_read_generation":
            assert gap == 1, "a stale refusal reported a claim that was not behind the owner generation"
    assert ("stale_read_generation", 1) in seen, f"the race starved: {sorted(seen)}"


# --- fenced persist -------------------------------------------------------------


def _artifact(artifact: UUID, version: int, content_hash: str = "p1"):
    from ccs.core.types import Artifact  # noqa: PLC0415

    return Artifact(id=artifact, name=f"{artifact.hex}.md", version=version, content_hash=content_hash, size_tokens=5)


def _token(cur, artifact: UUID) -> str | None:
    cur.execute(f"SELECT commit_token FROM {_SCHEMA}.artifacts WHERE artifact_id = %s", (artifact.hex,))
    return cur.fetchone()[0]


@pytest.mark.real_substrate
def test_a_holder_persists_the_next_version_as_given(store) -> None:
    artifact, holder = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
    reg = store.registry()
    reg.set_agent_state(artifact, holder, MESIState.MODIFIED, trigger="write", tick=1)
    reg.set_artifact_and_content(artifact, _artifact(artifact, 2), "body", last_writer=holder, fence_agent_id=holder)
    got = reg.get_artifact(artifact)
    assert (got.version, got.content_hash, got.size_tokens) == (2, "p1", 5)
    with store.owner() as conn, conn.cursor() as cur:
        cur.execute(
            f"SELECT last_writer_id, updated_at IS NOT NULL FROM {_SCHEMA}.artifacts WHERE artifact_id = %s",
            (artifact.hex,),
        )
        assert cur.fetchone() == (holder.hex, True)
        assert re.fullmatch(r"[0-9a-f]{32}", _token(cur, artifact))


@pytest.mark.real_substrate
def test_a_shared_agent_with_a_current_claim_persists_the_unchanged_version(store) -> None:
    """The kit's fence race persists from a SHARED agent at the unchanged
    version; the fence admits it, so it lands."""
    artifact, zombie, stranger = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
    reg = store.registry()
    reg.set_agent_state(artifact, zombie, MESIState.SHARED, trigger="fetch", tick=0)
    reg.set_artifact_and_content(artifact, _artifact(artifact, 1, "late"), "x", fence_agent_id=zombie)
    assert reg.get_artifact(artifact).content_hash == "late"
    reg.set_artifact_and_content(artifact, _artifact(artifact, 1, "stranger"), "x", fence_agent_id=stranger)
    assert reg.get_artifact(artifact).content_hash == "stranger"


@pytest.mark.real_substrate
def test_the_fence_refuses_a_superseded_claim_first(store) -> None:
    artifact, zombie = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
    reg = store.registry()
    reg.set_agent_state(artifact, zombie, MESIState.EXCLUSIVE, trigger="write", tick=1)
    reg.set_agent_state(artifact, zombie, MESIState.INVALID, trigger="reclaim_heartbeat", tick=2)
    with store.owner() as conn, conn.cursor() as cur:
        before = _rows(cur, artifact)
    from ccs.core.exceptions import StaleReadGeneration  # noqa: PLC0415

    with pytest.raises(StaleReadGeneration) as raised:
        reg.set_artifact_and_content(artifact, _artifact(artifact, 2), "x", fence_agent_id=zombie)
    assert (raised.value.captured_generation, raised.value.owner_generation) == (0, 1)
    with store.owner() as conn, conn.cursor() as cur:
        assert _rows(cur, artifact) == before


@pytest.mark.real_substrate
def test_a_preempted_holder_cannot_overwrite_the_preempting_commit(store) -> None:
    """Across two registries: the holder is preempted by another host's write
    (no owner generation move), that host commits, and the late persist is
    refused instead of overwriting it."""
    from ccs.core.exceptions import CommitNotAllowed  # noqa: PLC0415

    artifact, slow, fast = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
    here, there = store.registry(), store.registry()
    here.set_agent_state(artifact, slow, MESIState.EXCLUSIVE, trigger="write", tick=1)
    there.set_agent_state(artifact, slow, MESIState.INVALID, trigger="write", tick=2)
    there.set_agent_state(artifact, fast, MESIState.EXCLUSIVE, trigger="write", tick=2)
    there.set_artifact_and_content(artifact, _artifact(artifact, 2, "fast"), "x", fence_agent_id=fast)
    there.set_agent_state(artifact, fast, MESIState.MODIFIED, trigger="commit", tick=3)
    with pytest.raises(CommitNotAllowed) as raised:
        here.set_artifact_and_content(artifact, _artifact(artifact, 2, "slow"), "x", fence_agent_id=slow)
    assert (raised.value.captured_generation, raised.value.owner_generation) == (0, 0)
    got = here.get_artifact(artifact)
    assert (got.version, got.content_hash) == (2, "fast")


@pytest.mark.real_substrate
def test_a_late_promotion_cannot_take_back_a_preempted_artifact(store) -> None:
    """The holder's persist lands, another host preempts it and commits, and
    the holder's own promotion is then refused as unconfirmed: it stays
    INVALID and the other host's version stands."""
    from ccs.core.exceptions import CommitUnconfirmed  # noqa: PLC0415

    artifact, slow, fast = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
    here, there = store.registry(), store.registry()
    here.set_agent_state(artifact, slow, MESIState.EXCLUSIVE, trigger="write", tick=1)
    here.set_artifact_and_content(artifact, _artifact(artifact, 2, "slow"), "x", fence_agent_id=slow)
    there.set_agent_state(artifact, slow, MESIState.INVALID, trigger="write", tick=2)
    there.set_agent_state(artifact, fast, MESIState.EXCLUSIVE, trigger="write", tick=2)
    there.set_artifact_and_content(artifact, _artifact(artifact, 3, "fast"), "x", fence_agent_id=fast)
    there.set_agent_state(artifact, fast, MESIState.MODIFIED, trigger="commit", tick=3)
    with pytest.raises(CommitUnconfirmed):
        here.set_agent_state(artifact, slow, MESIState.MODIFIED, trigger="commit", tick=4)
    assert here.get_agent_state(artifact, slow) is MESIState.INVALID
    assert here.get_agent_state(artifact, fast) is MESIState.MODIFIED
    assert here.get_artifact(artifact).content_hash == "fast"


@pytest.mark.real_substrate
def test_a_persist_on_a_missing_artifact_raises_key_error(store) -> None:
    artifact, agent = uuid4(), uuid4()
    reg = store.registry()
    with pytest.raises(KeyError):
        reg.set_artifact_and_content(artifact, _artifact(artifact, 2), "x", fence_agent_id=agent)
    with pytest.raises(KeyError):
        reg.set_artifact_and_content(artifact, _artifact(artifact, 2), "x")


# --- commit_all -------------------------------------------------------------------


def _entry(expected: object, content_hash: str = "b1", size_tokens: object = None):
    from ccs.core.types import CommitAllEntry  # noqa: PLC0415

    return CommitAllEntry(expected_version=expected, content_hash=content_hash, size_tokens=size_tokens)


def _sorted_ids(count: int) -> list[UUID]:
    return sorted((uuid4() for _ in range(count)), key=lambda value: value.hex)


@pytest.mark.real_substrate
def test_commit_all_lands_every_member_and_invalidates_each_members_peers(store) -> None:
    from ccs.core.types import MultiCommitResult  # noqa: PLC0415

    x, y = _sorted_ids(2)
    agent, reader = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, x)
        _seed(cur, y, version=4)
        _seed_state(cur, x, reader, {"state": "SHARED"})
    result = store.registry().commit_all(agent, {x: _entry(1), y: _entry(4, "b2", 7)})
    assert result == MultiCommitResult(versions={x: 2, y: 5}, invalidated={x: (reader,)})
    with store.owner() as conn, conn.cursor() as cur:
        expected_x = sorted([(agent.hex, "SHARED", None, None, 2), (reader.hex, "INVALID", None, None, None)])
        assert _rows(cur, x)[1] == tuple(expected_x)
        version, generation, content_hash, token, size, writer = _rows(cur, y)[0]
        assert (version, generation, content_hash, size, writer) == (5, 0, "b2", 7, agent.hex)
        assert token != _rows(cur, x)[0][3]


@pytest.mark.real_substrate
def test_one_refused_member_refuses_the_batch_and_names_each_refusal(store) -> None:
    from ccs.core.types import MultiCommitConflict  # noqa: PLC0415

    x, y, z = _sorted_ids(3)
    agent, holder = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, x, version=2)
        _seed(cur, y)
        _seed(cur, z)
        _seed_state(cur, z, holder, {"state": "EXCLUSIVE", "read_generation": 0})
        before = [_rows(cur, member) for member in (x, y, z)]
    result = store.registry().commit_all(agent, {x: _entry(1), y: _entry(1), z: _entry(1)})
    assert isinstance(result, MultiCommitConflict)
    assert set(result.per_artifact) == {x, z}
    assert (result.per_artifact[x].reason, result.per_artifact[x].current_version) == ("version_mismatch", 2)
    assert result.per_artifact[z].reason == "other_holder"
    with store.owner() as conn, conn.cursor() as cur:
        assert [_rows(cur, member) for member in (x, y, z)] == before


@pytest.mark.real_substrate
def test_commit_all_corruption_outranks_conflicts_and_a_missing_member_outranks_both(store) -> None:
    from ccs.core.types import CasCorruption  # noqa: PLC0415

    x, y = _sorted_ids(2)
    agent = uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, x, version=3)
        _seed(cur, y)
    reg = store.registry()
    assert reg.commit_all(agent, {x: _entry(1), y: _entry(9)}) == CasCorruption(1)
    # Corruption alone, beside a member that would win: still nothing lands.
    with store.owner() as conn, conn.cursor() as cur:
        before = [_rows(cur, member) for member in (x, y)]
    assert reg.commit_all(agent, {x: _entry(3), y: _entry(9)}) == CasCorruption(1)
    with store.owner() as conn, conn.cursor() as cur:
        assert [_rows(cur, member) for member in (x, y)] == before
    with pytest.raises(KeyError):
        reg.commit_all(agent, {x: _entry(1), y: _entry(9), uuid4(): _entry(1)})


@pytest.mark.real_substrate
def test_commit_all_refuses_a_missing_comparand_and_an_empty_batch(store) -> None:
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    x = uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, x)
        before = _rows(cur, x)
    reg = store.registry()
    with pytest.raises(ValueError):
        reg.commit_all(uuid4(), {})
    with pytest.raises(ValueError):
        reg.commit_all(uuid4(), {x: _entry(None)})
    with store.owner() as conn, conn.cursor() as cur:
        with pytest.raises(psycopg.DatabaseError) as raised:
            cur.execute(
                f"SELECT * FROM {_SCHEMA}.commit_all(%s, 'w', ARRAY[%s], ARRAY[NULL]::bigint[], ARRAY['h'], "
                "ARRAY[NULL]::bigint[], ARRAY['k'], ARRAY[false], NULL, false)",
                (_TENANT, x.hex),
            )
        assert raised.value.sqlstate == provisioning.NULL_COMPARAND_SQLSTATE
        assert _rows(cur, x) == before


def _locked_by_someone(dsn: str, artifact: UUID) -> bool:
    """Whether another transaction holds the artifact's anchor row lock."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(dsn, autocommit=True) as conn:
        try:
            conn.execute(
                f"SELECT 1 FROM {_SCHEMA}.anchor WHERE tenant_id = %s AND artifact_id = %s FOR UPDATE NOWAIT",
                (_TENANT, artifact.hex),
            )
        except psycopg.errors.LockNotAvailable:
            return True
    return False


@pytest.mark.real_substrate
def test_commit_all_locks_in_sorted_order(store) -> None:
    """A batch given in reverse order takes its anchors in sorted order: while
    it waits on the middle anchor, it already holds the first and not the last."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    first, middle, last = _sorted_ids(3)
    with store.owner() as conn, conn.cursor() as cur:
        for member in (first, middle, last):
            _seed(cur, member)
    reg = store.registry(lock_timeout_ms=30000)
    pid = _backend_pid(reg)
    done: list[object] = []
    blocker = psycopg.connect(store.dsn, autocommit=False)
    try:
        blocker.execute(f"UPDATE {_SCHEMA}.anchor SET forced_writes = forced_writes WHERE artifact_id = %s", (middle.hex,))
        writes = {last: _entry(1), middle: _entry(1), first: _entry(1)}
        worker = threading.Thread(target=lambda: done.append(reg.commit_all(uuid4(), writes)))
        worker.start()
        _waiting_backend(store.dsn, pid, time.monotonic() + 10)
        assert _locked_by_someone(store.dsn, first), "the first anchor in sorted order was not taken first"
        assert not _locked_by_someone(store.dsn, last), "an anchor after the blocked one was already taken"
    finally:
        blocker.rollback()
        blocker.close()
    worker.join(10)
    assert len(done) == 1


@pytest.mark.real_substrate
def test_opposite_order_batches_never_deadlock(store) -> None:
    x, y = _sorted_ids(2)
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, x)
        _seed(cur, y)
    one, two = store.registry(), store.registry()
    for round_no in range(20):
        expected = round_no + 1
        results: list[object] = []
        start = threading.Barrier(2)

        def _go(reg, writes) -> None:
            start.wait()
            try:
                results.append(reg.commit_all(uuid4(), writes))
            except Exception as exc:  # noqa: BLE001 - the test inspects what was raised
                results.append(exc)

        threads = [
            threading.Thread(target=_go, args=(one, {x: _entry(expected), y: _entry(expected)})),
            threading.Thread(target=_go, args=(two, {y: _entry(expected), x: _entry(expected)})),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)
        kinds = sorted(type(result).__name__ for result in results)
        assert kinds == ["MultiCommitConflict", "MultiCommitResult"], (round_no, results)


@pytest.mark.real_substrate
def test_a_deadlock_is_retryable_and_lands_nothing(store) -> None:
    """A forced cycle: an owner transaction holds Y's anchor and then asks for
    X's, while the registry's batch holds X and waits on Y. The registry's
    session detects the deadlock first and is the one rolled back."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    x, y = _sorted_ids(2)
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, x)
        _seed(cur, y)
        before = [_rows(cur, member) for member in (x, y)]
    reg = store.registry(lock_timeout_ms=30000)
    pid = _backend_pid(reg)
    outcome: list[object] = []
    other = psycopg.connect(store.dsn, autocommit=False)
    try:
        other.execute("SET LOCAL deadlock_timeout = '20s'")
        other.execute(f"UPDATE {_SCHEMA}.anchor SET forced_writes = forced_writes WHERE artifact_id = %s", (y.hex,))

        def _batch() -> None:
            try:
                outcome.append(reg.commit_all(uuid4(), {x: _entry(1), y: _entry(1)}))
            except Exception as exc:  # noqa: BLE001 - the test inspects what was raised
                outcome.append(exc)

        worker = threading.Thread(target=_batch)
        worker.start()
        _waiting_backend(store.dsn, pid, time.monotonic() + 10)
        closer = threading.Thread(
            target=lambda: other.execute(
                f"UPDATE {_SCHEMA}.anchor SET forced_writes = forced_writes WHERE artifact_id = %s", (x.hex,)
            )
        )
        closer.start()
        worker.join(15)
        closer.join(15)
    finally:
        other.rollback()
        other.close()
    assert len(outcome) == 1 and isinstance(outcome[0], CasRetryable), outcome
    assert outcome[0].cause == "40P01"
    with store.owner() as conn, conn.cursor() as cur:
        assert [_rows(cur, member) for member in (x, y)] == before


@pytest.mark.real_substrate
def test_a_batch_of_more_than_sixty_four_members_lands_in_one_call(store) -> None:
    members = _sorted_ids(80)
    with store.owner() as conn, conn.cursor() as cur:
        for member in members:
            _seed(cur, member)
    result = store.registry().commit_all(uuid4(), {member: _entry(1) for member in members})
    assert result.versions == {member: 2 for member in members}


# --- basis commit -----------------------------------------------------------------


def _basis_commit(reg: PostgresArtifactRegistry, basis: dict, target: UUID, agent: UUID, expected: int):
    return reg.commit_cas_if_basis(basis, target, agent, expected_version=expected, content_hash="basis")


@pytest.mark.real_substrate
def test_an_unchanged_basis_commits_and_a_moved_or_vanished_one_writes_nothing(store) -> None:
    from ccs.coordinator.registry_protocol import BasisMoved  # noqa: PLC0415

    target, member, gone, agent = uuid4(), uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, target)
        _seed(cur, member, version=3)
    reg = store.registry()
    won, _ = _basis_commit(reg, {member: 3}, target, agent, 1)
    assert won.version == 2
    with store.owner() as conn, conn.cursor() as cur:
        before = (_rows(cur, target), _rows(cur, member))
    assert _basis_commit(reg, {member: 2}, target, agent, 2) == BasisMoved(moved={member: 3})
    assert _basis_commit(reg, {member: 3, gone: 1}, target, agent, 2) == BasisMoved(moved={gone: None})
    assert _basis_commit(reg, {member: 3}, target, agent, 1) == BasisMoved(moved={target: 2})
    assert _basis_commit(reg, {}, uuid4(), agent, 1).moved != {}
    with store.owner() as conn, conn.cursor() as cur:
        assert (_rows(cur, target), _rows(cur, member)) == before


@pytest.mark.real_substrate
def test_a_basis_listing_the_target_behaves_as_unlisted_and_bad_requests_fail_first(store) -> None:
    from ccs.coordinator.registry_protocol import BASIS_MAX_BOUND_IDS  # noqa: PLC0415

    target, agent = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, target)
    reg = store.registry()
    with pytest.raises(ValueError):
        _basis_commit(reg, {target: 7}, target, agent, 1)
    with pytest.raises(ValueError):
        _basis_commit(reg, {uuid4(): 1 for _ in range(BASIS_MAX_BOUND_IDS)}, target, agent, 1)
    with pytest.raises(ValueError):
        _basis_commit(reg, {uuid4(): None}, target, agent, 1)
    won, _ = _basis_commit(reg, {target: 1}, target, agent, 1)
    assert won.version == 2


@pytest.mark.real_substrate
def test_racing_basis_commits_on_each_others_basis_have_one_winner(store) -> None:
    """Write skew: two registries commit X on basis {Y} and Y on basis {X}
    together. Exactly one wins and the other sees its basis moved."""
    from ccs.coordinator.registry_protocol import BasisMoved  # noqa: PLC0415

    x, y = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, x)
        _seed(cur, y)
    one, two = store.registry(), store.registry()
    winners: set[str] = set()
    for round_no in range(30):
        with store.owner() as conn, conn.cursor() as cur:
            cur.execute(f"UPDATE {_SCHEMA}.artifacts SET version = 1 WHERE tenant_id = %s", (_TENANT,))
            cur.execute(f"DELETE FROM {_SCHEMA}.agent_states WHERE tenant_id = %s", (_TENANT,))
        results: dict[str, object] = {}
        start = threading.Barrier(2)

        def _go(name, reg, target, other) -> None:
            start.wait()
            results[name] = _basis_commit(reg, {other: 1}, target, uuid4(), 1)

        threads = [
            threading.Thread(target=_go, args=("x", one, x, y)),
            threading.Thread(target=_go, args=("y", two, y, x)),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)
        won = [name for name, result in results.items() if isinstance(result, tuple)]
        moved = [name for name, result in results.items() if isinstance(result, BasisMoved)]
        assert len(won) == 1 and len(moved) == 1, (round_no, results)
        winners.update(won)
    assert winners, "no round produced a winner"


def _hold_target_row(dsn: str, target: UUID):
    """An owner transaction holding the target's artifacts row, so a basis
    commit stops at its winning write with every anchor already locked."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    conn = psycopg.connect(dsn, autocommit=False)
    conn.execute(f"SELECT 1 FROM {_SCHEMA}.artifacts WHERE artifact_id = %s FOR UPDATE", (target.hex,))
    return conn


def _in_thread(results: list, call) -> threading.Thread:
    def _run() -> None:
        try:
            results.append(call())
        except Exception as exc:  # noqa: BLE001 - the test inspects what was raised
            results.append(exc)

    thread = threading.Thread(target=_run)
    thread.start()
    return thread


@pytest.mark.real_substrate
@pytest.mark.parametrize("peer_call", ["commit_cas", "commit_all", "persist", "grant"])
def test_a_writer_on_a_basis_member_waits_for_the_basis_commit(store, peer_call: str) -> None:
    """While a basis commit holds its locks (stopped at its winning write), a
    writer on a basis member from another registry waits, lands only after the
    basis commit, and nothing deadlocks; the basis commit saw its basis
    unchanged."""
    target, member, agent, peer = uuid4(), uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, target)
        _seed(cur, member)
    basis_reg, peer_reg = store.registry(lock_timeout_ms=30000), store.registry(lock_timeout_ms=30000)
    calls = {
        "commit_cas": lambda: _commit(peer_reg, member, peer, 1),
        "commit_all": lambda: peer_reg.commit_all(peer, {member: _entry(1)}),
        "persist": lambda: peer_reg.set_artifact_and_content(member, _artifact(member, 2, "peer"), "x"),
        "grant": lambda: peer_reg.set_agent_state(member, peer, MESIState.EXCLUSIVE, trigger="write", tick=1),
    }
    blocker = _hold_target_row(store.dsn, target)
    basis_done: list[object] = []
    peer_done: list[object] = []
    try:
        basis_thread = _in_thread(basis_done, lambda: _basis_commit(basis_reg, {member: 1}, target, agent, 1))
        _waiting_backend(store.dsn, _backend_pid(basis_reg), time.monotonic() + 10)
        peer_thread = _in_thread(peer_done, calls[peer_call])
        _waiting_backend(store.dsn, _backend_pid(peer_reg), time.monotonic() + 10)
        assert not peer_done, "the peer landed while the basis commit held its locks"
    finally:
        blocker.rollback()
        blocker.close()
    basis_thread.join(15)
    peer_thread.join(15)
    assert isinstance(basis_done[0], tuple), basis_done
    assert not isinstance(peer_done[0], Exception), peer_done


@pytest.mark.real_substrate
def test_a_basis_member_moved_before_the_lock_is_seen_moved(store) -> None:
    """An owner transaction holds a basis member's anchor, the basis commit
    waits for it, the member moves and the hold ends: the commit compares
    after its lock, so it sees the move and writes nothing."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    from ccs.coordinator.registry_protocol import BasisMoved  # noqa: PLC0415

    target, member, agent = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, target)
        _seed(cur, member)
    reg = store.registry(lock_timeout_ms=30000)
    done: list[object] = []
    holder = psycopg.connect(store.dsn, autocommit=False)
    try:
        holder.execute(f"UPDATE {_SCHEMA}.anchor SET forced_writes = forced_writes WHERE artifact_id = %s", (member.hex,))
        thread = _in_thread(done, lambda: _basis_commit(reg, {member: 1}, target, agent, 1))
        _waiting_backend(store.dsn, _backend_pid(reg), time.monotonic() + 10)
        holder.execute(f"UPDATE {_SCHEMA}.artifacts SET version = 2 WHERE artifact_id = %s", (member.hex,))
        holder.commit()
    finally:
        holder.close()
    thread.join(15)
    assert done == [BasisMoved(moved={member: 2})]


@pytest.mark.real_substrate
def test_basis_rows_finds_rows_by_registration_or_name_each_once(store) -> None:
    from ccs.coordinator.registry_protocol import BasisRow  # noqa: PLC0415

    one, two, other_tenant = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, one, version=3)
        _seed(cur, two)
        _seed(cur, other_tenant, tenant=_OTHER_TENANT)
    reg = store.registry()
    rows = reg.basis_rows([str(one), one.hex, str(other_tenant)], [f"{one.hex}.md", f"{two.hex}.md", "missing.md"])
    assert sorted(rows, key=lambda row: row.artifact_id.hex) == sorted(
        [
            BasisRow(artifact_id=one, name=f"{one.hex}.md", version=3, registration=str(one), content_hash="h0"),
            BasisRow(artifact_id=two, name=f"{two.hex}.md", version=1, registration=str(two), content_hash="h0"),
        ],
        key=lambda row: row.artifact_id.hex,
    )
    assert reg.basis_rows([], []) == []
    with pytest.raises(ValueError):
        reg.basis_rows(["not-a-uuid"], [])


def _key(token: str) -> str:
    """What the store keys a session by: the token's SHA-256, never the token."""
    return hashlib.sha256(token.encode()).hexdigest()


def _handle(token: str) -> str:
    """What the store lists a session by: the SHA-256 of its key."""
    return hashlib.sha256(bytes.fromhex(_key(token))).hexdigest()


def _session_rows(cur, tenant: str = _TENANT) -> tuple:
    """Every pin and owner row one tenant holds, in a stable order."""
    cur.execute(
        f"SELECT session_key, artifact_id, version FROM {_SCHEMA}.session_pins WHERE tenant_id = %s ORDER BY 1, 2",
        (tenant,),
    )
    pins = tuple(cur.fetchall())
    cur.execute(
        f"SELECT session_key, owner, created_at_tick FROM {_SCHEMA}.session_meta WHERE tenant_id = %s ORDER BY 1",
        (tenant,),
    )
    return pins, tuple(cur.fetchall())


@pytest.mark.real_substrate
def test_a_capture_pins_the_cut_and_binds_the_owner(store) -> None:
    x, y, z = _sorted_ids(3)
    owner = uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, x)
        _seed(cur, y, version=4)
        _seed(cur, z, version=7)
    reg = store.registry()
    assert reg.capture_version_vector([z, x, y], "s1", owner=owner, created_at_tick=5) == {x: 1, y: 4, z: 7}
    assert reg.get_session_cut("s1") == {x: 1, y: 4, z: 7}
    assert reg.get_session_meta("s1") == (owner, 5)
    other = store.registry(_OTHER_TENANT)
    assert (other.get_session_cut("s1"), other.get_session_meta("s1")) == (None, None)
    with store.owner() as conn, conn.cursor() as cur:
        assert _session_rows(cur) == (
            ((_key("s1"), x.hex, 1), (_key("s1"), y.hex, 4), (_key("s1"), z.hex, 7)),
            ((_key("s1"), owner.hex, 5),),
        )


@pytest.mark.real_substrate
def test_a_capture_with_a_missing_artifact_names_the_lowest_and_writes_nothing(store) -> None:
    from ccs.core.exceptions import UNKNOWN_ARTIFACT_REASON  # noqa: PLC0415
    from ccs.core.types import VersionedReadRejection  # noqa: PLC0415

    low, present, high, elsewhere = _sorted_ids(4)
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, present)
        _seed(cur, elsewhere, tenant=_OTHER_TENANT)
    reg = store.registry()
    assert reg.capture_version_vector([high, present, low], "s1", owner=uuid4()) == VersionedReadRejection(
        reason=UNKNOWN_ARTIFACT_REASON,
        artifact_id=low,
        requested_version=0,
        current_version=None,
        coordinator_epoch=reg.coordinator_epoch,
    )
    assert reg.capture_version_vector([present, elsewhere], "s2").artifact_id == elsewhere
    with store.owner() as conn, conn.cursor() as cur:
        assert _session_rows(cur) == ((), ())


@pytest.mark.real_substrate
def test_a_capture_of_nothing_pins_nothing_and_binds_an_owner_only_when_given(store) -> None:
    owner = uuid4()
    reg = store.registry()
    assert reg.capture_version_vector([], "bare") == {}
    assert reg.capture_version_vector(iter(()), "owned", owner=owner) == {}
    assert (reg.get_session_cut("bare"), reg.get_session_cut("owned")) == (None, None)
    assert (reg.get_session_meta("bare"), reg.get_session_meta("owned")) == (None, (owner, 0))


@pytest.mark.real_substrate
def test_a_capture_takes_any_iterable_and_pins_each_artifact_once(store) -> None:
    x, y = _sorted_ids(2)
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, x)
        _seed(cur, y, version=2)
    reg = store.registry()
    assert reg.capture_version_vector((value for value in (y, x, y, x)), "s1") == {x: 1, y: 2}
    with store.owner() as conn, conn.cursor() as cur:
        assert _session_rows(cur) == (((_key("s1"), x.hex, 1), (_key("s1"), y.hex, 2)), ())


@pytest.mark.real_substrate
def test_capturing_again_under_a_token_moves_its_pins_and_owner(store) -> None:
    x, y = _sorted_ids(2)
    first, second = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, x)
        _seed(cur, y)
    reg = store.registry()
    reg.capture_version_vector([x], "s1", owner=first, created_at_tick=1)
    _commit(reg, x, uuid4(), 1)
    assert reg.capture_version_vector([x, y], "s1", owner=second, created_at_tick=2) == {x: 2, y: 1}
    assert reg.get_session_cut("s1") == {x: 2, y: 1}
    assert reg.get_session_meta("s1") == (second, 2)


def _two_sessions(store, owner: UUID) -> tuple[PostgresArtifactRegistry, UUID]:
    """A registry that captured ``kept`` (pins and owner) and ``gone`` (pins,
    owner, and a second artifact)."""
    x, y = _sorted_ids(2)
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, x)
        _seed(cur, y)
    reg = store.registry()
    reg.capture_version_vector([x], "kept", owner=owner, created_at_tick=3)
    reg.capture_version_vector([x, y], "gone", owner=owner, created_at_tick=4)
    return reg, x


@pytest.mark.real_substrate
def test_release_drops_only_the_released_session_and_is_idempotent(store) -> None:
    owner = uuid4()
    reg, x = _two_sessions(store, owner)
    reg.release_session("gone")
    assert (reg.get_session_cut("gone"), reg.get_session_meta("gone")) == (None, None)
    assert (reg.get_session_cut("kept"), reg.get_session_meta("kept")) == ({x: 1}, (owner, 3))
    reg.release_session("gone")
    reg.release_session("never-captured")
    with store.owner() as conn, conn.cursor() as cur:
        assert _session_rows(cur) == (((_key("kept"), x.hex, 1),), ((_key("kept"), owner.hex, 3),))


@pytest.mark.real_substrate
def test_a_release_that_meets_a_capture_in_flight_leaves_no_pin_unlisted(store) -> None:
    """A peer captures under the token while the release runs. The release
    waits for the capture and then drops what it wrote, so no pin outlives the
    owner row the sweep lists sessions by."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    x, y = _sorted_ids(2)
    owner = uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, x)
        _seed(cur, y)
    reg = store.registry()
    reg.capture_version_vector([x], "s1", owner=owner, created_at_tick=1)
    results: list = []
    with psycopg.connect(store.dsn) as peer:
        peer.execute(
            f"SELECT * FROM {_SCHEMA}.capture_version_vector(%s, %s, %s, %s, %s)",
            (_TENANT, _key("s1"), [y.hex], owner.hex, 2),
        )
        thread = _in_thread(results, lambda: reg.release_session("s1"))
        _waiting_backend(store.dsn, _backend_pid(reg), time.monotonic() + 5)
        peer.commit()
        thread.join(10)
    assert results == [None]
    assert (reg.session_count(), reg.all_session_meta()) == (0, {})
    with store.owner() as conn, conn.cursor() as cur:
        assert _session_rows(cur) == ((), ())


@pytest.mark.real_substrate
def test_release_removes_pins_captured_without_an_owner(store) -> None:
    (x,) = _sorted_ids(1)
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, x)
    reg = store.registry()
    reg.capture_version_vector([x], "pins-only")
    assert (reg.get_session_cut("pins-only"), reg.session_count()) == ({x: 1}, 0)
    reg.release_session("pins-only")
    with store.owner() as conn, conn.cursor() as cur:
        assert _session_rows(cur) == ((), ())


@pytest.mark.real_substrate
def test_enumeration_names_this_registrys_sessions_by_token_and_others_by_handle(store) -> None:
    """The sweep's enumeration keys a session this registry captured by its
    token, and any other session by a handle that releases it but reads
    nothing."""
    owner = uuid4()
    reg, _ = _two_sessions(store, owner)
    assert reg.all_session_meta() == {"kept": (owner, 3), "gone": (owner, 4)}
    peer = store.registry()
    listed = peer.all_session_meta()
    assert listed == {_handle("kept"): (owner, 3), _handle("gone"): (owner, 4)}
    assert all(isinstance(name, pg_registry.SessionHandle) for name in listed)
    handle = next(name for name in listed if name == _handle("gone"))
    assert (peer.get_session_cut(handle), peer.get_session_meta(handle)) == (None, None)
    peer.release_session(handle)
    assert reg.all_session_meta() == {"kept": (owner, 3)}
    assert reg.get_session_cut("gone") is None


@pytest.mark.real_substrate
def test_a_string_that_equals_a_handle_releases_nothing(store) -> None:
    owner = uuid4()
    reg, x = _two_sessions(store, owner)
    reg.release_session(_handle("kept"))
    assert reg.get_session_cut("kept") == {x: 1}
    assert reg.session_count() == 2


@pytest.mark.real_substrate
def test_the_session_count_and_enumeration_stay_inside_the_tenant(store) -> None:
    owner = uuid4()
    reg, _ = _two_sessions(store, owner)
    other = store.registry(_OTHER_TENANT)
    other.capture_version_vector([], "elsewhere", owner=owner, created_at_tick=9)
    assert (reg.session_count(), other.session_count()) == (2, 1)
    assert other.all_session_meta() == {"elsewhere": (owner, 9)}
    other.release_session(pg_registry.SessionHandle(_handle("kept")))
    assert reg.session_count() == 2


@pytest.mark.real_substrate
def test_no_token_reaches_the_store(store) -> None:
    """Every session row holds digests only, and a raw token sent as a key
    is refused by the store itself."""
    owner = uuid4()
    _two_sessions(store, owner)
    with store.owner() as conn, conn.cursor() as cur:
        cur.execute(f"SELECT session_key, reap_handle FROM {_SCHEMA}.session_pins UNION ALL "
                    f"SELECT session_key, reap_handle FROM {_SCHEMA}.session_meta")
        stored = {value for row in cur.fetchall() for value in row}
        assert stored == {_key("kept"), _key("gone"), _handle("kept"), _handle("gone")}
        import psycopg  # noqa: PLC0415 - the live half needs the extra

        for raw in ("raw-token", "abcd", _key("kept").upper()):
            with pytest.raises(psycopg.errors.DatabaseError):
                cur.execute(
                    f"SELECT * FROM {_SCHEMA}.capture_version_vector(%s, %s, ARRAY[]::text[], 'w', 0)",
                    (_TENANT, raw),
                )


@pytest.mark.real_substrate
def test_a_failed_session_read_never_names_the_token(store) -> None:
    reg = store.registry()
    for call in (reg.get_session_cut, reg.get_session_meta):
        assert call("warm-up") is None
        with store.owner() as conn:
            conn.execute("SELECT pg_terminate_backend(%s)", (_backend_pid(reg),))
        with pytest.raises(CasRetryable) as raised:
            call("bearer-secret")
        assert "bearer-secret" not in f"{raised.value} {raised.value.args}"


@pytest.mark.real_substrate
def test_a_capture_never_mixes_a_batch_from_before_and_after_it(store) -> None:
    """One registry moves two artifacts together, round after round, while
    another captures both: every cut shows them at one version."""
    x, y = _sorted_ids(2)
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, x)
        _seed(cur, y)
    writer, reader = store.registry(), store.registry()
    rounds = 600
    done = threading.Event()

    def _write() -> None:
        try:
            for version in range(1, rounds + 1):
                writer.commit_all(uuid4(), {x: _entry(version), y: _entry(version)})
        finally:
            done.set()

    thread = threading.Thread(target=_write)
    thread.start()
    cuts = []
    while not done.is_set():
        cuts.append(reader.capture_version_vector([x, y], "s1"))
    thread.join(30)
    mixed = [cut for cut in cuts if cut[x] != cut[y]]
    assert not mixed, f"{len(mixed)} of {len(cuts)} cuts mixed a batch"
    assert len({cut[x] for cut in cuts}) > 10, "the captures did not overlap the writes"
    assert writer.get_artifact(x).version == rounds + 1


def _won_tokens(cur, artifact: UUID) -> dict[str, int]:
    """Every commit token that won for the artifact, with its version. A row at
    version 0 is a token that was cancelled."""
    cur.execute(
        f"SELECT commit_token, won_version FROM {_SCHEMA}.commit_tokens "
        "WHERE tenant_id = %s AND artifact_id = %s AND won_version <> 0",
        (_TENANT, artifact.hex),
    )
    return dict(cur.fetchall())


@pytest.mark.real_substrate
def test_every_won_commit_leaves_its_token_with_the_version_it_won(store) -> None:
    """A token stays findable after later commits replace it on the artifact
    row, on every route that moves a version; a refusal records nothing."""
    x, y, basis = _sorted_ids(3)
    with store.owner() as conn, conn.cursor() as cur:
        for artifact in (x, y, basis):
            _seed(cur, artifact)
    reg = store.registry()
    _commit(reg, x, uuid4(), 1)
    with store.owner() as conn, conn.cursor() as cur:
        first = _token(cur, x)
    _commit(reg, x, uuid4(), 2)
    assert _commit(reg, x, uuid4(), 2).reason == "version_mismatch"
    reg.commit_all(uuid4(), {x: _entry(3), y: _entry(1)})
    assert _basis_commit(reg, {basis: 1}, x, uuid4(), 4)[0].version == 5
    with store.owner() as conn, conn.cursor() as cur:
        tokens = _won_tokens(cur, x)
        assert sorted(tokens.values()) == [2, 3, 4, 5]
        assert tokens[first] == 2 and _token(cur, x) != first
        assert tokens[_token(cur, x)] == 5
        assert _won_tokens(cur, y) == {_token(cur, y): 2}
        assert _won_tokens(cur, basis) == {}


@pytest.mark.real_substrate
def test_a_persist_records_its_token_at_the_version_it_wrote(store) -> None:
    """The fenced persist records its token even at an unchanged version; a
    refused persist and a call with no token record nothing, and a token
    used again keeps the latest version it wrote."""
    from ccs.core.exceptions import CommitNotAllowed  # noqa: PLC0415

    artifact, holder, zombie = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
        _seed_state(cur, artifact, holder, {"state": "EXCLUSIVE", "read_generation": 0})
        _seed_state(cur, artifact, zombie, {"state": "INVALID", "read_generation": 0})
    reg = store.registry()
    reg.set_artifact_and_content(artifact, _artifact(artifact, 2), "body", fence_agent_id=holder)
    reg.set_artifact_and_content(artifact, _artifact(artifact, 2, "p2"), "body", fence_agent_id=holder)
    with pytest.raises(CommitNotAllowed):
        reg.set_artifact_and_content(artifact, _artifact(artifact, 3), "body", fence_agent_id=zombie)
    with store.owner() as conn, conn.cursor() as cur:
        tokens = _won_tokens(cur, artifact)
        assert sorted(tokens.values()) == [2, 2]
        assert tokens[_token(cur, artifact)] == 2
        cur.execute(
            f"SELECT outcome FROM {_SCHEMA}.commit_cas(%s, %s, %s, 2, 'h', NULL, NULL, NULL, false)",
            (_TENANT, artifact.hex, holder.hex),
        )
        assert cur.fetchone() == ("win",)
        assert len(_won_tokens(cur, artifact)) == 2
        reused = next(iter(tokens))
        cur.execute(
            f"SELECT outcome FROM {_SCHEMA}.commit_cas(%s, %s, %s, 3, 'h', %s, NULL, NULL, false)",
            (_TENANT, artifact.hex, holder.hex, reused),
        )
        assert cur.fetchone() == ("win",)
        assert _won_tokens(cur, artifact)[reused] == 4


def _tenant_rows(cur, tenant: str) -> tuple:
    """Every row one tenant holds in every table, in a stable order."""
    rows = []
    tables = (
        "artifacts", "agent_states", "anchor", "session_pins", "session_meta", "commit_tokens", "removed_names",
        "retired_artifact_ids", "caller_principals", "heartbeats", "pending_notices", "foreign_write_counters",
        "foreign_write_observations", "foreign_write_uncoverable", "conflict_counters", "transfer_records",
    )
    for table in tables:
        cur.execute(f"SELECT * FROM {_SCHEMA}.{table} WHERE tenant_id = %s", (tenant,))
        rows.append(tuple(sorted(cur.fetchall(), key=repr)))
    return tuple(rows)


@pytest.mark.real_substrate
def test_writes_in_one_tenant_leave_another_tenants_rows_alone(store) -> None:
    """Every member that writes, run in one tenant against ids another tenant
    also holds, leaves that tenant's rows exactly as they were."""
    x, y, z, agent = *_sorted_ids(3), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        for tenant in (_TENANT, _OTHER_TENANT):
            _seed(cur, x, tenant=tenant)
            _seed(cur, y, tenant=tenant)
            _seed_state(cur, x, agent, {"state": "SHARED", "read_generation": 0}, tenant=tenant)
        _seed(cur, z, tenant=_OTHER_TENANT)
        _seed_state(cur, z, agent, {"state": "EXCLUSIVE", "read_generation": 0}, tenant=_OTHER_TENANT)
        cur.execute(f"INSERT INTO {_SCHEMA}.heartbeats VALUES (%s, %s, 50)", (_OTHER_TENANT, agent.hex))
        cur.execute(
            f"INSERT INTO {_SCHEMA}.pending_notices VALUES (%s, %s, %s, %s, 1.5)",
            (_OTHER_TENANT, agent.hex, x.hex, agent.hex),
        )
        cur.execute(
            f"INSERT INTO {_SCHEMA}.session_pins (tenant_id, session_key, artifact_id, version) "
            "VALUES (%s, %s, %s, 1), (%s, %s, %s, 1)",
            (_TENANT, _key("s1"), x.hex, _OTHER_TENANT, _key("s1"), x.hex),
        )
        cur.execute(f"INSERT INTO {_SCHEMA}.commit_tokens VALUES (%s, %s, 'k0', 1)", (_OTHER_TENANT, x.hex))
        cur.execute(f"INSERT INTO {_SCHEMA}.removed_names VALUES (%s, %s, 5)", (_OTHER_TENANT, f"{y.hex}.md"))
        cur.execute(f"INSERT INTO {_SCHEMA}.retired_artifact_ids VALUES (%s, %s)", (_OTHER_TENANT, agent.hex))
        cur.execute(
            f"INSERT INTO {_SCHEMA}.caller_principals VALUES (%s, %s, 'p-other', 'n-other')", (_OTHER_TENANT, agent.hex)
        )
        cur.execute(
            f"INSERT INTO {_SCHEMA}.foreign_write_counters VALUES (%s, %s, 1, 0, 0, %s, 'foreign')",
            (_OTHER_TENANT, x.hex, _HASH_A),
        )
        cur.execute(f"INSERT INTO {_SCHEMA}.foreign_write_observations VALUES (%s, 'run', 1.5, 2.5, 2, 4)", (_OTHER_TENANT,))
        cur.execute(f"INSERT INTO {_SCHEMA}.foreign_write_uncoverable VALUES (%s, 'run', 'other', 1.5)", (_OTHER_TENANT,))
        cur.execute(
            f"INSERT INTO {_SCHEMA}.conflict_counters VALUES (%s, %s, %s, 'version_mismatch', 4)",
            (_OTHER_TENANT, x.hex, agent.hex),
        )
        before = _tenant_rows(cur, _OTHER_TENANT)
    reg = store.registry()
    # This handle's run id is the other tenant's: its runs and notes are still
    # its tenant's own.
    reg._detection_run_id = "run"  # noqa: SLF001
    reg.record_detection_tick(3.5)
    reg.record_detection_uncoverable("mine", 3.5)
    assert reg.record_foreign_write(x, "foreign", _HASH_A) is True
    reg.clear_detection_edges([x])
    reg.close_detection_run()
    reg.set_agent_state(x, agent, MESIState.EXCLUSIVE, trigger="write", tick=1)
    reg.set_agent_transient(x, agent, TransientState.MWB, entered_tick=1)
    reg.set_artifact_and_content(x, _artifact(x, 2), "body", fence_agent_id=agent)
    reg.clear_agent_transient(x, agent)
    _commit(reg, x, agent, 2)
    assert _commit(reg, x, agent, 2).reason == "version_mismatch"
    reg.commit_all(agent, {x: _entry(3), y: _entry(1)})
    _basis_commit(reg, {y: 2}, x, agent, 4)
    reg.capture_version_vector([x, y], "s1", owner=agent, created_at_tick=1)
    reg.release_session("s1")
    reg.register_artifact(_named(z, f"{z.hex}.md"), "")
    reg.resolve_or_register(f"{x.hex}.md", "h")
    reg.remove_artifact(y)
    reg.bind_caller_principal(agent, "p-mine", "n-mine")
    reg.record_heartbeat(agent, 9)
    reg.record_last_reclamation(agent, x, "reclaim_heartbeat", 9)
    _notify(reg, agent, x, (agent, 2.5))
    reg.pop_preemption_notice(agent, x)
    _notify(reg, agent, x, (agent, 3.5))
    reg.pop_pending_notices(agent, consume_limit=1)
    _notify(reg, agent, x, (agent, 4.5))
    reg.evict_stale_notices(max_age_sec=0.0, now_unix=10.0)
    _notify(reg, agent, x, (agent, 20.5))
    # The other tenant's agent holds a write grant on z, which refuses no
    # forget here; the row here records a reclaim, so it stays, INVALID.
    assert reg.forget_agent(agent) == 0
    assert reg.get_agent_state(x, agent) is MESIState.INVALID
    with store.owner() as conn, conn.cursor() as cur:
        assert _tenant_rows(cur, _OTHER_TENANT) == before
        assert reg.get_artifact(x).version == 5


def _busy_elsewhere(store, giver: UUID) -> UUID:
    """An artifact both tenants hold, free in this one. In the other, ``giver``
    handed it on, the handoff is live, and an agent this tenant does not know
    holds the write grant."""
    from ccs.coordinator.registry_protocol import TransferRequest  # noqa: PLC0415

    artifact = uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        for tenant in (_TENANT, _OTHER_TENANT):
            _seed(cur, artifact, tenant=tenant)
        _seed_state(cur, artifact, giver, {"state": "SHARED", "read_generation": 0}, tenant=_OTHER_TENANT)
    other = store.registry(_OTHER_TENANT)
    handed = TransferRequest(giver=giver, successor=uuid4(), holders={artifact: giver}, successor_known=True)
    assert [outcome.transferred for outcome in other.transfer_grants(handed, tick=2, now_unix=1000.0)] == [True]
    other.set_agent_state(artifact, uuid4(), MESIState.EXCLUSIVE, trigger="write", tick=3)
    assert other.get_transfer_record(artifact)[1] is True
    return artifact


@pytest.mark.real_substrate
def test_a_write_grant_neither_sees_nor_ends_what_another_tenant_holds(store) -> None:
    """Another tenant's writer does not refuse it, its handoff does not fence
    the giver here, and its copies are neither ended nor named."""
    writer = uuid4()
    artifact = _busy_elsewhere(store, writer)
    with store.owner() as conn, conn.cursor() as cur:
        before = _tenant_rows(cur, _OTHER_TENANT)

    reg = store.registry()
    asked = WriteRequest(artifact_id=artifact, agent_id=writer, identity=writer, if_unheld=True)
    assert reg.acquire_write(asked) == WriteGrant(version=1, ended=())

    assert (reg.get_state_map(artifact), reg.get_transient_map(artifact)) == ({writer: MESIState.EXCLUSIVE}, {})
    assert reg.get_transfer_record(artifact) is None
    with store.owner() as conn, conn.cursor() as cur:
        assert _tenant_rows(cur, _OTHER_TENANT) == before


@pytest.mark.real_substrate
def test_a_commit_under_a_grant_neither_sees_nor_ends_what_another_tenant_holds(store) -> None:
    """The committer is the giver of the other tenant's live handoff, and that
    tenant's writer holds the same artifact there."""
    writer, reader = uuid4(), uuid4()
    artifact = _busy_elsewhere(store, writer)
    with store.owner() as conn, conn.cursor() as cur:
        before = _tenant_rows(cur, _OTHER_TENANT)

    reg = store.registry()
    reg.set_agent_state(artifact, writer, MESIState.EXCLUSIVE, trigger="write")
    reg.set_agent_state(artifact, reader, MESIState.SHARED, trigger="fetch")
    assert reg.commit_held(_held_commit(artifact, writer, expected_version=1)) == ((reader, MESIState.SHARED),)

    assert (reg.get_artifact(artifact).version, reg.get_artifact(artifact).content_hash) == (2, "h4")
    assert reg.get_state_map(artifact) == {writer: MESIState.MODIFIED, reader: MESIState.INVALID}
    with store.owner() as conn, conn.cursor() as cur:
        assert _tenant_rows(cur, _OTHER_TENANT) == before


@pytest.mark.real_substrate
def test_a_batch_naming_an_artifact_twice_is_refused_and_writes_nothing(store) -> None:
    """The binding cannot send a repeated member, but a direct caller can; the
    store refuses the batch before it decides or moves anything."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    artifact = uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
        before = _rows(cur, artifact)
        with pytest.raises(psycopg.DatabaseError) as raised:
            cur.execute(
                f"SELECT * FROM {_SCHEMA}.commit_all(%s, 'w', ARRAY[%s, %s], ARRAY[1, 1]::bigint[], "
                "ARRAY['h', 'h'], ARRAY[NULL, NULL]::bigint[], ARRAY['k1', 'k2'], ARRAY[false, false], NULL, false)",
                (_TENANT, artifact.hex, artifact.hex),
            )
        assert raised.value.sqlstate == provisioning.DUPLICATE_MEMBER_SQLSTATE
        assert _rows(cur, artifact) == before


@pytest.mark.real_substrate
def test_a_bind_blocked_by_a_locked_table_times_out_as_retryable(store) -> None:
    """The timeouts are in force before the bind statement takes its first
    lock, so a table held exclusively by maintenance bounds the bind."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    blocker = psycopg.connect(store.dsn, autocommit=False)
    try:
        blocker.execute(f"LOCK TABLE {_SCHEMA}.artifacts IN ACCESS EXCLUSIVE MODE")
        outcome: list[object] = []
        started = time.monotonic()
        thread = _in_thread(outcome, lambda: store.registry(lock_timeout_ms=300))
        thread.join(10)
        elapsed = time.monotonic() - started
    finally:
        blocker.rollback()
        blocker.close()
    assert len(outcome) == 1 and isinstance(outcome[0], CasRetryable), outcome
    assert outcome[0].cause == "bind"
    # Well under the 3.5 s statement timeout: the 300 ms lock timeout decided it.
    assert elapsed < 2, elapsed


# --- checkpoint manifests ---------------------------------------------------------


def _manifest(checkpoint_id: str = "cp-1", created_at: float = 100.0, **header: object):
    from ccs.coordinator.registry_protocol import CheckpointMember, CheckpointRecord  # noqa: PLC0415

    record = CheckpointRecord(
        checkpoint_id=checkpoint_id,
        name="pre-refactor",
        owner=header.pop("owner", uuid4()),
        created_at=created_at,
        created_at_tick=7,
        window_min=10.0,
        window_max=10.5,
        **header,
    )
    members = [
        CheckpointMember(member_path=path, artifact_id=None, native_token=None, fingerprint=None, captured_at=10.1)
        for path in ("a.md", "b.md", "boom.md")
    ]
    return record, members


def _checkpoint_rows(cur, tenant: str = _TENANT) -> tuple[int, int]:
    counts = []
    for table in ("workspace_checkpoints", "workspace_checkpoint_members"):
        cur.execute(f"SELECT count(*) FROM {_SCHEMA}.{table} WHERE tenant_id = %s", (tenant,))
        counts.append(cur.fetchone()[0])
    return tuple(counts)


def test_create_checkpoint_refuses_an_ownerless_or_registered_header_before_sending() -> None:
    reg = _unbound()
    record, members = _manifest()
    from dataclasses import replace  # noqa: PLC0415

    with pytest.raises(ValueError, match="requires an owner"):
        reg.create_checkpoint(replace(record, owner=None), members)
    with pytest.raises(ValueError, match="already registered"):
        reg.create_checkpoint(replace(record, registered_by=uuid4()), members)


@pytest.mark.real_substrate
def test_independent_member_is_one_transaction(store) -> None:
    """create_checkpoint writes its header and every member in one
    transaction: an abort at the third member insert leaves no row."""
    with store.owner() as conn:
        conn.execute(
            f"CREATE FUNCTION {_SCHEMA}.ccs_test_abort() RETURNS trigger LANGUAGE plpgsql AS $$ "
            "BEGIN IF NEW.member_path = 'boom.md' THEN RAISE EXCEPTION 'forced abort'; END IF; RETURN NEW; END $$"
        )
        conn.execute(
            f"CREATE TRIGGER ccs_test_abort BEFORE INSERT ON {_SCHEMA}.workspace_checkpoint_members "
            f"FOR EACH ROW EXECUTE FUNCTION {_SCHEMA}.ccs_test_abort()"
        )
    reg = store.registry()
    with pytest.raises(pg_registry.PostgresBindingError):
        reg.create_checkpoint(*_manifest())
    with store.owner() as conn, conn.cursor() as cur:
        assert _checkpoint_rows(cur) == (0, 0)
    assert reg.get_checkpoint("cp-1") is None


@pytest.mark.real_substrate
def test_a_duplicate_checkpoint_or_member_path_is_refused_whole(store) -> None:
    reg = store.registry()
    record, members = _manifest()
    reg.create_checkpoint(record, members)
    with pytest.raises(ValueError, match="duplicate"):
        reg.create_checkpoint(record, members)
    with pytest.raises(ValueError, match="duplicate"):
        reg.create_checkpoint(_manifest("cp-2")[0], [*members, members[0]])
    with store.owner() as conn, conn.cursor() as cur:
        assert _checkpoint_rows(cur) == (1, 3)


@pytest.mark.real_substrate
def test_a_registration_claim_waits_for_a_rival_and_answers_its_holder(store) -> None:
    """Two controllers claim at once: the one whose claim commits first wins,
    and the other, which waited on it, is told who holds the checkpoint."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    reg = store.registry()
    reg.create_checkpoint(*_manifest())
    first, second = uuid4(), uuid4()
    results: list = []
    with psycopg.connect(store.dsn) as rival:
        rival.execute(
            f"UPDATE {_SCHEMA}.workspace_checkpoints SET registered_by = %s "
            "WHERE tenant_id = %s AND checkpoint_id = 'cp-1'",
            (first.hex, _TENANT),
        )
        thread = _in_thread(results, lambda: reg.claim_checkpoint_registration("cp-1", second))
        _waiting_backend(store.dsn, _backend_pid(reg), time.monotonic() + 5)
        rival.commit()
        thread.join(10)
    assert results == [(first, False)]
    assert reg.claim_checkpoint_registration("cp-1", second) == (first, False)
    with pytest.raises(KeyError):
        reg.claim_checkpoint_registration("cp-unknown", second)


@pytest.mark.real_substrate
def test_checkpoints_and_members_list_in_binary_order(store) -> None:
    from ccs.coordinator.registry_protocol import CheckpointMember  # noqa: PLC0415

    reg = store.registry()
    members = [
        CheckpointMember(member_path=path, artifact_id=None, native_token=None, fingerprint=None, captured_at=1.0)
        for path in ("a.md", "Z.md")
    ]
    for checkpoint_id in ("a", "B"):
        reg.create_checkpoint(_manifest(checkpoint_id, created_at=5.0)[0], members)
    assert [record.checkpoint_id for record in reg.list_checkpoints()] == ["B", "a"]
    assert [member.member_path for member in reg.get_checkpoint_members("a")] == ["Z.md", "a.md"]


@pytest.mark.real_substrate
def test_checkpoints_stay_inside_the_tenant(store) -> None:
    reg = store.registry()
    reg.create_checkpoint(*_manifest())
    other = store.registry(_OTHER_TENANT)
    assert (other.get_checkpoint("cp-1"), other.list_checkpoints(), other.get_checkpoint_members("cp-1")) == (
        None,
        [],
        [],
    )
    for write in (
        lambda: other.claim_checkpoint_registration("cp-1", uuid4()),
        lambda: other.adjust_checkpoint_pin_refcount("cp-1", 1),
        lambda: other.set_checkpoint_restore_status("cp-1", "running", updated_at=1.0),
        lambda: other.set_checkpoint_member_pin("cp-1", "a.md", pin_state="pinned"),
        lambda: other.set_checkpoint_member_restore("cp-1", "a.md", restore_outcome="restored"),
    ):
        with pytest.raises(KeyError):
            write()
    other.create_checkpoint(*_manifest())
    assert reg.get_checkpoint("cp-1").registered_by is None
    with store.owner() as conn, conn.cursor() as cur:
        assert (_checkpoint_rows(cur), _checkpoint_rows(cur, _OTHER_TENANT)) == ((1, 3), (1, 3))


# --- transfer records -------------------------------------------------------------


def _forced_writes(cur, artifact: UUID) -> int | None:
    cur.execute(
        f"SELECT forced_writes FROM {_SCHEMA}.anchor WHERE tenant_id = %s AND artifact_id = %s",
        (_TENANT, artifact.hex),
    )
    row = cur.fetchone()
    return row[0] if row else None


def _held(store, state: str = "EXCLUSIVE", tenant: str = _TENANT) -> tuple[UUID, UUID]:
    """One artifact at version 3 that ``holder`` holds in ``state``."""
    artifact, holder = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact, tenant=tenant, version=3)
        _seed_state(cur, artifact, holder, {"state": state, "read_generation": 0, "granted_at_tick": 1}, tenant)
    return artifact, holder


def _hand_off(reg, holders: dict):
    """A fresh giver hands ``holders`` on to a fresh, known successor."""
    from ccs.coordinator.registry_protocol import TransferRequest  # noqa: PLC0415

    request = TransferRequest(giver=uuid4(), successor=uuid4(), holders=holders, successor_known=True)
    return reg.transfer_grants(request, tick=2, now_unix=1000.0)


def _transfer_record_count(cur, tenant: str = _TENANT) -> int:
    cur.execute(f"SELECT count(*) FROM {_SCHEMA}.transfer_records WHERE tenant_id = %s", (tenant,))
    return cur.fetchone()[0]


def test_a_status_no_record_may_carry_is_refused_before_sending() -> None:
    with pytest.raises(ValueError, match="cannot be stored"):
        _unbound().set_transfer_status(uuid4(), "superseded")


@pytest.mark.real_substrate
def test_transfer_grants_goes_through_anchor(store) -> None:
    """A transfer takes every path's anchor with a forced write before it
    decides, a refused path's too, and moves the holder through the grant
    transition."""
    artifact, holder = _held(store)
    refused, _ = _held(store)
    with store.owner() as conn, conn.cursor() as cur:
        before = (_forced_writes(cur, artifact), _forced_writes(cur, refused))
    reg = store.registry()
    outcomes = _hand_off(reg, {artifact: holder, refused: uuid4()})
    assert [outcome.transferred for outcome in outcomes] == [True, False]
    with store.owner() as conn, conn.cursor() as cur:
        after = (_forced_writes(cur, artifact), _forced_writes(cur, refused))
    assert after[0] > before[0] and after[1] > before[1], (before, after)
    assert reg.get_agent_state(artifact, holder) is MESIState.INVALID
    assert reg.get_owner_generation(artifact) == 1


@pytest.mark.real_substrate
def test_a_transfer_blocked_by_a_held_anchor_is_retryable_and_writes_nothing(store) -> None:
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    artifact, holder = _held(store)
    reg = store.registry(lock_timeout_ms=300)
    with psycopg.connect(store.dsn) as blocker:
        blocker.execute(
            f"SELECT 1 FROM {_SCHEMA}.anchor WHERE tenant_id = %s AND artifact_id = %s FOR UPDATE",
            (_TENANT, artifact.hex),
        )
        with pytest.raises(CasRetryable):
            _hand_off(reg, {artifact: holder})
        blocker.rollback()
    assert reg.get_transfer_record(artifact) is None
    assert reg.get_agent_state(artifact, holder) is MESIState.EXCLUSIVE


def _moving_decision(peer: PostgresArtifactRegistry, artifact: UUID, rounds: int):
    """A decision that has ``peer`` move ``artifact`` once per decision, for
    the first ``rounds`` decisions: after the binding read the paths, before
    it applies. Returns it with the versions it saw."""
    decided = []
    real = pg_registry.decide_transfer_grant

    def decide(request, view, **kwargs):
        if view.artifact_id == artifact:
            decided.append(view.current_version)
            if len(decided) <= rounds:
                _commit(peer, artifact, uuid4(), view.current_version)
        return real(request, view, **kwargs)

    return decide, decided


@pytest.mark.real_substrate
def test_views_that_move_before_the_apply_are_decided_again(store, monkeypatch) -> None:
    """A peer's commit lands between the read and the apply: the store
    refuses the stale decision, and the next decision sees the holder
    invalidated and refuses the path."""
    from ccs.core.exceptions import HANDOFF_NOT_HELD_REASON  # noqa: PLC0415

    artifact, holder = _held(store, "SHARED")
    decide, decided = _moving_decision(store.registry(), artifact, rounds=1)
    monkeypatch.setattr(pg_registry, "decide_transfer_grant", decide)
    reg = store.registry()
    (outcome,) = _hand_off(reg, {artifact: holder})
    assert decided == [3, 4]
    assert (outcome.transferred, outcome.reason) == (False, HANDOFF_NOT_HELD_REASON)
    assert reg.get_transfer_record(artifact) is None


@pytest.mark.real_substrate
def test_views_that_keep_moving_end_retryable_with_nothing_written(store, monkeypatch) -> None:
    artifact, holder = _held(store, "SHARED")
    decide, decided = _moving_decision(store.registry(), artifact, rounds=99)
    monkeypatch.setattr(pg_registry, "decide_transfer_grant", decide)
    reg = store.registry()
    with pytest.raises(CasRetryable):
        _hand_off(reg, {artifact: holder})
    assert len(decided) == 3
    assert reg.get_transfer_record(artifact) is None


@pytest.mark.real_substrate
def test_a_transfer_write_outside_the_request_is_refused(store) -> None:
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    artifact, holder = _held(store)
    other, other_holder = _held(store)
    reg = store.registry()
    with store.owner() as conn, conn.cursor() as cur:
        cur.execute(
            f"SELECT {_SCHEMA}.transfer_paths(%s, %s, %s, %s)::text", (_TENANT, [artifact.hex], [holder.hex], "s")
        )
        (seen,) = cur.fetchone()
        for writes, moves in ((f'[{{"artifact_id": "{other.hex}"}}]', []), ("[]", [other.hex])):
            with pytest.raises(psycopg.DatabaseError) as raised:
                cur.execute(
                    f"SELECT * FROM {_SCHEMA}.transfer_grants(%s, %s, %s, 's', %s::jsonb, %s::jsonb, %s, 0, true)",
                    (_TENANT, [artifact.hex], [holder.hex], seen, writes, moves),
                )
            assert raised.value.sqlstate == provisioning.OUTSIDE_REQUEST_SQLSTATE
        assert _transfer_record_count(cur) == 0
    assert reg.get_agent_state(other, other_holder) is MESIState.EXCLUSIVE


@pytest.mark.real_substrate
def test_a_status_write_takes_the_anchor_and_needs_a_record(store) -> None:
    artifact, holder = _held(store)
    reg = store.registry()
    with pytest.raises(KeyError):
        reg.set_transfer_status(artifact, "declined")
    _hand_off(reg, {artifact: holder})
    with store.owner() as conn, conn.cursor() as cur:
        before = _forced_writes(cur, artifact)
    reg.set_transfer_status(artifact, "declined", now_unix=2000.0)
    with store.owner() as conn, conn.cursor() as cur:
        assert _forced_writes(cur, artifact) == before + 1
    record, live = reg.get_transfer_record(artifact)
    assert (record.status, record.updated_at, live) == ("declined", 2000.0, False)


@pytest.mark.real_substrate
def test_eviction_ages_from_the_artifacts_last_update_when_later(store) -> None:
    """An ended record whose artifact moved recently stays until the move
    is older than the age too."""
    artifact, holder = _held(store)
    reg = store.registry()
    _hand_off(reg, {artifact: holder})
    reg.set_transfer_status(artifact, "declined", now_unix=1000.0)
    _commit(reg, artifact, uuid4(), 3)
    moved_at = time.time()
    assert reg.evict_transfer_records(max_age_sec=60, now_unix=1100.0) == 0
    assert reg.evict_transfer_records(max_age_sec=60, now_unix=moved_at + 120) == 1
    assert reg.get_transfer_record(artifact) is None


@pytest.mark.real_substrate
def test_a_record_with_a_cause_this_build_does_not_know_reads_relabels_and_evicts(store) -> None:
    artifact, holder = _held(store)
    reg = store.registry()
    _hand_off(reg, {artifact: holder})
    with store.owner() as conn:
        conn.execute(f"UPDATE {_SCHEMA}.transfer_records SET cause = 'reclaimed_later' WHERE tenant_id = %s", (_TENANT,))
    record, live = reg.get_transfer_record(artifact)
    assert (record.cause, live) == ("reclaimed_later", True)
    reg.set_transfer_status(artifact, "withdrawn", now_unix=1000.0)
    assert reg.get_transfer_record(artifact)[0].cause == "reclaimed_later"
    assert reg.evict_transfer_records(max_age_sec=1, now_unix=time.time() + 60) == 1


@pytest.mark.real_substrate
def test_transfer_records_stay_inside_the_tenant(store) -> None:
    artifact, holder = _held(store)
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact, tenant=_OTHER_TENANT, version=3)
        _seed_state(cur, artifact, holder, {"state": "EXCLUSIVE", "read_generation": 0}, _OTHER_TENANT)
    reg, other = store.registry(), store.registry(_OTHER_TENANT)
    _hand_off(reg, {artifact: holder})
    assert other.get_transfer_record(artifact) is None
    with pytest.raises(KeyError):
        other.set_transfer_status(artifact, "declined")
    # Ended and old in the first tenant, so only the tenant keeps it from
    # the other tenant's eviction.
    reg.set_transfer_status(artifact, "declined", now_unix=1000.0)
    assert other.evict_transfer_records(max_age_sec=0, now_unix=time.time() + 60) == 0
    assert reg.get_transfer_record(artifact)[0].status == "declined"
    assert other.get_agent_state(artifact, holder) is MESIState.EXCLUSIVE
    with store.owner() as conn, conn.cursor() as cur:
        assert (_transfer_record_count(cur), _transfer_record_count(cur, _OTHER_TENANT)) == (1, 0)


@pytest.mark.real_substrate
def test_a_transfer_that_waited_on_an_anchor_decides_again_from_what_the_peer_committed(store) -> None:
    """A peer holds the path's anchor and invalidates the holder; the transfer
    decided before that commit, waits on the anchor, reads the path again
    after the wait, and refuses it instead of writing a stale handoff."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    from ccs.core.exceptions import HANDOFF_NOT_HELD_REASON  # noqa: PLC0415

    artifact, holder = _held(store, "SHARED")
    reg = store.registry()
    results: list = []
    with psycopg.connect(store.dsn) as rival:
        key = (_TENANT, artifact.hex)
        rival.execute(f"SELECT 1 FROM {_SCHEMA}.anchor WHERE tenant_id = %s AND artifact_id = %s FOR UPDATE", key)
        rival.execute(f"UPDATE {_SCHEMA}.agent_states SET state = 'INVALID' WHERE tenant_id = %s AND artifact_id = %s", key)
        thread = _in_thread(results, lambda: _hand_off(reg, {artifact: holder}))
        _waiting_backend(store.dsn, _backend_pid(reg), time.monotonic() + 5)
        rival.commit()
        thread.join(10)
    ((outcome,),) = results
    assert (outcome.transferred, outcome.reason) == (False, HANDOFF_NOT_HELD_REASON)
    assert reg.get_transfer_record(artifact) is None


@pytest.mark.real_substrate
def test_a_grant_row_in_the_tenant_makes_a_successor_known(store) -> None:
    """A successor the caller did not resolve, with no principal bound, is
    known by a grant row it holds in the same tenant, and not by one it holds
    in another."""
    from ccs.coordinator.registry_protocol import TransferRequest  # noqa: PLC0415
    from ccs.core.exceptions import HANDOFF_SUCCESSOR_UNKNOWN_REASON  # noqa: PLC0415

    artifact, holder = _held(store)
    _, known = _held(store, "SHARED")
    _, elsewhere = _held(store, "SHARED", tenant=_OTHER_TENANT)
    reg = store.registry()

    def hand_to(successor: UUID):
        request = TransferRequest(giver=uuid4(), successor=successor, holders={artifact: holder})
        return reg.transfer_grants(request, tick=2, now_unix=1000.0)

    (refused,) = hand_to(elsewhere)
    assert (refused.transferred, refused.reason) == (False, HANDOFF_SUCCESSOR_UNKNOWN_REASON)
    (handed,) = hand_to(known)
    assert handed.transferred


# --- registration lifecycle -------------------------------------------------------


def _named(artifact: UUID, name: str, version: int = 1):
    from ccs.core.types import Artifact  # noqa: PLC0415

    return Artifact(id=artifact, name=name, version=version, content_hash="h0")


def _bump_generation(reg: PostgresArtifactRegistry, artifact: UUID, agent: UUID) -> None:
    """Move the artifact's owner generation by one: a write grant, then a
    release whose trigger moves the generation."""
    reg.set_agent_state(artifact, agent, MESIState.EXCLUSIVE, trigger="write", tick=1)
    reg.set_agent_state(artifact, agent, MESIState.INVALID, trigger="invalidate", tick=2)


def _lifecycle_rows(cur, artifact: UUID) -> tuple[int, ...]:
    """How many anchor, artifact, agent, commit-token and transfer-record rows
    the artifact has, and whether its id is retired."""
    counts = []
    for table in ("anchor", "artifacts", "agent_states", "commit_tokens", "transfer_records", "retired_artifact_ids"):
        cur.execute(
            f"SELECT count(*) FROM {_SCHEMA}.{table} WHERE tenant_id = %s AND artifact_id = %s", (_TENANT, artifact.hex)
        )
        counts.append(cur.fetchone()[0])
    return tuple(counts)


def _tombstone(cur, name: str) -> int | None:
    """The last owner generation a removed name reached, or None."""
    cur.execute(
        f"SELECT last_owner_generation FROM {_SCHEMA}.removed_names WHERE tenant_id = %s AND name = %s",
        (_TENANT, name),
    )
    row = cur.fetchone()
    return row[0] if row else None


def _wait_or_return(dsn: str, pid: int, thread: threading.Thread, deadline: float) -> str:
    """What backend ``pid``'s call, running in ``thread``, does first, seen
    from an autocommit monitor: ``waited`` on a lock, ``returned``, or
    ``neither`` before ``deadline``."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(dsn, autocommit=True) as monitor:
        while time.monotonic() < deadline:
            if not thread.is_alive():
                return "returned"
            row = monitor.execute("SELECT wait_event_type FROM pg_stat_activity WHERE pid = %s", (pid,)).fetchone()
            if row and row[0] == "Lock":
                return "waited"
            time.sleep(0.005)
    return "neither"


def _require_wait(store: _Store, reg: PostgresArtifactRegistry, thread: threading.Thread, what: str) -> None:
    """Three verdicts for a call started while another transaction holds a
    lock the call must wait on: it waited (pass), it returned while the lock
    was held (refuted), or it did neither before the deadline (inconclusive,
    which fails too: a check that cannot see the case must not pass)."""
    verdict = _wait_or_return(store.dsn, _backend_pid(reg), thread, time.monotonic() + 10)
    if verdict == "neither":
        pytest.fail(f"inconclusive: {what} neither waited on a lock nor returned")
    assert verdict == "waited", f"refuted: {what} returned while the other transaction held its lock"


@contextmanager
def _open_transaction(store: _Store) -> Iterator:
    """An owner connection inside a transaction, rolled back and closed on
    exit unless the body committed it."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    conn = psycopg.connect(store.dsn, autocommit=False)
    try:
        yield conn
    finally:
        conn.rollback()
        conn.close()


@pytest.mark.real_substrate
def test_a_fresh_name_starts_at_owner_generation_zero_with_the_version_given(store) -> None:
    """A name no registration has used in the tenant starts at owner
    generation 0, registered at the version given or resolved at version 1.
    Resolving or looking up a live name finds its row, and the fold arguments
    change nothing: the store looks names up exactly as given."""
    from ccs.core.types import Artifact  # noqa: PLC0415

    reg = store.registry()
    registered = uuid4()
    reg.register_artifact(Artifact(id=registered, name="fresh.md", version=3, content_hash="h3", size_tokens=7), "x")
    resolved = reg.resolve_or_register("other.md", "h1", initial_owner=uuid4())

    got, generation = reg.get_artifact_and_generation(registered)
    assert (got.name, got.version, got.content_hash, got.size_tokens, generation) == ("fresh.md", 3, "h3", 7, 0)
    got, generation = reg.get_artifact_and_generation(resolved)
    assert (got.name, got.version, got.content_hash, got.size_tokens, generation) == ("other.md", 1, "h1", None, 0)
    assert reg.resolve_or_register("fresh.md", "h9", key="k", disk_spelling="Fresh.md", name_kind="key") == registered
    assert reg.lookup_artifact_id_by_name("other.md", key="k", disk_spelling="Other.md", name_kind="key") == resolved
    assert reg.lookup_artifact_id_by_name("Other.md") is None
    assert (reg.has_artifact(registered), reg.has_artifact(str(resolved)), reg.has_artifact(uuid4())) == (
        True, True, False,
    )
    assert sorted(reg.artifact_ids(), key=lambda value: value.hex) == sorted(
        [registered, resolved], key=lambda value: value.hex
    )


@pytest.mark.real_substrate
def test_reregister_after_delete_does_not_restart_generation(store) -> None:
    """A name removed and registered again under a new id starts strictly
    above the last owner generation it reached, so a pair captured before the
    removal never equals the pair read after it; a third incarnation continues
    from the second's last generation."""
    reg = store.registry()
    first, second, third = uuid4(), uuid4(), uuid4()
    reg.register_artifact(_named(first, "brief.md"), "")
    captured, generation = reg.get_artifact_and_generation(first)
    assert (captured.version, generation) == (1, 0)
    reg.remove_artifact(first)

    reg.register_artifact(_named(second, "brief.md"), "")
    current, generation = reg.get_artifact_and_generation(second)
    assert (current.version, generation) == (1, 1)

    _bump_generation(reg, second, uuid4())
    reg.remove_artifact(second)
    reg.register_artifact(_named(third, "brief.md"), "")
    assert reg.get_owner_generation(third) == 3
    with store.owner() as conn, conn.cursor() as cur:
        assert _tombstone(cur, "brief.md") == 2


@pytest.mark.real_substrate
def test_a_removed_id_is_refused_writes_nothing_and_leaves_the_name_free(store) -> None:
    reg = store.registry()
    gone = uuid4()
    reg.register_artifact(_named(gone, "old.md"), "")
    reg.remove_artifact(gone)
    with store.owner() as conn, conn.cursor() as cur:
        before = _tenant_rows(cur, _TENANT)
    for name in ("new.md", "old.md"):
        with pytest.raises(ValueError, match="cannot be registered"):
            reg.register_artifact(_named(gone, name), "")
    with store.owner() as conn, conn.cursor() as cur:
        assert _tenant_rows(cur, _TENANT) == before
    assert (reg.has_artifact(gone), reg.lookup_artifact_id_by_name("new.md")) == (False, None)
    fresh = uuid4()
    reg.register_artifact(_named(fresh, "new.md"), "")
    assert reg.lookup_artifact_id_by_name("new.md") == fresh


@pytest.mark.real_substrate
def test_a_duplicate_live_id_or_name_is_refused_and_writes_nothing(store) -> None:
    reg = store.registry()
    live = uuid4()
    reg.register_artifact(_named(live, "live.md"), "")
    with store.owner() as conn, conn.cursor() as cur:
        before = _tenant_rows(cur, _TENANT)
    with pytest.raises(ValueError, match="cannot be registered"):
        reg.register_artifact(_named(live, "other.md", version=5), "")
    with pytest.raises(ValueError, match="cannot be registered"):
        reg.register_artifact(_named(uuid4(), "live.md"), "")
    with store.owner() as conn, conn.cursor() as cur:
        assert _tenant_rows(cur, _TENANT) == before


@pytest.mark.real_substrate
def test_removing_an_unknown_or_removed_id_changes_nothing(store) -> None:
    reg = store.registry()
    kept, gone = uuid4(), uuid4()
    reg.register_artifact(_named(kept, "kept.md"), "")
    reg.register_artifact(_named(gone, "gone.md"), "")
    reg.remove_artifact(gone)
    with store.owner() as conn, conn.cursor() as cur:
        before = _tenant_rows(cur, _TENANT)
    assert reg.remove_artifact(uuid4()) is None
    assert reg.remove_artifact(gone) is None
    with store.owner() as conn, conn.cursor() as cur:
        assert _tenant_rows(cur, _TENANT) == before


@pytest.mark.real_substrate
def test_after_removal_the_artifact_reads_as_gone_and_only_its_own_rows_go(store) -> None:
    """Removal leaves none of the artifact's agent rows, commit tokens or
    transfer record; its writers find it missing and a basis commit naming it
    sees it vanished. Session pins and checkpoint members that name it
    survive."""
    from ccs.coordinator.registry_protocol import BasisMoved, CheckpointMember  # noqa: PLC0415

    reg = store.registry()
    gone, target, holder, reader = uuid4(), uuid4(), uuid4(), uuid4()
    reg.register_artifact(_named(gone, "gone.md"), "")
    reg.register_artifact(_named(target, "target.md"), "")
    reg.set_agent_state(gone, reader, MESIState.SHARED, trigger="fetch", tick=1)
    won, _ = _commit(reg, gone, holder, 1)
    assert won.version == 2
    assert _hand_off(reg, {gone: holder})[0].transferred, "scenario precondition: a transfer record"
    reg.capture_version_vector([gone, target], "s1", owner=holder, created_at_tick=1)
    record, _ = _manifest()
    member = CheckpointMember(member_path="gone.md", artifact_id=gone, native_token=None, fingerprint=None, captured_at=1.0)
    reg.create_checkpoint(record, [member])
    with store.owner() as conn, conn.cursor() as cur:
        assert [count > 0 for count in _lifecycle_rows(cur, gone)] == [True] * 5 + [False]

    reg.remove_artifact(gone)

    assert (reg.has_artifact(gone), reg.get_artifact(gone), reg.lookup_artifact_id_by_name("gone.md")) == (
        False, None, None,
    )
    assert reg.artifact_ids() == [target]
    with pytest.raises(KeyError):
        _commit(reg, gone, holder, 2)
    assert _basis_commit(reg, {gone: 2}, target, uuid4(), 1) == BasisMoved(moved={gone: None})
    with store.owner() as conn, conn.cursor() as cur:
        assert _lifecycle_rows(cur, gone) == (0, 0, 0, 0, 0, 1)
        assert _tombstone(cur, "gone.md") == 0
    assert reg.get_session_cut("s1") == {gone: 2, target: 1}
    assert [kept.artifact_id for kept in reg.get_checkpoint_members(record.checkpoint_id)] == [gone]


@pytest.mark.real_substrate
def test_a_basis_commit_waits_out_a_remove_in_flight_and_finds_its_basis_vanished(store) -> None:
    """A remove of a basis member is held open after it deleted the member's
    anchor. A basis commit naming the member waits for it and, once the remove
    commits, sees the member vanished and writes nothing."""
    from ccs.coordinator.registry_protocol import BasisMoved  # noqa: PLC0415

    reg = store.registry(lock_timeout_ms=30000)
    basis, target, agent = uuid4(), uuid4(), uuid4()
    reg.register_artifact(_named(basis, "basis.md"), "")
    reg.register_artifact(_named(target, "target.md"), "")
    results: list[object] = []
    with _open_transaction(store) as remover:
        remover.execute(f"SELECT {_SCHEMA}.remove_artifact(%s, %s)", (_TENANT, basis.hex))
        thread = _in_thread(results, lambda: _basis_commit(reg, {basis: 1}, target, agent, 1))
        _require_wait(store, reg, thread, "the basis commit")
        remover.commit()
    thread.join(10)
    assert results == [BasisMoved(moved={basis: None})]
    assert reg.get_artifact(target).version == 1


@pytest.mark.real_substrate
def test_a_remove_waits_out_a_commit_holding_the_anchor(store) -> None:
    """A commit that holds the artifact's anchor makes a remove wait: the
    commit lands first, and the remove then takes its rows with the rest."""
    reg = store.registry(lock_timeout_ms=30000)
    artifact, agent = uuid4(), uuid4()
    reg.register_artifact(_named(artifact, "held.md"), "")
    results: list[object] = []
    with _open_transaction(store) as writer:
        won = writer.execute(
            f"SELECT outcome, current_version FROM {_SCHEMA}.commit_cas(%s, %s, %s, 1, 'h', 'k', NULL, NULL, false)",
            (_TENANT, artifact.hex, agent.hex),
        ).fetchone()
        assert won == ("win", 2)
        thread = _in_thread(results, lambda: reg.remove_artifact(artifact))
        _require_wait(store, reg, thread, "the remove")
        writer.commit()
    thread.join(10)
    assert results == [None]
    assert not reg.has_artifact(artifact)
    with store.owner() as conn, conn.cursor() as cur:
        assert _lifecycle_rows(cur, artifact) == (0, 0, 0, 0, 0, 1)
        assert _tombstone(cur, "held.md") == 0


@pytest.mark.real_substrate
def test_a_register_waits_out_a_remove_of_its_name_and_continues_the_generation(store) -> None:
    """A remove of the name is held open; a register of the name under a new
    id waits for it and starts above the generation the removal recorded."""
    reg = store.registry(lock_timeout_ms=30000)
    gone, replacement = uuid4(), uuid4()
    reg.register_artifact(_named(gone, "name.md"), "")
    _bump_generation(reg, gone, uuid4())
    _bump_generation(reg, gone, uuid4())
    results: list[object] = []
    with _open_transaction(store) as remover:
        remover.execute(f"SELECT {_SCHEMA}.remove_artifact(%s, %s)", (_TENANT, gone.hex))
        thread = _in_thread(results, lambda: reg.register_artifact(_named(replacement, "name.md"), ""))
        _require_wait(store, reg, thread, "the register")
        remover.commit()
    thread.join(10)
    assert results == [None]
    assert reg.get_owner_generation(replacement) == 3


@pytest.mark.real_substrate
def test_two_resolves_of_one_fresh_name_return_one_id(store) -> None:
    """The first resolve of a fresh name holds the name until it commits;
    a second, on another registry, waits for it and returns the row it
    created, never a second row or a duplicate-name error."""
    first = uuid4()
    reg, other = store.registry(lock_timeout_ms=30000), store.registry()
    results: list[object] = []
    with _open_transaction(store) as resolver:
        minted = resolver.execute(
            f"SELECT {_SCHEMA}.resolve_or_register(%s, %s, %s, %s)", (_TENANT, first.hex, "race.md", "h")
        ).fetchone()
        assert minted == (first.hex,)
        thread = _in_thread(results, lambda: reg.resolve_or_register("race.md", "h-late"))
        _require_wait(store, reg, thread, "the second resolve")
        resolver.commit()
    thread.join(10)
    assert results == [first]
    assert other.resolve_or_register("race.md", "h-later") == first
    assert reg.artifact_ids() == [first]


@pytest.mark.real_substrate
def test_a_resolve_after_its_name_was_removed_mints_a_new_id_above_the_tombstone(store) -> None:
    reg = store.registry()
    first = reg.resolve_or_register("again.md", "h1")
    _bump_generation(reg, first, uuid4())
    reg.remove_artifact(first)
    second = reg.resolve_or_register("again.md", "h2")
    assert second != first
    got, generation = reg.get_artifact_and_generation(second)
    assert (got.version, got.content_hash, generation) == (1, "h2", 2)


def _read_without_content(
    reg: PostgresArtifactRegistry, name: str = "first.md", artifact: UUID | None = None
) -> tuple[UUID, UUID]:
    """An artifact registered with no content, and an agent that read it."""
    from ccs.core.types import Artifact  # noqa: PLC0415

    artifact, reader = artifact or uuid4(), uuid4()
    reg.register_artifact(Artifact(id=artifact, name=name, version=1, content_hash=None), "")
    reg.set_agent_state(artifact, reader, MESIState.SHARED, trigger="first_read", tick=1)
    return artifact, reader


# A peer's call that a first content must wait for, as the coordinator's role
# sends it after the tenant and the artifact, and the content recorded once
# both have ended.
_PEERS_BEFORE_A_FIRST_CONTENT = {
    "claim": ("set_agent_state(%s, %s, 'peer', 'EXCLUSIVE', 'write', 2, false, false, false, false, true)", None),
    "commit": ("commit_cas(%s, %s, 'peer', 1, 'h-peer', 'k', NULL, NULL, false)", "h-peer"),
    "remove": ("remove_artifact(%s, %s)", None),
}


@pytest.mark.real_substrate
@pytest.mark.parametrize("peer", sorted(_PEERS_BEFORE_A_FIRST_CONTENT))
def test_a_first_content_waits_out_a_peer_in_flight_and_records_nothing_after_it(store, peer: str) -> None:
    """A claim changes an agent's row and not the artifact's, so a first
    content that did not wait for the artifact's anchor would not see one in
    flight, and would record bytes an edit may already be replacing."""
    call, recorded = _PEERS_BEFORE_A_FIRST_CONTENT[peer]
    reg = store.registry(lock_timeout_ms=30000)
    artifact, reader = _read_without_content(reg)
    results: list[object] = []
    with _open_transaction(store) as other:
        other.execute(f"SELECT {_SCHEMA}.{call}", (_TENANT, artifact.hex))
        thread = _in_thread(
            results, lambda: reg.record_first_content(artifact, reader=reader, content_hash="h-read")
        )
        _require_wait(store, reg, thread, "the first content")
        other.commit()
    thread.join(10)
    assert results == [False]
    left = reg.get_artifact(artifact)
    assert (left and left.content_hash) == recorded


@pytest.mark.real_substrate
def test_a_first_content_is_decided_and_written_inside_the_tenant(store) -> None:
    """Another tenant's grants on the same id, and its removals of the same
    name, change nothing here, and its row takes no content from here."""
    mine, theirs = store.registry(), store.registry(_OTHER_TENANT)
    removed = theirs.resolve_or_register("removed-there.md", "")
    _bump_generation(theirs, removed, uuid4())
    theirs.remove_artifact(removed)
    artifact, reader = _read_without_content(mine, "removed-there.md")
    assert mine.get_owner_generation(artifact) == 0
    _, their_reader = _read_without_content(theirs, "theirs.md", artifact)

    # Their row could take this hash from this reader: only the tenant refuses.
    assert mine.record_first_content(artifact, reader=their_reader, content_hash="h-read") is False
    theirs.set_agent_state(artifact, uuid4(), MESIState.EXCLUSIVE, trigger="write", tick=2)
    assert mine.record_first_content(artifact, reader=reader, content_hash="h-read") is True
    assert (mine.get_artifact(artifact).content_hash, theirs.get_artifact(artifact).content_hash) == ("h-read", None)


@pytest.mark.real_substrate
def test_what_a_forget_keeps_is_decided_inside_the_tenant(store: _Store) -> None:
    """Another tenant's row on the same id is no sign of an edit here, and its
    artifact with nothing recorded keeps no row here."""
    from ccs.core.types import Artifact  # noqa: PLC0415

    mine, theirs = store.registry(), store.registry(_OTHER_TENANT)
    unrecorded, recorded, editor = uuid4(), uuid4(), uuid4()
    for reg, content_hash in ((mine, "h0"), (theirs, "")):
        reg.register_artifact(Artifact(id=unrecorded, name="a.md", version=1, content_hash=""), "")
        reg.register_artifact(Artifact(id=recorded, name="b.md", version=1, content_hash=content_hash), "")
    for reg, agent, artifact in ((mine, editor, unrecorded), (mine, editor, recorded), (theirs, uuid4(), unrecorded)):
        reg.set_agent_state(artifact, agent, MESIState.EXCLUSIVE, trigger="write", tick=1)
        reg.set_agent_state(artifact, agent, MESIState.INVALID, trigger="write", tick=2)

    assert mine.forget_agent(editor) == 1
    assert mine.get_agent_state(unrecorded, editor) == MESIState.INVALID
    assert mine.get_agent_state(recorded, editor) is None


@pytest.mark.real_substrate
def test_register_and_resolve_stamp_the_server_clock(store) -> None:
    """Registering and resolving set the artifact's last update from the
    server's clock, the time transfer-record eviction ages from."""
    reg = store.registry()
    with store.owner() as conn:
        (start,) = conn.execute("SELECT now()").fetchone()
    registered = uuid4()
    reg.register_artifact(_named(registered, "stamped.md"), "")
    resolved = reg.resolve_or_register("resolved.md", "h")
    with store.owner() as conn:
        (end,) = conn.execute("SELECT now()").fetchone()
        rows = conn.execute(
            f"SELECT artifact_id, updated_at FROM {_SCHEMA}.artifacts WHERE tenant_id = %s", (_TENANT,)
        ).fetchall()
    stamped = {artifact: stamp is not None and start <= stamp <= end for artifact, stamp in rows}
    assert stamped == {registered.hex: True, resolved.hex: True}


# Each registration function's NULL arms: the call, and its arguments after
# the tenant given a fresh id. Sent straight to the function on the binding's
# own connection, each must be refused before any write.
_NULL_ARMS: dict[str, tuple[str, Callable[[str], tuple]]] = {
    "register-id": ("register_artifact(%s, %s, %s, %s, %s, %s)", lambda fresh: (None, "n.md", 1, "h", None)),
    "register-name": ("register_artifact(%s, %s, %s, %s, %s, %s)", lambda fresh: (fresh, None, 1, "h", None)),
    "register-version": ("register_artifact(%s, %s, %s, %s, %s, %s)", lambda fresh: (fresh, "n.md", None, "h", None)),
    "remove-id": ("remove_artifact(%s, %s)", lambda fresh: (None,)),
    "resolve-id": ("resolve_or_register(%s, %s, %s, %s)", lambda fresh: (None, "n.md", "h")),
    "resolve-name": ("resolve_or_register(%s, %s, %s, %s)", lambda fresh: (fresh, None, "h")),
    "first-content-id": ("record_first_content(%s, %s, %s, %s)", lambda fresh: (None, "r", "h")),
    "first-content-reader": ("record_first_content(%s, %s, %s, %s)", lambda fresh: (fresh, None, "h")),
    "first-content-hash": ("record_first_content(%s, %s, %s, %s)", lambda fresh: (fresh, "r", None)),
}


@pytest.mark.real_substrate
@pytest.mark.parametrize("arm", sorted(_NULL_ARMS))
def test_a_null_registration_argument_is_refused_before_any_write(store, arm: str) -> None:
    call, arguments = _NULL_ARMS[arm]
    reg = store.registry()
    reg.register_artifact(_named(uuid4(), "live.md"), "")
    with store.owner() as conn, conn.cursor() as cur:
        before = _tenant_rows(cur, _TENANT)
    sent = pg_registry._Call(pg_registry._Kind.MUTATE, arm, f"SELECT {_SCHEMA}.{call}", (_TENANT, *arguments(uuid4().hex)))
    with pytest.raises(ValueError, match="missing comparand"):
        reg._run(sent)  # noqa: SLF001 - the arm a binding never sends, sent on its connection
    with store.owner() as conn, conn.cursor() as cur:
        assert _tenant_rows(cur, _TENANT) == before


# Writers that take an artifact's anchor and then write its rows: the state
# their agent starts in, the call as the role sends it, and the same writer
# through a registry.
_ANCHOR_WRITERS = {
    "commit": (
        MESIState.SHARED,
        "SELECT outcome FROM {sch}.commit_cas(%s, %s, %s, 1, 'h', 'k', NULL, NULL, false)",
        lambda reg, artifact, agent: _commit(reg, artifact, agent, 1),
    ),
    "grant": (
        MESIState.SHARED,
        "SELECT outcome FROM {sch}.set_agent_state(%s, %s, %s, 'EXCLUSIVE', 'write', 2, "
        "false, false, false, false, true)",
        lambda reg, artifact, agent: reg.set_agent_state(artifact, agent, MESIState.EXCLUSIVE, trigger="write", tick=2),
    ),
    "release-from-exclusive": (
        MESIState.EXCLUSIVE,
        "SELECT outcome FROM {sch}.set_agent_state(%s, %s, %s, 'INVALID', 'invalidate', 2, "
        "true, false, false, false, true)",
        lambda reg, artifact, agent: reg.set_agent_state(artifact, agent, MESIState.INVALID, trigger="invalidate", tick=2),
    ),
    "release-from-modified": (
        MESIState.MODIFIED,
        "SELECT outcome FROM {sch}.set_agent_state(%s, %s, %s, 'INVALID', 'invalidate', 2, "
        "true, false, false, false, true)",
        lambda reg, artifact, agent: reg.set_agent_state(artifact, agent, MESIState.INVALID, trigger="invalidate", tick=2),
    ),
}


def _registered_in(reg: PostgresArtifactRegistry, state: MESIState) -> tuple[UUID, UUID]:
    """A newly registered artifact and an agent holding it in ``state``."""
    artifact, agent = uuid4(), uuid4()
    reg.register_artifact(_named(artifact, "contended.md"), "")
    if state is MESIState.SHARED:
        reg.set_agent_state(artifact, agent, state, trigger="fetch", tick=1)
        return artifact, agent
    reg.set_agent_state(artifact, agent, MESIState.EXCLUSIVE, trigger="write", tick=1)
    reg.set_agent_state(artifact, agent, state, trigger="write", tick=1)
    return artifact, agent


def _remove_meets_a_held_writer(store: _Store, reg: PostgresArtifactRegistry, writer_sql: str, held) -> list:
    """A writer's transaction takes the anchor, a remove starts and waits, and
    the writer then writes the artifact's rows and commits. Returns what the
    remove answered."""
    artifact, agent = held
    results: list[object] = []
    with _open_transaction(store) as writer:
        writer.execute("SET LOCAL deadlock_timeout = '20s'")
        writer.execute(
            f"UPDATE {_SCHEMA}.anchor SET forced_writes = forced_writes WHERE tenant_id = %s AND artifact_id = %s",
            (_TENANT, artifact.hex),
        )
        thread = _in_thread(results, lambda: reg.remove_artifact(artifact))
        _require_wait(store, reg, thread, "the remove")
        writer.execute(writer_sql.format(sch=_SCHEMA), (_TENANT, artifact.hex, agent.hex))
        writer.commit()
    thread.join(10)
    return results


def _race_remove_and_writer(remover: PostgresArtifactRegistry, peer: PostgresArtifactRegistry, kind: str) -> dict:
    """One free-running round: a remove and a writer started together.
    Returns what each answered, or raised."""
    state, _, write = _ANCHOR_WRITERS[kind]
    artifact, agent = _registered_in(peer, state)
    results: dict[str, object] = {}
    start = threading.Barrier(2)

    def _go(role: str, call) -> None:
        start.wait()
        try:
            results[role] = call()
        except Exception as exc:  # noqa: BLE001 - the test inspects what was raised
            results[role] = exc

    threads = [
        threading.Thread(target=_go, args=("remove", lambda: remover.remove_artifact(artifact))),
        threading.Thread(target=_go, args=("writer", lambda: write(peer, artifact, agent))),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(15)
    return results


@pytest.mark.real_substrate
@pytest.mark.parametrize("kind", sorted(_ANCHOR_WRITERS))
def test_a_remove_racing_writers_never_deadlocks(store, kind: str) -> None:
    """A remove takes the anchor before any row, so a writer holding the
    anchor never waits on a row the remove holds: forced, with the writer
    holding the anchor while the remove waits, and then over free-running
    rounds of a remove and the writer started together."""
    reg, peer = store.registry(lock_timeout_ms=30000), store.registry(lock_timeout_ms=30000)
    state, writer_sql, _ = _ANCHOR_WRITERS[kind]
    assert _remove_meets_a_held_writer(store, reg, writer_sql, _registered_in(peer, state)) == [None]
    for round_no in range(8):
        results = _race_remove_and_writer(reg, peer, kind)
        assert results.get("remove", "unanswered") is None, (round_no, results)
        assert not isinstance(results.get("writer", CasRetryable(None, "unanswered")), CasRetryable), (round_no, results)


@pytest.mark.real_substrate
def test_registration_stays_inside_the_tenant(store) -> None:
    """One id and one name register in two tenants. Each tenant's reads find
    only its own row, and a removal in one leaves the other's row, name and id
    alone."""
    artifact = uuid4()
    mine, theirs = store.registry(), store.registry(_OTHER_TENANT)
    mine.register_artifact(_named(artifact, "shared.md"), "")
    theirs.register_artifact(_named(artifact, "shared.md", version=4), "")
    mine.remove_artifact(artifact)
    assert (mine.has_artifact(artifact), theirs.has_artifact(artifact)) == (False, True)
    assert (mine.artifact_ids(), theirs.artifact_ids()) == ([], [artifact])
    assert (mine.lookup_artifact_id_by_name("shared.md"), theirs.resolve_or_register("shared.md", "h")) == (
        None, artifact,
    )
    assert theirs.get_artifact(artifact).version == 4
    with pytest.raises(ValueError, match="cannot be registered"):
        mine.register_artifact(_named(artifact, "shared.md"), "")
    replacement = uuid4()
    mine.register_artifact(_named(replacement, "shared.md"), "")
    assert (mine.get_owner_generation(replacement), theirs.get_owner_generation(artifact)) == (1, 0)


# --- caller principals ------------------------------------------------------------


def _principal_rows(cur, tenant: str = _TENANT) -> list[tuple]:
    """Every principal row one tenant holds, read by the owner."""
    cur.execute(
        f"SELECT identity, principal, mint_nonce FROM {_SCHEMA}.caller_principals WHERE tenant_id = %s ORDER BY 1",
        (tenant,),
    )
    return cur.fetchall()


@pytest.mark.real_substrate
def test_a_principal_bound_through_one_coordinator_is_honoured_by_one_that_looked_first(store) -> None:
    """Two coordinators on one store and tenant, each on its own binding.
    Coordinator B asks first whether an identity is bound and is told it is
    not; A then claims it. B accepts A's principal for the identity and
    refuses a request naming it with no principal as absent. A B that first
    looks after the claim would read the binding either way, so B looks
    first."""
    import secrets  # noqa: PLC0415

    from ccs.adapters.claude_code.coordinator_server import PresentedCaller, caller_principal_identity  # noqa: PLC0415
    from ccs.coordinator.service import CoordinatorService  # noqa: PLC0415
    from ccs.core.exceptions import CALLER_PRINCIPAL_ABSENT_REASON, CallerPrincipalRefused  # noqa: PLC0415

    a, b = CoordinatorService(store.registry()), CoordinatorService(store.registry())
    sid = str(uuid4())
    identity = caller_principal_identity(sid)
    absent = PresentedCaller(session_id=sid, subagent_id=None, principal=None)
    assert b.is_caller_principal_bound(identity) is False

    principal = a.claim_caller_principal(identity=identity, mint_nonce=secrets.token_urlsafe(32))

    b.validate_caller_principal(identity=identity, principal=principal)
    with pytest.raises(CallerPrincipalRefused) as refused:
        absent.attributed_agent_id(b)
    assert refused.value.reason == CALLER_PRINCIPAL_ABSENT_REASON


@pytest.mark.real_substrate
def test_a_first_claim_waited_out_by_a_second_returns_the_first_pair(store) -> None:
    """A first claim holds its insert open; a second claim of the same
    identity, through a binding, waits for it to commit and returns the first
    claim's pair, never its own and never nothing. Every binding then reads
    the first principal."""
    identity = uuid4()
    loser, reader = store.registry(lock_timeout_ms=30000), store.registry()
    results: list[object] = []
    with _open_transaction(store) as winner:
        winner.execute(
            f"SELECT * FROM {_SCHEMA}.bind_caller_principal(%s, %s, %s, %s)",
            (_TENANT, identity.hex, "p-first", "n-first"),
        )
        thread = _in_thread(results, lambda: loser.bind_caller_principal(identity, "p-late", "n-late"))
        _require_wait(store, loser, thread, "the second claim")
        winner.commit()
    thread.join(10)
    assert results == [("p-first", "n-first")]
    assert reader.get_caller_principal(identity) == "p-first"


def _race_first_claims(claimants: dict[str, PostgresArtifactRegistry], identity: UUID) -> dict[str, object]:
    """One round: each binding claims ``identity`` with its own pair, all
    started together. Returns what each answered, or raised."""
    results: dict[str, object] = {}
    start = threading.Barrier(len(claimants))

    def _claim(role: str, reg: PostgresArtifactRegistry) -> None:
        start.wait()
        try:
            results[role] = reg.bind_caller_principal(identity, f"p-{role}", f"n-{role}")
        except Exception as exc:  # noqa: BLE001 - the test inspects what was raised
            results[role] = exc

    threads = [threading.Thread(target=_claim, args=item) for item in claimants.items()]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(15)
    return results


@pytest.mark.real_substrate
def test_concurrent_first_claims_through_two_bindings_bind_one_principal(store) -> None:
    """Rounds of two first claims of one identity, each through its own
    binding, started together: both return the same pair, and it is the one
    the store holds."""
    claimants = {"a": store.registry(lock_timeout_ms=30000), "b": store.registry(lock_timeout_ms=30000)}
    for round_no in range(8):
        identity = uuid4()
        results = _race_first_claims(claimants, identity)
        bound = claimants["a"].get_caller_principal(identity)
        assert bound in ("p-a", "p-b"), (round_no, results)
        winner = (bound, f"n-{bound[2:]}")
        assert results == {"a": winner, "b": winner}, (round_no, results)


# Each argument of a bind, sent as NULL: the call, and its arguments after
# the tenant given a fresh identity.
_PRINCIPAL_NULL_ARMS: dict[str, Callable[[UUID], tuple]] = {
    "identity": lambda fresh: (None, "p-secret", "n-secret"),
    "principal": lambda fresh: (fresh.hex, None, "n-secret"),
    "mint-nonce": lambda fresh: (fresh.hex, "p-secret", None),
}


@pytest.mark.real_substrate
@pytest.mark.parametrize("arm", sorted(_PRINCIPAL_NULL_ARMS))
def test_a_null_bind_argument_is_refused_and_binds_nothing(store, arm: str) -> None:
    """A bind missing its identity, principal or mint nonce raises
    ``ValueError`` and binds nothing, and the error carries neither secret.
    The principal and the nonce go through the member; the identity, which
    the member always sends, is sent straight to the function on the
    binding's own connection."""
    reg = store.registry()
    fresh = uuid4()
    arguments = _PRINCIPAL_NULL_ARMS[arm](fresh)
    if arm == "identity":
        sent = pg_registry._Call(
            pg_registry._Kind.MUTATE, None, f"SELECT * FROM {_SCHEMA}.bind_caller_principal(%s, %s, %s, %s)",
            (_TENANT, *arguments),
        )
        with pytest.raises(ValueError, match="missing comparand") as raised:
            reg._run(sent)  # noqa: SLF001 - the argument a binding never sends, sent on its connection
    else:
        with pytest.raises(ValueError, match="missing comparand") as raised:
            reg.bind_caller_principal(fresh, *arguments[1:])
    for secret in ("p-secret", "n-secret"):
        assert secret not in str(raised.value) and secret not in repr(raised.value)
    assert reg.get_caller_principal(fresh) is None
    with store.owner() as conn, conn.cursor() as cur:
        assert _principal_rows(cur) == []


@pytest.mark.real_substrate
def test_principals_stay_inside_the_tenant(store) -> None:
    """One identity bound in one tenant is unbound in another: that tenant
    reads no principal for it, binds its own, and a transfer there does not
    count it as known."""
    from ccs.coordinator.registry_protocol import TransferRequest  # noqa: PLC0415
    from ccs.core.exceptions import HANDOFF_SUCCESSOR_UNKNOWN_REASON  # noqa: PLC0415

    identity = uuid4()
    mine, theirs = store.registry(), store.registry(_OTHER_TENANT)
    assert mine.bind_caller_principal(identity, "p-mine", "n-mine") == ("p-mine", "n-mine")
    assert theirs.get_caller_principal(identity) is None
    artifact, holder = _held(store, tenant=_OTHER_TENANT)
    request = TransferRequest(giver=uuid4(), successor=identity, holders={artifact: holder})
    (refused,) = theirs.transfer_grants(request, tick=2, now_unix=1000.0)
    assert (refused.transferred, refused.reason) == (False, HANDOFF_SUCCESSOR_UNKNOWN_REASON)

    assert theirs.bind_caller_principal(identity, "p-theirs", "n-theirs") == ("p-theirs", "n-theirs")
    assert (mine.get_caller_principal(identity), theirs.get_caller_principal(identity)) == ("p-mine", "p-theirs")


# --- heartbeats, reclamation records and forgetting an agent ---------------------


@pytest.mark.real_substrate
def test_a_heartbeat_stores_the_stores_clock_whatever_tick_is_sent(store) -> None:
    """A tick far behind the store's clock, then one far ahead of it, each
    store the store's own time, read back alike through the binding and in the
    table. A stamp left ahead of the clock is replaced too, so one written
    from another clock never keeps an agent alive."""
    reg, agent = store.registry(), uuid4()

    with store.owner() as conn:
        for sent in (1_000, 4_000_000_000_000):
            before = reg.store_clock()
            reg.record_heartbeat(agent, sent)
            after = reg.store_clock()
            ((name, stamp),) = conn.execute(
                f"SELECT agent, last_tick FROM {_SCHEMA}.heartbeats WHERE tenant_id = %s", (_TENANT,)
            ).fetchall()
            assert name == agent.hex and before <= stamp <= after, sent
            assert reg.last_heartbeat_tick(agent) == stamp
            conn.execute(f"UPDATE {_SCHEMA}.heartbeats SET last_tick = last_tick + 3600")


@pytest.mark.real_substrate
def test_forget_waits_out_a_write_grant_on_a_file_it_reads_and_then_refuses(store) -> None:
    """A grant to EXCLUSIVE on a file the agent already reads is held open in
    another transaction. A forget of the agent waits for it and, once the
    grant commits, refuses with ``ForgetRefused`` and leaves the row."""
    reg = store.registry(lock_timeout_ms=30000)
    artifact, agent = uuid4(), uuid4()
    reg.register_artifact(_named(artifact, "granted.md"), "")
    reg.set_agent_state(artifact, agent, MESIState.SHARED, trigger="fetch", tick=1)
    results: list[object] = []
    with _open_transaction(store) as granter:
        (outcome,) = granter.execute(
            f"SELECT outcome FROM {_SCHEMA}.set_agent_state(%s, %s, %s, 'EXCLUSIVE', 'write', 2)",
            (_TENANT, artifact.hex, agent.hex),
        ).fetchone()
        assert outcome == "win"
        thread = _in_thread(results, lambda: reg.forget_agent(agent))
        _require_wait(store, reg, thread, "the forget")
        granter.commit()
    thread.join(10)
    assert len(results) == 1 and isinstance(results[0], ForgetRefused), results
    assert "write grant" in str(results[0])
    assert reg.get_agent_state(artifact, agent) is MESIState.EXCLUSIVE
    assert reg.granted_at_tick(agent, artifact) == stamped(reg, 2)


def _lock_waited_on(store: _Store, reg: PostgresArtifactRegistry) -> str | None:
    """What kind of lock the registry's own backend waits on right now."""
    with store.owner() as conn:
        (event,) = conn.execute(
            "SELECT wait_event FROM pg_stat_activity WHERE pid = %s AND wait_event_type = 'Lock'", (_backend_pid(reg),)
        ).fetchone() or (None,)
    return event


@pytest.mark.real_substrate
@pytest.mark.parametrize("removal", ["committed", "rolled-back"])
def test_forget_waits_for_a_notice_being_recorded_and_closes_no_cycle(store, removal: str) -> None:
    """A removal of one file is open, a notice about that file waits it out
    while it holds the agent's notice lock, and the agent, which reads another
    file, is forgotten meanwhile. The forget waits for the notice lock, and
    nothing it holds is wanted by the other two, so all three finish: the
    notice is refused for a removed file, or lands and goes with the agent."""
    forgetter, recorder = store.registry(lock_timeout_ms=30000), store.registry(lock_timeout_ms=30000)
    read, noticed, agent = uuid4(), uuid4(), uuid4()
    for artifact in (read, noticed):
        forgetter.register_artifact(_named(artifact, f"{artifact.hex}.md"), "")
    forgetter.set_agent_state(read, agent, MESIState.SHARED, trigger="fetch", tick=1)
    recorded: list[object] = []
    forgotten: list[object] = []
    with _open_transaction(store) as remover:
        remover.execute(f"SELECT {_SCHEMA}.remove_artifact(%s, %s)", (_TENANT, noticed.hex))
        recording = _in_thread(recorded, lambda: recorder.record_preemption_notice(
            victim_agent_id=agent, artifact_id=noticed, preempter_agent_id=uuid4(), preempted_at_unix_ts=1.0
        ))
        _require_wait(store, recorder, recording, "the notice")
        forgetting = _in_thread(forgotten, lambda: forgetter.forget_agent(agent))
        _require_wait(store, forgetter, forgetting, "the forget")
        assert _lock_waited_on(store, forgetter) == "advisory"
        if removal == "committed":
            remover.commit()
        else:
            remover.rollback()
        recording.join(10)
        forgetting.join(10)

    assert forgotten == [1]
    assert [type(answer) for answer in recorded] == [KeyError if removal == "committed" else type(None)]
    assert forgetter.pop_pending_notices(agent) == []
    assert forgetter.get_agent_state(read, agent) is None


# Each liveness function's NULL arms: the call, and its arguments after the
# tenant given the seeded artifact and agent. Sent straight to the function on
# the binding's own connection, each must be refused before any write.
_LIVENESS_NULL_ARMS: dict[str, tuple[str, Callable[[str, str], tuple]]] = {
    "heartbeat-agent": ("record_heartbeat(%s, %s, %s)", lambda artifact, agent: (None, 9)),
    "heartbeat-tick": ("record_heartbeat(%s, %s, %s)", lambda artifact, agent: (agent, None)),
    "reclamation-artifact": (
        "record_last_reclamation(%s, %s, %s, %s, %s)",
        lambda artifact, agent: (None, agent, "reclaim_heartbeat", 9),
    ),
    "reclamation-agent": (
        "record_last_reclamation(%s, %s, %s, %s, %s)",
        lambda artifact, agent: (artifact, None, "reclaim_heartbeat", 9),
    ),
    "forget-agent": ("forget_agent(%s, %s)", lambda artifact, agent: (None,)),
}


@pytest.mark.real_substrate
@pytest.mark.parametrize("arm", sorted(_LIVENESS_NULL_ARMS))
def test_a_null_liveness_argument_is_refused_before_any_write(store, arm: str) -> None:
    call, arguments = _LIVENESS_NULL_ARMS[arm]
    reg = store.registry()
    artifact, agent = uuid4(), uuid4()
    reg.register_artifact(_named(artifact, "live.md"), "")
    reg.set_agent_state(artifact, agent, MESIState.SHARED, trigger="fetch", tick=1)
    reg.record_heartbeat(agent, 5)
    with store.owner() as conn, conn.cursor() as cur:
        before = _tenant_rows(cur, _TENANT)
    sent = pg_registry._Call(
        pg_registry._Kind.MUTATE, arm, f"SELECT {_SCHEMA}.{call}", (_TENANT, *arguments(artifact.hex, agent.hex))
    )
    with pytest.raises(ValueError, match="missing comparand"):
        reg._run(sent)  # noqa: SLF001 - the arm a binding never sends, sent on its connection
    with store.owner() as conn, conn.cursor() as cur:
        assert _tenant_rows(cur, _TENANT) == before


# --- preemption notices ------------------------------------------------------------


def _notify(reg: PostgresArtifactRegistry, victim: UUID, artifact: UUID, preempted: tuple[UUID, float]) -> None:
    """Queue a notice for ``victim`` on the artifact: who preempted it, when."""
    preempter, at = preempted
    reg.record_preemption_notice(
        victim_agent_id=victim, artifact_id=artifact, preempter_agent_id=preempter, preempted_at_unix_ts=at
    )


def _notices(cur, tenant: str = _TENANT) -> list[tuple]:
    """Every notice the tenant has queued: agent, artifact, preempter, time."""
    cur.execute(
        f"SELECT agent, artifact_id, preempter, preempted_at FROM {_SCHEMA}.pending_notices "
        "WHERE tenant_id = %s ORDER BY agent, artifact_id",
        (tenant,),
    )
    return cur.fetchall()


def _hold_notices(conn, agent: UUID) -> None:
    """Lock the rows of every notice queued for ``agent`` in the owner's open
    transaction, so a pop that has read them waits to delete them."""
    conn.execute(
        f"SELECT 1 FROM {_SCHEMA}.pending_notices WHERE tenant_id = %s AND agent = %s FOR UPDATE",
        (_TENANT, agent.hex),
    )


def _pops_behind_held_notices(store: _Store, victim: UUID, pop: Callable[[PostgresArtifactRegistry], object]) -> list:
    """Two bindings each run ``pop`` for ``victim`` while an owner transaction
    holds the victim's notice rows, each required to wait, and then the rows
    are freed. Returns what each pop answered, in the order they started."""
    pops = [store.registry(lock_timeout_ms=30000), store.registry(lock_timeout_ms=30000)]
    results: list[list] = [[], []]
    threads = []
    with _open_transaction(store) as holder:
        _hold_notices(holder, victim)
        for number, reg in enumerate(pops):
            threads.append(_in_thread(results[number], lambda reg=reg: pop(reg)))
            _require_wait(store, reg, threads[-1], f"pop {number}")
        holder.commit()
    for thread in threads:
        thread.join(10)
    return [answers[0] for answers in results]


@pytest.mark.real_substrate
def test_a_notice_for_an_unknown_artifact_raises_key_error_where_sqlite_raises_integrity_error(
    store, tmp_path: Path
) -> None:
    """Declared divergence. A notice for an artifact the store does not hold
    raises ``KeyError`` and queues nothing; the SQLite registry refuses the
    same notice through its foreign key with ``sqlite3.IntegrityError``."""
    import sqlite3  # noqa: PLC0415 - only this test compares the two backends

    from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry  # noqa: PLC0415

    unknown, victim, preempter = uuid4(), uuid4(), uuid4()
    with pytest.raises(KeyError):
        _notify(store.registry(), victim, unknown, (preempter, 1.5))
    with store.owner() as conn, conn.cursor() as cur:
        assert _notices(cur) == []

    with SqliteArtifactRegistry(tmp_path / "divergence.db") as sqlite_registry:
        with pytest.raises(sqlite3.IntegrityError):
            _notify(sqlite_registry, victim, unknown, (preempter, 1.5))


@pytest.mark.real_substrate
def test_capped_pops_through_two_bindings_consume_disjoint_notices(store) -> None:
    """An agent has four queued notices. Two bindings each pop the agent's
    notices capped at two while another transaction holds the notice rows:
    the first reads all four and waits on the rows, the second waits behind
    it. Once the rows are free, the two consume four distinct notices between
    them, so neither delivers one the other consumed, and none is left."""
    reg, victim, preempter = store.registry(), uuid4(), uuid4()
    for number in range(4):
        artifact = uuid4()
        reg.register_artifact(_named(artifact, f"queued{number}.md"), "")
        _notify(reg, victim, artifact, (preempter, 10.0 + number))

    answers = _pops_behind_held_notices(store, victim, lambda pop: pop.pop_pending_notices(victim, consume_limit=2))

    assert all(isinstance(answer, list) for answer in answers), answers
    consumed = [notice for answer in answers for notice in answer[:2]]
    assert len(consumed) == 4 and len(set(consumed)) == 4, answers
    assert reg.pop_pending_notices(victim) == []


@pytest.mark.real_substrate
def test_two_bindings_popping_one_notice_deliver_it_once(store) -> None:
    """One queued notice. Two bindings pop it while another transaction holds
    its row, each waiting. Once the row is free, one returns the notice and
    the other ``None``, and nothing is left queued."""
    reg, artifact, victim, preempter = store.registry(), uuid4(), uuid4(), uuid4()
    reg.register_artifact(_named(artifact, "single.md"), "")
    _notify(reg, victim, artifact, (preempter, 10.5))

    answers = _pops_behind_held_notices(store, victim, lambda pop: pop.pop_preemption_notice(victim, artifact))

    assert sorted(answers, key=lambda answer: answer is not None) == [None, (preempter, 10.5)], answers
    assert reg.peek_preemption_notice(victim, artifact) is None


@pytest.mark.real_substrate
def test_a_notice_recorded_while_its_artifact_is_removed_raises_key_error_and_none_survives(store) -> None:
    """A remove of the artifact is held open after it deleted the artifact's
    row, and with it a notice already queued there. A notice for another
    agent, recorded meanwhile, waits on that row; once the remove commits it
    raises ``KeyError``, and no notice on the artifact survives."""
    reg = store.registry(lock_timeout_ms=30000)
    artifact, queued, racing = uuid4(), uuid4(), uuid4()
    reg.register_artifact(_named(artifact, "removed.md"), "")
    _notify(reg, queued, artifact, (uuid4(), 5.5))
    results: list[object] = []
    with _open_transaction(store) as remover:
        remover.execute(f"SELECT {_SCHEMA}.remove_artifact(%s, %s)", (_TENANT, artifact.hex))
        thread = _in_thread(results, lambda: _notify(reg, racing, artifact, (uuid4(), 6.5)))
        verdict = _wait_or_return(store.dsn, _backend_pid(reg), thread, time.monotonic() + 10)
        remover.commit()
    thread.join(10)

    with store.owner() as conn, conn.cursor() as cur:
        assert _notices(cur) == []
    # The three verdicts: waited passes; returned (refuted) and neither
    # (inconclusive) fail.
    assert verdict == "waited", f"the record {verdict} while the remove held the artifact's row"
    assert len(results) == 1 and isinstance(results[0], KeyError), results


# Each notice function's NULL arms: the call, and its arguments after the
# tenant given the seeded artifact and agent. Sent straight to the function on
# the binding's own connection, each must be refused before any write.
_NOTICE_NULL_ARMS: dict[str, tuple[str, Callable[[str, str], tuple]]] = {
    "record-agent": (
        "record_preemption_notice(%s, %s, %s, %s, %s)",
        lambda artifact, agent: (None, artifact, agent, 9.5),
    ),
    "record-artifact": (
        "record_preemption_notice(%s, %s, %s, %s, %s)",
        lambda artifact, agent: (agent, None, agent, 9.5),
    ),
    "record-preempter": (
        "record_preemption_notice(%s, %s, %s, %s, %s)",
        lambda artifact, agent: (agent, artifact, None, 9.5),
    ),
    "record-time": (
        "record_preemption_notice(%s, %s, %s, %s, %s)",
        lambda artifact, agent: (agent, artifact, agent, None),
    ),
    "pop-agent": ("pop_preemption_notice(%s, %s, %s)", lambda artifact, agent: (None, artifact)),
    "pop-artifact": ("pop_preemption_notice(%s, %s, %s)", lambda artifact, agent: (agent, None)),
    "pop-pending-agent": ("pop_pending_notices(%s, %s, %s)", lambda artifact, agent: (None, 1)),
    "evict-cutoff": ("evict_stale_notices(%s, %s)", lambda artifact, agent: (None,)),
}


@pytest.mark.real_substrate
@pytest.mark.parametrize("arm", sorted(_NOTICE_NULL_ARMS))
def test_a_null_notice_argument_is_refused_before_any_write(store, arm: str) -> None:
    call, arguments = _NOTICE_NULL_ARMS[arm]
    reg = store.registry()
    artifact, agent = uuid4(), uuid4()
    reg.register_artifact(_named(artifact, "noticed.md"), "")
    _notify(reg, agent, artifact, (agent, 5.5))
    with store.owner() as conn, conn.cursor() as cur:
        before = _tenant_rows(cur, _TENANT)
    sent = pg_registry._Call(
        pg_registry._Kind.MUTATE, arm, f"SELECT {_SCHEMA}.{call}", (_TENANT, *arguments(artifact.hex, agent.hex))
    )
    with pytest.raises(ValueError, match="missing comparand"):
        reg._run(sent)  # noqa: SLF001 - the arm a binding never sends, sent on its connection
    with store.owner() as conn, conn.cursor() as cur:
        assert _tenant_rows(cur, _TENANT) == before


# --- foreign-write detection --------------------------------------------------------

_HASH_A, _HASH_B = "a" * 64, "b" * 64


@pytest.mark.real_substrate
def test_two_handles_on_one_tenant_keep_a_run_each_and_closing_one_writes_nothing(store) -> None:
    """Each handle mints its own run id, so two coordinators ticking on one
    tenant leave two runs, each listed through either handle, and a run keeps
    the most artifacts any of its ticks covered. Closing a run writes
    nothing; the handle's next tick opens a third run."""
    first, second = store.registry(), store.registry()
    first.record_detection_tick(100.0, covered_count=3)
    first.record_detection_tick(105.0, covered_count=2)
    second.record_detection_tick(200.0)

    runs = first.detection_runs()
    assert second.detection_runs() == runs
    assert [(run.first_tick_unix, run.last_tick_unix, run.tick_count, run.covered_count) for run in runs] == [
        (100.0, 105.0, 2, 3),
        (200.0, 200.0, 1, 0),
    ]
    assert runs[0].run_id != runs[1].run_id

    with store.owner() as conn, conn.cursor() as cur:
        before = _tenant_rows(cur, _TENANT)
    first.close_detection_run()
    with store.owner() as conn, conn.cursor() as cur:
        assert _tenant_rows(cur, _TENANT) == before

    first.record_detection_tick(300.0)
    after = first.detection_runs()
    assert after[:2] == runs and len(after) == 3
    assert after[2].run_id not in {run.run_id for run in runs}
    assert (after[2].first_tick_unix, after[2].tick_count) == (300.0, 1)


@pytest.mark.real_substrate
def test_a_handle_for_another_tenant_sees_none_of_this_tenants_detection_records(store) -> None:
    """A handle for another tenant reads no run, note, count or edge of this
    tenant's. The same artifact and content count again there, and clearing
    its edge there leaves this tenant's edge and records as they were."""
    mine, theirs, artifact = store.registry(), store.registry(_OTHER_TENANT), uuid4()
    mine.record_detection_tick(100.0)
    mine.record_detection_uncoverable("no_work_tree", 101.0)
    assert mine.record_foreign_write(artifact, "foreign", _HASH_A) is True

    assert theirs.detection_runs() == []
    assert theirs.detection_uncoverable() == []
    assert theirs.foreign_write_totals() == {}
    assert theirs.artifacts_with_detection_edge() == set()

    assert theirs.record_foreign_write(artifact, "foreign", _HASH_A) is True
    theirs.clear_detection_edges([artifact])
    assert mine.foreign_write_totals() == {artifact: {"foreign": 1}}
    assert mine.artifacts_with_detection_edge() == {artifact}
    assert [run.first_tick_unix for run in mine.detection_runs()] == [100.0]
    assert [note.reason for note in mine.detection_uncoverable()] == ["no_work_tree"]


@pytest.mark.real_substrate
def test_clearing_edges_rearms_only_the_named_artifacts_and_never_changes_a_count(store) -> None:
    """Clearing no artifact writes nothing. Clearing one drops its edge alone
    and leaves every count, so the same content counts again there and is
    still suppressed on the artifact left armed."""
    reg, cleared, kept = store.registry(), uuid4(), uuid4()
    reg.record_foreign_write(cleared, "foreign", _HASH_A)
    reg.record_foreign_write(kept, "mediated", _HASH_B)
    with store.owner() as conn, conn.cursor() as cur:
        before = _tenant_rows(cur, _TENANT)

    reg.clear_detection_edges([])
    with store.owner() as conn, conn.cursor() as cur:
        assert _tenant_rows(cur, _TENANT) == before

    reg.clear_detection_edges([cleared])
    assert reg.artifacts_with_detection_edge() == {kept}
    assert reg.foreign_write_totals() == {cleared: {"foreign": 1}, kept: {"mediated": 1}}
    assert reg.record_foreign_write(cleared, "foreign", _HASH_A) is True
    assert reg.record_foreign_write(kept, "mediated", _HASH_B) is False
    assert reg.foreign_write_totals() == {cleared: {"foreign": 2}, kept: {"mediated": 1}}


@pytest.mark.real_substrate
def test_foreign_write_records_survive_the_removal_of_their_artifact(store) -> None:
    """Removing an artifact leaves its count and its edge, so its unchanged
    content is still suppressed, and leaves the detector's runs."""
    reg, artifact = store.registry(), uuid4()
    reg.register_artifact(_named(artifact, "detected.md"), "")
    reg.record_foreign_write(artifact, "foreign", _HASH_A)
    reg.record_detection_tick(100.0)

    reg.remove_artifact(artifact)

    assert not reg.has_artifact(artifact)
    assert reg.foreign_write_totals() == {artifact: {"foreign": 1}}
    assert reg.artifacts_with_detection_edge() == {artifact}
    assert reg.record_foreign_write(artifact, "foreign", _HASH_A) is False
    assert [run.tick_count for run in reg.detection_runs()] == [1]


# Each detection function's NULL arms: the call, and its arguments after the
# tenant given the artifact counted and the handle's run id. Sent straight to
# the function on the binding's own connection, each must be refused as a
# missing comparand before any write, not left to a column's NOT NULL, which
# refuses with an untyped binding error.
_RECORD_FOREIGN_WRITE = "record_foreign_write(%s, %s, %s, %s)"
_RECORD_TICK = "record_detection_tick(%s, %s, %s, %s)"
_RECORD_UNCOVERABLE = "record_detection_uncoverable(%s, %s, %s, %s)"
_DETECTION_NULL_ARMS: dict[str, tuple[str, Callable[[str, str], tuple]]] = {
    "foreign-write-artifact": (_RECORD_FOREIGN_WRITE, lambda artifact, run: (None, "foreign", _HASH_B)),
    "foreign-write-outcome": (_RECORD_FOREIGN_WRITE, lambda artifact, run: (artifact, None, _HASH_B)),
    "foreign-write-hash": (_RECORD_FOREIGN_WRITE, lambda artifact, run: (artifact, "foreign", None)),
    "tick-run": (_RECORD_TICK, lambda artifact, run: (None, 9.5, 1)),
    "tick-time": (_RECORD_TICK, lambda artifact, run: (run, None, 1)),
    "tick-covered": (_RECORD_TICK, lambda artifact, run: (run, 9.5, None)),
    "uncoverable-run": (_RECORD_UNCOVERABLE, lambda artifact, run: (None, "r", 9.5)),
    "uncoverable-reason": (_RECORD_UNCOVERABLE, lambda artifact, run: (run, None, 9.5)),
    "uncoverable-time": (_RECORD_UNCOVERABLE, lambda artifact, run: (run, "r", None)),
    "clear-artifacts": ("clear_detection_edges(%s, %s)", lambda artifact, run: (None,)),
}


@pytest.mark.real_substrate
@pytest.mark.parametrize("arm", sorted(_DETECTION_NULL_ARMS))
def test_a_null_detection_argument_is_refused_before_any_write(store, arm: str) -> None:
    call, arguments = _DETECTION_NULL_ARMS[arm]
    reg, artifact = store.registry(), uuid4()
    reg.record_foreign_write(artifact, "foreign", _HASH_A)
    reg.record_detection_tick(5.5)
    reg.record_detection_uncoverable("r0", 5.5)
    with store.owner() as conn, conn.cursor() as cur:
        before = _tenant_rows(cur, _TENANT)
    run = reg._detection_run_id  # noqa: SLF001 - the arm writes on this handle's own run
    sent = pg_registry._Call(
        pg_registry._Kind.MUTATE, arm, f"SELECT {_SCHEMA}.{call}", (_TENANT, *arguments(artifact.hex, run))
    )
    with pytest.raises(ValueError, match="missing comparand"):
        reg._run(sent)  # noqa: SLF001 - the arm a binding never sends, sent on its connection
    with store.owner() as conn, conn.cursor() as cur:
        assert _tenant_rows(cur, _TENANT) == before


# --- conflict counters --------------------------------------------------------------


def _recorded(reg: PostgresArtifactRegistry) -> list[tuple[UUID, UUID, str]]:
    """Every conflict callback ``reg`` fires from now on, in order."""
    fired: list[tuple[UUID, UUID, str]] = []
    reg.conflict_callbacks.append(lambda *event: fired.append(event))
    return fired


def _raising(error: BaseException) -> Callable[[UUID, UUID, str], None]:
    def callback(artifact_id: UUID, agent_id: UUID, reason: str) -> None:
        raise error

    return callback


@pytest.mark.real_substrate
def test_each_commit_cas_refusal_moves_only_its_own_cell_by_one(store) -> None:
    """A version behind, another agent's write grant and a superseded claim
    each count once under their own artifact, committer and reason, leave
    every other cell as it was, and fire the callbacks once each."""
    behind, held, fenced, committer, holder = uuid4(), uuid4(), uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, behind, version=2)
        _seed(cur, held)
        _seed_state(cur, held, holder, {"state": "EXCLUSIVE", "read_generation": 0})
        _seed(cur, fenced, owner_generation=1)
        _seed_state(cur, fenced, committer, {"state": "INVALID", "read_generation": 0})
    reg = store.registry()
    fired = _recorded(reg)
    expected: dict[tuple[UUID, UUID, str], int] = {}
    for artifact, reason in ((behind, "version_mismatch"), (held, "other_holder"), (fenced, "stale_read_generation")):
        assert _commit(reg, artifact, committer, 1).reason == reason
        expected[(artifact, committer, reason)] = 1
        assert reg.conflict_outcome_totals() == expected
    assert fired == list(expected)


@pytest.mark.real_substrate
def test_a_refused_basis_commit_counts_and_a_moved_basis_counts_nothing(store) -> None:
    """A basis commit whose basis held is decided by ``commit_cas``, so its
    refusal counts and fires as ``commit_cas``'s does; one whose basis moved
    answers before ``commit_cas`` is reached and counts nothing, though the
    target is held by another agent."""
    from ccs.coordinator.registry_protocol import BasisMoved  # noqa: PLC0415

    target, member, holder, committer = uuid4(), uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, target)
        _seed(cur, member, version=3)
        _seed_state(cur, target, holder, {"state": "MODIFIED", "read_generation": 0})
    reg = store.registry()
    fired = _recorded(reg)

    assert _basis_commit(reg, {member: 2}, target, committer, 1) == BasisMoved(moved={member: 3})
    assert reg.conflict_outcome_totals() == {}
    assert fired == []

    assert _basis_commit(reg, {member: 3}, target, committer, 1).reason == "other_holder"
    assert reg.conflict_outcome_totals() == {(target, committer, "other_holder"): 1}
    assert fired == [(target, committer, "other_holder")]


@pytest.mark.real_substrate
def test_commit_all_counts_each_refused_member_once_when_the_batch_refuses(store) -> None:
    """A batch refused for two members counts each once under its own reason
    and fires for each, and the member that would have won counts nothing."""
    from ccs.core.types import MultiCommitConflict  # noqa: PLC0415

    x, y, z = _sorted_ids(3)
    agent, holder = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, x, version=2)
        _seed(cur, y)
        _seed(cur, z)
        _seed_state(cur, z, holder, {"state": "EXCLUSIVE", "read_generation": 0})
    reg = store.registry()
    fired = _recorded(reg)

    result = reg.commit_all(agent, {x: _entry(1), y: _entry(1), z: _entry(1)})

    assert isinstance(result, MultiCommitConflict)
    expected = {(x, agent, "version_mismatch"): 1, (z, agent, "other_holder"): 1}
    assert reg.conflict_outcome_totals() == expected
    assert sorted(fired) == sorted(expected)


@pytest.mark.real_substrate
def test_a_refused_member_then_a_corrupt_one_answers_corruption_and_counts_nothing(store) -> None:
    """A batch whose first member in binary order is refused for another
    agent's write grant and whose second is corrupt answers corruption, and
    no count moves: a refused member is counted only when the batch refuses."""
    from ccs.core.types import CasCorruption  # noqa: PLC0415

    x, y = _sorted_ids(2)
    agent, holder = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, x)
        _seed_state(cur, x, holder, {"state": "EXCLUSIVE", "read_generation": 0})
        _seed(cur, y)
    reg = store.registry()
    fired = _recorded(reg)

    assert reg.commit_all(agent, {x: _entry(1), y: _entry(9)}) == CasCorruption(1)

    assert reg.conflict_outcome_totals() == {}
    assert fired == []


@pytest.mark.real_substrate
def test_a_win_a_corruption_and_a_refused_grant_count_nothing_and_fire_nothing(store) -> None:
    """Only a commit's refusal counts: a won commit, a corrupt one and a
    grant the one-writer index refuses leave the counters empty."""
    from ccs.core.exceptions import OtherHolder  # noqa: PLC0415
    from ccs.core.types import CasCorruption  # noqa: PLC0415

    artifact, agent, holder = uuid4(), uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
    reg = store.registry()
    fired = _recorded(reg)

    won, _ = _commit(reg, artifact, agent, 1)
    assert won.version == 2
    assert _commit(reg, artifact, agent, 9) == CasCorruption(2)
    reg.set_agent_state(artifact, holder, MESIState.EXCLUSIVE, trigger="write", tick=1)
    with pytest.raises(OtherHolder):
        reg.set_agent_state(artifact, agent, MESIState.EXCLUSIVE, trigger="write", tick=2)

    assert reg.conflict_outcome_totals() == {}
    assert fired == []


@pytest.mark.real_substrate
def test_every_handle_on_the_tenant_reads_the_same_totals_and_they_survive_close_and_reopen(store) -> None:
    """Counts are the store's, not a handle's: two handles each counting a
    refusal both read the sum, and so does a handle opened after both closed."""
    artifact, agent = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact, version=2)
    first, second = store.registry(), store.registry()
    _commit(first, artifact, agent, 1)
    _commit(second, artifact, agent, 1)

    expected = {(artifact, agent, "version_mismatch"): 2}
    assert first.conflict_outcome_totals() == expected
    assert second.conflict_outcome_totals() == expected
    first.close()
    second.close()
    assert store.registry().conflict_outcome_totals() == expected


@pytest.mark.real_substrate
def test_a_refusal_under_one_tenant_is_invisible_to_another_tenants_handle(store) -> None:
    """The same artifact and agent refused in two tenants count apart, and
    neither tenant's handle reads the other's counts."""
    artifact, agent = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact, version=2)
        _seed(cur, artifact, tenant=_OTHER_TENANT, version=2)
    mine, theirs = store.registry(), store.registry(_OTHER_TENANT)

    _commit(mine, artifact, agent, 1)
    assert theirs.conflict_outcome_totals() == {}
    _commit(theirs, artifact, agent, 1)
    _commit(theirs, artifact, agent, 1)

    assert mine.conflict_outcome_totals() == {(artifact, agent, "version_mismatch"): 1}
    assert theirs.conflict_outcome_totals() == {(artifact, agent, "version_mismatch"): 2}


@pytest.mark.real_substrate
def test_conflict_counts_survive_the_removal_of_their_artifact(store) -> None:
    reg, artifact, agent = store.registry(), uuid4(), uuid4()
    reg.register_artifact(_named(artifact, "counted.md", version=2), "")
    _commit(reg, artifact, agent, 1)

    reg.remove_artifact(artifact)

    assert not reg.has_artifact(artifact)
    assert reg.conflict_outcome_totals() == {(artifact, agent, "version_mismatch"): 1}


def _held_for_counting(store: _Store) -> tuple[UUID, UUID]:
    """An artifact another agent holds for writing, so any commit of it by a
    fresh committer, alone, under a basis or in a batch, is refused, and that
    committer."""
    artifact, holder = uuid4(), uuid4()
    with store.owner() as conn, conn.cursor() as cur:
        _seed(cur, artifact)
        _seed_state(cur, artifact, holder, {"state": "EXCLUSIVE", "read_generation": 0})
    return artifact, uuid4()


_REFUSED_COMMITS: dict[str, Callable[[PostgresArtifactRegistry, UUID, UUID], object]] = {
    "commit_cas": lambda reg, artifact, agent: _commit(reg, artifact, agent, 1),
    "commit_cas_if_basis": lambda reg, artifact, agent: _basis_commit(reg, {}, artifact, agent, 1),
    "commit_all": lambda reg, artifact, agent: reg.commit_all(agent, {artifact: _entry(1)}),
}


@pytest.mark.real_substrate
def test_a_callback_raising_an_exception_is_logged_and_changes_no_refusal(store, caplog) -> None:
    """A callback that raises an ``Exception`` is logged and passed over:
    each refusing member still returns its refusal, every later callback
    still fires, and every count lands."""
    from ccs.core.types import ConflictDetail, MultiCommitConflict  # noqa: PLC0415

    artifact, agent = _held_for_counting(store)
    reg = store.registry()
    reg.conflict_callbacks.append(_raising(RuntimeError("observer crashed")))
    fired = _recorded(reg)

    results = [refuse(reg, artifact, agent) for refuse in _REFUSED_COMMITS.values()]

    assert [type(result) for result in results] == [ConflictDetail, ConflictDetail, MultiCommitConflict]
    assert fired == [(artifact, agent, "other_holder")] * 3
    assert reg.conflict_outcome_totals() == {(artifact, agent, "other_holder"): 3}
    raised = [record for record in caplog.records if record.exc_info and "observer crashed" in str(record.exc_info[1])]
    assert len(raised) == 3


@pytest.mark.real_substrate
@pytest.mark.parametrize("member", sorted(_REFUSED_COMMITS))
def test_a_base_exception_from_a_callback_propagates_with_the_count_already_durable(store, member: str) -> None:
    """The refusal and its count commit before any callback fires, so a
    callback's ``BaseException`` propagates with the count already in the
    store, and the handle keeps working."""
    artifact, agent = _held_for_counting(store)
    reg = store.registry()
    reg.conflict_callbacks.append(_raising(SystemExit("observer")))

    with pytest.raises(SystemExit):
        _REFUSED_COMMITS[member](reg, artifact, agent)

    reg.conflict_callbacks.clear()
    assert reg.conflict_outcome_totals() == {(artifact, agent, "other_holder"): 1}
    assert store.registry().conflict_outcome_totals() == {(artifact, agent, "other_holder"): 1}


@dataclass
class _AnswerLost:
    """Stands in for a binding's connection for one statement: the statement
    runs, and commits, on the real connection, whose answer is then lost with
    the link, as when the network drops after the server committed."""

    real: object
    error: type[Exception]
    closed: bool = False
    description = True

    def cursor(self) -> _AnswerLost:
        return self

    def __enter__(self) -> _AnswerLost:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, sql: str, params: tuple) -> None:
        with self.real.cursor() as cur:
            cur.execute(sql, params)
        self.real.close()
        self.closed = True

    def fetchall(self) -> list:
        raise self.error("the server closed the connection before its answer arrived")


@pytest.mark.real_substrate
def test_a_refusal_whose_answer_is_lost_is_counted_twice_and_told_once(store) -> None:
    """Declared divergence: the refusal and its count landed in the store, but
    the answer never arrived. The store cannot tell this from a commit that never
    reached it, so the commit is sent again, refused and counted again, and the
    callback fires for the refusal this process saw."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    artifact, agent = _held_for_counting(store)
    reg = store.registry()
    fired = _recorded(reg)
    reg._conn = _AnswerLost(reg._conn, psycopg.OperationalError)  # noqa: SLF001 - the fault lands after the call

    assert _commit(reg, artifact, agent, 1).reason == "other_holder"

    assert fired == [(artifact, agent, "other_holder")]
    assert reg.conflict_outcome_totals() == {(artifact, agent, "other_holder"): 2}


# --- extended reads, the status snapshot and close ------------------------------------


def _status_rows(reg: PostgresArtifactRegistry, name: str) -> dict[str, UUID]:
    """Through ``reg``: an artifact a writer holds for writing; a second one
    carrying a transfer record and a reader's row with a reclaim slot;
    heartbeats for the writer and for an agent with no row."""
    from ccs.coordinator.registry_protocol import TransferRequest  # noqa: PLC0415

    held, handed = uuid4(), uuid4()
    writer, reader, handing, idle = uuid4(), uuid4(), uuid4(), uuid4()
    reg.register_artifact(_named(held, f"{name}/held.md"), "")
    reg.register_artifact(_named(handed, f"{name}/handed.md"), "")
    reg.set_agent_state(held, writer, MESIState.EXCLUSIVE, trigger="write", tick=5)
    reg.set_agent_state(handed, reader, MESIState.SHARED, trigger="fetch", tick=6)
    reg.record_last_reclamation(reader, handed, "reclaim_heartbeat", 7)
    reg.set_agent_state(handed, handing, MESIState.SHARED, trigger="fetch", tick=1)
    handoff = TransferRequest(giver=uuid4(), successor=uuid4(), holders={handed: handing}, successor_known=True)
    reg.transfer_grants(handoff, tick=2, now_unix=1000.0)
    reg.record_heartbeat(writer, 11)
    reg.record_heartbeat(idle, 13)
    return {"held": held, "handed": handed, "writer": writer, "reader": reader, "handing": handing, "idle": idle}


@pytest.mark.real_substrate
def test_a_status_snapshot_is_one_statement_whatever_its_flags_and_scope(store, monkeypatch) -> None:
    """Every flag combination, unscoped, scoped to named agents and scoped to
    none, sends exactly one statement, where the shipped registries read
    their parts under one lock hold."""
    reg = store.registry()
    rows = _status_rows(reg, "counted")
    sent: list[object] = []
    send = reg._run  # noqa: SLF001 - the probe counts the statements the member sends
    monkeypatch.setattr(reg, "_run", lambda call: sent.append(call) or send(call))

    for transfers, reclamations, grant_detail in product((False, True), repeat=3):
        for scope in (None, [rows["writer"]], ()):
            sent.clear()
            answer = reg.status_snapshot(
                agent_ids=scope,
                include_transfers=transfers,
                include_reclamations=reclamations,
                include_grant_detail=grant_detail,
            )
            assert len(sent) == 1, (transfers, reclamations, grant_detail, scope)
            assert rows["held"] in answer[0]


@pytest.mark.real_substrate
def test_a_status_snapshot_reads_only_its_own_tenant(store) -> None:
    """Unscoped with every flag set, a handle for another tenant, holding an
    artifact under the id of one of this tenant's, reads its own rows and
    none of this tenant's artifacts, agents, transfer records, reclaim slots,
    grant ticks or heartbeat ticks. Every part of the statement names the
    tenant itself: the heartbeat part lists agents that have no state row, so
    it cannot take its tenant from a join on the agent rows."""
    every_part = {"include_transfers": True, "include_reclamations": True, "include_grant_detail": True}
    mine = _status_rows(store.registry(), "mine")
    _, _, own_transfers, own_reclaims, (own_granted, own_heartbeats) = store.registry().status_snapshot(**every_part)
    assert own_transfers and own_reclaims and own_granted and set(own_heartbeats) == {mine["writer"], mine["idle"]}
    theirs, shared, their_agent = store.registry(_OTHER_TENANT), mine.pop("held"), uuid4()
    theirs.register_artifact(_named(shared, "theirs/held.md"), "")
    theirs.record_heartbeat(their_agent, 3)

    answer = theirs.status_snapshot(**every_part)

    artifacts, states, transfers, reclaims, (granted, heartbeats) = answer
    assert set(artifacts) == {shared} and artifacts[shared]["name"] == "theirs/held.md"
    assert states == {shared: {}}
    assert (transfers, reclaims, granted, heartbeats) == ({}, {}, {}, {their_agent: stamped(theirs, 3)})
    text = repr(answer)
    for leaked in mine.values():
        assert str(leaked) not in text and leaked.hex not in text


@pytest.mark.real_substrate
def test_a_call_after_close_is_refused(store) -> None:
    """Close is terminal, as the SQLite registry's is: a later call raises
    without opening a connection, so a handler that outlives a coordinator's
    shutdown cannot write to the store."""
    reg, artifact = store.registry(), uuid4()
    reg.register_artifact(_named(artifact, "closed.md"), "")
    dropped = reg._conn  # noqa: SLF001 - the connection close drops

    reg.close()

    assert dropped.closed
    with pytest.raises(pg_registry.PostgresBindingError, match="closed"):
        reg.get_artifact(artifact)
    assert reg._conn is None  # noqa: SLF001 - no connection was opened for the refused call


@pytest.mark.real_substrate
def test_two_coordinators_resolving_one_path_get_one_id(store, monkeypatch) -> None:
    """Two coordinator services, each over its own binding on one tenant,
    resolve one never-seen path through the service's resolve path and get
    one id, and each then reads the path as registered. The second service
    starts first, and a scan of the names in its own process would be held
    until the first has resolved, so a scan would register the path a second
    time; the store's resolve takes no such scan."""
    from ccs.coordinator.service import CoordinatorService  # noqa: PLC0415

    first_reg, second_reg = store.registry(), store.registry()
    first, second = CoordinatorService(first_reg), CoordinatorService(second_reg)
    scanned, resolved = threading.Event(), threading.Event()
    listed = second_reg.artifact_ids

    def held_scan() -> list[UUID]:
        ids = listed()
        scanned.set()
        resolved.wait(10)
        return ids

    monkeypatch.setattr(second_reg, "artifact_ids", held_scan)
    results: list[object] = []
    thread = _in_thread(results, lambda: second._resolve_workspace_member_artifact("notes/plan.md", "fp-1"))  # noqa: SLF001
    deadline = time.monotonic() + 10
    while not scanned.wait(0.01) and thread.is_alive() and time.monotonic() < deadline:
        pass
    one = first._resolve_workspace_member_artifact("notes/plan.md", "fp-1")  # noqa: SLF001
    resolved.set()
    thread.join(10)

    assert not scanned.is_set()
    assert isinstance(one, UUID) and results == [one]
    assert first.workspace_member_registered("notes/plan.md", "fp-1")
    assert second.workspace_member_registered("notes/plan.md", "fp-1")


@pytest.mark.real_substrate
def test_two_coordinators_waiting_on_one_new_name_get_one_id(store) -> None:
    """Two coordinator services, each over its own binding, resolve one
    never-seen path while a third transaction holds the path's name lock, so
    both are inside the store's resolve at once. One registers the path and
    the other finds it."""
    from ccs.coordinator.service import CoordinatorService  # noqa: PLC0415

    registries = [store.registry(lock_timeout_ms=30000) for _ in range(2)]
    results: list[object] = []
    threads = []
    # The third transaction resolves the same path and takes it back, so the
    # path is as new as before when the two go on.
    with _open_transaction(store) as holder:
        holder.execute(
            f"SELECT {_SCHEMA}.resolve_or_register(%s, %s, 'notes/plan.md', 'fp-0')", (_TENANT, uuid4().hex)
        )
        for number, reg in enumerate(registries):
            service = CoordinatorService(reg)
            threads.append(_in_thread(
                results, lambda service=service: service._resolve_workspace_member_artifact("notes/plan.md", "fp-1")  # noqa: SLF001
            ))
            _require_wait(store, reg, threads[-1], f"resolve {number}")
            assert _lock_waited_on(store, reg) == "advisory"
        holder.rollback()
        for thread in threads:
            thread.join(10)

    one, other = results
    assert isinstance(one, UUID) and one == other
    assert registries[0].artifact_ids() == [one]
    assert registries[0].get_artifact(one).content_hash == "fp-1"


# --- completeness -------------------------------------------------------------------


def _live_argument(param: inspect.Parameter) -> object:
    """The lock probe's synthesized argument, except a transfer request,
    which the probe leaves a string because the lock is taken before the
    request is read: a real one, naming a path the store does not hold."""
    if param.name == "request":
        from ccs.coordinator.registry_protocol import TransferRequest  # noqa: PLC0415

        return TransferRequest(giver=uuid4(), successor=uuid4(), holders={uuid4(): uuid4()}, successor_known=True)
    return _synth_value(param)


def _error_from(reg: PostgresArtifactRegistry, name: str) -> Exception | None:
    """What ``name`` raised when called with the lock probe's synthesized
    arguments, or ``None`` when it answered. A property is read, and
    ``abort_guard`` is entered, as the lock probe drives them."""
    try:
        if _public_members(PostgresArtifactRegistry)[name] == "property":
            getattr(reg, name)
        elif name == "abort_guard":
            with reg.abort_guard():
                pass
        else:
            method = getattr(reg, name)
            parameters = inspect.signature(method).parameters.values()
            named = (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
            method(**{p.name: _live_argument(p) for p in parameters if p.default is p.empty and p.kind in named})
    except Exception as exc:  # noqa: BLE001 - the test reads what each member raised
        return exc
    return None


@pytest.mark.real_substrate
def test_every_member_implemented(store) -> None:
    """Every member of the registry contract, called on a provisioned store
    with synthesized arguments, runs a body of its own: the two version
    reads raise the typed retention error, no member raises
    ``NotImplementedError``, and every other member either answers or
    raises ``KeyError`` for a record the store does not hold, so every
    statement the store received was one its schema can run."""
    reg = store.registry()
    # Close is terminal, so it is called last, after every member it would end.
    members = sorted(MEMBER_CLASSIFICATION, key=lambda name: (name == "close", name))

    raised = {name: _error_from(reg, name) for name in members}

    retention = {name for name, error in raised.items() if isinstance(error, RetentionNotDeclared)}
    assert retention == {"get_content_at_version", "get_version_record"}
    assert [name for name, error in raised.items() if isinstance(error, NotImplementedError)] == []
    refused = {name: type(error).__name__ for name, error in raised.items() if error is not None}
    others = {name: kind for name, kind in refused.items() if name not in retention}
    assert set(others.values()) <= {"KeyError"}, others


# --- effect records -----------------------------------------------------------------

_EFFECT_KEY = "invoice-17/charge"
_EFFECT_OWNER = UUID(int=0xE1)
_EFFECT_RIVAL = UUID(int=0xE2)
_EFFECT_RECONCILER = UUID(int=0xE3)
_EFFECT_DIGEST = hashlib.sha256(b"effect payload").hexdigest()
_EFFECT_EVIDENCE = hashlib.sha256(b"effect evidence").hexdigest()


def _effect_input(reg: PostgresArtifactRegistry, name: str) -> EffectBasisMember:
    """One input registered at version 1, as a caller read it: its path,
    version, registration and owner generation."""
    artifact = uuid4()
    reg.register_artifact(_named(artifact, name), "")
    return EffectBasisMember(name, 1, registration=str(artifact), owner_generation=0)


def _effect_begin(reg: PostgresArtifactRegistry, basis=None, key: str = _EFFECT_KEY, owner: UUID = _EFFECT_OWNER):
    """A begin on ``basis``, or on an input of its own registered for it."""
    members = basis if basis is not None else (_effect_input(reg, f"inputs/{uuid4().hex}.md"),)
    return reg.effect_begin(key, payload_digest=_EFFECT_DIGEST, basis_members=members, owner=owner, begun_at=10.0)


def _effect_settle(reg: PostgresArtifactRegistry, settler: UUID = _EFFECT_OWNER, settled_as: str = "confirmed", **kw):
    return reg.effect_settle(
        _EFFECT_KEY, settler=settler, settled_as=settled_as, evidence_digest=_EFFECT_EVIDENCE, settled_at=20.0, **kw
    )


def _move_input(reg: PostgresArtifactRegistry, member: EffectBasisMember) -> None:
    """A writer holding no grant commits the input's next version."""
    won = reg.commit_cas(UUID(member.registration), uuid4(), expected_version=member.version, content_hash="moved", tick=3)
    assert isinstance(won, tuple), f"precondition: the writer's commit must win, got {won!r}"


def _effect_rows(store: _Store, tenant: str = _TENANT) -> list[tuple]:
    with store.owner() as conn:
        return conn.execute(
            f"SELECT key, state, settled_by FROM {_SCHEMA}.effect_records WHERE tenant_id = %s ORDER BY key", (tenant,)
        ).fetchall()


def _in_threads(*calls: Callable[[], object]) -> list[object]:
    """Run each call on its own thread from one barrier; every outcome, or
    the exception a call raised, in call order."""
    barrier = threading.Barrier(len(calls), timeout=10)
    outcomes: list[object] = [None] * len(calls)

    def _run(index: int, call: Callable[[], object]) -> None:
        barrier.wait()
        try:
            outcomes[index] = call()
        except Exception as exc:  # noqa: BLE001 - the test asserts what each call ended with
            outcomes[index] = exc

    threads = [threading.Thread(target=_run, args=(i, call)) for i, call in enumerate(calls)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)
    return outcomes


def test_the_binding_is_an_effect_record_store_and_still_complete() -> None:
    from ccs.coordinator.registry_protocol import EffectRecordStore  # noqa: PLC0415

    assert isinstance(_unbound(), EffectRecordStore)
    assert PostgresArtifactRegistry.complete is True


@pytest.mark.real_substrate
def test_effect_begins_racing_on_two_handles_admit_exactly_one(store) -> None:
    """Two coordinators' begins on one key: one admission, one row, and the
    other refused ``effect_outcome_unknown`` carrying the winner's record."""
    from ccs.core.types import EffectBeginAdmitted, EffectBeginRefused  # noqa: PLC0415

    first, second = store.registry(), store.registry()
    basis = (_effect_input(first, "inputs/race.md"),)
    for round_no in range(10):
        key = f"race-{round_no}"
        outcomes = _in_threads(
            lambda: _effect_begin(first, basis, key=key), lambda: _effect_begin(second, basis, key=key, owner=_EFFECT_RIVAL)
        )
        admitted = [o for o in outcomes if isinstance(o, EffectBeginAdmitted)]
        refused = [o for o in outcomes if isinstance(o, EffectBeginRefused)]
        assert (len(admitted), len(refused)) == (1, 1), outcomes
        assert refused[0].reason == "effect_outcome_unknown"
        assert refused[0].record == admitted[0].record
    assert len(_effect_rows(store)) == 10


@pytest.mark.real_substrate
def test_effect_settles_racing_on_two_handles_settle_once(store) -> None:
    """Two settles of one key from two handles: one is taken, the other is
    refused ``effect_already_settled`` with the record that won, which holds
    one terminal state."""
    from ccs.core.types import EffectSettled, EffectSettleRefused  # noqa: PLC0415

    first, second = store.registry(), store.registry()
    for round_no in range(10):
        key = f"settle-{round_no}"
        _effect_begin(first, key=key)
        outcomes = _in_threads(
            *(
                lambda reg=reg, outcome=outcome: reg.effect_settle(
                    key, settler=_EFFECT_OWNER, settled_as=outcome, evidence_digest=_EFFECT_EVIDENCE, settled_at=2.0
                )
                for reg, outcome in ((first, "confirmed"), (second, "rejected"))
            )
        )
        taken = [o for o in outcomes if isinstance(o, EffectSettled)]
        refused = [o for o in outcomes if isinstance(o, EffectSettleRefused)]
        assert (len(taken), len(refused)) == (1, 1), outcomes
        assert refused[0].reason == "effect_already_settled"
        assert refused[0].record == taken[0].record == first.get_effect_record(key)


@pytest.mark.real_substrate
def test_a_settle_that_loses_its_fence_is_decided_again_from_the_winner(store) -> None:
    """A settle decided on ``unknown`` whose fenced write finds the record
    settled meanwhile writes nothing and answers from the record that won."""
    from ccs.core.types import EffectSettleRefused  # noqa: PLC0415

    reg, rival = store.registry(), store.registry()
    _effect_begin(reg)
    real_read = reg._effect_read  # noqa: SLF001
    reads = []

    def _read_then_rival_settles(key: str, label: str):
        record = real_read(key, label)
        if not reads:
            assert _effect_settle(rival, settled_as="rejected").record.state == "rejected"
        reads.append(record)
        return record

    reg._effect_read = _read_then_rival_settles  # noqa: SLF001 - the rival lands between the read and the write

    outcome = _effect_settle(reg)

    assert isinstance(outcome, EffectSettleRefused) and outcome.reason == "effect_already_settled"
    assert outcome.record.state == "rejected"
    assert [record.state for record in reads] == ["unknown", "rejected"]
    assert _effect_rows(store) == [(_EFFECT_KEY, "rejected", _EFFECT_OWNER.hex)]


@pytest.mark.real_substrate
def test_an_input_moved_between_the_view_and_the_apply_refuses_the_begin_stale(store) -> None:
    """A writer on another handle commits a basis input after the begin read
    the rows and before its apply: the apply answers moved, the begin decides
    again from the fresh rows and refuses ``effect_basis_stale``, and nothing
    is stored."""
    from ccs.core.types import EffectBeginRefused  # noqa: PLC0415

    reg, writer = store.registry(), store.registry()
    basis = (_effect_input(reg, "inputs/a.md"), _effect_input(reg, "inputs/b.md"))
    real_view = reg._effect_basis_view  # noqa: SLF001
    views = []

    def _view_then_writer_commits(begin):
        seen = real_view(begin)
        if not views:
            _move_input(writer, basis[1])
        views.append(seen)
        return seen

    reg._effect_basis_view = _view_then_writer_commits  # noqa: SLF001 - the writer lands between view and apply

    outcome = _effect_begin(reg, basis)

    assert isinstance(outcome, EffectBeginRefused)
    assert (outcome.reason, outcome.stale_members, outcome.record) == ("effect_basis_stale", (basis[1],), None)
    assert len(views) == 2 and views[0] != views[1]
    assert _effect_rows(store) == []


@pytest.mark.real_substrate
def test_a_key_recorded_while_the_begin_waits_on_an_anchor_answers_by_its_record(store) -> None:
    """While another transaction holds a basis input's anchor and moves it,
    a rival records the key, and this begin's apply waits on that anchor. Once
    both commit, the begin answers by the rival's record, never
    ``effect_basis_stale``: a recorded key answers first."""
    from ccs.core.types import EffectBeginAdmitted, EffectBeginRefused  # noqa: PLC0415

    reg, rival = store.registry(), store.registry()
    basis = (_effect_input(reg, "inputs/held.md"),)
    artifact = UUID(basis[0].registration)
    outcome: list[object] = []
    with _open_transaction(store) as holder:
        holder.execute(
            f"SELECT 1 FROM {_SCHEMA}.anchor WHERE tenant_id = %s AND artifact_id = %s FOR UPDATE", (_TENANT, artifact.hex)
        )
        begin = threading.Thread(target=lambda: outcome.append(_effect_begin(reg, basis)))
        begin.start()
        _require_wait(store, reg, begin, "the begin's apply")
        assert isinstance(_effect_begin(rival, owner=_EFFECT_RIVAL), EffectBeginAdmitted)
        holder.execute(
            f"UPDATE {_SCHEMA}.artifacts SET version = version + 1 WHERE tenant_id = %s AND artifact_id = %s",
            (_TENANT, artifact.hex),
        )
        holder.commit()
    begin.join(30)

    (answer,) = outcome
    assert isinstance(answer, EffectBeginRefused) and answer.reason == "effect_outcome_unknown"
    assert answer.record.owner == _EFFECT_RIVAL and answer.record.basis != basis


@pytest.mark.real_substrate
def test_no_row_takes_or_leaves_a_basis_path_while_the_begin_waits_to_insert(store) -> None:
    """A begin is held between its basis compare and its insert. An artifact
    outside the basis cannot be renamed onto the basis path meanwhile, since
    names are unique per tenant, and the basis row cannot be renamed away
    until the begin commits, since the begin holds its anchor. So a path-only
    member still names the row the compare read when the record is written."""
    from ccs.coordinator.postgres.registry import PostgresBindingError  # noqa: PLC0415
    from ccs.core.types import EffectBeginAdmitted  # noqa: PLC0415

    reg, renamer, mover = store.registry(), store.registry(), store.registry()
    held = _effect_input(reg, "inputs/held.md")
    held_id, outside = UUID(held.registration), uuid4()
    reg.register_artifact(_named(outside, "inputs/outside.md"), "")
    basis = (EffectBasisMember(held.path, held.version),)
    outcome: list[object] = []
    moved: list[object] = []
    with _open_transaction(store) as holder:
        holder.execute(
            f"INSERT INTO {_SCHEMA}.effect_records (tenant_id, key, key_sha256, payload_digest, state, owner, basis,"
            " basis_digest, begun_at) VALUES (%s, %s, %s, %s, 'unknown', %s, '[]', %s, 1.0)",
            (_TENANT, _EFFECT_KEY, hashlib.sha256(_EFFECT_KEY.encode()).hexdigest(), _EFFECT_DIGEST,
             _EFFECT_RIVAL.hex, hashlib.sha256(b"[]").hexdigest()),
        )
        begin = threading.Thread(target=lambda: outcome.append(_effect_begin(reg, basis)))
        begin.start()
        _require_wait(store, reg, begin, "the begin's insert")
        with pytest.raises(PostgresBindingError, match="23505"):
            renamer.set_artifact_and_content(outside, _named(outside, held.path), "")
        moving = threading.Thread(
            target=lambda: moved.append(mover.set_artifact_and_content(held_id, _named(held_id, "inputs/moved.md"), ""))
        )
        moving.start()
        _require_wait(store, mover, moving, "a rename of the basis row")
        holder.rollback()
    begin.join(30)
    moving.join(30)

    (answer,) = outcome
    assert isinstance(answer, EffectBeginAdmitted) and answer.record.basis == basis
    assert moved == [None]
    assert _effect_rows(store) == [(_EFFECT_KEY, "unknown", None)]


@pytest.mark.real_substrate
def test_a_key_recorded_between_the_read_and_the_view_answers_by_its_record(store) -> None:
    """After this begin read the key absent and before it read the basis
    rows, a rival records the key and a writer moves a basis input. The begin
    answers by the rival's record, as SQLite's one-transaction begin would,
    never ``effect_basis_stale`` with no record."""
    from ccs.core.types import EffectBeginAdmitted, EffectBeginRefused  # noqa: PLC0415

    reg, rival, writer = store.registry(), store.registry(), store.registry()
    basis = (_effect_input(reg, "inputs/raced.md"),)
    real_read = reg._effect_read  # noqa: SLF001
    reads = []

    def _read_then_rival_and_writer(key: str, label: str):
        record = real_read(key, label)
        if not reads:
            assert isinstance(_effect_begin(rival, basis, owner=_EFFECT_RIVAL), EffectBeginAdmitted)
            _move_input(writer, basis[0])
        reads.append(record)
        return record

    reg._effect_read = _read_then_rival_and_writer  # noqa: SLF001 - both land between the read and the view

    outcome = _effect_begin(reg, basis)

    assert isinstance(outcome, EffectBeginRefused) and outcome.reason == "effect_outcome_unknown"
    assert outcome.record.owner == _EFFECT_RIVAL
    assert [record is None for record in reads] == [True, False]
    assert _effect_rows(store) == [(_EFFECT_KEY, "unknown", None)]


@pytest.mark.parametrize(
    ("answer", "match"),
    [(("bogus", None), "unknown outcome"), (("recorded", None), "then returned no record")],
    ids=["unknown-outcome", "recorded-without-a-record"],
)
def test_a_begin_refuses_a_store_answer_it_cannot_read(answer, match) -> None:
    """Binding and schema skew: an apply answer the binding does not know, or
    a key the store called recorded that then reads back empty, raises
    ``PostgresBindingError`` and is never taken as an admission."""
    artifact = uuid4()
    member = EffectBasisMember("inputs/skew.md", 1, registration=str(artifact), owner_generation=0)
    row = {"artifact_id": artifact.hex, "name": member.path, "version": 1, "owner_generation": 0}
    reg = _unbound()
    reg._lock = threading.Lock()  # noqa: SLF001 - the store's three calls are scripted below
    reg._effect_read = lambda key, label: None  # noqa: SLF001
    reg._effect_basis_view = lambda begin: json.dumps([row])  # noqa: SLF001 - the member as decided: fresh
    reg._effect_begin_apply = lambda begin, seen: answer  # noqa: SLF001
    with pytest.raises(pg_registry.PostgresBindingError, match=match):
        _effect_begin(reg, basis=(member,))


@pytest.mark.real_substrate
@pytest.mark.parametrize("verb", ["begin", "settle"])
def test_an_effect_store_that_keeps_moving_ends_retryable_with_nothing_written(store, verb) -> None:
    """Every apply finds the store moved since its decision: the begin's
    basis rows or the settle's fence. After three decisions the call raises
    ``CasRetryable`` labelled with the key's SHA-256, never the key, and the
    store holds what it held before."""
    reg = store.registry()
    if verb == "settle":
        _effect_begin(reg)
    name, moved, cause = {
        "begin": ("_effect_begin_apply", ("moved", None), "effect_basis_moved"),
        "settle": ("_effect_settle_apply", False, "effect_settle_moved"),
    }[verb]
    applies = []

    def _always_moved(*args: object) -> object:
        applies.append(args)
        return moved

    setattr(reg, name, _always_moved)  # the store moves between every decision and its apply
    with pytest.raises(CasRetryable) as raised:
        if verb == "begin":
            _effect_begin(reg)
        else:
            _effect_settle(reg)

    assert len(applies) == 3
    assert raised.value.cause == cause
    assert raised.value.artifact_id == hashlib.sha256(_EFFECT_KEY.encode()).hexdigest()
    assert _EFFECT_KEY not in str(raised.value)
    assert _effect_rows(store) == ([] if verb == "begin" else [(_EFFECT_KEY, "unknown", None)])


@pytest.mark.real_substrate
def test_a_recorded_key_answers_while_its_basis_anchor_is_held(store) -> None:
    """A begin on a recorded key reads only its record, so a busy basis input
    on another transaction does not delay it."""
    from ccs.core.types import EffectBeginRefused  # noqa: PLC0415

    reg = store.registry(lock_timeout_ms=200)
    basis = (_effect_input(reg, "inputs/busy.md"),)
    _effect_begin(reg, basis)
    with _open_transaction(store) as holder:
        holder.execute(
            f"SELECT 1 FROM {_SCHEMA}.anchor WHERE tenant_id = %s AND artifact_id = %s FOR UPDATE",
            (_TENANT, UUID(basis[0].registration).hex),
        )
        outcome = _effect_begin(store.registry(lock_timeout_ms=200), basis)

    assert isinstance(outcome, EffectBeginRefused) and outcome.reason == "effect_outcome_unknown"


@pytest.mark.real_substrate
@pytest.mark.parametrize("verb", ["begin", "settle"])
def test_a_lost_answer_after_the_commit_is_indeterminate_and_the_record_is_there(store, verb) -> None:
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    reg = store.registry()
    basis = (_effect_input(reg, "inputs/lost.md"),)
    if verb == "settle":
        _effect_begin(reg, basis)
    name = "_effect_begin_apply" if verb == "begin" else "_effect_settle_apply"
    real_apply = getattr(reg, name)

    def _answer_lost(*args: object) -> object:
        reg._conn = _AnswerLost(reg._live_connection(), psycopg.OperationalError)  # noqa: SLF001
        return real_apply(*args)

    setattr(reg, name, _answer_lost)  # the apply commits, then its answer is lost

    with pytest.raises(CasIndeterminate) as raised:
        _effect_begin(reg, basis) if verb == "begin" else _effect_settle(reg)

    assert _EFFECT_KEY not in str(raised.value) and _EFFECT_KEY not in repr(raised.value)
    expected = "unknown" if verb == "begin" else "confirmed"
    assert reg.get_effect_record(_EFFECT_KEY).state == expected


@pytest.mark.real_substrate
@pytest.mark.parametrize("verb", ["begin", "settle"])
def test_an_apply_ended_while_it_waits_is_indeterminate_and_a_retry_is_decided(store, verb) -> None:
    """The backend of a begin or settle waiting on a lock is terminated: the
    call raises ``CasIndeterminate``, nothing committed, and the retry on the
    reconnected handle is decided as if the first had not run."""
    from ccs.core.types import EffectBeginAdmitted, EffectSettled  # noqa: PLC0415

    reg = store.registry(lock_timeout_ms=30000)
    basis = (_effect_input(reg, "inputs/ended.md"),)
    if verb == "settle":
        _effect_begin(reg, basis)
    outcome: list[object] = []
    with _open_transaction(store) as holder:
        if verb == "begin":
            holder.execute(
                f"SELECT 1 FROM {_SCHEMA}.anchor WHERE tenant_id = %s AND artifact_id = %s FOR UPDATE",
                (_TENANT, UUID(basis[0].registration).hex),
            )
        else:
            holder.execute(
                f"SELECT 1 FROM {_SCHEMA}.effect_records WHERE tenant_id = %s AND key = %s FOR UPDATE",
                (_TENANT, _EFFECT_KEY),
            )
        pid = _backend_pid(reg)
        call = (lambda: _effect_begin(reg, basis)) if verb == "begin" else (lambda: _effect_settle(reg))

        def _record() -> None:
            try:
                outcome.append(call())
            except Exception as exc:  # noqa: BLE001 - the test asserts what the call raised
                outcome.append(exc)

        worker = threading.Thread(target=_record)
        worker.start()
        _require_wait(store, reg, worker, f"the {verb}'s apply")
        with store.owner() as conn:
            conn.execute("SELECT pg_terminate_backend(%s)", (pid,))
        worker.join(30)

    assert len(outcome) == 1 and isinstance(outcome[0], CasIndeterminate)
    expected = [] if verb == "begin" else [(_EFFECT_KEY, "unknown", None)]
    assert _effect_rows(store) == expected
    retried = _effect_begin(reg, basis) if verb == "begin" else _effect_settle(reg)
    assert isinstance(retried, EffectBeginAdmitted if verb == "begin" else EffectSettled)


@pytest.mark.real_substrate
def test_no_effect_error_repeats_the_key(store) -> None:
    """A key carrying a marker never appears in a retryable, indeterminate or
    input error: each is labelled with the key's digest."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    from ccs.core.exceptions import EffectInputInvalid  # noqa: PLC0415

    marked = "tok_live_SECRET42/charge"
    reg = store.registry()
    errors: list[BaseException] = []
    with store.owner() as conn:
        conn.execute("SELECT pg_terminate_backend(%s)", (_backend_pid(reg),))
    with pytest.raises(CasRetryable) as retryable:
        reg.get_effect_record(marked)
    errors.append(retryable.value)
    basis = (_effect_input(reg, "inputs/marked.md"),)
    real_apply = reg._effect_begin_apply  # noqa: SLF001

    def _answer_lost(*args: object) -> object:
        reg._conn = _AnswerLost(reg._live_connection(), psycopg.OperationalError)  # noqa: SLF001
        return real_apply(*args)

    reg._effect_begin_apply = _answer_lost  # noqa: SLF001 - the apply commits, then its answer is lost
    with pytest.raises(CasIndeterminate) as indeterminate:
        _effect_begin(reg, basis, key=marked)
    errors.append(indeterminate.value)
    call = pg_registry._Call(pg_registry._Kind.MUTATE, hashlib.sha256(marked.encode()).hexdigest(), "", ())
    refused = pg_registry._classify(type("E", (Exception,), {"sqlstate": provisioning.EFFECT_INPUT_SQLSTATE})(), call, False)
    assert isinstance(refused, EffectInputInvalid)
    errors.append(refused)

    for error in errors:
        for text in (str(error), repr(error), *map(str, error.args)):
            assert "SECRET42" not in text
        assert error.__cause__ is None


@pytest.mark.real_substrate
def test_effect_records_are_per_tenant(store) -> None:
    from ccs.core.types import EffectBeginAdmitted  # noqa: PLC0415

    here, there = store.registry(), store.registry(_OTHER_TENANT)
    assert isinstance(_effect_begin(here), EffectBeginAdmitted)
    assert there.get_effect_record(_EFFECT_KEY) is None
    assert isinstance(_effect_begin(there, owner=_EFFECT_RIVAL), EffectBeginAdmitted)
    assert here.get_effect_record(_EFFECT_KEY).owner == _EFFECT_OWNER
    assert there.get_effect_record(_EFFECT_KEY).owner == _EFFECT_RIVAL
    assert _effect_settle(there, _EFFECT_RIVAL).record.state == "confirmed"
    assert here.get_effect_record(_EFFECT_KEY).state == "unknown"


@pytest.mark.real_substrate
def test_the_per_call_reconciler_decides_who_settles(store) -> None:
    """With a reconciler named, the owner is refused and the reconciler
    settles; with none named, another identity is not the owner. The store
    keeps no reconciler, so each call's own decides."""
    reg = store.registry()
    _effect_begin(reg)
    assert _effect_settle(reg, reconciler=_EFFECT_RECONCILER).reason == "effect_reconciler_only"
    assert _effect_settle(reg, _EFFECT_RIVAL).reason == "effect_not_owner"
    settled = _effect_settle(reg, _EFFECT_RECONCILER, reconciler=_EFFECT_RECONCILER)
    assert settled.record.settled_by == _EFFECT_RECONCILER


@pytest.mark.real_substrate
def test_the_stored_columns_are_the_shared_text_and_digests(store) -> None:
    """The basis is stored as the text every registry stores and its digest,
    and a settle stores the settler, the evidence digest and the key digest:
    no payload or evidence body."""
    from ccs.coordinator.registry_protocol import effect_basis_digest, effect_basis_text  # noqa: PLC0415

    reg = store.registry()
    basis = (_effect_input(reg, "inputs/café.md"), EffectBasisMember("inputs/unregistered-read.md", 4))
    with store.owner() as conn:
        conn.execute(
            f"INSERT INTO {_SCHEMA}.artifacts (tenant_id, artifact_id, name, version, content_hash) "
            "VALUES (%s, %s, 'inputs/unregistered-read.md', 4, 'h')",
            (_TENANT, uuid4().hex),
        )
    _effect_begin(reg, basis)
    _effect_settle(reg)
    with store.owner() as conn:
        row = conn.execute(
            f"SELECT basis, basis_digest, key_sha256, settled_by, evidence_digest FROM {_SCHEMA}.effect_records"
        ).fetchone()
    text = effect_basis_text(basis)
    assert row == (
        text, effect_basis_digest(text), hashlib.sha256(_EFFECT_KEY.encode()).hexdigest(), _EFFECT_OWNER.hex,
        _EFFECT_EVIDENCE,
    )


@pytest.mark.real_substrate
def test_a_path_registered_again_is_stale_to_a_member_carrying_its_generation(store) -> None:
    """The binding's version of the limit the guide states: a path removed
    and registered again under a new id continues its owner generation, so a
    member that carries the generation it read is refused stale even without
    a registration. Registering the removed id itself is refused."""
    from ccs.core.types import EffectBeginRefused  # noqa: PLC0415

    reg = store.registry()
    read = _effect_input(reg, "inputs/again.md")
    by_path = EffectBasisMember("inputs/again.md", 1, owner_generation=0)
    reg.remove_artifact(UUID(read.registration))
    reg.register_artifact(_named(uuid4(), "inputs/again.md"), "")
    with pytest.raises(ValueError):
        reg.register_artifact(_named(UUID(read.registration), "inputs/other.md"), "")

    for member in (read, by_path):
        outcome = _effect_begin(reg, (member,), key=f"again-{member.registration is None}")
        assert isinstance(outcome, EffectBeginRefused) and outcome.reason == "effect_basis_stale"
    assert _effect_rows(store) == []


@pytest.mark.real_substrate
def test_an_admission_reports_its_commits_durability(store) -> None:
    """``durable`` follows the server's fsync at the admitting commit: on,
    then, on a handle already bound, off after a reload. ALTER SYSTEM is
    reset in ``finally``; a server that refuses it cannot tell, which fails."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    reg = store.registry()
    assert _effect_begin(reg, key="durable-on").durable is True
    with store.owner() as conn:
        try:
            conn.execute("ALTER SYSTEM SET fsync = off")
        except psycopg.Error as exc:
            pytest.fail(f"cannot tell: the server refused ALTER SYSTEM ({exc.sqlstate})")
        try:
            conn.execute("SELECT pg_reload_conf()")
            _await_setting(conn, "fsync", "off")
            assert _effect_begin(reg, key="durable-off").durable is False
        finally:
            conn.execute("ALTER SYSTEM RESET fsync")
            conn.execute("SELECT pg_reload_conf()")
            _await_setting(conn, "fsync", "on")


def _await_setting(conn, name: str, value: str) -> None:
    """Wait until a new session sees ``name`` at ``value`` after a reload."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        with psycopg.connect(conn.info.dsn, autocommit=True) as probe:
            if probe.execute("SELECT current_setting(%s)", (name,)).fetchone()[0] == value:
                return
        time.sleep(0.05)
    pytest.fail(f"cannot tell: {name} never read {value} after the reload")


@pytest.mark.real_substrate
@pytest.mark.parametrize("verb", ["begin", "settle"])
def test_the_effect_commit_is_pinned_durable_whatever_the_session_says(store, verb) -> None:
    """A session set to ``synchronous_commit = off`` still runs the begin and
    the settle with it on: read inside the call's own transaction, then
    rolled back."""
    with store.owner() as conn:
        if verb == "settle":
            _effect_begin(store.registry())
        conn.execute("SET synchronous_commit = off")
        with conn.transaction(force_rollback=True):
            if verb == "begin":
                conn.execute(
                    f"SELECT * FROM {_SCHEMA}.effect_begin_apply(%s, 'k', %s, %s, %s, '[]', %s, 1, '{{}}', '{{}}', '[]')",
                    (_TENANT, hashlib.sha256(b"k").hexdigest(), _EFFECT_DIGEST, _EFFECT_OWNER.hex,
                     hashlib.sha256(b"[]").hexdigest()),
                )
            else:
                conn.execute(
                    f"SELECT {_SCHEMA}.effect_settle_apply(%s, %s, 'confirmed', 2, %s, %s)",
                    (_TENANT, _EFFECT_KEY, _EFFECT_OWNER.hex, _EFFECT_EVIDENCE),
                )
            assert conn.execute("SELECT current_setting('synchronous_commit')").fetchone() == ("on",)
        assert conn.execute("SELECT current_setting('synchronous_commit')").fetchone() == ("off",)
