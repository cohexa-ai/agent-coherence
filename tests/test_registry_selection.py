# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Which registry backend the coordinator selects, and the refusals it raises
instead of falling back.

Module-level tests run in the default suite and need no driver: where a test
reaches the URL parse it installs a stand-in for psycopg's parser. Each test
that needs libpq's own parser carries its own ``real_substrate`` mark and
skips unless ``CCS_TEST_PG_DSN`` is set and the ``coherent-row`` extra
(psycopg) is installed. Every test passes its environment as a mapping, so
none reads or changes the process's own.
"""

from __future__ import annotations

import os
import pickle
import stat
import sys
import types
from collections.abc import Callable
from pathlib import Path

import pytest

from ccs.coordinator.backend_selection import (
    POSTGRES_BACKEND,
    SQLITE_BACKEND,
    BackendSelection,
    read_backend_selection,
    read_password_file,
    selected_backend_kind,
)
from ccs.core.exceptions import (
    BACKEND_BIND_REFUSED_REASON,
    BACKEND_INCOMPLETE_REASON,
    BIND_CAUSE_CONFIG,
    BIND_CAUSE_DRIVER_MISSING,
    BIND_REFUSAL_CAUSES,
    BackendBindRefused,
    BackendIncomplete,
    CoherenceError,
)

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

