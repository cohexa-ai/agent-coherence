# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""``agent-coherence-coordinator --advance-epoch``: what it refuses before it
reaches a store, and what it says about each answer of one.

A stand-in store answers here. The command on a real Postgres store is in
``tests/conformance/test_pg_epoch.py``.
"""

from __future__ import annotations

import io
import os
import sys
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import TextIO

import pytest

from ccs.adapters.claude_code.backend_pin import pin_path, read_pin, write_pin
from ccs.cli import _advance_epoch, coherence_coordinator
from ccs.coordinator.backend_selection import POSTGRES_BACKEND, BackendSelection
from ccs.coordinator.postgres._epoch import StoreDescription
from ccs.coordinator.postgres._wire import AdvanceStillBehind, PostgresBindingError
from ccs.core.exceptions import (
    BIND_CAUSE_STORE_UNAVAILABLE,
    BackendBindRefused,
    CasIndeterminate,
    CasRetryable,
)
from tests.workspace_pin_helpers import pin_for

_REASON = "restored from the nightly dump"


@dataclass
class _Store:
    """A store the command binds: it answers ``incarnation`` as its id and
    advances as the shipped function does, or fails with ``fault``."""

    incarnation: str
    epoch: int = 17
    clock: int = 1000
    database: str = "ledger"
    fault: Exception | None = None
    unreadable: Exception | None = None
    tenants: list[str | None] = field(default_factory=list)
    reasons: list[str] = field(default_factory=list)
    closed: bool = False

    @property
    def store_incarnation(self) -> str:
        return self.incarnation

    @property
    def coordinator_epoch(self) -> str:
        return str(self.epoch)

    def advance_epoch(self, reason: str) -> str:
        if self.fault is not None:
            raise self.fault
        self.reasons.append(reason)
        self.epoch = max(self.epoch + 1, self.clock)
        return str(self.epoch)

    def describe_store(self) -> StoreDescription:
        if self.unreadable is not None:
            raise self.unreadable
        return StoreDescription("db.example:5432", self.database, "ccs_main", "ccs_app", self.clock)

    def close(self) -> None:
        self.closed = True


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> _Store:
    """The store this workspace is pinned to, selected by the environment."""
    pin = pin_for(tmp_path)
    write_pin(tmp_path, pin)
    bound = _Store(pin.store)
    _select(monkeypatch, lambda tenant: bound.tenants.append(tenant) or bound)
    return bound


def _select(monkeypatch: pytest.MonkeyPatch, bind: Callable[[str | None], object]) -> None:
    selection = BackendSelection(kind=POSTGRES_BACKEND, url="postgresql://app@db.invalid/ccs", schema="ccs_main")
    monkeypatch.setattr(_advance_epoch, "read_backend_selection", lambda: selection)
    monkeypatch.setattr(
        _advance_epoch, "open_selected_registry", lambda _selection, _arguments, tenant=None: bind(tenant)
    )


def _run(root: Path, *more: str, reason: str = _REASON) -> int:
    return coherence_coordinator.main(["--root", str(root), "--advance-epoch", "--reason", reason, *more])


def _no_store_is_opened(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*_args: object, **_kwargs: object) -> object:
        raise AssertionError("the command opened a store")

    monkeypatch.setattr(_advance_epoch, "open_selected_registry", refuse)


# --- an advance ---------------------------------------------------------------


def test_an_advance_prints_where_it_was_made_both_numbers_and_the_clock(
    store: _Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run(tmp_path) == 0
    out, err = capsys.readouterr()
    pin = read_pin(tmp_path)
    assert pin is not None
    assert store.tenants == [pin.tenant]
    assert store.reasons == [_REASON]
    assert store.closed
    for said in ("from 17 to 1000", "db.example:5432", "ledger", "ccs_main", "ccs_app", "clock 1000"):
        assert said in out
    assert err == ""


def test_the_text_says_what_an_advance_costs_and_when_one_is_not_enough(
    store: _Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _run(tmp_path)
    out = " ".join(capsys.readouterr().out.split())
    assert "has to read again before it writes" in out
    assert "A client on the coordinator's own machine names no number, so an advance does not stop it" in out
    assert "advance once before any coordinator starts on the copy" in out
    for case in ("clock was set back", "behind the clock of the old server", "more often than once a second"):
        assert case in out
    assert "wait until the store's clock is past the time of the old server's last advance, then advance again" in out
    assert "cas_unissuable" in out
    assert "That no client is refused that way proves nothing" in out


def test_quiet_leaves_only_the_exit_code(store: _Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert _run(tmp_path, "--quiet") == 0
    assert capsys.readouterr() == ("", "")
    assert store.reasons == [_REASON]


@pytest.mark.parametrize("quiet", [False, True])
def test_a_new_number_above_the_clock_is_told_even_when_quiet(
    store: _Store, tmp_path: Path, capsys: pytest.CaptureFixture[str], quiet: bool
) -> None:
    """The store counted on from the old number, so its clock is not past the
    numbers it holds already."""
    store.epoch = 5000
    assert _run(tmp_path, *(["--quiet"] if quiet else [])) == 0
    err = capsys.readouterr().err
    assert "5001 is above the store's clock, 1000" in err
    assert "one advance is not enough" in err


def test_a_number_equal_to_the_clock_came_from_it(
    store: _Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store.epoch = 999
    assert _run(tmp_path) == 0
    assert capsys.readouterr().err == ""


@pytest.mark.parametrize("unreadable", [CasRetryable(None, "connect"), PostgresBindingError("another store")])
def test_an_advance_whose_store_cannot_be_read_afterwards_is_still_an_advance(
    store: _Store, tmp_path: Path, capsys: pytest.CaptureFixture[str], unreadable: Exception
) -> None:
    """The advance is made: a failed read after it is no reason to say
    otherwise, only to say what could not be checked."""
    store.unreadable = unreadable
    assert _run(tmp_path) == 0
    out, err = capsys.readouterr()
    assert "from 17 to 1000" in out
    assert "cannot tell whether 1000 is above the store's clock" in err


@pytest.mark.parametrize("quiet", [False, True])
@pytest.mark.parametrize("stream", ["a pipe nobody reads", "a terminal without the letter"])
def test_an_advance_that_cannot_be_reported_is_still_an_advance(
    store: _Store, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str],
    stream: str, quiet: bool,
) -> None:
    """A script takes exit 1 for a mode that never began."""
    store.database = "caf\u00e9"
    out = _pipe_nobody_reads() if stream == "a pipe nobody reads" else io.TextIOWrapper(io.BytesIO(), encoding="ascii")
    monkeypatch.setattr(sys, "stdout", out)
    assert _run(tmp_path, *(["--quiet"] if quiet else [])) == 0
    out.close()  # what the interpreter does last, and what raises when a line is left over
    assert store.reasons == [_REASON]
    assert ("advanced from 17 to 1000" in capfd.readouterr().err) is not quiet


def _pipe_nobody_reads() -> TextIO:
    read_end, write_end = os.pipe()
    os.close(read_end)
    return os.fdopen(write_end, "w", encoding="utf-8")


# --- what a store answers instead ---------------------------------------------


def test_an_advance_that_did_not_land_names_the_query_that_shows_who_blocks_it(
    store: _Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store.fault = CasRetryable(None, "55P03")
    assert _run(tmp_path) == 2
    out, err = capsys.readouterr()
    assert out == ""
    assert "not advanced" in err
    assert "55P03" in err
    assert "artifact" not in err
    pin = read_pin(tmp_path)
    assert pin is not None
    query = err.splitlines()[-1]
    assert "pg_locks" in query and "ccs_main:epoch:" in query and pin.tenant in query
    assert store.closed


def test_an_advance_whose_answer_was_lost_is_reported_as_unknown(
    store: _Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store.fault = CasIndeterminate(None, "connection_lost")
    assert _run(tmp_path) == 3
    out, err = capsys.readouterr()
    assert out == ""
    assert "cannot tell whether the coordinator epoch was advanced" in err
    assert "not advanced" not in err
    assert "17" in err
    assert "only raises it further" in err


def test_an_advance_the_binding_cannot_vouch_for_is_reported_as_unknown_in_its_words(
    store: _Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    store.fault = AdvanceStillBehind("the advance to 12 was made and recorded, but the store went back")
    assert _run(tmp_path) == 3
    err = capsys.readouterr().err
    assert "the advance to 12 was made and recorded" in err


# --- refused before the store -------------------------------------------------


@pytest.mark.parametrize("sqlstate", ["25006", "42501", "53100", "CC010"])
def test_an_advance_the_store_answered_with_an_error_was_not_made(
    store: _Store, tmp_path: Path, capsys: pytest.CaptureFixture[str], sqlstate: str
) -> None:
    """Such as a server that is still read-only after a restore: it undid the
    call, so running the command again and again changes nothing."""
    store.fault = PostgresBindingError(f"the store refused the call (sqlstate {sqlstate})", sqlstate)
    assert _run(tmp_path) == 2
    err = capsys.readouterr().err
    assert f"not advanced: the store refused the call (sqlstate {sqlstate})" in err


def test_a_store_that_is_not_the_pinned_one_is_not_advanced(
    store: _Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The address of another environment in the shell: that store would start
    a number for a tenant it does not know, and the advance would succeed."""
    store.incarnation = "f" * 32
    assert _run(tmp_path) == 2
    out, err = capsys.readouterr()
    assert out == ""
    assert "not advanced" in err
    assert "select another" in err
    assert store.reasons == []
    assert store.closed


def test_a_store_that_reports_no_id_is_not_advanced(store: _Store, tmp_path: Path) -> None:
    store.incarnation = ""
    assert _run(tmp_path) == 2
    assert store.reasons == []


def test_a_pin_copied_from_another_folder_reaches_no_store(
    store: _Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    copy = tmp_path / "copy"
    copy.mkdir()
    (copy / ".coherence").mkdir(mode=0o700)
    pin_path(copy).write_bytes(pin_path(tmp_path).read_bytes())
    assert _run(copy) == 2
    assert "copied or moved here" in capsys.readouterr().err
    assert store.tenants == []


def test_a_workspace_without_a_pin_has_nothing_to_advance(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """SQLite keeps no number, and a workspace Postgres never served has no
    tenant: a start would mint one, this command does not."""
    _no_store_is_opened(monkeypatch)
    assert _run(tmp_path) == 2
    err = capsys.readouterr().err
    assert "not advanced" in err
    assert "no Postgres pin" in err
    assert "SQLite" in err
    assert not (tmp_path / ".coherence").exists()


def test_a_pinned_workspace_without_the_store_address_is_told_what_to_set(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    write_pin(tmp_path, pin_for(tmp_path))
    monkeypatch.delenv("CCS_REGISTRY_URL", raising=False)
    _no_store_is_opened(monkeypatch)
    assert _run(tmp_path) == 2
    err = capsys.readouterr().err
    assert "CCS_REGISTRY_URL" in err
    assert "CCS_REGISTRY_SCHEMA" in err


def test_a_pin_that_cannot_be_read_is_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / ".coherence").mkdir(mode=0o700)
    pin_path(tmp_path).write_text("{}")
    _no_store_is_opened(monkeypatch)
    assert _run(tmp_path) == 2
    assert "not a backend pin" in capsys.readouterr().err


def test_a_linked_coherence_folder_is_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    real, linked = tmp_path / "real", tmp_path / "linked"
    (real / ".coherence").mkdir(parents=True)
    linked.mkdir()
    (linked / ".coherence").symlink_to(real / ".coherence")
    _no_store_is_opened(monkeypatch)
    assert _run(linked) == 2
    assert "not advanced" in capsys.readouterr().err


def test_a_store_that_is_down_is_not_advanced(
    monkeypatch: pytest.MonkeyPatch, store: _Store, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def unreachable(_tenant: str | None) -> object:
        raise BackendBindRefused(BIND_CAUSE_STORE_UNAVAILABLE, "could not reach the store or log in to it")

    _select(monkeypatch, unreachable)
    assert _run(tmp_path) == 2
    err = capsys.readouterr().err
    assert "not advanced" in err
    assert "could not reach the store" in err


# --- the command line ---------------------------------------------------------


@pytest.mark.parametrize(
    ("reason", "said"),
    [
        ("", "not blank"),
        ("  ", "not blank"),
        ("x" * 501, "at most 500 characters"),
        ("line one\nline two", "one line of printable text"),
        ("\x1b[2Jcleared", "one line of printable text"),
        ("half \udcff", "UTF-8"),
    ],
    ids=["empty", "blank", "too_long", "two_lines", "escape", "not_utf8"],
)
def test_a_reason_the_store_or_a_terminal_cannot_take_is_a_usage_error(
    store: _Store, tmp_path: Path, capsys: pytest.CaptureFixture[str], reason: str, said: str
) -> None:
    with pytest.raises(SystemExit) as stop:
        _run(tmp_path, reason=reason)
    assert stop.value.code == 2
    err = capsys.readouterr().err
    assert said in err
    assert "\x1b" not in err
    assert store.tenants == []


def test_the_longest_reason_the_store_takes_is_passed_on(store: _Store, tmp_path: Path) -> None:
    assert _run(tmp_path, reason="é" * 500) == 0
    assert store.reasons == ["é" * 500]


@pytest.mark.parametrize(
    ("arguments", "said"),
    [
        (["--advance-epoch"], "--advance-epoch requires --reason"),
        (["--reason", _REASON], "--reason requires --advance-epoch"),
        (["--rotate-secret", "--reason", _REASON], "--reason requires --advance-epoch"),
    ],
)
def test_the_mode_and_its_reason_come_together(
    store: _Store, tmp_path: Path, capsys: pytest.CaptureFixture[str], arguments: list[str], said: str
) -> None:
    with pytest.raises(SystemExit) as stop:
        coherence_coordinator.main(["--root", str(tmp_path), *arguments])
    assert stop.value.code == 2
    assert said in capsys.readouterr().err


@pytest.mark.parametrize(
    "flag", ["--check-store", "--rotate-secret", "--prepare-for-migration", "--no-detach", "--_daemonized"]
)
def test_an_advance_never_combines_with_another_mode(
    store: _Store, tmp_path: Path, capsys: pytest.CaptureFixture[str], flag: str
) -> None:
    with pytest.raises(SystemExit) as stop:
        _run(tmp_path, flag)
    assert stop.value.code == 2
    assert f"--advance-epoch cannot be combined with {flag}" in capsys.readouterr().err
    assert store.tenants == []


def test_outside_a_git_repository_without_a_root_it_exits_1(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(coherence_coordinator, "find_coordinator_root", lambda: None)
    assert coherence_coordinator.main(["--advance-epoch", "--reason", _REASON]) == 1
    assert "not in a git repository" in capsys.readouterr().err
