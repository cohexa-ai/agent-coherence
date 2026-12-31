# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The workspace's backend pin and the host stamp it carries.

The pin fixes a workspace's backend and tenant once it has served from
Postgres, so anything at its name that is not exactly a pin refuses the start
rather than being guessed at. The checks a start runs on the pin are driven
through the server in ``tests/test_registry_selection.py``. These tests need
no driver and no store.
"""

from __future__ import annotations

import errno
import hashlib
import json
import re
import socket
import stat
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from uuid import UUID

import pytest

from ccs.adapters.claude_code import backend_pin
from ccs.adapters.claude_code.backend_pin import (
    PIN_FILE_NAME,
    HostIdentity,
    host_stamp,
    mint_tenant,
    pin_path,
    read_pin,
    stamp_of,
    write_pin,
)
from ccs.coordinator import backend_selection
from ccs.core.exceptions import (
    BIND_CAUSE_CONFIG,
    BIND_CAUSE_PIN_UNREADABLE,
    BIND_CAUSE_STORE_REFUSED,
    BackendBindRefused,
)
from tests.workspace_pin_helpers import pin_for

_TENANT = "ws-" + "0123456789abcdef" * 2
_HOST = "f" * 64
_STORE = "fedcba9876543210" * 2
_FIELDS = {"format": 1, "kind": "postgres", "tenant": _TENANT, "root": "/srv/workspace", "host": _HOST, "store": _STORE}
_EARLIER_FIELDS = {key: value for key, value in _FIELDS.items() if key not in ("format", "store")}

_GENERIC = "is not a backend pin this coordinator can read"
_EARLIER = "earlier pin format"
_LATER = "later release"


def test_a_pin_round_trips_at_mode_0600_with_no_temporary_left(tmp_path: Path) -> None:
    pin = pin_for(tmp_path)
    write_pin(tmp_path, pin)
    path = pin_path(tmp_path)
    assert read_pin(tmp_path) == pin
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    written = json.loads(path.read_bytes())
    assert written == {
        "format": 1, "kind": "postgres", "tenant": pin.tenant, "root": pin.root, "host": pin.host, "store": pin.store
    }
    assert type(written["format"]) is int
    assert [entry.name for entry in path.parent.iterdir()] == [PIN_FILE_NAME]


@pytest.mark.parametrize(
    "fields",
    [
        {"store": ""},
        {"store": _STORE.upper()},
        {"store": str(UUID(_STORE))},
        {"store": _STORE[:31]},
        {"format": True},
        {"format": 2},
        {"kind": "sqlite"},
    ],
    ids=["empty_store", "uppercase_store", "hyphenated_store", "short_store", "format_true", "format_2", "sqlite"],
)
def test_a_pin_its_own_reader_would_refuse_is_never_written(fields: dict[str, object], tmp_path: Path) -> None:
    """The writer checks the bytes it is about to write with the reader's own
    parse, before it creates anything: a pin is only ever written whole and
    readable."""
    with pytest.raises(ValueError):
        write_pin(tmp_path, replace(pin_for(tmp_path), **fields))
    assert not (tmp_path / ".coherence").exists()


@pytest.mark.parametrize("coherence_exists", [False, True], ids=["no_coherence_dir", "empty_coherence_dir"])
def test_a_workspace_without_a_pin_reads_none(coherence_exists: bool, tmp_path: Path) -> None:
    if coherence_exists:
        (tmp_path / ".coherence").mkdir()
    assert read_pin(tmp_path) is None


def test_each_minted_tenant_is_new_and_of_the_pinned_shape() -> None:
    first, second = mint_tenant(), mint_tenant()
    assert first != second
    assert all(re.fullmatch(r"ws-[0-9a-f]{32}", tenant) for tenant in (first, second))


def _json(fields: object) -> Callable[[Path], None]:
    return lambda path: path.write_text(json.dumps(fields))


def _text(text: str) -> Callable[[Path], None]:
    return lambda path: path.write_text(text)


def _link_to_a_pin(path: Path) -> None:
    target = path.parent.parent / "elsewhere.json"
    target.write_text(json.dumps(_FIELDS))
    path.symlink_to(target)


def _without(*keys: str) -> dict[str, object]:
    return {key: value for key, value in _FIELDS.items() if key not in keys}


_UNREADABLE: dict[str, tuple[Callable[[Path], None], str]] = {
    "unknown_kind": (_json({**_FIELDS, "kind": "sqlite"}), _GENERIC),
    "extra_key": (_json({**_FIELDS, "note": "x"}), _GENERIC),
    "missing_host": (_json(_without("host")), _GENERIC),
    "missing_store": (_json(_without("store")), _GENERIC),
    "non_string_tenant": (_json({**_FIELDS, "tenant": 7}), _GENERIC),
    "tenant_not_minted": (_json({**_FIELDS, "tenant": ""}), _GENERIC),
    "not_an_object": (_json([_FIELDS]), _GENERIC),
    "invalid_json": (_text('{"kind": "postgres", "tenant": "' + _TENANT), _GENERIC),
    "deeply_nested_json": (_text("[" * 16000), _GENERIC),
    "symlink": (_link_to_a_pin, _GENERIC),
    # JSON true and 1.0 both compare equal to 1.
    "format_true": (_json({**_FIELDS, "format": True}), _GENERIC),
    "format_float": (_json({**_FIELDS, "format": 1.0}), _GENERIC),
    "format_string": (_json({**_FIELDS, "format": "1"}), _GENERIC),
    "format_null": (_json({**_FIELDS, "format": None}), _GENERIC),
    "format_zero": (_json({**_FIELDS, "format": 0}), _GENERIC),
    "format_negative": (_json({**_FIELDS, "format": -1}), _GENERIC),
    "format_missing": (_json(_without("format")), _GENERIC),
    "duplicated_store": (_text(json.dumps(_FIELDS)[:-1] + f', "store": "{_STORE}"}}'), _GENERIC),
    "duplicated_format": (_text(json.dumps(_FIELDS)[:-1] + ', "format": 1}'), _GENERIC),
    "hyphenated_store": (_json({**_FIELDS, "store": str(UUID(_STORE))}), _GENERIC),
    "uppercase_store": (_json({**_FIELDS, "store": _STORE.upper()}), _GENERIC),
    "short_store": (_json({**_FIELDS, "store": _STORE[:31]}), _GENERIC),
    "long_store": (_json({**_FIELDS, "store": _STORE + "0"}), _GENERIC),
    "non_hex_store": (_json({**_FIELDS, "store": "g" * 32}), _GENERIC),
    "null_store": (_json({**_FIELDS, "store": None}), _GENERIC),
    "empty_store": (_json({**_FIELDS, "store": ""}), _GENERIC),
    "earlier_shape_and_an_extra_key": (_json({**_EARLIER_FIELDS, "note": "x"}), _GENERIC),
    "earlier_shape_unknown_kind": (_json({**_EARLIER_FIELDS, "kind": "sqlite"}), _GENERIC),
    "earlier_shape_tenant_not_minted": (_json({**_EARLIER_FIELDS, "tenant": "tenant_one"}), _GENERIC),
    "earlier_shape_non_string_host": (_json({**_EARLIER_FIELDS, "host": 7}), _GENERIC),
    "earlier_shape_duplicated_kind": (_text(json.dumps(_EARLIER_FIELDS)[:-1] + ', "kind": "postgres"}'), _GENERIC),
    "earlier_format": (_json(_EARLIER_FIELDS), _EARLIER),
    "later_format": (_json({**_FIELDS, "format": 2}), _LATER),
    "later_format_other_keys": (_json({"format": 2, "kind": "postgres", "stores": [_STORE, _TENANT, _HOST]}), _LATER),
    "later_format_alone": (_json({"format": 3}), _LATER),
    "later_format_far_ahead": (_json({**_FIELDS, "format": 2**70}), _LATER),
}


@pytest.mark.parametrize("case", list(_UNREADABLE))
def test_anything_but_exactly_a_pin_at_its_name_is_unreadable(case: str, tmp_path: Path) -> None:
    path = pin_path(tmp_path)
    path.parent.mkdir()
    write, words = _UNREADABLE[case]
    write(path)
    with pytest.raises(BackendBindRefused) as info:
        read_pin(tmp_path)
    err = info.value
    assert err.cause == BIND_CAUSE_PIN_UNREADABLE
    assert str(path) in err.detail and "after draining" in err.detail
    assert [phrase in err.detail for phrase in (_GENERIC, _EARLIER, _LATER)].count(True) == 1
    assert words in err.detail
    assert not any(word in err.detail.lower() for word in ("delete", "drop", "state.db"))
    # The line names the file, never what it holds, and keeps no decode error.
    for value in (_TENANT, _HOST, _STORE, _STORE.upper()):
        assert value not in str(err) and value not in repr(err)
    assert err.__context__ is None and err.__cause__ is None


def test_a_later_release_pin_names_both_remedies(tmp_path: Path) -> None:
    path = pin_path(tmp_path)
    path.parent.mkdir()
    path.write_text(json.dumps({**_FIELDS, "format": 2}))
    with pytest.raises(BackendBindRefused) as info:
        read_pin(tmp_path)
    detail = info.value.detail
    assert "with that release" in detail
    assert f"remove {path} after draining" in detail


def test_the_stamp_is_the_sha256_hex_of_the_machine_id_and_the_hostname() -> None:
    """Pinned, since every pin written carries it: a change would read every
    pinned workspace as moved."""
    assert stamp_of(HostIdentity("4f1d", "build-07")) == hashlib.sha256(b"4f1d\nbuild-07").hexdigest()


def test_without_a_machine_id_the_stamp_is_taken_from_the_hostname_alone(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(backend_pin, "MACHINE_ID_FILE", tmp_path / "machine-id")
    first, second = host_stamp(), host_stamp()
    assert first == second == stamp_of(HostIdentity("", socket.gethostname()))


def test_a_machine_id_where_present_feeds_the_stamp(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    machine_id = tmp_path / "machine-id"
    machine_id.write_text("4f1d0c2e9a7b4e1f8d3c6b5a49372819\n")
    monkeypatch.setattr(backend_pin, "MACHINE_ID_FILE", machine_id)
    assert host_stamp() == stamp_of(HostIdentity("4f1d0c2e9a7b4e1f8d3c6b5a49372819", socket.gethostname()))
    assert host_stamp() != stamp_of(HostIdentity("", socket.gethostname()))


def test_write_pin_never_replaces_an_existing_pin(tmp_path: Path) -> None:
    first = pin_for(tmp_path)
    write_pin(tmp_path, first)
    second = replace(pin_for(tmp_path), tenant="ws-" + "f" * 32)
    with pytest.raises(BackendBindRefused) as info:
        write_pin(tmp_path, second)
    err = info.value
    assert err.cause == BIND_CAUSE_STORE_REFUSED
    assert read_pin(tmp_path) == first
    assert str(pin_path(tmp_path)) in err.detail and "pinned tenant" in err.detail
    assert "remove" not in err.detail
    assert err.__context__ is None and err.__cause__ is None
    assert not any(word in err.detail.lower() for word in ("delete", "drop", "state.db"))
    assert [entry.name for entry in pin_path(tmp_path).parent.iterdir()] == [PIN_FILE_NAME]


def test_write_pin_does_not_replace_a_pin_written_after_the_sync(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    winner = pin_for(tmp_path)
    real_fsync = backend_pin.os.fsync
    calls = 0

    def fsync_then_race(fd: int) -> None:
        nonlocal calls
        real_fsync(fd)
        calls += 1
        if calls == 1:
            write_pin(tmp_path, winner)

    monkeypatch.setattr(backend_pin.os, "fsync", fsync_then_race)
    with pytest.raises(BackendBindRefused) as info:
        write_pin(tmp_path, pin_for(tmp_path))
    assert info.value.cause == BIND_CAUSE_STORE_REFUSED
    assert read_pin(tmp_path) == winner
    assert [entry.name for entry in pin_path(tmp_path).parent.iterdir()] == [PIN_FILE_NAME]


def test_write_pin_publishes_without_hard_links(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    link_calls = 0

    def no_link(src: object, dst: object, **kwargs: object) -> None:
        nonlocal link_calls
        link_calls += 1
        raise OSError(errno.EPERM, "hard links not supported")

    monkeypatch.setattr(backend_pin.os, "link", no_link)
    first = pin_for(tmp_path)
    write_pin(tmp_path, first)
    assert link_calls == 1
    assert read_pin(tmp_path) == first
    assert stat.S_IMODE(pin_path(tmp_path).stat().st_mode) == 0o600
    second = replace(first, tenant="ws-" + "f" * 32)
    with pytest.raises(BackendBindRefused) as info:
        write_pin(tmp_path, second)
    assert info.value.cause == BIND_CAUSE_STORE_REFUSED
    assert read_pin(tmp_path) == first
    assert [entry.name for entry in pin_path(tmp_path).parent.iterdir()] == [PIN_FILE_NAME]


# --- which store may serve beyond loopback --------------------------------------


class _Compares:
    compares_coordinator_epoch = True


class _InheritsIt(_Compares):
    pass


class _SaysNothing:
    pass


class _SaysNo(_Compares):
    compares_coordinator_epoch = False


class _SaysSomethingElse:
    compares_coordinator_epoch = 1


@pytest.mark.parametrize("backend", [_Compares, _InheritsIt])
def test_a_store_that_compares_the_epoch_may_serve_beyond_loopback(
    backend: type, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(backend_selection._BACKENDS, "sqlite", lambda: backend)
    backend_pin.refuse_uncompared_epoch("sqlite", "10.0.0.5")


@pytest.mark.parametrize("backend", [_SaysNothing, _SaysNo, _SaysSomethingElse])
def test_a_store_that_does_not_declare_it_may_not(backend: type, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(backend_selection._BACKENDS, "sqlite", lambda: backend)
    with pytest.raises(BackendBindRefused) as refused:
        backend_pin.refuse_uncompared_epoch("sqlite", "10.0.0.5")
    assert refused.value.cause == BIND_CAUSE_CONFIG
    told = str(refused.value)
    assert "CCS_REGISTRY_URL and CCS_REGISTRY_SCHEMA" in told and "10.0.0.5" not in told
    assert "not pinned to Postgres can serve on 127.0.0.1" in told, "a pinned one is refused there as well"


@pytest.mark.parametrize("address", ["127.0.0.1", "localhost"])
def test_on_loopback_no_store_is_asked(address: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(backend_selection._BACKENDS, "sqlite", lambda: pytest.fail("the store was asked"))
    backend_pin.refuse_uncompared_epoch("sqlite", address)


@pytest.mark.parametrize(("kind", "compares"), [("sqlite", False), ("postgres", True)])
def test_the_shipped_stores_declare_what_they_do(kind: str, compares: bool) -> None:
    assert backend_selection.backend_compares_epoch(kind) is compares
