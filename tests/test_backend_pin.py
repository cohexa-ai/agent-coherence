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

import hashlib
import json
import re
import socket
import stat
from collections.abc import Callable
from pathlib import Path

import pytest

from ccs.adapters.claude_code import backend_pin
from ccs.adapters.claude_code.backend_pin import (
    PIN_FILE_NAME,
    BackendPin,
    HostIdentity,
    host_stamp,
    mint_tenant,
    pin_path,
    read_pin,
    stamp_of,
    write_pin,
)
from ccs.core.disk_spelling import native_spelling
from ccs.core.exceptions import BIND_CAUSE_PIN_UNREADABLE, BackendBindRefused

_TENANT = "ws-" + "0123456789abcdef" * 2
_FIELDS = {"kind": "postgres", "tenant": _TENANT, "root": "/srv/workspace", "host": "f" * 64}


def _this_workspace_pin(root: Path) -> BackendPin:
    return BackendPin("postgres", mint_tenant(), native_spelling(root), host_stamp())


def test_a_pin_round_trips_at_mode_0600_with_no_temporary_left(tmp_path: Path) -> None:
    pin = _this_workspace_pin(tmp_path)
    write_pin(tmp_path, pin)
    path = pin_path(tmp_path)
    assert read_pin(tmp_path) == pin
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert json.loads(path.read_bytes()) == {"kind": "postgres", "tenant": pin.tenant, "root": pin.root, "host": pin.host}
    assert [entry.name for entry in path.parent.iterdir()] == [PIN_FILE_NAME]


@pytest.mark.parametrize("coherence_exists", [False, True], ids=["no_coherence_dir", "empty_coherence_dir"])
def test_a_workspace_without_a_pin_reads_none(coherence_exists: bool, tmp_path: Path) -> None:
    if coherence_exists:
        (tmp_path / ".coherence").mkdir()
    assert read_pin(tmp_path) is None


def test_each_minted_tenant_is_new_and_of_the_pinned_shape() -> None:
    first, second = mint_tenant(), mint_tenant()
    assert first != second
    assert all(re.fullmatch(r"ws-[0-9a-f]{32}", tenant) for tenant in (first, second))


def _text(text: str) -> Callable[[Path], None]:
    return lambda path: path.write_text(text)


def _link_to_a_pin(path: Path) -> None:
    target = path.parent.parent / "elsewhere.json"
    target.write_text(json.dumps(_FIELDS))
    path.symlink_to(target)


_UNREADABLE: dict[str, Callable[[Path], None]] = {
    "unknown_kind": _text(json.dumps({**_FIELDS, "kind": "sqlite"})),
    "extra_key": _text(json.dumps({**_FIELDS, "note": "x"})),
    "missing_host": _text(json.dumps({key: value for key, value in _FIELDS.items() if key != "host"})),
    "non_string_tenant": _text(json.dumps({**_FIELDS, "tenant": 7})),
    "tenant_not_minted": _text(json.dumps({**_FIELDS, "tenant": ""})),
    "not_an_object": _text(json.dumps([_FIELDS])),
    "invalid_json": _text('{"kind": "postgres", "tenant": "' + _TENANT),
    "deeply_nested_json": _text("[" * 16000),
    "symlink": _link_to_a_pin,
}


@pytest.mark.parametrize("case", list(_UNREADABLE))
def test_anything_but_exactly_a_pin_at_its_name_is_unreadable(case: str, tmp_path: Path) -> None:
    path = pin_path(tmp_path)
    path.parent.mkdir()
    _UNREADABLE[case](path)
    with pytest.raises(BackendBindRefused) as info:
        read_pin(tmp_path)
    err = info.value
    assert err.cause == BIND_CAUSE_PIN_UNREADABLE
    assert str(path) in err.detail and "after draining" in err.detail
    assert "delete" not in err.detail.lower()
    # The line names the file, never what it holds, and keeps no decode error.
    assert _TENANT not in str(err) and _TENANT not in repr(err)
    assert err.__context__ is None and err.__cause__ is None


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
