# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The wire contract of a guarded pre-edit refused inside a landing window (#670).

A ``POST /hooks/pre-edit`` that sends ``on_commit_landing: "refuse"`` on a
strict path, decided in time while another session's compare-and-swap commit of
the file is recorded and its bytes have not replaced the file, is refused with
``commit_landing``. ``tests/fixtures/wire/pre_edit_commit_landing.json`` pins
that answer for a commit from version 1 to version 2: its keys, their order and
every value a client branches on. How long the refusal can last depends on when
it is asked, so its value is masked there and checked on its own: a JSON
integer, a whole number of seconds inside the 60 s bound, never a float, which
a client reading integers would refuse.

The corpus normaliser sorts keys, so a structure comparison alone would pass a
reordered body. The contract check therefore also compares the key order.

``/status`` advertises the refusal with ``pre_edit_commit_landing: true`` at
every tier, beside the two counters that show whether it fired.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Callable

import pytest

import ccs.adapters.claude_code.coordinator_server as server_module
from ccs.adapters.claude_code.auth import load_secret
from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer
from ccs.core.exceptions import OTHER_HOLDER_REASON
from tests.protocol_corpus.harness import IGNORED_SENTINEL, normalize_response
from tests.test_claude_code_coordinator_server import (
    _DEGRADE_DEADLINE_SEC,
    _GATE_ANSWER_BOUND_SEC,
    _OPERATOR_HEADER,
    _Background,
    _bytes_hash,
    _claimed,
    _Client,
    _hand_off,
    _HeldRegistryLock,
    _Session,
)

_CONTRACT = Path(__file__).parent / "fixtures" / "wire" / "pre_edit_commit_landing.json"
#: The one key whose value the contract leaves to each run.
_EXPIRY = "expires_in_sec"
#: FROZEN: the documented bound, in whole seconds.
_BOUND_SEC = 60
#: Carried only on a path with a transfer record, and then last.
_HANDOFF = "handoff"
#: Keys that would make the refusal read as a deny envelope or a degraded
#: admit, at any depth, and the key that would make it read as a stale answer,
#: at the top (the ``handoff`` key carries a ``status`` of its own).
_FORBIDDEN = frozenset({"hookSpecificOutput", "permissionDecision", "degraded"})
_STALE_STATUS = "status"
_PLAN = "plan.md"

#: FROZEN copy of a refusal in its wire key order, which the breaking changes
#: below start from.
_REFUSAL = {
    "ok": False,
    "reason": "commit_landing",
    "committed_version": 2,
    "expires_in_sec": 60,
}


@pytest.fixture
def live_coordinator(tmp_path: Path) -> Iterator[CoordinatorHTTPServer]:
    """A live coordinator with ``plan.md`` (``v1``) in strict mode."""
    (tmp_path / ".coherence").mkdir()
    (tmp_path / ".coherence" / "strict_mode.yaml").write_text(f"- {_PLAN}\n")
    (tmp_path / _PLAN).write_bytes(b"v1\n")
    server = CoordinatorHTTPServer(tmp_path, port=0, instance_id="commit-landing-contract")
    server.serve_in_thread()
    try:
        yield server
    finally:
        server.shutdown()


@pytest.fixture
def live_client(live_coordinator: CoordinatorHTTPServer) -> _Client:
    secret = load_secret(live_coordinator.coordinator_root)
    assert secret is not None
    return _Client("127.0.0.1", live_coordinator.port, secret)


def _raw_contract() -> dict:
    return json.loads(_CONTRACT.read_text(encoding="utf-8"))


def _structure(answer: dict) -> str:
    """``answer`` with the expiry's value masked and any ``handoff`` key left
    out, compared as JSON text: Python's ``0 == False`` would let a wrong wire
    type pass a dict comparison."""
    normalized = normalize_response(
        answer, ignore_keys=frozenset({_EXPIRY}), optional_keys=frozenset({_HANDOFF}))
    return json.dumps(normalized, sort_keys=True)


def _keys_at_any_depth(value: object) -> set[str]:
    if isinstance(value, dict):
        return set(value).union(*(_keys_at_any_depth(v) for v in value.values()))
    if isinstance(value, list):
        return set().union(*(_keys_at_any_depth(v) for v in value))
    return set()


def _contract_breaches(answer: dict, *, with_handoff: bool = False) -> list[str]:
    """The contract checks ``answer`` fails, by name; empty when it honours
    the contract. ``with_handoff`` expects the ``handoff`` key a path with a
    transfer record adds, after the contract's own keys."""
    expected_order = [*_raw_contract(), *([_HANDOFF] if with_handoff else [])]
    expiry = answer.get(_EXPIRY)
    checks = {
        "structure": _structure(answer) == _structure(_raw_contract()),
        "key order": list(answer) == expected_order,
        "expiry": type(expiry) is int and 0 < expiry <= _BOUND_SEC,
        "no envelope, stale or degraded marker": (
            not _FORBIDDEN & _keys_at_any_depth(answer) and _STALE_STATUS not in answer),
    }
    return [name for name, held in checks.items() if not held]


def _refused_inside_a_landing_window(client: _Client, committer: _Session, writer: _Session) -> dict:
    """``committer`` compare-and-swaps ``plan.md`` from version 1 to 2 and
    never writes the bytes; ``writer``'s guarded pre-edit is the answer."""
    status, read = client.post("/hooks/pre-read", {
        "session_id": committer.sid, "path": _PLAN, "content_hash": _bytes_hash(b"v1\n"),
    }, principal=committer.principal)
    # A first read reports the version on its own; a later one, in its summary.
    version = read.get("version", read.get("summary", {}).get("current_version"))
    assert status == 200 and version == 1, read
    status, won = client.post("/hooks/post-edit-cas", {
        "session_id": committer.sid, "path": _PLAN, "expected_version": 1,
        "content_hash": _bytes_hash(b"v2\n"),
    }, principal=committer.principal)
    assert status == 200 and (won.get("ok"), won.get("version")) == (True, 2), won
    status, answer = client.post("/hooks/pre-edit", {
        "session_id": writer.sid, "path": _PLAN, "on_commit_landing": "refuse",
    }, principal=writer.principal)
    assert status == 200, answer
    return answer


def test_the_contract_masks_only_the_expiry() -> None:
    """The committed contract leaves the expiry's value open and nothing else,
    so it cannot quietly stop pinning a key a client reads."""
    raw = _raw_contract()
    masked = [k for k, v in raw.items() if v == IGNORED_SENTINEL]
    assert masked == [_EXPIRY], f"the contract masks {masked}"


def test_a_live_refusal_honours_the_contract(live_client: _Client) -> None:
    """What the route sends a guarded pre-edit inside another session's
    landing window is the contract's shape.

    Prevents a client that matches on the fixture meeting a different body:
    a deny envelope, a stale answer, or an expiry it cannot read."""
    answer = _refused_inside_a_landing_window(
        live_client, _claimed(live_client), _claimed(live_client))

    assert _contract_breaches(answer) == [], answer


def test_a_live_refusal_on_a_path_with_a_transfer_record_ends_with_the_handoff_key(
    live_client: _Client,
) -> None:
    """On a path with a transfer record, a bystander's refusal has the
    contract's keys in order, then ``handoff`` as the one extra key, last.

    Prevents the transfer record's key landing among the contract's keys,
    which a client reading the body in order would trip over."""
    giver, successor, bystander = (_claimed(live_client) for _ in range(3))
    _hand_off(live_client, giver, successor, _PLAN)

    answer = _refused_inside_a_landing_window(live_client, successor, bystander)

    assert _contract_breaches(answer, with_handoff=True) == [], answer


def test_the_frozen_refusal_honours_the_contract() -> None:
    """The breaking changes below start from a body that honours the
    contract, so each one's failure is the change's doing."""
    assert _contract_breaches(_REFUSAL) == []


def _reordered(answer: dict) -> dict:
    return dict(reversed(list(answer.items())))


def _without(key: str) -> Callable[[dict], dict]:
    def change(answer: dict) -> dict:
        return {k: v for k, v in answer.items() if k != key}
    return change


def _with(key: str, value: object) -> Callable[[dict], dict]:
    def change(answer: dict) -> dict:
        return {**answer, key: value}
    return change


#: The first passes the structure comparison alone, and the expiry changes
#: pass it too: the normaliser sorts keys and masks the expiry whatever it is.
_BREAKING_CHANGES: list[tuple[str, Callable[[dict], dict]]] = [
    ("reordered-keys", _reordered),
    ("float-expiry", _with(_EXPIRY, 60.0)),
    ("string-expiry", _with(_EXPIRY, "60")),
    ("bool-expiry", _with(_EXPIRY, True)),
    ("zero-expiry", _with(_EXPIRY, 0)),
    ("expiry-past-the-bound", _with(_EXPIRY, 61)),
    ("missing-expiry", _without(_EXPIRY)),
    ("hook-specific-output", _with(
        "hookSpecificOutput", {"hookEventName": "PreToolUse", "permissionDecision": "deny"})),
    ("stale-status", _with("status", "stale")),
    ("degraded", _with("degraded", True)),
    ("ok-zero", _with("ok", 0)),
    ("other-reason", _with("reason", OTHER_HOLDER_REASON)),
    ("string-version", _with("committed_version", "2")),
    ("missing-version", _without("committed_version")),
]


@pytest.mark.parametrize(
    "change", [c for _, c in _BREAKING_CHANGES], ids=[name for name, _ in _BREAKING_CHANGES])
def test_the_contract_catches_a_changed_key_order_or_value(
    change: Callable[[dict], dict],
) -> None:
    """A key reordered, added or dropped, or a value a client branches on
    changed, no longer honours the contract."""
    changed = change(_REFUSAL)
    assert _contract_breaches(changed) != [], changed


_TIERS = [
    ("/status", None),
    ("/status?detail=metrics", None),
    ("/status?detail=full", _OPERATOR_HEADER),
]
_COUNTERS = ("pre_edit_commit_landing_refusals_total", "commit_landing_expired_admits_total")


def _advertises_the_guard(body: dict) -> bool:
    return body.get("pre_edit_commit_landing") is True and all(
        type(body.get(counter)) is int for counter in _COUNTERS)


@pytest.mark.parametrize("query, headers", _TIERS, ids=["minimal", "metrics", "full"])
def test_every_status_tier_advertises_the_guard_and_its_counters(
    query: str, headers: dict | None, live_client: _Client,
) -> None:
    """A client reads ``pre_edit_commit_landing`` to tell this coordinator
    from one that ignores the key and admits the write. It is JSON ``true``,
    not a truthy value, at every tier, beside the refusal and expired-admit
    counts, which a refusal moves.

    Prevents a client that reads one tier finding nothing there."""
    status, before = live_client.get(query, headers_override=headers)
    assert status == 200 and _advertises_the_guard(before), before
    _refused_inside_a_landing_window(live_client, _claimed(live_client), _claimed(live_client))

    status, after = live_client.get(query, headers_override=headers)

    assert status == 200 and _advertises_the_guard(after), after
    assert after[_COUNTERS[0]] == before[_COUNTERS[0]] + 1
    assert after[_COUNTERS[1]] == before[_COUNTERS[1]]


@pytest.mark.parametrize(
    "query, headers",
    [("/status", None), ("/status?detail=full", _OPERATOR_HEADER)],
    ids=["minimal", "full"],
)
def test_a_degraded_status_still_advertises_the_guard(
    query: str,
    headers: dict | None,
    live_coordinator: CoordinatorHTTPServer,
    live_client: _Client,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A registry read that timed out still answers the key and the counters:
    they are facts about this build and this process, so a busy registry
    cannot change them."""
    monkeypatch.setattr(server_module, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    with _HeldRegistryLock(live_coordinator) as held:
        answer = _Background(live_client, query, headers=headers)
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        held.release()
    status, body = answer.result()
    assert answered, "/status did not answer while the registry lock was held"
    assert (status, body["degraded"]) == (200, True)
    assert _advertises_the_guard(body), body
