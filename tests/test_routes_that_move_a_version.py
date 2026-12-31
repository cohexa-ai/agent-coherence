# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Every route that moves an existing file to a new version.

A client that names no coordinator epoch is held off by what else its commit
has to bring: the version it read, or the write grant it holds. That is all
that stands between a client from before an advance and the file, wherever no
number is required. So a route that moves a version refuses a request that
brings neither, except the one that registers a restore, whose checkpoint is
claimed once. A new route has to be entered here, on one side or the other.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from ccs.adapters.claude_code.coordinator_server import _ROUTES
from tests.test_basis_gate_http import _desk_at
from tests.test_claude_code_coordinator_server import _bytes_hash, _degrade_body, _explicit_claim, _PlanDesk, _Session

_Route = tuple[str, str]
_PLAN, _NEW = "plan.md", _bytes_hash(b"mine\n")
_RESTORES: _Route = ("POST", "/workspace/restore/register")


def _held(desk: _PlanDesk, sid: str) -> dict:
    desk.edit(sid)
    return {"path": _PLAN, "content_hash": _NEW, "success": True}


def _session(desk: _PlanDesk, sid: str) -> dict:
    _status, begun = desk.client.post("/session/begin", {"session_id": sid, "read_set": [_PLAN]})
    return {"session_token": begun["session_token"]}


def _checkpoint(desk: _PlanDesk, sid: str) -> dict:
    member = {"member_path": _PLAN, "native_token": "v1", "fingerprint": _NEW, "captured_at": 1.0}
    made = {"session_id": sid, "name": "before", "window_min": 1.0, "window_max": 1.0, "members": [member]}
    _status, answer = desk.client.post("/workspace/checkpoint", made)
    return {"checkpoint_id": answer["checkpoint_id"], "writes": [{"member_path": _PLAN, "fingerprint": _NEW}]}


#: What a good request brings, and the same request without a version or grant.
_Requests = tuple[Callable[[_PlanDesk, str], dict], Callable[[dict], dict]]
_MOVES: dict[_Route, _Requests] = {
    ("POST", "/hooks/post-edit"): (
        _held,
        lambda good: good,  # sent for a session that holds no grant
    ),
    ("POST", "/hooks/post-edit-cas"): (
        lambda desk, sid: {"path": _PLAN, "content_hash": _NEW, "success": True, "expected_version": 1},
        lambda good: {key: value for key, value in good.items() if key != "expected_version"},
    ),
    ("POST", "/session/commit"): (
        lambda desk, sid: {**_session(desk, sid), "path": _PLAN, "content": "mine\n"},
        lambda good: {key: value for key, value in good.items() if key != "session_token"},
    ),
    ("POST", "/session/commit_all"): (
        lambda desk, sid: {**_session(desk, sid), "writes": [{"path": _PLAN, "content": "mine\n"}]},
        lambda good: {key: value for key, value in good.items() if key != "session_token"},
    ),
    ("POST", "/basis/commit"): (
        lambda desk, sid: {
            "basis": [{"path": _PLAN, "version": 1}], "target": {"path": _PLAN, "version": 1}, "content_hash": _NEW,
        },
        lambda good: {**good, "target": {"path": _PLAN}},
    ),
}
#: Gives back every write grant and stops the coordinator. It writes no version,
#: and no other route can be asked after it.
_STOPS: _Route = ("POST", "/admin/prepare-for-migration")
_LEAVES = sorted(set(_ROUTES) - set(_MOVES) - {_RESTORES, _STOPS})
_KNOWN = {
    "/hooks/pre-read", "/hooks/effect-fence", "/hooks/pre-edit", "/hooks/session-stop", "/hooks/session-start",
    "/hooks/pre-bash", "/hooks/pre-grep", "/policy/track", "/policy/untrack", "/session/begin", "/session/read",
    "/session/heartbeat", "/principal/claim", "/handoff/transfer", "/handoff/accept", "/handoff/decline",
    "/handoff/withdraw", "/basis/check", "/hooks/effect-begin", "/hooks/effect-settle", "/hooks/effect-record",
    "/workspace/checkpoint", "/workspace/checkpoints", "/workspace/restore/status", "/workspace/restore/member",
    "/status",
}


@pytest.fixture
def desk(tmp_path: Path) -> Iterator[_PlanDesk]:
    with _desk_at(tmp_path, strict=False) as warn_desk:
        warn_desk.read(str(uuid.uuid4()))
        yield warn_desk


def _version(desk: _PlanDesk) -> int:
    registry = desk.coordinator.registry
    return registry.get_artifact(registry.lookup_artifact_id_by_name(_PLAN)).version


def _send(desk: _PlanDesk, route: _Route, sid: str, body: dict) -> dict:
    return desk.client.post(route[1], {"session_id": sid, **body})[1]


def _landed(answer: dict) -> bool:
    return answer.get("ok") is True or answer.get("answer") == "proceed"


def test_every_route_says_whether_it_moves_a_version() -> None:
    assert {path for _method, path in _LEAVES} == _KNOWN, "enter a new route here, with the requests that show it"


@pytest.mark.parametrize("route", [*_MOVES, _RESTORES], ids=lambda route: route[1].strip("/"))
def test_each_route_that_moves_a_version_reads_the_epoch_a_request_names(route: _Route, desk: _PlanDesk) -> None:
    sid = str(uuid.uuid4())
    body = (_checkpoint if route == _RESTORES else _MOVES[route][0])(desk, sid)
    answer = _send(desk, route, sid, {**body, "epoch_token": 5})
    assert "epoch_token" in answer["error"] and _version(desk) == 1


@pytest.mark.parametrize("route", _MOVES, ids=lambda route: route[1].strip("/"))
def test_a_commit_that_brings_neither_a_version_nor_a_grant_moves_nothing(route: _Route, desk: _PlanDesk) -> None:
    good, without = _MOVES[route]
    body = good(desk, str(uuid.uuid4()))
    answer = _send(desk, route, str(uuid.uuid4()), without(body))
    assert not _landed(answer) and _version(desk) == 1, answer


@pytest.mark.parametrize("route", _MOVES, ids=lambda route: route[1].strip("/"))
def test_the_same_commit_with_it_moves_the_version(route: _Route, desk: _PlanDesk) -> None:
    sid = str(uuid.uuid4())
    answer = _send(desk, route, sid, _MOVES[route][0](desk, sid))
    assert _landed(answer) and _version(desk) == 2, answer


def test_a_member_of_a_batch_from_outside_its_session_needs_a_version(desk: _PlanDesk) -> None:
    """The session's cut has the versions of its own files only."""
    sid = str(uuid.uuid4())
    _status, begun = desk.client.post("/session/begin", {"session_id": sid, "read_set": ["CLAUDE.md"]})
    writes = [{"path": _PLAN, "content": "mine\n"}]
    for route, fields in (("commit_all", {"writes": writes}), ("commit", writes[0])):
        answer = _send(desk, ("POST", f"/session/{route}"), sid, {"session_token": begun["session_token"], **fields})
        assert not _landed(answer) and _version(desk) == 1, answer


def test_registering_a_restore_needs_neither_and_happens_once(desk: _PlanDesk) -> None:
    sid = str(uuid.uuid4())
    body = _checkpoint(desk, sid)
    answers = [_send(desk, _RESTORES, sid, body) for _ in range(2)]
    assert _landed(answers[0]) and _version(desk) == 2, answers


@pytest.mark.parametrize("route", _LEAVES, ids=lambda route: route[1].strip("/"))
def test_no_other_route_moves_a_version(route: _Route, desk: _PlanDesk) -> None:
    """Asked about the file itself, by a session that holds it for writing."""
    sid = str(uuid.uuid4())
    principal = _explicit_claim(desk.client, sid)
    desk.edit(_Session(sid, principal))
    if route[0] == "GET":
        status, answer = desk.client.get(route[1])
    else:
        body = {"paths": [_PLAN]} if route[1].startswith("/policy/") else _degrade_body(route, sid)
        status, answer = desk.client.post(route[1], body, principal=principal)
    assert (status, _version(desk)) == (200, 1), answer
