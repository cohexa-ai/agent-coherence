# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What the session routes say of files a batch expects to be new, and that the
commit looks again.

Opening a session answers one word for each path the opener asks about, and
nothing more than before when it asks about none. The word is advice: what is
recorded between it and the commit refuses the batch all the same.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from ccs.adapters.claude_code import coordinator_server
from ccs.core.exceptions import CoherenceError
from tests.test_basis_gate_http import _desk_at
from tests.test_claude_code_coordinator_server import _bytes_hash, _PlanDesk

_PLAN = "plan.md"
_UNTRACKED = "src/main.py"


@pytest.fixture
def desk(tmp_path: Path) -> Iterator[_PlanDesk]:
    with _desk_at(tmp_path, strict=False) as warn_desk:
        yield warn_desk


def _begin(desk: _PlanDesk, read_set: list[str], **fields: object) -> tuple[int, dict]:
    return desk.client.post("/session/begin", {"session_id": str(uuid.uuid4()), "read_set": read_set, **fields})


def _state(desk: _PlanDesk, path: str = _PLAN) -> str:
    status, answer = _begin(desk, [path], must_be_new=[path])
    assert (status, list(answer["new_files"])) == (200, [path])
    return answer["new_files"][path]


def _commit(desk: _PlanDesk, *, mark: object = True, before: object = None) -> tuple[int, dict]:
    sid = str(uuid.uuid4())
    _status, begun = desk.client.post("/session/begin", {"session_id": sid, "read_set": [_PLAN]})
    if callable(before):
        before()
    write = {"path": _PLAN, "content": "made\n", "must_be_new": mark}
    return desk.client.post(
        "/session/commit_all", {"session_id": sid, "session_token": begun["session_token"], "writes": [write]})


def _version(desk: _PlanDesk) -> int:
    registry = desk.coordinator.registry
    return registry.get_artifact(registry.lookup_artifact_id_by_name(_PLAN)).version


def test_a_path_nobody_recorded_is_new_however_often_it_was_asked_about(desk: _PlanDesk) -> None:
    assert [_state(desk), _state(desk)] == ["new", "new"]


@pytest.mark.parametrize("opened", ["an edit", "a read that sends no hash"])
def test_a_path_without_recorded_content_is_still_new(opened: str, desk: _PlanDesk) -> None:
    if opened == "an edit":
        desk.edit(str(uuid.uuid4()))
    else:
        desk.read(str(uuid.uuid4()), content_hash=None)
    assert _state(desk) == "new"


def test_a_path_somebody_read_is_recorded_at_the_same_version(desk: _PlanDesk) -> None:
    desk.read(str(uuid.uuid4()))
    assert (_state(desk), _version(desk)) == ("recorded", 1)


def test_a_path_somebody_committed_is_recorded(desk: _PlanDesk) -> None:
    desk.commit(str(uuid.uuid4()), b"v2\n")
    assert _state(desk) == "recorded"


def test_a_path_the_coordinator_does_not_track_is_called_that(desk: _PlanDesk) -> None:
    assert _state(desk, _UNTRACKED) == "untracked"


def test_a_look_that_fails_leaves_no_session_open(desk: _PlanDesk, monkeypatch: pytest.MonkeyPatch) -> None:
    """The caller gets no token, so it could never close one."""
    opened: list[object] = []
    begin = desk.coordinator.service.begin_session

    def recording(**kwargs: Any) -> object:
        opened.append(kwargs)
        return begin(**kwargs)

    def lost(*_args: object, **_kwargs: object) -> str:
        raise CoherenceError("the store did not answer")

    monkeypatch.setattr(desk.coordinator.service, "begin_session", recording)
    assert "session_token" in _begin(desk, [_PLAN], must_be_new=[_PLAN])[1]
    assert len(opened) == 1
    monkeypatch.setattr(coordinator_server, "file_state", lost)
    assert "session_token" not in _begin(desk, [_PLAN], must_be_new=[_PLAN])[1]
    assert len(opened) == 1


def test_only_the_paths_asked_about_are_answered(desk: _PlanDesk) -> None:
    status, answer = _begin(desk, [_PLAN, _UNTRACKED], must_be_new=[_UNTRACKED])
    assert (status, answer["new_files"]) == (200, {_UNTRACKED: "untracked"})
    for fields in ({}, {"must_be_new": []}):
        status, answer = _begin(desk, [_PLAN], **fields)
        assert status == 200 and "new_files" not in answer


@pytest.mark.parametrize("asked", [None, _PLAN, True, {_PLAN: True}, [1], [[_PLAN]]], ids=repr)
def test_what_is_no_list_of_paths_is_a_bad_request(asked: object, desk: _PlanDesk) -> None:
    assert _begin(desk, [_PLAN], must_be_new=asked) == (
        400, {"error": "must_be_new must be a list of repo-relative path strings"})


def test_a_path_the_session_is_not_opened_over_is_a_bad_request(desk: _PlanDesk) -> None:
    assert _begin(desk, [_PLAN], must_be_new=[_UNTRACKED]) == (
        400, {"error": "must_be_new names a path that is not in read_set"})
    assert desk.coordinator.registry.lookup_artifact_id_by_name(_PLAN) is None, "refused before it registers"


@pytest.mark.parametrize("mark", [None, "true", 1, [True]], ids=repr)
def test_a_mark_that_is_neither_true_nor_false_is_a_bad_request(mark: object, desk: _PlanDesk) -> None:
    assert _commit(desk, mark=mark) == (400, {"error": "must_be_new of a write must be true or false"})
    assert _version(desk) == 1


def test_a_marked_write_lands_on_a_path_nobody_recorded(desk: _PlanDesk) -> None:
    status, answer = _commit(desk)
    assert (status, answer["ok"], answer["versions"]) == (200, True, {_PLAN: 2})


@pytest.mark.parametrize(("mark", "lands"), [(True, False), (False, True)])
def test_content_recorded_after_the_session_opened_refuses_a_marked_write_alone(
    mark: bool, lands: bool, desk: _PlanDesk
) -> None:
    """A first read records the content and leaves the version where it was, so
    without the mark the batch lands over it."""

    def first_read() -> None:
        desk.read(str(uuid.uuid4()), content_hash=_bytes_hash(b"theirs"))

    status, answer = _commit(desk, mark=mark, before=first_read)
    assert (status, answer["ok"], _version(desk)) == (200, lands, 2 if lands else 1)
    if not lands:
        assert answer["per_artifact"] == {_PLAN: {"reason": "version_mismatch", "current_version": 1}}
