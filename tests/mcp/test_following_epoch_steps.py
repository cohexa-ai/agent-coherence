# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents
# ruff: noqa: F401, F811 - the fixtures come from the volume's own tests

"""An agent that follows ``swg_write``'s step after a commit refused over the
coordinator epoch it names.

Such a refusal comes after the bytes are on disk. Each test reaches it through
the tool, takes the acts the step names, in order, and looks at what is on disk
and what is recorded.

What these do not prove: the shipped server cannot meet these refusals, because
it speaks only to a coordinator on this machine, which requires no number. The
volume here is made by hand, over https, and the coordinator compares the number
in front of its own commit, as a store that compares it would.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from typing import Any
from uuid import uuid4

import pytest

import ccs.adapters.coherent_volume as coherent_volume_module
from ccs.mcp.server import _do_reacquire, _do_read, _do_release, _do_status, _do_write, _do_write_cas
from ccs.mcp.session import SessionConfig
from tests.adapters.test_coherent_volume_epoch_token import (
    _Desk,
    certificates,
    desk,
    desks,
    pytestmark,
)
from tests.coordinator_helpers import recorded_version

_PATH = "data/shared.txt"
_BASE, _MINE, _PEER, _HALF = "base\n", "base\nmine\n", "base\npeer\n", "base\npe"


class _Agent:
    """One agent of its own server: the tools over a volume of its own."""

    def __init__(self, desk: _Desk) -> None:
        self.volume = desk.volume()
        self.config = SessionConfig(root=desk.root.resolve(), managed=())

    def read(self) -> dict[str, Any]:
        return _do_read(self.volume, self.config, _PATH).structuredContent

    def write(self, content: str) -> dict[str, Any]:
        return _do_write(self.volume, self.config, _PATH, content).structuredContent

    def swap(self, version: int, content: str) -> dict[str, Any]:
        return _do_write_cas(self.volume, self.config, {}, _PATH, version, content).structuredContent

    def reacquire(self) -> str:
        return _do_reacquire(self.volume, self.config, _PATH).structuredContent["content"]

    def commits(self, content: str) -> None:
        """Read the file, write it and let it go."""
        self.read()
        assert self.write(content)["ok"] is True
        assert _do_release(self.volume, self.config, _PATH).isError is False

    def holder(self) -> str | None:
        status = _do_status(self.volume, self.config).structuredContent
        assert status["held"] is not None, "null means cannot tell"
        return status["per_path"][_PATH].get("held_by")


@pytest.fixture
def comparing(desk: _Desk) -> _Desk:
    """A coordinator that refuses a commit naming an old number or none."""
    desk.compare()
    desk.file(_PATH, _BASE.encode())
    return desk


class _Editor:
    """Another agent's edit through the hook routes: opened, half its bytes on
    disk unless it has typed nothing, and then committed under the current
    number."""

    def __init__(self, desk: _Desk, *, typed: bool = True) -> None:
        self._desk = desk
        self._edit = {"session_id": str(uuid4()), "path": _PATH, "tool_name": "Edit"}
        assert self._post("/hooks/pre-edit", self._edit)["ok"] is True
        if typed:
            desk.file(_PATH, _HALF.encode())

    def _post(self, route: str, body: dict[str, Any]) -> dict[str, Any]:
        return coherent_volume_module._coordinator_post(self._desk.endpoint, route, body)

    def commit(self) -> dict[str, Any]:
        self._desk.file(_PATH, _PEER.encode())
        recorded = {"success": True, "content_hash": hashlib.sha256(_PEER.encode()).hexdigest(), "epoch_token": "6"}
        return self._post("/hooks/post-edit", {**self._edit, **recorded})

    def end_turn(self) -> None:
        assert self._post("/hooks/session-stop", {"session_id": self._edit["session_id"]})["ok"] is True


def _refuse_a_write(desk: _Desk, mine: _Agent) -> str:
    """``mine`` writes from a view of before the number moved on. Its step."""
    mine.read()
    desk.advance("6")
    refused = mine.write(_MINE)
    assert (refused["reason"], refused["recover"], refused["retryable"]) == (
        "epoch_stale", "reacquire_and_reconcile", False,
    )
    assert refused["epochs"] == {"named": "5", "store": "6"}
    assert (desk.on_disk(_PATH), recorded_version(desk.server, _PATH)) == (_MINE.encode(), 1)
    return refused["next_step"]


def test_another_agents_open_edit_is_waited_out_and_the_change_swapped_in(comparing: _Desk) -> None:
    """The read that ends the wait returns what that edit recorded, and the
    compare-and-swap at its version lands once the file is let go. The
    coordinator denied that read: the swap is not refused over its number,
    because a denied read keeps the one it was answered with where the bytes are
    the recorded content."""
    mine = _Agent(comparing)
    step = _refuse_a_write(comparing, mine)
    editor = _Editor(comparing)

    assert "held_by another_agent" in step
    assert mine.holder() == "another_agent"
    assert mine.read()["reason"] == "stale_view"
    assert editor.commit()["ok"] is True, "the wait took the file from the open edit"

    returned = mine.read()
    assert returned["content"] == _PEER
    answer = comparing.requests[-1].answer
    assert "deny" in str(answer) and answer["coordinator_epoch"] == "6"
    assert "If a swg_read in the steps below returns content without your change, merge your change into it" in step
    held = mine.swap(returned["version"], _PEER + "mine\n")
    assert held["reason"] == "other_holder", "an edit keeps its hold after its commit; that refusal has its own step"
    editor.end_turn()
    assert mine.holder() is None
    assert mine.swap(returned["version"], _PEER + "mine\n")["ok"] is True
    assert comparing.on_disk(_PATH) == (_PEER + "mine\n").encode()
    assert _Agent(comparing).read()["content"] == _PEER + "mine\n"


def test_with_no_other_holder_the_reacquire_and_one_write_record_the_bytes(comparing: _Desk) -> None:
    mine = _Agent(comparing)
    step = _refuse_a_write(comparing, mine)

    assert mine.holder() is None
    returned = mine.reacquire()
    assert returned == _MINE
    assert "then swg_write what swg_reacquire returned once, which records it" in step
    assert mine.write(returned)["ok"] is True
    assert recorded_version(comparing.server, _PATH) == 2
    assert _Agent(comparing).read()["content"] == _MINE


def test_a_read_of_the_agents_own_unrecorded_bytes_does_not_end_the_steps(desks: Callable[..., _Desk]) -> None:
    """On a path that is not enforced a read answers whatever is on disk. Beside
    an edit that is open and has typed nothing, that is the refused write's own
    content, which nobody has recorded."""
    desk = desks(strict=False)
    desk.compare()
    desk.file(_PATH, _BASE.encode())
    mine = _Agent(desk)
    step = _refuse_a_write(desk, mine)
    editor = _Editor(desk, typed=False)

    assert mine.holder() == "another_agent"
    assert mine.read()["content"] == _MINE
    assert recorded_version(desk.server, _PATH) == 1
    assert "that may be your own unrecorded content: go on as if that read had been refused" in step
    editor.end_turn()
    assert mine.holder() is None
    returned = mine.reacquire()
    assert returned == _MINE
    assert mine.write(returned)["ok"] is True
    assert recorded_version(desk.server, _PATH) == 2


def _change_by_hand(desk: _Desk) -> int:
    desk.file(_PATH, _PEER.encode())
    return 1


def _commit_of_a_peer(desk: _Desk) -> int:
    peer = _Agent(desk)
    peer.read()
    assert peer.write(_PEER)["ok"] is True
    assert _do_release(peer.volume, peer.config, _PATH).isError is False
    return 2


@pytest.mark.parametrize(
    ("strict", "change"), [(True, _change_by_hand), (False, _commit_of_a_peer)], ids=["by-hand", "committed-by-a-peer"]
)
def test_a_change_the_refused_bytes_replaced_is_reported_before_they_are_recorded(
    desks: Callable[..., _Desk], strict: bool, change: Callable[[_Desk], int]
) -> None:
    """Another change reached the file between this agent's read and its write,
    where nothing refuses the write for it: made by hand, or committed on a
    coordinator that only warns. The file holds this agent's content alone, no
    tool returns the other change, and the loss is reported before the bytes
    are recorded."""
    desk = desks(strict=strict)
    desk.compare()
    desk.file(_PATH, _BASE.encode())
    mine = _Agent(desk)
    mine.read()
    desk.advance("6")
    recorded = change(desk)

    refused = mine.write(_MINE)
    assert (refused["reason"], recorded_version(desk.server, _PATH)) == ("epoch_stale", recorded)
    step = refused["next_step"]
    assert mine.holder() is None
    returned = mine.reacquire()
    assert returned == _MINE, "the other change is not on disk any more"
    report = "another agent's change to this path at about that time may be lost"
    assert step.index(report) < step.index("then swg_write what swg_reacquire returned once")
    assert mine.write(returned)["ok"] is True
    assert recorded_version(desk.server, _PATH) == recorded + 1
    assert _Agent(desk).read()["content"] == _MINE
