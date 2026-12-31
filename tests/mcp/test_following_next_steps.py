"""An agent that does what a refusal's ``next_step`` says, on a real coordinator.

Four refusals used to answer with a reason and no next step: too many
compare-and-swap conflicts, a write preempted while it ran, a failure no row
knows, and a disk error. Each test here reaches the refusal through its tool,
checks that the step is there, then takes the acts the step names, in order,
and looks at what is on disk. A step that lost a change would show it.

What these do not prove: one machine and loopback only, and the Python
coordinator only.
"""

from __future__ import annotations

import copy
import hashlib
import io
import urllib.error
from collections.abc import Callable, Iterator
from pathlib import Path
from uuid import uuid4

import pytest

import ccs.adapters.coherent_volume as coherent_volume_module
import ccs.core.commit_landing as commit_landing_module
from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer
from ccs.adapters.claude_code.lifecycle import LifecycleConfig
from ccs.adapters.coherent_volume import CoherentVolume
from ccs.cli._coherence_client import post, resolve_endpoint
from ccs.mcp.server import (
    MAX_CAS_CONFLICTS,
    _do_gate,
    _do_reacquire,
    _do_read,
    _do_release,
    _do_status,
    _do_write,
    _do_write_cas,
)
from ccs.mcp.session import SessionConfig
from tests.coordinator_helpers import serve_in_process

_MANAGED = ("data/**",)
_PATH = "data/shared.txt"
_BASE = "base\n"
_MINE = "base\nmine\n"
_PEER = "base\npeer\n"


@pytest.fixture
def fast_cfg() -> LifecycleConfig:
    return LifecycleConfig(
        idle_shutdown_sec=0,
        port_file_retry_attempts=20,
        port_file_retry_interval_sec=0.05,
        connect_retry_attempts=10,
        connect_retry_interval_sec=0.05,
    )


@pytest.fixture
def server(tmp_path: Path) -> Iterator[CoordinatorHTTPServer]:
    """A strict coordinator for ``data/**`` running in this process."""
    (tmp_path / "data").mkdir()
    (tmp_path / _PATH).write_text(_BASE)
    running = serve_in_process(tmp_path, "next-steps")
    yield running
    running.shutdown()


@pytest.fixture
def connect(tmp_path: Path, fast_cfg: LifecycleConfig, server: CoordinatorHTTPServer) -> Callable[[], CoherentVolume]:
    """Start one more server: each has its own volume, as each process does."""
    return lambda: CoherentVolume(tmp_path, managed=_MANAGED, on_error="strict", config=fast_cfg)


@pytest.fixture
def config(tmp_path: Path) -> SessionConfig:
    return SessionConfig(root=tmp_path.resolve(), managed=_MANAGED)


def _peer_commits(peer: CoherentVolume, config: SessionConfig) -> None:
    """Another server's agent reads the file, writes it and lets it go."""
    _do_read(peer, config, _PATH)
    assert _do_write(peer, config, _PATH, _PEER).isError is False
    assert _do_release(peer, config, _PATH).isError is False


def _around_the_replace(
    monkeypatch: pytest.MonkeyPatch, volume: CoherentVolume, *, before: Callable[[], None], after: Callable[[], None]
) -> None:
    """Run ``before`` and ``after`` around the moment ``volume`` puts its bytes
    on disk, once: the only window in which a peer can take the write's grant."""
    real = volume._atomic_write

    def write(path: Path, data: bytes) -> None:
        monkeypatch.setattr(volume, "_atomic_write", real)
        before()
        real(path, data)
        after()

    monkeypatch.setattr(volume, "_atomic_write", write)


# --- a write that lost its grant while it ran ---------------------------------


@pytest.mark.parametrize("peer_first", [True, False], ids=["peer-first", "peer-last"])
def test_a_preempted_write_is_recorded_or_merged_and_a_replaced_change_is_reported(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig,
    monkeypatch: pytest.MonkeyPatch, peer_first: bool,
) -> None:
    """The bytes of a preempted write did replace the file. When the peer
    wrote just before, its change is gone and only the report can save it;
    when the peer wrote after, the agent's own change is what is missing."""
    mine, peer = connect(), connect()
    _do_read(mine, config, _PATH)

    def commit() -> None:
        _peer_commits(peer, config)

    def nothing() -> None:
        """The other side of the window."""

    _around_the_replace(
        monkeypatch, mine, before=commit if peer_first else nothing, after=nothing if peer_first else commit
    )
    refused = _do_write(mine, config, _PATH, _MINE).structuredContent
    returned = _do_reacquire(mine, config, _PATH).structuredContent["content"]

    assert (refused["reason"], refused["recover"], refused["retryable"]) == (
        "commit_preempted", "reacquire_and_reconcile", False,
    )
    assert "may be lost" in refused["next_step"] and "no tool of this server returns it" in refused["next_step"]
    if peer_first:
        assert returned == _MINE, "the peer's change is not on disk any more"
        rewrite = returned
    else:
        assert returned == _PEER, "the agent's change is not on disk any more"
        rewrite = returned + "mine\n"
    assert _do_write(mine, config, _PATH, rewrite).isError is False
    assert (tmp_path / _PATH).read_text() == rewrite
    assert _do_read(connect(), config, _PATH).structuredContent["content"] == rewrite


# --- a compare-and-swap that keeps losing --------------------------------------


def test_too_many_conflicts_answer_a_stop_that_names_every_route(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    mine, conflicts = connect(), {}
    _peer_commits(connect(), config)
    answers = [_do_write_cas(mine, config, conflicts, _PATH, 0, _MINE) for _ in range(MAX_CAS_CONFLICTS + 1)]

    reasons = [answer.structuredContent["reason"] for answer in answers]
    last = answers[-1].structuredContent

    assert reasons == ["version_mismatch"] * MAX_CAS_CONFLICTS + ["cas_exhausted"]
    assert (last["recover"], last["retryable"]) == ("stop", False)
    assert last["detail"] == f"{_PATH}: {MAX_CAS_CONFLICTS + 1} consecutive CAS conflicts in this session — stop"
    assert last["next_step"].startswith("Stop: nothing was written.")
    assert "swg_write included" in last["next_step"] and "start from a new swg_read" in last["next_step"]
    assert (tmp_path / _PATH).read_text() == _PEER


def test_a_held_path_is_polled_with_swg_status_which_does_not_count_as_a_conflict(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    """A hold can last far longer than the few resends that end in
    ``cas_exhausted``, so the step polls a call that is not counted and
    resends once the hold is gone."""
    mine, peer, conflicts = connect(), connect(), {}
    _do_read(peer, config, _PATH)
    assert _do_write(peer, config, _PATH, _PEER).isError is False  # keeps its hold
    version = _do_read(mine, config, _PATH).structuredContent["version"]

    def holder() -> str | None:
        status = _do_status(mine, config).structuredContent
        assert status["held"] is not None, "null means cannot tell"
        return status["per_path"][_PATH].get("held_by")

    refused = _do_write_cas(mine, config, conflicts, _PATH, version, _PEER + "mine\n").structuredContent
    while_held = [holder() for _ in range(MAX_CAS_CONFLICTS + 1)]
    counted = dict(conflicts)
    assert _do_release(peer, config, _PATH).isError is False
    after = holder()
    written = _do_write_cas(mine, config, conflicts, _PATH, version, _PEER + "mine\n")

    assert (refused["reason"], refused["recover"]) == ("other_holder", "wait_and_retry")
    assert "Poll swg_status, which does not count" in refused["next_step"]
    assert set(while_held) == {"another_agent"} and after != "another_agent"
    assert sum(counted.values()) == 1
    assert written.isError is False
    assert (tmp_path / _PATH).read_text() == _PEER + "mine\n"


def test_a_wedged_view_is_cleared_by_the_reacquire_and_write_its_step_ends_with(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    """An edit outside every server: no read clears it, so after the wait
    the step reacquires, merges and writes, and both changes stay."""
    mine, conflicts = connect(), {}
    version = _do_read(mine, config, _PATH).structuredContent["version"]
    (tmp_path / _PATH).write_text("base\nby hand\n")

    refused = _do_write_cas(mine, config, conflicts, _PATH, version, _MINE).structuredContent
    still_refused = _do_read(mine, config, _PATH).structuredContent
    returned = _do_reacquire(mine, config, _PATH).structuredContent["content"]
    assert _do_write(mine, config, _PATH, returned + "mine\n").isError is False

    assert refused["reason"] == "view_wedged"
    assert refused["next_step"].startswith("Nothing was written")
    assert still_refused["reason"] == "stale_view"
    assert (tmp_path / _PATH).read_text() == "base\nby hand\nmine\n"
    assert _do_read(connect(), config, _PATH).isError is False


# --- bytes on disk that another agent's open edit put there --------------------


class _Editor:
    """Another agent's edit through the hook routes: opened, half its bytes on
    disk, and then committed, or left when its turn ends."""

    def __init__(self, root: Path, rel: str = _PATH) -> None:
        self._endpoint, self._target = resolve_endpoint(root), root / rel
        self._session = {"session_id": str(uuid4())}
        self._edit = {**self._session, "path": rel, "tool_name": "Edit"}
        assert post(self._endpoint, "/hooks/pre-edit", self._edit)["ok"] is True
        self._target.write_text(_HALF)

    def commit(self) -> dict:
        self._target.write_text(_PEER)
        return post(self._endpoint, "/hooks/post-edit", {**self._edit, "success": True, "content_hash": _sha256(_PEER)})

    def end_turn(self) -> None:
        assert post(self._endpoint, "/hooks/session-stop", self._session)["ok"] is True


_HALF = "base\npe"


def _holder(volume: CoherentVolume, config: SessionConfig, rel: str = _PATH) -> str | None:
    status = _do_status(volume, config).structuredContent
    assert status["held"] is not None, "null means cannot tell"
    return status["per_path"][rel].get("held_by")


def _swap(volume: CoherentVolume, config: SessionConfig) -> dict:
    return _do_write_cas(volume, config, {}, _PATH, 1, _MINE).structuredContent


def _reread(volume: CoherentVolume, config: SessionConfig) -> dict:
    return _do_read(volume, config, _PATH).structuredContent


_MEETS_AN_OPEN_EDIT = pytest.mark.parametrize(
    ("call", "reason"), [(_reread, "stale_view"), (_swap, "view_wedged")], ids=["read", "compare-and-swap"]
)


@_MEETS_AN_OPEN_EDIT
def test_a_refusal_over_an_open_edit_is_cleared_by_that_edits_own_commit(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig,
    call: Callable[[CoherentVolume, SessionConfig], dict], reason: str,
) -> None:
    """The step looks at the holder before it writes: the agent waits, the
    other one's commit is accepted, and the read returns what it committed.
    That agent still holds the file then, so the wait must end on the read and
    not on the holder."""
    mine = connect()
    assert _reread(mine, config)["version"] == 1
    editor = _Editor(tmp_path)

    refused = call(mine, config)
    assert refused["reason"] == reason
    assert "held_by another_agent" in refused["next_step"]
    assert _holder(mine, config) == "another_agent"
    assert editor.commit()["ok"] is True, "the wait took the file from the open edit"

    assert _reread(mine, config)["content"] == _PEER
    assert _holder(mine, config) == "another_agent"


@_MEETS_AN_OPEN_EDIT
def test_writing_back_what_an_open_edit_left_on_disk_takes_the_file_from_it(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig,
    call: Callable[[CoherentVolume, SessionConfig], dict], reason: str,
) -> None:
    """What the step warns of: the half-done bytes become a commit, and the
    editor's own commit is refused."""
    mine = connect()
    assert _reread(mine, config)["version"] == 1
    editor = _Editor(tmp_path)
    assert call(mine, config)["reason"] == reason

    returned = _do_reacquire(mine, config, _PATH).structuredContent["content"]
    assert returned == _HALF
    assert _do_write(mine, config, _PATH, returned).isError is False

    refused = editor.commit()
    assert refused["ok"] is False and refused["reason"].startswith("commit_not_allowed")


@_MEETS_AN_OPEN_EDIT
def test_an_edit_left_without_a_commit_no_longer_holds_the_file_and_its_bytes_are_recorded(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig,
    call: Callable[[CoherentVolume, SessionConfig], dict], reason: str,
) -> None:
    """The way out when no commit comes: the grant goes, the read stays
    refused, and the acts the step ends with clear it."""
    mine = connect()
    assert _reread(mine, config)["version"] == 1
    editor = _Editor(tmp_path)
    assert call(mine, config)["reason"] == reason
    editor.end_turn()

    assert _holder(mine, config) is None
    assert _reread(mine, config)["reason"] == "stale_view"
    returned = _do_reacquire(mine, config, _PATH).structuredContent["content"]
    assert _do_write(mine, config, _PATH, returned).isError is False

    # Another server's read: the writer's own is served for some seconds after
    # its commit, whatever is recorded.
    assert _reread(connect(), config).get("content") == _HALF


def test_a_file_read_through_a_link_is_held_under_the_path_the_link_leads_to(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    """``swg_status`` has no entry for the name the agent read, and the refusal
    names no other, so the step says where the file is listed. An agent that
    looks only for its own name finds no holder and writes over the edit."""
    link = "data/link.md"
    (tmp_path / link).symlink_to(Path(_PATH).name)
    mine = connect()
    assert _do_read(mine, config, link).structuredContent["version"] == 1
    _Editor(tmp_path)

    refused = _do_read(mine, config, link).structuredContent
    assert refused["reason"] == "stale_view" and _PATH not in str(refused)
    assert "the file, in any spelling that opens it or under the path a link leads to, held_by" in refused["next_step"]
    status = _do_status(mine, config).structuredContent
    assert status["held"] is not None and link not in status["per_path"]
    assert status["per_path"][_PATH]["held_by"] == "another_agent"


@pytest.mark.parametrize("writes_over_it", [False, True], ids=["waits", "writes"])
def test_a_write_refused_for_a_landing_commit_asks_who_holds_the_file_before_it_heals(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig,
    monkeypatch: pytest.MonkeyPatch, writes_over_it: bool,
) -> None:
    """A commit's bytes never reach disk, and while this agent waits for them
    another one opens an edit. The refused read hands the agent back to the
    refused write's step, so that step has to look at the holder too: an agent
    that waits reads what the edit committed, and one that writes at the end of
    the minute takes the file from it."""
    mine, lost = connect(), connect()

    def disk_full(target: Path, data: bytes) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(lost, "_atomic_write", disk_full)
    with pytest.raises(OSError, match="No space left"):
        lost.write_cas_at(_PATH, lost.read_with_version(_PATH)[1], b"never on disk")
    refused = _do_write(mine, config, _PATH, _MINE).structuredContent
    assert refused["reason"] == "commit_landing"
    editor = _Editor(tmp_path)

    reread = _reread(mine, config)
    assert reread["reason"] == "stale_view"
    assert "names stale_view or swg_status, follow that one" in reread["next_step"]
    assert "held_by another_agent" in refused["next_step"], "the step the read hands back to"
    assert _holder(mine, config) == "another_agent"
    monkeypatch.setattr(commit_landing_module, "COMMIT_LANDING_TTL_SEC", 0.0)  # the minute is over
    if writes_over_it:
        returned = _do_reacquire(mine, config, _PATH).structuredContent["content"]
        assert _do_write(mine, config, _PATH, returned).isError is False

    assert editor.commit()["ok"] is not writes_over_it
    if not writes_over_it:
        assert _reread(mine, config)["content"] == _PEER


# --- a gate held because the file's content was never recorded -----------------


def test_a_gate_held_on_unrecorded_content_proceeds_after_the_step_is_followed(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    """The acts the step names, in order, with a second file in the decision:
    the reacquire ends the grant that one was read under, so it is read again
    too, and then both gates proceed."""
    other = "data/other.txt"
    (tmp_path / other).write_text("other\n")
    mine = connect()
    endpoint, failed = resolve_endpoint(tmp_path), {"session_id": str(uuid4()), "path": _PATH}
    assert post(endpoint, "/hooks/pre-edit", failed)["ok"] is True  # another session's edit, never committed
    assert post(endpoint, "/hooks/post-edit", {**failed, "content_hash": None, "success": False})["ok"] is True

    def read_and_gate() -> dict[str, dict]:
        pairs = {path: _do_read(mine, config, path).structuredContent for path in (_PATH, other)}
        return {
            path: _do_gate(mine, config, path, read["version"], read["owner_generation"]).structuredContent
            for path, read in pairs.items()
        }

    held = read_and_gate()
    refused = held[_PATH]
    assert (refused["reason"], refused["hold_cause"]) == ("stale_view", "content_claim_absent")
    assert held[other]["decision"] == "proceed", "control: only the unrecorded file is held"

    assert _do_reacquire(mine, config, _PATH).isError is False
    assert read_and_gate()[_PATH]["hold_cause"] == "content_claim_absent", "a reacquire alone records nothing"
    returned = _do_reacquire(mine, config, _PATH).structuredContent["content"]
    assert _do_write(mine, config, _PATH, returned).isError is False
    assert _do_release(mine, config, _PATH).isError is False
    cleared = read_and_gate()

    assert [answer.get("decision") for answer in cleared.values()] == ["proceed", "proceed"]
    assert (tmp_path / _PATH).read_text() == _BASE


def test_a_gate_held_while_another_session_edits_the_file_waits_for_its_commit(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig
) -> None:
    """An edit that is open is one way a file has no recorded content. Following
    the step, the agent sees the holder and does not write: the write it would
    make takes the file from that edit, whose own commit clears the hold."""
    mine, endpoint = connect(), resolve_endpoint(tmp_path)
    editor = {"session_id": str(uuid4()), "path": _PATH}
    post(endpoint, "/hooks/pre-edit", {**editor, "tool_name": "Edit"})

    def read_and_gate() -> dict:
        read = _do_read(mine, config, _PATH).structuredContent
        return _do_gate(mine, config, _PATH, read["version"], read["owner_generation"]).structuredContent

    assert read_and_gate()["hold_cause"] == "content_claim_absent"
    assert _do_status(mine, config).structuredContent["per_path"][_PATH]["held_by"] == "another_agent"
    (tmp_path / _PATH).write_text(_PEER)
    committed = post(endpoint, "/hooks/post-edit", {**editor, "success": True, "content_hash": _sha256(_PEER)})
    assert committed["ok"] is True, "the wait took the file from the open edit"
    assert _do_reacquire(mine, config, _PATH).isError is False

    assert read_and_gate()["decision"] == "proceed"
    assert (tmp_path / _PATH).read_text() == _PEER


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


# --- a disk error, and a failure no row knows ----------------------------------


#: Each tool that touches the file, the volume method its call goes through,
#: and what its step says first. A read that failed leaves the agent with no
#: view, a gate that failed confirms nothing, and only a plain write is known
#: to have changed nothing.
_DISK_CALLS: dict[str, tuple[str, Callable[..., object], str]] = {
    "swg_read": ("read_with_version_generation", lambda v, c: _do_read(v, c, _PATH), "Nothing was read"),
    "swg_gate": ("_read_file_bytes", lambda v, c: _do_gate(v, c, _PATH, 1, 1), "Do not take the external action"),
    "swg_write": ("write", lambda v, c: _do_write(v, c, _PATH, _MINE), "The file was not changed"),
    "swg_reacquire": ("reacquire", lambda v, c: _do_reacquire(v, c, _PATH), "The file could not be read"),
    "swg_write_cas": ("write_cas_at", lambda v, c: _do_write_cas(v, c, {}, _PATH, 1, _MINE), "The disk refused part"),
}


@pytest.mark.parametrize("tool", sorted(_DISK_CALLS))
def test_a_disk_error_answers_what_is_known_and_who_hears_of_it(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig,
    monkeypatch: pytest.MonkeyPatch, tool: str,
) -> None:
    method, call, opening = _DISK_CALLS[tool]
    volume = connect()

    def refuse(*args: object, **kwargs: object) -> object:
        raise PermissionError(13, "Permission denied")

    monkeypatch.setattr(volume, method, refuse)

    result = call(volume, config)
    answer = result.structuredContent

    assert (answer["reason"], answer["recover"], answer["retryable"]) == ("io_error", "none", False)
    assert answer["next_step"].startswith(opening)
    assert [item.text for item in result.content] == [answer["detail"], answer["next_step"]]
    assert "report the detail to your user or host" in answer["next_step"].lower()


def test_a_write_whose_disk_failed_leaves_the_file_and_is_made_again_from_a_new_read(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The disk fails as the bytes are staged, a peer writes meanwhile, and
    the disk recovers: the step's new read is what keeps the peer's change."""
    mine = connect()
    _do_read(mine, config, _PATH)

    def refuse(*args: object, **kwargs: object) -> object:
        raise OSError(28, "No space left on device")

    with monkeypatch.context() as patched:
        patched.setattr(mine, "_atomic_write", refuse)
        refused = _do_write(mine, config, _PATH, _MINE).structuredContent
    assert refused["reason"] == "io_error"
    assert (tmp_path / _PATH).read_text() == _BASE

    _do_release(mine, config, _PATH)
    _peer_commits(connect(), config)
    fresh = _do_read(mine, config, _PATH).structuredContent["content"]
    again = _do_write(mine, config, _PATH, fresh + "mine\n")
    if again.isError:  # the peer's commit ended this session's older view, and a read does not renew it
        assert again.structuredContent["reason"] == "stale_view"
        fresh = _do_reacquire(mine, config, _PATH).structuredContent["content"]
        assert _do_write(mine, config, _PATH, fresh + "mine\n").isError is False
    assert (tmp_path / _PATH).read_text() == "base\npeer\nmine\n"


def test_a_compare_and_swap_whose_disk_failed_reacquires_before_it_writes_its_content_again(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The disk refuses the call's own read, on a server started since the
    agent's read, and a hand edit follows. The server has no view of its own
    to refuse with, so the content the agent sent would erase the edit; the
    reacquire the step puts first shows it."""
    version = _do_read(connect(), config, _PATH).structuredContent["version"]
    restarted = connect()

    def refuse(*args: object, **kwargs: object) -> object:
        raise PermissionError(13, "Permission denied")

    with monkeypatch.context() as patched:
        patched.setattr(restarted, "_read_file_bytes", refuse)
        refused = _do_write_cas(restarted, config, {}, _PATH, version, _MINE).structuredContent
    (tmp_path / _PATH).write_text("base\nby hand\n")

    assert refused["reason"] == "io_error"
    step = refused["next_step"]
    assert step.index("first call swg_reacquire on the path") < step.index("call swg_write on the path now")
    assert _do_read(restarted, config, _PATH).structuredContent["reason"] == "stale_view"
    returned = _do_reacquire(restarted, config, _PATH).structuredContent["content"]
    assert returned == "base\nby hand\n", "not the content the change was based on"
    assert _do_write(restarted, config, _PATH, returned + "mine\n").isError is False
    assert (tmp_path / _PATH).read_text() == "base\nby hand\nmine\n"


def test_a_refused_read_reached_from_a_failed_write_is_cleared_by_its_own_step(
    tmp_path: Path, connect: Callable[[], CoherentVolume], config: SessionConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The write's step only says to read once the disk is fixed. When that
    read is refused, the read's own step has to win: only a step that itself
    says what to do on ``stale_view`` goes before it, or neither ends."""
    mine = connect()
    _do_read(mine, config, _PATH)

    def refuse(*args: object, **kwargs: object) -> object:
        raise OSError(28, "No space left on device")

    with monkeypatch.context() as patched:
        patched.setattr(mine, "_atomic_write", refuse)
        sender = _do_write(mine, config, _PATH, _MINE).structuredContent
    (tmp_path / _PATH).write_text("base\nby hand\n")
    refused = _do_read(mine, config, _PATH).structuredContent

    assert (sender["reason"], refused["reason"]) == ("io_error", "stale_view")
    assert "stale_view" not in sender["next_step"] and "swg_status" not in sender["next_step"]
    assert "If the next_step that sent you here names stale_view or swg_status, follow that one" in refused["next_step"]
    returned = _do_reacquire(mine, config, _PATH).structuredContent["content"]
    assert _do_write(mine, config, _PATH, returned + "mine\n").isError is False
    assert _do_read(mine, config, _PATH).structuredContent["content"] == "base\nby hand\nmine\n"


@pytest.mark.parametrize("tool", sorted(_DISK_CALLS))
def test_a_failure_no_row_knows_answers_a_step_from_every_tool(
    connect: Callable[[], CoherentVolume], config: SessionConfig, monkeypatch: pytest.MonkeyPatch, tool: str
) -> None:
    """A coordinator that refuses the server's credentials. Only a read may
    be sent again; after anything else nothing says what happened."""
    _, call, _ = _DISK_CALLS[tool]
    volume = connect()
    real = coherent_volume_module._coordinator_post

    def post(endpoint: object, path: str, payload: dict, **kwargs: object) -> object:
        if path == "/session/reacquire":
            return real(endpoint, path, copy.deepcopy(payload), **kwargs)
        raise urllib.error.HTTPError(path, 401, "scripted", {}, io.BytesIO(b"{}"))  # type: ignore[arg-type]

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", post)

    answer = call(volume, config).structuredContent

    assert (answer["reason"], answer["recover"]) == ("internal_error", "none")
    if tool == "swg_write":  # its own row, which also says to give the write's grant back
        assert answer["next_step"].startswith("Stop: this write failed in a way this server has no recovery for")
    else:
        assert "If it was a swg_read, which changes nothing, send it once more" in answer["next_step"]
        assert "do not send it again, do not write the path by any other route" in answer["next_step"]
