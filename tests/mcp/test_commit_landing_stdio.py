# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A swg_write inside another session's compare-and-swap landing window, as
agents meet it over stdio (#670, #248).

A compare-and-swap commit is recorded at the coordinator before its bytes
replace the file. A plain write landing between the two was overwritten by
that rename while both calls reported success. ``swg_write`` now answers
``commit_landing`` there, and each journey here follows what an agent reads
to its end: the refusal's next step word for word, the recover verbs alone, a
blind resend, a commit that never lands, and the server's own commits.

Each server is a real ``stale-write-guard-fs`` subprocess driven as an agent
host drives it (``tests/mcp/_stdio_harness.py``). The coordinator runs in this
process, so a test can read its registry and shorten the commit-landing bound,
and so does the peer whose commit is held: its disk write waits until the test
lets it land (``LaggingPeer``). Every file is read back from disk.

What these do not prove: one machine and loopback only, and the Python
coordinator only.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path

import pytest

import ccs.core.commit_landing as commit_landing_module
from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer
from ccs.adapters.claude_code.lifecycle import LifecycleConfig
from ccs.adapters.coherent_volume import CoherentVolume
from ccs.core.exceptions import CoherenceError, CommitUnconfirmed
from tests.adapters.test_coherent_volume_split_read import LaggingPeer
from tests.coordinator_helpers import answer_with_status, recorded_version, serve_in_process
from tests.mcp._stdio_harness import StdioServer, ToolAnswer, stdio_servers

X = "data/x.md"
_SEED = "seed\n"
_PEER = "the peer's commit\n"
_LINE = "B's line\n"
#: FROZEN copies of the flags each answer carries, never read from the code.
_COMMIT_LANDING = ("commit_landing", "read_then_merge", False)
_STALE_VIEW = ("stale_view", "reacquire", True)
#: The words of the commit-landing next step this file's literal follower acts
#: on; each journey checks them in the answer it got before following them.
_FOLLOWED_WORDS = (
    "wait about a second",
    "call swg_read on the path again",
    "no swg_reacquire is needed",
    "Until the commit lands, swg_read answers stale_view",
    "merge your change into that content",
    "call swg_write_cas with the version that same swg_read returned",
)
_HEAL_WORDS = (
    "still answers stale_view after about a minute",
    "call swg_reacquire on the path, merge your change into the bytes it returns, and swg_write that once",
)
#: How long the literal follower waits before each read: about a second.
_READ_WAIT_SEC = 1.0
#: The most calls a journey may take to converge.
_MAX_CALLS = 12
#: The patched commit-landing bound of the journey whose commit never lands.
_SHORT_BOUND_SEC = 2.0
_FAST = LifecycleConfig(
    idle_shutdown_sec=0,
    port_file_retry_attempts=20,
    port_file_retry_interval_sec=0.05,
    connect_retry_attempts=10,
    connect_retry_interval_sec=0.05,
)


@dataclass
class _Workspace:
    """A strict coordinator for ``data/**`` in this process, ``X`` on disk and
    registered, and every volume a test built here, closed before the
    coordinator stops."""

    root: Path
    server: CoordinatorHTTPServer
    built: list[CoherentVolume] = field(default_factory=list)

    def volume(self) -> CoherentVolume:
        built = CoherentVolume(self.root, managed=("data/**",), on_error="strict", config=_FAST)
        self.built.append(built)
        return built

    def version(self) -> int:
        return recorded_version(self.server, X)

    def disk(self) -> str:
        return (self.root / X).read_text()

    def record_matches_disk(self) -> bool:
        artifact_id = self.server.registry.lookup_artifact_id_by_name(X)
        assert artifact_id is not None, "control: the file is registered"
        recorded = self.server.registry.get_artifact(artifact_id).content_hash
        return recorded == hashlib.sha256((self.root / X).read_bytes()).hexdigest()

    def hold_a_peer_commit(self, monkeypatch: pytest.MonkeyPatch) -> LaggingPeer:
        """A peer's compare-and-swap of ``X`` to ``_PEER``, recorded at the
        coordinator, its disk write waiting for the test."""
        peer = LaggingPeer(self.volume(), monkeypatch, X)
        before = self.version()
        peer.commit(_PEER.encode())
        assert self.version() == before + 1, "control: the peer's commit is recorded"
        assert self.disk() == _SEED, "control: its bytes are not on disk"
        return peer

    def assert_a_third_compare_and_swap_wins(self) -> None:
        """Disk and record agree, and another session's compare-and-swap at the
        version a read returns wins: the file is not wedged."""
        assert self.record_matches_disk(), "the record does not match the bytes on disk"
        third = self.volume()
        data, version = third.read_with_version(X)
        third.write_cas_at(X, version, data + b"a third session's line\n")
        assert self.disk().endswith("a third session's line\n")


@pytest.fixture
def workspace(tmp_path: Path) -> Iterator[_Workspace]:
    root = tmp_path / "ws"
    (root / "data").mkdir(parents=True)
    (root / X).write_text(_SEED)
    server = serve_in_process(root, f"commit-landing-stdio-{uuid.uuid4().hex[:8]}")
    live = _Workspace(root, server)
    try:
        live.volume().read(X)  # registered, so the coordinator records a version first
        yield live
    finally:
        for built in reversed(live.built):
            with contextlib.suppress(CoherenceError):
                built.close()
        server.shutdown()


def _flags(answer: ToolAnswer) -> tuple[object, object, object]:
    return answer.structured.get("reason"), answer.structured.get("recover"), answer.structured.get("retryable")


def _assert_commit_landing(answer: ToolAnswer) -> str:
    """A commit-landing refusal as a text-only client sees it too; returns
    its next step."""
    assert answer.is_error, answer
    assert _flags(answer) == _COMMIT_LANDING, answer.structured
    words = answer.structured["next_step"]
    assert answer.texts == (answer.structured["detail"], words)
    return words


async def _follow_the_refusal(
    b: StdioServer, refusal: ToolAnswer, on_refused_read: Callable[[], None]
) -> int:
    """Do what the commit-landing next step says, word for word: wait about a
    second, swg_read again, and while it answers stale_view wait and read
    again; once it returns content, merge ``_LINE`` into it and swg_write_cas
    at the version that same read returned. ``on_refused_read`` runs after
    each refused read. Returns the calls it took."""
    words = _assert_commit_landing(refusal)
    for phrase in _FOLLOWED_WORDS:
        assert phrase in words, phrase
    calls = 0
    while True:
        assert calls < _MAX_CALLS, f"{b.name} did not converge in {calls} calls"
        await asyncio.sleep(_READ_WAIT_SEC)
        read = await b.call("swg_read", path=X)
        calls += 1
        if not read.is_error:
            break
        assert _flags(read) == _STALE_VIEW, read.structured
        on_refused_read()
    merged = read.structured["content"] + _LINE
    cas = await b.call("swg_write_cas", path=X, expected_version=read.structured["version"], new_content=merged)
    assert (cas.is_error, cas.structured) == (False, {"ok": True, "path": X}), cas
    return calls + 1


# --- an agent that follows the refusal word for word -------------------------


async def _literal_follower(
    workspace: _Workspace, logs: Path, monkeypatch: pytest.MonkeyPatch, read_first: bool, on_held: str | None
) -> int:
    async with stdio_servers(workspace.root, logs) as start:
        b = await start("b", on_held=on_held)
        if read_first:
            assert (await b.call("swg_read", path=X)).structured["content"] == _SEED
        peer = workspace.hold_a_peer_commit(monkeypatch)
        try:
            answer = await b.call("swg_write", path=X, content=_SEED + _LINE)
            calls = 1
            if read_first:
                # A read from before the commit makes this the ordinary stale
                # write, whose next step comes first: reacquire, rebuild, write.
                assert _flags(answer) == _STALE_VIEW, answer.structured
                assert "call swg_reacquire on the path" in answer.structured["next_step"]
                fresh = await b.call("swg_reacquire", path=X)
                assert fresh.structured["content"] == _SEED, "control: the peer's bytes have not landed"
                answer = await b.call("swg_write", path=X, content=fresh.structured["content"] + _LINE)
                calls += 2
            assert workspace.disk() == _SEED, "the refused write touched disk"
            calls += await _follow_the_refusal(b, answer, lambda: peer.release_after(0.3))
        finally:
            peer.finish()
    return calls


@pytest.mark.parametrize(
    ("read_first", "on_held"), [(False, "refuse"), (True, None)], ids=["never-read", "read-before-the-commit"]
)
def test_an_agent_following_the_refusal_word_for_word_lands_its_merge_on_the_peers_commit(
    workspace: _Workspace, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, read_first: bool, on_held: str | None
) -> None:
    """A server in another process writes the file while a peer's
    compare-and-swap is recorded and not on disk. It is refused
    ``commit_landing`` / ``read_then_merge`` / not retryable, directly or
    after the stale write a read from before the commit gets first. Doing
    what the next step says (wait, swg_read until it returns content, merge,
    swg_write_cas at that read's version) ends with the peer's bytes plus the
    agent's line on disk, the record matching them, and a third session's
    compare-and-swap winning, in a bounded number of calls.

    Prevents the #248 loss over MCP: a write that both sides saw succeed,
    the peer's bytes on disk and the file wedged for every later
    compare-and-swap."""
    calls = asyncio.run(_literal_follower(workspace, tmp_path, monkeypatch, read_first, on_held))

    assert workspace.disk() == _PEER + _LINE
    assert calls <= _MAX_CALLS
    workspace.assert_a_third_compare_and_swap_wins()


# --- an agent that follows only the recover verbs ----------------------------


async def _verb_only(workspace: _Workspace, logs: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The agent reads no next step. ``read_then_merge``: swg_read, merge,
    swg_write_cas at its version. The read's ``reacquire``: swg_reacquire, then
    write from its bytes. The peer lands after the agent's second refused
    write."""
    async with stdio_servers(workspace.root, logs) as start:
        b = await start("b")
        peer = workspace.hold_a_peer_commit(monkeypatch)
        try:
            answer = await b.call("swg_write", path=X, content=_LINE)
            refused_writes, calls = 0, 1
            while answer.is_error:
                assert calls < _MAX_CALLS, f"no convergence in {calls} calls"
                assert _flags(answer) in (_COMMIT_LANDING, _STALE_VIEW), answer.structured
                assert workspace.disk() in (_SEED, _PEER), "a refused write touched disk"
                refused_writes += 1
                if refused_writes == 2:
                    peer.finish()
                read = await b.call("swg_read", path=X)
                calls += 1
                if read.is_error:
                    assert _flags(read) == _STALE_VIEW, read.structured
                    fresh = await b.call("swg_reacquire", path=X)
                    answer = await b.call("swg_write", path=X, content=fresh.structured["content"] + _LINE)
                else:
                    answer = await b.call(
                        "swg_write_cas", path=X, expected_version=read.structured["version"],
                        new_content=read.structured["content"] + _LINE,
                    )
                calls += 2 if read.is_error else 1
            assert refused_writes >= 2, "control: the agent was refused inside the window"
        finally:
            peer.finish()


def test_an_agent_following_only_the_recover_verbs_converges_with_no_loss(
    workspace: _Workspace, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An agent that acts on the verbs alone, ``read_then_merge`` for the
    write and ``reacquire`` for the refused read, is refused inside the window
    on every write and ends with its line merged onto the peer's bytes.

    Prevents a recovery that only works for an agent that reads every next
    step."""
    asyncio.run(_verb_only(workspace, tmp_path, monkeypatch))

    assert workspace.disk() == _PEER + _LINE
    workspace.assert_a_third_compare_and_swap_wins()


# --- an agent that resends -----------------------------------------------------


async def _blind_resend(workspace: _Workspace, logs: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async with stdio_servers(workspace.root, logs) as start:
        b = await start("b", on_held="refuse")
        peer = workspace.hold_a_peer_commit(monkeypatch)
        committed = workspace.version()
        try:
            for _attempt in range(2):
                _assert_commit_landing(await b.call("swg_write", path=X, content="B never read\n"))
                assert (workspace.disk(), workspace.version()) == (_SEED, committed)
                assert (await b.status())["held"] == [], "the refused write took a grant"
        finally:
            peer.finish()


def test_a_blind_resend_inside_the_window_is_refused_again_and_changes_nothing(
    workspace: _Workspace, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A writer that never read sends the same swg_write again after the
    refusal: both answers are ``commit_landing`` with ``retryable: false``,
    neither takes a grant or moves the record, and disk keeps the old bytes
    until the peer's land.

    Prevents a resend that lands under the peer's commit, or a refusal that
    leaves a grant other writers then wait on."""
    asyncio.run(_blind_resend(workspace, tmp_path, monkeypatch))

    assert workspace.disk() == _PEER
    workspace.assert_a_third_compare_and_swap_wins()


# --- a commit that never lands -------------------------------------------------


def _commit_that_never_lands(workspace: _Workspace, monkeypatch: pytest.MonkeyPatch) -> None:
    """A compare-and-swap recorded at the coordinator and answered with a
    503, so its bytes never reach disk."""
    committer = workspace.volume()
    _data, version = committer.read_with_version(X)
    answer_with_status(
        monkeypatch,
        lambda route, payload: route == "/hooks/post-edit-cas" and payload.get("session_id") == committer.session_id,
        503,
    )
    with pytest.raises(CommitUnconfirmed):
        committer.write_cas_at(X, version, b"never lands\n")
    assert workspace.version() == version + 1, "control: the commit is recorded"
    assert workspace.disk() == _SEED, "control: its bytes never reached disk"


async def _heal_after_the_bound(workspace: _Workspace, logs: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Follow the refusal; the reads stay refused, so once they have been for
    longer than the bound, take the heal the words give. The commit is
    recorded only once the server is up, so the server's start-up does not
    use up the shortened bound before the first write is sent."""
    async with stdio_servers(workspace.root, logs) as start:
        b = await start("b")
        _commit_that_never_lands(workspace, monkeypatch)
        words = _assert_commit_landing(await b.call("swg_write", path=X, content=_LINE))
        refused_at = time.monotonic()
        for phrase in (*_FOLLOWED_WORDS, *_HEAL_WORDS):
            assert phrase in words, phrase
        reads = 0
        while time.monotonic() - refused_at <= _SHORT_BOUND_SEC:
            assert reads < _MAX_CALLS, "the bound never passed"
            await asyncio.sleep(_SHORT_BOUND_SEC / 4)
            read = await b.call("swg_read", path=X)
            reads += 1
            assert read.is_error and _flags(read) == _STALE_VIEW, read.structured
        status = await b.status()
        assert status["held"] is not None, "null means cannot tell"
        assert "held_by" not in status["per_path"][X], "a holder would keep the agent from the write"
        fresh = await b.call("swg_reacquire", path=X)
        assert fresh.structured["content"] == _SEED
        healed = await b.call("swg_write", path=X, content=fresh.structured["content"] + _LINE)
        assert (healed.is_error, healed.structured) == (False, {"ok": True, "path": X}), healed


def test_a_commit_that_never_lands_is_healed_by_swg_write_once_reads_outlast_the_bound(
    workspace: _Workspace, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The committer's answer was lost, so its bytes never reach disk. With
    the bound shortened, an agent that follows the refusal reads until its
    reads have been refused for longer than the bound, finds in swg_status
    that nobody holds the file, then reacquires, merges and swg_writes, as the
    words say; that write is admitted and the file is coordinated again.

    Prevents an agent that polls forever on a commit that will never land,
    and a heal the coordinator keeps refusing."""
    monkeypatch.setattr(commit_landing_module, "COMMIT_LANDING_TTL_SEC", _SHORT_BOUND_SEC)

    asyncio.run(_heal_after_the_bound(workspace, tmp_path, monkeypatch))

    assert workspace.disk() == _SEED + _LINE
    workspace.assert_a_third_compare_and_swap_wins()


# --- the server's own commits ----------------------------------------------------


async def _own_cas_then_write(workspace: _Workspace, logs: Path) -> tuple[ToolAnswer, dict]:
    async with stdio_servers(workspace.root, logs) as start:
        b = await start("b")
        status = await b.status()
        read = await b.call("swg_read", path=X)
        cas = await b.call(
            "swg_write_cas", path=X, expected_version=read.structured["version"], new_content=_SEED + _LINE
        )
        assert (cas.is_error, cas.structured) == (False, {"ok": True, "path": X}), cas
        return await b.call("swg_write", path=X, content=_SEED + _LINE + "and a plain line\n"), status


def test_a_servers_own_swg_write_cas_then_swg_write_answers_as_before(
    workspace: _Workspace, tmp_path: Path
) -> None:
    """One server compare-and-swaps the file and then writes it plainly: the
    write is admitted with exactly today's success answer, and its
    ``swg_status`` reports this coordinator's guard.

    Prevents the guard refusing the session whose own commit it is guarding,
    and a status that leaves an agent unable to tell whether it is
    guarded."""
    write, status = asyncio.run(_own_cas_then_write(workspace, tmp_path))

    assert (write.is_error, write.structured, write.texts) == (False, {"ok": True, "path": X}, (f"wrote {X}",))
    assert workspace.disk() == _SEED + _LINE + "and a plain line\n"
    assert status["guards_commit_landing"] is True
