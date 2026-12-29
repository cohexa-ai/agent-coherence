"""``swg_gate`` — the pull-based effect fence on the MCP tool surface.

``gate()`` cannot be a tool: its ``decide``/``effect`` are Python callables, and
an MCP agent's decision and effect live between tool calls, outside this
process. So the agent carries the ``(version, owner_generation)`` pair from its
``swg_read`` and pulls a verdict here immediately before dispatching something
irreversible. These tests drive the sync ``_do_*`` helpers against a real
loopback coordinator, matching the Unit-4 harness.

The headline is the reclaim leg: the grant the agent read under is reclaimed
while the bytes never move, so the VERSION still matches and only the
generation reveals it. That is the exact case the version-only surface could
not see.
"""

from __future__ import annotations

import time
from pathlib import Path
from uuid import uuid4

import pytest

import ccs.adapters.coherent_volume as coherent_volume_module
from ccs.adapters.claude_code import lifecycle
from ccs.adapters.claude_code.lifecycle import LifecycleConfig, stop_coordinator
from ccs.adapters.coherent_volume import CoherentVolume
from ccs.cli._coherence_client import post as _cc_post
from ccs.cli._coherence_client import resolve_endpoint, resolve_remote_endpoint
from ccs.mcp.server import _do_gate, _do_reacquire, _do_read
from ccs.mcp.session import SessionConfig

REL = "data/shared.txt"
OTHER = "data/other.txt"

#: FROZEN: the whole ``missing_comparand`` detail. It is the last text the agent
#: reads before it acts, and a clause added to it would reverse it.
_MISSING_COMPARAND_DETAIL = (
    "swg_gate needs both comparands of the swg_read you decided from: its version and its "
    "owner_generation. If that read returned a number as owner_generation, call swg_gate again "
    "with both. If it returned owner_generation=null, or you no longer have its values, "
    "swg_reacquire, then swg_read every file you decided from (a reacquire of one ends the grant "
    "on the others), re-decide from those bytes, and gate each file with both comparands its read "
    "returned. If owner_generation is still null, the coordinator cannot confirm the grant: do not "
    "take the action; report it, and name the possible causes, which no swg_reacquire clears: the "
    "file is at version 0, so it is not managed; it is not managed and was changed outside the "
    "coordinator, which one swg_write of its content, once checked, clears; or the coordinator does "
    "not report what the gate needs, as one from before 0.17.0 until it is restarted on the "
    "installed version, or the Claude Code plugin's own. Above version 0, another agent may instead "
    "have written the file again after your swg_reacquire: before you report it, repeat from the "
    "swg_reacquire, at most twice more."
)


@pytest.fixture
def fast_cfg() -> LifecycleConfig:
    return LifecycleConfig(
        idle_shutdown_sec=0,
        sweep_interval_sec=0.1,
        notice_evict_max_age_sec=1.0,
        port_file_retry_attempts=20,
        port_file_retry_interval_sec=0.05,
        connect_retry_attempts=10,
        connect_retry_interval_sec=0.05,
    )


def _seed(tmp_path: Path, content: bytes = b"v1") -> Path:
    target = tmp_path / REL
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(content)
    return target


def _vol(tmp_path: Path, cfg: LifecycleConfig) -> CoherentVolume:
    return CoherentVolume(tmp_path, managed=("data/**",), on_error="strict", config=cfg)


def _config(tmp_path: Path) -> SessionConfig:
    return SessionConfig(root=tmp_path.resolve(), managed=("data/**",))


def _comparand(result) -> tuple[int, int | None]:
    body = result.structuredContent
    return body["version"], body["owner_generation"]


def test_read_surfaces_the_generation_comparand(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """swg_read carries BOTH comparands, so an agent can hold the pair its
    later swg_gate call re-checks."""
    _seed(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        res = _do_read(vol, _config(tmp_path), REL)
        assert res.isError is False
        version, generation = _comparand(res)
        assert version >= 1
        assert generation == 0, "a freshly observed artifact is at epoch 0"
    finally:
        stop_coordinator(tmp_path)


def test_gate_proceeds_when_unchanged(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """Negative control: nothing moved, so the agent is cleared to dispatch."""
    _seed(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        cfg = _config(tmp_path)
        version, generation = _comparand(_do_read(vol, cfg, REL))
        res = _do_gate(vol, cfg, REL, version, generation)
        assert res.isError is False
        assert res.structuredContent["decision"] == "proceed"
    finally:
        stop_coordinator(tmp_path)


def test_gate_denies_when_a_peer_moved_the_version(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """The value axis: a peer commit between read and dispatch denies."""
    _seed(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        cfg = _config(tmp_path)
        version, generation = _comparand(_do_read(vol, cfg, REL))
        peer = _vol(tmp_path, fast_cfg)
        peer.write(REL, b"peer-moved-it")
        res = _do_gate(vol, cfg, REL, version, generation)
        assert res.isError is True
        assert res.structuredContent["reason"] == "stale_view"
    finally:
        stop_coordinator(tmp_path)


def test_gate_denies_when_the_grant_was_reclaimed_version_unchanged(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """THE headline: the sweep reclaims the agent's grant while the bytes never
    move. The version comparand still matches — only the generation reveals
    that the authority behind the decision is gone. A version-only surface
    would clear the agent to dispatch here."""
    _seed(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        cfg = _config(tmp_path)
        vol.write(REL, b"v1")  # take an M grant
        version, generation = _comparand(_do_read(vol, cfg, REL))
        coordinator = lifecycle._SPAWNED_REGISTRY[str(tmp_path.resolve())].coordinator
        reclaimed = coordinator.service.enforce_stable_grant_timeouts(
            current_tick=int(time.time()) + 999_999,
            heartbeat_timeout_ticks=1,
            max_hold_ticks=999_999_999,
        )
        assert reclaimed >= 1, "the sweep must reclaim the grant under test"

        res = _do_gate(vol, cfg, REL, version, generation)
        assert res.isError is True, "a reclaimed grant must DENY, not proceed"
        assert res.structuredContent["reason"] == "stale_view"
        # The typed cause must name the deny, not the residual "no generation
        # reported" bucket — an agent that cannot tell them apart would follow
        # the wrong recovery (restart a healthy daemon instead of reacquiring).
        assert res.structuredContent["hold_cause"] == "read_denied"
        # The bytes never moved: the version the agent held is still current.
        assert vol.read_with_version(REL)[1] == version
    finally:
        stop_coordinator(tmp_path)


def test_gate_names_a_file_changed_outside_the_coordinator_a_split_pair(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """After swg_read, the file is edited outside the coordinator. swg_gate
    holds with ``hold_cause=split_pair`` (#405): the bytes on disk are not the
    content the coordinator records at the version the agent holds. Not
    ``read_denied``, which says the view is INVALID and sends the agent to a
    reacquire that never clears this. The deny answer stays ``stale_view``."""
    target = _seed(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        cfg = _config(tmp_path)
        version, generation = _comparand(_do_read(vol, cfg, REL))
        target.write_bytes(b"edited-outside-the-coordinator")

        res = _do_gate(vol, cfg, REL, version, generation)

        assert res.isError is True
        assert res.structuredContent["reason"] == "stale_view"
        assert res.structuredContent["hold_cause"] == "split_pair"
    finally:
        stop_coordinator(tmp_path)


def _register_without_content(tmp_path: Path) -> None:
    """Another session's first edit of the file fails, so nothing records what it left."""
    endpoint, edit = resolve_endpoint(tmp_path), {"session_id": str(uuid4()), "path": REL}
    assert _cc_post(endpoint, "/hooks/pre-edit", edit).get("ok") is True
    assert _cc_post(endpoint, "/hooks/post-edit", {**edit, "content_hash": None, "success": False}).get("ok") is True


def test_gate_denies_a_file_whose_content_is_not_recorded_and_says_what_records_it(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """The coordinator has a version and a grant for the file and no content, so
    it cannot say whether the file changed. The gate denies with the cause, and
    its step is the only one that ends: reacquiring and reading again answer
    the same for ever."""
    _seed(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        cfg = _config(tmp_path)
        _register_without_content(tmp_path)
        read = _do_read(vol, cfg, REL)
        version, generation = _comparand(read)

        res = _do_gate(vol, cfg, REL, version, generation)

        assert (version, generation) == (1, 1), "control: both comparands are confirmed"
        assert "registration" not in read.structuredContent
        assert res.isError is True
        assert {key: res.structuredContent[key] for key in ("reason", "hold_cause", "recover", "retryable")} == {
            "reason": "stale_view", "hold_cause": "content_claim_absent", "recover": "reacquire", "retryable": False,
        }
        step = res.structuredContent["next_step"]
        assert step.startswith("Do not take the external action")
        assert [item.text for item in res.content] == [res.structuredContent["detail"], step]
    finally:
        stop_coordinator(tmp_path)


def test_a_coordinator_that_cannot_say_whether_content_is_recorded_gives_no_generation(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A coordinator older than the registration ignores the ask. Its number is
    not handed over as confirmed, so the agent meets the refusal that ends in
    "report it" instead of a hold no write would clear."""
    _seed(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        cfg = _config(tmp_path)
        real_post = coherent_volume_module._coordinator_post

        def older(endpoint: object, path: str, payload: dict, **kwargs: object) -> dict:
            return {k: v for k, v in real_post(endpoint, path, payload, **kwargs).items() if k != "registration"}

        monkeypatch.setattr(coherent_volume_module, "_coordinator_post", older)
        assert _do_reacquire(vol, cfg, REL).isError is False
        version, generation = _comparand(_do_read(vol, cfg, REL))

        assert (version, generation) == (1, None)
        refused = _do_gate(vol, cfg, REL, version, generation).structuredContent
        assert refused["reason"] == "missing_comparand"
        assert "do not take the action; report it" in refused["detail"]
        assert "one from before 0.17.0 until it is restarted" in refused["detail"]
    finally:
        stop_coordinator(tmp_path)


def test_gate_refuses_a_missing_authority_comparand_as_an_agent_error(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A null expected_generation gets a TYPED agent error, not the retryable
    coherence deny, and its detail is the whole recovery: pass the pair of the
    read the agent decided from; reacquire, read and decide again when that
    read had no number; stop when there is still none. Prevents an agent
    restarting a coordinator that works, or passing a newer read's pair for a
    decision it made on older bytes."""
    _seed(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        cfg = _config(tmp_path)
        version, _generation = _comparand(_do_read(vol, cfg, REL))
        res = _do_gate(vol, cfg, REL, version, None)
        assert res.isError is True, "no comparand must never mean 'proceed'"
        assert res.structuredContent["reason"] == "missing_comparand"
        assert res.structuredContent["recover"] == "reread"
        assert res.structuredContent["retryable"] is False
        assert res.structuredContent["detail"] == _MISSING_COMPARAND_DETAIL
        # The refused read hands control back to a step that names either word,
        # and a host may show this detail with nothing to tell it from a step.
        assert [_MISSING_COMPARAND_DETAIL.count(word) for word in ("stale_view", "swg_status")] == [0, 0]
    finally:
        stop_coordinator(tmp_path)


def test_a_null_generation_after_a_peer_commit_survives_a_reread_and_clears_on_reacquire(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """The swg_gate description and its missing_comparand detail tell an agent
    whose read came back with owner_generation=null to swg_reacquire and read
    again before it gives up. This is the case that needs it: a peer's commit leaves this
    session's view invalid, so every read succeeds with a null generation on
    a coordinator that does report generations. Reading again does not clear
    it, and reacquiring does. Without the reacquire step the agent stops and
    reports a coordinator that is working."""
    _seed(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        cfg = _config(tmp_path)
        _comparand(_do_read(vol, cfg, REL))
        _vol(tmp_path, fast_cfg).write(REL, b"peer-moved-it")

        first = _do_read(vol, cfg, REL)
        assert first.isError is False
        version, generation = _comparand(first)
        assert generation is None, "a view a peer commit made invalid reports no generation"
        refused = _do_gate(vol, cfg, REL, version, generation)
        assert refused.structuredContent["reason"] == "missing_comparand"

        reread = _do_read(vol, cfg, REL)
        assert reread.isError is False
        assert _comparand(reread)[1] is None, "reading again does not clear it"

        assert _do_reacquire(vol, cfg, REL).isError is False
        version, generation = _comparand(_do_read(vol, cfg, REL))
        assert isinstance(generation, int), "reacquiring clears it"
        cleared = _do_gate(vol, cfg, REL, version, generation)
        assert cleared.structuredContent["decision"] == "proceed"
    finally:
        stop_coordinator(tmp_path)


def test_the_gate_proceeds_on_a_newer_reads_pair_so_only_the_text_ties_it_to_the_decision(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """The gate compares the pair it is given with the file, and cannot know
    which read the agent decided from. After a peer's commit, a pair from a
    later read proceeds while the pair of the read the decision used is
    refused. That is why the recovery text names "the swg_read you decided
    from" and says to decide again after any new read."""
    _seed(tmp_path)
    (tmp_path / OTHER).write_bytes(b"other")
    vol = _vol(tmp_path, fast_cfg)
    try:
        cfg = _config(tmp_path)
        decided_on = _comparand(_do_read(vol, cfg, REL))
        _vol(tmp_path, fast_cfg).write(REL, b"peer-moved-it")
        assert _do_reacquire(vol, cfg, OTHER).isError is False

        newer = _comparand(_do_read(vol, cfg, REL))

        assert newer[0] > decided_on[0] and isinstance(newer[1], int)
        assert _do_gate(vol, cfg, REL, *newer).structuredContent["decision"] == "proceed"
        assert _do_gate(vol, cfg, REL, *decided_on).structuredContent["reason"] == "stale_view"
    finally:
        stop_coordinator(tmp_path)


def test_one_reacquire_and_a_reread_of_every_input_clears_two_null_generations(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A decision that used two files, both read with a null generation after
    a peer's commits. Recovering them one at a time never works: the second
    reacquire ends the grant the first file was reread under. One reacquire
    followed by a reread of both clears both, which is what the recovery text
    says. Without "every file you decided from" the agent goes round for ever."""
    _seed(tmp_path)
    (tmp_path / OTHER).write_bytes(b"other")
    vol = _vol(tmp_path, fast_cfg)
    try:
        cfg = _config(tmp_path)
        for rel in (REL, OTHER):
            _do_read(vol, cfg, rel)
        peer = _vol(tmp_path, fast_cfg)
        for rel in (REL, OTHER):
            peer.write(rel, b"peer-moved-it")
        assert [_comparand(_do_read(vol, cfg, rel))[1] for rel in (REL, OTHER)] == [None, None]

        one_at_a_time = {}
        for rel in (REL, OTHER):
            assert _do_reacquire(vol, cfg, rel).isError is False
            one_at_a_time[rel] = _comparand(_do_read(vol, cfg, rel))
        refused = _do_gate(vol, cfg, REL, *one_at_a_time[REL])
        assert refused.structuredContent["reason"] == "stale_view"

        assert _do_reacquire(vol, cfg, REL).isError is False
        pairs = {rel: _comparand(_do_read(vol, cfg, rel)) for rel in (REL, OTHER)}
        verdicts = [_do_gate(vol, cfg, rel, *pairs[rel]).structuredContent.get("decision") for rel in (REL, OTHER)]
        assert verdicts == ["proceed", "proceed"]
    finally:
        stop_coordinator(tmp_path)


def test_gate_rejects_a_path_outside_the_root(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """The gate re-validates its path like every other tool on this surface."""
    _seed(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        res = _do_gate(vol, _config(tmp_path), "../escape.txt", 1, 0)
        assert res.isError is True
        assert res.structuredContent["reason"] == "invalid_path"
    finally:
        stop_coordinator(tmp_path)


def test_gate_does_not_absolve_a_foreign_edit_for_the_next_write(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A verification must not count as an observation. The gate re-reads the
    file to compare comparands and DISCARDS the bytes, so it must leave the
    foreign-edit baseline alone. Otherwise calling the safety tool would make
    the NEXT write less safe than not calling it: the write-side guard would
    see the out-of-band bytes as already-observed and clobber them instead of
    denying."""
    from ccs.mcp.server import _do_write

    _seed(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        cfg = _config(tmp_path)
        version, generation = _comparand(_do_read(vol, cfg, REL))
        # An out-of-band editor changes the file behind the coordinator.
        (tmp_path / REL).write_bytes(b"foreign-v2")

        gated = _do_gate(vol, cfg, REL, version, generation)
        assert gated.isError is True, "the gate itself must HOLD on a foreign edit"

        # The write-side foreign-edit guard must STILL fire — the gate call
        # cannot have laundered the edit the agent never saw.
        denied = _do_write(vol, cfg, REL, "AGENT-WRITE")
        assert denied.isError is True, (
            "calling swg_gate must not absolve a foreign edit for the next write"
        )
        assert (tmp_path / REL).read_bytes() == b"foreign-v2", (
            "the foreign bytes must survive; the agent's write was denied"
        )
    finally:
        stop_coordinator(tmp_path)


def test_gate_on_a_vanished_input_answers_check_path_not_reacquire(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A vanished input must not be advertised as retryable-by-reacquire: the
    agent would be told to reacquire a file that no longer exists, and
    swg_reacquire would then refuse it. The gate answers with the same
    file_not_found shape swg_read gives, so the recovery advice matches
    reality."""
    _seed(tmp_path)
    vol = _vol(tmp_path, fast_cfg)
    try:
        cfg = _config(tmp_path)
        version, generation = _comparand(_do_read(vol, cfg, REL))
        (tmp_path / REL).unlink()
        res = _do_gate(vol, cfg, REL, version, generation)
        assert res.isError is True
        assert res.structuredContent["reason"] == "file_not_found"
        assert res.structuredContent["recover"] == "check_path"
        assert res.structuredContent["retryable"] is False
    finally:
        stop_coordinator(tmp_path)


def test_gate_surfaces_grant_preempted_and_re_denies_on_bare_retry(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Wire contract for the write-preemption leg. A peer's pessimistic
    write-acquire preempts the holder while the ``(version, owner_generation)``
    pair stays put, so ``swg_gate`` must DENY with ``reason=stale_view`` and the
    typed ``hold_cause=grant_preempted`` -- distinct from the strict leg's
    ``read_denied``. And the deny is LEVEL-triggered at the wire: a bare second
    call with the same comparands (the H4 retry shape) re-denies rather than
    admitting, because the fence's verification read no longer re-grants the
    preempted holder. Uses the tracked-but-NOT-strict topology, where the
    preempted re-read is a warn re-grant rather than a strict deny."""
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    coord_root = tmp_path / "coord"
    coord_root.mkdir()
    root_w = tmp_path / "w"
    root_w.mkdir()
    lifecycle.ensure_coordinator(coord_root, config=fast_cfg)
    try:
        ep = resolve_endpoint(coord_root)
        _cc_post(ep, "/policy/track", {"paths": ["task.txt"]})
        vol = CoherentVolume(
            root_w,
            on_error="strict",
            on_stale_write="allow",
            remote_endpoint=resolve_remote_endpoint("127.0.0.1", ep.port, ep.bearer),
        )
        cfg = SessionConfig(root=root_w.resolve(), managed=("*",))
        (root_w / "task.txt").write_bytes(b"task-v1")
        vol.write("task.txt", b"task-v1")  # M grant at v1
        version, generation = _comparand(_do_read(vol, cfg, "task.txt"))
        # A peer write-acquires, silently revoking this holder's grant.
        resp = _cc_post(
            ep, "/hooks/pre-edit", {"session_id": str(uuid4()), "path": "task.txt"}
        )
        assert resp.get("ok") is True, f"peer write-acquire failed: {resp}"

        res = _do_gate(vol, cfg, "task.txt", version, generation)
        assert res.isError is True, "a preempted grant must DENY, not proceed"
        assert res.structuredContent["reason"] == "stale_view"
        # grant_preempted (not version_moved) already proves the version never
        # moved -- the peer acquired but did not commit. Do NOT read through the
        # volume here to re-check it: an ordinary observe=True read re-grants
        # SHARED and would launder the preempted state (finding #1's own
        # mechanism), defeating the level-triggered check below.
        assert res.structuredContent["hold_cause"] == "grant_preempted"

        # Level-triggered: a bare retry (no reacquire) must re-DENY, not admit.
        res2 = _do_gate(vol, cfg, "task.txt", version, generation)
        assert res2.isError is True, "a bare retry must re-deny, not admit"
        assert res2.structuredContent["hold_cause"] == "grant_preempted"
    finally:
        stop_coordinator(coord_root)
