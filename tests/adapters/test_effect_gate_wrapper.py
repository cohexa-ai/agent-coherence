# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Tests for the effect-ordering gate wrapper (``gate()``).

EO-8 regression: an escaping effect is HELD (never fires) when a gated input's
version advanced between capture and fire, and fires when the input is
unchanged. Generation-fence regression: the effect is also HELD when a sweep
reclaimed the grant the decision was read under — owner_generation advanced
while the version stayed put, the drift a version-only comparand cannot see.
Uses a REAL coordinator subprocess (the ``test_coherent_volume.py`` pattern)
with a FIXED-STALE BUFFER: the peer commit (or the sweep reclaim) is driven
explicitly inside ``decide()`` (between capture and re-validate), never a
sleep.
"""

from __future__ import annotations

import _thread
import asyncio
import concurrent.futures
import contextlib
import copy
import dataclasses
import functools
import gc
import hashlib
import inspect
import itertools
import json
import os
import pickle
import subprocess
import sys
import threading
import time
import types
import warnings
import weakref
from collections.abc import AsyncIterator, Callable, Coroutine, Iterable, Iterator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import pytest

import ccs.adapters._lazy_effect as lazy_effect_module
import ccs.adapters.coherent_volume as coherent_volume_module
import ccs.adapters.effect_gate as effect_gate_module
import ccs.core.exceptions as exceptions_module
from ccs.adapters._lazy_effect import _chained_errors, _native_step_types, _suspended_chain
from ccs.adapters.claude_code import lifecycle
from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer, caller_principal_identity
from ccs.adapters.claude_code.lifecycle import LifecycleConfig, stop_coordinator
from ccs.adapters.coherent_volume import CoherentVolume
from ccs.adapters.effect_gate import check_fence, gate
from ccs.cli._coherence_client import CoordinatorUnavailable, resolve_endpoint, resolve_remote_endpoint
from ccs.cli._coherence_client import post as _cc_post
from ccs.core.basis import EffectBasisMember
from ccs.core.exceptions import (
    EFFECT_ALREADY_CONFIRMED_REASON,
    EFFECT_BASIS_STALE_REASON,
    EFFECT_BEGIN_REFUSAL_REASONS,
    EFFECT_KEY_REJECTED_REASON,
    EFFECT_OUTCOME_UNKNOWN_REASON,
    EFFECT_PAYLOAD_MISMATCH_REASON,
    EFFECT_RECONCILER_ONLY_REASON,
    HOLD_CONTENT_CLAIM_ABSENT,
    HOLD_GENERATION_UNCONFIRMED,
    HOLD_GRANT_PREEMPTED,
    HOLD_GRANT_RECLAIMED,
    HOLD_INPUT_VANISHED,
    HOLD_READ_DENIED,
    HOLD_SPLIT_PAIR,
    HOLD_VERSION_MOVED,
    HOLD_VERSION_UNCONFIRMED,
    KEY_STATE_FRESH,
    KEY_STATE_NOT_CHECKED,
    KEY_STATE_RECORDED,
    KEY_STATE_UNKNOWN,
    KEY_STATES,
    CasIndeterminate,
    CoherenceDegradedWarning,
    CoherenceError,
    CommitUnconfirmed,
    EffectInputInvalid,
    EffectNotRun,
    StaleView,
)
from ccs.core.types import EffectBeginAdmitted, EffectBeginRefused, EffectRecord, EffectSettled, EffectSettleRefused
from tests.pid_lock_helpers import write_coordinator_pid_file

REL = "data/config.txt"


@pytest.fixture
def fast_cfg() -> LifecycleConfig:
    """Coordinator config tuned for fast tests (no idle shutdown)."""
    return LifecycleConfig(
        idle_shutdown_sec=0,
        sweep_interval_sec=0.1,
        notice_evict_max_age_sec=1.0,
        port_file_retry_attempts=20,
        port_file_retry_interval_sec=0.05,
        connect_retry_attempts=10,
        connect_retry_interval_sec=0.05,
    )


def _seed(tmp_path: Path) -> None:
    (tmp_path / "data").mkdir(parents=True, exist_ok=True)


def test_gate_exported_from_adapters_package() -> None:
    """``gate`` is reachable from the package (the lazy ``__getattr__`` export)."""
    from ccs.adapters import gate as pkg_gate

    assert pkg_gate is gate


def test_escaping_effect_fires_when_unchanged(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """Negative control: an unchanged input fires the escaping effect once and
    returns its result, so the HELD test proves the deny, not a vacuous pass."""
    _seed(tmp_path)
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        vol.write(REL, b"config-v1")
        fired: list[str] = []

        def decide(data: bytes) -> str:
            assert data == b"config-v1"
            return "deploy"

        def effect(decision: str) -> str:
            fired.append(decision)
            return f"{decision}-fired"

        result = gate(vol, REL, decide=decide, effect=effect)
        assert result == "deploy-fired"
        assert fired == ["deploy"]
    finally:
        stop_coordinator(tmp_path)


def test_escaping_effect_held_when_input_advanced(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """EO-8: ``gate()`` HOLDs (raises ``StaleView``, the effect NEVER fires) when
    a peer advances the gated input's version between capture and fire. The peer
    commit is a fixed-stale buffer driven inside ``decide()``, not a sleep."""
    _seed(tmp_path)
    vol_a = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        vol_a.write(REL, b"config-v1")
        vol_b = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
        fired: list[str] = []

        def decide(data: bytes) -> str:
            # FIXED-STALE BUFFER: a PEER advances the input between capture and
            # the gate's re-validate -- deterministic, not a timing race.
            vol_b.write(REL, b"config-v2-peer")
            return "deploy"

        def effect(decision: str) -> str:  # pragma: no cover - must never run
            fired.append(decision)
            return "should-not-fire"

        with pytest.raises(StaleView) as exc_info:
            gate(vol_a, REL, decide=decide, effect=effect)

        assert fired == []  # the effect never fired on stale input
        # the peer's single write advanced the version by exactly one (monotonic),
        # so pin the specific drift, not merely that the two versions differ.
        assert exc_info.value.current_version == exc_info.value.expected_version + 1
    finally:
        stop_coordinator(tmp_path)


def test_escaping_effect_held_when_grant_reclaimed_strict_deny_leg(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """Generation-fence regression, strict leg (the reclaim-zombie
    interleaving): a sweep reclaims THIS holder's stalled M grant between
    capture and fire. Nothing else writes the artifact, so the version
    comparand is UNCHANGED. A CoherentVolume installs its managed globs
    strict, so the zombie's re-validation read is the byte-stable strict deny
    — which deliberately carries NO generation. PRE-FIX, gate() extracted the
    unchanged version from the deny's summary, discarded ``stale_denied``,
    and FIRED the effect straight through the deny; POST-FIX the unconfirmed
    generation HOLDs it. The reclaim is a fixed-stale buffer driven
    explicitly inside ``decide()`` with synthetic far-future ticks, never a
    sleep."""
    _seed(tmp_path)
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        vol.write(REL, b"config-v1")  # M grant, heartbeat seeded at now
        coordinator = lifecycle._SPAWNED_REGISTRY[str(tmp_path.resolve())].coordinator
        fired: list[str] = []

        def decide(data: bytes) -> str:
            # FIXED-STALE BUFFER: the sweep reclaims this holder's grant between
            # capture and re-validate (heartbeat_timeout_ticks=1 against a
            # far-future tick forces reclaim_heartbeat; max_hold stays off).
            reclaimed = coordinator.service.enforce_stable_grant_timeouts(
                current_tick=int(time.time()) + 999_999,
                heartbeat_timeout_ticks=1,
                max_hold_ticks=999_999_999,
            )
            assert reclaimed == 1, "sweep should have reclaimed exactly one grant"
            return "deploy"

        def effect(decision: str) -> str:  # pragma: no cover - must never run
            fired.append(decision)
            return "should-not-fire"

        with pytest.raises(StaleView) as exc_info:
            gate(vol, REL, decide=decide, effect=effect)

        assert fired == []  # the zombie's effect never fired through the deny
        exc = exc_info.value
        # THE pre-fix hole: the version never moved (the deny's summary still
        # matched), so a version-only comparand admitted the fire…
        assert exc.current_version == exc.expected_version
        # …and the HOLD came from the generation leg: confirmed at capture,
        # deliberately unconfirmed on the strict deny. The cause names the DENY
        # specifically — on the strict path that is how a reclaim reaches the
        # client, and it is recoverable, so it must not hide in the residual
        # "no generation reported" bucket (which includes the one case a
        # reacquire cannot fix).
        assert exc.expected_generation is not None
        assert exc.current_generation is None
        assert exc.hold_cause == HOLD_READ_DENIED
        assert "denied at re-read" in str(exc)
    finally:
        stop_coordinator(tmp_path)


def test_escaping_effect_held_when_grant_reclaimed_version_unchanged(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Generation-fence regression, warn leg: against a coordinator that
    TRACKS the artifact without strict mode (the fleet / foreign-coordinator
    shape), the zombie's re-validation is a warn-stale re-grant carrying the
    SAME version and an ADVANCED owner_generation — the exact drift a
    version-only comparand cannot see. PRE-FIX gate() compared versions,
    found them equal, and FIRED; POST-FIX it HOLDs on the moved epoch, with
    the g→g+1 drift on the exception."""
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    coord_root = tmp_path / "coord"
    coord_root.mkdir()
    root_w = tmp_path / "w"
    root_w.mkdir()
    lifecycle.ensure_coordinator(coord_root, config=fast_cfg)
    try:
        ep = resolve_endpoint(coord_root)
        # Tracked (versioned + stale detection) but NOT strict: the reclaimed
        # holder's re-read is a warn-stale re-grant, not a deny.
        _cc_post(ep, "/policy/track", {"paths": ["task.txt"]})
        vol = CoherentVolume(
            root_w,
            on_error="strict",
            on_stale_write="allow",
            remote_endpoint=resolve_remote_endpoint("127.0.0.1", ep.port, ep.bearer),
        )
        (root_w / "task.txt").write_bytes(b"task-v1")
        vol.write("task.txt", b"task-v1")  # M grant, heartbeat seeded at now
        coordinator = lifecycle._SPAWNED_REGISTRY[
            str(coord_root.resolve())
        ].coordinator
        fired: list[str] = []

        def decide(data: bytes) -> str:
            reclaimed = coordinator.service.enforce_stable_grant_timeouts(
                current_tick=int(time.time()) + 999_999,
                heartbeat_timeout_ticks=1,
                max_hold_ticks=999_999_999,
            )
            assert reclaimed == 1, "sweep should have reclaimed exactly one grant"
            return "deploy"

        def effect(decision: str) -> str:  # pragma: no cover - must never run
            fired.append(decision)
            return "should-not-fire"

        with pytest.raises(StaleView) as exc_info:
            gate(vol, "task.txt", decide=decide, effect=effect)

        assert fired == []  # the zombie's effect never fired
        exc = exc_info.value
        # THE distinguishing shape: the version never moved…
        assert exc.current_version == exc.expected_version
        # …but the ownership epoch advanced by exactly the one reclaim.
        assert exc.expected_generation is not None
        assert exc.current_generation == exc.expected_generation + 1
        assert "grant reclaimed" in str(exc)
    finally:
        stop_coordinator(coord_root)


def test_escaping_effect_held_when_grant_preempted_at_unchanged_pair(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Write-preemption sibling of the sweep-reclaim regression above: a PEER's
    pessimistic write-acquire (the ``/hooks/pre-edit`` leg of an edit) silently
    takes this holder's grant between capture and fire. Unlike a sweep reclaim
    or a voluntary release, the acquire moves NOTHING the pair can see — no
    commit yet, so the version stays put, and ``trigger="write"`` is outside
    EPOCH_BUMP_TRIGGERS, so the ownership epoch stays put too. The
    ``(version, owner_generation)`` comparands are structurally blind here; the
    gate must instead notice that the caller's grant did not STAND at the
    re-validate read (the warn-leg re-read is a stale re-grant, not a fresh
    confirm). PRE-FIX the pair compared equal and the preempted holder's
    effect FIRED; POST-FIX it HOLDs with the typed ``grant_preempted`` cause."""
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    coord_root = tmp_path / "coord"
    coord_root.mkdir()
    root_w = tmp_path / "w"
    root_w.mkdir()
    lifecycle.ensure_coordinator(coord_root, config=fast_cfg)
    try:
        ep = resolve_endpoint(coord_root)
        # Tracked but NOT strict: the preempted holder's re-read is a warn-mode
        # stale re-grant carrying the SAME confirmed (version, generation).
        _cc_post(ep, "/policy/track", {"paths": ["task.txt"]})
        vol = CoherentVolume(
            root_w,
            on_error="strict",
            on_stale_write="allow",
            remote_endpoint=resolve_remote_endpoint("127.0.0.1", ep.port, ep.bearer),
        )
        (root_w / "task.txt").write_bytes(b"task-v1")
        vol.write("task.txt", b"task-v1")  # M grant at v1
        fired: list[str] = []

        def decide(data: bytes) -> str:
            # FIXED-STALE BUFFER: the peer write-ACQUIRES between capture and
            # re-validate — a real wire-level pre-edit with no commit behind
            # it, driven deterministically inside decide(), never a sleep.
            resp = _cc_post(
                ep,
                "/hooks/pre-edit",
                {"session_id": str(uuid4()), "path": "task.txt"},
            )
            assert resp.get("ok") is True, f"peer write-acquire failed: {resp}"
            return "deploy"

        def effect(decision: str) -> str:  # pragma: no cover - must never run
            fired.append(decision)
            return "should-not-fire"

        with pytest.raises(StaleView) as exc_info:
            gate(vol, "task.txt", decide=decide, effect=effect)

        assert fired == []  # the preempted holder's effect never fired
        exc = exc_info.value
        # THE distinguishing shape vs the sweep sibling: the version never
        # moved AND the ownership epoch never moved — both comparands equal
        # and confirmed —
        assert exc.current_version == exc.expected_version
        assert exc.expected_generation is not None
        assert exc.current_generation == exc.expected_generation
        # — so the HOLD keys on the grant not standing at the re-validate.
        assert exc.hold_cause == HOLD_GRANT_PREEMPTED
        assert "was not under a standing grant" in str(exc)
    finally:
        stop_coordinator(coord_root)


def test_grant_preempted_hold_is_level_triggered_across_bare_regates(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The write-preemption HOLD must be LEVEL-triggered, not edge-triggered:
    a preempted holder that pulls the fence verdict twice with the SAME
    comparands — no ``reacquire()`` between — must HOLD BOTH times. This is the
    ``swg_gate`` retry shape (an agent that reads once, holds the pair, and
    asks again before dispatch), and the H4 reality that models retry a deny
    2-5 times.

    The hazard the fence's own re-read used to create: a warn-leg re-validate
    re-granted the caller SHARED (``post_stale_read``), healing the very grant
    loss it was checking, so the SECOND bare check took the fresh branch and
    ADMITTED — the peer still holds EXCLUSIVE. The verification read now travels
    ``verify_only`` so the coordinator does NOT re-grant on it; the caller stays
    INVALID and every bare re-check re-HOLDs until a real ``reacquire()``. This
    mirrors the strict leg (KTD-T: a strict deny never re-grants), so warn and
    strict converge. PRE-FIX the second check returned ``None`` (proceed)."""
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
        (root_w / "task.txt").write_bytes(b"task-v1")
        vol.write("task.txt", b"task-v1")  # M grant at v1
        # Capture the pair the agent would carry from its swg_read.
        _data, ev, eg = vol.read_with_version_generation("task.txt")
        # A peer write-acquires, silently revoking this holder's grant.
        resp = _cc_post(
            ep, "/hooks/pre-edit", {"session_id": str(uuid4()), "path": "task.txt"}
        )
        assert resp.get("ok") is True, f"peer write-acquire failed: {resp}"

        # Pull the fence verdict repeatedly with the SAME comparands, no
        # reacquire between — every pull must HOLD grant_preempted.
        for attempt in range(3):
            with pytest.raises(StaleView) as exc_info:
                check_fence(
                    vol,
                    "task.txt",
                    expected_version=ev,
                    expected_generation=eg,
                )
            assert exc_info.value.hold_cause == HOLD_GRANT_PREEMPTED, (
                f"attempt {attempt}: a bare re-check must re-HOLD, not admit — "
                "the fence read must not re-grant the preempted holder"
            )
            # The comparands never move: only the standing-grant leg sees it.
            assert exc_info.value.current_version == ev
            assert exc_info.value.current_generation == eg

        # Recovery is via reacquire(), which DOES re-mint a live grant — after
        # it the same path re-gates clean (the deny is recoverable, not sticky).
        vol.reacquire("task.txt")
        _d2, v2, g2 = vol.read_with_version_generation("task.txt")
        check_fence(vol, "task.txt", expected_version=v2, expected_generation=g2)
    finally:
        stop_coordinator(coord_root)


def test_escaping_effect_held_when_warn_mode_bytes_are_stale(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Warn-mode value/comparand binding: the bytes handed to decide() and the
    comparand pair come from two instants (a disk read, then the coordinator
    round-trip). On a tracked-but-NOT-strict artifact a superseded reader is
    warn-allowed — re-granted with the CURRENT pair — so the pair would
    re-validate clean at the boundary while decide() consumed bytes the
    coordinator knows are superseded. The coordinator flags exactly that
    (``hash_differs``), and an unconfirmable view yields NO confirmed
    generation, so the gate HOLDs rather than firing a stale-derived effect."""
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    coord_root = tmp_path / "coord"
    coord_root.mkdir()
    root_w = tmp_path / "w"
    root_w.mkdir()
    root_p = tmp_path / "p"
    root_p.mkdir()
    lifecycle.ensure_coordinator(coord_root, config=fast_cfg)
    try:
        ep = resolve_endpoint(coord_root)
        _cc_post(ep, "/policy/track", {"paths": ["task.txt"]})

        def vol(root: Path) -> CoherentVolume:
            return CoherentVolume(
                root,
                on_error="strict",
                on_stale_write="allow",
                remote_endpoint=resolve_remote_endpoint(
                    "127.0.0.1", ep.port, ep.bearer
                ),
            )

        worker, peer = vol(root_w), vol(root_p)
        (root_w / "task.txt").write_bytes(b"plan-A")
        (root_p / "task.txt").write_bytes(b"plan-A")
        worker.write("task.txt", b"plan-A")
        # The peer supersedes the content; the worker's own disk still holds
        # plan-A, so its next read hands decide() superseded bytes.
        peer.write("task.txt", b"plan-B")
        fired: list[str] = []

        def effect(decision: str) -> str:  # pragma: no cover - must never run
            fired.append(decision)
            return "should-not-fire"

        with pytest.raises(StaleView) as exc_info:
            gate(worker, "task.txt", decide=lambda d: d.decode(), effect=effect)

        assert fired == []  # never fired on a decision derived from plan-A
        assert exc_info.value.current_generation is None
        assert "no confirmed ownership generation" in str(exc_info.value)
    finally:
        stop_coordinator(coord_root)


def test_gate_fires_on_the_callers_own_recent_write(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """The fail-closed ``hash_differs`` rule must not over-trigger on the most
    common path there is: a caller gating an artifact it just wrote itself. Its
    own committed bytes ARE the canonical content, so the generation stays
    confirmed and the effect fires. Repeated write -> gate cycles too, so a
    commit-to-disk lag cannot accumulate into a permanent HOLD."""
    _seed(tmp_path)
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        fired: list[str] = []
        for content in (b"config-v1", b"config-v2"):
            vol.write(REL, content)
            fired.clear()
            gate(vol, REL, decide=lambda d: d.decode(), effect=fired.append)
            assert fired == [content.decode()], (
                "gating a path the caller just wrote must FIRE, never HOLD"
            )
    finally:
        stop_coordinator(tmp_path)


def test_gate_fires_on_own_write_in_warn_mode(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Same guarantee on the tracked-but-NOT-strict topology, where a superseded
    read is a warn-mode re-grant rather than a deny — the arm where an
    over-eager unconfirmed-generation rule would silently wedge every gate."""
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
        (root_w / "task.txt").write_bytes(b"plan-A")
        vol.write("task.txt", b"plan-A")
        fired: list[str] = []
        gate(vol, "task.txt", decide=lambda d: d.decode(), effect=fired.append)
        assert fired == ["plan-A"]
    finally:
        stop_coordinator(coord_root)


def test_effect_required(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    """Omitting the ``effect`` callable is a caller error (required kw-only)."""
    _seed(tmp_path)
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        vol.write(REL, b"config-v1")
        with pytest.raises(TypeError):
            gate(vol, REL, decide=lambda d: "x")  # type: ignore[call-arg]
    finally:
        stop_coordinator(tmp_path)


def test_vanished_input_holds(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    """If the gated input vanishes between capture and re-validate, the gate
    HOLDs fail-closed (cannot prove unchanged) and never fires."""
    _seed(tmp_path)
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        vol.write(REL, b"config-v1")
        fired: list[str] = []

        def decide(data: bytes) -> str:
            (tmp_path / REL).unlink()  # vanish between capture and re-validate
            return "deploy"

        def effect(decision: str) -> str:  # pragma: no cover - must never run
            fired.append(decision)
            return "x"

        with pytest.raises(StaleView):
            gate(vol, REL, decide=decide, effect=effect)
        assert fired == []
    finally:
        stop_coordinator(tmp_path)


def test_gate_holds_end_to_end_when_coordinator_degrades(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """End-to-end degrade: a real coordinator taken down between capture and
    re-validate surfaces version 0 (degrade mode, fail-closed), so the gate
    HOLDs and the escaping effect never fires on an unconfirmed input."""
    _seed(tmp_path)
    vol = CoherentVolume(
        tmp_path, managed=("data/**",), on_error="degrade", config=fast_cfg
    )
    try:
        vol.write(REL, b"config-v1")
        fired: list[str] = []

        def decide(data: bytes) -> str:
            stop_coordinator(tmp_path)  # coordinator down before the re-validate read
            return "deploy"

        def effect(decision: str) -> str:  # pragma: no cover - must never run
            fired.append(decision)
            return "should-not-fire"

        with pytest.warns(CoherenceDegradedWarning), pytest.raises(StaleView):
            gate(vol, REL, decide=decide, effect=effect)
        assert fired == []
    finally:
        stop_coordinator(tmp_path)


def test_gate_propagates_infra_error_in_strict_mode(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """Strict mode: an infra failure during the re-validate read raises a raw
    CoherenceError (NOT a StaleView HOLD), which propagates through gate()
    unmodified -- the effect still never fires."""
    _seed(tmp_path)
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)  # strict default
    try:
        vol.write(REL, b"config-v1")
        fired: list[str] = []

        def decide(data: bytes) -> str:
            stop_coordinator(tmp_path)
            return "deploy"

        def effect(decision: str) -> str:  # pragma: no cover - must never run
            fired.append(decision)
            return "should-not-fire"

        with pytest.raises(CoherenceError) as exc_info:
            gate(vol, REL, decide=decide, effect=effect)
        assert not isinstance(exc_info.value, StaleView)  # infra failure, not a HOLD
        assert fired == []
    finally:
        stop_coordinator(tmp_path)


def test_forked_child_check_fence_holds_on_the_parents_comparands(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A forked child pulling the verdict with comparands its parent captured
    must HOLD: the child re-mints its identity, so the grant the decision was
    read under is the parent's, never the child's. The fence's verification
    read re-attaches the child and is answered stale under the fresh identity
    -- on every retry, not just the first: a verify-only read must not grant
    that identity anything, or the child's next pull would be admitted. If the
    coordinator ever answered it fresh, the child would fire an effect decided
    under a grant it does not hold."""
    _seed(tmp_path)
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        vol.write(REL, b"config-v1")
        _data, version, generation = vol.read_with_version_generation(REL)
        # Confirmed comparands, so the HOLD below cannot be an unconfirmed one.
        assert version > 0 and generation is not None

        vol._after_fork()  # simulate the child-side fork handler

        # Pull the verdict repeatedly with the same comparands and no
        # reacquire() between: every pull must HOLD, not only the first.
        for attempt in range(3):
            with pytest.raises(StaleView) as exc_info:
                check_fence(vol, REL, expected_version=version, expected_generation=generation)
            exc = exc_info.value
            assert exc.hold_cause == HOLD_GRANT_PREEMPTED, f"pull {attempt + 1}"
            assert (exc.current_version, exc.current_generation) == (version, generation)
        assert vol.is_attached  # the verification read re-attached the child
    finally:
        stop_coordinator(tmp_path)


def test_forked_child_gate_raises_without_firing_while_reattach_fails(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A strict child forked between capture and re-validate, whose re-attach
    fails, raises the infra error from the re-validate read -- not a HOLD built
    on a version it never asked the coordinator for -- and the effect never
    fires."""
    _seed(tmp_path)
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)  # strict default
    try:
        vol.write(REL, b"config-v1")
        fired: list[str] = []

        def unavailable(*_args: object) -> None:
            raise CoordinatorUnavailable("server.pid missing (coordinator restarting)")

        def decide(data: bytes) -> str:
            vol._after_fork()  # the child continues the gate from here
            monkeypatch.setattr(coherent_volume_module, "resolve_endpoint", unavailable)
            return "deploy"

        def effect(decision: str) -> str:  # pragma: no cover - must never run
            fired.append(decision)
            return "should-not-fire"

        with pytest.raises(CoherenceError) as exc_info:
            gate(vol, REL, decide=decide, effect=effect)
        assert not isinstance(exc_info.value, StaleView)  # infra failure, not a HOLD
        assert fired == []
        assert not vol.is_attached
    finally:
        stop_coordinator(tmp_path)


def test_gate_accepts_pathlib_path(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    """gate() accepts an os.PathLike input (pathlib.Path), not only str, and
    fires when unchanged -- exercising the PathLike type through the real
    read_with_version round-trip."""
    _seed(tmp_path)
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        vol.write(REL, b"config-v1")
        result = gate(vol, Path(REL), decide=lambda d: "go", effect=lambda x: f"{x}-fired")
        assert result == "go-fired"
    finally:
        stop_coordinator(tmp_path)


def test_gate_does_not_absolve_a_foreign_edit_it_never_showed_the_caller(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """Python-API twin of the MCP surface's paired-write regression.

    ``gate()`` makes TWO reads, and only the first is an observation: its bytes
    go to ``decide()``, so seeding the foreign-edit baseline there is correct.
    The boundary re-read is a VERIFICATION — it compares comparands and discards
    the bytes — so it must leave the baseline alone. An out-of-band edit landing
    between the two is therefore one the caller demonstrably never saw, and the
    caller's next write must still be denied.

    Without ``observe=False`` on the boundary read the baseline advances to the
    foreign bytes, the write-side guard sees them as already-observed, and the
    agent silently clobbers an edit it was never shown — so calling the safety
    check would make the NEXT write less safe than skipping it.

    Read the two HOLDs differently. The FIRST is only a precondition: the gate
    refuses, but through the coordinator's own hash-mismatch handling, which is
    independent of the flag under test — and *which* mechanism answers is
    timing-dependent (inside the self-commit-lag window the client's
    ``hash_differs`` rule reports an unconfirmed generation; outside it the
    coordinator strict-denies), so this deliberately does not pin a
    ``hold_cause`` there. The SECOND raise is the one that pins ``observe``:
    it is the SB-23 write-side guard, asserted on its own reason text so the
    test cannot pass on an unrelated deny.
    """
    _seed(tmp_path)
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        vol.write(REL, b"config-v1")
        fired: list[str] = []

        def decide(data: bytes) -> str:
            assert data == b"config-v1", "the caller observes v1, and only v1"
            # FIXED-STALE BUFFER: an out-of-band editor lands AFTER the caller's
            # observation and BEFORE the boundary re-read — deterministic, no sleep.
            (tmp_path / REL).write_bytes(b"foreign-v2")
            return "deploy"

        def effect(decision: str) -> str:  # pragma: no cover - must never run
            fired.append(decision)
            return "should-not-fire"

        with pytest.raises(StaleView):  # precondition, not the assertion under test
            gate(vol, REL, decide=decide, effect=effect)
        assert fired == []

        # THE POINT: the caller was shown config-v1 and never foreign-v2, so the
        # write-side foreign-edit guard must still fire. Pinned on the guard's own
        # reason text — a bare `raises(StaleView)` would also accept an unrelated
        # deny (a sticky-INVALID view, a strict pre-edit refusal) and pass while
        # proving nothing.
        with pytest.raises(StaleView) as denied:
            vol.write(REL, b"agent-write")
        assert "out-of-band edit" in str(denied.value), (
            "the denial must come from the SB-23 foreign-edit guard, not from "
            f"some other refusal: {denied.value}"
        )
        assert (tmp_path / REL).read_bytes() == b"foreign-v2", (
            "the foreign bytes must survive — the gate must not have laundered "
            "an edit it read only to compare and then discarded"
        )
    finally:
        stop_coordinator(tmp_path)

# --- Fast unit tests of gate()'s pure logic (a stub volume, no coordinator) ----


class _StubVolume:
    """A minimal CoherentVolume stand-in for gate()'s pure logic: successive
    read_with_version_generation calls yield scripted
    (bytes, version, owner_generation) triples, or raise. A confirmed but
    arbitrary generation (7) is the default in version-focused tests so the
    version semantics stay isolated from the generation leg.

    The three answers the fence needs beside the pair are declared in the CLASS
    BODY, the way ``CoherentVolume`` declares them — the fence refuses a volume
    that does not report one, so a double that omits it is testing the refusal,
    not the comparand legs. Subclasses below override them per read; the
    refusal tests deliberately do NOT derive from this class."""

    #: Whether the last read was refused by the coordinator (strict deny),
    #: whether it was served without a standing grant, and whether the
    #: coordinator said it records no content for the file. False on every read
    #: here unless a subclass says otherwise.
    _last_read_denied: bool = False
    _last_read_stale: bool = False
    _last_read_unrecorded: bool = False

    def __init__(self, reads: list) -> None:
        self._reads = list(reads)
        self._i = 0

    def read_with_version_generation(
        self, path: str, *, observe: bool = True
    ) -> tuple[bytes, int, int | None]:
        item = self._reads[self._i]
        self._i += 1
        if isinstance(item, Exception):
            raise item
        return item


def test_an_unconfirmed_generation_hold_names_the_wait_before_the_write() -> None:
    """A peer's commit that is recorded and still landing holds this way on a file
    that is not strict, and nothing refuses a write() there: made at once, it
    replaces the peer's bytes with the old ones and both calls report success."""
    with pytest.raises(StaleView) as held:
        gate(
            _StubVolume([(b"cfg", 5, None), (b"cfg", 5, None)]),
            "config.yaml",
            decide=lambda _d: "decided",
            effect=lambda x: x,
        )

    assert held.value.hold_cause == HOLD_GENERATION_UNCONFIRMED
    text = str(held.value)
    assert text[text.index("(reacquire") + 1 : -1] == (
        "reacquire and re-decide, for up to about a minute: a peer's commit still landing "
        "clears by itself; if it outlasts that, the file may have been changed outside the "
        "coordinator: check the bytes reacquire() returns and write() them once; if it still "
        "holds, the coordinator does not report what the gate needs: restart it on the current "
        "version, or report it when it is the Claude Code plugin's own"
    )


def test_gate_fires_on_stub_unchanged() -> None:
    fired: list[str] = []

    def effect(x: str) -> str:
        fired.append(x)
        return "ok"

    result = gate(
        _StubVolume([(b"cfg", 5, 7), (b"cfg", 5, 7)]),
        "p",
        decide=lambda d: "go",
        effect=effect,
    )
    assert result == "ok"
    assert fired == ["go"]


def test_gate_holds_on_stub_moved() -> None:
    fired: list[str] = []
    with pytest.raises(StaleView) as exc:
        gate(
            _StubVolume([(b"cfg", 5, 7), (b"cfg", 6, 7)]),
            "p",
            decide=lambda d: "go",
            effect=fired.append,
        )
    assert fired == []
    assert exc.value.expected_version == 5
    assert exc.value.current_version == 6


def test_gate_holds_on_unconfirmed_version() -> None:
    """Fail-closed: an unresolved version (0 -- a degraded / degrade-mode read)
    HOLDs rather than firing on input the coordinator never confirmed."""
    fired: list[str] = []
    with pytest.raises(StaleView) as exc:
        gate(
            _StubVolume([(b"cfg", 0, 7), (b"cfg", 0, 7)]),
            "p",
            decide=lambda d: "go",
            effect=fired.append,
        )
    assert fired == []
    assert exc.value.expected_version == 0


def test_gate_holds_on_vanish_carries_none_current() -> None:
    fired: list[str] = []
    with pytest.raises(StaleView) as exc:
        gate(
            _StubVolume([(b"cfg", 5, 7), FileNotFoundError()]),
            "p",
            decide=lambda d: "go",
            effect=fired.append,
        )
    assert fired == []
    assert exc.value.current_version is None
    # _held() threads the capture generation through the vanish branch too, so
    # a handler reading the drift sees the same shape on every HOLD class.
    assert exc.value.expected_generation == 7
    assert exc.value.current_generation is None


def test_gate_holds_when_capture_read_degraded() -> None:
    """Degrade-mode capture: a capture read that could not be confirmed
    (version 0) HOLDs even though the re-read resolved to a real version."""
    fired: list[str] = []
    with pytest.raises(StaleView) as exc:
        gate(
            _StubVolume([(b"cfg", 0, 7), (b"cfg", 5, 7)]),
            "p",
            decide=lambda d: "go",
            effect=fired.append,
        )
    assert fired == []
    assert exc.value.expected_version == 0


def test_gate_holds_when_revalidate_read_degraded() -> None:
    """Degrade-mode re-read: a real capture (v5) whose re-read degrades to
    version 0 HOLDs -- the degrade-mode race the fail-closed guard covers.
    The ``unconfirmed`` term itself is pinned by the (0,0) case in
    test_gate_holds_on_unconfirmed_version (dropping the term fails that test);
    ``or`` vs ``and`` on the term is behaviorally equivalent across gate()'s
    reachable version domain, so no black-box test distinguishes them."""
    fired: list[str] = []
    with pytest.raises(StaleView) as exc:
        gate(
            _StubVolume([(b"cfg", 5, 7), (b"cfg", 0, 7)]),
            "p",
            decide=lambda d: "go",
            effect=fired.append,
        )
    assert fired == []
    assert exc.value.expected_version == 5
    assert exc.value.current_version == 0


def test_gate_holds_on_generation_moved_version_unchanged() -> None:
    """THE generation-fence case: the version comparand is unchanged (nothing
    re-wrote the artifact) but the ownership generation advanced (a sweep
    reclaimed the grant the decision was read under). A version-only check
    fires here; the gate must HOLD, with the drift on the exception."""
    fired: list[str] = []
    with pytest.raises(StaleView) as exc:
        gate(
            _StubVolume([(b"cfg", 5, 7), (b"cfg", 5, 8)]),
            "p",
            decide=lambda d: "go",
            effect=fired.append,
        )
    assert fired == []
    assert exc.value.expected_version == 5
    assert exc.value.current_version == 5  # the version NEVER moved
    assert exc.value.expected_generation == 7
    assert exc.value.current_generation == 8
    assert "grant reclaimed" in str(exc.value)


def test_gate_holds_on_lapsed_grant_with_pair_unchanged() -> None:
    """Pure-logic pin of the standing-grant leg: the re-validate read reports a
    LAPSED grant (a warn-mode stale re-grant) while BOTH comparands are
    unchanged and confirmed — the write-preemption shape. The pair alone would
    admit; the standing-grant check HOLDs with the typed cause."""

    class _LapsedStub(_StubVolume):
        def read_with_version_generation(
            self, path: str, *, observe: bool = True
        ) -> tuple[bytes, int, int | None]:
            out = super().read_with_version_generation(path, observe=observe)
            # The observe=False read is the fence's re-validate: the
            # coordinator answered it with a stale re-grant, not a confirm.
            self._last_read_stale = not observe
            return out

    with pytest.raises(StaleView) as exc:
        gate(
            _LapsedStub([(b"c", 5, 7), (b"c", 5, 7)]),
            "p",
            decide=lambda d: "go",
            effect=lambda x: x,
        )
    assert exc.value.hold_cause == HOLD_GRANT_PREEMPTED
    assert exc.value.expected_version == 5
    assert exc.value.current_version == 5
    assert exc.value.expected_generation == 7
    assert exc.value.current_generation == 7


def test_check_fence_refuses_a_volume_that_cannot_report_grant_state() -> None:
    """A volume that cannot report the grant state of its last read is REFUSED,
    not silently treated as standing under a live grant.

    The two flags used to be read through ``getattr(..., False)``, justified as
    compatibility for duck-typed volumes predating them. That allowance
    silently disabled the third fence leg — the one that catches a peer's
    pessimistic write-acquire, which moves NEITHER comparand — so the clean,
    unchanged pair below FIRED the escaping effect for any such object. Its
    twin above (``test_gate_holds_on_lapsed_grant_with_pair_unchanged``) is the
    same pair with the flags supplied, and still HOLDs: this closes the hole
    without disabling the leg.

    The refusal is caught on the DOCUMENTED BASE CLASS, never on the concrete
    type. A missing ``FenceComparands`` keyword raises ``TypeError`` and a bare
    attribute read raises ``AttributeError``; neither is catchable as a
    coherence failure, so the caller that holds today (``ccs.mcp.server``
    catches exactly this base around ``check_fence``) would CRASH instead of
    holding. A ``pytest.raises`` on the concrete type cannot see that
    regression — which is the whole reason this test exists.
    """

    class _GrantStateBlindVolume:
        """Duck-typed volume that answers with both comparands but never says
        whether its read was refused or served without a standing grant."""

        def read_with_version_generation(
            self, path: str, *, observe: bool = True
        ) -> tuple[bytes, int, int | None]:
            return (b"cfg", 5, 7)

    fired: list[str] = []
    with pytest.raises(CoherenceError) as exc:
        gate(
            _GrantStateBlindVolume(),
            "p",
            decide=lambda d: "go",
            effect=fired.append,
        )
    # PRE-FIX this pair was confirmed, unchanged and (by default) ungrant-checked:
    # the effect fired. The refusal is worth nothing if the effect still ran.
    assert fired == []
    # Typed, not a HOLD: re-reading cannot supply a flag the volume never
    # declares, so answering with the retryable ``stale_view`` recovery would
    # send a cooperating agent into a reacquire loop that can never clear.
    assert not isinstance(exc.value, StaleView)


def test_check_fence_refuses_a_volume_reporting_only_the_deny_flag() -> None:
    """The half-equipped shape, which is exactly the fail-open the pair-only
    default produced: a volume that reports the strict-deny answer but not the
    standing-grant one keeps the deny leg and silently loses the preemption
    leg. Refused as well — the fence needs BOTH answers, and a partially
    equipped volume is the one an incremental implementer actually writes.

    Caught on the base class for the same reason as its sibling above.
    """

    class _HalfBlindVolume:
        #: Declared. Its sibling ``_last_read_stale`` deliberately is NOT — that
        #: asymmetry is the point of this double.
        _last_read_denied = False

        def read_with_version_generation(
            self, path: str, *, observe: bool = True
        ) -> tuple[bytes, int, int | None]:
            return (b"cfg", 5, 7)

    fired: list[str] = []
    with pytest.raises(CoherenceError) as exc:
        gate(
            _HalfBlindVolume(),
            "p",
            decide=lambda d: "go",
            effect=fired.append,
        )
    assert fired == []
    assert not isinstance(exc.value, StaleView)


def test_check_fence_refuses_a_volume_that_cannot_say_whether_content_is_recorded() -> None:
    """A volume that reports the grant answers but not whether the coordinator
    records the file's content is refused too: read with a default, the absent
    answer would mean "recorded", and the effect would run on a file nothing
    vouches for. The message names the one it is missing."""

    class _ContentBlindVolume:
        _last_read_denied = False
        _last_read_stale = False

        def read_with_version_generation(
            self, path: str, *, observe: bool = True
        ) -> tuple[bytes, int, int | None]:
            return (b"cfg", 5, 7)

    fired: list[str] = []
    with pytest.raises(CoherenceError) as exc:
        gate(_ContentBlindVolume(), "p", decide=lambda d: "go", effect=fired.append)

    assert fired == []
    assert not isinstance(exc.value, StaleView)
    assert "(missing _last_read_unrecorded)" in str(exc.value)


def test_grant_reclaimed_wins_when_lapsed_and_generation_both_moved() -> None:
    """Branch-priority pin for _held(): when the re-read is BOTH lapsed AND the
    ownership generation moved (a sweep reclaim that also left the caller
    without a standing grant), the more-specific ``grant_reclaimed`` cause must
    win over ``grant_preempted`` — the generation check sits before the lapsed
    check, so the g->g+1 drift is named rather than hidden behind the residual
    preemption label."""

    class _LapsedStub(_StubVolume):
        def read_with_version_generation(
            self, path: str, *, observe: bool = True
        ) -> tuple[bytes, int, int | None]:
            out = super().read_with_version_generation(path, observe=observe)
            self._last_read_stale = not observe
            return out

    with pytest.raises(StaleView) as exc:
        gate(
            # capture (v5,g7); re-validate (v5,g8) AND lapsed.
            _LapsedStub([(b"c", 5, 7), (b"c", 5, 8)]),
            "p",
            decide=lambda d: "go",
            effect=lambda x: x,
        )
    assert exc.value.hold_cause == HOLD_GRANT_RECLAIMED
    assert exc.value.current_generation == exc.value.expected_generation + 1


def test_gate_holds_on_unconfirmed_capture_generation() -> None:
    """Fail-closed: a capture read with no confirmed generation (an older
    coordinator that predates the fence, a strict deny, or a degraded read)
    HOLDs even though both versions match and the re-read carries one."""
    fired: list[str] = []
    with pytest.raises(StaleView) as exc:
        gate(
            _StubVolume([(b"cfg", 5, None), (b"cfg", 5, 7)]),
            "p",
            decide=lambda d: "go",
            effect=fired.append,
        )
    assert fired == []
    assert exc.value.expected_generation is None
    assert exc.value.current_generation == 7


def test_gate_holds_on_unconfirmed_revalidate_generation() -> None:
    """Fail-closed, the other leg: a confirmed capture whose re-read loses the
    generation confirmation (a deny or degrade mid-flight) HOLDs."""
    fired: list[str] = []
    with pytest.raises(StaleView) as exc:
        gate(
            _StubVolume([(b"cfg", 5, 7), (b"cfg", 5, None)]),
            "p",
            decide=lambda d: "go",
            effect=fired.append,
        )
    assert fired == []
    assert exc.value.expected_generation == 7
    assert exc.value.current_generation is None


def test_gate_holds_when_both_comparands_moved_version_detail_wins() -> None:
    """Both axes moved at once (a peer commit AND a reclaim). It HOLDs, carries
    both drifts, and the message reports the version move — the deliberate
    branch priority in _held(), which is otherwise unpinned."""
    fired: list[str] = []
    with pytest.raises(StaleView) as exc:
        gate(
            _StubVolume([(b"cfg", 5, 7), (b"cfg", 6, 8)]),
            "p",
            decide=lambda d: "go",
            effect=fired.append,
        )
    assert fired == []
    assert (exc.value.expected_version, exc.value.current_version) == (5, 6)
    assert (exc.value.expected_generation, exc.value.current_generation) == (7, 8)
    assert "moved to v6" in str(exc.value)


def test_gate_holds_when_generation_unconfirmed_on_both_reads() -> None:
    """The shape an older coordinator produces on EVERY read: matching versions
    and None generations on both sides. Two Nones are not "no movement" — the
    gate must HOLD loudly rather than silently reverting to the
    generation-blind check."""
    fired: list[str] = []
    with pytest.raises(StaleView) as exc:
        gate(
            _StubVolume([(b"cfg", 5, None), (b"cfg", 5, None)]),
            "p",
            decide=lambda d: "go",
            effect=fired.append,
        )
    assert fired == []
    assert exc.value.expected_generation is None
    assert exc.value.current_generation is None
    assert "no confirmed ownership generation" in str(exc.value)


def test_gate_requires_callable_effect() -> None:
    """The explicit non-callable ``effect`` guard (distinct from omitting it)."""
    with pytest.raises(TypeError):
        gate(_StubVolume([(b"x", 1, 7)]), "p", decide=lambda d: "go", effect=5)  # type: ignore[arg-type]


def test_gate_requires_callable_decide() -> None:
    with pytest.raises(TypeError):
        gate(_StubVolume([(b"x", 1, 7)]), "p", decide=None, effect=lambda x: x)  # type: ignore[arg-type]


def test_gate_hold_tolerates_non_pathlike_path() -> None:
    """The HOLD message builds via os.fspath() but falls back to str(), so a
    duck-typed volume with a non-PathLike path still raises StaleView rather than
    a masking TypeError (a real CoherentVolume rejects such a path earlier)."""
    with pytest.raises(StaleView):
        gate(
            _StubVolume([(b"cfg", 5, 7), (b"cfg", 6, 7)]),
            12345,  # type: ignore[arg-type]
            decide=lambda d: "go",
            effect=lambda x: x,
        )


def test_bare_stale_view_exposes_none_version_attrs() -> None:
    """A StaleView raised without drift (the coordinator deny sites) still
    exposes expected_version/current_version AND the generation pair as None,
    so a generic ``except StaleView`` handler reads the same shape gate()
    raises."""
    exc = StaleView("peer committed a newer version")
    assert exc.expected_version is None
    assert exc.current_version is None
    assert exc.expected_generation is None
    assert exc.current_generation is None


def test_hold_cause_is_typed_per_class() -> None:
    """Every HOLD class carries a distinct typed cause, so an agent branches on
    a value rather than substring-matching the human message — and can tell a
    HOLD reacquire() clears from one that it never will.

    All SEVEN shipped causes, asserted through the wrapper's public surface.
    This is the characterisation that pins the in-process verdict across the
    move of the branch table into ``ccs.core.fence``: the classification now has
    a second caller, and a reason that quietly changed identity during the move
    would keep every message-text assertion in this file green while sending an
    agent down the wrong recovery.
    """
    from ccs.core.exceptions import (
        HOLD_GENERATION_UNCONFIRMED,
        HOLD_GRANT_RECLAIMED,
        HOLD_INPUT_VANISHED,
        HOLD_VERSION_MOVED,
        HOLD_VERSION_UNCONFIRMED,
    )

    class _FlaggedStub(_StubVolume):
        """A stub whose re-validate read (``observe=False``) reports the
        coordinator's grant-state answer — a strict deny, a lapsed grant, or
        neither — the way a real volume records it on ``_last_read_*``."""

        def __init__(self, reads: list, *, denied: bool, lapsed: bool) -> None:
            super().__init__(reads)
            self._denied = denied
            self._lapsed = lapsed
            self._last_read_denied = False
            self._last_read_stale = False

        def read_with_version_generation(
            self, path: str, *, observe: bool = True
        ) -> tuple[bytes, int, int | None]:
            out = super().read_with_version_generation(path, observe=observe)
            self._last_read_denied = self._denied and not observe
            self._last_read_stale = self._lapsed and not observe
            return out

    cases = [
        ([(b"c", 5, 7), (b"c", 6, 7)], False, False, HOLD_VERSION_MOVED),
        ([(b"c", 5, 7), (b"c", 5, 8)], False, False, HOLD_GRANT_RECLAIMED),
        ([(b"c", 5, 7), FileNotFoundError()], False, False, HOLD_INPUT_VANISHED),
        ([(b"c", 5, 7), (b"c", 0, 7)], False, False, HOLD_VERSION_UNCONFIRMED),
        ([(b"c", 5, 7), (b"c", 5, None)], False, False, HOLD_GENERATION_UNCONFIRMED),
        # A strict deny: the coordinator refused the re-read, which on the
        # in-process wire also means it reported no generation.
        ([(b"c", 5, 7), (b"c", 5, None)], True, False, HOLD_READ_DENIED),
        # A peer's write-claim preemption: both comparands confirmed AND
        # unchanged, but the re-read was served without a standing grant.
        ([(b"c", 5, 7), (b"c", 5, 7)], False, True, HOLD_GRANT_PREEMPTED),
    ]
    for reads, denied, lapsed, expected_cause in cases:
        with pytest.raises(StaleView) as exc:
            gate(
                _FlaggedStub(reads, denied=denied, lapsed=lapsed),
                "p",
                decide=lambda d: "go",
                effect=lambda x: x,
            )
        assert exc.value.hold_cause == expected_cause, (reads, denied, lapsed)
    # A bare coordinator-raised StaleView carries no cause (uniform shape).
    assert StaleView("peer committed").hold_cause is None


def test_in_process_fence_still_admits_a_clean_pair_after_the_core_move() -> None:
    """The other half of the characterisation: a confirmed, unchanged pair under
    a standing grant still PROCEEDS.

    A move that only ever adds HOLDs is not behaviour-preserving either — an
    over-eager new leg (the content-claim leg is one) would hold every effect in
    the product, and every HOLD assertion above would still pass.
    """
    fired: list[str] = []
    result = gate(
        _StubVolume([(b"cfg", 5, 7), (b"cfg", 5, 7)]),
        "p",
        decide=lambda d: "go",
        effect=lambda x: (fired.append(x), "ok")[1],
    )
    assert result == "ok"
    assert fired == ["go"]


def test_a_split_pair_hold_names_a_write_whose_commit_did_not_reach_the_coordinator() -> None:
    """The gate's hold for a split pair lists the same causes as the volume's
    read refusal, this volume's own unrecorded write among them, and names the
    write that records the bytes.

    Prevents the gate and the read giving one coordinator answer two causes."""
    from ccs.adapters.effect_gate import _held
    from ccs.core.exceptions import HOLD_SPLIT_PAIR
    from ccs.core.types import FenceComparands

    comparands = FenceComparands(
        expected_version=3, current_version=3, expected_generation=1, current_generation=1,
        read_refused=True, split_pair=True, grant_did_not_stand=False, content_claim_present=True,
    )

    held = _held("data/plan.md", comparands, HOLD_SPLIT_PAIR)

    assert "a write whose commit did not reach the coordinator" in str(held), held
    assert "write()" in str(held), held



# --- The call without idempotency_key= is pinned byte for byte ---------------


def test_a_keyless_version_moved_hold_keeps_its_message_bytes() -> None:
    """A hold raised without a key carries the same message it always has.

    Prevents a keyed branch from leaking its recovery text into the call that
    never asked for a record."""
    with pytest.raises(StaleView) as exc:
        gate(
            _StubVolume([(b"cfg", 5, 7), (b"cfg", 6, 7)]),
            "p",
            decide=lambda d: "go",
            effect=lambda x: x,
        )

    assert str(exc.value) == (
        "effect held: p moved to v6 since it was read at v5; effect not fired "
        "(reacquire and re-decide)"
    )


class _SplitOnVerifyStub(_StubVolume):
    """The verify read (``observe=False``) is refused as a split pair, the way
    a real volume records the coordinator's answer on ``_last_read_*``."""

    _last_read_split: bool = False

    def read_with_version_generation(
        self, path: str, *, observe: bool = True
    ) -> tuple[bytes, int, int | None]:
        out = super().read_with_version_generation(path, observe=observe)
        self._last_read_denied = self._last_read_split = not observe
        return out


def test_a_keyless_split_pair_hold_keeps_its_message_bytes() -> None:
    """The split-pair hold names its own recovery, not the reacquire one, and
    keeps the bytes it has without a key."""
    with pytest.raises(StaleView) as exc:
        gate(
            _SplitOnVerifyStub([(b"cfg", 5, 7), (b"cfg", 5, 7)]),
            "p",
            decide=lambda d: "go",
            effect=lambda x: x,
        )

    assert str(exc.value) == (
        "effect held: p is not on disk as the coordinator records it (a peer's "
        "write still landing, a change made outside the coordinator, a commit "
        "whose disk write failed, or a write whose commit did not reach the "
        "coordinator) since it was read at v5; effect not fired (a peer's write "
        "still landing clears by itself, so re-gate for up to about a minute; "
        "a hold that outlasts that can be another session's open edit, and a "
        "write() takes the file from it: reacquire(), which gives back this "
        "volume's own holds, then run agent-coherence-status --root ROOT, with "
        "ROOT this volume's root (for a remote_endpoint volume, run it where its "
        "coordinator runs, with that coordinator's root); it may list the file in another spelling that "
        "opens it, under the path a link leads to, or with the middle of a long "
        "path cut out; while it shows a session holding the file EXCLUSIVE or "
        "MODIFIED, or does not list the file, which means it cannot tell, wait "
        "and re-gate, and report it after 30 minutes; otherwise it is a change the coordinator has "
        "not recorded: write() the bytes reacquire() returns, or your merge of "
        "them, to record them, then read and re-decide)"
    )


def test_a_hold_on_unrecorded_content_names_the_write_that_clears_it() -> None:
    """A reacquire does not record a file's content, so the hold does not name
    the reacquire recovery: an agent following that one would go round for
    ever."""

    class _UnrecordedStub(_StubVolume):
        _last_read_unrecorded = True

    with pytest.raises(StaleView) as exc:
        gate(_UnrecordedStub([(b"cfg", 5, 7), (b"cfg", 5, 7)]), "p", decide=lambda d: "go", effect=lambda x: x)

    assert exc.value.hold_cause == HOLD_CONTENT_CLAIM_ABSENT
    assert exc.value.reason == StaleView.reason
    assert str(exc.value) == (
        "effect held: p has no content recorded at the coordinator, so nothing "
        "confirms it is unchanged since it was read at v5; effect not fired "
        "(reading it again, or reacquire(), does not record it. Call reacquire(), "
        "which gives back this volume's own holds, then run "
        "agent-coherence-status --root ROOT, with ROOT this volume's root (for a "
        "remote_endpoint volume, run it where its coordinator runs, with that "
        "coordinator's root). It may "
        "list the file in another spelling that opens it, under the path a link "
        "leads to, or with the middle of a long path cut out. While it shows a "
        "session holding the file EXCLUSIVE or MODIFIED, or does not list the "
        "file, which means it cannot tell, wait and re-gate, and report it after "
        "30 minutes: an open edit's commit records the content, and a write() "
        "would take the file from that edit. Otherwise reacquire(), check that the bytes "
        "it returns are what the file should hold, write() them once to record "
        "them, then read and re-decide)"
    )


def _wire(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, dict]]:
    """Record the route and payload of every request the volumes send from here on."""
    real_post = coherent_volume_module._coordinator_post
    sent: list[tuple[str, dict]] = []

    def recording(endpoint: object, path: str, payload: dict, **kwargs: object) -> object:
        sent.append((path, copy.deepcopy(payload)))
        return real_post(endpoint, path, payload, **kwargs)

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", recording)
    return sent


_PRE_READ = "/hooks/pre-read"


def test_a_keyless_gates_two_reads_ask_whether_the_content_is_recorded(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Without a key, both reads still ask for the registration: its absence is
    how the coordinator says it records no content for the file. The volume
    asks by itself, so ``gate()`` passes no keyword a stand-in may not take,
    and sends two requests, no more."""
    _seed(tmp_path)
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        vol.write(REL, b"config-v1")
        sent = _wire(monkeypatch)

        gate(vol, REL, decide=lambda d: "go", effect=lambda x: x)

        reads = [payload for route, payload in sent if route == _PRE_READ]
        assert [sorted(payload) for payload in reads] == [
            [
                "agent_id", "content_hash", "path", "session_id", "verify_only", "want_owner_generation",
                "want_registration",
            ],
        ] * 2
    finally:
        stop_coordinator(tmp_path)


# --- The keyed answer's shape ------------------------------------------------


def test_a_bare_stale_view_carries_no_begin_answer_and_no_key_state() -> None:
    """Every ``StaleView`` reads the two keyed attributes, so a generic handler
    never needs ``getattr``; only a keyed gate's hold sets them."""
    exc = StaleView("peer committed a newer version")

    assert exc.begin_outcome is None
    assert exc.key_state is None


def test_the_key_states_are_four_published_values() -> None:
    assert (KEY_STATE_NOT_CHECKED, KEY_STATE_FRESH, KEY_STATE_RECORDED, KEY_STATE_UNKNOWN) == (
        "not_checked",
        "fresh",
        "recorded",
        "unknown",
    )
    assert KEY_STATES == {"not_checked", "fresh", "recorded", "unknown"}


def test_no_key_state_reads_as_a_reason() -> None:
    """A caller matches ``key_state`` by value, beside the reason a hold or a
    begin refusal carries, so no key state may share a value with a reason."""
    reasons = set().union(
        *(values for name, values in vars(exceptions_module).items() if name.endswith("_REASONS"))
    )

    assert reasons
    assert KEY_STATES.isdisjoint(reasons)


def test_effect_not_run_pickles_whole_except_its_cause() -> None:
    """The key state, the begin's answer and the record cross a process
    boundary with the error; the chained cause never does."""
    record = EffectRecord(
        key="send-weekly-report",
        payload_digest="a" * 64,
        state="unknown",
        owner=uuid4(),
        basis=(EffectBasisMember("data/plan.md", 3),),
        begun_at=1.0,
    )
    refused = EffectBeginRefused("effect_outcome_unknown", record, ())
    exc = EffectNotRun("effect not run: data/plan.md (read the record)")
    exc.key_state = KEY_STATE_RECORDED
    exc.begin_outcome = refused
    exc.record = record
    exc.__cause__ = RuntimeError("the begin's own failure")

    back = pickle.loads(pickle.dumps(exc))

    assert type(back) is EffectNotRun
    assert isinstance(back, CoherenceError)
    assert (str(back), back.key_state, back.begin_outcome, back.record) == (
        str(exc),
        KEY_STATE_RECORDED,
        refused,
        record,
    )
    assert back.__cause__ is None


# --- gate() with idempotency_key=: inputs, capture and the admit path --------

_KEY = "send-weekly-report"
_OTHER_KEY = "send-monthly-report"
_OTHER = "data/other.txt"
_UNCLAIMED = "data/unclaimed.txt"
#: A registration a stub capture reports, in the coordinator's dashed form.
_REGISTRATION = "3d1da7f0-93f8-4829-bafc-74e5d75d3769"
_STUB_OWNER = UUID("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
#: The identity of the reconciler session a coordinator names, as the
#: identity command derives it.
_RECONCILER = str(caller_principal_identity("cccccccc-cccc-4ccc-8ccc-cccccccccccc"))


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


_PAYLOAD = _sha("the weekly report")
_OTHER_PAYLOAD = _sha("another report")
_EVIDENCE = _sha("the mail server's receipt")
_KEYS = {"idempotency_key": _KEY, "payload_digest": _PAYLOAD}


def _keyed_volume(tmp_path: Path, fast_cfg: LifecycleConfig) -> CoherentVolume:
    """A volume on a spawned coordinator, with :data:`REL` written once."""
    _seed(tmp_path)
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    vol.write(REL, b"config-v1")
    return vol


def _registration(tmp_path: Path, rel: str) -> str:
    """The registration the spawned coordinator's registry records for ``rel``."""
    coordinator = lifecycle._SPAWNED_REGISTRY[str(tmp_path.resolve())].coordinator
    (row,) = coordinator.registry.basis_rows([], [rel])
    return row.registration


def _spy_begins(monkeypatch: pytest.MonkeyPatch, vol: CoherentVolume) -> list[list[EffectBasisMember]]:
    """Record the members of every begin ``vol`` sends from here on."""
    real_begin = vol.effect_begin
    begins: list[list[EffectBasisMember]] = []

    def spying(key: str, *, payload_digest: str, basis_members: Iterable[EffectBasisMember]) -> object:
        members = list(basis_members)
        begins.append(members)
        return real_begin(key, payload_digest=payload_digest, basis_members=members)

    monkeypatch.setattr(vol, "effect_begin", spying)
    return begins


def _shows_any(exc: BaseException, *secrets: object) -> bool:
    """Whether the message or repr of ``exc`` shows any of ``secrets``."""
    text = f"{exc}\n{exc!r}"
    return any(str(secret) in text for secret in secrets)


def _stub_record(key: str, members: Iterable[EffectBasisMember] = ()) -> EffectRecord:
    return EffectRecord(
        key=key,
        payload_digest=_PAYLOAD,
        state="unknown",
        owner=_STUB_OWNER,
        basis=tuple(members),
        begun_at=1.0,
    )


class _KeyedStub(_StubVolume):
    """A volume stand-in a keyed gate can drive: its capture takes
    ``want_registration`` and reports ``registration``, its verify read can be
    refused, split or served without a grant (``verify_flags``), and
    ``effect_begin`` answers ``begin``: an outcome, an exception to raise, or
    ``None`` for a durable admission of what it was sent."""

    _last_read_split: bool = False
    last_read_registration: str | None = None

    def __init__(self, reads: list, begin: object = None, registration: str | None = _REGISTRATION) -> None:
        super().__init__(reads)
        self._begin = begin
        self._registration = registration
        self.verify_flags: frozenset[str] = frozenset()
        self.begins: list[list[EffectBasisMember]] = []

    def read_with_version_generation(
        self, path: str, *, observe: bool = True, want_registration: bool = False
    ) -> tuple[bytes, int, int | None]:
        out = super().read_with_version_generation(path, observe=observe)
        verifying = not observe
        self._last_read_denied = verifying and bool(self.verify_flags & {"denied", "split"})
        self._last_read_split = verifying and "split" in self.verify_flags
        self._last_read_stale = verifying and "lapsed" in self.verify_flags
        self.last_read_registration = self._registration if want_registration else None
        return out

    def effect_begin(
        self, key: str, *, payload_digest: str, basis_members: Iterable[EffectBasisMember]
    ) -> object:
        members = list(basis_members)
        self.begins.append(members)
        if isinstance(self._begin, BaseException):
            raise self._begin
        if self._begin is None:
            return EffectBeginAdmitted(_stub_record(key, members), durable=True)
        return self._begin


def test_a_keyed_gate_returns_the_unknown_record_and_never_the_effects_value(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """The effect runs once, its value is dropped, and the caller gets the
    record begun before it ran, which the caller then settles."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        fired: list[str] = []

        def effect(decision: str) -> str:
            fired.append(decision)
            return "sent"

        record = gate(vol, REL, decide=lambda d: "send", effect=effect, **_KEYS)

        assert fired == ["send"]
        assert type(record) is EffectRecord
        assert (record.key, record.payload_digest, record.state) == (_KEY, _PAYLOAD, "unknown")
        assert record == vol.get_effect_record(_KEY)
        settled = vol.effect_settle(_KEY, settled_as="confirmed", evidence_digest=_EVIDENCE)
        assert type(settled) is EffectSettled
        assert vol.get_effect_record(_KEY).state == "confirmed"  # type: ignore[union-attr]
    finally:
        stop_coordinator(tmp_path)


def test_a_keyed_gate_lets_the_effects_own_error_through_and_the_record_stays_unknown(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """An error raised inside ``effect`` reaches the caller as itself, as an
    infra error does without a key, and the record stays ``unknown``: whether
    the effect happened is for the caller to find out and settle."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        timed_out = TimeoutError("the mail server did not answer")

        def effect(decision: str) -> str:
            raise timed_out

        with pytest.raises(TimeoutError) as raised:
            gate(vol, REL, decide=lambda d: "send", effect=effect, **_KEYS)

        assert raised.value is timed_out
        assert vol.get_effect_record(_KEY).state == "unknown"  # type: ignore[union-attr]
    finally:
        stop_coordinator(tmp_path)


def test_the_begin_names_the_read_the_decision_was_made_on(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One member: the gated path as a string, the version and owner
    generation the capture read, and the registration of the row it read.
    A ``pathlib.Path`` is accepted and named as its string."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        _data, version, generation = vol.read_with_version_generation(REL)
        begins = _spy_begins(monkeypatch, vol)

        gate(vol, Path(REL), decide=lambda d: "send", effect=lambda x: x, **_KEYS)

        assert begins == [
            [EffectBasisMember(REL, version, owner_generation=generation, registration=_registration(tmp_path, REL))]
        ]
    finally:
        stop_coordinator(tmp_path)


def test_the_begin_keeps_the_targets_registration_when_decide_reads_another_path(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The registration is copied straight after the capture, so a read
    ``decide`` makes cannot replace it.

    Prevents a member naming the row of whatever ``decide`` read last."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        vol.write(_OTHER, b"other-v1")
        assert _registration(tmp_path, _OTHER) != _registration(tmp_path, REL), "control: two rows"
        begins = _spy_begins(monkeypatch, vol)

        def decide(data: bytes) -> str:
            vol.read_with_version_generation(_OTHER, want_registration=True)
            assert vol.last_read_registration == _registration(tmp_path, _OTHER), "control: the read reported it"
            return "send"

        gate(vol, REL, decide=decide, effect=lambda x: x, **_KEYS)

        assert [member.registration for member in begins[0]] == [_registration(tmp_path, REL)]
    finally:
        stop_coordinator(tmp_path)


# --- a file whose content the coordinator does not record ----------------------
#
# The coordinator can hold a row for a file and no content for it, which no read
# may add. Its answer then says no more about the bytes than "I compared
# nothing", which read as "they match".


#: How a file comes to have a row with no usable content hash that a read does
#: not fill: its first edit ended without a commit and may have left a part of
#: itself on disk, or a first read sent the placeholder no real content hashes to.
_FIRST_TOUCHES: dict[str, tuple[tuple[str, dict[str, object]], ...]] = {
    "failed-edit": (
        ("/hooks/pre-edit", {}),
        ("/hooks/post-edit", {"content_hash": None, "success": False}),
    ),
    "placeholder": (("/hooks/pre-read", {"content_hash": "f" * 64}),),
}


def _first_touch(tmp_path: Path, rel: str, *steps: tuple[str, dict[str, object]]) -> None:
    """Put ``rel`` on disk and have another session make ``steps`` on it."""
    (tmp_path / rel).write_bytes(b"u1")
    session = {"session_id": str(uuid4()), "path": rel}
    for route, body in steps:
        answer = coherent_volume_module._coordinator_post(resolve_endpoint(tmp_path), route, {**session, **body})
        assert answer.get("ok") is True or answer.get("status") == "fresh", answer


def _first_touch_without_content(tmp_path: Path, rel: str, form: str = "failed-edit") -> None:
    """Another session registers ``rel`` with no content, and no read can add it."""
    _first_touch(tmp_path, rel, *_FIRST_TOUCHES[form])


def _gated_keyless(vol: CoherentVolume, rel: str, fired: list[str]) -> None:
    gate(vol, rel, decide=lambda d: "send", effect=fired.append)


def _gated_with_a_key(vol: CoherentVolume, rel: str, fired: list[str]) -> None:
    gate(vol, rel, decide=lambda d: "send", effect=fired.append, **_KEYS)


def _checked(vol: CoherentVolume, rel: str, fired: list[str]) -> None:
    _data, version, generation = vol.read_with_version_generation(rel)
    check_fence(vol, rel, expected_version=version, expected_generation=generation)
    fired.append("send")


_FENCES = {"gate": _gated_keyless, "gate-with-key": _gated_with_a_key, "check_fence": _checked}


@pytest.mark.parametrize("fence", _FENCES)
def test_the_fence_holds_a_file_whose_content_is_not_recorded(
    tmp_path: Path, fast_cfg: LifecycleConfig, fence: str
) -> None:
    """The file did not change, and the hold is right all the same: the
    coordinator records nothing that says so. The version and the generation
    are confirmed and equal, so nothing else holds it."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        _first_touch_without_content(tmp_path, _UNCLAIMED)
        fired: list[str] = []

        with pytest.raises(StaleView) as held:
            _FENCES[fence](vol, _UNCLAIMED, fired)

        assert fired == []
        assert (held.value.hold_cause, held.value.reason) == (HOLD_CONTENT_CLAIM_ABSENT, "stale_view")
        assert held.value.current_version == held.value.expected_version == 1
        assert held.value.current_generation == held.value.expected_generation == 1
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize("fence", _FENCES)
def test_a_file_a_shell_command_read_first_is_recorded_by_the_fences_own_read(
    tmp_path: Path, fast_cfg: LifecycleConfig, fence: str
) -> None:
    """The shell read sent no hash. The fence's capture sends one, so the
    content is recorded before the decision, and the effect fires at once."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        _first_touch(tmp_path, _UNCLAIMED, ("/hooks/pre-bash", {"command": f"cat {_UNCLAIMED}"}))
        fired: list[str] = []

        _FENCES[fence](vol, _UNCLAIMED, fired)

        assert fired == ["send"]
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize("fence", ["gate", "gate-with-key"])
@pytest.mark.parametrize("strict", [True, False], ids=["strict", "warn"])
def test_a_file_a_shell_command_read_first_is_compared_after_the_capture(
    tmp_path: Path, fast_cfg: LifecycleConfig, fence: str, strict: bool
) -> None:
    """What the capture recorded is what the check compares with: a change made
    outside the coordinator while ``decide`` runs does not fire."""
    vol = _keyed_volume(tmp_path, fast_cfg) if strict else CoherentVolume(tmp_path, config=fast_cfg)
    try:
        _seed(tmp_path)
        coherent_volume_module._coordinator_post(resolve_endpoint(tmp_path), "/policy/track", {"paths": [_UNCLAIMED]})
        _first_touch(tmp_path, _UNCLAIMED, ("/hooks/pre-bash", {"command": f"cat {_UNCLAIMED}"}))
        fired: list[str] = []

        def decide(data: bytes) -> str:
            (tmp_path / _UNCLAIMED).write_bytes(b"changed outside")
            return "send"

        keys = _KEYS if fence == "gate-with-key" else {}
        with pytest.raises(StaleView) as held:
            gate(vol, _UNCLAIMED, decide=decide, effect=fired.append, **keys)

        assert fired == []
        assert held.value.hold_cause == (HOLD_SPLIT_PAIR if strict else HOLD_GENERATION_UNCONFIRMED)
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize("fence", ["gate", "gate-with-key"])
@pytest.mark.parametrize("strict", [True, False], ids=["strict", "warn"])
def test_a_first_read_that_lost_the_race_to_record_does_not_fire(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, fence: str, strict: bool,
) -> None:
    """While the gate's capture is being answered, the file changes outside the
    coordinator and another session's read records the new bytes. The capture
    holds the old ones, and the check, which reads the new bytes, finds them
    recorded: only the capture's own answer can say that they differ."""
    vol = _keyed_volume(tmp_path, fast_cfg) if strict else CoherentVolume(tmp_path, config=fast_cfg)
    try:
        _seed(tmp_path)
        endpoint = resolve_endpoint(tmp_path)
        coherent_volume_module._coordinator_post(endpoint, "/policy/track", {"paths": [_UNCLAIMED]})
        _first_touch(tmp_path, _UNCLAIMED, ("/hooks/pre-bash", {"command": f"cat {_UNCLAIMED}"}))
        registry = lifecycle._SPAWNED_REGISTRY[str(tmp_path.resolve())].coordinator.registry
        record = registry.record_first_content
        raced: list[dict] = []

        def after_the_other_read(artifact_id: UUID, **mine: Any) -> bool:
            monkeypatch.setattr(registry, "record_first_content", record)
            (tmp_path / _UNCLAIMED).write_bytes(b"changed outside")
            raced.append(coherent_volume_module._coordinator_post(endpoint, "/hooks/pre-read", {
                "session_id": str(uuid4()), "path": _UNCLAIMED,
                "content_hash": hashlib.sha256(b"changed outside").hexdigest(),
            }))
            return record(artifact_id, **mine)

        monkeypatch.setattr(registry, "record_first_content", after_the_other_read)
        fired: list[str] = []
        with pytest.raises((StaleView, EffectNotRun)):
            gate(vol, _UNCLAIMED, decide=lambda data: "send", effect=fired.append,
                 **(_KEYS if fence == "gate-with-key" else {}))

        assert (fired, len(raced)) == ([], 1)
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize("fence", ["gate", "gate-with-key"])
def test_an_unrecorded_file_changed_during_decide_does_not_fire(
    tmp_path: Path, fast_cfg: LifecycleConfig, fence: str
) -> None:
    """The effect this hold is for: the file changes outside the coordinator
    between the read and the check, and the coordinator cannot say so."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        _first_touch_without_content(tmp_path, _UNCLAIMED)
        fired: list[str] = []

        def decide(data: bytes) -> str:
            (tmp_path / _UNCLAIMED).write_bytes(b"changed outside")
            return "send"

        keys = _KEYS if fence == "gate-with-key" else {}
        with pytest.raises(StaleView) as held:
            gate(vol, _UNCLAIMED, decide=decide, effect=fired.append, **keys)

        assert (fired, held.value.hold_cause) == ([], HOLD_CONTENT_CLAIM_ABSENT)
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize("fence", _FENCES)
def test_a_placeholder_hash_on_a_warn_path_holds_as_unrecorded_content(
    tmp_path: Path, fast_cfg: LifecycleConfig, fence: str
) -> None:
    """The placeholder differs from every content, so the capture reports no
    generation and hands the bytes over all the same. The hold names the
    missing content: the recovery for an unconfirmed generation, a reacquire,
    would never clear it."""
    vol = CoherentVolume(tmp_path, config=fast_cfg)
    try:
        _seed(tmp_path)
        coherent_volume_module._coordinator_post(resolve_endpoint(tmp_path), "/policy/track", {"paths": [_UNCLAIMED]})
        _first_touch_without_content(tmp_path, _UNCLAIMED, "placeholder")
        fired: list[str] = []

        with pytest.raises(StaleView) as held:
            _FENCES[fence](vol, _UNCLAIMED, fired)

        assert (fired, held.value.hold_cause) == ([], HOLD_CONTENT_CLAIM_ABSENT)
        assert held.value.expected_generation is None
    finally:
        stop_coordinator(tmp_path)


#: What refuses each form on a managed path: the fence, or the capture read
#: itself, which finds the placeholder to differ from the bytes on disk.
_REFUSED_BY = {"failed-edit": HOLD_CONTENT_CLAIM_ABSENT, "placeholder": None}


@pytest.mark.parametrize("form", _FIRST_TOUCHES)
@pytest.mark.parametrize("fence", _FENCES)
def test_only_a_write_clears_a_hold_on_unrecorded_content(
    tmp_path: Path, fast_cfg: LifecycleConfig, fence: str, form: str
) -> None:
    """The recovery the hold names, in order. Reacquiring alone leaves it held;
    one write of the bytes reacquire returned records them, and a new read then
    passes."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        _first_touch_without_content(tmp_path, _UNCLAIMED, form)
        fired: list[str] = []

        for _ in range(2):
            returned = vol.reacquire(_UNCLAIMED)
            with pytest.raises(StaleView) as held:
                _FENCES[fence](vol, _UNCLAIMED, fired)
            assert held.value.hold_cause == _REFUSED_BY[form]
        assert returned == b"u1"
        vol.write(_UNCLAIMED, returned)
        _FENCES[fence](vol, _UNCLAIMED, fired)

        assert fired == ["send"]
        assert (tmp_path / _UNCLAIMED).read_bytes() == b"u1"
    finally:
        stop_coordinator(tmp_path)


def _without_the_key(monkeypatch: pytest.MonkeyPatch, key: str) -> None:
    """Answer every pre-read without ``key``. Without ``registration`` it is a
    coordinator older than that ask, which says nothing about whether it
    records content. Without ``owner_generation`` it is one whose row was gone
    before it could read it: it answers a version and a ``null`` registration."""
    real_post = coherent_volume_module._coordinator_post

    def older(endpoint: object, path: str, payload: dict, **kwargs: object) -> object:
        answer = real_post(endpoint, path, payload, **kwargs)
        return {k: v for k, v in answer.items() if k != key} if path == _PRE_READ else answer

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", older)


@pytest.mark.parametrize("rel", [REL, _UNCLAIMED], ids=["recorded", "unrecorded"])
@pytest.mark.parametrize("fence", _FENCES)
def test_a_coordinator_that_does_not_say_whether_content_is_recorded_holds_as_unconfirmed(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, fence: str, rel: str
) -> None:
    """Cannot tell is neither answer: not a proceed, since the file may be one
    with no content, and not ``content_claim_absent``, whose recovery is a
    write that would change nothing here. It is the unconfirmed comparand, and
    the read says so before any decision is made on it."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        _first_touch_without_content(tmp_path, _UNCLAIMED)
        _without_the_key(monkeypatch, "registration")
        fired: list[str] = []

        assert vol.read_with_version_generation(rel)[2] is None
        with pytest.raises(StaleView) as held:
            _FENCES[fence](vol, rel, fired)

        assert (fired, held.value.hold_cause) == ([], HOLD_GENERATION_UNCONFIRMED)
        assert "does not report generations or whether it records the file's content" in str(held.value)
    finally:
        stop_coordinator(tmp_path)


def test_a_null_registration_with_no_generation_does_not_say_the_content_is_unrecorded(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A coordinator with no row to read answers ``null`` too. Only the
    generation shows there is a row, so without one this is cannot-tell."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        _first_touch_without_content(tmp_path, _UNCLAIMED)
        _without_the_key(monkeypatch, "owner_generation")

        with pytest.raises(StaleView) as held:
            gate(vol, _UNCLAIMED, decide=lambda d: "send", effect=lambda x: x)

        assert held.value.hold_cause == HOLD_GENERATION_UNCONFIRMED
    finally:
        stop_coordinator(tmp_path)


def test_a_keyed_hold_on_unrecorded_content_sends_no_begin_and_leaves_the_key_fresh(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A begin naming a file with no recorded content would be admitted, and
    the key spent on an effect that did not run. So none is sent: the key has
    no record, and the same key runs the effect once the content is recorded."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        _first_touch_without_content(tmp_path, _UNCLAIMED)
        begins = _spy_begins(monkeypatch, vol)

        with pytest.raises(StaleView) as held:
            gate(vol, _UNCLAIMED, decide=lambda d: "send", effect=lambda x: x, **_KEYS)

        assert held.value.hold_cause == HOLD_CONTENT_CLAIM_ABSENT
        assert (held.value.key_state, held.value.begin_outcome) == (KEY_STATE_NOT_CHECKED, None)
        assert begins == []
        assert vol.get_effect_record(_KEY) is None

        vol.write(_UNCLAIMED, vol.reacquire(_UNCLAIMED))
        record = gate(vol, _UNCLAIMED, decide=lambda d: "send", effect=lambda x: x, **_KEYS)

        assert (record.key, record.state) == (_KEY, "unknown")
        assert [member.registration for member in begins[0]] == [_registration(tmp_path, _UNCLAIMED)]
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize("said", [5, {}, "", False], ids=["number", "object", "empty", "false"])
@pytest.mark.parametrize("fence", _FENCES)
def test_a_registration_of_no_known_form_is_neither_answer(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, fence: str, said: object
) -> None:
    """Only a text names a registration and only ``null`` says that no content
    is recorded. Anything else is cannot-tell, for a sound file too: read as
    either answer it would fire, or send the caller to write a file whose
    content is recorded."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        real_post = coherent_volume_module._coordinator_post

        def malformed(endpoint: object, path: str, payload: dict, **kwargs: object) -> object:
            answer = real_post(endpoint, path, payload, **kwargs)
            return {**answer, "registration": said} if path == _PRE_READ else answer

        monkeypatch.setattr(coherent_volume_module, "_coordinator_post", malformed)
        fired: list[str] = []

        with pytest.raises(StaleView) as held:
            _FENCES[fence](vol, REL, fired)

        assert (fired, held.value.hold_cause) == ([], HOLD_GENERATION_UNCONFIRMED)
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize("recorded", [None, "", "f" * 64], ids=["none", "empty", "placeholder"])
@pytest.mark.parametrize("fence", _FENCES)
def test_a_file_that_fired_while_recorded_holds_once_its_record_has_no_content(
    tmp_path: Path, fast_cfg: LifecycleConfig, fence: str, recorded: str | None
) -> None:
    """Every form a row takes with no usable hash, on a row whose grant is this
    volume's own, where the coordinator reports no difference for any of them."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        fired: list[str] = []
        _gated_keyless(vol, REL, fired)
        registry = lifecycle._SPAWNED_REGISTRY[str(tmp_path.resolve())].coordinator.registry
        artifact_id = registry.lookup_artifact_id_by_name(REL)
        row = dataclasses.replace(registry.get_artifact(artifact_id), content_hash=recorded)
        registry.set_artifact_and_content(artifact_id, row, "")

        for _ in range(2):
            with pytest.raises(StaleView) as held:
                _FENCES[fence](vol, REL, fired)
            assert held.value.hold_cause == HOLD_CONTENT_CLAIM_ABSENT
        assert fired == ["send"], "control: it fired while its content was recorded, and never after"
    finally:
        stop_coordinator(tmp_path)


def test_a_file_the_gate_reads_first_fires_an_empty_one_too(tmp_path: Path, fast_cfg: LifecycleConfig) -> None:
    """The gate's own read sends the hash, so a file nothing touched before it
    is recorded by the gate itself and does not hold."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        (tmp_path / "data/new.txt").write_bytes(b"new")
        (tmp_path / "data/empty.txt").write_bytes(b"")
        fired: list[bytes] = []

        for rel in ("data/new.txt", "data/empty.txt"):
            gate(vol, rel, decide=lambda data: data, effect=fired.append)

        assert fired == [b"new", b""]
    finally:
        stop_coordinator(tmp_path)


def test_a_refused_read_of_an_unrecorded_file_keeps_its_own_hold(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A peer took the file for writing while ``decide`` ran, so the re-read is
    refused. That hold comes first: its recovery, a reacquire, applies to it."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        _first_touch_without_content(tmp_path, _UNCLAIMED)

        def a_peer_starts_an_edit(data: bytes) -> str:
            coherent_volume_module._coordinator_post(
                resolve_endpoint(tmp_path), "/hooks/pre-edit", {"session_id": str(uuid4()), "path": _UNCLAIMED}
            )
            return "send"

        with pytest.raises(StaleView) as held:
            gate(vol, _UNCLAIMED, decide=a_peer_starts_an_edit, effect=lambda x: x)

        assert held.value.hold_cause == HOLD_READ_DENIED
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize("fence", _FENCES)
def test_an_edit_outside_the_coordinator_on_a_warn_path_is_cleared_by_one_checked_write(
    tmp_path: Path, fast_cfg: LifecycleConfig, fence: str
) -> None:
    """The coordinator records content here, only not what is on disk, so this is
    ``generation_unconfirmed``. A reacquire does not clear it and one write of
    the checked bytes does: the order its recovery gives."""
    vol = CoherentVolume(tmp_path, config=fast_cfg)
    try:
        _seed(tmp_path)
        coherent_volume_module._coordinator_post(resolve_endpoint(tmp_path), "/policy/track", {"paths": [REL]})
        vol.write(REL, b"config-v1")
        (tmp_path / REL).write_bytes(b"changed outside")
        fired: list[str] = []

        for _ in range(2):
            returned = vol.reacquire(REL)
            with pytest.raises(StaleView) as held:
                _FENCES[fence](vol, REL, fired)
            assert held.value.hold_cause == HOLD_GENERATION_UNCONFIRMED
        vol.write(REL, returned)
        _FENCES[fence](vol, REL, fired)

        assert (fired, (tmp_path / REL).read_bytes()) == (["send"], b"changed outside")
    finally:
        stop_coordinator(tmp_path)


def test_the_way_back_does_not_fire_a_key_that_already_has_a_record(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """The key's effect may have run. The hold on an unrecorded file comes
    first and says that the key was not looked up; once the content is
    recorded, the key's own record refuses the effect."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        gate(vol, REL, decide=lambda d: "send", effect=lambda x: x, **_KEYS)
        _first_touch_without_content(tmp_path, _UNCLAIMED)
        fired: list[str] = []

        with pytest.raises(StaleView) as held:
            _gated_with_a_key(vol, _UNCLAIMED, fired)
        assert (held.value.hold_cause, held.value.key_state) == (HOLD_CONTENT_CLAIM_ABSENT, KEY_STATE_NOT_CHECKED)

        vol.write(_UNCLAIMED, vol.reacquire(_UNCLAIMED))
        with pytest.raises(EffectNotRun) as refused:
            _gated_with_a_key(vol, _UNCLAIMED, fired)
        assert refused.value.key_state == KEY_STATE_RECORDED
        assert refused.value.begin_outcome.reason == EFFECT_OUTCOME_UNKNOWN_REASON
        assert fired == []
    finally:
        stop_coordinator(tmp_path)


def test_a_key_still_unknown_refuses_every_later_keyed_gate_with_its_record(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A key recorded ``unknown`` answers ``effect_outcome_unknown`` whatever
    the payload, the effect does not run, and the error names neither the key
    nor its owner."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        first = gate(vol, REL, decide=lambda d: "send", effect=lambda x: x, **_KEYS)
        fired: list[str] = []

        for digest in (_PAYLOAD, _OTHER_PAYLOAD):
            with pytest.raises(EffectNotRun) as raised:
                gate(vol, REL, decide=lambda d: "send", effect=fired.append, idempotency_key=_KEY, payload_digest=digest)
            exc = raised.value
            assert exc.key_state == KEY_STATE_RECORDED
            assert type(exc.begin_outcome) is EffectBeginRefused
            assert exc.begin_outcome.reason == EFFECT_OUTCOME_UNKNOWN_REASON
            assert exc.record == first
            leaks = _shows_any(exc, _KEY, first.owner)
            assert not leaks

        assert fired == []
    finally:
        stop_coordinator(tmp_path)


def test_a_settled_key_refuses_a_keyed_gate_by_its_state_and_payload(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """The same payload answers by the settled state; another payload is a
    mismatch. Each refusal carries the stored record and runs nothing."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        for key, settled_as in ((_KEY, "confirmed"), (_OTHER_KEY, "rejected")):
            gate(vol, REL, decide=lambda d: "send", effect=lambda x: x, idempotency_key=key, payload_digest=_PAYLOAD)
            vol.effect_settle(key, settled_as=settled_as, evidence_digest=_EVIDENCE)
        fired: list[str] = []
        cases = [
            (_KEY, _PAYLOAD, EFFECT_ALREADY_CONFIRMED_REASON),
            (_OTHER_KEY, _PAYLOAD, EFFECT_KEY_REJECTED_REASON),
            (_KEY, _OTHER_PAYLOAD, EFFECT_PAYLOAD_MISMATCH_REASON),
            (_OTHER_KEY, _OTHER_PAYLOAD, EFFECT_PAYLOAD_MISMATCH_REASON),
        ]

        for key, digest, reason in cases:
            with pytest.raises(EffectNotRun) as raised:
                gate(vol, REL, decide=lambda d: "send", effect=fired.append, idempotency_key=key, payload_digest=digest)
            exc = raised.value
            assert (exc.key_state, exc.begin_outcome.reason, exc.record.key) == (KEY_STATE_RECORDED, reason, key)  # type: ignore[union-attr]
            leaks = _shows_any(exc, key, exc.record.owner)  # type: ignore[union-attr]
            assert not leaks

        assert fired == []
    finally:
        stop_coordinator(tmp_path)


def test_a_peer_commit_after_the_fence_leaves_the_key_fresh(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A peer commits between the fence's verify read and the begin: the
    begin finds the basis stale and stores nothing, so the effect does not
    run and the key stays fresh for the next attempt."""
    vol_a = _keyed_volume(tmp_path, fast_cfg)
    try:
        vol_b = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
        real_read = vol_a.read_with_version_generation

        def verify_then_peer_commit(path: str | os.PathLike[str], **kwargs: bool) -> tuple[bytes, int, int | None]:
            out = real_read(path, **kwargs)
            if kwargs.get("observe") is False and os.fspath(path) == REL:
                vol_b.write(REL, b"config-v2-peer")
            return out

        monkeypatch.setattr(vol_a, "read_with_version_generation", verify_then_peer_commit)
        fired: list[str] = []

        with pytest.raises(EffectNotRun) as raised:
            gate(vol_a, REL, decide=lambda d: "send", effect=fired.append, **_KEYS)

        exc = raised.value
        assert fired == []
        assert exc.key_state == KEY_STATE_FRESH
        assert exc.begin_outcome.reason == EFFECT_BASIS_STALE_REASON  # type: ignore[union-attr]
        assert exc.record is None
        assert vol_a.get_effect_record(_KEY) is None
    finally:
        stop_coordinator(tmp_path)


def test_keyed_inputs_are_refused_before_anything_is_sent(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One keyword alone is a plain ``ValueError``; an out-of-bounds key or
    digest, the empty string included, is ``EffectInputInvalid`` naming it.
    Either way no request is sent and ``decide`` never runs."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        sent = _wire(monkeypatch)
        decided: list[bytes] = []
        cases: list[tuple[dict[str, str], type[ValueError], str | None]] = [
            ({"idempotency_key": _KEY}, ValueError, None),
            ({"payload_digest": _PAYLOAD}, ValueError, None),
            ({"idempotency_key": "", "payload_digest": ""}, EffectInputInvalid, "key"),
            ({"idempotency_key": "", "payload_digest": _PAYLOAD}, EffectInputInvalid, "key"),
            ({"idempotency_key": "a\x00b", "payload_digest": _PAYLOAD}, EffectInputInvalid, "key"),
            ({"idempotency_key": _KEY, "payload_digest": ""}, EffectInputInvalid, "payload_digest"),
            ({"idempotency_key": _KEY, "payload_digest": _PAYLOAD.upper()}, EffectInputInvalid, "payload_digest"),
        ]

        for kwargs, error, input_name in cases:
            with pytest.raises(ValueError) as raised:
                gate(vol, REL, decide=decided.append, effect=lambda x: x, **kwargs)
            assert type(raised.value) is error, kwargs
            assert getattr(raised.value, "input_name", None) == input_name, kwargs

        assert sent == []
        assert decided == []
    finally:
        stop_coordinator(tmp_path)


def test_the_keyed_checks_run_callables_then_pairing_then_key_then_digest() -> None:
    """Each check is reached only past the one before it, and none reads."""
    stub = _KeyedStub([])

    with pytest.raises(TypeError):
        gate(stub, "p", decide=None, effect=lambda x: x, idempotency_key="")  # type: ignore[arg-type]
    with pytest.raises(ValueError) as one_keyword:
        gate(stub, "p", decide=lambda d: d, effect=lambda x: x, idempotency_key="")
    with pytest.raises(EffectInputInvalid) as both_bad:
        gate(stub, "p", decide=lambda d: d, effect=lambda x: x, idempotency_key="", payload_digest="")

    assert type(one_keyword.value) is ValueError
    assert both_bad.value.input_name == "key"
    assert (stub._i, stub.begins) == (0, [])


def test_a_non_durable_admission_does_not_run_the_effect() -> None:
    """The coordinator admitted the key but its record would not survive a
    restart (a Postgres server with fsync off, or a SQLite store kept in
    memory), so the effect does not run. The admission is the answer the
    caller reads, so it can tell this call began the record."""
    record = _stub_record(_KEY)
    admitted = EffectBeginAdmitted(record, durable=False)
    fired: list[str] = []

    with pytest.raises(EffectNotRun) as raised:
        gate(
            _KeyedStub([(b"c", 5, 7), (b"c", 5, 7)], begin=admitted),
            "p",
            decide=lambda d: "send",
            effect=fired.append,
            **_KEYS,
        )

    assert fired == []
    assert (raised.value.key_state, raised.value.begin_outcome, raised.value.record) == (
        KEY_STATE_RECORDED,
        admitted,
        record,
    )


@pytest.mark.parametrize("reason", sorted(EFFECT_BEGIN_REFUSAL_REASONS))
def test_every_begin_refusal_names_the_key_state_it_leaves(reason: str) -> None:
    """A stale basis stored nothing, so the key is fresh; every other refusal
    answers by a record the key already has."""
    stale = reason == EFFECT_BASIS_STALE_REASON
    record = None if stale else _stub_record(_KEY)
    members = (EffectBasisMember("p", 5, owner_generation=7, registration=_REGISTRATION),) if stale else ()
    refused = EffectBeginRefused(reason, record, members)

    with pytest.raises(EffectNotRun) as raised:
        gate(
            _KeyedStub([(b"c", 5, 7), (b"c", 5, 7)], begin=refused),
            "p",
            decide=lambda d: "send",
            effect=lambda x: x,
            **_KEYS,
        )

    expected = KEY_STATE_FRESH if reason == EFFECT_BASIS_STALE_REASON else KEY_STATE_RECORDED
    assert (raised.value.key_state, raised.value.begin_outcome, raised.value.record) == (expected, refused, record)


def test_a_begin_that_raises_after_a_passing_fence_does_not_run_the_effect() -> None:
    """A lost begin answer leaves whether the key is recorded unknown: the
    effect does not run and the begin's error is the cause. An error that is
    not a coherence error is a bug in the volume, and reaches the caller as
    itself."""
    lost = CommitUnconfirmed("the begin's answer was lost")
    fired: list[str] = []

    with pytest.raises(EffectNotRun) as raised:
        gate(_KeyedStub([(b"c", 5, 7), (b"c", 5, 7)], begin=lost), "p", decide=lambda d: "send", effect=fired.append, **_KEYS)
    with pytest.raises(AttributeError):
        gate(
            _KeyedStub([(b"c", 5, 7), (b"c", 5, 7)], begin=AttributeError("a stand-in without the verb")),
            "p",
            decide=lambda d: "send",
            effect=fired.append,
            **_KEYS,
        )

    assert fired == []
    assert (raised.value.key_state, raised.value.begin_outcome, raised.value.record) == (KEY_STATE_UNKNOWN, None, None)
    assert raised.value.__cause__ is lost


def test_a_malformed_registration_on_the_admit_path_raises_before_any_begin() -> None:
    """Only a malformed coordinator or a stand-in reports this. The member
    cannot be built, so nothing is sent and the effect does not run."""
    stub = _KeyedStub([(b"c", 5, 7), (b"c", 5, 7)], registration="not-a-uuid")
    fired: list[str] = []

    with pytest.raises(ValueError) as raised:
        gate(stub, "p", decide=lambda d: "send", effect=fired.append, **_KEYS)

    assert type(raised.value) is ValueError
    assert (stub.begins, fired) == ([], [])


async def _send_async(decision: str) -> None:  # pragma: no cover - never awaited
    raise AssertionError("the coroutine's body must not run")


class _AsyncCallable:
    async def __call__(self, decision: str) -> None:  # pragma: no cover - never awaited
        raise AssertionError("the coroutine's body must not run")

    async def send(self, decision: str) -> None:  # pragma: no cover - never awaited
        raise AssertionError("the coroutine's body must not run")


def _send_generator(decision: str) -> Iterable[None]:  # pragma: no cover - never iterated
    raise AssertionError("the generator's body must not run")
    yield


async def _send_async_generator(decision: str) -> AsyncIterator[None]:  # pragma: no cover - never iterated
    raise AssertionError("the async generator's body must not run")
    yield


@pytest.mark.parametrize(
    "effect",
    [
        _send_async,
        _AsyncCallable(),
        _AsyncCallable().send,
        functools.partial(_send_async),
        functools.partial(_AsyncCallable()),
        functools.partial(functools.partial(_AsyncCallable())),
        _send_generator,
        _send_async_generator,
    ],
    ids=[
        "async-def",
        "async-call",
        "async-method",
        "partial",
        "partial-of-async-call",
        "nested-partial",
        "generator",
        "async-generator",
    ],
)
def test_a_keyed_coroutine_or_generator_function_is_refused_before_anything_is_read(
    effect: Callable[[str], object],
) -> None:
    """Calling it would only build a coroutine or a generator, so nothing
    would run under the key. It is refused before the capture read: no key
    is begun and ``decide`` never runs."""
    stub = _KeyedStub([])
    decided: list[bytes] = []

    with pytest.raises(TypeError, match="coroutine, generator or async generator function"):
        gate(stub, "p", decide=decided.append, effect=effect, **_KEYS)

    assert (decided, stub.begins) == ([], [])


def test_an_async_generator_function_is_refused_with_the_whole_message() -> None:
    async def deliver(decision: str) -> AsyncIterator[None]:  # pragma: no cover - never called
        yield

    with pytest.raises(TypeError) as refused:
        gate(_KeyedStub([]), "p", decide=lambda d: "send", effect=deliver, **_KEYS)

    assert str(refused.value) == (
        "gate() with idempotency_key= drops what effect= returns, so effect= "
        "must do its work when called; it is a coroutine, generator or async "
        "generator function, whose call runs none of it. Nothing was read or begun"
    )


@pytest.mark.parametrize(
    "lazy",
    [lambda: (step for step in ["log"]), lambda: _send_async("log")],
    ids=["generator", "coroutine"],
)
def test_an_effect_that_did_its_work_before_returning_a_generator_leaves_the_key_unknown(
    lazy: Callable[[], object],
) -> None:
    """Only what ``effect`` returned is sure not to have run: the call did its
    work first. The message says so, so no caller settles the key
    ``rejected`` and sends the effect again under a new key."""
    stub = _KeyedStub([(b"c", 5, 7), (b"c", 5, 7)])
    sent: list[str] = []

    def charge(decision: str) -> object:
        sent.append(decision)
        return lazy()

    with pytest.raises(TypeError) as raised:
        gate(stub, "p", decide=lambda d: "charge", effect=charge, **_KEYS)

    assert (sent, len(stub.begins)) == (["charge"], 1)
    assert "may have done work" in str(raised.value)
    assert "without running" not in str(raised.value)


async def _drain(stream: AsyncIterator[object]) -> None:
    async for _ in stream:
        pass


def test_an_async_generator_an_effect_returned_and_kept_never_runs_after_the_gate_raised() -> None:
    """What ``effect`` returned is closed before the gate raises, even when
    the effect kept it, so it cannot run after the caller settled the key by
    what the effect's target showed."""
    stub = _KeyedStub([(b"c", 5, 7), (b"c", 5, 7)])
    ran: list[str] = []
    kept: list[AsyncIterator[None]] = []

    async def deliver() -> AsyncIterator[None]:
        ran.append("delivered")
        yield

    def send(decision: str) -> object:
        kept.append(deliver())
        return kept[0]

    with pytest.raises(TypeError, match="may have done work") as refused:
        gate(stub, "p", decide=lambda d: "send", effect=send, **_KEYS)
    asyncio.run(_drain(kept[0]))

    assert (ran, refused.value.__cause__) == ([], None)


def _started(stream: AsyncIterator[None]) -> AsyncIterator[None]:
    """``stream`` driven to its first ``yield``, as an effect could drive it."""
    with contextlib.suppress(StopIteration):
        stream.__anext__().send(None)  # type: ignore[attr-defined]
    return stream


def test_an_async_generator_the_effect_started_ends_its_cleanup_before_the_gate_raises() -> None:
    """One the effect drove to its first ``yield`` may await in its cleanup,
    which needs an event loop the gate does not run: the await gets
    ``GeneratorExit``, so the cleanup ends before the gate raises, on each
    Python version checked (3.11 to 3.13), and none of it runs later."""
    stub = _KeyedStub([(b"c", 5, 7), (b"c", 5, 7)])
    ran: list[str] = []
    kept: list[AsyncIterator[None]] = []

    async def deliver() -> AsyncIterator[None]:
        try:
            ran.append("started")
            yield
        finally:
            try:
                await asyncio.sleep(0)
            except GeneratorExit:
                ran.append("cleanup stopped")
                raise
            ran.append("cleaned up")

    def send(decision: str) -> object:
        kept.append(_started(deliver()))
        return kept[0]

    gc.collect()  # so no earlier test's garbage can warn inside the window
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        with pytest.raises(TypeError, match="may have done work") as refused:
            gate(stub, "p", decide=lambda d: "send", effect=send, **_KEYS)
        ended = list(ran)
        assert kept[0].ag_frame is None  # type: ignore[attr-defined]
        assert str(refused.value) == _closed_text("async_generator")
        with contextlib.suppress(RuntimeError):  # 3.10 and 3.11 still mark it running
            asyncio.run(_drain(kept[0]))
        kept.clear()
        gc.collect()

    assert ended == ran == ["started", "cleanup stopped"]
    assert [str(w.message) for w in caught if issubclass(w.category, RuntimeWarning)] == []


def _ignores_generator_exit(ran: list[str]) -> Iterator[None]:
    try:
        yield
    finally:
        try:
            yield
        except GeneratorExit:
            ran.append("ran on")


async def _awaits_after_generator_exit(ran: list[str]) -> AsyncIterator[None]:
    try:
        yield
    finally:
        try:
            await asyncio.sleep(0)
        except GeneratorExit:
            await asyncio.sleep(0)
            ran.append("ran on")


async def _cleanup_raises(ran: list[str]) -> AsyncIterator[None]:
    try:
        yield
    finally:
        raise ValueError("cleanup failed")


async def _cleanup_cancelled(ran: list[str]) -> AsyncIterator[None]:
    try:
        yield
    finally:
        raise asyncio.CancelledError  # as awaiting a cancelled future does


def _cleanup_cancelled_sync(ran: list[str]) -> Iterator[None]:
    try:
        yield
    finally:
        raise asyncio.CancelledError


def _started_sync(stream: Iterator[None]) -> Iterator[None]:
    next(stream)
    return stream


@types.coroutine
def _pause() -> Iterator[None]:
    """Suspend once without an event loop, as an await of real I/O does."""
    yield


def _started_coroutine(coroutine: Coroutine[Any, Any, None]) -> Coroutine[Any, Any, None]:
    """``coroutine`` driven to its first suspension, as an effect could drive it."""
    coroutine.send(None)
    return coroutine


def _frame_of(lazy: object) -> object:
    """The frame of a coroutine, generator or async generator; ``None`` once it ended."""
    for attribute in ("cr_frame", "gi_frame", "ag_frame"):
        if hasattr(lazy, attribute):
            return getattr(lazy, attribute)
    raise AssertionError(f"{lazy!r} has no frame")


# FROZEN: what a target has to show before either settle, and what to do when it
# does not. An order to settle that limited only one outcome would leave the
# other to a caller who cannot tell.
_SETTLE_ONLY_AS = (
    "confirmed only if it was applied, rejected only if the target shows it did "
    "not happen and cannot still happen (a search or a list that can lag behind "
    "is no proof); when you cannot tell, leave the key unknown, do not run the "
    "effect under any key, and report the key"
)


def _closed_text(kind: str) -> str:
    """The refusal of a lazy object the gate closed, frozen here so that no
    change to the source's wording passes unseen."""
    return (
        "gate() with idempotency_key= drops what effect= returns, so effect= must "
        f"do its work when called; it returned '{kind}', which gate() closed. "
        "effect= may have done work before it returned or while gate() closed "
        "it, and work it handed to a task, a thread or an executor may still be "
        "running, so the key's record stays unknown: settle it by what the "
        f"effect's target shows once that work can have finished, {_SETTLE_ONLY_AS}"
    )


def _may_still_run_text(kind: str) -> str:
    """The refusal of a lazy object the gate could not end, or cannot show it
    ended, frozen here."""
    return (
        "gate() with idempotency_key= drops what effect= returns, so effect= must "
        f"do its work when called; it returned '{kind}', which gate() could not "
        "end in full, so some of it may still be running. effect= may have done "
        "work before it returned or while gate() tried to close it, so the key's "
        "record stays unknown: before any settle, make sure it cannot run (join "
        "the thread or await the task that runs it, leave the handler that caught "
        "this error, drop every reference to it, to what it awaited and to this "
        "error, then several times over call gc.collect() and let a running event "
        "loop end what it took over), then, while the volume that began the key "
        "is open or through the named reconciler, settle it by what the effect's "
        f"target shows, {_SETTLE_ONLY_AS}"
    )


def _refusal_of(lazy: object) -> TypeError:
    """The ``TypeError`` a keyed gate raises when ``effect`` returns
    ``lazy``, after exactly one begin."""
    stub = _KeyedStub([(b"c", 5, 7), (b"c", 5, 7)])
    with pytest.raises(TypeError) as refused:
        gate(stub, "p", decide=lambda d: "send", effect=lambda d: lazy, **_KEYS)
    assert len(stub.begins) == 1
    return refused.value


def test_an_unstarted_coroutine_is_refused_with_the_closed_text() -> None:
    ran: list[str] = []

    refused = _refusal_of(_coroutine_that_records(ran))

    assert (str(refused), refused.__cause__, ran) == (_closed_text("coroutine"), None, [])


def test_a_coroutine_the_effect_started_ends_its_awaiting_cleanup_inside_the_gate() -> None:
    """A coroutine the effect drove to an ``await`` may await again in its
    cleanup. The gate delivers ``GeneratorExit`` there too, so the cleanup
    ends inside the gate and the kept coroutine cannot run any of it later."""
    ran: list[str] = []

    async def deliver() -> None:
        try:
            await _pause()
        finally:
            await _pause()
            ran.append("cleaned up")

    kept = _started_coroutine(deliver())
    _refusal_of(kept)

    assert (kept.cr_frame, ran) == (None, [])  # type: ignore[attr-defined]
    with pytest.raises(RuntimeError):
        kept.send(None)
    assert ran == []


def test_a_cleanup_that_awaits_twice_ends_at_its_first_await() -> None:
    """The second ``GeneratorExit`` lands at the cleanup's first ``await``:
    the cleanup ends there, it does not complete, and nothing after that
    ``await`` runs, inside the gate or later."""
    ran: list[str] = []

    async def deliver() -> None:
        try:
            await _pause()
        finally:
            await _pause()
            ran.append("between")
            await _pause()
            ran.append("after")

    kept = _started_coroutine(deliver())
    _refusal_of(kept)
    gc.collect()

    assert (kept.cr_frame, ran) == (None, [])  # type: ignore[attr-defined]


def test_nested_cleanups_of_a_started_coroutine_each_end_inside_the_gate() -> None:
    """Each nested cleanup that awaits gets its own ``GeneratorExit``."""
    ran: list[str] = []

    async def deliver() -> None:
        try:
            try:
                await _pause()
            finally:
                ran.append("inner cleanup")
                await _pause()
        finally:
            ran.append("outer cleanup")
            await _pause()

    kept = _started_coroutine(deliver())
    _refusal_of(kept)

    assert (kept.cr_frame, ran) == (None, ["inner cleanup", "outer cleanup"])  # type: ignore[attr-defined]


async def _suspends_in_cleanup(times: int) -> None:
    try:
        await _pause()
    finally:
        for _ in range(times):
            with contextlib.suppress(GeneratorExit):
                await _pause()


async def _suspends_in_async_cleanup(times: int) -> AsyncIterator[None]:
    try:
        yield
    finally:
        for _ in range(times):
            with contextlib.suppress(GeneratorExit):
                await _pause()


def _suspends_in_sync_cleanup(times: int) -> Iterator[None]:
    try:
        yield
    finally:
        for _ in range(times):
            with contextlib.suppress(GeneratorExit):
                yield


_CLEANUPS_THAT_SUSPEND = pytest.mark.parametrize(
    ("make", "start"),
    [
        (_suspends_in_cleanup, _started_coroutine),
        (_suspends_in_async_cleanup, _started),
        (_suspends_in_sync_cleanup, _started_sync),
    ],
    ids=["coroutine", "async-generator", "generator"],
)


@_CLEANUPS_THAT_SUSPEND
def test_a_cleanup_that_suspends_seven_more_times_ends_inside_the_gate(
    make: Callable[[int], Any], start: Callable[[Any], Any]
) -> None:
    """The gate delivers ``GeneratorExit`` up to eight times: one where the
    object is suspended, then one at each later suspension of its cleanup."""
    kept = start(make(7))

    refused = _refusal_of(kept)

    assert (_frame_of(kept), refused.__cause__) == (None, None)
    assert str(refused) == _closed_text(type(kept).__name__)


@_CLEANUPS_THAT_SUSPEND
def test_a_cleanup_that_suspends_eight_more_times_is_refused_as_ignoring_generator_exit(
    make: Callable[[int], Any], start: Callable[[Any], Any]
) -> None:
    """Past the eighth delivery the gate stops, as ``generator.close()``
    does for a generator that ignores ``GeneratorExit``: the object is left
    suspended, and the refusal's cause names its type."""
    kept = start(make(8))

    refused = _refusal_of(kept)

    assert _frame_of(kept) is not None
    assert type(refused.__cause__) is RuntimeError
    assert str(refused.__cause__) == f"{type(kept).__name__} ignored GeneratorExit"
    assert str(refused) == _may_still_run_text(type(kept).__name__)


class _Sent:
    """Counts what a cleanup sent. The gate can watch it through a weak
    reference, which it cannot do for a list."""

    def __init__(self) -> None:
        self.times = 0

    def add(self) -> None:
        self.times += 1


async def _resends_on_every_exit(sent: _Sent) -> None:
    try:
        await _pause()
    finally:
        while True:
            try:
                await _pause()
            except GeneratorExit:
                sent.add()


async def _resends_on_every_exit_async(sent: _Sent) -> AsyncIterator[None]:
    try:
        yield
    finally:
        while True:
            try:
                await _pause()
            except GeneratorExit:
                sent.add()


def _resends_on_every_exit_sync(sent: _Sent) -> Iterator[None]:
    try:
        yield
    finally:
        while True:
            try:
                yield
            except GeneratorExit:
                sent.add()


def _resends_where_it_started(sent: _Sent) -> Iterator[None]:
    while True:
        try:
            yield
        except GeneratorExit:
            sent.add()


async def _resends_through_a_new_coroutine(sent: _Sent) -> None:
    async def attempt() -> None:
        await _pause()

    try:
        await _pause()
    finally:
        while True:
            try:
                await attempt()
            except GeneratorExit:
                sent.add()


async def _resends_after_assigning_the_same_value(sent: _Sent) -> None:
    try:
        await _pause()
    finally:
        while True:
            state = "sending"
            try:
                await _pause()
            except GeneratorExit:
                sent.times += state == "sending"


async def _resends_with_a_step_of_a_stream_in_hand(sent: _Sent) -> None:
    following = _suspends_in_async_cleanup(0).asend(None)  # type: ignore[attr-defined]  # noqa: F841 - only held
    try:
        await _pause()
    finally:
        while True:
            try:
                await _pause()
            except GeneratorExit:
                sent.add()


async def _resends_after_leaving_a_with_block(sent: _Sent) -> None:
    try:
        await _pause()
    finally:
        while True:
            with contextlib.suppress(OSError):
                pass
            try:
                await _pause()
            except GeneratorExit:
                sent.add()


@pytest.mark.parametrize(
    ("make", "start"),
    [
        (_resends_on_every_exit, _started_coroutine),
        (_resends_on_every_exit_async, _started),
        (_resends_on_every_exit_sync, _started_sync),
        (_resends_where_it_started, _started_sync),
        (_resends_through_a_new_coroutine, _started_coroutine),
        (_resends_after_assigning_the_same_value, _started_coroutine),
        (_resends_after_leaving_a_with_block, _started_coroutine),
        (_resends_with_a_step_of_a_stream_in_hand, _started_coroutine),
    ],
    ids=[
        "coroutine",
        "async-generator",
        "generator",
        "where-it-started",
        "new-coroutine-each-pass",
        "same-value-each-pass",
        "with-block-left-each-pass",
        "step-of-a-stream",
    ],
)
@pytest.mark.filterwarnings("ignore:coroutine method 'asend':RuntimeWarning")
def test_a_cleanup_that_loops_on_every_exit_is_stopped_after_one_pass(
    make: Callable[[_Sent], Any], start: Callable[[Any], Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A cleanup back at a point it stopped at, holding what it held, makes
    no progress. Another ``GeneratorExit`` would only repeat its work, so the
    gate stops there, as it does past the eighth."""
    sent = _Sent()
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)
    kept = start(make(sent))

    refused = _refusal_of(kept)

    assert (sent.times, _frame_of(kept) is not None) == (1, True)
    assert str(refused.__cause__) == f"{type(kept).__name__} ignored GeneratorExit"
    assert str(refused) == _may_still_run_text(type(kept).__name__)
    del kept, refused
    gc.collect()  # its last report comes while the hook above is in place


@pytest.mark.skipif(sys.flags.dev_mode, reason="Python's development mode does not use freed memory again at once")
def test_a_cleanup_that_keeps_its_last_error_is_stopped_before_the_eighth_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A new error on each pass is not progress: it is what the gate raised.
    The gate keeps none, so it knows one by its address, which the next error
    gets when nothing else took it."""
    sent = _Sent()
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    async def body() -> None:
        last: BaseException | None = None
        try:
            await _pause()
        finally:
            while True:
                try:
                    await _pause()
                except GeneratorExit as stopped:
                    last = stopped
                    sent.add()
                    assert last is not None

    kept = _started_coroutine(body())
    refused = _refusal_of(kept)
    passes, text = sent.times, str(refused)
    del kept, refused
    gc.collect()  # its last report comes while the hook above is in place

    assert 1 <= passes < 7
    assert text == _may_still_run_text("coroutine")


class _ErrorLog:
    """Keeps every error it is given, as a buffering log handler does."""

    def __init__(self) -> None:
        self.errors: list[BaseException] = []

    def record(self, error: BaseException) -> None:
        self.errors.append(error)


def test_a_retry_loop_whose_errors_are_all_kept_repeats_its_work_eight_times_inside_the_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The gate keeps no error to know it again by, so it knows one only by
    its address. One that is kept leaves the next another address, and each
    pass then looks like progress."""
    sent, log = _Sent(), _ErrorLog()
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    async def body() -> None:
        last: BaseException | None = None
        while True:
            try:
                await _pause()
                assert last is None  # pragma: no cover - always stopped
            except GeneratorExit as stopped:
                last = stopped
                log.record(stopped)
                sent.add()

    refused = _refusal_of(_started_coroutine(body()))
    inside = sent.times

    assert inside == 8
    assert str(refused) == _may_still_run_text("coroutine")
    del refused
    log.errors.clear()
    gc.collect()  # its last report comes while the hook above is in place


def test_a_cleanup_that_moves_to_its_next_stop_after_each_exit_ends_inside_the_gate() -> None:
    """Another point with the same objects in hand is progress too."""
    ran: list[str] = []

    def body() -> Iterator[None]:
        with contextlib.suppress(GeneratorExit):
            yield
        try:
            yield
        except GeneratorExit:
            ran.append("first")
        try:
            yield
        except GeneratorExit:
            ran.append("second")

    refused = _refusal_of(_started_sync(body()))

    assert (ran, refused.__cause__) == (["first", "second"], None)
    assert str(refused) == _closed_text("generator")


def test_a_cleanup_that_moves_to_its_next_item_after_each_exit_ends_inside_the_gate() -> None:
    """The same point with another object in hand is progress: a cleanup
    that closes several connections, and survives each one's error, goes
    through them all."""
    closed: list[str] = []

    async def body() -> None:
        try:
            await _pause()
        finally:
            for connection in ("a", "b", "c", "d", "e"):
                try:
                    await _pause()
                except GeneratorExit:
                    closed.append(connection)

    refused = _refusal_of(_started_coroutine(body()))

    assert (closed, refused.__cause__) == (["a", "b", "c", "d", "e"], None)
    assert str(refused) == _closed_text("coroutine")


def test_a_cleanup_that_makes_its_next_item_on_each_pass_ends_inside_the_gate() -> None:
    """Python gives a new object the identity of one just freed, so the item
    of each pass looks like the last one's unless the gate keeps that."""
    done: list[int] = []

    def body() -> Iterator[None]:
        left = [3, 2, 1]
        with contextlib.suppress(GeneratorExit):
            yield
        while left:
            item = [left.pop()]
            try:
                yield
            except GeneratorExit:
                done.append(item[0])
            del item

    refused = _refusal_of(_started_sync(body()))

    assert (done, str(refused)) == ([1, 2, 3], _closed_text("generator"))


class _Pool:
    """Closes its connections one at a time."""

    def __init__(self, connections: list[int]) -> None:
        self.connections = connections


def test_a_cleanup_whose_progress_is_inside_an_object_it_holds_is_stopped_and_said_to_be_uncertain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A documented limit of the stop: the gate compares which objects the
    cleanup holds, not what is in them, so a loop that empties its pool looks
    like one that sends the same request again. The text says that some of
    it may still be running, which is so."""
    pool = _Pool([3, 2, 1])
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    def body(pool: _Pool) -> Iterator[None]:
        with contextlib.suppress(GeneratorExit):
            yield
        while pool.connections:
            try:
                yield
            except GeneratorExit:
                pool.connections.pop()

    kept = _started_sync(body(pool))
    refused = _refusal_of(kept)

    assert pool.connections == [3, 2]
    assert str(refused) == _may_still_run_text("generator")
    del kept, refused
    gc.collect()  # its last report comes while the hook above is in place


def test_a_cleanup_that_empties_a_list_it_holds_ends_inside_the_gate() -> None:
    """Python makes no weak reference to a list, and the gate keeps none
    alive to compare it later, so a loop that holds one is never stopped
    early: it can be emptying it."""
    items = [6, 5, 4, 3, 2, 1]

    def body(left: list[int]) -> Iterator[None]:
        while left:
            try:
                yield
            except GeneratorExit:
                left.pop()

    refused = _refusal_of(_started_sync(body(items)))

    assert (items, str(refused)) == ([], _closed_text("generator"))


def test_a_cleanup_that_retries_with_a_list_in_hand_repeats_its_work_eight_times_inside_the_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The other side of that: a retry loop that only holds a list, a dict
    or a tuple is stopped by the bound alone."""
    ran: list[str] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    async def body(order: list[str]) -> None:
        while True:
            try:
                await _pause()
            except GeneratorExit:
                ran.extend(order)

    refused = _refusal_of(_started_coroutine(body(["sent"])))
    inside = list(ran)

    assert inside == ["sent"] * 8
    assert str(refused) == _may_still_run_text("coroutine")
    del refused
    gc.collect()  # its last report comes while the hook above is in place


def test_a_cleanup_that_empties_a_pool_inside_a_with_block_ends_inside_the_gate() -> None:
    """Each ``with`` block puts a new object on the frame, so the same loop
    reads as progress on every pass and gets up to eight deliveries."""
    pool = _Pool([6, 5, 4, 3, 2, 1])

    def body(left: _Pool) -> Iterator[None]:
        while left.connections:
            with contextlib.suppress(GeneratorExit):
                yield
            left.connections.pop()

    refused = _refusal_of(_started_sync(body(pool)))

    assert (pool.connections, str(refused)) == ([], _closed_text("generator"))


def test_a_cleanup_that_retries_inside_a_with_block_repeats_its_work_eight_times_inside_the_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The other side of that: a retry loop that assigns nothing but uses
    ``contextlib.suppress`` is stopped only by the bound."""
    sent = _Sent()
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    async def body() -> None:
        while True:
            with contextlib.suppress(GeneratorExit):
                await _pause()
            sent.add()

    refused = _refusal_of(_started_coroutine(body()))
    inside = sent.times

    assert inside == 8
    assert str(refused) == _may_still_run_text("coroutine")
    del refused
    gc.collect()  # its last report comes while the hook above is in place


def test_a_cleanup_that_counts_its_retries_repeats_its_work_eight_times_inside_the_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The documented limit: a loop that changes a variable on each pass
    looks like progress, so it gets every one of the eight."""
    sent = _Sent()
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    async def body() -> None:
        attempts = 0
        while True:
            try:
                await _pause()
            except GeneratorExit:
                attempts += 1
                sent.add()

    refused = _refusal_of(_started_coroutine(body()))
    inside = sent.times

    assert inside == 8
    assert str(refused) == _may_still_run_text("coroutine")
    del refused
    gc.collect()  # its last report comes while the hook above is in place


def _locked_scan(lock: threading.Lock) -> Iterator[int]:
    with lock:
        yield 1
        yield 2  # pragma: no cover - never resumed


@pytest.mark.parametrize(
    "hold",
    [iter, enumerate, lambda rows: [rows], lambda rows: (rows,)],
    ids=["scan", "enumerate", "list", "tuple"],
)
def test_a_cleanup_that_waits_for_what_it_just_dropped_gets_it_inside_the_gate(
    hold: Callable[[Iterator[int]], object],
) -> None:
    """The gate compares what the cleanup holds from one stop to the next,
    and must not keep any of it alive: a scan that holds a lock lets go of it
    when the cleanup drops the scan, or what led to the scan."""
    lock = threading.Lock()
    taken: list[bool] = []

    async def body() -> None:
        rows = _locked_scan(lock)
        next(rows)
        held = hold(rows)
        del rows
        with contextlib.suppress(GeneratorExit):
            await _pause()
        try:
            await _pause()
        finally:
            del held
            taken.append(lock.acquire(timeout=1))

    refused = _refusal_of(_started_coroutine(body()))

    assert (taken, str(refused)) == ([True], _closed_text("coroutine"))


def test_a_cleanup_that_waits_for_what_it_put_in_a_dict_after_its_first_stop_gets_it_inside_the_gate() -> None:
    """What an object leads to can change between two stops, so an empty
    dict must not be kept either."""
    lock = threading.Lock()
    taken: list[bool] = []

    async def body() -> None:
        scans: dict[str, Iterator[int]] = {}
        with contextlib.suppress(GeneratorExit):
            await _pause()
        scans["orders"] = _locked_scan(lock)
        next(scans["orders"])
        try:
            await _pause()
        finally:
            del scans
            taken.append(lock.acquire(timeout=1))

    refused = _refusal_of(_started_coroutine(body()))

    assert (taken, str(refused)) == ([True], _closed_text("coroutine"))


def test_a_cleanup_that_catches_generator_exit_and_returns_is_ended_with_no_cause() -> None:
    """A cleanup may end by returning; that ends the object as well."""

    async def deliver() -> None:
        try:
            await _pause()
        except GeneratorExit:
            return

    kept = _started_coroutine(deliver())

    refused = _refusal_of(kept)

    assert (kept.cr_frame, refused.__cause__) == (None, None)  # type: ignore[attr-defined]


@pytest.mark.parametrize(
    ("make", "start", "ran_inside"),
    [(_ignores_generator_exit, _started_sync, ["ran on"]), (_awaits_after_generator_exit, _started, [])],
    ids=["generator", "async-generator"],
)
def test_a_cleanup_that_catches_generator_exit_once_is_ended_inside_the_gate(
    make: Callable[[list[str]], Any], start: Callable[[Any], Any], ran_inside: list[str]
) -> None:
    """A cleanup that catches the first ``GeneratorExit`` and suspends again
    gets the next one there, so it ends inside the gate, with no cause, and
    nothing of it runs later."""
    ran: list[str] = []
    kept = start(make(ran))

    refused = _refusal_of(kept)
    inside = list(ran)
    gc.collect()

    assert (_frame_of(kept), refused.__cause__, inside, ran) == (None, None, ran_inside, ran_inside)


def test_an_inner_coroutine_left_suspended_runs_its_last_cleanup_inside_the_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CPython closes an awaited inner coroutine only once. When its cleanup
    awaits again, the outer frame ends and the inner is finalized when its
    last reference goes. The close's error keeps the outer frame's locals,
    so the gate clears that error's frames: the inner's last cleanup runs
    inside the gate, nothing runs after the caller drops the error, and the
    finalizer's report is an unraisable exception, not an error. So nothing
    is left of the inner, and the text says closed."""
    ran: list[str] = []
    reported: list[BaseException] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: reported.append(report.exc_value))

    async def inner() -> None:
        try:
            try:
                await _pause()
            finally:
                await _pause()
        finally:
            ran.append("inner cleanup")
            await _pause()
            ran.append("inner cleanup tail")

    async def outer() -> None:
        awaited = inner()
        await awaited

    kept = _started_coroutine(outer())
    refused = _refusal_of(kept)
    inside = (list(ran), list(reported))
    assert type(refused.__cause__) is RuntimeError
    assert str(refused) == _closed_text("coroutine")
    del refused
    gc.collect()

    assert (inside, len(reported)) == ((["inner cleanup"], reported), 1)
    assert (kept.cr_frame, ran) == (None, ["inner cleanup"])  # type: ignore[attr-defined]


async def _inner_that_ignores_exit(ran: list[str]) -> None:
    try:
        await _pause()
    finally:
        ran.append("inner cleanup")
        await _pause()
        ran.append("inner cleanup tail")


def _give_up(held: object) -> None:
    raise ValueError("cleanup failed")


def _sync_inner_that_ignores_exit(ran: list[str]) -> Iterator[None]:
    try:
        yield
    finally:
        ran.append("inner cleanup")
        yield
        ran.append("inner cleanup tail")


async def _awaits(inner: Any) -> None:
    await inner


def _yields_from(inner: Iterator[object]) -> Iterator[object]:
    yield from inner


def _step(kept: Any) -> None:
    """Step ``kept`` once, as a caller that kept it could. After its tail it
    raises on the ``GeneratorExit`` the close left pending."""
    with contextlib.suppress(StopIteration, GeneratorExit):
        kept.send(None)


@pytest.mark.parametrize(
    ("make", "awaiting", "start"),
    [
        (_inner_that_ignores_exit, _awaits, _started_coroutine),
        (_sync_inner_that_ignores_exit, _yields_from, _started_sync),
    ],
    ids=["coroutine", "generator"],
)
def test_an_inner_object_the_effect_kept_that_did_not_end_makes_the_refusal_say_so(
    make: Callable[[list[str]], Any], awaiting: Callable[[Any], Any], start: Callable[[Any], Any]
) -> None:
    """CPython closes an awaited object only once, so one whose cleanup stops
    again is left suspended when its outer object ends. One the effect also
    kept can still be stepped, so the text does not say closed."""
    ran: list[str] = []
    kept = make(ran)
    lazy = start(awaiting(kept))

    refused = _refusal_of(lazy)
    inside = list(ran)
    _step(kept)

    assert (_frame_of(lazy), inside, ran[1:]) == (None, ["inner cleanup"], ["inner cleanup tail"])
    assert str(refused) == _may_still_run_text(type(lazy).__name__)


def test_an_inner_coroutine_the_effect_kept_that_ended_does_not_change_the_closed_text() -> None:
    ran: list[str] = []
    kept = _coroutine_that_cleans_up_once(ran)

    refused = _refusal_of(_started_coroutine(_awaits(kept)))

    assert (_frame_of(kept), ran) == (None, ["inner cleanup"])
    assert str(refused) == _closed_text("coroutine")


async def _coroutine_that_cleans_up_once(ran: list[str]) -> None:
    try:
        await _pause()
    finally:
        ran.append("inner cleanup")


def test_an_inner_coroutine_whose_outer_swallows_its_error_ends_inside_the_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no close error there are no error frames to clear: what the outer
    frame held ends with the outer, since the gate keeps nothing of either."""
    ran: list[str] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    async def outer() -> None:
        awaited = _inner_that_ignores_exit(ran)
        with contextlib.suppress(RuntimeError):
            await awaited

    refused = _refusal_of(_started_coroutine(outer()))

    assert (refused.__cause__, ran) == (None, ["inner cleanup"])
    assert str(refused) == _closed_text("coroutine")


def _awaits_what_its_function_closes_over(ran: list[str]) -> Coroutine[Any, Any, None]:
    awaited = _inner_that_ignores_exit(ran)

    async def outer() -> None:
        with contextlib.suppress(RuntimeError):
            await awaited

    return outer()


def test_an_inner_coroutine_only_the_outer_function_closes_over_ends_inside_the_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A finished frame still refers to its function, and that to what it
    closes over. The gate keeps no frame, so that goes with the coroutine."""
    ran: list[str] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    refused = _refusal_of(_started_coroutine(_awaits_what_its_function_closes_over(ran)))

    assert (refused.__cause__, ran) == (None, ["inner cleanup"])
    assert str(refused) == _closed_text("coroutine")


def test_a_stored_coroutine_the_cleanup_awaits_that_did_not_end_makes_the_refusal_say_so() -> None:
    """A client that closes once keeps its closing coroutine, and only the
    cleanup awaits it: the gate reads what the object awaits again after each
    delivery."""
    ran: list[str] = []
    closing = _inner_that_ignores_exit(ran)

    async def body() -> None:
        try:
            await _pause()
        finally:
            await closing

    refused = _refusal_of(_started_coroutine(body()))
    inside = list(ran)
    _step(closing)

    assert (inside, ran[1:]) == (["inner cleanup"], ["inner cleanup tail"])
    assert str(refused) == _may_still_run_text("coroutine")


async def _lets_the_error_out(helper: Coroutine[Any, Any, None]) -> None:
    await helper


async def _swallows_the_error(helper: Coroutine[Any, Any, None]) -> None:
    with contextlib.suppress(RuntimeError):
        await helper


async def _uses_a_connection_that_waits_to_close(ran: list[str]) -> None:
    class Connection:
        async def __aenter__(self) -> None:
            pass

        async def __aexit__(self, *failure: object) -> None:
            await _pause()
            ran.append("closed")  # pragma: no cover - cut short

    async with Connection():
        await _pause()


@pytest.mark.parametrize(
    "body",
    [
        _uses_a_connection_that_waits_to_close,
        lambda ran: _lets_the_error_out(_uses_a_connection_that_waits_to_close(ran)),
        lambda ran: _swallows_the_error(_uses_a_connection_that_waits_to_close(ran)),
    ],
    ids=["in-the-object", "in-a-helper", "in-a-helper-whose-error-is-swallowed"],
)
def test_an_async_with_whose_exit_waits_reads_as_closed(
    body: Callable[[list[str]], Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The gate gives the object itself an exit at each stop. Python gives a
    helper one, and ends it as it drops it when it stops again."""
    ran: list[str] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    refused = _refusal_of(_started_coroutine(body(ran)))

    assert (str(refused), ran) == (_closed_text("coroutine"), [])


async def _awaits_in_its_cleanup(last_of: Callable[[], Coroutine[Any, Any, None]]) -> None:
    try:
        await _pause()
    finally:
        await last_of()


async def _stops_twice_then_awaits_what_it_holds(last: Coroutine[Any, Any, None]) -> None:
    try:
        try:
            await _pause()
        finally:
            await _pause()
    finally:
        await last


async def _is_dropped_as_it_stops_again(last_of: Callable[[], Coroutine[Any, Any, None]]) -> None:
    try:
        try:
            await _pause()
        finally:
            await _pause()
    finally:
        await last_of()


def _holds_one_that_waits_again(last_of: Callable[[], Coroutine[Any, Any, None]]) -> Coroutine[Any, Any, None]:
    held = _awaits_in_its_cleanup(functools.partial(_awaits_in_its_cleanup, last_of))
    return _stops_twice_then_awaits_what_it_holds(held)


@pytest.mark.parametrize("helper_of", [_is_dropped_as_it_stops_again, _holds_one_that_waits_again])
def test_what_a_dropped_helper_was_awaiting_can_end_at_a_later_garbage_collection_unseen(
    helper_of: Callable[[Any], Coroutine[Any, Any, None]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A documented limit, the same as when closed by hand. Python drops a
    helper still suspended in its cleanup, and the exit it was handling keeps
    its frame in a reference cycle, and in it what the helper was awaiting.
    One collection can uncover the next."""
    ran: list[str] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)
    last_of = functools.partial(_coroutine_that_cleans_up_once, ran)
    lazy = _started_coroutine(_swallows_the_error(helper_of(last_of)))

    gc.disable()
    try:
        refused = _refusal_of_effect(functools.partial(lambda kept, decision: kept.pop(), [lazy]))
        del lazy
        inside = list(ran)
        for _ in range(8):
            gc.collect()
    finally:
        gc.enable()

    assert (refused.__cause__, inside, ran) == (None, [], ["inner cleanup"])
    assert str(refused) == _closed_text("coroutine")


async def _waits_again_then_awaits(last_of: Callable[[], Coroutine[Any, Any, None]]) -> None:
    """Awaits the last one on its second exit, which comes as Python drops it."""
    with contextlib.suppress(GeneratorExit):
        await _pause()
    try:
        await _pause()
    finally:
        await last_of()


async def _holds_one_that_awaits_in_its_cleanup(last_of: Callable[[], Coroutine[Any, Any, None]]) -> None:
    held = _started_coroutine(_awaits_in_its_cleanup(last_of))  # noqa: F841 - only held
    await _pause()


@pytest.mark.parametrize("awaiting", [_lets_the_error_out, _swallows_the_error])
@pytest.mark.parametrize(
    "helper_of", [_awaits_in_its_cleanup, _waits_again_then_awaits, _holds_one_that_awaits_in_its_cleanup]
)
def test_a_stored_coroutine_only_a_dropped_helpers_cleanup_awaited_is_not_seen(
    helper_of: Callable[[Any], Any], awaiting: Callable[[Any], Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A documented limit. One ``GeneratorExit`` can end the returned object
    and drop the helper it was awaiting, or one that was only held in a local
    variable, so nothing leads to what the helper's cleanup awaited any more.
    Seeing it would take holding on to the helper, whose cleanup would then
    run after its caller's."""
    ran: list[str] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)
    stored = _inner_that_ignores_exit(ran)

    refused = _refusal_of(_started_coroutine(awaiting(helper_of(lambda: stored))))
    before, suspended = list(ran), _frame_of(stored) is not None
    _step(stored)

    assert (suspended, ran[len(before) :] != []) == (True, True)
    assert str(refused) == _closed_text("coroutine")


async def _helper_stream(ran: list[str]) -> AsyncIterator[None]:
    try:
        await _pause()
        yield
    finally:
        ran.append("helper")


async def _stops_twice(ran: list[str]) -> None:
    try:
        await _awaits_in_its_cleanup(_pause)  # type: ignore[arg-type]
    finally:
        ran.append("helper")


async def _iterates_a_stream(ran: list[str]) -> None:
    async for _ in _helper_stream(ran):
        pass  # pragma: no cover - the stream never yields


async def _iterates_a_stream_in_a_variable(ran: list[str]) -> None:
    stream = _helper_stream(ran)
    async for _ in stream:
        pass  # pragma: no cover - the stream never yields


async def _iterates_a_relayed_stream(ran: list[str]) -> None:
    async def relay() -> AsyncIterator[None]:
        stream = _helper_stream(ran)
        async for item in stream:
            yield item  # pragma: no cover - the stream never yields

    async for _ in relay():
        pass  # pragma: no cover - the stream never yields


@pytest.mark.parametrize(
    ("helper", "text_of"),
    [
        (_stops_twice, _closed_text),
        (_iterates_a_stream, _may_still_run_text),
        (_iterates_a_stream_in_a_variable, _may_still_run_text),
        (_iterates_a_relayed_stream, _may_still_run_text),
    ],
)
def test_a_helper_ends_before_the_cleanup_of_what_awaited_it_as_when_closed_by_hand(
    helper: Callable[[list[str]], Coroutine[Any, Any, None]],
    text_of: Callable[[str], str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A transaction rolls back before its connection closes. A gate that
    kept the helper would turn the two around. A stream that is gone may have
    been taken over by an event loop, so the text says that it may still run,
    though none was here."""
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    async def caller(ran: list[str]) -> None:
        try:
            await helper(ran)
        finally:
            ran.append("caller")

    by_hand: list[str] = []
    with contextlib.suppress(RuntimeError):
        _started_coroutine(caller(by_hand)).close()
    in_the_gate: list[str] = []
    refused = _refusal_of(_started_coroutine(caller(in_the_gate)))

    assert (in_the_gate, by_hand) == (["helper", "caller"], ["helper", "caller"])
    assert str(refused) == text_of("coroutine")


async def _reads_a_row(ran: list[str]) -> AsyncIterator[None]:
    try:
        yield
    finally:
        ran.append("inner")


async def _cleans_up_as_inner(ran: list[str]) -> None:
    try:
        await _pause()
    finally:
        ran.append("inner")


def _scans_as_inner(ran: list[str]) -> Iterator[None]:
    try:
        yield
    finally:
        ran.append("inner")


@pytest.mark.parametrize(
    ("make", "start"),
    [
        (_reads_a_row, lambda stream: stream.__anext__().send(None)),
        (_cleans_up_as_inner, lambda coroutine: coroutine.send(None)),
        (_scans_as_inner, next),
    ],
)
def test_what_an_ended_helper_held_ends_before_the_callers_cleanup_though_a_variable_keeps_the_helper(
    make: Callable[[list[str]], Any], start: Callable[[Any], object]
) -> None:
    """A helper that ended lets go of its variables, though one of the
    caller's still refers to it. A gate that kept the helper's frame would
    keep them, and the cleanup of what they hold would run after the
    caller's."""

    async def helper(ran: list[str]) -> None:
        held = make(ran)
        with contextlib.suppress(StopIteration):  # a stream hands over its first row
            start(held)
        await _pause()

    async def caller(ran: list[str]) -> None:
        work = helper(ran)
        try:
            await work
        finally:
            ran.append("caller")

    by_hand: list[str] = []
    _started_coroutine(caller(by_hand)).close()
    in_the_gate: list[str] = []
    _refusal_of(_started_coroutine(caller(in_the_gate)))

    assert (in_the_gate, by_hand) == (["inner", "caller"], ["inner", "caller"])


class _Unlocks:
    """Holds a lock for as long as something refers to it."""

    def __init__(self, lock: threading.Lock) -> None:
        self._lock = lock
        lock.acquire()

    def __del__(self) -> None:
        self._lock.release()


async def _locks_until_it_ends(lock: threading.Lock) -> None:
    with lock:
        await _awaits_in_its_cleanup(_pause)  # type: ignore[arg-type]


async def _locks_through_a_variable(lock: threading.Lock) -> None:
    held = _Unlocks(lock)
    await _pause()
    del held  # pragma: no cover - never resumed


async def _locks_through_a_variable_an_inner_function_uses(lock: threading.Lock) -> None:
    def rows() -> Iterator[None]:
        with lock:
            yield

    def more() -> object:  # pragma: no cover - never called
        return scan

    scan = rows()
    next(scan)
    await _pause()


async def _locks_through_the_rows_it_numbers(lock: threading.Lock) -> None:
    for _ in enumerate(_locked_scan(lock)):
        await _pause()


async def _locks_through_an_error_it_handles(lock: threading.Lock) -> None:
    def reads() -> None:
        rows = _locked_scan(lock)
        next(rows)
        raise ValueError("bad row")

    try:
        reads()
    except ValueError:
        await _pause()


async def _locks_through_a_variable_as_it_is_dropped(lock: threading.Lock) -> None:
    held = _Unlocks(lock)
    try:
        await _pause()
    finally:
        await _pause()
    del held  # pragma: no cover - never resumed


async def _locks_through_a_variable_of_a_stream(lock: threading.Lock) -> None:
    async def rows() -> AsyncIterator[None]:
        held = _Unlocks(lock)
        await _pause()
        yield  # pragma: no cover - never reached
        del held  # pragma: no cover - never resumed

    async for _ in rows():
        pass  # pragma: no cover - the stream never yields


async def _awaits_what_locks_as_it_is_dropped(lock: threading.Lock) -> None:
    for _ in range(2):  # Python drops it at the second
        with contextlib.suppress(GeneratorExit):
            await _pause()
    await _locks_until_it_ends(lock)


async def _locks_through_a_step_of_a_stream(lock: threading.Lock) -> None:
    async def rows() -> AsyncIterator[None]:
        with lock:
            yield
            await _pause()  # pragma: no cover - never resumed

    stream = rows()
    await stream.__anext__()
    following = stream.__anext__()
    del stream
    await _pause()
    following.close()  # type: ignore[attr-defined]  # pragma: no cover - never resumed


@pytest.mark.parametrize(
    "helper",
    [
        _locks_until_it_ends,
        _locks_through_a_variable,
        _locks_through_a_variable_an_inner_function_uses,
        _locks_through_the_rows_it_numbers,
        _locks_through_an_error_it_handles,
        _locks_through_a_variable_as_it_is_dropped,
        _locks_through_a_variable_of_a_stream,
        _awaits_what_locks_as_it_is_dropped,
        _locks_through_a_step_of_a_stream,
    ],
)
@pytest.mark.filterwarnings("ignore:coroutine method 'asend':RuntimeWarning")
def test_a_cleanup_that_waits_for_what_its_helper_held_gets_it_inside_the_gate(
    helper: Callable[[threading.Lock], Coroutine[Any, Any, None]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """``coroutine.close()`` lets go of what a helper held before it runs the
    caller's cleanup, when nothing else refers to the helper. A gate that
    kept any of it would wait here for ever."""
    taken: list[bool] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    async def caller(lock: threading.Lock) -> None:
        try:
            await helper(lock)
        finally:
            taken.append(lock.acquire(timeout=1))

    with contextlib.suppress(RuntimeError):  # some helpers wait again
        _started_coroutine(caller(threading.Lock())).close()
    _refusal_of(_started_coroutine(caller(threading.Lock())))

    assert taken == [True, True]


async def _awaits_a_helper_in_a_variable(lock: threading.Lock, cleanup: Callable[[], None]) -> None:
    work = _locks_through_a_variable(lock)
    try:
        await work
    finally:
        cleanup()


async def _awaits_a_helper_in_a_variable_as_it_cleans_up(lock: threading.Lock, cleanup: Callable[[], None]) -> None:
    try:
        await _pause()
    finally:
        await _awaits_a_helper_in_a_variable(lock, cleanup)


async def _cleans_up_through_a_helper_the_program_keeps(lock: threading.Lock, cleanup: Callable[[], None]) -> None:
    kept = _locks_through_a_variable(lock)
    cleanup.__dict__["kept"] = kept

    async def closes() -> None:
        await kept

    try:
        try:
            await _pause()
        finally:
            await closes()
    finally:
        cleanup()


async def _iterates_a_stream_over_a_helper_the_program_keeps(
    lock: threading.Lock, cleanup: Callable[[], None]
) -> None:
    kept = _locks_through_a_variable(lock)
    cleanup.__dict__["kept"] = kept

    async def rows() -> AsyncIterator[None]:
        await kept
        yield  # pragma: no cover - never reached

    try:
        async for _ in rows():
            pass  # pragma: no cover - the stream never yields
    finally:
        cleanup()


async def _iterates_a_stream_that_locks_from_a_variable(lock: threading.Lock, cleanup: Callable[[], None]) -> None:
    async def rows() -> AsyncIterator[None]:
        held = _Unlocks(lock)
        await _pause()
        yield  # pragma: no cover - never reached
        del held  # pragma: no cover - never resumed

    stream = rows()
    try:
        async for _ in stream:
            pass  # pragma: no cover - the stream never yields
    finally:
        cleanup()


def _exit_by_hand(coroutine: Coroutine[Any, Any, None]) -> None:
    with contextlib.suppress(GeneratorExit):
        for _ in range(8):
            coroutine.throw(GeneratorExit)


@pytest.mark.parametrize(
    ("caller", "is_free"),
    [
        (_awaits_a_helper_in_a_variable, True),
        (_awaits_a_helper_in_a_variable_as_it_cleans_up, True),
        (_cleans_up_through_a_helper_the_program_keeps, True),
        (_iterates_a_stream_over_a_helper_the_program_keeps, True),
        # Before 3.13 Python ends a stream only when its last reference goes.
        (_iterates_a_stream_that_locks_from_a_variable, sys.version_info >= (3, 13)),
    ],
)
def test_a_lock_a_helper_held_is_as_free_in_the_callers_cleanup_as_when_ended_by_hand(
    caller: Callable[[threading.Lock, Callable[[], None]], Coroutine[Any, Any, None]], is_free: bool
) -> None:
    """Something still refers to the helper here when the caller's cleanup
    wants what its variable held, such as the lock on a file. A gate that
    kept the helper's frame would have the cleanup wait for ever."""
    taken: list[bool] = []

    def end(ending: Callable[[Coroutine[Any, Any, None]], object]) -> None:
        lock = threading.Lock()

        def cleanup() -> None:
            taken.append(lock.acquire(timeout=1))

        ending(_started_coroutine(caller(lock, cleanup)))

    end(_exit_by_hand)
    end(_refusal_of)

    assert taken == [is_free, is_free]


class _Notes:
    """Writes its name down as it goes."""

    def __init__(self, name: str, went: list[str]) -> None:
        self._name, self._went = name, went

    def __del__(self) -> None:
        self._went.append(self._name)


def _fails(name: str, went: list[str]) -> None:
    held = _Notes(name, went)  # noqa: F841 - only held
    raise OSError(f"{name} failed")


async def _awaits_a_call_that_fails(went: list[str]) -> None:
    session = _Notes("session", went)  # noqa: F841 - only held
    _fails("send", went)


def _returns_the_error_of_a_call(went: list[str]) -> OSError:
    session = _Notes("session", went)  # noqa: F841 - only held
    try:
        _fails("send", went)
    except OSError as error:
        return error
    raise AssertionError("the call did not fail")  # pragma: no cover


async def _fails_through_a_coroutine(went: list[str]) -> None:
    try:
        await _pause()
    finally:
        await _awaits_a_call_that_fails(went)


async def _fails_through_a_call(went: list[str]) -> None:
    session = _Notes("session", went)  # noqa: F841 - only held
    try:
        await _pause()
    finally:
        _fails("send", went)


async def _fails_from_the_error_a_call_returned(went: list[str]) -> None:
    try:
        await _pause()
    finally:
        raise RuntimeError("cleanup failed") from _returns_the_error_of_a_call(went)


async def _fails_again_after_a_deeper_call_failed(went: list[str]) -> None:
    session = _Notes("session", went)  # noqa: F841 - only held

    def nested() -> None:
        _fails("first, deeper", went)

    try:
        await _pause()
    finally:
        try:
            nested()
        finally:
            _fails("second", went)


async def _fails_in_a_call_with_the_error_an_earlier_one_returned(went: list[str]) -> None:
    def fails_with(errors: list[OSError]) -> None:
        held = _Notes("a later call", went)  # noqa: F841 - only held
        raise errors.pop()

    try:
        await _pause()
    finally:
        fails_with([_returns_the_error_of_a_call(went)])


async def _fails_in_a_call_that_reads_its_locals(went: list[str]) -> None:
    session = _Notes("session", went)  # noqa: F841 - only held

    def send() -> None:
        held = _Notes("send", went)
        raise OSError("%(held)r failed" % locals())

    try:
        await _pause()
    finally:
        send()


@pytest.mark.parametrize(
    "body",
    [
        _fails_through_a_coroutine,
        _fails_through_a_call,
        _fails_from_the_error_a_call_returned,
        _fails_again_after_a_deeper_call_failed,
        _fails_in_a_call_with_the_error_an_earlier_one_returned,
        _fails_in_a_call_that_reads_its_locals,
    ],
)
def test_what_the_calls_of_a_failed_cleanup_held_goes_in_the_order_python_drops_it(
    body: Callable[[list[str]], Coroutine[Any, Any, None]],
) -> None:
    """What a call held goes before what its caller held, which can wait for
    it: a session that takes, as it goes, the lock the call held would wait
    for ever in the gate the other way round."""

    def order(ending: Callable[[Any], object]) -> list[str]:
        went: list[str] = []
        ended = ending(_started_coroutine(body(went)))
        del ended
        gc.collect()
        return went

    def by_hand(lazy: Any) -> object:
        try:
            lazy.throw(GeneratorExit)
        except (OSError, RuntimeError) as failed:
            return failed
        raise AssertionError("the cleanup did not fail")  # pragma: no cover

    expected = order(by_hand)

    assert len(expected) >= 2
    assert order(lambda lazy: _refusal_of_effect(lambda decision: lazy)) == expected


async def _cleanup_raises_at_once() -> None:
    try:
        await _pause()
    finally:
        raise ValueError("cleanup failed")


async def _cleanup_returns() -> None:
    await _pause()


@pytest.mark.parametrize("cleans_up", [_cleanup_returns, _cleanup_raises_at_once])
def test_a_callers_variables_go_when_the_caller_returns(cleans_up: Callable[[], Any]) -> None:
    """The gate notes its own frames to tell what ran under the close. A
    frame leads to its callers, so one kept in a reference cycle would hold
    their variables until a garbage collection."""

    class Connection:
        pass

    def caller() -> weakref.ref[Connection]:
        connection = Connection()
        _refusal_of_effect(lambda decision: _started_coroutine(cleans_up()))
        return weakref.ref(connection)

    gc.disable()
    try:
        assert caller()() is None
    finally:
        gc.enable()


async def _keeps_an_earlier_error(kept: list[Any]) -> None:
    order = "order-7"
    try:
        raise LookupError(f"no {order}")
    except LookupError as failure:
        kept.append(failure)
    await _pause()


async def _keeps_the_exit(kept: list[Any]) -> None:
    order = "order-7"  # noqa: F841 - read back from the frame
    try:
        await _pause()
    except GeneratorExit as stopped:
        kept.append(stopped)
        raise


async def _keeps_its_variables(kept: list[Any]) -> None:
    order = "order-7"  # noqa: F841 - read back from the copy
    try:
        await _pause()
    finally:
        kept.append(locals())


async def _keeps_the_exit_of_a_dropped_helper(kept: list[Any]) -> None:
    async def helper() -> None:
        order = "order-7"  # noqa: F841 - read back from the frame
        with contextlib.suppress(GeneratorExit):
            await _pause()
        try:
            await _pause()
        except GeneratorExit as stopped:
            kept.append(stopped)
            raise

    await _swallows_the_error(helper())


@pytest.mark.parametrize(
    "keeps",
    [_keeps_an_earlier_error, _keeps_the_exit, _keeps_its_variables, _keeps_the_exit_of_a_dropped_helper],
)
def test_a_close_that_raised_nothing_leaves_what_the_effect_kept_as_it_was(
    keeps: Callable[[list[Any]], Coroutine[Any, Any, None]],
) -> None:
    """The gate clears frames to let go of what a close's error holds. With
    no error there is nothing to let go of, and a program that saved one of
    its own errors, or ``locals()``, still reads it."""
    kept: list[Any] = []

    refused = _refusal_of(_started_coroutine(keeps(kept)))
    if isinstance(kept[0], BaseException):
        kept.append(_last_frame_of(kept.pop()).f_locals)

    assert (kept[0].get("order"), refused.__cause__) == ("order-7", None)


async def _saves_its_variables_then_fails(kept: list[Any]) -> None:
    order = "order-7"  # noqa: F841 - read back from the copy
    try:
        await _pause()
    finally:
        kept.append(locals())
        raise ValueError("cleanup failed")


async def _saves_its_variables_as_it_is_dropped(kept: list[Any]) -> None:
    async def helper() -> None:
        order = "order-7"  # noqa: F841 - read back from the copy
        with contextlib.suppress(GeneratorExit):
            await _pause()
        try:
            await _pause()
        finally:
            kept.append(locals())
            await _pause()

    await _swallows_the_error(helper())


@pytest.mark.parametrize("saves", [_saves_its_variables_then_fails, _saves_its_variables_as_it_is_dropped])
def test_a_copy_of_its_variables_a_cleanup_saved_still_holds_them(
    saves: Callable[[list[Any]], Coroutine[Any, Any, None]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Before Python 3.13 the dict ``locals()`` returned is the frame's own
    copy. The gate empties that copy to let go of what it holds, but not one
    the program keeps, perhaps to settle the record with."""
    kept: list[Any] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    _refusal_of(_started_coroutine(saves(kept)))

    assert kept[0].get("order") == "order-7"


_PROBE = """
import asyncio, functools, sys, threading, time, types
import ccs.adapters.effect_gate as effect_gate
sys.unraisablehook = lambda report: None

@types.coroutine
def pause():
    yield

def refuse(lazy):
    try:
        effect_gate._run_effect(lambda decision: lazy.pop(), None)
    except TypeError as refused:
        print("may still run" if "before any settle, make sure" in str(refused) else "closed", flush=True)
"""

_DROPS_ONE_NOBODY_STARTED = """
class Feed:
    def __aiter__(self):
        return self

    def __anext__(self):
        return asyncio.get_running_loop().create_future()

async def last_page():
    pass

async def reads():
    await anext(Feed(), last_page())

async def main():
    lazy = [reads()]
    lazy[0].send(None)
    refuse(lazy)

asyncio.run(main())
"""

_IS_ENDED_BY_ANOTHER_THREAD = """
flushing = threading.Event()

async def goodbye():
    try:
        try:
            await pause()
        finally:
            await pause()
    finally:
        flushing.set()
        time.sleep(0.3)

async def helper():
    try:
        await pause()
    finally:
        await goodbye()

def close(kept):
    try:
        kept.close()
    except RuntimeError:
        pass

async def caller(kept):
    try:
        await kept
    finally:
        threading.Thread(target=close, args=(kept,)).start()
        flushing.wait(5)

lazy = [caller(helper())]
lazy[0].send(None)
refuse(lazy)
"""

_IS_ENDED_AT_THE_BOTTOM_OF_A_THREAD = """
import _thread

ending = threading.Event()

class Item:
    def __await__(self):
        return self

    def __next__(self):
        return None

    def close(self):
        pass

class Page(Item):
    def __del__(self):
        ending.set()
        time.sleep(0.3)

class Feed:
    def __aiter__(self):
        return self

    def __anext__(self):
        return Item()

async def last_page():
    await Page()

async def reads(default):
    await anext(Feed(), default)

default = last_page()
default.send(None)
lazy = [reads(default)]
lazy[0].send(None)
_thread.start_new_thread(default.close, ())
ending.wait(5)
refuse(lazy)
time.sleep(0.5)
"""


@pytest.mark.parametrize(
    ("body", "said"),
    [
        (_DROPS_ONE_NOBODY_STARTED, "closed"),
        (_IS_ENDED_BY_ANOTHER_THREAD, "may still run"),
        (_IS_ENDED_AT_THE_BOTTOM_OF_A_THREAD, "may still run"),
    ],
    ids=["drops-one-nobody-started", "is-ended-by-another-thread", "is-ended-at-the-bottom-of-a-thread"],
)
def test_a_close_does_not_crash_python(body: str, said: str) -> None:
    """Clearing the frame of an object as it goes crashes Python 3.13 when
    nothing had started the object. Reading what a running one awaits crashes
    Python 3.11, also one with no caller, which a thread made straight from
    its ``close`` runs. A crash ends the process, so each runs in one of its
    own."""
    package = Path(effect_gate_module.__file__).parents[2]
    ran = subprocess.run(
        [sys.executable, "-W", "ignore", "-c", _PROBE + body],
        env={**os.environ, "PYTHONPATH": str(package)},
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert (ran.returncode, ran.stdout.split("\n")[0], ran.stderr) == (0, said, "")


async def _coroutine_that_looks_twice(look: Callable[[], None]) -> None:
    look()
    await _pause()
    look()


def _generator_that_looks_twice(look: Callable[[], None]) -> Iterator[None]:
    look()
    yield
    look()


async def _stream_that_looks_twice(look: Callable[[], None]) -> AsyncIterator[None]:
    look()
    await _pause()
    look()
    yield


@pytest.mark.parametrize(
    ("body", "step_of"),
    [
        (_coroutine_that_looks_twice, lambda coroutine: coroutine),
        (_generator_that_looks_twice, lambda generator: generator),
        (_stream_that_looks_twice, lambda stream: stream.asend(None)),
    ],
    ids=["coroutine", "generator", "async-generator"],
)
def test_the_chain_ends_unread_at_an_object_that_is_running(
    body: Callable[[Callable[[], None]], Any], step_of: Callable[[Any], Any]
) -> None:
    """What a running object awaits is not read."""
    chains: list[list[object]] = []
    running = body(lambda: chains.append(list(_suspended_chain(running))))
    step = step_of(running)

    step.send(None)
    with contextlib.suppress(StopIteration):
        step.send(None)

    assert chains == [[running, None]] * 2


@pytest.mark.parametrize("kind", ["coroutine", "generator"])
def test_the_chain_ends_unread_at_an_object_a_thread_runs_with_no_caller(kind: str) -> None:
    """A thread made straight from ``close`` has no Python function around
    it, so what it runs has no caller, as a suspended one has none."""
    cleaning, looked, ended = threading.Event(), threading.Event(), threading.Event()

    def cleanup() -> None:
        cleaning.set()
        looked.wait(5)
        ended.set()

    def generator() -> Iterator[None]:
        try:
            yield
        finally:
            cleanup()

    async def coroutine() -> None:
        try:
            await _pause()
        finally:
            cleanup()

    lazy: Any = {"coroutine": coroutine, "generator": generator}[kind]()
    lazy.send(None)
    _thread.start_new_thread(lazy.close, ())
    assert cleaning.wait(5)
    chain = list(_suspended_chain(lazy))
    looked.set()

    assert ended.wait(5)
    assert chain == [lazy, None]


def _fails_with(variables: dict[str, Any]) -> None:
    raise ValueError(f"cleanup failed with {len(variables)} variables")


def _fails_with_its_own_too(variables: dict[str, Any]) -> None:
    count = len(variables)  # noqa: F841 - formatted below
    raise ValueError("cleanup failed with {count} variables".format(**locals()))


@pytest.mark.parametrize("fails_with", [_fails_with, _fails_with_its_own_too])
def test_what_a_failed_call_got_from_locals_ends_inside_the_gate(fails_with: Callable[[dict[str, Any]], None]) -> None:
    """Before Python 3.13 the dict ``locals()`` returned is the frame's own
    copy. Only the failed call refers to it, itself or through a copy of its
    own, and that call ran under the close too, so the gate empties both."""
    ran: list[str] = []

    async def body() -> None:
        try:
            await _pause()
        finally:
            worker = _started_coroutine(_coroutine_that_cleans_up_once(ran))  # noqa: F841 - only held
            fails_with(locals())

    refused = _refusal_of(_started_coroutine(body()))

    assert (ran, type(refused.__cause__)) == (["inner cleanup"], ValueError)
    assert str(refused) == _closed_text("coroutine")


def _shows_what_it_had(worker: object) -> None:
    raise LookupError(locals())


def _taken_from(error: LookupError) -> dict[str, Any]:
    had, error.args = error.args[0], ()
    return had


def _fails_with_what_a_call_had(worker: object) -> None:
    try:
        _shows_what_it_had(worker)
    except LookupError as error:
        had = _taken_from(error)
        raise ValueError(f"cleanup failed with {len(had)} variables") from error


async def _cleans_up_in_a_call_that_keeps_what_its_call_had(ran: list[str]) -> None:
    try:
        await _pause()
    finally:
        _fails_with_what_a_call_had(_started_coroutine(_coroutine_that_cleans_up_once(ran)))


async def _keeps_what_its_call_had_and_reads_its_own(ran: list[str]) -> None:
    try:
        await _pause()
    finally:
        try:
            _shows_what_it_had(_started_coroutine(_coroutine_that_cleans_up_once(ran)))
        except LookupError as error:
            had = _taken_from(error)  # noqa: F841 - read through locals()
            raise ValueError(f"cleanup failed with {len(locals())} variables") from error


@pytest.mark.parametrize(
    "body", [_cleans_up_in_a_call_that_keeps_what_its_call_had, _keeps_what_its_call_had_and_reads_its_own]
)
def test_what_a_caller_kept_of_a_failed_calls_locals_ends_inside_the_gate(
    body: Callable[[list[str]], Coroutine[Any, Any, None]],
) -> None:
    """The caller goes after the call, so the copy of the call's variables is
    free only then, or only once the caller's own copy is emptied."""
    ran: list[str] = []

    refused = _refusal_of(_started_coroutine(body(ran)))

    assert (ran, type(refused.__cause__)) == (["inner cleanup"], ValueError)
    assert str(refused) == _closed_text("coroutine")


class _ComparesClasses(type):
    def __eq__(cls, other: object) -> bool:
        return cls is other


class _Order(metaclass=_ComparesClasses):
    """Its class has no hash, since the metaclass compares classes its own way."""

    def __await__(self) -> _Order:
        return self

    def __next__(self) -> None:
        return None


async def _awaits_an_order() -> None:
    await _Order()


async def _holds_an_order_as_it_cleans_up() -> None:
    order = _Order()  # noqa: F841 - only held
    try:
        await _pause()
    finally:
        await _pause()


@pytest.mark.parametrize("body", [_awaits_an_order, _holds_an_order_as_it_cleans_up])
def test_an_object_whose_class_cannot_be_hashed_does_not_replace_the_refusal(
    body: Callable[[], Coroutine[Any, Any, None]],
) -> None:
    """The gate looks at what the coroutine awaits, and after an exit that
    left it suspended, at its variables too."""
    refused = _refusal_of(_started_coroutine(body()))

    assert (str(refused), refused.__cause__) == (_closed_text("coroutine"), None)


def _last_frame_of(error: BaseException) -> types.FrameType:
    trace = error.__traceback__
    assert trace is not None
    while trace.tb_next is not None:
        trace = trace.tb_next
    return trace.tb_frame


def test_a_close_that_took_two_exits_leaves_no_reference_cycle() -> None:
    """The gate compares what the cleanup held from one pass to the next. One
    of these is the exit it was handling, whose traceback leads to the gate:
    kept, it would hold the caller's variables until a garbage collection."""
    lazy = _started_coroutine(_awaits_in_its_cleanup(_pause))  # type: ignore[arg-type]
    made = weakref.ref(lazy)

    gc.disable()
    try:
        refused = _refusal_of_effect(functools.partial(lambda kept, decision: kept.pop(), [lazy]))
        del lazy
        assert made() is None
        assert str(refused) == _closed_text("coroutine")
    finally:
        gc.enable()


class _StepsByItself:
    """An awaitable with an iterator of its own, as a tracing wrapper has."""

    def __init__(self, coroutine: Coroutine[Any, Any, None]) -> None:
        self._coroutine = coroutine

    def __await__(self) -> Any:
        return self

    def __iter__(self) -> Any:  # pragma: no cover - await takes the iterator itself
        return self

    def __next__(self) -> object:
        return self._coroutine.send(None)

    def throw(self, *args: Any) -> object:
        return self._coroutine.throw(*args)

    def close(self) -> None:
        self._coroutine.close()


async def _stream_that_cleans_up(ran: list[str]) -> AsyncIterator[None]:
    try:
        yield
    finally:
        ran.append("stream cleanup")


def _keeps_a_stream_between_items(ran: list[str], kept: list[Any]) -> object:
    async def body() -> None:
        async for _ in kept[0]:
            await _pause()

    kept.append(_stream_that_cleans_up(ran))
    return _started_coroutine(body())


def _keeps_a_generator_behind_a_map(ran: list[str], kept: list[Any]) -> object:
    kept.append(_sync_inner_that_ignores_exit(ran))
    return _started_sync(_yields_from(map(str, kept[0])))


def _keeps_a_coroutine_behind_a_wrapper(ran: list[str], kept: list[Any]) -> object:
    kept.append(_inner_that_ignores_exit(ran))
    return _started_coroutine(_awaits(_StepsByItself(kept[0])))


def _cleanup_puts_one_in(put: Callable[[Any], None], ran: list[str]) -> object:
    async def body() -> None:
        try:
            await _pause()
        finally:
            put(_started_coroutine(_inner_that_ignores_exit(ran)))

    return _started_coroutine(body())


def _cleanup_stashes_one(ran: list[str], kept: list[Any]) -> object:
    return _cleanup_puts_one_in(kept.append, ran)


def _cleanup_raises_with_one_in_its_args(ran: list[str], kept: list[Any]) -> object:
    def put(held: object) -> None:
        kept.append(ValueError("cleanup failed", held))
        raise kept[0]

    return _cleanup_puts_one_in(put, ran)


def _cleanup_raises_from_a_thread_that_held_one(ran: list[str], kept: list[Any]) -> object:
    def put(held: object) -> None:
        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            kept.append(pool.submit(_raise_holding, held).exception(5))
        raise kept[0]

    return _cleanup_puts_one_in(put, ran)


def _cleanup_fails_in_a_function_that_uses_one(ran: list[str], kept: list[Any]) -> object:
    def put(held: object) -> None:
        def attempt() -> None:
            raise ValueError(f"cleanup failed with {held!r} open")

        try:
            attempt()
        except ValueError as failure:
            kept.append(failure)
            raise

    return _cleanup_puts_one_in(put, ran)


def _cleanup_keeps_the_error_of_a_call_that_held_one(ran: list[str], kept: list[Any]) -> object:
    def put(held: object) -> None:
        try:
            _raise_holding(held)
        except LookupError as failure:
            kept.append(failure)

    return _cleanup_puts_one_in(put, ran)


def _cleanup_calls_a_method_one_does_not_have(ran: list[str], kept: list[Any]) -> object:
    def put(held: Any) -> None:
        try:
            held.aclose()
        except AttributeError as failure:
            kept.append(failure)
            raise

    return _cleanup_puts_one_in(put, ran)


def _cleanup_closes_one_that_awaits_another(ran: list[str], kept: list[Any]) -> object:
    kept.append(_inner_that_ignores_exit(ran))

    async def body() -> None:
        work = _awaits_in_its_cleanup(lambda: kept[0])
        try:
            await work
        finally:
            work.close()

    return _started_coroutine(body())


def _run_what_is_left(kept: list[Any]) -> None:
    """Step what an effect kept, or drop the error it kept."""
    left = kept.pop()
    if inspect.isasyncgen(left):
        asyncio.run(left.aclose())
    elif not isinstance(left, BaseException):
        _step(left)
    del left
    gc.collect()


@pytest.mark.parametrize(
    "lazy_of",
    [
        _keeps_a_stream_between_items,
        _keeps_a_generator_behind_a_map,
        _keeps_a_coroutine_behind_a_wrapper,
        _cleanup_stashes_one,
        _cleanup_raises_with_one_in_its_args,
        _cleanup_raises_from_a_thread_that_held_one,
        _cleanup_fails_in_a_function_that_uses_one,
        _cleanup_keeps_the_error_of_a_call_that_held_one,
        _cleanup_calls_a_method_one_does_not_have,
        _cleanup_closes_one_that_awaits_another,
    ],
)
def test_what_the_gate_does_not_see_can_run_after_a_refusal_that_says_closed(
    lazy_of: Callable[[list[str], list[Any]], object], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The documented limits: a generator held between two of its items, one
    reached through an object that is not native, whatever the cleanup put
    somewhere other than a local variable, and what one that the cleanup
    closed itself was awaiting. Each is still suspended when
    the gate says closed, and runs on when it is stepped or let go."""
    ran: list[str] = []
    kept: list[Any] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    lazy = lazy_of(ran, kept)
    text = str(_refusal_of(lazy))
    inside = list(ran)
    _run_what_is_left(kept)

    assert text == _closed_text(type(lazy).__name__)
    assert len(ran) > len(inside)


def test_nested_context_managers_a_loop_closes_later_can_run_after_the_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The same limit under a loop: an ``async with`` holds its context
    manager's async generator between two items, so the loop closes the
    outer ones later, and what they do on exit runs then."""
    ran: list[str] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    @contextlib.asynccontextmanager
    async def transaction(name: str) -> AsyncIterator[None]:
        try:
            yield
        finally:
            await asyncio.sleep(0)
            ran.append(name)

    async def nested() -> None:
        async with transaction("a"), transaction("b"), transaction("c"):
            await asyncio.get_running_loop().create_future()

    async def main() -> tuple[str, list[str]]:
        text = str(_refusal_of(_started_coroutine(_awaits(nested()))))
        inside = list(ran)
        gc.collect()
        for _ in range(8):
            await asyncio.sleep(0)
        return text, inside

    text, inside = asyncio.run(main())

    assert (text, inside) == (_closed_text("coroutine"), [])
    assert ran != []


def test_a_stream_only_a_variable_holds_between_two_items_can_run_after_the_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The same limit with no ``async for``: a local variable does not end
    the stream it holds, since a running loop takes the stream over."""
    ran: list[str] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    async def rows() -> AsyncIterator[int]:
        try:
            yield 1
        finally:
            ran.append("rows closed")

    async def peeks() -> None:
        stream = rows()
        await anext(stream)
        await asyncio.get_running_loop().create_future()

    async def main() -> tuple[str, list[str]]:
        lazy = peeks()
        lazy.send(None)
        text = str(_refusal_of(lazy))
        inside = list(ran)
        del lazy
        for _ in range(8):
            await asyncio.sleep(0)
        return text, inside

    text, inside = asyncio.run(main())

    assert (text, inside, ran) == (_closed_text("coroutine"), [], ["rows closed"])


async def _held_by_a_plain_call(ran: list[str]) -> None:
    try:
        await _pause()
    finally:
        _give_up(_started_coroutine(_inner_that_ignores_exit(ran)))


async def _held_by_an_awaited_coroutine(ran: list[str]) -> None:
    async def awaited() -> None:
        held = _started_coroutine(_inner_that_ignores_exit(ran))
        try:
            await _pause()
        finally:
            raise ValueError(f"cleanup failed with {held!r} open")

    await awaited()


@pytest.mark.parametrize(
    "outer_of",
    [_held_by_a_plain_call, _held_by_an_awaited_coroutine],
    ids=["plain-call", "awaited-coroutine"],
)
def test_an_inner_coroutine_only_the_close_errors_frames_held_ends_inside_the_gate(
    outer_of: Callable[[list[str]], Coroutine[Any, Any, None]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The close error's frames are cleared, a plain call's and those of the
    coroutines the effect's object was suspended in: an inner coroutine only
    such a frame still held runs its last cleanup inside the gate, not when
    the caller drops the error."""
    ran: list[str] = []
    reported: list[BaseException] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: reported.append(report.exc_value))

    refused = _refusal_of(_started_coroutine(outer_of(ran)))
    inside = (list(ran), list(reported))
    assert type(refused.__cause__) is ValueError
    del refused
    gc.collect()

    assert inside == (ran, reported) == (["inner cleanup"], reported)
    assert len(reported) == 1


async def _wrapped_as_a_cause(ran: list[str]) -> None:
    try:
        await _pause()
    finally:
        try:
            _give_up(_started_coroutine(_inner_that_ignores_exit(ran)))
        except ValueError as failure:
            wrapped = failure
        raise RuntimeError("cleanup failed") from wrapped


async def _wrapped_while_handling(ran: list[str]) -> None:
    try:
        await _pause()
    finally:
        try:
            _give_up(_started_coroutine(_inner_that_ignores_exit(ran)))
        except ValueError:
            raise RuntimeError("cleanup failed")  # the error it handled is its context


async def _wrapped_in_a_group(ran: list[str]) -> None:
    try:
        await _pause()
    finally:
        try:
            _give_up(_started_coroutine(_inner_that_ignores_exit(ran)))
        except ValueError as failure:
            wrapped = failure
        raise ExceptionGroup("cleanup failed", [wrapped])


@pytest.mark.parametrize(
    ("outer_of", "raised"),
    [
        (_wrapped_as_a_cause, RuntimeError),
        (_wrapped_while_handling, RuntimeError),
        (_wrapped_in_a_group, ExceptionGroup),
    ],
    ids=["as-a-cause", "while-handling", "in-a-group"],
)
def test_an_inner_coroutine_an_error_the_cleanup_wrapped_held_ends_inside_the_gate(
    outer_of: Callable[[list[str]], Coroutine[Any, Any, None]],
    raised: type[BaseException],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The frames of an error the cleanup raised from, raised while handling,
    or grouped are cleared too: an inner coroutine only such a frame held
    runs its last cleanup inside the gate, not when the caller drops the
    refusal."""
    ran: list[str] = []
    reported: list[BaseException] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: reported.append(report.exc_value))

    refused = _refusal_of(_started_coroutine(outer_of(ran)))
    inside = (list(ran), list(reported))
    assert type(refused.__cause__) is raised
    del refused
    gc.collect()

    assert inside == (ran, reported) == (["inner cleanup"], reported)
    assert len(reported) == 1


async def _raises_from(saved: BaseException) -> None:
    try:
        await _pause()
    finally:
        raise RuntimeError("cleanup failed") from saved


async def _raises(saved: BaseException) -> None:
    try:
        await _pause()
    finally:
        raise saved


async def _raises_while_handling(saved: BaseException) -> None:
    try:
        await _pause()
    finally:
        try:
            raise saved
        except LookupError:
            raise RuntimeError("cleanup failed")  # the error it handled is its context


class _Lease:
    """A local that records when it is released."""

    def __init__(self, released: list[str]) -> None:
        self._released = released

    def __del__(self) -> None:
        self._released.append("released")


def _raise_holding(held: object) -> None:
    raise LookupError("not the gate's")


def _error_of(raising: Callable[[], object]) -> BaseException:
    try:
        raising()
    except LookupError as error:
        return error
    raise AssertionError("nothing raised")


def _still_holds(error: BaseException) -> bool:
    """Whether the frame that raised ``error`` still has its locals."""
    trace = error.__traceback__
    while trace is not None and trace.tb_next is not None:
        trace = trace.tb_next
    assert trace is not None and trace.tb_frame.f_code is _raise_holding.__code__
    return "held" in trace.tb_frame.f_locals


def _handled_by_an_outer_caller(held: object, use: Callable[[BaseException], object]) -> object:
    try:
        _raise_holding(held)
    except LookupError as outer:
        try:
            raise KeyError("the error being handled now")
        except KeyError:
            return use(outer)


def _handled_by_the_caller(held: object, use: Callable[[BaseException], object]) -> object:
    try:
        _raise_holding(held)
    except LookupError as handled:
        return use(handled)


def _matched_from_a_group(held: object, use: Callable[[BaseException], object]) -> object:
    result: object = None
    try:
        raise ExceptionGroup("several", [_error_of(lambda: _raise_holding(held)), ValueError("a sibling")])
    except* LookupError as matched:
        result = use(matched.exceptions[0])
    except* ValueError:
        pass
    return result


def _saved_by_the_caller(held: object, use: Callable[[BaseException], object]) -> object:
    return use(_error_of(lambda: _raise_holding(held)))


def _stored_by_a_future(held: object, use: Callable[[BaseException], object]) -> object:
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        error = pool.submit(_raise_holding, held).exception(5)
    assert error is not None
    return use(error)


def _stored_by_a_task(held: object, use: Callable[[BaseException], object]) -> object:
    async def main() -> object:
        async def fail() -> None:
            _raise_holding(held)

        task = asyncio.ensure_future(fail())
        await asyncio.wait([task])
        error = task.exception()
        assert error is not None
        return use(error)

    return asyncio.run(main())


@pytest.mark.parametrize(
    "cleanup",
    [_raises_from, _raises_while_handling, _raises],
    ids=["raised-from", "raised-while-handling", "re-raised"],
)
@pytest.mark.parametrize(
    "holder",
    [
        _handled_by_an_outer_caller,
        _handled_by_the_caller,
        _matched_from_a_group,
        _saved_by_the_caller,
        _stored_by_a_future,
        _stored_by_a_task,
    ],
)
def test_a_cleanup_failure_leaves_the_frames_of_an_error_other_code_holds(
    holder: Callable[[object, Callable[[BaseException], object]], object],
    cleanup: Callable[[BaseException], Coroutine[Any, Any, None]],
) -> None:
    """The gate clears only frames that ran under its close. An error the
    cleanup raised, or raised from, that other code raised earlier keeps its
    frames and their locals, whoever holds it."""
    released: list[str] = []

    def refuse(error: BaseException) -> tuple[TypeError, bool, list[str]]:
        refused = _refusal_of(_started_coroutine(cleanup(error)))
        return refused, _still_holds(error), list(released)

    refused, still_holds, inside = holder(_Lease(released), refuse)  # type: ignore[misc]

    assert (still_holds, inside) == (True, [])
    assert isinstance(refused.__cause__, LookupError if cleanup is _raises else RuntimeError)


async def _pauses_or_fails(held: object) -> None:
    if held is not None:
        raise LookupError("not the gate's")
    await _pause()


async def _fails_or_pauses(held: object) -> None:
    if held is not None:
        raise LookupError("not the gate's")
    await _pause()


def _refusal_after_a_worker_reused_an_address() -> tuple[TypeError, BaseException] | None:
    """The refusal, and the error of a worker whose frame took the address of
    the helper's, or ``None`` when something else took it first."""
    address: list[int] = []
    errors: list[BaseException] = []

    def work() -> None:
        for _ in range(100):
            error = _error_of(lambda: _fails_or_pauses(object()).send(None))
            if id(_last_frame_of(error)) == address[0]:
                errors.append(error)
                return

    async def body() -> None:
        try:
            await _pauses_or_fails(None)
        finally:
            worker = threading.Thread(target=work)
            worker.start()
            worker.join()
            raise RuntimeError("cleanup failed") from (errors or [None])[0]

    lazy = _started_coroutine(body())
    address.append(id(lazy.cr_await.cr_frame))  # type: ignore[attr-defined]
    refused = _refusal_of(lazy)
    return (refused, errors[0]) if errors else None


def test_a_cleanup_failure_leaves_a_frame_another_thread_made_at_the_address_of_one_the_gate_ended() -> None:
    """Python gives a new frame the address of one that just went. On Python
    3.11 a finished coroutine forgets its caller too, so only the function
    tells a worker's frame from that of a helper the gate ended."""
    reused = next(filter(None, (_refusal_after_a_worker_reused_an_address() for _ in range(100))))

    refused, error = reused
    assert type(refused.__cause__) is RuntimeError
    assert "held" in _last_frame_of(error).f_locals


def test_a_cleanup_failure_leaves_the_frames_of_an_error_another_thread_is_handling() -> None:
    """A thread still in its handler reads its callee's locals after the gate
    raised from the same error."""
    released: list[str] = []
    errors: list[BaseException] = []
    handling, release = threading.Event(), threading.Event()
    seen: list[bool] = []

    def work() -> None:
        try:
            _raise_holding(_Lease(released))
        except LookupError as error:
            errors.append(error)
            handling.set()
            release.wait(5)
            seen.append(_still_holds(error))

    worker = threading.Thread(target=work)
    worker.start()
    assert handling.wait(5)
    _refusal_of(_started_coroutine(_raises_from(errors[0])))
    inside = list(released)
    release.set()
    worker.join(5)

    assert (seen, inside) == ([True], [])


def _generator_that_returns_itself(case: Callable[[list[object]], object]) -> object:
    itself: list[object] = []

    def caller() -> Iterator[object]:
        yield case(itself)

    itself.append(caller())
    return next(itself[0])  # type: ignore[call-overload]


def _async_generator_that_returns_its_aclose(case: Callable[[list[object]], object]) -> object:
    itself: list[Any] = []

    async def caller() -> AsyncIterator[object]:
        yield case([itself[0].aclose()])

    itself.append(caller())
    with pytest.raises(StopIteration) as yielded:
        itself[0].__anext__().send(None)
    return yielded.value.value


def _task_that_returns_its_coroutine(case: Callable[[list[object]], object]) -> object:
    async def caller() -> object:
        task = asyncio.current_task()
        assert task is not None
        return case([task.get_coro()])

    return asyncio.run(caller())


@pytest.mark.parametrize(
    "runs",
    [_generator_that_returns_itself, _async_generator_that_returns_its_aclose, _task_that_returns_its_coroutine],
)
def test_an_effect_that_returns_the_running_caller_leaves_the_callers_error_alone(
    runs: Callable[[Callable[[list[object]], object]], object],
) -> None:
    """What ``effect`` returned can be the very object that called the gate.
    It cannot be closed while it runs, and what it called earlier did not run
    under the close, so the error it is handling keeps its frames."""
    released: list[str] = []

    def case(itself: list[object]) -> tuple[bool, list[str], bool]:
        try:
            _raise_holding(_Lease(released))
        except LookupError as handled:
            refused = _refusal_of(itself[0])
            return _still_holds(handled), list(released), "may still be running. effect=" in str(refused)
        raise AssertionError("nothing raised")

    assert runs(case) == (True, [], True)


def test_an_error_the_effect_call_raised_and_the_caller_saved_keeps_its_frames() -> None:
    """The ``effect`` call runs before the close. An error it raised and the
    caller saved is not the close's, but the gate cannot show that nothing
    the call started is held there, so the text says it may still run."""
    released: list[str] = []
    saved: list[BaseException] = []

    def effect(decision: str) -> object:
        saved.append(_error_of(lambda: _raise_holding(_Lease(released))))
        return _started_coroutine(_raises_from(saved[0]))

    stub = _KeyedStub([(b"c", 5, 7), (b"c", 5, 7)])
    with pytest.raises(TypeError) as refused:
        gate(stub, "p", decide=lambda d: "send", effect=effect, **_KEYS)

    assert (_still_holds(saved[0]), released) == (True, [])
    assert str(refused.value) == _may_still_run_text("coroutine")


async def _calls_and_saves(saved: list[BaseException], released: list[str]) -> None:
    saved.append(_error_of(lambda: _raise_holding(_Lease(released))))
    try:
        await _pause()
    finally:
        raise RuntimeError("cleanup failed") from saved[0]


async def _raise_holding_async(held: object) -> None:
    raise LookupError("not the gate's")


async def _awaits_and_saves(saved: list[BaseException], released: list[str]) -> None:
    try:
        await _raise_holding_async(_Lease(released))
    except LookupError as error:
        saved.append(error)
    try:
        await _pause()
    finally:
        raise RuntimeError("cleanup failed") from saved[0]


@pytest.mark.parametrize("body", [_calls_and_saves, _awaits_and_saves], ids=["plain", "async"])
def test_an_error_of_an_earlier_call_the_object_made_counts_as_the_closes(
    body: Callable[[list[BaseException], list[str]], Coroutine[Any, Any, None]],
) -> None:
    """The documented limit: a frame records who ran it last, not when. An
    error the object raised before the close, and its cleanup then raised
    from, loses its locals, and what only they held is finalized inside the
    gate. Python 3.11 forgets who ran a finished coroutine, so there the
    awaited one is left alone and the text says it may still run."""
    saved: list[BaseException] = []
    released: list[str] = []

    refused = _refusal_of(_started_coroutine(body(saved, released)))

    if body is _awaits_and_saves and sys.version_info < (3, 12):
        assert (released, str(refused)) == ([], _may_still_run_text("coroutine"))
    else:
        assert (released, str(refused)) == (["released"], _closed_text("coroutine"))


def test_the_walk_over_errors_that_cause_each_other_visits_each_once() -> None:
    """Checked on a bounded slice of the walk itself: a walk that never ends
    fails here at once, before the end-to-end case below would hang."""
    first, second = ValueError("first"), ValueError("second")
    first.__cause__, second.__cause__ = second, first

    assert list(itertools.islice(_chained_errors(first), 5)) == [first, second]


async def _raises_errors_that_cause_each_other() -> None:
    try:
        await _pause()
    finally:
        first, second = ValueError("first"), ValueError("second")
        first.__cause__, second.__cause__ = second, first
        raise first


def test_a_cleanup_error_whose_causes_form_a_cycle_is_refused() -> None:
    """Each chained error's frames are cleared once, so a chain that loops
    back on itself still ends in the refusal."""
    refused = _refusal_of(_started_coroutine(_raises_errors_that_cause_each_other()))

    assert (str(refused), str(refused.__cause__)) == (_closed_text("coroutine"), "first")


_ERROR_ATTRIBUTES = ["__cause__", "__context__", "__traceback__", "__class__"]


def _error_whose_attribute_raises(attribute: str, reads: list[str]) -> BaseException:
    """An error of a class that overrides ``attribute`` with a property that
    raises, as a wrapper around another library's error can."""

    def read(error: BaseException) -> object:
        reads.append(attribute)
        raise KeyError(attribute)

    if attribute == "exceptions":
        return type("Group", (ExceptionGroup,), {attribute: property(read)})("cleanup failed", [ValueError("one")])
    return type("Failure", (ValueError,), {attribute: property(read)})("cleanup failed")


@pytest.mark.parametrize("attribute", [*_ERROR_ATTRIBUTES, "exceptions"])
@pytest.mark.parametrize("cleanup", [_raises, _raises_from], ids=["the-close-error", "its-cause"])
def test_an_error_class_that_overrides_what_the_gate_reads_cannot_replace_the_refusal(
    cleanup: Callable[[BaseException], Coroutine[Any, Any, None]], attribute: str
) -> None:
    """The gate reads an error's chain, its frames and its class as Python
    stores them, so no code of the error's class runs in place of the
    refusal."""
    reads: list[str] = []
    lazy = _started_coroutine(cleanup(_error_whose_attribute_raises(attribute, reads)))

    try:
        outcome = str(_refusal_of(lazy))
    except KeyError as replaced:  # kept as text: pytest cannot print this chain
        outcome = repr(replaced)

    assert (outcome, reads) == (_closed_text("coroutine"), [])


def test_a_coroutine_the_gate_closed_keeps_nothing_of_its_frame_past_the_gate() -> None:
    """The gate reads the frames of what it closes, and drops them inside
    the call: what the closed coroutine's frame held is released there, not
    when the caller drops the error."""
    released: list[str] = []

    class Held:
        def __del__(self) -> None:
            released.append("released")

    async def body() -> None:
        held = Held()
        await _pause()
        released.append(f"never reached with {held!r}")

    refused = _refusal_of(_started_coroutine(body()))
    inside = list(released)
    del refused
    gc.collect()

    assert (inside, released) == (["released"], ["released"])


def _refusal_of_effect(effect: Callable[[Any], Any]) -> TypeError:
    """The refusal of a keyed gate over ``effect``. Not through
    ``pytest.raises``, which keeps more references to the error."""
    stub = _KeyedStub([(b"c", 5, 7), (b"c", 5, 7)])
    try:
        gate(stub, "p", decide=lambda d: "send", effect=effect, **_KEYS)
    except TypeError as refused:
        return refused
    raise AssertionError("the gate did not refuse")  # pragma: no cover


async def _coroutine_whose_cleanup_fails(ran: list[str]) -> None:
    try:
        await _pause()
    finally:
        ran.append("cleanup")
        raise ValueError("cleanup failed")


def _generator_whose_cleanup_fails(ran: list[str]) -> Iterator[None]:
    try:
        yield
    finally:
        ran.append("cleanup")
        raise ValueError("cleanup failed")


async def _stream_whose_cleanup_fails(ran: list[str]) -> AsyncIterator[None]:
    try:
        yield
    finally:
        ran.append("cleanup")
        raise ValueError("cleanup failed")


class _SentAndRan(_Sent):
    """Also writes each one down in ``ran``."""

    def __init__(self, ran: list[str]) -> None:
        super().__init__()
        self._ran = ran

    def add(self) -> None:
        super().add()
        self._ran.append("sent")


_KEPT_BY_A_REFUSAL = pytest.mark.parametrize(
    ("make", "start", "cause"),
    [
        (lambda ran: _resends_on_every_exit(_SentAndRan(ran)), _started_coroutine, RuntimeError),
        (lambda ran: _resends_on_every_exit_sync(_SentAndRan(ran)), _started_sync, RuntimeError),
        (lambda ran: _resends_on_every_exit_async(_SentAndRan(ran)), _started, RuntimeError),
        (_coroutine_whose_cleanup_fails, _started_coroutine, ValueError),
        (_generator_whose_cleanup_fails, _started_sync, ValueError),
        (_stream_whose_cleanup_fails, _started, ValueError),
    ],
    ids=[
        "coroutine-that-resends",
        "generator-that-resends",
        "stream-that-resends",
        "coroutine-that-fails",
        "generator-that-fails",
        "stream-that-fails",
    ],
)


@pytest.mark.parametrize("taken_over", [False, True], ids=["no-loop", "under-a-loops-hooks"])
@_KEPT_BY_A_REFUSAL
def test_an_object_only_the_gate_still_holds_is_gone_before_the_gate_raises(
    make: Callable[[list[str]], Any],
    start: Callable[[Any], Any],
    cause: type[Exception],
    taken_over: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The caller may keep the refusal, in a log record or an error report.
    That must not put off the object's last handler until after the settle:
    with no reference but the gate's, it runs before the gate raises."""
    ran: list[str] = []
    made: list[weakref.ref[Any]] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    def effect(decision: object) -> Any:
        lazy = start(make(ran))
        made.append(weakref.ref(lazy))
        return lazy

    hooks = sys.get_asyncgen_hooks()
    gc.collect()
    gc.disable()  # what an earlier test left could hold the object for a while
    sys.set_asyncgen_hooks(finalizer=(lambda stream: None) if taken_over else None)
    try:
        refused = _refusal_of_effect(effect)
    finally:
        sys.set_asyncgen_hooks(*hooks)
        gc.enable()
    inside = list(ran)

    assert (made[0](), type(refused), type(refused.__cause__)) == (None, TypeError, cause)
    del refused
    gc.collect()
    assert ran == inside


@_KEPT_BY_A_REFUSAL
def test_dropping_the_refusal_drops_what_the_effect_kept_at_once(
    make: Callable[[list[str]], Any],
    start: Callable[[Any], Any],
    cause: type[Exception],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The refusal says to drop every reference to the object and to the
    error. An error in a reference cycle would keep the object after that,
    until the garbage collector next ran."""
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)
    lazy = start(make([]))
    made = weakref.ref(lazy)
    gc.collect()
    gc.disable()
    try:
        refused = _refusal_of_effect(functools.partial(lambda kept, decision: kept, lazy))
        del lazy
        while_kept = made()
        assert (while_kept is not None, type(refused.__cause__)) == (True, cause)
        del while_kept, refused
        assert made() is None
    finally:
        gc.enable()


def test_what_a_cleanup_that_never_ends_held_is_released_with_the_object(monkeypatch: pytest.MonkeyPatch) -> None:
    """The gate reads the frame of what it closes. A frame something still
    refers to keeps its variables when its object goes, so the gate lets go
    of it too, whoever keeps the refusal."""
    released: list[str] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    class Held:
        def __del__(self) -> None:
            released.append("released")

    def body(held: Held) -> Iterator[None]:
        while True:
            with contextlib.suppress(GeneratorExit):
                yield

    refused = _refusal_of_effect(lambda decision: _started_sync(body(Held())))

    assert (released, str(refused)) == (["released"], _may_still_run_text("generator"))


def test_dropping_an_interrupt_drops_what_the_cleanup_held_at_once() -> None:
    """An interrupt in the cleanup reaches the caller as itself, and its
    traceback keeps the gate's frames. They are in no reference cycle, so
    what the cleanup held goes with it, not at a later collection."""
    lease = _Lease([])
    made = weakref.ref(lease)

    def body(held: _Lease) -> Iterator[None]:
        try:
            yield
        finally:
            raise KeyboardInterrupt

    lazy = _started_sync(body(lease))
    del lease
    gc.disable()
    try:
        try:
            _refusal_of_effect(functools.partial(lambda kept, decision: kept.pop(), [lazy]))
        except KeyboardInterrupt:
            del lazy
        assert made() is None
    finally:
        gc.enable()


def test_an_interrupt_does_not_keep_a_value_the_cleanup_let_go() -> None:
    """The gate notes each plain value the cleanup holds where it stops. The
    traceback of an interrupt keeps the gate's frames, but not such a value,
    which can be a large buffer."""
    page = os.urandom(32)
    holders = sys.getrefcount(page)

    def body(buffer: bytes) -> Iterator[None]:
        try:
            yield
        finally:
            del buffer
            raise KeyboardInterrupt

    lazy = _started_sync(body(page))
    with pytest.raises(KeyboardInterrupt) as interrupted:
        _refusal_of_effect(lambda decision: lazy)

    assert (interrupted.type, sys.getrefcount(page)) == (KeyboardInterrupt, holders)


async def _fails_in_an_awaited_helper(ran: list[str]) -> None:
    async def helper() -> None:
        held = _started_coroutine(_inner_that_ignores_exit(ran))
        raise ValueError(f"cleanup failed with {held!r} open")

    try:
        await _pause()
    finally:
        await helper()


async def _fails_in_an_async_exit(ran: list[str]) -> None:
    class Client:
        async def __aenter__(self) -> None:
            return None

        async def __aexit__(self, *exc_info: object) -> None:
            held = _started_coroutine(_inner_that_ignores_exit(ran))
            raise ValueError(f"cleanup failed with {held!r} open")

    async with Client():
        await _pause()


async def _wraps_a_failure_in_an_awaited_helper(ran: list[str]) -> None:
    async def helper() -> None:
        held = _started_coroutine(_inner_that_ignores_exit(ran))
        raise KeyError(f"failed with {held!r} open")

    try:
        await _pause()
    finally:
        try:
            await helper()
        except KeyError as failure:
            raise ValueError("cleanup failed") from failure


def _fails_in_a_delegated_generator(ran: list[str]) -> Iterator[None]:
    def helper() -> Iterator[None]:
        held = _started_coroutine(_inner_that_ignores_exit(ran))
        raise ValueError(f"cleanup failed with {held!r} open")
        yield

    try:
        yield
    finally:
        yield from helper()


@pytest.mark.parametrize(
    ("make", "start"),
    [
        (_fails_in_an_awaited_helper, _started_coroutine),
        (_fails_in_an_async_exit, _started_coroutine),
        (_wraps_a_failure_in_an_awaited_helper, _started_coroutine),
        (_fails_in_a_delegated_generator, _started_sync),
    ],
)
def test_a_cleanup_that_fails_in_a_helper_it_awaited_is_closed_or_said_to_be_uncertain(
    make: Callable[[list[str]], Any], start: Callable[[Any], Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A finished coroutine or generator helper ran under the close, so what
    only its frame held ends inside the gate and the text says closed. Python
    3.11 forgets who ran a finished one, so there the gate leaves the frame
    alone and says the object may still run, which is then true for as long
    as the caller keeps the error."""
    ran: list[str] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)
    lazy = start(make(ran))
    kind = type(lazy).__name__

    refused = _refusal_of(lazy)
    gc.collect()
    inside, text = list(ran), str(refused)
    del lazy, refused
    gc.collect()

    if sys.version_info < (3, 12):
        assert (inside, text, ran) == ([], _may_still_run_text(kind), ["inner cleanup"])
    else:
        assert (inside, text, ran) == (["inner cleanup"], _closed_text(kind), ["inner cleanup"])


def test_a_cleanup_that_re_raises_the_callers_error_through_a_helper_ends_what_the_helper_held(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The error the caller is handling can come back as the close's own, with
    frames the close added. Those are cleared; the caller's are not."""
    ran: list[str] = []
    released: list[str] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    def re_raise(error: BaseException, held: object) -> None:
        raise error

    async def body(error: BaseException) -> None:
        try:
            await _pause()
        finally:
            re_raise(error, _started_coroutine(_inner_that_ignores_exit(ran)))

    try:
        _raise_holding(_Lease(released))
    except LookupError as handled:
        first = handled.__traceback__
        refused = _refusal_of(_started_coroutine(body(handled)))
        inside = list(ran)
        assert first is not None and first.tb_next is not None
        assert "held" in first.tb_next.tb_frame.f_locals

        assert (refused.__cause__ is handled, inside, released) == (True, ["inner cleanup"], [])
        assert str(refused) == _closed_text("coroutine")
        del first, refused
    gc.collect()  # what is left goes while the hook above is in place


def _attempt() -> Exception:
    try:
        raise ValueError("attempt failed")
    except ValueError as error:
        return error


def _returns_its_error(ran: list[str]) -> Exception:
    held = _started_coroutine(_inner_that_ignores_exit(ran))
    error = _attempt()
    error.add_note(f"with {held!r} open")
    return error


async def _raises_from_a_returned_error(ran: list[str]) -> None:
    try:
        await _pause()
    finally:
        raise RuntimeError("cleanup failed") from _returns_its_error(ran)


async def _raises_after_reading_its_locals(ran: list[str]) -> None:
    def helper() -> None:
        held = _started_coroutine(_inner_that_ignores_exit(ran))
        raise ValueError("cleanup failed with %(held)r open" % locals())

    try:
        await _pause()
    finally:
        helper()


class _NoNativeFrame:
    """The coroutine protocol with no native object behind it, whose cleanup
    fails while a frame holds a started inner."""

    def __init__(self, ran: list[str]) -> None:
        self._ran = ran

    def __await__(self) -> Any:  # pragma: no cover - never awaited
        yield

    def send(self, value: object) -> None:  # pragma: no cover - never sent
        return None

    def throw(self, *args: Any) -> None:
        _give_up(_started_coroutine(_inner_that_ignores_exit(self._ran)))

    def close(self) -> None:  # pragma: no cover - never closed
        return None


@pytest.mark.parametrize(
    "lazy_of",
    [
        lambda ran: _started_coroutine(_raises_from_a_returned_error(ran)),
        lambda ran: _started_coroutine(_raises_after_reading_its_locals(ran)),
        _NoNativeFrame,
    ],
    ids=["helper-that-returned", "helper-that-read-its-locals", "no-native-frame"],
)
def test_an_inner_coroutine_a_finished_frame_of_the_close_held_ends_inside_the_gate(
    lazy_of: Callable[[list[str]], object], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A frame can outlive its call without being in any traceback: one it
    called keeps it. On Python 3.11 and 3.12 a cleared frame whose function
    called ``locals()`` keeps a copy of them. And the close may run no native
    frame at all. What such a frame held still ends inside the gate."""
    ran: list[str] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    refused = _refusal_of(lazy_of(ran))
    inside = list(ran)
    del refused
    gc.collect()

    assert (inside, ran) == (["inner cleanup"], ["inner cleanup"])


def test_an_error_chained_while_the_gate_clears_is_cleared_too(monkeypatch: pytest.MonkeyPatch) -> None:
    """Clearing a frame releases its locals, and a finalizer that runs then
    can chain one more error of the close."""
    ran: list[str] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    class ChainsOnRelease:
        error: BaseException

        def __del__(self) -> None:
            try:
                _give_up(_started_coroutine(_inner_that_ignores_exit(ran)))
            except ValueError as late:
                self.error.__cause__ = late

    def helper(held: ChainsOnRelease) -> None:
        held.error = ValueError("cleanup failed")
        raise held.error

    async def body() -> None:
        try:
            await _pause()
        finally:
            helper(ChainsOnRelease())

    refused = _refusal_of(_started_coroutine(body()))

    assert (ran, str(refused)) == (["inner cleanup"], _closed_text("coroutine"))


def _generator_worker(saved: list[BaseException], ran: list[str]) -> Iterator[None]:
    try:
        while True:
            try:
                raise ValueError("kept")
            except ValueError as error:
                saved.append(error)
            yield
    finally:
        ran.append("worker cleanup")


async def _coroutine_worker(saved: list[BaseException], ran: list[str]) -> None:
    try:
        while True:
            try:
                raise ValueError("kept")
            except ValueError as error:
                saved.append(error)
            await _pause()
    finally:
        ran.append("worker cleanup")


async def _async_generator_worker(saved: list[BaseException], ran: list[str]) -> AsyncIterator[None]:
    try:
        while True:
            try:
                raise ValueError("kept")
            except ValueError as error:
                saved.append(error)
            yield
    finally:
        ran.append("worker cleanup")


def _step_worker(worker: object) -> None:
    """One more step of a worker that must still be suspended, not closed."""
    if isinstance(worker, types.AsyncGeneratorType):
        with pytest.raises(StopIteration):
            worker.__anext__().send(None)
    elif isinstance(worker, types.GeneratorType):
        next(worker)
    else:
        worker.send(None)  # type: ignore[attr-defined]


@pytest.mark.parametrize(
    "worker_of",
    [_generator_worker, _coroutine_worker, _async_generator_worker],
    ids=["generator", "coroutine", "async-generator"],
)
def test_a_cleanup_that_raises_an_error_a_suspended_worker_kept_leaves_that_worker_running(
    worker_of: Callable[[list[BaseException], list[str]], object],
) -> None:
    """An error the cleanup raises can carry the frame of a generator or
    coroutine still suspended elsewhere, where it was first raised. That
    frame does not say who ran it, so the gate leaves it alone, the worker is
    not closed, and the text says something may still be running."""
    saved: list[BaseException] = []
    ran: list[str] = []
    worker = worker_of(saved, ran)
    _step_worker(worker)

    async def effect_body() -> None:
        try:
            await _pause()
        finally:
            raise saved[0]

    refused = _refusal_of(_started_coroutine(effect_body()))
    _step_worker(worker)

    assert (str(refused), refused.__cause__, ran) == (_may_still_run_text("coroutine"), saved[0], [])


def test_a_cleanup_that_raises_an_error_an_awaited_worker_kept_leaves_that_worker_suspended() -> None:
    """The returned coroutine was awaiting the worker, so the gate set out to
    end the worker's frame too. But the worker waits again after the exit, and
    the error it kept carries that frame unfinished. Clearing it would end the
    worker on Python 3.11 and 3.12, where a task may be running it."""
    saved: list[BaseException] = []
    ran: list[str] = []

    async def worker_body() -> None:
        try:
            await _pause()
        except GeneratorExit:
            try:
                raise ValueError("kept")
            except ValueError as error:
                saved.append(error)
        try:
            await _pause()
        finally:
            ran.append("worker cleanup")

    worker = worker_body()

    async def effect_body() -> None:
        try:
            await worker
        finally:
            raise saved[0]

    refused = _refusal_of(_started_coroutine(effect_body()))

    assert (str(refused), refused.__cause__) == (_may_still_run_text("coroutine"), saved[0])
    assert (inspect.getcoroutinestate(worker), ran) == (inspect.CORO_SUSPENDED, [])
    worker.close()
    assert ran == ["worker cleanup"]


def test_work_a_started_coroutine_handed_to_a_task_runs_after_the_gate_raised() -> None:
    """The gate ends the coroutine it was given, not work that coroutine
    handed to a task before it was closed: that task still runs."""
    ran: list[str] = []

    async def work() -> None:
        ran.append("task ran")

    async def deliver(tasks: list[asyncio.Task[None]]) -> None:
        tasks.append(asyncio.get_running_loop().create_task(work()))
        await _pause()

    async def main() -> tuple[object, list[str]]:
        tasks: list[asyncio.Task[None]] = []
        kept = _started_coroutine(deliver(tasks))
        _refusal_of(kept)
        ended = (kept.cr_frame, list(ran))  # type: ignore[attr-defined]
        await tasks[0]
        return ended

    assert asyncio.run(main()) == (None, [])
    assert ran == ["task ran"]


class _ClassRaises:
    """A value whose ``__class__`` raises, so any type check on it does."""

    @property  # type: ignore[misc]
    def __class__(self) -> type:  # type: ignore[override]
        raise ValueError("no class")


def test_a_returned_value_whose_type_check_raises_propagates_as_itself() -> None:
    """Only the close of a lazy object is guarded: an error from telling what
    ``effect`` returned reaches the caller as itself, after the one begin."""
    stub = _KeyedStub([(b"c", 5, 7), (b"c", 5, 7)])

    with pytest.raises(ValueError, match="no class"):
        gate(stub, "p", decide=lambda d: "send", effect=lambda d: _ClassRaises(), **_KEYS)

    assert len(stub.begins) == 1


def test_a_generator_another_thread_is_running_is_refused_with_the_closes_error() -> None:
    """A generator another thread is executing cannot be closed; the close's
    ``ValueError`` is the cause, and the body runs on once that thread does."""
    started, release = threading.Event(), threading.Event()
    ran: list[str] = []

    def body() -> Iterator[None]:
        started.set()
        release.wait(5)
        ran.append("ran on")
        yield

    kept = body()
    runner = threading.Thread(target=next, args=(kept,))
    runner.start()
    started.wait(5)
    refused = _refusal_of(kept)
    alive = kept.gi_frame is not None  # type: ignore[attr-defined]
    release.set()
    runner.join(5)

    assert (type(refused.__cause__), alive, ran) == (ValueError, True, ["ran on"])
    assert str(refused) == _may_still_run_text("generator")


def test_an_async_generator_a_task_is_iterating_is_refused_with_the_closes_error() -> None:
    """An async generator a task on the same loop is iterating has a step in
    flight; ``aclose()`` raises ``RuntimeError``, which is the cause, and the
    body runs on when the task resumes."""
    ran: list[str] = []

    async def main() -> tuple[type, bool]:
        release = asyncio.Event()

        async def body() -> AsyncIterator[None]:
            await release.wait()
            ran.append("ran on")
            yield

        kept = body()

        async def consume() -> None:
            async for _ in kept:
                pass

        task = asyncio.get_running_loop().create_task(consume())
        await asyncio.sleep(0)
        refused = _refusal_of(kept)
        alive = kept.ag_frame is not None  # type: ignore[attr-defined]
        release.set()
        await task
        return type(refused.__cause__), alive, str(refused)

    assert asyncio.run(main()) == (RuntimeError, True, _may_still_run_text("async_generator"))
    assert ran == ["ran on"]


def test_an_async_generator_with_a_step_left_in_flight_is_refused_with_the_closes_error() -> None:
    """The effect started a step and returned the async generator with that
    step suspended; the close raises ``RuntimeError``, and the kept step runs
    the body on."""
    ran: list[str] = []

    async def body() -> AsyncIterator[None]:
        await _pause()
        ran.append("ran on")
        yield

    kept = body()
    step = kept.__anext__()
    step.send(None)  # type: ignore[attr-defined]
    refused = _refusal_of(kept)
    alive = kept.ag_frame is not None  # type: ignore[attr-defined]
    with pytest.raises(StopIteration):
        step.send(None)  # type: ignore[attr-defined]

    assert (type(refused.__cause__), alive, ran) == (RuntimeError, True, ["ran on"])
    assert str(refused) == _may_still_run_text("async_generator")


async def _body_that_records(ran: list[str]) -> AsyncIterator[None]:
    ran.append("ran")
    yield


async def _coroutine_that_records(ran: list[str]) -> None:
    ran.append("ran")


def _step_of_a_kept_object(shape: str, ran: list[str]) -> tuple[object, object]:
    """A non-native lazy awaitable of ``shape``, with the native object it steps."""
    if shape == "coroutine-await":
        coroutine = _coroutine_that_records(ran)
        return coroutine.__await__(), coroutine
    stream = _body_that_records(ran)
    steps = {"anext": stream.__anext__, "asend": lambda: stream.asend(None), "athrow": lambda: stream.athrow(ValueError)}
    return steps[shape](), stream


async def _run_kept(kept: object) -> None:
    """Await ``kept`` as a caller holding it could, ignoring how it ends."""
    with contextlib.suppress(BaseException):
        if inspect.isasyncgen(kept):
            await _drain(kept)  # type: ignore[arg-type]
        else:
            await kept  # type: ignore[misc]


@pytest.mark.parametrize("shape", ["coroutine-await", "anext", "asend", "athrow"])
def test_a_step_of_a_kept_coroutine_or_async_generator_is_refused_and_ended(shape: str) -> None:
    """``coro.__await__()``, ``__anext__()``, ``asend()`` and ``athrow()``
    step a coroutine or an async generator the effect may have kept. The
    gate ends them as it ends the object itself, so awaiting the kept
    object later runs none of its body."""
    ran: list[str] = []
    step, kept = _step_of_a_kept_object(shape, ran)

    refused = _refusal_of(step)
    asyncio.run(_run_kept(kept))

    assert (refused.__cause__, ran) == (None, [])
    assert str(refused) == _closed_text(type(step).__name__)


class _PassesCallsOn:
    """The whole coroutine protocol, each call passed on to a coroutine."""

    def __init__(self, coroutine: Coroutine[Any, Any, None]) -> None:
        self._coroutine = coroutine

    def __await__(self) -> Any:
        return self._coroutine.__await__()

    def send(self, value: object) -> object:
        return self._coroutine.send(value)

    def throw(self, *args: Any) -> object:
        return self._coroutine.throw(*args)

    def close(self) -> None:
        self._coroutine.close()


def test_a_coroutine_protocol_wrapper_is_refused_and_ended() -> None:
    ran: list[str] = []
    kept = _coroutine_that_records(ran)

    refused = _refusal_of(_PassesCallsOn(kept))
    asyncio.run(_run_kept(kept))

    assert (refused.__cause__, ran) == (None, [])
    assert str(refused) == _closed_text("_PassesCallsOn")


class _AwaitOnly:
    """An awaitable with only ``__await__``: nothing here can step it."""

    def __init__(self, coroutine: Coroutine[Any, Any, None]) -> None:
        self._coroutine = coroutine

    def __await__(self) -> Any:
        return self._coroutine.__await__()


def test_an_awaitable_with_only_await_is_refused_without_being_ended() -> None:
    """The gate cannot end it, so it refuses it with no cause, and the body
    runs if the caller awaits it later: the limit the refusal names."""
    ran: list[str] = []
    wrapper = _AwaitOnly(_coroutine_that_records(ran))

    refused = _refusal_of(wrapper)
    asyncio.run(_run_kept(wrapper))

    assert (refused.__cause__, ran) == (None, ["ran"])
    assert str(refused) == _may_still_run_text("_AwaitOnly")


async def _catches_exit_and_yields(ran: list[str]) -> AsyncIterator[None]:
    try:
        yield
    except GeneratorExit:
        ran.append("caught")
    yield
    ran.append("ran on")


def test_an_asend_whose_async_generator_yields_on_is_refused_and_runs_on() -> None:
    """``GeneratorExit`` thrown through ``asend()`` lands in the async
    generator, which catches it and yields again: the step ends, the async
    generator does not, and draining it later runs the rest."""
    ran: list[str] = []
    stream = _started(_catches_exit_and_yields(ran))

    refused = _refusal_of(stream.asend(None))  # type: ignore[attr-defined]
    inside = list(ran)
    asyncio.run(_drain(stream))

    assert (refused.__cause__, inside, ran) == (None, ["caught"], ["caught", "ran on"])
    assert str(refused) == _may_still_run_text("async_generator_asend")


async def _catches_exit_and_returns() -> AsyncIterator[None]:
    with contextlib.suppress(GeneratorExit):
        yield


def test_an_asend_whose_async_generator_returns_on_exit_is_refused_as_ended() -> None:
    """The step raises ``StopAsyncIteration``: the async generator ended, so
    there is no cause and the text is the closed one."""
    stream = _started(_catches_exit_and_returns())

    refused = _refusal_of(stream.asend(None))  # type: ignore[attr-defined]

    assert (refused.__cause__, _frame_of(stream)) == (None, None)
    assert str(refused) == _closed_text("async_generator_asend")


async def _returns_on_exit(ran: list[str]) -> None:
    try:
        await _pause()
    except GeneratorExit:
        ran.append("returned")


def test_an_await_step_of_a_coroutine_that_swallows_exit_is_refused() -> None:
    """The step ends in ``StopIteration``, which a step also raises while
    what it drives runs on. The gate reads the coroutine it drives, which
    ended."""
    ran: list[str] = []
    kept = _started_coroutine(_returns_on_exit(ran))

    refused = _refusal_of(kept.__await__())

    assert (refused.__cause__, kept.cr_frame, ran) == (None, None, ["returned"])  # type: ignore[attr-defined]
    assert str(refused) == _closed_text("coroutine_wrapper")


class _ReturnsOnExit(_NoNativeFrame):
    def throw(self, *args: Any) -> None:
        raise StopIteration


def test_an_object_that_is_not_native_and_returns_on_exit_is_said_to_be_uncertain() -> None:
    """``StopIteration`` alone does not say the object ended, and there is no
    native object to read, so the gate cannot tell."""
    refused = _refusal_of(_ReturnsOnExit([]))

    assert (refused.__cause__, str(refused)) == (None, _may_still_run_text("_ReturnsOnExit"))


async def _stream_that_awaits(stops_in_cleanup: int) -> AsyncIterator[None]:
    try:
        await _pause()
        yield
    finally:
        for _ in range(stops_in_cleanup):
            await _pause()


async def _stream_that_refuses_to_end() -> AsyncIterator[None]:
    while True:
        with contextlib.suppress(GeneratorExit):
            yield


def _stepped_once(step: Any) -> Any:
    with contextlib.suppress(StopIteration):
        step.send(None)
    return step


@pytest.mark.parametrize(
    ("make", "step_of", "ends"),
    [
        (lambda: _started(_suspends_in_async_cleanup(0)), lambda s: s.aclose(), True),
        (lambda: _started(_suspends_in_async_cleanup(2)), lambda s: s.aclose(), True),
        (lambda: _started(_suspends_in_async_cleanup(2)), lambda s: _stepped_once(s.aclose()), True),
        (lambda: _suspends_in_async_cleanup(0), lambda s: s.aclose(), True),
        (lambda: _started(_stream_that_refuses_to_end()), lambda s: s.aclose(), False),
        (lambda: _started(_suspends_in_async_cleanup(0)), lambda s: s.athrow(GeneratorExit), True),
        (lambda: _started(_stream_that_refuses_to_end()), lambda s: s.athrow(GeneratorExit), False),
        (lambda: _started(_suspends_in_async_cleanup(0)), lambda s: s.asend(None), True),
        (lambda: _started(_stream_that_refuses_to_end()), lambda s: s.asend(None), False),
        (lambda: _started(_suspends_in_async_cleanup(0)), lambda s: anext(s, None), True),
    ],
    ids=[
        "aclose",
        "aclose-that-stops",
        "aclose-already-stepped",
        "aclose-never-started",
        "aclose-refused",
        "athrow",
        "athrow-refused",
        "asend",
        "asend-refused",
        "anext-default",
    ],
)
def test_a_returned_step_is_judged_by_the_async_generator_it_drives(
    make: Callable[[], Any], step_of: Callable[[Any], Any], ends: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``aclose()``, ``athrow()``, ``asend()`` and ``anext()`` end one step at
    a time, and how a step ends does not say whether its async generator
    did. The gate reads the async generator."""
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)
    stream = make()
    step = step_of(stream)

    text = str(_refusal_of(step))

    assert (_frame_of(stream) is None) == ends
    assert text == (_closed_text if ends else _may_still_run_text)(type(step).__name__)
    del stream, step
    gc.collect()  # its last report comes while the hook above is in place


async def _iterates(stream: AsyncIterator[object]) -> None:
    async for _ in stream:
        pass  # pragma: no cover - the stream never yields


class _HandsOnItsStep:
    """An awaitable whose ``__await__`` is another coroutine's own."""

    def __init__(self, coroutine: Coroutine[Any, Any, None]) -> None:
        self._coroutine = coroutine

    def __await__(self) -> Any:
        return self._coroutine.__await__()


@pytest.mark.parametrize(
    ("make", "awaiting"),
    [
        (lambda: _stream_that_awaits(0), _iterates),
        (lambda: _stream_that_awaits(1), _iterates),
        (lambda: _started(_suspends_in_async_cleanup(1)), lambda s: _awaits(s.aclose())),
        (lambda: _stream_that_awaits(0), lambda s: _awaits(anext(s, None))),
        (lambda: _stream_that_awaits(1), lambda s: _awaits(anext(s, None))),
        (lambda: _inner_that_ignores_exit([]), lambda c: _awaits(_HandsOnItsStep(c))),
    ],
    ids=["async-for", "async-for-that-stops", "aclose", "anext", "anext-that-stops", "coroutine-await"],
)
def test_an_object_kept_behind_a_step_makes_the_refusal_say_whether_it_ended(
    make: Callable[[], Any], awaiting: Callable[[Any], Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """An ``async for``, ``await stream.aclose()`` and a class that hands on
    a coroutine's own ``__await__()`` all wait on a step, not on the object
    itself. Python 3.13 ends some of these that 3.11 and 3.12 leave
    suspended, so the text is compared with the kept object's frame."""
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)
    kept = make()

    text = str(_refusal_of(_started_coroutine(awaiting(kept))))

    ended = _frame_of(kept) is None
    assert text == (_closed_text if ended else _may_still_run_text)("coroutine")
    assert not (ended and sys.version_info < (3, 13))
    del kept
    gc.collect()  # its last report comes while the hook above is in place


@pytest.mark.parametrize("step_of", [lambda s, value: s.asend(value), anext], ids=["asend", "anext"])
def test_a_step_that_could_drive_either_of_two_objects_is_said_to_be_uncertain(
    step_of: Callable[[Any, Any], Any],
) -> None:
    """The value sent, or the default, can be a coroutine itself. Python does
    not say which of the two a step drives, so the gate cannot either."""
    value = _coroutine_that_records([])
    step = step_of(_started(_suspends_in_async_cleanup(0)), value)

    refused = _refusal_of(step)
    value.close()

    assert str(refused) == _may_still_run_text(type(step).__name__)


class _CountsUp:
    """An async iterator with no native object behind its ``__anext__()``."""

    def __aiter__(self) -> Any:  # pragma: no cover - only anext() is called
        return self

    def __anext__(self) -> Any:
        return _EndsOnExit()


class _EndsOnExit:
    def __await__(self) -> Any:
        return self

    def __iter__(self) -> Any:  # pragma: no cover - await takes the iterator itself
        return self

    def __next__(self) -> None:  # pragma: no cover - never stepped
        return None

    def throw(self, *args: Any) -> None:
        raise GeneratorExit

    def close(self) -> None:
        return None


class _IgnoresExit(_EndsOnExit):
    def throw(self, *args: Any) -> None:
        return None


class _FinishesOnExit(_EndsOnExit):
    """Its iterator has no more items, so ``anext()`` hands over the default."""

    def throw(self, *args: Any) -> None:
        raise StopAsyncIteration


@pytest.mark.parametrize(
    ("awaited", "text_of"),
    [
        (_EndsOnExit, _closed_text),
        (_IgnoresExit, _may_still_run_text),
        (_FinishesOnExit, _may_still_run_text),
    ],
)
def test_an_anext_over_an_iterator_that_is_not_native_is_judged_by_how_it_ended(
    awaited: Callable[[], object], text_of: Callable[[str], str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Python's own ``anext()`` step has no frame, and here nothing behind it
    has one either, so only a step that let the ``GeneratorExit`` through is
    known to have ended."""
    monkeypatch.setattr(_CountsUp, "__anext__", lambda self: awaited())
    step = anext(_CountsUp(), None)

    assert str(_refusal_of(step)) == text_of(type(step).__name__)


_STEP_TYPE_NAMES = ["async_generator_asend", "async_generator_athrow", "anext_awaitable", "coroutine_wrapper"]


def _step_of_type(name: str) -> tuple[Any, Any]:
    """A step of the native type ``name``, with the one object it drives."""
    if name == "coroutine_wrapper":
        coroutine = _coroutine_that_records([])
        return coroutine.__await__(), coroutine
    stream: Any = _suspends_in_async_cleanup(0)
    steps = {
        "async_generator_asend": lambda: stream.asend(None),
        "async_generator_athrow": stream.aclose,
        "anext_awaitable": lambda: anext(stream, None),
    }
    return steps[name](), stream


@pytest.mark.parametrize("name", _STEP_TYPE_NAMES)
def test_python_shows_the_one_object_each_native_step_drives(name: str) -> None:
    """What the gate relies on for a step has no public attribute. A Python
    version that hides it fails here."""
    step, driven = _step_of_type(name)

    assert type(step).__name__ == name
    assert list(_suspended_chain(step)) == [driven]
    step.close()


@pytest.mark.parametrize("name", _STEP_TYPE_NAMES)
def test_a_step_that_shows_nothing_it_drives_is_said_to_be_uncertain(
    name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only ``anext()`` can drive an object that is not native; for any other
    step, finding nothing means this Python version hides it."""
    step, _ = _step_of_type(name)
    monkeypatch.setattr(gc, "get_referents", lambda *objects: [])

    assert list(_suspended_chain(step)) == ([] if name == "anext_awaitable" else [None])
    step.close()


def test_finding_the_step_types_leaves_a_running_loops_hooks_and_the_log_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The module finds the types when it is imported, which can be inside a
    running event loop: its hooks must see nothing of that, and nothing
    unawaited may be reported."""
    seen: list[object] = []
    reported: list[object] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: reported.append(report.exc_value))
    hooks = sys.get_asyncgen_hooks()
    sys.set_asyncgen_hooks(firstiter=seen.append, finalizer=seen.append)
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            found = _native_step_types()
            gc.collect()
        after = tuple(sys.get_asyncgen_hooks())
    finally:
        sys.set_asyncgen_hooks(*hooks)

    assert (seen, reported, after) == ([], [], (seen.append, seen.append))
    assert {step.__name__ for step in found} == set(_STEP_TYPE_NAMES)


def test_a_stream_the_object_iterated_ends_inside_the_gate_with_no_loop() -> None:
    """Python 3.13 ends the async generator with the object that iterated it.
    Before that it ends when its last reference goes. The gate holds none, so
    that is inside the close as well. The gate does not see it end, and with
    a loop it might not have, so the text says that it may still run."""
    ran: list[str] = []

    async def stream() -> AsyncIterator[None]:
        try:
            await _pause()
            yield
        finally:
            ran.append("stream cleanup")

    refused = _refusal_of(_started_coroutine(_iterates(stream())))

    assert ran == ["stream cleanup"]
    assert str(refused) == _may_still_run_text("coroutine")


def test_streams_that_wait_for_one_another_are_each_read_once_after_a_delivery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each stream is followed to the last one it waits for. Followed again
    from every stream, a hundred of them would take most of a second."""
    read: list[object] = []
    frame_of = lazy_effect_module._frame_of
    monkeypatch.setattr(lazy_effect_module, "_frame_of", lambda step: read.append(None) or frame_of(step))
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)
    streams: list[Any] = []

    async def stream(depth: int) -> AsyncIterator[None]:
        if depth:
            streams.append(stream(depth - 1))
            async for _ in streams[-1]:
                yield  # pragma: no cover - never reached
        await _pause()
        yield  # pragma: no cover - never reached

    async def body() -> None:
        streams.append(stream(50))
        try:
            async for _ in streams[0]:
                pass  # pragma: no cover - never reached
        finally:
            await _suspends_in_cleanup(5)

    _refusal_of(_started_coroutine(body()))
    streams.clear()

    assert len(read) < 3000


def test_a_stored_coroutine_a_streams_cleanup_awaits_makes_the_refusal_say_so(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Before Python 3.13 the stream's cleanup starts only as Python drops
    the stream, with no second exit for what it awaited. On 3.13 that one
    ended, but the stream had not when Python dropped it."""
    ran: list[str] = []
    closing = _coroutine_that_cleans_up_once(ran)
    client = types.SimpleNamespace(closing=closing)
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    async def stream() -> AsyncIterator[None]:
        try:
            await _pause()
            yield
        finally:
            await client.closing

    refused = _refusal_of(_started_coroutine(_iterates(stream())))
    ended = closing.cr_frame is None  # type: ignore[attr-defined]
    gc.collect()
    closing.close()

    assert (ended, ran) == (sys.version_info >= (3, 13), ["inner cleanup"])
    assert str(refused) == _may_still_run_text("coroutine")


def test_what_a_streams_cleanup_was_awaiting_can_end_at_a_collection(monkeypatch: pytest.MonkeyPatch) -> None:
    """Before Python 3.13 the stream goes in the middle of its cleanup, and
    the exit it was handling keeps its frame in a reference cycle, so what
    it was awaiting waits for a garbage collection."""
    ran: list[str] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    async def stream() -> AsyncIterator[None]:
        try:
            await _pause()
            yield
        finally:
            await _coroutine_that_cleans_up_once(ran)

    gc.disable()
    try:
        refused = _refusal_of(_started_coroutine(_iterates(stream())))
        inside = list(ran)
        gc.collect()
    finally:
        gc.enable()

    assert (inside, ran) == (["inner cleanup"] if sys.version_info >= (3, 13) else [], ["inner cleanup"])
    assert str(refused) == _may_still_run_text("coroutine")


def test_the_walk_over_what_an_object_awaits_ends_when_it_comes_back_to_one() -> None:
    """``anext()``'s step shows its default, not the iterator it drives when
    that one is not native, and the default can be the awaiting coroutine."""
    lazy: list[Any] = []

    async def body() -> None:
        await anext(_CountsUp(), lazy[0])

    lazy.append(body())
    _started_coroutine(lazy[0])
    assert list(itertools.islice(_suspended_chain(lazy[0]), 9)) == [lazy[0], None]  # before a gate that would never end
    refused = _refusal_of(lazy.pop())

    assert str(refused) == _may_still_run_text("coroutine")


@pytest.mark.parametrize("stops_in_cleanup", [0, 1])
def test_a_stream_the_loop_closes_after_the_refusal_is_said_to_be_possibly_running(
    stops_in_cleanup: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An event loop takes over an async generator nothing refers to any
    more. On Python 3.11, when ``main()`` returns right after the refusal,
    ``asyncio.run()`` then ends it, so its cleanup runs after the caller has
    settled. Python 3.13 can end it inside the close, but does not say so."""
    ran: list[str] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    async def stream() -> AsyncIterator[None]:
        try:
            await asyncio.get_running_loop().create_future()
            yield
        finally:
            for _ in range(stops_in_cleanup):
                await asyncio.sleep(0)
            ran.append("sent")

    async def main() -> tuple[str, list[str]]:
        asyncio.get_running_loop().set_exception_handler(lambda loop, context: None)
        text = str(_refusal_of(_started_coroutine(_iterates(stream()))))
        return text, list(ran)

    text, inside = asyncio.run(main())

    ended_inside = sys.version_info >= (3, 13) and stops_in_cleanup == 0
    assert (text, inside) == (_may_still_run_text("coroutine"), ["sent"] if ended_inside else [])
    if sys.version_info < (3, 12) and stops_in_cleanup == 0:
        assert ran == ["sent"]


async def _closes_its_stream(stream: Any) -> None:
    await stream.aclose()


async def _leaves_a_session_that_waits(ran: list[str]) -> None:
    @contextlib.asynccontextmanager
    async def session() -> AsyncIterator[None]:
        try:
            yield
        finally:
            await _ends_after_a_pause(ran)

    async with session():
        pass


async def _ends_after_a_pause(ran: list[str]) -> None:
    try:
        await _pause()
    finally:
        ran.append("closed")


async def _yields_then_ends_after_a_pause(ran: list[str]) -> AsyncIterator[None]:
    try:
        yield
    finally:
        await _ends_after_a_pause(ran)


@pytest.mark.parametrize(
    "body",
    [
        _leaves_a_session_that_waits,
        lambda ran: _closes_its_stream(_started(_yields_then_ends_after_a_pause(ran))),
    ],
    ids=["async-with", "aclose"],
)
def test_an_async_generator_that_ended_as_it_was_closed_is_said_to_be_possibly_running(
    body: Callable[[list[str]], Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The gate asks the generator once the close is over, and it is gone by
    then. A loop could have taken it over, so the text does not say closed."""
    ran: list[str] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda report: None)

    refused = _refusal_of(_started_coroutine(body(ran)))

    assert (str(refused), ran) == (_may_still_run_text("coroutine"), ["closed"])


class _CoroutineSpoof:
    """Claims to be a native coroutine with no frame, and ignores every exit."""

    cr_frame = None

    @property  # type: ignore[misc]
    def __class__(self) -> type:  # type: ignore[override]
        return types.CoroutineType

    def __await__(self) -> Any:  # pragma: no cover - never awaited
        yield

    def send(self, value: object) -> None:  # pragma: no cover - never sent
        return None

    exits = 0

    def throw(self, *args: Any) -> None:
        self.exits += 1

    def close(self) -> None:  # pragma: no cover - never closed
        return None


def test_an_object_that_claims_to_be_a_coroutine_is_judged_by_its_own_type() -> None:
    """A look-alike's frame attribute proves nothing; it ignores every
    ``GeneratorExit``, so the gate stops at its bound. With no native object
    to read, it cannot see whether one makes progress."""
    spoof = _CoroutineSpoof()

    refused = _refusal_of(spoof)

    assert spoof.exits == 8
    assert type(refused.__cause__) is RuntimeError
    assert str(refused.__cause__) == "_CoroutineSpoof ignored GeneratorExit"
    assert str(refused) == _may_still_run_text("_CoroutineSpoof")


def _scheduled_work() -> dict[str, Callable[[asyncio.AbstractEventLoop], object]]:
    return {
        "future": lambda loop: loop.create_future(),
        "task": lambda loop: loop.create_task(asyncio.sleep(0)),
        "wrapped-future": lambda loop: asyncio.wrap_future(concurrent.futures.Future(), loop=loop),
        "concurrent-future": lambda loop: concurrent.futures.Future(),
        "mock": lambda loop: MagicMock(),
    }


@pytest.mark.parametrize("shape", list(_scheduled_work()))
def test_a_future_a_task_or_a_plain_value_is_not_refused(shape: str) -> None:
    """A future or a task already carries work on its way, and a value
    that is not awaitable is not lazy: the gate returns the record."""
    loop = asyncio.new_event_loop()
    try:
        returned = _scheduled_work()[shape](loop)
        stub = _KeyedStub([(b"c", 5, 7), (b"c", 5, 7)])

        record = gate(stub, "p", decide=lambda d: "send", effect=lambda d: returned, **_KEYS)

        assert (type(record), record.state, len(stub.begins)) == (EffectRecord, "unknown", 1)
        if isinstance(returned, asyncio.Task):
            loop.run_until_complete(returned)
    finally:
        loop.close()


class _FlaggedAsAFuture:
    """An awaitable whose class declares the flag ``asyncio.isfuture`` reads."""

    _asyncio_future_blocking: bool | None = False

    def __await__(self) -> Any:  # pragma: no cover - never awaited
        yield


class _FlaggedAsNoFuture(_FlaggedAsAFuture):
    """``None`` in that flag is how a class says it is not a future."""

    _asyncio_future_blocking = None


class _FlaggedOnTheInstance:
    """Only the class counts, so that a mock is not taken for a future."""

    def __init__(self) -> None:
        self._asyncio_future_blocking = False

    def __await__(self) -> Any:  # pragma: no cover - never awaited
        yield


@pytest.mark.parametrize(
    ("make", "is_future"),
    [(_FlaggedAsAFuture, True), (_FlaggedAsNoFuture, False), (_FlaggedOnTheInstance, False)],
    ids=["false", "none", "on-the-instance"],
)
def test_the_gate_and_asyncio_agree_on_what_a_future_is(make: Callable[[], object], is_future: bool) -> None:
    """The gate reads the flag without importing ``asyncio``: what
    ``asyncio.isfuture`` accepts is not refused, and any other awaitable is."""
    returned = make()
    stub = _KeyedStub([(b"c", 5, 7), (b"c", 5, 7)])

    assert asyncio.isfuture(returned) == is_future
    if is_future:
        record = gate(stub, "p", decide=lambda d: "send", effect=lambda d: returned, **_KEYS)
        assert (type(record), record.state) == (EffectRecord, "unknown")
    else:
        assert str(_refusal_of(returned)) == _may_still_run_text(type(returned).__name__)


@pytest.mark.parametrize(
    ("make", "start", "cause", "kind"),
    [
        (_cleanup_raises, _started, ValueError, "async_generator"),
        (_cleanup_cancelled, _started, asyncio.CancelledError, "async_generator"),
        (_cleanup_cancelled_sync, _started_sync, asyncio.CancelledError, "generator"),
    ],
    ids=["cleanup-raises", "async-cleanup-cancelled", "generator-cleanup-cancelled"],
)
def test_a_lazy_object_whose_cleanup_fails_is_still_refused_with_its_recovery(
    make: Callable[[list[str]], Any], start: Callable[[Any], Any], cause: type, kind: str
) -> None:
    """A started generator whose cleanup raises, or raises ``CancelledError``
    (a ``BaseException``), is still refused with ``TypeError`` and its
    recovery; the cleanup's own error is the cause. Its frame ended, so the
    text is the closed one. The key was begun, so its record stays
    ``unknown``."""
    stub = _KeyedStub([(b"c", 5, 7), (b"c", 5, 7)])
    ran: list[str] = []
    kept: list[object] = []

    def send(decision: str) -> object:
        kept.append(start(make(ran)))
        return kept[0]

    with pytest.raises(TypeError, match="record stays unknown") as refused:
        gate(stub, "p", decide=lambda d: "send", effect=send, **_KEYS)

    assert isinstance(refused.value.__cause__, cause)
    assert (ran, len(stub.begins)) == ([], 1)
    assert str(refused.value) == _closed_text(kind)


async def _cleanup_runs_out() -> None:
    try:
        await _pause()
    finally:
        raise StopAsyncIteration("the cleanup's own")


def _sync_cleanup_runs_out() -> Iterator[None]:
    try:
        yield
    finally:
        raise StopAsyncIteration("the cleanup's own")


@pytest.mark.parametrize(
    ("make", "start"),
    [
        (_cleanup_runs_out, _started_coroutine),
        (_sync_cleanup_runs_out, _started_sync),
        (_cleanup_runs_out, lambda c: _started_coroutine(c).__await__()),
    ],
    ids=["coroutine", "generator", "coroutine-await"],
)
def test_a_cleanup_that_raises_stop_async_iteration_is_refused_with_it_as_the_cause(
    make: Callable[[], Any], start: Callable[[Any], Any]
) -> None:
    """A step such as ``asend()`` raises ``StopAsyncIteration`` when its async
    generator ends. From a coroutine, its own step or a generator it is the
    cleanup's own failure, as an ``anext()`` past the end raises, so it is
    the cause."""
    lazy = start(make())
    kind = type(lazy).__name__

    refused = _refusal_of(lazy)

    assert (type(refused.__cause__), str(refused.__cause__)) == (StopAsyncIteration, "the cleanup's own")
    assert str(refused) == _closed_text(kind)


def _sync_cleanup_raises(ran: list[str]) -> Iterator[None]:
    try:
        yield
    finally:
        raise ValueError("cleanup failed")


def test_a_cleanup_failure_is_refused_in_a_program_that_never_imported_asyncio(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The gate looks ``asyncio`` up rather than importing it, so a program
    with no ``asyncio`` still gets the refusal, chained to the cleanup's
    error, and still has no ``asyncio`` after."""
    monkeypatch.setitem(sys.modules, "asyncio", None)

    refused = _refusal_of(_started_sync(_sync_cleanup_raises([])))

    assert (type(refused.__cause__), str(refused)) == (ValueError, _closed_text("generator"))
    assert sys.modules["asyncio"] is None


class _Cancelled(BaseException):
    """A ``BaseException`` that is neither an interrupt nor ``CancelledError``."""


class _TrioCancelled(BaseException):
    """What ``trio.Cancelled`` is: a ``BaseException`` that trio alone makes."""


def _cleanup_cancelled_by_trio() -> Iterator[None]:
    try:
        yield
    finally:
        raise _TrioCancelled


def test_a_trio_cancellation_in_a_cleanup_is_the_cause_of_the_refusal(monkeypatch: pytest.MonkeyPatch) -> None:
    """The gate awaits nothing, so a cancellation raised here comes from the
    cleanup, whichever library raised it. A stand-in module: trio is no
    dependency, and offers no way to make a ``Cancelled``."""
    trio = types.ModuleType("trio")
    trio.Cancelled = _TrioCancelled  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "trio", trio)

    refused = _refusal_of(_started_sync(_cleanup_cancelled_by_trio()))

    assert (type(refused.__cause__), str(refused)) == (_TrioCancelled, _closed_text("generator"))


@pytest.mark.parametrize("trio", [None, types.ModuleType("trio")], ids=["not-imported", "without-the-class"])
def test_an_error_that_only_looks_like_a_trio_cancellation_propagates_as_itself(
    trio: types.ModuleType | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The class is looked up in the ``trio`` the program imported, never
    matched by name and never imported here."""
    monkeypatch.setitem(sys.modules, "trio", trio)
    lazy = _started_sync(_cleanup_cancelled_by_trio())
    stub = _KeyedStub([(b"c", 5, 7), (b"c", 5, 7)])

    with pytest.raises(_TrioCancelled):
        gate(stub, "p", decide=lambda d: "send", effect=lambda d: lazy, **_KEYS)

    assert sys.modules["trio"] is trio


class _ClaimsToBeAnException(BaseException):
    """An interrupt whose ``__class__`` names an ordinary error."""

    __class__ = ValueError  # type: ignore[assignment]


@pytest.mark.parametrize(
    "interrupt",
    [KeyboardInterrupt, lambda: SystemExit(1), _Cancelled, _ClaimsToBeAnException],
    ids=["keyboard-interrupt", "system-exit", "other-base-exception", "claims-to-be-an-exception"],
)
def test_an_interrupt_in_a_returned_generators_cleanup_propagates_as_itself(
    interrupt: Callable[[], BaseException],
) -> None:
    """Only the cleanup's own failures, an ``Exception`` or a
    ``CancelledError``, become the refusal's cause: any other
    ``BaseException`` raised while closing what the effect returned reaches
    the caller as itself."""
    stub = _KeyedStub([(b"c", 5, 7), (b"c", 5, 7)])
    kept: list[object] = []
    raised = interrupt()

    async def interrupted() -> AsyncIterator[None]:
        try:
            yield
        finally:
            raise raised

    def send(decision: str) -> object:
        kept.append(_started(interrupted()))
        return kept[0]

    with pytest.raises(BaseException) as propagated:
        gate(stub, "p", decide=lambda d: "send", effect=send, **_KEYS)

    assert (propagated.value, len(stub.begins)) == (raised, 1)


def test_a_keyed_effect_that_returns_a_coroutine_or_generator_raises_type_error(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A plain function that returns a coroutine or a generator is called
    after the begin, and the gate drops its value, so what it returned would
    never run. It is closed, so it cannot run later and warns of nothing,
    and the record stays ``unknown``: the call itself may have done work."""
    shapes: dict[str, Callable[[str], object]] = {
        "coroutine": lambda decision: _send_async(decision),
        "generator": lambda decision: _send_generator(decision),
        "async-generator": lambda decision: _send_async_generator(decision),
    }
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        gc.collect()  # so no earlier test's garbage can warn inside the window
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            for name, effect in shapes.items():
                key = f"{_KEY}-{name}"
                with pytest.raises(TypeError):
                    gate(vol, REL, decide=lambda d: "send", effect=effect, idempotency_key=key, payload_digest=_PAYLOAD)
                assert vol.get_effect_record(key).state == "unknown", name  # type: ignore[union-attr]
            gc.collect()

        assert [str(w.message) for w in caught if "never awaited" in str(w.message)] == []
    finally:
        stop_coordinator(tmp_path)


def test_a_keyless_effect_still_returns_its_coroutine() -> None:
    """Without a key the gate returns what ``effect`` returned, as before."""
    returned = gate(_StubVolume([(b"c", 5, 7), (b"c", 5, 7)]), "p", decide=lambda d: "send", effect=_send_async)

    assert inspect.iscoroutine(returned)
    returned.close()


def _serve_naming_a_reconciler(root: Path) -> CoordinatorHTTPServer:
    """A strict coordinator for ``data/**`` serving in this process, started
    with ``.coherence/effect-reconciler.json`` naming :data:`_RECONCILER`."""
    coherence = root / ".coherence"
    coherence.mkdir(mode=0o700)
    for name in ("tracked.yaml", "strict_mode.yaml"):
        (coherence / name).write_text("- data/**\n")
    (coherence / "effect-reconciler.json").write_text(json.dumps({"format": 1, "reconciler": _RECONCILER}))
    server = CoordinatorHTTPServer(root, port=0, instance_id="keyed-gate-reconciler")
    server.serve_in_thread()
    write_coordinator_pid_file(coherence, server.port, pid=os.getpid())
    return server


def test_a_keyed_gates_record_is_settled_only_by_the_named_reconciler(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """The record's owner is the volume's session, but while the coordinator
    names a reconciler only it settles: the caller's own settle is refused and
    the key stays unknown. The reconciler's settle of a killed worker's key is
    proved end to end in ``tests/test_claude_code_e2e.py``."""
    _seed(tmp_path)
    server = _serve_naming_a_reconciler(tmp_path)
    vol = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
    try:
        vol.write(REL, b"config-v1")
        record = gate(vol, REL, decide=lambda d: "send", effect=lambda x: x, **_KEYS)

        outcome = vol.effect_settle(record.key, settled_as="rejected", evidence_digest=_EVIDENCE)

        assert type(outcome) is EffectSettleRefused
        assert (outcome.reason, outcome.record.state) == (EFFECT_RECONCILER_ONLY_REASON, "unknown")  # type: ignore[union-attr]
    finally:
        vol.close()
        server.shutdown()


# --- gate() with idempotency_key=: the hold --------------------------------------

_TASK = "task.txt"


def _coordinator_of(root: Path) -> CoordinatorHTTPServer:
    return lifecycle._SPAWNED_REGISTRY[str(root.resolve())].coordinator


def _reclaim_every_grant(root: Path) -> None:
    """A sweep reclaims the stalled grant this volume holds, as a far-future
    tick makes it, so the version stays and the ownership generation moves."""
    reclaimed = _coordinator_of(root).service.enforce_stable_grant_timeouts(
        current_tick=int(time.time()) + 999_999,
        heartbeat_timeout_ticks=1,
        max_hold_ticks=999_999_999,
    )
    assert reclaimed == 1, "control: the sweep reclaimed this volume's grant"


@pytest.fixture
def remote_warn(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> Iterable[tuple[CoherentVolume, object]]:
    """A volume on a remote coordinator that tracks :data:`_TASK` without
    strict mode, holding it at v1; with the coordinator's endpoint."""
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    coord_root, root_w = tmp_path / "coord", tmp_path / "w"
    coord_root.mkdir()
    root_w.mkdir()
    lifecycle.ensure_coordinator(coord_root, config=fast_cfg)
    try:
        endpoint = resolve_endpoint(coord_root)
        _cc_post(endpoint, "/policy/track", {"paths": [_TASK]})
        vol = CoherentVolume(
            root_w,
            on_error="strict",
            on_stale_write="allow",
            remote_endpoint=resolve_remote_endpoint("127.0.0.1", endpoint.port, endpoint.bearer),
        )
        (root_w / _TASK).write_bytes(b"task-v1")
        vol.write(_TASK, b"task-v1")
        yield vol, endpoint
    finally:
        stop_coordinator(coord_root)


def _held_keyed(vol: CoherentVolume, path: str, decide: Callable[[bytes], object]) -> StaleView:
    """The ``StaleView`` a keyed gate of ``path`` raises; its effect never runs."""
    fired: list[object] = []
    with pytest.raises(StaleView) as raised:
        gate(vol, path, decide=decide, effect=fired.append, **_KEYS)
    assert fired == []
    return raised.value


def _held_stub(stub: _KeyedStub) -> StaleView:
    """The ``StaleView`` a keyed gate of the stub raises; its effect never runs."""
    fired: list[object] = []
    with pytest.raises(StaleView) as raised:
        gate(stub, "p", decide=lambda d: "send", effect=fired.append, **_KEYS)
    assert fired == []
    return raised.value


def test_a_keyed_hold_on_a_forward_version_leaves_the_key_fresh_and_its_message_unchanged(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A peer commits inside ``decide``: the begin finds the basis stale and
    stores nothing, so the key is fresh, the message is the HOLD's without a
    key, and the same key admits once the caller reacquires and re-decides."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        peer = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
        begins = _spy_begins(monkeypatch, vol)

        exc = _held_keyed(vol, REL, lambda d: peer.write(REL, b"config-v2-peer"))

        assert (exc.hold_cause, exc.key_state) == (HOLD_VERSION_MOVED, KEY_STATE_FRESH)
        assert exc.begin_outcome.reason == EFFECT_BASIS_STALE_REASON  # type: ignore[attr-defined]
        assert len(begins) == 1
        assert vol.get_effect_record(_KEY) is None
        assert str(exc) == (
            f"effect held: {REL} moved to v{exc.current_version} since it was read at "
            f"v{exc.expected_version}; effect not fired (reacquire and re-decide)"
        )
        vol.reacquire(REL)
        record = gate(vol, REL, decide=lambda d: "send", effect=lambda x: x, **_KEYS)
        assert record.state == "unknown"
    finally:
        stop_coordinator(tmp_path)


def test_a_keyed_hold_on_a_reclaimed_grant_leaves_the_key_fresh(
    tmp_path: Path, remote_warn: tuple[CoherentVolume, object]
) -> None:
    """A sweep reclaims this holder's grant inside ``decide``: the version
    stays, the ownership generation moves forward, and the begin finds the
    basis stale and stores nothing."""
    vol, _endpoint = remote_warn

    exc = _held_keyed(vol, _TASK, lambda d: _reclaim_every_grant(tmp_path / "coord"))

    assert (exc.hold_cause, exc.key_state) == (HOLD_GRANT_RECLAIMED, KEY_STATE_FRESH)
    assert exc.begin_outcome.reason == EFFECT_BASIS_STALE_REASON  # type: ignore[attr-defined]
    assert vol.get_effect_record(_KEY) is None


def _assert_not_checked(exc: StaleView, begins: list, vol: CoherentVolume) -> None:
    assert (exc.key_state, exc.begin_outcome, begins) == (KEY_STATE_NOT_CHECKED, None, [])
    assert vol.get_effect_record(_KEY) is None


def test_a_keyed_hold_on_a_preempted_grant_sends_no_begin(
    remote_warn: tuple[CoherentVolume, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Neither comparand moved, so a begin would find the basis unchanged and
    admit the key under a HOLD: none is sent."""
    vol, endpoint = remote_warn
    begins = _spy_begins(monkeypatch, vol)

    def decide(data: bytes) -> None:
        answer = _cc_post(endpoint, "/hooks/pre-edit", {"session_id": str(uuid4()), "path": _TASK})
        assert answer.get("ok") is True, f"control: the peer acquired: {answer}"

    exc = _held_keyed(vol, _TASK, decide)

    assert exc.hold_cause == HOLD_GRANT_PREEMPTED
    _assert_not_checked(exc, begins, vol)


def test_a_keyed_hold_on_unconfirmable_bytes_sends_no_begin(
    tmp_path: Path, remote_warn: tuple[CoherentVolume, object], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A peer superseded the bytes on this volume's disk, so no ownership
    generation is confirmed and no begin is sent."""
    vol, endpoint = remote_warn
    peer_root = tmp_path / "p"
    peer_root.mkdir()
    (peer_root / _TASK).write_bytes(b"task-v1")
    peer = CoherentVolume(
        peer_root,
        on_error="strict",
        on_stale_write="allow",
        remote_endpoint=resolve_remote_endpoint("127.0.0.1", endpoint.port, endpoint.bearer),  # type: ignore[attr-defined]
    )
    peer.write(_TASK, b"task-v2")
    begins = _spy_begins(monkeypatch, vol)

    exc = _held_keyed(vol, _TASK, lambda d: "send")

    assert exc.hold_cause == HOLD_GENERATION_UNCONFIRMED
    _assert_not_checked(exc, begins, vol)


def test_a_keyed_hold_on_a_strict_deny_sends_no_begin(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On a strict volume a sweep reclaim reaches the re-read as a deny with
    no generation: no begin is sent."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        begins = _spy_begins(monkeypatch, vol)

        exc = _held_keyed(vol, REL, lambda d: _reclaim_every_grant(tmp_path))

        assert exc.hold_cause == HOLD_READ_DENIED
        _assert_not_checked(exc, begins, vol)
    finally:
        stop_coordinator(tmp_path)


def _split_reader(tmp_path: Path, fast_cfg: LifecycleConfig) -> CoherentVolume:
    """A volume that raises on a stale read, over :data:`REL` seeded on disk
    and not yet read, so its first read holds the file by a read alone."""
    _seed(tmp_path)
    (tmp_path / REL).write_bytes(b"config-v1")
    return CoherentVolume(
        tmp_path, managed=("data/**",), on_error="strict", on_stale_read="raise", config=fast_cfg
    )


def test_a_keyed_hold_on_a_split_pair_sends_no_begin(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A reader holds the file by a read, and the file is changed outside the
    coordinator inside ``decide``; the fence's re-read finds it not on disk
    as recorded. The HOLD is this gate's own, so it says the key was not
    checked."""
    vol = _split_reader(tmp_path, fast_cfg)
    try:
        begins = _spy_begins(monkeypatch, vol)

        def decide(data: bytes) -> None:
            assert vol.last_read_registration is not None, "control: the capture had one"
            (tmp_path / REL).write_bytes(b"edited-outside-the-coordinator")

        exc = _held_keyed(vol, REL, decide)

        assert exc.hold_cause == HOLD_SPLIT_PAIR
        assert (exc.key_state, exc.begin_outcome, begins) == (KEY_STATE_NOT_CHECKED, None, [])
    finally:
        stop_coordinator(tmp_path)


def test_a_keyed_hold_on_a_vanished_input_sends_no_begin(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        begins = _spy_begins(monkeypatch, vol)

        exc = _held_keyed(vol, REL, lambda d: (tmp_path / REL).unlink())

        assert exc.hold_cause == HOLD_INPUT_VANISHED
        _assert_not_checked(exc, begins, vol)
    finally:
        stop_coordinator(tmp_path)


def test_a_keyed_hold_on_a_backward_version_sends_no_begin(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The re-read reports a version below the one read. The store still
    backs the read, so a begin would admit the key under a HOLD: none is
    sent and no record exists after it."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        real_read = vol.read_with_version_generation

        def one_version_back(path: str | os.PathLike[str], **kwargs: bool) -> tuple[bytes, int, int | None]:
            data, version, generation = real_read(path, **kwargs)
            moved_back = kwargs.get("observe") is False and os.fspath(path) == REL
            return data, version - 1 if moved_back else version, generation

        monkeypatch.setattr(vol, "read_with_version_generation", one_version_back)
        begins = _spy_begins(monkeypatch, vol)

        exc = _held_keyed(vol, REL, lambda d: "send")

        assert exc.hold_cause == HOLD_VERSION_MOVED
        assert exc.current_version == exc.expected_version - 1
        _assert_not_checked(exc, begins, vol)
    finally:
        stop_coordinator(tmp_path)


def test_a_keyed_hold_on_a_read_with_no_registration_sends_no_begin(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The row read had no recorded content, so no registration came back;
    a peer then commits. Without the registration the begin cannot name the
    row read, so none is sent."""
    vol = _keyed_volume(tmp_path, fast_cfg)
    try:
        _first_touch_without_content(tmp_path, _UNCLAIMED)
        peer = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
        begins = _spy_begins(monkeypatch, vol)

        def decide(data: bytes) -> None:
            assert vol.last_read_registration is None, "control: no registration reported"
            peer.write(_UNCLAIMED, b"u2-peer")

        exc = _held_keyed(vol, _UNCLAIMED, decide)

        assert exc.hold_cause == HOLD_VERSION_MOVED
        _assert_not_checked(exc, begins, vol)
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize(
    ("reads", "cause"),
    [
        ([(b"c", 5, 7), (b"c", 5, 6)], HOLD_GRANT_RECLAIMED),  # generation moved back
        ([(b"c", 5, 7), (b"c", 4, 8)], HOLD_VERSION_MOVED),  # version back, generation up
        ([(b"c", 5, 7), (b"c", 0, 7)], HOLD_VERSION_UNCONFIRMED),  # re-read unconfirmed
        ([(b"c", 0, 7), (b"c", 0, 7)], HOLD_VERSION_UNCONFIRMED),  # capture unconfirmed
    ],
)
def test_a_keyed_hold_with_no_forward_move_sends_no_begin(reads: list, cause: str) -> None:
    """Only a forward move is sure to be stale at the store. A version 0
    capture holds as it does without a key and never builds a member."""
    stub = _KeyedStub(reads)

    exc = _held_stub(stub)

    assert (exc.hold_cause, exc.key_state, exc.begin_outcome, stub.begins) == (
        cause,
        KEY_STATE_NOT_CHECKED,
        None,
        [],
    )


def test_a_keyed_hold_that_sends_no_begin_keeps_its_message_bytes() -> None:
    """A HOLD with no begin behind it names its own recovery, the split
    pair's here, byte for byte as without a key."""
    keyed = _KeyedStub([(b"cfg", 5, 7), (b"cfg", 5, 7)])
    keyed.verify_flags = frozenset({"split"})
    with pytest.raises(StaleView) as keyless:
        gate(_SplitOnVerifyStub([(b"cfg", 5, 7), (b"cfg", 5, 7)]), "p", decide=lambda d: "go", effect=lambda x: x)

    exc = _held_stub(keyed)

    assert (exc.hold_cause, exc.key_state) == (HOLD_SPLIT_PAIR, KEY_STATE_NOT_CHECKED)
    assert str(exc) == str(keyless.value)


def test_a_begin_admitted_under_a_hold_still_holds() -> None:
    """A store restored from an older copy can admit a held member's begin.
    The HOLD still wins: the effect does not run, and the admission is the
    answer the caller reads, so it knows this call began the record; the
    key is settled, by the named reconciler when one is named, only once the
    effect's target shows what happened."""
    stub = _KeyedStub([(b"c", 5, 7), (b"c", 6, 7)])

    exc = _held_stub(stub)

    assert exc.key_state == KEY_STATE_RECORDED
    assert type(exc.begin_outcome) is EffectBeginAdmitted
    assert exc.begin_outcome.record.key == _KEY  # type: ignore[attr-defined]
    assert len(stub.begins) == 1


# The words every admission row shares, frozen here rather than read from the
# source, so a change inside them fails each pin below. The store that admitted
# the key may have lost an earlier attempt that fired, so the settle waits on
# the effect's target, as for any unknown key.
_LOOK_AT_THE_TARGET_FIRST = (
    "may have lost an earlier attempt under it, so look for the effect at its "
    "target, whatever key it went under, before any settle: settle confirmed "
    "if it is there and was applied, rejected only if the target shows it did "
    "not happen and cannot still happen (a search or a list that can lag behind "
    "is no proof), and when you cannot tell, leave the key unknown, do "
    "not run the effect, with a key or without one, on this store or another, "
    "and report the key; the named reconciler settles it when one is named, "
    "this volume otherwise"
)
_HELD_AT_V5 = "effect held: p moved to v6 since it was read at v5; effect not fired ("
_HELD_MEMBER_ADMITTED = (
    "this call did not run the effect; a store that admits a held member, such "
    f"as one restored from an older copy, {_LOOK_AT_THE_TARGET_FIRST}; only "
    "after a rejected settle, reacquire, re-decide and use the effect's "
)
_NEXT_RETRY_KEY = "next retry key: its first key plus /2 for the first retry, then /3 in its place"
# A durable store holds no record of this key, so a retry key begun there and
# another worker's first key would both be admitted.
_FIRST_KEY_ELSEWHERE = "first key on a durable store: every admission here is non-durable"


@pytest.mark.parametrize(
    ("durable", "held", "expected"),
    [
        (
            False,
            False,
            "effect not run: p (this call did not run the effect, because the record "
            "would not survive a coordinator restart; a store that admits the key "
            f"{_LOOK_AT_THE_TARGET_FIRST}; only after a rejected settle, re-decide "
            f"and use the effect's {_FIRST_KEY_ELSEWHERE})",
        ),
        (True, True, f"{_HELD_AT_V5}{_HELD_MEMBER_ADMITTED}{_NEXT_RETRY_KEY})"),
        (False, True, f"{_HELD_AT_V5}{_HELD_MEMBER_ADMITTED}{_FIRST_KEY_ELSEWHERE})"),
    ],
    ids=["not-durable", "under-a-hold", "under-a-hold-not-durable"],
)
def test_an_admission_the_effect_did_not_run_under_sends_the_caller_to_the_target_first(
    durable: bool, held: bool, expected: str
) -> None:
    """This call did not run the effect, but the store that admitted the key
    may have lost an earlier attempt that fired, so each message sends the
    caller to the effect's target before any settle, and to another key only
    after a rejected one: the next retry key, or the first key on a durable
    store when this one admitted it without a durable record. Pinned whole,
    so no settle can be added."""
    admitted = EffectBeginAdmitted(_stub_record(_KEY), durable=durable)
    stub = _KeyedStub([(b"c", 5, 7), (b"c", 6 if held else 5, 7)], begin=admitted)

    with pytest.raises(CoherenceError) as raised:
        gate(stub, "p", decide=lambda d: "send", effect=lambda x: x, **_KEYS)

    assert type(raised.value) is (StaleView if held else EffectNotRun)
    assert str(raised.value) == expected
    assert (raised.value.key_state, raised.value.begin_outcome) == (KEY_STATE_RECORDED, admitted)


def test_an_outcome_unknown_refusal_names_who_settles_the_key() -> None:
    """An earlier attempt holds the key, so its session settles it when no
    reconciler is named, never this volume."""
    refused = EffectBeginRefused(EFFECT_OUTCOME_UNKNOWN_REASON, _stub_record(_KEY), ())

    with pytest.raises(EffectNotRun) as raised:
        gate(_KeyedStub([(b"c", 5, 7), (b"c", 5, 7)], begin=refused), "p", decide=lambda d: "send", effect=lambda x: x, **_KEYS)

    assert str(raised.value) == (
        "effect not run: p (an earlier attempt may have run the effect or may be "
        "running it now: do not run it under this key or a new one while the "
        "record is unknown; the named reconciler settles it when one is named, "
        "the session that began it otherwise: confirmed only if it was applied, "
        "rejected only if it did not happen and cannot still happen (a search or "
        "a list that can lag behind is no proof); when you cannot tell, leave the "
        "key unknown and report it; only after a rejected settle, to try the "
        "effect again on this store, re-decide and use the effect's "
        f"{_NEXT_RETRY_KEY})"
    )


def test_a_refusal_on_a_rejected_key_names_the_next_retry_key() -> None:
    """The refusal arrives where the next try starts. A caller sent only to
    the record finds ``rejected`` there and no key to go on with, so two
    workers could each make up one."""
    refused = EffectBeginRefused(EFFECT_KEY_REJECTED_REASON, _stub_record(_KEY), ())

    with pytest.raises(EffectNotRun) as raised:
        gate(_KeyedStub([(b"c", 5, 7), (b"c", 5, 7)], begin=refused), "p", decide=lambda d: "send", effect=lambda x: x, **_KEYS)

    assert str(raised.value) == (
        "effect not run: p (the key is settled rejected and stays spent: to try the "
        f"effect again on this store, re-decide and use the effect's {_NEXT_RETRY_KEY})"
    )


def test_a_refusal_on_another_payload_says_which_key_the_same_effect_takes() -> None:
    """Payload bytes built anew for one effect differ from the recorded ones.
    A caller sent only to the record would take them for another effect, or
    make up a key for the retry."""
    refused = EffectBeginRefused(EFFECT_PAYLOAD_MISMATCH_REASON, _stub_record(_KEY), ())

    with pytest.raises(EffectNotRun) as raised:
        gate(_KeyedStub([(b"c", 5, 7), (b"c", 5, 7)], begin=refused), "p", decide=lambda d: "send", effect=lambda x: x, **_KEYS)

    assert str(raised.value) == (
        "effect not run: p (the key is settled with another payload: read it with "
        "get_effect_record(); other payload bytes alone do not make it another "
        "effect, and only another effect takes a key of its own; for this same "
        "effect, confirmed means that it is done, and after rejected, to try it "
        f"again on this store, re-decide and use the effect's {_NEXT_RETRY_KEY}; when "
        "you cannot tell which it is, do not run the effect, and report the key)"
    )


@pytest.mark.parametrize(
    "failure",
    [
        CommitUnconfirmed("the begin's answer was lost"),
        # Plumbing only: the volume never raises this one from a begin.
        CasIndeterminate(uuid4(), "connection_lost"),
    ],
)
def test_a_begin_that_raises_under_a_hold_still_holds_with_its_cause(failure: CoherenceError) -> None:
    """A lost begin answer leaves the key's state unknown; the HOLD is
    raised, chained to the begin's error."""
    exc = _held_stub(_KeyedStub([(b"c", 5, 7), (b"c", 6, 7)], begin=failure))

    assert (exc.key_state, exc.begin_outcome) == (KEY_STATE_UNKNOWN, None)
    assert exc.__cause__ is failure


def test_a_malformed_registration_under_a_hold_still_holds() -> None:
    """Only a malformed coordinator or a stand-in reports this. The member
    cannot be built, so no begin is sent, and the HOLD is raised with the
    member's error as its cause."""
    stub = _KeyedStub([(b"c", 5, 7), (b"c", 6, 7)], registration="not-a-uuid")

    exc = _held_stub(stub)

    assert (exc.key_state, exc.begin_outcome, stub.begins) == (KEY_STATE_UNKNOWN, None, [])
    assert type(exc.__cause__) is ValueError


def test_a_keyed_hold_answers_by_another_owners_record_without_naming_it(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """Volume A recorded the key. Volume B's keyed gate holds on A's commit,
    and the begin answers by A's record whatever the basis: the key is
    recorded, and the HOLD's text names neither the key nor A."""
    vol_a = _keyed_volume(tmp_path, fast_cfg)
    try:
        vol_b = CoherentVolume(tmp_path, managed=("data/**",), config=fast_cfg)
        record_a = gate(vol_a, REL, decide=lambda d: "send", effect=lambda x: x, **_KEYS)

        exc = _held_keyed(vol_b, REL, lambda d: vol_a.write(REL, b"config-v2"))

        assert (exc.hold_cause, exc.key_state) == (HOLD_VERSION_MOVED, KEY_STATE_RECORDED)
        assert exc.begin_outcome.reason == EFFECT_OUTCOME_UNKNOWN_REASON  # type: ignore[attr-defined]
        assert exc.begin_outcome.record == record_a  # type: ignore[attr-defined]
        leaks = _shows_any(exc, _KEY, record_a.owner)
        assert not leaks
    finally:
        stop_coordinator(tmp_path)


def test_a_stale_view_that_is_not_the_gates_hold_carries_no_key_state(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The capture read's own refusal, and a ``StaleView`` raised inside
    ``decide``, reach the caller as themselves: no begin, no key state."""
    vol = _split_reader(tmp_path, fast_cfg)
    try:
        begins = _spy_begins(monkeypatch, vol)
        from_decide = StaleView("a read inside decide was refused")

        def decide(data: bytes) -> None:
            raise from_decide

        with pytest.raises(StaleView) as raised:
            gate(vol, REL, decide=decide, effect=lambda x: x, **_KEYS)
        assert raised.value is from_decide
        (tmp_path / REL).write_bytes(b"edited-outside-the-coordinator")
        with pytest.raises(StaleView) as refused:
            gate(vol, REL, decide=lambda d: "send", effect=lambda x: x, **_KEYS)

        assert refused.value.hold_cause is None, "control: the capture read refused it"
        assert (from_decide.key_state, refused.value.key_state, begins) == (None, None, [])
    finally:
        stop_coordinator(tmp_path)


def test_a_stale_view_raised_inside_a_keyed_effect_follows_an_admitted_begin() -> None:
    """``effect`` runs under an admitted begin, so a ``StaleView`` it raises,
    say from a write inside it that a peer's commit refused, is not this
    gate's HOLD: it carries no key state, yet the key's record was begun and
    stays ``unknown``."""
    stub = _KeyedStub([(b"c", 5, 7), (b"c", 5, 7)])
    refused = StaleView("a write inside effect was refused")

    def effect(decision: str) -> None:
        raise refused

    with pytest.raises(StaleView) as raised:
        gate(stub, "p", decide=lambda d: "send", effect=effect, **_KEYS)

    assert raised.value is refused
    assert (refused.key_state, refused.begin_outcome, len(stub.begins)) == (None, None, 1)


def _refused(reason: str) -> EffectBeginRefused:
    """The refusal a store sends for ``reason``: a stale basis stores nothing,
    and every other reason answers by the key's record."""
    if reason == EFFECT_BASIS_STALE_REASON:
        stale = EffectBasisMember("p", 5, owner_generation=7, registration=_REGISTRATION)
        return EffectBeginRefused(reason, None, (stale,))
    return EffectBeginRefused(reason, _stub_record(_KEY), ())


_BEGIN_ANSWERS: dict[str, object] = {
    "not-durable": EffectBeginAdmitted(_stub_record(_KEY), durable=False),
    "durable": EffectBeginAdmitted(_stub_record(_KEY), durable=True),
    "raised": CommitUnconfirmed("the begin's answer was lost"),
    **{reason: _refused(reason) for reason in sorted(EFFECT_BEGIN_REFUSAL_REASONS)},
}

# A durable admission on the admit path runs the effect, so it raises nothing.
_KEYED_FAILURES = [
    *(pytest.param(answer, False, id=f"admit-{name}") for name, answer in _BEGIN_ANSWERS.items() if name != "durable"),
    *(pytest.param(answer, True, id=f"hold-{name}") for name, answer in _BEGIN_ANSWERS.items()),
]


@pytest.mark.parametrize(("answer", "held"), _KEYED_FAILURES)
def test_no_keyed_exception_shows_the_key_the_digest_or_the_owner(answer: object, held: bool) -> None:
    """Whatever the begin answers, on the admit path or under a HOLD, the
    message, the repr and the args name only the path and the recovery: the
    key, the digest and the record's owner ride the attributes."""
    stub = _KeyedStub([(b"c", 5, 7), (b"c", 6 if held else 5, 7)], begin=answer)

    with pytest.raises(CoherenceError) as raised:
        gate(stub, "p", decide=lambda d: "send", effect=lambda x: x, **_KEYS)

    exc = raised.value
    assert exc.key_state in KEY_STATES  # type: ignore[attr-defined]
    assert all(type(arg) is str for arg in exc.args)
    assert not _shows_any(exc, _KEY, _PAYLOAD, _STUB_OWNER)
