# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Tests for the coordinator HTTP server (plan Unit 4).

Covers the seven endpoint contracts + auth + Host check + watchdog +
per-invocation warning-template variation.
"""

from __future__ import annotations

import contextlib
import dataclasses
import errno
import hashlib
import json
import logging
import os
import pickle
import sqlite3
import statistics
import sys
import threading
import time
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Optional
from urllib import error as urlerror
from urllib import request as urlrequest

import pytest
import yaml

from ccs.adapters.claude_code import policy as policy_module
from ccs.adapters.claude_code.auth import load_secret
from ccs.adapters.claude_code.coordinator_server import (
    _SHARED_FOREIGN_DENY_LAG_WINDOW_SEC,
    MAX_POLICY_PATHS_PER_REQUEST,
    CoordinatorHTTPServer,
    TrackedReadDecision,
    _is_recent_self_commit_lag,
    caller_principal_identity,
    decide_tracked_read,
    merge_policy_globs,
    session_to_agent_id,
    write_start_policy,
)
from ccs.adapters.claude_code.fs_profile import FoldProfileResult
from ccs.coordinator.service import ReleaseRequest
from ccs.core.basis import EffectBasisMember
from ccs.core.exceptions import (
    COHERENCE_LINK_KIND,
    HOLD_REASONS,
    POLICY_FILE_REFUSED_REASON,
    UNAVAILABLE_REASON,
    CoherenceDirRefused,
    CoherenceError,
    InvariantViolationError,
    PolicyFileRefused,
    StaleReadGeneration,
)
from ccs.core.states import MESIState
from tests.coherence_link_helpers import TARGET_BYTES, plant_link, release_fifo, target_snapshot
from tests.test_effect_records import _effect_row_count

# Test helper: deterministic UUID4-shaped strings for short test labels.
# Sessions now must be UUIDs (A3 validation); tests use this to keep label
# semantics while satisfying the wire-contract validator.
_TEST_SESSION_NS = uuid.UUID("11111111-1111-4111-8111-111111111111")


def _sid(label: str) -> str:
    return str(uuid.uuid5(_TEST_SESSION_NS, f"test-session:{label}"))


# Realistic sha-256 hex strings for tests (A8 requires 64-hex content_hash).
def _hash(label: str) -> str:
    return hashlib.sha256(label.encode()).hexdigest()


# ----------------------------------------------------------------------
# Test client
# ----------------------------------------------------------------------


_PRINCIPAL_HEADER = "Coherence-Caller-Principal"
"""The caller-principal request header: a FROZEN duplicate of the wire name,
never imported from the code under test (a derived name moves with a rename
instead of catching it)."""


class _Client:
    """Tiny urllib-based client. Returns (status, body_dict)."""

    def __init__(self, host: str, port: int, secret: str) -> None:
        self.base = f"http://{host}:{port}"
        self.headers = {
            "Authorization": f"Bearer {secret}",
            "Host": "127.0.0.1",  # explicit — we want to assert behavior
            "Content-Type": "application/json",
        }

    def request(
        self,
        method: str,
        path: str,
        body: Optional[dict] = None,
        *,
        headers_override: Optional[dict] = None,
        principal: Optional[str] = None,
    ) -> tuple[int, dict]:
        url = self.base + path
        data = json.dumps(body).encode("utf-8") if body is not None else b""
        headers = dict(self.headers)
        if headers_override:
            headers.update(headers_override)
        if principal is not None:
            headers[_PRINCIPAL_HEADER] = principal
        req = urlrequest.Request(url, data=data if method == "POST" else None,
                                 method=method, headers=headers)
        try:
            with urlrequest.urlopen(req, timeout=10) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8") or "{}")
        except urlerror.HTTPError as e:
            return e.code, json.loads(e.read().decode("utf-8") or "{}")

    def post(self, path: str, body: dict, **kw) -> tuple[int, dict]:
        return self.request("POST", path, body, **kw)

    def get(self, path: str, **kw) -> tuple[int, dict]:
        return self.request("GET", path, **kw)


@pytest.fixture
def coordinator(tmp_path: Path):
    """A live coordinator on a random port, with secret extracted for tests."""
    server = CoordinatorHTTPServer(tmp_path, port=0, instance_id="test-instance")
    server.serve_in_thread()
    try:
        yield server
    finally:
        server.shutdown()


@pytest.fixture
def client(coordinator) -> _Client:
    secret = load_secret(coordinator.coordinator_root)
    assert secret is not None
    return _Client("127.0.0.1", coordinator.port, secret)


# ----------------------------------------------------------------------
# Auth + Host check (KTD-12)
# ----------------------------------------------------------------------


def test_missing_authorization_returns_401(coordinator) -> None:
    url = f"http://127.0.0.1:{coordinator.port}/hooks/pre-read"
    req = urlrequest.Request(url, data=b"{}", method="POST",
                             headers={"Host": "127.0.0.1", "Content-Type": "application/json"})
    try:
        urlrequest.urlopen(req, timeout=5)
        assert False, "expected 401"
    except urlerror.HTTPError as e:
        assert e.code == 401


def test_wrong_bearer_returns_401(coordinator) -> None:
    url = f"http://127.0.0.1:{coordinator.port}/hooks/pre-read"
    req = urlrequest.Request(url, data=b"{}", method="POST",
                             headers={
                                 "Authorization": "Bearer not-the-secret",
                                 "Host": "127.0.0.1",
                                 "Content-Type": "application/json",
                             })
    try:
        urlrequest.urlopen(req, timeout=5)
        assert False, "expected 401"
    except urlerror.HTTPError as e:
        assert e.code == 401


def test_bad_host_returns_403(client: _Client) -> None:
    """DNS-rebind mitigation: a request whose Host header is attacker.com
    must be rejected even if the Bearer is valid."""
    status, body = client.post("/hooks/pre-read", {"session_id": _sid("s1"), "path": "CLAUDE.md"},
                                headers_override={"Host": "attacker.example.com"})
    assert status == 403
    assert "host" in body["error"].lower()


def test_localhost_host_accepted(coordinator) -> None:
    """Host: localhost (not just 127.0.0.1) must also be accepted."""
    secret = load_secret(coordinator.coordinator_root)
    url = f"http://127.0.0.1:{coordinator.port}/hooks/pre-read"
    body = json.dumps({"session_id": _sid("s1"), "path": "CLAUDE.md"}).encode("utf-8")
    req = urlrequest.Request(
        url, data=body, method="POST",
        headers={
            "Authorization": f"Bearer {secret}",
            "Host": "localhost",
            "Content-Type": "application/json",
        },
    )
    with urlrequest.urlopen(req, timeout=5) as resp:
        assert resp.status == 200


# ----------------------------------------------------------------------
# Routing
# ----------------------------------------------------------------------


def test_unknown_route_returns_404(client: _Client) -> None:
    status, body = client.post("/does-not-exist", {})
    assert status == 404


def test_get_on_post_route_returns_404(client: _Client) -> None:
    """/hooks/pre-read is POST-only; GET should 404."""
    status, body = client.get("/hooks/pre-read")
    assert status == 404


# ----------------------------------------------------------------------
# /hooks/pre-read
# ----------------------------------------------------------------------


def test_pre_read_first_observation_returns_fresh(client: _Client) -> None:
    """KTD-9: first observation of a tracked artifact seeds v1 + grants
    SHARED + returns fresh. Unit 6: the fresh response also carries the
    seeded ``version`` (additive — for OCC writers sourcing expected_version)."""
    status, body = client.post("/hooks/pre-read",
                                {"session_id": _sid("s1"), "path": "CLAUDE.md",
                                 "content_hash": _hash("abc")})
    assert status == 200
    assert body == {"status": "fresh", "version": 1}


def test_pre_read_repeat_from_same_session_stays_fresh(client: _Client) -> None:
    """A second read from the same session on the same artifact is fresh.
    Unit 6: still carries the artifact version on the fresh response."""
    client.post("/hooks/pre-read", {"session_id": _sid("s1"), "path": "CLAUDE.md", "content_hash": _hash("h1")})
    status, body = client.post("/hooks/pre-read",
                                {"session_id": _sid("s1"), "path": "CLAUDE.md", "content_hash": _hash("h1")})
    assert status == 200
    assert body == {"status": "fresh", "version": 1}


def test_pre_read_after_peer_write_returns_stale(client: _Client) -> None:
    """Two sessions: A reads, B writes, A's next read returns stale."""
    # Session A first-reads to seed v1 + take SHARED.
    client.post("/hooks/pre-read", {"session_id": _sid("A"), "path": "plan.md", "content_hash": _hash("h1")})
    # Session B pre-edits (acquires E, invalidates A) and post-edits (commits v2).
    client.post("/hooks/pre-edit", {"session_id": _sid("B"), "path": "plan.md"})
    client.post("/hooks/post-edit",
                {"session_id": _sid("B"), "path": "plan.md", "content_hash": _hash("h2"), "success": True})
    # Session A's next read now sees stale.
    status, body = client.post("/hooks/pre-read",
                                {"session_id": _sid("A"), "path": "plan.md", "content_hash": _hash("h1")})
    assert status == 200
    assert "hookSpecificOutput" in body
    out = body["hookSpecificOutput"]
    assert out["hookEventName"] == "PreToolUse"
    assert out["permissionDecision"] == "allow"  # v0.1 WARN, NEVER deny
    assert "Stale read" in out["additionalContext"]
    assert "plan.md" in out["additionalContext"]
    # Summary metadata present and respects KTD-12 no-content constraint.
    summary = body["summary"]
    assert summary["path"] == "plan.md"
    assert summary["current_version"] == 2
    assert summary["hash_differs"] is True
    # No raw content / no hash bytes in the prose
    assert "h1" not in out["additionalContext"]
    assert "h2" not in out["additionalContext"]


def test_pre_read_warn_mode_never_returns_deny(client: _Client) -> None:
    """Belt-and-suspenders invariant: v0.1 pre-read MUST NOT return deny."""
    client.post("/hooks/pre-read", {"session_id": _sid("A"), "path": "plan.md", "content_hash": _hash("h1")})
    client.post("/hooks/pre-edit", {"session_id": _sid("B"), "path": "plan.md"})
    client.post("/hooks/post-edit",
                {"session_id": _sid("B"), "path": "plan.md", "content_hash": _hash("h2"), "success": True})
    status, body = client.post("/hooks/pre-read",
                                {"session_id": _sid("A"), "path": "plan.md", "content_hash": _hash("h1")})
    assert body["hookSpecificOutput"]["permissionDecision"] != "deny"


def test_pre_read_untracked_path_fastpath(coordinator, client: _Client) -> None:
    """An untracked path returns fresh WITHOUT touching SQLite (R8)."""
    artifact_count_before = len(coordinator.registry.artifact_ids())
    status, body = client.post("/hooks/pre-read",
                                {"session_id": _sid("A"), "path": "src/random.py",
                                 "content_hash": _hash("h1")})
    assert body == {"status": "fresh"}
    artifact_count_after = len(coordinator.registry.artifact_ids())
    assert artifact_count_after == artifact_count_before, (
        "untracked path must not create an artifact row"
    )


def test_pre_read_missing_session_id_400(client: _Client) -> None:
    status, body = client.post("/hooks/pre-read", {"path": "CLAUDE.md"})
    assert status == 400
    assert "session_id" in body["error"]


def test_pre_read_empty_path_400(client: _Client) -> None:
    status, body = client.post("/hooks/pre-read", {"session_id": _sid("s"), "path": ""})
    assert status == 400


# ----------------------------------------------------------------------
# /hooks/pre-read — fresh-SHARED hash-mismatch signal (PR #108 follow-up)
# ----------------------------------------------------------------------


def test_pre_read_fresh_shared_hash_mismatch_sets_hash_differs(client: _Client) -> None:
    """Defense-in-depth (PR #108 follow-up): a SHARED holder re-reading
    with a disk hash that mismatches the recorded content gets
    ``hash_differs: true`` on the fresh response. A peer commit would
    have left the session INVALID, so the mismatch implies an
    out-of-band write — surfaced additively, never denied (the plugin
    path stays fail-open)."""
    from ccs.adapters.claude_code import hook_payloads as hp

    client.post("/hooks/pre-read",
                {"session_id": _sid("s1"), "path": "CLAUDE.md",
                 "content_hash": _hash("on-disk-v1")})
    status, body = client.post("/hooks/pre-read",
                                {"session_id": _sid("s1"), "path": "CLAUDE.md",
                                 "content_hash": _hash("out-of-band-edit")})
    assert status == 200
    # #278: the flag is a top-level key the model never sees, so the change is
    # also named in a context-only envelope -- never a permission decision.
    assert body == {
        "status": "fresh", "version": 1, "hash_differs": True,
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "additionalContext": hp.OUT_OF_BAND_CHANGE_NOTICE_TEMPLATE.format(
                path="CLAUDE.md", version=1),
        },
    }


def test_out_of_band_change_notice_wording_is_pinned() -> None:
    """#278: the bytes a model reads when its file changed outside the
    coordinator. Pinned literally, so a reword is a reviewed change."""
    from ccs.adapters.claude_code import hook_payloads as hp

    assert hp.OUT_OF_BAND_CHANGE_NOTICE_TEMPLATE.format(path="plan.md", version=3) == (
        "⚠ plan.md on disk differs from v3, the last content committed through "
        "the coordinator, and no session committed the change: it was made "
        "outside the coordinator. Read plan.md before relying on it, and do not "
        "write it from an earlier read; that write would replace the change."
    )


def test_pre_read_of_its_own_commit_still_landing_carries_no_out_of_band_notice(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#278: a mismatch the caller's own recent commit explains -- the registry
    took the new hash before the bytes reached disk -- is not a change made
    outside the coordinator, and the reader is not told it is. The flag stays,
    as before. Fails if the notice ignores the self-commit lag exclusion."""
    client.post("/hooks/pre-read",
                {"session_id": _sid("s1"), "path": "CLAUDE.md",
                 "content_hash": _hash("on-disk-v1")})
    agent_id = session_to_agent_id(_sid("s1"))
    _patch_last_writer(monkeypatch, coordinator, writer=agent_id, ts=time.time())
    status, body = client.post("/hooks/pre-read",
                                {"session_id": _sid("s1"), "path": "CLAUDE.md",
                                 "content_hash": _hash("not-yet-flushed")})
    assert status == 200
    assert body == {"status": "fresh", "version": 1, "hash_differs": True}


def test_pre_read_fresh_shared_matching_hash_omits_hash_differs(client: _Client) -> None:
    """Additive contract: the key appears ONLY when the mismatch fires.
    A matching hash keeps the exact two-field fresh shape so
    exact-shape status clients are untouched."""
    client.post("/hooks/pre-read",
                {"session_id": _sid("s1"), "path": "CLAUDE.md",
                 "content_hash": _hash("on-disk-v1")})
    status, body = client.post("/hooks/pre-read",
                                {"session_id": _sid("s1"), "path": "CLAUDE.md",
                                 "content_hash": _hash("on-disk-v1")})
    assert status == 200
    assert body == {"status": "fresh", "version": 1}


def test_pre_read_fresh_shared_without_hash_omits_hash_differs(client: _Client) -> None:
    """A SHARED re-read that supplies no content_hash has nothing to
    compare — no signal, exact two-field shape."""
    client.post("/hooks/pre-read",
                {"session_id": _sid("s1"), "path": "CLAUDE.md",
                 "content_hash": _hash("on-disk-v1")})
    status, body = client.post("/hooks/pre-read",
                                {"session_id": _sid("s1"), "path": "CLAUDE.md"})
    assert status == 200
    assert body == {"status": "fresh", "version": 1}


def test_pre_read_fresh_shared_empty_seed_recorded_hash_never_fires(client: _Client) -> None:
    """KTD-9 seeding without a caller hash records the "" sentinel
    (surfaced as None by the registry); a later hash-bearing re-read
    must not fire against it — there is no real content claim to
    mismatch."""
    client.post("/hooks/pre-read",
                {"session_id": _sid("s1"), "path": "CLAUDE.md"})
    status, body = client.post("/hooks/pre-read",
                                {"session_id": _sid("s1"), "path": "CLAUDE.md",
                                 "content_hash": _hash("real-disk-bytes")})
    assert status == 200
    assert body == {"status": "fresh", "version": 1}


def test_pre_read_fresh_shared_f_sentinel_recorded_hash_never_fires(
    coordinator, client: _Client,
) -> None:
    """The synthetic launch-gate sentinel ("f"*64) is not a real SHA-256
    of any content; a SHARED holder re-reading against it must not fire
    the signal. (The stale path's hash_differs deliberately DOES fire on
    it — that asymmetry is the launch-gate contract.)"""
    client.post("/hooks/pre-read",
                {"session_id": _sid("s1"), "path": "CLAUDE.md",
                 "content_hash": _hash("on-disk-v1")})
    art_id = coordinator.registry.lookup_artifact_id_by_name("CLAUDE.md")
    assert art_id is not None
    art = coordinator.registry.get_artifact(art_id)
    # Inject the sentinel directly into the artifact row (same shape the
    # launch-gate synthetic SQLite injection produces); the session's
    # SHARED grant is untouched.
    coordinator.registry.set_artifact_and_content(
        art_id, dataclasses.replace(art, content_hash="f" * 64), "",
    )
    status, body = client.post("/hooks/pre-read",
                                {"session_id": _sid("s1"), "path": "CLAUDE.md",
                                 "content_hash": _hash("on-disk-v1")})
    assert status == 200
    assert body == {"status": "fresh", "version": 1}


def test_pre_read_fresh_shared_hash_mismatch_increments_counter(
    coordinator, client: _Client,
) -> None:
    """Each firing bumps fresh_shared_hash_mismatch_total; matching
    re-reads don't."""
    before = coordinator._fresh_shared_hash_mismatch_total
    client.post("/hooks/pre-read",
                {"session_id": _sid("s1"), "path": "CLAUDE.md",
                 "content_hash": _hash("on-disk-v1")})
    client.post("/hooks/pre-read",
                {"session_id": _sid("s1"), "path": "CLAUDE.md",
                 "content_hash": _hash("on-disk-v1")})
    assert coordinator._fresh_shared_hash_mismatch_total == before
    client.post("/hooks/pre-read",
                {"session_id": _sid("s1"), "path": "CLAUDE.md",
                 "content_hash": _hash("out-of-band-edit")})
    assert coordinator._fresh_shared_hash_mismatch_total == before + 1


# ----------------------------------------------------------------------
# Survivor #6 v1 — _is_recent_self_commit_lag (R2): the commit→disk-write
# lag-exclusion predicate. A SHARED-holder hash mismatch is the benign lag
# (NOT a foreign edit) iff THIS session is the artifact's RECENT last
# committer — the registry advanced the canonical hash (e.g. a commit_cas
# WIN that leaves the writer SHARED) but the agent has not yet flushed the
# new bytes to disk. Anything else is a genuine out-of-band edit → deny.
# ----------------------------------------------------------------------

_CSRV = "ccs.adapters.claude_code.coordinator_server"


def _patch_last_writer(monkeypatch, coordinator, *, writer, ts) -> None:
    # The lag gate now reads the RAW committed-writer agent id straight from the
    # registry (matching Node), so patch that method — NOT the module-level
    # `_last_writer_for` (which resolves to a display attribution string and is
    # only used for the deny prose). `writer` is the writer's composite agent_id
    # (a UUID) or None.
    monkeypatch.setattr(coordinator.registry, "last_writer_for", lambda aid: writer)
    monkeypatch.setattr(f"{_CSRV}._last_writer_unix_ts", lambda coord, aid: ts)


# SB-25: the predicate's 3rd arg is the CALLER's composite agent_id, compared
# to the raw committed-writer agent_id from the registry. Register the caller
# to get its agent_id; the "self commit" cases set the registry writer to that
# same agent_id.
def _caller(coordinator, label: str):
    """Register a session and return (session_id, composite_agent_id)."""
    sid = _sid(label)
    return sid, coordinator.register_session(sid)


def test_lag_true_for_recent_self_commit(coordinator, monkeypatch) -> None:
    _, agent_id = _caller(coordinator, "s1")
    _patch_last_writer(monkeypatch, coordinator, writer=agent_id, ts=1000.0)
    now = 1000.0 + _SHARED_FOREIGN_DENY_LAG_WINDOW_SEC - 0.1
    assert _is_recent_self_commit_lag(coordinator, uuid.uuid4(), agent_id, now_unix=now) is True


def test_lag_false_for_stale_self_commit(coordinator, monkeypatch) -> None:
    """last_writer == self but the commit is OLD => something rewrote disk
    since => correctly FOREIGN (the recency clause is load-bearing)."""
    _, agent_id = _caller(coordinator, "s1")
    _patch_last_writer(monkeypatch, coordinator, writer=agent_id, ts=1000.0)
    now = 1000.0 + _SHARED_FOREIGN_DENY_LAG_WINDOW_SEC + 0.1
    assert _is_recent_self_commit_lag(coordinator, uuid.uuid4(), agent_id, now_unix=now) is False


def test_lag_false_for_other_writer(coordinator, monkeypatch) -> None:
    _, agent_id = _caller(coordinator, "s1")
    _, other_agent_id = _caller(coordinator, "s2")
    _patch_last_writer(monkeypatch, coordinator, writer=other_agent_id, ts=1000.0)
    assert _is_recent_self_commit_lag(
        coordinator, uuid.uuid4(), agent_id, now_unix=1000.1) is False


def test_lag_false_for_no_writer(coordinator, monkeypatch) -> None:
    _, agent_id = _caller(coordinator, "s1")
    _patch_last_writer(monkeypatch, coordinator, writer=None, ts=None)
    assert _is_recent_self_commit_lag(
        coordinator, uuid.uuid4(), agent_id, now_unix=1000.1) is False


def test_lag_false_for_missing_updated_at(coordinator, monkeypatch) -> None:
    _, agent_id = _caller(coordinator, "s1")
    _patch_last_writer(monkeypatch, coordinator, writer=agent_id, ts=None)
    assert _is_recent_self_commit_lag(coordinator, uuid.uuid4(), agent_id, now_unix=1000.1) is False


def test_lag_false_for_cross_session_same_subagent_id(coordinator, monkeypatch) -> None:
    """Regression: two DIFFERENT sessions presenting the SAME agent_id string
    have DIFFERENT composite agent_ids, so a foreign edit by one is NOT
    suppressed for the other. (The prior attribution comparison collided on the
    bare subagent id and wrongly suppressed — adversarial review 2026-07-17.)"""
    _, a1 = _caller(coordinator, "s1")
    a2 = coordinator.register_session(_sid("s2"), "shared-agent")
    b2 = coordinator.register_session(_sid("s1"), "shared-agent")
    assert a2 != b2  # same agent_id string, different sessions → distinct ids
    _patch_last_writer(monkeypatch, coordinator, writer=a2, ts=1000.0)  # session-2's subagent wrote
    # caller is session-1 (parent) — must NOT be treated as the writer.
    assert _is_recent_self_commit_lag(coordinator, uuid.uuid4(), a1, now_unix=1000.1) is False


def test_lag_true_at_exact_window_boundary(coordinator, monkeypatch) -> None:
    """`<=` boundary: a self-commit EXACTLY at the window edge is still treated as
    lag (the fail-safe direction). Pins the operator choice against a silent flip
    to `<`."""
    _, agent_id = _caller(coordinator, "s1")
    _patch_last_writer(monkeypatch, coordinator, writer=agent_id, ts=1000.0)
    now = 1000.0 + _SHARED_FOREIGN_DENY_LAG_WINDOW_SEC
    assert _is_recent_self_commit_lag(coordinator, uuid.uuid4(), agent_id, now_unix=now) is True


def test_status_metrics_exposes_fresh_shared_hash_mismatch_counter(client: _Client) -> None:
    """fresh_shared_hash_mismatch_total visible in /status?detail=metrics
    so an operator can size the false-positive rate before any
    strict-mode deny knob is considered."""
    status, body = client.get("/status?detail=metrics")
    assert status == 200
    assert "fresh_shared_hash_mismatch_total" in body
    assert isinstance(body["fresh_shared_hash_mismatch_total"], int)


def test_status_metrics_exposes_shared_foreign_lag_suppressed_counter(client: _Client) -> None:
    """shared_foreign_lag_suppressed_total visible in /status?detail=metrics so an
    operator can size the lag-window (5s) false-negative rate against
    strict_mode_denials_total."""
    status, body = client.get("/status?detail=metrics")
    assert status == 200
    assert "shared_foreign_lag_suppressed_total" in body
    assert isinstance(body["shared_foreign_lag_suppressed_total"], int)


# ----------------------------------------------------------------------
# /hooks/pre-edit + post-edit (KTD-1 cycle)
# ----------------------------------------------------------------------


def test_full_edit_cycle(coordinator, client: _Client) -> None:
    """pre-edit acquires E → post-edit commits + bumps version."""
    client.post("/hooks/pre-read", {"session_id": _sid("A"), "path": "plan.md", "content_hash": _hash("h0")})
    s, b = client.post("/hooks/pre-edit", {"session_id": _sid("A"), "path": "plan.md"})
    assert s == 200 and b == {"ok": True}
    s, b = client.post("/hooks/post-edit",
                        {"session_id": _sid("A"), "path": "plan.md",
                         "content_hash": _hash("h1"), "success": True})
    assert s == 200 and b == {"ok": True}
    # Version bumped
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    art = coordinator.registry.get_artifact(artifact_id)
    assert art.version == 2  # seeded at 1, committed once → 2


def test_failed_edit_releases_grant_without_bump(coordinator, client: _Client) -> None:
    """KTD-1 release-on-failure: post-edit success:false releases E without bumping.

    The grant check reads the agent the requests name — derived from the
    same session id they post — and first asserts that agent HOLDS the
    grant, so "no longer EXCLUSIVE" is measured against a grant that
    existed. It used to read ``session_to_agent_id("A")``, an agent no
    request touched, and the closing acquire by B succeeds whether or not
    A released (a pre-edit preempts a holder): the test stayed green with
    the release replaced by a no-op (#185)."""
    sid = _sid("A")
    agent_id = session_to_agent_id(sid)
    client.post("/hooks/pre-read", {"session_id": sid, "path": "plan.md"})
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    assert coordinator.registry.get_agent_state(artifact_id, agent_id) == MESIState.EXCLUSIVE
    version_before = coordinator.registry.get_artifact(artifact_id).version
    s, b = client.post("/hooks/post-edit",
                        {"session_id": sid, "path": "plan.md",
                         "content_hash": _hash("ignored"), "success": False})
    assert s == 200
    assert b.get("released") is True
    # Version NOT bumped on failure
    version_after = coordinator.registry.get_artifact(artifact_id).version
    assert version_after == version_before
    # Agent state is no longer EXCLUSIVE (some non-M/E state)
    state = coordinator.registry.get_agent_state(artifact_id, agent_id)
    assert state not in (MESIState.EXCLUSIVE, MESIState.MODIFIED)
    # Another session's acquire is clean, with no collision warning naming A.
    # A pre-edit takes over from a holder either way, so ``ok`` alone would
    # pass on a release that did nothing.
    s2, b2 = client.post("/hooks/pre-edit", {"session_id": _sid("B"), "path": "plan.md"})
    assert s2 == 200 and b2 == {"ok": True}


def test_session_stop_malformed_agent_id_does_not_release_parent(
    coordinator, client: _Client
) -> None:
    """P0 regression: a present-but-malformed agent_id on /hooks/session-stop
    must fail closed, NOT degrade to the parent identity and release the
    parent's live grants. The guard was briefly mis-wired into
    _handle_pre_read instead of _handle_session_stop; no end-to-end test drove
    the handler, so it shipped clean.

    And it is REFUSED (HTTP 400, as the effect fence refuses the same field),
    never answered ``{ok: true, released_artifacts: []}``: that body reads as a
    release that found nothing to release, so a client dropping its record on
    the answer would forget a grant the coordinator still holds (#185)."""
    sid = _sid("A")
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})  # parent holds E
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    # Every present-but-malformed JSON type → refused; the parent's grant survives.
    for bad in (42, [1], {"k": 1}, True, "bad id!", "x" * 65):
        s, b = client.post("/hooks/session-stop", {"session_id": sid, "agent_id": bad})
        assert (s, b) == (400, {"error": "agent_id must be 1-64 chars of [A-Za-z0-9_-]"}), (
            f"malformed {bad!r} must be refused")
        assert coordinator.registry.get_agent_state(
            artifact_id, session_to_agent_id(sid)) == MESIState.EXCLUSIVE
    # An ABSENT agent_id is a legitimate parent stop → the grant IS released.
    s, b = client.post("/hooks/session-stop", {"session_id": _sid("A")})
    assert s == 200
    assert b["released_artifacts"] == ["plan.md"]


def test_pre_read_malformed_agent_id_keeps_fresh_stale_contract(client: _Client) -> None:
    """P0 regression: a malformed agent_id on /hooks/pre-read must NOT short-
    circuit to a session-stop-shaped body — it degrades to parent attribution
    and returns pre-read's normal fresh/stale contract."""
    s, b = client.post(
        "/hooks/pre-read", {"session_id": _sid("A"), "path": "plan.md", "agent_id": 42}
    )
    assert s == 200
    assert "released_artifacts" not in b
    assert b.get("status") in ("fresh", "stale")


def test_collision_surfaces_via_additional_context(coordinator, client: _Client) -> None:
    """KTD-9 same-hash-blindness mitigation: when another session holds E,
    pre-edit returns hookSpecificOutput with collision warning."""
    # Session A holds E
    a_sid = _sid("A")
    client.post("/hooks/pre-edit", {"session_id": a_sid, "path": "plan.md"})
    # Session B attempts edit → collision response
    status, body = client.post("/hooks/pre-edit", {"session_id": _sid("B"), "path": "plan.md"})
    assert status == 200
    assert body.get("collision") is True
    out = body["hookSpecificOutput"]
    assert out["permissionDecision"] == "allow"  # v0.1 warn only
    assert "Concurrent edit detected" in out["additionalContext"]
    assert "plan.md" in out["additionalContext"]
    # R7: the collision msg names the holder by the short form of its AGENT
    # id -- the handle the registry keeps the grant under -- not by the
    # session id that id was derived from.
    assert session_to_agent_id(a_sid).hex[:8] in out["additionalContext"]
    assert a_sid[:8] not in out["additionalContext"]


# ----------------------------------------------------------------------
# /hooks/session-stop (KTD-11)
# ----------------------------------------------------------------------


def test_session_stop_releases_uncommitted_grants(coordinator, client: _Client) -> None:
    """KTD-11: end-of-turn Stop releases any uncommitted EXCLUSIVE grants.

    The grant check reads the agent the requests name — derived from the
    same session id they post — and first asserts that agent HOLDS both
    grants, so "no longer held" is measured against grants that existed. It
    used to read ``session_to_agent_id("A")``, an agent no request touched,
    whose state is absent whether or not the release ran: the test stayed
    green with the release replaced by a no-op (#185)."""
    sid = _sid("A")
    agent_id = session_to_agent_id(sid)
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "spec.md"})
    for path in ("plan.md", "spec.md"):
        art_id = coordinator.registry.lookup_artifact_id_by_name(path)
        assert coordinator.registry.get_agent_state(art_id, agent_id) == MESIState.EXCLUSIVE
    # Stop fires
    s, b = client.post("/hooks/session-stop", {"session_id": sid})
    assert s == 200 and b["ok"] is True
    released = set(b["released_artifacts"])
    assert released == {"plan.md", "spec.md"}
    # Neither artifact is held in M∪E by A anymore
    for path in ("plan.md", "spec.md"):
        art_id = coordinator.registry.lookup_artifact_id_by_name(path)
        state = coordinator.registry.get_agent_state(art_id, agent_id)
        assert state not in (MESIState.EXCLUSIVE, MESIState.MODIFIED)


def test_session_stop_idempotent(client: _Client) -> None:
    """Calling Stop twice in a row is safe — second call returns empty release list."""
    client.post("/hooks/pre-edit", {"session_id": _sid("A"), "path": "plan.md"})
    s1, b1 = client.post("/hooks/session-stop", {"session_id": _sid("A")})
    assert s1 == 200 and "plan.md" in b1["released_artifacts"]
    s2, b2 = client.post("/hooks/session-stop", {"session_id": _sid("A")})
    assert s2 == 200 and b2["released_artifacts"] == []


# ----------------------------------------------------------------------
# /policy/track + /policy/untrack
# ----------------------------------------------------------------------


def test_policy_track_persists_to_yaml(coordinator, client: _Client) -> None:
    s, b = client.post("/policy/track", {"paths": ["runbook.md", "architecture.md"]})
    assert s == 200
    assert b["ok"] is True
    assert sorted(b["added"]) == ["architecture.md", "runbook.md"]
    yaml_path = coordinator.coordinator_root / ".coherence" / "tracked.yaml"
    assert yaml_path.is_file()
    content = yaml_path.read_text()
    assert "runbook.md" in content
    assert "architecture.md" in content
    # Live policy now matches runbook.md (untracked-by-default earlier)
    assert coordinator.policy.is_tracked("runbook.md")


def test_policy_track_rejects_traversal(client: _Client) -> None:
    s, b = client.post("/policy/track",
                        {"paths": ["../../.env", "/etc/passwd", "runbook.md"]})
    assert s == 200
    assert b["added"] == ["runbook.md"]
    rejected = {r["path"] for r in b["rejected"]}
    assert "../../.env" in rejected
    assert "/etc/passwd" in rejected


def test_policy_track_cap_enforced(client: _Client) -> None:
    too_many = [f"f{i}.md" for i in range(MAX_POLICY_PATHS_PER_REQUEST + 1)]
    s, b = client.post("/policy/track", {"paths": too_many})
    assert s == 400
    assert "max" in b["error"].lower()


def test_policy_untrack_persists_to_ignored_yaml(coordinator, client: _Client) -> None:
    s, b = client.post("/policy/untrack", {"paths": ["docs/brainstorms/draft.md"]})
    assert s == 200
    assert b["removed"] == ["docs/brainstorms/draft.md"]
    yaml_path = coordinator.coordinator_root / ".coherence" / "ignored.yaml"
    assert yaml_path.is_file()
    assert "docs/brainstorms/draft.md" in yaml_path.read_text()
    # Default-matching draft now ignored
    assert not coordinator.policy.is_tracked("docs/brainstorms/draft.md")


# Entries the path validator accepts that YAML reads as something else when
# written as a plain ``- <entry>`` line: an alias, tag, directive, block scalar,
# flow collection, unclosed quote or stray indicator stops the whole file
# parsing, so it loads as no entries (#284); a comment, anchor or mapping key
# loads a different string; a bool, number, null or date loads a non-string;
# and NEL or LS splits one entry into two lines. Plus characters a quoted
# scalar must escape.
_YAML_SIGNIFICANT_ENTRIES = [
    "*.md", "**", "[abc].md", "{a,b}.md", "!x.md", "%x", "@x", "`x", "|x", ">x",
    "'x", '"x', ",x", "a b", "x - **", "a #b", "&x data/**", "a: b", "? x",
    "yes", "null", "010", "2026-10-12", "zz\x85- src/**", "a\u2028b", "a\x80b",
    "\U0001f600.md", 'x"y', "a\\b", " lead", "trail ",
]

_POLICY_FILES = [
    ("/policy/track", "tracked.yaml", "added", "user_added_patterns"),
    ("/policy/untrack", "ignored.yaml", "removed", "ignored_patterns"),
]


def _policy_link_refusal(file_name: str) -> str:
    """The routes' and merges' refusal of a linked ``.coherence/<file_name>``
    (#498), written out here: the Node coordinator prints the same text."""
    return (
        f".coherence/{file_name} is a symlink; nothing was written. Replace it with a copy of "
        "the file it names, or mount a directory at .coherence."
    )


_TRACKED_YAML_LINK_REFUSAL = _policy_link_refusal("tracked.yaml")


@pytest.mark.parametrize(("file_name", "loaded_as"), [
    ("tracked.yaml", "user_added_patterns"), ("ignored.yaml", "ignored_patterns"),
])
@pytest.mark.parametrize("entry", _YAML_SIGNIFICANT_ENTRIES)
def test_the_policy_writer_appends_an_entry_that_reads_back_as_itself(
    tmp_path: Path, file_name: str, loaded_as: str, entry: str
) -> None:
    """#284: the writer behind /policy/track and /policy/untrack appends an
    entry that loads back as exactly the string it was given, and the entries
    already in the file still load beside it. A plain ``- *.md`` line stopped
    the file parsing, which loads as no entries, so the route answered
    ``added`` while the coordinator dropped every entry."""
    from ccs.adapters.claude_code.coordinator_server import _append_policy_yaml

    policy_file = tmp_path / ".coherence" / file_name
    policy_file.parent.mkdir()
    policy_file.write_text("- runbook.md\n")
    assert _append_policy_yaml(policy_file, [entry]) == ([entry], [])
    assert yaml.safe_load(policy_file.read_bytes()) == ["runbook.md", entry]
    loaded = policy_module.TrackedArtifactPolicy.load(tmp_path)
    assert getattr(loaded, loaded_as) == ("runbook.md", entry)


@pytest.mark.parametrize(("endpoint", "file_name", "answer_key", "loaded_as"), _POLICY_FILES)
@pytest.mark.parametrize("entry", ["*.md", "zz\x85- src/**"])
def test_a_policy_entry_reads_back_as_itself_beside_the_entries_already_there(
    coordinator, client: _Client, endpoint: str, file_name: str, answer_key: str,
    loaded_as: str, entry: str,
) -> None:
    """#284, on the wire: the entry a track or untrack writes loads back as
    exactly the string it was sent, beside the entries already in the file, in
    the live policy at once and in a fresh load as after a restart."""
    root = coordinator.coordinator_root
    policy_file = root / ".coherence" / file_name
    policy_file.write_text("- runbook.md\n")
    s, b = client.post(endpoint, {"paths": [entry]})
    assert s == 200 and b == {"ok": True, answer_key: [entry], "rejected": []}, b
    assert yaml.safe_load(policy_file.read_bytes()) == ["runbook.md", entry]
    assert getattr(coordinator.policy, loaded_as) == ("runbook.md", entry)
    loaded = policy_module.TrackedArtifactPolicy.load(root)
    assert getattr(loaded, loaded_as) == ("runbook.md", entry)


# A file an earlier release wrote with a plain ``*``-led line, files that hold
# no list, files PyYAML cannot build (an impossible date, deep nesting, a core
# tag on a value it cannot take), hand-written lists a block line cannot
# follow, and a UTF-16 file.
_UNAPPENDABLE_POLICY_FILES = [
    ("- runbook.md\n- *.md\n", "is not valid YAML, so it loads as no entries"),
    ("- runbook.md\n- 2026-13-45\n", "is not valid YAML, so it loads as no entries"),
    ("[" * 65 + "]" * 65 + "\n", "is not valid YAML, so it loads as no entries"),
    ("- runbook.md\n- !!bool x\n", "The parser stopped: KeyError: 'x'"),
    ("- runbook.md\n- !!timestamp x\n", "The parser stopped: AttributeError: "),
    ("- runbook.md\n- !!int\n", "The parser stopped: IndexError: "),
    ("runbook.md\n", "holds a single string, not a list"),
    ("{runbook.md: 1}\n", "holds a mapping, not a list"),
    ("[runbook.md]\n", "cannot take a new line without breaking what it holds"),
    ("  - runbook.md\n", "cannot take a new line without breaking what it holds"),
    ("- runbook.md\n...\n", "cannot take a new line without breaking what it holds"),
    ("~\n", "cannot take a new line without breaking what it holds"),
    ("- runbook.md\n".encode("utf-16"), "is not UTF-8 text, so it cannot take a new line"),
]


@pytest.mark.parametrize("file_name", ["tracked.yaml", "ignored.yaml"])
@pytest.mark.parametrize(("content", "says"), _UNAPPENDABLE_POLICY_FILES)
def test_the_policy_writer_refuses_a_file_an_entry_cannot_take_effect_in(
    tmp_path: Path, file_name: str, content: str | bytes, says: str
) -> None:
    """#284: when the file does not load as a list, or would stop loading as
    its entries plus the new one, the writer raises ValueError (the routes
    answer 400) naming the file and how to rewrite it, and writes nothing.
    Appending to such a file answered ``ok`` for an entry that never applied,
    again on every retry."""
    from ccs.adapters.claude_code.coordinator_server import _append_policy_yaml

    policy_file = tmp_path / ".coherence" / file_name
    policy_file.parent.mkdir()
    before = content if isinstance(content, bytes) else content.encode()
    policy_file.write_bytes(before)
    with pytest.raises(ValueError) as raised:
        _append_policy_yaml(policy_file, ["ok.md"])
    message = str(raised.value)
    assert message.startswith(f".coherence/{file_name} "), message
    assert says in message and "nothing was written" in message, message
    assert 'double-quoted string such as - "*.md"' in message, message
    assert policy_file.read_bytes() == before


def _near_cap_policy_file(policy_file: Path) -> bytes:
    """Fill ``policy_file`` with quoted entries to just under the policy YAML
    cap, so that one more short entry crosses it. Returns the bytes written."""
    from ccs.adapters.claude_code.coordinator_server import MAX_POLICY_YAML_BYTES

    line = '- "f00000.md"\n'
    content = "".join(
        f'- "f{i:05d}.md"\n' for i in range(MAX_POLICY_YAML_BYTES // len(line))
    ).encode()
    assert MAX_POLICY_YAML_BYTES - len('- "ok.md"\n') < len(content) <= MAX_POLICY_YAML_BYTES
    policy_file.write_bytes(content)
    return content


def test_the_policy_writer_refuses_an_entry_past_the_size_cap(tmp_path: Path) -> None:
    """The policy file cap holds after the round-trip check moved ahead of it:
    an entry that would take the file past MAX_POLICY_YAML_BYTES is refused
    with ValueError (the routes answer 400) and nothing is written."""
    from ccs.adapters.claude_code.coordinator_server import _append_policy_yaml

    policy_file = tmp_path / ".coherence" / "tracked.yaml"
    policy_file.parent.mkdir()
    before = _near_cap_policy_file(policy_file)
    with pytest.raises(ValueError, match="policy YAML cap of 65536 bytes would be exceeded"):
        _append_policy_yaml(policy_file, ["ok.md"])
    assert policy_file.read_bytes() == before


def test_a_policy_route_answers_400_past_the_size_cap(coordinator, client: _Client) -> None:
    """On the wire, the cap refusal is the 400 it always was, with the file
    left as it was."""
    policy_file = coordinator.coordinator_root / ".coherence" / "tracked.yaml"
    before = _near_cap_policy_file(policy_file)
    s, b = client.post("/policy/track", {"paths": ["ok.md"]})
    assert s == 400 and b == {"error": "policy YAML cap of 65536 bytes would be exceeded"}, b
    assert policy_file.read_bytes() == before


@pytest.mark.skipif(
    not hasattr(os, "geteuid") or os.geteuid() == 0, reason="root reads a mode-000 file"
)
def test_the_policy_writer_refuses_a_file_it_cannot_read(tmp_path: Path) -> None:
    """A policy file that exists but cannot be read is refused with
    ValueError (the routes answer 400, as the Node coordinator does) and left
    as it was. Read as empty, it would be replaced by a file holding only the
    new entry; before, the route answered 500."""
    from ccs.adapters.claude_code.coordinator_server import _append_policy_yaml

    policy_file = tmp_path / ".coherence" / "tracked.yaml"
    policy_file.parent.mkdir()
    policy_file.write_text("- runbook.md\n")
    policy_file.chmod(0)
    try:
        with pytest.raises(ValueError) as raised:
            _append_policy_yaml(policy_file, ["ok.md"])
    finally:
        policy_file.chmod(0o600)
    assert str(raised.value) == ".coherence/tracked.yaml could not be read (EACCES); nothing was written."
    assert policy_file.read_text() == "- runbook.md\n"


def test_append_policy_yaml_refuses_a_link_to_a_device_and_keeps_it(tmp_path: Path) -> None:
    """The routes share the merge's reader, so a policy file linked to a device is
    refused there too, as a link, before the device is opened (#498). Prevents a
    route reading ``/dev/zero`` until memory runs out; ``os.devnull`` takes the same
    path, and a regression here answers wrongly instead."""
    from ccs.adapters.claude_code.coordinator_server import _append_policy_yaml

    policy_file = tmp_path / ".coherence" / "tracked.yaml"
    policy_file.parent.mkdir()
    policy_file.symlink_to(os.devnull)

    with pytest.raises(ValueError) as raised:
        _append_policy_yaml(policy_file, ["ok.md"])

    assert str(raised.value) == _TRACKED_YAML_LINK_REFUSAL
    assert policy_file.is_symlink()


def test_a_policy_route_answers_400_for_a_policy_file_linked_to_a_device(
    coordinator, client: _Client,
) -> None:
    """On the wire, a policy file linked to a device is the 400 every linked
    policy file gets, naming it and the way out, with the link kept (#498).
    ``os.devnull`` stands in for ``/dev/zero``, so a regression answers wrongly
    instead of reading until memory runs out."""
    policy_file = coordinator.coordinator_root / ".coherence" / "tracked.yaml"
    policy_file.unlink(missing_ok=True)
    policy_file.symlink_to(os.devnull)

    s, b = client.post("/policy/track", {"paths": ["ok.md"]})

    assert s == 400, b
    assert b == {"error": _TRACKED_YAML_LINK_REFUSAL}, b
    assert policy_file.is_symlink()


@pytest.mark.parametrize(("endpoint", "file_name", "answer_key", "loaded_as"), _POLICY_FILES)
def test_a_policy_route_refuses_a_policy_file_linked_after_the_start(
    coordinator, client: _Client, endpoint: str, file_name: str, answer_key: str,
    loaded_as: str,
) -> None:
    """#498: a start refuses a link in ``.coherence``, but a checkout can put one
    there while the coordinator runs. The route answers 400 naming the link and
    the way out, and leaves the link and the file it names alone.

    Prevents the route reading the linked file's entries, renaming a regular file
    holding them over the link, and loading them into the live policy."""
    coherence_dir = coordinator.coordinator_root / ".coherence"
    (coherence_dir / file_name).unlink(missing_ok=True)
    target = plant_link(coherence_dir, file_name, "existing")
    target.write_text('- "secret/**"\n')
    before = target_snapshot(target)
    link = os.readlink(coherence_dir / file_name)

    s, b = client.post(endpoint, {"paths": ["ok.md"]})

    assert (s, b) == (400, {"error": _policy_link_refusal(file_name)})
    assert os.readlink(coherence_dir / file_name) == link
    assert target_snapshot(target) == before
    assert "secret/**" not in getattr(coordinator.policy, loaded_as)


def test_a_policy_reload_does_not_read_a_policy_file_linked_after_the_start(
    coordinator, client: _Client,
) -> None:
    """#498: a track reloads all three policy files. One linked while the
    coordinator runs loads as no entries and is counted on ``/status`` as
    rejected, naming it; the route still answers 200 for its own regular file.

    Prevents a reload reading the entries of the file the link names: here an
    ignore pattern that would stop tracking ``data/**``."""
    coherence_dir = coordinator.coordinator_root / ".coherence"
    (coherence_dir / "ignored.yaml").unlink(missing_ok=True)
    target = plant_link(coherence_dir, "ignored.yaml", "existing")
    target.write_text('- "data/**"\n')

    s, b = client.post("/policy/track", {"paths": ["ok.md"]})
    assert (s, b) == (200, {"ok": True, "added": ["ok.md"], "rejected": []}), b

    assert coordinator.policy.ignored_patterns == ()
    assert coordinator.policy.rejected() == (
        (".coherence/ignored.yaml", "a symlink, so the file loads as no entries"),
    )
    s, status = client.get("/status")
    assert s == 200 and status["policy_summary"]["rejected_pattern_count"] == 1, status


def test_a_policy_file_linked_after_the_start_check_loads_as_no_entries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#498: the server's own start check refuses a linked policy file. This one
    is linked after that check (patched out here), so the policy load meets it:
    it loads as no entries and is counted as rejected, naming it.

    Prevents the load reading the entries of the file the link names."""
    import ccs.adapters.claude_code.coordinator_server as mod

    target = plant_link(tmp_path / ".coherence", "tracked.yaml", "existing")
    target.write_text('- "secret/**"\n')
    monkeypatch.setattr(mod, "check_coherence_dir", lambda root: None)

    server = CoordinatorHTTPServer(tmp_path, port=0)
    try:
        assert server.policy.user_added_patterns == ()
        assert server.policy.rejected() == (
            (".coherence/tracked.yaml", "a symlink, so the file loads as no entries"),
        )
    finally:
        server.shutdown()
    assert target.read_text() == '- "secret/**"\n'


def test_a_policy_route_refuses_a_dangling_lock_sidecar_link_and_creates_nothing(
    coordinator, client: _Client,
) -> None:
    """#498: the route locks its policy file through a ``<name>.lock`` sidecar it
    opens with ``O_CREAT``. A link there, made while the coordinator runs, is
    refused with 400 naming it, and the policy file is left as it was.

    Prevents the lock open following a dangling link and creating the file it
    names outside ``.coherence``."""
    coherence_dir = coordinator.coordinator_root / ".coherence"
    policy_before = target_snapshot(coherence_dir / "tracked.yaml")
    target = plant_link(coherence_dir, "tracked.yaml.lock", "dangling")

    s, b = client.post("/policy/track", {"paths": ["ok.md"]})

    assert (s, b) == (
        400, {"error": ".coherence/tracked.yaml.lock is a symlink; nothing was written. Remove the link."},
    )
    assert not os.path.lexists(target)
    assert (coherence_dir / "tracked.yaml.lock").is_symlink()
    assert target_snapshot(coherence_dir / "tracked.yaml") == policy_before


@pytest.mark.parametrize(("endpoint", "file_name", "answer_key", "loaded_as"), _POLICY_FILES)
def test_a_policy_route_refuses_a_fifo_lock_sidecar_made_after_the_start(
    coordinator, client: _Client, endpoint: str, file_name: str, answer_key: str,
    loaded_as: str,
) -> None:
    """#498: a start refuses a FIFO, socket or device in ``.coherence``, but one can
    be put at the ``<name>.lock`` sidecar while the coordinator runs. The route
    answers the 400 a policy file that is not regular gets, naming the sidecar,
    and writes nothing.

    Prevents a server error with nothing named. The request runs on a thread with
    a deadline and the FIFO is released whatever happens, so a regression fails
    here instead of hanging the run."""
    coherence_dir = coordinator.coordinator_root / ".coherence"
    policy_before = target_snapshot(coherence_dir / file_name)
    lock = coherence_dir / f"{file_name}.lock"
    lock.unlink(missing_ok=True)
    os.mkfifo(lock)
    answers: list[tuple[int, dict]] = []
    worker = threading.Thread(
        target=lambda: answers.append(client.post(endpoint, {"paths": ["ok.md"]})), daemon=True,
    )
    try:
        worker.start()
        worker.join(timeout=30)
        assert not worker.is_alive(), "the route blocked on a FIFO lock sidecar"
    finally:
        release_fifo(lock)

    assert answers == [(400, {
        "error": f".coherence/{file_name}.lock could not be read (not a regular file); nothing was written.",
    })]
    assert target_snapshot(coherence_dir / file_name) == policy_before
    assert "ok.md" not in getattr(coordinator.policy, loaded_as)


def _plant_directory_or_socket(
    path: Path, shape: str, monkeypatch: pytest.MonkeyPatch, cleanup: contextlib.ExitStack,
) -> None:
    """Put an empty directory or a bound unix socket at ``path``. The socket
    closes when ``cleanup`` does."""
    if shape == "directory":
        path.mkdir()
        return
    import socket

    monkeypatch.chdir(path.parent)  # AF_UNIX paths are ~104 bytes; bind relatively
    sock = cleanup.enter_context(socket.socket(socket.AF_UNIX))
    sock.bind(path.name)


@pytest.mark.parametrize("shape", ["directory", "socket"])
@pytest.mark.parametrize(("endpoint", "file_name", "answer_key", "loaded_as"), _POLICY_FILES)
def test_a_policy_route_refuses_a_directory_or_socket_at_its_lock_sidecar(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch, endpoint: str,
    file_name: str, answer_key: str, loaded_as: str, shape: str,
) -> None:
    """#534: a directory or socket put at the ``<name>.lock`` sidecar while the
    coordinator runs fails the lock's open before its regular-file check (EISDIR
    for a directory; EOPNOTSUPP or ENXIO for a socket). The route answers the 400
    a FIFO there gets, naming the sidecar, and writes nothing.

    Prevents a server error with nothing named. The request runs on a thread
    with a deadline, so a regression fails here instead of hanging the run."""
    coherence_dir = coordinator.coordinator_root / ".coherence"
    policy_before = target_snapshot(coherence_dir / file_name)
    lock = coherence_dir / f"{file_name}.lock"
    lock.unlink(missing_ok=True)
    answers: list[tuple[int, dict]] = []
    with contextlib.ExitStack() as cleanup:
        _plant_directory_or_socket(lock, shape, monkeypatch, cleanup)
        lock_before = target_snapshot(lock)
        worker = threading.Thread(
            target=lambda: answers.append(client.post(endpoint, {"paths": ["ok.md"]})), daemon=True,
        )
        worker.start()
        worker.join(timeout=30)
        assert not worker.is_alive(), "the route blocked on its lock sidecar"
        assert target_snapshot(lock) == lock_before

    assert answers == [(400, {
        "error": f".coherence/{file_name}.lock could not be read (not a regular file); nothing was written.",
    })]
    assert target_snapshot(coherence_dir / file_name) == policy_before
    assert "ok.md" not in getattr(coordinator.policy, loaded_as)


@pytest.mark.parametrize(("endpoint", "file_name", "answer_key", "loaded_as"), _POLICY_FILES)
def test_a_policy_route_without_fcntl_adds_its_entry_and_creates_no_lock_file(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch, endpoint: str,
    file_name: str, answer_key: str, loaded_as: str,
) -> None:
    """A platform with no ``fcntl`` writes the entry without a lock, as before.

    Prevents the route failing there, or leaving a ``<name>.lock`` it never locked."""
    lock = coordinator.coordinator_root / ".coherence" / f"{file_name}.lock"
    lock.unlink(missing_ok=True)
    monkeypatch.setitem(sys.modules, "fcntl", None)

    s, b = client.post(endpoint, {"paths": ["ok.md"]})

    assert (s, b) == (200, {"ok": True, answer_key: ["ok.md"], "rejected": []})
    assert "ok.md" in getattr(coordinator.policy, loaded_as)
    assert not os.path.lexists(lock)


@pytest.mark.parametrize(("content", "status"), [
    ("- runbook.md\n", 200),
    ("- runbook.md\n- *.md\n", 400),
])
@pytest.mark.parametrize(("endpoint", "file_name", "answer_key", "loaded_as"), _POLICY_FILES)
def test_a_policy_route_frees_its_lock_before_it_answers(
    coordinator, client: _Client, endpoint: str, file_name: str, answer_key: str,
    loaded_as: str, content: str, status: int,
) -> None:
    """A route frees its ``<name>.lock`` before it answers, whether it wrote the
    entry or refused the file under the lock.

    Prevents a held lock blocking every later track, untrack and start merge."""
    import fcntl

    coherence_dir = coordinator.coordinator_root / ".coherence"
    (coherence_dir / file_name).write_text(content)

    s, b = client.post(endpoint, {"paths": ["ok.md"]})

    assert s == status, b
    fd = os.open(coherence_dir / f"{file_name}.lock", os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        os.close(fd)


def test_a_policy_route_over_a_fifo_made_after_the_start_answers_at_once(
    coordinator, client: _Client,
) -> None:
    """A FIFO put at a policy file while the coordinator runs is refused at once
    with the 400 every file that is not regular gets. Prevents the route opening
    it for reading and blocking its handler with nothing named. The FIFO is
    released whatever happens, so a regression fails here instead of hanging the
    coordinator's shutdown."""
    policy_file = coordinator.coordinator_root / ".coherence" / "tracked.yaml"
    policy_file.unlink(missing_ok=True)
    os.mkfifo(policy_file)
    try:
        s, b = client.post("/policy/track", {"paths": ["ok.md"]})
    finally:
        release_fifo(policy_file)

    assert (s, b) == (
        400, {"error": ".coherence/tracked.yaml could not be read (not a regular file); nothing was written."},
    )


def test_a_coordinator_built_over_a_link_in_coherence_refuses_before_opening_its_store(
    tmp_path: Path,
) -> None:
    """#498: the server runs the start check before it opens its store, loads its
    policy or reads its secret. It is the backstop for a link made after
    lifecycle's own check, and what ``--check-store``'s answer is compared with.

    Prevents a coordinator built over a link reading the file it names, or
    creating ``state.db`` beside it."""
    coherence_dir = tmp_path / ".coherence"
    target = plant_link(coherence_dir, "tracked.yaml", "existing")
    before = target_snapshot(target)

    try:
        server = CoordinatorHTTPServer(tmp_path, port=0)
    except CoherenceDirRefused as exc:
        refused = exc
    else:
        server.shutdown()
        pytest.fail("built a coordinator over a link in .coherence")

    assert (refused.kind, refused.path) == (
        COHERENCE_LINK_KIND, str(tmp_path.resolve() / ".coherence" / "tracked.yaml"),
    )
    assert sorted(os.listdir(coherence_dir)) == ["tracked.yaml"]
    assert target_snapshot(target) == before


def test_a_coordinator_over_a_broken_policy_file_counts_it_on_status(tmp_path: Path) -> None:
    """#284 at load time: a coordinator that starts over a tracked.yaml an
    earlier release broke serves, and /status counts the file as rejected,
    where it used to read as a workspace with no user patterns."""
    (tmp_path / ".coherence").mkdir()
    (tmp_path / ".coherence" / "tracked.yaml").write_text("- data/**\n- *.md\n")
    server = CoordinatorHTTPServer(tmp_path, port=0, instance_id="test-instance")
    server.serve_in_thread()
    time.sleep(0.05)
    try:
        client = _Client("127.0.0.1", server.port, load_secret(tmp_path))
        s, b = client.get("/status")
        assert s == 200, b
        assert b["policy_summary"]["rejected_pattern_count"] == 1, b["policy_summary"]
        assert b["policy_summary"]["user_added_pattern_count"] == 0, b["policy_summary"]
    finally:
        server.shutdown()


@pytest.mark.parametrize(("endpoint", "file_name", "answer_key", "loaded_as"), _POLICY_FILES)
def test_a_policy_file_an_entry_cannot_take_effect_in_is_refused_untouched(
    coordinator, client: _Client, endpoint: str, file_name: str, answer_key: str,
    loaded_as: str,
) -> None:
    """#284, on the wire: a file an earlier release broke with a plain
    ``- *.md`` line is refused with HTTP 400 naming the file, and left as it
    was, where the route used to append to it and answer ``ok``."""
    policy_file = coordinator.coordinator_root / ".coherence" / file_name
    policy_file.write_text("- runbook.md\n- *.md\n")
    s, b = client.post(endpoint, {"paths": ["ok.md"]})
    assert s == 400, b
    assert b["error"].startswith(f".coherence/{file_name} is not valid YAML"), b
    assert "nothing was written" in b["error"], b
    assert policy_file.read_text() == "- runbook.md\n- *.md\n"


@pytest.fixture
def strict_coordinator(tmp_path: Path):
    """A live coordinator whose policy holds ``data/**`` tracked and strict."""
    (tmp_path / ".coherence").mkdir()
    (tmp_path / ".coherence" / "tracked.yaml").write_text("- data/**\n")
    (tmp_path / ".coherence" / "strict_mode.yaml").write_text("- data/*.json\n")
    server = CoordinatorHTTPServer(tmp_path, port=0, instance_id="test-instance")
    server.serve_in_thread()
    try:
        yield server
    finally:
        server.shutdown()


@pytest.fixture
def strict_client(strict_coordinator) -> _Client:
    secret = load_secret(strict_coordinator.coordinator_root)
    assert secret is not None
    return _Client("127.0.0.1", strict_coordinator.port, secret)


@pytest.mark.parametrize("entry", ["data/a.json", "data/*.json", "data/**", "**", "*.json"])
def test_policy_untrack_refuses_an_entry_covering_a_strict_path(
    strict_coordinator, strict_client: _Client, entry: str
) -> None:
    """#261: an untrack entry — a literal path, the strict glob itself, a
    broader glob, or one spelled differently — that covers a path the live
    policy holds in strict mode is refused with the typed reason, naming the
    strict pattern, and the whole request writes nothing (the valid
    non-strict entry beside it included). The path stays strict."""
    s, b = strict_client.post("/policy/untrack", {"paths": [entry, "data/notes.txt", "/abs"]})
    assert s == 409, b
    assert b["ok"] is False
    assert b["reason"] == "untrack_strict_path"
    assert b["refused"] == [{"path": entry, "strict_patterns": ["data/*.json"]}]
    assert [r["path"] for r in b["rejected"]] == ["/abs"]
    assert "untrack_strict_path" in b["error"] and "restart" in b["error"]
    assert not (strict_coordinator.coordinator_root / ".coherence" / "ignored.yaml").exists()
    assert strict_coordinator.policy.is_strict_mode("data/a.json")
    assert strict_coordinator.policy.is_tracked("data/notes.txt")


def test_policy_untrack_decides_the_request_under_one_budget(
    strict_coordinator, strict_client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The handler decides a request's entries under one search budget, so
    the request answers within the CLI's timeout however many costly entries
    it carries. Once that budget runs out, a later entry is refused (the
    check errs toward refusing) and nothing is written."""
    # data/[0-9] covers nothing; only a search of about 460 steps shows it.
    # On a disk that folds names the search runs again folded, at twice the
    # cost, so the budget below is sized for a disk that folds nothing.
    monkeypatch.setattr(strict_coordinator, "fold_profile", FoldProfileResult(profile="none", status="classified"))
    monkeypatch.setattr(policy_module, "GLOB_INTERSECT_REQUEST_BUDGET", 700)
    s, b = strict_client.post("/policy/untrack", {"paths": ["data/[0-9]", "data/[0-8]"]})
    assert s == 409, b
    assert b["refused"] == [{"path": "data/[0-8]", "strict_patterns": ["data/*.json"]}]
    assert not (strict_coordinator.coordinator_root / ".coherence" / "ignored.yaml").exists()


def test_policy_untrack_of_a_non_strict_path_round_trips_on_a_strict_coordinator(
    strict_coordinator, strict_client: _Client
) -> None:
    """Control: an entry that covers no strict path untracks as before, and
    tracking it again restores it; the strict path is untouched throughout."""
    s, b = strict_client.post("/policy/untrack", {"paths": ["data/*.txt"]})
    assert s == 200 and b == {"ok": True, "removed": ["data/*.txt"], "rejected": []}
    assert not strict_coordinator.policy.is_tracked("data/notes.txt")
    assert strict_coordinator.policy.is_strict_mode("data/a.json")
    s, b = strict_client.post("/policy/track", {"paths": ["data/keep.txt"]})
    assert s == 200 and b["added"] == ["data/keep.txt"]
    # Ignore still wins over track for a non-strict path (unchanged semantics).
    assert not strict_coordinator.policy.is_tracked("data/keep.txt")
    assert strict_coordinator.policy.is_strict_mode("data/a.json")


@pytest.mark.parametrize(
    ("endpoint", "entry"),
    [("/policy/track", "runbook.md"), ("/policy/untrack", "data/*.txt")],
)
def test_a_reload_after_a_hand_edit_keeps_the_strict_path_enforced(
    strict_coordinator, strict_client: _Client, endpoint: str, entry: str
) -> None:
    """The hot reload behind /policy/track and /policy/untrack never narrows
    strict enforcement: removing the strict and tracked entries from disk and
    then running either verb (here an untrack of a non-strict glob, which is
    accepted) leaves the strict path tracked and strict until a restart.
    Reverting either handler to a plain reload from disk ends enforcement."""
    root = strict_coordinator.coordinator_root
    (root / ".coherence" / "strict_mode.yaml").write_text("")
    (root / ".coherence" / "tracked.yaml").write_text("")
    s, _ = strict_client.post(endpoint, {"paths": [entry]})
    assert s == 200
    assert strict_coordinator.policy.is_strict_mode("data/a.json")
    assert strict_coordinator.policy.is_tracked("data/a.json")
    if endpoint == "/policy/track":
        assert strict_coordinator.policy.is_tracked(entry)


def test_a_stale_cas_on_a_strict_path_ignored_at_spawn_conflicts(tmp_path: Path) -> None:
    """The broader-ignore case on the wire: ``ignored.yaml`` carries ``**``
    when the coordinator starts. Strict wins over ignore, so the strict path
    is not answered on the untracked fast path: a post-edit-cas at
    expected_version 0 over a newer commit is a version_mismatch, not an
    accepted overwrite."""
    (tmp_path / ".coherence").mkdir()
    (tmp_path / ".coherence" / "tracked.yaml").write_text("- data/**\n")
    (tmp_path / ".coherence" / "strict_mode.yaml").write_text("- data/**\n")
    (tmp_path / ".coherence" / "ignored.yaml").write_text("- '**'\n")
    server = CoordinatorHTTPServer(tmp_path, port=0, instance_id="test-instance")
    server.serve_in_thread()
    try:
        client = _Client("127.0.0.1", server.port, load_secret(tmp_path))
        writer = _sid("ign-writer")
        v = _occ_seed_shared(client, writer, "data/x.json", _hash("ign-v1"))
        assert v >= 1, "the strict path is version-tracked despite the ignore"
        s, b = client.post("/hooks/post-edit-cas", {
            "session_id": writer, "path": "data/x.json", "success": True,
            "content_hash": _hash("ign-v2"), "expected_version": v,
        })
        assert s == 200 and b == {"ok": True, "version": v + 1}, b
        peer = _sid("ign-peer")
        s, b = client.post("/hooks/post-edit-cas", {
            "session_id": peer, "path": "data/x.json", "success": True,
            "content_hash": _hash("ign-stale"), "expected_version": 0,
        })
        assert s == 200 and b.get("ok") is False, b
        assert _artifact_version(server, "data/x.json") == v + 1
    finally:
        server.shutdown()


def test_a_glob_led_track_keeps_a_strict_path_enforced_after_a_restart(tmp_path: Path) -> None:
    """#284 + #261: tracking a ``*``-led glob on a coordinator that holds
    ``data/**`` strict leaves the strict path enforced by the next coordinator
    on the workspace. The plain ``- *.md`` line stopped tracked.yaml parsing,
    so after a restart ``data/**`` was no longer tracked, strict mode (which
    needs tracked) no longer applied, and a stale CAS at expected_version 0
    overwrote a newer commit with nothing raised."""
    (tmp_path / ".coherence").mkdir()
    (tmp_path / ".coherence" / "tracked.yaml").write_text("- data/**\n")
    (tmp_path / ".coherence" / "strict_mode.yaml").write_text("- data/**\n")
    first = CoordinatorHTTPServer(tmp_path, port=0, instance_id="test-instance")
    first.serve_in_thread()
    time.sleep(0.05)
    try:
        client = _Client("127.0.0.1", first.port, load_secret(tmp_path))
        s, b = client.post("/policy/track", {"paths": ["*.md"]})
        assert s == 200 and b["added"] == ["*.md"], b
    finally:
        first.shutdown()

    server = CoordinatorHTTPServer(tmp_path, port=0, instance_id="test-instance")
    server.serve_in_thread()
    time.sleep(0.05)
    try:
        client = _Client("127.0.0.1", server.port, load_secret(tmp_path))
        writer = _sid("restart-writer")
        v = _occ_seed_shared(client, writer, "data/x.json", _hash("restart-v1"))
        s, b = client.post("/hooks/post-edit-cas", {
            "session_id": writer, "path": "data/x.json", "success": True,
            "content_hash": _hash("restart-v2"), "expected_version": v,
        })
        assert s == 200 and b == {"ok": True, "version": v + 1}, b
        s, b = client.post("/hooks/post-edit-cas", {
            "session_id": _sid("restart-peer"), "path": "data/x.json", "success": True,
            "content_hash": _hash("restart-stale"), "expected_version": 0,
        })
        assert s == 200 and b.get("ok") is False, b
        assert _artifact_version(server, "data/x.json") == v + 1
        assert server.policy.is_strict_mode("data/x.json")
        assert server.policy.is_tracked("notes.md")
    finally:
        server.shutdown()


# ----------------------------------------------------------------------
# /status
# ----------------------------------------------------------------------


def test_status_includes_tracked_artifacts_and_sessions(client: _Client) -> None:
    """Default (minimal) tier surfaces tracked artifacts + sessions +
    counters + coordinator_pid; the absolute workspace root stays gated
    behind ``?detail=full`` per R12.

    P1 #7: coordinator_pid was moved out of minimal in Unit 6 R12 and
    restored here — pid is public on POSIX (any `ps` invocation lists
    it) so it does not exceed the threat model's accepted disclosure,
    and operators rely on it to verify "is the coordinator I think is
    running actually mine".

    R6: the session row is keyed on ``agent_id`` here, not ``agent_name`` —
    the name embeds the raw session id and is null below the operator tier.
    The name itself is asserted at the full tier by
    ``test_status_operator_tier_still_names_the_session``."""
    a_sid = _sid("A")
    client.post("/hooks/pre-read", {"session_id": a_sid, "path": "plan.md"})
    client.post("/hooks/pre-edit", {"session_id": a_sid, "path": "spec.md"})
    s, b = client.get("/status")
    assert s == 200
    tracked_paths = {a["path"] for a in b["tracked_artifacts"]}
    assert "plan.md" in tracked_paths
    assert "spec.md" in tracked_paths
    sessions = {sess["agent_id"] for sess in b["sessions"]}
    assert str(session_to_agent_id(a_sid)) in sessions
    # AC-02: canonical field; old _s alias also present for one release.
    assert b["coordinator_uptime_seconds"] > 0
    assert b["coordinator_uptime_s"] == b["coordinator_uptime_seconds"]
    assert "policy_summary" in b
    # Minimal tier: absolute root sentinel'd; pid is present (P1 #7 reversion).
    assert b.get("detail") == "minimal"
    assert b.get("coordinator_root") == "."
    assert b.get("coordinator_pid") == os.getpid()


# ----------------------------------------------------------------------
# Malformed input
# ----------------------------------------------------------------------


def test_malformed_json_body_returns_400(coordinator) -> None:
    secret = load_secret(coordinator.coordinator_root)
    url = f"http://127.0.0.1:{coordinator.port}/hooks/pre-read"
    req = urlrequest.Request(
        url, data=b"{not json", method="POST",
        headers={
            "Authorization": f"Bearer {secret}",
            "Host": "127.0.0.1",
            "Content-Type": "application/json",
        },
    )
    try:
        urlrequest.urlopen(req, timeout=5)
        assert False, "expected 400"
    except urlerror.HTTPError as e:
        assert e.code == 400


def test_body_not_object_returns_400(client: _Client) -> None:
    # JSON list at top level, not object
    url = f"http://127.0.0.1:{client.base.rsplit(':', 1)[1]}/hooks/pre-read"  # rebuild
    secret = client.headers["Authorization"][len("Bearer "):]
    req = urlrequest.Request(
        url, data=b"[1,2,3]", method="POST",
        headers={
            "Authorization": f"Bearer {secret}",
            "Host": "127.0.0.1",
            "Content-Type": "application/json",
        },
    )
    try:
        urlrequest.urlopen(req, timeout=5)
        assert False, "expected 400"
    except urlerror.HTTPError as e:
        assert e.code == 400


# ----------------------------------------------------------------------
# Heartbeat invariant
# ----------------------------------------------------------------------


def test_a_tracked_hook_call_records_the_heartbeat(coordinator, client: _Client) -> None:
    """A pre-read or pre-edit of a tracked path records the calling session's heartbeat."""
    hb_sid = _sid("hb-session")
    agent_id = session_to_agent_id(hb_sid)
    assert coordinator.registry.last_heartbeat_tick(agent_id) is None
    client.post("/hooks/pre-read",
                {"session_id": hb_sid, "path": "CLAUDE.md"})
    after_pre_read = coordinator.registry.last_heartbeat_tick(agent_id)
    assert after_pre_read is not None
    time.sleep(1.1)  # ensure monotonic tick advances
    client.post("/hooks/pre-edit", {"session_id": hb_sid, "path": "CLAUDE.md"})
    after_pre_edit = coordinator.registry.last_heartbeat_tick(agent_id)
    assert after_pre_edit >= after_pre_read


# ----------------------------------------------------------------------
# Per-invocation variation in warning templates (strict-mode future-proofing)
# ----------------------------------------------------------------------


def test_stale_warnings_vary_per_invocation(client: _Client) -> None:
    """Two back-to-back stale-read responses for the same artifact must
    have DIFFERENT additionalContext text (timestamp varies). This is the
    strict-mode-future-proofing constraint — when v0.2 flips allow → deny,
    the varying reason structurally prevents the §13.5 retry loop."""
    client.post("/hooks/pre-read", {"session_id": _sid("A"), "path": "plan.md"})
    client.post("/hooks/pre-edit", {"session_id": _sid("B"), "path": "plan.md"})
    client.post("/hooks/post-edit",
                {"session_id": _sid("B"), "path": "plan.md",
                 "content_hash": _hash("h2"), "success": True})

    _, body1 = client.post("/hooks/pre-read",
                           {"session_id": _sid("A"), "path": "plan.md"})
    time.sleep(0.05)  # ensure clock advances
    # Invalidate A again so the second response is also stale
    client.post("/hooks/pre-edit", {"session_id": _sid("B"), "path": "plan.md"})
    client.post("/hooks/post-edit",
                {"session_id": _sid("B"), "path": "plan.md",
                 "content_hash": _hash("h3"), "success": True})
    _, body2 = client.post("/hooks/pre-read",
                           {"session_id": _sid("A"), "path": "plan.md"})

    msg1 = body1["hookSpecificOutput"]["additionalContext"]
    msg2 = body2["hookSpecificOutput"]["additionalContext"]
    # Same shape, different text — the version delta differs at minimum.
    assert msg1 != msg2, "warning templates must vary per invocation for v0.2 strict-mode safety"


# ----------------------------------------------------------------------
# Concurrency
# ----------------------------------------------------------------------


# ----------------------------------------------------------------------
# A1 — Preemption notice (silent-grant-revocation surfacing)
# ----------------------------------------------------------------------


def test_a1_preemption_surfaces_on_victim_next_pre_read(client: _Client) -> None:
    """A1 load-bearing test (canonical phpmac scenario).

    Sequence: X pre-edits (holds E) → Y pre-edits (silently invalidates X) →
    X's next pre-read MUST surface a preemption notice naming Y + the
    artifact + when. Without this, X never learns its grant was revoked
    and X's content silently fails to land in the coordinator's view."""
    x = _sid("X"); y = _sid("Y")
    # X acquires EXCLUSIVE
    s, _ = client.post("/hooks/pre-edit", {"session_id": x, "path": "plan.md"})
    assert s == 200
    # Y preempts X (Y now holds E, X is INVALID, X received NO notification)
    s, _ = client.post("/hooks/pre-edit", {"session_id": y, "path": "plan.md"})
    assert s == 200
    # X's NEXT pre-read MUST surface the preemption via hookSpecificOutput
    status, body = client.post("/hooks/pre-read", {"session_id": x, "path": "plan.md"})
    assert status == 200, body
    assert "hookSpecificOutput" in body, (
        "X's next hook MUST inject the preemption notice into additionalContext; "
        f"got {body}"
    )
    out = body["hookSpecificOutput"]
    msg = out["additionalContext"]
    msg_lower = msg.lower()
    assert any(word in msg_lower for word in ("preempted", "revoked", "acquired by")), (
        f"prose should name the preemption explicitly; got: {msg}"
    )
    assert "plan.md" in msg
    assert session_to_agent_id(y).hex[:8] in msg, (
        f"prose should name the preempter's agent-id prefix; got: {msg}"
    )
    assert y[:8] not in msg, f"prose must not carry Y's session-id prefix; got: {msg}"


def test_a1_fresh_with_notice_preserves_version_field(client: _Client) -> None:
    """A1 × Unit 6: notice surfacing on the FRESH pre-read path must keep
    the additive ``version`` key alongside ``hookSpecificOutput``.

    Regression: the ``work_with_notice_surfacing`` wrapper rebuilt the
    fresh response as a literal dict, dropping ``version`` — an OCC
    writer sourcing expected_version from the read then CAS'd against 0
    and burned a wasted version_mismatch round-trip."""
    x = _sid("X"); y = _sid("Y")
    # X first-reads task.md — seeds v1 + grants SHARED, so the re-read
    # below (after the preemption on a DIFFERENT artifact) stays fresh.
    status, body = client.post("/hooks/pre-read",
                               {"session_id": x, "path": "task.md",
                                "content_hash": _hash("t1")})
    assert status == 200
    assert body == {"status": "fresh", "version": 1}
    # X acquires EXCLUSIVE on plan.md; Y pre-edits plan.md, silently
    # preempting X — a preemption notice queues for X.
    client.post("/hooks/pre-edit", {"session_id": x, "path": "plan.md"})
    client.post("/hooks/pre-edit", {"session_id": y, "path": "plan.md"})
    # X's next hook is a pre-read of task.md (still SHARED → fresh): the
    # wrapper drains the pending notice onto this fresh response.
    status, body = client.post("/hooks/pre-read",
                               {"session_id": x, "path": "task.md",
                                "content_hash": _hash("t1")})
    assert status == 200, body
    assert body.get("status") == "fresh", body
    assert "hookSpecificOutput" in body, (
        f"fresh pre-read after a preemption must surface the notice; got {body}"
    )
    msg = body["hookSpecificOutput"]["additionalContext"]
    assert "plan.md" in msg and session_to_agent_id(y).hex[:8] in msg, (
        f"notice prose should name the preempted artifact + preempter; got: {msg}"
    )
    assert body.get("version") == 1, (
        "fresh-with-notice response must preserve the Unit 6 version key "
        f"(OCC writers source expected_version from it); got {body}"
    )


def test_a1_forced_pre_edit_interleaving_notifies_exactly_the_displaced_holder(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A1/#450: the acquire result, rather than a pre-acquire snapshot, names
    the holder that was actually displaced under the registry lock."""
    import ccs.adapters.claude_code.coordinator_server as mod

    seed = _sid("forced-seed")
    path = "plan.md"
    status, _ = client.post(
        "/hooks/pre-read", {"session_id": seed, "path": path, "content_hash": _hash(path)}
    )
    assert status == 200
    status, _ = client.post("/hooks/session-stop", {"session_id": seed})
    assert status == 200

    original_holder = mod._exclusive_holder
    reads_complete = threading.Barrier(2)

    def force_read_interleaving(coordinator_arg, artifact_id, *, exclude_agent):
        holder = original_holder(
            coordinator_arg, artifact_id, exclude_agent=exclude_agent
        )
        reads_complete.wait(timeout=5)
        return holder

    # Keep the barrier at the pre-acquire read point: both requests finish their
    # collision read before either can enter service.write.
    monkeypatch.setattr(mod, "_exclusive_holder", force_read_interleaving)

    sessions = (_sid("forced-A"), _sid("forced-B"))
    results: dict[str, tuple[int, dict]] = {}
    results_lock = threading.Lock()

    def pre_edit(session_id: str) -> None:
        result = client.post("/hooks/pre-edit", {"session_id": session_id, "path": path})
        with results_lock:
            results[session_id] = result

    threads = [threading.Thread(target=pre_edit, args=(session_id,)) for session_id in sessions]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)
        assert not thread.is_alive(), f"pre-edit thread did not finish: {results}"

    assert set(results) == set(sessions), results
    assert all(status == 200 for status, _ in results.values()), results
    artifact_id = coordinator.registry.lookup_artifact_id_by_name(path)
    assert artifact_id is not None
    agent_ids = {session_to_agent_id(session_id) for session_id in sessions}
    states = {
        agent_id: coordinator.registry.get_agent_state(artifact_id, agent_id)
        for agent_id in agent_ids
    }
    losers = [agent_id for agent_id, state in states.items() if state == MESIState.INVALID]
    winners = [agent_id for agent_id, state in states.items() if state == MESIState.EXCLUSIVE]
    assert len(losers) == len(winners) == 1, states
    winner_session = next(
        session_id for session_id in sessions if session_to_agent_id(session_id) == winners[0]
    )
    winner_body = results[winner_session][1]
    loser_session = next(
        session_id for session_id in sessions if session_to_agent_id(session_id) == losers[0]
    )
    loser_pre_edit_body = results[loser_session][1]
    assert winner_body.get("collision") is True, winner_body
    winner_context = winner_body["hookSpecificOutput"]["additionalContext"]
    assert losers[0].hex[:8] in winner_context, winner_context
    assert loser_pre_edit_body.get("collision") is not True, loser_pre_edit_body
    status, loser_body = client.post(
        "/hooks/pre-read", {"session_id": loser_session, "path": path}
    )
    assert status == 200, loser_body
    notice_bodies = [
        body for body in (loser_pre_edit_body, loser_body)
        if "Coordinator notice" in body.get("hookSpecificOutput", {}).get("additionalContext", "")
    ]
    assert len(notice_bodies) == 1, (loser_pre_edit_body, loser_body)
    notice_context = notice_bodies[0]["hookSpecificOutput"]["additionalContext"]
    assert path in notice_context and "preempt" in notice_context.lower(), notice_context
    assert coordinator.registry.pop_pending_notices(losers[0]) == []


def test_a1_pre_edit_drops_a_holder_released_after_the_collision_lookup(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import ccs.adapters.claude_code.coordinator_server as mod

    holder = _sid("released-holder")
    editor = _sid("released-editor")
    path = "plan.md"
    status, _ = client.post("/hooks/pre-edit", {"session_id": holder, "path": path})
    assert status == 200
    artifact_id = coordinator.registry.lookup_artifact_id_by_name(path)
    assert artifact_id is not None

    original_holder = mod._exclusive_holder

    def release_after_lookup(coordinator_arg, looked_up_artifact_id, *, exclude_agent):
        result = original_holder(
            coordinator_arg, looked_up_artifact_id, exclude_agent=exclude_agent
        )
        assert result[0] == session_to_agent_id(holder)
        coordinator_arg.service.release_to_reader(ReleaseRequest(
            agent_id=result[0], artifact_id=looked_up_artifact_id, issued_at_tick=2,
        ))
        return result

    monkeypatch.setattr(mod, "_exclusive_holder", release_after_lookup)
    status, body = client.post("/hooks/pre-edit", {"session_id": editor, "path": path})

    assert status == 200, body
    assert body.get("ok") is True, body
    assert body.get("collision") is not True, body
    assert "hookSpecificOutput" not in body, body
    assert coordinator.registry.pop_pending_notices(session_to_agent_id(holder)) == []


def test_a1_preemption_notice_surfaces_for_modified_holder(client: _Client, coordinator) -> None:
    editor = _sid("modified-holder")
    preempter = _sid("modified-preempter")
    path = "plan.md"

    status, _ = client.post("/hooks/pre-edit", {"session_id": editor, "path": path})
    assert status == 200
    status, body = client.post(
        "/hooks/post-edit",
        {"session_id": editor, "path": path, "content_hash": _hash("edited"), "success": True},
    )
    assert status == 200, body
    artifact_id = coordinator.registry.lookup_artifact_id_by_name(path)
    assert artifact_id is not None
    editor_id = session_to_agent_id(editor)
    assert coordinator.registry.get_agent_state(artifact_id, editor_id) == MESIState.MODIFIED

    status, body = client.post("/hooks/pre-edit", {"session_id": preempter, "path": path})
    assert status == 200, body
    assert body.get("collision") is True, body
    assert editor_id.hex[:8] in body["hookSpecificOutput"]["additionalContext"]

    status, body = client.post("/hooks/pre-read", {"session_id": editor, "path": path})
    assert status == 200, body
    context = body.get("hookSpecificOutput", {}).get("additionalContext", "")
    assert "Coordinator notice" in context and "preempt" in context.lower(), context
    assert session_to_agent_id(preempter).hex[:8] in context, context


def test_a1_preemption_surfaces_on_victim_next_pre_edit(client: _Client) -> None:
    """A1: surface preemption even when X's next hook is pre-edit, not pre-read."""
    x = _sid("X"); y = _sid("Y")
    client.post("/hooks/pre-edit", {"session_id": x, "path": "plan.md"})
    client.post("/hooks/pre-edit", {"session_id": y, "path": "plan.md"})
    status, body = client.post("/hooks/pre-edit", {"session_id": x, "path": "plan.md"})
    assert status == 200
    # pre-edit response shape: either {ok: true} OR hookSpecificOutput for collision/preemption
    assert "hookSpecificOutput" in body, (
        "pre-edit after being preempted MUST inject the notice; got {}"
    ).format(body)
    msg = body["hookSpecificOutput"]["additionalContext"]
    msg_lower = msg.lower()
    assert any(w in msg_lower for w in ("preempted", "revoked")), (
        f"prose should name the preemption; got: {msg}"
    )


def test_a1_preemption_surfaces_in_post_edit_failure_reason(client: _Client) -> None:
    """A1: when X tries to post-edit after being silently preempted, the
    failure response MUST name the preempter (not just generic CoherenceError)."""
    x = _sid("X"); y = _sid("Y")
    client.post("/hooks/pre-edit", {"session_id": x, "path": "plan.md"})
    client.post("/hooks/pre-edit", {"session_id": y, "path": "plan.md"})  # preempts X
    s, body = client.post("/hooks/post-edit",
                           {"session_id": x, "path": "plan.md",
                            "content_hash": _hash("h"), "success": True})
    assert s == 200
    assert body.get("ok") is False, f"post-edit on preempted grant must fail; got {body}"
    reason = body.get("reason", "")
    reason_lower = reason.lower()
    assert any(w in reason_lower for w in ("preempted", "revoked", "acquired by")), (
        f"failure reason must name the preemption; got: {reason}"
    )
    assert session_to_agent_id(y).hex[:8] in reason, (
        f"reason should name the preempter's agent-id prefix; got: {reason}"
    )
    assert y[:8] not in reason, f"reason must not carry Y's session-id prefix; got: {reason}"


def test_a1_preemption_notice_consumed_after_one_surface(client: _Client) -> None:
    """A1: preemption notices are pop-and-clear — the victim sees the notice
    on their NEXT hook, but a subsequent hook (without a fresh preemption)
    sees fresh/normal response."""
    x = _sid("X"); y = _sid("Y")
    client.post("/hooks/pre-edit", {"session_id": x, "path": "plan.md"})
    client.post("/hooks/pre-edit", {"session_id": y, "path": "plan.md"})
    # First X hook after preemption: surfaces notice
    _, body1 = client.post("/hooks/pre-read", {"session_id": x, "path": "plan.md"})
    assert "hookSpecificOutput" in body1
    # Second X hook: notice is consumed; response is normal stale-read shape
    # (X is still INVALID on plan.md, so this will be stale, but NOT carry the
    # preemption notice text anymore — that was popped).
    _, body2 = client.post("/hooks/pre-read", {"session_id": x, "path": "plan.md"})
    if "hookSpecificOutput" in body2:
        msg2 = body2["hookSpecificOutput"]["additionalContext"]
        # The second message can carry a stale-read warning, but should NOT
        # repeat the preemption notice text.
        assert "preempted" not in msg2.lower() and "revoked" not in msg2.lower(), (
            f"preemption notice should be consumed after first surface; got: {msg2}"
        )


def test_a1_no_preemption_no_notice(client: _Client) -> None:
    """A1 negative: a session that's never been preempted gets no notice.

    Finding #24: the previous conditional `if 'hookSpecificOutput' in body`
    made this assertion unreachable (X was never preempted so the field is
    absent). Replace with an unconditional assertion: the response must be
    exactly {ok: True} with no hookSpecificOutput at all.
    """
    x = _sid("X")
    # X never preempted — pre-edit must return exactly {ok: True} with no
    # preemption output.
    s, body = client.post("/hooks/pre-edit", {"session_id": x, "path": "plan.md"})
    assert s == 200
    assert body.get("ok") is True, f"expected ok=True, got: {body!r}"
    assert "hookSpecificOutput" not in body, (
        f"pre-edit for a never-preempted session must not carry hookSpecificOutput; got: {body!r}"
    )


# ----------------------------------------------------------------------
# A1 hardening — adversarial review findings F1-F5
# ----------------------------------------------------------------------


def test_a1_stop_hook_surfaces_pending_notices(client: _Client) -> None:
    """F1 (P0): the canonical phpmac case — X preempted, X never fires
    another pre-event (model decided next action is a Bash/Grep, or turn
    just ends). Stop fires. Without this, X's notice orphans and X never
    learns. Fix: Stop pops + includes in response body."""
    x = _sid("X"); y = _sid("Y")
    # X holds E
    client.post("/hooks/pre-edit", {"session_id": x, "path": "plan.md"})
    # Y preempts X
    client.post("/hooks/pre-edit", {"session_id": y, "path": "plan.md"})
    # X's turn ends without another pre-event — Stop fires
    s, body = client.post("/hooks/session-stop", {"session_id": x})
    assert s == 200
    assert body["ok"] is True
    # Response body MUST include the preemption notices (telemetry-visible
    # in stream-json) so the silent-drop is impossible.
    assert "notices" in body, f"Stop response must surface pending notices; got {body}"
    notices = body["notices"]
    assert len(notices) >= 1
    # Notice references the preempted artifact + preempter
    notice = notices[0]
    assert notice["path"] == "plan.md"
    assert notice["preempter_agent_id"] == session_to_agent_id(y).hex


def test_a1_stop_hook_consumes_notices_no_orphan(client: _Client) -> None:
    """F1 consequence: Stop POPS notices, so they don't orphan if X never
    returns. After Stop, a subsequent pre-read by X shouldn't see the
    same notice text (already consumed at Stop)."""
    x = _sid("X"); y = _sid("Y")
    client.post("/hooks/pre-edit", {"session_id": x, "path": "plan.md"})
    client.post("/hooks/pre-edit", {"session_id": y, "path": "plan.md"})
    # Stop consumes
    _, stop_body = client.post("/hooks/session-stop", {"session_id": x})
    assert "notices" in stop_body and len(stop_body["notices"]) >= 1
    # X's hypothetical next-turn pre-read MUST NOT re-surface the same notice
    _, body = client.post("/hooks/pre-read", {"session_id": x, "path": "plan.md"})
    if "hookSpecificOutput" in body:
        msg = body["hookSpecificOutput"]["additionalContext"]
        # Notice was consumed at Stop; pre-read may still show stale-read
        # warning (X is INVALID) but should not contain preemption prose.
        # Keyed on the notice BLOCK's own header, not on the words
        # "preempted"/"revoked": since R8 the stale-read warning for a grant
        # handover says "was revoked" itself, so a bare word match can no
        # longer tell a re-surfaced notice from the ordinary stale prose --
        # it would fail on correct behaviour and, had the wording gone the
        # other way, would have passed on a real re-surfacing.
        assert "Coordinator notice" not in msg, (
            f"notice should be consumed at Stop; pre-read re-surfaced: {msg}"
        )
        assert "preempted/revoked by agent" not in msg, (
            f"notice should be consumed at Stop; pre-read re-surfaced: {msg}"
        )


def test_a1_prose_capped_under_10kb_with_many_notices(client: _Client) -> None:
    """F3 (P1): N preemption notices compound prose linearly. Cap at 4KB
    prose (~10KB total with prepended stale-read warnings). Coalesce
    after first 3 notices."""
    x = _sid("X")
    # Set up 20 artifacts under tracked paths, X holds E on all, then 20
    # other sessions each preempt X on a distinct artifact.
    paths = [f"docs/specs/preempt-{i:02d}.md" for i in range(20)]
    for path in paths:
        client.post("/hooks/pre-edit", {"session_id": x, "path": path})
    for i, path in enumerate(paths):
        attacker = _sid(f"attacker-{i}")
        client.post("/hooks/pre-edit", {"session_id": attacker, "path": path})
    # X's next hook will see 20 pending notices
    _, body = client.post("/hooks/pre-read",
                          {"session_id": x, "path": paths[0]})
    if "hookSpecificOutput" in body:
        msg = body["hookSpecificOutput"]["additionalContext"]
        # 10,000, not 10240. Claude Code routes every hook's
        # additionalContext through one helper that returns the string
        # unchanged only while `length <= 1e4`; above that it persists the
        # prose to a file and hands the model a ~2KB preview plus a path.
        # 10240 is 10 KiB where the platform means 10,000, so this assertion
        # permitted 240 bytes the platform would have offloaded. The Node
        # sibling asserts the same figure on both its surfaces. Note the
        # platform counts UTF-16 code units while this counts UTF-8 bytes,
        # which is the stricter direction for prose carrying "⚠"/"•"/"—".
        assert len(msg.encode("utf-8")) <= 10_000, (
            f"additionalContext should fit in the 10,000-byte platform cap; "
            f"got {len(msg.encode('utf-8'))} bytes"
        )
        # And the message should mention coalescing (e.g., "and N more")
        # so the model knows there are unsurfaced notices.
        # Permit "more" or "additional" or a count expression
        assert any(w in msg.lower() for w in ("more", "additional", "(...)")), (
            f"prose should signal coalescing when notices truncated; got: {msg}"
        )


def test_a1_orphan_notices_evicted_after_ttl(coordinator) -> None:
    """F2 (P1): orphan notices (victim session never returns to pop) are
    eventually evicted to bound state growth. Registry exposes
    evict_stale_notices(max_age_sec) for the lifecycle sweep."""
    import time

    # Create a notice manually with an old timestamp
    from uuid import uuid4
    victim = uuid4()
    preempter = uuid4()
    # Need an artifact_id that exists (FK)
    from ccs.core.types import Artifact
    art = Artifact(id=uuid4(), name="orphan-test.md", version=1, content_hash="h")
    coordinator.registry.register_artifact(art, content="")
    coordinator.registry.record_preemption_notice(
        victim_agent_id=victim,
        artifact_id=art.id,
        preempter_agent_id=preempter,
        preempted_at_unix_ts=time.time() - 3600,  # 1 hour old
    )
    # Sanity: notice present
    notices = coordinator.registry.pop_pending_notices(victim)
    coordinator.registry.record_preemption_notice(  # re-record after pop drained
        victim_agent_id=victim,
        artifact_id=art.id,
        preempter_agent_id=preempter,
        preempted_at_unix_ts=time.time() - 3600,
    )
    # Evict everything older than 30 minutes
    evicted = coordinator.registry.evict_stale_notices(max_age_sec=1800)
    assert evicted >= 1, f"expected to evict the 1-hour-old notice; evicted {evicted}"
    # Now empty
    assert coordinator.registry.pop_pending_notices(victim) == []


def test_a1_upsert_uses_wall_clock_not_commit_order(coordinator) -> None:
    """F5 (P3): UPSERT must keep the most-recent-by-WALL-CLOCK notice,
    not the most-recent-by-COMMIT-order. If Y commits at clock=100 but
    Z commits later at clock=99 (out-of-order), the row stays at Y's
    record (later wall-clock)."""
    from uuid import uuid4

    from ccs.core.types import Artifact
    victim = uuid4()
    art = Artifact(id=uuid4(), name="upsert-test.md", version=1, content_hash="h")
    coordinator.registry.register_artifact(art, content="")
    y = uuid4(); z = uuid4()
    # Record Y at clock=100 (later in wall-clock)
    coordinator.registry.record_preemption_notice(
        victim_agent_id=victim, artifact_id=art.id,
        preempter_agent_id=y, preempted_at_unix_ts=100.0,
    )
    # Then record Z at clock=50 (earlier in wall-clock, later in commit order)
    coordinator.registry.record_preemption_notice(
        victim_agent_id=victim, artifact_id=art.id,
        preempter_agent_id=z, preempted_at_unix_ts=50.0,
    )
    # The remaining notice should be Y's (later wall-clock wins)
    notices = coordinator.registry.pop_pending_notices(victim)
    assert len(notices) == 1
    artifact_id, preempter, ts = notices[0]
    assert preempter == y, f"expected Y (later wall-clock) to win, got {preempter}"
    assert ts == 100.0


# ----------------------------------------------------------------------
# Boundary validators (A2 + A3 + A8 — adversarial review hardening)
# ----------------------------------------------------------------------


@pytest.mark.parametrize("bad_session", [
    "A",            # not UUID
    "12345",        # not UUID
    "11111111-1111-4111-8111",  # too short
    "11111111-1111-4111-8111-1111111111111",  # too long
    "ggggggg1-1111-4111-8111-111111111111",   # non-hex
    "",
    None,
    123,
])
def test_invalid_session_id_returns_400(client: _Client, bad_session: Any) -> None:
    """A3: every handler rejects non-UUID session_id with 400."""
    status, body = client.post("/hooks/pre-read",
                                {"session_id": bad_session, "path": "CLAUDE.md"})
    assert status == 400


@pytest.mark.parametrize("bad_path", [
    "/etc/passwd",                  # absolute
    "../../.env",                   # traversal
    "subdir/../../etc/passwd",      # traversal mid-string
    "plan.md\n[SYSTEM] inject",     # newline injection (Adv #11)
    "plan.md\rrogue",               # carriage return
    "plan.md\x1b[31mred",            # ANSI escape
    "plan.md\x00null",               # null byte
    "x" * 2000,                      # over MAX_PATH_LEN
])
def test_invalid_path_returns_400(client: _Client, bad_path: str) -> None:
    """A2: every handler rejects invalid paths with 400."""
    status, body = client.post("/hooks/pre-read",
                                {"session_id": _sid("s"), "path": bad_path})
    assert status == 400


def test_pre_edit_rejects_invalid_path(client: _Client) -> None:
    status, body = client.post("/hooks/pre-edit",
                                {"session_id": _sid("s"), "path": "/etc/passwd"})
    assert status == 400


def test_post_edit_requires_valid_content_hash_on_success(client: _Client) -> None:
    """A8: post-edit with success:true MUST have a valid 64-hex content_hash."""
    s, _ = client.post("/hooks/pre-edit", {"session_id": _sid("Q"), "path": "plan.md"})
    assert s == 200
    # Missing content_hash → 400
    status, body = client.post("/hooks/post-edit",
                                {"session_id": _sid("Q"), "path": "plan.md", "success": True})
    assert status == 400
    # Malformed content_hash → 400
    status, body = client.post("/hooks/post-edit",
                                {"session_id": _sid("Q"), "path": "plan.md",
                                 "content_hash": "lol-not-a-hash", "success": True})
    assert status == 400
    # Empty content_hash → 400
    status, body = client.post("/hooks/post-edit",
                                {"session_id": _sid("Q"), "path": "plan.md",
                                 "content_hash": "", "success": True})
    assert status == 400


def test_post_edit_allows_missing_hash_on_failure(client: _Client) -> None:
    """A8: post-edit with success:false does NOT require content_hash —
    the release path doesn't use the hash."""
    client.post("/hooks/pre-edit", {"session_id": _sid("F"), "path": "plan.md"})
    status, body = client.post("/hooks/post-edit",
                                {"session_id": _sid("F"), "path": "plan.md", "success": False})
    assert status == 200
    assert body.get("released") is True


def test_pre_read_rejects_malformed_content_hash(client: _Client) -> None:
    """A8: content_hash is optional on pre-read but if present must be 64 hex."""
    status, body = client.post("/hooks/pre-read",
                                {"session_id": _sid("X"), "path": "plan.md",
                                 "content_hash": "garbage"})
    assert status == 400


def test_pre_read_allows_missing_content_hash(client: _Client) -> None:
    """A8: missing content_hash is permitted on pre-read."""
    status, body = client.post("/hooks/pre-read",
                                {"session_id": _sid("X"), "path": "plan.md"})
    assert status == 200


def test_secret_file_mode_is_0600_atomically(tmp_path: Path) -> None:
    """Bonus 1: secret is created with mode 0600 atomically (O_CREAT|O_EXCL),
    no mode-0644 window between write and chmod. Exercises ensure_secret
    directly to avoid the HTTPServer.shutdown deadlock when serve_in_thread
    was never called."""
    import os
    import stat

    from ccs.adapters.claude_code.auth import ensure_secret

    token = ensure_secret(tmp_path)
    assert token
    assert len(token) == 64  # 32-byte hex
    secret_file = tmp_path / ".coherence" / "hook.secret"
    assert secret_file.is_file()
    mode = stat.S_IMODE(os.stat(secret_file).st_mode)
    assert mode == 0o600, f"expected 0o600, got {oct(mode)}"
    # Idempotent on second call: returns same token, no exception.
    assert ensure_secret(tmp_path) == token


def test_warning_includes_warning_generated_at_field(client: _Client) -> None:
    """A5: stale-read summary includes both last_writer_at_unix_ts (real
    write tick from registry) AND warning_generated_at_unix_ts (handler now())."""
    a = _sid("A"); b = _sid("B")
    client.post("/hooks/pre-read", {"session_id": a, "path": "plan.md"})
    client.post("/hooks/pre-edit", {"session_id": b, "path": "plan.md"})
    client.post("/hooks/post-edit", {"session_id": b, "path": "plan.md",
                                       "content_hash": _hash("h2"), "success": True})
    _, body = client.post("/hooks/pre-read", {"session_id": a, "path": "plan.md"})
    summary = body["summary"]
    assert "last_writer_at_unix_ts" in summary
    assert "warning_generated_at_unix_ts" in summary
    # Generated-at is AFTER writer-at (handler runs after commit)
    assert summary["warning_generated_at_unix_ts"] >= summary["last_writer_at_unix_ts"]


def test_first_observation_prose_distinguishes_from_invalidated(client: _Client) -> None:
    """F1: first-observation warning prose says 'first time your session has
    observed' rather than 'you haven't read this version yet' (which falsely
    implies the session was previously behind)."""
    # Seed plan.md via session A at v1
    a = _sid("A")
    client.post("/hooks/pre-read", {"session_id": a, "path": "plan.md"})
    # Session B has never seen plan.md — first-pre-read returns stale because
    # B has no prior agent_state. Prose must reflect "first observation" not "previously behind".
    b = _sid("B")
    # Make plan.md v2 first so B's first observation is genuinely stale
    client.post("/hooks/pre-edit", {"session_id": a, "path": "plan.md"})
    client.post("/hooks/post-edit", {"session_id": a, "path": "plan.md",
                                       "content_hash": _hash("h1"), "success": True})
    _, body = client.post("/hooks/pre-read", {"session_id": b, "path": "plan.md"})
    if "hookSpecificOutput" in body:
        msg = body["hookSpecificOutput"]["additionalContext"]
        assert "first time your session has observed" in msg, (
            f"prose should distinguish first-observation from invalidation; got: {msg}"
        )
        # And NOT the old misleading framing
        assert "you haven't read this version yet" not in msg


def test_status_no_deadlock_under_concurrent_registration(client: _Client) -> None:
    """A4: /status iteration won't raise 'dict changed size during iteration'
    when concurrent pre-reads from new sessions are firing."""
    stop = threading.Event()
    errors: list[Exception] = []

    def churner() -> None:
        i = 0
        while not stop.is_set():
            try:
                client.post("/hooks/pre-read",
                            {"session_id": _sid(f"churn-{i}"), "path": "plan.md"})
            except Exception as e:
                errors.append(e)
            i += 1

    threads = [threading.Thread(target=churner) for _ in range(4)]
    for t in threads: t.start()
    try:
        for _ in range(20):
            s, _ = client.get("/status")
            assert s == 200, "status returned non-200 under churn"
    finally:
        stop.set()
        for t in threads: t.join(timeout=2.0)
    assert not errors, f"churner threads hit errors: {errors[:3]}"


def test_concurrent_pre_read_no_deadlock(client: _Client) -> None:
    """8 concurrent pre-read requests on distinct sessions — all succeed.

    v0.1.1 KTD-G item 2 caps handler concurrency at HANDLER_CONCURRENCY_LIMIT
    (= pool_size × 2 = 8) per plugin docs/known-issues/
    2026-05-17-watchdog-races.md A7 mitigation. Requests above the limit
    receive HTTP 503 synchronously without spawning a handler thread.
    """
    results: list[int] = []

    def fire(i: int) -> None:
        s, _ = client.post("/hooks/pre-read",
                            {"session_id": _sid(f"conc-{i}"), "path": "CLAUDE.md"})
        results.append(s)

    threads = [threading.Thread(target=fire, args=(i,)) for i in range(8)]
    for t in threads: t.start()
    for t in threads: t.join()
    assert results == [200] * 8


def test_concurrent_pre_read_above_limit_returns_503(client: _Client) -> None:
    """v0.1.1 KTD-G item 2: requests above HANDLER_CONCURRENCY_LIMIT are
    rejected with 503, not silently queued. Fires 32 concurrent requests
    against a coordinator with limit=8; expects at least some 503s.

    Note: deterministic 503 emission requires slow-handler simulation —
    real handlers complete fast enough that the burst may serialize.
    This test asserts the contract (503 is possible above limit) by
    issuing far more requests than the limit in tight succession.
    """
    results: list[int] = []

    def fire(i: int) -> None:
        s, _ = client.post("/hooks/pre-read",
                            {"session_id": _sid(f"burst-{i}"), "path": "CLAUDE.md"})
        results.append(s)

    threads = [threading.Thread(target=fire, args=(i,)) for i in range(32)]
    for t in threads: t.start()
    for t in threads: t.join()
    # All responses must be valid HTTP codes; allowed values: 200 (handled)
    # or 503 (concurrency-overflowed). Anything else is a bug.
    assert all(r in (200, 503) for r in results), f"unexpected statuses: {results}"
    # At least one 200 must succeed (the limit allows some throughput).
    assert any(r == 200 for r in results)


# ======================================================================
# v0.1.1 KTD-N — H4 mitigation: /hooks/pre-bash + /hooks/pre-grep
# ======================================================================


def test_pre_bash_untracked_command_returns_fresh_fastpath(coordinator, client: _Client) -> None:
    """A Bash command that reads no tracked artifacts returns fresh
    without touching SQLite. Mirrors pre-read fast-path."""
    before = len(coordinator.registry.artifact_ids())
    status, body = client.post(
        "/hooks/pre-bash",
        {"session_id": _sid("A"), "command": "ls -la /etc"},
    )
    assert status == 200
    assert body == {"status": "fresh"}
    assert len(coordinator.registry.artifact_ids()) == before


def test_pre_bash_first_observation_returns_fresh(client: _Client) -> None:
    """KTD-9 first-observation seeding via Bash. `cat plan.md` on a fresh
    workspace seeds plan.md + grants SHARED + returns fresh."""
    status, body = client.post(
        "/hooks/pre-bash",
        {"session_id": _sid("A"), "command": "cat plan.md"},
    )
    assert status == 200
    assert body == {"status": "fresh"}


def test_pre_bash_after_peer_write_returns_stale(client: _Client) -> None:
    """H4 mitigation core test: session A's `bash cat plan.md` after a
    peer commit returns stale, NOT silent fresh. This is the gap KTD-N
    closes — without the Bash hook, A's bash-cat would bypass the
    coherence layer entirely (the H4 finding from v0.2 Phase 0)."""
    # A first-reads via pre-read.
    client.post("/hooks/pre-read", {"session_id": _sid("A"), "path": "plan.md", "content_hash": _hash("h1")})
    # B commits v2.
    client.post("/hooks/pre-edit", {"session_id": _sid("B"), "path": "plan.md"})
    client.post("/hooks/post-edit", {"session_id": _sid("B"), "path": "plan.md", "content_hash": _hash("h2"), "success": True})
    # A bash-cats plan.md → stale warning fires.
    status, body = client.post(
        "/hooks/pre-bash",
        {"session_id": _sid("A"), "command": "cat plan.md"},
    )
    assert status == 200
    assert body["status"] == "stale"
    assert "hookSpecificOutput" in body
    out = body["hookSpecificOutput"]
    assert out["hookEventName"] == "PreToolUse"
    assert out["permissionDecision"] == "allow"  # v0.1.1 warn-only per KTD-E
    assert "plan.md" in out["additionalContext"]
    assert "Bash command" in out["additionalContext"]
    assert body["stale_paths"] == ["plan.md"]


def test_pre_bash_warn_mode_never_returns_deny(client: _Client) -> None:
    """v0.1.1 invariant: pre-bash MUST NOT return deny (warn-only per KTD-E)."""
    client.post("/hooks/pre-read", {"session_id": _sid("A"), "path": "plan.md", "content_hash": _hash("h1")})
    client.post("/hooks/pre-edit", {"session_id": _sid("B"), "path": "plan.md"})
    client.post("/hooks/post-edit", {"session_id": _sid("B"), "path": "plan.md", "content_hash": _hash("h2"), "success": True})
    status, body = client.post(
        "/hooks/pre-bash",
        {"session_id": _sid("A"), "command": "cat plan.md"},
    )
    if "hookSpecificOutput" in body:
        assert body["hookSpecificOutput"]["permissionDecision"] != "deny"


def test_pre_bash_pipeline_with_tracked_arg(client: _Client) -> None:
    """`cat README.md || cat plan.md` — pipeline-split detection finds plan.md."""
    client.post("/hooks/pre-read", {"session_id": _sid("A"), "path": "plan.md", "content_hash": _hash("h1")})
    client.post("/hooks/pre-edit", {"session_id": _sid("B"), "path": "plan.md"})
    client.post("/hooks/post-edit", {"session_id": _sid("B"), "path": "plan.md", "content_hash": _hash("h2"), "success": True})
    status, body = client.post(
        "/hooks/pre-bash",
        {"session_id": _sid("A"), "command": "cat README.md || cat plan.md"},
    )
    assert status == 200
    assert body["status"] == "stale"
    assert "plan.md" in body["stale_paths"]


def test_pre_bash_missing_session_id_400(client: _Client) -> None:
    status, body = client.post("/hooks/pre-bash", {"command": "cat plan.md"})
    assert status == 400
    assert "session_id" in body["error"]


def test_pre_bash_empty_command_400(client: _Client) -> None:
    status, body = client.post("/hooks/pre-bash", {"session_id": _sid("A"), "command": ""})
    assert status == 400
    assert "command" in body["error"]


def test_pre_bash_oversized_command_413(client: _Client) -> None:
    big = "cat plan.md " + ("x" * 20_000)
    status, body = client.post("/hooks/pre-bash", {"session_id": _sid("A"), "command": big})
    assert status == 413


def test_pre_bash_grep_substring_no_false_positive(client: _Client) -> None:
    """Per KTD-N false-positive test: a literal quoted pattern that
    contains a tracked filename must NOT fire. `grep "cat plan.md" notes.txt`
    has plan.md inside the quoted search-pattern string, NOT as a file arg."""
    status, body = client.post(
        "/hooks/pre-bash",
        {"session_id": _sid("A"), "command": 'grep "cat plan.md is a tracked file" notes.txt'},
    )
    assert status == 200
    # notes.txt is not tracked; plan.md is inside a quoted string. No detection.
    assert body == {"status": "fresh"}


def test_pre_grep_no_tracked_artifacts_under_root_returns_fresh(client: _Client) -> None:
    """Empty workspace — grep over `src/` finds zero tracked artifacts."""
    status, body = client.post(
        "/hooks/pre-grep",
        {"session_id": _sid("A"), "search_root": "src"},
    )
    assert status == 200
    assert body == {"status": "fresh"}


def test_pre_grep_after_peer_write_returns_stale(client: _Client) -> None:
    """H4 mitigation for Grep: session A's grep over a directory
    containing peer-updated tracked artifacts returns stale."""
    # A first-reads plan.md (registers it).
    client.post("/hooks/pre-read", {"session_id": _sid("A"), "path": "plan.md", "content_hash": _hash("h1")})
    # B commits v2.
    client.post("/hooks/pre-edit", {"session_id": _sid("B"), "path": "plan.md"})
    client.post("/hooks/post-edit", {"session_id": _sid("B"), "path": "plan.md", "content_hash": _hash("h2"), "success": True})
    # A greps the workspace root (covers plan.md).
    status, body = client.post(
        "/hooks/pre-grep",
        {"session_id": _sid("A"), "search_root": ""},
    )
    assert status == 200
    assert body["status"] == "stale"
    assert "plan.md" in body["stale_paths"]
    assert "Grep search" in body["hookSpecificOutput"]["additionalContext"]


def test_pre_grep_missing_session_id_400(client: _Client) -> None:
    status, body = client.post("/hooks/pre-grep", {"search_root": ""})
    assert status == 400
    assert "session_id" in body["error"]


def test_pre_grep_path_traversal_400(client: _Client) -> None:
    status, body = client.post("/hooks/pre-grep", {"session_id": _sid("A"), "search_root": "../escape"})
    assert status == 400


# ======================================================================
# v0.1.1 KTD-G — watchdog A6/A7 hardening: queue gate + handler semaphore + counters
# ======================================================================


def test_status_includes_watchdog_counters_zeroed_at_startup(client: _Client) -> None:
    """KTD-G item 3 + KTD-J: /status surfaces watchdog/concurrency counters
    so silent degradation becomes observable. All zero immediately after spawn."""
    status, body = client.get("/status")
    assert status == 200
    assert body["watchdog_timeouts_total"] == 0
    assert body["watchdog_queue_overflows_total"] == 0
    assert body["handler_concurrency_overflows_total"] == 0


def test_a6_watchdog_timeout_increments_counter(coordinator, client: _Client) -> None:
    """A6 — handler timeout / sweep deadlock: when FuturesTimeout fires in
    _run_or_degrade, watchdog_timeouts_total increments and /status reflects it."""
    from concurrent.futures import TimeoutError as FuturesTimeout
    from unittest.mock import patch

    with patch.object(coordinator, "run_with_watchdog", side_effect=FuturesTimeout()):
        status, body = client.post("/hooks/pre-read",
                                    {"session_id": _sid("X"), "path": "plan.md"})
    # Degraded response per the existing _run_or_degrade contract.
    assert status == 200
    assert body.get("degraded") is True
    # Counter incremented.
    status, sbody = client.get("/status")
    assert sbody["watchdog_timeouts_total"] >= 1


def test_a7_watchdog_queue_overflow_returns_503(coordinator, client: _Client) -> None:
    """A7 — sweep-concurrent-write / shutdown-mid-sweep: when the watchdog
    ThreadPoolExecutor's _work_queue grows past WATCHDOG_QUEUE_LIMIT,
    _run_or_degrade returns HTTP 503 instead of submitting the task.
    Simulated via a stubbed qsize that reports overflow."""
    from unittest.mock import patch

    class _FakeQueue:
        @staticmethod
        def qsize() -> int:
            return 100  # well above the limit

    with patch.object(coordinator._watchdog, "_work_queue", _FakeQueue()):
        status, body = client.post("/hooks/pre-read",
                                    {"session_id": _sid("X"), "path": "plan.md"})
    assert status == 503
    assert body["error"] == "watchdog queue overloaded"
    # Counter incremented.
    status, sbody = client.get("/status")
    assert sbody["watchdog_queue_overflows_total"] >= 1


def test_handler_concurrency_limit_constant_matches_spec(client: _Client) -> None:
    """KTD-G item 2 invariant: HANDLER_CONCURRENCY_LIMIT = pool_size × 2.
    Locked at 8 in v0.1.1 (pool_size=4). If a future change adjusts the
    pool size, this test will fail loudly so the operator confirms the
    new concurrency cap is intentional."""
    from ccs.adapters.claude_code.coordinator_server import (
        _WATCHDOG_POOL_SIZE,
        HANDLER_CONCURRENCY_LIMIT,
        WATCHDOG_QUEUE_LIMIT,
    )

    assert _WATCHDOG_POOL_SIZE == 4
    assert HANDLER_CONCURRENCY_LIMIT == 8
    assert WATCHDOG_QUEUE_LIMIT == 8


# ----------------------------------------------------------------------
# #237 — a silent connection gives back its handler slot
# ----------------------------------------------------------------------


@pytest.fixture
def short_read_timeout_coordinator(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """A coordinator whose handlers drop a silent socket after 1 s, so a test
    can wait out the read timeout quickly. The handler class reads the
    constant when the server builds it."""
    from ccs.adapters.claude_code import coordinator_server

    monkeypatch.setattr(coordinator_server, "HANDLER_READ_TIMEOUT_SEC", 1.0, raising=False)
    server = CoordinatorHTTPServer(tmp_path, port=0, instance_id="test-instance")
    server.serve_in_thread()
    try:
        yield server
    finally:
        server.shutdown()


def _handler_slots_all_free(server: CoordinatorHTTPServer, budget_sec: float = 10.0) -> bool:
    """Whether every handler slot comes back within ``budget_sec``."""
    from ccs.adapters.claude_code.coordinator_server import HANDLER_CONCURRENCY_LIMIT

    deadline = time.monotonic() + budget_sec
    while time.monotonic() < deadline:
        if server._server._concurrency_sem._value == HANDLER_CONCURRENCY_LIMIT:
            return True
        time.sleep(0.02)
    return False


def _handler_slots_held(server: CoordinatorHTTPServer, count: int, budget_sec: float = 10.0) -> bool:
    """Whether ``count`` handler slots are held at once within ``budget_sec``."""
    from ccs.adapters.claude_code.coordinator_server import HANDLER_CONCURRENCY_LIMIT

    deadline = time.monotonic() + budget_sec
    while time.monotonic() < deadline:
        if HANDLER_CONCURRENCY_LIMIT - server._server._concurrency_sem._value >= count:
            return True
        time.sleep(0.002)
    return False


def _read_until_closed(sock, timeout_sec: float = 10.0) -> bytes:
    """Everything the coordinator sends before it closes ``sock``."""
    sock.settimeout(timeout_sec)
    reply = b""
    try:
        while chunk := sock.recv(65536):
            reply += chunk
    except TimeoutError:
        pytest.fail(f"the coordinator held the connection open for {timeout_sec:.0f} s")
    return reply


def test_idle_connections_give_back_their_handler_slots_after_the_read_timeout(
    short_read_timeout_coordinator,
) -> None:
    """#237: a connection takes a handler slot as soon as it is accepted, before
    it sends a byte. With no read timeout, HANDLER_CONCURRENCY_LIMIT connections
    that sent nothing held every slot until their owner closed them, and every
    request, hooks included, got 503. The read timeout drops them, so the
    coordinator serves again while their owner still holds them."""
    import socket

    from ccs.adapters.claude_code.coordinator_server import HANDLER_CONCURRENCY_LIMIT

    server = short_read_timeout_coordinator
    client = _Client("127.0.0.1", server.port, load_secret(server.coordinator_root))

    def status() -> object:
        try:
            return client.get("/status")[0]
        except OSError as exc:  # the overflow 503 can race the request's own write
            return type(exc).__name__

    idle: list[socket.socket] = []
    try:
        # The idle sockets hold every slot at once: proof the test filled them.
        # Each is opened once the last holds its slot, so the proof does not
        # depend on the listen backlog: a burst that overflows it has a SYN
        # dropped, Linux retries it after 1 s, the read timeout here, and the
        # first sockets time out before the last one connects.
        for opened in range(1, HANDLER_CONCURRENCY_LIMIT + 1):
            idle.append(socket.create_connection(("127.0.0.1", server.port)))
            assert _handler_slots_held(server, opened), "the idle sockets never filled the handler slots"

        deadline = time.monotonic() + 10.0
        while (answer := status()) != 200 and time.monotonic() < deadline:
            time.sleep(0.05)
        assert answer == 200, f"the coordinator still refused requests past the read timeout: {answer}"
        for sock in idle:
            sock.settimeout(5.0)
            assert sock.recv(1) == b"", "the coordinator left a silent connection open"
        assert _handler_slots_all_free(server), "a dropped connection kept its handler slot"
    finally:
        for sock in idle:
            sock.close()


def test_a_stalled_request_body_closes_its_connection_without_a_500(
    short_read_timeout_coordinator, caplog: pytest.LogCaptureFixture
) -> None:
    """#237: a request whose body never arrives held its slot until the client
    closed it. Its read now times out inside the route, where the
    dispatcher's catch-all would answer 500 "internal: TimeoutError" and log
    an ERROR; the connection is closed with no answer instead, as the stdlib
    does for a silent request line."""
    import socket

    server = short_read_timeout_coordinator
    secret = load_secret(server.coordinator_root)
    request = (
        "POST /hooks/pre-read HTTP/1.0\r\n"
        "Host: 127.0.0.1\r\n"
        f"Authorization: Bearer {secret}\r\n"
        "Content-Type: application/json\r\n"
        "Content-Length: 64\r\n"
        "\r\n"
        '{"session_id"'
    )
    with caplog.at_level(logging.ERROR, logger="ccs"):
        with socket.create_connection(("127.0.0.1", server.port)) as sock:
            sock.sendall(request.encode())
            reply = _read_until_closed(sock)
    assert reply == b"", f"expected the connection closed with no answer, got {reply[:120]!r}"
    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR] == []
    assert _handler_slots_all_free(server), "the stalled request kept its handler slot"


@pytest.mark.parametrize(
    "partial_request",
    [b"GET /status HTTP/1.0", b"GET /status HTTP/1.0\r\nHost: 127.0.0.1\r\n"],
    ids=["request-line", "headers"],
)
def test_a_stalled_request_line_or_headers_gives_back_its_slot(
    short_read_timeout_coordinator, caplog: pytest.LogCaptureFixture, partial_request: bytes
) -> None:
    """#237: a request that stops partway through its first line or its headers
    is dropped by the read timeout with no answer and no ERROR, and its slot
    comes back."""
    import socket

    server = short_read_timeout_coordinator
    with caplog.at_level(logging.ERROR, logger="ccs"):
        with socket.create_connection(("127.0.0.1", server.port)) as sock:
            sock.sendall(partial_request)
            reply = _read_until_closed(sock)
    assert reply == b"", f"expected the connection closed with no answer, got {reply[:120]!r}"
    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR] == []
    assert _handler_slots_all_free(server), "the stalled request kept its handler slot"


def _large_answer_request(
    server: CoordinatorHTTPServer, monkeypatch: pytest.MonkeyPatch, size: int
) -> bytes:
    """Register a route answering a JSON body of about ``size`` bytes, and
    return an authenticated request for it."""
    from ccs.adapters.claude_code import coordinator_server

    answer = {"blob": "x" * size}
    monkeypatch.setitem(
        coordinator_server._ROUTES, ("GET", "/test/large-answer"), lambda req, _: req._json(200, answer)
    )
    secret = load_secret(server.coordinator_root)
    return (
        "GET /test/large-answer HTTP/1.0\r\n"
        "Host: 127.0.0.1\r\n"
        f"Authorization: Bearer {secret}\r\n"
        "\r\n"
    ).encode()


def test_a_client_that_keeps_reading_gets_a_large_answer_whole(
    short_read_timeout_coordinator, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """#237: the handler timeout must not cut off a client that is still
    reading. A socket timeout bounds a whole sendall, so an answer written in
    one call was cut once it took longer than the timeout to drain, even to a
    client reading steadily; the client then saw a short body and took the
    coordinator for unavailable."""
    import socket

    server = short_read_timeout_coordinator
    request = _large_answer_request(server, monkeypatch, 3 << 20)
    with caplog.at_level(logging.ERROR, logger="ccs"):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16384)
            sock.connect(("127.0.0.1", server.port))
            sock.sendall(request)
            sock.settimeout(10.0)
            reply = b""
            # About 1.6 MB/s: the whole answer takes longer than the 1 s timeout.
            while chunk := sock.recv(32768):
                reply += chunk
                time.sleep(0.02)
    head, _, body = reply.partition(b"\r\n\r\n")
    assert head.startswith(b"HTTP/1.0 200"), head[:80]
    length = int(next(line.split(b":", 1)[1] for line in head.split(b"\r\n") if line.lower().startswith(b"content-length:")))
    assert len(body) == length, f"the answer was cut after {len(body)} of {length} bytes"
    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR] == []


def test_a_client_that_stops_reading_its_answer_is_dropped_without_an_error(
    short_read_timeout_coordinator, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """#237: a client that stops reading an answer larger than the socket
    buffers is dropped once a write makes no progress for the timeout. The
    write's timeout used to reach the dispatcher's catch-all, which logged an
    ERROR and wrote a 500 onto the stuck socket, holding the slot for a second
    timeout."""
    import socket

    server = short_read_timeout_coordinator
    request = _large_answer_request(server, monkeypatch, 16 << 20)
    with caplog.at_level(logging.ERROR, logger="ccs"):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            sock.connect(("127.0.0.1", server.port))
            sock.sendall(request)
            time.sleep(0.2)  # let the handler start writing before the slot check
            assert _handler_slots_all_free(server), "a client that stopped reading kept its handler slot"
    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR] == []


def test_handler_sockets_get_a_read_timeout_shorter_than_the_handler_deadline(coordinator) -> None:
    """#237: the stdlib sets no socket timeout unless the handler class names
    one, and a handler with none waits on a silent connection for as long as
    the peer keeps it open, holding its slot."""
    from ccs.adapters.claude_code.coordinator_server import HANDLER_TIMEOUT_SEC, _make_handler_class

    timeout = _make_handler_class(coordinator).timeout
    assert timeout is not None, "handler sockets have no read timeout"
    assert 0 < timeout < HANDLER_TIMEOUT_SEC


# ----------------------------------------------------------------------
# KTD-I (Unit 5 L2) — in-flight handler semaphore drain on shutdown
# ----------------------------------------------------------------------


def _await_in_flight_drain(
    coordinator: CoordinatorHTTPServer, timeout_sec: float = 1.0,
) -> None:
    """Wait for the in-flight counter to reach zero, failing on timeout.

    ``client.post`` returns as soon as the response body is read, but
    ``release_handler_slot`` runs in the dispatcher's ``finally`` block
    AFTER the response has been written. Between those two points the
    counter still reads 1 from the client's point of view — a window of
    microseconds on an idle machine, milliseconds on a loaded CI runner
    (REL-03's lock around the watchdog counters widens it further).

    Any test that samples the counter straight after a client call is
    therefore racing the server thread. The contract under test is that
    the finally block releases the slot — *eventually* zero, not zero by
    the next bytecode op — so wait for the drain rather than sampling
    it. Do NOT relax the assertion to ``<= 1`` instead: that stops
    pinning the release, which is the whole property.
    """
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if coordinator._in_flight == 0:
            return
        time.sleep(0.010)
    pytest.fail(
        f"in-flight counter never drained: expected 0 within "
        f"{timeout_sec}s, still at {coordinator._in_flight}"
    )


def test_i1_acquire_release_pair_balances_counter(tmp_path: Path) -> None:
    """Unit-level: acquire/release balance the in-flight counter; the
    drain condition is signalled on the zero transition."""
    srv = CoordinatorHTTPServer(tmp_path, port=0, instance_id="i1")
    try:
        assert srv._in_flight == 0
        assert srv.acquire_handler_slot() is True
        assert srv._in_flight == 1
        assert srv.acquire_handler_slot() is True
        assert srv._in_flight == 2
        srv.release_handler_slot()
        assert srv._in_flight == 1
        srv.release_handler_slot()
        assert srv._in_flight == 0
    finally:
        srv.shutdown()


def test_a_stop_right_after_a_request_takes_well_under_the_old_half_second(tmp_path: Path) -> None:
    """shutdown() waits for the accept loop to notice, and a served request
    restarts the loop's wait. At the stdlib's 0.5 s poll every stop after a
    request took about half a second; the coordinator polls every 50 ms.

    The short sleep lets the loop re-enter its wait first: without it, a stop
    can slip in before the loop goes back to sleep and return at once even at
    0.5 s (1-3 trials in 100 on CI). Measured on ubuntu-24.04, 100 trials per
    Python, idle and with three busy neighbours: the 50 ms poll stopped in at
    most 0.043 s, the 0.5 s poll in no less than 0.480 s.

    The median of five stops is judged, not each stop. On a loaded host the
    thread that called shutdown() can wait 0.2-0.3 s to run again after the
    loop wakes it, a stall the poll does not cause; one 50 ms stop took
    0.281 s on CI. Such stalls hit single stops, not most of five. On an
    8-thread Intel Mac (Python 3.13) with 48 busy neighbours beside xdist, the
    50 ms poll's median was at most 0.203 s in 301 runs (single stops up to
    0.38 s), the 0.5 s poll's at least 0.477 s in 140. Linux was not measured
    under that load."""
    stops: list[float] = []
    for trial in range(5):
        srv = CoordinatorHTTPServer(tmp_path / f"t{trial}", port=0, instance_id=f"stop-{trial}")
        srv.serve_in_thread()
        try:
            secret = load_secret(srv.coordinator_root)
            assert secret is not None
            _Client("127.0.0.1", srv.port, secret).get("/status")
            time.sleep(0.02)
        finally:
            started = time.monotonic()
            srv.shutdown()
            stops.append(time.monotonic() - started)
    assert statistics.median(stops) < 0.25, f"shutdown took {', '.join(f'{s:.3f}' for s in stops)} s"


def test_i2_acquire_denied_after_shutdown_started(tmp_path: Path) -> None:
    """Once ``_shutting_down`` flips, acquire_handler_slot returns False
    so the dispatcher 503s instead of touching a closing registry."""
    srv = CoordinatorHTTPServer(tmp_path, port=0, instance_id="i2")
    srv.serve_in_thread()
    try:
        # Manually flip the flag (mimics in-progress shutdown without
        # actually closing the registry, so we can keep poking).
        srv._shutting_down = True
        assert srv.acquire_handler_slot() is False
        assert srv._in_flight == 0
    finally:
        srv._shutting_down = False  # let shutdown() proceed normally
        srv.shutdown()


def test_i3_shutdown_waits_for_in_flight_handler(tmp_path: Path) -> None:
    """End-to-end: a long-running handler keeps the in-flight counter
    above zero; shutdown() must block on the drain until the handler
    returns rather than closing the registry under it."""
    srv = CoordinatorHTTPServer(tmp_path, port=0, instance_id="i3")
    srv.serve_in_thread()
    secret = load_secret(srv.coordinator_root)
    assert secret is not None
    client = _Client("127.0.0.1", srv.port, secret)

    # Simulate a slow handler by acquiring a slot from the test thread
    # (no real handler invoked — we only need to keep _in_flight > 0
    # for the drain to wait on).
    assert srv.acquire_handler_slot() is True

    shutdown_done = threading.Event()
    def shutdown_thread() -> None:
        srv.shutdown()
        shutdown_done.set()
    t = threading.Thread(target=shutdown_thread)
    t.start()

    # shutdown() should be blocked in the drain loop.
    assert not shutdown_done.wait(timeout=0.5), (
        "shutdown returned before the in-flight slot was released"
    )

    # Releasing the slot wakes the drain and lets shutdown complete.
    srv.release_handler_slot()
    assert shutdown_done.wait(timeout=2.0), "shutdown did not complete after drain"
    t.join(timeout=2.0)
    assert srv._in_flight_drain_timed_out is False
    del client  # silence unused-var lint


def test_i4_shutdown_drain_timeout_records_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If a handler stays in-flight past the drain timeout, shutdown
    closes the registry anyway and records the timeout for observability."""
    srv = CoordinatorHTTPServer(tmp_path, port=0, instance_id="i4")
    srv.serve_in_thread()

    # Keep an in-flight slot held for the duration of the test.
    assert srv.acquire_handler_slot() is True

    # Shrink the drain timeout so the test finishes in <1s.
    import ccs.adapters.claude_code.coordinator_server as mod
    monkeypatch.setattr(mod, "IN_FLIGHT_DRAIN_TIMEOUT_SEC", 0.1)
    try:
        srv.shutdown()
        assert srv._in_flight_drain_timed_out is True, (
            "drain timeout should set the observability flag"
        )
    finally:
        # Release the artificially-held slot so the test doesn't leak.
        srv.release_handler_slot()


def test_i5_dispatch_pairs_acquire_with_release(client: _Client, coordinator) -> None:
    """Integration: a normal pre-read request increments and decrements
    the in-flight counter exactly once, leaving it at zero on return.

    The zero check waits for the drain — see :func:`_await_in_flight_drain`
    for why sampling it straight after the response races the server
    thread."""
    assert coordinator._in_flight == 0
    status, _ = client.post(
        "/hooks/pre-read",
        {"session_id": _sid("i5"), "path": "CLAUDE.md"},
    )
    assert status == 200
    _await_in_flight_drain(coordinator)


def test_i6_dispatch_decrements_even_when_handler_raises(
    client: _Client, coordinator, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Defensive: if a handler raises mid-dispatch (becoming a 500), the
    finally block must still release the slot.

    Same drain wait as i5: the 500 is written by the ``except`` arm and
    the release happens in the ``finally`` that follows it, so the
    client can observe the response before the decrement lands."""
    import ccs.adapters.claude_code.coordinator_server as mod
    original = mod._ROUTES[("POST", "/hooks/pre-read")]

    def raising_handler(req, coord) -> None:
        raise RuntimeError("simulated handler failure")

    monkeypatch.setitem(mod._ROUTES, ("POST", "/hooks/pre-read"), raising_handler)
    try:
        assert coordinator._in_flight == 0
        status, _ = client.post(
            "/hooks/pre-read",
            {"session_id": _sid("i6"), "path": "CLAUDE.md"},
        )
        assert status == 500
        # Counter must have been decremented despite the exception.
        _await_in_flight_drain(coordinator)
    finally:
        mod._ROUTES[("POST", "/hooks/pre-read")] = original


# ----------------------------------------------------------------------
# R21 (Unit 6) — MAX_REQUEST_BODY_BYTES cap before rfile.read
# ----------------------------------------------------------------------


def test_r21_request_body_overflow_returns_413(coordinator) -> None:
    """A Content-Length header that exceeds MAX_REQUEST_BODY_BYTES must
    be rejected with 413 BEFORE the coordinator reads the body into
    memory — protects against single-request OOM by a hostile or buggy
    client inside the trust boundary."""
    import http.client

    from ccs.adapters.claude_code.auth import load_secret
    from ccs.adapters.claude_code.coordinator_server import MAX_REQUEST_BODY_BYTES

    secret = load_secret(coordinator.coordinator_root)
    assert secret is not None

    # Build the request manually to control Content-Length precisely.
    # We claim n+1 bytes but only send 1 byte — server must reject on
    # header alone, not after reading the (oversized) body.
    over_n = MAX_REQUEST_BODY_BYTES + 1
    conn = http.client.HTTPConnection("127.0.0.1", coordinator.port, timeout=5)
    try:
        conn.request(
            "POST", "/hooks/pre-read",
            body=b"x",  # intentional mismatch — header says oversized, body is tiny
            headers={
                "Authorization": f"Bearer {secret}",
                "Host": "127.0.0.1",
                "Content-Type": "application/json",
                "Content-Length": str(over_n),
            },
        )
        resp = conn.getresponse()
        assert resp.status == 413, (
            f"expected 413 for oversized Content-Length={over_n}; got {resp.status}"
        )
        body = json.loads(resp.read().decode("utf-8"))
        assert "exceeds" in body["error"].lower()
        assert str(over_n) in body["error"]
    finally:
        conn.close()


def test_r21_body_at_cap_accepted(coordinator) -> None:
    """Boundary: a body at exactly MAX_REQUEST_BODY_BYTES (still well
    over our real payload sizes) is accepted, not 413'd off."""
    from ccs.adapters.claude_code.auth import load_secret
    from ccs.adapters.claude_code.coordinator_server import MAX_REQUEST_BODY_BYTES

    secret = load_secret(coordinator.coordinator_root)
    assert secret is not None

    # Craft a JSON object whose serialized length equals the cap. We pad
    # the session_id label so the overall JSON hits the byte count.
    base = {"session_id": _sid("r21"), "path": "CLAUDE.md", "pad": ""}
    base_bytes = json.dumps(base).encode("utf-8")
    pad_len = MAX_REQUEST_BODY_BYTES - len(base_bytes)
    assert pad_len > 0
    base["pad"] = "x" * pad_len
    payload = json.dumps(base).encode("utf-8")
    assert len(payload) == MAX_REQUEST_BODY_BYTES

    client = _Client("127.0.0.1", coordinator.port, secret)
    # Use the raw urllib client to ensure we control Content-Length.
    url = f"http://127.0.0.1:{coordinator.port}/hooks/pre-read"
    req = urlrequest.Request(
        url, data=payload, method="POST",
        headers={
            "Authorization": f"Bearer {secret}",
            "Host": "127.0.0.1",
            "Content-Type": "application/json",
        },
    )
    with urlrequest.urlopen(req, timeout=5) as resp:
        # Server may 200 (fresh) or 400 (unknown extra fields are tolerated
        # — but the body must have been READ, proving the cap let it through).
        assert resp.status in (200, 400)
    del client  # silence unused-var lint


# ----------------------------------------------------------------------
# KTD-J (Unit 8) — telemetry counters
# ----------------------------------------------------------------------


def test_a8_per_endpoint_counters_increment_on_dispatch(client: _Client, coordinator) -> None:
    """5 pre-reads + 3 pre-edits + 3 post-edits + 1 session-stop must show
    up in the per-endpoint counter block of /status?detail=full."""
    for i in range(5):
        client.post(
            "/hooks/pre-read",
            {"session_id": _sid(f"j1-{i}"), "path": "plan.md"},
        )
    for i in range(3):
        client.post(
            "/hooks/pre-edit",
            {"session_id": _sid(f"j1-edit-{i}"), "path": f"path_{i}.md"},
        )
    for i in range(3):
        client.post(
            "/hooks/post-edit",
            {
                "session_id": _sid(f"j1-edit-{i}"),
                "path": f"path_{i}.md",
                "content_hash": _hash(f"h{i}"),
                "success": True,
            },
        )
    client.post(
        "/hooks/session-stop", {"session_id": _sid("j1-stop")}
    )

    s, b = client.request(
        "GET", "/status?detail=metrics",
    )
    assert s == 200
    counters = b["endpoint_counters"]
    assert counters["pre_read_total"] == 5
    assert counters["pre_edit_total"] == 3
    assert counters["post_edit_total"] == 3
    assert counters["session_stop_total"] == 1


def test_a8_status_counter_request_itself_increments(client: _Client, coordinator) -> None:
    """A /status call counts itself — the increment fires before the
    handler runs."""
    _, b1 = client.get("/status")
    _, b2 = client.get("/status")
    assert (
        b2["endpoint_counters"]["status_total"]
        > b1["endpoint_counters"]["status_total"]
    )


def test_a8_counters_reset_to_zero_on_fresh_coordinator(tmp_path: Path) -> None:
    """Counters are CACHE, not persistent state. A fresh coordinator
    instance starts with zeros even when state.db already exists."""
    srv = CoordinatorHTTPServer(tmp_path, port=0, instance_id="j3")
    try:
        snap = srv.endpoint_counters_snapshot()
        assert all(v == 0 for v in snap.values())
        assert srv._intra_task_acquire_release_total == 0
        assert srv._stale_warning_emitted_total == 0
        assert srv._stale_warning_reread_total == 0
    finally:
        srv.shutdown()


def test_a8_stale_emitted_and_reread_counters_track_warning_cycle(
    client: _Client, coordinator,
) -> None:
    """Two-session stale scenario: A reads, B writes, A re-reads → stale
    warning fires (emitted=1). A reads again with the same artifact →
    that's the re-read (reread=1)."""
    a = _sid("j4-A"); b = _sid("j4-B")
    client.post("/hooks/pre-read",
                {"session_id": a, "path": "plan.md", "content_hash": _hash("h1")})
    client.post("/hooks/pre-edit", {"session_id": b, "path": "plan.md"})
    client.post("/hooks/post-edit", {"session_id": b, "path": "plan.md",
                                     "content_hash": _hash("h2"), "success": True})
    # A re-reads — stale warning fires.
    s, body = client.post("/hooks/pre-read",
                          {"session_id": a, "path": "plan.md"})
    assert body["status"] == "stale"
    # A re-reads again (the re-read after the warning).
    client.post("/hooks/pre-read",
                {"session_id": a, "path": "plan.md"})

    _, status_body = client.get("/status?detail=metrics")
    assert status_body["stale_warning_emitted_total"] >= 1
    assert status_body["stale_warning_reread_total"] >= 1


def test_a8_intra_task_acquire_release_increments_on_successful_post_edit(
    client: _Client, coordinator,
) -> None:
    """A pre-edit followed by a successful post-edit on a tracked path
    must bump the intra-task acquire-release counter exactly once.
    Untracked paths fast-path through pre-edit/post-edit without
    acquiring E, so the counter is the load-bearing signal that fine-
    grained write protection was actually exercised."""
    sid = _sid("j5")
    before = coordinator._intra_task_acquire_release_total
    # plan.md matches the default tracked policy.
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    client.post("/hooks/post-edit",
                {"session_id": sid, "path": "plan.md",
                 "content_hash": _hash("j5"), "success": True})
    assert coordinator._intra_task_acquire_release_total == before + 1


def test_a8_failed_post_edit_does_not_increment_acquire_release(
    client: _Client, coordinator,
) -> None:
    """If post-edit reports failure, the counter does NOT increment —
    the contract is 'fine-grained write protection actually used', not
    'attempted'."""
    sid = _sid("j6")
    before = coordinator._intra_task_acquire_release_total
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    client.post("/hooks/post-edit",
                {"session_id": sid, "path": "plan.md",
                 "content_hash": _hash("j6"), "success": False})
    assert coordinator._intra_task_acquire_release_total == before


# ----------------------------------------------------------------------
# Unit 6 — OCC commit endpoint (/hooks/post-edit-cas)
# ----------------------------------------------------------------------


def _occ_seed_shared(client: _Client, sid: str, path: str, h: str) -> int:
    """OCC helper: pre-read a tracked path to register SHARED + seed the
    artifact, returning the coordinator's version (the OCC comparand).

    A first-observation read returns a fresh response carrying a top-level
    ``version``; a second session reading an already-seeded artifact (matching
    hash) falls through to the warn-mode stale response, which carries the
    version under ``summary.current_version`` (mirrors the production
    ``CoherentVolume._pre_read_version`` two-shape extraction)."""
    s, b = client.post("/hooks/pre-read",
                       {"session_id": sid, "path": path, "content_hash": h})
    assert s == 200, b
    if isinstance(b.get("version"), int):
        return b["version"]
    summary = b.get("summary")
    if isinstance(summary, dict) and isinstance(summary.get("current_version"), int):
        return summary["current_version"]
    raise AssertionError(f"pre-read surfaced no version for OCC: {b}")


def test_occ_commit_happy_path_bumps_version(client: _Client) -> None:
    """OCC commit (post-edit-cas) with a matching expected_version commits and
    returns the new version N+1 — WITHOUT a pre-edit EXCLUSIVE acquire."""
    sid = _sid("occ1")
    v = _occ_seed_shared(client, sid, "plan.md", _hash("occ1-v1"))  # v1
    s, b = client.post("/hooks/post-edit-cas",
                       {"session_id": sid, "path": "plan.md",
                        "success": True, "content_hash": _hash("occ1-v2"),
                        "expected_version": v})
    assert s == 200
    assert b == {"ok": True, "version": v + 1}


def _artifact_version(coordinator, path: str) -> int:
    """Read the coordinator's authoritative version for a tracked path."""
    aid = coordinator.registry.lookup_artifact_id_by_name(path)
    assert aid is not None
    art = coordinator.registry.get_artifact(aid)
    assert art is not None
    return art.version


def test_occ_commit_stale_version_conflicts_no_mutation(coordinator, client: _Client) -> None:
    """A stale expected_version → {ok:false, reason:'version_mismatch',
    current_version} — a clean typed conflict (NOT a degrade), no mutation."""
    a, b_sid = _sid("occA"), _sid("occB")
    v1 = _occ_seed_shared(client, a, "plan.md", _hash("v1"))      # A reads v1
    _occ_seed_shared(client, b_sid, "plan.md", _hash("v1"))       # B reads v1
    # A commits first → v2 (A wins).
    s, ba = client.post("/hooks/post-edit-cas",
                        {"session_id": a, "path": "plan.md", "success": True,
                         "content_hash": _hash("v2-A"), "expected_version": v1})
    assert ba == {"ok": True, "version": v1 + 1}
    after_a = _artifact_version(coordinator, "plan.md")

    # B commits with its now-stale expected_version (still v1) → version_mismatch.
    s, bb = client.post("/hooks/post-edit-cas",
                        {"session_id": b_sid, "path": "plan.md", "success": True,
                         "content_hash": _hash("v2-B-stale"), "expected_version": v1})
    assert s == 200
    assert bb["ok"] is False
    assert bb["reason"] == "version_mismatch"
    assert bb["current_version"] == after_a
    assert "degraded" not in bb  # a clean typed conflict, NOT a degrade
    # No mutation: B's stale commit did not bump the version past A's.
    assert _artifact_version(coordinator, "plan.md") == after_a


def test_occ_commit_corruption_expected_gt_current_raises_body(coordinator, client: _Client) -> None:
    """expected_version > current → corruption: commit_cas raises CoherenceError,
    the endpoint returns {ok:false, reason:<verbatim>} the client raises on."""
    sid = _sid("occCorrupt")
    _occ_seed_shared(client, sid, "plan.md", _hash("v1"))  # v1
    s, b = client.post("/hooks/post-edit-cas",
                       {"session_id": sid, "path": "plan.md", "success": True,
                        "content_hash": _hash("vN"), "expected_version": 999})
    assert s == 200
    assert b["ok"] is False
    assert "corruption" in b["reason"] or "commit_cas_corruption" in b["reason"]
    # No mutation on corruption.
    assert _artifact_version(coordinator, "plan.md") == 1


def test_occ_commit_caller_in_transient_returns_stable_reason(
    coordinator, client: _Client
) -> None:
    """AC2: a caller left mid-transient (a peer invalidated it between its read
    and its CAS) → {ok:false, reason:'caller_in_transient_state'} — a STABLE
    machine reason (NOT the exception's human message), so the client's retry
    classifier matches it exactly. The body also carries current_version so the
    client can advance its comparand. No mutation: this is a lost race."""
    from ccs.core.states import TransientState

    sid = _sid("occTransient")
    v = _occ_seed_shared(client, sid, "plan.md", _hash("v1"))  # caller SHARED@v1
    # Force the caller mid-transient on the coordinator (the registry shape a
    # peer's invalidating write leaves on a SHARED holder: SIA). commit_cas
    # rejects this as a retry-eligible precondition.
    aid = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    agent_id = session_to_agent_id(sid)
    coordinator.registry.set_agent_transient(
        aid, agent_id, TransientState.SIA, entered_tick=v
    )

    s, b = client.post(
        "/hooks/post-edit-cas",
        {"session_id": sid, "path": "plan.md", "success": True,
         "content_hash": _hash("v2"), "expected_version": v},
    )
    assert s == 200
    # The STABLE wire reason — exactly the literal the client matcher keys on,
    # decoupled from commit_cas's "commit_cas_not_allowed ..." human message.
    assert b == {"ok": False, "reason": "caller_in_transient_state", "current_version": v}
    assert "degraded" not in b  # a clean retry-eligible conflict, not a degrade
    # No mutation: the version did not advance.
    assert _artifact_version(coordinator, "plan.md") == v


def test_occ_commit_degrade_reads_as_failure(coordinator, client: _Client) -> None:
    """THE LOAD-BEARING FIX: a timed-out/degraded OCC commit returns
    {ok:false, degraded:true, reason:'commit_unconfirmed'} — NOT the
    {ok:true, degraded:true} the pessimistic post-edit uses. A client reading
    result.get('ok') must see False so it never assumes the write landed."""
    from concurrent.futures import TimeoutError as FuturesTimeout
    from unittest.mock import patch

    sid = _sid("occDegrade")
    v = _occ_seed_shared(client, sid, "plan.md", _hash("v1"))
    with patch.object(coordinator, "run_with_watchdog", side_effect=FuturesTimeout()):
        s, b = client.post("/hooks/post-edit-cas",
                           {"session_id": sid, "path": "plan.md", "success": True,
                            "content_hash": _hash("v2"), "expected_version": v})
    assert s == 200
    assert b.get("ok") is False, "degraded OCC commit must read as FAILURE, not ok:true"
    assert b.get("degraded") is True
    assert b.get("reason") == "commit_unconfirmed"


def test_occ_commit_does_not_take_pre_edit_acquire(coordinator, client: _Client) -> None:
    """The OCC path must NOT invoke the pre-edit EXCLUSIVE-acquire handler.
    Monkeypatch _handle_pre_edit to blow up: a full read→post-edit-cas cycle
    still succeeds, proving the OCC writer never routes through the acquire."""
    import ccs.adapters.claude_code.coordinator_server as mod
    original = mod._ROUTES[("POST", "/hooks/pre-edit")]

    def exploding_pre_edit(req, coord):
        raise AssertionError("OCC path must NOT call _handle_pre_edit")

    mod._ROUTES[("POST", "/hooks/pre-edit")] = exploding_pre_edit
    try:
        sid = _sid("occNoAcq")
        v = _occ_seed_shared(client, sid, "plan.md", _hash("v1"))
        before_pre_edit = coordinator.endpoint_counters_snapshot()["pre_edit_total"]
        s, b = client.post("/hooks/post-edit-cas",
                           {"session_id": sid, "path": "plan.md", "success": True,
                            "content_hash": _hash("v2"), "expected_version": v})
        assert s == 200
        assert b == {"ok": True, "version": v + 1}
        # The OCC writer is never EXCLUSIVE — it ends SHARED via commit_cas's
        # S/I→S transition (an OCC writer holds no grant), and the pre-edit
        # counter never moved.
        after_pre_edit = coordinator.endpoint_counters_snapshot()["pre_edit_total"]
        assert after_pre_edit == before_pre_edit
        aid = coordinator.registry.lookup_artifact_id_by_name("plan.md")
        state = coordinator.registry.get_agent_state(aid, session_to_agent_id(sid))
        assert state == MESIState.SHARED
    finally:
        mod._ROUTES[("POST", "/hooks/pre-edit")] = original


def test_occ_commit_untracked_path_fastpath(client: _Client) -> None:
    """An untracked path fast-paths to {ok:true} without a CAS (mirrors
    post-edit's is_tracked early return)."""
    s, b = client.post("/hooks/post-edit-cas",
                       {"session_id": _sid("occU"), "path": "src/random.py",
                        "success": True, "content_hash": _hash("h"),
                        "expected_version": 0})
    assert s == 200
    assert b == {"ok": True}


def test_occ_commit_rejects_non_int_expected_version(client: _Client) -> None:
    """expected_version is the OCC discriminator — a malformed (non-int)
    value is rejected at the boundary with 400, never driven into the CAS."""
    sid = _sid("occBad")
    _occ_seed_shared(client, sid, "plan.md", _hash("v1"))
    s, b = client.post("/hooks/post-edit-cas",
                       {"session_id": sid, "path": "plan.md", "success": True,
                        "content_hash": _hash("v2"), "expected_version": "1"})
    assert s == 400
    assert "expected_version" in b["error"]


def test_occ_commit_missing_content_hash_400(client: _Client) -> None:
    """The OCC commit always carries the bytes it wrote → content_hash required."""
    sid = _sid("occNoHash")
    v = _occ_seed_shared(client, sid, "plan.md", _hash("v1"))
    s, b = client.post("/hooks/post-edit-cas",
                       {"session_id": sid, "path": "plan.md", "success": True,
                        "expected_version": v})
    assert s == 400


def test_occ_commit_increments_endpoint_counter(coordinator, client: _Client) -> None:
    """KTD-J: the OCC endpoint has its own per-endpoint counter."""
    sid = _sid("occCount")
    v = _occ_seed_shared(client, sid, "plan.md", _hash("v1"))
    before = coordinator.endpoint_counters_snapshot()["post_edit_cas_total"]
    client.post("/hooks/post-edit-cas",
                {"session_id": sid, "path": "plan.md", "success": True,
                 "content_hash": _hash("v2"), "expected_version": v})
    after = coordinator.endpoint_counters_snapshot()["post_edit_cas_total"]
    assert after == before + 1


def test_occ_commit_concurrent_winner_election_no_lost_update(coordinator, client: _Client) -> None:
    """R11-flavored funnel through the HTTP path: two OCC clients both read v1
    (fixed stale buffers, NOT a counter increment), barrier-synced, both POST
    post-edit-cas with expected_version=v1. Exactly one wins (v2), the loser
    gets a typed version_mismatch, final version is v2 (no lost update)."""
    n_writers = 2
    a, b_sid = _sid("raceA"), _sid("raceB")
    v1 = _occ_seed_shared(client, a, "plan.md", _hash("v1"))
    assert _occ_seed_shared(client, b_sid, "plan.md", _hash("v1")) == v1

    barrier = threading.Barrier(n_writers)
    results: dict[str, tuple[int, dict]] = {}

    def commit(sid: str, label: str) -> None:
        barrier.wait()
        results[label] = client.post(
            "/hooks/post-edit-cas",
            {"session_id": sid, "path": "plan.md", "success": True,
             "content_hash": _hash(f"v2-{label}"), "expected_version": v1},
        )

    threads = [
        threading.Thread(target=commit, args=(a, "A")),
        threading.Thread(target=commit, args=(b_sid, "B")),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    wins = [lbl for lbl, (_, body) in results.items() if body.get("ok") is True]
    losers = [lbl for lbl, (_, body) in results.items() if body.get("ok") is False]
    assert len(wins) == 1, f"exactly one OCC writer must win: {results}"
    assert len(losers) == 1
    loser_body = results[losers[0]][1]
    assert loser_body["reason"] == "version_mismatch"
    # Final version is exactly v1+1 — the loser's stale buffer did NOT clobber.
    assert _artifact_version(coordinator, "plan.md") == v1 + 1


def test_occ_late_completion_residual_contended_is_noop_not_lost_update(
    coordinator, client: _Client,
) -> None:
    """Late-completion residual (plan Unit 6 / Key Decision). The watchdog does
    not cancel a timed-out future, so a late commit_cas may run after the client
    gave up. This asserts the SAFE half of that residual deterministically: a
    late CAS in the CONTENDED case (the version already advanced) sees the
    advanced version → version_mismatch, NO mutation — it cannot drop an
    acknowledged write. (The uncontended case lands a phantom/duplicate N+1 from
    the same edit — a duplicate version bump, NOT a lost write; NoLostUpdate
    still holds. Full fencing is deferred to the cross-host follow-on.)"""
    a, late = _sid("liveWinner"), _sid("lateGaveUp")
    v1 = _occ_seed_shared(client, a, "plan.md", _hash("v1"))
    _occ_seed_shared(client, late, "plan.md", _hash("v1"))  # the "late" writer also read v1
    # The live winner commits → v2 (this models the contention the late writer
    # raced against).
    s, ba = client.post("/hooks/post-edit-cas",
                        {"session_id": a, "path": "plan.md", "success": True,
                         "content_hash": _hash("v2-winner"), "expected_version": v1})
    assert ba == {"ok": True, "version": v1 + 1}
    v2 = _artifact_version(coordinator, "plan.md")
    # The late writer's CAS finally runs with its now-stale expected_version
    # (==v1): it observes the advanced version → version_mismatch, no mutation.
    s, bl = client.post("/hooks/post-edit-cas",
                        {"session_id": late, "path": "plan.md", "success": True,
                         "content_hash": _hash("v2-late"), "expected_version": v1})
    assert bl["ok"] is False
    assert bl["reason"] == "version_mismatch"
    # No acknowledged write was dropped — the version is the winner's v2, and the
    # late writer's stale bytes were NOT committed over it.
    assert _artifact_version(coordinator, "plan.md") == v2


def _hold_first_observation(
    monkeypatch: pytest.MonkeyPatch, registry: Any, hold_point: str
) -> tuple[threading.Event, threading.Event]:
    """Pause the FIRST first-observation pre-read at ``hold_point`` until the
    returned ``release`` is set; ``in_window`` is set once it is paused there.
    Later calls (a peer's own first observation) pass straight through."""
    in_window, release = threading.Event(), threading.Event()
    method = "set_agent_state" if hold_point == "after_grant" else "resolve_or_register"
    real = getattr(registry, method)
    held: list[bool] = []

    def hold() -> None:
        held.append(True)
        in_window.set()
        assert release.wait(3.0), "the held reader was never released"

    def wrapper(*args: Any, **kwargs: Any) -> Any:
        is_target = not held and (
            method == "resolve_or_register" or kwargs.get("trigger") == "first_read"
        )
        if is_target and hold_point == "before_register":
            hold()
        result = real(*args, **kwargs)
        if is_target and hold_point != "before_register":
            hold()
        return result

    monkeypatch.setattr(registry, method, wrapper)
    return in_window, release


@pytest.mark.parametrize("hold_point", ["before_register", "after_register", "after_grant"])
def test_first_observation_read_is_refused_when_a_peer_commit_lands_inside_it(
    strict_coordinator, strict_client: _Client, monkeypatch: pytest.MonkeyPatch,
    hold_point: str,
) -> None:
    """#322: a first-observation pre-read is several registry calls (lookup,
    register, grant SHARED, snapshot), and other requests' work bodies run
    between them. A peer that registers, reads and wins a CAS inside that span
    advanced the version past the bytes this reader hashed. The reader must be
    refused, never answered ``fresh`` at the peer's version: write_cas takes
    that version as its comparand, derives from the pre-commit bytes, wins, and
    silently overwrites the peer's update. Each hold point is one place the
    peer's commit can land: before the row exists, after it exists but before
    the reader's grant, and after the grant."""
    path = "data/tally.json"
    reader, peer = _sid("first-obs-reader"), _sid("first-obs-peer")
    in_window, release = _hold_first_observation(
        monkeypatch, strict_coordinator.registry, hold_point
    )
    answers: dict[str, tuple[int, dict]] = {}
    read = {"session_id": reader, "path": path, "content_hash": _hash("0")}
    held_reader = threading.Thread(
        target=lambda: answers.update(reader=strict_client.post("/hooks/pre-read", read))
    )
    held_reader.start()
    try:
        assert in_window.wait(3.0), "the reader never reached the held point"
        peer_version = _occ_seed_shared(strict_client, peer, path, _hash("0"))
        _, won = strict_client.post("/hooks/post-edit-cas", {
            "session_id": peer, "path": path, "success": True,
            "content_hash": _hash("1"), "expected_version": peer_version,
        })
        assert won == {"ok": True, "version": peer_version + 1}, "control: the peer won"
    finally:
        release.set()
        held_reader.join(5.0)

    status, body = answers["reader"]
    assert status == 200, body
    # The reader hashed "0"; the coordinator records "1" at the peer's version.
    assert body.get("hookSpecificOutput", {}).get("permissionDecision") == "deny", body


def test_stale_read_overtaken_by_a_peer_commit_leaves_the_reader_invalid(
    strict_coordinator, strict_client: _Client, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#335: a read by a session with no grant on a tracked path is classified
    from one snapshot and only then re-granted SHARED. A peer commit landing
    between the two invalidates only rows that already exist, so the reader's
    SHARED row, created after it, would stand at the peer's version while the
    reader holds the bytes from before it, and its next pre-edit would be
    admitted over the peer's update. The read itself stays a valid answer at
    the version it was classified at; what must not stand is the grant."""
    import ccs.adapters.claude_code.coordinator_server as server_module

    path = "data/tally.json"
    reader, peer = _sid("overtaken-reader"), _sid("overtaken-peer")
    peer_version = _occ_seed_shared(strict_client, peer, path, _hash("0"))
    in_window, release = threading.Event(), threading.Event()
    real_decide = server_module.decide_tracked_read
    held: list[bool] = []

    def hold_after_classifying(*args: Any, **kwargs: Any) -> TrackedReadDecision:
        decision = real_decide(*args, **kwargs)
        if not held and decision.outcome == "stale":
            held.append(True)
            in_window.set()
            assert release.wait(3.0), "the held reader was never released"
        return decision

    monkeypatch.setattr(server_module, "decide_tracked_read", hold_after_classifying)
    answers: dict[str, tuple[int, dict]] = {}
    read = {"session_id": reader, "path": path, "content_hash": _hash("0")}
    held_reader = threading.Thread(
        target=lambda: answers.update(reader=strict_client.post("/hooks/pre-read", read))
    )
    held_reader.start()
    try:
        assert in_window.wait(3.0), "the reader never reached its re-grant"
        _, acquired = strict_client.post("/hooks/pre-edit", {"session_id": peer, "path": path})
        assert acquired.get("ok") is True, acquired
        _, committed = strict_client.post("/hooks/post-edit", {
            "session_id": peer, "path": path, "success": True, "content_hash": _hash("1"),
        })
        assert committed.get("ok") is True, committed
    finally:
        release.set()
        held_reader.join(5.0)

    status, body = answers["reader"]
    assert status == 200, body
    assert body.get("hookSpecificOutput", {}).get("permissionDecision") != "deny", body
    assert body["summary"]["current_version"] == peer_version, "the read answers at v1"
    artifact_id = strict_coordinator.registry.lookup_artifact_id_by_name(path)
    state = strict_coordinator.registry.get_agent_state(artifact_id, session_to_agent_id(reader))
    assert state == MESIState.INVALID, f"reader left {state} at the peer's version"
    _, edit = strict_client.post("/hooks/pre-edit", {"session_id": reader, "path": path})
    assert edit.get("ok") is False and edit.get("status") == "stale", edit


def test_stale_read_regrant_and_its_version_check_admit_no_commit_between(
    strict_coordinator, strict_client: _Client, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#335: the stale-arm re-grant checks that the version has not moved and
    then grants, as one step under the registry lock. Held after the check and
    before the grant, the reader keeps a peer's commit waiting; the commit then
    invalidates the grant it finds. A check and grant a commit could land
    between would leave the reader SHARED at the peer's version."""
    path = "data/tally.json"
    reader, peer = _sid("regrant-step-reader"), _sid("regrant-step-peer")
    _occ_seed_shared(strict_client, peer, path, _hash("0"))
    registry = strict_coordinator.registry
    in_window, release = threading.Event(), threading.Event()
    real_set = registry.set_agent_state
    held: list[bool] = []

    def hold_before_granting(*args: Any, **kwargs: Any) -> Any:
        if not held and str(kwargs.get("trigger", "")).startswith("post_stale_read"):
            held.append(True)
            in_window.set()
            assert release.wait(3.0), "the held reader was never released"
        return real_set(*args, **kwargs)

    committed = threading.Event()

    def peer_commits() -> None:
        strict_client.post("/hooks/pre-edit", {"session_id": peer, "path": path})
        strict_client.post("/hooks/post-edit", {
            "session_id": peer, "path": path, "success": True, "content_hash": _hash("1"),
        })
        committed.set()

    monkeypatch.setattr(registry, "set_agent_state", hold_before_granting)
    read = {"session_id": reader, "path": path, "content_hash": _hash("0")}
    held_reader = threading.Thread(target=lambda: strict_client.post("/hooks/pre-read", read))
    committer = threading.Thread(target=peer_commits)
    held_reader.start()
    try:
        assert in_window.wait(3.0), "the reader never reached its re-grant"
        committer.start()
        # A commit not kept waiting finishes well inside this window.
        assert not committed.wait(0.5), "the peer committed between the check and the grant"
    finally:
        release.set()
        held_reader.join(5.0)
        committer.join(5.0)

    assert committed.is_set(), "control: the peer's commit ran once the reader was released"
    artifact_id = registry.lookup_artifact_id_by_name(path)
    assert registry.get_artifact(artifact_id).version == 2, "control: the peer committed"
    state = registry.get_agent_state(artifact_id, session_to_agent_id(reader))
    assert state == MESIState.INVALID, f"reader left {state} at the peer's version"


def test_a8_status_exposes_coordinator_backend_and_version(client: _Client) -> None:
    """KTD-J: /status shape includes coordinator_backend + coordinator_version
    for cross-implementation operator observability."""
    _, b = client.get("/status?detail=metrics")
    assert b["coordinator_backend"] == "python"
    assert isinstance(b["coordinator_version"], str)
    assert b["coordinator_version"]  # non-empty


def test_status_reports_the_store_schema_version_at_every_tier(
    coordinator, client: _Client
) -> None:
    """#294: every tier carries ``registry_schema_version``, the schema
    version of the store this coordinator serves, so a client can tell which
    store format a coordinator writes when one ``coordinator_version`` covers
    several schema bumps. The expectation is the store's own
    ``PRAGMA user_version``, read from the file, not the constant the handler
    reports, so a field wired to the wrong number cannot agree with itself.
    The bare name ``schema_version`` is the Node coordinator's, counted on its
    own ledger with different numbers, and never appears here. (The degraded
    answer carries the key through its set-equality test with the normal
    body.)"""
    on_disk = coordinator.registry._conn.execute("PRAGMA user_version").fetchone()[0]
    for tier, body in _status_tiers(client).items():
        assert body.get("registry_schema_version") == on_disk, tier
        assert type(body["registry_schema_version"]) is int, tier
        assert "schema_version" not in body, tier


def test_a8_counters_increment_even_when_handler_raises(
    client: _Client, coordinator, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract per the plan: per-endpoint counters count ATTEMPTED
    requests, not successful ones. A handler that raises mid-dispatch
    (becoming a 500) must still leave the counter incremented."""
    import ccs.adapters.claude_code.coordinator_server as mod
    original = mod._ROUTES[("POST", "/hooks/pre-read")]
    def raising(req, coord):
        raise RuntimeError("simulated handler failure")
    monkeypatch.setitem(mod._ROUTES, ("POST", "/hooks/pre-read"), raising)
    try:
        before = coordinator.endpoint_counters_snapshot()["pre_read_total"]
        status, _ = client.post(
            "/hooks/pre-read",
            {"session_id": _sid("j8"), "path": "j8.md"},
        )
        assert status == 500
        after = coordinator.endpoint_counters_snapshot()["pre_read_total"]
        assert after == before + 1, "counter must increment even on handler exception"
    finally:
        mod._ROUTES[("POST", "/hooks/pre-read")] = original


# ----------------------------------------------------------------------
# R10 (Unit 6) — _agent_names mutation under threading.Lock
# ----------------------------------------------------------------------


def test_a4_agent_names_mutation_under_concurrent_status(
    coordinator,
) -> None:
    """A4 — agent-names map concurrency (plan §'Cross-cutting test discipline').

    Eight threads concurrently call register_session with distinct session ids;
    the resulting dict must contain exactly the union with no torn entries (no
    missing keys, no overwrites). Canonical a4_ prefix for risk-code triage.
    """
    expected: set[str] = set()
    barrier = threading.Barrier(8)
    lock = threading.Lock()

    def churner(thread_idx: int) -> None:
        barrier.wait()
        for j in range(50):
            sid = _sid(f"r10-{thread_idx}-{j}")
            with lock:
                expected.add(sid)
            coordinator.register_session(sid)

    threads = [threading.Thread(target=churner, args=(i,)) for i in range(8)]
    for t in threads: t.start()
    for t in threads: t.join()

    snapshot = coordinator.agent_names_snapshot()
    names = {name for _, name in snapshot}
    assert len(snapshot) >= len(expected)
    for sid in expected:
        assert f"claude-session-{sid}" in names, (
            f"session {sid} missing from snapshot (lock failed to serialize)"
        )


# Backward triage alias: pytest -k r10 still resolves.
test_r10_agent_names_lock_serializes_concurrent_registration = (
    test_a4_agent_names_mutation_under_concurrent_status
)


def test_r10_status_snapshot_consistent_under_churn(
    coordinator, client: _Client,
) -> None:
    """A reader calling /status while writers churn register_session must
    NEVER see RuntimeError from a torn iteration. The lock-protected
    snapshot is the contract."""
    stop = threading.Event()
    errors: list[Exception] = []

    def writer() -> None:
        i = 0
        while not stop.is_set():
            try:
                coordinator.register_session(_sid(f"r10-churn-{i}"))
            except Exception as e:
                errors.append(e)
            i += 1

    writers = [threading.Thread(target=writer) for _ in range(4)]
    for t in writers: t.start()
    try:
        # Five reads, not more: a /status that iterates the live name map
        # fails on the first one, and each later read is slower because the
        # writers never stop growing the table (twenty reads took 25s). A
        # copy taken without the lock is not caught here: list(dict.items())
        # does not release the GIL.
        for _ in range(5):
            s, _ = client.get("/status")
            assert s == 200, "status returned non-200 under register_session churn"
    finally:
        stop.set()
        for t in writers: t.join(timeout=2.0)
    assert not errors, f"writer threads hit errors: {errors[:3]}"


def test_r10_agent_name_for_returns_none_for_unknown(coordinator) -> None:
    """The single-key accessor returns None for an agent that has never
    been registered, without raising."""
    fake_id = uuid.uuid5(uuid.NAMESPACE_URL, "ccs-agent:claude-session-never-registered")
    assert coordinator.agent_name_for(fake_id) is None


# ----------------------------------------------------------------------
# R14 (Unit 6) — _append_policy_yaml under fcntl.flock
# ----------------------------------------------------------------------


def test_r14_concurrent_policy_track_no_lost_writes(coordinator, client: _Client) -> None:
    """Eight threads each POST /policy/track with one unique path; every
    request that the coordinator accepts (status 200) must have its path
    persisted in tracked.yaml — no read-modify-write interleaving losing
    entries. R14's contract is about lost writes among ACCEPTED requests,
    not about 503s from the KTD-G concurrency cap (which is a separate
    pre-handler reject)."""
    target_paths = [f"r14/path_{i}.md" for i in range(8)]
    barrier = threading.Barrier(len(target_paths))
    results: list[tuple[str, int]] = []
    results_lock = threading.Lock()

    def add_path(p: str) -> None:
        barrier.wait()
        s, _ = client.post("/policy/track", {"paths": [p]})
        with results_lock:
            results.append((p, s))

    threads = [threading.Thread(target=add_path, args=(p,)) for p in target_paths]
    for t in threads: t.start()
    for t in threads: t.join()

    accepted = [p for p, s in results if s == 200]
    assert accepted, f"no requests succeeded — KTD-G cap may be too tight: {results}"

    yaml_path = coordinator.coordinator_root / ".coherence" / "tracked.yaml"
    entries = yaml.safe_load(yaml_path.read_bytes())
    for p in accepted:
        assert p in entries, (
            f"path {p!r} lost despite 200 response — fcntl.flock did not serialize"
        )


def test_r14_lock_file_created_next_to_yaml(coordinator, client: _Client) -> None:
    """The fcntl lock uses a sidecar ``<yaml>.lock`` file; verify it
    appears and stays present (the file is reused across calls)."""
    client.post("/policy/track", {"paths": ["r14_sidecar.md"]})
    lock_path = (
        coordinator.coordinator_root / ".coherence" / "tracked.yaml.lock"
    )
    assert lock_path.is_file(), "tracked.yaml.lock sidecar was not created"


@pytest.mark.parametrize("path", ["idempotent_test.md", "*.md"])
def test_policy_track_idempotent_no_duplicate_entries(
    coordinator, client: _Client, path: str
) -> None:
    """Tracking the same path twice must not produce duplicate lines in
    tracked.yaml. The second call should still return 200 (idempotent) but
    the path must appear exactly once in the YAML. A ``*``-led entry once
    made the file unreadable to the dedupe, so every repeat appended again
    and answered ``added`` again (#284)."""
    s1, b1 = client.post("/policy/track", {"paths": [path]})
    s2, b2 = client.post("/policy/track", {"paths": [path]})
    assert s1 == 200
    assert s2 == 200
    # Second call must report zero newly-added patterns \u2014 the path was already
    # present and _append_policy_yaml must return ([], rejected), not (added, rejected).
    assert b2.get("added") == [], (
        f"second /policy/track returned 'added'={b2.get('added')!r}; "
        "idempotent call must report no additions"
    )

    yaml_path = coordinator.coordinator_root / ".coherence" / "tracked.yaml"
    occurrences = (yaml.safe_load(yaml_path.read_bytes()) or []).count(path)
    assert occurrences == 1, (
        f"path {path!r} appears {occurrences}\xd7 in tracked.yaml after two track calls "
        f"(expected 1 \u2014 /policy/track must be idempotent)"
    )


# ----------------------------------------------------------------------
# _read_policy_entries unit tests
# ----------------------------------------------------------------------


def test_read_policy_entries_plain_entries() -> None:
    """Plain unquoted list items are extracted, in file order."""
    from ccs.adapters.claude_code.coordinator_server import _read_policy_entries
    text = "- plan.md\n- src/main.py\n"
    assert _read_policy_entries(text, ".coherence/tracked.yaml") == ["plan.md", "src/main.py"]


def test_read_policy_entries_quoted_entries() -> None:
    """YAML-quoted values are extracted without the quotes."""
    from ccs.adapters.claude_code.coordinator_server import _read_policy_entries
    text = '- "plan.md"\n- \'src/main.py\'\n'
    assert _read_policy_entries(text, ".coherence/tracked.yaml") == ["plan.md", "src/main.py"]


def test_read_policy_entries_empty_input() -> None:
    """Empty or whitespace-only input, and a null document, read as no entries."""
    from ccs.adapters.claude_code.coordinator_server import _read_policy_entries
    assert _read_policy_entries("", ".coherence/tracked.yaml") == []
    assert _read_policy_entries("   \n  ", ".coherence/tracked.yaml") == []
    assert _read_policy_entries("~\n", ".coherence/tracked.yaml") == []


def test_read_policy_entries_non_string_items_ignored() -> None:
    """Non-string items (numbers, null) are dropped, as the loader drops them."""
    from ccs.adapters.claude_code.coordinator_server import _read_policy_entries
    text = "- plan.md\n- 42\n- null\n"
    assert _read_policy_entries(text, ".coherence/tracked.yaml") == ["plan.md"]


@pytest.mark.parametrize(
    ("text", "says"),
    [
        ("{not: a list}", "holds a mapping, not a list"),
        ("!!set {a}\n", "holds a mapping, not a list"),
        ("runbook.md\n", "holds a single string, not a list"),
        ("true\n", "holds a boolean, not a list"),
        ("42\n", "holds a number, not a list"),
        ("3.5\n", "holds a number, not a list"),
        ("2026-10-12\n", "holds a date, not a list"),
        ("2026-10-12 10:00:00\n", "holds a date, not a list"),
        ("!!binary aGk=\n", "holds binary data, not a list"),
        ("- a.md\n- *.md\n", "is not valid YAML"),
        ("- a.md\n---\n- b.md\n", "more than one YAML document"),
    ],
)
def test_read_policy_entries_refuses_a_file_that_loads_as_no_entries(text: str, says: str) -> None:
    """A file that is not valid YAML, or not a list, loads as no entries: the
    helper raises ValueError (the routes answer 400) naming the file, where it
    once returned an empty set and the writer appended to the broken file
    (#284)."""
    from ccs.adapters.claude_code.coordinator_server import _read_policy_entries
    with pytest.raises(ValueError, match="nothing was written") as raised:
        _read_policy_entries(text, ".coherence/tracked.yaml")
    assert str(raised.value).startswith(".coherence/tracked.yaml ")
    assert says in str(raised.value)


@pytest.mark.parametrize(
    ("body", "says"),
    [
        (b"- docs/**\n- *.md\n", "is not valid YAML"),
        (b"- !!bool x\n", "is not valid YAML"),
        (b"\xff\xfe\x00not text\n", "holds a single string, not a list"),
        (b"\xc3\x28 not utf-8\n", "is not valid YAML"),
        (b"plain: mapping\n", "holds a mapping, not a list"),
        (b"just a string\n", "holds a single string, not a list"),
    ],
    ids=["unquoted_star", "tagged", "utf16_mark", "undecodable", "mapping", "scalar"],
)
def test_merge_policy_globs_refuses_a_file_that_loads_as_no_entries_and_keeps_it(
    tmp_path: Path, body: bytes, says: str,
) -> None:
    """#305: a volume or substrate session about to spawn the coordinator refuses
    a policy file that loads as no entries, names it, and leaves its bytes alone.

    Prevents the merge reading it as empty and replacing it with only the managed
    globs, deleting every other entry with no log line. A file broken by a release
    that wrote ``- *.md`` is exactly what the restart after it would have reported
    as rejected."""
    from ccs.adapters.claude_code.coordinator_server import merge_policy_globs
    coherence = tmp_path / ".coherence"
    coherence.mkdir()
    tracked = coherence / "tracked.yaml"
    tracked.write_bytes(body)

    with pytest.raises(ValueError, match="nothing was written") as raised:
        merge_policy_globs((tracked,), ("data/**",))

    assert str(raised.value).startswith(".coherence/tracked.yaml ")
    assert says in str(raised.value)
    assert tracked.read_bytes() == body


def test_merge_policy_globs_refuses_a_file_it_cannot_read(tmp_path: Path) -> None:
    """#305: a read failure refuses too, as the routes do. Prevents it reading as
    empty, which replaced a file holding every pattern. A directory stands in
    for the failure so the test does not depend on the user running it."""
    from ccs.adapters.claude_code.coordinator_server import merge_policy_globs
    coherence = tmp_path / ".coherence"
    (coherence / "tracked.yaml").mkdir(parents=True)

    with pytest.raises(ValueError, match=r"could not be read \(EISDIR\); nothing was written"):
        merge_policy_globs((coherence / "tracked.yaml",), ("data/**",))

    assert (coherence / "tracked.yaml").is_dir()


def test_merge_policy_globs_refuses_a_link_to_a_device_and_keeps_it(tmp_path: Path) -> None:
    """A repository can commit a policy file as a link, and a device such as
    ``/dev/zero`` never reaches EOF. Prevents the merge reading one until memory
    runs out: it refuses the link before the device is opened (#498).
    ``os.devnull`` takes the same path, and a regression here answers wrongly
    instead."""
    from ccs.adapters.claude_code.coordinator_server import merge_policy_globs
    coherence = tmp_path / ".coherence"
    coherence.mkdir()
    tracked = coherence / "tracked.yaml"
    tracked.symlink_to(os.devnull)

    with pytest.raises(ValueError) as raised:
        merge_policy_globs((tracked,), ("data/**",))

    assert str(raised.value) == _TRACKED_YAML_LINK_REFUSAL
    assert tracked.is_symlink()


def test_merge_policy_globs_works_where_the_platform_has_no_o_nonblock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``O_NONBLOCK`` is POSIX-only. Prevents its absence making the merge raise
    AttributeError out of a volume's or a session's constructor, where degrade mode
    promises to warn: a regular file still merges and a link is still refused."""
    from ccs.adapters.claude_code.coordinator_server import merge_policy_globs
    coherence = tmp_path / ".coherence"
    coherence.mkdir()
    tracked = coherence / "tracked.yaml"
    tracked.write_text('- "docs/**"\n')
    device = coherence / "strict_mode.yaml"
    device.symlink_to(os.devnull)
    monkeypatch.delattr(os, "O_NONBLOCK")

    merge_policy_globs((tracked,), ("data/**",))
    with pytest.raises(ValueError) as raised:
        merge_policy_globs((device,), ("data/**",))

    assert str(raised.value) == _policy_link_refusal("strict_mode.yaml")
    assert yaml.safe_load(tracked.read_text()) == ["data/**", "docs/**"]


@pytest.mark.parametrize("o_nonblock", [True, False], ids=["o_nonblock", "no_o_nonblock"])
def test_the_policy_reader_refuses_a_device_given_directly(
    monkeypatch: pytest.MonkeyPatch, o_nonblock: bool,
) -> None:
    """The routes and merges share this reader. A device at the path itself is
    refused as not a regular file, with ``O_NONBLOCK`` and on a platform without
    it: the protection the linked-device tests above carried before a link was
    refused as a link (#498). Only the reader runs, so a regression here cannot
    write anything at ``/dev``.

    Prevents a route or a merge reading ``/dev/zero`` until memory runs out."""
    from ccs.adapters.claude_code.coordinator_server import _read_policy_bytes

    if not o_nonblock:
        monkeypatch.delattr(os, "O_NONBLOCK")

    with pytest.raises(ValueError) as raised:
        _read_policy_bytes(Path(os.devnull), ".coherence/tracked.yaml")

    assert str(raised.value) == (
        ".coherence/tracked.yaml could not be read (not a regular file); nothing was written."
    )


@pytest.mark.parametrize("linked", [False, True], ids=["fifo", "link_to_fifo"])
def test_merge_policy_globs_refuses_a_fifo_without_blocking(tmp_path: Path, linked: bool) -> None:
    """Opening a FIFO with no writer blocks forever, which would hang a volume's or
    a session's constructor with nothing named. The merge runs on a thread so a
    regression fails here instead of hanging the suite."""
    from ccs.adapters.claude_code.coordinator_server import merge_policy_globs
    coherence = tmp_path / ".coherence"
    coherence.mkdir()
    tracked = coherence / "tracked.yaml"
    fifo = tmp_path / "outside.fifo" if linked else tracked
    os.mkfifo(fifo)
    if linked:
        tracked.symlink_to(fifo)
    refusals: list[str] = []

    def merge() -> None:
        try:
            merge_policy_globs((tracked,), ("data/**",))
        except ValueError as exc:
            refusals.append(str(exc))

    worker = threading.Thread(target=merge, daemon=True)
    worker.start()
    worker.join(timeout=30)
    if worker.is_alive():
        # Opening the other end releases the blocked read so the thread can end.
        os.close(os.open(fifo, os.O_RDWR | os.O_NONBLOCK))
        worker.join(timeout=5)
        pytest.fail("the merge blocked on a FIFO")

    expected = (
        _TRACKED_YAML_LINK_REFUSAL if linked
        else ".coherence/tracked.yaml could not be read (not a regular file); nothing was written."
    )
    assert refusals == [expected]
    assert tracked.is_symlink() is linked


@pytest.mark.parametrize("shape", ["existing", "dangling"], ids=["existing_target", "dangling"])
def test_merge_policy_globs_refuses_a_linked_policy_file_and_writes_nothing(
    tmp_path: Path, shape: str,
) -> None:
    """#498: a repository can commit a policy file as a link. The merge refuses
    it, naming it and the way out, before it writes any file: the regular file
    merged beside it keeps its bytes too (#305), the link is kept, and the file it
    names keeps its bytes or stays absent.

    Prevents the merge reading the entries of the file a link names and renaming
    a regular file holding them over the link."""
    from ccs.adapters.claude_code.coordinator_server import merge_policy_globs
    coherence = tmp_path / ".coherence"
    strict = coherence / "strict_mode.yaml"
    target = plant_link(coherence, "tracked.yaml", shape)
    if shape == "existing":
        # A list the merge could take, so only the link stops it.
        target.write_text('- "secret/**"\n')
    strict.write_text('- "docs/**"\n')
    before = target_snapshot(target)
    link = os.readlink(coherence / "tracked.yaml")

    with pytest.raises(ValueError) as raised:
        merge_policy_globs((strict, coherence / "tracked.yaml"), ("data/**",))

    assert str(raised.value) == _TRACKED_YAML_LINK_REFUSAL
    assert os.readlink(coherence / "tracked.yaml") == link
    assert target_snapshot(target) == before
    assert strict.read_text() == '- "docs/**"\n'
    assert sorted(os.listdir(coherence)) == ["strict_mode.yaml", "tracked.yaml"]


@pytest.mark.parametrize("broken_first", [True, False], ids=["broken_first", "broken_last"])
def test_merge_policy_globs_writes_neither_file_when_it_refuses_one(
    tmp_path: Path, broken_first: bool,
) -> None:
    """#305: the refusal says nothing was written, so it holds for every file in
    the merge, in either order.

    Prevents a refused attach leaving the managed globs tracked but not strict,
    for the next coordinator to load."""
    from ccs.adapters.claude_code.coordinator_server import merge_policy_globs
    coherence = tmp_path / ".coherence"
    coherence.mkdir()
    good, broken = coherence / "tracked.yaml", coherence / "strict_mode.yaml"
    good.write_text('- "docs/**"\n')
    broken.write_text("- *.md\n")

    with pytest.raises(ValueError, match="strict_mode.yaml"):
        merge_policy_globs((broken, good) if broken_first else (good, broken), ("data/**",))

    assert good.read_text() == '- "docs/**"\n'
    assert broken.read_text() == "- *.md\n"
    assert sorted(path.name for path in coherence.iterdir()) == ["strict_mode.yaml", "tracked.yaml"]


@pytest.mark.parametrize(
    ("before", "after"),
    [
        (None, ["data/**"]),
        ("", ["data/**"]),
        ("~\n", ["data/**"]),
        ('- "docs/**"\n', ["data/**", "docs/**"]),
        ('- "*.md"\n', ["*.md", "data/**"]),
    ],
    ids=["absent", "empty", "null", "an_entry", "a_quoted_star"],
)
def test_merge_policy_globs_adds_to_a_file_that_loads(
    tmp_path: Path, before: Optional[str], after: list[str],
) -> None:
    """A missing, empty or valid file takes the globs and keeps what it held, and
    the result loads back. Prevents the refusal reaching a file with nothing
    wrong with it: a fresh workspace has no policy file at all."""
    from ccs.adapters.claude_code.coordinator_server import merge_policy_globs
    tracked = tmp_path / "tracked.yaml"
    if before is not None:
        tracked.write_text(before)

    merge_policy_globs((tracked,), ("data/**",))

    assert yaml.safe_load(tracked.read_text()) == after
    assert sorted(path.name for path in tmp_path.iterdir()) == ["tracked.yaml", "tracked.yaml.lock"]


def test_merge_policy_globs_leaves_a_file_that_already_holds_the_globs(tmp_path: Path) -> None:
    """A merge that adds nothing does not rewrite, so a sibling's start does not
    churn the file, or drop its comments, for nothing."""
    from ccs.adapters.claude_code.coordinator_server import merge_policy_globs
    tracked = tmp_path / "tracked.yaml"
    tracked.write_text('# kept\n- "data/**"\n')
    before = tracked.stat().st_ino

    merge_policy_globs((tracked,), ("data/**",))

    assert tracked.read_text() == '# kept\n- "data/**"\n'
    assert tracked.stat().st_ino == before


def test_read_policy_entries_blames_extra_documents_only_for_a_second_document() -> None:
    """The refusal says the file holds more than one YAML document only when
    it does. The parser's problem text quotes file content, so a tag that
    decodes to "single document" in a one-document file must not be read as
    that diagnosis."""
    from ccs.adapters.claude_code.coordinator_server import _read_policy_entries
    with pytest.raises(ValueError) as raised:
        _read_policy_entries("- !single%20document x\n", ".coherence/tracked.yaml")
    assert "single document" in str(raised.value)
    assert "more than one YAML document" not in str(raised.value)
    assert "An unclosed quote or bracket" in str(raised.value)


@pytest.mark.parametrize("hidden", ["\u202e", "\u200b", "\x85", "\u2028", "\U000e0041"])
def test_read_policy_entries_refusal_prints_no_raw_hidden_character(hidden: str) -> None:
    """The refusal quotes the parser's reason, which quotes file content, and
    clients print it to a terminal: a bidi override, zero-width or separator
    character from the file appears escaped, never raw, so the printed line
    reads as what it is."""
    from ccs.adapters.claude_code.coordinator_server import _read_policy_entries
    with pytest.raises(ValueError) as raised:
        _read_policy_entries(f"- a.md\n- *{hidden}x\n", ".coherence/tracked.yaml")
    message = str(raised.value)
    assert "is not valid YAML" in message
    assert hidden not in message, message


def test_a_policy_write_that_fails_leaves_the_file_whole(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The writer stages the new file beside the old one and renames it over:
    a write that fails leaves the old file as it was and no temp file behind.
    A truncating write in place could leave the file empty, which loads as no
    entries."""
    from ccs.adapters.claude_code.coordinator_server import _append_policy_yaml

    policy_file = tmp_path / ".coherence" / "tracked.yaml"
    policy_file.parent.mkdir()
    policy_file.write_text("- runbook.md\n")

    def fail(*_args: object) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(os, "replace", fail)
    with pytest.raises(OSError, match="No space left"):
        _append_policy_yaml(policy_file, ["*.md"])
    assert policy_file.read_text() == "- runbook.md\n"
    assert sorted(p.name for p in policy_file.parent.iterdir()) == [
        "tracked.yaml", "tracked.yaml.lock",
    ]


# ----------------------------------------------------------------------
# The start's policy merge takes the routes' locks (#499)
# ----------------------------------------------------------------------


def _hold_policy_lock(yaml_path: Path) -> int:
    """Hold ``<yaml_path>.lock`` the way a route does, through a descriptor of
    this test's own. Closing the descriptor frees the lock."""
    import fcntl

    fd = os.open(f"{yaml_path}.lock", os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return fd


def _merge_on_a_thread(
    yaml_paths: tuple[Path, ...], globs: tuple[str, ...],
) -> tuple[threading.Thread, list[BaseException]]:
    """Start the merge on a daemon thread; what it raises lands in the list."""
    from ccs.adapters.claude_code.coordinator_server import merge_policy_globs

    raised: list[BaseException] = []

    def merge() -> None:
        try:
            merge_policy_globs(yaml_paths, globs)
        except BaseException as exc:
            raised.append(exc)

    worker = threading.Thread(target=merge, daemon=True)
    worker.start()
    return worker, raised


def _assert_policy_locks_free(*yaml_paths: Path) -> None:
    """Each ``<name>.lock`` takes a non-blocking exclusive lock now."""
    import fcntl

    for yaml_path in yaml_paths:
        fd = os.open(f"{yaml_path}.lock", os.O_RDWR)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        finally:
            os.close(fd)


def _two_policy_files(tmp_path: Path, content: str = '- "docs/**"\n') -> tuple[Path, Path]:
    """``.coherence/tracked.yaml`` and ``.coherence/strict_mode.yaml``, each
    holding ``content``."""
    coherence = tmp_path / ".coherence"
    coherence.mkdir()
    tracked, strict = coherence / "tracked.yaml", coherence / "strict_mode.yaml"
    tracked.write_text(content)
    strict.write_text(content)
    return tracked, strict


def test_merge_policy_globs_waits_for_a_held_lock_and_keeps_the_entry_written_under_it(
    tmp_path: Path,
) -> None:
    """#499: a ``/policy/track`` holds ``tracked.yaml.lock`` and has read the
    file when a volume or session starts its merge. The merge waits for the
    lock, reads the file again under it, and the file afterwards holds the
    route's entry and the managed globs.

    Prevents a lost update: a merge that does not wait, or that decides its
    write from the read it took before the lock, replaces the file without one
    of the two. Every wait is bounded, so a regression fails here instead of
    hanging."""
    tracked, strict = _two_policy_files(tmp_path)
    held = _hold_policy_lock(tracked)
    try:
        read_under_the_lock = tracked.read_text()
        worker, raised = _merge_on_a_thread((tracked, strict), ("data/**",))
        worker.join(timeout=0.5)
        waited_for_the_lock = worker.is_alive()
        tracked.write_text(read_under_the_lock + '- "route.md"\n')
    finally:
        os.close(held)
    worker.join(timeout=30)

    assert not worker.is_alive(), "the merge never took the lock"
    assert raised == []
    assert yaml.safe_load(tracked.read_text()) == ["data/**", "docs/**", "route.md"]
    assert yaml.safe_load(strict.read_text()) == ["data/**", "docs/**"]
    assert waited_for_the_lock, "the merge wrote while a route held the lock"


def test_merge_policy_globs_waits_for_a_held_strict_mode_lock_and_keeps_its_entry(
    tmp_path: Path,
) -> None:
    """#499: another start holds ``strict_mode.yaml.lock`` and has read
    ``strict_mode.yaml`` when this start's merge begins. No route writes that
    file, so another start's merge is the only writer this lock excludes. The
    merge waits for it, reads the file again under it, and the file afterwards
    holds both starts' globs.

    Prevents a merge that locks only ``tracked.yaml``: two starts would then
    lose each other's strict globs, and the glob one of them lost would be
    tracked but not enforced."""
    tracked, strict = _two_policy_files(tmp_path)
    held = _hold_policy_lock(strict)
    try:
        read_under_the_lock = strict.read_text()
        worker, raised = _merge_on_a_thread((tracked, strict), ("data/**",))
        worker.join(timeout=0.5)
        waited_for_the_lock = worker.is_alive()
        strict.write_text(read_under_the_lock + '- "other-start/**"\n')
    finally:
        os.close(held)
    worker.join(timeout=30)

    assert not worker.is_alive(), "the merge never took the lock"
    assert raised == []
    assert yaml.safe_load(strict.read_text()) == ["data/**", "docs/**", "other-start/**"]
    assert yaml.safe_load(tracked.read_text()) == ["data/**", "docs/**"]
    assert waited_for_the_lock, "the merge wrote while another start held the strict lock"


def test_merge_policy_globs_writes_whole_files_when_each_write_takes_a_few_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#499: a write to a file may take fewer bytes than it was given. The
    merge keeps writing each temp file until all of it is written, so both
    policy files come out whole.

    Prevents a single write that replaces a policy file with the first few
    bytes of its new content, which loads as a different list or not at all."""
    from ccs.adapters.claude_code.coordinator_server import merge_policy_globs

    tracked, strict = _two_policy_files(tmp_path)
    real_write = os.write

    def three_bytes_at_a_time(fd: int, data: bytes) -> int:
        # Leave the test runner's own stdout and stderr whole.
        return real_write(fd, data[:3] if fd > 2 else data)

    monkeypatch.setattr(os, "write", three_bytes_at_a_time)
    merge_policy_globs((tracked, strict), ("data/**",))
    monkeypatch.undo()

    assert yaml.safe_load(tracked.read_text()) == ["data/**", "docs/**"]
    assert yaml.safe_load(strict.read_text()) == ["data/**", "docs/**"]


def test_a_policy_track_waits_for_a_merge_that_holds_the_lock_and_both_entries_land(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#499: a volume's or session's merge holds ``tracked.yaml.lock`` while it
    replaces the file, so a ``/policy/track`` arriving then waits for it, and
    the file afterwards holds the merge's globs and the route's entry.

    Prevents the route's read-modify-write interleaving with the merge's, which
    lost whichever wrote first. The merge pauses inside its replace until the
    test releases it; every wait is bounded."""
    coherence = coordinator.coordinator_root / ".coherence"
    tracked, strict = coherence / "tracked.yaml", coherence / "strict_mode.yaml"
    committing, release = threading.Event(), threading.Event()
    real_replace = os.replace

    def paused_replace(src: Any, dst: Any) -> None:
        if Path(dst) == tracked and not committing.is_set():
            committing.set()
            release.wait(timeout=30)
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", paused_replace)
    answers: list[tuple[int, dict]] = []
    route = threading.Thread(
        target=lambda: answers.append(client.post("/policy/track", {"paths": ["route.md"]})),
        daemon=True,
    )
    merge, raised = _merge_on_a_thread((tracked, strict), ("data/**",))
    try:
        assert committing.wait(timeout=30), "the merge never replaced tracked.yaml"
        route.start()
        route.join(timeout=0.5)
        route_waited = route.is_alive()
    finally:
        release.set()
    merge.join(timeout=30)
    route.join(timeout=30)

    assert not merge.is_alive() and not route.is_alive(), "a writer never finished"
    assert raised == []
    assert answers == [(200, {"ok": True, "added": ["route.md"], "rejected": []})]
    assert {"data/**", "route.md"} <= set(yaml.safe_load(tracked.read_text()))
    assert route_waited, "the route wrote while the merge held the lock"


def _fail_temp_writes(monkeypatch: pytest.MonkeyPatch, prefix: str, error: BaseException) -> None:
    """Make every write to a ``<prefix>*.tmp`` file raise ``error`` once the
    file was created, as a disk that fills up mid-write does."""
    real_open, real_write = os.open, os.write
    doomed: set[int] = set()

    def tracking_open(path: Any, flags: int, *args: Any, **kwargs: Any) -> int:
        fd = real_open(path, flags, *args, **kwargs)
        name = os.path.basename(os.fspath(path))
        if name.startswith(prefix) and name.endswith(".tmp"):
            doomed.add(fd)
        else:
            doomed.discard(fd)
        return fd

    def failing_write(fd: int, data: Any) -> int:
        if fd in doomed:
            raise error
        return real_write(fd, data)

    monkeypatch.setattr(os, "open", tracking_open)
    monkeypatch.setattr(os, "write", failing_write)


def _temp_files(directory: Path) -> list[str]:
    return sorted(path.name for path in directory.iterdir() if path.name.endswith(".tmp"))


def test_merge_policy_globs_writes_neither_file_when_preparing_the_second_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#499: the merge prepares every file before it replaces any. Writing the
    ``strict_mode.yaml`` temp fails (a full disk), so neither file changes, no
    temp file is left, both locks are free, and the failure names
    ``strict_mode.yaml`` and says nothing was written.

    Prevents a failed second write leaving the globs tracked but not strict."""
    tracked, strict = _two_policy_files(tmp_path)
    _fail_temp_writes(monkeypatch, "strict_mode.yaml.", OSError(errno.ENOSPC, "No space left on device"))

    with pytest.raises(OSError) as raised:
        _two_file_merge(tracked, strict)

    assert (raised.value.kind, raised.value.path, str(raised.value)) == (
        "policy_write_failed", str(strict),
        ".coherence/strict_mode.yaml could not be written (ENOSPC); nothing was written.",
    )
    assert tracked.read_text() == strict.read_text() == '- "docs/**"\n'
    assert _temp_files(tracked.parent) == []
    _assert_policy_locks_free(tracked, strict)


def _two_file_merge(tracked: Path, strict: Path) -> None:
    from ccs.adapters.claude_code.coordinator_server import merge_policy_globs

    merge_policy_globs((tracked, strict), ("data/**",))


def test_merge_policy_globs_says_which_file_it_replaced_when_the_second_replace_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#499: replacing ``strict_mode.yaml`` fails after ``tracked.yaml`` was
    replaced. The failure says ``tracked.yaml`` was written and
    ``strict_mode.yaml`` was not, no temp file is left and both locks are free.

    Prevents a split pair that nothing reports: the globs are tracked but not
    strict until the next start merges again."""
    tracked, strict = _two_policy_files(tmp_path)
    real_replace = os.replace
    replaced: list[Path] = []

    def second_fails(src: Any, dst: Any) -> None:
        if replaced:
            raise OSError(errno.EIO, "Input/output error")
        real_replace(src, dst)
        replaced.append(Path(dst))

    monkeypatch.setattr(os, "replace", second_fails)

    with pytest.raises(OSError) as raised:
        _two_file_merge(tracked, strict)

    assert (raised.value.kind, raised.value.path, str(raised.value)) == (
        "policy_write_failed", str(strict),
        ".coherence/strict_mode.yaml could not be written (EIO); .coherence/tracked.yaml was "
        "written and .coherence/strict_mode.yaml was not.",
    )
    assert yaml.safe_load(tracked.read_text()) == ["data/**", "docs/**"]
    assert strict.read_text() == '- "docs/**"\n'
    assert _temp_files(tracked.parent) == []
    _assert_policy_locks_free(tracked, strict)


@pytest.mark.parametrize("read_only", [False, True], ids=["writable", "read_only_coherence"])
def test_merge_policy_globs_that_changes_nothing_takes_no_lock(tmp_path: Path, read_only: bool) -> None:
    """#499: both files already hold the globs, so the merge creates no lock
    file and both files keep their bytes, also in a ``.coherence`` at mode 0500
    (which the lifecycle tightens to later).

    Prevents every start leaving lock files behind, and a start over a
    read-only ``.coherence`` failing on a lock it does not need."""
    if read_only and os.geteuid() == 0:
        pytest.skip("root ignores the directory's mode")
    tracked, strict = _two_policy_files(tmp_path, '- "data/**"\n')
    coherence = tracked.parent
    if read_only:
        os.chmod(coherence, 0o500)
    try:
        _two_file_merge(tracked, strict)
    finally:
        os.chmod(coherence, 0o700)

    assert sorted(os.listdir(coherence)) == ["strict_mode.yaml", "tracked.yaml"]
    assert tracked.read_text() == strict.read_text() == '- "data/**"\n'


def test_merge_policy_globs_names_a_file_it_cannot_load_before_any_lock(tmp_path: Path) -> None:
    """#499: a file the merge cannot load is refused from the read before any
    lock, with the routes' text, its kind and the file it concerns, and no lock
    file is created.

    Prevents a refusal leaving files behind, or one the start cannot tell
    apart from a failed write."""
    tracked, strict = _two_policy_files(tmp_path)
    strict.write_text("- *.md\n")

    with pytest.raises(ValueError) as raised:
        _two_file_merge(tracked, strict)

    assert (raised.value.kind, raised.value.path) == ("policy_file_unloadable", str(strict))
    assert str(raised.value).startswith(
        ".coherence/strict_mode.yaml is not valid YAML, so it loads as no entries; nothing was written."
    )
    assert sorted(os.listdir(tracked.parent)) == ["strict_mode.yaml", "tracked.yaml"]


def test_merge_policy_globs_refuses_a_file_that_goes_bad_while_it_waits_for_the_lock(
    tmp_path: Path,
) -> None:
    """#499: ``tracked.yaml`` becomes invalid YAML while the merge waits for its
    lock. The read under the lock refuses it and nothing is written.

    Prevents the merge writing from the read it took before the lock, which
    replaced a file someone had just changed. Every wait is bounded."""
    tracked, strict = _two_policy_files(tmp_path)
    held = _hold_policy_lock(tracked)
    try:
        worker, raised = _merge_on_a_thread((tracked, strict), ("data/**",))
        worker.join(timeout=0.5)
        waited_for_the_lock = worker.is_alive()
        tracked.write_text("- *.md\n")
    finally:
        os.close(held)
    worker.join(timeout=30)

    assert not worker.is_alive(), "the merge never took the lock"
    assert waited_for_the_lock, "the merge wrote while the lock was held"
    assert len(raised) == 1 and isinstance(raised[0], ValueError), raised
    assert (raised[0].kind, raised[0].path) == ("policy_file_unloadable", str(tracked))
    assert str(raised[0]).startswith(".coherence/tracked.yaml is not valid YAML")
    assert tracked.read_text() == "- *.md\n"
    assert strict.read_text() == '- "docs/**"\n'
    assert _temp_files(tracked.parent) == []
    _assert_policy_locks_free(tracked, strict)


def test_merge_policy_globs_refuses_a_directory_at_a_lock_file_and_writes_neither_file(
    tmp_path: Path,
) -> None:
    """#499, #534: a directory at ``strict_mode.yaml.lock`` cannot be locked.
    The merge refuses with the routes' text, naming the lock file, writes
    neither file and frees the lock it already took.

    Prevents ``tracked.yaml`` being written while ``strict_mode.yaml`` cannot
    be, and a raw error with nothing named."""
    tracked, strict = _two_policy_files(tmp_path)
    lock = tracked.parent / "strict_mode.yaml.lock"
    lock.mkdir()

    with pytest.raises(ValueError) as raised:
        _two_file_merge(tracked, strict)

    assert (raised.value.kind, raised.value.path, str(raised.value)) == (
        "policy_lock_not_regular", str(lock),
        ".coherence/strict_mode.yaml.lock could not be read (not a regular file); nothing was written.",
    )
    assert tracked.read_text() == strict.read_text() == '- "docs/**"\n'
    assert lock.is_dir()
    _assert_policy_locks_free(tracked)


@pytest.mark.parametrize(
    ("step", "errno_name"), [("created", "EACCES"), ("locked", "ENOLCK")],
)
def test_merge_policy_globs_names_the_lock_file_it_could_not_create_or_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, step: str, errno_name: str,
) -> None:
    """#499: creating ``tracked.yaml.lock`` (a read-only ``.coherence``) or
    locking it (a file system without ``flock``) fails. The failure names the
    lock file and the step, and nothing is written.

    Prevents a raw error that names neither, and a write without the lock."""
    import fcntl

    if step == "created" and os.geteuid() == 0:
        pytest.skip("root ignores the directory's mode")
    tracked, strict = _two_policy_files(tmp_path)
    coherence = tracked.parent
    real_flock = fcntl.flock

    def no_locks(fd: int, operation: int) -> None:
        if operation & fcntl.LOCK_EX:
            raise OSError(errno.ENOLCK, "No locks available")
        real_flock(fd, operation)

    if step == "created":
        os.chmod(coherence, 0o500)
    else:
        monkeypatch.setattr(fcntl, "flock", no_locks)
    try:
        with pytest.raises(OSError) as raised:
            _two_file_merge(tracked, strict)
    finally:
        os.chmod(coherence, 0o700)

    assert (raised.value.kind, raised.value.path, str(raised.value)) == (
        "policy_write_failed", str(coherence / "tracked.yaml.lock"),
        f".coherence/tracked.yaml.lock could not be {step} ({errno_name}); nothing was written.",
    )
    assert tracked.read_text() == strict.read_text() == '- "docs/**"\n'
    assert not os.path.lexists(coherence / "strict_mode.yaml.lock")


def test_merge_policy_globs_without_fcntl_writes_both_files_and_creates_no_lock_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A platform with no ``fcntl`` merges without a lock, as the routes do.

    Prevents the merge failing there, or leaving lock files it never locked."""
    tracked, strict = _two_policy_files(tmp_path)
    monkeypatch.setitem(sys.modules, "fcntl", None)

    _two_file_merge(tracked, strict)

    assert yaml.safe_load(tracked.read_text()) == yaml.safe_load(strict.read_text()) == [
        "data/**", "docs/**",
    ]
    assert sorted(os.listdir(tracked.parent)) == ["strict_mode.yaml", "tracked.yaml"]


def test_merge_policy_globs_lets_an_interrupt_through_after_it_cleans_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#499: a ``KeyboardInterrupt`` raised while the merge writes a temp file
    propagates as itself, after the merge removed every temp file and freed
    both locks.

    Prevents an interrupt being reported as a failed write, and temp files or
    held locks outliving it."""
    tracked, strict = _two_policy_files(tmp_path)
    _fail_temp_writes(monkeypatch, "strict_mode.yaml.", KeyboardInterrupt())

    with pytest.raises(KeyboardInterrupt):
        _two_file_merge(tracked, strict)

    assert tracked.read_text() == strict.read_text() == '- "docs/**"\n'
    assert _temp_files(tracked.parent) == []
    _assert_policy_locks_free(tracked, strict)


def test_merge_policy_globs_reports_a_failed_replace_when_removing_its_temp_files_fails_too(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#499: replacing ``tracked.yaml`` fails, and so does removing the temp
    files after it. The failure that comes out is the failed replace, and both
    locks are free.

    Prevents a cleanup error hiding what failed, or skipping the unlock."""
    tracked, strict = _two_policy_files(tmp_path)
    real_unlink = os.unlink

    def fail_replace(src: Any, dst: Any) -> None:
        raise OSError(errno.EIO, "Input/output error")

    def unlink_no_temp(path: Any, *args: Any, **kwargs: Any) -> None:
        if os.fspath(path).endswith(".tmp"):
            raise PermissionError(errno.EACCES, "Permission denied")
        real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(os, "replace", fail_replace)
    monkeypatch.setattr(os, "unlink", unlink_no_temp)

    with pytest.raises(OSError) as raised:
        _two_file_merge(tracked, strict)

    assert getattr(raised.value, "kind", None) == "policy_write_failed", repr(raised.value)
    assert (raised.value.path, str(raised.value)) == (
        str(tracked), ".coherence/tracked.yaml could not be written (EIO); nothing was written.",
    )
    assert tracked.read_text() == strict.read_text() == '- "docs/**"\n'
    _assert_policy_locks_free(tracked, strict)


# ----------------------------------------------------------------------
# The policy writer a volume and a session run before a start (#535)
# ----------------------------------------------------------------------


_SKIP_AS_ROOT = pytest.mark.skipif(
    not hasattr(os, "geteuid") or os.geteuid() == 0, reason="root ignores a file's mode",
)


def _refusal_fields(refusal: PolicyFileRefused) -> tuple[str, str, str]:
    return refusal.kind, refusal.path, str(refusal)


def test_write_start_policy_with_no_managed_globs_checks_and_creates_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#535: a start that manages no glob has no policy to write. The writer
    returns at once: it runs no ``.coherence`` check and creates nothing.

    Prevents a volume or session without managed globs creating
    ``.coherence``, or refusing one, before the lifecycle looks at it."""
    from ccs.adapters.claude_code import coordinator_server

    def must_not_run(_root: Path) -> None:
        raise AssertionError("the .coherence check ran with no managed globs")

    monkeypatch.setattr(coordinator_server, "check_coherence_dir", must_not_run)

    write_start_policy(tmp_path, ())

    assert os.listdir(tmp_path) == []


def test_write_start_policy_raises_a_refused_coherence_dir_as_itself(tmp_path: Path) -> None:
    """#535: the writer runs the start's ``.coherence`` check before it reads
    or writes anything. A link at ``.coherence/hook.secret`` is refused with
    the check's own :class:`CoherenceDirRefused`, no policy file is written and
    the file the link names keeps its bytes.

    Prevents a writer that merges through a ``.coherence`` a start refuses,
    and a refusal re-typed so a volume can no longer route it by type."""
    coherence = tmp_path / ".coherence"
    target = plant_link(coherence, "hook.secret", "existing")
    listing = sorted(os.listdir(coherence))

    with pytest.raises(CoherenceDirRefused) as raised:
        write_start_policy(tmp_path, ("data/**",))

    assert type(raised.value) is CoherenceDirRefused
    assert (raised.value.kind, raised.value.path) == (COHERENCE_LINK_KIND, str(coherence / "hook.secret"))
    assert sorted(os.listdir(coherence)) == listing
    assert target.read_bytes() == TARGET_BYTES


def test_write_start_policy_creates_coherence_at_0700_and_merges_both_files(tmp_path: Path) -> None:
    """#535: on a fresh workspace the writer creates ``.coherence`` at mode
    0o700, the mode the lifecycle requires, and both policy files hold the
    globs, each with its lock file beside it.

    Prevents a looser directory the lifecycle then warns about, and a glob
    tracked but not strict."""
    write_start_policy(tmp_path, ("data/**",))

    coherence = tmp_path / ".coherence"
    assert coherence.stat().st_mode & 0o777 == 0o700
    assert sorted(os.listdir(coherence)) == [
        "strict_mode.yaml", "strict_mode.yaml.lock", "tracked.yaml", "tracked.yaml.lock",
    ]
    assert yaml.safe_load((coherence / "tracked.yaml").read_text()) == ["data/**"]
    assert yaml.safe_load((coherence / "strict_mode.yaml").read_text()) == ["data/**"]


def test_write_start_policy_refuses_a_file_it_cannot_load_with_the_merge_text(tmp_path: Path) -> None:
    """#305, #499: a ``tracked.yaml`` that is not valid YAML is refused as a
    :class:`PolicyFileRefused` of kind ``policy_file_unloadable``, naming the
    file, with the merge's own text after the root, byte for byte. Neither
    file is written and no lock file is created.

    Prevents a refusal a caller can tell apart only by its text, and a change
    to the text the volume and session tests pin."""
    tracked, strict = _two_policy_files(tmp_path)
    tracked.write_text("- *.md\n")
    with pytest.raises(ValueError) as merged:
        merge_policy_globs((tracked, strict), ("data/**",))

    with pytest.raises(PolicyFileRefused) as raised:
        write_start_policy(tmp_path, ("data/**",))

    assert _refusal_fields(raised.value) == (
        "policy_file_unloadable", str(tracked), f"{tmp_path}: {merged.value}",
    )
    assert str(raised.value).startswith(f"{tmp_path}: .coherence/tracked.yaml is not valid YAML")
    assert raised.value.reason == POLICY_FILE_REFUSED_REASON
    assert tracked.read_text() == "- *.md\n"
    assert strict.read_text() == '- "docs/**"\n'
    assert sorted(os.listdir(tracked.parent)) == ["strict_mode.yaml", "tracked.yaml"]


@pytest.mark.parametrize("planted", ["directory", "link_after_the_check"])
def test_write_start_policy_refuses_a_lock_file_that_is_not_regular(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, planted: str,
) -> None:
    """#534, #535: a directory at ``tracked.yaml.lock`` passes the start's
    check but cannot be locked, and a link put there after the check is not
    followed. Each is refused as kind ``policy_lock_not_regular``, naming the
    lock file, with the routes' text after the root, and neither policy file
    is written.

    Prevents a raw ``OSError`` out of a start, and a lock taken through a link
    on a file outside ``.coherence``."""
    from ccs.adapters.claude_code import coordinator_server

    tracked, strict = _two_policy_files(tmp_path)
    lock = tracked.parent / "tracked.yaml.lock"
    outside = tmp_path / "outside.lock"
    if planted == "directory":
        lock.mkdir()
        text = ".coherence/tracked.yaml.lock could not be read (not a regular file); nothing was written."
    else:
        real_check = coordinator_server.check_coherence_dir

        def check_then_plant(root: Path) -> None:
            real_check(root)
            lock.symlink_to(outside)

        monkeypatch.setattr(coordinator_server, "check_coherence_dir", check_then_plant)
        text = ".coherence/tracked.yaml.lock is a symlink; nothing was written. Remove the link."

    with pytest.raises(PolicyFileRefused) as raised:
        write_start_policy(tmp_path, ("data/**",))

    assert _refusal_fields(raised.value) == ("policy_lock_not_regular", str(lock), f"{tmp_path}: {text}")
    assert tracked.read_text() == strict.read_text() == '- "docs/**"\n'
    assert not outside.exists()


@_SKIP_AS_ROOT
def test_write_start_policy_names_coherence_when_it_cannot_create_it(tmp_path: Path) -> None:
    """#535: a workspace whose root this user cannot write, with no
    ``.coherence``, is refused as kind ``policy_write_failed`` naming
    ``.coherence`` and the error, and nothing is created.

    Prevents a raw ``OSError`` out of a volume's constructor, where degrade
    mode promises to warn."""
    root = tmp_path / "workspace"
    root.mkdir()
    os.chmod(root, 0o500)
    try:
        with pytest.raises(PolicyFileRefused) as raised:
            write_start_policy(root, ("data/**",))
    finally:
        os.chmod(root, 0o700)

    assert _refusal_fields(raised.value) == (
        "policy_write_failed", str(root / ".coherence"),
        f"{root}: .coherence could not be created (EACCES); nothing was written.",
    )
    assert os.listdir(root) == []


@pytest.mark.parametrize(
    ("step", "errno_name"), [("created", "EACCES"), ("locked", "ENOLCK")],
)
def test_write_start_policy_names_the_lock_file_it_could_not_create_or_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, step: str, errno_name: str,
) -> None:
    """#499, #535: creating ``tracked.yaml.lock`` (a read-only ``.coherence``)
    or locking it (a file system without ``flock``) fails. The refusal is kind
    ``policy_write_failed``, names the lock file, the step and the error after
    the root, and neither policy file is written.

    Prevents a raw ``OSError`` out of a start, and a write without the lock."""
    import fcntl

    if step == "created" and os.geteuid() == 0:
        pytest.skip("root ignores the directory's mode")
    tracked, strict = _two_policy_files(tmp_path)
    coherence = tracked.parent
    real_flock = fcntl.flock

    def no_locks(fd: int, operation: int) -> None:
        if operation & fcntl.LOCK_EX:
            raise OSError(errno.ENOLCK, "No locks available")
        real_flock(fd, operation)

    if step == "created":
        os.chmod(coherence, 0o500)
    else:
        monkeypatch.setattr(fcntl, "flock", no_locks)
    try:
        with pytest.raises(PolicyFileRefused) as raised:
            write_start_policy(tmp_path, ("data/**",))
    finally:
        os.chmod(coherence, 0o700)

    assert _refusal_fields(raised.value) == (
        "policy_write_failed", str(coherence / "tracked.yaml.lock"),
        f"{tmp_path}: .coherence/tracked.yaml.lock could not be {step} ({errno_name}); nothing was written.",
    )
    assert tracked.read_text() == strict.read_text() == '- "docs/**"\n'


def test_write_start_policy_writes_neither_file_when_preparing_strict_mode_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#499: writing the ``strict_mode.yaml`` temp fails on a full disk.
    The refusal is kind ``policy_write_failed``, names ``strict_mode.yaml`` and
    says nothing was written; neither file changes, no temp file is left and
    both locks are free.

    Prevents a failed second write leaving the globs tracked but not strict."""
    tracked, strict = _two_policy_files(tmp_path)
    _fail_temp_writes(monkeypatch, "strict_mode.yaml.", OSError(errno.ENOSPC, "No space left on device"))

    with pytest.raises(PolicyFileRefused) as raised:
        write_start_policy(tmp_path, ("data/**",))

    assert _refusal_fields(raised.value) == (
        "policy_write_failed", str(strict),
        f"{tmp_path}: .coherence/strict_mode.yaml could not be written (ENOSPC); nothing was written.",
    )
    assert tracked.read_text() == strict.read_text() == '- "docs/**"\n'
    assert _temp_files(tracked.parent) == []
    _assert_policy_locks_free(tracked, strict)


@pytest.mark.parametrize(
    ("failing", "cleanup_fails", "outcome"),
    [
        ("tracked.yaml", False, "nothing was written."),
        ("tracked.yaml", True, "nothing was written."),
        (
            "strict_mode.yaml", False,
            ".coherence/tracked.yaml was written and .coherence/strict_mode.yaml was not.",
        ),
    ],
    ids=["tracked", "tracked_and_its_cleanup", "strict_mode_after_tracked"],
)
def test_write_start_policy_names_the_file_whose_replace_failed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failing: str, cleanup_fails: bool, outcome: str,
) -> None:
    """#499: replacing a policy file fails. The refusal is kind
    ``policy_write_failed``, names that file and says which file, if any, was
    already replaced; both locks are free. When removing the temp files fails
    too, the refusal is still the failed replace.

    Prevents a split pair that nothing reports, and a cleanup error hiding
    what failed or skipping the unlock."""
    tracked, strict = _two_policy_files(tmp_path)
    real_replace, real_unlink = os.replace, os.unlink

    def replace_fails_for_one(src: Any, dst: Any) -> None:
        if Path(dst).name == failing:
            raise OSError(errno.EIO, "Input/output error")
        real_replace(src, dst)

    def unlink_no_temp(path: Any, *args: Any, **kwargs: Any) -> None:
        if os.fspath(path).endswith(".tmp"):
            raise PermissionError(errno.EACCES, "Permission denied")
        real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(os, "replace", replace_fails_for_one)
    if cleanup_fails:
        monkeypatch.setattr(os, "unlink", unlink_no_temp)

    with pytest.raises(PolicyFileRefused) as raised:
        write_start_policy(tmp_path, ("data/**",))

    assert _refusal_fields(raised.value) == (
        "policy_write_failed", str(tracked.parent / failing),
        f"{tmp_path}: .coherence/{failing} could not be written (EIO); {outcome}",
    )
    tracked_now = '- "docs/**"\n' if failing == "tracked.yaml" else "- data/**\n- docs/**\n"
    assert (tracked.read_text(), strict.read_text()) == (tracked_now, '- "docs/**"\n')
    if not cleanup_fails:
        assert _temp_files(tracked.parent) == []
    _assert_policy_locks_free(tracked, strict)


def test_write_start_policy_lets_an_error_that_is_not_a_policy_failure_through(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#535: only the merge's own failures become a refusal. A
    ``RuntimeError`` from ``yaml.safe_dump`` while the locks are held (a bug,
    not a policy problem) propagates as itself, after the locks are freed;
    neither file changes and no temp file is left.

    Prevents a broad catch that turns a bug into a quiet detach in degrade
    mode."""
    tracked, strict = _two_policy_files(tmp_path)
    real_dump = yaml.safe_dump

    def dump_fails_under_the_lock(*args: Any, **kwargs: Any) -> Any:
        if (tracked.parent / "tracked.yaml.lock").exists():
            raise RuntimeError("a bug in the writer")
        return real_dump(*args, **kwargs)

    monkeypatch.setattr(yaml, "safe_dump", dump_fails_under_the_lock)

    with pytest.raises(RuntimeError, match="a bug in the writer") as raised:
        write_start_policy(tmp_path, ("data/**",))

    assert type(raised.value) is RuntimeError
    assert tracked.read_text() == strict.read_text() == '- "docs/**"\n'
    assert _temp_files(tracked.parent) == []
    _assert_policy_locks_free(tracked, strict)


def test_write_start_policy_refusal_pickles_whole(tmp_path: Path) -> None:
    """#535: a refusal crosses a process boundary with its type, kind, path
    and text, as a session started in a worker process raises it.

    Prevents a refusal that arrives as a bare ``CoherenceError`` or loses the
    file it names."""
    tracked, _ = _two_policy_files(tmp_path)
    tracked.write_text("plain: mapping\n")
    with pytest.raises(PolicyFileRefused) as raised:
        write_start_policy(tmp_path, ("data/**",))

    copy = pickle.loads(pickle.dumps(raised.value))

    assert type(copy) is PolicyFileRefused
    assert _refusal_fields(copy) == _refusal_fields(raised.value)
    assert copy.reason == POLICY_FILE_REFUSED_REASON


# ----------------------------------------------------------------------
# The start's merge refuses every policy file the loader rejects (#499)
# ----------------------------------------------------------------------


# Each shape a policy file can take: whether the coordinator's loader records
# the file as rejected, and whether the start's merge refuses it. The merge
# refuses a superset: the loader reads a directory or FIFO as no entries
# without recording it, and the merge cannot replace either.
_POLICY_FILE_SHAPES = [
    pytest.param("link", True, True, id="link"),
    pytest.param("unreadable", True, True, id="unreadable", marks=_SKIP_AS_ROOT),
    pytest.param("socket", True, True, id="socket"),
    pytest.param("invalid_yaml", True, True, id="invalid_yaml"),
    pytest.param("tagged", True, True, id="tagged"),
    pytest.param("mapping", True, True, id="mapping"),
    pytest.param("scalar", True, True, id="scalar"),
    pytest.param("directory", False, True, id="directory"),
    pytest.param("fifo", False, True, id="fifo"),
    pytest.param("valid_list", False, False, id="valid_list"),
    pytest.param("empty", False, False, id="empty"),
    pytest.param("absent", False, False, id="absent"),
]

_POLICY_FILE_BODIES = {
    "unreadable": '- "docs/**"\n',
    "invalid_yaml": "- *.md\n",
    "tagged": "- !!bool x\n",
    "mapping": "plain: mapping\n",
    "scalar": "just a string\n",
    "valid_list": '- "docs/**"\n',
    "empty": "",
}


def _plant_policy_file_shape(
    policy_file: Path, shape: str, monkeypatch: pytest.MonkeyPatch, cleanup: contextlib.ExitStack,
) -> None:
    """Put ``shape`` at ``policy_file``. A link names a valid list outside
    ``.coherence``, so only the link is wrong; a FIFO is released and a socket
    closed when ``cleanup`` closes."""
    if shape in _POLICY_FILE_BODIES:
        policy_file.write_text(_POLICY_FILE_BODIES[shape])
    if shape == "unreadable":
        os.chmod(policy_file, 0)
    elif shape == "link":
        named = policy_file.parent.parent / "named-by-the-link.yaml"
        named.write_text('- "docs/**"\n')
        policy_file.symlink_to(named)
    elif shape in ("directory", "socket"):
        _plant_directory_or_socket(policy_file, shape, monkeypatch, cleanup)
    elif shape == "fifo":
        os.mkfifo(policy_file)
        cleanup.callback(release_fifo, policy_file)


def _call_bounded(call: Callable[[], Any]) -> BaseException | None:
    """Run ``call`` on a daemon thread and return what it raised, if anything.
    A call still running after the deadline (blocked on a FIFO) fails the test;
    the caller's cleanup then releases the FIFO so the thread can end."""
    raised: list[BaseException] = []

    def run() -> None:
        try:
            call()
        except BaseException as exc:
            raised.append(exc)

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(timeout=30)
    if worker.is_alive():
        pytest.fail("the call blocked")
    return raised[0] if raised else None


def _lstat_fingerprint(path: Path) -> tuple[int, int, int, int] | None:
    """What is at ``path``, without opening it: a mode-000 file or a FIFO
    cannot be read."""
    try:
        found = os.lstat(path)
    except FileNotFoundError:
        return None
    return found.st_mode, found.st_ino, found.st_size, found.st_mtime_ns


def _rejected_file_names(rejected: list[tuple[str, str]]) -> list[str]:
    return [pattern for pattern, _ in rejected]


@pytest.mark.parametrize(("shape", "loader_rejects", "merge_refuses"), _POLICY_FILE_SHAPES)
def test_the_merge_refuses_every_policy_file_the_loader_rejects(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, shape: str, loader_rejects: bool,
    merge_refuses: bool,
) -> None:
    """#499: one table of file shapes runs through the coordinator's
    loader and the start's merge. Every shape the loader records as rejected
    makes the merge refuse it, unchanged; a directory or FIFO, which the loader
    reads as no entries without recording it, makes the merge refuse too; a
    valid list, an empty file and an absent file are merged into, and the
    loader then reads the glob. Neither call blocks on a FIFO.

    Prevents the two drifting apart unnoticed: a merge that writes into a file
    the loader rejects replaces every entry in it with only the managed globs,
    at the start that would otherwise report it. Item-level rejects, such as a
    non-string entry or ``..``, are outside this seam."""
    coherence = tmp_path / ".coherence"
    coherence.mkdir()
    tracked = coherence / "tracked.yaml"
    name = policy_module.policy_file_name(tracked)
    rejected: list[tuple[str, str]] = []
    with contextlib.ExitStack() as cleanup:
        _plant_policy_file_shape(tracked, shape, monkeypatch, cleanup)
        before = _lstat_fingerprint(tracked)
        loader_raised = _call_bounded(lambda: policy_module._load_yaml_patterns(tracked, rejected))
        merge_raised = _call_bounded(lambda: merge_policy_globs((tracked,), ("data/**",)))
        after = _lstat_fingerprint(tracked)

    assert loader_raised is None, repr(loader_raised)
    loader_rejected = name in _rejected_file_names(rejected)
    merge_refused = merge_raised is not None
    if merge_refused:
        assert getattr(merge_raised, "kind", None) == "policy_file_unloadable", repr(merge_raised)
    assert merge_refused or not loader_rejected, (
        f"the loader rejects a {shape} policy file, but the merge wrote into it"
    )
    assert (loader_rejected, merge_refused) == (loader_rejects, merge_refuses)
    if merge_refused:
        assert after == before
    else:
        reread: list[tuple[str, str]] = []
        assert "data/**" in policy_module._load_yaml_patterns(tracked, reread)
        assert name not in _rejected_file_names(reread)


# ----------------------------------------------------------------------
# R11 (Unit 6) — ensure_secret bounded O_EXCL retry, fail-closed
# ----------------------------------------------------------------------


def test_r11_ensure_secret_recovers_from_empty_file_during_retries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If a stale empty hook.secret exists when ensure_secret runs (e.g.,
    a previous coordinator crashed between O_EXCL-create and write), the
    bounded retry loop must eventually populate it without clobbering
    via O_TRUNC. We simulate this by pre-creating the empty file, then
    letting ensure_secret retry through to a clean O_EXCL after we
    unlink it from a sidecar 'racer' thread."""
    import threading as _t

    from ccs.adapters.claude_code import auth as _auth

    coherence_dir = tmp_path / ".coherence"
    coherence_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    secret_path = coherence_dir / _auth.SECRET_FILENAME

    # Make the file exist but be empty (mimics crashed predecessor).
    secret_path.touch(mode=0o600)
    assert secret_path.stat().st_size == 0

    # Speed up the test: shorter retry sleep, but keep retry count.
    monkeypatch.setattr(_auth, "ENSURE_SECRET_RETRY_SLEEP_SEC", 0.020)

    # Simulate a racer that unlinks the empty file mid-retry, allowing
    # ensure_secret's next O_EXCL to succeed.
    def racer() -> None:
        time.sleep(0.040)
        try:
            secret_path.unlink()
        except FileNotFoundError:
            pass

    t = _t.Thread(target=racer)
    t.start()
    try:
        token = _auth.ensure_secret(tmp_path)
    finally:
        t.join(timeout=2.0)
    # Contract: ensure_secret returned a token (recovery from empty
    # file succeeded). We intentionally do NOT re-read the file —
    # the racer may have unlinked AFTER ensure_secret returned, which
    # is fine for the in-process race but would race the assertion
    # on slow CI runners.
    assert token
    assert len(token) == 64


def test_r11_ensure_secret_fails_closed_when_empty_file_persists(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If hook.secret stays empty across all retries, ensure_secret MUST
    raise EnsureSecretError rather than O_TRUNC over it. The old behavior
    would silently overwrite a concurrent racer's valid secret, leaving
    two spawn-side processes with different secrets for the same
    workspace — a silent total-protocol-break failure mode."""
    from ccs.adapters.claude_code import auth as _auth

    coherence_dir = tmp_path / ".coherence"
    coherence_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    secret_path = coherence_dir / _auth.SECRET_FILENAME
    secret_path.touch(mode=0o600)
    assert secret_path.stat().st_size == 0

    # Shorten retry sleep so the test finishes fast.
    monkeypatch.setattr(_auth, "ENSURE_SECRET_RETRY_SLEEP_SEC", 0.001)
    monkeypatch.setattr(_auth, "ENSURE_SECRET_MAX_RETRIES", 3)

    with pytest.raises(_auth.EnsureSecretError) as exc:
        _auth.ensure_secret(tmp_path)
    assert "stayed empty" in str(exc.value)
    # The file must remain empty — we did NOT O_TRUNC over it.
    assert secret_path.stat().st_size == 0


@pytest.mark.parametrize("shape", ["existing", "dangling"])
def test_ensure_secret_refuses_a_linked_secret_and_names_it(tmp_path: Path, shape: str) -> None:
    """#498: a start refuses a linked ``hook.secret`` before it builds a server;
    ``ensure_secret`` is the backstop for one linked after that check. It raises
    at once, naming the link and the way out, and leaves the link and the file it
    names alone.

    Prevents the file a link names becoming the bearer, and a dangling link being
    reported as a secret that stayed empty across five attempts."""
    from ccs.adapters.claude_code.auth import EnsureSecretError, ensure_secret

    coherence_dir = tmp_path / ".coherence"
    secret = coherence_dir / "hook.secret"
    target = plant_link(coherence_dir, "hook.secret", shape)
    before = target_snapshot(target)

    with pytest.raises(EnsureSecretError) as refused:
        ensure_secret(tmp_path)

    assert str(refused.value) == (
        f"refusing {secret}: it is a symlink, and .coherence must be a real directory with no link "
        "directly inside it. Replace the link with a copy of the file it names, or mount a directory "
        f"at {coherence_dir}."
    )
    assert secret.is_symlink()
    assert target_snapshot(target) == before


def test_ensure_secret_never_reads_the_secret_of_a_linked_coherence(tmp_path: Path) -> None:
    """#498: the backstop also looks at ``.coherence`` itself, since ``O_NOFOLLOW``
    guards only the last component. A ``.coherence`` linked to another
    directory is refused, naming it, and that directory's secret is never read.

    Prevents a start taking another workspace's secret as its own."""
    from ccs.adapters.claude_code.auth import EnsureSecretError, ensure_secret

    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / "hook.secret").write_bytes(TARGET_BYTES)
    coherence_dir = tmp_path / ".coherence"
    coherence_dir.symlink_to(elsewhere)

    with pytest.raises(EnsureSecretError) as refused:
        ensure_secret(tmp_path)

    assert str(refused.value) == (
        f"refusing {coherence_dir}: it is a symlink, and .coherence must be a real directory. "
        "Replace the link with a real directory and copy in the files you want to keep (move "
        f"state.db together with its -wal and -shm), or mount a directory at {coherence_dir}."
    )
    assert sorted(os.listdir(elsewhere)) == ["hook.secret"]
    assert (elsewhere / "hook.secret").read_bytes() == TARGET_BYTES


# ----------------------------------------------------------------------
# R12 (Unit 6) — /status three-tier disclosure
# ----------------------------------------------------------------------


def test_r12_status_minimal_default_hides_coordinator_root(
    client: _Client,
) -> None:
    """The default (no query) response is the minimal tier — the top-level
    coordinator_root is the sentinel "." (``policy_summary.coordinator_root``
    is still the absolute root at this tier).

    P1 #7 (revision to R12): coordinator_pid IS included in minimal —
    pid is public on POSIX and operators rely on it. Only the absolute
    workspace root stays behind the operator-header gate at this tier."""
    s, b = client.get("/status")
    assert s == 200
    assert b["detail"] == "minimal"
    assert b["coordinator_root"] == "."
    # P1 #7: pid is in minimal tier (reversion of R12 over-redaction).
    assert b.get("coordinator_pid") == os.getpid()


@pytest.mark.parametrize("path", ["/status", "/status?detail=minimal", "/status?detail=fully"])
def test_r12_status_below_the_operator_tier_publishes_the_root_nowhere(
    client: _Client, coordinator, path: str,
) -> None:
    """The policy summary carries its own ``coordinator_root``. Below the
    operator tier it is the same sentinel "." as the top-level key, and the
    absolute root appears nowhere in the body. Prevents the default tier
    publishing $HOME / directory layout through the nested key while the
    top-level one is redacted."""
    s, b = client.get(path)
    assert s == 200
    assert b["policy_summary"]["coordinator_root"] == "."
    assert str(coordinator.coordinator_root) not in json.dumps(b)


def test_r12_status_full_requires_operator_header(client: _Client) -> None:
    """?detail=full without the Coherence-Local-Operator: true opt-in header
    must be rejected with 403 — Bearer auth alone is not sufficient for
    the elevated tier."""
    s, b = client.get("/status?detail=full")
    assert s == 403
    assert "operator" in b["error"].lower()


def test_r12_status_full_with_operator_header_exposes_root_and_pid(
    client: _Client, coordinator,
) -> None:
    """?detail=full + Coherence-Local-Operator: true returns the absolute
    coordinator_root and coordinator_pid for legitimate operator inspection."""
    s, b = client.request(
        "GET", "/status?detail=full",
        headers_override={"Coherence-Local-Operator": "true"},
    )
    assert s == 200
    assert b["detail"] == "full"
    assert b["coordinator_root"] == str(coordinator.coordinator_root)
    assert b["policy_summary"]["coordinator_root"] == str(coordinator.coordinator_root)
    assert isinstance(b["coordinator_pid"], int)
    # Full tier also retains the artifact/session block.
    assert "tracked_artifacts" in b
    assert "sessions" in b


def test_r12_status_metrics_returns_counters_only(client: _Client) -> None:
    """?detail=metrics returns only the counter block — no artifact/session
    walk, no leak of workspace state. Useful for dashboard scrapers."""
    s, b = client.get("/status?detail=metrics")
    assert s == 200
    assert b["detail"] == "metrics"
    assert "tracked_artifacts" not in b
    assert "sessions" not in b
    assert "policy_summary" not in b
    # Counters must be present.
    for k in (
        "coordinator_uptime_seconds",  # AC-02 canonical field
        "coordinator_uptime_s",  # AC-02 deprecated alias (one release)
        "watchdog_timeouts_total",
        "handler_concurrency_overflows_total",
        "in_flight_drain_timed_out",
        "cold_start_duration_ms",
    ):
        assert k in b, f"counter {k} missing from metrics tier"


def test_r12_status_unknown_detail_falls_back_to_minimal(client: _Client) -> None:
    """A typo'd ?detail=value must NOT silently grant more access — it
    falls back to minimal, never to full. P1 #7: pid is in minimal
    so we assert the absolute root is sentinel'd as the actual
    confidentiality signal instead."""
    s, b = client.get("/status?detail=fully")
    assert s == 200
    assert b["detail"] == "minimal"
    # The fall-back is "minimal" not "full" — absolute root must NOT leak.
    assert b["coordinator_root"] == "."


def test_r11_ensure_secret_concurrent_threads_return_identical(
    tmp_path: Path,
) -> None:
    """Multiple threads spawning concurrently must all walk away with the
    SAME secret (one wins O_EXCL, the others read what the winner wrote).
    Thread-level test exercises the in-process race; the cross-process
    case is identical at the syscall layer (O_EXCL is OS-enforced)."""
    from ccs.adapters.claude_code.auth import ensure_secret

    tokens: list[str] = []
    tokens_lock = threading.Lock()
    barrier = threading.Barrier(8)

    def worker() -> None:
        barrier.wait()
        tok = ensure_secret(tmp_path)
        with tokens_lock:
            tokens.append(tok)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads: t.start()
    for t in threads: t.join()
    assert len(set(tokens)) == 1, (
        f"concurrent ensure_secret returned different tokens: {set(tokens)}"
    )


# ----------------------------------------------------------------------
# ADV-001 — prepare-for-migration drain semantics
# ----------------------------------------------------------------------


def test_adv001_pre_edit_rejected_during_migration_drain(
    coordinator, client: _Client
) -> None:
    """ADV-001: after prepare-for-migration sets the draining flag, a new
    pre-edit on a tracked artifact must be rejected with 503 + a
    structured error rather than minting an EXCLUSIVE that the agent
    can never post-edit."""
    # Flip the flag directly so we don't have to wait for the full
    # drain → invalidate → shutdown sequence in this unit test.
    coordinator._migration_draining = True
    try:
        status, body = client.post(
            "/hooks/pre-edit",
            {"session_id": _sid("adv001-A"), "path": "plan.md"},
        )
        assert status == 503
        assert "migration" in body.get("error", "").lower()
        assert "draining" in body.get("error", "").lower()
    finally:
        coordinator._migration_draining = False


def test_adv001_post_edit_continues_during_migration_drain(
    coordinator, client: _Client
) -> None:
    """ADV-001: post-edit must still serve while draining so in-flight
    pre-edit→post-edit chains can complete naturally. This is the whole
    point of the draining-flag fix vs. an immediate hard shutdown."""
    sid = _sid("adv001-B")
    # Acquire an EXCLUSIVE before flipping the flag (the in-flight
    # request whose post-edit we want to allow through).
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})

    coordinator._migration_draining = True
    try:
        status, body = client.post(
            "/hooks/post-edit",
            {
                "session_id": sid,
                "path": "plan.md",
                "content_hash": _hash("adv001-B"),
                "success": True,
            },
        )
        assert status == 200, (
            f"post-edit must complete during drain; got {status}: {body!r}"
        )
        assert body.get("ok") is True
    finally:
        coordinator._migration_draining = False


def test_adv001_pre_read_continues_during_migration_drain(
    coordinator, client: _Client
) -> None:
    """ADV-001: pre-read is a non-mutating endpoint and must keep
    serving during the migration drain window."""
    coordinator._migration_draining = True
    try:
        status, body = client.post(
            "/hooks/pre-read",
            {"session_id": _sid("adv001-C"), "path": "plan.md"},
        )
        assert status == 200
    finally:
        coordinator._migration_draining = False


def test_adv001_prepare_for_migration_returns_immediately_with_draining_flag(
    coordinator, client: _Client
) -> None:
    """The handler now returns {ok, draining:true, drain_timeout_ms} as
    soon as it flips the flag. The drain + invalidate + shutdown
    sequence runs in a background thread; the CLI polls /status to
    observe the coordinator becoming unreachable."""
    status, body = client.post(
        "/admin/prepare-for-migration", {},
        headers_override={"Coherence-Local-Operator": "true"},
    )
    assert status == 200
    assert body["ok"] is True
    assert body["draining"] is True
    assert body["drain_timeout_ms"] > 0
    assert body["shutdown_scheduled_in_ms"] >= body["drain_timeout_ms"]
    # Background thread will close the coordinator; the fixture's
    # shutdown is idempotent so cleanup still works.


def test_adv001_repeated_prepare_for_migration_is_idempotent(
    coordinator, client: _Client
) -> None:
    """A second prepare-for-migration call while already draining must
    not start a second drain sequence — it returns the already_in_progress
    envelope."""
    coordinator._migration_draining = True
    try:
        status, body = client.post(
            "/admin/prepare-for-migration", {},
            headers_override={"Coherence-Local-Operator": "true"},
        )
        assert status == 200
        assert body["ok"] is True
        assert body["draining"] is True
        assert body.get("already_in_progress") is True
    finally:
        coordinator._migration_draining = False


def test_a_failed_store_read_in_the_migration_walk_is_logged_once_and_the_coordinator_still_stops(
    coordinator, client: _Client,
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    """The drain's walk over the remaining write grants runs after the
    answer. A store read that fails partway is logged as one error entry and
    the coordinator still stops; the answer is the one a clean drain gets.

    Prevents a drain thread that dies on its first failed read and leaves the
    coordinator serving after the operator asked it to stop for a
    migration."""
    from ccs.core.exceptions import CasRetryable

    paths = ["docs/a.md", "docs/b.md", "docs/c.md"]
    client.post("/policy/track", {"paths": paths})
    for path in paths:
        status, _ = client.post("/hooks/pre-read", {"session_id": _sid("walk-reader"), "path": path})
        assert status == 200
    real_state_map = coordinator.registry.get_state_map
    reads: list[object] = []

    def _fails_on_the_second(artifact_id: uuid.UUID) -> dict:
        reads.append(artifact_id)
        if len(reads) == 2:
            raise CasRetryable(artifact_id, "08006")
        return real_state_map(artifact_id)

    monkeypatch.setattr(coordinator.registry, "get_state_map", _fails_on_the_second)
    caplog.set_level(logging.INFO, logger="ccs.adapters.claude_code.coordinator_server")

    status, answer = client.post(
        "/admin/prepare-for-migration", {}, headers_override={"Coherence-Local-Operator": "true"},
    )

    assert (status, answer) == (200, {
        "ok": True, "draining": True, "drain_timeout_ms": 5000, "shutdown_scheduled_in_ms": 5100,
    })
    deadline = time.monotonic() + 10.0
    while not coordinator.shutting_down and time.monotonic() < deadline:
        time.sleep(0.02)
    assert coordinator.shutting_down, "the drain never reached shutdown after a failed store read"
    assert len(reads) >= 2, "control: the walk reached the read that fails"
    errors = [
        r for r in caplog.records
        if r.name == "ccs.adapters.claude_code.coordinator_server" and r.levelno >= logging.ERROR
    ]
    assert len(errors) == 1 and "prepare-for-migration" in errors[0].getMessage(), errors


# ----------------------------------------------------------------------
# P1 #5 — watchdog late-completion detector
# ----------------------------------------------------------------------


def test_p1_5_watchdog_late_completion_increments_counter(
    coordinator,
) -> None:
    """When run_with_watchdog times out and the underlying future
    later completes successfully, the late-completion counter must
    increment (the log line is CRITICAL only when the body won its
    request's abort guard, #338; this one has no token)."""
    import threading as _t
    from concurrent.futures import TimeoutError as _FuturesTimeout

    # Replace HANDLER_TIMEOUT_SEC for the duration of the test so we
    # don't have to wait 4s. The work function blocks until the test
    # releases it, then returns a successful payload.
    release = _t.Event()
    def slow_work() -> dict:
        release.wait(timeout=5.0)
        return {"ok": True, "late": True}

    import ccs.adapters.claude_code.coordinator_server as mod
    original_timeout = mod.HANDLER_TIMEOUT_SEC
    try:
        mod.HANDLER_TIMEOUT_SEC = 0.05  # 50ms — fire timeout fast
        before = coordinator._watchdog_late_completion_total
        try:
            coordinator.run_with_watchdog(slow_work)
        except _FuturesTimeout:
            pass
        else:
            pytest.fail("expected FuturesTimeout")
        # Now release the work; the future completes successfully and
        # the done_callback fires (asynchronously — give the pool a
        # moment to schedule the callback).
        release.set()
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            if coordinator._watchdog_late_completion_total > before:
                break
            time.sleep(0.020)
        assert coordinator._watchdog_late_completion_total == before + 1, (
            f"expected late-completion counter to increment by 1; "
            f"before={before} after={coordinator._watchdog_late_completion_total}"
        )
    finally:
        mod.HANDLER_TIMEOUT_SEC = original_timeout
        release.set()


def test_p1_5_late_failure_does_not_increment_counter(
    coordinator,
) -> None:
    """If a timed-out future later RAISES rather than completing, no
    phantom state landed in the registry — counter must NOT increment."""
    import threading as _t
    from concurrent.futures import TimeoutError as _FuturesTimeout

    release = _t.Event()
    def slow_failing_work() -> dict:
        release.wait(timeout=5.0)
        raise RuntimeError("late failure")

    import ccs.adapters.claude_code.coordinator_server as mod
    original_timeout = mod.HANDLER_TIMEOUT_SEC
    try:
        mod.HANDLER_TIMEOUT_SEC = 0.05
        before = coordinator._watchdog_late_completion_total
        try:
            coordinator.run_with_watchdog(slow_failing_work)
        except _FuturesTimeout:
            pass
        # Release; future fails late; counter should NOT increment.
        release.set()
        time.sleep(0.3)
        assert coordinator._watchdog_late_completion_total == before, (
            f"late-failure path must not bump phantom-grant counter; "
            f"before={before} after={coordinator._watchdog_late_completion_total}"
        )
    finally:
        mod.HANDLER_TIMEOUT_SEC = original_timeout
        release.set()


def test_p1_5_status_metrics_exposes_late_completion_counter(
    client: _Client, coordinator,
) -> None:
    """The new counter must show up in /status?detail=metrics so
    operators can spot a phantom-grant cluster in a bug report."""
    status, body = client.get("/status?detail=metrics")
    assert status == 200
    assert "watchdog_late_completion_total" in body
    assert isinstance(body["watchdog_late_completion_total"], int)


# ----------------------------------------------------------------------
# P1 #6 — 401 visibility (hook.secret deletion / bearer mismatch)
# ----------------------------------------------------------------------


def test_p1_6_401_increments_auth_counter(coordinator) -> None:
    """A request with a wrong bearer must bump auth_401_total so
    operators can spot a hook.secret deletion via /status."""
    url = f"http://127.0.0.1:{coordinator.port}/hooks/pre-read"
    req = urlrequest.Request(
        url, data=b"{}", method="POST",
        headers={
            "Authorization": "Bearer wrong-secret",
            "Host": "127.0.0.1",
            "Content-Type": "application/json",
        },
    )
    before = coordinator._auth_401_total
    try:
        urlrequest.urlopen(req, timeout=5)
        pytest.fail("expected 401")
    except urlerror.HTTPError as e:
        assert e.code == 401
    assert coordinator._auth_401_total == before + 1


def test_p1_6_repeated_401s_dedupe_warning_logs(
    coordinator, caplog: pytest.LogCaptureFixture
) -> None:
    """Counter bumps every 401; WARNING log dedupes to once per 60s so
    a burst of bad requests doesn't drown the log."""
    import logging
    caplog.set_level(logging.WARNING, logger="ccs.adapters.claude_code.coordinator_server")
    url = f"http://127.0.0.1:{coordinator.port}/hooks/pre-read"
    def fire_bad() -> None:
        req = urlrequest.Request(
            url, data=b"{}", method="POST",
            headers={
                "Authorization": "Bearer wrong-secret",
                "Host": "127.0.0.1",
                "Content-Type": "application/json",
            },
        )
        try:
            urlrequest.urlopen(req, timeout=5)
        except urlerror.HTTPError:
            pass

    before_total = coordinator._auth_401_total
    fire_bad()
    fire_bad()
    fire_bad()
    assert coordinator._auth_401_total == before_total + 3
    auth_warnings = [
        r for r in caplog.records
        if "auth: 401" in r.getMessage()
    ]
    # First call emits the warning; next two are deduped.
    assert len(auth_warnings) == 1, (
        f"expected exactly one 401 WARNING per dedupe window; got {len(auth_warnings)}: "
        f"{[r.getMessage() for r in auth_warnings]}"
    )
    message = auth_warnings[0].getMessage()
    assert "only when it starts" in message
    assert "restart the coordinator" in message
    assert "reopen that client" in message
    assert "missing" not in message
    assert "wrong-secret" not in message


def test_p1_6_status_metrics_exposes_auth_401_counter(client: _Client) -> None:
    """auth_401_total visible in /status?detail=metrics."""
    status, body = client.get("/status?detail=metrics")
    assert status == 200
    assert "auth_401_total" in body
    assert isinstance(body["auth_401_total"], int)


# ----------------------------------------------------------------------
# ADV-004 — stable-grant sweep records preemption notice on reclamation
# ----------------------------------------------------------------------


def test_adv004_sweep_reclamation_records_preemption_notice(
    coordinator, client: _Client,
) -> None:
    """ADV-004: the stable-grant sweep must record a preemption notice
    for the reclaimed victim — otherwise the victim's eventual
    post-edit fails CoherenceError with no F4 context."""
    from ccs.adapters.claude_code.coordinator_server import (
        SWEEP_RECLAMATION_PREEMPTER_ID,
        session_to_agent_id,
    )

    sid = _sid("adv004-A")
    agent_id = session_to_agent_id(sid)
    # Acquire EXCLUSIVE via pre-edit on a tracked artifact.
    s, _ = client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    assert s == 200
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    assert artifact_id is not None

    # Drive the shipped sweep pass (the coordinator loop's own callback) with
    # a tick well past the agent's last heartbeat, so reclaim_heartbeat fires.
    reclaimed_n = _sweep(coordinator, int(time.time()) + 999_999)
    assert reclaimed_n == 1, "sweep should have reclaimed exactly one M/E grant"

    # The preemption notice for the victim must be present and tagged
    # with the sweep-sentinel preempter.
    popped = coordinator.registry.pop_preemption_notice(agent_id, artifact_id)
    assert popped is not None
    preempter_id, _preempted_at = popped
    assert preempter_id == SWEEP_RECLAMATION_PREEMPTER_ID


def test_adv004_post_edit_after_reclamation_returns_reclaimed_message(
    coordinator, client: _Client,
) -> None:
    """End-to-end: pre-edit → sweep reclaims → post-edit gets the F4
    'reclaimed by coordinator sweep' message (NOT the generic
    CoherenceError) and the response carries reclaimed=True instead of
    preempted=True."""
    sid = _sid("adv004-B")
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})

    # The shipped sweep pass reclaims the grant and records the notice
    # through the coordinator loop's own callback.
    assert _sweep(coordinator, int(time.time()) + 999_999) == 1

    # Now post-edit fires — should fail with the reclaimed-message.
    s, body = client.post("/hooks/post-edit", {
        "session_id": sid,
        "path": "plan.md",
        "content_hash": _hash("adv004-B-late"),
        "success": True,
    })
    assert s == 200, body
    assert body.get("ok") is False
    assert body.get("reclaimed") is True, (
        f"expected reclaimed=True in F4 response; got {body!r}"
    )
    assert "reclaimed by the coordinator sweep" in body.get("reason", "")
    assert "plan.md" in body.get("reason", "")
    # And NOT the peer-preemption message
    assert "preempted by session" not in body.get("reason", "")


def test_post_edit_fence_reject_returns_stable_reason(
    coordinator, client: _Client,
) -> None:
    """End-to-end: the read-generation fence race window — the grant is still
    EXCLUSIVE but a sweep superseded the claim (owner_generation advanced
    between commit()'s state check and the version persist). post-edit must
    return the STABLE stale_read_generation reason (exact constant, not
    str(exc)) plus current_version, land no phantom bump, and leak no MWB
    transient."""
    from ccs.adapters.claude_code.coordinator_server import session_to_agent_id
    from ccs.core.exceptions import STALE_READ_GENERATION_REASON

    sid = _sid("fence-race")
    agent_id = session_to_agent_id(sid)
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    assert artifact_id is not None

    # Manufacture the race: generation advances while the state stays E
    # (a direct bump stands in for the sweep firing mid-commit; autocommit
    # connection, so no transaction is held open against the server).
    coordinator.registry._conn.execute(
        "UPDATE artifacts SET owner_generation = owner_generation + 1 WHERE id = ?",
        (artifact_id.hex,),
    )
    before = coordinator.registry.get_artifact(artifact_id).version

    s, body = client.post("/hooks/post-edit", {
        "session_id": sid,
        "path": "plan.md",
        "content_hash": _hash("fence-late"),
        "success": True,
    })
    assert s == 200, body
    assert body.get("ok") is False
    assert body.get("reason") == STALE_READ_GENERATION_REASON
    assert body.get("current_version") == before
    # No phantom version bump; no leaked MWB transient (review P1 regression).
    assert coordinator.registry.get_artifact(artifact_id).version == before
    assert coordinator.registry.get_agent_transient(artifact_id, agent_id) is None


def test_adv004_sweep_on_reclaim_callback_exception_does_not_break_sweep(
    coordinator,
) -> None:
    """Defensive: if the on_reclaim callback raises, the sweep continues
    and the reclamation itself still lands. The callback is telemetry
    surface; its failure must not block coherence guarantees."""
    from ccs.adapters.claude_code.coordinator_server import session_to_agent_id

    sid = _sid("adv004-C")
    agent_id = session_to_agent_id(sid)
    # Acquire EXCLUSIVE.
    coordinator.register_session(sid)
    artifact_id = coordinator.registry.resolve_or_register("plan.md", content_hash="")
    coordinator.registry.set_agent_state(
        artifact_id, agent_id, MESIState.EXCLUSIVE,
        trigger="test_setup", tick=0, content_hash=None,
    )

    raises_counter = {"n": 0}
    def raising_callback(*_a, **_kw) -> None:
        raises_counter["n"] += 1
        raise RuntimeError("simulated telemetry failure")

    reclaimed_n = coordinator.service.enforce_stable_grant_timeouts(
        current_tick=int(time.time()) + 999_999,
        heartbeat_timeout_ticks=1,
        max_hold_ticks=999_999_999,
        on_reclaim=raising_callback,
    )
    assert reclaimed_n == 1, "reclamation must still land despite callback failure"
    assert raises_counter["n"] == 1
    # The agent's state is invalid (the reclamation itself succeeded).
    assert coordinator.registry.get_agent_state(artifact_id, agent_id) == MESIState.INVALID


# ----------------------------------------------------------------------
# REL-01 — shutdown drain deadlock (suppressed false positive; locked by test)
# ----------------------------------------------------------------------


def test_rel01_drain_no_deadlock_under_concurrent_dispatch(tmp_path: Path) -> None:
    """REL-01: the reviewer's deeper trace suppressed this as a false
    positive — Condition.wait() releases _in_flight_lock during the
    drain, and acquire_handler_slot's atomic shutting_down check
    prevents new in-flight bumps after shutdown begins. Stress-test
    the invariant: 50 concurrent dispatches racing against shutdown()
    must not deadlock the drain. If REL-01 ever becomes real again
    (e.g., a refactor introduces a non-Condition lock ordering), this
    test will hang and pytest will time out — making the regression
    loud."""
    import threading as _t
    srv = CoordinatorHTTPServer(tmp_path, port=0, instance_id="rel01")
    srv.serve_in_thread()
    secret = load_secret(srv.coordinator_root)
    assert secret is not None
    client = _Client("127.0.0.1", srv.port, secret)

    fire_results: list[int] = []
    def fire(i: int) -> None:
        try:
            s, _ = client.post(
                "/hooks/pre-read",
                {"session_id": _sid(f"rel01-{i}"), "path": "CLAUDE.md"},
            )
            fire_results.append(s)
        except Exception:
            fire_results.append(-1)

    # 50 dispatch threads racing against a delayed shutdown.
    threads = [_t.Thread(target=fire, args=(i,)) for i in range(50)]
    for t in threads:
        t.start()

    # Brief pause so some requests are mid-flight when shutdown fires.
    time.sleep(0.020)

    shutdown_done = _t.Event()
    def call_shutdown() -> None:
        srv.shutdown()
        shutdown_done.set()
    _t.Thread(target=call_shutdown, daemon=True).start()

    # The shutdown MUST complete within IN_FLIGHT_DRAIN_TIMEOUT_SEC + a
    # small margin (handlers in-flight when drain started should
    # complete quickly; new ones after shutting_down=True are denied).
    assert shutdown_done.wait(timeout=10.0), (
        "shutdown deadlocked (REL-01 regression — drain never completed)"
    )
    for t in threads:
        t.join(timeout=2.0)
    # All responses are either 200 (handled) or 503 (post-shutdown) or
    # -1 (connection lost during shutdown). No 500s or hangs.
    assert all(r in (200, 503, -1) for r in fire_results), (
        f"unexpected status codes during shutdown race: {fire_results}"
    )


# ----------------------------------------------------------------------
# REL-03 — free-threading-safe reliability counters
# ----------------------------------------------------------------------


def test_rel03_watchdog_timeouts_counter_under_concurrent_increment(
    tmp_path: Path,
) -> None:
    """REL-03: under free-threading Py 3.13+ or PyPy, ``x += 1`` on a
    plain int is NOT atomic — concurrent threads can tear the increment
    and lose counts. Reliability counters protect with a lock; this
    test verifies that 1000 concurrent increments from 50 threads land
    as exactly 1000 (no torn writes)."""
    import threading as _t
    srv = CoordinatorHTTPServer(tmp_path, port=0, instance_id="rel03")
    try:
        N_THREADS = 50
        N_PER_THREAD = 20  # 1000 total
        def bump_many() -> None:
            for _ in range(N_PER_THREAD):
                srv.increment_watchdog_timeout()
        threads = [_t.Thread(target=bump_many) for _ in range(N_THREADS)]
        for t in threads: t.start()
        for t in threads: t.join()
        expected = N_THREADS * N_PER_THREAD
        assert srv._watchdog_timeouts_total == expected, (
            f"counter torn under concurrent increment: "
            f"expected {expected}, got {srv._watchdog_timeouts_total}"
        )
    finally:
        srv.shutdown()


def test_rel03_watchdog_queue_overflow_counter_under_concurrent_increment(
    tmp_path: Path,
) -> None:
    """Same contract for the queue-overflow counter."""
    import threading as _t
    srv = CoordinatorHTTPServer(tmp_path, port=0, instance_id="rel03b")
    try:
        N_THREADS = 50
        N_PER_THREAD = 20
        def bump_many() -> None:
            for _ in range(N_PER_THREAD):
                srv.increment_watchdog_queue_overflow()
        threads = [_t.Thread(target=bump_many) for _ in range(N_THREADS)]
        for t in threads: t.start()
        for t in threads: t.join()
        expected = N_THREADS * N_PER_THREAD
        assert srv._watchdog_queue_overflows_total == expected
    finally:
        srv.shutdown()


# ----------------------------------------------------------------------
# ADV-005 — empty/missing body rejected with explicit 400
# ----------------------------------------------------------------------


def test_adv005_content_length_zero_returns_explicit_400(coordinator) -> None:
    """ADV-005: a POST with Content-Length:0 must produce an explicit
    'missing or empty body' 400, not fall through to per-field
    validation errors that mask the real cause."""
    url = f"http://127.0.0.1:{coordinator.port}/hooks/pre-read"
    secret = load_secret(coordinator.coordinator_root)
    req = urlrequest.Request(
        url, data=b"", method="POST",
        headers={
            "Authorization": f"Bearer {secret}",
            "Host": "127.0.0.1",
            "Content-Type": "application/json",
            "Content-Length": "0",
        },
    )
    try:
        urlrequest.urlopen(req, timeout=5)
        pytest.fail("expected 400")
    except urlerror.HTTPError as e:
        assert e.code == 400
        body = json.loads(e.read().decode())
        assert "empty body" in body["error"].lower() or "missing" in body["error"].lower()


def test_adv005_missing_content_length_returns_400(coordinator) -> None:
    """A POST with no Content-Length header at all should also reject
    with the same explicit error (Content-Length defaults to 0 in
    _read_json on missing)."""
    url = f"http://127.0.0.1:{coordinator.port}/hooks/pre-read"
    secret = load_secret(coordinator.coordinator_root)
    # Build via raw socket to omit Content-Length entirely (urllib auto-adds it).
    import socket as _socket
    sock = _socket.create_connection(("127.0.0.1", coordinator.port))
    try:
        sock.sendall(
            f"POST /hooks/pre-read HTTP/1.0\r\n"
            f"Host: 127.0.0.1\r\n"
            f"Authorization: Bearer {secret}\r\n"
            f"Content-Type: application/json\r\n"
            f"\r\n".encode()
        )
        resp = b""
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                break
            resp += chunk
        # The status line is the first line of the response.
        first_line = resp.split(b"\r\n", 1)[0].decode()
        assert "400" in first_line, f"expected 400, got: {first_line}"
    finally:
        sock.close()


# ----------------------------------------------------------------------
# AC-05 — degraded response shape varies by endpoint contract
# ----------------------------------------------------------------------


def test_ac05_pre_edit_degraded_response_returns_ok_shape(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """pre-edit's wire contract is {ok: bool}; degraded envelope on
    watchdog timeout must include ok=True so clients reading
    result.get('ok') don't see None. AC-05 fix."""
    from concurrent.futures import TimeoutError as FuturesTimeout

    def force_timeout(fn, abort=None, deadline=None):
        raise FuturesTimeout()

    monkeypatch.setattr(coordinator, "run_with_watchdog", force_timeout)
    status, body = client.post(
        "/hooks/pre-edit",
        {"session_id": _sid("ac05-pre-edit"), "path": "plan.md"},
    )
    assert status == 200
    assert body.get("ok") is True, (
        f"pre-edit degraded envelope must include ok=True; got {body!r}"
    )
    assert body.get("degraded") is True
    # #236: the admit says the check did not run, context-only -- an "allow"
    # would skip Claude Code's own permission prompt for the Edit or Write.
    hso = body.get("hookSpecificOutput")
    assert isinstance(hso, dict) and "permissionDecision" not in hso, body
    assert "could not verify" in hso.get("additionalContext", ""), body


def test_ac05_post_edit_degraded_response_returns_ok_shape(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """post-edit's wire contract is {ok: bool}; degraded envelope must
    include ok=True. AC-05 fix."""
    from concurrent.futures import TimeoutError as FuturesTimeout

    def force_timeout(fn, abort=None, deadline=None):
        raise FuturesTimeout()

    monkeypatch.setattr(coordinator, "run_with_watchdog", force_timeout)
    status, body = client.post(
        "/hooks/post-edit",
        {
            "session_id": _sid("ac05-post-edit"),
            "path": "plan.md",
            "content_hash": _hash("ac05"),
            "success": True,
        },
    )
    assert status == 200
    assert body.get("ok") is True
    assert body.get("degraded") is True


def test_ac05_session_stop_degraded_response_returns_ok_shape(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """session-stop's wire contract is {ok: bool}; degraded envelope
    must include ok=True. AC-05 fix."""
    from concurrent.futures import TimeoutError as FuturesTimeout

    def force_timeout(fn, abort=None, deadline=None):
        raise FuturesTimeout()

    monkeypatch.setattr(coordinator, "run_with_watchdog", force_timeout)
    status, body = client.post(
        "/hooks/session-stop", {"session_id": _sid("ac05-session-stop")}
    )
    assert status == 200
    assert body.get("ok") is True
    assert body.get("degraded") is True


def test_ac05_pre_read_degraded_response_keeps_status_fresh_shape(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """pre-read's wire contract is {status: ...}; degraded envelope
    keeps the fresh-shape envelope so clients checking status
    don't see ok=None. AC-05 contract preservation."""
    from concurrent.futures import TimeoutError as FuturesTimeout

    def force_timeout(fn, abort=None, deadline=None):
        raise FuturesTimeout()

    monkeypatch.setattr(coordinator, "run_with_watchdog", force_timeout)
    status, body = client.post(
        "/hooks/pre-read",
        {"session_id": _sid("ac05-pre-read"), "path": "plan.md"},
    )
    assert status == 200
    assert body.get("status") == "fresh"
    assert body.get("degraded") is True
    # Crucially, pre-read's degraded envelope does NOT include ok.
    assert "ok" not in body


def test_a7_degraded_read_surfaces_advisory_not_silent(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A7: a watchdog-degraded read must NOT silently pass as verified-fresh.
    The degraded envelope now carries a hookSpecificOutput advisory the model
    sees (the hook client passes it straight through), so an in-queue/processing
    timeout cannot masquerade as a confirmed fresh read."""
    from concurrent.futures import TimeoutError as FuturesTimeout

    def force_timeout(fn, abort=None, deadline=None):
        raise FuturesTimeout()

    monkeypatch.setattr(coordinator, "run_with_watchdog", force_timeout)
    status, body = client.post(
        "/hooks/pre-read",
        {"session_id": _sid("a7-degraded"), "path": "plan.md"},
    )
    assert status == 200
    assert body.get("status") == "fresh"
    assert body.get("degraded") is True
    hso = body.get("hookSpecificOutput")
    assert isinstance(hso, dict), "degraded read must carry an advisory (non-silent)"
    assert "timed out" in hso.get("additionalContext", "").lower(), (
        f"advisory must explain the freshness check did not run; got {hso!r}"
    )


# ----------------------------------------------------------------------
# Pre-edit's degraded disposition vs. the acquire-or-fail refusal (#196)
#
# A timed-out pre-edit is answered without its work body's decision, and the
# body keeps running in the watchdog pool. These tests drive the REAL watchdog:
# run_with_watchdog is not replaced. The registry's write lock is held from a
# helper thread past a shortened deadline -- the contention that makes a
# handler time out in production -- so the answer, and whatever the abandoned
# body does once the lock frees, are the shipped code paths.
# ----------------------------------------------------------------------

# The held lock, not this value, is what makes the request time out; it only
# needs to be short enough to keep the tests fast.
#
# Every session below CLAIMS and presents its caller principal. pre-edit is
# require-class, and its gate runs BEFORE the work body: a presented principal
# resolves from the service's in-process cache on the handler thread, but an
# absent one on a never-claimed session is first looked up in the durable store
# under the very registry lock these tests hold. That lookup is bounded by the
# same watchdog deadline, so it would time out in the GATE and answer degraded
# before the work body ever ran -- and these tests measure the work body. The
# gate's own timeout is pinned in the caller-principal section below ("the gate
# under registry contention").
_DEGRADE_DEADLINE_SEC = 0.25
_ABANDONED_BODY_SETTLE_SEC = 5.0


class _HeldRegistryLock:
    """Hold the coordinator registry's write lock from a helper thread.

    A pre-edit work body's first registry call blocks on this lock, so the
    request outlives the watchdog deadline. ``release`` lets the abandoned body
    run, which is the moment its late effects either land or abort."""

    def __init__(self, coordinator: CoordinatorHTTPServer) -> None:
        self._lock = coordinator.registry._lock
        self._held = threading.Event()
        self._release = threading.Event()
        self._thread = threading.Thread(target=self._hold, daemon=True)

    def _hold(self) -> None:
        with self._lock:
            self._held.set()
            self._release.wait(timeout=30.0)

    def __enter__(self) -> "_HeldRegistryLock":
        self._thread.start()
        if not self._held.wait(timeout=5.0):
            pytest.fail("helper thread never acquired the registry write lock")
        return self

    def release(self) -> None:
        self._release.set()
        self._thread.join(timeout=5.0)
        if self._thread.is_alive():
            pytest.fail("helper thread still holds the registry write lock after release")

    def __exit__(self, *exc_info: object) -> None:
        self._release.set()
        self._thread.join(timeout=5.0)


def _await_abandoned_body_settled(
    coordinator: CoordinatorHTTPServer, *, aborts_before: int, completions_before: int,
) -> None:
    """Wait until the timed-out body has finished one way or the other.

    The watchdog's done-callback bumps ``watchdog_late_aborts_total`` when the
    body aborted at the registry lock and ``watchdog_late_completion_total``
    when it ran to the end, so either counter moving means the registry now
    shows everything the body will ever do."""
    deadline = time.monotonic() + _ABANDONED_BODY_SETTLE_SEC
    while time.monotonic() < deadline:
        if (coordinator._watchdog_late_aborts_total > aborts_before
                or coordinator._watchdog_late_completion_total > completions_before):
            return
        time.sleep(0.010)
    pytest.fail(
        f"the timed-out pre-edit body never settled within {_ABANDONED_BODY_SETTLE_SEC}s: "
        f"watchdog_late_aborts_total stayed {coordinator._watchdog_late_aborts_total} "
        f"and watchdog_late_completion_total stayed "
        f"{coordinator._watchdog_late_completion_total}"
    )


def _agent_state_on(coordinator: CoordinatorHTTPServer, path: str, sid: str) -> MESIState | None:
    artifact_id = coordinator.registry.lookup_artifact_id_by_name(path)
    assert artifact_id is not None, f"{path} was never registered"
    return coordinator.registry.get_agent_state(artifact_id, session_to_agent_id(sid, None))


def test_pre_edit_watchdog_timeout_answers_the_named_degraded_disposition(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A pre-edit that times out answers exactly ``_PRE_EDIT_DEGRADED_RESPONSE``.

    Prevents the call site and the named constant drifting apart. The guard
    test below holds the CONSTANT to the rule; this is the only test that ties
    what the route actually sends to that constant, so a change that corrects
    the constant but leaves the call site passing another envelope would ship
    the old answer under a green guard. The AC-05 shape test cannot see that:
    it pins ``ok: true`` itself rather than the constant, and it replaces
    ``run_with_watchdog`` wholesale."""
    import ccs.adapters.claude_code.coordinator_server as mod

    sid = _sid("u8-timed-out")
    principal = _explicit_claim(client, sid)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timeouts_before = coordinator._watchdog_timeouts_total
    aborts_before = coordinator._watchdog_late_aborts_total
    completions_before = coordinator._watchdog_late_completion_total

    with _HeldRegistryLock(coordinator) as held:
        status, body = client.post(
            "/hooks/pre-edit", {"session_id": sid, "path": "plan.md"}, principal=principal)
        held.release()
    _await_abandoned_body_settled(
        coordinator, aborts_before=aborts_before, completions_before=completions_before)

    assert coordinator._watchdog_timeouts_total == timeouts_before + 1, (
        "the request did not time out, so this measured the undegraded route")
    assert status == 200
    assert body == mod._PRE_EDIT_DEGRADED_RESPONSE, (
        f"a timed-out pre-edit answered {body!r}, not the named disposition")


def test_pre_edit_late_body_after_timeout_grants_nothing_and_leaves_the_holder(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Once released, a timed-out pre-edit's abandoned body must not grant the
    caller EXCLUSIVE, and must not invalidate the peer holding it.

    Prevents a late acquire contradicting the answer already written. The
    caller was answered before any grant decision; if the body then acquired,
    the caller would hold an EXCLUSIVE it was never told about and the holder
    would lose a grant nobody reported taking -- the #196 displacement,
    landing after the fact. The A6 abort at the registry lock is what stops
    it, and this pins that the abort reaches pre-edit's acquire, in the one
    scenario an acquire-or-fail refusal exists for: a live holder. The closing
    undegraded call is the control: it shows the same request, not timed out,
    does displace that holder, so the scenario really reaches the acquire."""
    import ccs.adapters.claude_code.coordinator_server as mod

    path = "plan.md"
    holder, caller = _sid("u8-holder"), _sid("u8-late-caller")
    holder_principal = _explicit_claim(client, holder)
    caller_principal = _explicit_claim(client, caller)
    status, _ = client.post(
        "/hooks/pre-edit", {"session_id": holder, "path": path}, principal=holder_principal)
    assert status == 200
    assert _agent_state_on(coordinator, path, holder) == MESIState.EXCLUSIVE
    assert _agent_state_on(coordinator, path, caller) is None

    undegraded_deadline = mod.HANDLER_TIMEOUT_SEC
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    aborts_before = coordinator._watchdog_late_aborts_total
    completions_before = coordinator._watchdog_late_completion_total
    with _HeldRegistryLock(coordinator) as held:
        status, body = client.post(
            "/hooks/pre-edit", {"session_id": caller, "path": path}, principal=caller_principal)
        held.release()
    _await_abandoned_body_settled(
        coordinator, aborts_before=aborts_before, completions_before=completions_before)
    assert status == 200
    assert body.get("degraded") is True, f"the request was not degraded: {body!r}"

    assert _agent_state_on(coordinator, path, caller) is None, (
        "the abandoned body granted the timed-out caller a grant it was never told about")
    assert _agent_state_on(coordinator, path, holder) == MESIState.EXCLUSIVE, (
        "the abandoned body invalidated the live holder after the caller was answered")
    assert coordinator._watchdog_late_aborts_total == aborts_before + 1
    assert coordinator._watchdog_late_completion_total == completions_before

    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", undegraded_deadline)
    status, body = client.post(
        "/hooks/pre-edit", {"session_id": caller, "path": path}, principal=caller_principal)
    assert status == 200 and "degraded" not in body, body
    assert _agent_state_on(coordinator, path, caller) == MESIState.EXCLUSIVE
    assert _agent_state_on(coordinator, path, holder) == MESIState.INVALID


def test_pre_edit_degraded_disposition_refuses_once_acquire_or_fail_can_refuse() -> None:
    """A timed-out pre-edit that opted in to acquire-or-fail must answer
    ``ok: false``, never the admit.

    Prevents the refusal asked for in #196 growing a hole at the watchdog
    seam. The contention that makes displacing a holder worth refusing is the
    same contention that times a handler out; if the opted-in timeout answer
    were ``ok: true``, an opted-in caller would be told to proceed over the
    holder it asked not to displace. ``ok: false`` is the shape
    ``CoherentVolume._check_grant`` refuses in both ``on_error`` modes;
    ``ok: true`` it lets through under ``degrade``.

    The opted-in requests have their own timeout answer, so this holds that
    one, with no condition on the refusal set: it holds both the timeout
    refusal and the in-time ``other_holder`` refusal an opted-in request gets
    while another agent holds the path. The opted-in timeout tests tie the
    named disposition to what the route sends, so this is not a check on a
    constant nobody reads."""
    import ccs.adapters.claude_code.coordinator_server as mod

    refusal_reasons = mod._ACQUIRE_OR_FAIL_REFUSAL_REASONS
    disposition = mod._PRE_EDIT_UNAVAILABLE_RESPONSE
    assert isinstance(refusal_reasons, frozenset)
    assert all(isinstance(reason, str) and reason for reason in refusal_reasons)
    assert "other_holder" in refusal_reasons, (
        f"pre-edit refuses an opted-in request with other_holder in time, but the "
        f"registered refusals are {sorted(refusal_reasons)}")
    assert disposition.get("ok") is False, (
        f"pre-edit can refuse with {sorted(refusal_reasons)} but an opted-in "
        f"timed-out pre-edit answers {disposition!r}, which admits the edit"
    )
    assert disposition.get("reason") in refusal_reasons, (
        f"the opted-in timeout refusal answers {disposition.get('reason')!r}, "
        f"which is not among the registered refusals {sorted(refusal_reasons)}"
    )


# ----------------------------------------------------------------------
# T-01 — pre-bash notices-only branch (no stale paths, non-empty notices)
# ----------------------------------------------------------------------


def test_t01_pre_bash_notices_only_branch_surfaces_preemption(
    client: _Client
) -> None:
    """T-01 / ce-review: previously-untested branch in _handle_pre_bash —
    session has pending preemption notices but the Bash command reads
    only UNTRACKED paths. Expected: response carries hookSpecificOutput
    with the notice text but no stale_paths (status fresh)."""
    x = _sid("t01-X")
    y = _sid("t01-Y")
    # X acquires + commits plan.md (tracked), then Y commits → invalidates X.
    client.post("/hooks/pre-read", {"session_id": x, "path": "plan.md",
                                     "content_hash": _hash("v1")})
    client.post("/hooks/pre-edit", {"session_id": x, "path": "plan.md"})
    client.post("/hooks/post-edit", {"session_id": x, "path": "plan.md",
                                      "content_hash": _hash("v2"), "success": True})
    client.post("/hooks/pre-edit", {"session_id": y, "path": "plan.md"})
    client.post("/hooks/post-edit", {"session_id": y, "path": "plan.md",
                                      "content_hash": _hash("v3"), "success": True})
    # Now X has a pending preemption notice for plan.md.
    # X fires pre-bash with a command that reads only an UNTRACKED path.
    s, body = client.post("/hooks/pre-bash", {
        "session_id": x,
        "command": "cat /etc/hosts",  # untracked, never matches policy
    })
    assert s == 200
    # No tracked path → no stale_paths in response.
    assert "stale_paths" not in body or body["stale_paths"] == []
    # But X's pending notice should surface via additionalContext.
    out = body.get("hookSpecificOutput")
    if out is not None:
        # The notice prose lands here if the handler chose to surface.
        # Either path is acceptable per the contract — the notice may
        # also be deferred to the next pre-read.
        assert "plan.md" in out.get("additionalContext", "") or body.get("status") == "fresh"
    else:
        # Notice deferred to next pre-read — handler returned plain fresh.
        assert body.get("status") == "fresh"


# ----------------------------------------------------------------------
# L5 — idle/uptime use a monotonic clock (NTP-/suspend-safe)
# ----------------------------------------------------------------------


def test_l5_idle_and_uptime_use_monotonic_immune_to_wall_clock(
    tmp_path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """L5: idle_seconds / uptime_s are monotonic deltas, so a wall-clock
    (NTP step / suspend-resume) jump does not misfire or defer idle shutdown.
    Against the old time.time() body the backward-time assertions below fail."""
    import ccs.adapters.claude_code.coordinator_server as mod

    clock = {"t": 1000.0}
    monkeypatch.setattr(mod.time, "monotonic", lambda: clock["t"])
    with CoordinatorHTTPServer(tmp_path, port=0, instance_id="l5-test") as srv:
        # _started_at and _last_request_at were seeded at monotonic 1000.0.
        clock["t"] = 1030.0
        assert srv.idle_seconds == 30.0
        assert srv.uptime_s == 30.0
        # A wild wall-clock step (NTP back an hour / resume) must NOT perturb the
        # monotonic-based deltas — the core L5 regression assertion.
        monkeypatch.setattr(mod.time, "time", lambda: 1.0)
        assert srv.idle_seconds == 30.0
        assert srv.uptime_s == 30.0
        # mark_request resets idle on the monotonic clock.
        clock["t"] = 1100.0
        srv.mark_request()
        clock["t"] = 1105.0
        assert srv.idle_seconds == 5.0


# ----------------------------------------------------------------------
# /hooks/pre-read — want_owner_generation opt-in (the effect gate's
# pair-consistent comparand read). Absent the flag, every shipped shape is
# byte-unchanged (pinned by the exact-dict tests above).
# ----------------------------------------------------------------------


def test_pre_read_want_owner_generation_fresh_carries_pair(client: _Client) -> None:
    """The opt-in fresh response carries (version, owner_generation) from ONE
    registry snapshot; first observation seeds v1 at generation 0."""
    status, body = client.post(
        "/hooks/pre-read",
        {"session_id": _sid("gen1"), "path": "CLAUDE.md",
         "content_hash": _hash("abc"), "want_owner_generation": True},
    )
    assert status == 200
    assert body == {"status": "fresh", "version": 1, "owner_generation": 0}


def test_pre_read_want_owner_generation_valid_grant_carries_pair(client: _Client) -> None:
    """The already-granted fresh branch (not just first observation) also
    carries the pair on opt-in."""
    client.post("/hooks/pre-read",
                {"session_id": _sid("gen2"), "path": "CLAUDE.md", "content_hash": _hash("h1")})
    status, body = client.post(
        "/hooks/pre-read",
        {"session_id": _sid("gen2"), "path": "CLAUDE.md",
         "content_hash": _hash("h1"), "want_owner_generation": True},
    )
    assert status == 200
    assert body == {"status": "fresh", "version": 1, "owner_generation": 0}


def test_pre_read_want_owner_generation_stale_after_reclaim_shows_moved_epoch(
    coordinator, client: _Client
) -> None:
    """THE zombie re-validation read: a sweep reclaimed this session's grant, so
    the warn-stale response carries the SAME version but an ADVANCED
    owner_generation — the drift a version-only comparand cannot see."""
    sid = _sid("gen-zombie")
    status, _ = client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    assert status == 200
    reclaimed = coordinator.service.enforce_stable_grant_timeouts(
        current_tick=int(time.time()) + 999_999,
        heartbeat_timeout_ticks=1,
        max_hold_ticks=999_999_999,
    )
    assert reclaimed == 1, "sweep should have reclaimed exactly one M/E grant"
    status, body = client.post(
        "/hooks/pre-read",
        {"session_id": sid, "path": "plan.md", "want_owner_generation": True},
    )
    assert status == 200
    assert body["status"] == "stale"
    assert body["owner_generation"] == 1  # the reclaim bumped the epoch
    # The generation rides top-level; the VERSION comparand stays the one this
    # response was classified from (summary.current_version) — the attach never
    # overwrites it with a later snapshot.
    assert "version" not in body
    assert body["summary"]["current_version"] == 1  # the version did NOT move


def test_pre_read_stale_without_flag_omits_generation_keys(
    coordinator, client: _Client
) -> None:
    """No opt-in → the shipped warn-stale envelope is untouched: neither the
    top-level version nor owner_generation appears."""
    sid = _sid("gen-noflag")
    status, _ = client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    assert status == 200
    coordinator.service.enforce_stable_grant_timeouts(
        current_tick=int(time.time()) + 999_999,
        heartbeat_timeout_ticks=1,
        max_hold_ticks=999_999_999,
    )
    status, body = client.post(
        "/hooks/pre-read", {"session_id": sid, "path": "plan.md"},
    )
    assert status == 200
    assert body["status"] == "stale"
    assert "owner_generation" not in body
    assert "version" not in body


def test_pre_read_want_owner_generation_untracked_fastpath_unchanged(
    client: _Client,
) -> None:
    """The untracked fast-path never consults the registry, flag or no flag —
    no pair to attach, and the exact two-field shape stays."""
    status, body = client.post(
        "/hooks/pre-read",
        {"session_id": _sid("gen3"), "path": "untracked.bin",
         "want_owner_generation": True},
    )
    assert status == 200
    assert body == {"status": "fresh"}


def test_pre_read_pair_comes_from_the_classifying_snapshot(
    coordinator, client: _Client
) -> None:
    """The reported generation must belong to the SAME snapshot as the version
    the response was classified from — never a later read a peer commit could
    slip past. That is now structural: one ``get_artifact_and_generation`` call
    backs both, so there is no second read to race. This pins the property
    directly by making the ONLY registry pair-read observably atomic, and
    asserting the handler never reaches for a second one.

    (This replaces an earlier guard that tolerated the two-read shape by
    discarding a mismatched pair; folding the reads made that window
    unrepresentable rather than merely detected.)"""
    sid = _sid("pair-snapshot")
    reads: list[str] = []
    real_pair = coordinator.registry.get_artifact_and_generation

    def counting_pair(aid):
        reads.append("pair")
        return real_pair(aid)

    coordinator.registry.get_artifact_and_generation = counting_pair  # type: ignore[method-assign]
    try:
        status, body = client.post(
            "/hooks/pre-read",
            {"session_id": sid, "path": "CLAUDE.md", "content_hash": _hash("v1"),
             "want_owner_generation": True},
        )
    finally:
        coordinator.registry.get_artifact_and_generation = real_pair  # type: ignore[method-assign]

    assert status == 200
    assert body == {"status": "fresh", "version": 1, "owner_generation": 0}
    assert len(reads) == 1, (
        "the handler must derive the classification version AND the reported "
        f"generation from ONE pair-atomic read; saw {len(reads)}"
    )


# ======================================================================
# SB-10 U2 — POST /hooks/session-start: post-compaction re-grounding
# ======================================================================
#
# Prose lines are byte-pinned here on purpose: the Node coordinator (U6)
# mirrors these exact strings, and the protocol corpus byte-matches them.
# Any wording change must land in BOTH backends plus the corpus fixtures.

_SS_HEADER = "Post-compaction re-grounding (agent-coherence):"
_SS_CLOSING = (
    "Versions are as of this re-grounding; a more recent read supersedes "
    "this notice."
)


def _session_start_text(body: dict) -> str:
    """Unwrap the additionalContext from a session-start response body."""
    return body["hookSpecificOutput"]["additionalContext"]


def test_session_start_missing_authorization_returns_401(coordinator) -> None:
    url = f"http://127.0.0.1:{coordinator.port}/hooks/session-start"
    req = urlrequest.Request(url, data=b"{}", method="POST",
                             headers={"Host": "127.0.0.1", "Content-Type": "application/json"})
    try:
        urlrequest.urlopen(req, timeout=5)
        assert False, "expected 401"
    except urlerror.HTTPError as e:
        assert e.code == 401


def test_session_start_bad_host_returns_403(client: _Client) -> None:
    status, body = client.post(
        "/hooks/session-start", {"session_id": _sid("ss-host")},
        headers_override={"Host": "attacker.example.com"},
    )
    assert status == 403


def test_session_start_malformed_session_id_returns_400(client: _Client) -> None:
    status, body = client.post("/hooks/session-start", {"session_id": "not-a-uuid"})
    assert status == 400


def test_session_start_empty_session_returns_empty_and_no_flag(
    coordinator, client: _Client
) -> None:
    """AE4 (R5): a session with no coordination state gets `{}` and no
    compact-pending flag — the model sees nothing, the deferred path stays
    unarmed."""
    sid = _sid("ss-empty")
    status, body = client.post("/hooks/session-start", {"session_id": sid})
    assert status == 200
    assert body == {}
    assert coordinator.consume_compact_pending(sid) is False


def test_session_start_counter_increments(coordinator, client: _Client) -> None:
    before = coordinator.endpoint_counters_snapshot()["session_start_total"]
    client.post("/hooks/session-start", {"session_id": _sid("ss-counter")})
    after = coordinator.endpoint_counters_snapshot()["session_start_total"]
    assert after == before + 1


def test_session_start_peer_advanced_renders_stale_line(
    coordinator, client: _Client
) -> None:
    """AE1 (R4/R7): A observed v1, peer B committed v2 → A's re-grounding
    flags the divergence with BOTH versions. B's own grant lines must not
    leak into A's payload."""
    sid_a, sid_b = _sid("ss-ae1-a"), _sid("ss-ae1-b")
    client.post("/hooks/pre-read",
                {"session_id": sid_a, "path": "plan.md", "content_hash": _hash("v1")})
    client.post("/hooks/pre-edit", {"session_id": sid_b, "path": "plan.md"})
    client.post("/hooks/post-edit",
                {"session_id": sid_b, "path": "plan.md",
                 "content_hash": _hash("v2"), "success": True})

    status, body = client.post("/hooks/session-start", {"session_id": sid_a})
    assert status == 200
    assert set(body.keys()) == {"hookSpecificOutput"}
    hso = body["hookSpecificOutput"]
    assert set(hso.keys()) == {"hookEventName", "additionalContext"}
    assert hso["hookEventName"] == "SessionStart"
    text = hso["additionalContext"]
    lines = text.split("\n")
    assert lines[0] == _SS_HEADER
    assert lines[1] == (
        "plan.md advanced to v2 past your last-observed v1 — re-read before "
        "relying on it."
    )
    assert lines[-1] == _SS_CLOSING
    # B's E/M grant belongs to B's session — never rendered for A.
    assert "At compaction you held" not in text
    # KTD8: no timestamps anywhere in the re-grounding prose (no notices in
    # this scenario, so the whole payload must be timestamp-free).
    assert "+00:00" not in text


def test_session_start_scopes_the_state_read_to_this_sessions_agents(
    coordinator, client: _Client, monkeypatch
) -> None:
    """SB-10 review: the builder must narrow ``status_snapshot`` to its own
    session's agents.

    No behavioural test can pin this — the walk looks each pair up per agent
    (``state_by_artifact.get(artifact_id, {}).get(agent_id)``), so surplus
    rows are unobservable and dropping the scope would render byte-identical
    and ship green. Assert the ARGUMENT instead, or the whole point of the
    fix — a hook path that stops reading the workspace's entire never-GC'd
    ``agent_states`` ledger, twice per compaction, under the registry lock —
    is revertible in silence."""
    sid_a, sid_b = _sid("ss-scope-a"), _sid("ss-scope-b")
    # A peer session's rows on the same artifact: present in the ledger,
    # never in scope.
    client.post("/hooks/pre-read",
                {"session_id": sid_a, "path": "plan.md", "content_hash": _hash("v1")})
    client.post("/hooks/pre-read",
                {"session_id": sid_b, "path": "plan.md", "content_hash": _hash("v1")})

    scopes: list[list[uuid.UUID] | None] = []
    real = coordinator.registry.status_snapshot

    def recording(*args, **kwargs):
        scopes.append(
            None if kwargs.get("agent_ids") is None else list(kwargs["agent_ids"])
        )
        return real(*args, **kwargs)

    monkeypatch.setattr(coordinator.registry, "status_snapshot", recording)

    status, _ = client.post("/hooks/session-start", {"session_id": sid_a})
    assert status == 200
    assert len(scopes) == 1, "the builder reads state exactly once"
    expected = [agent_id for agent_id, _ in coordinator.agents_for_session(sid_a)]
    assert scopes[0] == expected
    peer_agent_ids = {
        agent_id for agent_id, _ in coordinator.agents_for_session(sid_b)
    }
    assert not peer_agent_ids.intersection(scopes[0] or []), (
        "a peer session's agent must never enter the scope"
    )


def test_session_start_own_last_writer_renders_non_stale_line(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AE2 (R7, KTD4 second layer): even when the version advanced past the
    recorded last-observed value, a row whose artifact last_writer is the
    requesting agent itself renders the plain version line, never the stale
    flag."""
    sid_a, sid_b = _sid("ss-ae2-a"), _sid("ss-ae2-b")
    client.post("/hooks/pre-read",
                {"session_id": sid_a, "path": "plan.md", "content_hash": _hash("v1")})
    client.post("/hooks/pre-edit", {"session_id": sid_b, "path": "plan.md"})
    client.post("/hooks/post-edit",
                {"session_id": sid_b, "path": "plan.md",
                 "content_hash": _hash("v2"), "success": True})
    # Force the own-edit exemption arm: pretend A itself is the last writer
    # (the natural flow advances the writer's own last_observed in the same
    # transaction — KTD4's FIRST layer — so the second layer is only
    # reachable via this seam).
    own_agent = session_to_agent_id(sid_a)
    monkeypatch.setattr(coordinator.registry, "last_writer_for", lambda aid: own_agent)

    status, body = client.post("/hooks/session-start", {"session_id": sid_a})
    assert status == 200
    text = _session_start_text(body)
    assert "plan.md is at v2." in text
    assert "advanced to" not in text


def test_session_start_null_last_observed_renders_non_stale(
    coordinator, client: _Client
) -> None:
    """R7: a never-observed row (NULL last_observed) is admitted, never
    flagged — no 0-sentinel comparison may sneak in."""
    sid_a, sid_b = _sid("ss-null-a"), _sid("ss-null-b")
    # B seeds the artifact and advances it to v2.
    client.post("/hooks/pre-read",
                {"session_id": sid_b, "path": "plan.md", "content_hash": _hash("v1")})
    client.post("/hooks/pre-edit", {"session_id": sid_b, "path": "plan.md"})
    client.post("/hooks/post-edit",
                {"session_id": sid_b, "path": "plan.md",
                 "content_hash": _hash("v2"), "success": True})
    # A gets a state row WITHOUT ever observing bytes: an INVALID upsert on a
    # fresh pair records nothing (U1 contract), leaving last_observed NULL.
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    assert artifact_id is not None
    coordinator.registry.set_agent_state(
        artifact_id, session_to_agent_id(sid_a), MESIState.INVALID,
        trigger="peer_invalidation", tick=1,
    )

    status, body = client.post("/hooks/session-start", {"session_id": sid_a})
    assert status == 200
    text = _session_start_text(body)
    assert "plan.md is at v2." in text
    assert "advanced to" not in text


def test_session_start_held_exclusive_renders_event_anchored_grant_line(
    coordinator, client: _Client
) -> None:
    """R3 + KTD8: grant prose is event-anchored ("At compaction you held"),
    never present-tense — a turn-end Stop drain may release E/M before the
    attachment renders."""
    sid = _sid("ss-grant")
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})

    status, body = client.post("/hooks/session-start", {"session_id": sid})
    assert status == 200
    text = _session_start_text(body)
    assert (
        "At compaction you held EXCLUSIVE on plan.md (v1) — re-acquire "
        "before writing."
    ) in text


def test_session_start_cap_renders_three_verbatim_plus_overflow_under_10kb(
    coordinator, client: _Client
) -> None:
    """R5: 5 touched artifacts → 3 verbatim lines + a single "Plus 2 more"
    overflow pointing at the status surface; total payload far below the
    10KB additionalContext ceiling."""
    sid = _sid("ss-cap")
    paths = [f"docs/plans/{n}.md" for n in ("a", "b", "c", "d", "e")]
    for p in paths:
        client.post("/hooks/pre-read",
                    {"session_id": sid, "path": p, "content_hash": _hash(p)})

    status, body = client.post("/hooks/session-start", {"session_id": sid})
    assert status == 200
    text = _session_start_text(body)
    for p in paths[:3]:
        assert (
            f"At compaction you held SHARED on {p} (v1) — re-acquire "
            f"before writing."
        ) in text
    for p in paths[3:]:
        assert p not in text
    assert "Plus 2 more — run agent-coherence-status for the full picture." in text
    assert len(text.encode("utf-8")) < 10_000


def test_session_start_pending_notice_rendered_read_only(
    coordinator, client: _Client
) -> None:
    """R3: pending preemption notices appear in the payload via the existing
    preemption prose builder — AFTER the header, BEFORE grant lines — and the
    queue is NOT drained: the next pre-read still surfaces (and consumes)
    the same notice. Consumption ownership stays with the admit endpoints."""
    sid = _sid("ss-notice")
    client.post("/hooks/pre-read",
                {"session_id": sid, "path": "AGENTS.md", "content_hash": _hash("n1")})
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("AGENTS.md")
    assert artifact_id is not None
    agent_id = session_to_agent_id(sid)
    coordinator.registry.record_preemption_notice(
        victim_agent_id=agent_id,
        artifact_id=artifact_id,
        preempter_agent_id=uuid.uuid4(),
        preempted_at_unix_ts=1_700_000_000.0,
    )

    status, body = client.post("/hooks/session-start", {"session_id": sid})
    assert status == 200
    text = _session_start_text(body)
    assert text.split("\n")[0] == _SS_HEADER
    notice_at = text.index("⚠ Coordinator notice:")
    grant_at = text.index("At compaction you held")
    assert notice_at < grant_at
    # Read-only proof: the queue still holds the notice for the admit drain.
    status, body = client.post(
        "/hooks/pre-read",
        {"session_id": sid, "path": "AGENTS.md", "content_hash": _hash("n1")},
    )
    assert status == 200
    assert "AGENTS.md" in body["hookSpecificOutput"]["additionalContext"]


def test_session_start_subagent_grants_grouped_and_a_released_grant_rendered_as_a_read(
    coordinator, client: _Client
) -> None:
    """R3 + KTD8: the parent's lines render first, then subagent groups
    under a `Subagent {name}:` prefix. After the subagent stops, its write
    grant is released to a read (#513), so its EXCLUSIVE line gives way to a
    SHARED grant line in the next payload."""
    sid = _sid("ss-sub")
    client.post("/hooks/pre-read",
                {"session_id": sid, "path": "CLAUDE.md", "content_hash": _hash("c1")})
    client.post("/hooks/pre-edit",
                {"session_id": sid, "path": "plan.md", "agent_id": "worker-1"})

    status, body = client.post("/hooks/session-start", {"session_id": sid})
    assert status == 200
    text = _session_start_text(body)
    parent_at = text.index("At compaction you held SHARED on CLAUDE.md (v1)")
    prefix_at = text.index("Subagent worker-1:")
    sub_at = text.index("At compaction you held EXCLUSIVE on plan.md (v1)")
    assert parent_at < prefix_at < sub_at

    # Stop the subagent — its E grant is released to a read (row goes SHARED).
    client.post("/hooks/session-stop", {"session_id": sid, "agent_id": "worker-1"})
    status, body = client.post("/hooks/session-start", {"session_id": sid})
    assert status == 200
    text = _session_start_text(body)
    assert "At compaction you held EXCLUSIVE on plan.md" not in text
    # The released row is a held read, rendered as a grant line.
    assert "Subagent worker-1:" in text
    assert "At compaction you held SHARED on plan.md (v1) — re-acquire before writing." in text
    assert "plan.md is at v1." not in text


def test_session_start_two_identical_calls_byte_identical(
    coordinator, client: _Client
) -> None:
    """KTD8 determinism: with no state movement between them, two calls
    produce byte-identical additionalContext (no timestamps, stable sort)."""
    sid_a, sid_b = _sid("ss-det-a"), _sid("ss-det-b")
    client.post("/hooks/pre-read",
                {"session_id": sid_a, "path": "CLAUDE.md", "content_hash": _hash("d1")})
    client.post("/hooks/pre-edit", {"session_id": sid_b, "path": "plan.md"})
    client.post("/hooks/post-edit",
                {"session_id": sid_b, "path": "plan.md",
                 "content_hash": _hash("d2"), "success": True})
    client.post("/hooks/pre-read",
                {"session_id": sid_a, "path": "docs/plans/x.md", "content_hash": _hash("d3")})

    _, first = client.post("/hooks/session-start", {"session_id": sid_a})
    _, second = client.post("/hooks/session-start", {"session_id": sid_a})
    assert _session_start_text(first) == _session_start_text(second)


def test_session_start_sets_flag_consume_is_test_and_clear(
    coordinator, client: _Client
) -> None:
    """KTD5: a non-empty session-start marks compact-pending; the first
    consume wins, the second sees nothing."""
    sid = _sid("ss-flag")
    client.post("/hooks/pre-read",
                {"session_id": sid, "path": "CLAUDE.md", "content_hash": _hash("f1")})
    status, body = client.post("/hooks/session-start", {"session_id": sid})
    assert status == 200
    assert body != {}
    assert coordinator.consume_compact_pending(sid) is True
    assert coordinator.consume_compact_pending(sid) is False


def test_consume_compact_pending_race_exactly_one_winner(coordinator) -> None:
    """KTD5: consume is an atomic test-and-clear — 8 racing consumers get
    exactly one True (the deferred-delivery unit's TOCTOU safety)."""
    sid = _sid("ss-race")
    coordinator.mark_compact_pending(sid)
    barrier = threading.Barrier(8)
    results: list[bool] = []
    results_lock = threading.Lock()

    def racer() -> None:
        barrier.wait()
        got = coordinator.consume_compact_pending(sid)
        with results_lock:
            results.append(got)

    threads = [threading.Thread(target=racer) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sum(results) == 1


def test_expire_compact_pending_clears_flag(coordinator) -> None:
    """KTD5: expire drops an unconsumed flag (parent-Stop wiring lands in
    the deferred-delivery unit; the primitive is pinned here)."""
    sid = _sid("ss-expire")
    coordinator.mark_compact_pending(sid)
    coordinator.expire_compact_pending(sid)
    assert coordinator.consume_compact_pending(sid) is False


def test_session_start_degraded_returns_empty_and_no_flag(
    coordinator, client: _Client
) -> None:
    """KTD7: a watchdog-degraded session-start answers `{}` — advisory
    re-grounding must never block — and the compact-pending flag stays
    unset (nothing to deliver later that was never built)."""
    from concurrent.futures import TimeoutError as FuturesTimeout
    from unittest.mock import patch

    sid = _sid("ss-degraded")
    client.post("/hooks/pre-read",
                {"session_id": sid, "path": "CLAUDE.md", "content_hash": _hash("g1")})
    with patch.object(coordinator, "run_with_watchdog", side_effect=FuturesTimeout()):
        status, body = client.post("/hooks/session-start", {"session_id": sid})
    assert status == 200
    assert body == {}
    assert coordinator.consume_compact_pending(sid) is False


def test_session_start_breadcrumb_only_for_never_seen_with_state(
    coordinator, client: _Client, caplog: pytest.LogCaptureFixture
) -> None:
    """R8: the debug breadcrumb fires exactly when a never-seen session
    arrives while the workspace holds coordination state — converting a
    silent session-id-rotation regression into an observable."""
    import logging

    caplog.set_level(logging.DEBUG, logger="ccs.adapters.claude_code.coordinator_server")

    # (a) never-seen session + EMPTY workspace → no breadcrumb.
    client.post("/hooks/session-start", {"session_id": _sid("ss-bc-empty")})
    assert "never-seen session" not in caplog.text

    # Seed workspace state with an unrelated session.
    client.post("/hooks/pre-read",
                {"session_id": _sid("ss-bc-other"), "path": "CLAUDE.md",
                 "content_hash": _hash("b1")})

    # (b) never-seen session + NONEMPTY workspace → breadcrumb.
    caplog.clear()
    client.post("/hooks/session-start", {"session_id": _sid("ss-bc-new")})
    assert "never-seen session" in caplog.text

    # (c) already-seen session + nonempty workspace → no breadcrumb.
    caplog.clear()
    client.post("/hooks/session-start", {"session_id": _sid("ss-bc-new")})
    assert "never-seen session" not in caplog.text


def test_session_start_prose_constants_byte_pinned() -> None:
    """KTD8: the Node coordinator byte-matches these module-level constants;
    a wording tweak here must ship in both backends + the corpus."""
    from ccs.adapters.claude_code import hook_payloads as hp

    assert hp.SESSION_START_HEADER == "Post-compaction re-grounding (agent-coherence):"
    assert hp.SESSION_START_GRANT_LINE_TEMPLATE == (
        "At compaction you held {state} on {path} (v{version}) — re-acquire "
        "before writing."
    )
    assert hp.SESSION_START_STALE_LINE_TEMPLATE == (
        "{path} advanced to v{current} past your last-observed v{last} — "
        "re-read before relying on it."
    )
    assert hp.SESSION_START_TOUCHED_LINE_TEMPLATE == "{path} is at v{current}."
    assert hp.SESSION_START_OVERFLOW_LINE_TEMPLATE == (
        "Plus {count} more — run agent-coherence-status for the full picture."
    )
    assert hp.SESSION_START_SUBAGENT_PREFIX_TEMPLATE == "Subagent {name}:"
    assert hp.SESSION_START_CLOSING_LINE == (
        "Versions are as of this re-grounding; a more recent read supersedes "
        "this notice."
    )


# ======================================================================
# SB-10 U4 — deferred re-grounding delivery on the next qualifying admit
# ======================================================================
#
# R2: at-most-once per delivery path; the flag is consumed by the FIRST
# qualifying PARENT admit and expires at parent Stop. R8: the payload
# attaches ONLY to allow envelopes; a request carrying agent_id neither
# consumes nor attaches. KTD6: the check rides the four admit surfaces
# (pre-read, pre-edit, pre-bash, pre-grep), with the advisory flag peek
# hoisted above the untracked fast-path exits.


def _arm_reground(client: _Client, sid: str) -> str:
    """Give the session coordination state (SHARED on CLAUDE.md), then arm
    the deferred flag via the REAL /hooks/session-start endpoint (KTD5).
    Returns the payload text the arming call rendered — KTD2's
    rebuild-at-delivery means the deferred copy must byte-match it as long
    as no state moves in between."""
    client.post("/hooks/pre-read",
                {"session_id": sid, "path": "CLAUDE.md", "content_hash": _hash("rg1")})
    status, body = client.post("/hooks/session-start", {"session_id": sid})
    assert status == 200
    assert body != {}
    return body["hookSpecificOutput"]["additionalContext"]


def _reground_text_of(body: dict) -> str | None:
    """The additionalContext of an admit response's allow envelope, or None."""
    hso = body.get("hookSpecificOutput")
    if hso is None:
        return None
    return hso.get("additionalContext")


def test_deferred_reground_tracked_pre_read_delivers_exactly_once(
    coordinator, client: _Client
) -> None:
    """Pending flag + tracked pre-read admit → the fresh admit carries the
    re-grounding block (byte-identical to the session-start rendering —
    KTD2 rebuild-at-delivery), and the following admit is clean.

    This tracked fresh-no-notice admit has no envelope of its own, so the
    attach mints the CONTEXT-ONLY shape: prose without a permission
    decision (advisory payloads never widen one)."""
    sid = _sid("dr-tracked")
    armed_text = _arm_reground(client, sid)
    status, body = client.post(
        "/hooks/pre-read",
        {"session_id": sid, "path": "CLAUDE.md", "content_hash": _hash("rg1")})
    assert status == 200
    assert body["status"] == "fresh"
    out = body["hookSpecificOutput"]
    assert out["hookEventName"] == "PreToolUse"
    assert "permissionDecision" not in out
    assert out["additionalContext"] == armed_text
    # Consumed: the very next admit is today's bare fresh shape.
    status, body2 = client.post(
        "/hooks/pre-read",
        {"session_id": sid, "path": "CLAUDE.md", "content_hash": _hash("rg1")})
    assert status == 200
    assert body2 == {"status": "fresh", "version": 1}


def test_deferred_reground_untracked_pre_read_delivers_then_bare(
    coordinator, client: _Client
) -> None:
    """Pending flag + UNTRACKED pre-read → the payload rides a CONTEXT-ONLY
    PreToolUse envelope on the fast path (no permission decision — the
    advisory delivery must not auto-approve an otherwise-promptable tool
    call); the next untracked call returns today's bare body."""
    sid = _sid("dr-untracked")
    armed_text = _arm_reground(client, sid)
    status, body = client.post(
        "/hooks/pre-read", {"session_id": sid, "path": "notes.txt"})
    assert status == 200
    assert body["status"] == "fresh"
    out = body["hookSpecificOutput"]
    assert out["hookEventName"] == "PreToolUse"
    assert "permissionDecision" not in out
    assert out["additionalContext"] == armed_text
    status, body2 = client.post(
        "/hooks/pre-read", {"session_id": sid, "path": "notes.txt"})
    assert status == 200
    assert body2 == {"status": "fresh"}


def test_deferred_reground_untracked_admit_emits_no_permission_decision(
    coordinator, client: _Client
) -> None:
    """Security pin (explicit absence): the deferred delivery must never
    widen a permission decision. An untracked admit whose base body has no
    envelope of its own gets prose ONLY — hookEventName + additionalContext
    and NOTHING else. A ``permissionDecision: "allow"`` here would
    short-circuit Claude Code's permission prompting for that tool call,
    once per compaction, purely as a side effect of delivery.

    Verified empirically (A/B capture, Claude Code CLI 2.1.233,
    2026-08-25): the CLI renders additionalContext on a PreToolUse
    envelope carrying no permissionDecision, so the allow was never
    needed to get the prose in front of the model."""
    sid = _sid("dr-no-decision")
    armed_text = _arm_reground(client, sid)
    status, body = client.post(
        "/hooks/pre-read", {"session_id": sid, "path": "notes.txt"})
    assert status == 200
    out = body["hookSpecificOutput"]
    assert "permissionDecision" not in out
    assert "permissionDecisionReason" not in out
    assert set(out) == {"hookEventName", "additionalContext"}
    assert out["hookEventName"] == "PreToolUse"
    # The advisory still lands — absence of the decision costs no prose.
    assert out["additionalContext"] == armed_text
    assert armed_text.startswith("Post-compaction re-grounding (agent-coherence):")


def test_deferred_reground_merge_preserves_existing_permission_decision(
    coordinator, client: _Client
) -> None:
    """The OTHER branch is untouched: when the base admit already carries
    an envelope (here a warn-mode stale-read allow), the attach merges the
    re-grounding block into it and the pre-existing permissionDecision
    survives verbatim — the advisory neither widens nor narrows a decision
    the admit already made. KTD6 ordering: the stale warning renders
    first, the re-ground block after it."""
    sid = _sid("dr-merge")
    peer = _sid("dr-merge-peer")
    # Session A first-reads plan.md (SHARED v1); peer commits v2 → A stale.
    client.post("/hooks/pre-read",
                {"session_id": sid, "path": "plan.md", "content_hash": _hash("m1")})
    client.post("/hooks/pre-edit", {"session_id": peer, "path": "plan.md"})
    client.post("/hooks/post-edit",
                {"session_id": peer, "path": "plan.md",
                 "content_hash": _hash("m2"), "success": True})
    coordinator.mark_compact_pending(sid)
    status, body = client.post(
        "/hooks/pre-read",
        {"session_id": sid, "path": "plan.md", "content_hash": _hash("m1")})
    assert status == 200
    out = body["hookSpecificOutput"]
    assert out["permissionDecision"] == "allow"  # warn-mode decision preserved
    text = out["additionalContext"]
    assert text.index("Stale read") < text.index(
        "Post-compaction re-grounding (agent-coherence):")
    assert coordinator.has_compact_pending(sid) is False


def test_untracked_pre_read_no_flag_byte_identical_and_registry_free(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No flag + untracked → byte-identical to today's fast-path response
    AND zero registry access (the KTD6 advisory peek is a process-local
    dict lookup). The registry is swapped for a proxy that explodes on ANY
    attribute access; a touched registry would 500 the request."""
    sid = _sid("dr-noflag")

    class _ExplodingRegistry:
        def __getattr__(self, name: str) -> Any:
            raise AssertionError(f"registry touched on untracked fast path: {name}")

    monkeypatch.setattr(coordinator, "registry", _ExplodingRegistry())
    status, body = client.post(
        "/hooks/pre-read", {"session_id": sid, "path": "notes.txt"})
    assert status == 200
    assert body == {"status": "fresh"}


def test_deferred_reground_subagent_admit_neither_consumes_nor_attaches(
    coordinator, client: _Client
) -> None:
    """R8: a request carrying agent_id (subagent identity) must neither
    consume nor attach — the payload waits for the PARENT's next admit.
    Covered on BOTH the untracked fast path (bare bytes preserved) and the
    tracked seam (the subagent's own warn envelope carries no re-ground)."""
    sid = _sid("dr-subagent")
    _arm_reground(client, sid)
    # Untracked subagent admit: today's bare fast-path bytes, flag intact.
    status, body = client.post(
        "/hooks/pre-read",
        {"session_id": sid, "agent_id": "sub1", "path": "notes.txt"})
    assert status == 200
    assert body == {"status": "fresh"}
    assert coordinator.has_compact_pending(sid) is True
    # Tracked subagent admit: the subagent's first read of the existing
    # artifact yields the ordinary warn-stale envelope — but never the
    # re-grounding block, and the flag survives.
    status, body2 = client.post(
        "/hooks/pre-read",
        {"session_id": sid, "agent_id": "sub1", "path": "CLAUDE.md",
         "content_hash": _hash("rg1")})
    assert status == 200
    assert "Post-compaction re-grounding" not in (_reground_text_of(body2) or "")
    assert coordinator.has_compact_pending(sid) is True
    # The parent's next admit delivers (rebuilt from CURRENT registry truth
    # per KTD2 — the subagent's grants above now render as their own group).
    status, body3 = client.post(
        "/hooks/pre-read",
        {"session_id": sid, "path": "CLAUDE.md", "content_hash": _hash("rg1")})
    assert status == 200
    delivered = _reground_text_of(body3) or ""
    assert delivered.startswith("Post-compaction re-grounding (agent-coherence):")
    assert "Subagent sub1:" in delivered
    assert coordinator.has_compact_pending(sid) is False


def test_subagent_stop_keeps_flag_parent_stop_expires(
    coordinator, client: _Client
) -> None:
    """R2 lifetime: SubagentStop (agent_id present) leaves the flag
    untouched — the parent turn is still in flight; a parent Stop (no
    agent_id) expires it, so the next admit is clean."""
    sid = _sid("dr-stop")
    _arm_reground(client, sid)
    status, _ = client.post(
        "/hooks/session-stop", {"session_id": sid, "agent_id": "sub1"})
    assert status == 200
    assert coordinator.has_compact_pending(sid) is True
    status, _ = client.post("/hooks/session-stop", {"session_id": sid})
    assert status == 200
    assert coordinator.has_compact_pending(sid) is False
    status, body = client.post(
        "/hooks/pre-read",
        {"session_id": sid, "path": "CLAUDE.md", "content_hash": _hash("rg1")})
    assert status == 200
    assert body == {"status": "fresh", "version": 1}


def test_second_session_start_re_marks_idempotently_one_delivery(
    coordinator, client: _Client
) -> None:
    """A second compaction before delivery re-stamps the same flag: still
    exactly one delivery, and the admit after it is clean."""
    sid = _sid("dr-remark")
    _arm_reground(client, sid)
    status, body = client.post("/hooks/session-start", {"session_id": sid})
    assert status == 200
    armed_text = body["hookSpecificOutput"]["additionalContext"]
    status, first = client.post(
        "/hooks/pre-read",
        {"session_id": sid, "path": "CLAUDE.md", "content_hash": _hash("rg1")})
    assert status == 200
    assert _reground_text_of(first) == armed_text
    status, second = client.post(
        "/hooks/pre-read",
        {"session_id": sid, "path": "CLAUDE.md", "content_hash": _hash("rg1")})
    assert status == 200
    assert second == {"status": "fresh", "version": 1}


def test_deferred_reground_pre_edit_delivers(
    coordinator, client: _Client
) -> None:
    """Pre-edit attach point: a pending flag rides the {ok: true} admit as
    a new allow envelope; the next pre-edit is today's bare shape. KTD2
    rebuild-at-delivery: this pre-edit acquires EXCLUSIVE BEFORE the attach
    seam runs, so the delivered prose renders the CURRENT grant state —
    EXCLUSIVE — not the SHARED snapshot the arming call saw."""
    sid = _sid("dr-edit")
    _arm_reground(client, sid)
    status, body = client.post(
        "/hooks/pre-edit", {"session_id": sid, "path": "CLAUDE.md"})
    assert status == 200
    assert body["ok"] is True
    delivered = _reground_text_of(body) or ""
    assert delivered.startswith("Post-compaction re-grounding (agent-coherence):")
    assert (
        "At compaction you held EXCLUSIVE on CLAUDE.md (v1) — re-acquire "
        "before writing." in delivered
    )
    status, body2 = client.post(
        "/hooks/pre-edit", {"session_id": sid, "path": "CLAUDE.md"})
    assert status == 200
    assert body2 == {"ok": True}


def test_deferred_reground_pre_bash_delivers_untracked_and_tracked(
    coordinator, client: _Client
) -> None:
    """Pre-bash attach point: delivery works from BOTH the zero-tracked-
    paths fast path and the tracked work path."""
    sid = _sid("dr-bash")
    armed_text = _arm_reground(client, sid)
    # Fast path: no tracked paths detected in the command.
    status, body = client.post(
        "/hooks/pre-bash", {"session_id": sid, "command": "echo hello"})
    assert status == 200
    assert body["status"] == "fresh"
    assert _reground_text_of(body) == armed_text
    status, bare = client.post(
        "/hooks/pre-bash", {"session_id": sid, "command": "echo hello"})
    assert status == 200
    assert bare == {"status": "fresh"}
    # Tracked path: session is fresh on CLAUDE.md; the flag re-armed.
    coordinator.mark_compact_pending(sid)
    status, body2 = client.post(
        "/hooks/pre-bash", {"session_id": sid, "command": "cat CLAUDE.md"})
    assert status == 200
    assert body2["status"] == "fresh"
    assert _reground_text_of(body2) == armed_text


def test_deferred_reground_pre_grep_delivers_tracked_and_empty_root(
    coordinator, client: _Client
) -> None:
    """Pre-grep attach point: delivery works from BOTH the tracked work
    path (artifacts under the search root) and the zero-tracked-artifacts
    fast path."""
    sid = _sid("dr-grep")
    armed_text = _arm_reground(client, sid)
    status, body = client.post(
        "/hooks/pre-grep", {"session_id": sid, "search_root": ""})
    assert status == 200
    assert body["status"] == "fresh"
    assert _reground_text_of(body) == armed_text
    # Fast path: a root with no registry-known artifacts.
    coordinator.mark_compact_pending(sid)
    status, body2 = client.post(
        "/hooks/pre-grep", {"session_id": sid, "search_root": "src/empty"})
    assert status == 200
    assert body2["status"] == "fresh"
    assert _reground_text_of(body2) == armed_text
    status, bare = client.post(
        "/hooks/pre-grep", {"session_id": sid, "search_root": "src/empty"})
    assert status == 200
    assert bare == {"status": "fresh"}


def test_deferred_reground_concurrent_parent_admits_exactly_one_delivery(
    coordinator, client: _Client
) -> None:
    """R2 at-most-once under contention: 6 concurrent qualifying parent
    admits race one pending flag; EXACTLY ONE response carries the
    re-grounding block (the atomic pop at the attach seam)."""
    sid = _sid("dr-race")
    _arm_reground(client, sid)
    barrier = threading.Barrier(6)
    results: list[dict] = []
    results_lock = threading.Lock()

    def admit(i: int) -> None:
        barrier.wait()
        # Distinct tracked paths so first-observation seeding never contends
        # on one artifact row; every response is a qualifying fresh admit.
        _, body = client.post(
            "/hooks/pre-read",
            {"session_id": sid, "path": f"docs/plans/p{i}.md",
             "content_hash": _hash(f"p{i}")})
        with results_lock:
            results.append(body)

    threads = [threading.Thread(target=admit, args=(i,)) for i in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    delivered = [
        body for body in results
        if "Post-compaction re-grounding" in (_reground_text_of(body) or "")
    ]
    assert len(delivered) == 1, (
        f"expected exactly one re-grounding delivery, got {len(delivered)} "
        f"of {len(results)} admits"
    )
    assert coordinator.has_compact_pending(sid) is False


def test_deferred_reground_rebuild_failure_forfeits_without_breaking_admit(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """KTD2 rebuild-at-delivery can fail AFTER the claim won the pop. The
    guard in ``_claim_reground_context`` forfeits that delivery (R2 permits
    at-most-once → zero) instead of turning an otherwise-successful admit
    into an internal-error body: the admit answers its ordinary bare shape,
    the flag stays consumed, and the forfeit is logged."""
    import logging

    import ccs.adapters.claude_code.coordinator_server as mod

    caplog.set_level(logging.ERROR, logger=_CSRV)
    sid = _sid("dr-rebuild-fail")

    # Explode on the DELIVERY rebuild only — the arming session-start is
    # call #1 and must succeed, or the flag would never be set at all.
    real_build = mod._build_session_start_context
    calls = {"n": 0}

    def build_then_explode(coord, sid_arg, *, abort=None):
        calls["n"] += 1
        if calls["n"] == 1:
            return real_build(coord, sid_arg, abort=abort)
        raise RuntimeError("registry exploded mid-rebuild")

    monkeypatch.setattr(mod, "_build_session_start_context", build_then_explode)
    _arm_reground(client, sid)
    assert calls["n"] == 1
    caplog.clear()

    status, body = client.post(
        "/hooks/pre-read",
        {"session_id": sid, "path": "CLAUDE.md", "content_hash": _hash("rg1")})
    assert status == 200
    # The admit is NOT broken: today's bare fresh shape, not the
    # {ok: false, reason: "internal: ..."} body _run_or_degrade emits when
    # work() raises.
    assert body == {"status": "fresh", "version": 1}
    assert calls["n"] == 2
    # The claim won the pop before the rebuild raised, so the delivery is
    # forfeited rather than re-queued.
    assert coordinator.has_compact_pending(sid) is False
    assert "delivery forfeited" in caplog.text

    status, body2 = client.post(
        "/hooks/pre-read",
        {"session_id": sid, "path": "CLAUDE.md", "content_hash": _hash("rg1")})
    assert status == 200
    assert body2 == {"status": "fresh", "version": 1}


def test_deferred_reground_fast_path_slow_rebuild_degrades_to_bare_base(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The fast-path delivery rebuild walks the registry, so it runs under
    the handler watchdog: a slow/contended rebuild must not hang the hook
    past its budget. On timeout the response is the bare ``base`` —
    byte-identical to the no-flag fast path — the request raises nothing,
    and the degradation is observable via the /status counter."""
    import ccs.adapters.claude_code.coordinator_server as mod

    sid = _sid("dr-fast-slow")
    _arm_reground(client, sid)

    def slow_build(coord, sid_arg, *, abort=None):
        time.sleep(1.0)
        return ("never reaches the client", True)

    monkeypatch.setattr(mod, "_build_session_start_context", slow_build)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", 0.1)

    before = coordinator._watchdog_timeouts_total
    started = time.monotonic()
    status, body = client.post(
        "/hooks/pre-read", {"session_id": sid, "path": "notes.txt"})
    elapsed = time.monotonic() - started
    assert status == 200
    assert body == {"status": "fresh"}
    assert elapsed < 0.8, (
        f"fast-path delivery waited {elapsed:.2f}s on a 1.0s rebuild; the "
        f"watchdog did not cut it"
    )
    assert coordinator._watchdog_timeouts_total == before + 1


def test_deferred_reground_preset_abort_does_not_consume_flag(
    coordinator, client: _Client
) -> None:
    """A6: the abort check runs BEFORE the pop, so a request already known
    doomed leaves the flag pending — the delivery survives for the next
    live admit instead of being burned by a response nobody will read."""
    import ccs.adapters.claude_code.coordinator_server as mod

    sid = _sid("dr-abort-preset")
    armed_text = _arm_reground(client, sid)

    doomed = threading.Event()
    doomed.set()
    base = {"status": "fresh"}
    out = mod._deliver_pending_reground(
        coordinator, sid, {"session_id": sid}, base, abort=doomed
    )
    # Same object back — the qualifying admit body stays byte-identical.
    assert out is base
    assert coordinator.has_compact_pending(sid) is True

    # The next live admit still delivers.
    status, body = client.post(
        "/hooks/pre-read",
        {"session_id": sid, "path": "CLAUDE.md", "content_hash": _hash("rg1")})
    assert status == 200
    assert _reground_text_of(body) == armed_text
    assert coordinator.has_compact_pending(sid) is False


# ======================================================================
# Unknown-holder sentinel: the warn-mode renderers must not slice it
# ======================================================================
#
# ``emit_strict_deny`` already preserves a ``<...>`` placeholder verbatim
# (a bare ``[:8]`` yields the malformed ``<unknown``). The two warn-mode
# renderers sliced unconditionally, so a post-restart collision — where
# the adapter has no name for the surviving holder — reached the model as
# "another session (<unknown) has been editing …".


def test_warn_renderers_preserve_unknown_sentinel_verbatim() -> None:
    """A ``<...>`` placeholder is prose, not an id: it renders whole in all
    THREE renderers. Slicing it to 8 chars drops the closing bracket."""
    from ccs.adapters.claude_code import hook_payloads as hp

    collision = hp.edit_collision_warning(
        holder_session_id="<unknown>",
        holder_acquired_at_unix_ts=1700000000.0,
        path="docs/plan.md",
    )
    assert "(<unknown>)" in collision
    assert "(<unknown)" not in collision

    stale = hp.stale_read_warning({
        "path": "docs/plan.md",
        "last_writer_session_id": "<unknown>",
        "last_writer_at_unix_ts": 1700000000.0,
        "warning_generated_at_unix_ts": 1700000001.0,
        "hash_differs": False,
        "prior_version_seen_by_session": 1,
        "current_version": 2,
        "your_version": 1,
    })
    assert "agent <unknown> at" in stale
    assert "agent <unknown at" not in stale

    # The guarded renderer is the reference behavior, not a third variant.
    deny = hp.emit_strict_deny(source="test", summary={
        "path": "docs/plan.md",
        "last_writer_session_id": "<unknown>",
        "last_writer_at_unix_ts": 1700000000.0,
        "warning_generated_at_unix_ts": 1700000001.0,
        "hash_differs": False,
        "prior_version_seen_by_session": 1,
        "current_version": 2,
        "your_version": 1,
    })
    assert "<unknown>" in deny["permissionDecisionReason"]


def test_real_session_ids_still_render_as_eight_char_prefixes() -> None:
    """The sentinel guard is keyed on the ``<...>`` shape, so a real UUID
    session id keeps its short form in both warn renderers."""
    from ccs.adapters.claude_code import hook_payloads as hp

    sid = "f2f7eab3-1111-4111-8111-111111111111"
    collision = hp.edit_collision_warning(
        holder_session_id=sid,
        holder_acquired_at_unix_ts=1700000000.0,
        path="docs/plan.md",
    )
    assert "(f2f7eab3)" in collision
    assert sid not in collision

    stale = hp.stale_read_warning({
        "path": "docs/plan.md",
        "last_writer_session_id": sid,
        "last_writer_at_unix_ts": 1700000000.0,
        "warning_generated_at_unix_ts": 1700000001.0,
        "hash_differs": False,
        "prior_version_seen_by_session": 1,
        "current_version": 2,
        "your_version": 1,
    })
    assert "agent f2f7eab3 at" in stale
    assert sid not in stale


# ``coordinator_server`` has its OWN two renderers of the same prose, and PR
# #200 -- which added ``short_session_id`` and the three tests above -- never
# generalized the guard to them. Its commit message says so outright. That file
# imports ``hook_payloads as _payloads`` but never called the helper, so the
# docstring contract at hook_payloads.py ("Every renderer that shortens an
# identity handle for prose goes through here") was asserted and unenforced.
#
# Since R7 the preempter arm cannot reach the sentinel at all: the notice row
# carries the preempter's agent id, so there is nothing to fail to look up.
# The sentinel arm that IS still reachable is the last-writer one -- an
# artifact with no committed writer -- and the two warn-renderer tests above
# cover it.


def test_preemption_prose_does_not_consult_the_agent_name_map() -> None:
    """The preempter is named without any lookup, so a restart cannot blank it.

    This test used to assert the opposite outcome: a coordinator that could
    not name the preempter rendered ``session <unknown> at ...``, and the
    assertion was that the sentinel kept its closing bracket. That degraded
    state was the ORDINARY one after a restart -- pending notices live in
    SQLite while the agent-name map is an in-process dict seeded empty on
    every start -- so the attribution an operator most needed was the one
    most likely to be missing.

    The stub coordinator here has no ``agent_name_for`` at all. Rendering
    still succeeds and still names the preempter, which is what proves the
    lookup is gone rather than merely unused.
    """
    from uuid import UUID

    from ccs.adapters.claude_code import coordinator_server as cs

    class _Artifact:
        name = "docs/plan.md"

    class _Registry:
        def get_artifact(self, artifact_id):  # noqa: ANN001, ANN201
            return _Artifact()

    class _NamelessCoordinator:
        registry = _Registry()

    preempter = UUID("22222222-2222-4222-8222-222222222222")
    text = cs._build_preemption_text(
        _NamelessCoordinator(),
        [(UUID("11111111-1111-4111-8111-111111111111"), preempter, 1700000000.0)],
    )
    assert "preempted/revoked by agent 22222222 at" in text
    assert "<unknown" not in text


def test_preemption_prose_is_byte_stable_for_a_real_agent_id() -> None:
    """Pin the WHOLE rendered string, not substrings.

    This file is held at cross-backend wire parity and the sentinel fix reflowed
    one f-string across two physical lines to stay inside ruff's limit. That
    reflow was proved byte-neutral by executing both module versions side by
    side -- a one-time check, which is exactly the kind that does not survive the
    next edit. Every other test here asserts substrings, so a stray space or a
    re-wrapped clause moves bytes and stays green.

    Scoped deliberately to ``_build_preemption_text``: it is the renderer that
    was reflowed, and its output is fully determined by its inputs. The sibling
    renderer at ``_handle_post_edit`` closes with ``Underlying coordinator error:
    {exc}`` over a preemption timestamp the test does not choose, so a golden
    there would pin values that legitimately vary -- worse than the substring
    assertions it would replace. That one keeps them.
    """
    from uuid import UUID

    from ccs.adapters.claude_code import coordinator_server as cs

    class _Artifact:
        name = "docs/plan.md"

    class _Registry:
        def get_artifact(self, artifact_id):  # noqa: ANN001, ANN201
            return _Artifact()

    class _NamedCoordinator:
        """A plain coordinator -- the REAL-id path, where bytes must not move."""

        registry = _Registry()

    text = cs._build_preemption_text(
        _NamedCoordinator(),
        [(
            UUID("11111111-1111-4111-8111-111111111111"),
            UUID("22222222-2222-4222-8222-222222222222"),
            1700000000.0,
        )],
    )

    assert text == (
        "\u26a0 Coordinator notice: your EXCLUSIVE grant was preempted:\n"
        "  \u2022 docs/plan.md \u2014 preempted/revoked by agent 22222222 at "
        "2023-11-14T22:13:20+00:00. Any local edit you made to this file will "
        "land in your worktree but is NOT reflected in the coordinator's version.\n"
        "Re-read affected files before continuing if you need the latest "
        "coordinator-tracked version, or proceed knowing your edits remain "
        "local-only until you re-acquire and commit."
    )


def test_post_edit_preemption_reason_survives_a_real_restart(tmp_path: Path) -> None:
    """The second renderer, ``_handle_post_edit``'s ``commit_not_allowed`` reason,
    driven across an ACTUAL coordinator restart.

    This used to assert the restart DEGRADED the attribution: the preemption
    notice is durable in SQLite while the agent-name map is process-local and
    starts empty, so the reverse lookup returned None and the reason named
    ``session <unknown>``. Since R7 the renderer reads the preempter's agent
    id straight off the notice row, so the restart costs nothing and the
    reason names Y on both sides of it. That is the assertion now.

    Restarting for real rather than clearing ``_agent_names`` in place keeps the
    test off a private attribute AND proves the half the simulation had to assume:
    that the notice actually survives the process. The agent id is a uuid5 of the
    session id, so X's id is the same on both sides of the restart -- which is
    exactly why the notice still finds it.
    """
    x = _sid("X")
    y = _sid("Y")

    before = _restart_on(tmp_path, "notice-before-restart")
    try:
        secret = load_secret(before.coordinator_root)
        assert secret is not None
        client = _Client("127.0.0.1", before.port, secret)
        client.post("/hooks/pre-edit", {"session_id": x, "path": "plan.md"})
        client.post("/hooks/pre-edit", {"session_id": y, "path": "plan.md"})  # preempts X
    finally:
        before.shutdown()

    after = _restart_on(tmp_path, "notice-after-restart")
    try:
        secret = load_secret(after.coordinator_root)
        assert secret is not None
        client = _Client("127.0.0.1", after.port, secret)
        status, body = client.post(
            "/hooks/post-edit",
            {"session_id": x, "path": "plan.md", "content_hash": _hash("h"), "success": True},
        )
    finally:
        after.shutdown()

    assert status == 200
    assert body.get("ok") is False, f"post-edit on a preempted grant must fail; got {body}"

    reason = body.get("reason", "")
    assert "preempted by agent" in reason, (
        f"the notice did not survive the restart, so this asserts nothing; got: {reason}"
    )
    assert f"preempted by agent {session_to_agent_id(y).hex[:8]} at" in reason, (
        f"the restart must not cost the attribution; got: {reason}"
    )
    assert "<unknown" not in reason, (
        f"there is no lookup left to fail, so nothing can degrade to a "
        f"sentinel here; got: {reason}"
    )


# ======================================================================
# /status holder set survives a coordinator restart
# ======================================================================
#
# ``sessions`` used to be built by walking the adapter's in-memory
# ``_agent_names`` map and looking each agent up in the registry snapshot.
# That map is seeded empty on every process start and is only ever written
# by ``register_session`` on hook traffic, so a restart erased every holder
# from the payload while ``agent_states`` — and enforcement — kept them.
# The registry's own holder set is the source of truth; a name is a label
# the adapter may or may not have.


def _restart_on(root: Path, instance_id: str) -> CoordinatorHTTPServer:
    server = CoordinatorHTTPServer(root, port=0, instance_id=instance_id)
    server.serve_in_thread()
    return server


def test_status_lists_a_grant_holder_that_predates_the_restart(
    tmp_path: Path,
) -> None:
    """A holder whose grant survived a restart is reported, keyed on its raw
    agent id with a null name — not dropped. Enforcement never stopped, so a
    caller polling /status must not read the workspace as idle."""
    first = _restart_on(tmp_path, "restart-before")
    try:
        secret = load_secret(first.coordinator_root)
        assert secret is not None
        client = _Client("127.0.0.1", first.port, secret)
        sid = _sid("survivor")
        client.post("/policy/track", {"paths": ["docs/plan.md"]})
        client.post("/hooks/pre-edit", {"session_id": sid, "path": "docs/plan.md"})

        _, before = client.get(
            "/status?detail=full",
            headers_override={"Coherence-Local-Operator": "true"},
        )
        assert [s["agent_name"] for s in before["sessions"]] == [
            f"claude-session-{sid}"
        ]
        assert before["sessions"][0]["states"] == {"docs/plan.md": "EXCLUSIVE"}
    finally:
        first.shutdown()

    second = _restart_on(tmp_path, "restart-after")
    try:
        secret = load_secret(second.coordinator_root)
        assert secret is not None
        client = _Client("127.0.0.1", second.port, secret)
        _, after = client.get(
            "/status?detail=full",
            headers_override={"Coherence-Local-Operator": "true"},
        )

        assert len(after["sessions"]) == 1, (
            "the EXCLUSIVE grant is still in agent_states and still arbitrates; "
            "dropping it from /status makes a held file read as idle"
        )
        holder = after["sessions"][0]
        assert holder["agent_id"] == str(session_to_agent_id(sid))
        assert holder["agent_name"] is None, (
            "the agent id is a uuid5 of the session id — unrecoverable, so the "
            "name is honestly absent rather than guessed"
        )
        assert holder["states"] == {"docs/plan.md": "EXCLUSIVE"}

        # The same grant that /status now reports is the one enforcement uses.
        _, collide = client.post(
            "/hooks/pre-edit",
            {"session_id": _sid("peer"), "path": "docs/plan.md"},
        )
        assert collide["collision"] is True
    finally:
        second.shutdown()


def test_post_restart_holder_is_listed_at_the_default_tier(tmp_path: Path) -> None:
    """The unnamed holder appears at the DEFAULT tier, not only behind
    ?detail=full + the operator header. That is the security-relevant case, so
    it is pinned explicitly: `sessions` has always been a minimal-tier field,
    and this row repeats an `agent_id` already emitted there while dropping the
    session-id-bearing `agent_name` — narrower than the named row it replaces.
    """
    first = _restart_on(tmp_path, "tier-before")
    try:
        secret = load_secret(first.coordinator_root)
        assert secret is not None
        client = _Client("127.0.0.1", first.port, secret)
        sid = _sid("tier-survivor")
        client.post("/policy/track", {"paths": ["docs/plan.md"]})
        client.post("/hooks/pre-edit", {"session_id": sid, "path": "docs/plan.md"})
    finally:
        first.shutdown()

    second = _restart_on(tmp_path, "tier-after")
    try:
        secret = load_secret(second.coordinator_root)
        assert secret is not None
        client = _Client("127.0.0.1", second.port, secret)

        # Default tier: no query string, no operator header.
        _, minimal = client.get("/status")
        assert minimal["detail"] == "minimal"
        assert [s["agent_id"] for s in minimal["sessions"]] == [
            str(session_to_agent_id(sid))
        ]
        assert minimal["sessions"][0]["agent_name"] is None
        assert minimal["sessions"][0]["states"] == {"docs/plan.md": "EXCLUSIVE"}

        # The metrics tier still omits the collection entirely.
        _, metrics = client.get("/status?detail=metrics")
        assert "sessions" not in metrics
    finally:
        second.shutdown()


# ======================================================================
# /status tracked_artifacts carries the last writer (#199 §2)
# ======================================================================
#
# Writer identity reached callers only on the stale deny/warn arms; nothing a
# caller could *ask* returned it. It now rides ``tracked_artifacts`` at the
# operator-gated full tier, read from the same batched snapshot row.


def _operator_status(client: _Client) -> dict:
    s, b = client.get(
        "/status?detail=full",
        headers_override={"Coherence-Local-Operator": "true"},
    )
    assert s == 200
    return b


def test_status_full_tier_reports_last_writer(client: _Client) -> None:
    writer = _sid("writer")
    client.post("/hooks/pre-read", {"session_id": _sid("reader"), "path": "plan.md", "content_hash": _hash("h1")})
    client.post("/hooks/pre-edit", {"session_id": writer, "path": "plan.md"})
    client.post("/hooks/post-edit",
                {"session_id": writer, "path": "plan.md",
                 "content_hash": _hash("h2"), "success": True})

    before = time.time()
    payload = _operator_status(client)
    [entry] = payload["tracked_artifacts"]
    assert entry["version"] == 2
    assert entry["last_writer_agent_id"] == str(session_to_agent_id(writer))
    # No session id is re-derived from the agent id; the operator gets the
    # name by joining against ``sessions[]``, which this tier already names.
    assert "last_writer_session_id" not in entry
    [row] = [s for s in payload["sessions"] if s["agent_id"] == entry["last_writer_agent_id"]]
    assert writer in row["agent_name"]
    assert isinstance(entry["last_writer_at_unix_ts"], float)
    assert entry["last_writer_at_unix_ts"] <= before


def test_status_full_tier_writer_is_null_before_any_commit(client: _Client) -> None:
    """A first-observed artifact has no writer; its ``updated_at`` stamps the
    observation, so it must not be reported as a write time."""
    client.post("/hooks/pre-read", {"session_id": _sid("A"), "path": "plan.md", "content_hash": _hash("h1")})
    [entry] = _operator_status(client)["tracked_artifacts"]
    assert entry["last_writer_agent_id"] is None
    assert entry["last_writer_at_unix_ts"] is None


def test_status_full_tier_names_a_subagent_writer_through_sessions(client: _Client) -> None:
    """A subagent's commit is attributed to the (session, subagent) agent, and
    joining on ``sessions[]`` names both halves. A label re-derived from the
    agent id instead carried only the bare subagent id ("worker-1")."""
    sid = _sid("sub-writer")
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md", "agent_id": "worker-1"})
    client.post("/hooks/post-edit",
                {"session_id": sid, "path": "plan.md", "agent_id": "worker-1",
                 "content_hash": _hash("h2"), "success": True})

    payload = _operator_status(client)
    [entry] = payload["tracked_artifacts"]
    assert entry["last_writer_agent_id"] == str(session_to_agent_id(sid, "worker-1"))
    assert entry["last_writer_agent_id"] != str(session_to_agent_id(sid))
    [row] = [s for s in payload["sessions"] if s["agent_id"] == entry["last_writer_agent_id"]]
    assert row["agent_name"] == f"claude-session-{sid}:subagent-worker-1"


def test_status_minimal_tier_omits_last_writer(client: _Client) -> None:
    """Writer attribution names which session wrote what; below the operator
    tier it stays out until #198 settles the default tier's disclosure."""
    writer = _sid("writer")
    client.post("/hooks/pre-edit", {"session_id": writer, "path": "plan.md"})
    client.post("/hooks/post-edit",
                {"session_id": writer, "path": "plan.md",
                 "content_hash": _hash("h2"), "success": True})
    _, minimal = client.get("/status")
    [entry] = minimal["tracked_artifacts"]
    assert set(entry) == {"path", "version", "id"}


def test_status_last_writer_survives_a_restart(tmp_path: Path) -> None:
    """The agent id and timestamp come from the durable row, so they outlive
    the process that recorded them."""
    first = _restart_on(tmp_path, "writer-before")
    try:
        secret = load_secret(first.coordinator_root)
        assert secret is not None
        client = _Client("127.0.0.1", first.port, secret)
        sid = _sid("writer-survivor")
        client.post("/policy/track", {"paths": ["docs/plan.md"]})
        client.post("/hooks/pre-edit", {"session_id": sid, "path": "docs/plan.md"})
        client.post("/hooks/post-edit",
                    {"session_id": sid, "path": "docs/plan.md",
                     "content_hash": _hash("h2"), "success": True})
        [entry] = _operator_status(client)["tracked_artifacts"]
        written_at = entry["last_writer_at_unix_ts"]
        assert entry["last_writer_agent_id"] == str(session_to_agent_id(sid))
    finally:
        first.shutdown()

    second = _restart_on(tmp_path, "writer-after")
    try:
        secret = load_secret(second.coordinator_root)
        assert secret is not None
        client = _Client("127.0.0.1", second.port, secret)
        [entry] = _operator_status(client)["tracked_artifacts"]
        assert entry["last_writer_agent_id"] == str(session_to_agent_id(sid))
        assert entry["last_writer_at_unix_ts"] == written_at
    finally:
        second.shutdown()


def test_status_omits_invalidated_holders_after_a_restart(tmp_path: Path) -> None:
    """Only non-INVALID states count as holding. A session whose grant was
    taken away must not reappear as a holder just because its row survives."""
    first = _restart_on(tmp_path, "inv-before")
    try:
        secret = load_secret(first.coordinator_root)
        assert secret is not None
        client = _Client("127.0.0.1", first.port, secret)
        loser, winner = _sid("inv-loser"), _sid("inv-winner")
        client.post("/policy/track", {"paths": ["docs/plan.md"]})
        client.post("/hooks/pre-edit", {"session_id": loser, "path": "docs/plan.md"})
        client.post("/hooks/pre-edit", {"session_id": winner, "path": "docs/plan.md"})
    finally:
        first.shutdown()

    second = _restart_on(tmp_path, "inv-after")
    try:
        secret = load_secret(second.coordinator_root)
        assert secret is not None
        client = _Client("127.0.0.1", second.port, secret)
        _, after = client.get(
            "/status?detail=full",
            headers_override={"Coherence-Local-Operator": "true"},
        )
        by_id = {s["agent_id"]: s for s in after["sessions"]}
        assert str(session_to_agent_id(winner)) in by_id
        assert str(session_to_agent_id(loser)) not in by_id
    finally:
        second.shutdown()


def test_status_still_lists_a_registered_session_holding_nothing(
    client: _Client,
) -> None:
    """No regression on the live path: a session that registered but holds no
    grant keeps its entry with an empty state map.

    R6 split this across tiers. The row is keyed on ``agent_id`` at both, and
    the operator tier is where the name proves the entry came from the
    registration path rather than the registry's unnamed-holder branch — at
    the default tier the two shapes are deliberately indistinguishable.
    """
    sid = _sid("named-no-grants")
    client.post("/hooks/session-start", {"session_id": sid})
    agent_id = str(session_to_agent_id(sid))

    _, body = client.get("/status")
    by_id = {s["agent_id"]: s for s in body["sessions"]}
    assert agent_id in by_id
    assert by_id[agent_id]["states"] == {}
    assert by_id[agent_id]["agent_name"] is None

    _, full = client.get(
        "/status?detail=full",
        headers_override={"Coherence-Local-Operator": "true"},
    )
    named = {s["agent_id"]: s for s in full["sessions"]}
    assert named[agent_id]["agent_name"] == f"claude-session-{sid}"
    assert named[agent_id]["states"] == {}


def test_status_entry_keys_match_the_documented_shape(client: _Client) -> None:
    """``StatusResponse`` documented ``last_writer``/``session_id`` keys the
    handler has never emitted, and nothing in the tree type-checks against it,
    so the drift was invisible. Pin the shape against a live body instead."""
    from ccs.adapters.claude_code import hook_payloads as hp

    sid = _sid("shape")
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "spec.md"})
    _, body = client.get("/status")

    assert set(hp.StatusResponse.__annotations__) <= set(body)
    assert {k for a in body["tracked_artifacts"] for k in a} == {
        "path", "version", "id",
    }
    assert {k for s in body["sessions"] for k in s} == {
        "agent_name", "agent_id", "states",
    }


# ======================================================================
# R6 — per-artifact state below the operator tier carries no raw
#       session identifier
# ======================================================================
#
# ``agent_name`` renders ``claude-session-<session_id>`` verbatim, so every
# tier that carried a session row also republished the raw session id beside
# that session's per-artifact state. ``agent_id`` — a uuid5 of the same
# session id, documented at ``session_to_agent_id`` as not reversible — is
# already on the row and is the handle callers should attribute by. The
# operator (full-detail) tier keeps the name; everything below it drops it
# and renders through the null-name fallback the CLI already has.
#
# Each test here drives a LIVE session holding a real grant. An empty
# workspace emits ``sessions: []``, which cannot observe any of this.


def _session_id_appears_in(body: dict, sid: str) -> bool:
    """True if the raw session id is reachable anywhere in the payload —
    any key, any value, any nesting depth."""
    return sid in json.dumps(body)


def test_status_default_tier_reports_state_without_the_session_id(
    client: _Client,
) -> None:
    """The default tier still answers "who holds what", and answers it with
    the non-reversible ``agent_id`` only.

    The control matters more than the assertion: an empty ``sessions`` list
    would satisfy "no session id in the body" while observing nothing, so the
    row and its per-artifact state are asserted present FIRST.
    """
    sid = _sid("r6-default-tier")
    client.post("/policy/track", {"paths": ["docs/plan.md"]})
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "docs/plan.md"})

    _, body = client.get("/status")
    assert body["detail"] == "minimal"

    # Control: the case this test claims to inspect is actually present.
    rows = [s for s in body["sessions"] if s["agent_id"] == str(session_to_agent_id(sid))]
    assert len(rows) == 1, f"no row for the live session; sessions={body['sessions']}"
    assert rows[0]["states"] == {"docs/plan.md": "EXCLUSIVE"}, (
        "per-artifact state must still be reported — dropping the whole row "
        "would pass the redaction assertion while telling the operator nothing"
    )

    # The requirement.
    assert rows[0]["agent_name"] is None
    assert not _session_id_appears_in(body, sid), (
        f"the raw session id is still reachable in the default-tier body: "
        f"{json.dumps(body)[:400]}"
    )


def test_status_operator_tier_still_names_the_session(client: _Client) -> None:
    """The positive control for the redaction above: at the operator
    (full-detail) tier the name is present, in full, session id included.

    Without this, a handler that dropped ``agent_name`` at EVERY tier would
    look correct.
    """
    sid = _sid("r6-operator-tier")
    client.post("/policy/track", {"paths": ["docs/plan.md"]})
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "docs/plan.md"})

    _, body = client.get(
        "/status?detail=full",
        headers_override={"Coherence-Local-Operator": "true"},
    )
    assert body["detail"] == "full"
    rows = [s for s in body["sessions"] if s["agent_id"] == str(session_to_agent_id(sid))]
    assert len(rows) == 1
    assert rows[0]["agent_name"] == f"claude-session-{sid}"
    assert _session_id_appears_in(body, sid), (
        "the operator tier keeps the name; if this is false the test above "
        "cannot distinguish redaction from an empty payload"
    )


def test_status_agent_id_is_identical_across_tiers(client: _Client) -> None:
    """``agent_id`` is the handle callers attribute by, so it must not move.
    Same value, same row, at the default tier and the operator tier."""
    sid = _sid("r6-stable-agent-id")
    client.post("/policy/track", {"paths": ["docs/plan.md"]})
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "docs/plan.md"})

    _, minimal = client.get("/status")
    _, full = client.get(
        "/status?detail=full",
        headers_override={"Coherence-Local-Operator": "true"},
    )

    expected = str(session_to_agent_id(sid))
    minimal_ids = {s["agent_id"] for s in minimal["sessions"]}
    full_ids = {s["agent_id"] for s in full["sessions"]}
    assert expected in minimal_ids
    assert minimal_ids == full_ids, (
        "redacting the display name must not change which agents are listed"
    )
    by_id_minimal = {s["agent_id"]: s["states"] for s in minimal["sessions"]}
    by_id_full = {s["agent_id"]: s["states"] for s in full["sessions"]}
    assert by_id_minimal == by_id_full


def test_status_cli_renders_a_redacted_row_without_the_session_id(
    client: _Client,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The redacted row is a shape the CLI already handles: it renders the
    existing null-name fallback rather than printing "None", and the rendered
    text carries no raw session id.

    Driven off a LIVE default-tier body so the renderer sees exactly what the
    handler emits, not a shape this test invented.
    """
    from ccs.cli import coherence_status

    monkeypatch.setenv("COLUMNS", "100")
    sid = _sid("r6-cli-render")
    client.post("/policy/track", {"paths": ["docs/plan.md"]})
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "docs/plan.md"})
    _, body = client.get("/status")

    coherence_status._render_table(body)
    out = capsys.readouterr().out

    assert "Sessions:" in out
    assert "docs/plan.md" in out and "EXCLUSIVE" in out
    assert "name unknown" in out
    assert "None" not in out
    assert sid not in out
    # The fallback must not assert a cause it cannot know. This row is a
    # redacted live session, NOT a grant that outlived its coordinator, and
    # the renderer cannot distinguish the two — so it names both.
    assert "redacted below the operator tier" in out, (
        "the fallback blamed a pre-restart grant for what is a tier redaction"
    )


def test_detail_help_text_names_only_redactions_the_handler_performs(
    client: _Client,
) -> None:
    """R9: the ``--detail`` help text claimed the minimal tier redacts
    ``coordinator_pid``. It never has — pid is emitted at every tier on
    purpose (it is public on POSIX and operators verify ownership with it).

    Each redaction the help text names is checked against a LIVE minimal-tier
    body, and the one it used to name falsely is checked the other way.
    """
    from ccs.cli import coherence_status

    sid = _sid("r6-help-text")
    client.post("/policy/track", {"paths": ["docs/plan.md"]})
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "docs/plan.md"})
    _, body = client.get("/status")

    action = next(
        a for a in coherence_status.build_parser()._actions
        if "--detail" in (a.option_strings or [])
    )
    help_text = action.help or ""

    # The false claim is gone, and the behaviour that falsified it is pinned.
    assert "coordinator_pid" not in help_text, (
        "the help text must not claim a pid redaction the handler never does"
    )
    assert body["coordinator_pid"] == os.getpid()

    # Each redaction the text now names is real at the minimal tier.
    assert "absolute path" in help_text
    assert body["coordinator_root"] == "."

    assert "session name" in help_text
    assert [s["agent_name"] for s in body["sessions"]] == [None]

    assert "tracked pattern" in help_text
    assert "user_added_patterns" not in body["policy_summary"]
    _, full = client.get(
        "/status?detail=full",
        headers_override={"Coherence-Local-Operator": "true"},
    )
    assert "user_added_patterns" in full["policy_summary"], (
        "control: the pattern list exists at the operator tier, so its "
        "absence above is a redaction and not an empty policy"
    )


def test_policy_glob_sets_are_published_only_at_the_operator_tier(
    client: _Client,
) -> None:
    """The operator view carries the coordinator's glob sets — the default
    tracked patterns, the user-added ones, the ignored ones and the strict
    ones — so a client can check the globs it declared against the policy the
    coordinator actually loaded (#190). Below that tier ``policy_summary``
    keeps its counts and no pattern list: a pattern list is the operator's
    directory layout.

    Prevents a client having only a COUNT to verify enforcement with: a
    sibling volume whose managed globs differed from the spawner's passed on
    the spawner's count while its own paths were untracked."""
    client.post("/policy/track", {"paths": ["docs/plan.md"]})
    pattern_lists = (
        "tracked_patterns", "user_added_patterns", "ignored_patterns", "strict_mode_patterns",
    )

    _, minimal = client.get("/status")
    for key in pattern_lists:
        assert key not in minimal["policy_summary"], key
    assert minimal["policy_summary"]["strict_mode_pattern_count"] == 0
    assert minimal["policy_summary"]["user_added_pattern_count"] == 1

    _, full = client.get(
        "/status?detail=full",
        headers_override={"Coherence-Local-Operator": "true"},
    )
    summary = full["policy_summary"]
    for key in pattern_lists:
        assert isinstance(summary[key], list), key
    assert summary["user_added_patterns"] == ["docs/plan.md"]
    assert "CLAUDE.md" in summary["tracked_patterns"], "the defaults are published too"
    assert summary["strict_mode_patterns"] == []
    assert summary["ignored_patterns"] == []
    assert summary["strict_mode_pattern_count"] == len(summary["strict_mode_patterns"])


# ======================================================================
# Preemption notices past the render cap must survive, not be destroyed
# ======================================================================
#
# ``pop_pending_notices`` deleted EVERY row for the agent, while the prose
# builder rendered only ``_PREEMPTION_PROSE_VERBATIM_CAP`` of them. One
# pre-read on one path therefore destroyed every notice the response did
# not show, and the overflow line pointed at /status, which has never
# carried notice data. The drain is now bounded to what is rendered.


def _pending_count(coordinator, agent_id) -> int:
    """How many notices are still queued for this agent (non-destructive)."""
    artifact_by_id, _ = coordinator.registry.status_snapshot()
    return sum(
        1
        for artifact_id in artifact_by_id
        if coordinator.registry.peek_preemption_notice(agent_id, artifact_id)
        is not None
    )


def _seven_notices(client: _Client, coordinator) -> tuple[str, list[str]]:
    """Leave session A holding seven pending preemption notices."""
    paths = [f"docs/f{n}.md" for n in range(7)]
    a, b = _sid("notice-victim"), _sid("notice-taker")
    client.post("/policy/track", {"paths": paths})
    for p in paths:
        client.post("/hooks/pre-edit", {"session_id": a, "path": p})
    for p in paths:
        client.post("/hooks/pre-edit", {"session_id": b, "path": p})
    assert _pending_count(coordinator, session_to_agent_id(a)) == 7
    return a, paths


def test_pre_read_consumes_only_the_notices_it_renders(
    coordinator, client: _Client
) -> None:
    """Seven pending, three rendered → four still queued. The four the
    response could not show are the caller's only record of who took those
    artifacts; deleting them made the preempters unrecoverable."""
    a, paths = _seven_notices(client, coordinator)
    agent_a = session_to_agent_id(a)

    _, body = client.post("/hooks/pre-read", {"session_id": a, "path": paths[0]})
    text = body["hookSpecificOutput"]["additionalContext"]
    rendered = [ln for ln in text.splitlines() if ln.strip().startswith("•")]
    verbatim = [ln for ln in rendered if "Plus " not in ln]

    assert len(verbatim) == 3
    assert "Plus 4 more" in text
    assert _pending_count(coordinator, agent_a) == 4, (
        "the four notices the response did not render must still be queued"
    )


def test_successive_reads_deliver_every_notice(
    coordinator, client: _Client
) -> None:
    """The overflow is a deferral, not a loss: three more arrive on the next
    tracked-file operation, and the last one after that."""
    a, paths = _seven_notices(client, coordinator)
    agent_a = session_to_agent_id(a)

    seen: set[str] = set()
    for expected_remaining in (4, 1, 0):
        _, body = client.post(
            "/hooks/pre-read", {"session_id": a, "path": paths[0]}
        )
        text = body["hookSpecificOutput"]["additionalContext"]
        seen.update(p for p in paths if f"• {p} —" in text)
        assert _pending_count(coordinator, agent_a) == expected_remaining

    assert seen == set(paths), "every preempted artifact was eventually named"


def test_overflow_line_does_not_point_at_a_surface_without_notices(
    coordinator, client: _Client
) -> None:
    """/status carries no notice data at any tier, so the overflow line must
    not send the caller there. It names the real delivery channel instead."""
    a, paths = _seven_notices(client, coordinator)
    _, body = client.post("/hooks/pre-read", {"session_id": a, "path": paths[0]})
    text = body["hookSpecificOutput"]["additionalContext"]

    assert "GET /status" not in text
    assert "agent-coherence status" not in text

    _, status_body = client.get(
        "/status?detail=full",
        headers_override={"Coherence-Local-Operator": "true"},
    )
    assert not any(
        "notice" in k or "preempt" in k for k in status_body
    ), "if /status ever carries notices, this test should be the one to change"


def test_session_stop_still_drains_every_notice(
    coordinator, client: _Client
) -> None:
    """Stop returns the full structured array, so its drain is matched by its
    render — it must keep consuming all of them."""
    a, _paths = _seven_notices(client, coordinator)
    agent_a = session_to_agent_id(a)

    _, body = client.post("/hooks/session-stop", {"session_id": a})
    assert len(body["notices"]) == 7
    assert _pending_count(coordinator, agent_a) == 0


def test_unlimited_drain_does_not_bind_one_variable_per_notice(
    coordinator, client: _Client
) -> None:
    """session-stop's full drain must bind only ``agent_id``, not one variable
    per row. An IN-list of every pending notice can exceed SQLite's
    bound-variable ceiling on an agent with a large pending set, raising
    mid-transaction instead of committing.

    Driven against the real ceiling, lowered for the duration: with a
    per-row IN-list this raises OperationalError; with the bulk DELETE it does
    not. Six notices against a limit of four is the same shape as 40k notices
    against the stock 32766.
    """
    import sqlite3

    sid = _sid("bulk-drain")
    agent_id = session_to_agent_id(sid)
    peer = session_to_agent_id(_sid("bulk-peer"))
    paths = [f"docs/bulk{n}.md" for n in range(6)]
    client.post("/policy/track", {"paths": paths})
    # Mint the artifacts FIRST: a pre-read drains this session's notices, so
    # recording inside the read loop would let each read consume what the
    # previous iterations queued.
    artifact_ids = []
    for path in paths:
        client.post("/hooks/pre-read",
                    {"session_id": sid, "path": path, "content_hash": _hash(path)})
        artifact_id = coordinator.registry.lookup_artifact_id_by_name(path)
        assert artifact_id is not None
        artifact_ids.append(artifact_id)
    for n, artifact_id in enumerate(artifact_ids):
        coordinator.registry.record_preemption_notice(
            victim_agent_id=agent_id, artifact_id=artifact_id,
            preempter_agent_id=peer, preempted_at_unix_ts=1700000000.0 + n,
        )

    conn = coordinator.registry._conn
    previous = conn.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER)
    conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 4)
    try:
        drained = coordinator.registry.pop_pending_notices(agent_id)
    finally:
        conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, previous)

    assert len(drained) == 6
    assert _pending_count(coordinator, agent_id) == 0


def test_session_stop_overflow_prose_does_not_claim_rows_are_queued(
    coordinator, client: _Client
) -> None:
    """session-stop drains UNBOUNDED and returns everything in `notices`, so the
    overflow line must not repeat the deferral promise the bounded prose paths
    make. "still queued — they surface on your next tracked-file operation" is
    false twice over here: the rows were just deleted, and a stopping session
    has no next operation. It points at the response's own array instead."""
    a, _paths = _seven_notices(client, coordinator)

    _, body = client.post("/hooks/session-stop", {"session_id": a})
    text = body["hookSpecificOutput"]["additionalContext"]

    assert len(body["notices"]) == 7, "the structured array still carries all of them"
    assert "Plus 4 more" in text
    assert "still queued" not in text
    assert "next tracked-file operation" not in text
    assert "notices" in text, "the prose names the surface that actually has them"


def test_bounded_prose_paths_still_promise_deferral(
    coordinator, client: _Client
) -> None:
    """The four admit paths DO defer — their drain is capped — so they keep the
    deferral wording. Guards against fixing session-stop by flattening both."""
    a, paths = _seven_notices(client, coordinator)

    _, body = client.post("/hooks/pre-read", {"session_id": a, "path": paths[0]})
    text = body["hookSpecificOutput"]["additionalContext"]

    assert "Plus 4 more" in text
    assert "still queued" in text
    assert "next tracked-file operation" in text
    assert _pending_count(coordinator, session_to_agent_id(a)) == 4


# ----------------------------------------------------------------------
# U3a — decide_tracked_read: the tracked-artifact verdict as a VALUE
#
# _handle_pre_read decides fresh / stale / denied for an already-tracked
# artifact WHILE it mutates: the fresh arm bumps two counters and can return
# the strict deny, the stale arm re-grants SHARED, marks the pair stale-warned
# and drains notices. A surface that must answer the SAME question without
# granting anything therefore cannot reach the answer by calling the handler.
# These tests pin the extracted verdict: that each arm returns what the handler
# would have reported, that the two hash-differs predicates stay DISTINCT, and
# — the claim any verdict route rests on — that asking changes nothing.
# ----------------------------------------------------------------------

_U3A_STRICT_PATH = "CLAUDE.md"  # tracked by default AND listed in strict_mode.yaml
_U3A_WARN_PATH = "plan.md"      # tracked by the default **/plan.md glob, never strict
# Per-arm paths, so the seven arms below own seven DISTINCT artifacts: they are
# seeded at different versions, and sharing one row would let the last seed
# silently rewrite what the earlier arms assert about.
_U3A_STRICT_GLOB = "docs/specs/**/*.md"


def _u3a_strict_path(name: str) -> str:
    return f"docs/specs/{name}.md"


def _u3a_warn_path(name: str) -> str:
    return f"docs/plans/{name}.md"


def _u3a_write_policy(root: Path) -> None:
    """Materialize strict_mode.yaml: CLAUDE.md and docs/specs/** are strict,
    everything else tracked stays warn-mode.

    Policy is loaded ONCE at construction, so this must run before the server
    is built — mutating ``server.policy`` afterwards would test a shape no
    operator can produce.
    """
    coherence = root / ".coherence"
    coherence.mkdir(mode=0o700, exist_ok=True)
    (coherence / "strict_mode.yaml").write_text(
        f"- {_U3A_STRICT_PATH}\n- {_U3A_STRICT_GLOB}\n"
    )


def _u3a_assert_policy(server: CoordinatorHTTPServer) -> None:
    """Fail loudly if the fixture paths are not the modes every test below
    assumes — a silently warn-mode "strict" path would turn every deny
    assertion into a vacuous fresh/stale assertion."""
    assert server.policy.is_strict_mode(_U3A_STRICT_PATH)
    assert server.policy.is_strict_mode(_u3a_strict_path("probe"))
    assert server.policy.is_tracked(_U3A_WARN_PATH)
    assert not server.policy.is_strict_mode(_U3A_WARN_PATH)
    assert server.policy.is_tracked(_u3a_warn_path("probe"))
    assert not server.policy.is_strict_mode(_u3a_warn_path("probe"))


@pytest.fixture
def decider(tmp_path: Path):
    """A coordinator built but NOT served: decide_tracked_read is an in-process
    call, so an accept loop would add a thread and a port to every assertion
    and nothing else."""
    _u3a_write_policy(tmp_path)
    server = CoordinatorHTTPServer(tmp_path, port=0, instance_id="u3a-decider")
    _u3a_assert_policy(server)
    try:
        yield server
    finally:
        server.shutdown()


@pytest.fixture
def served_decider(tmp_path: Path):
    """The same policy on a LIVE coordinator, yielded with its client, so a
    verdict can be compared against the response the real handler builds."""
    _u3a_write_policy(tmp_path)
    server = CoordinatorHTTPServer(tmp_path, port=0, instance_id="u3a-served")
    _u3a_assert_policy(server)
    server.serve_in_thread()
    secret = load_secret(server.coordinator_root)
    assert secret is not None
    try:
        yield server, _Client("127.0.0.1", server.port, secret)
    finally:
        server.shutdown()


def _u3a_seed(
    server: CoordinatorHTTPServer,
    path: str,
    *,
    recorded_hash: str,
    state: Optional[MESIState],
    label: str = "s1",
    version: Optional[int] = None,
    last_writer: Optional[uuid.UUID] = None,
):
    """Park an (agent, artifact) pair in the state an arm needs.

    Returns ``(session_id, agent_id, artifact_id)``. ``state=None`` leaves the
    session with no grant at all — the "stale beliefs from somewhere else"
    case the no-prior-grant deny gate exists for.
    """
    sid = _sid(label)
    agent_id = server.register_session(sid)
    artifact_id = server.registry.resolve_or_register(path, content_hash=recorded_hash)
    if version is not None or last_writer is not None:
        art = server.registry.get_artifact(artifact_id)
        server.registry.set_artifact_and_content(
            artifact_id,
            dataclasses.replace(art, version=art.version if version is None else version),
            "",
            last_writer=last_writer,
        )
    if state is not None:
        server.registry.set_agent_state(
            artifact_id, agent_id, state,
            trigger="u3a-test", tick=1, content_hash=recorded_hash,
        )
    return sid, agent_id, artifact_id


def _u3a_decide(
    server: CoordinatorHTTPServer,
    artifact_id: uuid.UUID,
    agent_id: uuid.UUID,
    *,
    path: str,
    caller_hash: Optional[str],
    now_unix: float = 1000.0,
) -> TrackedReadDecision:
    """Call the verdict with exactly the values the handler has already read at
    the point its tracked branch begins — one pair-atomic snapshot, this
    agent's MESI state, the hash the caller offered."""
    pair = server.registry.get_artifact_and_generation(artifact_id)
    assert pair is not None
    artifact, generation = pair
    return decide_tracked_read(
        server,
        path=path,
        artifact_id=artifact_id,
        agent_id=agent_id,
        artifact=artifact,
        owner_generation=generation,
        agent_state=server.registry.get_agent_state(artifact_id, agent_id),
        caller_content_hash=caller_hash,
        now_unix=now_unix,
    )


# --- one arm per state that produces it ------------------------------------


def test_decide_fresh_for_granted_holder_whose_hash_matches(decider) -> None:
    """The plain fresh arm: a still-SHARED holder re-reading the bytes the
    registry recorded. Neither hash predicate fires, nothing is suppressed, and
    the version reported is the one from the caller's own snapshot."""
    _, agent_id, artifact_id = _u3a_seed(
        decider, _U3A_STRICT_PATH, recorded_hash=_hash("v3-bytes"),
        state=MESIState.SHARED, version=3,
    )

    d = _u3a_decide(decider, artifact_id, agent_id,
                    path=_U3A_STRICT_PATH, caller_hash=_hash("v3-bytes"))

    assert d.outcome == "fresh"
    assert d.version == 3
    assert d.holds_valid_grant is True
    assert d.fresh_hash_differs is False
    assert d.stale_hash_differs is False
    assert d.commit_lag_suppressed is False
    # A SHARED holder was granted on the current version; that is what it saw.
    assert d.prior_version_seen == 3


def test_decide_fresh_with_hash_differs_in_warn_mode(decider) -> None:
    """Warn mode never denies: the mismatch is surfaced on the verdict (the
    handler turns it into the additive ``hash_differs`` key and one counter
    bump) but the outcome stays fresh."""
    _, agent_id, artifact_id = _u3a_seed(
        decider, _U3A_WARN_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED,
    )

    d = _u3a_decide(decider, artifact_id, agent_id,
                    path=_U3A_WARN_PATH, caller_hash=_hash("out-of-band"))

    assert d.outcome == "fresh"
    assert d.fresh_hash_differs is True
    assert d.commit_lag_suppressed is False


def test_decide_denied_for_granted_holder_foreign_edit_in_strict_mode(decider) -> None:
    """Survivor #6: a still-SHARED holder proves no peer commit since its
    grant, so a differing disk hash written by SOMEONE ELSE is a foreign
    out-of-band edit — denied, through the fresh arm."""
    peer = decider.register_session(_sid("peer-writer"))
    _, agent_id, artifact_id = _u3a_seed(
        decider, _U3A_STRICT_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED, version=2, last_writer=peer,
    )

    d = _u3a_decide(decider, artifact_id, agent_id,
                    path=_U3A_STRICT_PATH, caller_hash=_hash("foreign-edit"))

    assert d.outcome == "denied"
    assert d.holds_valid_grant is True, "the deny came through the FRESH arm"
    assert d.fresh_hash_differs is True
    assert d.commit_lag_suppressed is False
    assert d.version == 2
    assert d.prior_version_seen == 2


def test_decide_fresh_when_the_lag_gate_withholds_the_deny(decider) -> None:
    """The same state, except the caller IS the artifact's recent last
    committer: the benign commit -> disk-write lag, suppressed rather than
    denied. Two distinct facts on one value — the outcome flipped back to fresh
    AND the suppression that flipped it, which is the counter bump a caller
    still owes."""
    _, agent_id, artifact_id = _u3a_seed(
        decider, _U3A_STRICT_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED,
    )
    # Self-commit: make the caller the writer and read one second after it.
    art = decider.registry.get_artifact(artifact_id)
    decider.registry.set_artifact_and_content(artifact_id, art, "", last_writer=agent_id)
    updated_at = decider.registry.get_artifact_updated_at(artifact_id)
    assert updated_at is not None

    d = _u3a_decide(decider, artifact_id, agent_id, path=_U3A_STRICT_PATH,
                    caller_hash=_hash("not-yet-flushed"), now_unix=updated_at + 1.0)

    assert d.outcome == "fresh"
    assert d.fresh_hash_differs is True
    assert d.commit_lag_suppressed is True


def test_decide_denied_outside_the_lag_window(decider) -> None:
    """The recency clause is load-bearing: the same self-commit read LATER than
    the window is a genuine foreign edit again. Without this the suppression
    field could be hard-wired True and every test above would still pass."""
    _, agent_id, artifact_id = _u3a_seed(
        decider, _U3A_STRICT_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED,
    )
    art = decider.registry.get_artifact(artifact_id)
    decider.registry.set_artifact_and_content(artifact_id, art, "", last_writer=agent_id)
    updated_at = decider.registry.get_artifact_updated_at(artifact_id)
    assert updated_at is not None
    late = updated_at + _SHARED_FOREIGN_DENY_LAG_WINDOW_SEC + 0.1

    d = _u3a_decide(decider, artifact_id, agent_id, path=_U3A_STRICT_PATH,
                    caller_hash=_hash("foreign-edit"), now_unix=late)

    assert d.outcome == "denied"
    assert d.commit_lag_suppressed is False


def test_decide_stale_for_invalidated_session_in_warn_mode(decider) -> None:
    """A peer commit invalidated this session; warn mode allows with the stale
    warning. ``prior_version_seen`` is one BELOW the current version — the
    version the session last held a grant on."""
    _, agent_id, artifact_id = _u3a_seed(
        decider, _U3A_WARN_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.INVALID, version=4,
    )

    d = _u3a_decide(decider, artifact_id, agent_id,
                    path=_U3A_WARN_PATH, caller_hash=_hash("canonical"))

    assert d.outcome == "stale"
    assert d.holds_valid_grant is False
    assert d.version == 4
    assert d.prior_version_seen == 3


def test_decide_denied_for_invalidated_session_in_strict_mode(decider) -> None:
    """True preemption under strict mode: denied on the INVALID state ALONE,
    with no hash comparison needed — the session's context still carries the
    beliefs the peer commit superseded."""
    _, agent_id, artifact_id = _u3a_seed(
        decider, _U3A_STRICT_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.INVALID, version=4,
    )

    d = _u3a_decide(decider, artifact_id, agent_id,
                    path=_U3A_STRICT_PATH, caller_hash=_hash("canonical"))

    assert d.outcome == "denied"
    assert d.holds_valid_grant is False
    assert d.stale_hash_differs is False, "the INVALID leg denies without a mismatch"
    assert d.prior_version_seen == 3


def test_decide_stale_for_unseen_session_whose_hash_matches(decider) -> None:
    """No prior grant but the session is looking at the bytes the registry
    recorded: nothing stale to act on, so strict mode falls through to the
    warn-mode allow. ``prior_version_seen`` is None — it saw no version."""
    _, agent_id, artifact_id = _u3a_seed(
        decider, _U3A_STRICT_PATH, recorded_hash=_hash("canonical"),
        state=None, version=2,
    )

    d = _u3a_decide(decider, artifact_id, agent_id,
                    path=_U3A_STRICT_PATH, caller_hash=_hash("canonical"))

    assert d.outcome == "stale"
    assert d.prior_version_seen is None


def test_decide_denied_for_unseen_session_whose_hash_differs(decider) -> None:
    """No prior grant AND different bytes: stale beliefs from somewhere else,
    denied. This is the leg the launch-gate scenarios arrive through."""
    _, agent_id, artifact_id = _u3a_seed(
        decider, _U3A_STRICT_PATH, recorded_hash=_hash("canonical"),
        state=None,
    )

    d = _u3a_decide(decider, artifact_id, agent_id,
                    path=_U3A_STRICT_PATH, caller_hash=_hash("stale-beliefs"))

    assert d.outcome == "denied"
    assert d.stale_hash_differs is True


def test_decide_reports_the_generation_from_the_callers_snapshot(decider) -> None:
    """The generation rides the SAME pair-atomic read as the version, on every
    arm — never a second read a peer commit could overtake, and never coerced
    to 0 when absent."""
    for path, state, outcome in (
        (_U3A_STRICT_PATH, MESIState.SHARED, "fresh"),
        (_U3A_WARN_PATH, MESIState.INVALID, "stale"),
    ):
        _, agent_id, artifact_id = _u3a_seed(
            decider, path, recorded_hash=_hash("canonical"), state=state,
            label=f"gen-{outcome}",
        )
        pair = decider.registry.get_artifact_and_generation(artifact_id)
        assert pair is not None

        d = _u3a_decide(decider, artifact_id, agent_id,
                        path=path, caller_hash=_hash("canonical"))

        assert d.outcome == outcome
        assert d.owner_generation == pair[1]
        assert d.version == pair[0].version


# --- the deliberate asymmetry between the two hash predicates --------------


def test_sentinel_recorded_hash_differs_on_the_stale_arm_only(decider) -> None:
    """The all-``f`` launch-gate sentinel is not a SHA-256 of anything, so the
    coordinator holds no content claim against it.

    The FRESH arm must not fire on it — denying a still-SHARED holder against
    content the coordinator never claimed would be a false deny. The STALE arm
    must, because the launch-gate scenarios reach their deny THROUGH that arm
    and the sentinel is exactly what makes their hashes differ. One value
    carries both answers; unifying the two predicates silently moves the
    strict-deny gate whichever way the survivor points.
    """
    _, granted_agent, artifact_id = _u3a_seed(
        decider, _U3A_STRICT_PATH, recorded_hash="f" * 64,
        state=MESIState.SHARED, label="granted",
    )
    unseen_agent = decider.register_session(_sid("unseen"))

    granted = _u3a_decide(decider, artifact_id, granted_agent,
                          path=_U3A_STRICT_PATH, caller_hash=_hash("real-disk-bytes"))
    unseen = _u3a_decide(decider, artifact_id, unseen_agent,
                         path=_U3A_STRICT_PATH, caller_hash=_hash("real-disk-bytes"))

    # Same artifact, same caller hash — the two predicates disagree on purpose.
    assert granted.fresh_hash_differs is False
    assert granted.outcome == "fresh", "no content claim => no foreign-edit deny"
    assert unseen.stale_hash_differs is True
    assert unseen.outcome == "denied", "the launch-gate deny still fires"


def test_empty_recorded_hash_never_fires_either_predicate(decider) -> None:
    """The OTHER no-claim seed: a KTD-9 first observation with no caller hash
    records "" and surfaces as None. Nothing to compare against on either arm,
    so no mismatch and — with no mismatch — no deny for a session with no
    prior grant."""
    _, agent_id, artifact_id = _u3a_seed(
        decider, _U3A_STRICT_PATH, recorded_hash="", state=None,
    )

    d = _u3a_decide(decider, artifact_id, agent_id,
                    path=_U3A_STRICT_PATH, caller_hash=_hash("real-disk-bytes"))

    assert d.fresh_hash_differs is False
    assert d.stale_hash_differs is False
    assert d.outcome == "stale"


def test_absent_caller_hash_never_fires_either_predicate(decider) -> None:
    """A pre-read may carry no content_hash at all (the caller does not have
    one yet). With nothing on the caller's side there is no comparison to make
    on either arm."""
    _, agent_id, artifact_id = _u3a_seed(
        decider, _U3A_STRICT_PATH, recorded_hash=_hash("canonical"), state=None,
    )

    d = _u3a_decide(decider, artifact_id, agent_id,
                    path=_U3A_STRICT_PATH, caller_hash=None)

    assert d.fresh_hash_differs is False
    assert d.stale_hash_differs is False
    assert d.outcome == "stale"


# --- R7: the call is a pure query ------------------------------------------


def _u3a_observable(server: CoordinatorHTTPServer, agent_id, artifact_id) -> dict:
    """Everything _handle_pre_read moves around this decision, read through
    NON-destructive accessors only (peek, not pop).

    Anything the verdict quietly granted, healed, counted or recorded shows up
    as a difference here — which is the only thing that makes the purity claim
    testable rather than eyeballed.
    """
    pair = server.registry.get_artifact_and_generation(artifact_id)
    coherence = server.coordinator_root / ".coherence"
    return {
        "counters": server.counters_snapshot(),
        "version": pair[0].version if pair else None,
        # The coordinator-side observation baseline: the canonical content the
        # registry vouches for. A verdict that "healed" it would absolve the
        # very out-of-band edit it exists to report.
        "canonical_hash": pair[0].content_hash if pair else None,
        "owner_generation": pair[1] if pair else None,
        "grant": server.registry.get_agent_state(artifact_id, agent_id),
        "heartbeat": server.registry.last_heartbeat_tick(agent_id),
        "notice": server.registry.peek_preemption_notice(agent_id, artifact_id),
        "stale_warned": set(server._stale_warned_pairs),
        "strict_denies": dict(server._recent_strict_denies),
        # Names for "nothing new appeared"; sizes only for the append-only logs
        # (a deny writes audit.log). SQLite's own db/-wal/-shm sizes are not
        # asserted — a read can legitimately move them, and asserting on them
        # would trade a real guard for a flaky one.
        "coherence_files": sorted(p.name for p in coherence.iterdir()),
        "audit_logs": sorted((p.name, p.stat().st_size) for p in coherence.glob("*.log")),
    }


def _u3a_arms(server: CoordinatorHTTPServer) -> dict:
    """Every arm of the verdict, each with the call that drives it. Keyed by
    the handler behaviour it stands in for, so a regression names itself."""
    arms: dict[str, tuple] = {}
    for name, strict, state, caller, version in (
        ("fresh-granted", True, MESIState.SHARED, "canonical", 1),
        ("fresh-mismatch-warn", False, MESIState.SHARED, "out-of-band", 1),
        ("denied-shared-foreign", True, MESIState.SHARED, "foreign", 2),
        ("stale-invalid-warn", False, MESIState.INVALID, "canonical", 4),
        ("denied-invalid-strict", True, MESIState.INVALID, "canonical", 4),
        ("stale-unseen", True, None, "canonical", 2),
        ("denied-unseen-mismatch", True, None, "stale-beliefs", 2),
    ):
        path = _u3a_strict_path(name) if strict else _u3a_warn_path(name)
        # A PEER is the last writer everywhere here, so the lag gate answers
        # False on its own merits and no arm depends on the injected clock.
        peer = server.register_session(_sid(f"peer-{name}"))
        _, agent_id, artifact_id = _u3a_seed(
            server, path, recorded_hash=_hash("canonical"), state=state,
            label=f"arm-{name}", version=version, last_writer=peer,
        )
        arms[name] = (path, agent_id, artifact_id, _hash(caller))
    return arms


@pytest.mark.parametrize("arm", [
    "fresh-granted",
    "fresh-mismatch-warn",
    "denied-shared-foreign",
    "stale-invalid-warn",
    "denied-invalid-strict",
    "stale-unseen",
    "denied-unseen-mismatch",
])
def test_decide_twice_changes_nothing_observable(decider, arm: str) -> None:
    """R7, asserted as a before/after rather than by reading the source.

    On every arm the handler does something here — bumps a counter, re-grants
    SHARED, marks the pair stale-warned, records the deny, appends the audit
    row, pops the notice. The verdict must do NONE of it, so calling it twice
    in a row leaves version, generation, canonical hash, grant state, heartbeat
    tick, pending notice, stale markers, deny records, the .coherence files and
    EVERY counter exactly as they were — and answers the same both times.
    """
    arms = _u3a_arms(decider)
    path, agent_id, artifact_id, caller_hash = arms[arm]
    # Give each dimension a non-default value first: an assertion that None
    # stayed None proves much less than one that 41 stayed 41.
    decider.registry.record_heartbeat(agent_id, 41)
    decider.registry.record_preemption_notice(
        victim_agent_id=agent_id, artifact_id=artifact_id,
        preempter_agent_id=decider.register_session(_sid("preempter")),
        preempted_at_unix_ts=1234.0,
    )
    before = _u3a_observable(decider, agent_id, artifact_id)
    assert before["heartbeat"] == 41
    assert before["notice"] is not None

    first = _u3a_decide(decider, artifact_id, agent_id,
                        path=path, caller_hash=caller_hash)
    second = _u3a_decide(decider, artifact_id, agent_id,
                         path=path, caller_hash=caller_hash)

    assert first == second, "the verdict is not a function of its own history"
    assert _u3a_observable(decider, agent_id, artifact_id) == before


def test_purity_check_covers_the_arm_that_would_deny(decider) -> None:
    """Control for the test above: prove the parametrized arms really do reach
    the deny and suppression legs. A purity proof over seven arms that all
    quietly returned "stale" would be seven copies of one weak assertion."""
    arms = _u3a_arms(decider)
    outcomes = {
        name: _u3a_decide(decider, artifact_id, agent_id,
                          path=path, caller_hash=caller_hash).outcome
        for name, (path, agent_id, artifact_id, caller_hash) in arms.items()
    }
    assert outcomes == {
        "fresh-granted": "fresh",
        "fresh-mismatch-warn": "fresh",
        "denied-shared-foreign": "denied",
        "stale-invalid-warn": "stale",
        "denied-invalid-strict": "denied",
        "stale-unseen": "stale",
        "denied-unseen-mismatch": "denied",
    }


# --- every branch is drivable from the decision alone ----------------------


def _u3a_render(d: TrackedReadDecision, *, want_generation: bool) -> dict:
    """Rebuild the handler's response shape from the VERDICT ONLY.

    No coordinator, no artifact, no agent state — if a field the handler
    branches on were missing from the decision, this could not be written and
    the next unit would have to re-derive it in the handler, which is the
    duplication the extraction exists to remove.
    """
    if d.outcome == "denied":
        return {
            "source": (
                "pre_read_shared_hash_deny" if d.holds_valid_grant
                else "pre_read_strict_deny"
            ),
            "current_version": d.version,
            "prior_version_seen_by_session": d.prior_version_seen,
            # The fresh arm denies only ON a mismatch, so it reports True flat;
            # the stale arm reports its own predicate (the INVALID leg denies
            # without one).
            "hash_differs": True if d.holds_valid_grant else d.stale_hash_differs,
            "counter_bumps": ["strict_mode_denials_total"],
        }
    if d.outcome == "fresh":
        payload: dict[str, Any] = {"status": "fresh", "version": d.version}
        if d.fresh_hash_differs:
            payload["hash_differs"] = True
        if want_generation and d.owner_generation is not None:
            payload["owner_generation"] = d.owner_generation
        payload["counter_bumps"] = (
            (["fresh_shared_hash_mismatch_total"] if d.fresh_hash_differs else [])
            + (["shared_foreign_lag_suppressed_total"] if d.commit_lag_suppressed else [])
        )
        return payload
    stale: dict[str, Any] = {
        "status": "stale",
        "current_version": d.version,
        "prior_version_seen_by_session": d.prior_version_seen,
        "hash_differs": d.stale_hash_differs,
        "counter_bumps": ["stale_warning_emitted_total"],
    }
    if want_generation and d.owner_generation is not None:
        stale["owner_generation"] = d.owner_generation
    return stale


def test_every_handler_branch_is_drivable_from_the_decision_alone(decider) -> None:
    """Each arm rendered from its verdict and nothing else. The expectations
    are written out literally rather than recomputed from the decision — a
    renderer checked against itself would report green on any field set."""
    arms = _u3a_arms(decider)

    def rendered(name: str, *, want_generation: bool = False) -> dict:
        path, agent_id, artifact_id, caller_hash = arms[name]
        d = _u3a_decide(decider, artifact_id, agent_id,
                        path=path, caller_hash=caller_hash)
        return _u3a_render(d, want_generation=want_generation)

    assert rendered("fresh-granted") == {
        "status": "fresh", "version": 1, "counter_bumps": [],
    }
    assert rendered("fresh-mismatch-warn") == {
        "status": "fresh", "version": 1, "hash_differs": True,
        "counter_bumps": ["fresh_shared_hash_mismatch_total"],
    }
    assert rendered("denied-shared-foreign") == {
        "source": "pre_read_shared_hash_deny",
        "current_version": 2,
        "prior_version_seen_by_session": 2,
        "hash_differs": True,
        "counter_bumps": ["strict_mode_denials_total"],
    }
    assert rendered("stale-invalid-warn") == {
        "status": "stale", "current_version": 4,
        "prior_version_seen_by_session": 3, "hash_differs": False,
        "counter_bumps": ["stale_warning_emitted_total"],
    }
    assert rendered("denied-invalid-strict") == {
        "source": "pre_read_strict_deny",
        "current_version": 4,
        "prior_version_seen_by_session": 3,
        "hash_differs": False,
        "counter_bumps": ["strict_mode_denials_total"],
    }
    assert rendered("denied-unseen-mismatch") == {
        "source": "pre_read_strict_deny",
        "current_version": 2,
        "prior_version_seen_by_session": None,
        "hash_differs": True,
        "counter_bumps": ["strict_mode_denials_total"],
    }
    # The opt-in pair: present only when asked for, and carrying the
    # generation the REGISTRY holds (the expectation is sourced from the
    # registry, not from the decision being checked).
    _path, _agent, artifact_id, _caller = arms["stale-unseen"]
    pair = decider.registry.get_artifact_and_generation(artifact_id)
    assert pair is not None and pair[1] is not None
    assert rendered("stale-unseen", want_generation=True)["owner_generation"] == pair[1]
    assert "owner_generation" not in rendered("stale-unseen")


def test_lag_suppression_is_visible_to_the_renderer(decider) -> None:
    """The suppression arm needs its own setup (the caller must be the recent
    writer), and it is the one arm whose counter bump is NOT implied by the
    outcome: a suppressed deny looks exactly like a warn-mode mismatch unless
    the decision says otherwise."""
    _, agent_id, artifact_id = _u3a_seed(
        decider, _U3A_STRICT_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED,
    )
    art = decider.registry.get_artifact(artifact_id)
    decider.registry.set_artifact_and_content(artifact_id, art, "", last_writer=agent_id)
    updated_at = decider.registry.get_artifact_updated_at(artifact_id)
    assert updated_at is not None

    d = _u3a_decide(decider, artifact_id, agent_id, path=_U3A_STRICT_PATH,
                    caller_hash=_hash("not-yet-flushed"), now_unix=updated_at + 1.0)

    assert _u3a_render(d, want_generation=False) == {
        "status": "fresh", "version": 1, "hash_differs": True,
        "counter_bumps": [
            "fresh_shared_hash_mismatch_total",
            "shared_foreign_lag_suppressed_total",
        ],
    }


# --- integration: the verdict agrees with the live handler -----------------


@pytest.mark.parametrize("path,state,caller,expect", [
    (_U3A_STRICT_PATH, MESIState.SHARED, "canonical", "fresh"),
    (_U3A_WARN_PATH, MESIState.INVALID, "canonical", "stale"),
    (_U3A_STRICT_PATH, MESIState.INVALID, "canonical", "denied"),
])
def test_verdict_matches_the_live_pre_read_handler(
    served_decider, path: str, state: MESIState, caller: str, expect: str,
) -> None:
    """The extraction is only worth anything if it agrees with the surface it
    was extracted from. Ask the verdict FIRST (it changes nothing), then let
    the real handler answer over HTTP and check they say the same thing about
    version, prior version and the stale-arm mismatch.
    """
    server, client = served_decider
    sid, agent_id, artifact_id = _u3a_seed(
        server, path, recorded_hash=_hash("canonical"), state=state, version=4,
    )

    d = _u3a_decide(server, artifact_id, agent_id, path=path, caller_hash=_hash(caller))
    status, body = client.post(
        "/hooks/pre-read",
        {"session_id": sid, "path": path, "content_hash": _hash(caller)},
    )

    assert status == 200
    assert d.outcome == expect
    if expect == "fresh":
        assert body == {"status": "fresh", "version": d.version}
        return
    # Both stale and denied carry the summary; the deny adds the permission
    # decision the warn-mode allow does not.
    assert body["summary"]["current_version"] == d.version
    assert body["summary"]["prior_version_seen_by_session"] == d.prior_version_seen
    assert body["summary"]["hash_differs"] == d.stale_hash_differs
    decision = body["hookSpecificOutput"].get("permissionDecision")
    assert decision == ("deny" if expect == "denied" else "allow")


# ----------------------------------------------------------------------
# U4 — POST /hooks/effect-fence: the verdict route
#
# "May this irreversible effect still fire, and if not, WHY" asked over HTTP.
# The route reads the registry directly, so it can answer the one leg the
# in-process fence structurally cannot: the pre-read WIRE carries only
# ``hash_differs`` (a comparison), never the coordinator's recorded hash, so
# in-process "the claim matches" and "there is no claim at all" are one value
# and the wrapper passes ``content_claim_present=True`` unconditionally. This
# route passes the real answer, which is why the AE8 arms below live here.
#
# Every test in this block is written against a coordinator whose state was
# parked by hand, so each names ONE condition. The recurring hazard they exist
# to close is the same one in every arm: the naive implementation — copy
# pre-read's untracked fast path, let the shared wrapper own the degraded
# arms, take the coordinator's reported generation at face value — answers
# PROCEED on a view the coordinator never confirmed.
# ----------------------------------------------------------------------

_U4_ROUTE = "/hooks/effect-fence"


def _u4_body(
    sid: str,
    path: str,
    *,
    version: Any,
    generation: Any,
    content_hash: Any,
) -> dict:
    """A complete, well-formed fence request. Tests that exercise a MISSING
    field pop it from this dict, so "well-formed" stays defined in one place
    and a malformed-input test cannot silently drift into testing two faults."""
    return {
        "session_id": sid,
        "path": path,
        "expected_version": version,
        "expected_generation": generation,
        "content_hash": content_hash,
    }


def _u4_captured(server: CoordinatorHTTPServer, artifact_id: uuid.UUID) -> tuple[int, Optional[int]]:
    """The (version, generation) pair an honest caller captured at read time.

    Sourced from the registry rather than written as a literal: an arm that
    hard-coded the pair would keep asserting against a number the seeder no
    longer produces, and every such arm would silently become "the caller sent
    the wrong version" — a version_moved hold that looks like a pass.
    """
    pair = server.registry.get_artifact_and_generation(artifact_id)
    assert pair is not None
    return pair[0].version, pair[1]


# --- AE1: nothing moved ----------------------------------------------------


def test_ae1_nothing_moved_answers_proceed_and_repeats(served_decider) -> None:
    """The one arm that may proceed: the caller's comparands are the
    coordinator's, the grant still stands, and the coordinator claims the
    content in hand. Asked twice, it answers the same — a verdict that healed
    or consumed anything would drift on the second call."""
    server, client = served_decider
    sid, _agent_id, artifact_id = _u3a_seed(
        server, _U3A_WARN_PATH, recorded_hash=_hash("v3-bytes"),
        state=MESIState.SHARED, version=3,
    )
    version, generation = _u4_captured(server, artifact_id)

    body = _u4_body(sid, _U3A_WARN_PATH, version=version,
                    generation=generation, content_hash=_hash("v3-bytes"))
    first = client.post(_U4_ROUTE, body)
    second = client.post(_U4_ROUTE, body)

    assert first == (200, {"verdict": "proceed"})
    assert second == first


# --- AE2 / AE3 / AE4 / AE5: one hold per condition -------------------------


def test_ae2_peer_commit_holds_naming_the_moved_input(served_decider) -> None:
    """A peer committed after the caller's read. The value the decision was
    derived from moved, so the hold names THAT and not some downstream
    symptom of it."""
    server, client = served_decider
    sid, _agent_id, artifact_id = _u3a_seed(
        server, _U3A_WARN_PATH, recorded_hash=_hash("v3-bytes"),
        state=MESIState.SHARED, version=3,
    )
    captured_version, generation = _u4_captured(server, artifact_id)
    # The peer commit: the version the caller captured is no longer current.
    art = server.registry.get_artifact(artifact_id)
    server.registry.set_artifact_and_content(
        artifact_id, dataclasses.replace(art, version=captured_version + 1), "",
    )

    status, body = client.post(_U4_ROUTE, _u4_body(
        sid, _U3A_WARN_PATH, version=captured_version,
        generation=generation, content_hash=_hash("v3-bytes"),
    ))

    assert status == 200
    assert body == {"verdict": "hold", "reason": "version_moved"}


def test_ae3_write_acquire_preemption_holds_naming_the_lost_grant(served_decider) -> None:
    """A peer's pessimistic write-acquire ends the caller's grant while moving
    NEITHER comparand — no commit yet, and the acquire trigger is outside the
    epoch-bump set. A version-and-generation check structurally cannot see it,
    so the hold must come from the grant leg. The control assertions below are
    the point of the test: if the acquire HAD moved either comparand, the hold
    would be real but this arm would prove nothing about the grant leg."""
    server, client = served_decider
    sid, _agent_id, artifact_id = _u3a_seed(
        server, _U3A_WARN_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED, version=2,
    )
    captured_version, captured_generation = _u4_captured(server, artifact_id)

    peer = _sid("ae3-write-acquirer")
    acquire_status, _ = client.post(
        "/hooks/pre-edit", {"session_id": peer, "path": _U3A_WARN_PATH},
    )
    assert acquire_status == 200

    # Controls: neither comparand moved, and the caller really did lose the grant.
    assert _u4_captured(server, artifact_id) == (captured_version, captured_generation)
    assert server.registry.get_agent_state(
        artifact_id, session_to_agent_id(sid),
    ) != MESIState.SHARED

    status, body = client.post(_U4_ROUTE, _u4_body(
        sid, _U3A_WARN_PATH, version=captured_version,
        generation=captured_generation, content_hash=_hash("canonical"),
    ))

    assert status == 200
    assert body == {"verdict": "hold", "reason": "grant_preempted"}


def test_ae4_differing_content_hash_demotes_the_generation(served_decider) -> None:
    """The coordinator still REPORTS an integer generation here, and both
    comparands match. Proceeding on that integer is the failure: a differing
    content hash means the coordinator cannot vouch that the bytes in hand are
    the content at that version, so the authority comparand is unconfirmed and
    the fence holds."""
    server, client = served_decider
    sid, _agent_id, artifact_id = _u3a_seed(
        server, _U3A_WARN_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED, version=2,
    )
    version, generation = _u4_captured(server, artifact_id)
    # Control: the coordinator reports a REAL generation for this artifact, so
    # the hold below is the demotion firing and not an absent generation.
    assert isinstance(generation, int)

    status, body = client.post(_U4_ROUTE, _u4_body(
        sid, _U3A_WARN_PATH, version=version, generation=generation,
        content_hash=_hash("bytes-the-coordinator-never-recorded"),
    ))

    assert status == 200
    assert body == {"verdict": "hold", "reason": "generation_unconfirmed"}


def test_ae5_zero_captured_version_holds_as_unconfirmed(served_decider) -> None:
    """Zero is the "could not resolve" sentinel a degraded or pre-fence
    coordinator hands back, never a comparable value. Comparing it is how "I
    do not know" becomes "I know it is unchanged"."""
    server, client = served_decider
    sid, _agent_id, artifact_id = _u3a_seed(
        server, _U3A_WARN_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED, version=2,
    )
    _version, generation = _u4_captured(server, artifact_id)

    status, body = client.post(_U4_ROUTE, _u4_body(
        sid, _U3A_WARN_PATH, version=0, generation=generation,
        content_hash=_hash("canonical"),
    ))

    assert status == 200
    assert body == {"verdict": "hold", "reason": "version_unconfirmed"}


# --- AE8: the coordinator holds no content claim ---------------------------


@pytest.mark.parametrize("recorded_hash,form", [
    ("", "empty-string seed — what a KTD-9 first observation with no caller "
         "hash writes, and the form eight of nine code paths produce"),
    ("f" * 64, "the all-f launch-gate sentinel — no real SHA-256 matches it"),
])
def test_ae8_no_content_claim_holds_under_its_own_reason(
    served_decider, recorded_hash: str, form: str,
) -> None:
    """AE8, and the reason this route exists at all.

    Both comparands match, the grant stands, the read was not refused — every
    leg the in-process fence can see says proceed. But the coordinator records
    NO content hash, so it cannot vouch that the bytes in hand are the content
    at that version. The in-process wrapper passes
    ``content_claim_present=True`` unconditionally (its wire carries a
    comparison, not the recorded hash) and therefore ADMITS here; this route
    reads the registry and answers under ``content_claim_absent``.

    The reason matters as much as the hold: falling into the residual
    ``generation_unconfirmed`` bucket would make this byte-identical on the
    wire to a degraded read, whose recovery is "re-read your bytes" rather
    than "call an operator".
    """
    server, client = served_decider
    path = _u3a_warn_path("ae8-no-claim")
    sid, _agent_id, artifact_id = _u3a_seed(
        server, path, recorded_hash=recorded_hash,
        state=MESIState.SHARED, version=2, label=f"ae8-{len(recorded_hash)}",
    )
    version, generation = _u4_captured(server, artifact_id)

    status, body = client.post(_U4_ROUTE, _u4_body(
        sid, path, version=version, generation=generation,
        content_hash=_hash("whatever-the-caller-holds"),
    ))

    assert status == 200, form
    assert body == {"verdict": "hold", "reason": "content_claim_absent"}, form


# --- the refused read ------------------------------------------------------


def test_strict_refused_read_holds_with_the_refusal_reason(served_decider) -> None:
    """A strict-mode deny with BOTH comparands matching. The refusal alone
    must hold it: a caller that fell past the refusal leg would either
    mislabel the hold as a lost grant or — with everything matching —
    proceed on a view the coordinator had just refused to serve."""
    server, client = served_decider
    sid, _agent_id, artifact_id = _u3a_seed(
        server, _U3A_STRICT_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.INVALID, version=4,
    )
    version, generation = _u4_captured(server, artifact_id)

    status, body = client.post(_U4_ROUTE, _u4_body(
        sid, _U3A_STRICT_PATH, version=version, generation=generation,
        content_hash=_hash("canonical"),
    ))

    assert status == 200
    assert body == {"verdict": "hold", "reason": "read_denied"}


@pytest.mark.parametrize("state", [None, MESIState.SHARED], ids=["no-prior-grant", "still-shared"])
def test_strict_refused_split_pair_holds_with_the_split_pair_reason(
    served_decider, state: Optional[MESIState]
) -> None:
    """A strict-mode deny of bytes that are not the content the coordinator
    records at that version, with BOTH comparands matching: a caller with no
    grant holding other bytes, or a still-SHARED holder whose file changed
    outside the coordinator. It holds as ``split_pair`` (#405), as a
    version-checked read refuses the same pair, not as ``read_denied``, whose
    recovery (reacquire) never records the bytes on disk."""
    server, client = served_decider
    sid, _agent_id, artifact_id = _u3a_seed(
        server, _U3A_STRICT_PATH, recorded_hash=_hash("canonical"),
        state=state, version=4, label=f"split-{'shared' if state else 'none'}",
    )
    version, generation = _u4_captured(server, artifact_id)

    status, body = client.post(_U4_ROUTE, _u4_body(
        sid, _U3A_STRICT_PATH, version=version, generation=generation,
        content_hash=_hash("edited-outside-the-coordinator"),
    ))

    assert status == 200
    assert body == {"verdict": "hold", "reason": "split_pair"}


@pytest.mark.parametrize(
    ("recorded_hash", "state", "reason"),
    [
        ("f" * 64, None, "split_pair"),
        ("f" * 64, MESIState.INVALID, "split_pair"),
        ("", MESIState.INVALID, "read_denied"),
        ("", None, "content_claim_absent"),
    ],
    ids=["all-f-no-grant", "all-f-invalid", "empty-invalid", "empty-no-grant"],
)
def test_a_strict_refusal_of_a_no_claim_artifact_holds_by_its_recorded_form(
    served_decider, recorded_hash: str, state: Optional[MESIState], reason: str
) -> None:
    """The two spellings of "no content claim" answer differently, by what
    the pre-read deny itself reports. The all-``f`` launch-gate placeholder is
    a hash that matches no real bytes, so the deny says the caller's bytes
    differ (``hash_differs``) and the fence holds ``split_pair``, as a
    version-checked read refuses the same pair (#405). An empty recorded hash
    has nothing to differ from: an INVALID reader's refusal stays
    ``read_denied``, and a reader with no grant is not refused at all, so the
    missing claim answers ``content_claim_absent``."""
    server, client = served_decider
    sid, _agent_id, artifact_id = _u3a_seed(
        server, _U3A_STRICT_PATH, recorded_hash=recorded_hash, state=state, version=4,
        label=f"no-claim-{len(recorded_hash)}-{'invalid' if state else 'none'}",
    )
    version, generation = _u4_captured(server, artifact_id)

    status, body = client.post(_U4_ROUTE, _u4_body(
        sid, _U3A_STRICT_PATH, version=version, generation=generation,
        content_hash=_hash("whatever-the-caller-holds"),
    ))

    assert status == 200
    assert body == {"verdict": "hold", "reason": reason}


# --- the artifact the coordinator does not track ---------------------------


def test_untracked_artifact_holds_rather_than_answering_fresh(served_decider) -> None:
    """pre-read's untracked fast path returns a fresh-shaped answer carrying
    NO version, which a client reads as the zero sentinel. Copying that shape
    here would turn "the coordinator knows nothing about this file" into "the
    coordinator agrees nothing moved" — the exact admit this route exists to
    close. It reaches its own held conclusion instead."""
    server, client = served_decider
    untracked = "notes/scratch.txt"
    assert not server.policy.is_tracked(untracked)

    status, body = client.post(_U4_ROUTE, _u4_body(
        _sid("untracked-caller"), untracked, version=7, generation=1,
        content_hash=_hash("bytes"),
    ))

    assert status == 200
    assert body == {"verdict": "hold", "reason": "input_vanished"}


def test_tracked_but_never_observed_artifact_holds(served_decider) -> None:
    """Tracked by policy, but no row: pre-read answers this by MUTATING
    (registering the artifact, seeding v1, granting SHARED). A verdict must
    not mint the record it is asked to check, so it holds on the absence."""
    server, client = served_decider
    path = _u3a_warn_path("never-observed")
    assert server.policy.is_tracked(path)
    assert server.registry.lookup_artifact_id_by_name(path) is None

    status, body = client.post(_U4_ROUTE, _u4_body(
        _sid("first-caller"), path, version=1, generation=0,
        content_hash=_hash("bytes"),
    ))

    assert status == 200
    assert body == {"verdict": "hold", "reason": "input_vanished"}
    assert server.registry.lookup_artifact_id_by_name(path) is None, (
        "the verdict minted the artifact row it was asked to check"
    )


def test_unknown_agent_holds_and_no_retry_can_clear_it(served_decider) -> None:
    """R5's sharpest case, and the reason a MISSING FIELD must not be a hold:
    a caller resolving to an agent the coordinator has never seen legitimately
    produces a hold that no number of identical retries can clear. If an
    incomplete request also answered "hold", the two would be indistinguishable
    on the wire — and only one of them is fixable by retrying."""
    server, client = served_decider
    path = _u3a_warn_path("unknown-agent")
    _seeder_sid, _agent_id, artifact_id = _u3a_seed(
        server, path, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED, version=2, label="unknown-agent-seeder",
    )
    version, generation = _u4_captured(server, artifact_id)
    stranger = _sid("never-registered-stranger")
    assert server.agent_name_for(session_to_agent_id(stranger)) is None

    body = _u4_body(stranger, path, version=version, generation=generation,
                    content_hash=_hash("canonical"))
    first = client.post(_U4_ROUTE, body)
    second = client.post(_U4_ROUTE, body)

    assert first[0] == 200
    assert first[1]["verdict"] == "hold"
    assert second == first, "an identical retry cleared a hold it cannot clear"
    # And the stranger stayed a stranger — the route derives the identity, it
    # does not mint one (the pre-read handler registers before its work body).
    #
    # DO NOT DELETE THIS PAIR AS OFF-TOPIC. It is the only NON-VACUOUS pin on
    # the agent-name map: ``test_the_fence_call_mutates_nothing`` carries that
    # map in its before/after set too, but every one of its arms uses a session
    # the seeder already registered, so a stray ``register_session`` there is a
    # no-op and the dimension cannot fail. Verified by mutation: making the
    # handler register instead of derive leaves the purity harness GREEN and
    # turns only this test red.
    assert server.agent_name_for(session_to_agent_id(stranger)) is None


# --- R5: an incomplete request is a client error, never a hold -------------


def _u4_complete(sid: str, path: str) -> dict:
    """A request that would PROCEED if nothing were removed from it — so a
    400 below is attributable to the removed field alone."""
    return _u4_body(sid, path, version=2, generation=0, content_hash=_hash("canonical"))


@pytest.mark.parametrize("drop,expected_error", [
    ("expected_version", "missing expected_version"),
    ("expected_generation", "missing expected_generation"),
    ("content_hash", "missing content_hash"),
])
def test_ae6_omitted_input_is_a_client_error_naming_the_field(
    served_decider, drop: str, expected_error: str,
) -> None:
    """AE6 and its two siblings. A hold invites a retry, and no number of
    retries can supply a comparand the caller never captured — so an
    incomplete request is told what to send, by name, rather than handed a
    verdict it will bounce off forever.

    Each error names a DIFFERENT field: an omitted generation and an omitted
    content hash must not collapse into one message, or a caller cannot tell
    which one it forgot."""
    server, client = served_decider
    sid, _agent_id, _artifact_id = _u3a_seed(
        server, _U3A_WARN_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED, version=2,
    )
    body = _u4_complete(sid, _U3A_WARN_PATH)
    del body[drop]

    status, resp = client.post(_U4_ROUTE, body)

    assert status == 400
    assert resp == {"error": expected_error}


@pytest.mark.parametrize("field,value,expected_error", [
    ("expected_version", "2", "expected_version must be an integer"),
    ("expected_version", 2.0, "expected_version must be an integer"),
    # bool is an int subclass: ``isinstance(True, int)`` is True, so a fence
    # that merely type-checks accepts ``True`` as version 1 and compares it.
    ("expected_version", True, "expected_version must be an integer"),
    ("expected_generation", "0", "expected_generation must be an integer or null"),
    ("expected_generation", False, "expected_generation must be an integer or null"),
])
def test_malformed_comparand_is_a_client_error(
    served_decider, field: str, value: Any, expected_error: str,
) -> None:
    """Comparands are parsed as integers and NEVER coerced. A string "2" that
    became 2, or a ``True`` that became 1, is a comparand the caller never
    captured being compared as though it had been."""
    _server, client = served_decider
    body = _u4_complete(_sid("malformed-comparand"), _U3A_WARN_PATH)
    body[field] = value

    status, resp = client.post(_U4_ROUTE, body)

    assert status == 400
    assert resp == {"error": expected_error}


def test_explicit_null_generation_is_the_sentinel_not_an_error(served_decider) -> None:
    """The one asymmetry: an OMITTED generation is a client mistake, but an
    explicit ``null`` is a captured fact — "the coordinator I read from
    confirmed no generation". That is representable in the fence vocabulary,
    so it is answered as the hold it is rather than as a malformed request."""
    server, client = served_decider
    sid, _agent_id, artifact_id = _u3a_seed(
        server, _U3A_WARN_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED, version=2,
    )
    version, _generation = _u4_captured(server, artifact_id)

    status, body = client.post(_U4_ROUTE, _u4_body(
        sid, _U3A_WARN_PATH, version=version, generation=None,
        content_hash=_hash("canonical"),
    ))

    assert status == 200
    assert body == {"verdict": "hold", "reason": "generation_unconfirmed"}


@pytest.mark.parametrize("session_id,expected_error", [
    (None, "missing session_id"),
    (42, "missing session_id"),
    ("not-a-uuid", "session_id must be a UUID (8-4-4-4-12 hex with hyphens)"),
])
def test_missing_or_malformed_session_id_is_a_client_error(
    served_decider, session_id: Any, expected_error: str,
) -> None:
    """Grant standing is PER SESSION: without the session identifier the route
    cannot compute two of the six values the verdict needs. It says so rather
    than gating on the four it can compute."""
    _server, client = served_decider
    body = _u4_complete(_sid("placeholder"), _U3A_WARN_PATH)
    if session_id is None:
        del body["session_id"]
    else:
        body["session_id"] = session_id

    status, resp = client.post(_U4_ROUTE, body)

    assert status == 400
    assert resp == {"error": expected_error}


@pytest.mark.parametrize("path,expected_error", [
    ("/etc/passwd", "path must be relative (no leading /)"),
    ("../../etc/passwd", "path contains '..' traversal"),
    ("plan\nmd", "path contains control characters"),
    ("", "missing or empty path"),
])
def test_path_gate_rejects_before_classifying(
    served_decider, path: str, expected_error: str,
) -> None:
    """The route validates through the SAME server-side path gate every other
    route uses. Skipping it would let an absolute or traversing path fall
    through to the policy check, which answers False and therefore HOLDS — a
    200 that looks like a safe answer while the boundary check never ran."""
    _server, client = served_decider
    body = _u4_complete(_sid("path-gate"), _U3A_WARN_PATH)
    body["path"] = path

    status, resp = client.post(_U4_ROUTE, body)

    assert status == 400
    assert resp == {"error": expected_error}


def test_malformed_content_hash_is_a_client_error(served_decider) -> None:
    """A present-but-wrong-shape hash is rejected for the same reason the
    other routes reject it: a caller-supplied hash that is not a SHA-256 can
    only ever mismatch, so admitting it turns every verdict into a hold with
    no way to tell a broken client from a real divergence."""
    _server, client = served_decider
    body = _u4_complete(_sid("bad-hash"), _U3A_WARN_PATH)
    body["content_hash"] = "not-a-sha"

    status, resp = client.post(_U4_ROUTE, body)

    assert status == 400
    assert resp == {"error": "content_hash must be 64 hex characters (sha-256)"}


# --- R12: neither non-normal arm may leak the wrapper's default shapes -----


def test_watchdog_timeout_answers_hold_not_the_default_fresh_shape(served_decider) -> None:
    """The shared wrapper's default degraded envelope is
    ``{"status": "fresh", "degraded": true, ...}`` — a PROCEED shape, correct
    for a pre-read whose contract is fresh/stale and catastrophic for a safety
    verdict. This route owns its own envelope, and it reads as a hold carrying
    a listed reason: a coordinator that timed out resolved nothing, which is
    exactly what the "could not resolve" sentinel means."""
    from concurrent.futures import TimeoutError as FuturesTimeout
    from unittest.mock import patch

    server, client = served_decider
    with patch.object(server, "run_with_watchdog", side_effect=FuturesTimeout()):
        status, body = client.post(_U4_ROUTE, _u4_complete(
            _sid("watchdog"), _U3A_WARN_PATH,
        ))

    assert status == 200
    assert body["verdict"] == "hold"
    assert body["reason"] in HOLD_REASONS
    assert body["held_by"] == "watchdog_timeout"
    assert "status" not in body, "the wrapper's fresh-shaped default reached the wire"


def test_handler_exception_answers_hold_not_the_wrappers_ok_false(served_decider) -> None:
    """The wrapper's OTHER non-normal arm turns a handler exception into HTTP
    200 ``{"ok": false, "reason": "internal: ..."}`` — a shape no
    ``degraded_response`` parameter overrides, carrying no verdict and a
    ``reason`` drawn from no published vocabulary. A fence client branching on
    ``verdict`` would read that as neither proceed nor hold."""
    from unittest.mock import patch

    server, client = served_decider
    with patch.object(
        server.registry, "lookup_artifact_id_by_name",
        side_effect=RuntimeError("simulated registry failure"),
    ):
        status, body = client.post(_U4_ROUTE, _u4_complete(
            _sid("boom"), _U3A_WARN_PATH,
        ))

    assert status == 200
    assert body["verdict"] == "hold"
    assert body["reason"] in HOLD_REASONS
    assert body["held_by"] == "handler_error"
    assert "ok" not in body, "the wrapper's {ok: false} arm reached the wire"


def test_an_unlisted_reason_never_reaches_the_wire(served_decider) -> None:
    """R3, enforced rather than documented: the reason vocabulary is declared
    protocol, so a reason outside it is a drift fault, not a verdict. It fails
    into this route's own hold envelope instead of teaching a client a word no
    published set contains."""
    from unittest.mock import patch

    import ccs.adapters.claude_code.coordinator_server as mod

    _server, client = served_decider
    with patch.object(mod, "classify_hold", return_value="reason_from_the_future"):
        status, body = client.post(_U4_ROUTE, _u4_complete(
            _sid("drift"), _U3A_WARN_PATH,
        ))

    assert status == 200
    assert body["verdict"] == "hold"
    assert body["reason"] != "reason_from_the_future"
    assert body["reason"] in HOLD_REASONS


def test_every_hold_reason_this_route_emits_is_published(served_decider) -> None:
    """The closed set, checked against the reasons this suite actually drives
    rather than against the constant module (which would check the set against
    itself). Also pins that the route reaches MORE than one leg — a guard over
    a single reason would pass on a route that answered ``input_vanished`` to
    everything."""
    server, client = served_decider
    reasons = set()
    for name, recorded, state, caller, strict, sent_version in (
        ("moved", "canonical", MESIState.SHARED, "canonical", False, 1),
        ("unconfirmed-version", "canonical", MESIState.SHARED, "canonical", False, 0),
        ("no-claim", "", MESIState.SHARED, "canonical", False, None),
        ("hash", "canonical", MESIState.SHARED, "other-bytes", False, None),
        ("denied", "canonical", MESIState.INVALID, "canonical", True, None),
    ):
        path = _u3a_strict_path(name) if strict else _u3a_warn_path(name)
        sid, _agent, artifact_id = _u3a_seed(
            server, path, recorded_hash=(_hash(recorded) if recorded else ""),
            state=state, version=3, label=f"published-{name}",
        )
        version, generation = _u4_captured(server, artifact_id)
        status, body = client.post(_U4_ROUTE, _u4_body(
            sid, path,
            version=version if sent_version is None else sent_version,
            generation=generation, content_hash=_hash(caller),
        ))
        assert status == 200
        assert body["verdict"] == "hold", f"{name} answered {body}"
        reasons.add(body["reason"])

    assert reasons <= HOLD_REASONS
    assert len(reasons) >= 4, f"only reached {reasons}; the legs are not separable"


# --- the wire carries no session identifier --------------------------------


def test_the_verdict_body_carries_no_session_identifier(served_decider) -> None:
    """The verdict answers about an artifact, not about who asked. Echoing the
    session id back would put a caller-supplied identifier into a body other
    tooling logs, for no branch any client takes."""
    server, client = served_decider
    sid, _agent_id, artifact_id = _u3a_seed(
        server, _U3A_WARN_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED, version=2,
    )
    version, generation = _u4_captured(server, artifact_id)

    _status, proceed = client.post(_U4_ROUTE, _u4_body(
        sid, _U3A_WARN_PATH, version=version, generation=generation,
        content_hash=_hash("canonical"),
    ))
    _status, held = client.post(_U4_ROUTE, _u4_body(
        sid, _U3A_WARN_PATH, version=version + 99, generation=generation,
        content_hash=_hash("canonical"),
    ))

    assert proceed == {"verdict": "proceed"}
    assert held["verdict"] == "hold"
    for body in (proceed, held):
        assert sid not in json.dumps(body)
        assert "session_id" not in body


# --- the route rides the one dispatcher seam -------------------------------


def test_missing_bearer_is_refused(coordinator) -> None:
    """No handler re-implements authentication: the route is registered in the
    single table, so the central Bearer check runs before it is reached."""
    bare = _Client("127.0.0.1", coordinator.port, "unused")
    status, body = bare.request(
        "POST", _U4_ROUTE, _u4_complete(_sid("noauth"), "plan.md"),
        headers_override={"Authorization": ""},
    )
    assert status == 401
    assert body == {"error": "missing or invalid bearer token"}


def test_wrong_bearer_is_refused(coordinator) -> None:
    wrong = _Client("127.0.0.1", coordinator.port, "not-the-secret")
    status, body = wrong.post(_U4_ROUTE, _u4_complete(_sid("badauth"), "plan.md"))
    assert status == 401
    assert body == {"error": "missing or invalid bearer token"}


def test_non_allowlisted_host_is_refused(client: _Client) -> None:
    status, body = client.post(
        _U4_ROUTE, _u4_complete(_sid("badhost"), "plan.md"),
        headers_override={"Host": "evil.example.com"},
    )
    assert status == 403
    assert body == {"error": "host header not allowlisted"}


# --- the two counters ------------------------------------------------------


def test_request_counter_counts_every_attempt_including_the_malformed(
    served_decider,
) -> None:
    """The per-endpoint counter is bumped by the dispatcher BEFORE the handler
    runs, so it counts attempts rather than successes. Registering the route in
    the name map without also initialising the counter leaves the increment a
    silent no-op — the name lookup fails closed — and the route becomes
    invisible on /status while looking wired up in the source."""
    server, client = served_decider
    sid, _agent_id, artifact_id = _u3a_seed(
        server, _U3A_WARN_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED, version=2,
    )
    version, generation = _u4_captured(server, artifact_id)
    good = _u4_body(sid, _U3A_WARN_PATH, version=version,
                    generation=generation, content_hash=_hash("canonical"))
    malformed = dict(good)
    del malformed["content_hash"]

    assert server.endpoint_counters_snapshot()["effect_fence_total"] == 0
    client.post(_U4_ROUTE, good)
    client.post(_U4_ROUTE, malformed)

    _status, metrics = client.request("GET", "/status?detail=metrics")
    assert metrics["endpoint_counters"]["effect_fence_total"] == 2


def test_hold_counter_moves_on_a_hold_and_stands_still_on_a_proceed(
    served_decider,
) -> None:
    """The hold counter is the operator's view of how often the fence actually
    stopped something. A counter that also ticked on a proceed would report a
    healthy workspace and a wedged one identically."""
    server, client = served_decider
    sid, _agent_id, artifact_id = _u3a_seed(
        server, _U3A_WARN_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED, version=2,
    )
    version, generation = _u4_captured(server, artifact_id)

    def holds() -> int:
        _s, metrics = client.request("GET", "/status?detail=metrics")
        return metrics["effect_fence_holds_total"]

    assert holds() == 0

    _s, proceed = client.post(_U4_ROUTE, _u4_body(
        sid, _U3A_WARN_PATH, version=version, generation=generation,
        content_hash=_hash("canonical"),
    ))
    assert proceed == {"verdict": "proceed"}
    assert holds() == 0, "a proceed moved the hold counter"

    _s, held = client.post(_U4_ROUTE, _u4_body(
        sid, _U3A_WARN_PATH, version=version + 1, generation=generation,
        content_hash=_hash("canonical"),
    ))
    assert held["verdict"] == "hold"
    assert holds() == 1

    # A malformed request is not a hold: it never reached a verdict.
    malformed = _u4_body(sid, _U3A_WARN_PATH, version=version,
                         generation=generation, content_hash=_hash("canonical"))
    del malformed["expected_generation"]
    client.post(_U4_ROUTE, malformed)
    assert holds() == 1, "a 400 was counted as a hold"


@pytest.mark.parametrize("late_verdict", ["hold", "proceed"])
def test_a_timed_out_fence_counts_a_hold_only_when_its_late_body_reaches_one(
    served_decider, monkeypatch: pytest.MonkeyPatch, late_verdict: str,
) -> None:
    """#224: the hold counter counts verdicts the handler REACHED. A fence
    answered on its watchdog sends the degraded hold, which
    ``watchdog_timeouts_total`` counts, so at that moment the hold counter has
    not moved. The abandoned body keeps running: a hold it then reaches is
    counted, together with the late completion, and a proceed is not. Fails if
    the degraded answer is counted as a hold -- a coordinator that is merely
    slow would read on ``/status`` as a workspace full of conflicts."""
    import ccs.adapters.claude_code.coordinator_server as mod

    server, client = served_decider
    sid, _agent_id, artifact_id = _u3a_seed(
        server, _U3A_WARN_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED, version=2,
    )
    version, generation = _u4_captured(server, artifact_id)
    sent_version = version if late_verdict == "proceed" else version + 1
    delayed = _DelayedCall(monkeypatch, mod, "_effect_fence_comparands", lambda *a, **kw: True)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    holds_before = server.counters_snapshot()["effect_fence_holds_total"]
    timeouts_before = server._watchdog_timeouts_total
    aborts_before = server._watchdog_late_aborts_total
    completions_before = server._watchdog_late_completion_total
    try:
        answer = client.post(_U4_ROUTE, _u4_body(
            sid, _U3A_WARN_PATH, version=sent_version, generation=generation,
            content_hash=_hash("canonical"),
        ))
        holds_at_answer = server.counters_snapshot()["effect_fence_holds_total"]
    finally:
        delayed.release()
    _await_abandoned_body_settled(
        server, aborts_before=aborts_before, completions_before=completions_before)

    assert delayed.entered.is_set(), "the fence body never started"
    assert answer == (200, mod._EFFECT_FENCE_DEGRADED_RESPONSE)
    assert holds_at_answer == holds_before, (
        "the degraded hold was counted as a verdict the handler reached")
    assert server._watchdog_timeouts_total == timeouts_before + 1
    assert server._watchdog_late_completion_total == completions_before + 1
    late_holds = 1 if late_verdict == "hold" else 0
    assert server.counters_snapshot()["effect_fence_holds_total"] == holds_before + late_holds


# --- R7: the call mutates nothing -----------------------------------------


def _u4_observable(
    server: CoordinatorHTTPServer,
    agent_id: uuid.UUID,
    artifact_id: uuid.UUID,
    session_id: str,
) -> dict:
    """Everything ``_handle_pre_read`` moves around this same decision, read
    through NON-destructive accessors only, MINUS this route's own two
    counters.

    Those two are the documented exception and nothing else is: R7 forbids a
    record that changes a LATER ANSWER, and an advisory count changes none.
    Dropping them by name (rather than comparing whole snapshots loosely) keeps
    every OTHER counter — the stale-warning pair, the strict-denial total, the
    route-around total — inside the guard.
    """
    observable = _u3a_observable(server, agent_id, artifact_id)
    counters = dict(observable["counters"])
    endpoint = dict(counters["endpoint_counters"])
    endpoint.pop("effect_fence_total", None)
    counters["endpoint_counters"] = endpoint
    counters.pop("effect_fence_holds_total", None)
    observable["counters"] = counters
    # The pre-read path registers the session BEFORE its work body, and
    # session-start reads this map to decide whether a session was ever seen.
    observable["agent_names"] = sorted(str(a) for a, _ in server.agent_names_snapshot())
    # The untracked fast path CONSUMES the pending re-grounding flag.
    observable["compact_pending"] = server.has_compact_pending(session_id)
    return observable


def _u4_seed_every_dimension(
    server: CoordinatorHTTPServer, client: _Client, agent_id: uuid.UUID,
    artifact_id: uuid.UUID, session_id: str, path: str,
) -> None:
    """Put a NON-DEFAULT value in every dimension before the before/after
    snapshot. An assertion that ``None`` stayed ``None`` proves much less than
    one that 41 stayed 41 — and a zero counter that stayed zero cannot tell a
    route that never increments from one whose increment did not run."""
    server.registry.record_heartbeat(agent_id, 41)
    server.registry.record_preemption_notice(
        victim_agent_id=agent_id, artifact_id=artifact_id,
        preempter_agent_id=server.register_session(_sid("u4-preempter")),
        preempted_at_unix_ts=1234.0,
    )
    server.mark_compact_pending(session_id)
    server.mark_stale_warned(agent_id, artifact_id)
    server.record_strict_deny(session_id, path)
    for _ in range(3):
        server.increment_stale_warning_emitted()
    for _ in range(2):
        server.increment_strict_mode_denial()
    server.increment_strict_mode_routed_around_via_bash()
    # A REAL strict deny, so audit.log exists with a non-zero size before the
    # comparison: "no audit row appeared" is a much weaker claim against a
    # file that does not exist yet than against one that does.
    deny_sid, _deny_agent, _deny_artifact = _u3a_seed(
        server, _u3a_strict_path("u4-audit-seed"), recorded_hash=_hash("canonical"),
        state=MESIState.INVALID, version=2, label="u4-audit-seed",
    )
    status, _ = client.post("/hooks/pre-read", {
        "session_id": deny_sid, "path": _u3a_strict_path("u4-audit-seed"),
        "content_hash": _hash("canonical"),
    })
    assert status == 200


@pytest.mark.parametrize("arm,sent_version_delta,expect", [
    ("proceed", 0, "proceed"),
    ("hold", 1, "hold"),
])
def test_the_fence_call_mutates_nothing(
    served_decider, arm: str, sent_version_delta: int, expect: str,
) -> None:
    """R7, asserted as a before/after rather than read off the source.

    The pre-read path mutates far more than it looks like: it registers the
    session before the work body, records a heartbeat as its first statement
    (the sweep reclaims grants on heartbeat staleness), re-grants SHARED on the
    stale arm, marks the pair stale-warned, pops notices, fires five mutations
    on a strict deny — one of which makes a later command increment a
    route-around counter and writes an audit row — and consumes the pending
    re-grounding flag on its untracked fast path.

    A verdict that did ANY of it would turn a level-triggered hold into an
    edge-triggered one: the next bare re-check would take the healed branch and
    admit the effect whose grant a peer already revoked. This project has
    recorded three prior instances of a read healing what it checks; this is
    the guard that keeps the fence from being the fourth. Both arms are
    checked, because a proceed and a hold leave through different branches.
    """
    server, client = served_decider
    sid, agent_id, artifact_id = _u3a_seed(
        server, _U3A_WARN_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED, version=2,
    )
    version, generation = _u4_captured(server, artifact_id)
    _u4_seed_every_dimension(server, client, agent_id, artifact_id, sid, _U3A_WARN_PATH)
    # A credentialed fence call (the route is require-class): claimed BEFORE the
    # snapshot, so neither the claim nor an uncredentialed-request count is
    # charged to the call under test — the guard stays over every other counter.
    status, minted = client.post(
        "/principal/claim", {"session_id": sid, "mint_nonce": uuid.uuid4().hex})
    assert status == 200 and minted["ok"] is True, minted

    before = _u4_observable(server, agent_id, artifact_id, sid)
    # Controls for the seeding: a guard whose dimensions are all at their
    # defaults is a guard that cannot fail.
    assert before["heartbeat"] == 41
    assert before["notice"] is not None
    assert before["compact_pending"] is True
    assert before["stale_warned"]
    assert before["strict_denies"]
    assert before["counters"]["strict_mode_denials_total"] > 0
    assert before["counters"]["stale_warning_emitted_total"] > 0
    assert before["counters"]["strict_mode_routed_around_via_bash_total"] > 0
    assert before["audit_logs"] and all(size > 0 for _name, size in before["audit_logs"])

    status, body = client.post(_U4_ROUTE, _u4_body(
        sid, _U3A_WARN_PATH, version=version + sent_version_delta,
        generation=generation, content_hash=_hash("canonical"),
    ), principal=minted["principal"])

    assert status == 200
    assert body["verdict"] == expect, f"the {arm} arm did not take its branch"
    assert _u4_observable(server, agent_id, artifact_id, sid) == before


def test_a_fence_call_with_effect_record_fields_stores_no_effect_record(served_decider) -> None:
    """Permanent: the fence is a pre-fire verdict and records nothing about the
    effect or its outcome. A proceed request that also carries the fields an
    effect-outcome record is keyed and checked by still answers the verdict
    alone, and the coordinator stores no record; an outcome is recorded only
    through the record's own verbs."""
    server, client = served_decider
    sid, _agent_id, artifact_id = _u3a_seed(
        server, _U3A_WARN_PATH, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED, version=2,
    )
    version, generation = _u4_captured(server, artifact_id)
    status, minted = client.post(
        "/principal/claim", {"session_id": sid, "mint_nonce": uuid.uuid4().hex})
    assert status == 200 and minted["ok"] is True, minted
    body = _u4_body(
        sid, _U3A_WARN_PATH, version=version, generation=generation,
        content_hash=_hash("canonical"),
    )
    body.update(idempotency_key="charge-order-17", payload_digest=_hash("charge order 17: 12 EUR"))

    status, answer = client.post(_U4_ROUTE, body, principal=minted["principal"])

    assert (status, answer) == (200, {"verdict": "proceed"})
    assert _effect_row_count(server.registry) == 0


# ----------------------------------------------------------------------
# U6 — the PUBLISHED contract for the verdict route
#
# The goal these guard is derivability: a client written from the published
# documentation alone, without reading this repository's source, reaches the
# same verdict. Four claims carry that, and each is one a reader ACTS on:
#
#   * the reason vocabulary is wire-stable — added to, never renamed;
#   * each reason names WHO establishes it and has its OWN recovery, including
#     both senses of the vanished-input case, under the identifier it holds by;
#   * the content hash is defined, because the server validates only its SHAPE
#     and a client that picks the other plausible convention holds forever
#     wearing the same reason a genuine conflict would;
#   * every answer that is not a recognised verdict is a hold on the client's
#     side — which is the whole of the story for a coordinator that answers 404.
#
# Every search runs over WHITESPACE-NORMALIZED text. The guide wraps its prose,
# so a line-wise search for any of these sentences would report clean while the
# sentence sat there mangled or half-deleted.
# ----------------------------------------------------------------------

_REPO_ROOT = Path(__file__).resolve().parents[1]
_GUIDE_PATH = _REPO_ROOT / "docs" / "guide.md"


def _normalized(text: str) -> str:
    """Collapse every run of whitespace, so a wrapped sentence still matches."""
    return " ".join(text.split())


# Each phrase is ONE contiguous fragment carrying a whole claim: a pin split
# across two sentences would still pass with half the claim deleted.
_CONTRACT_STATEMENTS: tuple[tuple[str, str], ...] = (
    (
        "the reason vocabulary is add-only, never renamed",
        "Reasons may be added; an existing one is never renamed or repurposed.",
    ),
    (
        "an unrecognised reason is still a hold",
        "treat a `hold` whose `reason` you do not recognise as a hold",
    ),
    (
        "each reason names its establisher and its own recovery",
        "Each reason names who established it — the **coordinator**, from state only it "
        "can see, or the **caller**, from state only *it* can see — and each has its own "
        "recovery.",
    ),
    (
        "the vanished input is established from BOTH sides",
        "**`input_vanished` has two establishers, and both are in the contract.**",
    ),
    (
        "the coordinator's sense of the vanished input",
        "**The coordinator** answers `input_vanished` over the wire when it holds no "
        "record of the artifact",
    ),
    (
        "the caller's sense of the vanished input, under the same identifier",
        "**The caller** establishes it itself when its own input no longer exists. The "
        "coordinator cannot see your workspace, so it will never report this for you; "
        "detect it and treat it as a hold under this same identifier.",
    ),
    (
        "the content hash is defined over exact bytes, unnormalized",
        "`content_hash` is a lowercase sha-256 hex digest over the exact bytes the caller "
        "holds, with no normalization",
    ),
    (
        "the wrong hash convention is a silent permanent hold",
        "it simply never matches what the coordinator recorded, and every call it makes "
        "holds wearing the same reason a genuine conflict would",
    ),
    (
        "anything that is not a verdict is a hold",
        "every one of these is a hold and the effect does not fire: a connection failure "
        "or a timeout; any status other than `200`; a `200` body with no `verdict`; a "
        "`verdict` you do not recognise; and a `404`",
    ),
    (
        "the sibling coordinator answers 404 for this route",
        "the sibling Node coordinator backend does not implement `/hooks/effect-fence`",
    ),
    (
        "an HTTP client captures the comparands through pre-read",
        "add `\"want_owner_generation\": true` to a `POST /hooks/pre-read` for the file",
    ),
    (
        "where the comparands sit in a stale-read answer",
        "`summary.current_version` and `owner_generation`",
    ),
    (
        "an HTTP client hashes the file again before the fence call and does not fire on a mismatch",
        "Hash the file just before the call and compare that hash with the hash of the bytes you "
        "decided from. If they differ, the file changed after your read: do not fire, read it "
        "again and re-decide.",
    ),
    (
        "the second hash does not replace the hash the decision was made from",
        "Keep the hash of the bytes you decided from as `content_hash`, not the new one.",
    ),
    (
        "a read does not record a missing content claim",
        "A later read does not record a claim, even one that sends the hash",
    ),
    (
        "the first touches that leave a file with no content claim",
        "by a pre-read with no hash, by a Bash command that reads it in a Claude Code "
        "session, by an edit before the file's first commit, or by a `/session/begin` "
        "read set that names it",
    ),
    (
        "a degraded capture is retried, not read as no record",
        "| `\"degraded\": true` | none: the check did not run; capture nothing and send the "
        "pre-read again | none |",
    ),
    (
        "a strict deny is told apart from a stale warning by its permission decision",
        "`hookSpecificOutput.permissionDecision` is `\"deny\"`",
    ),
    (
        "a strict deny is recovered under a new identity",
        "capture again under a new `agent_id` with the same `session_id`",
    ),
    (
        "the content-claim recovery is a commit, which moves the version",
        "a commit through the coordinator records one, and it moves the version",
    ),
    (
        "the hold-reason row: a re-read does not clear content_claim_absent, a commit "
        "does and forces a fresh capture",
        "Once a file has no claim, a re-read does not add one. A commit through the "
        "coordinator does (`/hooks/pre-edit`, then `/hooks/post-edit` with the bytes' "
        "hash), but it moves the version: capture the comparands again before you re-gate",
    ),
)


@pytest.mark.parametrize(
    "claim,phrase", _CONTRACT_STATEMENTS, ids=[name for name, _ in _CONTRACT_STATEMENTS]
)
def test_guide_publishes_the_fence_contract(claim: str, phrase: str) -> None:
    """Each claim a client is built from survives in the published guide."""
    guide = _normalized(_GUIDE_PATH.read_text(encoding="utf-8"))
    assert _normalized(phrase) in guide, f"the guide no longer states: {claim}"


def _documented_hold_reasons() -> frozenset[str]:
    """The reasons the guide's published table lists, parsed from the prose.

    Parsed rather than hand-listed so the test reads what a client implementer
    reads. A section that loses its table, or a table whose first column stops
    being the reason, yields an empty set — which fails the comparison below
    rather than passing vacuously.
    """
    guide = _GUIDE_PATH.read_text(encoding="utf-8")
    heading = "### Hold reasons — the published vocabulary"
    assert heading in guide, "the published reason vocabulary has no section"
    section = guide.split(heading, 1)[1].split("\n### ", 1)[0]
    reasons: set[str] = set()
    in_body = False
    for line in section.splitlines():
        if line.startswith("|---"):
            # Everything above the rule is the header, whose first cell is the
            # column name, not a reason.
            in_body = True
        elif in_body and line.startswith("| `"):
            reasons.add(line.split("|")[1].strip().strip("`"))
        elif in_body and not line.startswith("|"):
            break
    return frozenset(reasons)


def test_documented_reasons_are_exactly_the_published_set() -> None:
    """The guide's table and ``HOLD_REASONS`` are the SAME set.

    One side is DERIVED from the code (``HOLD_REASONS`` itself, imported at the
    top of this module) and the other is parsed out of the published prose, so
    neither is hand-typed here. That direction is deliberate and is the
    opposite of this suite's frozen name-set guards: those pin a protocol
    surface against its own source, where a derived expectation would move its
    own goalposts. This test is a DRIFT check between two artifacts that must
    agree — a reason added to the code and not to the guide leaves a client
    branching on a word nothing documents, and a reason documented but never
    published leaves one branching on a word that never arrives.
    """
    documented = _documented_hold_reasons()
    assert documented == HOLD_REASONS, (
        "the guide's hold-reason table and the published HOLD_REASONS set have "
        f"drifted; documented-only={sorted(documented - HOLD_REASONS)}, "
        f"published-only={sorted(HOLD_REASONS - documented)}"
    )


def test_tool_tables_name_the_http_fence() -> None:
    """The published tool table does not leave the fence looking tool-only.

    The MCP tool table is where a reader decides what surfaces exist. While it
    listed ``swg_gate`` and nothing else, the reasonable conclusion was that an
    agent needs MCP (or Python) to reach a fence verdict at all — which is
    exactly the reader this route exists for. The guide carries the one tool
    table; the README is a short front page that links to it.
    """
    for doc in (_GUIDE_PATH,):
        rows = [
            line for line in doc.read_text(encoding="utf-8").splitlines()
            if line.startswith("| `")
        ]
        # Control: the table this is about is still there to be read.
        assert any(row.startswith("| `swg_gate`") for row in rows), (
            f"{doc.name} no longer carries the tool table this guard is about"
        )
        assert any(row.startswith("| `POST /hooks/effect-fence`") for row in rows), (
            f"{doc.name} lists the fence tool without its HTTP sibling"
        )


def _captured_over_http(answer: dict) -> tuple[int, int]:
    """The comparand pair as the guide tells an HTTP client to read it from a
    pre-read answer: top-level ``version`` on a fresh answer,
    ``summary.current_version`` on a stale-read warning, and
    ``owner_generation`` at the top level of both."""
    version = answer["version"] if answer["status"] == "fresh" else answer["summary"]["current_version"]
    return version, answer["owner_generation"]


def test_the_documented_http_capture_recipe_reaches_proceed(coordinator, client: _Client) -> None:
    """#224: a client built from the guide alone reaches ``proceed``. It
    captures through ``/hooks/pre-read`` with ``want_owner_generation`` and its
    content hash, reads the pair where the guide says each answer carries it,
    and fences with that pair, the same session and the same hash -- on a
    first read's fresh answer, and on the stale-read warning a peer's commit
    leaves behind."""
    reader, writer = str(uuid.uuid4()), str(uuid.uuid4())

    def capture_then_fence(content_hash: str) -> tuple[str, dict]:
        status, answer = client.post("/hooks/pre-read", {
            "session_id": reader, "path": "plan.md", "content_hash": content_hash,
            "want_owner_generation": True,
        })
        assert status == 200, answer
        version, generation = _captured_over_http(answer)
        return answer["status"], client.post(_U4_ROUTE, _u4_body(
            reader, "plan.md", version=version, generation=generation, content_hash=content_hash,
        ))[1]

    assert capture_then_fence(_hash("v1")) == ("fresh", {"verdict": "proceed"})
    assert client.post("/hooks/pre-edit", {"session_id": writer, "path": "plan.md"})[1].get("ok") is True
    assert client.post("/hooks/post-edit", {
        "session_id": writer, "path": "plan.md", "content_hash": _hash("v2"), "success": True,
    })[1].get("ok") is True
    assert capture_then_fence(_hash("v2")) == ("stale", {"verdict": "proceed"})


def _commit_over_http(client: _Client, session_id: str, path: str, content_hash: str) -> None:
    """Commit ``path`` through the coordinator: a write claim, then the commit."""
    assert client.post("/hooks/pre-edit", {"session_id": session_id, "path": path})[1].get("ok") is True
    assert client.post("/hooks/post-edit", {
        "session_id": session_id, "path": path, "content_hash": content_hash, "success": True,
    })[1].get("ok") is True


def test_the_http_fence_does_not_see_a_change_made_outside_the_coordinator_after_the_capture(
    coordinator, client: _Client,
) -> None:
    """Why the guide tells an HTTP client to hash the file again just before
    the call. The route never reads the file. After a change made outside the
    coordinator, the hash the reader decided from still matches the
    coordinator's record and the fence answers proceed. Only the client's own
    second hash of the file shows the change. Fails if the route starts
    holding on the file's bytes, which would make the guide wrong the other
    way."""
    reader = str(uuid.uuid4())
    plan = coordinator.coordinator_root / "plan.md"
    plan.write_bytes(b"v1\n")
    decided_from = hashlib.sha256(plan.read_bytes()).hexdigest()
    status, answer = client.post("/hooks/pre-read", {
        "session_id": reader, "path": "plan.md", "content_hash": decided_from,
        "want_owner_generation": True,
    })
    assert status == 200 and answer["status"] == "fresh", answer
    version, generation = _captured_over_http(answer)

    plan.write_bytes(b"edited outside the coordinator\n")

    fence = _u4_body(reader, "plan.md", version=version, generation=generation,
                     content_hash=decided_from)
    assert client.post(_U4_ROUTE, fence) == (200, {"verdict": "proceed"})
    assert hashlib.sha256(plan.read_bytes()).hexdigest() != decided_from


def test_the_http_fence_holds_on_the_hash_decided_from_not_on_a_later_one(
    coordinator, client: _Client,
) -> None:
    """Why the guide tells an HTTP client to keep the hash of the bytes it
    decided from as content_hash. A reader that reads between a peer's commit
    and that commit's disk write decides from the old bytes, and its capture
    is a stale-read warning whose pair names the peer's version. The fence
    holds on the old hash. A hash of the bytes that landed afterwards matches
    the coordinator's record and would answer proceed for a decision made from
    superseded bytes."""
    reader, writer = str(uuid.uuid4()), str(uuid.uuid4())
    assert client.post("/hooks/pre-read", {
        "session_id": writer, "path": "plan.md", "content_hash": _hash("v1"),
    })[0] == 200
    _commit_over_http(client, writer, "plan.md", _hash("v2"))

    status, answer = client.post("/hooks/pre-read", {
        "session_id": reader, "path": "plan.md", "content_hash": _hash("v1"),
        "want_owner_generation": True,
    })
    assert status == 200 and answer["status"] == "stale", answer
    assert answer["summary"]["hash_differs"] is True, answer
    version, generation = _captured_over_http(answer)

    def fence(content_hash: str) -> tuple[int, dict]:
        return client.post(_U4_ROUTE, _u4_body(
            reader, "plan.md", version=version, generation=generation, content_hash=content_hash,
        ))

    assert fence(_hash("v1")) == (200, {"verdict": "hold", "reason": "generation_unconfirmed"})
    assert fence(_hash("v2")) == (200, {"verdict": "proceed"})


def test_the_documented_capture_recovers_from_a_strict_deny_under_a_new_agent_id(
    strict_plan_coordinator, strict_plan_client: _Client,
) -> None:
    """#224: on a strict-mode file a peer's commit invalidates the reader, and
    every later pre-read under that identity is denied -- a deny never
    re-grants. The deny is the answer whose permissionDecision is "deny"; it
    also says "status": "stale" and carries a summary, but no
    owner_generation. As the guide says, a capture under a new agent_id with
    the same session_id (what CoherentVolume.reacquire() does) reaches
    proceed, fencing under that same agent_id. Fails if the denied identity
    can capture again, or if the new one cannot."""
    client = strict_plan_client
    reader, writer = str(uuid.uuid4()), str(uuid.uuid4())

    def capture(content_hash: str, agent_id: str | None = None) -> dict:
        request = {"session_id": reader, "path": "plan.md", "content_hash": content_hash,
                   "want_owner_generation": True}
        if agent_id is not None:
            request["agent_id"] = agent_id
        status, answer = client.post("/hooks/pre-read", request)
        assert status == 200, answer
        return answer

    first = capture(_hash("v1"))
    assert first["status"] == "fresh" and "owner_generation" in first, first
    _commit_over_http(client, writer, "plan.md", _hash("v2"))
    for _ in range(2):
        denied = capture(_hash("v2"))
        assert denied["hookSpecificOutput"]["permissionDecision"] == "deny", denied
        assert denied["status"] == "stale" and "owner_generation" not in denied, denied

    recaptured = capture(_hash("v2"), agent_id="reacquired-1")
    assert recaptured.get("hookSpecificOutput", {}).get("permissionDecision") != "deny", recaptured
    version, generation = _captured_over_http(recaptured)
    fence = {**_u4_body(reader, "plan.md", version=version, generation=generation,
                        content_hash=_hash("v2")), "agent_id": "reacquired-1"}
    assert client.post(_U4_ROUTE, fence) == (200, {"verdict": "proceed"})


_CLAIMLESS_FIRST_TOUCHES: dict[str, tuple[str, dict]] = {
    "pre-read-without-a-hash": ("/hooks/pre-read", {"path": "plan.md"}),
    "pre-bash-read": ("/hooks/pre-bash", {"command": "cat plan.md"}),
    "pre-edit-before-a-commit": ("/hooks/pre-edit", {"path": "plan.md"}),
    "session-begin-read-set": ("/session/begin", {"read_set": ["plan.md"]}),
}


@pytest.mark.parametrize("first_touch", sorted(_CLAIMLESS_FIRST_TOUCHES))
def test_a_file_first_registered_without_a_hash_holds_content_claim_absent_until_a_commit(
    coordinator, client: _Client, first_touch: str,
) -> None:
    """#224: the guide's content-claim recovery, driven over HTTP. A file first
    registered by any of the four claimless first touches holds the fence on
    content_claim_absent for a hashed capture, and a second hashed capture
    still holds -- a read never adds the claim. A commit through the
    coordinator records it: after one, a fresh capture reaches proceed, and
    the pair captured before the commit holds version_moved, because the
    commit moved the version. Fails if a read starts recording the claim, or
    a commit stops recording it, without the guide changing too."""
    route, request = _CLAIMLESS_FIRST_TOUCHES[first_touch]
    assert client.post(route, {"session_id": str(uuid.uuid4()), **request})[0] == 200
    assert coordinator.registry.lookup_artifact_id_by_name("plan.md") is not None, (
        "the first touch did not register the file")
    reader = str(uuid.uuid4())

    def capture_then_fence(content_hash: str) -> tuple[tuple[int, int], dict]:
        status, answer = client.post("/hooks/pre-read", {
            "session_id": reader, "path": "plan.md", "content_hash": content_hash,
            "want_owner_generation": True,
        })
        assert status == 200, answer
        pair = _captured_over_http(answer)
        return pair, client.post(_U4_ROUTE, _u4_body(
            reader, "plan.md", version=pair[0], generation=pair[1], content_hash=content_hash,
        ))[1]

    claimless = {"verdict": "hold", "reason": "content_claim_absent"}
    before_commit, verdict = capture_then_fence(_hash("v1"))
    assert verdict == claimless
    assert capture_then_fence(_hash("v1"))[1] == claimless, "a hashed re-read recorded the claim"

    _commit_over_http(client, str(uuid.uuid4()), "plan.md", _hash("v1"))
    stale_pair_fence = _u4_body(reader, "plan.md", version=before_commit[0],
                                generation=before_commit[1], content_hash=_hash("v1"))
    assert client.post(_U4_ROUTE, stale_pair_fence)[1] == {"verdict": "hold", "reason": "version_moved"}
    assert capture_then_fence(_hash("v1"))[1] == {"verdict": "proceed"}


@pytest.mark.parametrize("want_generation", [False, True], ids=["plain", "want-generation"])
def test_a_pre_read_whose_row_vanishes_mid_read_admits_with_no_version(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch, want_generation: bool,
) -> None:
    """#224: pre-read finds the artifact by name, then reads its version and
    generation as one pair. A row removed between the two leaves nothing to
    classify, and the answer is the admit an untracked path gets --
    ``{"status": "fresh"}`` with no version and no generation -- never the
    ``internal: AttributeError`` envelope the missing row's dereference
    produced. No shipped route deletes a row today; the registry's
    ``remove_artifact`` is called inside the window to stand in for one."""
    request = {"session_id": str(uuid.uuid4()), "path": "plan.md", "content_hash": _hash("v1")}
    assert client.post("/hooks/pre-read", request)[0] == 200
    registry = coordinator.registry
    real = registry.get_artifact_and_generation

    def removed_first(artifact_id: uuid.UUID):
        registry.remove_artifact(artifact_id)
        return real(artifact_id)

    monkeypatch.setattr(registry, "get_artifact_and_generation", removed_first)
    if want_generation:
        request = {**request, "want_owner_generation": True}
    assert client.post("/hooks/pre-read", request) == (200, {"status": "fresh"})


# ----------------------------------------------------------------------
# U3b — the pre-read handler ANSWERS FROM the verdict
#
# U3a extracted decide_tracked_read; U3b rewired _handle_pre_read's tracked
# branch to call it. The risk that rewiring carries is cosmetic
# de-duplication: a handler that calls the verdict and then quietly re-derives
# the same answer beside it would keep every response byte-identical and every
# existing assertion green, while leaving two copies of the safety rule to
# drift apart. These tests close that by DOCTORING the verdict and asserting
# the response follows it — a handler still computing its own gate answers the
# old way and fails here. Each doctored arm is paired with an un-doctored
# control, so a fixture that silently stopped reaching the arm cannot pass as a
# derivation proof.
# ----------------------------------------------------------------------

_U3B_TARGET = "ccs.adapters.claude_code.coordinator_server.decide_tracked_read"


def _u3b_doctor(monkeypatch, **changes) -> None:
    """Replace the verdict with the real one plus ``changes``.

    Wrapping rather than fabricating keeps every field the test does not name
    at its true value, so a response that moves can only have moved because of
    the field under test.
    """
    real = decide_tracked_read

    def fake(*args, **kwargs) -> TrackedReadDecision:
        return dataclasses.replace(real(*args, **kwargs), **changes)

    monkeypatch.setattr(_U3B_TARGET, fake)


def _u3b_seed_invalid(server, path: str, label: str):
    """A session a peer commit INVALIDated on a warn-mode path: the plain
    stale arm, which never denies on its own."""
    peer = server.register_session(_sid(f"u3b-peer-{label}"))
    return _u3a_seed(
        server, path, recorded_hash=_hash("canonical"), state=MESIState.INVALID,
        label=f"u3b-{label}", version=4, last_writer=peer,
    )


def _u3b_reset(server, artifact_id, agent_id, state) -> None:
    """Put the pair back in its seeded state so the doctored call sees exactly
    the input the control saw — the stale arm re-grants SHARED, so without this
    the second call would be measuring a different scenario."""
    server.registry.set_agent_state(
        artifact_id, agent_id, state,
        trigger="u3b-reset", tick=1, content_hash=_hash("canonical"),
    )


def _u3b_read(client: _Client, sid: str, path: str, caller_hash: str) -> dict:
    status, body = client.post("/hooks/pre-read", {
        "session_id": sid, "path": path, "content_hash": caller_hash,
    })
    # Every protocol outcome — fresh, stale and deny alike — is an HTTP 200
    # here; a non-200 would mean the hook client degraded and the assertion
    # below would be about a fault, not a verdict.
    assert status == 200, body
    return body


def _u3b_decision_kind(body: dict) -> str:
    hook = body.get("hookSpecificOutput") or {}
    if hook.get("permissionDecision") == "deny":
        return "denied"
    return body.get("status", "?")


def test_pre_read_deny_follows_the_verdict_not_a_second_gate(
    served_decider, monkeypatch
) -> None:
    """The strict-deny GATE lives in the verdict; only the EMISSION is the
    handler's. Doctoring a warn-mode stale into ``denied`` must turn the
    response into the byte-stable deny and bump ``strict_mode_denials_total``.

    A handler that kept its own ``is_strict_mode(...) and (INVALID or ...)``
    test alongside the call would answer ``stale`` here and the two copies
    could then drift — which is the failure this unit exists to make
    impossible.
    """
    server, client = served_decider
    path = _u3a_warn_path("derive-deny")
    sid, agent_id, artifact_id = _u3b_seed_invalid(server, path, "derive-deny")

    control = _u3b_read(client, sid, path, _hash("canonical"))
    assert _u3b_decision_kind(control) == "stale", (
        "control: a warn-mode INVALID session must reach the stale arm, or the "
        "doctored call below proves nothing"
    )

    _u3b_reset(server, artifact_id, agent_id, MESIState.INVALID)
    before = server.counters_snapshot()["strict_mode_denials_total"]
    _u3b_doctor(monkeypatch, outcome="denied")
    doctored = _u3b_read(client, sid, path, _hash("canonical"))

    assert _u3b_decision_kind(doctored) == "denied"
    assert server.counters_snapshot()["strict_mode_denials_total"] == before + 1


def test_pre_read_arm_selection_follows_the_verdict(
    served_decider, monkeypatch
) -> None:
    """Which ARM runs — fresh payload or stale envelope — is
    ``holds_valid_grant``, not a second reading of the MESI state.

    The session below really does hold SHARED throughout; only the verdict
    says otherwise. If the handler still branched on ``agent_state`` it would
    answer fresh and this would fail.
    """
    server, client = served_decider
    path = _u3a_warn_path("derive-arm")
    peer = server.register_session(_sid("u3b-peer-derive-arm"))
    sid, agent_id, artifact_id = _u3a_seed(
        server, path, recorded_hash=_hash("canonical"), state=MESIState.SHARED,
        label="u3b-derive-arm", version=4, last_writer=peer,
    )

    control = _u3b_read(client, sid, path, _hash("canonical"))
    assert _u3b_decision_kind(control) == "fresh", "control: this is the fresh arm"

    _u3b_doctor(monkeypatch, holds_valid_grant=False, outcome="stale",
                prior_version_seen=3)
    doctored = _u3b_read(client, sid, path, _hash("canonical"))

    assert _u3b_decision_kind(doctored) == "stale"
    assert doctored["summary"]["prior_version_seen_by_session"] == 3, (
        "the summary's prior version is the verdict's arm-resolved value, not "
        "a second `artifact.version - 1` computed in the handler"
    )
    assert server.registry.get_agent_state(artifact_id, agent_id) == MESIState.SHARED


def test_fresh_arm_reads_only_the_fresh_hash_predicate(
    served_decider, monkeypatch
) -> None:
    """The two hash predicates are NOT one predicate, and the fresh arm must
    read its own.

    ``stale_hash_differs`` keeps the no-claim recorded hashes IN (the
    launch-gate denies reach their answer through the stale arm); the fresh arm
    excludes them, because a still-SHARED holder must never be denied against
    content the coordinator never claimed. A handler that folded them would
    surface ``hash_differs`` and bump the mismatch counter here — on a read
    whose hash MATCHES.
    """
    server, client = served_decider
    path = _u3a_warn_path("derive-fresh-pred")
    peer = server.register_session(_sid("u3b-peer-fresh-pred"))
    sid, _agent_id, _artifact_id = _u3a_seed(
        server, path, recorded_hash=_hash("canonical"), state=MESIState.SHARED,
        label="u3b-fresh-pred", version=2, last_writer=peer,
    )

    before = server.counters_snapshot()["fresh_shared_hash_mismatch_total"]
    _u3b_doctor(monkeypatch, fresh_hash_differs=False, stale_hash_differs=True)
    body = _u3b_read(client, sid, path, _hash("canonical"))

    assert body == {"status": "fresh", "version": 2}, (
        "the fresh payload read the STALE arm's predicate"
    )
    assert server.counters_snapshot()["fresh_shared_hash_mismatch_total"] == before

    # Control for the assertion above: the fresh arm DOES follow its own
    # predicate, so the silence just asserted is about which field was read and
    # not about a branch that never fires.
    _u3b_doctor(monkeypatch, fresh_hash_differs=True, stale_hash_differs=False)
    body = _u3b_read(client, sid, path, _hash("canonical"))

    # #278: a mismatch the fresh arm reports also carries the out-of-band
    # notice as context; the payload keys are what this test is about.
    assert {key: body[key] for key in body if key != "hookSpecificOutput"} == {
        "status": "fresh", "version": 2, "hash_differs": True,
    }
    assert "permissionDecision" not in body["hookSpecificOutput"]
    assert server.counters_snapshot()["fresh_shared_hash_mismatch_total"] == before + 1


def test_stale_arm_reads_only_the_stale_hash_predicate(
    served_decider, monkeypatch
) -> None:
    """The mirror of the test above: the stale summary's ``hash_differs`` is
    ``stale_hash_differs``. Folding the two here would flip the no-prior-grant
    deny gate, which is defined against exactly this field."""
    server, client = served_decider
    path = _u3a_warn_path("derive-stale-pred")
    sid, agent_id, artifact_id = _u3b_seed_invalid(server, path, "stale-pred")

    _u3b_doctor(monkeypatch, fresh_hash_differs=True, stale_hash_differs=False)
    body = _u3b_read(client, sid, path, _hash("canonical"))
    assert _u3b_decision_kind(body) == "stale"
    assert body["summary"]["hash_differs"] is False, (
        "the stale summary read the FRESH arm's predicate"
    )

    _u3b_reset(server, artifact_id, agent_id, MESIState.INVALID)
    _u3b_doctor(monkeypatch, fresh_hash_differs=False, stale_hash_differs=True)
    body = _u3b_read(client, sid, path, _hash("canonical"))
    assert body["summary"]["hash_differs"] is True


def test_the_verdict_runs_once_per_tracked_pre_read_on_the_handlers_clock(
    served_decider, monkeypatch
) -> None:
    """One classification per request, on the handler's single clock read.

    Two calls would mean two snapshots of a moving registry backing one
    response; a clock read taken INSIDE the verdict would let the lag gate and
    the deny summary's timestamps disagree within a single deny (KTD-P). The
    untracked and first-observation arms are asserted NOT to reach the verdict
    at all — each reaches its answer BY mutating, so neither has a
    side-effect-free form for it to classify.
    """
    server, client = served_decider
    calls: list[dict] = []
    real = decide_tracked_read

    def spy(*args, **kwargs) -> TrackedReadDecision:
        calls.append(kwargs)
        return real(*args, **kwargs)

    monkeypatch.setattr(_U3B_TARGET, spy)

    untracked_sid = _sid("u3b-untracked")
    assert not server.policy.is_tracked("vendor/blob.bin")
    client.post("/hooks/pre-read", {
        "session_id": untracked_sid, "path": "vendor/blob.bin",
        "content_hash": _hash("x"),
    })
    assert calls == [], "the untracked fast path classified through the verdict"

    first_obs_sid = _sid("u3b-first-obs")
    client.post("/hooks/pre-read", {
        "session_id": first_obs_sid, "path": _u3a_warn_path("derive-first-obs"),
        "content_hash": _hash("seed"),
    })
    assert calls == [], "first observation classified through the verdict"

    path = _u3a_warn_path("derive-clock")
    sid, _agent_id, _artifact_id = _u3b_seed_invalid(server, path, "clock")
    wall_before = time.time()
    _u3b_read(client, sid, path, _hash("canonical"))
    wall_after = time.time()

    assert len(calls) == 1, "the tracked branch classified more than once"
    now_unix = calls[0]["now_unix"]
    # A real clock read, bracketed by the request — not 0, not None, and not a
    # constant a later refactor could freeze without anyone noticing.
    assert wall_before <= now_unix <= wall_after


@pytest.mark.parametrize(
    "bad_agent_id",
    ["has a space", "way-too-long" * 12, 42, ["a"], {"a": 1}, True],
)
def test_fence_refuses_a_malformed_agent_id_instead_of_answering_as_the_parent(
    served_decider, bad_agent_id
) -> None:
    """A present-but-malformed subagent id must be a 400, never a verdict.

    ``read_subagent_id`` resolves an out-of-shape value to ``None`` -- the
    PARENT identity. On a read path that only changes attribution prose, which
    is why the session-stop guard's comment scopes the allowance to read paths.
    Here it changes WHOSE grant the verdict is about, and grant standing is the
    one leg computed per agent: a subagent whose grant a peer preempted would
    be answered about a parent that still holds SHARED, and told to PROCEED.
    That is the fail-open this route exists to close, reached through an
    identity field rather than a comparand.
    """
    server, client = served_decider
    path = _u3a_warn_path("malformed-agent")
    sid, _agent_id, artifact_id = _u3a_seed(
        server, path, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED, version=2, label="malformed-agent-seed",
    )
    version, generation = _u4_captured(server, artifact_id)
    body = _u4_body(sid, path, version=version, generation=generation,
                    content_hash=_hash("canonical"))
    body["agent_id"] = bad_agent_id

    status, payload = client.post(_U4_ROUTE, body)

    assert status == 400, f"malformed agent_id answered {status}, not a client error"
    assert "agent_id" in payload["error"], payload
    assert "verdict" not in payload, "a malformed identity produced a verdict"


def test_fence_still_answers_for_an_absent_or_well_formed_agent_id(
    served_decider,
) -> None:
    """The control for the refusal above. Rejecting a MALFORMED id must not
    reject an ABSENT one -- omitting the field is the legitimate parent call
    and every hook route accepts it -- nor a well-formed subagent id. Without
    this, the guard could be tightened into refusing every caller and the
    test above would still pass."""
    server, client = served_decider
    path = _u3a_warn_path("agent-id-controls")
    sid, _agent_id, artifact_id = _u3a_seed(
        server, path, recorded_hash=_hash("canonical"),
        state=MESIState.SHARED, version=2, label="agent-id-controls-seed",
    )
    version, generation = _u4_captured(server, artifact_id)
    base = _u4_body(sid, path, version=version, generation=generation,
                    content_hash=_hash("canonical"))

    absent_status, absent_payload = client.post(_U4_ROUTE, dict(base))
    assert absent_status == 200, absent_payload
    assert "verdict" in absent_payload

    scoped = dict(base)
    scoped["agent_id"] = "sub-agent_1"
    scoped_status, scoped_payload = client.post(_U4_ROUTE, scoped)
    assert scoped_status == 200, scoped_payload
    assert "verdict" in scoped_payload


# ======================================================================
# Hook responses name a peer by its agent id, not by its session id (R7)
# ======================================================================
#
# ``session_to_agent_id`` is a one-way uuid5 of the session id and the
# coordinator already publishes it on /status. The disclosure-bearing hook
# paths used to run that mapping BACKWARDS through the adapter's agent-name
# map -- ``_agent_id_to_session`` -- and render the recovered session id, so a
# response handed to one session republished a peer's session id (in full on
# the session-stop notice array, and as its 8-char prefix in prose). Naming
# the peer by the handle the coordinator already emits keeps attribution
# intact and stops re-deriving an identifier the response has no reason to
# carry. Nothing new is derived: the agent id is what the registry stores.


def test_session_stop_notice_names_the_preempting_agent_id(client: _Client) -> None:
    """The stop-drain notice array names the preempter by agent id.

    The whole response body is searched for the preempter's session id,
    because the notice carries a structured field AND prose and either would
    republish it.
    """
    x = _sid("R7-X")
    y = _sid("R7-Y")
    client.post("/hooks/pre-edit", {"session_id": x, "path": "plan.md"})
    client.post("/hooks/pre-edit", {"session_id": y, "path": "plan.md"})  # preempts X

    status, body = client.post("/hooks/session-stop", {"session_id": x})
    assert status == 200
    notices = body.get("notices")
    assert notices, f"the stop drain must surface X's pending notice; got {body!r}"

    y_agent = session_to_agent_id(y)
    notice = notices[0]
    assert notice["path"] == "plan.md"
    assert notice["preempter_agent_id"] == y_agent.hex, (
        f"the notice must name the preempting AGENT; got {notice!r}"
    )
    assert notice["preempter_agent_short"] == y_agent.hex[:8]

    serialized = json.dumps(body)
    assert y not in serialized, (
        f"the stop response still carries Y's session id verbatim: {serialized!r}"
    )
    assert y[:8] not in serialized, (
        f"the stop response still carries Y's session-id prefix: {serialized!r}"
    )
    # The notice is only worth anything if it still ATTRIBUTES: the agent id
    # has to be in the prose too, not merely in the structured field.
    assert y_agent.hex[:8] in body["hookSpecificOutput"]["additionalContext"]


def test_stale_summary_names_the_writing_agent_id(client: _Client) -> None:
    """``summary.last_writer_session_id`` carries the writer's agent id.

    End-to-end, because the value is produced by ``_last_writer_for`` reading
    the registry's ``last_writer_id`` -- which has always been an agent id.
    """
    a = _sid("R7-reader")
    b = _sid("R7-writer")
    client.post("/hooks/pre-read", {"session_id": a, "path": "plan.md",
                                    "content_hash": _hash("v1")})
    client.post("/hooks/pre-edit", {"session_id": b, "path": "plan.md"})
    client.post("/hooks/post-edit", {"session_id": b, "path": "plan.md",
                                     "content_hash": _hash("v2"), "success": True})

    status, body = client.post("/hooks/pre-read", {"session_id": a, "path": "plan.md",
                                                   "content_hash": _hash("v2")})
    assert status == 200
    assert body["status"] == "stale", body
    b_agent = session_to_agent_id(b)
    assert body["summary"]["last_writer_session_id"] == b_agent.hex

    serialized = json.dumps(body)
    assert b not in serialized, f"the stale response carries B's session id: {serialized!r}"
    assert b[:8] not in serialized, f"the stale response carries B's prefix: {serialized!r}"
    assert b_agent.hex[:8] in body["hookSpecificOutput"]["additionalContext"]


def test_edit_collision_names_the_holding_agent_id(client: _Client) -> None:
    """The pre-edit collision notice names the incumbent holder by agent id."""
    x = _sid("R7-holder")
    y = _sid("R7-challenger")
    client.post("/hooks/pre-edit", {"session_id": x, "path": "plan.md"})
    status, body = client.post("/hooks/pre-edit", {"session_id": y, "path": "plan.md"})
    assert status == 200
    assert body.get("collision") is True, body
    context = body["hookSpecificOutput"]["additionalContext"]
    assert f"({session_to_agent_id(x).hex[:8]})" in context, context
    assert x[:8] not in json.dumps(body)


def test_post_edit_preemption_reason_names_the_preempting_agent_id(
    client: _Client,
) -> None:
    """The ``commit_not_allowed`` reason names the preempter by agent id."""
    x = _sid("R7-loser")
    y = _sid("R7-winner")
    client.post("/hooks/pre-edit", {"session_id": x, "path": "plan.md"})
    client.post("/hooks/pre-edit", {"session_id": y, "path": "plan.md"})  # preempts X
    status, body = client.post("/hooks/post-edit", {
        "session_id": x, "path": "plan.md",
        "content_hash": _hash("v2"), "success": True,
    })
    assert status == 200
    assert body.get("ok") is False, body
    reason = body["reason"]
    assert f"preempted by agent {session_to_agent_id(y).hex[:8]}" in reason, reason
    assert y[:8] not in reason, reason


def test_the_reverse_session_lookup_is_gone() -> None:
    """``_agent_id_to_session`` is removed, not merely unused.

    Left in place it is an invitation: the next renderer that wants a
    human-ish label reaches for it and re-introduces exactly the mapping this
    unit removed. Its absence is the enforcement.
    """
    from ccs.adapters.claude_code import coordinator_server as cs

    assert not hasattr(cs, "_agent_id_to_session")


# ======================================================================
# A deny states what happened: a grant handover is not a write (R8)
# ======================================================================
#
# Cohexa-ai/agent-coherence#196: a peer's pre-edit invalidates a live holder
# WITHOUT committing anything. The holder's next read was denied with "was
# updated by session <unknown> at <t>" -- a write that never happened, at a
# timestamp when nothing was written. The renderers now branch on what the
# summary can actually support: a version that moved past the one this
# session last observed is a write; a version that did not is a grant that
# changed hands.


def _summary(**overrides: Any) -> dict:
    base = {
        "path": "docs/plan.md",
        "current_version": 2,
        "prior_version_seen_by_session": 1,
        "last_writer_session_id": "aaaaaaaa11114111811111111111aaaa",
        "last_writer_at_unix_ts": 1700000000.0,
        "warning_generated_at_unix_ts": 1700000001.0,
        "hash_differs": False,
    }
    base.update(overrides)
    return base


def test_summary_reports_a_write_only_when_the_version_moved() -> None:
    """The discriminator, stated once and asserted on both sides.

    Asserting only the admitting direction would pass for a predicate that
    always returns True, which is the shape the old prose had.
    """
    from ccs.adapters.claude_code import hook_payloads as hp

    assert hp.summary_reports_a_write(_summary(current_version=2,
                                               prior_version_seen_by_session=1))
    assert not hp.summary_reports_a_write(_summary(current_version=1,
                                                   prior_version_seen_by_session=1))
    # Never observed: nothing to compare against, so no grant-change claim.
    assert hp.summary_reports_a_write(_summary(prior_version_seen_by_session=None))
    # Diverged bytes: something WAS written, in-band or not.
    assert hp.summary_reports_a_write(_summary(current_version=1,
                                               prior_version_seen_by_session=1,
                                               hash_differs=True))


def test_summary_reports_an_out_of_band_change_only_when_bytes_moved_without_a_version() -> None:
    """#278: the version this session saw is still current, yet its bytes
    differ -- so no commit explains them. Asserted on both sides."""
    from ccs.adapters.claude_code import hook_payloads as hp

    assert hp.summary_reports_an_out_of_band_change(
        _summary(current_version=1, prior_version_seen_by_session=1, hash_differs=True))
    assert not hp.summary_reports_an_out_of_band_change(
        _summary(current_version=2, prior_version_seen_by_session=1, hash_differs=True))
    assert not hp.summary_reports_an_out_of_band_change(
        _summary(current_version=1, prior_version_seen_by_session=1, hash_differs=False))
    assert not hp.summary_reports_an_out_of_band_change(
        _summary(prior_version_seen_by_session=None, hash_differs=True))


def test_deny_for_bytes_changed_outside_the_coordinator_names_no_writer() -> None:
    """#278: the strict deny no longer attributes an out-of-band change to the
    last committer at the time of its commit -- a write that did not make the
    change, at a time it was not made. It names what happened, tells the
    session to leave the file alone and tell its user -- a re-read is denied
    again, and putting the old bytes back would discard the change -- from
    per-artifact fields only, so it stays byte-stable. Only a caller denying a
    reader that holds a valid grant asks for it; the same summary without that
    flag keeps the write template."""
    from ccs.adapters.claude_code import hook_payloads as hp

    summary = _summary(current_version=1, prior_version_seen_by_session=1, hash_differs=True)
    reason = hp.emit_strict_deny(
        source="test", summary=summary, out_of_band=True,
    )["permissionDecisionReason"]
    assert reason == (
        "Stale read denied: docs/plan.md on disk no longer matches v1, the "
        "version you last read, and no session committed the change, so it was "
        "made outside the coordinator. Do not restore or overwrite docs/plan.md: "
        "the change may be your user's work. Tell your user that docs/plan.md "
        "changed outside the coordinator; the read stays denied until the change "
        "is committed through the coordinator. This denial is structural (v0.2 "
        "strict mode); retrying the same operation will produce the same denial."
    )
    assert "was updated by" not in reason
    unflagged = hp.emit_strict_deny(source="test", summary=summary)["permissionDecisionReason"]
    assert "outside the coordinator" not in unflagged


def test_deny_after_a_real_commit_still_names_the_writer_and_the_version() -> None:
    from ccs.adapters.claude_code import hook_payloads as hp

    reason = hp.emit_strict_deny(
        source="test", summary=_summary(),
    )["permissionDecisionReason"]
    # #514: the next Read is admitted, so the text says so and no longer
    # promises that a retry gets the same denial.
    assert reason == (
        "Stale read denied: docs/plan.md was updated by agent aaaaaaaa at "
        "2023-11-14T22:13:20+00:00. Read docs/plan.md again with the Read tool: "
        "the next Read returns the current version, and edits of docs/plan.md "
        "are denied until you have read it."
    )


def test_deny_after_a_grant_handover_claims_no_write_and_names_the_version() -> None:
    from ccs.adapters.claude_code import hook_payloads as hp

    reason = hp.emit_strict_deny(
        source="test",
        summary=_summary(current_version=1, prior_version_seen_by_session=1),
    )["permissionDecisionReason"]
    assert reason == (
        "Stale read denied: your grant on docs/plan.md was revoked and no new "
        "version was committed — docs/plan.md is still at v1. Read "
        "docs/plan.md again with the Read tool: the next Read returns the "
        "current version, and edits of docs/plan.md are denied until you have "
        "read it."
    )
    assert "was updated by" not in reason


@pytest.mark.parametrize("write_in_flight", [False, True])
def test_a_stale_copy_whose_disk_differs_is_told_what_clears_its_deny(write_in_flight: bool) -> None:
    """#514: a stale or never-read reader whose bytes are not the recorded
    content stays denied after it reads again, so its text promises no Read:
    it names the change made outside the coordinator, or the write still in
    flight, as what clears the deny. Neither says "the version you last read",
    which a never-read reader never had, nor names an unknown writer."""
    from ccs.adapters.claude_code import hook_payloads as hp

    out = hp.emit_disk_mismatch_deny(
        path="docs/plan.md", current_version=3, write_in_flight=write_in_flight)
    expected = (
        "Stale read denied: another agent is writing docs/plan.md and has not "
        "committed it yet, so docs/plan.md on disk does not match v3, the last "
        "version committed through the coordinator. Wait for that write to be "
        "committed, then Read docs/plan.md again with the Read tool."
    ) if write_in_flight else (
        "Stale read denied: docs/plan.md on disk does not match v3, the last "
        "version committed through the coordinator, and no session committed the "
        "change, so it was made outside the coordinator. Do not restore or "
        "overwrite docs/plan.md: the change may be your user's work. Tell your "
        "user that docs/plan.md changed outside the coordinator; the read stays "
        "denied until the change is committed through the coordinator. This "
        "denial is structural (v0.2 strict mode); retrying the same operation "
        "will produce the same denial."
    )
    assert out == {
        "hookEventName": "PreToolUse", "permissionDecision": "deny",
        "permissionDecisionReason": expected,
    }
    assert "the version you last read" not in expected and "<unknown>" not in expected


def test_only_the_denies_that_stay_in_place_promise_the_same_denial() -> None:
    """#514: after a peer's commit or a grant change the next Read is
    admitted, so those two texts drop "retrying the same operation will
    produce the same denial". The out-of-band and handoff-giver denies stay in
    place and keep it."""
    from ccs.adapters.claude_code import hook_payloads as hp

    same_denial = "retrying the same operation will produce the same denial"
    assert same_denial not in hp.STRICT_MODE_DENY_REASON_TEMPLATE
    assert same_denial not in hp.GRANT_CHANGE_DENY_REASON_TEMPLATE
    assert same_denial in hp.OUT_OF_BAND_DENY_REASON_TEMPLATE
    assert same_denial in hp.STALE_OUT_OF_BAND_DENY_REASON_TEMPLATE
    assert same_denial in " ".join(hp.HANDOFF_GIVER_DENY_REASON_TEMPLATE.split())


def test_stale_warning_after_a_grant_handover_claims_no_write() -> None:
    from ccs.adapters.claude_code import hook_payloads as hp

    text = hp.stale_read_warning(
        _summary(current_version=1, prior_version_seen_by_session=1)
    )
    assert text == (
        "⚠ Stale read [warning emitted 2023-11-14T22:13:21+00:00]: your "
        "grant on docs/plan.md was revoked and no new version was committed. "
        "docs/plan.md is still at v1, the version you last saw. "
        "Re-acquire before writing to docs/plan.md."
    )
    assert "was updated by" not in text


# ----------------------------------------------------------------------
# Caller-principal route posture (caller-principal plan, U6)
# ----------------------------------------------------------------------
#
# Every route that takes a ``session_id`` is classified by the harm an ABSENT
# principal admits there (KTD3): require-class routes refuse a request naming
# a BOUND session without the principal ``POST /principal/claim`` bound to it
# (a session nobody ever claimed — an older client's — is admitted and
# counted, as before the principal existed: R16); accept-class routes admit an
# absent principal and count it; every class refuses a foreign one; the mint
# itself is neither. The
# guarantee is accident-resistance and attributability under the same-OS-user
# cooperative trust model — a caller that presents no principal, or one bound
# to a different session, cannot end another writer's grant or have a write
# recorded under another writer's name by mistake. It is not a boundary
# against a process that can read ``.coherence/``: on the hook surface a
# principal is stored there, so any process that can read it can present it.
#
# These tests drive the coordinator routes directly. A test that "forges" a
# peer's identity deliberately does NOT present that peer's principal; that
# abstention is the whole content of what the route can check.

#: FROZEN duplicates of the wire refusals. Byte-stable on purpose: the two
#: cases must stay distinguishable. A client classifies a refusal by the typed
#: ``reason`` key, by equality — never by a substring of ``error``, which stays
#: the prose every non-200 body carries.
_PRINCIPAL_ABSENT_ERROR = (
    "missing Coherence-Caller-Principal header: this route requires the caller "
    "principal that POST /principal/claim bound to the session_id it names "
    "(caller_principal_absent)"
)
_PRINCIPAL_FOREIGN_ERROR = (
    "the Coherence-Caller-Principal header is not the caller principal bound to "
    "the session_id this request names (caller_principal_foreign)"
)
_PRINCIPAL_ABSENT_REFUSAL = {
    "error": _PRINCIPAL_ABSENT_ERROR, "reason": "caller_principal_absent",
}
_PRINCIPAL_FOREIGN_REFUSAL = {
    "error": _PRINCIPAL_FOREIGN_ERROR, "reason": "caller_principal_foreign",
}
_PRINCIPAL_REFUSALS = (_PRINCIPAL_ABSENT_REFUSAL, _PRINCIPAL_FOREIGN_REFUSAL)


def _principal_refused(response: tuple[int, dict]) -> bool:
    """Whether ``response`` is a principal refusal, in EITHER body shape — so
    an "admitted" assertion cannot pass merely because a refusal came back in
    a shape this module no longer spells out."""
    status, body = response
    return status == 400 and (
        body.get("error") in (_PRINCIPAL_ABSENT_ERROR, _PRINCIPAL_FOREIGN_ERROR)
        or body.get("reason") in ("caller_principal_absent", "caller_principal_foreign")
    )

#: FROZEN duplicate of the posture table (route -> class). Never derived from
#: ``_CALLER_PRINCIPAL_POSTURE``: a derived expectation moves with the edit that
#: breaks it. Twenty-eight routes: the eighteen the plan enumerates, the mint,
#: the four grant-handoff verbs (#185), which are require-class: each acts
#: as the named session on a claim or a handoff record, the two basis
#: routes: the check is accept-class (its answer does not depend on who asks
#: and it records nothing), the commit require-class like post-edit-cas, and
#: the three effect-record routes, which refuse an absent principal whatever
#: identity they name (no client older than the principal sends them).
#: ``pre-edit`` is require-class: a bound session's caller without its
#: principal could take an EXCLUSIVE grant it can neither commit nor release.
_EXPECTED_ROUTE_POSTURE: dict[tuple[str, str], str] = {
    ("POST", "/hooks/pre-read"): "accept",
    ("POST", "/hooks/effect-fence"): "require",
    ("POST", "/hooks/pre-edit"): "require",
    ("POST", "/hooks/post-edit"): "require",
    ("POST", "/hooks/post-edit-cas"): "require",
    ("POST", "/hooks/session-stop"): "require",
    ("POST", "/hooks/session-start"): "accept",
    ("POST", "/hooks/pre-bash"): "accept",
    ("POST", "/hooks/pre-grep"): "accept",
    ("POST", "/session/begin"): "accept",
    ("POST", "/session/read"): "accept",
    ("POST", "/session/commit"): "accept",
    ("POST", "/session/commit_all"): "accept",
    ("POST", "/session/heartbeat"): "accept",
    ("POST", "/workspace/checkpoint"): "require",
    ("POST", "/workspace/restore/status"): "require",
    ("POST", "/workspace/restore/member"): "require",
    ("POST", "/workspace/restore/register"): "require",
    ("POST", "/principal/claim"): "mint",
    ("POST", "/handoff/transfer"): "require",
    ("POST", "/handoff/accept"): "require",
    ("POST", "/handoff/decline"): "require",
    ("POST", "/handoff/withdraw"): "require",
    ("POST", "/basis/check"): "accept",
    ("POST", "/basis/commit"): "require",
    ("POST", "/hooks/effect-begin"): "require_presented",
    ("POST", "/hooks/effect-settle"): "require_presented",
    ("POST", "/hooks/effect-record"): "require_presented",
}
_EXPECTED_POSTURE_ROUTE_COUNT = 28

_NEVER_MINTED_TOKEN = "A" * 43  # in session-token shape, never issued


def _posture_body(route: tuple[str, str], sid: str) -> dict:
    """A request body that passes every shape check on ``route`` for ``sid``,
    so the request reaches the principal gate. Ordinary answers past the gate
    (an untracked path, an unknown checkpoint, a never-minted token) are all
    fine: the tests below only ask whether the GATE refused."""
    _, path = route
    h = _hash(f"posture:{path}")
    member = {
        "member_path": "posture.md", "native_token": "v1", "fingerprint": h,
        "captured_at": 1.0, "absent": False, "dirty_during_window": False,
        "arbitration_tier": "no-arbiter", "restore_tier": "forward_only",
    }
    bodies: dict[str, dict] = {
        "/hooks/pre-read": {"path": "posture.md"},
        "/hooks/effect-fence": {
            "path": "posture.md", "expected_version": 1,
            "expected_generation": 0, "content_hash": h,
        },
        "/hooks/pre-edit": {"path": "posture.md"},
        "/hooks/post-edit": {"path": "posture.md", "success": False},
        "/hooks/post-edit-cas": {
            "path": "posture.md", "content_hash": h, "expected_version": 0,
        },
        "/hooks/session-stop": {},
        "/hooks/session-start": {},
        "/hooks/pre-bash": {"command": "cat posture.md"},
        "/hooks/pre-grep": {"search_root": ""},
        "/session/begin": {"read_set": ["posture.md"]},
        "/session/read": {"session_token": _NEVER_MINTED_TOKEN, "path": "posture.md"},
        "/session/commit": {
            "session_token": _NEVER_MINTED_TOKEN, "path": "posture.md", "content": "x",
        },
        "/session/commit_all": {
            "session_token": _NEVER_MINTED_TOKEN,
            "writes": [{"path": "posture.md", "content": "x"}],
        },
        "/session/heartbeat": {"session_token": _NEVER_MINTED_TOKEN},
        "/workspace/checkpoint": {
            "name": "posture", "window_min": 1.0, "window_max": 1.0, "members": [member],
        },
        "/workspace/restore/status": {"checkpoint_id": "cp-unknown", "status": "in_progress"},
        "/workspace/restore/member": {
            "checkpoint_id": "cp-unknown", "member_path": "posture.md",
            "restore_outcome": None,
        },
        "/workspace/restore/register": {
            "checkpoint_id": "cp-unknown",
            "writes": [{"member_path": "posture.md", "fingerprint": h}],
        },
        "/principal/claim": {"mint_nonce": uuid.uuid4().hex},
        # A well-formed successor, so the request reaches the work body.
        "/handoff/transfer": {
            "successor": str(uuid.uuid4()), "grants": [{"path": "posture.md"}],
        },
        "/handoff/accept": {"path": "posture.md"},
        "/handoff/decline": {"path": "posture.md"},
        "/handoff/withdraw": {"path": "posture.md"},
        "/basis/check": {"basis": [{"path": "posture.md", "version": 1}]},
        "/basis/commit": {
            "basis": [{"path": "posture.md", "version": 1}],
            "target": {"path": "posture.md", "version": 1}, "content_hash": h,
        },
        # A begin member must be tracked to pass the route's checks.
        "/hooks/effect-begin": {
            "key": "posture-key", "payload_digest": h,
            "basis": [{"path": "plan.md", "version": 1}],
        },
        "/hooks/effect-settle": {
            "key": "posture-key", "settled_as": "rejected", "evidence_digest": h,
        },
        "/hooks/effect-record": {"key": "posture-key"},
    }
    return {"session_id": sid, **bodies[path]}


def _explicit_claim(client: _Client, sid: str) -> str:
    """Claim ``sid`` with a fresh random nonce, outside the auto client."""
    status, body = client.post(
        "/principal/claim",
        {"session_id": sid, "mint_nonce": uuid.uuid4().hex},
        principal=None,
    )
    assert status == 200 and body["ok"] is True, body
    return body["principal"]


def _absent_count(coordinator) -> int | None:
    """The absent-principal counter: every ADMISSION that presents no
    principal — any accept-class request, or a require-class request naming an
    identity nobody claimed (KTD15). ``None`` if it is missing, so a test
    reports its response assertions before the counter's."""
    return coordinator.counters_snapshot().get("caller_principal_absent_total")


def _refused_count(coordinator) -> int | None:
    """The principal-refusal counter: every request a route REFUSED as absent
    or foreign. ``None`` if it is missing, as :func:`_absent_count`."""
    return coordinator.counters_snapshot().get("caller_principal_refused_total")


def _principal_counts(coordinator) -> tuple[int | None, int | None]:
    return _absent_count(coordinator), _refused_count(coordinator)


@pytest.mark.parametrize(
    "route", sorted(_EXPECTED_ROUTE_POSTURE), ids=lambda r: r[1].strip("/"),
)
def test_each_session_id_route_answers_its_posture_class(
    route: tuple[str, str], coordinator, client: _Client
) -> None:
    """Every route in the table, in all five principal states: absent on a
    BOUND identity, absent on an UNBOUND one, foreign on a bound one, foreign
    on an UNBOUND one, and matching — each answer checked, and each state's
    effect on the two counters (admitted-without-a-principal, and refused).

    Prevents a route being left out of enforcement, a require-class route
    admitting an absent principal for a claimed session (a stray caller
    ending a claimed peer's grant), a require-class route refusing a session
    nobody claimed (an older client's writes silently dropped, because the
    shipped hook client turns every non-2xx into an allow), absent collapsing
    into foreign (a phase no longer diagnosable), a refusal losing its typed
    ``reason`` (clients classify by it), an accept-class route either not
    counting the absent case or treating a foreign principal as absent — the
    case that separates OPTIONAL from IGNORED — and a principal presented for a
    session nobody claimed being waved through: nothing is bound there, so no
    presented value can match, and it is foreign on every class."""
    posture = _EXPECTED_ROUTE_POSTURE[route]
    _, path = route
    owner, other = str(uuid.uuid4()), str(uuid.uuid4())
    owner_principal = _explicit_claim(client, owner)
    foreign_principal = _explicit_claim(client, other)

    def send(principal: str | None, sid: str = owner) -> tuple[int, dict]:
        # The mint route needs an unclaimed session per request.
        sid = str(uuid.uuid4()) if posture == "mint" else sid
        return client.post(path, _posture_body(route, sid), principal=principal)

    counts = [_principal_counts(coordinator)]
    answers = {}
    for state, principal, sid in (
        ("absent", None, owner),
        ("foreign", foreign_principal, owner),
        ("valid", owner_principal, owner),
        ("unbound", None, str(uuid.uuid4())),
        ("foreign_unbound", foreign_principal, str(uuid.uuid4())),
    ):
        answers[state] = send(principal, sid=sid)
        counts.append(_principal_counts(coordinator))
    assert None not in counts[0], f"a principal counter is missing: {counts[0]}"
    # Per-state movement of (absent counter, refused counter), in send order.
    moved = {
        state: (after[0] - prior[0], after[1] - prior[1])
        for state, prior, after in zip(answers, counts, counts[1:])
    }

    if posture == "require":
        assert answers["absent"] == (400, _PRINCIPAL_ABSENT_REFUSAL)
        assert answers["foreign"] == (400, _PRINCIPAL_FOREIGN_REFUSAL)
        assert not _principal_refused(answers["valid"]), answers["valid"]
        assert not _principal_refused(answers["unbound"]), (
            "a session nobody claimed is an older client's: admitted, as before",
            answers["unbound"])
        assert answers["foreign_unbound"] == (400, _PRINCIPAL_FOREIGN_REFUSAL)
        assert moved == {
            "absent": (0, 1), "foreign": (0, 1), "valid": (0, 0),
            "unbound": (1, 0), "foreign_unbound": (0, 1),
        }, "a refusal is counted as refused, the admitted unbound request as absent"
    elif posture == "require_presented":
        assert answers["absent"] == (400, _PRINCIPAL_ABSENT_REFUSAL)
        assert answers["foreign"] == (400, _PRINCIPAL_FOREIGN_REFUSAL)
        assert not _principal_refused(answers["valid"]), answers["valid"]
        assert answers["unbound"] == (400, _PRINCIPAL_ABSENT_REFUSAL), (
            "a route no older client sends refuses an absent principal for any identity")
        assert answers["foreign_unbound"] == (400, _PRINCIPAL_FOREIGN_REFUSAL)
        assert moved == {
            "absent": (0, 1), "foreign": (0, 1), "valid": (0, 0),
            "unbound": (0, 1), "foreign_unbound": (0, 1),
        }, "every request without the bound principal is refused and counted as refused"
    elif posture == "accept":
        assert not _principal_refused(answers["absent"]), answers["absent"]
        assert answers["foreign"] == (400, _PRINCIPAL_FOREIGN_REFUSAL)
        assert not _principal_refused(answers["valid"]), answers["valid"]
        assert not _principal_refused(answers["unbound"]), answers["unbound"]
        assert answers["foreign_unbound"] == (400, _PRINCIPAL_FOREIGN_REFUSAL)
        assert moved == {
            "absent": (1, 0), "foreign": (0, 1), "valid": (0, 0),
            "unbound": (1, 0), "foreign_unbound": (0, 1),
        }, "only an admitted absent principal is absent; only a refusal is refused"
    else:
        assert posture == "mint"
        for status, body in answers.values():
            assert status == 200 and body["ok"] is True, body
        assert set(moved.values()) == {(0, 0)}, "the mint is neither uncredentialed nor refused"


def test_an_older_client_that_never_claims_still_commits_and_stops(
    coordinator, client: _Client
) -> None:
    """R16, the version-skew direction this coordinator can observe: a client
    that predates the principal sends no header and never claims, so the
    session it names stays UNBOUND — and its require-class pre-edit, commit
    and stop are admitted exactly as before: the version advances,
    ``last_writer_id`` is its composite id, its grant is released, and each of
    the four admissions is counted as uncredentialed. Refusing it would not surface anywhere: the shipped
    hook client turns every non-2xx into ``{}``, an allow, so the edit would
    proceed with coherence silently off."""
    old = str(uuid.uuid4())
    before = _absent_count(coordinator)
    status, _ = client.post(
        "/hooks/pre-edit", {"session_id": old, "agent_id": "sub-1", "path": "plan.md"})
    assert status == 200
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    version = coordinator.registry.get_artifact(artifact_id).version

    status, body = client.post("/hooks/post-edit", {
        "session_id": old, "agent_id": "sub-1", "path": "plan.md",
        "success": True, "content_hash": _hash("old-client"),
    })
    assert status == 200 and body["ok"] is True, body
    assert coordinator.registry.get_artifact(artifact_id).version == version + 1
    assert coordinator.registry.last_writer_for(artifact_id) == session_to_agent_id(old, "sub-1")

    status, _ = client.post("/hooks/pre-edit", {"session_id": old, "path": "plan.md"})
    status, body = client.post("/hooks/session-stop", {"session_id": old})
    assert status == 200 and body["released_artifacts"] == ["plan.md"], body
    assert _absent_count(coordinator) == before + 4


def test_posture_table_classifies_every_session_id_route_with_no_residual() -> None:
    """R13: one explicit table over every route that reads a ``session_id``,
    and nothing else — no route falls to a default. A route added to
    ``_ROUTES`` that reads a session id without a table entry fails here, and
    so does an entry for a route that no longer exists.

    ``/workspace/restore/status`` and ``/workspace/restore/member`` derive a
    controller from the session id and gate on the checkpoint's receiver and
    registration claim (#191), so require-class is what binds them to a
    bound receiver's principal; the frozen expectation pins that decision.

    The effect routes read it in the one helper they share, so a handler
    that hands its request to that helper reads one too."""
    import inspect

    from ccs.adapters.claude_code.coordinator_server import (
        _CALLER_PRINCIPAL_POSTURE,
        _ROUTES,
        _read_effect_caller,
    )

    assert 'body.get("session_id")' in inspect.getsource(_read_effect_caller)
    reads_session_id = {
        route for route, handler in _ROUTES.items()
        if 'body.get("session_id")' in inspect.getsource(handler)
        or "_serve_effect(" in inspect.getsource(handler)
    }
    assert set(_CALLER_PRINCIPAL_POSTURE) == reads_session_id
    assert {
        route: entry.posture.value for route, entry in _CALLER_PRINCIPAL_POSTURE.items()
    } == _EXPECTED_ROUTE_POSTURE
    assert len(_CALLER_PRINCIPAL_POSTURE) == _EXPECTED_POSTURE_ROUTE_COUNT
    for route, entry in _CALLER_PRINCIPAL_POSTURE.items():
        assert entry.harm.strip(), f"{route} states no harm for its class"


def _require_presented_on_pre_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give ``/hooks/pre-read`` the strictest posture, so the gate's branch for
    it is reached through a real request."""
    import ccs.adapters.claude_code.coordinator_server as mod

    monkeypatch.setitem(
        mod._CALLER_PRINCIPAL_POSTURE,
        ("POST", "/hooks/pre-read"),
        mod.RoutePrincipalPosture(mod.PrincipalPosture.REQUIRE_PRESENTED, "a route under test"),
    )


def test_a_require_presented_route_refuses_an_absent_principal_for_any_identity_before_a_binding_read(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The strictest posture refuses a request that presents no principal
    whether the identity it names is bound or was never claimed, with the
    typed absent refusal, counted as refused and never as an admission
    without a principal. Decided from the request alone: no binding is read.
    Prevents an unclaimed identity's request passing as an older client's."""
    _require_presented_on_pre_read(monkeypatch)
    bound = str(uuid.uuid4())
    _explicit_claim(client, bound)

    def no_binding_read(*args: object, **kwargs: object) -> None:
        pytest.fail("read a binding for a request that presents no principal")

    monkeypatch.setattr(coordinator.service, "is_caller_principal_bound", no_binding_read)
    monkeypatch.setattr(coordinator.service, "validate_caller_principal", no_binding_read)
    before = _principal_counts(coordinator)

    answers = [
        client.post("/hooks/pre-read", {"session_id": sid, "path": "posture.md"}, principal=None)
        for sid in (bound, str(uuid.uuid4()))
    ]

    after = _principal_counts(coordinator)
    assert answers == [(400, _PRINCIPAL_ABSENT_REFUSAL)] * 2
    assert (after[0] - before[0], after[1] - before[1]) == (0, 2)


def test_a_require_presented_route_refuses_a_foreign_principal_and_admits_the_bound_one(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A presented principal is checked as on every class: the bound one is
    admitted, another session's is foreign, and so is any principal for an
    identity nobody claimed."""
    _require_presented_on_pre_read(monkeypatch)
    owner, other = str(uuid.uuid4()), str(uuid.uuid4())
    owner_principal = _explicit_claim(client, owner)
    foreign_principal = _explicit_claim(client, other)

    def send(sid: str, principal: str) -> tuple[int, dict]:
        return client.post("/hooks/pre-read", {"session_id": sid, "path": "posture.md"}, principal=principal)

    assert send(owner, foreign_principal) == (400, _PRINCIPAL_FOREIGN_REFUSAL)
    assert send(str(uuid.uuid4()), foreign_principal) == (400, _PRINCIPAL_FOREIGN_REFUSAL)
    admitted = send(owner, owner_principal)
    assert admitted[0] == 200 and not _principal_refused(admitted), admitted


# --- the gate under registry contention: bounded by the handler watchdog ------
#
# A require-class gate asks whether the named session is BOUND; for a session
# nobody claimed (an older client's, admitted as before -- KTD15) the first
# answer lives in the durable store, behind the registry lock. These tests hold
# that lock the way the pre-edit degraded tests above do (_HeldRegistryLock)
# and drive the REAL watchdog with a shortened HANDLER_TIMEOUT_SEC.

#: How long a test waits for an answer while the registry lock is held -- eight
#: times the shortened deadline, so only a request that is NOT bounded by the
#: watchdog misses it.
_GATE_ANSWER_BOUND_SEC = 2.0
#: A value in principal shape that no coordinator minted.
_NEVER_MINTED_PRINCIPAL = "B" * 43


class _Background:
    """One request sent from a helper thread, so a test can bound its own wait
    for the answer and still release the lock the request is blocked on. A
    request with no body is a GET (``/status``), with ``headers`` added."""

    def __init__(
        self,
        client: _Client,
        path: str,
        body: dict | None = None,
        principal: str | None = None,
        *,
        headers: dict | None = None,
    ):
        self._done = threading.Event()
        self._response: tuple[int, dict] | None = None
        self._error: BaseException | None = None
        self._thread = threading.Thread(
            target=self._send, args=(client, path, body, principal, headers), daemon=True)
        self._thread.start()

    def _send(
        self, client: _Client, path: str, body: dict | None, principal: str | None,
        headers: dict | None,
    ) -> None:
        try:
            method = "GET" if body is None else "POST"
            self._response = client.request(
                method, path, body, principal=principal, headers_override=headers)
        except BaseException as exc:  # re-raised on the test thread by result()
            self._error = exc
        finally:
            self._done.set()

    def answered_within(self, seconds: float) -> bool:
        return self._done.wait(seconds)

    def result(self) -> tuple[int, dict]:
        if not self._done.wait(10.0):
            pytest.fail("the request never answered, even with the registry lock released")
        if self._error is not None:
            raise self._error
        assert self._response is not None
        return self._response


def _count_binding_reads(coordinator, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record every durable-store read of a caller-principal binding: one entry
    per ``registry.get_caller_principal`` call, naming the thread that made it."""
    reads: list[str] = []
    real = coordinator.registry.get_caller_principal

    def recording(identity):
        reads.append(threading.current_thread().name)
        return real(identity)

    monkeypatch.setattr(coordinator.registry, "get_caller_principal", recording)
    return reads


def test_a_never_claimed_pre_edit_answers_degraded_in_time_while_its_gate_cannot_read(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A pre-edit from a session nobody claimed answers pre-edit's degraded
    envelope within the handler watchdog while the registry lock is held, and
    changes nothing.

    Prevents the regression making pre-edit require-class introduced: its gate
    asked the durable store whether the session was bound on the request
    thread, under the registry lock and BEFORE the watchdog started, so a
    client that never claims -- which must keep working (KTD15) -- waited on
    registry contention with no deadline, past the hook's own budget, where it
    used to get the degraded answer. The gate cannot decide in time here, and
    it answers exactly what a timed-out work body answers: not a refusal
    (nothing was refused) and not an admission (nothing was checked)."""
    import ccs.adapters.claude_code.coordinator_server as mod

    sid = str(uuid.uuid4())
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timeouts_before = coordinator._watchdog_timeouts_total
    principal_counts_before = _principal_counts(coordinator)

    with _HeldRegistryLock(coordinator) as held:
        started = time.monotonic()
        answer = _Background(client, "/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        waited = time.monotonic() - started
        held.release()
    response = answer.result()

    assert answered, (
        f"a pre-edit from a never-claimed session got no answer for {waited:.2f}s while "
        f"the registry lock was held: its caller-principal gate is not bounded by the "
        f"{_DEGRADE_DEADLINE_SEC}s handler watchdog")
    assert response == (200, mod._PRE_EDIT_DEGRADED_RESPONSE), response
    assert coordinator._watchdog_timeouts_total == timeouts_before + 1
    assert _principal_counts(coordinator) == principal_counts_before, (
        "an undecided gate neither admitted nor refused the request")
    assert coordinator.registry.lookup_artifact_id_by_name("plan.md") is None, (
        "the work body ran: it seeded the artifact")
    assert session_to_agent_id(sid) not in dict(coordinator.agent_names_snapshot()), (
        "the handler registered the session past an undecided gate")


def test_the_gate_degraded_table_covers_every_route_whose_gate_reads_the_registry() -> None:
    """Every route but the mint can reach the store lookup (require-class
    always, accept-class when a principal is presented), so each needs an
    answer for a gate that times out. The table has no default: a route missing
    from it would answer a 500 under exactly the contention the watchdog exists
    for, so the key set is pinned against the FROZEN posture table here."""
    from ccs.adapters.claude_code.coordinator_server import _CALLER_GATE_DEGRADED_RESPONSE

    assert set(_CALLER_GATE_DEGRADED_RESPONSE) == {
        route for route, posture in _EXPECTED_ROUTE_POSTURE.items() if posture != "mint"
    }


def test_the_gate_store_lookup_honours_the_watchdog_queue_limit(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With the watchdog pool's queue past its limit, a request whose gate
    would have to read the store answers the queue-overflow 503 at once, as a
    work body does (A7), and reads nothing.

    Prevents the gate's lookup becoming a way around the queue-depth gate:
    queued behind an overloaded pool it would sit until the deadline and answer
    degraded, where the route answers 503 immediately today."""
    from unittest.mock import patch

    class _OverflowingQueue:
        @staticmethod
        def qsize() -> int:
            return 100  # well above the limit

    reads = _count_binding_reads(coordinator, monkeypatch)
    overflows_before = coordinator.counters_snapshot()["watchdog_queue_overflows_total"]
    timeouts_before = coordinator._watchdog_timeouts_total
    with patch.object(coordinator._watchdog, "_work_queue", _OverflowingQueue()):
        response = client.post(
            "/hooks/pre-edit", {"session_id": str(uuid.uuid4()), "path": "plan.md"})
    assert response == (503, {"error": "watchdog queue overloaded"})
    assert reads == [], f"the gate read the store past a full queue: {reads}"
    assert coordinator.counters_snapshot()["watchdog_queue_overflows_total"] == overflows_before + 1
    assert coordinator._watchdog_timeouts_total == timeouts_before


_GATED_ROUTES = sorted(
    route for route, posture in _EXPECTED_ROUTE_POSTURE.items() if posture != "mint"
)


def _degrade_body(route: tuple[str, str], sid: str) -> dict:
    """:func:`_posture_body`, with a TRACKED path wherever the posture body's
    untracked one would let the handler answer before its work body runs (a
    basis route's members and target included)."""
    body = _posture_body(route, sid)
    if body.get("path") == "posture.md":
        body["path"] = "plan.md"
    if body.get("command") == "cat posture.md":
        body["command"] = "cat plan.md"
    for member in [*body.get("basis", []), *([body["target"]] if "target" in body else [])]:
        member["path"] = "plan.md"
    return body


@pytest.mark.parametrize("route", _GATED_ROUTES, ids=lambda r: r[1].strip("/"))
def test_a_timed_out_gate_answers_exactly_its_routes_timed_out_work_body(
    route: tuple[str, str], coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On every route whose gate can read the registry, a gate that cannot
    decide within the watchdog answers byte-for-byte what the same route
    answers when its WORK BODY times out, and counts one watchdog timeout.

    Prevents two things. A route whose gate waits on registry contention with
    no deadline: the lookup runs for an identity the cache does not know -- a
    never-claimed session presenting no principal on a require-class route, or
    presenting one on an accept-class route. And a gate that times out
    answering something else than the route's own degraded answer (a
    refusal, an admission, another route's envelope): hook clients and the
    library branch on that answer's shape. The second half is the control:
    it times the work body out instead (``run_with_watchdog`` raising, as the
    AC-05 tests do) for a claimed session the gate decides from the cache."""
    from concurrent.futures import TimeoutError as FuturesTimeout

    import ccs.adapters.claude_code.coordinator_server as mod

    _, path = route
    posture = _EXPECTED_ROUTE_POSTURE[route]
    never_claimed = str(uuid.uuid4())
    presented = None if posture == "require" else _NEVER_MINTED_PRINCIPAL
    # The control's claim goes through the watchdog too: made under the short
    # deadline, a slow store bind answers claim_unconfirmed instead.
    claimed = str(uuid.uuid4())
    principal = _explicit_claim(client, claimed)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timeouts_before = coordinator._watchdog_timeouts_total
    with _HeldRegistryLock(coordinator) as held:
        answer = _Background(client, path, _degrade_body(route, never_claimed), presented)
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        held.release()
    gate_timed_out = answer.result()
    assert answered, f"{path}: no answer while the registry lock was held"
    assert coordinator._watchdog_timeouts_total == timeouts_before + 1

    # pre-grep answers "fresh" before its work body when the store knows no
    # tracked artifact under the search root.
    coordinator.registry.resolve_or_register("plan.md", content_hash=_hash("seed"))

    def work_times_out(fn, abort=None, deadline=None):
        raise FuturesTimeout()

    monkeypatch.setattr(coordinator, "run_with_watchdog", work_times_out)
    work_timed_out = client.post(path, _degrade_body(route, claimed), principal=principal)
    assert coordinator._watchdog_timeouts_total == timeouts_before + 2, (
        f"{path}: the control never reached its work body, so it compares nothing")
    assert gate_timed_out == work_timed_out, (
        f"{path}: a timed-out gate answered {gate_timed_out!r}, "
        f"a timed-out work body {work_timed_out!r}")


# --- an opted-in pre-edit that times out is refused, at either point ----------
#
# A pre-edit sent with ``if_unheld: true`` opts in to acquire-or-fail. When the
# coordinator cannot decide it in time -- its caller-principal gate cannot read
# the store, or its work body cannot take the registry lock -- it answers the
# ``unavailable`` refusal instead of the degraded admit, so a writer that asked
# not to displace a holder is never told to go ahead because the coordinator was
# busy. Every other pre-edit keeps the degraded admit. Both points are driven
# for real: the registry lock held, the watchdog deadline shortened.

#: Stands for a pre-edit body that leaves ``if_unheld`` out.
_ABSENT = object()


def _pre_edit_request(who: _Session, if_unheld: object) -> tuple[dict, str]:
    """A pre-edit of ``plan.md`` from ``who`` carrying ``if_unheld`` (left out
    for :data:`_ABSENT`), with the principal it presents."""
    body: dict = {"session_id": who.sid, "path": "plan.md"}
    if if_unheld is not _ABSENT:
        body["if_unheld"] = if_unheld
    return body, who.principal


def _answer_while_the_registry_is_held(
    coordinator, client: _Client, request: tuple[dict, str]
) -> dict:
    """Send the pre-edit ``request`` while the registry lock is held and return
    its answer, failing unless it came in time and counted one watchdog
    timeout."""
    body, principal = request
    timeouts_before = coordinator._watchdog_timeouts_total
    with _HeldRegistryLock(coordinator) as held:
        answer = _Background(client, "/hooks/pre-edit", body, principal)
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        held.release()
    status, reply = answer.result()
    assert answered, "no answer while the registry lock was held"
    assert coordinator._watchdog_timeouts_total == timeouts_before + 1, (
        "the request did not time out, so this measured an undegraded pre-edit")
    assert status == 200
    return reply


def _timed_out_in_its_work(coordinator, client: _Client, request: tuple[dict, str]) -> dict:
    """The answer to ``request`` when its work body cannot take the registry
    lock in time, returned once the abandoned body has settled -- which also
    shows the request got past its gate."""
    aborts_before = coordinator._watchdog_late_aborts_total
    completions_before = coordinator._watchdog_late_completion_total
    reply = _answer_while_the_registry_is_held(coordinator, client, request)
    _await_abandoned_body_settled(
        coordinator, aborts_before=aborts_before, completions_before=completions_before)
    return reply


def _timed_out_at_its_gate(coordinator, client: _Client, request: tuple[dict, str]) -> dict:
    """The answer to ``request`` -- from a claimed session presenting its
    principal -- when its gate cannot read the store in time. The principal
    cache is emptied first, as a restart leaves it, so the gate has to read."""
    with coordinator.service._caller_principal_lock:
        coordinator.service._caller_principals.clear()
    return _answer_while_the_registry_is_held(coordinator, client, request)


def test_an_opted_in_pre_edit_whose_work_times_out_is_refused_and_takes_no_grant(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An opted-in pre-edit whose work body cannot take the registry lock in
    time answers the ``unavailable`` refusal, takes no grant, and leaves the
    live holder exclusive.

    Prevents the opt-in being admitted exactly when it matters: the contention
    that makes a holder worth respecting is the contention that times a
    handler out, so a degraded admit would tell the caller to edit over the
    holder it asked not to displace. The late-abort count shows the abandoned
    body stopped at the registry lock instead of acquiring after the answer."""
    import ccs.adapters.claude_code.coordinator_server as mod

    holder, caller = _claimed(client), _claimed(client)
    status, _ = client.post(
        "/hooks/pre-edit", {"session_id": holder.sid, "path": "plan.md"},
        principal=holder.principal)
    assert status == 200
    assert _agent_state_on(coordinator, "plan.md", holder.sid) == MESIState.EXCLUSIVE
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    aborts_before = coordinator._watchdog_late_aborts_total

    body = _timed_out_in_its_work(coordinator, client, _pre_edit_request(caller, True))

    assert body.get("ok") is False and body.get("reason") == UNAVAILABLE_REASON, body
    assert body == mod._PRE_EDIT_UNAVAILABLE_RESPONSE
    assert coordinator._watchdog_late_aborts_total == aborts_before + 1
    assert _agent_state_on(coordinator, "plan.md", caller.sid) is None, (
        "the refused caller holds a grant it was told it did not get")
    assert _agent_state_on(coordinator, "plan.md", holder.sid) == MESIState.EXCLUSIVE


def test_an_opted_in_pre_edit_whose_gate_times_out_is_refused(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When the caller-principal gate cannot read the store in time, an
    opted-in pre-edit answers the ``unavailable`` refusal and an ordinary one
    the gate's degraded admit for pre-edit.

    Prevents the gate's timeout answering by route alone: the gate runs before
    the work body, so an opted-in request stopped there would be admitted even
    though the same request stopped in its work is refused. The binding reads
    show both requests were stopped at the gate, not in their work."""
    import ccs.adapters.claude_code.coordinator_server as mod

    opted_in, ordinary = _claimed(client), _claimed(client)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    reads = _count_binding_reads(coordinator, monkeypatch)

    refused = _timed_out_at_its_gate(coordinator, client, _pre_edit_request(opted_in, True))
    reads_for_refused = len(reads)
    admitted = _timed_out_at_its_gate(coordinator, client, _pre_edit_request(ordinary, _ABSENT))

    assert reads_for_refused >= 1 and len(reads) > reads_for_refused, (
        f"a request never reached the gate's store read: {reads!r}")
    assert refused.get("ok") is False and refused.get("reason") == UNAVAILABLE_REASON, refused
    assert refused == mod._PRE_EDIT_UNAVAILABLE_RESPONSE
    assert admitted == mod._CALLER_GATE_DEGRADED_RESPONSE[("POST", "/hooks/pre-edit")]


@pytest.mark.parametrize(
    "if_unheld", [False, "true", 1, None, _ABSENT],
    ids=["false", "string-true", "one", "null", "absent"],
)
def test_a_pre_edit_that_does_not_send_json_true_keeps_the_degraded_admit_at_both_points(
    if_unheld: object, coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only a JSON ``true`` opts in. A pre-edit carrying any other
    ``if_unheld``, or none, answers today's degraded admit whether its work or
    its gate timed out.

    Prevents the opt-in changing what a caller that never asked for it gets: a
    truthy check would refuse ``"true"`` or ``1``, and a client that sent
    ``"false"`` meaning no would be refused under load."""
    import ccs.adapters.claude_code.coordinator_server as mod

    at_work, at_gate = _claimed(client), _claimed(client)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)

    worked = _timed_out_in_its_work(coordinator, client, _pre_edit_request(at_work, if_unheld))
    reads = _count_binding_reads(coordinator, monkeypatch)
    gated = _timed_out_at_its_gate(coordinator, client, _pre_edit_request(at_gate, if_unheld))

    assert reads, "the request never reached the gate's store read"
    assert worked == mod._PRE_EDIT_DEGRADED_RESPONSE
    assert gated == mod._PRE_EDIT_DEGRADED_RESPONSE


def _other_holder_denials(coordinator) -> int:
    """The opted-in other-holder refusal counter, read as 0 while it is absent
    so a test reports its answer assertion before the counter's."""
    return coordinator.counters_snapshot().get("pre_edit_other_holder_denials_total", 0)


def _other_holder_refusal(holder: uuid.UUID) -> tuple[int, dict]:
    """The exact answer to an opted-in pre-edit refused because ``holder``
    holds the path: no deny envelope, the holder as 32 lowercase hex."""
    return 200, {"ok": False, "reason": "other_holder", "holder_agent_id": holder.hex}


def test_an_opted_in_pre_edit_decided_in_time_is_refused_while_another_agent_holds_the_path(
    coordinator, client: _Client
) -> None:
    """An opted-in pre-edit the coordinator decides in time, against a live
    EXCLUSIVE holder, is refused naming that holder and takes nothing: the
    holder keeps its grant and gets no preemption notice, the caller gains no
    row, and the refusal is counted once.

    Prevents an opted-in writer displacing the agent it asked not to: an
    acquire that ignored the opt-in would invalidate the holder, whose next
    commit then fails over an edit it was never told it lost."""
    holder, caller = _claimed(client), _claimed(client)
    status, _ = client.post(
        "/hooks/pre-edit", {"session_id": holder.sid, "path": "plan.md"},
        principal=holder.principal)
    assert status == 200
    holder_agent = session_to_agent_id(holder.sid)
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    denials_before = _other_holder_denials(coordinator)

    body, principal = _pre_edit_request(caller, True)
    answer = client.post("/hooks/pre-edit", body, principal=principal)

    assert answer == _other_holder_refusal(holder_agent), answer
    assert _agent_state_on(coordinator, "plan.md", holder.sid) == MESIState.EXCLUSIVE
    assert _agent_state_on(coordinator, "plan.md", caller.sid) is None
    assert coordinator.registry.peek_preemption_notice(holder_agent, artifact_id) is None
    assert _other_holder_denials(coordinator) == denials_before + 1


def test_an_ordinary_pre_edit_decided_in_time_still_displaces_the_holder(
    coordinator, client: _Client
) -> None:
    """The twin of the refusal above, without the opt-in: the same pre-edit
    takes the grant and invalidates the holder, and nothing counts a refusal.

    Prevents the holder check reaching requests that never asked for it: every
    Claude Code hook edit is an ordinary pre-edit, and its answers must not
    move."""
    holder, caller = _claimed(client), _claimed(client)
    status, _ = client.post(
        "/hooks/pre-edit", {"session_id": holder.sid, "path": "plan.md"},
        principal=holder.principal)
    assert status == 200
    denials_before = _other_holder_denials(coordinator)

    body, principal = _pre_edit_request(caller, _ABSENT)
    status, answer = client.post("/hooks/pre-edit", body, principal=principal)

    assert status == 200 and answer.get("ok") is True and "degraded" not in answer, answer
    assert _agent_state_on(coordinator, "plan.md", caller.sid) == MESIState.EXCLUSIVE
    assert _agent_state_on(coordinator, "plan.md", holder.sid) == MESIState.INVALID
    assert _other_holder_denials(coordinator) == denials_before


@pytest.mark.parametrize(
    ("if_unheld", "expected"),
    [(True, "_PRE_EDIT_UNAVAILABLE_RESPONSE"), (_ABSENT, "_PRE_EDIT_DEGRADED_RESPONSE")],
    ids=["opted-in", "ordinary"],
)
def test_a_pre_edit_on_a_strict_path_that_times_out_answers_by_its_own_opt_in(
    if_unheld: object, expected: str,
    strict_plan_coordinator, strict_plan_client: _Client, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A strict-listed path neither opts a pre-edit in nor out: one that times
    out answers by its own ``if_unheld`` -- the refusal when it sent JSON
    ``true``, the degraded admit byte for byte when it sent nothing.

    Prevents the timeout answer keying on strict mode instead of the request's
    own opt-in, either way: refusing every strict-mode hook user under load, or
    telling an opted-in writer on a strict path to edit over a live holder."""
    import ccs.adapters.claude_code.coordinator_server as mod

    coordinator, client = strict_plan_coordinator, strict_plan_client
    who = _claimed(client)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)

    body = _timed_out_in_its_work(coordinator, client, _pre_edit_request(who, if_unheld))

    assert body == getattr(mod, expected)


# --- an opted-in pre-edit decided in time: refused while another agent holds --
#
# Decided in time, an opted-in pre-edit meets a holder check inside the write's
# own decision: another agent identity -- any session-and-subagent pair but the
# caller's own -- holding the path EXCLUSIVE or MODIFIED refuses it with
# ``other_holder``, naming that agent. SHARED readers are not holders, and the
# giver's and the strict-mode denies still answer first.


def _opted_in(client: _Client, who: _Session, **fields: Any) -> tuple[int, dict]:
    """``who``'s opted-in pre-edit of ``plan.md``; ``fields`` adds a subagent
    id or names another path."""
    body = {"session_id": who.sid, "path": "plan.md", "if_unheld": True, **fields}
    return client.post("/hooks/pre-edit", body, principal=who.principal)


def _take(client: _Client, who: _Session, **fields: Any) -> None:
    """``who``'s ordinary pre-edit of ``plan.md`` (``fields`` as for
    :func:`_opted_in`), which must be admitted."""
    body = {"session_id": who.sid, "path": "plan.md", **fields}
    status, answer = client.post("/hooks/pre-edit", body, principal=who.principal)
    assert status == 200 and answer.get("ok") is True, answer


def _commit(client: _Client, who: _Session) -> None:
    """``who`` commits its edit of ``plan.md``, which leaves it MODIFIED."""
    status, answer = client.post("/hooks/post-edit", {
        "session_id": who.sid, "path": "plan.md", "content_hash": _hash("v2"), "success": True,
    }, principal=who.principal)
    assert status == 200 and answer.get("ok") is True, answer


def test_an_opted_in_pre_edit_is_refused_by_a_holder_that_has_committed(
    coordinator, client: _Client
) -> None:
    """A holder that committed is MODIFIED, and still a holder: an opted-in
    pre-edit is refused naming it, and it stays MODIFIED.

    Prevents the check counting only EXCLUSIVE, which would let an opted-in
    writer displace the agent that just landed a version."""
    holder, caller = _claimed(client), _claimed(client)
    _take(client, holder)
    _commit(client, holder)
    assert _agent_state_on(coordinator, "plan.md", holder.sid) == MESIState.MODIFIED

    assert _opted_in(client, caller) == _other_holder_refusal(session_to_agent_id(holder.sid))
    assert _agent_state_on(coordinator, "plan.md", holder.sid) == MESIState.MODIFIED
    assert _agent_state_on(coordinator, "plan.md", caller.sid) is None


def test_a_holders_own_opted_in_pre_edit_is_admitted(coordinator, client: _Client) -> None:
    """A holder repeating its pre-edit with the opt-in is admitted: it is not
    another agent. Prevents an opted-in writer being refused by its own
    grant on its second edit of the same file."""
    holder = _claimed(client)
    _take(client, holder)
    denials_before = _other_holder_denials(coordinator)

    assert _opted_in(client, holder) == (200, {"ok": True})
    assert _agent_state_on(coordinator, "plan.md", holder.sid) == MESIState.EXCLUSIVE
    assert _other_holder_denials(coordinator) == denials_before


def test_sibling_subagents_refuse_each_others_opted_in_pre_edits(
    coordinator, client: _Client
) -> None:
    """Two subagents of one session are two agents: each holding a file, each
    one's opted-in pre-edit of the other's file is refused naming the other.

    Prevents "another agent" meaning another session, which would let a
    sibling displace a sibling mid-edit."""
    session = _claimed(client)
    _take(client, session, agent_id="sub1")
    _take(client, session, agent_id="sub2", path="spec.md")

    assert _opted_in(client, session, agent_id="sub2") == _other_holder_refusal(
        session.composite("sub1"))
    assert _opted_in(client, session, agent_id="sub1", path="spec.md") == _other_holder_refusal(
        session.composite("sub2"))
    assert _state(coordinator, "plan.md", session.composite("sub1")) == MESIState.EXCLUSIVE
    assert _state(coordinator, "spec.md", session.composite("sub2")) == MESIState.EXCLUSIVE


def test_a_subagent_is_refused_on_its_parents_committed_file_until_the_parent_stops(
    coordinator, client: _Client
) -> None:
    """A subagent's opted-in pre-edit of a file its parent holds MODIFIED is
    refused naming the parent; once the parent's Stop releases the file, the
    same request is admitted.

    Prevents the parent's grant counting as the subagent's own, and pins that
    the refusal ends when the holder lets go."""
    parent = _claimed(client)
    _take(client, parent)
    _commit(client, parent)

    assert _opted_in(client, parent, agent_id="sub1") == _other_holder_refusal(
        session_to_agent_id(parent.sid))
    status, stopped = client.post(
        "/hooks/session-stop", {"session_id": parent.sid}, principal=parent.principal)
    assert status == 200 and stopped.get("ok") is True, stopped
    status, answer = _opted_in(client, parent, agent_id="sub1")
    assert status == 200 and answer.get("ok") is True, answer
    assert _state(coordinator, "plan.md", parent.composite("sub1")) == MESIState.EXCLUSIVE


def test_an_opted_in_pre_edit_over_readers_only_is_granted(coordinator, client: _Client) -> None:
    """SHARED readers do not hold a file for writing: an opted-in pre-edit
    over two of them is granted and invalidates them, as an ordinary one does.

    Prevents the check refusing a writer because others have read the file,
    which would make every opted-in edit of a read file fail."""
    readers, caller = (_claimed(client), _claimed(client)), _claimed(client)
    for reader in readers:
        _read(client, reader, "plan.md")
        assert _agent_state_on(coordinator, "plan.md", reader.sid) == MESIState.SHARED
    denials_before = _other_holder_denials(coordinator)

    status, answer = _opted_in(client, caller)

    assert status == 200 and answer.get("ok") is True, answer
    assert _agent_state_on(coordinator, "plan.md", caller.sid) == MESIState.EXCLUSIVE
    for reader in readers:
        assert _agent_state_on(coordinator, "plan.md", reader.sid) == MESIState.INVALID
    assert _other_holder_denials(coordinator) == denials_before


def test_an_opted_in_giver_still_gets_its_handed_off_deny(coordinator, client: _Client) -> None:
    """The giver of a handoff whose successor now holds the file EXCLUSIVE --
    the record completed and still live -- gets its ``handed_off`` deny when
    it opts in, not ``other_holder``, and no refusal is counted.

    Prevents the opt-in costing the giver the answer that tells it the file is
    no longer its own: ``other_holder`` invites a retry, ``handed_off`` is
    final for the giver."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    _take(client, successor)
    record, live = _record(coordinator, "plan.md")
    assert (record.status, live) == ("completed", True)
    denials_before = _other_holder_denials(coordinator)

    status, answer = _opted_in(client, giver)

    assert (status, answer.get("reason")) == (200, "handed_off"), answer
    assert _other_holder_denials(coordinator) == denials_before


def test_on_a_strict_path_an_opted_in_stale_editor_is_denied_and_a_new_editor_refused(
    strict_plan_coordinator, strict_plan_client: _Client
) -> None:
    """On a strict path, an opted-in editor whose read a peer's commit made
    stale still gets the strict deny, and no refusal is counted; an opted-in
    editor that never touched the file gets ``other_holder`` naming the peer,
    which holds it MODIFIED.

    Prevents the opt-in pre-empting the strict deny, which tells the stale
    editor to re-read before any write, and pins that the holder check still
    guards the editors strict mode lets through."""
    coordinator, client = strict_plan_coordinator, strict_plan_client
    stale, writer, newcomer = _claimed(client), _claimed(client), _claimed(client)
    status, _ = client.post(
        "/hooks/pre-read",
        {"session_id": stale.sid, "path": "plan.md", "content_hash": _hash("v1")},
        principal=stale.principal)
    assert status == 200
    _take(client, writer)
    _commit(client, writer)
    assert _agent_state_on(coordinator, "plan.md", stale.sid) == MESIState.INVALID
    assert _agent_state_on(coordinator, "plan.md", writer.sid) == MESIState.MODIFIED
    denials_before = _other_holder_denials(coordinator)

    status, denied = _opted_in(client, stale)
    assert status == 200 and denied.get("status") == "stale", denied
    assert denied["hookSpecificOutput"]["permissionDecision"] == "deny", denied
    assert "reason" not in denied, denied
    assert _other_holder_denials(coordinator) == denials_before

    assert _opted_in(client, newcomer) == _other_holder_refusal(session_to_agent_id(writer.sid))
    assert _other_holder_denials(coordinator) == denials_before + 1


def test_an_opted_in_bystander_on_a_completed_handoff_is_refused_and_the_record_keeps_its_label(
    coordinator, client: _Client
) -> None:
    """A bystander's opted-in pre-edit of a file whose handoff completed, the
    successor holding it EXCLUSIVE, is refused naming the successor. The
    record stays ``completed``, and the refusal carries the ``handoff`` key
    last, after the three refusal keys.

    Prevents the refused acquire labelling the record ``overtaken``: a
    bystander that took nothing overtook nothing, and the successor would read
    its own handoff as lost."""
    giver, successor, bystander = _claimed(client), _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    _take(client, successor)

    status, answer = _opted_in(client, bystander)

    assert status == 200
    assert list(answer) == ["ok", "reason", "holder_agent_id", "handoff"], answer
    assert answer == {
        "ok": False, "reason": "other_holder",
        "holder_agent_id": session_to_agent_id(successor.sid).hex,
        "handoff": _projection(giver, successor, "bystander", status="completed"),
    }
    record, live = _record(coordinator, "plan.md")
    assert (record.status, live) == ("completed", True)


def test_an_other_holder_refusal_reads_the_handoff_record_once(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On a file with a transfer record, an ``other_holder`` refusal reads the
    record for its ``handoff`` key exactly once: the refusal attaches the key
    itself, and the route's wrapper leaves the body alone.

    Prevents a second read after the refusal queued its count: a deadline
    passing during that read would turn a refusal nobody was sent into a late
    completion, logged at CRITICAL, instead of a late abort."""
    import ccs.adapters.claude_code.coordinator_server as mod

    giver, successor, bystander = _claimed(client), _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    _take(client, successor)
    reads: list[str] = []
    real_read = mod._read_handoff

    def counted(server: Any, path: str) -> Any:
        reads.append(path)
        return real_read(server, path)

    monkeypatch.setattr(mod, "_read_handoff", counted)
    status, answer = _opted_in(client, bystander)

    assert status == 200 and answer.get("reason") == "other_holder" and "handoff" in answer, answer
    assert reads == ["plan.md"]


@pytest.mark.parametrize(
    "if_unheld", ["true", 1, None, False, _ABSENT],
    ids=["string-true", "one", "null", "false", "absent"],
)
def test_a_pre_edit_that_does_not_send_json_true_displaces_even_an_opted_in_holder(
    if_unheld: object, coordinator, client: _Client
) -> None:
    """Only a JSON ``true`` opts in. A pre-edit carrying any other
    ``if_unheld``, or none, takes the grant and invalidates the holder --
    one that took the file with the opt-in included -- and nothing counts a
    refusal.

    Prevents the opt-in reaching requests that never sent it, and pins the
    documented limit: the refusal holds only among opted-in writers."""
    holder, caller = _claimed(client), _claimed(client)
    status, granted = _opted_in(client, holder)
    assert status == 200 and granted.get("ok") is True, granted
    denials_before = _other_holder_denials(coordinator)

    body, principal = _pre_edit_request(caller, if_unheld)
    status, answer = client.post("/hooks/pre-edit", body, principal=principal)

    assert status == 200 and answer.get("ok") is True, answer
    assert _agent_state_on(coordinator, "plan.md", caller.sid) == MESIState.EXCLUSIVE
    assert _agent_state_on(coordinator, "plan.md", holder.sid) == MESIState.INVALID
    assert _other_holder_denials(coordinator) == denials_before


def test_the_refusal_names_the_holder_its_own_decision_read(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The handler looks the holder up before it calls the write. When that
    holder releases and another agent acquires in between, the refusal names
    the new holder, the one the write's decision found.

    Prevents a refusal naming an agent that no longer holds the file: the
    caller would wait on, or contact, the wrong agent. The change is made at
    the write's entry, after the handler's lookup, for this caller only."""
    first, second, caller = _claimed(client), _claimed(client), _claimed(client)
    _take(client, first)
    first_agent, second_agent = session_to_agent_id(first.sid), session_to_agent_id(second.sid)
    caller_agent = session_to_agent_id(caller.sid)
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    service = coordinator.service
    real_write = service.write
    changed: list[bool] = []

    def write_after_the_holder_changes(**kwargs: Any) -> Any:
        if kwargs["agent_id"] == caller_agent and not changed:
            changed.append(True)
            service.release_to_reader(ReleaseRequest(
                agent_id=first_agent, artifact_id=artifact_id,
                issued_at_tick=kwargs["issued_at_tick"],
            ))
            real_write(
                agent_id=second_agent, artifact_id=artifact_id,
                issued_at_tick=kwargs["issued_at_tick"],
            )
        return real_write(**kwargs)

    monkeypatch.setattr(service, "write", write_after_the_holder_changes)
    answer = _opted_in(client, caller)

    assert changed, "the caller's write never reached the seam"
    assert answer == _other_holder_refusal(second_agent), answer
    assert _agent_state_on(coordinator, "plan.md", first.sid) == MESIState.INVALID
    assert _agent_state_on(coordinator, "plan.md", second.sid) == MESIState.EXCLUSIVE
    assert _agent_state_on(coordinator, "plan.md", caller.sid) is None


def test_an_opted_in_admit_after_the_holder_released_carries_no_collision_or_notice(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The handler looks the holder up before it calls the write. When that
    holder releases in between, an opted-in request is admitted with no
    collision warning, and the agent that released gets no preemption notice.

    Prevents an opted-in admit reporting a displacement that did not happen:
    the write admits an opted-in request only when no other agent holds the
    path for writing, so it displaced nobody. A collision warning would tell
    the caller someone else is editing, and a notice would tell the released
    agent it was preempted."""
    holder, caller = _claimed(client), _claimed(client)
    _take(client, holder)
    holder_agent = session_to_agent_id(holder.sid)
    caller_agent = session_to_agent_id(caller.sid)
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    service = coordinator.service
    real_write = service.write
    released: list[bool] = []

    def write_after_the_holder_releases(**kwargs: Any) -> Any:
        if kwargs["agent_id"] == caller_agent and not released:
            released.append(True)
            service.release_to_reader(ReleaseRequest(
                agent_id=holder_agent, artifact_id=artifact_id,
                issued_at_tick=kwargs["issued_at_tick"],
            ))
        return real_write(**kwargs)

    monkeypatch.setattr(service, "write", write_after_the_holder_releases)
    status, answer = _opted_in(client, caller)

    assert released, "the caller's write never reached the seam"
    assert status == 200 and answer.get("ok") is True, answer
    assert "collision" not in answer, answer
    assert coordinator.registry.peek_preemption_notice(holder_agent, artifact_id) is None
    assert _agent_state_on(coordinator, "plan.md", caller.sid) == MESIState.EXCLUSIVE


#: Present subagent ids outside the accepted shape, one per kind a client
#: could send: bad characters, too long, a number, a list.
_MALFORMED_SUBAGENT_IDS = ["bad id!", "a" * 65, 7, ["x"]]
_MALFORMED_SUBAGENT_IDS_IDS = ["bad-chars", "65-chars", "number", "list"]

#: FROZEN duplicate of the 400 every route that refuses a malformed subagent
#: id answers, so a reworded constant fails here instead of moving with it.
_MALFORMED_SUBAGENT_REFUSAL = (400, {"error": "agent_id must be 1-64 chars of [A-Za-z0-9_-]"})


@pytest.mark.parametrize("agent_id", _MALFORMED_SUBAGENT_IDS, ids=_MALFORMED_SUBAGENT_IDS_IDS)
def test_an_opted_in_malformed_subagent_id_is_refused_not_read_as_the_holders_own_repeat(
    agent_id: object, coordinator, client: _Client
) -> None:
    """An opted-in pre-edit whose subagent id is present but outside the
    accepted shape answers the malformed-id 400 and moves no grant row, while
    its session holds the path. The same request with a well-formed subagent
    id is another agent, refused naming the parent.

    Prevents the opt-in admitting a malformed id as the parent: read as the
    parent, a subagent the session holds a file against would be admitted as
    the holder's own repeat and edit over its own parent's hold."""
    session = _claimed(client)
    _take(client, session)
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    rows_before = coordinator.registry.get_state_map(artifact_id)

    assert _opted_in(client, session, agent_id=agent_id) == _MALFORMED_SUBAGENT_REFUSAL
    assert coordinator.registry.get_state_map(artifact_id) == rows_before
    assert _opted_in(client, session, agent_id="sub1") == _other_holder_refusal(
        session_to_agent_id(session.sid))
    assert _agent_state_on(coordinator, "plan.md", session.sid) == MESIState.EXCLUSIVE


@pytest.mark.parametrize("agent_id", ["", None], ids=["empty", "null"])
def test_an_opted_in_empty_or_null_subagent_id_is_the_parent(
    agent_id: object, coordinator, client: _Client
) -> None:
    """An empty or null subagent id is absent, as on every other route: the
    holder session's opted-in pre-edit carrying one is admitted as its own
    repeat."""
    session = _claimed(client)
    _take(client, session)

    assert _opted_in(client, session, agent_id=agent_id) == (200, {"ok": True})
    assert _agent_state_on(coordinator, "plan.md", session.sid) == MESIState.EXCLUSIVE


@pytest.mark.parametrize("agent_id", _MALFORMED_SUBAGENT_IDS, ids=_MALFORMED_SUBAGENT_IDS_IDS)
def test_a_malformed_subagent_id_without_the_opt_in_is_still_read_as_the_parent(
    agent_id: object, coordinator, client: _Client
) -> None:
    """Without the opt-in, a malformed subagent id keeps today's answer: the
    pre-edit is admitted and the grant lands on the parent's row.

    Prevents the refusal reaching requests that never opted in: every Claude
    Code hook edit is an ordinary pre-edit, and its answers must not move."""
    session = _claimed(client)

    status, answer = client.post(
        "/hooks/pre-edit", {"session_id": session.sid, "path": "plan.md", "agent_id": agent_id},
        principal=session.principal)

    assert status == 200 and answer.get("ok") is True, answer
    assert _agent_state_on(coordinator, "plan.md", session.sid) == MESIState.EXCLUSIVE


def test_an_opted_in_malformed_subagent_id_is_refused_on_an_untracked_path(
    coordinator, client: _Client
) -> None:
    """The malformed-id 400 comes ahead of the untracked exit, which would
    admit the request unchecked.

    Prevents the same request being refused on a tracked path and admitted on
    an untracked one."""
    session = _claimed(client)
    assert not coordinator.policy.is_tracked("notes.txt")

    answer = _opted_in(client, session, agent_id="bad id!", path="notes.txt")

    assert answer == _MALFORMED_SUBAGENT_REFUSAL, answer


def test_an_opted_in_malformed_subagent_id_with_no_principal_gets_the_malformed_id_refusal(
    coordinator, client: _Client
) -> None:
    """An opted-in pre-edit with a malformed subagent id and no principal
    header answers the malformed-id 400, not the principal-absent one: the id
    is checked first, as the effect fence checks it, so both coordinators
    answer the same body whatever principal the request carried."""
    never_claimed = str(uuid.uuid4())

    answer = client.post("/hooks/pre-edit", {
        "session_id": never_claimed, "path": "plan.md", "agent_id": "bad id!", "if_unheld": True,
    })

    assert answer == _MALFORMED_SUBAGENT_REFUSAL, answer


def test_an_opted_in_volume_incarnation_id_is_admitted(coordinator, client: _Client) -> None:
    """A 32-hex subagent id, the shape a volume incarnation sends, is well
    formed: its opted-in pre-edit of an unheld path is granted on its own
    composite row."""
    session = _claimed(client)
    incarnation = uuid.uuid4().hex

    status, answer = _opted_in(client, session, agent_id=incarnation)

    assert status == 200 and answer.get("ok") is True, answer
    assert _state(coordinator, "plan.md", session.composite(incarnation)) == MESIState.EXCLUSIVE


def test_a_holder_whose_heartbeat_stopped_refuses_until_the_sweep_reclaims_it(
    coordinator, client: _Client
) -> None:
    """A documented limit, pinned: the acquire path reclaims nothing, so a
    holder whose last heartbeat is long past still refuses an opted-in
    pre-edit on a coordinator whose sweep has not run. Once a sweep pass
    reclaims that holder, the same request is admitted.

    The holder is seeded through the registry with an ancient heartbeat; this
    server runs no sweep of its own, so the pass below is the only one."""
    caller = _claimed(client)
    holder_agent = session_to_agent_id(str(uuid.uuid4()))
    artifact_id = coordinator.registry.resolve_or_register("plan.md", content_hash=_hash("v1"))
    coordinator.service.write(agent_id=holder_agent, artifact_id=artifact_id, issued_at_tick=1)
    coordinator.registry.record_heartbeat(holder_agent, 41)

    assert _opted_in(client, caller) == _other_holder_refusal(holder_agent)
    assert _sweep(coordinator, int(time.time())) == 1
    status, answer = _opted_in(client, caller)
    assert status == 200 and answer.get("ok") is True, answer
    assert _agent_state_on(coordinator, "plan.md", caller.sid) == MESIState.EXCLUSIVE


def test_after_a_refusal_the_holder_commits_and_reads_fresh(
    coordinator, client: _Client
) -> None:
    """A refused opted-in pre-edit costs the holder nothing: its next commit
    lands one version up, and its next read is fresh, with no preemption
    notice.

    Prevents a refusal that left a trace the holder trips over, such as a
    revoked grant or a notice telling it it was preempted when it was not."""
    holder, caller = _claimed(client), _claimed(client)
    _take(client, holder)
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    version_before = coordinator.registry.get_artifact(artifact_id).version
    assert _opted_in(client, caller) == _other_holder_refusal(session_to_agent_id(holder.sid))

    _commit(client, holder)
    assert coordinator.registry.get_artifact(artifact_id).version == version_before + 1
    status, read = client.post(
        "/hooks/pre-read",
        {"session_id": holder.sid, "path": "plan.md", "content_hash": _hash("v2")},
        principal=holder.principal)
    assert status == 200 and read.get("status") == "fresh", read
    assert "preempt" not in json.dumps(read).lower(), read


def test_an_opted_in_refusal_decided_after_its_request_timed_out_is_not_counted(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A refusal whose holder check is held past the watchdog deadline: the
    caller is answered ``unavailable``, and the refusal the abandoned body
    reaches afterwards is not counted. The watchdog counts a late abort, not a
    late completion, and logs no CRITICAL about orphaned grants.

    Prevents the refusal counter, or the operator's late-completion alarm,
    reporting a decision the caller was never sent."""
    import ccs.adapters.claude_code.coordinator_server as mod

    holder, caller = _claimed(client), _claimed(client)
    _take(client, holder)
    caller_agent = session_to_agent_id(caller.sid)
    caplog.set_level(logging.CRITICAL, logger=mod.__name__)
    denials_before = _other_holder_denials(coordinator)
    delayed = _DelayedCall(
        monkeypatch, coordinator.service, "_refuse_other_holder",
        lambda artifact_id, agent_id: agent_id == caller_agent,
    )
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timeouts_before = coordinator._watchdog_timeouts_total
    aborts_before = coordinator._watchdog_late_aborts_total
    completions_before = coordinator._watchdog_late_completion_total

    answer = _opted_in(client, caller)
    assert delayed.entered.is_set(), "the caller's holder check never started"
    delayed.release()
    _await_abandoned_body_settled(
        coordinator, aborts_before=aborts_before, completions_before=completions_before)

    assert coordinator._watchdog_timeouts_total == timeouts_before + 1, (
        "the request did not time out, so this measured the undegraded route")
    assert answer == (200, mod._PRE_EDIT_UNAVAILABLE_RESPONSE)
    assert _other_holder_denials(coordinator) == denials_before
    assert coordinator._watchdog_late_aborts_total == aborts_before + 1
    assert coordinator._watchdog_late_completion_total == completions_before
    assert _late_completion_criticals(caplog) == 0
    assert _agent_state_on(coordinator, "plan.md", holder.sid) == MESIState.EXCLUSIVE
    assert _agent_state_on(coordinator, "plan.md", caller.sid) is None


def test_a_refusal_whose_handoff_key_read_outlives_its_deadline_is_a_late_abort(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """On a file with a transfer record, a refusal whose ``handoff`` key read
    is held past the watchdog deadline: the caller is answered
    ``unavailable``, the refusal is not counted, and the watchdog counts a
    late abort, not a late completion logged at CRITICAL.

    Prevents the refusal queuing its count before its last registry read. The
    count is queued last so that a deadline passing during that read finds
    nothing queued and the abandoned body aborts when it tries to queue it."""
    import ccs.adapters.claude_code.coordinator_server as mod

    giver, successor, bystander = _claimed(client), _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    _take(client, successor)
    caplog.set_level(logging.CRITICAL, logger=mod.__name__)
    denials_before = _other_holder_denials(coordinator)
    delayed = _DelayedCall(monkeypatch, mod, "_read_handoff", lambda *_args: True)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timeouts_before = coordinator._watchdog_timeouts_total
    aborts_before = coordinator._watchdog_late_aborts_total
    completions_before = coordinator._watchdog_late_completion_total

    answer = _opted_in(client, bystander)
    assert delayed.entered.is_set(), "the refusal's handoff key read never started"
    delayed.release()
    _await_abandoned_body_settled(
        coordinator, aborts_before=aborts_before, completions_before=completions_before)

    assert coordinator._watchdog_timeouts_total == timeouts_before + 1, (
        "the request did not time out, so this measured the undegraded route")
    assert answer == (200, mod._PRE_EDIT_UNAVAILABLE_RESPONSE)
    assert _other_holder_denials(coordinator) == denials_before
    assert coordinator._watchdog_late_aborts_total == aborts_before + 1
    assert coordinator._watchdog_late_completion_total == completions_before
    assert _late_completion_criticals(caplog) == 0
    assert _agent_state_on(coordinator, "plan.md", successor.sid) == MESIState.EXCLUSIVE
    assert _agent_state_on(coordinator, "plan.md", bystander.sid) is None


# --- an opted-in pre-edit with no principal: refused ahead of the gate --------
#
# An opted-in pre-edit that presents no principal gets the principal-absent
# 400 whether or not its session was ever claimed, on a tracked path or an
# untracked one. It is decided from the request alone, ahead of the
# caller-principal gate, so it reads no binding and never waits on the
# registry. A claimed session gets the bytes it got before, and a pre-edit
# without the opt-in from a session nobody claimed is still admitted. The rows
# after those pin what stays as it was on an untracked path, and the release
# rule a refused client follows on a strict one.


def _raw_pre_edit(client: _Client, body: dict, principal: str | None) -> tuple[int, bytes]:
    """``body`` posted to ``/hooks/pre-edit`` presenting ``principal``: the
    answer's status and exact bytes, so two answers compare byte for byte."""
    headers = dict(client.headers)
    if principal is not None:
        headers[_PRINCIPAL_HEADER] = principal
    request = urlrequest.Request(
        client.base + "/hooks/pre-edit", data=json.dumps(body).encode("utf-8"),
        method="POST", headers=headers)
    try:
        with urlrequest.urlopen(request, timeout=10) as resp:
            return resp.status, resp.read()
    except urlerror.HTTPError as e:
        return e.code, e.read()


def test_an_opted_in_pre_edit_with_no_principal_is_refused_from_a_session_nobody_claimed(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A session nobody claimed sends an opted-in pre-edit with no principal:
    it gets the principal-absent 400, counted as a refusal and not as an
    admission without a principal, decided without reading any binding. The
    holder keeps its grant.

    Prevents an opted-in request acting as an identity it never proved: the
    holder check admits the caller's own identity, so a request that could
    name any session nobody claimed could pass as that session's repeat."""
    holder = _claimed(client)
    _take(client, holder)
    never_claimed = str(uuid.uuid4())
    reads = _count_binding_reads(coordinator, monkeypatch)
    absent_before, refused_before = _principal_counts(coordinator)

    answer = client.post(
        "/hooks/pre-edit", {"session_id": never_claimed, "path": "plan.md", "if_unheld": True})

    assert answer == (400, _PRINCIPAL_ABSENT_REFUSAL), answer
    assert _principal_counts(coordinator) == (absent_before, refused_before + 1)
    assert reads == [], f"the refusal read a binding: {reads}"
    assert _agent_state_on(coordinator, "plan.md", holder.sid) == MESIState.EXCLUSIVE
    assert _agent_state_on(coordinator, "plan.md", never_claimed) is None


def test_an_opted_in_pre_edit_with_no_principal_is_refused_on_an_untracked_path(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The same refusal on a path the policy does not track: the 400 comes
    ahead of the untracked exit, which would admit the request unchecked.

    Prevents the rule holding on some paths only: the same request from the
    same client would be refused on a tracked path and admitted on an
    untracked one."""
    never_claimed = str(uuid.uuid4())
    assert not coordinator.policy.is_tracked("notes.txt")
    reads = _count_binding_reads(coordinator, monkeypatch)
    refused_before = _refused_count(coordinator)

    answer = client.post(
        "/hooks/pre-edit", {"session_id": never_claimed, "path": "notes.txt", "if_unheld": True})

    assert answer == (400, _PRINCIPAL_ABSENT_REFUSAL), answer
    assert _refused_count(coordinator) == refused_before + 1
    assert reads == [], f"the refusal read a binding: {reads}"


@pytest.mark.parametrize(
    ("principal", "subagent"),
    [(None, None), ("", None), (None, "sub1")],
    ids=["no-header", "empty-header", "subagent-no-header"],
)
def test_a_claimed_sessions_opted_in_pre_edit_with_no_principal_gets_todays_refusal_bytes(
    principal: str | None, subagent: str | None, coordinator, client: _Client
) -> None:
    """A claimed session's opted-in pre-edit without its principal -- no
    header, an empty one, or from one of its subagents -- answers the
    principal-absent 400 byte for byte as the same request without the
    opt-in does, and each counts one refusal.

    Prevents the opt-in giving a claimed session a refusal of its own: a
    client classifies the 400 by its ``reason`` and recovers by claiming
    again with its stored nonce, so a new reason or text would break that
    recovery for exactly the writers that opt in."""
    who = _claimed(client)
    body = {"session_id": who.sid, "path": "plan.md"}
    if subagent is not None:
        body["agent_id"] = subagent
    refused_before = _refused_count(coordinator)

    opted_in = _raw_pre_edit(client, {**body, "if_unheld": True}, principal)
    ordinary = _raw_pre_edit(client, body, principal)

    assert opted_in == ordinary, (opted_in, ordinary)
    assert (opted_in[0], json.loads(opted_in[1])) == (400, _PRINCIPAL_ABSENT_REFUSAL)
    assert _refused_count(coordinator) == refused_before + 2


def test_a_claimed_sessions_opted_in_pre_edit_with_no_principal_is_refused_at_once_on_a_cold_cache(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With the principal cache empty, as a restart leaves it, and the
    registry lock held, a claimed session's opted-in pre-edit without its
    principal still gets the 400 within the gate bound, with no binding read
    and no watchdog timeout.

    Prevents the refusal waiting on the store: decided at the gate, it would
    first have to read whether the session is bound, and under contention it
    would answer ``unavailable`` instead, which tells the client to release
    and back off rather than to present its principal."""
    import ccs.adapters.claude_code.coordinator_server as mod

    who = _claimed(client)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    with coordinator.service._caller_principal_lock:
        coordinator.service._caller_principals.clear()
    reads = _count_binding_reads(coordinator, monkeypatch)
    timeouts_before = coordinator._watchdog_timeouts_total
    refused_before = _refused_count(coordinator)

    with _HeldRegistryLock(coordinator) as held:
        answer = _Background(
            client, "/hooks/pre-edit",
            {"session_id": who.sid, "path": "plan.md", "if_unheld": True})
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        held.release()
    response = answer.result()

    assert answered, "no answer while the registry lock was held"
    assert response == (400, _PRINCIPAL_ABSENT_REFUSAL), response
    assert reads == [], f"the refusal read a binding: {reads}"
    assert coordinator._watchdog_timeouts_total == timeouts_before
    assert _refused_count(coordinator) == refused_before + 1


def test_an_opted_in_pre_edits_blank_principal_is_absent_and_a_wrong_one_foreign(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A principal header of spaces arrives empty, because the HTTP server
    strips a header value's leading whitespace, so an opted-in pre-edit
    carrying one gets the principal-absent 400 without a binding read. A
    non-empty principal nobody minted goes on to the gate, which reads the
    binding and refuses it as foreign.

    Pins how a blank header is classified, and that only an absent principal
    is refused ahead of the gate: a wrong one still gets the foreign refusal,
    which tells the client to claim again."""
    never_claimed = str(uuid.uuid4())
    body = {"session_id": never_claimed, "path": "plan.md", "if_unheld": True}
    reads = _count_binding_reads(coordinator, monkeypatch)

    blank = client.post("/hooks/pre-edit", body, principal="   ")
    reads_for_blank = list(reads)
    wrong = client.post("/hooks/pre-edit", body, principal=_NEVER_MINTED_PRINCIPAL)

    assert blank == (400, _PRINCIPAL_ABSENT_REFUSAL), blank
    assert reads_for_blank == [], f"the blank header's refusal read a binding: {reads_for_blank}"
    assert wrong == (400, _PRINCIPAL_FOREIGN_REFUSAL), wrong
    assert reads, "the wrong principal never reached the gate's binding read"


@pytest.mark.parametrize("if_unheld", [_ABSENT, "true"], ids=["absent", "string-true"])
def test_a_pre_edit_without_the_opt_in_from_a_session_nobody_claimed_is_still_admitted(
    if_unheld: object, coordinator, client: _Client
) -> None:
    """A session nobody claimed, presenting no principal, whose pre-edit
    leaves ``if_unheld`` out or sends the string ``"true"``, is admitted as
    before: it takes the grant, displaces the holder, and counts as an
    admission without a principal, not as a refusal.

    Prevents the principal rule reaching clients that predate the principal:
    the shipped hook client sends none and reads a 400 as an allow, so
    refusing it would only leave its edits uncoordinated."""
    holder = _claimed(client)
    _take(client, holder)
    never_claimed = str(uuid.uuid4())
    body = {"session_id": never_claimed, "path": "plan.md"}
    if if_unheld is not _ABSENT:
        body["if_unheld"] = if_unheld
    absent_before, refused_before = _principal_counts(coordinator)

    status, answer = client.post("/hooks/pre-edit", body)

    assert status == 200 and answer.get("ok") is True, answer
    assert _principal_counts(coordinator) == (absent_before + 1, refused_before)
    assert _agent_state_on(coordinator, "plan.md", never_claimed) == MESIState.EXCLUSIVE
    assert _agent_state_on(coordinator, "plan.md", holder.sid) == MESIState.INVALID


def test_an_opted_in_pre_edit_on_a_held_path_that_was_untracked_is_admitted_unchecked(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A documented limit, pinned: once a held, non-strict path is untracked,
    an opted-in pre-edit presenting its principal is admitted with a bare
    ``{"ok": true}``. The write, and the holder check inside it, never run,
    and the holder keeps its grant: the contract covers tracked paths only."""
    holder, caller = _claimed(client), _claimed(client)
    _take(client, holder)
    status, untracked = client.post("/policy/untrack", {"paths": ["plan.md"]})
    assert status == 200 and untracked["removed"] == ["plan.md"], untracked
    writes: list[uuid.UUID] = []
    real_write = coordinator.service.write

    def recording(**kwargs: Any) -> Any:
        writes.append(kwargs["agent_id"])
        return real_write(**kwargs)

    monkeypatch.setattr(coordinator.service, "write", recording)

    assert _opted_in(client, caller) == (200, {"ok": True})
    assert writes == [], "the untracked path reached the write"
    assert _agent_state_on(coordinator, "plan.md", holder.sid) == MESIState.EXCLUSIVE
    assert _agent_state_on(coordinator, "plan.md", caller.sid) is None


def test_a_held_strict_path_listed_as_ignored_stays_tracked_and_refuses(tmp_path: Path) -> None:
    """A strict path stays tracked even when ``ignored.yaml`` lists it, so an
    opted-in pre-edit of it while another agent holds it is refused with
    ``other_holder``, naming the holder. The advice to opt in on strict paths
    rests on this."""
    (tmp_path / ".coherence").mkdir()
    (tmp_path / ".coherence" / "strict_mode.yaml").write_text("- plan.md\n")
    (tmp_path / ".coherence" / "ignored.yaml").write_text("- plan.md\n")
    server = CoordinatorHTTPServer(tmp_path, port=0, instance_id="test-instance")
    server.serve_in_thread()
    try:
        client = _Client("127.0.0.1", server.port, load_secret(server.coordinator_root))
        assert server.policy.is_tracked("plan.md"), "the ignore entry won over strict mode"
        holder, caller = _claimed(client), _claimed(client)
        _take(client, holder)

        assert _opted_in(client, caller) == _other_holder_refusal(session_to_agent_id(holder.sid))
        assert _agent_state_on(server, "plan.md", holder.sid) == MESIState.EXCLUSIVE
    finally:
        server.shutdown()


def test_an_untracked_opted_in_pre_edit_whose_re_grounding_times_out_answers_the_bare_admit(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An opted-in pre-edit of an untracked path, with a re-grounding delivery
    armed for its session and that delivery timing out, answers the bare
    ``{"ok": true}`` and counts one watchdog timeout.

    Pins that the opt-in's ``unavailable`` answer belongs to the holder
    decision: on an untracked path no holder is checked, so a timed-out
    delivery degrades to the admit the path gives without one."""
    import ccs.adapters.claude_code.coordinator_server as mod

    caller = _claimed(client)
    coordinator.mark_compact_pending(caller.sid)

    def slow_build(coord: Any, sid_arg: str, *, abort: Any = None) -> Any:
        time.sleep(1.0)
        return ("never reaches the client", True)

    monkeypatch.setattr(mod, "_build_session_start_context", slow_build)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timeouts_before = coordinator._watchdog_timeouts_total

    answer = _opted_in(client, caller, path="notes.txt")

    assert answer == (200, {"ok": True}), answer
    assert coordinator._watchdog_timeouts_total == timeouts_before + 1


def test_on_a_strict_path_a_release_after_unavailable_changes_nothing_for_that_identity(
    strict_plan_coordinator, strict_plan_client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The release a client makes after ``unavailable``, on a strict path that
    has a version: the abandoned work took no grant, so the failed post-edit
    answers ``released: true`` and changes nothing, making no row for the
    caller (#513), and the same identity's next opted-in pre-edit is admitted
    while nobody holds the file.

    Pins that the release costs the client nothing: it used to leave the
    caller INVALID, and as a deny never re-grants the identity it denies,
    every later pre-edit and read under it got the strict deny."""
    import ccs.adapters.claude_code.coordinator_server as mod

    coordinator, client = strict_plan_coordinator, strict_plan_client
    writer, caller = _claimed(client), _claimed(client)
    _take(client, writer)
    _commit(client, writer)
    status, stopped = client.post(
        "/hooks/session-stop", {"session_id": writer.sid}, principal=writer.principal)
    assert status == 200 and stopped.get("ok") is True, stopped
    request = {"session_id": caller.sid, "path": "plan.md", "if_unheld": True}
    full_deadline = mod.HANDLER_TIMEOUT_SEC
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timed_out = _timed_out_in_its_work(coordinator, client, (request, caller.principal))
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", full_deadline)
    assert timed_out == mod._PRE_EDIT_UNAVAILABLE_RESPONSE

    released = client.post(
        "/hooks/post-edit", {"session_id": caller.sid, "path": "plan.md", "success": False},
        principal=caller.principal)
    assert released == (200, {"ok": True, "released": True}), released
    assert _agent_state_on(coordinator, "plan.md", caller.sid) is None

    status, admitted = client.post("/hooks/pre-edit", request, principal=caller.principal)
    assert status == 200 and admitted.get("ok") is True, admitted
    assert _agent_state_on(coordinator, "plan.md", caller.sid) == MESIState.EXCLUSIVE


# --- the gate's store read RAISES: the route's own internal-error answer ------
#
# The lookup can raise something that is neither a refusal nor the watchdog's
# timeout -- a registry read failing (``sqlite3.OperationalError`` once
# ``busy_timeout`` elapses, a closed store). Inside a work body that exception
# is turned into the route's HTTP 200 internal-error envelope; the gate must
# answer the SAME thing, because a degrade-mode CoherentVolume reads a 500 as
# an unanswered request and writes with no grant, where the typed 200 raises.

#: FROZEN duplicate of the internal-error envelope every route but the effect
#: fence answers when its work raised (the type name is the exception's).
_INTERNAL_ERROR_ENVELOPE = {"ok": False, "reason": "internal: OperationalError"}
#: FROZEN duplicate of the effect fence's own answer for a raise: a HOLD, so a
#: client branching on ``verdict`` reads an answer, never a shape with none.
_FENCE_INTERNAL_HOLD_ENVELOPE = {
    "verdict": "hold", "reason": "version_unconfirmed", "degraded": True,
    "held_by": "handler_error",
}
_FENCE_ROUTE = ("POST", "/hooks/effect-fence")
#: FROZEN duplicates of the basis routes' answers for a raise: a hold each, the
#: check's saying nothing ran and the commit's that its outcome is unknown,
#: since the raise may follow a win.
_BASIS_CHECK_INTERNAL_HOLD_ENVELOPE = {
    "answer": "hold", "moved": [], "reason": "version_unconfirmed", "recovery": "retry",
    "degraded": True, "held_by": "handler_error",
}
_BASIS_COMMIT_INTERNAL_HOLD_ENVELOPE = {
    "answer": "hold", "moved": [], "reason": "commit_unconfirmed", "degraded": True,
    "held_by": "handler_error",
}
#: The service call each basis route's work body makes.
_BASIS_SERVICE_CALL = {
    ("POST", "/basis/check"): "check_basis",
    ("POST", "/basis/commit"): "commit_if_basis",
}


def _fail_binding_reads(coordinator, monkeypatch: pytest.MonkeyPatch) -> None:
    """Every durable-store read of a caller-principal binding raises the
    registry's own transient error -- what a ``busy_timeout`` overrun raises."""
    import sqlite3

    def failing(identity):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(coordinator.registry, "get_caller_principal", failing)


def _fail_work_body(
    route: tuple[str, str], coordinator, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Make ``route``'s WORK BODY raise the same registry error the gate's
    lookup raises in the tests below. The effect fence catches inside its own
    body (it owns that arm), so its verdict is what raises; a basis route's
    service call raises inside its work body, which lets it reach the
    wrapper; every other route lets the exception reach the wrapper, so the
    watchdog call is what raises."""
    import sqlite3

    import ccs.adapters.claude_code.coordinator_server as mod

    def raising(*_args, **_kwargs):
        raise sqlite3.OperationalError("database is locked")

    if route == _FENCE_ROUTE:
        monkeypatch.setattr(mod, "_effect_fence_verdict", raising)
    elif route in _BASIS_SERVICE_CALL:
        monkeypatch.setattr(coordinator.service, _BASIS_SERVICE_CALL[route], raising)
    else:
        monkeypatch.setattr(coordinator, "run_with_watchdog", raising)


@pytest.mark.parametrize("route", _GATED_ROUTES, ids=lambda r: r[1].strip("/"))
def test_a_gate_whose_store_read_raises_answers_exactly_its_routes_failed_work_body(
    route: tuple[str, str], coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On every route whose gate can read the registry, a lookup that RAISES a
    non-refusal, non-timeout error answers byte-for-byte what the same route
    answers when its WORK BODY raises that error: HTTP 200 and the route's
    internal-error envelope, never the dispatcher's 500.

    Prevents the gate and the body answering one failure in two shapes. The
    hook client and the library read any non-200 as "no coordinator" and
    degrade: a degrade-mode ``CoherentVolume`` answered 500 on pre-edit skips
    its grant check and writes with no grant and no peer invalidation, where
    the typed 200 raises ``StaleView`` in both modes. The first half drives
    the gate: a never-claimed session on a require-class route, a never-minted
    principal on an accept-class one, each a cold-cache lookup. The control
    drives the body instead, for a claimed session the gate decides from the
    cache, so the two answers come from the two arms."""
    _, path = route
    posture = _EXPECTED_ROUTE_POSTURE[route]
    never_claimed = str(uuid.uuid4())
    presented = None if posture == "require" else _NEVER_MINTED_PRINCIPAL
    timeouts_before = coordinator._watchdog_timeouts_total
    with monkeypatch.context() as gate_only:
        _fail_binding_reads(coordinator, gate_only)
        gate_raised = client.post(path, _degrade_body(route, never_claimed), principal=presented)
    assert gate_raised[0] == 200, f"{path}: the gate's raise reached the dispatcher: {gate_raised}"

    claimed = str(uuid.uuid4())
    principal = _explicit_claim(client, claimed)
    # pre-grep answers "fresh" before its work body when the store knows no
    # tracked artifact under the search root.
    coordinator.registry.resolve_or_register("plan.md", content_hash=_hash("seed"))
    _fail_work_body(route, coordinator, monkeypatch)
    body_raised = client.post(path, _degrade_body(route, claimed), principal=principal)
    assert body_raised[0] == 200 and body_raised[1] != {"ok": True}, (
        f"{path}: the control never reached its work body, so it compares nothing")
    assert gate_raised == body_raised, (
        f"{path}: a raising gate answered {gate_raised!r}, "
        f"a raising work body {body_raised!r}")
    assert coordinator._watchdog_timeouts_total == timeouts_before, "a raise is not a timeout"


@pytest.mark.parametrize(
    ("route", "presented", "envelope"),
    [
        (("POST", "/hooks/pre-edit"), None, _INTERNAL_ERROR_ENVELOPE),
        (("POST", "/hooks/pre-read"), _NEVER_MINTED_PRINCIPAL, _INTERNAL_ERROR_ENVELOPE),
        (_FENCE_ROUTE, None, _FENCE_INTERNAL_HOLD_ENVELOPE),
        (("POST", "/basis/check"), _NEVER_MINTED_PRINCIPAL, _BASIS_CHECK_INTERNAL_HOLD_ENVELOPE),
        (("POST", "/basis/commit"), None, _BASIS_COMMIT_INTERNAL_HOLD_ENVELOPE),
    ],
    ids=["pre-edit", "pre-read-with-a-principal", "effect-fence", "basis-check", "basis-commit"],
)
def test_a_gate_whose_store_read_raises_answers_the_typed_envelope_and_changes_nothing(
    route: tuple[str, str], presented: str | None, envelope: dict,
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The envelope a raising gate answers, pinned as a frozen literal -- the
    ``{ok: false, reason: "internal: <Type>"}`` a client raises on, and the
    fence's hold -- and what it leaves behind: no artifact row, no session,
    no grant (the request was neither admitted nor refused, so neither
    principal counter moves), one ERROR log record carrying the traceback,
    and no principal in the log or the body (R5). A fence hold reached this
    way is counted as a hold, as the body's own internal hold is."""
    import logging

    _, path = route
    sid = str(uuid.uuid4())
    caplog.set_level(logging.ERROR, logger="ccs.adapters.claude_code.coordinator_server")
    counts_before = _principal_counts(coordinator)
    holds_before = coordinator.counters_snapshot()["effect_fence_holds_total"]
    _fail_binding_reads(coordinator, monkeypatch)

    response = client.post(path, _degrade_body(route, sid), principal=presented)

    assert response == (200, envelope)
    assert coordinator.registry.lookup_artifact_id_by_name("plan.md") is None, (
        "the work body ran: it seeded the artifact")
    assert session_to_agent_id(sid) not in dict(coordinator.agent_names_snapshot()), (
        "the handler registered the session past a failed gate")
    assert _principal_counts(coordinator) == counts_before, (
        "a gate that decided nothing counted an admission or a refusal")
    expected_holds = holds_before + (1 if route == _FENCE_ROUTE else 0)
    assert coordinator.counters_snapshot()["effect_fence_holds_total"] == expected_holds
    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1 and errors[0].exc_info is not None, (
        "the failure was not logged with its traceback")
    assert path in errors[0].getMessage(), "the log does not name the route"
    if presented is not None:
        assert presented not in caplog.text and presented not in json.dumps(response[1]), (
            "a presented principal reached the log or the body")


def test_a_never_claimed_session_is_answered_without_touching_the_registry(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Once the durable store has said a session is unbound, the service keeps
    that answer: later requests naming the session read no registry at all in
    the gate, so registry contention neither slows nor degrades an answer the
    route itself gives without the registry -- here the untracked fast path,
    registry-free by design (R8).

    Prevents every request of a client that never claims (KTD15) paying a
    store read in the gate: bounded by the watchdog, that read still turns the
    fast path's own answer into a degraded one whenever the lock is busy."""
    import ccs.adapters.claude_code.coordinator_server as mod

    sid = str(uuid.uuid4())
    untracked = {"session_id": sid, "path": "notes/untracked.txt"}
    assert client.post("/hooks/pre-edit", untracked) == (200, {"ok": True})
    reads = _count_binding_reads(coordinator, monkeypatch)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timeouts_before = coordinator._watchdog_timeouts_total

    with _HeldRegistryLock(coordinator) as held:
        answer = _Background(client, "/hooks/pre-edit", untracked)
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        held.release()
    assert answered, "the second request waited on the registry lock"
    assert answer.result() == (200, {"ok": True}), (
        "the untracked fast path's own answer, not a degraded one")
    assert coordinator._watchdog_timeouts_total == timeouts_before

    for body in (untracked, {**untracked, "success": False}):
        route = "/hooks/pre-edit" if "success" not in body else "/hooks/post-edit"
        assert client.post(route, body) == (200, {"ok": True})
    assert reads == [], f"the gate read the store for a session it already knew: {reads}"


def test_a_claim_replaces_the_cached_unbound_answer_for_its_session(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The cached UNBOUND answer lasts only until the session is claimed: from
    the first request after the claim, the same request without the principal
    is refused as absent, and the principal is admitted.

    Prevents the negative cache outliving the bind. The session's own client
    claims it -- through this coordinator, the only writer of bindings -- and a
    stale UNBOUND answer would keep admitting absent-principal requests naming
    it as an older client's, the #188 case the require class exists to refuse,
    while refusing the claimed client's own principal as foreign. The first
    half proves the answer really was cached (a second absent request reads no
    store), so the second half tests the replacement of a real cache entry."""
    sid = str(uuid.uuid4())
    reads = _count_binding_reads(coordinator, monkeypatch)
    for _ in range(2):
        status, body = client.post("/hooks/session-stop", {"session_id": sid})
        assert status == 200 and body["ok"] is True, body
    assert len(reads) == 1, f"the UNBOUND answer was not cached: {len(reads)} store reads"

    principal = _explicit_claim(client, sid)
    assert client.post("/hooks/session-stop", {"session_id": sid}) == (
        400, _PRINCIPAL_ABSENT_REFUSAL)
    status, body = client.post("/hooks/session-stop", {"session_id": sid}, principal=principal)
    assert status == 200 and body["ok"] is True, body


def test_a_refusal_the_store_lookup_decides_is_still_a_400_that_changes_nothing(
    tmp_path: Path,
) -> None:
    """After a restart the service's cache is empty, so a request naming a
    session claimed before it is decided by the store lookup -- which runs in
    the watchdog pool, off the request thread. A refusal decided there is the
    same HTTP 400 with its typed reason, never a hold and never degraded; the
    refused pre-edit seeds nothing, registers nothing and times nothing out;
    and the session's principal is then admitted.

    Prevents the bounded lookup changing what it decides: a refusal turned
    into the degraded envelope would ADMIT the edit (pre-edit degrades to
    ``ok: true``) for the claimed session whose principal is absent -- the
    #188 case again -- and a lookup made back on the request thread would
    reopen the unbounded wait."""
    sid = str(uuid.uuid4())
    before = _restart_on(tmp_path, "gate-before-restart")
    try:
        secret = load_secret(before.coordinator_root)
        assert secret is not None
        principal = _explicit_claim(_Client("127.0.0.1", before.port, secret), sid)
    finally:
        before.shutdown()

    after = _restart_on(tmp_path, "gate-after-restart")
    try:
        secret = load_secret(after.coordinator_root)
        assert secret is not None
        client = _Client("127.0.0.1", after.port, secret)
        reads: list[str] = []
        real = after.registry.get_caller_principal

        def recording(identity):
            reads.append(threading.current_thread().name)
            return real(identity)

        after.registry.get_caller_principal = recording
        timeouts_before = after._watchdog_timeouts_total
        body = {"session_id": sid, "path": "plan.md"}

        assert client.post("/hooks/pre-edit", body) == (400, _PRINCIPAL_ABSENT_REFUSAL)
        assert reads and all(name.startswith("coord-wd") for name in reads), (
            f"the gate read the store on the request thread: {reads}")
        assert after._watchdog_timeouts_total == timeouts_before
        assert after.registry.lookup_artifact_id_by_name("plan.md") is None
        assert session_to_agent_id(sid) not in dict(after.agent_names_snapshot())

        status, admitted = client.post("/hooks/pre-edit", body, principal=principal)
        assert (status, admitted) == (200, {"ok": True}), admitted
    finally:
        after.shutdown()


def test_the_gate_and_the_work_body_share_one_watchdog_deadline(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A request whose gate spent part of the watchdog budget reading the
    store gives its work body only what is left: a work body that then blocks
    is answered at the ONE deadline, not at the lookup's time plus a fresh one.

    Prevents bounding the gate by turning a request into one that waits up to
    twice the watchdog -- past the hook's own 5s budget, where the hook client
    gives up on its own and a work body not yet aborted can still land state
    the caller was never told about. The store read is made slow by a stand-in
    that answers "unbound" after a delay WITHOUT the registry lock, so the lock
    this test holds blocks only the work body."""
    import ccs.adapters.claude_code.coordinator_server as mod

    deadline = 1.0
    lookup_delay = 0.7 * deadline

    def slow_unbound(identity):
        time.sleep(lookup_delay)
        return None

    monkeypatch.setattr(coordinator.registry, "get_caller_principal", slow_unbound)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", deadline)
    timeouts_before = coordinator._watchdog_timeouts_total
    with _HeldRegistryLock(coordinator) as held:
        started = time.monotonic()
        answer = _Background(
            client, "/hooks/pre-edit", {"session_id": str(uuid.uuid4()), "path": "plan.md"})
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        waited = time.monotonic() - started
        held.release()

    assert answered, f"no answer within {_GATE_ANSWER_BOUND_SEC}s"
    assert answer.result() == (200, mod._PRE_EDIT_DEGRADED_RESPONSE)
    assert coordinator._watchdog_timeouts_total == timeouts_before + 1
    # One deadline answers at ~1.0s; a fresh one for the body at ~0.7 + 1.0s.
    assert waited < deadline + lookup_delay / 2, (
        f"answered after {waited:.2f}s: the work body got a fresh {deadline}s "
        f"after a {lookup_delay:.2f}s gate lookup, not what was left of one deadline")


def test_the_fast_path_delivery_gets_only_what_the_gate_left_of_the_deadline(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The untracked fast path runs work under the watchdog too -- the deferred
    re-grounding delivery, when the session has compact-pending armed -- and
    that delivery also gets only what the gate's store lookup left of the ONE
    deadline.

    Prevents the fast path's call site starting a fresh deadline after the
    gate, which the test above cannot see: it pins the tracked work body's call
    site only. The path is reachable by a client that never claims (KTD15): its
    session-start after a compaction arms compact-pending, and its pre-edit on
    an untracked path then has the gate read the store and the delivery walk
    the registry -- with two budgets, up to twice the watchdog, past the hook's
    own 5s budget. The store read is the same lock-free slow stand-in as
    above, so the lock this test holds blocks only the delivery."""
    import ccs.adapters.claude_code.coordinator_server as mod

    deadline = 1.0
    lookup_delay = 0.7 * deadline

    def slow_unbound(identity):
        time.sleep(lookup_delay)
        return None

    sid = str(uuid.uuid4())
    coordinator.mark_compact_pending(sid)
    assert coordinator.has_compact_pending(sid)
    monkeypatch.setattr(coordinator.registry, "get_caller_principal", slow_unbound)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", deadline)
    timeouts_before = coordinator._watchdog_timeouts_total
    with _HeldRegistryLock(coordinator) as held:
        started = time.monotonic()
        answer = _Background(
            client, "/hooks/pre-edit", {"session_id": sid, "path": "notes/untracked.txt"})
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        waited = time.monotonic() - started
        held.release()

    assert answered, f"no answer within {_GATE_ANSWER_BOUND_SEC}s"
    assert answer.result() == (200, {"ok": True}), (
        "the gate admitted the session and the fast path answered its bare body")
    assert coordinator._watchdog_timeouts_total == timeouts_before + 1, (
        "the delivery never timed out, so this measured nothing about its deadline")
    # One deadline answers at ~1.0s; a fresh one for the delivery at ~0.7 + 1.0s.
    assert waited < deadline + lookup_delay / 2, (
        f"answered after {waited:.2f}s: the fast-path delivery got a fresh {deadline}s "
        f"after a {lookup_delay:.2f}s gate lookup, not what was left of one deadline")


def test_a_work_body_whose_deadline_has_already_passed_is_never_submitted(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When the request's watchdog deadline has passed by the time its work
    body would start, the body is not submitted at all: the request answers the
    route's degraded envelope, counts one watchdog timeout, and nothing runs
    afterwards.

    Prevents ``run_with_watchdog`` submitting the body anyway with a token
    wait. The caller is told "degraded" at once while the body runs with nobody
    waiting for it -- for pre-edit it seeds the artifact and can land an
    EXCLUSIVE grant the agent never learns of, the late completion the A6 abort
    exists to prevent. The gate's store lookup starts the deadline (a session
    nobody claimed, which the cache cannot answer), and a registration made
    slow on the request thread spends the rest of it before the body."""
    from concurrent.futures import Future
    from concurrent.futures import wait as futures_wait

    import ccs.adapters.claude_code.coordinator_server as mod

    deadline = 0.5
    real_register = coordinator.register_session

    def register_past_the_deadline(*args, **kwargs):
        time.sleep(deadline + 0.2)
        return real_register(*args, **kwargs)

    submitted: list[Future] = []
    real_submit = coordinator._watchdog.submit

    def recording_submit(fn, *args, **kwargs):
        future = real_submit(fn, *args, **kwargs)
        submitted.append(future)
        return future

    monkeypatch.setattr(coordinator, "register_session", register_past_the_deadline)
    monkeypatch.setattr(coordinator._watchdog, "submit", recording_submit)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", deadline)
    timeouts_before = coordinator._watchdog_timeouts_total

    response = client.post(
        "/hooks/pre-edit", {"session_id": str(uuid.uuid4()), "path": "plan.md"})

    assert response == (200, mod._PRE_EDIT_DEGRADED_RESPONSE), response
    assert coordinator._watchdog_timeouts_total == timeouts_before + 1
    _, still_running = futures_wait(submitted, timeout=_ABANDONED_BODY_SETTLE_SEC)
    assert not still_running, (
        f"timed out after {_ABANDONED_BODY_SETTLE_SEC}s waiting for the work submitted "
        f"to the watchdog pool to finish")
    assert coordinator.registry.lookup_artifact_id_by_name("plan.md") is None, (
        "the work body ran after its deadline had passed: it seeded plan.md")
    assert len(submitted) == 1, (
        f"{len(submitted)} submissions to the watchdog pool: the gate's store lookup, "
        f"then a work body submitted after its deadline had passed")


def test_a_cached_identity_is_admitted_on_the_request_thread_not_in_the_watchdog_pool(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A session the service's binding cache knows is decided on the request
    thread: with every watchdog worker stuck on the registry lock, a claimed
    session's untracked pre-edit still answers the fast path's own
    ``{ok: true}`` at once and counts no timeout.

    Prevents the gate taking every lookup through the watchdog pool. The cache
    would still decide, but only once a worker came free, so while work bodies
    blocked on registry contention fill the pool, a request the route answers
    without the registry at all (the untracked fast path, R8) waits out the
    deadline and degrades. The pool is shown to be full before the request is
    sent -- every worker started and none free to run a no-op -- because with a
    free worker the lookup would get through at once and this would measure
    nothing."""
    from concurrent.futures import wait as futures_wait

    import ccs.adapters.claude_code.coordinator_server as mod

    free_worker_grace_sec = 0.2
    workers = mod._WATCHDOG_POOL_SIZE
    blockers = [(s, _explicit_claim(client, s)) for s in (str(uuid.uuid4()) for _ in range(workers))]
    sid = str(uuid.uuid4())
    principal = _explicit_claim(client, sid)
    # Shortened only after the claims, which run through the watchdog too.
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)

    with _HeldRegistryLock(coordinator) as held:
        stuck = [
            _Background(client, "/hooks/pre-edit", {"session_id": s, "path": "plan.md"}, p)
            for s, p in blockers
        ]
        for request in stuck:
            assert request.answered_within(_GATE_ANSWER_BOUND_SEC), (
                f"timed out after {_GATE_ANSWER_BOUND_SEC}s waiting for a blocker's "
                f"degraded answer")
            assert request.result() == (200, mod._PRE_EDIT_DEGRADED_RESPONSE), (
                "a blocker's work body did not time out on the registry lock")
        no_op = coordinator._watchdog.submit(lambda: None)
        ran, _ = futures_wait([no_op], timeout=free_worker_grace_sec)
        assert not ran and len(coordinator._watchdog._threads) == workers, (
            "a watchdog worker was still free, so a lookup sent through the pool "
            "would not have waited: this measures nothing")
        timeouts_before = coordinator._watchdog_timeouts_total
        started = time.monotonic()
        answer = _Background(
            client, "/hooks/pre-edit", {"session_id": sid, "path": "notes/untracked.txt"},
            principal)
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        waited = time.monotonic() - started
        held.release()

    assert answered, f"timed out after {_GATE_ANSWER_BOUND_SEC}s waiting for the answer"
    assert answer.result() == (200, {"ok": True}), (
        f"after {waited:.2f}s, the fast path's own answer, not a degraded one: the gate "
        f"queued a cached identity's decision behind the stuck watchdog workers")
    assert coordinator._watchdog_timeouts_total == timeouts_before
    drained, _ = futures_wait([no_op], timeout=_ABANDONED_BODY_SETTLE_SEC)
    assert drained, (
        f"timed out after {_ABANDONED_BODY_SETTLE_SEC}s waiting for the watchdog pool "
        f"to drain once the registry lock was released")


def _pre_edit_with(client: _Client, sid: str, principal: str, path: str) -> None:
    status, body = client.post(
        "/hooks/pre-edit", {"session_id": sid, "path": path}, principal=principal
    )
    assert status == 200 and body.get("ok") is not False, body


def test_session_stop_without_a_principal_leaves_a_peers_grant_standing(
    coordinator, client: _Client
) -> None:
    """The #188 reproduction on the route surface: a stop naming a peer's
    session with no principal does not release the peer's EXCLUSIVE grant.
    The forger deliberately does not present the peer's principal — on the
    hook surface a principal is readable from ``.coherence/``, so that
    abstention is exactly what this check can enforce. Asserts the grant
    STANDS afterwards, not merely that an error came back; the control shows
    the same stop with the peer's own principal does release it."""
    peer = str(uuid.uuid4())
    peer_principal = _explicit_claim(client, peer)
    _pre_edit_with(client, peer, peer_principal, "plan.md")
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    peer_agent = session_to_agent_id(peer)
    assert coordinator.registry.get_state_map(artifact_id)[peer_agent] == MESIState.EXCLUSIVE

    status, body = client.post(
        "/hooks/session-stop", {"session_id": peer}, principal=None
    )
    assert (status, body) == (400, _PRINCIPAL_ABSENT_REFUSAL)
    assert coordinator.registry.get_state_map(artifact_id)[peer_agent] == MESIState.EXCLUSIVE

    status, body = client.post(
        "/hooks/session-stop", {"session_id": peer}, principal=peer_principal
    )
    assert status == 200 and body["released_artifacts"] == ["plan.md"]
    assert coordinator.registry.get_state_map(artifact_id)[peer_agent] != MESIState.EXCLUSIVE


def test_session_stop_naming_a_peer_under_the_callers_own_principal_is_refused(
    coordinator, client: _Client
) -> None:
    """A caller holding a principal of its OWN cannot spend it on a peer's
    session: the principal is bound to one identity, so naming another is
    foreign, and the peer's grant stands."""
    peer, caller = str(uuid.uuid4()), str(uuid.uuid4())
    peer_principal = _explicit_claim(client, peer)
    caller_principal = _explicit_claim(client, caller)
    _pre_edit_with(client, peer, peer_principal, "plan.md")
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")

    status, body = client.post(
        "/hooks/session-stop", {"session_id": peer}, principal=caller_principal
    )
    assert (status, body) == (400, _PRINCIPAL_FOREIGN_REFUSAL)
    assert (
        coordinator.registry.get_state_map(artifact_id)[session_to_agent_id(peer)]
        == MESIState.EXCLUSIVE
    )


def test_post_edit_under_a_forged_identity_records_no_attribution(
    coordinator, client: _Client
) -> None:
    """A commit naming a peer's session without the peer's principal bumps
    nothing and records no ``last_writer_id`` — neither with no principal nor
    with the caller's own. The control commits with the peer's principal and
    records the peer's composite writer id, so the negative assertions are
    measured against a route that does record attribution."""
    peer, caller = str(uuid.uuid4()), str(uuid.uuid4())
    peer_principal = _explicit_claim(client, peer)
    caller_principal = _explicit_claim(client, caller)
    _pre_edit_with(client, peer, peer_principal, "plan.md")
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    before = coordinator.registry.get_artifact(artifact_id).version
    writer_before = coordinator.registry.last_writer_for(artifact_id)
    commit = {"session_id": peer, "path": "plan.md", "success": True,
              "content_hash": _hash("forged")}

    for principal, refusal in ((None, _PRINCIPAL_ABSENT_REFUSAL),
                               (caller_principal, _PRINCIPAL_FOREIGN_REFUSAL)):
        status, body = client.post("/hooks/post-edit", commit, principal=principal)
        assert (status, body) == (400, refusal)
        assert coordinator.registry.get_artifact(artifact_id).version == before
        assert coordinator.registry.last_writer_for(artifact_id) == writer_before

    status, body = client.post("/hooks/post-edit", commit, principal=peer_principal)
    assert status == 200 and body["ok"] is True, body
    assert coordinator.registry.get_artifact(artifact_id).version == before + 1
    assert coordinator.registry.last_writer_for(artifact_id) == session_to_agent_id(peer)


def test_post_edit_attributes_the_composite_writer_through_the_principal(
    coordinator, client: _Client
) -> None:
    """Attribution on post-edit goes through the presented caller: a
    subagent presents its PARENT session's principal (the principal's unit of
    identity is the session) and is recorded under the COMPOSITE id (session
    + caller-asserted subagent); the same subagent commit with no principal
    records nothing; and a second session's commit records a different
    writer — so the positive assertion cannot pass on a constant."""
    sid_a, sid_b = str(uuid.uuid4()), str(uuid.uuid4())
    principal_a = _explicit_claim(client, sid_a)
    principal_b = _explicit_claim(client, sid_b)
    reg = coordinator.registry

    status, _ = client.post(
        "/hooks/pre-edit", {"session_id": sid_a, "agent_id": "sub-1", "path": "a/plan.md"},
        principal=principal_a,
    )
    assert status == 200
    sub_commit = {"session_id": sid_a, "agent_id": "sub-1", "path": "a/plan.md",
                  "success": True, "content_hash": _hash("a2")}
    status, body = client.post("/hooks/post-edit", sub_commit, principal=None)
    assert (status, body) == (400, _PRINCIPAL_ABSENT_REFUSAL)
    assert reg.last_writer_for(reg.lookup_artifact_id_by_name("a/plan.md")) is None
    status, body = client.post("/hooks/post-edit", sub_commit, principal=principal_a)
    assert status == 200 and body["ok"] is True, body
    _pre_edit_with(client, sid_b, principal_b, "b/plan.md")
    status, body = client.post(
        "/hooks/post-edit",
        {"session_id": sid_b, "path": "b/plan.md", "success": True,
         "content_hash": _hash("b2")},
        principal=principal_b,
    )
    assert status == 200 and body["ok"] is True, body

    writer_a = reg.last_writer_for(reg.lookup_artifact_id_by_name("a/plan.md"))
    writer_b = reg.last_writer_for(reg.lookup_artifact_id_by_name("b/plan.md"))
    assert writer_a == session_to_agent_id(sid_a, "sub-1")
    assert writer_a != session_to_agent_id(sid_a)
    assert writer_b == session_to_agent_id(sid_b)
    assert writer_a != writer_b


def test_post_edit_cas_under_a_forged_identity_bumps_nothing(
    coordinator, client: _Client
) -> None:
    """The optimistic commit is require-class too: a CAS naming a peer's
    session with no principal does not advance the version it names."""
    peer = str(uuid.uuid4())
    peer_principal = _explicit_claim(client, peer)
    status, read = client.post(
        "/hooks/pre-read",
        {"session_id": peer, "path": "plan.md", "content_hash": _hash("v1")},
        principal=peer_principal,
    )
    assert status == 200
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    version = coordinator.registry.get_artifact(artifact_id).version
    cas = {"session_id": peer, "path": "plan.md", "success": True,
           "content_hash": _hash("forged"), "expected_version": version}

    status, body = client.post("/hooks/post-edit-cas", cas, principal=None)
    assert (status, body) == (400, _PRINCIPAL_ABSENT_REFUSAL)
    assert coordinator.registry.get_artifact(artifact_id).version == version

    status, body = client.post("/hooks/post-edit-cas", cas, principal=peer_principal)
    assert status == 200 and body["ok"] is True, body
    assert coordinator.registry.get_artifact(artifact_id).version == version + 1


def test_a_principal_refusal_is_a_client_error_never_a_hold(
    coordinator, client: _Client
) -> None:
    """KTD9: a hold invites a retry, and no retry supplies a principal the
    caller never had. The effect fence — the route whose protocol answer IS
    the hold vocabulary — refuses an absent or foreign principal with HTTP
    400 and no ``verdict``, and neither refusal reason is a hold reason."""
    from ccs.core.exceptions import (
        CALLER_PRINCIPAL_ABSENT_REASON,
        CALLER_PRINCIPAL_FOREIGN_REASON,
    )

    sid, other = str(uuid.uuid4()), str(uuid.uuid4())
    _explicit_claim(client, sid)
    foreign = _explicit_claim(client, other)
    fence = _posture_body(("POST", "/hooks/effect-fence"), sid)

    for principal, reason in ((None, CALLER_PRINCIPAL_ABSENT_REASON),
                              (foreign, CALLER_PRINCIPAL_FOREIGN_REASON)):
        status, body = client.post("/hooks/effect-fence", fence, principal=principal)
        assert status == 400
        assert "verdict" not in body and set(body) == {"error", "reason"}
        assert body["reason"] == reason
    assert CALLER_PRINCIPAL_ABSENT_REASON not in HOLD_REASONS
    assert CALLER_PRINCIPAL_FOREIGN_REASON not in HOLD_REASONS


def _status_tiers(client: _Client) -> dict[str, dict]:
    """``/status`` at every tier, the operator tier with its opt-in header."""
    tiers = {}
    for tier, query, headers in (
        ("metrics", "/status?detail=metrics", None),
        ("minimal", "/status", None),
        ("full", "/status?detail=full", {"Coherence-Local-Operator": "true"}),
    ):
        status, body = client.get(query, headers_override=headers)
        assert status == 200, (tier, body)
        tiers[tier] = body
    return tiers


def test_the_principal_counters_are_status_counters_at_every_tier(
    coordinator, client: _Client
) -> None:
    """KTD4: two local diagnostics an operator reads on /status, at every tier,
    beside the other product counters. ``caller_principal_absent_total`` counts
    every ADMISSION that presents no principal — any accept-class request, or
    a require-class request naming an identity nobody claimed (KTD15) — and
    never a refusal. ``caller_principal_refused_total`` counts every REFUSAL,
    absent or foreign, on any class, and never an admission. Each step below
    moves exactly the counter it should and pins the other unmoved, so neither
    counter can quietly absorb the other's events; a request presenting the
    matching principal moves neither."""
    def counts() -> set[tuple[int, int]]:
        return {
            (body["caller_principal_absent_total"], body["caller_principal_refused_total"])
            for body in _status_tiers(client).values()
        }

    assert counts() == {(0, 0)}
    unbound = str(uuid.uuid4())
    client.post("/hooks/pre-read", {"session_id": unbound, "path": "x.md"}, principal=None)
    assert counts() == {(1, 0)}, "an accept-class admission without a principal"
    client.post("/hooks/session-stop", {"session_id": unbound}, principal=None)
    assert counts() == {(2, 0)}, "a require-class admission naming an unclaimed session"

    sid, other = str(uuid.uuid4()), str(uuid.uuid4())
    principal = _explicit_claim(client, sid)
    foreign = _explicit_claim(client, other)
    assert client.post("/hooks/session-stop", {"session_id": sid})[0] == 400
    assert counts() == {(2, 1)}, "a require-class refusal of an absent principal"
    assert client.post(
        "/hooks/pre-read", {"session_id": sid, "path": "x.md"}, principal=foreign)[0] == 400
    assert counts() == {(2, 2)}, "an accept-class refusal of a foreign principal"
    status, _ = client.post(
        "/hooks/pre-read", {"session_id": sid, "path": "x.md"}, principal=principal)
    assert status == 200
    assert counts() == {(2, 2)}, "a matching principal moves neither counter"


def test_a_principal_refusal_is_logged_at_info_with_its_route_and_reason(
    coordinator, client: _Client, caplog: pytest.LogCaptureFixture
) -> None:
    """An operator whose session is refused sees why: each refusal leaves one
    INFO record naming the route and the typed reason — the hook client exits 0
    and Claude Code shows no stderr, so without it a refused session looks
    healthy everywhere. The record never carries the principal (R5), the
    presented one or the bound one; an admission writes no such record, so
    ordinary traffic does not flood the log."""
    import logging

    caplog.set_level(logging.DEBUG)
    peer, caller = str(uuid.uuid4()), str(uuid.uuid4())
    peer_principal = _explicit_claim(client, peer)
    caller_principal = _explicit_claim(client, caller)
    h = _hash("logged")
    refusals = [
        ("/hooks/session-stop", {"session_id": peer}, None, "caller_principal_absent"),
        ("/hooks/post-edit", {"session_id": peer, "path": "plan.md", "success": True,
                              "content_hash": h}, caller_principal, "caller_principal_foreign"),
        ("/hooks/pre-read", {"session_id": peer, "path": "plan.md"}, caller_principal,
         "caller_principal_foreign"),
    ]
    for path, body, principal, reason in refusals:
        status, answer = client.post(path, body, principal=principal)
        assert (status, answer.get("reason")) == (400, reason), answer
    status, _ = client.post(
        "/hooks/pre-read", {"session_id": peer, "path": "plan.md"}, principal=peer_principal)
    assert status == 200

    refusal_records = [
        r for r in caplog.records
        if r.levelno == logging.INFO and "caller_principal_" in r.getMessage()
    ]
    assert len(refusal_records) == len(refusals), [r.getMessage() for r in refusal_records]
    for record, (path, _body, _principal, reason) in zip(refusal_records, refusals):
        message = record.getMessage()
        assert path in message and reason in message, message
    for record in caplog.records:
        rendered = f"{record.getMessage()} {record.args!r} {record.exc_text or ''}"
        for principal in (peer_principal, caller_principal):
            assert principal not in rendered, record.name


def test_pre_edit_without_its_principal_cannot_take_a_grant_it_could_not_release(
    coordinator, client: _Client
) -> None:
    """A bound session whose caller has lost its principal — a CoherentVolume
    whose claim landed but whose answer was lost, or a hook client whose claim
    was refused — used to be admitted on pre-edit and take EXCLUSIVE. It could
    then neither commit that grant nor release it: post-edit (either
    ``success`` value) and session-stop are require-class. Its own reads kept
    the heartbeat fresh, so only the max-hold sweep freed the grant, and every
    optimistic peer's commit was refused ``other_holder`` meanwhile. pre-edit
    refuses that caller now, under the same rule as the release routes (an
    identity nobody claimed is still admitted), so the grant is never taken
    and the peer's commit lands. Control: presenting its principal, the same
    caller takes the grant and releases it — the refusal sits exactly where
    the release lives."""
    a, b = str(uuid.uuid4()), str(uuid.uuid4())
    a_principal = _explicit_claim(client, a)
    b_principal = _explicit_claim(client, b)
    reg = coordinator.registry
    status, _ = client.post(
        "/hooks/pre-read", {"session_id": b, "path": "plan.md", "content_hash": _hash("v1")},
        principal=b_principal,
    )
    assert status == 200
    artifact_id = reg.lookup_artifact_id_by_name("plan.md")
    version = reg.get_artifact(artifact_id).version
    a_agent = session_to_agent_id(a)

    status, body = client.post(
        "/hooks/pre-edit", {"session_id": a, "path": "plan.md"}, principal=None)
    assert (status, body) == (400, _PRINCIPAL_ABSENT_REFUSAL)
    assert reg.get_agent_state(artifact_id, a_agent) not in (
        MESIState.EXCLUSIVE, MESIState.MODIFIED)
    status, body = client.post("/hooks/post-edit-cas", {
        "session_id": b, "path": "plan.md", "success": True,
        "content_hash": _hash("v2"), "expected_version": version,
    }, principal=b_principal)
    assert status == 200 and body["ok"] is True, body
    assert reg.get_artifact(artifact_id).version == version + 1

    _pre_edit_with(client, a, a_principal, "plan.md")
    assert reg.get_agent_state(artifact_id, a_agent) == MESIState.EXCLUSIVE
    status, body = client.post(
        "/hooks/post-edit", {"session_id": a, "path": "plan.md", "success": False},
        principal=a_principal,
    )
    assert status == 200 and body["ok"] is True, body
    assert reg.get_agent_state(artifact_id, a_agent) not in (
        MESIState.EXCLUSIVE, MESIState.MODIFIED)


def test_a_refused_pre_edit_costs_its_session_the_deny_and_says_so(served_decider) -> None:
    """The other side of the test above, which the posture table must state
    rather than leave out: refusing a claimed session's pre-edit that carries
    no principal also withholds everything pre-edit does FOR that session --
    the strict-mode deny, the grant and the invalidation of its peers -- and
    the hook clients read a 400 like any other refusal, so the edit then
    proceeds uncoordinated.

    Each cost is shown against a control that GETS it, in a setup where
    admission and refusal differ in that cost. A refused request that changed
    nothing looks exactly like an admitted one that happened to change
    nothing, and on a strict-mode path where the session was preempted an
    admitted pre-edit is denied: it takes no grant and invalidates no peer
    either, so there only the deny separates the two. The grant and the
    invalidation are shown on an unpreempted path instead, where the same
    request presenting the principal takes EXCLUSIVE and invalidates the
    SHARED peer.

    Prevents the table describing only what the refusal rules out. The
    trade-off was chosen -- over admitting an acquire the caller could neither
    commit nor release -- and its cost is pinned here with the words that
    state it, the sentence stating the choice included."""
    from ccs.adapters.claude_code.coordinator_server import _CALLER_PRINCIPAL_POSTURE

    server, client = served_decider
    reg = server.registry
    path = _U3A_STRICT_PATH
    editor, peer = str(uuid.uuid4()), str(uuid.uuid4())
    editor_principal = _explicit_claim(client, editor)
    peer_principal = _explicit_claim(client, peer)
    editor_agent, peer_agent = session_to_agent_id(editor), session_to_agent_id(peer)

    # The deny: a strict-mode path where the peer's edit preempted the editor.
    status, _ = client.post(
        "/hooks/pre-read", {"session_id": editor, "path": path, "content_hash": _hash("v1")},
        principal=editor_principal)
    assert status == 200
    _pre_edit_with(client, peer, peer_principal, path)
    artifact_id = reg.lookup_artifact_id_by_name(path)
    assert reg.get_agent_state(artifact_id, editor_agent) == MESIState.INVALID
    assert reg.get_agent_state(artifact_id, peer_agent) == MESIState.EXCLUSIVE
    denials_before = server.counters_snapshot()["strict_mode_denials_total"]

    refused = client.post("/hooks/pre-edit", {"session_id": editor, "path": path})
    assert refused == (400, _PRINCIPAL_ABSENT_REFUSAL)
    assert "hookSpecificOutput" not in refused[1], "a refusal relays no deny"
    # The 400 is written before the handler returns; a side effect after it
    # would land after this read unless the handler is waited out first.
    _await_in_flight_drain(server)
    assert server.counters_snapshot()["strict_mode_denials_total"] == denials_before, (
        "no strict-mode deny")
    # Not costs of the refusal on this path (the admitted control below is
    # denied and changes neither): only that the refused request changed nothing.
    assert reg.get_agent_state(artifact_id, editor_agent) == MESIState.INVALID
    assert reg.get_agent_state(artifact_id, peer_agent) == MESIState.EXCLUSIVE

    status, denied = client.post(
        "/hooks/pre-edit", {"session_id": editor, "path": path}, principal=editor_principal)
    assert status == 200 and denied["ok"] is False, denied
    assert denied["hookSpecificOutput"]["permissionDecision"] == "deny", denied
    assert server.counters_snapshot()["strict_mode_denials_total"] == denials_before + 1

    # The grant and the invalidation: an unpreempted path, both sessions SHARED.
    open_path = _U3A_WARN_PATH
    for sid, principal in ((editor, editor_principal), (peer, peer_principal)):
        status, _ = client.post(
            "/hooks/pre-read",
            {"session_id": sid, "path": open_path, "content_hash": _hash("v1")},
            principal=principal)
        assert status == 200
    open_id = reg.lookup_artifact_id_by_name(open_path)
    assert reg.get_agent_state(open_id, editor_agent) == MESIState.SHARED
    assert reg.get_agent_state(open_id, peer_agent) == MESIState.SHARED

    refused = client.post("/hooks/pre-edit", {"session_id": editor, "path": open_path})
    assert refused == (400, _PRINCIPAL_ABSENT_REFUSAL)
    _await_in_flight_drain(server)
    assert reg.get_agent_state(open_id, editor_agent) == MESIState.SHARED, "no grant"
    assert reg.get_agent_state(open_id, peer_agent) == MESIState.SHARED, (
        "no peer invalidated")

    _pre_edit_with(client, editor, editor_principal, open_path)
    assert reg.get_agent_state(open_id, editor_agent) == MESIState.EXCLUSIVE, (
        "control: the same pre-edit, admitted, takes the grant")
    assert reg.get_agent_state(open_id, peer_agent) == MESIState.INVALID, (
        "control: the same pre-edit, admitted, invalidates the SHARED peer")

    harm = _CALLER_PRINCIPAL_POSTURE[("POST", "/hooks/pre-edit")].harm
    for stated in ("proceeds uncoordinated", "no grant", "no strict-mode deny",
                   "no invalidation of its peers", "neither commit nor release",
                   "chosen over admitting an acquire"):
        assert stated in harm, f"pre-edit's harm text does not state {stated!r}: {harm}"


# --- a REFUSED require-class request leaves every piece of state as it was ---

#: The routes a principal refusal must leave untouched and an admission moves:
#: every require-class route, and the two effect routes that write a record.
_REQUIRE_CLASS_ROUTES = sorted(
    [route for route, posture in _EXPECTED_ROUTE_POSTURE.items() if posture == "require"]
    + [("POST", "/hooks/effect-begin"), ("POST", "/hooks/effect-settle")]
)
#: The key the seeded peer began, and the one a refused begin names.
_SEEDED_EFFECT_KEY = "peer-began-this-key"
_REFUSED_BEGIN_KEY = "refused-begin-key"
#: FROZEN duplicate of the per-route attempt counters (``_ENDPOINT_COUNTER_NAMES``)
#: for the require class: the one counter besides the refusal counter a refused
#: request may move — it counts attempts by contract. The workspace routes have
#: no attempt counter.
_ATTEMPT_COUNTER = {
    "/hooks/effect-fence": "effect_fence_total",
    "/hooks/pre-edit": "pre_edit_total",
    "/hooks/post-edit": "post_edit_total",
    "/hooks/post-edit-cas": "post_edit_cas_total",
    "/hooks/session-stop": "session_stop_total",
    "/handoff/transfer": "handoff_transfer_total",
    "/handoff/accept": "handoff_accept_total",
    "/handoff/decline": "handoff_decline_total",
    "/handoff/withdraw": "handoff_withdraw_total",
    "/basis/commit": "basis_commit_total",
    "/hooks/effect-begin": "effect_begin_total",
    "/hooks/effect-settle": "effect_settle_total",
}
_REFUSED_SUBAGENT = "sub-refused"


def _seed_a_claimed_peer(coordinator, client: _Client) -> dict:
    """A CLAIMED peer with a non-default value in every dimension a require-
    class handler touches once admitted: an EXCLUSIVE grant on a tracked path,
    a heartbeat, a queued preemption notice, an armed re-grounding flag, a
    stale-warned pair, a strict-deny memory, and a checkpoint it owns. Seeded
    through the registry, never a hook route, so the peer's names are NOT in
    the display-name map: a handler that registers its caller before the gate
    shows up as a new entry.

    A second claimed session, the caller, gets the pending state an admitted
    request of its own would consume: a preemption notice on another tracked
    path and an armed re-grounding flag."""
    from ccs.coordinator.registry_protocol import CheckpointMember

    peer, caller = str(uuid.uuid4()), str(uuid.uuid4())
    seed = {
        "peer": peer,
        "caller": caller,
        "peer_principal": _explicit_claim(client, peer),
        "caller_principal": _explicit_claim(client, caller),
        "peer_agent": session_to_agent_id(peer),
        "caller_agent": session_to_agent_id(caller),
    }
    reg = coordinator.registry
    artifact_id = reg.resolve_or_register("plan.md", content_hash=_hash("v1"))
    coordinator.service.write(agent_id=seed["peer_agent"], artifact_id=artifact_id, issued_at_tick=1)
    reg.record_heartbeat(seed["peer_agent"], 41)
    reg.record_preemption_notice(
        victim_agent_id=seed["peer_agent"], artifact_id=artifact_id,
        preempter_agent_id=session_to_agent_id(caller), preempted_at_unix_ts=1234.0,
    )
    coordinator.mark_compact_pending(peer)
    coordinator.mark_stale_warned(seed["peer_agent"], artifact_id)
    coordinator.record_strict_deny(peer, "plan.md")
    record = coordinator.service.create_workspace_checkpoint(
        name="seeded", owner=seed["peer_agent"],
        members=[CheckpointMember(
            member_path="plan.md", artifact_id=None, native_token="v1",
            fingerprint=_hash("v1"), captured_at=1.0,
        )],
        window_min=1.0, window_max=1.0, issued_at_tick=1,
    )
    other_id = reg.resolve_or_register("spec.md", content_hash=_hash("v1"))
    reg.record_preemption_notice(
        victim_agent_id=seed["caller_agent"], artifact_id=other_id,
        preempter_agent_id=seed["peer_agent"], preempted_at_unix_ts=1234.0,
    )
    coordinator.mark_compact_pending(caller)
    coordinator.service.effect_begin(
        _SEEDED_EFFECT_KEY, payload_digest=_hash("peer-effect"),
        basis_members=[EffectBasisMember("spec.md", 1)], caller=seed["peer_agent"], begun_at=1.0,
    )
    return {
        **seed, "artifact_id": artifact_id, "other_artifact_id": other_id,
        "checkpoint_id": record.checkpoint_id,
    }


def _refused_request_body(route: tuple[str, str], seed: dict, *, subagent: bool) -> dict:
    """A body that passes every shape check on ``route``, names the claimed
    peer, and — were it admitted — would move state: a TRACKED path (so no
    untracked fast path answers before the handler's work) and the peer's real
    checkpoint. ``subagent`` adds an ``agent_id`` field on the hook routes."""
    from ccs.core.exceptions import RESTORE_MEMBER_OUTCOMES

    _, path = route
    h = _hash(f"refused:{path}")
    bodies: dict[str, dict] = {
        "/hooks/effect-fence": {
            "path": "plan.md", "expected_version": 99, "expected_generation": 0,
            "content_hash": h,
        },
        "/hooks/pre-edit": {"path": "plan.md"},
        "/hooks/post-edit": {"path": "plan.md", "success": True, "content_hash": h},
        "/hooks/post-edit-cas": {"path": "plan.md", "content_hash": h, "expected_version": 1},
        "/hooks/session-stop": {},
        "/workspace/checkpoint": {
            "name": "refused", "window_min": 1.0, "window_max": 1.0,
            "members": [{"member_path": "plan.md", "native_token": "v2",
                         "fingerprint": h, "captured_at": 2.0}],
        },
        "/workspace/restore/status": {
            "checkpoint_id": seed["checkpoint_id"], "status": "in_progress"},
        "/workspace/restore/member": {
            "checkpoint_id": seed["checkpoint_id"], "member_path": "plan.md",
            "restore_outcome": sorted(RESTORE_MEMBER_OUTCOMES)[0],
        },
        "/workspace/restore/register": {
            "checkpoint_id": seed["checkpoint_id"],
            "writes": [{"member_path": "plan.md", "fingerprint": h}],
        },
        # The peer's EXCLUSIVE grant handed to the claimed caller: admitted, it
        # moves the grant INVALID. The other three verbs find no record, so
        # what an admitted one moves is the display name it registers.
        "/handoff/transfer": {
            "successor": str(seed["caller_agent"]), "grants": [{"path": "plan.md"}],
        },
        "/handoff/accept": {"path": "plan.md"},
        "/handoff/decline": {"path": "plan.md"},
        "/handoff/withdraw": {"path": "plan.md"},
        # A target the peer holds no grant on, at its version: admitted, the
        # commit wins and moves the version.
        "/basis/commit": {
            "basis": [{"path": "spec.md", "version": 1}],
            "target": {"path": "spec.md", "version": 1}, "content_hash": h,
        },
        # Admitted, the begin records a new key and the settle settles the
        # key the peer began.
        "/hooks/effect-begin": {
            "key": _REFUSED_BEGIN_KEY, "payload_digest": h,
            "basis": [{"path": "spec.md", "version": 1}],
        },
        "/hooks/effect-settle": {
            "key": _SEEDED_EFFECT_KEY, "settled_as": "rejected", "evidence_digest": h,
        },
    }
    body = {"session_id": seed["peer"], **bodies[path]}
    if subagent:
        body["agent_id"] = _REFUSED_SUBAGENT
    return body


def _refusal_observable(coordinator, seed: dict) -> dict:
    """Everything an admitted require-class request could move, read through
    NON-destructive accessors only. Principals appear only as digests, so a
    failing comparison prints none."""
    reg = coordinator.registry
    artifacts, states = reg.status_snapshot()
    agents = (
        seed["peer_agent"], session_to_agent_id(seed["peer"], _REFUSED_SUBAGENT),
        seed["caller_agent"],
    )
    coherence = coordinator.coordinator_root / ".coherence"
    return {
        "counters": coordinator.counters_snapshot(),
        "artifacts": {str(a): dict(meta) for a, meta in artifacts.items()},
        "grants": {
            str(a): {str(agent): state.name for agent, state in held.items()}
            for a, held in states.items()
        },
        "last_writers": {str(a): reg.last_writer_for(a) for a in artifacts},
        "heartbeats": {str(agent): reg.last_heartbeat_tick(agent) for agent in agents},
        "notices": {
            str(agent): reg.peek_preemption_notice(agent, seed["artifact_id"])
            for agent in agents
        },
        "notices_elsewhere": {
            str(agent): reg.peek_preemption_notice(agent, seed["other_artifact_id"])
            for agent in agents
        },
        "transients": {
            str(a): {str(agent): state for agent, state in reg.get_transient_map(a).items()}
            for a in artifacts
        },
        "observed_versions": {
            str(a): {str(agent): reg.last_observed_version_for(a, agent) for agent in agents}
            for a in artifacts
        },
        "transfer_record": reg.get_transfer_record(seed["artifact_id"]),
        "effect_records": {
            key: reg.get_effect_record(key) for key in (_SEEDED_EFFECT_KEY, _REFUSED_BEGIN_KEY)
        },
        "conflicts": reg.conflict_outcome_totals(),
        "agent_names": sorted((str(a), n) for a, n in coordinator.agent_names_snapshot()),
        "compact_pending": coordinator.has_compact_pending(seed["peer"]),
        "caller_compact_pending": coordinator.has_compact_pending(seed["caller"]),
        "stale_warned": set(coordinator._stale_warned_pairs),
        "strict_denies": set(coordinator._recent_strict_denies),
        "bindings": [
            hashlib.sha256(value.encode()).hexdigest()
            for value in (
                reg.get_caller_principal(caller_principal_identity(seed["peer"])) or "",
            )
        ],
        "checkpoints": [
            (dataclasses.asdict(record),
             [dataclasses.asdict(m) for m in reg.get_checkpoint_members(record.checkpoint_id)])
            for record in reg.list_checkpoints()
        ],
        "audit_logs": sorted((p.name, p.stat().st_size) for p in coherence.glob("*.log")),
    }


def _split_counters(
    observable: dict, path: str, refusal: str = "caller_principal_refused_total"
) -> tuple[dict, int | None, int | None]:
    """``observable`` minus the two counters a refusal may move — the route's
    attempt counter and the refusal's own counter, ``refusal`` — returned
    beside them."""
    rest = dict(observable)
    counters = dict(rest["counters"])
    endpoint = dict(counters["endpoint_counters"])
    attempts = endpoint.pop(_ATTEMPT_COUNTER[path]) if path in _ATTEMPT_COUNTER else None
    counters["endpoint_counters"] = endpoint
    refused = counters.pop(refusal, None)
    rest["counters"] = counters
    return rest, attempts, refused


@pytest.mark.parametrize("route", _REQUIRE_CLASS_ROUTES, ids=lambda r: r[1].strip("/"))
def test_a_refused_require_class_request_leaves_state_untouched(
    route: tuple[str, str], coordinator, client: _Client
) -> None:
    """KTD9 makes a principal refusal a client error, and the caller is told
    to retry only once it has its principal — which is safe only if the refused
    request changed nothing. Every require-class route is driven with an ABSENT
    principal and with a FOREIGN one (the caller's own valid principal, spent
    on the peer's session), in the parent and the subagent form, against a
    claimed peer seeded with a non-default value in every dimension. Nothing
    may move: no display name registered, no heartbeat, no re-grounding flag
    expired, no notice drained, no grant, version, writer, checkpoint or
    binding changed, no audit row — and no counter but the route's attempt
    counter and the refusal counter, each by exactly one per request.

    Control: the same request presenting the peer's principal IS admitted and
    DOES move the snapshot, so the snapshot can see this route's effects and
    the equality above is not vacuous."""
    _, path = route
    seed = _seed_a_claimed_peer(coordinator, client)
    before = _refusal_observable(coordinator, seed)
    assert before["heartbeats"][str(seed["peer_agent"])] == 41
    assert before["notices"][str(seed["peer_agent"])] is not None
    assert before["compact_pending"] is True
    assert before["grants"][str(seed["artifact_id"])][str(seed["peer_agent"])] == "EXCLUSIVE"
    assert before["checkpoints"] and before["stale_warned"] and before["strict_denies"]
    assert not any(str(seed["peer"]) in name for _a, name in before["agent_names"])

    forms = (False, True) if path.startswith("/hooks/") else (False,)
    sent = 0
    for principal, refusal in ((None, _PRINCIPAL_ABSENT_REFUSAL),
                               (seed["caller_principal"], _PRINCIPAL_FOREIGN_REFUSAL)):
        for subagent in forms:
            body = _refused_request_body(route, seed, subagent=subagent)
            assert client.post(path, body, principal=principal) == (400, refusal), body
            sent += 1
    after = _refusal_observable(coordinator, seed)

    rest_before, attempts_before, refused_before = _split_counters(before, path)
    rest_after, attempts_after, refused_after = _split_counters(after, path)
    assert rest_after == rest_before
    assert refused_before is not None and refused_after == refused_before + sent
    if attempts_before is not None:
        assert attempts_after == attempts_before + sent

    status, body = client.post(
        path, _refused_request_body(route, seed, subagent=False),
        principal=seed["peer_principal"],
    )
    assert not _principal_refused((status, body)), body
    rest_admitted, _, _ = _split_counters(_refusal_observable(coordinator, seed), path)
    assert rest_admitted != rest_after, "the admitted request moved nothing the snapshot sees"


def test_an_opted_in_other_holder_refusal_leaves_state_untouched(tmp_path: Path) -> None:
    """An opted-in pre-edit refused because another agent holds the path moves
    only what any request of the caller's moves -- its heartbeat and, on its
    first request, its display name -- plus the route's attempt counter and
    the refusal counter, each by one. The holder's grant, heartbeat and notice,
    the caller's queued notice on another path and its armed re-grounding
    flag, transients, observed versions, the transfer record, conflict counts,
    every other counter and the state log all stay as they were.

    Prevents a refusal that half-acquired: a caller told it got nothing must
    find nothing changed, or its retry starts from a state it was never told
    about. Control: the same request without the opt-in is admitted and moves
    the grants, the notices and the state log, so the comparison sees what an
    acquire changes."""
    state_log: list[dict] = []
    server = CoordinatorHTTPServer(
        tmp_path, port=0, instance_id="other-holder-refusal", state_log=state_log.append)
    server.serve_in_thread()
    try:
        client = _Client("127.0.0.1", server.port, load_secret(server.coordinator_root))
        seed = _seed_a_claimed_peer(server, client)
        caller_key = str(seed["caller_agent"])
        request = {"session_id": seed["caller"], "path": "plan.md"}
        before = _refusal_observable(server, seed)
        logged = len(state_log)
        assert before["grants"][str(seed["artifact_id"])][str(seed["peer_agent"])] == "EXCLUSIVE"
        assert before["notices_elsewhere"][caller_key] is not None
        assert before["caller_compact_pending"] is True

        answer = client.post(
            "/hooks/pre-edit", {**request, "if_unheld": True}, principal=seed["caller_principal"])
        assert answer == _other_holder_refusal(seed["peer_agent"]), answer
        after = _refusal_observable(server, seed)

        refusal = "pre_edit_other_holder_denials_total"
        rest_before, attempts_before, refused_before = _split_counters(
            before, "/hooks/pre-edit", refusal)
        rest_after, attempts_after, refused_after = _split_counters(
            after, "/hooks/pre-edit", refusal)
        # Any request of the caller's moves these two, so they are compared
        # apart: the heartbeat must move, and the display name is not state.
        heartbeat_before = rest_before["heartbeats"].pop(caller_key)
        heartbeat_after = rest_after["heartbeats"].pop(caller_key)
        for rest in (rest_before, rest_after):
            rest["agent_names"] = [entry for entry in rest["agent_names"] if entry[0] != caller_key]
        assert heartbeat_after is not None and heartbeat_after != heartbeat_before
        assert rest_after == rest_before
        assert (attempts_after, refused_after) == (attempts_before + 1, refused_before + 1)
        assert state_log[logged:] == []

        status, admitted = client.post(
            "/hooks/pre-edit", request, principal=seed["caller_principal"])
        assert status == 200 and admitted.get("ok") is True, admitted
        control = _refusal_observable(server, seed)
        assert state_log[logged:], "the admitted control logged no state change"
        assert control["grants"] != after["grants"]
        assert control["notices"] != after["notices"]
        assert control["notices_elsewhere"] != after["notices_elsewhere"]
    finally:
        server.shutdown()


# --- the accept-class notice drain, stated rather than implied --------------


@pytest.mark.parametrize("path,extra", [
    ("/hooks/pre-read", {"path": "plan.md"}),
    ("/hooks/pre-bash", {"command": "cat plan.md"}),
    ("/hooks/pre-grep", {"search_root": ""}),
], ids=["pre-read", "pre-bash", "pre-grep"])
def test_an_accept_class_read_naming_a_bound_peer_drains_its_notices_and_says_so(
    path: str, extra: dict, coordinator, client: _Client
) -> None:
    """Accepted behaviour, pinned so the posture table cannot understate it.
    The accept-class reads pop the NAMED identity's pending notices and deliver
    them in their own response. A request naming a bound peer without a
    principal — a stray or older client, or a misnamed session — therefore
    receives the peer's "you were preempted" notice, and the peer never sees
    it. The table's harm text for the route says so, as the require-class
    session-stop entry does for the same effect."""
    from ccs.adapters.claude_code.coordinator_server import _CALLER_PRINCIPAL_POSTURE

    peer = str(uuid.uuid4())
    _explicit_claim(client, peer)
    peer_agent = session_to_agent_id(peer)
    reg = coordinator.registry
    artifact_id = reg.resolve_or_register("plan.md", content_hash=_hash("v1"))
    reg.record_preemption_notice(
        victim_agent_id=peer_agent, artifact_id=artifact_id,
        preempter_agent_id=session_to_agent_id(str(uuid.uuid4())),
        preempted_at_unix_ts=1234.0,
    )
    status, body = client.post(path, {"session_id": peer, **extra}, principal=None)
    assert status == 200 and not _principal_refused((status, body)), body
    assert "preempted" in json.dumps(body), "the notice went to this caller"
    assert reg.peek_preemption_notice(peer_agent, artifact_id) is None, "and is gone"

    harm = _CALLER_PRINCIPAL_POSTURE[("POST", path)].harm
    assert "drains the named identity's pending notices" in harm, harm


def test_session_start_shows_a_bound_peers_notices_without_draining_them(
    coordinator, client: _Client
) -> None:
    """session-start is accept-class and only SHOWS the named identity's
    notices; it does not drain them, and its harm text says what it does
    write — the display name and, for a non-empty re-grounding, the
    compact-pending flag the named identity's next admit delivers."""
    from ccs.adapters.claude_code.coordinator_server import _CALLER_PRINCIPAL_POSTURE

    peer = str(uuid.uuid4())
    peer_principal = _explicit_claim(client, peer)
    peer_agent = session_to_agent_id(peer)
    _pre_edit_with(client, peer, peer_principal, "plan.md")
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    coordinator.registry.record_preemption_notice(
        victim_agent_id=peer_agent, artifact_id=artifact_id,
        preempter_agent_id=session_to_agent_id(str(uuid.uuid4())),
        preempted_at_unix_ts=1234.0,
    )
    status, body = client.post("/hooks/session-start", {"session_id": peer}, principal=None)
    assert status == 200, body
    assert coordinator.registry.peek_preemption_notice(peer_agent, artifact_id) is not None
    assert coordinator.has_compact_pending(peer) is True

    harm = _CALLER_PRINCIPAL_POSTURE[("POST", "/hooks/session-start")].harm
    assert "without draining them" in harm and "compact-pending" in harm, harm


# ======================================================================
# #195 — the sweep's reclaim cause is observable by someone other than
# the reclaimed session
# ======================================================================
#
# Every exit from M/E lands the ex-holder in INVALID, which ``states`` omits,
# so a release and a sweep reclaim used to produce the same /status body. The
# cause was recorded (``agent_states.last_reclaim_trigger`` / ``_tick``) with
# no reader outside the victim's own commit and post-edit. These drive the
# REAL sweep pass the coordinator's loop runs (``_sweep_stable_grants``), so
# the notice, the counter and the log line are all the shipped wiring.


def _reclaiming_cfg():
    from ccs.adapters.claude_code.lifecycle import LifecycleConfig

    return LifecycleConfig(grant_heartbeat_timeout_sec=1, grant_max_hold_sec=999_999_999)


def _sweep(coordinator, now_tick: int) -> int:
    from ccs.adapters.claude_code.lifecycle import _sweep_stable_grants

    return _sweep_stable_grants(coordinator, _reclaiming_cfg(), now_tick)


def _row_for(payload: dict, sid: str) -> dict:
    [row] = [s for s in payload["sessions"] if s["agent_id"] == str(session_to_agent_id(sid))]
    return row


def test_status_full_tier_names_a_sweep_reclaim(
    coordinator, client: _Client, caplog: pytest.LogCaptureFixture
) -> None:
    sid = _sid("reclaim-195")
    assert client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})[0] == 200
    assert _row_for(_operator_status(client), sid)["states"] == {"plan.md": "EXCLUSIVE"}

    now_tick = int(time.time()) + 999_999
    with caplog.at_level(logging.WARNING, logger="ccs.adapters.claude_code.lifecycle"):
        assert _sweep(coordinator, now_tick) == 1

    row = _row_for(_operator_status(client), sid)
    # ``states`` keeps its meaning: held grants only. The cause is a sibling.
    assert row["states"] == {}
    assert row["reclaimed"] == {"plan.md": {"trigger": "reclaim_heartbeat", "reclaimed_at_unix_ts": now_tick}}

    # The log line: one per reclaim, naming trigger, tick, agent id and path,
    # and never the raw session id (#198 / R6).
    [record] = [r for r in caplog.records if "sweep reclaimed grant" in r.getMessage()]
    message = record.getMessage()
    assert record.levelno == logging.WARNING
    assert "trigger=reclaim_heartbeat" in message
    assert f"tick={now_tick}" in message
    assert str(session_to_agent_id(sid)) in message
    assert "plan.md" in message
    assert sid not in message


def test_status_cli_prints_the_reclaim_time_a_live_body_carries(
    coordinator,
    client: _Client,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The renderer's own tests feed it hand-built bodies, so a key renamed on
    one side only passes all of them while the real table prints ``?`` for the
    time. Driven off a LIVE operator-tier body after a real sweep reclaim, so
    the key the handler emits is the key the table reads."""
    from ccs.cli import coherence_status

    monkeypatch.setenv("COLUMNS", "120")
    sid = _sid("cli-render-195")
    assert client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})[0] == 200
    reclaim_tick = int(time.time()) + 999_999
    assert _sweep(coordinator, reclaim_tick) == 1

    coherence_status._render_table(_operator_status(client))
    session_lines = capsys.readouterr().out.split("Sessions:", 1)[1].splitlines()

    [line] = [ln for ln in session_lines if "plan.md" in ln]
    assert line.split() == ["plan.md", "reclaimed", "(reclaim_heartbeat", "at", f"{reclaim_tick})"]
    assert "?" not in line


def test_status_full_tier_does_not_report_a_voluntary_release_as_a_reclaim(
    coordinator, client: _Client
) -> None:
    sid = _sid("release-195")
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    assert client.post("/hooks/session-stop", {"session_id": sid})[0] == 200
    # Nothing for the sweep to pull: the release left a read, never reclaimed.
    assert _sweep(coordinator, int(time.time()) + 999_999) == 0

    row = _row_for(_operator_status(client), sid)
    assert row["states"] == {"plan.md": "SHARED"}
    assert row["reclaimed"] == {}
    assert row["grants"] == {}
    _, metrics = client.get("/status?detail=metrics")
    assert metrics["sweep_reclaims_total"] == 0


def test_status_full_tier_does_not_report_a_peer_preemption_as_a_reclaim(
    coordinator, client: _Client
) -> None:
    victim, peer = _sid("victim-195"), _sid("peer-195")
    client.post("/hooks/pre-edit", {"session_id": victim, "path": "plan.md"})
    client.post("/hooks/pre-edit", {"session_id": peer, "path": "plan.md"})
    payload = _operator_status(client)
    assert _row_for(payload, victim) == {
        "agent_name": _row_for(payload, victim)["agent_name"],
        "agent_id": str(session_to_agent_id(victim)),
        "states": {},
        "reclaimed": {},
        "grants": {},
        "last_heartbeat_unix_ts": _row_for(payload, victim)["last_heartbeat_unix_ts"],
    }
    assert _row_for(payload, peer)["states"] == {"plan.md": "EXCLUSIVE"}


def test_reclaim_cause_is_operator_tier_only(coordinator, client: _Client) -> None:
    sid = _sid("tier-195")
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    _sweep(coordinator, int(time.time()) + 999_999)

    _, minimal = client.get("/status")
    assert minimal["detail"] == "minimal"
    for row in minimal["sessions"]:
        assert "reclaimed" not in row
        assert row["agent_name"] is None
    # The counter rides every tier (it names no session and no path).
    assert minimal["sweep_reclaims_total"] == 1
    _, metrics = client.get("/status?detail=metrics")
    assert "sessions" not in metrics


def test_metrics_tier_counts_sweep_reclaims_by_trigger(coordinator, client: _Client) -> None:
    from ccs.adapters.claude_code.lifecycle import LifecycleConfig, _sweep_stable_grants

    _, before = client.get("/status?detail=metrics")
    assert before["sweep_reclaims_total"] == 0
    assert before["sweep_reclaims_by_trigger"] == {"reclaim_heartbeat": 0, "reclaim_max_hold": 0}

    client.post("/hooks/pre-edit", {"session_id": _sid("hb-195"), "path": "plan.md"})
    _sweep(coordinator, int(time.time()) + 999_999)

    # Max-hold: a fresh heartbeat, a grant older than the ceiling.
    client.post("/hooks/pre-edit", {"session_id": _sid("mh-195"), "path": "plan.md"})
    now_tick = int(time.time()) + 10
    cfg = LifecycleConfig(grant_heartbeat_timeout_sec=999_999, grant_max_hold_sec=1)
    assert _sweep_stable_grants(coordinator, cfg, now_tick) == 1

    _, after = client.get("/status?detail=metrics")
    assert after["sweep_reclaims_total"] == 2
    assert after["sweep_reclaims_by_trigger"] == {"reclaim_heartbeat": 1, "reclaim_max_hold": 1}
    row = _row_for(_operator_status(client), _sid("mh-195"))
    assert row["reclaimed"] == {"plan.md": {"trigger": "reclaim_max_hold", "reclaimed_at_unix_ts": now_tick}}


def test_a_reclaimed_path_stays_listed_through_a_reread_and_clears_on_reacquire(
    coordinator, client: _Client
) -> None:
    """``reclaimed`` is history: the session's last write grant on the path
    ended in a reclaim and it has held none since. A re-read does not version
    the edit the reclaim stranded, so the path stays listed beside its SHARED
    state, and stays listed with the ORIGINAL time when a peer invalidates
    that read. Only a new write grant clears it."""
    sid, peer = _sid("reread-195"), _sid("reread-peer-195")
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    reclaim_tick = int(time.time()) + 999_999
    _sweep(coordinator, reclaim_tick)
    cause = {"plan.md": {"trigger": "reclaim_heartbeat", "reclaimed_at_unix_ts": reclaim_tick}}
    # Both reads are granted SHARED. Over the hooks a reclaimed session's
    # re-read is SHARED whether or not another session holds the path, so the
    # peer's read is not what keeps it from being a write grant.
    client.post("/hooks/pre-read", {"session_id": peer, "path": "plan.md", "content_hash": _hash("x")})
    client.post("/hooks/pre-read", {"session_id": sid, "path": "plan.md", "content_hash": _hash("x")})

    row = _row_for(_operator_status(client), sid)
    assert row["states"] == {"plan.md": "SHARED"}
    assert row["reclaimed"] == cause

    # The peer's write invalidates the re-read; the cause is unchanged.
    client.post("/hooks/pre-edit", {"session_id": peer, "path": "plan.md"})
    row = _row_for(_operator_status(client), sid)
    assert row["states"] == {}
    assert row["reclaimed"] == cause
    client.post("/hooks/session-stop", {"session_id": peer})

    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    client.post("/hooks/session-stop", {"session_id": sid})
    row = _row_for(_operator_status(client), sid)
    assert row["states"] == {"plan.md": "SHARED"}
    assert row["reclaimed"] == {}, "a re-acquire clears the slot; the later exit was a release"


def test_status_full_tier_lists_a_reclaimed_agent_the_restarted_coordinator_never_named(
    tmp_path: Path,
) -> None:
    """The reclaim slot is durable and the name map is not: after a restart a
    reclaimed session that has not spoken since still gets a row (null name),
    because it is exactly the one a supervisor must not read as finished."""
    sid = _sid("restart-195")
    first = _restart_on(tmp_path, "reclaim-before")
    try:
        secret = load_secret(first.coordinator_root)
        assert secret is not None
        _Client("127.0.0.1", first.port, secret).post(
            "/hooks/pre-edit", {"session_id": sid, "path": "plan.md"}
        )
        now_tick = int(time.time()) + 999_999
        assert _sweep(first, now_tick) == 1
    finally:
        first.shutdown()

    second = _restart_on(tmp_path, "reclaim-after")
    try:
        secret = load_secret(second.coordinator_root)
        assert secret is not None
        client = _Client("127.0.0.1", second.port, secret)
        payload = _operator_status(client)
        _, minimal = client.get("/status")
    finally:
        second.shutdown()

    row = _row_for(payload, sid)
    assert row["agent_name"] is None
    assert row["states"] == {}
    assert row["reclaimed"] == {"plan.md": {"trigger": "reclaim_heartbeat", "reclaimed_at_unix_ts": now_tick}}
    # Below the operator tier nothing changes: a row with no held grant and
    # no name is not added there.
    assert minimal["sessions"] == []


def test_sweep_counts_and_logs_reclaims_that_landed_before_a_mid_walk_error(
    coordinator, client: _Client, caplog: pytest.LogCaptureFixture
) -> None:
    """The walk commits each pair on its own. When a later pair raises, the
    reclaims already durable must still be counted and logged: a store error
    mid-walk must not read as a quiet tick."""
    for name, path in (("walk-a-195", "plan.md"), ("walk-b-195", "task.md")):
        assert client.post("/hooks/pre-edit", {"session_id": _sid(name), "path": path})[0] == 200

    real = coordinator.service._validate_single_writer
    calls = {"n": 0}

    def _flaky(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("registry hiccup")
        return real(*args, **kwargs)

    coordinator.service._validate_single_writer = _flaky
    try:
        with caplog.at_level(logging.WARNING, logger="ccs.adapters.claude_code.lifecycle"):
            with pytest.raises(RuntimeError, match="registry hiccup"):
                _sweep(coordinator, int(time.time()) + 999_999)
    finally:
        coordinator.service._validate_single_writer = real

    payload = _operator_status(client)
    landed = sum(len(row["reclaimed"]) for row in payload["sessions"])
    # Both pairs are durably reclaimed: the first before the error, the second
    # by the very pass whose post-write check raised.
    assert landed == 2
    assert payload["sweep_reclaims_total"] == landed
    logged = [r for r in caplog.records if "sweep reclaimed grant" in r.getMessage()]
    assert len(logged) == landed


def test_sweep_counts_and_logs_a_reclaim_whose_notice_write_fails(
    coordinator,
    client: _Client,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The callback records the reclaim before it writes the victim's notice,
    so a notice write that raises still leaves the reclaim counted and logged."""
    client.post("/hooks/pre-edit", {"session_id": _sid("notice-fail-195"), "path": "plan.md"})

    def _refuse(**_kwargs: Any) -> None:
        raise RuntimeError("notice store unavailable")

    monkeypatch.setattr(coordinator.registry, "record_preemption_notice", _refuse)
    with caplog.at_level(logging.WARNING):
        assert _sweep(coordinator, int(time.time()) + 999_999) == 1

    _, metrics = client.get("/status?detail=metrics")
    assert metrics["sweep_reclaims_total"] == 1
    assert [r for r in caplog.records if "sweep reclaimed grant" in r.getMessage()]


def test_sweep_reports_every_reclaim_when_one_count_update_fails(
    coordinator,
    client: _Client,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reporting is best-effort per reclaim: a counter update that raises for
    one reclaim neither stops the others nor the log line for each."""
    for name, path in (("count-a-195", "plan.md"), ("count-b-195", "task.md")):
        client.post("/hooks/pre-edit", {"session_id": _sid(name), "path": path})
    real_record = coordinator.record_sweep_reclaim
    calls = {"n": 0}

    def _first_fails(trigger: str) -> None:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("counter unavailable")
        real_record(trigger)

    monkeypatch.setattr(coordinator, "record_sweep_reclaim", _first_fails)
    with caplog.at_level(logging.WARNING, logger="ccs.adapters.claude_code.lifecycle"):
        assert _sweep(coordinator, int(time.time()) + 999_999) == 2

    _, metrics = client.get("/status?detail=metrics")
    assert metrics["sweep_reclaims_total"] == 1
    logged = [r for r in caplog.records if "sweep reclaimed grant" in r.getMessage()]
    assert len(logged) == 2


class _OneSweepTick:
    """The coordinator as ``_sweep_loop`` sees it, shutting down after one tick.

    The loop reads ``shutting_down`` before its sleep and again after it, then
    runs a tick; the third read is the first one after that tick."""

    def __init__(self, coordinator) -> None:
        self._coordinator = coordinator
        self._reads = 0

    @property
    def shutting_down(self) -> bool:
        self._reads += 1
        return self._reads > 2

    def __getattr__(self, name: str):
        return getattr(self._coordinator, name)


def test_the_sweep_loop_counts_and_logs_a_heartbeat_reclaim(
    coordinator,
    client: _Client,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One tick of the coordinator's own sweep loop, on its own clock, rather
    than the sweep pass with a tick the test chooses: the loop's clock is part
    of what is under test, and the counter, the trigger key and the log line
    must come out of the shipped wiring."""
    from ccs.adapters.claude_code import coordinator_server as server_mod
    from ccs.adapters.claude_code.lifecycle import LifecycleConfig, _sweep_loop

    stale_sid, live_sid = _sid("loop-stale-195"), _sid("loop-live-195")
    # The stale holder took its grant, and last heartbeated, 1000 seconds ago.
    real_clock = server_mod.monotonic_seconds
    with monkeypatch.context() as clock:
        clock.setattr(server_mod, "monotonic_seconds", lambda: real_clock() - 1_000)
        assert client.post("/hooks/pre-edit", {"session_id": stale_sid, "path": "plan.md"})[0] == 200
    assert client.post("/hooks/pre-edit", {"session_id": live_sid, "path": "task.md"})[0] == 200

    cfg = LifecycleConfig(
        sweep_interval_sec=0.2,
        grant_heartbeat_timeout_sec=60,
        grant_max_hold_sec=999_999_999,
    )
    tick_floor = real_clock()
    with caplog.at_level(logging.WARNING, logger="ccs.adapters.claude_code.lifecycle"):
        _sweep_loop(SimpleNamespace(coordinator=_OneSweepTick(coordinator)), cfg)

    _, metrics = client.get("/status?detail=metrics")
    assert metrics["sweep_reclaims_total"] == 1
    assert metrics["sweep_reclaims_by_trigger"] == {"reclaim_heartbeat": 1, "reclaim_max_hold": 0}

    [record] = [r for r in caplog.records if "sweep reclaimed grant" in r.getMessage()]
    assert "trigger=reclaim_heartbeat" in record.getMessage()
    assert str(session_to_agent_id(stale_sid)) in record.getMessage()
    assert stale_sid not in record.getMessage()

    payload = _operator_status(client)
    [cause] = _row_for(payload, stale_sid)["reclaimed"].values()
    assert cause["trigger"] == "reclaim_heartbeat"
    assert cause["reclaimed_at_unix_ts"] >= tick_floor
    # The live holder is untouched: only the stale grant was pulled.
    assert _row_for(payload, live_sid)["states"] == {"task.md": "EXCLUSIVE"}
    assert _row_for(payload, live_sid)["reclaimed"] == {}


def test_status_reads_the_reclaim_slots_inside_the_snapshot_lock_hold(
    coordinator, client: _Client
) -> None:
    """The reclaim slots are read in the ONE registry hold that reads the
    artifact and agent-state rows. A second read after that hold lets a
    reclaim land between the two, so one response could show a pulled grant
    as a clean release."""
    sid = _sid("hold-195")
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    reclaim_tick = int(time.time()) + 999_999
    _sweep(coordinator, reclaim_tick)

    status, body, holds, unheld = _status_registry_holds(
        coordinator,
        client,
        "/status?detail=full",
        headers_override={"Coherence-Local-Operator": "true"},
    )
    assert status == 200
    assert _row_for(body, sid)["reclaimed"] == {
        "plan.md": {"trigger": "reclaim_heartbeat", "reclaimed_at_unix_ts": reclaim_tick}
    }
    assert not [sql for sql in unheld if "last_reclaim" in sql]
    reclaim_holds = [hold for hold in holds if any("last_reclaim" in sql for sql in hold)]
    assert len(reclaim_holds) == 1, reclaim_holds
    [hold] = reclaim_holds
    assert any("FROM artifacts" in sql for sql in hold), hold


def test_status_below_the_operator_tier_never_reads_the_reclaim_slots(
    coordinator, client: _Client
) -> None:
    """Only the operator tier shows the reclaim cause, so only it pays for the
    read: the default view, the one dashboards poll, selects no slot column."""
    client.post("/hooks/pre-edit", {"session_id": _sid("tier-195"), "path": "plan.md"})
    _sweep(coordinator, int(time.time()) + 999_999)

    status, body, holds, unheld = _status_registry_holds(coordinator, client, "/status")
    assert status == 200
    assert body["sweep_reclaims_total"] == 1
    assert not [sql for sql in [*unheld, *sum(holds, [])] if "last_reclaim" in sql]


def test_status_never_lists_a_pair_still_held_for_writing(
    coordinator, client: _Client
) -> None:
    """A write grant clears the reclaim slot, so a held pair carrying one is a
    ledger this coordinator did not write (another runtime shares the file).
    It still reads as the grant it is, never as a reclaim."""
    sid = _sid("held-195")
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    [artifact] = [
        a for a in _operator_status(client)["tracked_artifacts"] if a["path"] == "plan.md"
    ]
    coordinator.registry.record_last_reclamation(
        session_to_agent_id(sid), uuid.UUID(artifact["id"]), "reclaim_heartbeat", 1
    )

    row = _row_for(_operator_status(client), sid)
    assert row["states"] == {"plan.md": "EXCLUSIVE"}
    assert row["reclaimed"] == {}


def test_status_drops_an_unnamed_reclaim_only_row_once_the_reclaim_is_old(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A dead session's slot never clears (it never acquires again), so the
    unnamed reclaim-only row is bounded by the reclaim's age: a crashed
    session does not stay in the operator table for ever."""
    from ccs.adapters.claude_code import coordinator_server as cs

    sid = _sid("stale-195")
    # The documented 24-hour window as a literal, never read from the code
    # under test: a changed constant must fail here, not move the goalposts.
    reclaim_tick = int(time.time()) - 86_400 - 60
    first = _restart_on(tmp_path, "stale-before")
    try:
        secret = load_secret(first.coordinator_root)
        assert secret is not None
        # The grant was taken, and last heartbeated, before the reclaim.
        with monkeypatch.context() as clock:
            clock.setattr(cs, "monotonic_seconds", lambda: reclaim_tick - 1_000)
            _Client("127.0.0.1", first.port, secret).post(
                "/hooks/pre-edit", {"session_id": sid, "path": "plan.md"}
            )
        assert _sweep(first, reclaim_tick) == 1
    finally:
        first.shutdown()

    second = _restart_on(tmp_path, "stale-after")
    try:
        secret = load_secret(second.coordinator_root)
        assert secret is not None
        payload = _operator_status(_Client("127.0.0.1", second.port, secret))
    finally:
        second.shutdown()

    agent = str(session_to_agent_id(sid))
    assert [row for row in payload["sessions"] if row["agent_id"] == agent] == []


def _reclaim_an_unnamed_holder(coordinator, agent: uuid.UUID, path: str, reclaim_tick: int) -> None:
    """``agent`` holds ``path`` EXCLUSIVE and last heartbeated 1000 seconds
    before ``reclaim_tick``, when the real sweep pass reclaims it. The agent
    never calls the coordinator, so the coordinator has no name for it."""
    artifact_id = coordinator.registry.resolve_or_register(path, content_hash="")
    coordinator.registry.set_agent_state(
        artifact_id, agent, MESIState.EXCLUSIVE, trigger="test_setup", tick=reclaim_tick - 1_000
    )
    coordinator.service.record_heartbeat(agent_id=agent, now_tick=reclaim_tick - 1_000)
    assert _sweep(coordinator, reclaim_tick) == 1


def test_status_lists_an_unnamed_reclaim_only_row_through_its_last_second_and_drops_it_after(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The window for an unnamed reclaim-only row is 24 hours from the
    agent's NEWEST reclaim, inclusive: a reclaim exactly 86400 seconds old is
    listed and one a second older is not, and an agent with an old and a
    recent reclaim is listed, with both paths. The window is the literal
    86400, never read from the code under test."""
    from ccs.adapters.claude_code import coordinator_server as cs

    now = int(time.time())
    at_edge, past_edge, an_hour_ago, mixed = (uuid.uuid4() for _ in range(4))
    _reclaim_an_unnamed_holder(coordinator, at_edge, "edge.md", now - 86_400)
    _reclaim_an_unnamed_holder(coordinator, past_edge, "old.md", now - 86_401)
    _reclaim_an_unnamed_holder(coordinator, an_hour_ago, "hour.md", now - 3_600)
    _reclaim_an_unnamed_holder(coordinator, mixed, "mixed-old.md", now - 86_500)
    _reclaim_an_unnamed_holder(coordinator, mixed, "mixed-new.md", now - 60)

    monkeypatch.setattr(cs, "monotonic_seconds", lambda: now)
    rows = {row["agent_id"]: row for row in _operator_status(client)["sessions"]}

    edge_row = rows[str(at_edge)]
    assert edge_row["agent_name"] is None
    assert edge_row["states"] == {}
    assert edge_row["reclaimed"] == {
        "edge.md": {"trigger": "reclaim_heartbeat", "reclaimed_at_unix_ts": now - 86_400}
    }
    assert str(past_edge) not in rows
    assert rows[str(an_hour_ago)]["reclaimed"] == {
        "hour.md": {"trigger": "reclaim_heartbeat", "reclaimed_at_unix_ts": now - 3_600}
    }
    assert rows[str(mixed)]["reclaimed"] == {
        "mixed-old.md": {"trigger": "reclaim_heartbeat", "reclaimed_at_unix_ts": now - 86_500},
        "mixed-new.md": {"trigger": "reclaim_heartbeat", "reclaimed_at_unix_ts": now - 60},
    }


def _post_edit_cas(client: _Client, sid: str, expected_version: int, label: str) -> dict:
    status, body = client.post("/hooks/post-edit-cas", {
        "session_id": sid, "path": "plan.md", "success": True,
        "content_hash": _hash(label), "expected_version": expected_version,
    })
    assert status == 200, body
    return body


def _plan_version(payload: dict) -> int:
    [entry] = [a for a in payload["tracked_artifacts"] if a["path"] == "plan.md"]
    return entry["version"]


def test_status_keeps_a_reclaim_listed_while_the_holders_compare_and_swap_is_refused(
    coordinator, client: _Client
) -> None:
    """The reclaim moved the path's ownership generation past the holder's
    read, and over the hooks a re-read does not capture the new one, so the
    holder's compare-and-swap is refused before and after a SHARED re-read
    beside a peer. The entry stays listed throughout and nothing moves the
    version. Only the holder's next pre-edit, a write grant, clears it."""
    sid, peer = _sid("cas-refused-195"), _sid("cas-refused-peer-195")
    assert client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})[0] == 200
    reclaim_tick = int(time.time()) + 999_999
    assert _sweep(coordinator, reclaim_tick) == 1
    cause = {"plan.md": {"trigger": "reclaim_heartbeat", "reclaimed_at_unix_ts": reclaim_tick}}
    version = _plan_version(_operator_status(client))
    # The holder's claim was taken at generation 0 and the reclaim moved the
    # path to 1, so the refusal names that lost token.
    refused = {
        "ok": False, "reason": "stale_read_generation", "current_version": version,
        "captured_generation": 0, "owner_generation": 1,
    }

    assert _post_edit_cas(client, sid, version, "cas-before-reread") == refused
    row = _row_for(_operator_status(client), sid)
    assert row["states"] == {}
    assert row["reclaimed"] == cause

    client.post("/hooks/pre-read", {"session_id": peer, "path": "plan.md", "content_hash": _hash("x")})
    client.post("/hooks/pre-read", {"session_id": sid, "path": "plan.md", "content_hash": _hash("x")})
    assert _post_edit_cas(client, sid, version, "cas-after-reread") == refused
    payload = _operator_status(client)
    assert _row_for(payload, sid)["states"] == {"plan.md": "SHARED"}
    assert _row_for(payload, sid)["reclaimed"] == cause
    assert _row_for(payload, peer)["states"] == {"plan.md": "SHARED"}
    assert _plan_version(payload) == version

    assert client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})[0] == 200
    row = _row_for(_operator_status(client), sid)
    assert row["states"] == {"plan.md": "EXCLUSIVE"}
    assert row["reclaimed"] == {}


def test_a_reclaimed_sessions_reread_with_no_other_holder_is_shared_and_stays_listed(
    coordinator, client: _Client
) -> None:
    """Over the hooks a reclaimed session that re-reads a path no other
    session holds is granted SHARED, not EXCLUSIVE: the re-read is not a write
    grant, so the entry stays listed and its compare-and-swap stays refused
    until it edits the path again."""
    sid = _sid("sole-reread-195")
    assert client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})[0] == 200
    reclaim_tick = int(time.time()) + 999_999
    assert _sweep(coordinator, reclaim_tick) == 1
    version = _plan_version(_operator_status(client))

    client.post("/hooks/pre-read", {"session_id": sid, "path": "plan.md", "content_hash": _hash("x")})
    payload = _operator_status(client)
    assert [row["agent_id"] for row in payload["sessions"]] == [str(session_to_agent_id(sid))]
    row = _row_for(payload, sid)
    assert row["states"] == {"plan.md": "SHARED"}
    assert row["reclaimed"] == {
        "plan.md": {"trigger": "reclaim_heartbeat", "reclaimed_at_unix_ts": reclaim_tick}
    }
    assert _post_edit_cas(client, sid, version, "cas-sole-reread") == {
        "ok": False, "reason": "stale_read_generation", "current_version": version,
        "captured_generation": 0, "owner_generation": 1,
    }


# ----------------------------------------------------------------------
# The lost token on commit refusals
#
# A refusal names the committer's recorded claim and the path's ownership
# generation as two body keys, both or neither: neither when the committer
# never recorded a claim. Generation 0 is a new path's; a sweep reclaim moves
# it to 1 and a peer's acquire does not move it. Every expected body is a
# hand-written literal.
# ----------------------------------------------------------------------

_PAIR_KEYS = ("captured_generation", "owner_generation")


def _post_edit(client: _Client, sid: str, label: str, path: str = "plan.md") -> dict:
    status, body = client.post("/hooks/post-edit", {
        "session_id": sid, "path": path, "content_hash": _hash(label), "success": True,
    })
    assert status == 200, body
    return body


def _commit_over_the_lease(client: _Client, sid: str, path: str, label: str) -> None:
    assert client.post("/hooks/pre-edit", {"session_id": sid, "path": path})[0] == 200
    assert _post_edit(client, sid, label, path) == {"ok": True}


def _session_token(client: _Client, sid: str, paths: list[str]) -> str:
    status, body = client.post("/session/begin", {"session_id": sid, "read_set": paths})
    assert status == 200 and body["ok"] is True, body
    return body["session_token"]


def test_a_reclaimed_lease_holders_commit_names_the_lost_token(
    coordinator, client: _Client
) -> None:
    """The reclaimed arm keeps its prose and ``reclaimed: true`` and adds the
    pair: the claim taken at generation 0 against the reclaim's 1."""
    sid = _sid("lost-token-reclaimed")
    assert client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})[0] == 200
    assert _sweep(coordinator, int(time.time()) + 999_999) == 1

    body = _post_edit(client, sid, "lost-token-reclaimed-late")
    reason = body.pop("reason")
    assert body == {
        "ok": False, "reclaimed": True, "captured_generation": 0, "owner_generation": 1,
    }
    assert reason.startswith("commit_not_allowed: your M/E grant on plan.md was reclaimed by the coordinator sweep")
    assert "Underlying coordinator error: commit_not_allowed agent=" in reason


def test_a_reclaimed_lease_holders_commit_names_the_lost_token_after_the_notice_was_read(
    coordinator, client: _Client
) -> None:
    """A plain pre-read surfaces the reclaim notice first, so the commit's
    refusal is the bare one, ``{ok, reason}``; it gains the same pair. The
    re-read records no claim over the hooks, so the claim is still 0."""
    sid = _sid("lost-token-bare")
    assert client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})[0] == 200
    assert _sweep(coordinator, int(time.time()) + 999_999) == 1
    client.post("/hooks/pre-read", {"session_id": sid, "path": "plan.md", "content_hash": _hash("x")})

    body = _post_edit(client, sid, "lost-token-bare-late")
    reason = body.pop("reason")
    assert body == {"ok": False, "captured_generation": 0, "owner_generation": 1}
    assert reason.startswith("commit_not_allowed agent=")
    assert "state=MESIState.SHARED reclaimed_by=reclaim_heartbeat" in reason


def test_a_preempted_lease_holders_commit_carries_the_pair(
    coordinator, client: _Client
) -> None:
    """The preempted arm gains the pair too. A peer's acquire ends the claim
    without moving the generation, so here the pair is equal: it says the
    claim is current, and ``preempted: true`` says why the commit lost."""
    editor, peer = _sid("lost-token-editor"), _sid("lost-token-peer")
    for who in (editor, peer):
        assert client.post("/hooks/pre-edit", {"session_id": who, "path": "plan.md"})[0] == 200

    body = _post_edit(client, editor, "lost-token-preempted-late")
    reason = body.pop("reason")
    assert body == {
        "ok": False, "preempted": True, "captured_generation": 0, "owner_generation": 0,
    }
    assert reason.startswith("commit_not_allowed: your EXCLUSIVE grant on plan.md was preempted by agent ")


def test_the_post_edit_fence_refusal_carries_the_pair_from_its_exception(
    coordinator, client: _Client
) -> None:
    """MANUFACTURED STATE: the generation is bumped directly while the grant
    stays EXCLUSIVE, as in ``tests/test_fencing.py``. The shipped commit
    decides under one hold, which closes the window a live sweep would need,
    so this is the only way to reach the fence arm. Its body carries the pair
    the fenced persist raised with."""
    sid = _sid("lost-token-fence")
    assert client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})[0] == 200
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    coordinator.registry._conn.execute(
        "UPDATE artifacts SET owner_generation = owner_generation + 1 WHERE id = ?",
        (artifact_id.hex,),
    )
    before = coordinator.registry.get_artifact(artifact_id).version

    assert _post_edit(client, sid, "lost-token-fence-late") == {
        "ok": False, "reason": "stale_read_generation", "current_version": before,
        "captured_generation": 0, "owner_generation": 1,
    }


def test_the_post_edit_fence_refusal_reports_the_raised_pair_not_a_later_read(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The fence arm answers with the pair the raise carried, never one read
    when the arm runs, which could postdate the decision. A stand-in raise
    names (5, 9) while the registry still reads owner generation 0."""
    sid = _sid("lost-token-fence-raised")
    assert client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})[0] == 200
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    version = coordinator.registry.get_artifact(artifact_id).version

    def fenced(**_kwargs: object) -> None:
        raise StaleReadGeneration("fenced", captured_generation=5, owner_generation=9)

    monkeypatch.setattr(coordinator.service, "commit", fenced)

    assert coordinator.registry.get_owner_generation(artifact_id) == 0
    assert _post_edit(client, sid, "lost-token-fence-raised-late") == {
        "ok": False, "reason": "stale_read_generation", "current_version": version,
        "captured_generation": 5, "owner_generation": 9,
    }


def test_a_post_edit_refusal_of_another_kind_carries_no_pair(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only the typed not-held refusal is read for a pair. Any other
    CoherenceError from the commit has no pair attributes and keeps the plain
    fail-closed body."""
    sid = _sid("lost-token-other-error")
    assert client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})[0] == 200

    def broken(**_kwargs: object) -> None:
        raise InvariantViolationError("invariant broken")

    monkeypatch.setattr(coordinator.service, "commit", broken)

    assert _post_edit(client, sid, "lost-token-other-error-late") == {
        "ok": False, "reason": "invariant broken",
    }


def test_a_claimless_sessions_lease_commit_refusal_carries_no_pair(
    coordinator, client: _Client
) -> None:
    """A session that only pre-read the path recorded no claim, so its
    lease-route refusal has neither key, never a null."""
    sid = _sid("lost-token-claimless")
    client.post("/hooks/pre-read", {"session_id": sid, "path": "plan.md", "content_hash": _hash("x")})

    body = _post_edit(client, sid, "lost-token-claimless-late")
    reason = body.pop("reason")
    assert body == {"ok": False}
    assert reason.startswith("commit_not_allowed agent=")


def test_a_pre_read_only_sessions_compare_and_swap_conflict_carries_no_pair(
    coordinator, client: _Client
) -> None:
    """A hook pre-read records no claim, so the session's conflict body has
    neither key, never a null. The reader reads after the peer's commit and
    sends the version before it."""
    reader, writer = _sid("lost-token-reader"), _sid("lost-token-writer")
    _commit_over_the_lease(client, writer, "plan.md", "lost-token-writer-v2")
    client.post("/hooks/pre-read", {"session_id": reader, "path": "plan.md", "content_hash": _hash("x")})

    assert _post_edit_cas(client, reader, 1, "lost-token-reader-late") == {
        "ok": False, "reason": "version_mismatch", "current_version": 2,
    }


def test_snapshot_session_refusals_carry_no_pair(coordinator, client: _Client) -> None:
    """A snapshot session commits as an identity minted from its token, which
    records no claim, so neither route's refusal carries a key. The owner's
    own claim on the path, taken by its pre-edit, does not leak in."""
    owner, writer = _sid("lost-token-snapshot-owner"), _sid("lost-token-snapshot-writer")
    _commit_over_the_lease(client, owner, "plan.md", "lost-token-snapshot-v2")
    token = _session_token(client, owner, ["plan.md"])
    _commit_over_the_lease(client, writer, "plan.md", "lost-token-snapshot-v3")

    assert client.post("/session/commit", {
        "session_id": owner, "session_token": token, "path": "plan.md", "content": "late",
    }) == (200, {"ok": False, "reason": "version_mismatch", "current_version": 3})
    assert client.post("/session/commit_all", {
        "session_id": owner, "session_token": token,
        "writes": [{"path": "plan.md", "content": "late"}],
    }) == (200, {
        "ok": False, "reason": "conflict",
        "per_artifact": {"plan.md": {"reason": "version_mismatch", "current_version": 3}},
    })


def test_snapshot_refusals_carry_the_pair_only_for_a_member_with_a_claim(
    coordinator, client: _Client
) -> None:
    """MANUFACTURED STATE: no shipped path records a claim for a snapshot
    session's token-minted committer, so one is planted on ``plan.md`` with
    the registry's own claim-recording read. The batch names the pair on that
    member only, and the single-artifact route names it as well."""
    owner, writer = _sid("lost-token-planted-owner"), _sid("lost-token-planted-writer")
    for path in ("plan.md", "task.md"):
        client.post("/hooks/pre-read", {"session_id": owner, "path": path, "content_hash": _hash("x")})
    token = _session_token(client, owner, ["plan.md", "task.md"])
    for path in ("plan.md", "task.md"):
        _commit_over_the_lease(client, writer, path, f"lost-token-planted-{path}")
    committer = uuid.uuid5(uuid.NAMESPACE_URL, token)
    plan_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    coordinator.registry.set_agent_state(plan_id, committer, MESIState.SHARED, trigger="fetch", tick=1)

    assert client.post("/session/commit_all", {
        "session_id": owner, "session_token": token,
        "writes": [{"path": "plan.md", "content": "late"}, {"path": "task.md", "content": "late"}],
    }) == (200, {
        "ok": False, "reason": "conflict",
        "per_artifact": {
            "plan.md": {
                "reason": "version_mismatch", "current_version": 2,
                "captured_generation": 0, "owner_generation": 0,
            },
            "task.md": {"reason": "version_mismatch", "current_version": 2},
        },
    })
    assert client.post("/session/commit", {
        "session_id": owner, "session_token": token, "path": "plan.md", "content": "late",
    }) == (200, {
        "ok": False, "reason": "version_mismatch", "current_version": 2,
        "captured_generation": 0, "owner_generation": 0,
    })


def test_no_pre_edit_or_pre_read_deny_carries_the_pair(
    strict_coordinator, strict_client: _Client
) -> None:
    """A reclaimed session with a claim on a strict path is denied both hooks
    while a peer holds it. A deny is no commit refusal: neither key appears
    anywhere in the body. The Read goes first: since #514 the Read after a
    stale deny is admitted when its bytes match the record."""
    holder, peer, path = _sid("lost-token-deny-holder"), _sid("lost-token-deny-peer"), "data/a.json"
    assert strict_client.post("/hooks/pre-edit", {"session_id": holder, "path": path})[0] == 200
    assert _sweep(strict_coordinator, int(time.time()) + 999_999) == 1
    assert strict_client.post("/hooks/pre-edit", {"session_id": peer, "path": path})[0] == 200

    for hook, extra in (("pre-read", {"content_hash": _hash("x")}), ("pre-edit", {})):
        status, body = strict_client.post(f"/hooks/{hook}", {"session_id": holder, "path": path, **extra})
        assert status == 200, body
        assert body["hookSpecificOutput"]["permissionDecision"] == "deny", (hook, body)
        assert not any(key in json.dumps(body) for key in _PAIR_KEYS), (hook, body)


# ----------------------------------------------------------------------
# Targeted grant handoff routes (#185)
#
# The four require-class verbs -- transfer, accept, decline, withdraw -- and
# what a handoff changes on the routes that already exist: the giver's typed
# refusal on every write route, the per-grant answer of a release that is not a
# clean success, and the structured ``handoff`` key on the pre-read, pre-edit,
# post-edit and compare-and-swap bodies while a record exists. Every expected
# body is a hand-written literal; the ids in it are computed from the session
# ids the test itself supplies, never read back from the code under test.
# ----------------------------------------------------------------------

_TRANSFER = "/handoff/transfer"
_ACCEPT = "/handoff/accept"
_DECLINE = "/handoff/decline"
_WITHDRAW = "/handoff/withdraw"
_HANDOFF_ROUTES = (_TRANSFER, _ACCEPT, _DECLINE, _WITHDRAW)

#: FROZEN duplicates of the four static degraded bodies: one per verb, failed
#: and unconfirmed, the transfer's naming no grant (every grant of an
#: all-or-nothing transfer is equally unconfirmed).
_HANDOFF_DEGRADED = {
    _TRANSFER: {"ok": False, "degraded": True, "reason": "handoff_transfer_unconfirmed"},
    _ACCEPT: {"ok": False, "degraded": True, "reason": "handoff_accept_unconfirmed"},
    _DECLINE: {"ok": False, "degraded": True, "reason": "handoff_decline_unconfirmed"},
    _WITHDRAW: {"ok": False, "degraded": True, "reason": "handoff_withdraw_unconfirmed"},
}
_MALFORMED_SUBAGENT_ERROR = {"error": "agent_id must be 1-64 chars of [A-Za-z0-9_-]"}


@dataclasses.dataclass(frozen=True)
class _Session:
    """A claimed session: its id and the principal it presents."""

    sid: str
    principal: str

    @property
    def agent(self) -> str:
        """The session-level agent id, spelled as the handoff bodies spell it."""
        return str(session_to_agent_id(self.sid))

    def composite(self, subagent: str) -> uuid.UUID:
        return session_to_agent_id(self.sid, subagent)


def _claimed(client: _Client) -> _Session:
    sid = str(uuid.uuid4())
    return _Session(sid, _explicit_claim(client, sid))


def _read(client: _Client, who: _Session, path: str, subagent: str | None = None) -> dict:
    body: dict = {"session_id": who.sid, "path": path}
    if subagent is not None:
        body["agent_id"] = subagent
    status, answer = client.post("/hooks/pre-read", body, principal=who.principal)
    assert status == 200, answer
    return answer


def _transfer(
    client: _Client, giver: _Session, successor: Any, grants: list, **extra: Any
) -> tuple[int, dict]:
    return client.post(
        _TRANSFER,
        {"session_id": giver.sid, "successor": successor, "grants": grants, **extra},
        principal=giver.principal,
    )


def _verb(client: _Client, route: str, who: _Session, path: str) -> tuple[int, dict]:
    return client.post(route, {"session_id": who.sid, "path": path}, principal=who.principal)


def _state(coordinator, path: str, agent_id: uuid.UUID) -> MESIState | None:
    artifact_id = coordinator.registry.lookup_artifact_id_by_name(path)
    assert artifact_id is not None, f"{path} was never registered"
    return coordinator.registry.get_agent_state(artifact_id, agent_id)


def _record(coordinator, path: str):
    artifact_id = coordinator.registry.lookup_artifact_id_by_name(path)
    assert artifact_id is not None, f"{path} was never registered"
    return coordinator.registry.get_transfer_record(artifact_id)


def _handed(
    giver: _Session, successor: _Session, path: str, *,
    version: int = 1, shape: str = "SHARED", status: str = "pending",
) -> dict:
    """A transferred grant's per-grant entry, as a literal."""
    return {
        "path": path, "transferred": True, "giver": giver.agent,
        "successor": successor.agent, "version_at_transfer": version,
        "hold_shape": shape, "status": status,
    }


def _hand_off(
    client: _Client, giver: _Session, successor: _Session, path: str, subagent: str = "inc-1"
) -> None:
    """``giver`` reads ``path`` under the incarnation ``subagent`` and hands it to
    ``successor``, presenting that incarnation."""
    _read(client, giver, path, subagent)
    answer = _transfer(client, giver, successor.agent, [{"path": path, "agent_id": subagent}])
    assert answer == (200, {"ok": True, "grants": [_handed(giver, successor, path)]}), answer


def _projection(
    giver: _Session, successor: _Session, role: str, *,
    shape: str = "SHARED", status: str = "pending", live: bool = True, **extra: Any,
) -> dict:
    """The ``handoff`` key a body carries while a record exists, as a
    literal: session-level ids only, no session id, no timestamp."""
    return {
        "role": role, "giver": giver.agent, "successor": successor.agent,
        "version_at_transfer": 1, "hold_shape": shape, "status": status,
        "live": live, **extra,
    }


# --- the four routes: boundary validation ------------------------------------


@pytest.mark.parametrize("route", _HANDOFF_ROUTES, ids=lambda r: r.rsplit("/", 1)[1])
def test_a_handoff_route_refuses_a_missing_or_malformed_session_id(
    route: str, client: _Client
) -> None:
    """Each verb answers 400 for a request that names no acting session or a
    malformed one, before the principal gate or any registry read -- the
    sibling routes' validation, in their own words. Prevents a verb acting
    for an identity it could not resolve."""
    body = {"path": "plan.md", "successor": str(uuid.uuid4()), "grants": [{"path": "plan.md"}]}
    assert client.post(route, body) == (400, {"error": "missing session_id"})
    assert client.post(route, {**body, "session_id": "not-a-uuid"}) == (
        400, {"error": "session_id must be a UUID (8-4-4-4-12 hex with hyphens)"})
    if route != _TRANSFER:
        assert client.post(route, {"session_id": _sid("no-path")}) == (
            400, {"error": "missing or empty path"})


@pytest.mark.parametrize(("change", "error"), [
    ({"grants": None}, "grants must be a non-empty list of {path, agent_id}"),
    ({"grants": []}, "grants must be a non-empty list of {path, agent_id}"),
    ({"grants": "plan.md"}, "grants must be a non-empty list of {path, agent_id}"),
    ({"grants": ["plan.md"]}, "each grant must be a {path, agent_id} object"),
    ({"grants": [{"path": "/plan.md"}]}, "path must be relative (no leading /)"),
    ({"grants": [{"path": "plan.md"}, {"path": "plan.md"}]}, "grants contains duplicate paths"),
    ({"grants": [{"path": f"p{i}/plan.md"} for i in range(65)]}, "grants exceeds 64 paths"),
    ({"grants": [{"path": "plan.md", "agent_id": "bad id!"}]},
     "agent_id must be 1-64 chars of [A-Za-z0-9_-]"),
    ({"agent_id": 42}, "agent_id must be 1-64 chars of [A-Za-z0-9_-]"),
    ({"successor": None}, "missing successor"),
], ids=[
    "no-grants", "empty-grants", "grants-not-a-list", "grant-not-an-object",
    "absolute-path", "duplicate-path", "too-many-grants", "malformed-grant-subagent",
    "malformed-subagent", "no-successor",
])
def test_transfer_refuses_a_request_it_cannot_read_and_changes_nothing(
    change: dict, error: str, coordinator, client: _Client
) -> None:
    """A transfer whose grant set or acting identity cannot be read is a 400
    naming the field, and nothing moves. A malformed subagent id is refused
    rather than read as the parent, because the parent's grant is not the one
    the caller asked to give away (the session-stop and effect-fence rule)."""
    giver, successor = _claimed(client), _claimed(client)
    _read(client, giver, "plan.md", "inc-1")
    body = {
        "session_id": giver.sid, "successor": successor.agent,
        "grants": [{"path": "plan.md", "agent_id": "inc-1"}], **change,
    }
    assert client.post(_TRANSFER, body, principal=giver.principal) == (400, {"error": error})
    assert _state(coordinator, "plan.md", giver.composite("inc-1")) == MESIState.SHARED
    assert _record(coordinator, "plan.md") is None


# --- transfer: the per-grant answer and the successor id ---------------------


def test_transfer_answers_each_grant_with_the_normalised_session_level_ids(
    coordinator, client: _Client
) -> None:
    """One request, two grants: the held read is
    transferred and reported with the SESSION-LEVEL giver and successor ids
    although the giver presented an incarnation and named the successor by
    the composite id of one of its subagents (in the 32-hex form a stale
    summary publishes); the path the giver does not hold is refused as not
    held and left exactly as it was, so the top-level answer is false.

    Prevents a composite reaching the record (the fence keys on the
    session-level id) and a mixed answer reading as success."""
    giver, successor = _claimed(client), _claimed(client)
    _read(client, giver, "plan.md", "inc-1")
    _read(client, successor, "spec.md", "worker")  # registers the successor's subagent
    named = successor.composite("worker").hex

    answer = _transfer(client, giver, named, [
        {"path": "plan.md", "agent_id": "inc-1"}, {"path": "spec.md", "agent_id": "inc-1"},
    ])

    assert answer == (200, {"ok": False, "grants": [
        _handed(giver, successor, "plan.md"),
        {"path": "spec.md", "transferred": False, "reason": "handoff_not_held"},
    ]})
    assert _state(coordinator, "plan.md", giver.composite("inc-1")) == MESIState.INVALID
    assert _state(coordinator, "spec.md", giver.composite("inc-1")) is None
    assert _state(coordinator, "spec.md", successor.composite("worker")) == MESIState.SHARED
    record, live = _record(coordinator, "plan.md")
    assert live is True
    assert record.giver == session_to_agent_id(giver.sid)
    assert record.successor == session_to_agent_id(successor.sid)
    assert record.holder == giver.composite("inc-1")
    assert _record(coordinator, "spec.md") is None


def test_a_transfer_naming_only_unregistered_paths_answers_not_held_and_registers_nothing(
    coordinator, client: _Client
) -> None:
    """A transfer whose every path was never registered answers each one
    not held, without reaching the service (which refuses an empty
    transfer), and leaves the paths unregistered: a handoff request never
    mints the artifact it names."""
    giver, successor = _claimed(client), _claimed(client)
    _read(client, successor, "spec.md")  # registers the successor

    answer = _transfer(client, giver, successor.agent, [
        {"path": "never-registered.md"}, {"path": "also-never.md"},
    ])

    assert answer == (200, {"ok": False, "grants": [
        {"path": "never-registered.md", "transferred": False, "reason": "handoff_not_held"},
        {"path": "also-never.md", "transferred": False, "reason": "handoff_not_held"},
    ]})
    assert coordinator.registry.lookup_artifact_id_by_name("never-registered.md") is None
    assert coordinator.registry.lookup_artifact_id_by_name("also-never.md") is None


def test_transfer_presents_a_different_incarnation_per_path(
    coordinator, client: _Client
) -> None:
    """A client presents, per path, the incarnation that holds its claim
    there; the request-level ``agent_id`` is the default for a grant that
    names none. Both grants transfer, and each incarnation's row is the one
    that moved INVALID."""
    giver, successor = _claimed(client), _claimed(client)
    _read(client, giver, "plan.md", "inc-1")
    _read(client, giver, "spec.md", "inc-2")

    answer = _transfer(
        client, giver, successor.agent,
        [{"path": "plan.md", "agent_id": "inc-1"}, {"path": "spec.md"}], agent_id="inc-2",
    )

    assert answer == (200, {"ok": True, "grants": [
        _handed(giver, successor, "plan.md"), _handed(giver, successor, "spec.md"),
    ]})
    assert _state(coordinator, "plan.md", giver.composite("inc-1")) == MESIState.INVALID
    assert _state(coordinator, "spec.md", giver.composite("inc-2")) == MESIState.INVALID


def test_transfer_to_the_callers_own_session_is_refused_as_self(
    coordinator, client: _Client
) -> None:
    """A successor that normalises to the caller's own session -- its own
    subagent's composite, or its session-level id -- is refused as self, and
    the read is left as it was. A handoff is between sessions."""
    giver = _claimed(client)
    _read(client, giver, "plan.md", "inc-1")
    _read(client, giver, "task.md", "helper")  # the giver's own subagent, now named
    for named in (str(giver.composite("helper")), giver.agent):
        answer = _transfer(client, giver, named, [{"path": "plan.md", "agent_id": "inc-1"}])
        assert answer == (200, {"ok": False, "grants": [
            {"path": "plan.md", "transferred": False, "reason": "handoff_to_self"},
        ]}), named
    assert _state(coordinator, "plan.md", giver.composite("inc-1")) == MESIState.SHARED
    assert _record(coordinator, "plan.md") is None


@pytest.mark.parametrize("named", [
    "not-an-agent-id", "", 42, ["x"], {"id": 1}, True, "0" * 31,
    "{11111111-1111-4111-8111-111111111111}",
    "urn:uuid:11111111-1111-4111-8111-111111111111",
], ids=[
    "word", "empty", "int", "list", "object", "bool", "short-hex", "braced", "urn",
])
def test_a_malformed_successor_is_refused_for_every_grant_and_changes_nothing(
    named: Any, coordinator, client: _Client
) -> None:
    """A successor id that is not a well-formed agent id refuses EVERY
    grant with its own typed reason, inside an HTTP 200 -- not a 400, and
    never a downgrade to a plain release (the stated exception to the
    malformed-optional-field rule)."""
    giver = _claimed(client)
    _read(client, giver, "plan.md", "inc-1")
    _read(client, giver, "spec.md", "inc-1")
    answer = _transfer(client, giver, named, [
        {"path": "plan.md", "agent_id": "inc-1"}, {"path": "spec.md", "agent_id": "inc-1"},
    ])
    assert answer == (200, {"ok": False, "grants": [
        {"path": "plan.md", "transferred": False, "reason": "handoff_successor_malformed"},
        {"path": "spec.md", "transferred": False, "reason": "handoff_successor_malformed"},
    ]})
    for path in ("plan.md", "spec.md"):
        assert _state(coordinator, path, giver.composite("inc-1")) == MESIState.SHARED
        assert _record(coordinator, path) is None


def test_a_successor_the_coordinator_never_saw_is_refused_as_unknown(
    coordinator, client: _Client
) -> None:
    """A well-formed id that is neither bound to a principal nor in the
    live name map is refused as unknown, and the read is left alone."""
    giver = _claimed(client)
    _read(client, giver, "plan.md", "inc-1")
    answer = _transfer(client, giver, str(uuid.uuid4()), [{"path": "plan.md", "agent_id": "inc-1"}])
    assert answer == (200, {"ok": False, "grants": [
        {"path": "plan.md", "transferred": False, "reason": "handoff_successor_unknown"},
    ]})
    assert _state(coordinator, "plan.md", giver.composite("inc-1")) == MESIState.SHARED


def test_a_composite_successor_is_known_only_while_the_name_map_holds_it(
    tmp_path: Path,
) -> None:
    """A composite successor id -- here a volume incarnation's -- is
    accepted while the coordinator's live name map holds it, and normalised
    to its session. After a restart the map is empty, and the same id is
    refused as unknown EVEN THOUGH it still holds a SHARED row: on this
    backend every HTTP identity binds a principal before it holds a row, so a
    row-holding id the map does not know can only be an incarnation the map
    lost, and the handler never hands it to the registry, whose grant-row arm
    would count it known. The successor's session-level id stays known
    across the restart through its principal binding (the control)."""
    first = _restart_on(tmp_path, "handoff-before-restart")
    try:
        client = _Client("127.0.0.1", first.port, load_secret(first.coordinator_root))
        giver, successor = _claimed(client), _claimed(client)
        _read(client, successor, "task.md", "inc-b")  # the incarnation holds a SHARED row
        _read(client, giver, "plan.md", "inc-a")
        _read(client, giver, "spec.md", "inc-a")
        named = str(successor.composite("inc-b"))
        answer = _transfer(client, giver, named, [{"path": "plan.md", "agent_id": "inc-a"}])
        assert answer == (200, {"ok": True, "grants": [_handed(giver, successor, "plan.md")]})
    finally:
        first.shutdown()

    second = _restart_on(tmp_path, "handoff-after-restart")
    try:
        client = _Client("127.0.0.1", second.port, load_secret(second.coordinator_root))
        assert _state(second, "task.md", successor.composite("inc-b")) == MESIState.SHARED
        answer = _transfer(client, giver, named, [{"path": "spec.md", "agent_id": "inc-a"}])
        assert answer == (200, {"ok": False, "grants": [
            {"path": "spec.md", "transferred": False, "reason": "handoff_successor_unknown"},
        ]})
        assert _state(second, "spec.md", giver.composite("inc-a")) == MESIState.SHARED
        assert _record(second, "spec.md") is None

        answer = _transfer(client, giver, successor.agent, [{"path": "spec.md", "agent_id": "inc-a"}])
        assert answer == (200, {"ok": True, "grants": [_handed(giver, successor, "spec.md")]})
    finally:
        second.shutdown()


def test_a_refused_grant_carries_what_its_refusal_names(coordinator, client: _Client) -> None:
    """Refusals rendered on the wire: a transfer of a path another session
    handed off is refused naming the pending pair and, in static text with no
    id, what ends that handoff; a re-send of a handoff its successor declined
    is refused carrying the declined status. Nothing changes either time."""
    giver, successor = _claimed(client), _claimed(client)
    other, other_successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    _read(client, other, "plan.md", "o-1")

    answer = _transfer(client, other, other_successor.agent, [{"path": "plan.md", "agent_id": "o-1"}])
    assert answer == (200, {"ok": False, "grants": [{
        "path": "plan.md", "transferred": False, "reason": "handoff_in_flight",
        "giver": giver.agent, "successor": successor.agent,
        "detail": (
            "another session's handoff of this path is live; it ends when its "
            "successor declines, its giver withdraws, or any session writes the path"
        ),
    }]})
    assert _state(coordinator, "plan.md", other.composite("o-1")) == MESIState.SHARED

    assert _verb(client, _DECLINE, successor, "plan.md") == (200, {"ok": True, "status": "declined"})
    answer = _transfer(client, giver, successor.agent, [{"path": "plan.md", "agent_id": "inc-1"}])
    assert answer == (200, {"ok": False, "grants": [{
        "path": "plan.md", "transferred": False, "reason": "handoff_ended",
        "giver": giver.agent, "successor": successor.agent, "version_at_transfer": 1,
        "hold_shape": "SHARED", "status": "declined",
    }]})
    assert _record(coordinator, "plan.md")[0].status == "declined"


def test_a_name_the_registration_did_not_write_never_normalises_a_successor(
    tmp_path: Path,
) -> None:
    """A composite resolves to a session only through the display name
    ``register_session`` wrote for that very id. An id whose map entry carries
    another session's name (seeded straight into the map here) is not
    normalised to that session: the transfer refuses it as unknown instead of
    handing the path to a session nobody named."""
    stray = uuid.uuid4()
    server = CoordinatorHTTPServer(tmp_path, port=0, instance_id="handoff-seeded-names")
    server.serve_in_thread()
    try:
        client = _Client("127.0.0.1", server.port, load_secret(server.coordinator_root))
        giver, successor = _claimed(client), _claimed(client)
        with server._agent_names_lock:
            server._agent_names[stray] = f"claude-session-{successor.sid}"
        _read(client, giver, "plan.md", "inc-1")
        answer = _transfer(client, giver, str(stray), [{"path": "plan.md", "agent_id": "inc-1"}])
        assert answer == (200, {"ok": False, "grants": [
            {"path": "plan.md", "transferred": False, "reason": "handoff_successor_unknown"},
        ]})
        assert _record(server, "plan.md") is None
    finally:
        server.shutdown()


# --- accept, decline, withdraw ---------------------------------------------


def test_accept_decline_and_withdraw_answer_their_typed_results(
    coordinator, client: _Client
) -> None:
    """The three verbs on the wire: the successor accepts or declines, the giver
    withdraws, anyone else is refused with the typed reason carrying the
    record's status, a record that ended is refused as not live, and a path
    with no record at all answers not live with no status."""
    giver, successor, other = _claimed(client), _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    _hand_off(client, giver, successor, "spec.md")

    assert _verb(client, _ACCEPT, other, "plan.md") == (
        200, {"ok": False, "reason": "handoff_not_successor", "status": "pending"})
    assert _verb(client, _ACCEPT, successor, "plan.md") == (200, {"ok": True, "status": "completed"})
    assert _verb(client, _WITHDRAW, successor, "plan.md") == (
        200, {"ok": False, "reason": "handoff_not_giver", "status": "completed"})
    assert _verb(client, _WITHDRAW, giver, "plan.md") == (200, {"ok": True, "status": "withdrawn"})
    assert _verb(client, _WITHDRAW, giver, "plan.md") == (
        200, {"ok": False, "reason": "handoff_not_live", "status": "withdrawn"})
    assert _verb(client, _DECLINE, other, "spec.md") == (
        200, {"ok": False, "reason": "handoff_not_successor", "status": "pending"})
    assert _verb(client, _DECLINE, successor, "spec.md") == (200, {"ok": True, "status": "declined"})
    _read(client, other, "task.md")
    assert _verb(client, _ACCEPT, successor, "task.md") == (
        200, {"ok": False, "reason": "handoff_not_live"})
    assert _verb(client, _DECLINE, successor, "never-seen/plan.md") == (
        200, {"ok": False, "reason": "handoff_not_live"})
    assert _record(coordinator, "plan.md")[0].status == "withdrawn"
    assert _record(coordinator, "spec.md")[0].status == "declined"


@pytest.mark.parametrize("route", _HANDOFF_ROUTES, ids=lambda r: r.rsplit("/", 1)[1])
def test_a_handoff_verb_cut_short_by_the_watchdog_answers_unconfirmed_and_lands_nothing(
    route: str, coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A watchdog that fires while a verb waits for the lock. With the registry lock held
    past the watchdog deadline, each verb answers its ONE static fail-closed
    body -- failed and unconfirmed, never a success, the transfer's naming no
    grant -- and once the lock frees, the abandoned body aborts at the
    registry lock: no record is written or relabelled and no grant moves.
    The real watchdog is driven; nothing is stubbed."""
    import ccs.adapters.claude_code.coordinator_server as mod

    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    _read(client, giver, "spec.md", "inc-1")
    caller, extra = {
        _TRANSFER: (giver, {
            "successor": successor.agent, "grants": [{"path": "spec.md", "agent_id": "inc-1"}],
        }),
        _ACCEPT: (successor, {"path": "plan.md"}),
        _DECLINE: (successor, {"path": "plan.md"}),
        _WITHDRAW: (giver, {"path": "plan.md"}),
    }[route]
    record_before = _record(coordinator, "plan.md")
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timeouts_before = coordinator._watchdog_timeouts_total
    aborts_before = coordinator._watchdog_late_aborts_total
    completions_before = coordinator._watchdog_late_completion_total

    with _HeldRegistryLock(coordinator) as held:
        answer = client.post(route, {"session_id": caller.sid, **extra}, principal=caller.principal)
        held.release()
    _await_abandoned_body_settled(
        coordinator, aborts_before=aborts_before, completions_before=completions_before)

    assert answer == (200, _HANDOFF_DEGRADED[route])
    assert coordinator._watchdog_timeouts_total == timeouts_before + 1
    assert coordinator._watchdog_late_aborts_total == aborts_before + 1
    assert coordinator._watchdog_late_completion_total == completions_before
    assert _record(coordinator, "plan.md") == record_before
    assert _record(coordinator, "spec.md") is None
    assert _state(coordinator, "spec.md", giver.composite("inc-1")) == MESIState.SHARED


# --- the giver is refused on every write route, with the typed reason --------


def _giver_refusal(giver: _Session, successor: _Session, *, shape: str) -> dict:
    """What a fenced giver's write answers on the compare-and-swap route: the
    typed reason with the successor and the version at transfer as top-level
    fields, and the ``handoff`` key. The pre-edit and post-edit routes add
    their hook envelope beside it (:func:`_giver_deny_envelope`,
    :func:`_commit_arm_envelope`)."""
    return {
        "ok": False, "reason": "handed_off", "successor": successor.agent,
        "version_at_transfer": 1,
        "handoff": _projection(giver, successor, "giver", shape=shape),
    }


def _giver_deny_envelope(successor: _Session, path: str, version: int = 1) -> dict:
    """The giver's pre-edit deny envelope, as a literal."""
    s = successor.agent[:8]
    return {
        "hookEventName": "PreToolUse",
        "permissionDecision": "deny",
        "permissionDecisionReason": (
            f"Edit denied: you handed {path} to agent {s} at v{version}, so this "
            f"session can no longer write it. The handoff ends when agent {s} "
            f"writes {path}, when agent {s} declines it, or when you withdraw it "
            f"on your user's or host's instruction. Stop and report to your user "
            f"that {path} was handed off. This denial is structural; retrying "
            f"the same operation will produce the same denial."
        ),
    }


def _commit_arm_envelope(successor: _Session, path: str, version: int = 1) -> dict:
    """The post-edit handoff arm in the post-tool context envelope, as a literal."""
    s = successor.agent[:8]
    return {
        "hookEventName": "PostToolUse",
        "additionalContext": (
            f"Commit refused: you handed {path} to agent {s} at v{version}, so "
            f"this session can no longer write it. Your edit landed in your local "
            f"worktree but was not given a version by the coordinator. The "
            f"handoff ends when agent {s} writes {path}, when agent {s} declines "
            f"it, or when you withdraw it on your user's or host's instruction. "
            f"Stop and report to your user that {path} was handed off."
        ),
    }


def test_a_fenced_givers_pre_edit_is_refused_with_the_typed_reason(
    coordinator, client: _Client
) -> None:
    """The giver's pessimistic re-acquire, from a fresh incarnation,
    is refused with the typed reason at the top level and the deny envelope
    beside it, and takes no grant. Without its own arm ahead of the generic
    CoherenceError one, the refusal would be answered as the exception's
    prose; without the envelope the hook client would let the edit proceed."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    answer = client.post(
        "/hooks/pre-edit", {"session_id": giver.sid, "agent_id": "inc-2", "path": "plan.md"},
        principal=giver.principal,
    )
    assert answer == (200, {
        **_giver_refusal(giver, successor, shape="SHARED"),
        "hookSpecificOutput": _giver_deny_envelope(successor, "plan.md"),
    })
    assert _state(coordinator, "plan.md", giver.composite("inc-2")) is None


def test_a_transfer_landing_between_the_giver_check_and_the_acquire_is_still_denied(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The race the pre-edit's second arm covers: the handler's own giver
    check misses (the transfer lands just after it), so the acquire raises
    the typed refusal, and that must map to the same deny body. Without the
    arm the giver gets the bare typed refusal with no deny envelope, and the
    hook client lets the Edit land on disk."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    real = coordinator.service.live_handoff_given_by
    calls = []

    def missing_once(*args: Any, **kwargs: Any):
        calls.append(args)
        return None if len(calls) == 1 else real(*args, **kwargs)

    monkeypatch.setattr(coordinator.service, "live_handoff_given_by", missing_once)
    answer = client.post(
        "/hooks/pre-edit", {"session_id": giver.sid, "agent_id": "inc-2", "path": "plan.md"},
        principal=giver.principal,
    )

    assert len(calls) >= 2, "the acquire never consulted the giver check"
    assert answer == (200, {
        **_giver_refusal(giver, successor, shape="SHARED"),
        "hookSpecificOutput": _giver_deny_envelope(successor, "plan.md"),
    })
    assert _state(coordinator, "plan.md", giver.composite("inc-2")) is None


def test_a_fenced_givers_post_edit_commit_is_refused_with_the_typed_reason(
    coordinator, client: _Client
) -> None:
    """The giver fence on the pessimistic commit: a giver whose EXCLUSIVE grant was handed
    off reports its edit; the commit is refused with the typed reason and the
    version does not move. Fails if the post-edit success arm loses its giver
    arm (the refusal would be answered as prose) or the route stops passing
    the session-level identity."""
    giver, successor = _claimed(client), _claimed(client)
    _pre_edit_with(client, giver.sid, giver.principal, "plan.md")
    answer = _transfer(client, giver, successor.agent, [{"path": "plan.md"}])
    assert answer == (200, {"ok": True, "grants": [
        _handed(giver, successor, "plan.md", shape="EXCLUSIVE")]})

    answer = client.post("/hooks/post-edit", {
        "session_id": giver.sid, "path": "plan.md", "success": True,
        "content_hash": _hash("late-edit"),
    }, principal=giver.principal)

    assert answer == (200, {
        **_giver_refusal(giver, successor, shape="EXCLUSIVE"),
        "hookSpecificOutput": _commit_arm_envelope(successor, "plan.md"),
    })
    assert _artifact_version(coordinator, "plan.md") == 1


def test_a_fenced_givers_compare_and_swap_from_a_fresh_incarnation_is_refused(
    coordinator, client: _Client
) -> None:
    """The measured lost update, on the route: the giver read at v1 under one
    incarnation and handed the path off; its compare-and-swap at v1 from a
    re-minted incarnation -- a row the registry has never seen, which the
    version check alone would admit -- is refused with the typed reason, and
    the version stays 1. Fails if the route stops passing the session-level
    identity: the fresh composite is then not the giver and the write wins."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    answer = client.post("/hooks/post-edit-cas", {
        "session_id": giver.sid, "agent_id": "inc-2", "path": "plan.md",
        "content_hash": _hash("late"), "expected_version": 1,
    }, principal=giver.principal)
    assert answer == (200, _giver_refusal(giver, successor, shape="SHARED"))
    assert _artifact_version(coordinator, "plan.md") == 1


def _begin(client: _Client, who: _Session, path: str, principal: str | None) -> str:
    status, body = client.post(
        "/session/begin", {"session_id": who.sid, "read_set": [path]}, principal=principal)
    assert status == 200 and body["ok"] is True, body
    return body["session_token"]


def test_a_fenced_givers_snapshot_commits_are_refused_with_the_typed_reason(
    coordinator, client: _Client
) -> None:
    """The giver fence on the two snapshot-session routes, which already pass the session
    owner as the caller identity: each needs its own arm ahead of the generic
    CoherenceError one, or the refusal is answered as prose. The batch names
    the member it refused."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    token = _begin(client, giver, "plan.md", giver.principal)
    answer = client.post("/session/commit", {
        "session_id": giver.sid, "session_token": token, "path": "plan.md", "content": "late",
    }, principal=giver.principal)
    assert answer == (200, {
        "ok": False, "reason": "handed_off", "successor": successor.agent,
        "version_at_transfer": 1,
    })
    answer = client.post("/session/commit_all", {
        "session_id": giver.sid, "session_token": token,
        "writes": [{"path": "plan.md", "content": "late"}],
    }, principal=giver.principal)
    assert answer == (200, {
        "ok": False, "reason": "handed_off", "path": "plan.md",
        "successor": successor.agent, "version_at_transfer": 1,
    })
    assert _artifact_version(coordinator, "plan.md") == 1


def test_a_fenced_givers_restore_registration_is_refused_with_the_typed_reason(
    coordinator, client: _Client
) -> None:
    """The giver fence on the restore registration, whose controller is the session-level
    identity derived from the session id: a giver registering a restored
    member it handed off is refused like any other write -- the typed reason
    naming the member, not the generic arm's prose -- and nothing lands."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    status, checkpoint = client.post("/workspace/checkpoint", {
        "session_id": giver.sid, "name": "before-handoff", "window_min": 1.0,
        "window_max": 1.0, "members": [{
            "member_path": "plan.md", "native_token": "v1",
            "fingerprint": _hash("restored"), "captured_at": 1.0,
        }],
    }, principal=giver.principal)
    assert status == 200 and checkpoint["ok"] is True, checkpoint
    answer = client.post("/workspace/restore/register", {
        "session_id": giver.sid, "checkpoint_id": checkpoint["checkpoint_id"],
        "writes": [{"member_path": "plan.md", "fingerprint": _hash("restored")}],
    }, principal=giver.principal)
    assert answer == (200, {
        "ok": False, "reason": "handed_off", "path": "plan.md",
        "successor": successor.agent, "version_at_transfer": 1,
    })
    assert _artifact_version(coordinator, "plan.md") == 1


def test_a_snapshot_commit_without_a_principal_acts_as_the_bound_session_it_names(
    coordinator, client: _Client
) -> None:
    """Accepted behaviour, pinned the way the accept-class reads pin theirs.
    /session/begin and /session/commit are accept-class, so a request that
    presents no principal and names a BOUND session commits as that session:
    naming the live record's successor it completes the record, and naming
    its giver it is fenced with the giver reason. The route's posture text
    states both, and no longer claims an absent principal admits nothing."""
    from ccs.adapters.claude_code.coordinator_server import _CALLER_PRINCIPAL_POSTURE

    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    _hand_off(client, giver, successor, "spec.md")

    token = _begin(client, successor, "plan.md", None)
    status, body = client.post("/session/commit", {
        "session_id": successor.sid, "session_token": token, "path": "plan.md", "content": "v2",
    })
    assert status == 200 and body["ok"] is True and body["version"] == 2, body
    assert _record(coordinator, "plan.md")[0].status == "completed"

    token = _begin(client, giver, "spec.md", None)
    answer = client.post("/session/commit", {
        "session_id": giver.sid, "session_token": token, "path": "spec.md", "content": "late",
    })
    assert answer == (200, {
        "ok": False, "reason": "handed_off", "successor": successor.agent,
        "version_at_transfer": 1,
    })

    harm = _CALLER_PRINCIPAL_POSTURE[("POST", "/session/commit")].harm
    for stated in ("presents no principal and names a bound session",
                   "fenced as that session when it is a live record's giver",
                   "completes the record as that session when it is the record's successor",
                   "stored as the counterparty of an overtake otherwise"):
        assert stated in harm, f"/session/commit's harm text does not state {stated!r}: {harm}"
    assert "admits nothing more" not in harm, harm


# --- the release answer: per grant only when it is not a clean success -------


def _record_watchdog_aborts(coordinator, monkeypatch: pytest.MonkeyPatch) -> list:
    """Record the abort event each request hands the watchdog, so a test can
    check that the release runs under that request's own event: only that
    one is set when the request times out."""
    aborts: list = []
    run = coordinator.run_with_watchdog

    def recording(fn, abort=None, **kwargs):
        aborts.append(abort)
        return run(fn, abort, **kwargs)

    monkeypatch.setattr(coordinator, "run_with_watchdog", recording)
    return aborts


def test_a_clean_session_stop_answers_todays_exact_bytes(coordinator, client: _Client) -> None:
    """A stop that releases every grant answers
    the body the Node backend mirrors -- no per-grant list. The paths come
    back in the order the registry lists the session's rows, which the
    corpus pins on both backends (warn_mode/18); no order is promised."""
    sid = _sid("clean-stop")
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "spec.md"})
    assert client.post("/hooks/session-stop", {"session_id": sid}) == (
        200, {"ok": True, "released_artifacts": ["plan.md", "spec.md"]})


def test_a_session_stop_that_keeps_a_grant_answers_per_grant(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When the second release fails, the stop answers
    top-level false with the first grant reported released (with its cause)
    and the second still held (with its reason), and the second grant really
    is still held. It used to answer ``ok: true`` with the failure only
    logged, so a client dropping its record on the top-level answer forgot a
    grant the coordinator still held."""
    sid = _sid("partial-stop")
    agent_id = session_to_agent_id(sid)
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "spec.md"})
    spec_id = coordinator.registry.lookup_artifact_id_by_name("spec.md")
    release = coordinator.service.release_to_reader
    aborts = _record_watchdog_aborts(coordinator, monkeypatch)

    def failing_on_spec(request: Any, **kwargs: Any):
        assert kwargs.get("abort") is not None
        assert kwargs["abort"] is aborts[-1]
        if request.artifact_id == spec_id:
            raise CoherenceError("release refused by the test")
        return release(request, **kwargs)

    monkeypatch.setattr(coordinator.service, "release_to_reader", failing_on_spec)
    answer = client.post("/hooks/session-stop", {"session_id": sid})

    assert answer == (200, {
        "ok": False,
        "released_artifacts": ["plan.md"],
        "grants": [
            {"path": "plan.md", "held": False, "cause": "release"},
            {"path": "spec.md", "held": True, "reason": "release refused by the test"},
        ],
    })
    assert _state(coordinator, "plan.md", agent_id) == MESIState.SHARED
    assert _state(coordinator, "spec.md", agent_id) == MESIState.EXCLUSIVE


def test_a_failed_edit_release_that_keeps_its_grant_answers_per_grant(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The post-edit twin of the stop above: when a failed-edit report's
    release is refused, the answer keeps its top-level false and reason and
    adds the per-grant entry naming the grant still held, and the grant
    really is still held. Fails if the answer falls back to the bare
    ``{ok, reason}``, which a client dropping its record on the top-level
    answer reads as nothing held."""
    sid = _sid("failed-edit-held")
    agent_id = session_to_agent_id(sid)
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    aborts = _record_watchdog_aborts(coordinator, monkeypatch)

    def refusing(*_args: Any, **kwargs: Any):
        assert kwargs.get("abort") is not None
        assert kwargs["abort"] is aborts[-1]
        raise CoherenceError("release refused by the test")

    monkeypatch.setattr(coordinator.service, "release_to_reader", refusing)
    answer = client.post("/hooks/post-edit", {
        "session_id": sid, "path": "plan.md", "success": False,
    })

    assert answer == (200, {
        "ok": False,
        "reason": "release refused by the test",
        "grants": [{"path": "plan.md", "held": True, "reason": "release refused by the test"}],
    })
    assert _state(coordinator, "plan.md", agent_id) == MESIState.EXCLUSIVE


def test_a_givers_failed_edit_report_is_answered_handed_off_and_changes_nothing(
    tmp_path: Path,
) -> None:
    """A post-edit reporting failure from the giver of a
    live record is not a clean success. It answers top-level false with the
    grant reported not held and handed to the successor at the transfer
    version, carries the typed reason, and changes nothing -- no release is
    issued (the state log records no ``invalidate``), the record is not
    withdrawn, and the version does not move."""
    entries: list[dict] = []
    server = CoordinatorHTTPServer(
        tmp_path, port=0, instance_id="handoff-failed-edit", state_log=entries.append)
    server.serve_in_thread()
    try:
        client = _Client("127.0.0.1", server.port, load_secret(server.coordinator_root))
        giver, successor = _claimed(client), _claimed(client)
        _pre_edit_with(client, giver.sid, giver.principal, "plan.md")
        answer = _transfer(client, giver, successor.agent, [{"path": "plan.md"}])
        assert answer == (200, {"ok": True, "grants": [
            _handed(giver, successor, "plan.md", shape="EXCLUSIVE")]})
        record_before = _record(server, "plan.md")
        logged_before = len(entries)

        answer = client.post("/hooks/post-edit", {
            "session_id": giver.sid, "path": "plan.md", "success": False,
        }, principal=giver.principal)

        assert answer == (200, {
            "ok": False, "reason": "handed_off", "successor": successor.agent,
            "version_at_transfer": 1,
            "grants": [{
                "path": "plan.md", "held": False, "cause": "handoff",
                "successor": successor.agent, "version_at_transfer": 1,
            }],
            "handoff": _projection(giver, successor, "giver", shape="EXCLUSIVE"),
        })
        assert entries[logged_before:] == [], "the failed edit moved a grant"
        assert _record(server, "plan.md") == record_before
        assert _artifact_version(server, "plan.md") == 1
    finally:
        server.shutdown()


def test_a_failed_edit_report_off_a_handoff_keeps_todays_bytes(
    coordinator, client: _Client
) -> None:
    """A failed-edit release that succeeds, on a path with no record, is
    a clean success and answers today's exact body (corpus warn_mode/17)."""
    sid = _sid("clean-failed-edit")
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    assert client.post("/hooks/post-edit", {
        "session_id": sid, "path": "plan.md", "success": False,
    }) == (200, {"ok": True, "released": True})


# --- an ended attempt: the stop that reports it forgets it (#525) -------------
#
# A CoherentVolume starts a new attempt (a composite agent id) on every
# compare-and-swap conflict and re-mint. A stop carrying ``ended: true`` and
# the attempt's agent_id reports that attempt over: after the stop's releases,
# the coordinator deletes its records and drops its display name and its
# stale-warning markers. Nothing else ends an identity: a parent Stop is a
# session between turns, and a SubagentStop can be blocked and the subagent
# resumed under the same id.

_STOP = "/hooks/session-stop"


@dataclasses.dataclass(frozen=True)
class _Identity:
    """One identity of a claimed session, posting hooks through ``client``:
    the session itself, or with ``subagent`` one of its attempts, a composite
    agent id."""

    client: _Client
    who: _Session
    subagent: str | None = None

    @property
    def agent_id(self) -> uuid.UUID:
        return session_to_agent_id(self.who.sid, self.subagent)

    def post(self, route: str, fields: dict) -> tuple[int, dict]:
        """POST ``fields`` to ``route`` as this identity, presenting its
        session's principal."""
        body: dict = {"session_id": self.who.sid, **fields}
        if self.subagent is not None:
            body["agent_id"] = self.subagent
        return self.client.post(route, body, principal=self.who.principal)


def _stop(identity: _Identity, extra: dict | None = None) -> tuple[int, dict]:
    """A session-stop for ``identity``, ``extra`` added to its body."""
    return identity.post(_STOP, extra or {})


def _edit_as(identity: _Identity, path: str) -> None:
    status, answer = identity.post("/hooks/pre-edit", {"path": path})
    assert status == 200 and answer.get("ok") is True, answer


def _outwrite(writer: _Identity, path: str) -> None:
    """``writer`` edits ``path`` and commits it, a version past every read."""
    _edit_as(writer, path)
    status, answer = writer.post("/hooks/post-edit", {"path": path, "content_hash": _hash("v2"), "success": True})
    assert status == 200 and answer.get("ok") is True, answer


def _status_row_of(client: _Client, agent_id: uuid.UUID) -> dict | None:
    """The operator-tier ``/status`` row for ``agent_id``, or None when the
    payload does not list it."""
    rows = [row for row in _operator_status(client)["sessions"] if row["agent_id"] == str(agent_id)]
    assert len(rows) <= 1, rows
    return rows[0] if rows else None


def _attempt_in_every_state(coordinator, client: _Client) -> tuple[_Identity, _Identity]:
    """An attempt holding spec.md EXCLUSIVE, task.md SHARED and plan.md
    INVALID with a notice queued, a peer session having taken plan.md from
    it. Returns the attempt and that peer."""
    attempt, peer = _Identity(client, _claimed(client), "inc-1"), _Identity(client, _claimed(client))
    _edit_as(attempt, "spec.md")
    _read(client, attempt.who, "task.md", "inc-1")
    _edit_as(attempt, "plan.md")
    _edit_as(peer, "plan.md")
    assert _status_row_of(client, attempt.agent_id)["states"] == {"spec.md": "EXCLUSIVE", "task.md": "SHARED"}
    assert _state(coordinator, "plan.md", attempt.agent_id) == MESIState.INVALID
    return attempt, peer


def _mark_warned(coordinator, identity: _Identity, paths: list[str]) -> None:
    """Mark ``identity`` stale-warned on each of ``paths``, as a stale
    pre-read does."""
    for path in paths:
        artifact_id = coordinator.registry.lookup_artifact_id_by_name(path)
        coordinator.mark_stale_warned(identity.agent_id, artifact_id)


def _warned_paths(coordinator, identity: _Identity) -> set[str]:
    """The paths ``identity`` holds a stale-warning marker on."""
    with coordinator._stale_warned_pairs_lock:
        files = [artifact for agent, artifact in coordinator._stale_warned_pairs if agent == identity.agent_id]
    return {coordinator.registry.get_artifact(artifact_id).name for artifact_id in files}


def test_an_ended_stop_releases_the_attempt_then_forgets_its_records_and_name(
    coordinator, client: _Client
) -> None:
    """The stop releases the attempt's write grant and answers as any stop
    does, its notice included; then the attempt's rows in every state, its
    heartbeat, its display name and its stale-warning markers are gone, so
    ``/status`` no longer lists it, while a peer's grant and marker stay.
    Prevents every ended attempt staying in the coordinator and in
    ``/status`` for good."""
    attempt, peer = _attempt_in_every_state(coordinator, client)
    _mark_warned(coordinator, attempt, ["spec.md", "task.md"])
    _mark_warned(coordinator, peer, ["spec.md"])

    status, body = _stop(attempt, {"ended": True})

    assert status == 200, body
    assert (body["ok"], body["released_artifacts"]) == (True, ["spec.md"])
    assert [notice["path"] for notice in body["notices"]] == ["plan.md"]
    for path in ("spec.md", "plan.md", "task.md"):
        assert _state(coordinator, path, attempt.agent_id) is None, path
    assert coordinator.registry.last_heartbeat_tick(attempt.agent_id) is None
    assert coordinator.agent_name_for(attempt.agent_id) is None
    assert _status_row_of(client, attempt.agent_id) is None
    assert (_warned_paths(coordinator, attempt), _warned_paths(coordinator, peer)) == (set(), {"spec.md"})
    assert _state(coordinator, "plan.md", peer.agent_id) == MESIState.EXCLUSIVE


def test_a_malformed_ended_is_refused_400_and_releases_nothing(
    coordinator, client: _Client
) -> None:
    """``ended`` that is not a boolean (null included), or true on a stop
    that names no agent_id, answers 400 in the Node backend's words. A stop
    with no agent_id is a parent Stop, a session between turns, so it can
    never end. Neither the attempt's nor the session's grant is released."""
    owner = _claimed(client)
    attempt, session = _Identity(client, owner, "inc-1"), _Identity(client, owner)
    _edit_as(attempt, "plan.md")
    _edit_as(session, "spec.md")

    for ended in ("yes", 1, 0, None, {}, []):
        assert _stop(attempt, {"ended": ended}) == (
            400, {"error": "ended must be a boolean"}), ended
    for subagent in (None, ""):
        assert _stop(_Identity(client, owner, subagent), {"ended": True}) == (
            400, {"error": "ended requires agent_id"}), subagent

    assert _state(coordinator, "plan.md", attempt.agent_id) == MESIState.EXCLUSIVE
    assert _state(coordinator, "spec.md", session.agent_id) == MESIState.EXCLUSIVE
    assert coordinator.agent_name_for(attempt.agent_id) is not None


def test_ended_is_checked_before_the_agent_id_and_the_principal(client: _Client) -> None:
    """The order the Node backend checks in: the session_id first, then a
    malformed ``ended``, so a body malformed in two of them gets one answer
    from both backends; a well-formed ``ended`` leaves a malformed agent_id
    to its own refusal. Like that refusal, it comes before the principal
    gate."""
    owner = _claimed(client)
    body = {"session_id": owner.sid, "agent_id": "not an id"}
    assert client.post(_STOP, {**body, "session_id": "not-a-uuid", "ended": "yes"}, principal=owner.principal) == (
        400, {"error": "session_id must be a UUID (8-4-4-4-12 hex with hyphens)"})
    assert client.post(_STOP, {**body, "ended": "yes"}, principal=owner.principal) == (
        400, {"error": "ended must be a boolean"})
    assert client.post(_STOP, {**body, "ended": True}, principal=owner.principal) == (
        400, _MALFORMED_SUBAGENT_ERROR)
    assert client.post(
        _STOP, {"session_id": owner.sid, "agent_id": "inc-1", "ended": 1}, principal="not-its-principal",
    ) == (400, {"error": "ended must be a boolean"})


@pytest.mark.parametrize(
    "extra", [{}, {"ended": False}, {"some_later_field": 1}], ids=["no-ended", "ended-false", "unknown-key"]
)
def test_a_stop_that_reports_no_end_keeps_the_attempts_rows(
    extra: dict, coordinator, client: _Client
) -> None:
    """Without ``ended: true`` an attempt's stop answers today's bytes and
    forgets nothing: its rows stay SHARED and ``/status`` keeps listing it.
    A key the handler does not know is ignored, which is why a volume that
    sends ``ended`` to a coordinator predating it gets this same answer."""
    attempt = _Identity(client, _claimed(client), "inc-1")
    _edit_as(attempt, "plan.md")
    _read(client, attempt.who, "task.md", "inc-1")

    assert _stop(attempt, extra) == (200, {"ok": True, "released_artifacts": ["plan.md"]})

    assert _status_row_of(client, attempt.agent_id)["states"] == {"plan.md": "SHARED", "task.md": "SHARED"}
    assert coordinator.registry.last_heartbeat_tick(attempt.agent_id) is not None
    assert coordinator.agent_name_for(attempt.agent_id) is not None


def test_a_parent_stop_reporting_no_end_needs_no_agent_id(coordinator, client: _Client) -> None:
    """Only ``ended: true`` needs an agent_id. A parent Stop carrying
    ``ended: false`` and no agent_id answers today's bytes and releases the
    session's grant. Prevents a parent Stop that reports no end being
    refused for the agent_id it never names."""
    session = _Identity(client, _claimed(client))
    _edit_as(session, "spec.md")

    assert _stop(session, {"ended": False}) == (200, {"ok": True, "released_artifacts": ["spec.md"]})

    assert _state(coordinator, "spec.md", session.agent_id) == MESIState.SHARED


@pytest.mark.parametrize("subagent", [None, "worker-1"], ids=["parent-stop", "subagent-stop"])
def test_a_stopped_identity_a_peer_then_outwrites_is_still_denied_its_edit(
    subagent: str | None, strict_plan_coordinator, strict_plan_client: _Client
) -> None:
    """A parent Stop and a plain SubagentStop end nothing: the identity keeps
    its row and its name, and after a peer commits the strict file it read,
    its edit is denied stale, as before. A SubagentStop can be blocked and
    the subagent resumed under the same id; a deleted row would turn this
    deny into an admit."""
    client = strict_plan_client
    stopped, writer = _Identity(client, _claimed(client), subagent), _Identity(client, _claimed(client))
    status, read = stopped.post("/hooks/pre-read", {"path": "plan.md", "content_hash": _hash("v1")})
    assert status == 200 and read.get("status") == "fresh", read

    assert _stop(stopped) == (200, {"ok": True, "released_artifacts": []})
    assert _state(strict_plan_coordinator, "plan.md", stopped.agent_id) == MESIState.SHARED
    assert strict_plan_coordinator.agent_name_for(stopped.agent_id) is not None
    _outwrite(writer, "plan.md")

    status, edit = stopped.post("/hooks/pre-edit", {"path": "plan.md"})

    assert status == 200 and edit.get("ok") is False, edit
    reason = edit["hookSpecificOutput"]["permissionDecisionReason"]
    assert reason.startswith("Stale read denied: plan.md was updated by agent "), reason


def _refuse_release(*_args: Any, **_kwargs: Any) -> bool:
    raise CoherenceError("release refused by the test")


def test_an_ended_stop_whose_release_fails_keeps_every_row_and_the_name(
    coordinator, client: _Client, caplog: pytest.LogCaptureFixture
) -> None:
    """A release that fails inside the stop leaves its grant held, so the
    forget is refused: the answer lists that grant held, no row of the
    attempt is deleted, its name stays in ``/status``, and the refusal is
    logged. Prevents an ended stop dropping the records of a grant the
    coordinator still enforces."""
    attempt = _Identity(client, _claimed(client), "inc-1")
    _edit_as(attempt, "plan.md")
    _read(client, attempt.who, "task.md", "inc-1")

    with pytest.MonkeyPatch.context() as patch, caplog.at_level(logging.WARNING, logger=_CSRV):
        patch.setattr(coordinator.service, "release_to_reader", _refuse_release)
        answer = _stop(attempt, {"ended": True})

    assert answer == (200, {"ok": False, "released_artifacts": [], "grants": [
        {"path": "plan.md", "held": True, "reason": "release refused by the test"},
    ]})
    assert _state(coordinator, "plan.md", attempt.agent_id) == MESIState.EXCLUSIVE
    assert _state(coordinator, "task.md", attempt.agent_id) == MESIState.SHARED
    assert coordinator.registry.last_heartbeat_tick(attempt.agent_id) is not None
    row = _status_row_of(client, attempt.agent_id)
    assert row is not None and row["agent_name"] is not None
    assert row["states"] == {"plan.md": "EXCLUSIVE", "task.md": "SHARED"}
    assert "forget_not_allowed" in caplog.text


@pytest.mark.parametrize("presented", ["absent", "foreign"])
def test_an_ended_stop_refused_for_its_principal_forgets_nothing(
    presented: str, coordinator, client: _Client
) -> None:
    """An ended stop naming a claimed session's attempt, with no principal or
    with another session's, is refused HTTP 400 at the caller-principal gate,
    and the gate comes before the forget: the attempt's row, heartbeat,
    display name and stale-warning marker all stay. The attempt holds no
    write grant, so only the gate stands between the stop and the forget.
    Control: the same stop with the session's own principal forgets them.

    Prevents a caller that cannot present a session's principal forgetting
    that session's attempts."""
    attempt = _Identity(client, _claimed(client), "inc-1")
    _read(client, attempt.who, "task.md", "inc-1")
    _mark_warned(coordinator, attempt, ["task.md"])
    principal, refusal = {
        "absent": (None, _PRINCIPAL_ABSENT_REFUSAL),
        "foreign": (_claimed(client).principal, _PRINCIPAL_FOREIGN_REFUSAL),
    }[presented]
    body = {"session_id": attempt.who.sid, "agent_id": attempt.subagent, "ended": True}

    assert client.post(_STOP, body, principal=principal) == (400, refusal)

    assert _state(coordinator, "task.md", attempt.agent_id) == MESIState.SHARED
    assert coordinator.registry.last_heartbeat_tick(attempt.agent_id) is not None
    assert coordinator.agent_name_for(attempt.agent_id) is not None
    assert _warned_paths(coordinator, attempt) == {"task.md"}
    assert _stop(attempt, {"ended": True}) == (200, {"ok": True, "released_artifacts": []})
    assert (_state(coordinator, "task.md", attempt.agent_id), _warned_paths(coordinator, attempt)) == (None, set()), (
        "control: the same stop, admitted, forgets the attempt")


@pytest.mark.parametrize(("fault", "message"), [
    pytest.param(sqlite3.OperationalError, "database is locked", id="store-fault"),
    pytest.param(ValueError, "a backend's own error", id="value-error-not-the-refusal"),
])
def test_an_ended_stop_whose_forget_fails_answers_the_failure_envelope(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch, fault: type[Exception], message: str
) -> None:
    """Only the forget's refusal, a ``ForgetRefused``, is logged and passed
    over. Any other fault in the forget, a store fault or a ``ValueError``
    that is not the refusal, fails the stop as one anywhere in its body does,
    HTTP 200 with the internal-error envelope, never a clean answer, and the
    attempt keeps its name. Prevents an ended stop answering a forget that
    never happened as done."""
    attempt = _Identity(client, _claimed(client), "inc-1")
    _edit_as(attempt, "plan.md")

    def failing(*_args: Any, **_kwargs: Any) -> int:
        raise fault(message)

    monkeypatch.setattr(coordinator.service, "forget_agent", failing)

    envelope = {**_INTERNAL_ERROR_ENVELOPE, "reason": f"internal: {fault.__name__}"}
    assert _stop(attempt, {"ended": True}) == (200, envelope)
    assert coordinator.agent_name_for(attempt.agent_id) is not None


def _late_counts(coordinator) -> tuple[int, int]:
    """The watchdog's late-abort and late-completion counts."""
    return coordinator._watchdog_late_aborts_total, coordinator._watchdog_late_completion_total


def _assert_the_late_forget_aborted(coordinator, attempt: _Identity, before: tuple[int, int]) -> None:
    """Once the abandoned stop body settles, it aborted at the forget, which
    was all it had left to do: the attempt keeps its task.md read and its
    name. ``before`` is :func:`_late_counts` from before the stop."""
    aborts_before, completions_before = before
    _await_abandoned_body_settled(
        coordinator, aborts_before=aborts_before, completions_before=completions_before)
    assert _late_counts(coordinator) == (aborts_before + 1, completions_before)
    assert _state(coordinator, "task.md", attempt.agent_id) == MESIState.SHARED
    assert coordinator.agent_name_for(attempt.agent_id) is not None


def test_an_ended_stop_the_watchdog_already_answered_forgets_nothing(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With the registry lock held past the watchdog deadline, an ended stop
    answers the degraded body, and once the lock frees its abandoned body
    aborts at the forget. The attempt holds no write grant and no peer has
    written, so the forget is the only change left for the body to make: the
    attempt keeps its row and its name. The real watchdog is driven."""
    import ccs.adapters.claude_code.coordinator_server as mod

    attempt = _Identity(client, _claimed(client), "inc-1")
    _read(client, attempt.who, "task.md", "inc-1")
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    before = _late_counts(coordinator)

    with _HeldRegistryLock(coordinator) as held:
        answer = _stop(attempt, {"ended": True})
        held.release()

    assert answer == (200, {"ok": True, "degraded": True})
    _assert_the_late_forget_aborted(coordinator, attempt, before)


class _HeldAfterTheDrain:
    """Hold the registry lock from a helper thread from the moment the stop
    has drained its notices until the block exits. The stop calls its forget
    right after the drain, before the watchdog deadline and with no abort
    set, and the forget waits for the lock past that deadline."""

    def __init__(self, coordinator: CoordinatorHTTPServer) -> None:
        self._lock = coordinator.registry._lock
        self._drained, self._held, self._done = threading.Event(), threading.Event(), threading.Event()
        self._thread = threading.Thread(target=self._hold, daemon=True)

    def _hold(self) -> None:
        self._drained.wait(timeout=30.0)
        with self._lock:
            self._held.set()
            self._done.wait(timeout=30.0)

    def after(self, drain: Callable[..., list]) -> Callable[..., list]:
        """``drain``, returning only once the helper holds the lock."""
        def drained_then_held(*args: Any, **kwargs: Any) -> list:
            notices = drain(*args, **kwargs)
            self._drained.set()
            if not self._held.wait(timeout=5.0):
                pytest.fail("the helper thread never took the registry lock after the drain")
            return notices
        return drained_then_held

    def __enter__(self) -> "_HeldAfterTheDrain":
        self._thread.start()
        return self

    def __exit__(self, *exc_info: object) -> None:
        self._drained.set()
        self._done.set()
        self._thread.join(timeout=5.0)


def test_an_ended_stop_whose_forget_waits_out_the_deadline_forgets_nothing(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The registry lock is taken only once the stop has drained its notices,
    so its forget starts before the watchdog deadline, with no abort set, and
    waits for the lock past it. The forget checks the abort once it holds the
    lock, so the abandoned body aborts there: the attempt keeps its row and
    its name. Prevents a forget that checks the abort only before it waits."""
    import ccs.adapters.claude_code.coordinator_server as mod

    attempt = _Identity(client, _claimed(client), "inc-1")
    _read(client, attempt.who, "task.md", "inc-1")
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    before = _late_counts(coordinator)

    with _HeldAfterTheDrain(coordinator) as hold:
        monkeypatch.setattr(mod, "_pop_notices_for_answer", hold.after(mod._pop_notices_for_answer))
        answer = _stop(attempt, {"ended": True})

    assert answer == (200, {"ok": True, "degraded": True})
    _assert_the_late_forget_aborted(coordinator, attempt, before)


def test_an_ended_attempts_id_no_longer_resolves_as_a_handoff_successor(
    coordinator, client: _Client
) -> None:
    """While the attempt's name is held, a transfer naming its composite id
    hands the path to its session; once the attempt has ended, the same id is
    refused as unknown and the giver's read is left alone."""
    giver, successor = _claimed(client), _claimed(client)
    _read(client, successor, "task.md", "inc-b")
    _read(client, giver, "plan.md", "inc-a")
    _read(client, giver, "spec.md", "inc-a")
    named = str(successor.composite("inc-b"))
    assert _transfer(client, giver, named, [{"path": "plan.md", "agent_id": "inc-a"}]) == (
        200, {"ok": True, "grants": [_handed(giver, successor, "plan.md")]})

    assert _stop(_Identity(client, successor, "inc-b"), {"ended": True}) == (
        200, {"ok": True, "released_artifacts": []})

    assert _transfer(client, giver, named, [{"path": "spec.md", "agent_id": "inc-a"}]) == (
        200, {"ok": False, "grants": [
            {"path": "spec.md", "transferred": False, "reason": "handoff_successor_unknown"},
        ]})
    assert _state(coordinator, "spec.md", giver.composite("inc-a")) == MESIState.SHARED
    assert _record(coordinator, "spec.md") is None


def test_an_ended_attempts_sweep_reclaim_stays_listed_without_a_name(
    coordinator, client: _Client
) -> None:
    """A row that records a sweep reclaim outlives the forget, left INVALID,
    so the operator tier still reports the reclaim for its window, on a row
    with no name, as after a restart. Every other trace of the attempt goes."""
    attempt = _Identity(client, _claimed(client), "inc-1")
    _edit_as(attempt, "plan.md")
    assert _sweep(coordinator, int(time.time()) + 999_999) == 1

    status, body = _stop(attempt, {"ended": True})

    assert status == 200 and (body["ok"], body["released_artifacts"]) == (True, []), body
    assert _state(coordinator, "plan.md", attempt.agent_id) == MESIState.INVALID
    assert coordinator.agent_name_for(attempt.agent_id) is None
    row = _status_row_of(client, attempt.agent_id)
    assert row is not None, "the reclaim was dropped with the attempt"
    assert (row["agent_name"], row["states"], row["grants"]) == (None, {}, {})
    assert list(row["reclaimed"]) == ["plan.md"]
    assert row["last_heartbeat_unix_ts"] is None


# --- the handoff key on the four existing bodies -----------------------------


def test_the_read_and_edit_bodies_carry_the_handoff_key_only_while_a_record_exists(
    coordinator, client: _Client
) -> None:
    """With no record the pre-read, pre-edit and post-edit bodies are
    byte-identical to today; while a record exists each carries one
    ``handoff`` key projecting the record for the caller's role -- the
    successor sees its provenance, a bystander the pair it overtook, the
    giver the outcome -- with session-level ids and no session id."""
    giver, successor, bystander = _claimed(client), _claimed(client), _claimed(client)
    assert _read(client, giver, "plan.md", "inc-1") == {"status": "fresh", "version": 1}
    assert client.post(
        "/hooks/pre-edit", {"session_id": bystander.sid, "path": "task.md"},
        principal=bystander.principal) == (200, {"ok": True})
    assert client.post("/hooks/post-edit", {
        "session_id": bystander.sid, "path": "task.md", "success": True,
        "content_hash": _hash("task-v2"),
    }, principal=bystander.principal) == (200, {"ok": True})

    answer = _transfer(client, giver, successor.agent, [{"path": "plan.md", "agent_id": "inc-1"}])
    assert answer == (200, {"ok": True, "grants": [_handed(giver, successor, "plan.md")]})

    read = _read(client, successor, "plan.md")
    assert read["handoff"] == _projection(giver, successor, "successor")
    assert giver.sid not in json.dumps(read) and successor.sid not in json.dumps(read)

    assert client.post(
        "/hooks/pre-edit", {"session_id": bystander.sid, "path": "plan.md"},
        principal=bystander.principal,
    ) == (200, {"ok": True, "handoff": _projection(
        giver, successor, "bystander", status="overtaken", counterparty=bystander.agent),
        "hookSpecificOutput": _context(_advisory(giver, successor, "plan.md"))})
    assert client.post("/hooks/post-edit", {
        "session_id": bystander.sid, "path": "plan.md", "success": True,
        "content_hash": _hash("plan-v2"),
    }, principal=bystander.principal) == (200, {"ok": True, "handoff": _projection(
        giver, successor, "bystander", status="overtaken", live=False,
        counterparty=bystander.agent)})

    read = _read(client, giver, "plan.md")
    assert read["handoff"] == _projection(
        giver, successor, "giver", status="overtaken", live=False, counterparty=bystander.agent)


def test_a_compare_and_swap_win_carries_its_handoff_outcome(
    coordinator, client: _Client
) -> None:
    """The win outcome a volume reads off a compare-and-swap answer: with no record a win
    answers today's bytes; the successor's win at the transfer version
    carries ``outcome: completed`` -- from a fresh incarnation too, because the
    route passes the session-level identity -- and a bystander's win on
    another handed path carries ``outcome: overtaken`` naming itself."""
    giver, successor, bystander = _claimed(client), _claimed(client), _claimed(client)
    _read(client, bystander, "task.md", "b-1")
    assert client.post("/hooks/post-edit-cas", {
        "session_id": bystander.sid, "agent_id": "b-1", "path": "task.md",
        "content_hash": _hash("task-v2"), "expected_version": 1,
    }, principal=bystander.principal) == (200, {"ok": True, "version": 2})

    _hand_off(client, giver, successor, "plan.md")
    _hand_off(client, giver, successor, "spec.md")

    assert client.post("/hooks/post-edit-cas", {
        "session_id": successor.sid, "agent_id": "s-2", "path": "plan.md",
        "content_hash": _hash("plan-v2"), "expected_version": 1,
    }, principal=successor.principal) == (200, {"ok": True, "version": 2, "handoff": _projection(
        giver, successor, "successor", status="completed", live=False, outcome="completed")})

    assert client.post("/hooks/post-edit-cas", {
        "session_id": bystander.sid, "agent_id": "b-2", "path": "spec.md",
        "content_hash": _hash("spec-v2"), "expected_version": 1,
    }, principal=bystander.principal) == (200, {"ok": True, "version": 2, "handoff": _projection(
        giver, successor, "bystander", status="overtaken", live=False,
        counterparty=bystander.agent, outcome="overtaken")})

    read = _read(client, giver, "plan.md")
    assert read["handoff"] == _projection(giver, successor, "giver", status="completed", live=False)


# --- the handoff prose on the hook envelopes ----------------------------------
#
# Hook clients get the handoff as prose too: provenance, the read-first
# warning, the bystander advisory, the live giver's statement on a read and
# the giver's outcome through the context-only PreToolUse envelope on admits,
# and the handoff arm through the PostToolUse envelope on the giver's refused
# commit. Every expected sentence is a hand-written literal; the short ids in
# it are the first eight characters of the session-level ids the test computes
# from its own session ids.


def _context(text: str) -> dict:
    """A context-only PreToolUse envelope: prose, and no permission decision."""
    return {"hookEventName": "PreToolUse", "additionalContext": text}


def _last_block(body: dict) -> str:
    """The last paragraph of an admit's additionalContext: where the handoff
    prose lands, after any notice or stale warning."""
    return body["hookSpecificOutput"]["additionalContext"].split("\n\n")[-1]


def _advisory(giver: _Session, successor: _Session, path: str, version: int = 1) -> str:
    return (
        f"Handoff in progress: agent {giver.agent[:8]} handed {path} to agent "
        f"{successor.agent[:8]} at v{version}. This session is not a party to it; "
        f"its edits are admitted and are recorded as overtaking the handoff."
    )


def _provenance(giver: _Session, path: str, *, version: int, shape: str) -> str:
    g = giver.agent[:8]
    text = (
        f"Handoff: agent {g} handed {path} to this session at v{version}; the "
        f"hold it gave up was {shape}."
    )
    if shape == "EXCLUSIVE":
        text += (
            f" Agent {g} held an uncommitted write claim when it handed {path} "
            f"on, so the file on disk may differ from v{version}; read {path} "
            f"before editing it."
        )
    return text


def _read_first(path: str, version: int) -> str:
    return f"⚠ You have not read {path} at v{version} or later; read it before editing."


def _giver_fenced_read(successor: _Session, path: str, version: int = 1) -> str:
    """The prose a live giver's admitted read carries, as a literal."""
    s = successor.agent[:8]
    return (
        f"Handoff: you handed {path} to agent {s} at v{version}, so this session "
        f"can no longer write it. The handoff ends when agent {s} writes {path}, "
        f"when agent {s} declines it, or when you withdraw it on your user's or "
        f"host's instruction. Until the handoff ends, do not change {path} by any "
        f"route, a shell command included. Stop and report to your user that "
        f"{path} was handed off."
    )


def _ended_unrecorded(path: str, version: int = 1) -> str:
    return (
        f"Handoff ended: the handoff of {path} at v{version} was ended by a write "
        f"at a later version whose writer was not recorded."
    )


def _cas(client: _Client, who: _Session, path: str, expected: int, label: str) -> dict:
    status, answer = client.post("/hooks/post-edit-cas", {
        "session_id": who.sid, "path": path, "content_hash": _hash(label),
        "expected_version": expected,
    }, principal=who.principal)
    assert status == 200, answer
    return answer


def _hand_off_shape(client: _Client, giver: _Session, successor: _Session, shape: str) -> int:
    """``giver`` takes ``plan.md`` in ``shape`` and hands it to ``successor``;
    answers the version at transfer."""
    if shape == "SHARED":
        _read(client, giver, "plan.md")
    else:
        _pre_edit_with(client, giver.sid, giver.principal, "plan.md")
    if shape == "MODIFIED":
        status, body = client.post("/hooks/post-edit", {
            "session_id": giver.sid, "path": "plan.md", "success": True,
            "content_hash": _hash("plan-v2"),
        }, principal=giver.principal)
        assert body == {"ok": True}, body
    version = 2 if shape == "MODIFIED" else 1
    answer = _transfer(client, giver, successor.agent, [{"path": "plan.md"}])
    assert answer == (200, {"ok": True, "grants": [
        _handed(giver, successor, "plan.md", version=version, shape=shape)]}), answer
    return version


@pytest.mark.parametrize("role", ["successor", "bystander", "giver"])
def test_a_pending_re_grounding_rides_the_admit_that_carries_handoff_prose(
    coordinator, client: _Client, role: str
) -> None:
    """After a compaction, the first admitted touch of a handed-off path
    carries the handoff prose AND the deferred re-grounding, handoff first,
    and consumes the flag: the successor's and a bystander's edit, and the
    live giver's read. The prose rides a context-only envelope (no permission
    decision), which the re-grounding seam used to refuse, so the flag stayed
    pending past every such admit and expired with the turn. The giver's
    case is its fresh read: its first read after the transfer is stale, and
    a stale warning already carries an allow."""
    giver, successor, bystander = _claimed(client), _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    who = {"successor": successor, "bystander": bystander, "giver": giver}[role]
    _read(client, who, "spec.md")  # state worth re-grounding, whatever the role
    if role == "giver":
        # The giver's first read after the transfer is stale, and its warning
        # already carries an allow; the next, fresh read is a bare admit.
        _read(client, giver, "plan.md")
    coordinator.mark_compact_pending(who.sid)

    route = "/hooks/pre-read" if role == "giver" else "/hooks/pre-edit"
    status, body = client.post(
        route, {"session_id": who.sid, "path": "plan.md"}, principal=who.principal)

    assert status == 200, body
    envelope = body["hookSpecificOutput"]
    assert "permissionDecision" not in envelope, envelope
    text = envelope["additionalContext"]
    handoff_at = text.index("Handoff")
    reground_at = text.index("Post-compaction re-grounding (agent-coherence):")
    assert handoff_at < reground_at, text
    assert coordinator.has_compact_pending(who.sid) is False


@pytest.mark.parametrize("ending", ["successor commits", "successor declines", "giver withdraws"])
def test_once_the_handoff_ends_the_successor_and_bystanders_are_told_nothing(
    coordinator, client: _Client, ending: str
) -> None:
    """A record that is no longer live keeps its ``handoff`` key, but the
    successor is no longer told it was handed the path and a bystander is no
    longer told a handoff is in progress. Fails if either role's prose
    ignores liveness: the model would then act on a handoff that is over."""
    giver, successor, bystander = _claimed(client), _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    if ending == "successor commits":
        _pre_edit_with(client, successor.sid, successor.principal, "plan.md")
        status, body = client.post("/hooks/post-edit", {
            "session_id": successor.sid, "path": "plan.md", "success": True,
            "content_hash": _hash("plan-v2"),
        }, principal=successor.principal)
        assert status == 200 and body["ok"] is True, body
    elif ending == "successor declines":
        assert _verb(client, _DECLINE, successor, "plan.md") == (
            200, {"ok": True, "status": "declined"})
    else:
        assert _verb(client, _WITHDRAW, giver, "plan.md") == (
            200, {"ok": True, "status": "withdrawn"})

    for who in (successor, bystander):
        read = _read(client, who, "plan.md")
        assert read["handoff"]["live"] is False, read
        context = (read.get("hookSpecificOutput") or {}).get("additionalContext", "")
        assert "Handoff" not in context, (who, context)


def test_a_refused_edit_during_a_handoff_carries_the_key_and_no_prose(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A refusal body (``ok: false``) gets the ``handoff`` key only: the role's
    prose is for an admit. Fails if the prose seam stops checking for one, and
    a bystander whose edit was refused is told its edits are admitted."""
    giver, successor, bystander = _claimed(client), _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")

    def refusing(**_kwargs: Any):
        raise CoherenceError("acquire refused by the test")

    monkeypatch.setattr(coordinator.service, "write", refusing)
    status, body = client.post(
        "/hooks/pre-edit", {"session_id": bystander.sid, "path": "plan.md"},
        principal=bystander.principal)

    assert status == 200
    assert body["ok"] is False, body
    assert "hookSpecificOutput" not in body, body
    assert body["handoff"] == _projection(giver, successor, "bystander")


def test_the_handoff_prose_templates_are_static() -> None:
    """The successor's and bystander's prose and the ended outcomes are
    under the deny's placeholder rule: short agent ids, the path, the version
    at transfer and the hold shape only -- no timestamp -- so the corpus can
    pin their bytes."""
    import re

    from ccs.adapters.claude_code import hook_payloads as payloads

    def placeholders(template: str) -> set[str]:
        return set(re.findall(r"\{([a-z_]+)\}", template))

    assert placeholders(payloads.HANDOFF_PROVENANCE_TEMPLATE) == {
        "giver_short", "path", "version_at_transfer", "hold_shape"}
    assert placeholders(payloads.HANDOFF_UNCOMMITTED_CLAIM_TEMPLATE) == {
        "giver_short", "path", "version_at_transfer"}
    assert placeholders(payloads.HANDOFF_READ_FIRST_TEMPLATE) == {"path", "version_at_transfer"}
    assert placeholders(payloads.HANDOFF_OVERTAKEN_TEMPLATE) == {
        "path", "giver_short", "version_at_transfer", "counterparty_short"}
    assert placeholders(payloads.HANDOFF_BYSTANDER_ADVISORY_TEMPLATE) == {
        "giver_short", "path", "successor_short", "version_at_transfer"}
    assert placeholders(payloads.HANDOFF_ENDED_UNRECORDED_TEMPLATE) == {
        "path", "version_at_transfer"}
    for template in payloads.HANDOFF_GIVER_OUTCOME_TEMPLATES.values():
        assert placeholders(template) <= {
            "path", "successor_short", "version_at_transfer", "counterparty_short"}, template


def test_the_givers_post_edit_refusal_renders_the_handoff_arm_in_the_post_tool_envelope(
    coordinator, client: _Client
) -> None:
    """A held ``plan.md`` EXCLUSIVE and handed it to B; A's
    in-flight edit then reports success. The commit is refused with the typed
    reason, and the handoff arm -- the three exits and the statement that the
    edit is on disk without a version -- reaches the hook client through the
    post-tool context envelope. It is not the preemption or reclaim arm: no
    ``preempted`` or ``reclaimed`` flag, and no such wording. A second report
    answers the same bytes."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off_shape(client, giver, successor, "EXCLUSIVE")
    report = {
        "session_id": giver.sid, "path": "plan.md", "success": True,
        "content_hash": _hash("late-edit"),
    }
    first = client.post("/hooks/post-edit", report, principal=giver.principal)
    second = client.post("/hooks/post-edit", report, principal=giver.principal)

    assert first == (200, {
        "ok": False, "reason": "handed_off", "successor": successor.agent,
        "version_at_transfer": 1,
        "hookSpecificOutput": _commit_arm_envelope(successor, "plan.md"),
        "handoff": _projection(giver, successor, "giver", shape="EXCLUSIVE"),
    })
    assert second == first
    arm = first[1]["hookSpecificOutput"]["additionalContext"]
    assert "preempt" not in arm and "reclaim" not in arm, arm


@pytest.mark.parametrize("shape", ["EXCLUSIVE", "MODIFIED", "SHARED"])
def test_the_successors_provenance_reads_before_editing_only_for_an_exclusive_hold(
    coordinator, client: _Client, shape: str
) -> None:
    """The successor's reads carry its provenance -- by which
    agent, at which version, from which hold shape -- in the context-only
    envelope, after its stale warning on the first read and alone on the
    next, byte for byte the same. The read-before-editing sentence rides the
    EXCLUSIVE shape only: the giver may have written without committing.
    MODIFIED committed what it wrote and SHARED never held a write claim."""
    giver, successor = _claimed(client), _claimed(client)
    version = _hand_off_shape(client, giver, successor, shape)
    expected = _provenance(giver, "plan.md", version=version, shape=shape)

    first = _read(client, successor, "plan.md")
    assert first["hookSpecificOutput"]["permissionDecision"] == "allow", first
    assert first["hookSpecificOutput"]["additionalContext"].endswith("\n\n" + expected), first
    second = _read(client, successor, "plan.md")
    assert second == {
        "status": "fresh", "version": version,
        "handoff": _projection(giver, successor, "successor", shape=shape)
        | {"version_at_transfer": version},
        "hookSpecificOutput": _context(expected),
    }


@pytest.mark.parametrize("observed", ["never", "at_transfer", "below_transfer"])
def test_the_successors_pre_edit_is_admitted_with_provenance_and_a_read_first_warning(
    coordinator, client: _Client, observed: str
) -> None:
    """The successor's pre-edit is admitted -- never
    denied -- and completes the handoff; its body carries the provenance in
    the context-only envelope with no permission decision (nothing through
    the allow emitter), plus the read-first warning exactly when the version
    it last observed is absent or below the version at transfer."""
    giver, successor = _claimed(client), _claimed(client)
    if observed != "never":
        _read(client, successor, "plan.md")
    if observed == "below_transfer":
        version = _hand_off_shape(client, giver, successor, "MODIFIED")
        shape = "MODIFIED"
    else:
        version = _hand_off_shape(client, giver, successor, "EXCLUSIVE")
        shape = "EXCLUSIVE"
    expected = _provenance(giver, "plan.md", version=version, shape=shape)
    if observed != "at_transfer":
        expected += " " + _read_first("plan.md", version)

    answer = client.post(
        "/hooks/pre-edit", {"session_id": successor.sid, "path": "plan.md"},
        principal=successor.principal,
    )

    assert answer == (200, {
        "ok": True,
        "handoff": _projection(giver, successor, "successor", shape=shape, status="completed")
        | {"version_at_transfer": version},
        "hookSpecificOutput": _context(expected),
    })


def test_a_bystander_is_advised_and_its_commit_reports_overtaken_to_the_successor(
    coordinator, client: _Client
) -> None:
    """The bystander C's pre-edit on A's live handoff to B is
    admitted with the advisory naming A and B; after C commits, B's next
    read reports the handoff overtaken by C, and so does A's (its outcome)."""
    giver, successor, bystander = _claimed(client), _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")

    answer = client.post(
        "/hooks/pre-edit", {"session_id": bystander.sid, "path": "plan.md"},
        principal=bystander.principal,
    )
    assert answer == (200, {
        "ok": True,
        "handoff": _projection(
            giver, successor, "bystander", status="overtaken", counterparty=bystander.agent),
        "hookSpecificOutput": _context(_advisory(giver, successor, "plan.md")),
    })
    status, body = client.post("/hooks/post-edit", {
        "session_id": bystander.sid, "path": "plan.md", "success": True,
        "content_hash": _hash("plan-v2"),
    }, principal=bystander.principal)
    assert body["ok"] is True and "hookSpecificOutput" not in body, body

    g, c = giver.agent[:8], bystander.agent[:8]
    assert _last_block(_read(client, successor, "plan.md")) == (
        f"Handoff overtaken: the handoff of plan.md to this session from agent {g} "
        f"at v1 was overtaken by agent {c}."
    )
    assert _last_block(_read(client, giver, "plan.md", "inc-1")) == (
        f"Handoff ended: your handoff of plan.md to agent {successor.agent[:8]} at v1 "
        f"was overtaken by agent {c}."
    )


def test_a_live_givers_read_says_it_handed_the_path_off_after_the_stale_warning(
    coordinator, client: _Client
) -> None:
    """A Claude Code giver whose handoff is live reads the handed path. The
    transfer left its claim INVALID, so the first read answers the generic
    stale warning ending "Re-acquire before writing", and the read after it
    is fresh -- measured to read as an all-clear for a shell write, or as a
    cue to edit. Both carry the specific statement: the giver handed the
    path off, may not change it by any route, and should stop and report. On
    the stale read it follows the warning in the warning's own envelope, whose
    allow decision is the warning's; on the fresh read it rides the
    context-only envelope with no permission decision. Fails if a live
    giver's read is silent about the handoff."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    expected = _giver_fenced_read(successor, "plan.md")

    stale = _read(client, giver, "plan.md", "inc-1")
    assert stale["status"] == "stale", stale
    assert stale["handoff"] == _projection(giver, successor, "giver")
    assert stale["hookSpecificOutput"]["permissionDecision"] == "allow", stale
    warning, handoff = stale["hookSpecificOutput"]["additionalContext"].split("\n\n")
    assert warning.endswith("Re-acquire before writing to plan.md."), warning
    assert handoff == expected

    assert _read(client, giver, "plan.md", "inc-1") == {
        "status": "fresh", "version": 1,
        "handoff": _projection(giver, successor, "giver"),
        "hookSpecificOutput": _context(expected),
    }


@pytest.mark.parametrize("role", ["successor", "bystander"])
def test_only_the_giver_is_told_on_a_read_that_it_handed_the_path_off(
    coordinator, client: _Client, role: str
) -> None:
    """The live giver's statement is the giver's alone: while the record is
    live the successor's reads carry its provenance and a bystander's the
    advisory -- after the stale warning on the first read, alone on the fresh
    one -- and neither is told it handed the path off. Fails if the
    statement renders for every role."""
    giver, successor, bystander = _claimed(client), _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    reader = successor if role == "successor" else bystander
    expected = (
        _provenance(giver, "plan.md", version=1, shape="SHARED")
        if role == "successor" else _advisory(giver, successor, "plan.md")
    )

    first = _read(client, reader, "plan.md")
    assert _last_block(first) == expected
    assert "you handed" not in first["hookSpecificOutput"]["additionalContext"], first
    assert _read(client, reader, "plan.md")["hookSpecificOutput"] == _context(expected)


@pytest.mark.parametrize("ending", ["completed", "declined", "withdrawn"])
def test_the_givers_next_touch_after_the_handoff_ended_reports_its_outcome(
    coordinator, client: _Client, ending: str
) -> None:
    """While the record is live the giver's read says it handed the
    path off; once the record is no longer live, the giver's next touch
    reports how its handoff ended instead, and no longer says it may not
    write -- and, the fence lifted, a pre-edit is an admit that carries the
    outcome too. Fails if the live statement outlives the record."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    fenced = _giver_fenced_read(successor, "plan.md")
    assert _last_block(_read(client, giver, "plan.md", "inc-1")) == fenced

    if ending == "completed":
        _read(client, successor, "plan.md")
        assert _cas(client, successor, "plan.md", 1, "plan-v2")["ok"] is True
    elif ending == "declined":
        assert _verb(client, _DECLINE, successor, "plan.md")[1]["ok"] is True
    else:
        assert _verb(client, _WITHDRAW, giver, "plan.md")[1]["ok"] is True

    s = successor.agent[:8]
    outcome = {
        "completed": f"was completed by agent {s}.",
        "declined": f"was declined by agent {s}.",
        "withdrawn": "was withdrawn.",
    }[ending]
    expected = f"Handoff ended: your handoff of plan.md to agent {s} at v1 {outcome}"
    ended_read = _read(client, giver, "plan.md", "inc-1")
    assert _last_block(ended_read) == expected
    assert fenced not in ended_read["hookSpecificOutput"]["additionalContext"], ended_read
    if ending != "completed":
        status, body = client.post(
            "/hooks/pre-edit", {"session_id": giver.sid, "path": "plan.md"},
            principal=giver.principal,
        )
        assert body["ok"] is True and body["hookSpecificOutput"] == _context(expected), body


def test_a_record_ended_by_an_unrecorded_writer_says_so_to_giver_and_successor(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The successor's win lands but its label write fails, so the
    version moved while the record still says pending: it is no longer live,
    and nothing recorded who ended it. Giver and successor are both told the
    one static sentence for that case, not a completion nobody recorded."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    _read(client, successor, "plan.md")

    def failing_label_write(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("injected label-write failure")

    monkeypatch.setattr(coordinator.registry, "set_transfer_status", failing_label_write)
    assert _cas(client, successor, "plan.md", 1, "plan-v2")["version"] == 2
    record, live = _record(coordinator, "plan.md")
    assert (record.status, live) == ("pending", False)

    assert _last_block(_read(client, giver, "plan.md", "inc-1")) == _ended_unrecorded("plan.md")
    assert _read(client, successor, "plan.md")["hookSpecificOutput"] == _context(
        _ended_unrecorded("plan.md"))


def test_a_later_win_by_the_successor_carries_no_outcome(
    coordinator, client: _Client
) -> None:
    """Only the win that labelled the record reports an ``outcome``. The
    successor's second win, at the version its first one made, reads the
    same completed record back and must not claim it completed it again.
    Fails if the outcome is read off the record's label alone."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    assert client.post("/hooks/post-edit-cas", {
        "session_id": successor.sid, "agent_id": "s-1", "path": "plan.md",
        "content_hash": _hash("plan-v2"), "expected_version": 1,
    }, principal=successor.principal) == (200, {"ok": True, "version": 2, "handoff": _projection(
        giver, successor, "successor", status="completed", live=False, outcome="completed")})

    assert client.post("/hooks/post-edit-cas", {
        "session_id": successor.sid, "agent_id": "s-1", "path": "plan.md",
        "content_hash": _hash("plan-v3"), "expected_version": 2,
    }, principal=successor.principal) == (200, {"ok": True, "version": 3, "handoff": _projection(
        giver, successor, "successor", status="completed", live=False)})


def _no_wall_clock(body: dict) -> str:
    """``body`` serialised with every ``*_unix_ts`` value blanked: two denies
    issued a moment apart differ only in those stamps."""

    def blank(value: Any) -> Any:
        if isinstance(value, dict):
            return {
                key: None if key.endswith("_unix_ts") else blank(item)
                for key, item in value.items()
            }
        return value

    return json.dumps(blank(body))


def test_a_strict_deny_while_a_record_exists_keeps_its_no_record_bytes(
    served_decider,
) -> None:
    """On a strict path with a record, the pre-read and pre-edit denies
    carry no ``handoff`` key and no prose: each answer is byte-for-byte the
    same deny a path with no record gets. The control runs the same
    preemption on a second strict path with no record. Fails if a strict
    deny gains the key, anywhere in its body."""
    server, client = served_decider
    handed, control = _U3A_STRICT_PATH, _u3a_strict_path("no-record")
    giver, successor, bystander = _claimed(client), _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, handed)
    for path in (handed, control):
        _read(client, bystander, path)
        _pre_edit_with(client, successor.sid, successor.principal, path)
        assert _state(server, path, session_to_agent_id(bystander.sid)) == MESIState.INVALID

    for route, body in (
        ("/hooks/pre-read", {"session_id": bystander.sid}),
        ("/hooks/pre-edit", {"session_id": bystander.sid}),
    ):
        status, denied = client.post(route, {**body, "path": handed}, principal=bystander.principal)
        status_c, plain = client.post(route, {**body, "path": control}, principal=bystander.principal)
        assert status == status_c == 200, (denied, plain)
        assert plain["hookSpecificOutput"]["permissionDecision"] == "deny", plain
        assert "handoff" not in plain, plain
        assert "handoff" not in json.dumps(denied), denied
        assert _no_wall_clock(denied) == _no_wall_clock(plain).replace(control, handed), route


def _fail_the_handoff_key_read(
    coordinator, monkeypatch: pytest.MonkeyPatch, site: str
) -> None:
    """Make one step of the ``handoff`` key read raise. A registry read raises
    only when the key read calls it (directly, or through ``_read_handoff``):
    the route's own work makes the same reads (the giver fence among them),
    and those must still succeed."""
    import ccs.adapters.claude_code.coordinator_server as mod

    def broken(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("injected handoff read failure")

    if site in ("_handoff_projection", "_win_outcome"):
        monkeypatch.setattr(mod, site, broken)
        return
    real = getattr(coordinator.registry, site)

    def raising_for_the_key_read(*args: Any, **kwargs: Any) -> Any:
        if sys._getframe(1).f_code.co_name in ("_attach_handoff_key", "_read_handoff"):
            raise RuntimeError("injected handoff read failure")
        return real(*args, **kwargs)

    monkeypatch.setattr(coordinator.registry, site, raising_for_the_key_read)


@pytest.mark.parametrize(
    "site", ["lookup_artifact_id_by_name", "get_transfer_record", "_handoff_projection"]
)
def test_a_failed_handoff_read_leaves_a_landed_acquire_answered(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch, site: str
) -> None:
    """The ``handoff`` key is read after the work landed, so a raise at any
    step of that read answers the landed work without the key -- here the
    successor's acquire, which holds its grant -- never an error the client
    would read as an acquire that failed."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    _fail_the_handoff_key_read(coordinator, monkeypatch, site)

    answer = client.post(
        "/hooks/pre-edit", {"session_id": successor.sid, "path": "plan.md"},
        principal=successor.principal)

    assert answer == (200, {"ok": True})
    assert _state(coordinator, "plan.md", session_to_agent_id(successor.sid)) == MESIState.EXCLUSIVE


def test_a_failed_handoff_read_leaves_a_landed_win_answered(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The same on a compare-and-swap win: a raise while working out the
    win's outcome answers the win, version and all, without the key."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    _fail_the_handoff_key_read(coordinator, monkeypatch, "_win_outcome")

    assert client.post("/hooks/post-edit-cas", {
        "session_id": successor.sid, "agent_id": "s-1", "path": "plan.md",
        "content_hash": _hash("plan-v2"), "expected_version": 1,
    }, principal=successor.principal) == (200, {"ok": True, "version": 2})
    assert _record(coordinator, "plan.md")[0].status == "completed"


def test_a_failed_handoff_read_keeps_the_notices_a_read_already_drained(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A fresh pre-read pops the session's preemption notices before the key
    is read; popping is destructive, so a failed key read must still deliver
    them in the answer rather than lose them."""
    giver, successor, bystander = _claimed(client), _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    _read(client, bystander, "spec.md")
    bystander_agent = session_to_agent_id(bystander.sid)
    spec_id = coordinator.registry.lookup_artifact_id_by_name("spec.md")
    coordinator.registry.record_preemption_notice(
        victim_agent_id=bystander_agent, artifact_id=spec_id,
        preempter_agent_id=session_to_agent_id(str(uuid.uuid4())),
        preempted_at_unix_ts=1234.0,
    )
    _fail_the_handoff_key_read(coordinator, monkeypatch, "get_transfer_record")

    answer = _read(client, bystander, "plan.md")

    assert "handoff" not in answer, answer
    assert "spec.md" in answer["hookSpecificOutput"]["additionalContext"], answer
    assert coordinator.registry.peek_preemption_notice(bystander_agent, spec_id) is None


# ----------------------------------------------------------------------
# The handoff key on /status (#185)
#
# The default and operator tiers render each tracked artifact's transfer
# record while one exists, read in the same registry hold as the artifact and
# state rows; the metrics tier and the session-start builder never see
# it. The /status key is role-free -- the route has no caller to be a party to
# the record -- so it is the per-path ``handoff`` key less its ``role``, plus
# the record's created wall-clock timestamp on the operator tier only.
# ----------------------------------------------------------------------

_DEFAULT_ENTRY_KEYS = {"path", "version", "id"}
_OPERATOR_ENTRY_KEYS = _DEFAULT_ENTRY_KEYS | {
    "last_writer_agent_id", "last_writer_at_unix_ts", "owner_generation",
}


def _status_entry(body: dict, path: str) -> dict:
    [entry] = [e for e in body["tracked_artifacts"] if e["path"] == path]
    return entry


def _status_handoff(
    giver: _Session, successor: _Session, *, status: str = "pending", live: bool = True
) -> dict:
    """The ``handoff`` key a /status entry carries while a record exists,
    as a literal: session-level ids, no role, no session id, no timestamp."""
    return {
        "giver": giver.agent, "successor": successor.agent, "version_at_transfer": 1,
        "hold_shape": "SHARED", "status": status, "live": live,
    }


def _keys_anywhere(value: Any) -> set[str]:
    """Every dict key at any nesting depth of a JSON body."""
    if isinstance(value, dict):
        return set(value).union(*(_keys_anywhere(v) for v in value.values()))
    if isinstance(value, list):
        return set().union(*(_keys_anywhere(v) for v in value))
    return set()


def test_status_shows_a_handoff_on_the_default_and_operator_tiers_while_a_record_exists(
    coordinator, client: _Client
) -> None:
    """With no record each entry has today's keys; while a record
    exists the default and operator tiers both carry it on the handed path's
    entry, with session-level agent ids and no session id, and the operator
    tier adds the record's created timestamp beside the last-writer one. An
    ended record is still shown -- a giver's next status read learns how it
    ended -- and once evicted the entry is back to today's keys."""
    giver, successor = _claimed(client), _claimed(client)
    _read(client, giver, "plan.md", "inc-1")
    _read(client, successor, "task.md")
    tiers = _status_tiers(client)
    for path in ("plan.md", "task.md"):
        assert set(_status_entry(tiers["minimal"], path)) == _DEFAULT_ENTRY_KEYS
        assert set(_status_entry(tiers["full"], path)) == _OPERATOR_ENTRY_KEYS

    transferred_from = time.time()
    answer = _transfer(client, giver, successor.agent, [{"path": "plan.md", "agent_id": "inc-1"}])
    transferred_by = time.time()
    assert answer == (200, {"ok": True, "grants": [_handed(giver, successor, "plan.md")]})

    tiers = _status_tiers(client)
    default = _status_entry(tiers["minimal"], "plan.md")
    assert set(default) == _DEFAULT_ENTRY_KEYS | {"handoff"}
    assert default["handoff"] == _status_handoff(giver, successor)
    for sid in (giver.sid, successor.sid):
        assert sid not in json.dumps(tiers["minimal"])

    operator = _status_entry(tiers["full"], "plan.md")
    assert set(operator) == _OPERATOR_ENTRY_KEYS | {"handoff"}
    assert operator["last_writer_at_unix_ts"] is None
    handoff = dict(operator["handoff"])
    created = handoff.pop("created_at_unix_ts")
    assert handoff == _status_handoff(giver, successor)
    assert isinstance(created, float) and transferred_from <= created <= transferred_by
    for sid in (giver.sid, successor.sid):
        assert sid not in json.dumps(operator["handoff"])

    assert set(_status_entry(tiers["minimal"], "task.md")) == _DEFAULT_ENTRY_KEYS
    assert set(_status_entry(tiers["full"], "task.md")) == _OPERATOR_ENTRY_KEYS

    assert _verb(client, _DECLINE, successor, "plan.md") == (200, {"ok": True, "status": "declined"})
    _, minimal = client.get("/status")
    assert _status_entry(minimal, "plan.md")["handoff"] == _status_handoff(
        giver, successor, status="declined", live=False)

    assert coordinator.registry.evict_transfer_records(
        max_age_sec=0.0, now_unix=time.time() + 60.0) == 1
    tiers = _status_tiers(client)
    assert set(_status_entry(tiers["minimal"], "plan.md")) == _DEFAULT_ENTRY_KEYS
    assert set(_status_entry(tiers["full"], "plan.md")) == _OPERATOR_ENTRY_KEYS


def test_status_metrics_tier_carries_no_handoff_record_path_or_agent_id(
    coordinator, client: _Client
) -> None:
    """The counters-only tier returns before the snapshot, so a live
    record changes none of its keys (the handoff route counters are there with
    or without one) and puts no record, path or agent id in it. Its values
    move per request, so the comparison is of key sets, not bytes."""
    giver, successor = _claimed(client), _claimed(client)
    _read(client, giver, "plan.md", "inc-1")
    _, without = client.get("/status?detail=metrics")
    _hand_off(client, giver, successor, "plan.md")
    status, with_record = client.get("/status?detail=metrics")

    assert status == 200
    assert set(with_record) == set(without)
    assert set(with_record["endpoint_counters"]) == set(without["endpoint_counters"])
    assert "handoff" not in _keys_anywhere(with_record)
    text = json.dumps(with_record)
    for leaked in (
        "plan.md", giver.agent, successor.agent,
        uuid.UUID(giver.agent).hex, uuid.UUID(successor.agent).hex, giver.sid, successor.sid,
    ):
        assert leaked not in text


def test_status_operator_tier_without_its_header_is_refused_unchanged_with_a_live_record(
    client: _Client,
) -> None:
    """A live record does not open the operator tier -- the 403 answers
    the same bytes as with no record, carrying nothing of it."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    assert client.get("/status?detail=full") == (403, {
        "error": (
            "detail=full requires the Coherence-Local-Operator: true opt-in "
            "header in addition to the Bearer secret (R12)."
        ),
    })


def _status_registry_holds(
    coordinator, client: _Client, route: str, **request_kw: Any
) -> tuple[int, Any, list[list[str]], list[str]]:
    """GET ``route`` with every registry statement recorded, grouped by the
    outermost lock hold it ran in (``unheld`` collects the rest)."""
    from tests.test_registry_lock_coverage import _TrackingRLock

    registry = coordinator.registry
    tracker = _TrackingRLock()
    real_lock, real_conn = registry._lock, registry._conn

    class _RecordingConnection:
        """Records each statement into the tracker's event stream."""

        def execute(self, sql: str, *args: Any) -> Any:
            tracker.events.append(" ".join(sql.split()))
            return real_conn.execute(sql, *args)

        def __getattr__(self, name: str) -> Any:
            return getattr(real_conn, name)

    registry._lock, registry._conn = tracker, _RecordingConnection()
    try:
        status, body = client.get(route, **request_kw)
    finally:
        registry._lock, registry._conn = real_lock, real_conn

    holds: list[list[str]] = []
    unheld: list[str] = []
    depth = 0
    for event in tracker.events:
        if event == "acquire":
            if depth == 0:
                holds.append([])
            depth += 1
        elif event == "release":
            depth -= 1
        elif depth == 0:
            unheld.append(event)
        else:
            holds[-1].append(event)
    return status, body, holds, unheld


def test_status_reads_the_transfer_rows_inside_the_snapshot_lock_hold(
    coordinator, client: _Client
) -> None:
    """The transfer rows are read inside the ONE registry hold that reads
    the artifact and agent-state rows. A per-artifact read outside that hold
    lets a concurrent version move land between the two, so an entry would
    pair one version with a liveness judged against another -- the one-lock
    rule reopened at the status site."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    status, body, holds, unheld = _status_registry_holds(coordinator, client, "/status")
    assert status == 200
    assert _status_entry(body, "plan.md")["handoff"] == _status_handoff(giver, successor)
    assert not [sql for sql in unheld if "transfer_records" in sql]
    transfer_holds = [hold for hold in holds if any("transfer_records" in sql for sql in hold)]
    assert len(transfer_holds) == 1, transfer_holds
    [hold] = transfer_holds
    assert any("FROM artifacts" in sql and "transfer_records" not in sql for sql in hold), hold
    assert any("FROM agent_states" in sql for sql in hold), hold


def test_status_shows_a_live_handoff_and_its_givers_reclaim_in_one_response(
    coordinator, client: _Client
) -> None:
    """#195 with #185: a giver whose handoff of one path is live and whose
    write grant on another path the sweep reclaimed. The one operator-tier
    response carries both the path's handoff record and the giver's reclaim."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    status, _ = client.post(
        "/hooks/pre-edit", {"session_id": giver.sid, "path": "task.md"}, principal=giver.principal
    )
    assert status == 200
    reclaim_tick = int(time.time()) + 999_999
    assert _sweep(coordinator, reclaim_tick) == 1

    body = _operator_status(client)
    assert _status_entry(body, "plan.md")["handoff"]["live"] is True
    assert _row_for(body, giver.sid)["reclaimed"] == {
        "task.md": {"trigger": "reclaim_heartbeat", "reclaimed_at_unix_ts": reclaim_tick}
    }


def test_session_start_is_byte_identical_with_a_live_handoff_on_its_path(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The session-start builder keeps the default snapshot form, so the
    successor's re-grounding over a path handed to it answers the bytes it
    answered before the handoff, and the builder never asks for the transfer
    rows -- an unseen read on a hook path that runs under the registry lock
    twice per compaction (asserted on the argument, as the SB-10 scope is)."""
    giver, successor = _claimed(client), _claimed(client)
    _read(client, successor, "plan.md")
    expected = (200, {"hookSpecificOutput": {
        "hookEventName": "SessionStart",
        "additionalContext": "\n".join([
            "Post-compaction re-grounding (agent-coherence):",
            "At compaction you held SHARED on plan.md (v1) — re-acquire before writing.",
            _SS_CLOSING,
        ]),
    }})
    session_start = {"session_id": successor.sid}
    assert client.post("/hooks/session-start", session_start, principal=successor.principal) == expected

    _hand_off(client, giver, successor, "plan.md")
    assert _record(coordinator, "plan.md")[1] is True
    calls: list[dict] = []
    real = coordinator.registry.status_snapshot

    def recording(*args: Any, **kwargs: Any):
        calls.append(kwargs)
        return real(*args, **kwargs)

    monkeypatch.setattr(coordinator.registry, "status_snapshot", recording)
    assert client.post("/hooks/session-start", session_start, principal=successor.principal) == expected
    assert [set(kwargs) for kwargs in calls] == [{"agent_ids"}]


def test_a_coordinator_wiring_a_state_log_records_the_transfer_under_the_handoff_trigger(
    tmp_path: Path,
) -> None:
    """A caller that wires the in-process state log sees the
    giver's INVALID move logged under ``handoff`` -- never ``invalidate``, the
    trigger a release, a failed edit or a drain is recorded under."""
    entries: list[dict] = []
    server = CoordinatorHTTPServer(tmp_path, port=0, state_log=entries.append, instance_id="state-log")
    server.serve_in_thread()
    try:
        client = _Client("127.0.0.1", server.port, load_secret(server.coordinator_root))
        giver, successor = _claimed(client), _claimed(client)
        _read(client, giver, "plan.md", "inc-1")
        logged = len(entries)
        answer = _transfer(client, giver, successor.agent, [{"path": "plan.md", "agent_id": "inc-1"}])
        assert answer == (200, {"ok": True, "grants": [_handed(giver, successor, "plan.md")]})
        assert [
            (e["agent_id"], e["from_state"], e["to_state"], e["trigger"])
            for e in entries[logged:]
        ] == [(str(giver.composite("inc-1")), "SHARED", "INVALID", "handoff")]
    finally:
        server.shutdown()


# ----------------------------------------------------------------------
# The giver's shell write: the lookup's watchdog discipline (#185)
#
# Pre-bash refuses a handoff giver's shell write to the path it handed off.
# Its giver lookup reads the registry only when the pure write detector names a
# written tracked path, and then only in the watchdog pool, starting the
# request's one deadline -- the caller-principal gate's discipline. A lookup
# that cannot finish in time is counted, and the admit the hook then answers
# says the check did not run (#341); a deny is sent as it is. What a live
# record changes, and what it does not, is pinned in
# tests/integration/test_strict_mode.py.
# ----------------------------------------------------------------------

_GIVER_SHELL_APPEND = "echo '- gamma' >> plan.md"


def _record_giver_lookups(monkeypatch: pytest.MonkeyPatch) -> tuple[list[str], threading.Event]:
    """Wrap pre-bash's giver lookup: record the thread each call runs on, and
    set the event when a call returns."""
    import ccs.adapters.claude_code.coordinator_server as mod

    threads: list[str] = []
    returned = threading.Event()
    real = mod._first_write_handed_off_by

    def recording(*args: Any):
        threads.append(threading.current_thread().name)
        try:
            return real(*args)
        finally:
            returned.set()

    monkeypatch.setattr(mod, "_first_write_handed_off_by", recording)
    return threads, returned


def test_a_givers_shell_write_is_denied_from_a_lookup_on_a_watchdog_thread(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The giver's shell append is denied, and the registry read deciding it
    ran in the watchdog pool, never on the handler thread -- where a contended
    registry would hold the hook past its budget with no deadline."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    threads, _ = _record_giver_lookups(monkeypatch)
    status, body = client.post(
        "/hooks/pre-bash", {"session_id": giver.sid, "command": _GIVER_SHELL_APPEND},
        principal=giver.principal,
    )
    assert (status, body.get("reason")) == (200, "handed_off"), body
    assert len(threads) == 1 and threads[0].startswith("coord-wd"), threads


@pytest.mark.parametrize("command", [
    "cat plan.md",
    "echo x >> README.md",
    "echo x >> /tmp/plan.md",
    "echo 'x >> plan.md'",
])
def test_a_bash_command_writing_no_tracked_path_runs_no_giver_lookup(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    """Detection is a pure string scan: a command that writes no tracked path
    -- a read, an untracked write, a write outside the workspace, a quoted
    operator -- costs no registry read for the check, even from the giver of a
    live handoff."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    threads, _ = _record_giver_lookups(monkeypatch)
    client.post("/hooks/pre-bash", {"session_id": giver.sid, "command": command}, principal=giver.principal)
    assert threads == []


def _giver_check_unverified_answer(coordinator_module: Any) -> dict:
    return {
        "status": "fresh",
        "degraded": True,
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "additionalContext": coordinator_module.DEGRADED_FRESHNESS_ADVISORY,
        },
    }


def test_a_givers_shell_write_whose_lookup_cannot_read_answers_degraded_and_counts_a_timeout(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """#341: with the registry lock held, the giver lookup cannot finish. The
    giver's shell append, a command that reads no tracked path, is answered
    within the watchdog as a degraded admit carrying the could-not-verify
    advisory as context only -- never the bare ``{status: fresh}`` that reads as
    "checked, nothing handed off", and never a ``permissionDecision`` that would
    skip Claude Code's own prompt. The timeout is counted like every other, and
    the late lookup, which only reads, is no late completion. The control is
    the same request with the lookup in time: the giver's deny. Fails if the
    lookup runs on the handler thread (no answer until the lock is released)."""
    import ccs.adapters.claude_code.coordinator_server as mod

    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    request = {"session_id": giver.sid, "command": _GIVER_SHELL_APPEND}
    control = client.post("/hooks/pre-bash", request, principal=giver.principal)
    assert (control[0], control[1].get("reason")) == (200, "handed_off"), control
    _, returned = _record_giver_lookups(monkeypatch)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timeouts_before = coordinator._watchdog_timeouts_total
    late_before = coordinator.counters_snapshot()["watchdog_late_completion_total"]
    # No principal is presented, so the gate admits without a store read and
    # the held lock blocks only the giver lookup.
    with _HeldRegistryLock(coordinator) as held:
        answer = _Background(client, "/hooks/pre-bash", request)
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        held.release()

    assert answered, f"no answer within {_GATE_ANSWER_BOUND_SEC}s"
    assert answer.result() == (200, _giver_check_unverified_answer(mod))
    assert coordinator._watchdog_timeouts_total == timeouts_before + 1
    assert returned.wait(_ABANDONED_BODY_SETTLE_SEC), "the late lookup never finished"
    time.sleep(0.05)
    assert coordinator.counters_snapshot()["watchdog_late_completion_total"] == late_before


def test_a_givers_shell_write_lookup_and_the_work_body_share_one_watchdog_deadline(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A lookup that spent part of the budget leaves the work body only what is
    left: a body that then blocks is answered at the ONE deadline, not at the
    lookup's time plus a fresh one. The lookup is a lock-free stand-in that
    finds nothing after a delay, so the held lock blocks only the work body."""
    import ccs.adapters.claude_code.coordinator_server as mod

    deadline = 1.0
    lookup_delay = 0.7 * deadline

    def slow_no_record(*args: Any) -> None:
        time.sleep(lookup_delay)
        return None

    monkeypatch.setattr(mod, "_first_write_handed_off_by", slow_no_record)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", deadline)
    timeouts_before = coordinator._watchdog_timeouts_total
    with _HeldRegistryLock(coordinator) as held:
        started = time.monotonic()
        answer = _Background(client, "/hooks/pre-bash", {
            "session_id": str(uuid.uuid4()), "command": "cat plan.md && echo x >> plan.md",
        })
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        waited = time.monotonic() - started
        held.release()

    assert answered, f"no answer within {_GATE_ANSWER_BOUND_SEC}s"
    assert answer.result() == (200, mod._DEFAULT_DEGRADED_RESPONSE)
    assert coordinator._watchdog_timeouts_total == timeouts_before + 1
    # One deadline answers at ~1.0s; a fresh one for the body at ~0.7 + 1.0s.
    assert waited < deadline + lookup_delay / 2, (
        f"answered after {waited:.2f}s: the work body got a fresh {deadline}s "
        f"after a {lookup_delay:.2f}s giver lookup, not what was left of one deadline")


def test_a_givers_shell_write_lookup_that_raises_answers_the_internal_error_envelope(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A raising lookup answers the route's internal-error envelope, the one
    exception arm a request's work has -- never the dispatcher's 500, which
    every client reads as an absent coordinator."""
    import ccs.adapters.claude_code.coordinator_server as mod

    def broken(*args: Any) -> None:
        raise RuntimeError("registry unavailable")

    monkeypatch.setattr(mod, "_first_write_handed_off_by", broken)
    answer = client.post(
        "/hooks/pre-bash", {"session_id": str(uuid.uuid4()), "command": _GIVER_SHELL_APPEND},
    )
    assert answer == (200, {"ok": False, "reason": "internal: RuntimeError"})


def test_a_bash_write_to_a_tracked_path_the_registry_does_not_know_registers_nothing(
    coordinator, client: _Client
) -> None:
    """The giver lookup only reads: a shell write to a tracked path no session
    has touched leaves the registry without it. Fails if the lookup resolves
    the path through the registering call, seeding an artifact the edit hooks
    would then treat as observed."""
    answer = client.post(
        "/hooks/pre-bash", {"session_id": str(uuid.uuid4()), "command": "echo x >> spec.md"},
    )
    assert answer == (200, {"status": "fresh"})
    assert coordinator.registry.lookup_artifact_id_by_name("spec.md") is None


#: A giver's write after a write to another path: the second path is the
#: handed-off one, so the lookup must look past the first.
_TWO_PATH_APPEND = "echo a >> spec.md && echo b >> plan.md"
_STRICT_READER_SID = "11111111-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
_STRICT_WRITER_SID = "22222222-bbbb-4bbb-8bbb-bbbbbbbbbbbb"


class _OverflowingWatchdogQueue:
    """Stands in for the watchdog pool's work queue, reporting a depth well
    past ``WATCHDOG_QUEUE_LIMIT``."""

    @staticmethod
    def qsize() -> int:
        return 100


@pytest.mark.parametrize("first_path_known", [False, True], ids=["unknown", "known-without-a-record"])
def test_a_givers_shell_write_is_denied_when_the_handed_off_path_is_not_the_first_written(
    coordinator, client: _Client, first_path_known: bool
) -> None:
    """The command writes spec.md, then the handed-off plan.md: the lookup
    looks past a first path the registry does not know, or knows with no
    record naming the caller, and answers the giver's pre-edit deny for
    plan.md. Fails if the lookup stops at the first written path."""
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    if first_path_known:
        _read(client, giver, "spec.md")
    shell = client.post(
        "/hooks/pre-bash", {"session_id": giver.sid, "command": _TWO_PATH_APPEND},
        principal=giver.principal,
    )
    edit = client.post(
        "/hooks/pre-edit", {"session_id": giver.sid, "path": "plan.md"}, principal=giver.principal,
    )
    assert shell[0] == 200 and shell[1].get("reason") == "handed_off", shell
    assert shell == edit


def test_a_givers_shell_write_under_a_foreign_principal_is_refused_before_the_giver_check(
    coordinator, client: _Client
) -> None:
    """The caller-principal gate runs first: the giver's session id presented
    with a third session's principal is refused as foreign, and no giver deny
    is answered or counted. Fails if the giver check runs ahead of the gate --
    a request whose identity was never checked would be answered as the giver."""
    giver, successor, third = _claimed(client), _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    denials_before = coordinator.counters_snapshot()["handoff_giver_denials_total"]
    status, body = client.post(
        "/hooks/pre-bash", {"session_id": giver.sid, "command": _GIVER_SHELL_APPEND},
        principal=third.principal,
    )
    assert (status, body.get("reason"), set(body)) == (400, "caller_principal_foreign", {"error", "reason"})
    assert coordinator.counters_snapshot()["handoff_giver_denials_total"] == denials_before


def test_a_givers_shell_write_lookup_honours_the_watchdog_queue_limit(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With the watchdog pool's queue past its limit, the giver lookup is not
    queued: the request answers the queue-overflow 503 at once, as the gate's
    lookup and a work body do (A7), and reads nothing. No principal is
    presented, so the gate admits without a lookup and this gate is the one
    answering. Fails if the lookup is submitted past a full queue."""
    from unittest.mock import patch

    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    threads, _ = _record_giver_lookups(monkeypatch)
    overflows_before = coordinator.counters_snapshot()["watchdog_queue_overflows_total"]
    timeouts_before = coordinator._watchdog_timeouts_total
    with patch.object(coordinator._watchdog, "_work_queue", _OverflowingWatchdogQueue()):
        response = client.post(
            "/hooks/pre-bash", {"session_id": giver.sid, "command": _GIVER_SHELL_APPEND})
    assert response == (503, {"error": "watchdog queue overloaded"})
    assert threads == [], f"the giver lookup ran past a full queue: {threads}"
    assert coordinator.counters_snapshot()["watchdog_queue_overflows_total"] == overflows_before + 1
    assert coordinator._watchdog_timeouts_total == timeouts_before


def _serve_strict_plan(root: Path) -> tuple[CoordinatorHTTPServer, _Client]:
    """A coordinator whose plan.md is strict, with the reader's read grant on
    it revoked by the writer's acquire and no new version committed -- so the
    reader's shell read of plan.md is answered the grant-change strict deny,
    whose bytes carry no timestamp and so match across two coordinators."""
    root.mkdir(parents=True)
    coherence = root / ".coherence"
    coherence.mkdir(mode=0o700)
    (coherence / "strict_mode.yaml").write_text("- plan.md\n")
    server = CoordinatorHTTPServer(root, port=0, instance_id="giver-shell-strict")
    server.serve_in_thread()
    client = _Client("127.0.0.1", server.port, load_secret(server.coordinator_root))
    assert client.post("/hooks/pre-read", {"session_id": _STRICT_READER_SID, "path": "plan.md"})[0] == 200
    assert client.post("/hooks/pre-edit", {"session_id": _STRICT_WRITER_SID, "path": "plan.md"})[0] == 200
    return server, client


def _answer_without_the_giver_check(root: Path, command: str, monkeypatch: pytest.MonkeyPatch) -> tuple[int, dict]:
    """What pre-bash answered the reader's ``command`` before the giver check
    existed: the same scenario on its own coordinator, the check stood aside."""
    import ccs.adapters.claude_code.coordinator_server as mod

    server, client = _serve_strict_plan(root)
    try:
        with monkeypatch.context() as patched:
            patched.setattr(mod, "_deny_giver_shell_write", lambda *args, **kwargs: mod._GiverShellCheck.CLEAR)
            answer = client.post("/hooks/pre-bash", {"session_id": _STRICT_READER_SID, "command": command})
    finally:
        server.shutdown()
    assert answer[1]["hookSpecificOutput"]["permissionDecision"] == "deny", answer
    return answer


@pytest.mark.parametrize("command", [
    "cat plan.md && echo x >> plan.md",
    "sed -i '' 's/a/b/' plan.md",
])
def test_a_giver_lookup_that_times_out_leaves_the_read_check_its_whole_budget(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    """No handoff anywhere; the command both writes and reads the strict
    plan.md, so the giver lookup runs and the read check after it denies.
    With the registry lock held the lookup times out; once that one timeout is
    counted the lock is released, and the read check -- given back the budget
    it had before the lookup -- answers exactly the strict deny it answered
    before the check existed, with no second timeout. Fails if a timed-out
    lookup leaves its spent deadline behind: the read check would then degrade
    at once, answering fresh where it denied."""
    import ccs.adapters.claude_code.coordinator_server as mod

    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", 1.0)
    expected = _answer_without_the_giver_check(tmp_path / "before", command, monkeypatch)
    server, client = _serve_strict_plan(tmp_path / "now")
    try:
        timeouts_before = server._watchdog_timeouts_total
        with _HeldRegistryLock(server) as held:
            answer = _Background(
                client, "/hooks/pre-bash", {"session_id": _STRICT_READER_SID, "command": command})
            waited_until = time.monotonic() + _GATE_ANSWER_BOUND_SEC * 2
            while server._watchdog_timeouts_total == timeouts_before and time.monotonic() < waited_until:
                time.sleep(0.005)
            held.release()
        result = answer.result()
        timeouts_after = server._watchdog_timeouts_total
    finally:
        server.shutdown()
    assert result == expected
    assert timeouts_after == timeouts_before + 1


@pytest.mark.parametrize("read", ["fresh", "stale"])
def test_a_giver_lookup_that_times_out_says_so_on_the_admit_the_read_check_answers(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch, read: str
) -> None:
    """#341: the command reads spec.md and appends to plan.md, so the giver
    lookup runs and the read check after it answers an admit: fresh, or the
    warn-mode stale warning once a peer's acquire revoked the reader's grant.
    Two sessions in the same state send it; the first's lookup finishes in time
    (the control), the second's is held past the deadline. The second gets the
    first's answer with ``degraded: true`` and the advisory, appended after the
    stale warning or as context only on the bare admit -- and with no
    permission decision: a giver's write to a handed-off path is denied in
    time, so an admit from a lookup that did not finish must not approve it.
    Fails if the timed-out lookup is answered as "no record" on the read-check
    path, or if the stale warning's ``allow`` survives it."""
    import ccs.adapters.claude_code.coordinator_server as mod

    command = "cat spec.md && echo x >> plan.md"
    control_session, timed_out = _claimed(client), _claimed(client)
    for who in (control_session, timed_out):
        _read(client, who, "spec.md")
    if read == "stale":
        peer = _claimed(client)
        assert _verb(client, "/hooks/pre-edit", peer, "spec.md")[1].get("ok") is True
    held_caller = mod.caller_principal_identity(timed_out.sid)
    delayed = _DelayedCall(
        monkeypatch, mod, "_first_write_handed_off_by",
        lambda _coordinator, _written, caller: caller == held_caller,
    )
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", 1.0)
    # No principal is presented, so the gate starts no deadline and the work
    # body gets back the whole budget the timed-out lookup restores.
    try:
        status, expected = client.post(
            "/hooks/pre-bash", {"session_id": control_session.sid, "command": command})
        assert status == 200 and expected.get("status") == read, expected
        timeouts_before = coordinator._watchdog_timeouts_total
        answer = client.post("/hooks/pre-bash", {"session_id": timed_out.sid, "command": command})
    finally:
        delayed.release()

    assert delayed.entered.is_set(), "the timed-out session's lookup never ran"
    assert coordinator._watchdog_timeouts_total == timeouts_before + 1
    if "hookSpecificOutput" in expected:
        context = expected["hookSpecificOutput"]["additionalContext"]
        expected_hso = {
            key: value for key, value in expected["hookSpecificOutput"].items()
            if key != "permissionDecision"
        }
        expected_hso["additionalContext"] = context + "\n\n" + mod.DEGRADED_FRESHNESS_ADVISORY
    else:
        expected_hso = {
            "hookEventName": "PreToolUse",
            "additionalContext": mod.DEGRADED_FRESHNESS_ADVISORY,
        }
    assert answer == (200, {**expected, "degraded": True, "hookSpecificOutput": expected_hso})
    assert "permissionDecision" not in answer[1]["hookSpecificOutput"], answer


@pytest.mark.parametrize("read", ["none", "fresh", "stale"])
def test_a_giver_lookup_that_times_out_puts_its_advisory_ahead_of_a_pending_re_grounding(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch, read: str
) -> None:
    """#341 x the deferred re-grounding: a session that compacted has its
    re-grounding pending when its giver lookup times out. A fresh admit --
    the zero-read fast path, or the read check's fresh answer -- carries the
    could-not-verify advisory first and the re-grounding after it, and
    consumes the delivery once. The warn-mode stale warning, whose ``allow``
    the timed-out lookup drops, is no admit the re-grounding rides: the
    delivery stays pending, and the session's next admit carries it. Fails if
    the re-grounding attaches before the advisory, if a fresh admit leaves the
    delivery pending, or if the stale answer consumes it."""
    import ccs.adapters.claude_code.coordinator_server as mod
    from ccs.adapters.claude_code import hook_payloads as hp

    command = _GIVER_SHELL_APPEND if read == "none" else "cat spec.md && echo x >> plan.md"
    session = _claimed(client)
    if read != "none":
        _read(client, session, "spec.md")
    if read == "stale":
        peer = _claimed(client)
        assert _verb(client, "/hooks/pre-edit", peer, "spec.md")[1].get("ok") is True
    armed_text = _arm_reground(client, session.sid)
    held_caller = mod.caller_principal_identity(session.sid)
    delayed = _DelayedCall(
        monkeypatch, mod, "_first_write_handed_off_by",
        lambda _coordinator, _written, caller: caller == held_caller,
    )
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", 1.0)
    try:
        timeouts_before = coordinator._watchdog_timeouts_total
        status, body = client.post("/hooks/pre-bash", {"session_id": session.sid, "command": command})
    finally:
        delayed.release()

    assert delayed.entered.is_set(), "the giver lookup never ran"
    assert coordinator._watchdog_timeouts_total == timeouts_before + 1
    assert status == 200 and body.get("degraded") is True, body
    hso = body["hookSpecificOutput"]
    assert "permissionDecision" not in hso, body
    if read != "stale":
        assert body["status"] == "fresh", body
        assert hso["additionalContext"] == mod.DEGRADED_FRESHNESS_ADVISORY + "\n\n" + armed_text
        assert coordinator.has_compact_pending(session.sid) is False
        return
    assert body["status"] == "stale", body
    assert hp.SESSION_START_HEADER not in hso["additionalContext"], body
    assert hso["additionalContext"].endswith(mod.DEGRADED_FRESHNESS_ADVISORY), body
    assert coordinator.has_compact_pending(session.sid) is True
    status, next_admit = client.post(
        "/hooks/pre-read",
        {"session_id": session.sid, "path": "CLAUDE.md", "content_hash": _hash("rg1")})
    assert status == 200
    assert hp.SESSION_START_HEADER in (_reground_text_of(next_admit) or ""), next_admit
    assert coordinator.has_compact_pending(session.sid) is False


def test_a_bash_write_detection_that_raises_leaves_the_answer_as_before(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A detector bug must not cost the existing checks: with the write
    detector raising, the reader's shell read of the strict plan.md still
    answers the strict deny it answered before the giver check existed."""
    import ccs.adapters.claude_code.coordinator_server as mod

    command = "cat plan.md && echo x >> plan.md"
    expected = _answer_without_the_giver_check(tmp_path / "before", command, monkeypatch)

    def broken(*args: Any, **kwargs: Any) -> list[str]:
        raise RuntimeError("detector bug")

    monkeypatch.setattr(mod, "detect_tracked_writes", broken)
    server, client = _serve_strict_plan(tmp_path / "now")
    try:
        answer = client.post("/hooks/pre-bash", {"session_id": _STRICT_READER_SID, "command": command})
    finally:
        server.shutdown()
    assert answer == expected


# #191 — the checkpoint receiver binding composes with the caller principal
# ----------------------------------------------------------------------


def test_checkpoint_receiver_binding_holds_as_far_as_the_principal(
    client: _Client,
) -> None:
    """A checkpoint naming ``receiver_session_id`` admits only that session's
    registration, and once the receiver session has claimed a principal a
    register naming it must present it — a copied request naming the
    receiver without the principal is refused before the handler, so the
    receiver binding is exactly as strong as the require-class check."""
    owner_sid, receiver_sid = _sid("191-owner"), _sid("191-receiver")
    fingerprint = _hash("191-captured")
    receiver_principal = _explicit_claim(client, receiver_sid)
    status, body = client.post(
        "/workspace/checkpoint",
        {
            "session_id": owner_sid,
            "name": "handoff",
            "window_min": 1.0,
            "window_max": 1.0,
            "members": [
                {"member_path": "plan.md", "native_token": "v1",
                 "fingerprint": fingerprint, "captured_at": 1.0}
            ],
            "receiver_session_id": receiver_sid,
        },
    )
    assert status == 200 and body["ok"] is True, body
    register = {
        "checkpoint_id": body["checkpoint_id"],
        "writes": [{"member_path": "plan.md", "fingerprint": fingerprint}],
    }

    # The owner's own session is not the receiver.
    status, body = client.post(
        "/workspace/restore/register", {"session_id": owner_sid, **register}
    )
    assert status == 200 and body["ok"] is False
    assert body["reason"] == "not_the_receiver"

    # Naming the receiver without its principal: refused at the gate.
    status, body = client.post(
        "/workspace/restore/register", {"session_id": receiver_sid, **register}
    )
    assert status == 400
    assert body["reason"] == "caller_principal_absent"

    status, body = client.post(
        "/workspace/restore/register",
        {"session_id": receiver_sid, **register},
        principal=receiver_principal,
    )
    assert status == 200 and body["ok"] is True, body
    assert "retry_of_own_registration" not in body


@pytest.mark.parametrize(
    "route, extra",
    [
        ("/workspace/restore/status", {"status": "in_progress"}),
        (
            "/workspace/restore/member",
            {"member_path": "plan.md", "restore_outcome": "restored"},
        ),
    ],
    ids=["status", "member"],
)
def test_restore_progress_for_a_bound_receiver_requires_its_principal(
    client: _Client, route: str, extra: dict
) -> None:
    """The restore progress routes derive the controller from the named
    session and gate on the checkpoint's receiver, so a request naming the
    receiver's session drives that restore. Once the receiver session has
    claimed a principal, such a request without it is refused at the gate:
    require-class is what keeps a copied request from concluding or
    recording members of the receiver's restore."""
    owner_sid, receiver_sid = _sid("191-progress-owner"), _sid("191-progress-receiver")
    fingerprint = _hash("191-progress-captured")
    receiver_principal = _explicit_claim(client, receiver_sid)
    status, body = client.post(
        "/workspace/checkpoint",
        {
            "session_id": owner_sid,
            "name": "progress",
            "window_min": 1.0,
            "window_max": 1.0,
            "members": [
                {"member_path": "plan.md", "native_token": "v1",
                 "fingerprint": fingerprint, "captured_at": 1.0}
            ],
            "receiver_session_id": receiver_sid,
        },
    )
    assert status == 200 and body["ok"] is True, body
    request = {"checkpoint_id": body["checkpoint_id"], **extra}

    status, body = client.post(route, {"session_id": owner_sid, **request})
    assert status == 200 and body["ok"] is False
    assert body["reason"] == "not_the_receiver"

    status, body = client.post(route, {"session_id": receiver_sid, **request})
    assert status == 400
    assert body["reason"] == "caller_principal_absent"

    status, body = client.post(
        route, {"session_id": receiver_sid, **request}, principal=receiver_principal
    )
    assert status == 200 and body["ok"] is True, body


# ======================================================================
# #238 — /status and pre-grep answer within the handler budget while the
#        registry lock is held
# ======================================================================
#
# Both read the registry on the request thread. Neither waited on a bound, so
# while another thread held the registry lock /status waited as long as it was
# held, past every client's timeout, and a Grep hook's client gave up and
# handed the model ``{}``. These hold that lock the way the degraded hook
# tests above do (``_HeldRegistryLock``, a shortened ``HANDLER_TIMEOUT_SEC``)
# and assert on what each route answers.

_OPERATOR_HEADER = {"Coherence-Local-Operator": "true"}
#: The two tiers that read the registry, as a client requests them.
_REGISTRY_TIERS = {
    "minimal": ("/status", None),
    "full": ("/status?detail=full", _OPERATOR_HEADER),
}
#: FROZEN wire names of the sweep thresholds the operator tier reports (#187).
_THRESHOLD_KEYS = ("grant_heartbeat_timeout_sec", "grant_max_hold_sec")
#: FROZEN names of the four pattern lists the volume's managed-glob check reads.
_PATTERN_LIST_KEYS = (
    "tracked_patterns", "user_added_patterns", "ignored_patterns", "strict_mode_patterns",
)
#: How long a test watches for work a degraded request left behind.
_LATE_WORK_WATCH_SEC = 0.5


def _assert_nothing_completes_late(client: _Client, before: dict) -> None:
    """Watch the late-work counters for a while after the lock frees: a
    degraded answer that left a read running in the watchdog pool shows up as
    a late completion (or a late abort) once that read wins the lock."""
    watch_until = time.monotonic() + _LATE_WORK_WATCH_SEC
    while True:
        _, after = client.get("/status?detail=metrics")
        for key in ("watchdog_late_completion_total", "watchdog_late_aborts_total"):
            assert after[key] == before[key], (
                f"{key} moved from {before[key]} to {after[key]} after the lock freed: "
                "the degraded answer left work running behind it")
        if time.monotonic() >= watch_until:
            return
        time.sleep(0.05)


@pytest.mark.parametrize("tier", list(_REGISTRY_TIERS))
def test_status_answers_a_marked_degraded_body_in_time_while_the_registry_lock_is_held(
    tier: str, coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With the registry lock held past the handler budget, the minimal and
    operator tiers each answer 200 at once with the body that tier normally
    carries, its two registry lists null and ``degraded: true``, and count
    the timeout in that same answer. Nothing runs behind the answer.

    Prevents a /status that waits as long as a peer holds the lock -- past
    the clients' timeout, which the status command reports as "could not reach
    coordinator" and the volume's strict check as "cannot tell" -- and a
    degraded answer that reads as "nothing tracked" (empty lists) or drops the
    ``policy_summary`` pattern lists the volume's check needs."""
    import ccs.adapters.claude_code.coordinator_server as mod

    query, headers = _REGISTRY_TIERS[tier]
    client.post("/policy/track", {"paths": ["docs/plan.md"]})
    client.post("/hooks/pre-edit", {"session_id": _sid("238-holder"), "path": "docs/plan.md"})
    status, normal = client.get(query, headers_override=headers)
    assert status == 200 and isinstance(normal["tracked_artifacts"], list), normal
    _, before = client.get("/status?detail=metrics")

    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    with _HeldRegistryLock(coordinator) as held:
        answer = _Background(client, query, headers=headers)
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        held.release()
    status, degraded = answer.result()

    assert answered, f"/status ({tier}) did not answer while the registry lock was held"
    assert status == 200
    assert degraded["degraded"] is True
    assert degraded["tracked_artifacts"] is None and degraded["sessions"] is None
    assert set(degraded) == set(normal) | {"degraded"}
    assert degraded["registry_schema_version"] == normal["registry_schema_version"]
    assert degraded["detail"] == normal["detail"]
    assert degraded["coordinator_root"] == normal["coordinator_root"]
    assert degraded["policy_summary"] == normal["policy_summary"]
    assert degraded["watchdog_timeouts_total"] == before["watchdog_timeouts_total"] + 1, (
        "the degraded answer does not count its own timeout")
    if tier == "full":
        for key in _PATTERN_LIST_KEYS:
            assert isinstance(degraded["policy_summary"][key], list), key
        assert "docs/plan.md" in degraded["policy_summary"]["user_added_patterns"]
        assert {key: degraded[key] for key in _THRESHOLD_KEYS} == dict.fromkeys(_THRESHOLD_KEYS)
    else:
        assert not set(_THRESHOLD_KEYS) & set(degraded)
    _assert_nothing_completes_late(client, before)


def test_status_stops_waiting_in_time_to_read_before_the_clients_give_up(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """KTD13: the lock wait ends while a read reserve still remains before
    this package's clients' timeout, even when the handler budget has longer to
    run, so a late acquire plus the read still reaches the client.

    The handler budget keeps its shipped 4 s here; only the reserve can end
    the wait inside the bound. Prevents a lock won near the end of the budget
    whose read then lands after the client has given up, which the client
    reports as an unreachable coordinator rather than this marked answer."""
    import ccs.adapters.claude_code.coordinator_server as mod
    from ccs.cli._coherence_client import CLI_HTTP_TIMEOUT_SEC

    assert mod._STATUS_CLIENT_TIMEOUT_SEC == CLI_HTTP_TIMEOUT_SEC, (
        "the wait cap is computed against a timeout this package's clients do not use")
    assert mod._STATUS_READ_RESERVE_SEC >= 1.0
    assert CLI_HTTP_TIMEOUT_SEC - mod._STATUS_READ_RESERVE_SEC >= 1.0, (
        "the reserve leaves less than a second of lock wait")
    assert mod.HANDLER_TIMEOUT_SEC > _GATE_ANSWER_BOUND_SEC
    monkeypatch.setattr(
        mod, "_STATUS_READ_RESERVE_SEC", CLI_HTTP_TIMEOUT_SEC - _DEGRADE_DEADLINE_SEC)
    with _HeldRegistryLock(coordinator) as held:
        answer = _Background(client, "/status")
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        held.release()
    status, body = answer.result()

    assert answered, "the lock wait ran to the handler budget, past the read reserve"
    assert (status, body["degraded"]) == (200, True)


def test_status_metrics_tier_and_refused_operator_tier_never_wait_on_the_registry(
    coordinator, client: _Client
) -> None:
    """Neither the counters-only tier nor a refused operator request reads
    the registry, so a held lock delays neither, even with the full handler
    budget, and neither counts a timeout."""
    _, before = client.get("/status?detail=metrics")
    with _HeldRegistryLock(coordinator) as held:
        metrics = _Background(client, "/status?detail=metrics")
        refused = _Background(client, "/status?detail=full")
        answered = (
            metrics.answered_within(_GATE_ANSWER_BOUND_SEC)
            and refused.answered_within(_GATE_ANSWER_BOUND_SEC)
        )
        held.release()

    assert answered, "a tier that never reads the registry waited on its lock"
    status, body = metrics.result()
    assert status == 200 and body["detail"] == "metrics"
    assert "degraded" not in body and "tracked_artifacts" not in body
    assert body["watchdog_timeouts_total"] == before["watchdog_timeouts_total"]
    assert refused.result()[0] == 403


def test_status_answers_500_when_its_registry_read_raises_anything_but_a_lock_timeout(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only a lock wait that ran out, or a store fault, answers the degraded
    body; any other failure of the read keeps the dispatcher's 500 and counts
    no timeout."""
    import sqlite3

    def _fails(**_kwargs: Any) -> Any:
        raise sqlite3.OperationalError("disk I/O error")

    _, before = client.get("/status?detail=metrics")
    monkeypatch.setattr(coordinator.registry, "status_snapshot", _fails)
    assert client.get("/status") == (500, {"error": "internal: OperationalError"})
    _, after = client.get("/status?detail=metrics")
    assert after["watchdog_timeouts_total"] == before["watchdog_timeouts_total"]


def _postgres_binding_refusal(*_args: Any, **_kwargs: Any) -> Any:
    # The binding's own refusal type, as a closed registry raises it. It
    # imports without the database driver, so this runs without psycopg.
    from ccs.coordinator.postgres._wire import PostgresBindingError

    raise PostgresBindingError("the registry is closed")


def _store_unavailable(*_args: Any, **_kwargs: Any) -> Any:
    from ccs.core.exceptions import CasRetryable

    raise CasRetryable(None, "08006")


#: The store faults a networked store's status read raises.
_STATUS_STORE_FAULTS = {
    "retryable": _store_unavailable,
    "binding_refusal": _postgres_binding_refusal,
}


@pytest.mark.parametrize("fault", list(_STATUS_STORE_FAULTS))
@pytest.mark.parametrize("tier", list(_REGISTRY_TIERS))
def test_a_store_fault_in_the_status_read_answers_the_degraded_body_without_counting_a_timeout(
    tier: str, fault: str, coordinator, client: _Client,
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    """A store that fails the read answers the tier's degraded body -- its two
    registry lists null and ``degraded: true`` -- logged once, and counts no
    watchdog timeout, since no wait ran out.

    Prevents a /status that answers 500 while a networked store is briefly
    unreachable or its registry was closed, which the status command reports
    as an unreachable coordinator and the volume's strict check as "cannot
    tell"."""
    query, headers = _REGISTRY_TIERS[tier]
    status, normal = client.get(query, headers_override=headers)
    assert status == 200 and isinstance(normal["tracked_artifacts"], list), normal
    _, before = client.get("/status?detail=metrics")
    monkeypatch.setattr(coordinator.registry, "status_snapshot", _STATUS_STORE_FAULTS[fault])
    caplog.set_level(logging.WARNING, logger="ccs.adapters.claude_code.coordinator_server")

    status, degraded = client.get(query, headers_override=headers)

    assert status == 200, degraded
    assert degraded["degraded"] is True
    assert degraded["tracked_artifacts"] is None and degraded["sessions"] is None
    assert set(degraded) == set(normal) | {"degraded"}
    assert degraded["policy_summary"] == normal["policy_summary"]
    assert degraded["watchdog_timeouts_total"] == before["watchdog_timeouts_total"]
    _, after = client.get("/status?detail=metrics")
    assert after["watchdog_timeouts_total"] == before["watchdog_timeouts_total"]
    logged = [r for r in caplog.records if "/status" in r.getMessage()]
    assert len(logged) == 1 and logged[0].levelno == logging.WARNING, logged


def test_a_sqlite_coordinators_status_names_no_registry_backend_at_any_tier(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``registry_backend`` appears only on a coordinator that serves from
    Postgres: on SQLite no tier carries it, the degraded answer included, so
    the SQLite body keeps its bytes."""
    for tier, body in _status_tiers(client).items():
        assert "registry_backend" not in body, tier
    monkeypatch.setattr(coordinator.registry, "status_snapshot", _store_unavailable)
    status, degraded = client.get("/status")
    assert status == 200 and degraded["degraded"] is True, degraded
    assert "registry_backend" not in degraded


@pytest.mark.parametrize("search_root", ["", "src"], ids=["workspace_root", "subdirectory"])
def test_pre_grep_answers_the_freshness_advisory_in_time_while_the_registry_lock_is_held(
    search_root: str, coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With the registry lock held past the handler budget, pre-grep answers
    exactly the "could not verify freshness" advisory, counts one timeout, and
    neither registers the session nor records its heartbeat.

    Prevents a Grep hook whose client times out first and hands the model
    ``{}`` -- no advisory at all -- and a lookup that runs once the lock frees
    and touches a session the answer never reported on."""
    import ccs.adapters.claude_code.coordinator_server as mod

    client.post(
        "/hooks/pre-read",
        {"session_id": _sid("238-reader"), "path": "src/plan.md", "content_hash": _hash("x")},
    )
    sid = _sid("238-grep")
    _, before = client.get("/status?detail=metrics")
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    with _HeldRegistryLock(coordinator) as held:
        answer = _Background(
            client, "/hooks/pre-grep", {"session_id": sid, "search_root": search_root})
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        held.release()

    assert answered, "pre-grep did not answer while the registry lock was held"
    assert answer.result() == (200, mod._DEFAULT_DEGRADED_RESPONSE)
    _, after = client.get("/status?detail=metrics")
    assert after["watchdog_timeouts_total"] == before["watchdog_timeouts_total"] + 1
    agent = str(session_to_agent_id(sid))
    assert [row for row in _operator_status(client)["sessions"] if row["agent_id"] == agent] == []
    assert coordinator.registry.last_heartbeat_tick(session_to_agent_id(sid)) is None
    _assert_nothing_completes_late(client, before)


def test_a_degraded_pre_grep_lookup_leaves_the_compact_pending_flag_for_the_next_request(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A lookup that timed out delivered nothing, so the session's pending
    post-compaction re-grounding stays armed for its next request."""
    import ccs.adapters.claude_code.coordinator_server as mod

    sid = _sid("238-reground")
    coordinator.mark_compact_pending(sid)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    with _HeldRegistryLock(coordinator) as held:
        answer = _Background(client, "/hooks/pre-grep", {"session_id": sid, "search_root": ""})
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        held.release()

    assert answered
    assert answer.result() == (200, mod._DEFAULT_DEGRADED_RESPONSE)
    assert coordinator.has_compact_pending(sid) is True


def test_pre_grep_work_body_gets_only_what_its_lookup_left_of_the_deadline(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A lookup that waited most of the budget for the lock leaves its work
    body only the rest: a work body that then stalls is answered at the ONE
    deadline, not at the lookup's wait plus a fresh budget.

    The lock is released partway through the budget, so the lookup wins it
    and the work body runs; the work body's first call is a stand-in that
    stalls past any budget, so only the deadline it was given ends it."""
    import ccs.adapters.claude_code.coordinator_server as mod

    deadline = 1.0
    lookup_wait = 0.7 * deadline
    client.post(
        "/hooks/pre-read",
        {"session_id": _sid("238-share-reader"), "path": "plan.md", "content_hash": _hash("x")},
    )
    real_heartbeat = coordinator.service.record_heartbeat

    def _stalls(*args: Any, **kwargs: Any) -> None:
        time.sleep(2 * deadline)
        real_heartbeat(*args, **kwargs)

    monkeypatch.setattr(coordinator.service, "record_heartbeat", _stalls)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", deadline)
    with _HeldRegistryLock(coordinator) as held:
        started = time.monotonic()
        answer = _Background(
            client, "/hooks/pre-grep", {"session_id": _sid("238-share"), "search_root": ""})
        time.sleep(lookup_wait)
        held.release()
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        waited = time.monotonic() - started

    assert answered, f"no answer within {_GATE_ANSWER_BOUND_SEC}s of the lock freeing"
    assert answer.result() == (200, mod._DEFAULT_DEGRADED_RESPONSE)
    # One deadline answers at ~1.0s; a fresh one for the body at ~0.7 + 1.0s.
    assert waited < deadline + lookup_wait / 2, (
        f"answered after {waited:.2f}s: the work body got a fresh {deadline}s after a "
        f"{lookup_wait:.2f}s lookup, not what was left of one deadline")


# ======================================================================
# #187 — each write grant's age, its holder's last heartbeat, the artifact's
#        ownership generation and the sweep thresholds, on the operator tier
# ======================================================================
#
# The sweep reclaims a write grant from its grant tick, its holder's last
# heartbeat and two thresholds; none of them reached any response. The
# operator tier now carries all of them, from the one registry read that
# yields ``states`` and ``reclaimed``. Times are pinned by patching the
# server module's clock, the one the hooks stamp grants and heartbeats with.


def _at_tick(monkeypatch: pytest.MonkeyPatch, tick: int, send: Any) -> Any:
    """Send one request with the server's clock reading ``tick``."""
    from ccs.adapters.claude_code import coordinator_server as server_mod

    with monkeypatch.context() as clock:
        clock.setattr(server_mod, "monotonic_seconds", lambda: tick)
        return send()


def _seed_pair(coordinator, path: str, sid: str, *, state: str, granted_at: int | None) -> None:
    """Rewrite one ledger row the way another runtime, or an older one, could
    have left it: a state and a grant tick no live grant path pairs."""
    registry = coordinator.registry
    artifact_id = registry.lookup_artifact_id_by_name(path)
    assert artifact_id is not None
    with registry._lock:
        updated = registry._conn.execute(
            "UPDATE agent_states SET state = ?, granted_at_tick = ? "
            "WHERE artifact_id = ? AND agent_id = ?",
            (state, granted_at, artifact_id.hex, session_to_agent_id(sid).hex),
        ).rowcount
    assert updated == 1


def test_status_full_tier_reports_each_write_grants_time_and_its_holders_heartbeat(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An EXCLUSIVE holder's row lists each path it holds for writing with
    that grant's own tick, and the holder's latest heartbeat once, all as
    whole unix seconds; the artifact carries its ownership generation."""
    sid = _sid("187-holder")
    now = int(time.time())
    first, second = now - 1_000, now - 10
    _at_tick(monkeypatch, first, lambda: client.post(
        "/hooks/pre-edit", {"session_id": sid, "path": "plan.md"}))
    _at_tick(monkeypatch, second, lambda: client.post(
        "/hooks/pre-edit", {"session_id": sid, "path": "task.md"}))

    body = _operator_status(client)
    row = _row_for(body, sid)
    assert row["states"] == {"plan.md": "EXCLUSIVE", "task.md": "EXCLUSIVE"}
    assert row["grants"] == {
        "plan.md": {"granted_at_unix_ts": first},
        "task.md": {"granted_at_unix_ts": second},
    }
    assert row["last_heartbeat_unix_ts"] == second
    assert type(row["last_heartbeat_unix_ts"]) is int
    assert type(row["grants"]["plan.md"]["granted_at_unix_ts"]) is int
    assert _status_entry(body, "plan.md")["owner_generation"] == 0
    assert {key: body[key] for key in _THRESHOLD_KEYS} == dict.fromkeys(_THRESHOLD_KEYS), (
        "a server built without lifecycle runs no sweep, so it reports no thresholds")


def test_status_full_tier_lists_no_grant_for_a_shared_holder_and_still_reports_its_heartbeat(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A row that holds only SHARED paths has an empty ``grants`` map (the
    sweep never reclaims a read) and its holder's heartbeat."""
    first, second = _sid("187-reader-a"), _sid("187-reader-b")
    now = int(time.time())
    for sid, tick in ((first, now - 300), (second, now - 200)):
        _at_tick(monkeypatch, tick, lambda sid=sid: client.post(
            "/hooks/pre-read", {"session_id": sid, "path": "plan.md", "content_hash": _hash("x")}))

    body = _operator_status(client)
    for sid, tick in ((first, now - 300), (second, now - 200)):
        row = _row_for(body, sid)
        assert row["states"] == {"plan.md": "SHARED"}
        assert row["grants"] == {}
        assert row["last_heartbeat_unix_ts"] == tick


def test_status_full_tier_reports_the_heartbeat_of_a_reclaim_only_row(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A #195 reclaim-only row holds nothing, so ``grants`` is empty, and it
    still shows the heartbeat the reclaim judged stale."""
    sid = _sid("187-reclaimed")
    granted = int(time.time()) - 1_000
    _at_tick(monkeypatch, granted, lambda: client.post(
        "/hooks/pre-edit", {"session_id": sid, "path": "plan.md"}))
    assert _sweep(coordinator, int(time.time()) + 999_999) == 1

    row = _row_for(_operator_status(client), sid)
    assert row["states"] == {}
    assert set(row["reclaimed"]) == {"plan.md"}
    assert row["grants"] == {}
    assert row["last_heartbeat_unix_ts"] == granted


def test_status_full_tier_reports_the_heartbeat_of_a_session_that_only_stopped(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A named session whose only request was a session-stop has no ledger
    row at all; its row still shows the heartbeat that request recorded."""
    sid = _sid("187-stop-only")
    stopped = int(time.time()) - 42
    _at_tick(monkeypatch, stopped, lambda: client.post("/hooks/session-stop", {"session_id": sid}))

    row = _row_for(_operator_status(client), sid)
    assert row["agent_name"] is not None
    assert (row["states"], row["grants"]) == ({}, {})
    assert row["last_heartbeat_unix_ts"] == stopped


@pytest.mark.parametrize(
    ("state", "granted_at", "grants"),
    [
        ("MODIFIED", None, {"plan.md": {"granted_at_unix_ts": None}}),
        ("SHARED", 123, {}),
    ],
    ids=["write_grant_without_a_tick", "read_with_a_tick"],
)
def test_status_full_tier_lists_grants_by_state_not_by_tick(
    coordinator, client: _Client, state: str, granted_at: int | None, grants: dict
) -> None:
    """``grants`` lists the paths a row holds EXCLUSIVE or MODIFIED, which
    are what the sweep acts on, whatever the tick column says: a write grant
    with no tick is listed with a null time (no max-hold limit applies to it),
    and a read that carries a tick is not listed."""
    sid = _sid(f"187-seeded-{state}")
    client.post("/hooks/pre-edit", {"session_id": sid, "path": "plan.md"})
    _seed_pair(coordinator, "plan.md", sid, state=state, granted_at=granted_at)

    row = _row_for(_operator_status(client), sid)
    assert row["states"] == {"plan.md": state}
    assert row["grants"] == grants


def test_status_full_tier_reports_a_null_heartbeat_for_a_grant_holder_with_none_on_record(
    coordinator, client: _Client
) -> None:
    """A write grant whose holder has no heartbeat on record (a ledger row no
    request of this process came from) is listed with its grant time, and the
    row's ``last_heartbeat_unix_ts`` is null, not a zero or a missing key: the
    sweep counts no heartbeat as stale, which a reader can only see as null."""
    sid = _sid("187-no-heartbeat")
    agent_id = session_to_agent_id(sid)
    granted = int(time.time()) - 60
    artifact_id = coordinator.registry.resolve_or_register("plan.md", content_hash="")
    coordinator.registry.set_agent_state(
        artifact_id, agent_id, MESIState.EXCLUSIVE, trigger="test_setup", tick=granted,
    )
    assert coordinator.registry.last_heartbeat_tick(agent_id) is None

    row = _row_for(_operator_status(client), sid)
    assert row["states"] == {"plan.md": "EXCLUSIVE"}
    assert row["grants"] == {"plan.md": {"granted_at_unix_ts": granted}}
    assert "last_heartbeat_unix_ts" in row
    assert row["last_heartbeat_unix_ts"] is None


def test_status_full_tier_owner_generation_moves_on_a_reclaim_only(
    coordinator, client: _Client
) -> None:
    """The ownership generation moves when a write grant ends without a
    version move (a sweep reclaim here), and neither a peer's preemption nor
    a commit moves it."""
    holder, peer = _sid("187-gen-holder"), _sid("187-gen-peer")

    def generation() -> int:
        return _status_entry(_operator_status(client), "plan.md")["owner_generation"]

    client.post("/hooks/pre-edit", {"session_id": holder, "path": "plan.md"})
    start = generation()
    client.post("/hooks/pre-edit", {"session_id": peer, "path": "plan.md"})
    assert generation() == start, "a peer's preemption moved the generation"
    assert client.post("/hooks/post-edit", {
        "session_id": peer, "path": "plan.md", "content_hash": _hash("v2"), "success": True,
    })[0] == 200
    assert generation() == start, "a commit moved the generation"
    client.post("/hooks/pre-edit", {"session_id": peer, "path": "plan.md"})
    assert _sweep(coordinator, int(time.time()) + 999_999) == 1
    assert generation() == start + 1


def test_status_default_tier_keeps_its_shape_without_any_operator_field(
    coordinator, client: _Client
) -> None:
    """A normal default-tier body keeps its key set and order, its entry and
    row shapes, and carries none of the operator-tier fields or the degraded
    marker, with a write grant, a heartbeat and a reclaim all on record."""
    client.post("/hooks/pre-edit", {"session_id": _sid("187-minimal-reclaimed"), "path": "plan.md"})
    _sweep(coordinator, int(time.time()) + 999_999)
    client.post("/hooks/pre-edit", {"session_id": _sid("187-minimal-holder"), "path": "task.md"})

    _, minimal = client.get("/status")
    _, metrics = client.get("/status?detail=metrics")
    counters = [key for key in metrics if key != "detail"]
    assert list(minimal) == [
        "detail", "tracked_artifacts", "sessions", "policy_summary", "coordinator_pid",
        *counters, "coordinator_root",
    ]
    assert {key for entry in minimal["tracked_artifacts"] for key in entry} == _DEFAULT_ENTRY_KEYS
    assert {key for row in minimal["sessions"] for key in row} == {"agent_name", "agent_id", "states"}
    operator_only = {
        "degraded", "owner_generation", "grants", "granted_at_unix_ts",
        "last_heartbeat_unix_ts", *_THRESHOLD_KEYS,
    }
    assert not operator_only & _keys_anywhere(minimal)


def test_status_asks_the_registry_for_grant_detail_at_the_operator_tier_only(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The grant-detail read (a heartbeat SELECT and two more columns, inside
    the registry lock) is paid only by the operator tier: the default view,
    the one dashboards poll, never asks for it (asserted on the argument)."""
    client.post("/hooks/pre-edit", {"session_id": _sid("187-opt-in"), "path": "plan.md"})
    calls: list[dict] = []
    real = coordinator.registry.status_snapshot

    def recording(*args: Any, **kwargs: Any) -> Any:
        calls.append(kwargs)
        return real(*args, **kwargs)

    monkeypatch.setattr(coordinator.registry, "status_snapshot", recording)
    assert client.get("/status")[0] == 200
    assert client.get("/status?detail=metrics")[0] == 200
    _operator_status(client)

    assert [bool(kwargs.get("include_grant_detail")) for kwargs in calls] == [False, True]


def test_status_reads_grant_detail_inside_the_snapshot_lock_hold(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R5: the heartbeats and grant ticks are read in the ONE registry hold
    that reads the artifact and agent-state rows, so a heartbeat or a grant
    cannot move between the state a row shows and the times it lists."""
    sid = _sid("187-one-hold")
    granted = int(time.time()) - 60
    _at_tick(monkeypatch, granted, lambda: client.post(
        "/hooks/pre-edit", {"session_id": sid, "path": "plan.md"}))

    status, body, holds, unheld = _status_registry_holds(
        coordinator, client, "/status?detail=full", headers_override=_OPERATOR_HEADER)
    assert status == 200
    assert _row_for(body, sid)["grants"] == {"plan.md": {"granted_at_unix_ts": granted}}
    assert not [sql for sql in unheld if "heartbeats" in sql or "granted_at_tick" in sql]
    detail_holds = [hold for hold in holds if any("FROM heartbeats" in sql for sql in hold)]
    assert len(detail_holds) == 1, detail_holds
    [hold] = detail_holds
    assert any("owner_generation" in sql and "FROM artifacts" in sql for sql in hold), hold
    assert any("granted_at_tick" in sql and "FROM agent_states" in sql for sql in hold), hold


def test_status_full_tier_reports_the_thresholds_lifecycle_started_the_sweep_with(
    tmp_path: Path,
) -> None:
    """Through the lifecycle winner path, the operator tier reports the two
    thresholds the coordinator's sweep enforces: the shipped 600 and 1800."""
    from ccs.adapters.claude_code import lifecycle
    from ccs.adapters.claude_code.lifecycle import (
        LifecycleConfig,
        ensure_coordinator,
        stop_coordinator,
    )

    port = ensure_coordinator(
        tmp_path, config=LifecycleConfig(idle_shutdown_sec=0, sweep_interval_sec=0.1))
    assert port > 0
    try:
        spawned = lifecycle._SPAWNED_REGISTRY[str(tmp_path.resolve())].coordinator
        secret = load_secret(spawned.coordinator_root)
        assert secret is not None
        body = _operator_status(_Client("127.0.0.1", port, secret))
    finally:
        stop_coordinator(tmp_path)

    assert {key: body[key] for key in _THRESHOLD_KEYS} == {
        "grant_heartbeat_timeout_sec": 600, "grant_max_hold_sec": 1800,
    }


def test_status_full_tier_deadline_is_the_second_the_real_sweep_reclaims_each_grant(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The documented deadline, ``min(last_heartbeat_unix_ts +
    grant_heartbeat_timeout_sec, granted_at_unix_ts + grant_max_hold_sec)``,
    computed from one operator-tier body alone, is the second the real stable
    sweep, run with the body's thresholds, reclaims each grant; one second
    earlier it reclaims nothing. One holder's deadline is its heartbeat term
    and the other's its grant-time term, so dropping either term is red."""
    from ccs.adapters.claude_code.lifecycle import LifecycleConfig, _sweep_stable_grants

    coordinator.grant_heartbeat_timeout_sec = 600
    coordinator.grant_max_hold_sec = 1800
    idle, busy = _sid("187-deadline-idle"), _sid("187-deadline-busy")
    now = int(time.time())
    # Idle: last heard from when it took the grant, so the heartbeat term ends first.
    _at_tick(monkeypatch, now - 1_000, lambda: client.post(
        "/hooks/pre-edit", {"session_id": idle, "path": "plan.md"}))
    # Busy: still making requests long after its grant began, so the grant-time
    # term ends first.
    for tick in (now - 2_000, now - 100):
        _at_tick(monkeypatch, tick, lambda: client.post(
            "/hooks/pre-edit", {"session_id": busy, "path": "task.md"}))

    body = _operator_status(client)
    cfg = LifecycleConfig(
        grant_heartbeat_timeout_sec=body["grant_heartbeat_timeout_sec"],
        grant_max_hold_sec=body["grant_max_hold_sec"],
    )

    def terms(sid: str, path: str) -> tuple[int, int]:
        row = _row_for(body, sid)
        return (
            row["last_heartbeat_unix_ts"] + body["grant_heartbeat_timeout_sec"],
            row["grants"][path]["granted_at_unix_ts"] + body["grant_max_hold_sec"],
        )

    idle_heartbeat, idle_grant = terms(idle, "plan.md")
    busy_heartbeat, busy_grant = terms(busy, "task.md")
    assert idle_heartbeat < idle_grant and busy_grant < busy_heartbeat
    assert idle_heartbeat < busy_grant, "the arms below assume the idle grant falls due first"

    for sid, path, due, trigger in (
        (idle, "plan.md", idle_heartbeat, "reclaim_heartbeat"),
        (busy, "task.md", busy_grant, "reclaim_max_hold"),
    ):
        assert _sweep_stable_grants(coordinator, cfg, due - 1) == 0, f"{path} reclaimed early"
        assert _sweep_stable_grants(coordinator, cfg, due) == 1, f"{path} not reclaimed when due"
        row = _row_for(_operator_status(client), sid)
        assert path not in row["grants"]
        assert row["reclaimed"][path]["trigger"] == trigger


# ----------------------------------------------------------------------
# #236 -- a timed-out deny: what the caller is told vs what is recorded
#
# A hook answered on a watchdog timeout is answered without its work body's
# decision, and the body keeps running. These tests drive the REAL watchdog
# and delay one session's body past a shortened deadline, then let it finish:
# whatever it records afterwards contradicts the answer already sent unless
# the deny's bookkeeping is applied only when the deny is the answer.
#
# The body is delayed at its own first call, not by holding the registry
# lock: pre-grep's search-root lookup runs ahead of the watchdog under its own
# bound (#238), so a held lock degrades that request before its body starts,
# and a "nothing recorded" assertion would pass without the body ever running.
# ----------------------------------------------------------------------


@pytest.fixture
def strict_plan_coordinator(tmp_path: Path):
    """A live coordinator with ``plan.md`` (a default tracked pattern) in
    strict mode."""
    (tmp_path / ".coherence").mkdir()
    (tmp_path / ".coherence" / "strict_mode.yaml").write_text("- plan.md\n")
    (tmp_path / "plan.md").write_text("v1\n")
    server = CoordinatorHTTPServer(tmp_path, port=0, instance_id="test-instance")
    server.serve_in_thread()
    time.sleep(0.05)
    try:
        yield server
    finally:
        server.shutdown()


@pytest.fixture
def strict_plan_client(strict_plan_coordinator) -> _Client:
    secret = load_secret(strict_plan_coordinator.coordinator_root)
    assert secret is not None
    return _Client("127.0.0.1", strict_plan_coordinator.port, secret)


def _stale_readers(client: _Client, count: int) -> list[_Session]:
    """``count`` claimed sessions that read ``plan.md`` before a peer committed
    over it, so each holds INVALID on the strict path."""
    readers = [_claimed(client) for _ in range(count)]
    writer = _claimed(client)
    for who in (*readers, writer):
        status, _ = client.post(
            "/hooks/pre-read",
            {"session_id": who.sid, "path": "plan.md", "content_hash": _hash("v1")},
            principal=who.principal,
        )
        assert status == 200
    for route, body in (
        ("/hooks/pre-edit", {"path": "plan.md"}),
        ("/hooks/post-edit", {"path": "plan.md", "content_hash": _hash("v2"), "success": True}),
    ):
        status, answer = client.post(
            route, {"session_id": writer.sid, **body}, principal=writer.principal)
        assert status == 200 and answer.get("ok") is not False, answer
    return readers


def _strict_deny_request(route: str) -> dict:
    """The request each strict-deny route denies for a session INVALID on
    ``plan.md``."""
    return {
        "pre-edit": {"path": "plan.md"},
        "pre-read": {"path": "plan.md", "content_hash": _hash("v1")},
        "pre-bash": {"command": "cat plan.md"},
        "pre-grep": {"search_root": ""},
    }[route]


class _DelayedCall:
    """Block calls to ``owner.name`` that ``matches`` accepts until
    ``release``, so one request's work body outlives the watchdog deadline
    while every other request runs normally."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, owner: Any, name: str,
                 matches: Callable[..., bool]) -> None:
        self._release = threading.Event()
        self.entered = threading.Event()
        real = getattr(owner, name)

        def delayed(*args: Any, **kwargs: Any) -> Any:
            if matches(*args, **kwargs):
                self.entered.set()
                self._release.wait(timeout=30.0)
            return real(*args, **kwargs)

        monkeypatch.setattr(owner, name, delayed)

    def release(self) -> None:
        self._release.set()


def _deny_records(coordinator: CoordinatorHTTPServer) -> dict:
    """Everything a deny's bookkeeping moves: the counters, the audit lines,
    the route-around detector's map and pre-read's warned-once set."""
    counters = coordinator.counters_snapshot()
    audit = coordinator.coordinator_root / ".coherence" / "audit.log"
    with coordinator._recent_strict_denies_lock:
        marker = dict(coordinator._recent_strict_denies)
    with coordinator._stale_warned_pairs_lock:
        warned = frozenset(coordinator._stale_warned_pairs)
    return {
        "strict_mode_denials_total": counters["strict_mode_denials_total"],
        "stale_warning_emitted_total": counters["stale_warning_emitted_total"],
        "handoff_giver_denials_total": counters["handoff_giver_denials_total"],
        "pre_edit_other_holder_denials_total": counters["pre_edit_other_holder_denials_total"],
        "audit_log_mode_drift_total": counters["audit_log_mode_drift_total"],
        "audit_lines": len(audit.read_text().splitlines()) if audit.exists() else 0,
        "route_around_marker": marker,
        "stale_warned_pairs": warned,
    }


def _late_completion_criticals(caplog: pytest.LogCaptureFixture) -> int:
    return sum(
        1 for record in caplog.records
        if record.levelno == logging.CRITICAL and "late completion" in record.getMessage()
    )


@pytest.mark.parametrize("route", ["pre-edit", "pre-read", "pre-bash", "pre-grep"])
def test_a_timed_out_strict_deny_records_nothing_the_caller_was_not_told(
    strict_plan_coordinator, strict_plan_client: _Client,
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, route: str,
) -> None:
    """#236: a strict-deny body that finishes after its request timed out
    records no deny. The caller got the degraded answer; the deny counters,
    the audit line and the route-around marker must not say it was denied,
    and the watchdog counts a late abort, not a CRITICAL late completion
    about orphaned grants that do not exist.

    The first call is the control: the same request from another stale
    session, not timed out, is denied and records exactly that."""
    import ccs.adapters.claude_code.coordinator_server as mod

    coordinator, client = strict_plan_coordinator, strict_plan_client
    late, control = _stale_readers(client, 2)
    request = _strict_deny_request(route)
    caplog.set_level(logging.CRITICAL, logger=mod.__name__)

    before = _deny_records(coordinator)
    status, body = client.post(
        f"/hooks/{route}", {"session_id": control.sid, **request}, principal=control.principal)
    assert status == 200
    assert body["hookSpecificOutput"]["permissionDecision"] == "deny", body
    after_control = _deny_records(coordinator)
    assert after_control["strict_mode_denials_total"] == before["strict_mode_denials_total"] + 1
    assert after_control["stale_warning_emitted_total"] == before["stale_warning_emitted_total"] + 1
    assert after_control["audit_lines"] == before["audit_lines"] + 1
    assert after_control["audit_log_mode_drift_total"] == before["audit_log_mode_drift_total"]
    assert (set(after_control["route_around_marker"]) - set(before["route_around_marker"])
            == {(control.sid, "plan.md")}), after_control["route_around_marker"]
    if route == "pre-read":
        # Pre-read's entry consumes the session's warned-once mark, so the
        # mark is there afterwards only if the deny set it again.
        control_agent = session_to_agent_id(control.sid, None)
        assert any(agent == control_agent for agent, _ in after_control["stale_warned_pairs"])

    late_agent = session_to_agent_id(late.sid, None)
    delayed = _DelayedCall(
        monkeypatch, coordinator.service, "record_heartbeat",
        lambda *a, **kw: kw.get("agent_id") == late_agent,
    )
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timeouts_before = coordinator._watchdog_timeouts_total
    aborts_before = coordinator._watchdog_late_aborts_total
    completions_before = coordinator._watchdog_late_completion_total
    status, body = client.post(
        f"/hooks/{route}", {"session_id": late.sid, **request}, principal=late.principal)
    assert delayed.entered.is_set(), "the late session's work body never started"
    delayed.release()
    _await_abandoned_body_settled(
        coordinator, aborts_before=aborts_before, completions_before=completions_before)

    assert coordinator._watchdog_timeouts_total == timeouts_before + 1, (
        "the request did not time out, so this measured the undegraded route")
    assert status == 200 and body.get("degraded") is True, body
    assert (body.get("hookSpecificOutput") or {}).get("permissionDecision") != "deny", body
    assert _deny_records(coordinator) == after_control, (
        "the abandoned body recorded a deny the caller was never sent")
    assert coordinator._watchdog_late_aborts_total == aborts_before + 1
    assert coordinator._watchdog_late_completion_total == completions_before
    assert _late_completion_criticals(caplog) == 0


@pytest.mark.parametrize("route", ["pre-edit", "pre-bash"])
def test_a_timed_out_giver_deny_records_nothing_the_caller_was_not_told(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture, route: str,
) -> None:
    """#236 for the handoff giver's deny (#185), which fires in warn mode
    too: a giver whose deny body finishes after the request timed out records
    no giver denial and sets no route-around marker. The control is the same
    request answered in time."""
    import ccs.adapters.claude_code.coordinator_server as mod

    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    request = (
        {"path": "plan.md", "agent_id": "inc-2"} if route == "pre-edit"
        else {"command": _GIVER_SHELL_APPEND}
    )
    caplog.set_level(logging.CRITICAL, logger=mod.__name__)

    before = _deny_records(coordinator)
    status, body = client.post(
        f"/hooks/{route}", {"session_id": giver.sid, **request}, principal=giver.principal)
    assert (status, body.get("reason")) == (200, "handed_off"), body
    after_control = _deny_records(coordinator)
    assert after_control["handoff_giver_denials_total"] == before["handoff_giver_denials_total"] + 1
    assert (giver.sid, "plan.md") in after_control["route_around_marker"], after_control

    with coordinator._recent_strict_denies_lock:
        coordinator._recent_strict_denies.clear()
    after_control = _deny_records(coordinator)
    delayed = _DelayedCall(monkeypatch, mod, "_giver_fenced_body", lambda *a, **kw: True)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timeouts_before = coordinator._watchdog_timeouts_total
    aborts_before = coordinator._watchdog_late_aborts_total
    completions_before = coordinator._watchdog_late_completion_total
    status, body = client.post(
        f"/hooks/{route}", {"session_id": giver.sid, **request}, principal=giver.principal)
    assert delayed.entered.is_set(), "the giver's deny body never started"
    delayed.release()
    _await_abandoned_body_settled(
        coordinator, aborts_before=aborts_before, completions_before=completions_before)

    assert coordinator._watchdog_timeouts_total == timeouts_before + 1, (
        "the request did not time out, so this measured the undegraded route")
    assert status == 200 and body.get("degraded") is True, body
    assert _deny_records(coordinator) == after_control, (
        "the abandoned giver body recorded a deny the caller was never sent")
    assert coordinator._watchdog_late_aborts_total == aborts_before + 1
    assert coordinator._watchdog_late_completion_total == completions_before
    assert _late_completion_criticals(caplog) == 0


def test_a_timed_out_pre_edit_tells_the_caller_the_check_did_not_run(
    strict_plan_coordinator, strict_plan_client: _Client, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#236: a strict-mode editor whose grant a peer invalidated, answered on
    a watchdog timeout, is still admitted -- a hook must not block a tool call
    on coordinator load -- but is told the coherence check did not run. The
    advisory travels context-only: a ``permissionDecision`` of ``allow`` would
    skip Claude Code's own permission prompt for the Edit or Write exactly
    when the check did not run. Before, the answer was a bare
    ``{"ok": true, "degraded": true}`` the hook client relayed as an admit
    with no warning."""
    import ccs.adapters.claude_code.coordinator_server as mod

    coordinator, client = strict_plan_coordinator, strict_plan_client
    (late,) = _stale_readers(client, 1)
    late_agent = session_to_agent_id(late.sid, None)
    delayed = _DelayedCall(
        monkeypatch, coordinator.service, "record_heartbeat",
        lambda *a, **kw: kw.get("agent_id") == late_agent,
    )
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    aborts_before = coordinator._watchdog_late_aborts_total
    completions_before = coordinator._watchdog_late_completion_total
    status, body = client.post(
        "/hooks/pre-edit", {"session_id": late.sid, "path": "plan.md"}, principal=late.principal)
    delayed.release()
    _await_abandoned_body_settled(
        coordinator, aborts_before=aborts_before, completions_before=completions_before)

    assert status == 200
    assert body.get("ok") is True and body.get("degraded") is True, body
    hso = body.get("hookSpecificOutput")
    assert isinstance(hso, dict), f"a timed-out pre-edit carried no advisory: {body!r}"
    assert hso.get("hookEventName") == "PreToolUse", hso
    assert "permissionDecision" not in hso, (
        f"the advisory must not widen the permission decision: {hso!r}")
    assert "could not verify" in hso.get("additionalContext", ""), hso


@pytest.mark.parametrize("failure", ["stalls", "raises"])
def test_a_strict_deny_whose_audit_write_misbehaves_is_still_the_answer(
    strict_plan_coordinator, strict_plan_client: _Client, monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture, failure: str,
) -> None:
    """#236: the deny's bookkeeping runs after the decision, on the request's
    own thread, so it cannot change the decision. An audit append slower than
    the watchdog deadline still answers the deny (it used to time the request
    out, and the strict deny became the degraded admit); one that raises is
    logged and the deny is still answered (it used to become the internal
    error envelope, which the hook clients read as no coordinator)."""
    import ccs.adapters.claude_code.coordinator_server as mod

    coordinator, client = strict_plan_coordinator, strict_plan_client
    (stale,) = _stale_readers(client, 1)
    real_append = mod._audit_log.append_strict_deny
    calls: list[str] = []

    def misbehaving_append(*args: Any, **kwargs: Any) -> bool:
        calls.append(failure)
        if failure == "raises":
            raise OSError("audit log unavailable")
        time.sleep(_DEGRADE_DEADLINE_SEC * 2)
        return real_append(*args, **kwargs)

    monkeypatch.setattr(mod._audit_log, "append_strict_deny", misbehaving_append)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    caplog.set_level(logging.ERROR, logger=mod.__name__)
    timeouts_before = coordinator._watchdog_timeouts_total

    status, body = client.post(
        "/hooks/pre-edit", {"session_id": stale.sid, "path": "plan.md"}, principal=stale.principal)

    assert status == 200, body
    assert body.get("ok") is False, body
    assert body["hookSpecificOutput"]["permissionDecision"] == "deny", body
    assert calls == [failure]
    assert coordinator._watchdog_timeouts_total == timeouts_before
    if failure == "raises":
        assert any("audit log unavailable" in r.getMessage() or r.exc_info for r in caplog.records
                   if r.levelno >= logging.ERROR), "the failed bookkeeping was not logged"


@pytest.mark.parametrize("route", ["pre-edit", "pre-read", "pre-bash", "pre-grep"])
def test_a_strict_deny_whose_audit_line_does_not_land_counts_mode_drift(
    strict_plan_coordinator, strict_plan_client: _Client,
    monkeypatch: pytest.MonkeyPatch, route: str,
) -> None:
    """#236: each deny's bookkeeping, now applied when the deny is answered,
    still counts an audit append that did not land, so an operator can see
    that a strict deny left no audit line."""
    import ccs.adapters.claude_code.coordinator_server as mod

    coordinator, client = strict_plan_coordinator, strict_plan_client
    (stale,) = _stale_readers(client, 1)
    monkeypatch.setattr(mod._audit_log, "append_strict_deny", lambda *a, **kw: False)
    before = _deny_records(coordinator)

    status, body = client.post(
        f"/hooks/{route}", {"session_id": stale.sid, **_strict_deny_request(route)},
        principal=stale.principal)

    assert status == 200
    assert body["hookSpecificOutput"]["permissionDecision"] == "deny", body
    after = _deny_records(coordinator)
    assert after["audit_log_mode_drift_total"] == before["audit_log_mode_drift_total"] + 1
    assert after["strict_mode_denials_total"] == before["strict_mode_denials_total"] + 1


def test_a_hook_run_refuses_an_abort_beside_effects_that_carry_one() -> None:
    """#236: a request's effects carry the event the watchdog sets on a
    timeout. A second event passed beside them would leave the work body
    checking one the watchdog never sets, so the run refuses the pair."""
    import ccs.adapters.claude_code.coordinator_server as mod

    with pytest.raises(TypeError, match="not both"):
        mod._run_or_degrade(
            None, None, lambda: {}, abort=threading.Event(), effects=mod._AnswerEffects())


# ----------------------------------------------------------------------
# #337 -- a timed-out read hook admits without approving
#
# pre-read, pre-bash and pre-grep answer ``_DEFAULT_DEGRADED_RESPONSE`` when
# they cannot decide in time: a work body past the watchdog, the
# caller-principal gate's store lookup, pre-grep's search-root lookup (#238)
# and the handoff giver's shell-write deny (#185). In time, a tracked fresh
# path is answered with no permission decision at all and a giver's shell
# write with a deny. A timed-out answer must not decide MORE than either:
# ``permissionDecision: "allow"`` skips Claude Code's own permission prompt
# for the call, so the advisory travels context-only, as pre-edit's has since
# #236.
# ----------------------------------------------------------------------


def _assert_admits_without_deciding(body: dict) -> None:
    """The read routes' timed-out answer: fresh-shape, degraded, the
    could-not-verify advisory, and no permission decision."""
    import ccs.adapters.claude_code.coordinator_server as mod

    assert body.get("status") == "fresh" and body.get("degraded") is True, body
    hso = body.get("hookSpecificOutput")
    assert isinstance(hso, dict), f"a timed-out read hook carried no advisory: {body!r}"
    assert hso.get("hookEventName") == "PreToolUse", hso
    assert "permissionDecision" not in hso, (
        f"the advisory must not widen the permission decision: {hso!r}")
    assert hso.get("additionalContext") == mod.DEGRADED_FRESHNESS_ADVISORY, hso


@pytest.mark.parametrize("route", ["pre-read", "pre-bash", "pre-grep"])
def test_a_timed_out_read_hook_decides_no_more_than_its_answer_in_time(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch, route: str,
) -> None:
    """#337: a session holding a fresh grant on tracked ``plan.md`` is answered
    in time with no permission decision. The same request whose work body
    outlives the watchdog is admitted with the could-not-verify advisory, and
    still with no decision: before, it was answered ``allow``, which turned a
    call Claude Code would prompt about into an approved one."""
    import ccs.adapters.claude_code.coordinator_server as mod

    reader = _claimed(client)
    request = {
        "pre-read": {"path": "plan.md", "content_hash": _hash("v1")},
        "pre-bash": {"command": "cat plan.md"},
        "pre-grep": {"search_root": ""},
    }[route]
    _read(client, reader, "plan.md")
    status, body = client.post(
        f"/hooks/{route}", {"session_id": reader.sid, **request}, principal=reader.principal)
    assert status == 200 and body.get("status") == "fresh", body
    assert "permissionDecision" not in (body.get("hookSpecificOutput") or {}), (
        f"the control decided something in time, so it compares nothing: {body!r}")

    reader_agent = session_to_agent_id(reader.sid, None)
    delayed = _DelayedCall(
        monkeypatch, coordinator.service, "record_heartbeat",
        lambda *a, **kw: kw.get("agent_id") == reader_agent,
    )
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timeouts_before = coordinator._watchdog_timeouts_total
    aborts_before = coordinator._watchdog_late_aborts_total
    completions_before = coordinator._watchdog_late_completion_total
    status, body = client.post(
        f"/hooks/{route}", {"session_id": reader.sid, **request}, principal=reader.principal)
    assert delayed.entered.is_set(), "the reader's work body never started"
    delayed.release()
    _await_abandoned_body_settled(
        coordinator, aborts_before=aborts_before, completions_before=completions_before)

    assert coordinator._watchdog_timeouts_total == timeouts_before + 1, (
        "the request did not time out, so this measured the undegraded route")
    assert status == 200
    _assert_admits_without_deciding(body)


def test_a_timed_out_giver_shell_write_is_admitted_not_approved(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#337: the giver's shell write to a handed-off path is denied in time.
    When the deny body outlives the watchdog the hook cannot deny, so it
    admits with the advisory -- but it must not approve: before, the timed-out
    answer was ``allow``, the opposite of the in-time deny, and Claude Code
    skipped its own prompt for the Bash call."""
    import ccs.adapters.claude_code.coordinator_server as mod

    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    request = {"session_id": giver.sid, "command": _GIVER_SHELL_APPEND}
    status, body = client.post("/hooks/pre-bash", request, principal=giver.principal)
    assert (status, body.get("reason")) == (200, "handed_off"), body
    assert body["hookSpecificOutput"]["permissionDecision"] == "deny", body

    delayed = _DelayedCall(monkeypatch, mod, "_giver_fenced_body", lambda *a, **kw: True)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timeouts_before = coordinator._watchdog_timeouts_total
    aborts_before = coordinator._watchdog_late_aborts_total
    completions_before = coordinator._watchdog_late_completion_total
    status, body = client.post("/hooks/pre-bash", request, principal=giver.principal)
    assert delayed.entered.is_set(), "the giver's deny body never started"
    delayed.release()
    _await_abandoned_body_settled(
        coordinator, aborts_before=aborts_before, completions_before=completions_before)

    assert coordinator._watchdog_timeouts_total == timeouts_before + 1, (
        "the request did not time out, so this measured the undegraded route")
    assert status == 200
    _assert_admits_without_deciding(body)


@pytest.mark.parametrize(
    ("route", "principal"),
    [("pre-grep", None), ("pre-read", _NEVER_MINTED_PRINCIPAL),
     ("pre-bash", _NEVER_MINTED_PRINCIPAL), ("pre-grep", _NEVER_MINTED_PRINCIPAL)],
    ids=["pre-grep-search-root-lookup", "pre-read-gate", "pre-bash-gate", "pre-grep-gate"],
)
def test_a_read_hook_that_cannot_look_up_in_time_is_admitted_not_approved(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
    route: str, principal: str | None,
) -> None:
    """#337 for the two lookups that degrade before any work body runs, with
    the registry lock held past the deadline: the caller-principal gate's
    store read (a principal no coordinator minted, on an accept-class route)
    and pre-grep's search-root lookup (no principal, so the gate admits from
    the cache). Both answer the read routes' degraded envelope, which must
    carry no permission decision."""
    import ccs.adapters.claude_code.coordinator_server as mod

    _read(client, _claimed(client), "plan.md")
    body = {
        "pre-read": {"path": "plan.md", "content_hash": _hash("v1")},
        "pre-bash": {"command": "cat plan.md"},
        "pre-grep": {"search_root": ""},
    }[route]
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timeouts_before = coordinator._watchdog_timeouts_total
    with _HeldRegistryLock(coordinator) as held:
        answer = _Background(
            client, f"/hooks/{route}", {"session_id": str(uuid.uuid4()), **body}, principal)
        answered = answer.answered_within(_GATE_ANSWER_BOUND_SEC)
        held.release()

    assert answered, f"{route}: no answer while the registry lock was held"
    assert coordinator._watchdog_timeouts_total == timeouts_before + 1
    status, response = answer.result()
    assert status == 200
    _assert_admits_without_deciding(response)


def test_no_degraded_hook_envelope_carries_a_permission_decision() -> None:
    """#337: a hook that could not decide in time decides nothing. Every
    envelope a timed-out route answers -- the gate's table covers each gated
    route, the default covers every ``_run_or_degrade`` caller that names none
    -- carries at most a context-only advisory, never ``allow`` (which skips
    Claude Code's own permission prompt) nor ``deny`` (which a check that did
    not run cannot justify)."""
    import ccs.adapters.claude_code.coordinator_server as mod

    envelopes = {"default": mod._DEFAULT_DEGRADED_RESPONSE} | {
        path: envelope for (_, path), envelope in mod._CALLER_GATE_DEGRADED_RESPONSE.items()
    }
    decided = {
        name: envelope["hookSpecificOutput"]
        for name, envelope in envelopes.items()
        if "permissionDecision" in (envelope.get("hookSpecificOutput") or {})
    }
    assert decided == {}, f"degraded envelopes that decide: {decided!r}"


# ----------------------------------------------------------------------
# #340 -- a timed-out /session/begin must not open a session its caller
# holds no token for
# ----------------------------------------------------------------------


def _open_sessions(coordinator: CoordinatorHTTPServer) -> dict:
    """Everywhere an open snapshot session shows: the session rows the session
    cap counts and the liveness sweep walks, the service's owner bindings, and
    the session-audit lines."""
    audit = coordinator.coordinator_root / ".coherence" / "session-audit.log"
    with coordinator.service._session_lock:
        owners = frozenset(coordinator.service._session_owners)
    return {
        "session_rows": frozenset(coordinator.registry.all_session_meta()),
        "owner_bindings": owners,
        "audit_lines": len(audit.read_text().splitlines()) if audit.exists() else 0,
    }


def _begin_late_or_control(client: _Client, who: _Session, request: dict) -> tuple[int, dict]:
    return client.post(
        "/session/begin", {"session_id": who.sid, **request}, principal=who.principal)


@pytest.mark.parametrize(
    "held_at", ["before begin_session", "on the session lock inside begin_session"])
def test_a_timed_out_session_begin_opens_no_session_its_caller_cannot_use(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture, held_at: str,
) -> None:
    """#340: a ``/session/begin`` answered on a watchdog timeout carries no
    session token, so a session its late body opened could be neither used nor
    released by the caller: it held its pins and a session-cap slot until the
    liveness sweep reaped it, and the watchdog logged a CRITICAL late
    completion about orphaned grants. The late body now aborts at the registry
    lock before it mints a token, and counts as a late abort.

    ``on the session lock`` holds the late begin INSIDE ``begin_session``,
    behind ``_session_lock`` (as the liveness sweep or a peer begin holds it),
    after it entered with the abort still unset: only a check made once the
    lock is won can stop it there.

    The first begin is the control: the same request from another session,
    answered in time, opens a session that shows in every place measured."""
    import ccs.adapters.claude_code.coordinator_server as mod

    late, control = _claimed(client), _claimed(client)
    request = {"read_set": ["plan.md"]}
    caplog.set_level(logging.CRITICAL, logger=mod.__name__)

    before = _open_sessions(coordinator)
    status, body = _begin_late_or_control(client, control, request)
    assert status == 200 and body.get("ok") is True, body
    token = body["session_token"]
    after_control = _open_sessions(coordinator)
    assert after_control["session_rows"] - before["session_rows"] == {token}
    assert after_control["owner_bindings"] - before["owner_bindings"] == {token}
    assert after_control["audit_lines"] == before["audit_lines"] + 1

    late_agent = session_to_agent_id(late.sid, None)

    def is_late(*args: Any, **kwargs: Any) -> bool:
        return kwargs.get("owner") == late_agent

    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timeouts_before = coordinator._watchdog_timeouts_total
    aborts_before = coordinator._watchdog_late_aborts_total
    completions_before = coordinator._watchdog_late_completion_total
    if held_at == "before begin_session":
        delayed = _DelayedCall(monkeypatch, coordinator.service, "begin_session", is_late)
        status, body = _begin_late_or_control(client, late, request)
        assert delayed.entered.is_set(), "the late session's begin body never started"
        delayed.release()
    else:
        aborted_on_entry: list[bool] = []
        real_begin = coordinator.service.begin_session

        def spy(*args: Any, **kwargs: Any) -> Any:
            if is_late(*args, **kwargs):
                abort = kwargs.get("abort")
                aborted_on_entry.append(abort is not None and abort.is_set())
            return real_begin(*args, **kwargs)

        monkeypatch.setattr(coordinator.service, "begin_session", spy)
        with coordinator.service._session_lock:
            status, body = _begin_late_or_control(client, late, request)
        assert aborted_on_entry == [False], (
            "the late begin did not enter begin_session before its deadline, "
            "so this did not measure a check made at the lock")
    _await_abandoned_body_settled(
        coordinator, aborts_before=aborts_before, completions_before=completions_before)

    assert coordinator._watchdog_timeouts_total == timeouts_before + 1, (
        "the request did not time out, so this measured the undegraded route")
    assert (status, body) == (200, mod._OK_DEGRADED_RESPONSE), body
    assert _open_sessions(coordinator) == after_control, (
        "the abandoned begin opened a session its caller holds no token for")
    assert coordinator._watchdog_late_aborts_total == aborts_before + 1
    assert coordinator._watchdog_late_completion_total == completions_before
    assert _late_completion_criticals(caplog) == 0


# ----------------------------------------------------------------------
# #338 -- a late completion is CRITICAL only when it took the request's guard
# ----------------------------------------------------------------------
#
# The watchdog's done-callback logs CRITICAL about orphaned M/E grants when a
# timed-out body returns normally. Every mutation that can leave an M/E grant
# behind runs under ``abort_guard`` with the request's abort token, so a late
# body that never won that guard with its token landed none: it is still
# counted in ``watchdog_late_completion_total`` (the pool slot outlived the
# answer), but logged at WARNING, not as a phantom-grant alarm.


def _late_completion_warnings(caplog: pytest.LogCaptureFixture) -> int:
    return sum(
        1 for record in caplog.records
        if record.levelno == logging.WARNING and "late completion" in record.getMessage()
    )


def _late_pre_read(coordinator: CoordinatorHTTPServer, client: _Client,
                   monkeypatch: pytest.MonkeyPatch) -> tuple[Callable[[], tuple[int, dict]], _DelayedCall, Callable[[], None]]:
    """A new session's pre-read of ``plan.md`` whose bytes are current: its late
    body grants SHARED (a read grant, under a guard that takes no token)."""
    current = {"path": "plan.md", "content_hash": _hash("plan v1")}
    first = _claimed(client)
    status, _ = client.post(
        "/hooks/pre-read", {"session_id": first.sid, **current}, principal=first.principal)
    assert status == 200
    late = _claimed(client)
    late_agent = session_to_agent_id(late.sid, None)
    delayed = _DelayedCall(
        monkeypatch, coordinator.service, "record_heartbeat",
        lambda *a, **kw: kw.get("agent_id") == late_agent,
    )

    def landed() -> None:
        # The late body ran to its end: the SHARED grant it makes landed.
        assert _agent_state_on(coordinator, "plan.md", late.sid) == MESIState.SHARED

    return (lambda: client.post(
        "/hooks/pre-read", {"session_id": late.sid, **current}, principal=late.principal)
    ), delayed, landed


def _late_effect_fence(coordinator: CoordinatorHTTPServer, client: _Client,
                       monkeypatch: pytest.MonkeyPatch) -> tuple[Callable[[], tuple[int, dict]], _DelayedCall, Callable[[], None]]:
    """An effect-fence verdict: it reads the registry and writes nothing."""
    import ccs.adapters.claude_code.coordinator_server as mod

    who = _claimed(client)
    seen = _read(client, who, "plan.md")
    delayed = _DelayedCall(monkeypatch, mod, "_effect_fence_verdict", lambda *a, **kw: True)
    request = {
        "session_id": who.sid, "path": "plan.md", "expected_version": seen["version"],
        "expected_generation": None, "content_hash": _hash("x"),
    }
    return (lambda: client.post("/hooks/effect-fence", request, principal=who.principal)), delayed, lambda: None


def _late_checkpoint_list(coordinator: CoordinatorHTTPServer, client: _Client,
                          monkeypatch: pytest.MonkeyPatch) -> tuple[Callable[[], tuple[int, dict]], _DelayedCall, Callable[[], None]]:
    """``GET /workspace/checkpoints``: a list, no write."""
    delayed = _DelayedCall(monkeypatch, coordinator.registry, "list_checkpoints", lambda *a, **kw: True)
    return (lambda: client.get("/workspace/checkpoints")), delayed, lambda: None


def _late_session_start(coordinator: CoordinatorHTTPServer, client: _Client,
                        monkeypatch: pytest.MonkeyPatch) -> tuple[Callable[[], tuple[int, dict]], _DelayedCall, Callable[[], None]]:
    """A session-start whose re-grounding read won the registry lock before the
    deadline and ran past it: the registry pass only reads (the late body still
    arms compact-pending, a separate late effect)."""
    who = _claimed(client)
    _read(client, who, "plan.md")
    delayed = _DelayedCall(monkeypatch, coordinator.registry, "status_snapshot", lambda *a, **kw: True)
    return (lambda: client.post(
        "/hooks/session-start", {"session_id": who.sid}, principal=who.principal)
    ), delayed, lambda: None


@pytest.mark.parametrize(
    "late_request",
    [_late_pre_read, _late_effect_fence, _late_checkpoint_list, _late_session_start],
    ids=["pre-read", "effect-fence", "checkpoint-list", "session-start"])
def test_a_late_body_that_took_no_guarded_write_is_not_reported_as_an_orphaned_grant(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture, late_request: Callable[..., Any],
) -> None:
    """#338: a body that finishes after its request timed out, having taken no
    write under the request's abort guard, left no M/E grant behind. It is
    counted as a late completion, and logged at WARNING; the CRITICAL that sends
    an operator looking for orphaned M/E grants is not logged. Before, every
    late return logged it, so a late read, fence verdict or checkpoint list
    raised an alarm about grants that did not exist."""
    import ccs.adapters.claude_code.coordinator_server as mod

    send, delayed, landed = late_request(coordinator, client, monkeypatch)
    caplog.set_level(logging.WARNING, logger=mod.__name__)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timeouts_before = coordinator._watchdog_timeouts_total
    aborts_before = coordinator._watchdog_late_aborts_total
    completions_before = coordinator._watchdog_late_completion_total
    status, body = send()
    assert delayed.entered.is_set(), "the late request's work body never started"
    delayed.release()
    _await_abandoned_body_settled(
        coordinator, aborts_before=aborts_before, completions_before=completions_before)

    assert coordinator._watchdog_timeouts_total == timeouts_before + 1, (
        "the request did not time out, so this measured the undegraded route")
    assert status == 200, body
    assert coordinator._watchdog_late_completion_total == completions_before + 1
    assert coordinator._watchdog_late_aborts_total == aborts_before
    landed()
    assert _late_completion_criticals(caplog) == 0, (
        "a late body that took no guarded write was reported as orphaning M/E grants")
    assert _late_completion_warnings(caplog) == 1


def test_a_late_pre_edit_whose_grant_landed_is_still_reported_as_an_orphaned_grant(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """#338, the case the CRITICAL exists for: a pre-edit whose EXCLUSIVE grant
    landed before the deadline, and whose body then ran past it, left a grant
    the caller was never told about. It is still logged CRITICAL."""
    import ccs.adapters.claude_code.coordinator_server as mod

    editor = _claimed(client)
    _read(client, editor, "plan.md")
    editor_agent = session_to_agent_id(editor.sid, None)
    # The body's first registry call after its acquire: the grant has landed.
    delayed = _DelayedCall(
        monkeypatch, coordinator.registry, "pop_pending_notices",
        lambda *a, **kw: a[0] == editor_agent,
    )
    caplog.set_level(logging.WARNING, logger=mod.__name__)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timeouts_before = coordinator._watchdog_timeouts_total
    aborts_before = coordinator._watchdog_late_aborts_total
    completions_before = coordinator._watchdog_late_completion_total
    status, body = client.post(
        "/hooks/pre-edit", {"session_id": editor.sid, "path": "plan.md"}, principal=editor.principal)
    assert delayed.entered.is_set(), "the pre-edit body never reached its acquire"
    delayed.release()
    _await_abandoned_body_settled(
        coordinator, aborts_before=aborts_before, completions_before=completions_before)

    assert coordinator._watchdog_timeouts_total == timeouts_before + 1
    assert status == 200 and body.get("degraded") is True, body
    assert _agent_state_on(coordinator, "plan.md", editor.sid) == MESIState.EXCLUSIVE
    assert coordinator._watchdog_late_completion_total == completions_before + 1
    assert _late_completion_criticals(caplog) == 1
    assert _late_completion_warnings(caplog) == 0


@pytest.mark.parametrize("registry_kind", ["memory", "sqlite"])
@pytest.mark.parametrize("took_guard", [True, False], ids=["took-guard", "no-guard"])
def test_a_late_completion_is_critical_exactly_when_it_took_the_requests_guard(
    coordinator, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch, registry_kind: str, took_guard: bool,
) -> None:
    """#338 on either registry: the watchdog reports a late completion as an
    orphaned grant only when the body won ``abort_guard`` with the request's
    own abort token before the deadline."""
    from concurrent.futures import TimeoutError as FuturesTimeout

    import ccs.adapters.claude_code.coordinator_server as mod
    from ccs.coordinator.registry import ArtifactRegistry
    from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry

    registry: Any = (
        ArtifactRegistry() if registry_kind == "memory"
        else SqliteArtifactRegistry(tmp_path / "guard.db")
    )
    effects = mod._AnswerEffects()
    release = threading.Event()

    def work() -> dict:
        if took_guard:
            with registry.abort_guard(effects.abort):
                pass
        release.wait(timeout=5.0)
        return {"ok": True}

    caplog.set_level(logging.WARNING, logger=mod.__name__)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    completions_before = coordinator._watchdog_late_completion_total
    try:
        with pytest.raises(FuturesTimeout):
            coordinator.run_with_watchdog(work, abort=effects.abort)
        release.set()
        _await_abandoned_body_settled(
            coordinator, aborts_before=coordinator._watchdog_late_aborts_total,
            completions_before=completions_before)
    finally:
        release.set()
        if registry_kind == "sqlite":
            registry.close()

    assert _late_completion_criticals(caplog) == (1 if took_guard else 0)
    assert _late_completion_warnings(caplog) == (0 if took_guard else 1)


@pytest.mark.parametrize(
    "bump", ["increment_watchdog_late_completion", "increment_watchdog_late_abort"])
def test_the_late_watchdog_counters_count_under_the_timeout_counters_lock(
    coordinator, bump: str,
) -> None:
    """#338: the late-completion and late-abort counters are bumped from pool
    threads, concurrently; they take the lock ``watchdog_timeouts_total`` takes
    (REL-03), so a free-threaded build does not tear them."""
    counted = threading.Event()

    def count() -> None:
        getattr(coordinator, bump)()
        counted.set()

    with coordinator._reliability_counter_lock:
        threading.Thread(target=count, daemon=True).start()
        assert not counted.wait(0.2), f"{bump} counted without the reliability counter lock"
    assert counted.wait(5.0), f"{bump} never counted once the lock was free"


def test_a_late_completion_whose_token_records_nothing_is_still_critical(
    coordinator, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#338, the cannot-tell case: a plain ``threading.Event`` token records
    nothing about the guard, so a late completion under it cannot be shown to
    have landed no mutation and is still logged CRITICAL."""
    from concurrent.futures import TimeoutError as FuturesTimeout

    import ccs.adapters.claude_code.coordinator_server as mod

    abort = threading.Event()
    release = threading.Event()

    def work() -> dict:
        release.wait(timeout=5.0)
        return {"ok": True}

    caplog.set_level(logging.WARNING, logger=mod.__name__)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    completions_before = coordinator._watchdog_late_completion_total
    try:
        with pytest.raises(FuturesTimeout):
            coordinator.run_with_watchdog(work, abort=abort)
        release.set()
        _await_abandoned_body_settled(
            coordinator, aborts_before=coordinator._watchdog_late_aborts_total,
            completions_before=completions_before)
    finally:
        release.set()

    assert coordinator._watchdog_late_completion_total == completions_before + 1
    assert _late_completion_criticals(caplog) == 1
    assert _late_completion_warnings(caplog) == 0


# ----------------------------------------------------------------------
# #339 -- a timed-out hook leaves the caller's preemption notices queued
#
# A pending preemption notice is delivered once: the hook that pops it
# deletes it. A hook answered on a watchdog timeout is answered without its
# work body, and the body keeps running. A pop it then makes deletes notices
# the caller was never sent, and no later hook can deliver them. These tests
# drive the REAL watchdog, let the body run on after the degraded answer, and
# check that the notice is still queued and that the session's next hook,
# answered in time, delivers it. Each first answers the same request in time
# for another session as the control: that request does deliver and consume
# its notice, so a body that skipped its pop for another reason would fail
# the control instead of passing the check.
# ----------------------------------------------------------------------


def _queue_notice(coordinator: CoordinatorHTTPServer, who: _Session) -> tuple[uuid.UUID, str]:
    """Queue one preemption notice for ``who`` on ``plan.md``. Returns the
    artifact id and the short preempter id the notice's prose names."""
    artifact_id = coordinator.registry.resolve_or_register("plan.md", content_hash=_hash("v1"))
    preempter = uuid.uuid4()
    coordinator.registry.record_preemption_notice(
        victim_agent_id=session_to_agent_id(who.sid), artifact_id=artifact_id,
        preempter_agent_id=preempter, preempted_at_unix_ts=time.time(),
    )
    return artifact_id, preempter.hex[:8]


def _notice_queued(coordinator: CoordinatorHTTPServer, who: _Session, artifact_id: uuid.UUID) -> bool:
    return coordinator.registry.peek_preemption_notice(
        session_to_agent_id(who.sid), artifact_id) is not None


def _plan_sessions(client: _Client, state: str) -> tuple[_Session, _Session]:
    """A control session and a late one, both stale on ``plan.md``, both fresh
    readers of it, or merely claimed."""
    if state == "stale":
        control, late = _stale_readers(client, 2)
        return control, late
    control, late = _claimed(client), _claimed(client)
    if state == "fresh":
        for who in (control, late):
            status, _ = client.post(
                "/hooks/pre-read",
                {"session_id": who.sid, "path": "plan.md", "content_hash": _hash("v1")},
                principal=who.principal)
            assert status == 200
    return control, late


# Every arm whose work body pops the caller's notices before it answers.
# Pre-edit and post-edit pop after a registry mutation; they are below.
_NOTICE_DRAINING_ARMS: dict[str, tuple[str, str, dict]] = {
    "session-stop": ("session-stop", "claimed", {}),
    "pre-read-warn": ("pre-read", "stale", {"path": "plan.md", "content_hash": _hash("v1")}),
    "pre-read-fresh": ("pre-read", "fresh", {"path": "plan.md", "content_hash": _hash("v1")}),
    "pre-bash": ("pre-bash", "fresh", {"command": "cat plan.md"}),
    "pre-grep": ("pre-grep", "fresh", {"search_root": ""}),
}


def _answer_late(
    coordinator: CoordinatorHTTPServer, client: _Client, who: _Session, route: str,
    request: dict, release: Any,
) -> tuple[int, dict]:
    """Send ``request`` while ``who``'s work body is held, answer it on the
    watchdog's degraded path, then let the body finish."""
    timeouts_before = coordinator._watchdog_timeouts_total
    aborts_before = coordinator._watchdog_late_aborts_total
    completions_before = coordinator._watchdog_late_completion_total
    status, body = client.post(
        f"/hooks/{route}", {"session_id": who.sid, **request}, principal=who.principal)
    release()
    _await_abandoned_body_settled(
        coordinator, aborts_before=aborts_before, completions_before=completions_before)
    assert coordinator._watchdog_timeouts_total == timeouts_before + 1, (
        "the request did not time out, so this measured the undegraded route")
    assert status == 200 and body.get("degraded") is True, body
    return status, body


@pytest.mark.parametrize("arm", sorted(_NOTICE_DRAINING_ARMS))
def test_a_timed_out_hook_leaves_the_callers_notices_for_its_next_hook(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch, arm: str,
) -> None:
    """#339: a hook whose body finishes after its request timed out does not
    consume the caller's pending preemption notices. The caller got the
    degraded answer, which carries none of them, so the notice stays queued
    and the session's next hook delivers it."""
    import ccs.adapters.claude_code.coordinator_server as mod

    route, state, request = _NOTICE_DRAINING_ARMS[arm]
    control, late = _plan_sessions(client, state)
    artifact_id, preempter = _queue_notice(coordinator, control)
    status, body = client.post(
        f"/hooks/{route}", {"session_id": control.sid, **request}, principal=control.principal)
    assert status == 200 and preempter in json.dumps(body), body
    assert not _notice_queued(coordinator, control, artifact_id), "the control did not consume"

    artifact_id, preempter = _queue_notice(coordinator, late)
    late_agent = session_to_agent_id(late.sid, None)
    delayed = _DelayedCall(
        monkeypatch, coordinator.service, "record_heartbeat",
        lambda *a, **kw: kw.get("agent_id") == late_agent,
    )
    handler_timeout = mod.HANDLER_TIMEOUT_SEC
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    _, body = _answer_late(coordinator, client, late, route, request, delayed.release)
    assert delayed.entered.is_set(), "the late session's work body never started"
    assert preempter not in json.dumps(body), body
    assert _notice_queued(coordinator, late, artifact_id), (
        "the abandoned body consumed a notice the caller was never sent")

    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", handler_timeout)
    status, body = client.post(
        f"/hooks/{route}", {"session_id": late.sid, **request}, principal=late.principal)
    assert status == 200 and preempter in json.dumps(body), (
        f"the session's next hook did not deliver the notice: {body!r}")


def _hold_the_registry_after(
    monkeypatch: pytest.MonkeyPatch, coordinator: CoordinatorHTTPServer, name: str,
    agent: uuid.UUID,
) -> _HeldRegistryLock:
    """Once ``coordinator.service.<name>`` returns or raises for ``agent``,
    hold the registry write lock from a helper thread, as a peer's request
    would: the body's next registry call, its notice pop, waits on the lock
    past the deadline."""
    held = _HeldRegistryLock(coordinator)
    real = getattr(coordinator.service, name)
    first = threading.Event()

    def then_hold(*args: Any, **kwargs: Any) -> Any:
        try:
            return real(*args, **kwargs)
        finally:
            if kwargs.get("agent_id") == agent and not first.is_set():
                first.set()
                held.__enter__()

    monkeypatch.setattr(coordinator.service, name, then_hold)
    return held


def test_a_pre_edit_timed_out_after_its_acquire_leaves_the_callers_notices(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#339 for pre-edit, whose pop comes after its acquire. The acquire's
    abort covers only a deadline that passed before the acquire took the
    registry lock. Here the acquire lands in time and the registry is busy
    when the body pops: the request times out with the pop waiting on the
    lock, and the late pop must leave the notice queued. The abort is
    checked once the pop has the lock, not before it waits: a check made
    first passes, the pop then waits out the deadline and consumes. The late
    EXCLUSIVE is the late completion the watchdog reports."""
    import ccs.adapters.claude_code.coordinator_server as mod

    control, late = _claimed(client), _claimed(client)
    artifact_id, preempter = _queue_notice(coordinator, control)
    status, body = client.post(
        "/hooks/pre-edit", {"session_id": control.sid, "path": "plan.md"},
        principal=control.principal)
    assert status == 200 and preempter in json.dumps(body), body
    assert not _notice_queued(coordinator, control, artifact_id)
    # The control's release leaves no peer in M or E, so the late body's
    # first registry call after its acquire is the pop itself.
    status, body = client.post(
        "/hooks/session-stop", {"session_id": control.sid}, principal=control.principal)
    assert status == 200 and body.get("released_artifacts") == ["plan.md"], body

    artifact_id, preempter = _queue_notice(coordinator, late)
    held = _hold_the_registry_after(
        monkeypatch, coordinator, "write", session_to_agent_id(late.sid, None))
    aborts_before = coordinator._watchdog_late_aborts_total
    completions_before = coordinator._watchdog_late_completion_total
    handler_timeout = mod.HANDLER_TIMEOUT_SEC
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    _, body = _answer_late(
        coordinator, client, late, "pre-edit", {"path": "plan.md"}, held.release)
    assert preempter not in json.dumps(body), body
    assert coordinator.registry.get_agent_state(
        artifact_id, session_to_agent_id(late.sid, None)) is MESIState.EXCLUSIVE, (
        "the acquire did not land, so the body never reached its pop")
    # The late EXCLUSIVE is in the registry: the watchdog must report it as a
    # late completion. A notice pop that raised out of the body would turn it
    # into a late abort and hide the orphaned grant.
    assert coordinator._watchdog_late_completion_total == completions_before + 1
    assert coordinator._watchdog_late_aborts_total == aborts_before
    assert _notice_queued(coordinator, late, artifact_id), (
        "the abandoned body consumed a notice the caller was never sent")

    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", handler_timeout)
    status, body = client.post(
        "/hooks/pre-edit", {"session_id": late.sid, "path": "plan.md"},
        principal=late.principal)
    assert status == 200 and preempter in json.dumps(body), body


def test_a_refused_post_edit_timed_out_leaves_its_preemption_notice(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#339 for post-edit: a commit refused because a peer took the grant
    consumes the preemption notice to explain the refusal. When the request
    times out with that pop waiting on a busy registry, the caller gets
    ``{"ok": true, "degraded": true}`` and no explanation, so the late pop
    must leave the notice queued for the session's next hook."""
    import ccs.adapters.claude_code.coordinator_server as mod

    def preempted_editor() -> tuple[_Session, uuid.UUID, _Session]:
        editor, peer = _claimed(client), _claimed(client)
        for who in (editor, peer):
            status, body = client.post(
                "/hooks/pre-edit", {"session_id": who.sid, "path": "plan.md"},
                principal=who.principal)
            assert status == 200 and body.get("ok") is True, body
        artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
        assert _notice_queued(coordinator, editor, artifact_id)
        return editor, artifact_id, peer

    commit = {"path": "plan.md", "content_hash": _hash("v2"), "success": True}
    control, artifact_id, _ = preempted_editor()
    status, body = client.post(
        "/hooks/post-edit", {"session_id": control.sid, **commit}, principal=control.principal)
    assert status == 200 and body.get("preempted") is True, body
    assert not _notice_queued(coordinator, control, artifact_id)

    late, artifact_id, peer = preempted_editor()
    held = _hold_the_registry_after(
        monkeypatch, coordinator, "commit", session_to_agent_id(late.sid, None))
    handler_timeout = mod.HANDLER_TIMEOUT_SEC
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    _, body = _answer_late(coordinator, client, late, "post-edit", commit, held.release)
    assert "preempted" not in body, body
    assert _notice_queued(coordinator, late, artifact_id), (
        "the abandoned body consumed the notice that explains the refused commit")

    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", handler_timeout)
    status, body = client.post(
        "/hooks/pre-read",
        {"session_id": late.sid, "path": "plan.md", "content_hash": _hash("v1")},
        principal=late.principal)
    assert status == 200 and "preempted" in json.dumps(body), body
    assert session_to_agent_id(peer.sid, None).hex[:8] in json.dumps(body), (
        f"the next hook did not deliver the notice the late body left: {body!r}")


def test_a_late_pre_read_whose_notice_drain_ran_in_time_is_not_reported_as_an_orphaned_grant(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """#338 x #339: the notice drain takes the registry lock to fail closed, but
    a drain cannot orphan an M/E grant. A pre-read that drained in time and
    then outlived its deadline is logged at WARNING, not CRITICAL."""
    import ccs.adapters.claude_code.coordinator_server as mod

    reader = _claimed(client)
    request = {"path": "plan.md", "content_hash": _hash("v1")}
    _read(client, reader, "plan.md")
    delayed = _DelayedCall(monkeypatch, mod, "_attach_hook_handoff", lambda *a, **kw: True)
    caplog.set_level(logging.WARNING, logger=mod.__name__)
    monkeypatch.setattr(mod, "HANDLER_TIMEOUT_SEC", _DEGRADE_DEADLINE_SEC)
    timeouts_before = coordinator._watchdog_timeouts_total
    aborts_before = coordinator._watchdog_late_aborts_total
    completions_before = coordinator._watchdog_late_completion_total
    client.post("/hooks/pre-read", {"session_id": reader.sid, **request}, principal=reader.principal)
    assert delayed.entered.is_set(), "the body never got past its notice drain"
    delayed.release()
    _await_abandoned_body_settled(
        coordinator, aborts_before=aborts_before, completions_before=completions_before)
    assert coordinator._watchdog_timeouts_total == timeouts_before + 1
    assert coordinator._watchdog_late_completion_total == completions_before + 1
    assert _late_completion_criticals(caplog) == 0
    assert _late_completion_warnings(caplog) == 1


def test_a_notice_pop_for_an_abandoned_request_does_not_wait_for_the_registry(
    coordinator,
) -> None:
    """A body whose request the watchdog already answered pops nothing, and
    says so before it queues for the registry lock: nothing clears an abort,
    so the wait could only end in the same refusal, and meanwhile it holds a
    watchdog worker a live request needs. With a peer holding the registry,
    the pop returns no notices at once. Fails if the abort is checked only once
    the lock is won: the pop then waits as long as the peer holds it."""
    import ccs.adapters.claude_code.coordinator_server as mod
    from ccs.coordinator.registry_protocol import WatchdogAbort

    abort = WatchdogAbort()
    abort.set()
    popped: list[list] = []
    with _HeldRegistryLock(coordinator) as held:
        pop = threading.Thread(
            target=lambda: popped.append(mod._pop_notices_for_answer(coordinator, abort, uuid.uuid4())),
            daemon=True,
        )
        pop.start()
        pop.join(_ABANDONED_BODY_SETTLE_SEC)
        returned_while_held = not pop.is_alive()
        held.release()
    pop.join(_ABANDONED_BODY_SETTLE_SEC)
    assert returned_while_held, "the abandoned pop waited on the registry lock"
    assert popped == [[]]


# ----------------------------------------------------------------------
# #278 -- a reader whose file changed outside the coordinator is told so
#
# A change that reaches the disk without a commit -- a script, an editor, a
# shell write the giver check does not recognise -- leaves the recorded
# version and hash where they were. A reader holding a valid grant then reads
# bytes the coordinator never recorded. Its answer used to carry only a
# top-level hash_differs flag the model never sees (warn mode), or a deny that
# named the last committer at the time of its commit (strict mode).
# ----------------------------------------------------------------------


def test_a_successor_reading_a_file_changed_outside_the_coordinator_is_told_after_its_provenance(
    coordinator, client: _Client,
) -> None:
    """#278: the giver of a live handoff changes plan.md out of band. The
    successor's next read carries its handoff provenance and then the
    out-of-band notice, in one context-only envelope -- no permission
    decision. Fails if the notice is missing, comes first, or widens the
    answer to an allow."""
    from ccs.adapters.claude_code import hook_payloads as hp

    before, after = _hash("v1"), _hash("v1 and a line the giver appended")
    seeded = client.post("/hooks/pre-read",
                         {"session_id": str(uuid.uuid4()), "path": "plan.md", "content_hash": before})
    assert seeded[0] == 200, seeded
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")

    def read(content_hash: str) -> tuple[int, dict]:
        return client.post(
            "/hooks/pre-read",
            {"session_id": successor.sid, "path": "plan.md", "content_hash": content_hash},
            principal=successor.principal,
        )

    read(before)
    status, clean = read(before)
    assert status == 200 and clean["status"] == "fresh" and "hash_differs" not in clean, clean
    provenance = clean["hookSpecificOutput"]["additionalContext"]

    status, body = read(after)
    assert status == 200 and body["status"] == "fresh" and body["hash_differs"] is True, body
    assert body["hookSpecificOutput"] == {
        "hookEventName": "PreToolUse",
        "additionalContext": provenance + "\n\n"
        + hp.OUT_OF_BAND_CHANGE_NOTICE_TEMPLATE.format(path="plan.md", version=1),
    }


def test_a_strict_reader_whose_file_changed_outside_the_coordinator_is_denied_naming_no_writer(
    strict_plan_coordinator, strict_plan_client: _Client,
) -> None:
    """#278: in strict mode the same read is denied, and the deny says the
    file changed outside the coordinator rather than naming the last
    committer -- here no session has committed at all, so the old text named
    'agent <unknown>' at the file's registration time. The retry is
    byte-identical. Fails if the out-of-band arm falls back to the write
    template."""
    from ccs.adapters.claude_code import hook_payloads as hp

    client = strict_plan_client
    reader = str(uuid.uuid4())
    before, after = _hash("v1"), _hash("changed outside the coordinator")
    first = client.post("/hooks/pre-read", {"session_id": reader, "path": "plan.md", "content_hash": before})
    assert first[0] == 200 and first[1]["status"] == "fresh", first

    status, body = client.post(
        "/hooks/pre-read", {"session_id": reader, "path": "plan.md", "content_hash": after})
    assert status == 200
    assert body["hookSpecificOutput"]["permissionDecision"] == "deny", body
    assert body["hookSpecificOutput"]["permissionDecisionReason"] == (
        hp.OUT_OF_BAND_DENY_REASON_TEMPLATE.format(path="plan.md", current_version=1))
    retry = client.post(
        "/hooks/pre-read", {"session_id": reader, "path": "plan.md", "content_hash": after})
    assert retry[1]["hookSpecificOutput"] == body["hookSpecificOutput"]


def test_a_verify_only_fence_read_of_a_changed_file_carries_no_out_of_band_notice(
    coordinator, client: _Client,
) -> None:
    """#278: a verify_only read is the effect fence comparing comparands; it
    discards its bytes and is not a read the model acts on, so the notice
    meant for a reader stays off it. Fails if the notice reaches a fence read."""
    reader = str(uuid.uuid4())
    seeded = client.post(
        "/hooks/pre-read", {"session_id": reader, "path": "plan.md", "content_hash": _hash("v1")})
    assert seeded[0] == 200 and seeded[1]["status"] == "fresh", seeded

    status, body = client.post("/hooks/pre-read", {
        "session_id": reader, "path": "plan.md",
        "content_hash": _hash("changed outside the coordinator"), "verify_only": True})

    assert status == 200 and body["status"] == "fresh", body
    assert "outside the coordinator" not in json.dumps(body), body


def test_a_strict_reader_a_peer_invalidated_without_a_commit_is_told_the_write_is_in_flight(
    strict_plan_coordinator, strict_plan_client: _Client,
) -> None:
    """#278, #514: a reader whose grant a peer's pre-edit revoked -- no commit,
    so the version is unchanged -- hashes the peer's bytes, which are on disk
    before the peer's commit. That writer goes through the coordinator, so the
    deny does not call the change out-of-band: it names the write in flight,
    and its commit, as what clears the deny. Fails if the out-of-band template
    answers this arm, or a stale-copy text promises a Read the hash would
    refuse."""
    from ccs.adapters.claude_code import hook_payloads as hp

    client = strict_plan_client
    reader, writer = str(uuid.uuid4()), str(uuid.uuid4())
    first = client.post("/hooks/pre-read", {"session_id": reader, "path": "plan.md", "content_hash": _hash("v1")})
    assert first[0] == 200 and first[1]["status"] == "fresh", first
    edit = client.post("/hooks/pre-edit", {"session_id": writer, "path": "plan.md"})
    assert edit[0] == 200 and edit[1]["ok"] is True, edit

    status, body = client.post(
        "/hooks/pre-read",
        {"session_id": reader, "path": "plan.md", "content_hash": _hash("the writer's bytes")})

    assert status == 200 and body["status"] == "stale", body
    summary = body["summary"]
    assert (summary["current_version"], summary["prior_version_seen_by_session"]) == (1, 1), summary
    reason = body["hookSpecificOutput"]["permissionDecisionReason"]
    assert reason == hp.WRITE_IN_FLIGHT_DENY_REASON_TEMPLATE.format(path="plan.md", current_version=1)


# ----------------------------------------------------------------------
# #278 -- a writer about to overwrite a change made outside the coordinator
#
# Pre-edit carries no content hash, and post-edit records whatever hash it is
# sent, so a session that writes a whole file from an earlier read replaced a
# change made out of band with nothing on the wire to notice: the version
# moved, the record looked clean, and the change was gone. Pre-edit now hashes
# the file on disk itself -- the coordinator runs on the workspace's host -- and
# compares it with the recorded content before the write lands.
# ----------------------------------------------------------------------


def _bytes_hash(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def test_status_full_tier_reports_each_files_foreign_write_counts(
    coordinator, client: _Client,
) -> None:
    """#278: the foreign-write detector's per-file counts reach /status at the
    operator tier as a ``foreign_writes`` key -- only on an entry with counts,
    so every other entry keeps its bytes -- and nowhere below it. They used to
    be readable only through the offline report. Fails if the key is missing
    at the full tier, or leaks to the default tier."""
    _seed_with_disk(coordinator, client, "plan.md", b"v1\n")
    _seed_with_disk(coordinator, client, "spec.md", b"spec\n")
    plan = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    coordinator.registry.record_foreign_write(plan, "lag_suppressed", _bytes_hash(b"v2\n"))
    coordinator.registry.record_foreign_write(plan, "foreign", _bytes_hash(b"v2\n"))

    _status, full = client.get(
        "/status?detail=full", headers_override={"Coherence-Local-Operator": "true"})
    entries = {entry["path"]: entry for entry in full["tracked_artifacts"]}
    assert entries["plan.md"]["foreign_writes"] == {"foreign": 1, "lag_suppressed": 1}
    assert "foreign_writes" not in entries["spec.md"]

    _status, minimal = client.get("/status")
    assert all("foreign_writes" not in entry for entry in minimal["tracked_artifacts"])


def _seed_with_disk(coordinator, client: _Client, path: str, data: bytes) -> str:
    """Write ``data`` to ``path`` and record it through a hashed first read, so
    the coordinator's content claim is exactly those bytes. Answers the
    reader's session id."""
    (coordinator.coordinator_root / path).parent.mkdir(parents=True, exist_ok=True)
    (coordinator.coordinator_root / path).write_bytes(data)
    reader = str(uuid.uuid4())
    status, body = client.post(
        "/hooks/pre-read", {"session_id": reader, "path": path, "content_hash": _bytes_hash(data)})
    assert status == 200 and body["status"] == "fresh", body
    return reader


def test_pre_edit_on_a_file_changed_outside_the_coordinator_flags_it_and_warns(
    coordinator, client: _Client,
) -> None:
    """#278: the file on disk no longer holds the recorded content and no
    commit explains it. Pre-edit still admits -- a write is the one way out of
    an out-of-band change -- but answers disk_differs for a client that reads
    keys, and the out-of-band notice as context only for the model. Fails if
    the acquire answers a bare ok."""
    from ccs.adapters.claude_code import hook_payloads as hp

    writer = _seed_with_disk(coordinator, client, "plan.md", b"# plan\n- a\n")
    (coordinator.coordinator_root / "plan.md").write_bytes(b"# plan\n- a\n- appended out of band\n")

    status, body = client.post("/hooks/pre-edit", {"session_id": writer, "path": "plan.md"})

    assert status == 200
    assert body == {
        "ok": True,
        "disk_differs": True,
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "additionalContext": hp.OUT_OF_BAND_CHANGE_NOTICE_TEMPLATE.format(path="plan.md", version=1),
        },
    }


@pytest.mark.parametrize("case", ["unchanged", "no-claim", "missing", "own-commit-landing"])
def test_pre_edit_answers_a_bare_ok_when_the_disk_explains_nothing_new(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch, case: str,
) -> None:
    """#278: the controls. Disk matching the record, a record with no content
    claim, a file that is not there to hash, and the caller's own commit
    still reaching the disk all answer exactly {"ok": true}, as before. Fails
    if the check fires on any of them."""
    data = b"# plan\n- a\n"
    if case == "no-claim":
        (coordinator.coordinator_root / "plan.md").write_bytes(data)
        writer = str(uuid.uuid4())
        assert client.post("/hooks/pre-read", {"session_id": writer, "path": "plan.md"})[0] == 200
        (coordinator.coordinator_root / "plan.md").write_bytes(data + b"- later\n")
    else:
        writer = _seed_with_disk(coordinator, client, "plan.md", data)
    if case == "missing":
        (coordinator.coordinator_root / "plan.md").unlink()
    if case == "own-commit-landing":
        (coordinator.coordinator_root / "plan.md").write_bytes(data + b"- mine, not yet flushed\n")
        _patch_last_writer(monkeypatch, coordinator,
                           writer=session_to_agent_id(writer), ts=time.time())

    assert client.post("/hooks/pre-edit", {"session_id": writer, "path": "plan.md"}) == (
        200, {"ok": True})


def test_pre_edit_in_strict_mode_warns_about_an_out_of_band_change_and_admits(
    strict_plan_coordinator, strict_plan_client: _Client,
) -> None:
    """#278: strict mode admits too. A strict read is already denied until a
    commit lands, so denying the write as well would leave the file with no
    way out through the hooks. Fails if the out-of-band check denies."""
    writer = _seed_with_disk(strict_plan_coordinator, strict_plan_client, "plan.md", b"v1\n")
    (strict_plan_coordinator.coordinator_root / "plan.md").write_bytes(b"v1\nchanged by a script\n")

    status, body = strict_plan_client.post(
        "/hooks/pre-edit", {"session_id": writer, "path": "plan.md"})

    assert status == 200 and body["ok"] is True and body["disk_differs"] is True, body
    assert "permissionDecision" not in body["hookSpecificOutput"]


def test_a_successor_about_to_overwrite_its_givers_out_of_band_change_is_warned(
    coordinator, client: _Client,
) -> None:
    """#278, the reported scenario: the successor read plan.md, the giver then
    appended to it out of band, and the successor is about to write the whole
    file from its earlier read. Its pre-edit answers disk_differs, and the
    notice follows the handoff prose. Fails if the successor's acquire tells it
    nothing about the change it is about to replace."""
    from ccs.adapters.claude_code import hook_payloads as hp

    original = b"# plan\n- a\n"
    _seed_with_disk(coordinator, client, "plan.md", original)
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    for _ in range(2):
        status, _body = client.post(
            "/hooks/pre-read",
            {"session_id": successor.sid, "path": "plan.md", "content_hash": _bytes_hash(original)},
            principal=successor.principal)
        assert status == 200
    (coordinator.coordinator_root / "plan.md").write_bytes(original + b"- x giver appended\n")

    status, body = _verb(client, "/hooks/pre-edit", successor, "plan.md")

    assert status == 200 and body["ok"] is True and body["disk_differs"] is True, body
    context = body["hookSpecificOutput"]["additionalContext"]
    assert context.startswith("Handoff: agent "), context
    assert context.endswith(hp.OUT_OF_BAND_CHANGE_NOTICE_TEMPLATE.format(path="plan.md", version=1))
    assert "permissionDecision" not in body["hookSpecificOutput"]


def test_a_strict_stale_editor_of_a_changed_file_gets_its_deny_unchanged(
    strict_plan_coordinator, strict_plan_client: _Client,
) -> None:
    """#278: the disk check runs after an admitted acquire only, so a refused
    editor's answer keeps its bytes -- no disk_differs, no notice -- even when
    the file also changed out of band. Fails if the check moves ahead of the
    strict stale-edit deny."""
    client = strict_plan_client
    root = strict_plan_coordinator.coordinator_root
    reader = _seed_with_disk(strict_plan_coordinator, client, "plan.md", b"v1\n")
    writer = str(uuid.uuid4())
    assert client.post("/hooks/pre-edit", {"session_id": writer, "path": "plan.md"})[1]["ok"] is True
    (root / "plan.md").write_bytes(b"v2\n")
    client.post("/hooks/post-edit", {
        "session_id": writer, "path": "plan.md", "content_hash": _bytes_hash(b"v2\n"), "success": True})
    (root / "plan.md").write_bytes(b"v2\nchanged by a script\n")

    status, body = client.post("/hooks/pre-edit", {"session_id": reader, "path": "plan.md"})

    assert status == 200 and body["ok"] is False and body["status"] == "stale", body
    assert "disk_differs" not in body and "outside the coordinator" not in json.dumps(body), body


def test_the_giver_of_a_live_handoff_editing_a_changed_file_gets_its_deny_unchanged(
    coordinator, client: _Client,
) -> None:
    """#278: the giver's pre-edit deny answers before any acquire, so it never
    reaches the disk check. Fails if a refused giver is told disk_differs."""
    _seed_with_disk(coordinator, client, "plan.md", b"# plan\n")
    giver, successor = _claimed(client), _claimed(client)
    _hand_off(client, giver, successor, "plan.md")
    (coordinator.coordinator_root / "plan.md").write_bytes(b"# plan\n- the giver's shell append\n")

    status, body = _verb(client, "/hooks/pre-edit", giver, "plan.md")

    assert status == 200 and body["ok"] is False, body
    assert "disk_differs" not in body and "outside the coordinator" not in json.dumps(body), body


def test_pre_edit_warns_when_in_flight_holder_releases_before_acquire(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import ccs.adapters.claude_code.coordinator_server as mod

    original = b"# plan\n"
    _seed_with_disk(coordinator, client, "plan.md", original)
    holder, editor = str(uuid.uuid4()), str(uuid.uuid4())
    assert client.post("/hooks/pre-edit", {"session_id": holder, "path": "plan.md"})[1]["ok"]
    (coordinator.coordinator_root / "plan.md").write_bytes(original + b"peer bytes\n")
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    holder_id = session_to_agent_id(holder)
    real_check = mod._a_write_is_in_flight
    seen: list[bool] = []

    def release_after_check(*args: Any, **kwargs: Any) -> bool:
        in_flight = real_check(*args, **kwargs)
        seen.append(in_flight)
        coordinator.service.release_to_reader(ReleaseRequest(
            agent_id=holder_id, artifact_id=artifact_id, issued_at_tick=1,
        ))
        return in_flight

    monkeypatch.setattr(mod, "_a_write_is_in_flight", release_after_check)
    status, body = client.post("/hooks/pre-edit", {"session_id": editor, "path": "plan.md"})

    assert seen == [True]
    assert status == 200 and body["ok"] is True and body["disk_differs"] is True
    assert "collision" not in body
    assert coordinator.registry.peek_preemption_notice(holder_id, artifact_id) is None


@pytest.mark.parametrize("peer", ["writing", "committed", "gone-quiet"])
def test_pre_edit_behind_a_peer_flags_only_what_no_write_in_flight_explains(
    coordinator, client: _Client, monkeypatch: pytest.MonkeyPatch, peer: str,
) -> None:
    """#278: a peer that acquired the file and is still active has a write in
    flight, and its bytes can reach the disk before its commit does. That is
    the coordinator's own concurrent write, which the collision warning
    already names, not a change made outside it -- the rule the foreign-write
    detector applies. A peer that committed (its write landed) or went quiet
    explains nothing, so the check still runs behind it. Fails if pre-edit
    calls a peer's in-flight write out-of-band, or stops checking behind a
    committed or quiet peer."""
    from ccs.adapters.claude_code import hook_payloads as hp

    original = b"# plan\n- a\n"
    _seed_with_disk(coordinator, client, "plan.md", original)
    holder, editor = str(uuid.uuid4()), str(uuid.uuid4())
    acquired = client.post("/hooks/pre-edit", {"session_id": holder, "path": "plan.md"})
    assert acquired == (200, {"ok": True}), acquired
    peer_bytes = original + b"- the peer's edit\n"
    (coordinator.coordinator_root / "plan.md").write_bytes(peer_bytes)
    version = 1
    if peer == "committed":
        committed = client.post("/hooks/post-edit", {
            "session_id": holder, "path": "plan.md",
            "content_hash": _bytes_hash(peer_bytes), "success": True})
        assert committed[0] == 200, committed
        version = 2
        (coordinator.coordinator_root / "plan.md").write_bytes(peer_bytes + b"- out of band\n")
    if peer == "gone-quiet":
        later = time.time() + 60
        monkeypatch.setattr(hp, "now_unix", lambda: later)

    status, body = client.post("/hooks/pre-edit", {"session_id": editor, "path": "plan.md"})

    assert status == 200 and body["ok"] is True and body["collision"] is True, body
    notice = hp.OUT_OF_BAND_CHANGE_NOTICE_TEMPLATE.format(path="plan.md", version=version)
    context = body["hookSpecificOutput"]["additionalContext"]
    if peer == "writing":
        assert "disk_differs" not in body and notice not in context, body
    else:
        assert body["disk_differs"] is True and context.endswith(notice), body


def test_a_server_failing_at_its_first_step_after_the_store_open_closes_the_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#426: the constructor closes the store it opened when a later step
    raises, from the first such step on. The caller never gets a server to
    ``shutdown()``, and a kept exception holds the open connection."""
    import ccs.adapters.claude_code.coordinator_server as mod
    from tests.coordinator_helpers import no_sqlite_connection_left_open

    def failing_service(registry: object, **options: object) -> None:
        raise RuntimeError("service failed")

    monkeypatch.setattr(mod, "CoordinatorService", failing_service)
    with no_sqlite_connection_left_open():
        with pytest.raises(RuntimeError, match="service failed") as _failed:
            CoordinatorHTTPServer(tmp_path, port=0)


def test_a_server_interrupted_after_the_store_open_closes_the_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#426: a Ctrl-C during construction does not orphan the connection either."""
    import ccs.adapters.claude_code.coordinator_server as mod
    from tests.coordinator_helpers import no_sqlite_connection_left_open

    def interrupted_service(registry: object, **options: object) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr(mod, "CoordinatorService", interrupted_service)
    with no_sqlite_connection_left_open():
        with pytest.raises(KeyboardInterrupt) as _interrupted:
            CoordinatorHTTPServer(tmp_path, port=0)


def test_a_server_refused_its_secret_closes_the_store(tmp_path: Path) -> None:
    """#426: a ``hook.secret`` that cannot be read refuses the start after the
    store is open."""
    from ccs.adapters.claude_code.auth import EnsureSecretError
    from tests.coordinator_helpers import no_sqlite_connection_left_open

    (tmp_path / ".coherence" / "hook.secret").mkdir(parents=True)
    with no_sqlite_connection_left_open():
        with pytest.raises(EnsureSecretError) as _refused:
            CoordinatorHTTPServer(tmp_path, port=0)


def test_a_server_refused_its_port_closes_the_store(tmp_path: Path) -> None:
    """#426: a port already in use refuses the start at its last step."""
    import socket

    from tests.coordinator_helpers import no_sqlite_connection_left_open

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as holder:
        holder.bind(("127.0.0.1", 0))
        holder.listen(1)
        with no_sqlite_connection_left_open():
            with pytest.raises(OSError) as _refused:
                CoordinatorHTTPServer(tmp_path, port=holder.getsockname()[1])


# ----------------------------------------------------------------------
# #514 -- a strict reader recovers after one deny
#
# A session whose copy of a strict file went stale is denied its first stale
# Read or Edit of the file, as before. Its next Read is admitted and granted at
# the current version when the bytes it hashed are the bytes the coordinator
# recorded, and an Edit sent before that Read is still refused. Every other
# pre-read caller -- a CoherentVolume, the effect fence, the substrate, a raw
# HTTP capture -- keeps the deny until it recovers its own way. These drive the
# routes in the order a session meets them, and the disk holds what each commit
# wrote, so a Read's hash is the hash of the bytes on disk.
# ----------------------------------------------------------------------


@dataclasses.dataclass(frozen=True)
class _PlanDesk:
    """The strict ``plan.md`` workspace as sessions meet it. A Read hashes the
    bytes on disk, and sends no hash when the file is missing; a commit writes
    its bytes to disk before it records them. A session is a bare session id,
    or a claimed :class:`_Session` whose principal rides every request."""

    coordinator: CoordinatorHTTPServer
    client: _Client

    @property
    def file(self) -> Path:
        return self.coordinator.coordinator_root / "plan.md"

    def post(self, route: str, who: "str | _Session", **fields: Any) -> dict:
        sid, principal = (who, None) if isinstance(who, str) else (who.sid, who.principal)
        status, answer = self.client.post(
            route, {"session_id": sid, "path": "plan.md", **fields}, principal=principal)
        assert status == 200, answer
        return answer

    def read(self, who: "str | _Session", **fields: Any) -> dict:
        if self.file.is_file():
            fields.setdefault("content_hash", _bytes_hash(self.file.read_bytes()))
        return self.post("/hooks/pre-read", who, **fields)

    def edit(self, who: "str | _Session", **fields: Any) -> dict:
        return self.post("/hooks/pre-edit", who, **fields)

    def commit(self, who: "str | _Session", data: bytes, **fields: Any) -> None:
        assert self.edit(who, **fields).get("ok") is True
        self.file.write_bytes(data)
        committed = self.post(
            "/hooks/post-edit", who, content_hash=_bytes_hash(data), success=True, **fields)
        assert committed.get("ok") is True, committed

    def stop(self, who: str, **fields: Any) -> None:
        status, answer = self.client.post("/hooks/session-stop", {"session_id": who, **fields})
        assert status == 200, answer


@pytest.fixture
def plan_desk(strict_plan_coordinator, strict_plan_client: _Client) -> _PlanDesk:
    return _PlanDesk(strict_plan_coordinator, strict_plan_client)


def _denied(answer: dict) -> bool:
    return answer.get("hookSpecificOutput", {}).get("permissionDecision") == "deny"


def _stale_reader(desk: _PlanDesk) -> tuple[str, str]:
    """A reader that read ``plan.md`` at v1, and the writer that then committed
    v2 over it, leaving the reader's row INVALID."""
    reader, writer = str(uuid.uuid4()), str(uuid.uuid4())
    assert desk.read(reader)["status"] == "fresh"
    desk.commit(writer, b"v2\n")
    return reader, writer


def _reason(answer: dict) -> str:
    return answer["hookSpecificOutput"]["permissionDecisionReason"]


# The deny texts as literal bytes, so a reworded template fails here rather
# than moving with the code under test. Path and version are the only
# substitutions besides the commit text's writer and time.
def _commit_deny(desk: _PlanDesk, writer: str) -> str:
    from datetime import datetime, timezone

    artifact_id = desk.coordinator.registry.lookup_artifact_id_by_name("plan.md")
    at = datetime.fromtimestamp(
        desk.coordinator.registry.get_artifact_updated_at(artifact_id), tz=timezone.utc).isoformat()
    return (
        f"Stale read denied: plan.md was updated by agent {session_to_agent_id(writer).hex[:8]} "
        f"at {at}. Read plan.md again with the Read tool: the next Read returns the current "
        "version, and edits of plan.md are denied until you have read it."
    )


def _grant_change_deny(version: int) -> str:
    return (
        "Stale read denied: your grant on plan.md was revoked and no new version was "
        f"committed — plan.md is still at v{version}. Read plan.md again with the Read "
        "tool: the next Read returns the current version, and edits of plan.md are denied "
        "until you have read it."
    )


def _changed_outside_deny(version: int) -> str:
    return (
        f"Stale read denied: plan.md on disk does not match v{version}, the last version "
        "committed through the coordinator, and no session committed the change, so it was "
        "made outside the coordinator. Do not restore or overwrite plan.md: the change may be "
        "your user's work. Tell your user that plan.md changed outside the coordinator; the "
        "read stays denied until the change is committed through the coordinator. This denial "
        "is structural (v0.2 strict mode); retrying the same operation will produce the same "
        "denial."
    )


def _write_in_flight_deny(version: int) -> str:
    return (
        "Stale read denied: another agent is writing plan.md and has not committed it yet, "
        f"so plan.md on disk does not match v{version}, the last version committed through "
        "the coordinator. Wait for that write to be committed, then Read plan.md again with "
        "the Read tool."
    )


def test_a_stale_reader_is_denied_once_and_its_next_read_is_admitted(plan_desk: _PlanDesk) -> None:
    """#514: the stale Read is denied, an Edit sent before reading again is
    denied too, the next Read is admitted fresh at the current version with no
    stale warning, and the Edit after it is admitted. Both denies say that the
    next Read returns the current version. Fails if the reader stays locked
    out, or if its Edit gets through before it reads again."""
    reader, writer = _stale_reader(plan_desk)

    denied = plan_desk.read(reader)
    assert _denied(denied) and _reason(denied) == _commit_deny(plan_desk, writer), denied
    refused = plan_desk.edit(reader)
    assert refused["ok"] is False and _reason(refused) == _commit_deny(plan_desk, writer), refused
    assert plan_desk.read(reader) == {"status": "fresh", "version": 2}
    assert plan_desk.edit(reader)["ok"] is True


@pytest.mark.parametrize("route", ["pre-read", "pre-edit", "pre-bash", "pre-grep"])
@pytest.mark.parametrize("event", ["commit", "grant-change"])
def test_every_strict_surface_tells_a_stale_copy_that_the_next_read_returns_the_current_version(
    plan_desk: _PlanDesk, route: str, event: str,
) -> None:
    """#514: the Read, Edit, Bash and Grep denies of a stale copy carry the
    same bytes, after a peer's commit and after a grant a peer took without
    committing. The sentence is true after a Bash or Grep deny too: their
    re-grant (#242) admits the next Read on the fresh arm."""
    reader, writer = str(uuid.uuid4()), str(uuid.uuid4())
    assert plan_desk.read(reader)["status"] == "fresh"
    if event == "commit":
        plan_desk.commit(writer, b"v2\n")
    else:
        assert plan_desk.edit(writer)["ok"] is True

    answer = {
        "pre-read": lambda: plan_desk.read(reader),
        "pre-edit": lambda: plan_desk.edit(reader),
        "pre-bash": lambda: plan_desk.client.post(
            "/hooks/pre-bash", {"session_id": reader, "command": "cat plan.md"})[1],
        "pre-grep": lambda: plan_desk.client.post(
            "/hooks/pre-grep", {"session_id": reader, "search_root": ""})[1],
    }[route]()

    expected = _commit_deny(plan_desk, writer) if event == "commit" else _grant_change_deny(1)
    assert _denied(answer) and _reason(answer) == expected, answer


def test_a_stale_session_whose_first_act_is_an_edit_reads_after_that_one_deny(
    plan_desk: _PlanDesk,
) -> None:
    """#514: the Edit's deny is the session's one deny, so its next Read is
    admitted. Fails if the strict pre-edit deny does not arm the recovery."""
    reader, _writer = _stale_reader(plan_desk)

    assert plan_desk.edit(reader)["ok"] is False
    assert plan_desk.read(reader) == {"status": "fresh", "version": 2}


@pytest.mark.parametrize("change", ["reverted", "deleted"])
def test_a_stale_reader_whose_disk_lost_the_recorded_bytes_stays_denied(
    plan_desk: _PlanDesk, change: str,
) -> None:
    """#514: after the deny, the file on disk is put back to v1 with no commit,
    or deleted, so the Read carries other bytes or no hash. It is denied and
    so is the Edit: admitting it would let the next Edit build on bytes the
    coordinator never recorded. The record stays armed, so once the recorded
    bytes are back the Read is admitted. Fails if a Read is admitted on bytes
    other than the recorded ones."""
    reader, _writer = _stale_reader(plan_desk)
    assert _denied(plan_desk.read(reader))
    if change == "reverted":
        plan_desk.file.write_bytes(b"v1\n")
    else:
        plan_desk.file.unlink()

    again = plan_desk.read(reader)
    assert _denied(again) and _reason(again) == _changed_outside_deny(2), again
    assert plan_desk.edit(reader)["ok"] is False
    plan_desk.file.write_bytes(b"v2\n")
    assert plan_desk.read(reader) == {"status": "fresh", "version": 2}


def test_a_stale_reader_behind_an_uncommitted_write_stays_denied(plan_desk: _PlanDesk) -> None:
    """#514: another session took the file and its bytes are on disk, not yet
    committed. The stale reader's Read hashes those bytes and is denied.
    Fails if a Read of uncommitted bytes is admitted."""
    reader, _writer = _stale_reader(plan_desk)
    assert _denied(plan_desk.read(reader))
    peer = str(uuid.uuid4())
    assert plan_desk.edit(peer)["ok"] is True
    plan_desk.file.write_bytes(b"v2\nthe peer's uncommitted line\n")

    again = plan_desk.read(reader)
    assert _denied(again) and _reason(again) == _write_in_flight_deny(2), again


def test_a_stale_readers_first_read_of_other_bytes_still_arms_its_recovery(
    plan_desk: _PlanDesk,
) -> None:
    """#514: the stale reader's first Read already carries bytes that differ
    from the record. It is denied, and that deny counts as the one deny: once
    the recorded bytes are back, the next Read is admitted. Fails if only a
    deny on matching bytes arms the recovery."""
    reader, _writer = _stale_reader(plan_desk)
    plan_desk.file.write_bytes(b"v2\nchanged outside the coordinator\n")
    first = plan_desk.read(reader)
    assert _denied(first) and _reason(first) == _changed_outside_deny(2), first

    plan_desk.file.write_bytes(b"v2\n")
    assert plan_desk.read(reader) == {"status": "fresh", "version": 2}


def test_the_admitted_read_uses_up_the_recovery(plan_desk: _PlanDesk) -> None:
    """#514: the Read admitted after the deny uses the recovery up, so the
    reader's first Read after the writer's next commit is denied again.
    Fails if one deny buys more than one admitted Read."""
    reader, writer = _stale_reader(plan_desk)
    assert _denied(plan_desk.read(reader))
    assert plan_desk.read(reader) == {"status": "fresh", "version": 2}

    plan_desk.commit(writer, b"v3\n")
    assert _denied(plan_desk.read(reader))


def test_a_commit_between_the_deny_and_the_read_costs_no_second_deny(plan_desk: _PlanDesk) -> None:
    """#514: the writer commits again after the reader's deny. The reader's
    Read is admitted at the newer version, which is what the deny said the
    next Read returns. Fails if the recovery is tied to the denied version."""
    reader, writer = _stale_reader(plan_desk)
    assert _denied(plan_desk.read(reader))
    plan_desk.commit(writer, b"v3\n")

    assert plan_desk.read(reader) == {"status": "fresh", "version": 3}


def test_a_recovery_a_shell_read_left_unused_is_used_up_by_the_next_read(
    plan_desk: _PlanDesk,
) -> None:
    """#514: after its Read is denied, the reader's ``cat`` is denied and
    re-grants the row (#242), so its next Read is admitted on the fresh arm.
    That Read uses up the recovery, so the reader's first Read after the next
    commit is denied again. Fails if a leftover recovery skips the deny of a
    later stale copy."""
    reader, writer = _stale_reader(plan_desk)
    assert _denied(plan_desk.read(reader))
    status, shell = plan_desk.client.post(
        "/hooks/pre-bash", {"session_id": reader, "command": "cat plan.md"})
    assert status == 200 and shell["hookSpecificOutput"]["permissionDecision"] == "deny", shell
    assert plan_desk.read(reader) == {"status": "fresh", "version": 2}

    plan_desk.commit(writer, b"v3\n")
    assert _denied(plan_desk.read(reader))


def test_a_recovery_an_admitted_edit_left_unused_is_used_up_by_that_edit(
    plan_desk: _PlanDesk,
) -> None:
    """#514: a subagent's stale Read is denied, which arms its recovery, and
    its stop reports it ended, which forgets its rows (#525) but not the
    recovery. Its first act after that is an Edit, admitted because it has no
    row to refuse, and it commits. That admitted Edit uses up the recovery:
    after another session's commit the subagent's first Read is denied again.
    Fails if an admitted edit leaves the recovery armed."""
    parent, _writer = _ended_subagent_with_a_recovery(plan_desk)
    plan_desk.commit(parent, b"v3\n", **_HELPER)

    plan_desk.commit(str(uuid.uuid4()), b"v4\n")
    assert _denied(plan_desk.read(parent, **_HELPER))


_SHELL_READS: dict[str, tuple[str, dict]] = {
    "pre-bash": ("/hooks/pre-bash", {"command": "cat plan.md"}),
    "pre-grep": ("/hooks/pre-grep", {"search_root": ""}),
}


@pytest.mark.parametrize("route", sorted(_SHELL_READS))
def test_a_shell_only_recovery_uses_up_the_recovery(plan_desk: _PlanDesk, route: str) -> None:
    """#514: after its Read is denied, the reader recovers through the shell
    alone: its ``cat`` (or Grep) is denied and re-grants the row (#242), and
    the retry runs, with no Read between. That shell read uses up the
    recovery, so after the writer's next commit the reader's first Read is
    denied and only the Read after it is admitted. Fails if a recovery left
    armed by a shell-only recovery admits the Read of a later stale copy with
    no deny."""
    reader, writer = _stale_reader(plan_desk)
    assert _denied(plan_desk.read(reader))
    route_path, fields = _SHELL_READS[route]
    shell = [plan_desk.client.post(route_path, {"session_id": reader, **fields}) for _ in range(2)]
    assert [status for status, _ in shell] == [200, 200], shell
    assert _denied(shell[0][1]) and shell[1][1]["status"] == "fresh", shell

    plan_desk.commit(writer, b"v3\n")
    assert _denied(plan_desk.read(reader))
    assert plan_desk.read(reader) == {"status": "fresh", "version": 3}


def test_a_shell_read_of_a_held_file_uses_up_the_recovery(plan_desk: _PlanDesk) -> None:
    """#514: the reader's ``cat`` is denied and re-grants the row (#242) with
    no observation, so its Edit is denied as stale and arms the recovery
    while the row is held. The retried ``cat`` then runs on the held grant
    and reads the current bytes, which uses the recovery up: after the
    writer's next commit the reader's first Read is denied and only the Read
    after it is admitted. Fails if a running shell read of a held file
    leaves the recovery armed."""
    reader, writer = _stale_reader(plan_desk)
    cat = {"session_id": reader, "command": "cat plan.md"}
    status, denied = plan_desk.client.post("/hooks/pre-bash", cat)
    assert status == 200 and _denied(denied), denied
    assert plan_desk.edit(reader)["ok"] is False
    status, ran = plan_desk.client.post("/hooks/pre-bash", cat)
    assert status == 200 and ran["status"] == "fresh", ran

    plan_desk.commit(writer, b"v3\n")
    assert _denied(plan_desk.read(reader))
    assert plan_desk.read(reader) == {"status": "fresh", "version": 3}


def test_a_never_read_sessions_deny_arms_no_recovery(plan_desk: _PlanDesk) -> None:
    """#514: a session that never read plan.md has no row to recover, so its
    deny arms nothing. Once the recorded bytes are back on disk its Read is
    admitted as a first read, and after a peer's next commit its first Read
    is denied. Fails if the never-read deny leaves a recovery behind that
    skips the deny of that later stale copy."""
    seeded = plan_desk.read(str(uuid.uuid4()))
    assert seeded["status"] == "fresh", seeded
    newcomer = str(uuid.uuid4())
    plan_desk.file.write_bytes(b"v1\nnot committed\n")
    assert _denied(plan_desk.read(newcomer))
    plan_desk.file.write_bytes(b"v1\n")
    assert not _denied(plan_desk.read(newcomer))

    plan_desk.commit(str(uuid.uuid4()), b"v2\n")
    assert _denied(plan_desk.read(newcomer))


def test_a_parent_whose_subagent_committed_reads_after_one_deny(plan_desk: _PlanDesk) -> None:
    """#514: the parent read plan.md, then its own subagent edited, committed
    and stopped. The parent's row is stale like any reader's: one deny, then
    its next Read is admitted."""
    parent = str(uuid.uuid4())
    assert plan_desk.read(parent)["status"] == "fresh"
    plan_desk.commit(parent, b"v2\n", agent_id="helper")
    plan_desk.stop(parent, agent_id="helper")

    assert _denied(plan_desk.read(parent))
    assert plan_desk.read(parent) == {"status": "fresh", "version": 2}


def test_a_reader_whose_grant_a_peer_took_and_let_go_reads_after_one_deny(
    plan_desk: _PlanDesk,
) -> None:
    """#514: a peer took the file and stopped without committing, so the
    version did not move. The reader is denied once and its next Read is
    admitted at the same version."""
    reader, peer = str(uuid.uuid4()), str(uuid.uuid4())
    assert plan_desk.read(reader)["status"] == "fresh"
    assert plan_desk.edit(peer)["ok"] is True
    plan_desk.stop(peer)

    denied = plan_desk.read(reader)
    assert _denied(denied) and _reason(denied) == _grant_change_deny(1), denied
    assert plan_desk.read(reader) == {"status": "fresh", "version": 1}


@pytest.mark.parametrize("write_in_flight", [False, True])
def test_a_session_that_never_read_a_file_whose_disk_differs_names_no_writer(
    plan_desk: _PlanDesk, write_in_flight: bool,
) -> None:
    """#514: a session that never read plan.md hashes bytes other than the
    recorded ones. It has no row to recover, so its denies stay in place, and
    its text no longer names "agent <unknown>" for a write nobody committed:
    it names the change made outside the coordinator, or the write in flight
    when another session holds an uncommitted write."""
    seeded = plan_desk.read(str(uuid.uuid4()))
    assert seeded["status"] == "fresh", seeded
    if write_in_flight:
        assert plan_desk.edit(str(uuid.uuid4()))["ok"] is True
    plan_desk.file.write_bytes(b"v1\nnot committed\n")
    newcomer = str(uuid.uuid4())

    expected = _write_in_flight_deny(1) if write_in_flight else _changed_outside_deny(1)
    for _ in range(2):
        answer = plan_desk.read(newcomer)
        assert _denied(answer) and _reason(answer) == expected, answer


def test_a_never_read_deny_on_a_record_with_no_content_claim_promises_no_read(
    plan_desk: _PlanDesk,
) -> None:
    """#514: the record of plan.md claims no content (the all-f placeholder a
    legacy row or the strict-mode demo's seeding leaves), so a session that
    never read the file is denied whatever bytes it reads. Its deny arms
    nothing and its next Read is denied the same way, so the text names the
    change made outside the coordinator instead of saying that the next Read
    returns the current version, as the Node coordinator answers. Fails if a
    never-read deny takes the commit text because the record claims no
    content."""
    seeded = plan_desk.read(str(uuid.uuid4()))
    assert seeded["status"] == "fresh", seeded
    registry = plan_desk.coordinator.registry
    artifact_id = registry.lookup_artifact_id_by_name("plan.md")
    # Written to the registry directly: no route records the placeholder here.
    registry.set_artifact_and_content(
        artifact_id,
        dataclasses.replace(registry.get_artifact(artifact_id), content_hash="f" * 64),
        "",
    )
    newcomer = str(uuid.uuid4())

    for _ in range(2):
        answer = plan_desk.read(newcomer)
        assert _denied(answer) and _reason(answer) == _changed_outside_deny(1), answer


def test_a_held_file_refusal_followed_by_the_holders_commit_costs_one_deny(
    plan_desk: _PlanDesk,
) -> None:
    """#514, with the held-file refusal on: the reader read plan.md while the
    holder held it, its opted-in edit was refused, and the holder committed
    and stopped. The reader is denied once and its next Read is admitted."""
    holder, reader = _claimed(plan_desk.client), _claimed(plan_desk.client)
    assert plan_desk.edit(holder)["ok"] is True
    assert plan_desk.read(reader)["status"] in ("fresh", "stale")
    refused = plan_desk.edit(reader, if_unheld=True)
    assert refused["reason"] == "other_holder", refused
    plan_desk.file.write_bytes(b"v2\n")
    committed = plan_desk.post(
        "/hooks/post-edit", holder, content_hash=_bytes_hash(b"v2\n"), success=True)
    assert committed["ok"] is True, committed
    status, _ = plan_desk.client.post(
        "/hooks/session-stop", {"session_id": holder.sid}, principal=holder.principal)
    assert status == 200

    assert _denied(plan_desk.read(reader))
    assert plan_desk.read(reader) == {"status": "fresh", "version": 2}


_NOT_A_HOOK_READ: dict[str, dict] = {
    "want_owner_generation": {"want_owner_generation": True},
    "verify_only": {"verify_only": True},
    "name_kind": {"name_kind": "file"},
    "want_registration": {"want_registration": True},
    "want_owner_generation-false": {"want_owner_generation": False},
    "verify_only-false": {"verify_only": False},
    "want_registration-false": {"want_registration": False},
}


@pytest.mark.parametrize("field", sorted(_NOT_A_HOOK_READ))
def test_a_pre_read_that_is_not_a_hook_read_keeps_its_deny_and_leaves_the_recovery_alone(
    plan_desk: _PlanDesk, field: str,
) -> None:
    """#514: a pre-read carrying any of these fields is a CoherentVolume read,
    an effect-fence check, a raw capture, a basis recording or the substrate,
    whose recovery is a new identity. Every such read of the stale file is
    denied: its denies arm nothing, so the hook Read after them is still
    denied; and once a hook Read's deny has armed the recovery, such a read
    neither takes it nor uses it up, so the hook Read after it is admitted.
    Fails if any one of the four fields is dropped from the rule, and, through
    the false-valued cases, if the rule reads a field's value rather than its
    presence."""
    marker = _NOT_A_HOOK_READ[field]
    reader, _writer = _stale_reader(plan_desk)

    assert _denied(plan_desk.read(reader, **marker))
    assert _denied(plan_desk.read(reader, **marker))
    assert _denied(plan_desk.read(reader))
    assert _denied(plan_desk.read(reader, **marker))
    assert plan_desk.read(reader) == {"status": "fresh", "version": 2}


def test_a_pre_read_with_a_false_name_kind_is_refused_and_leaves_the_recovery_alone(
    plan_desk: _PlanDesk,
) -> None:
    """#514: ``name_kind`` takes only ``"file"`` or ``"key"``, so a false one
    never reaches the hook-read rule: the pre-read is refused as a path error,
    before and after a hook Read's deny arms the recovery, and the hook Read
    after it is admitted, so the refusal neither took the recovery nor used it
    up."""
    reader, _writer = _stale_reader(plan_desk)
    body = {
        "session_id": reader, "path": "plan.md", "name_kind": False,
        "content_hash": _bytes_hash(plan_desk.file.read_bytes()),
    }
    refused = (400, {"error": "missing or empty path"})

    assert plan_desk.client.post("/hooks/pre-read", body) == refused
    assert _denied(plan_desk.read(reader))
    assert plan_desk.client.post("/hooks/pre-read", body) == refused
    assert plan_desk.read(reader) == {"status": "fresh", "version": 2}


def test_a_fence_check_after_a_deny_holds_and_leaves_the_recovery_alone(
    plan_desk: _PlanDesk,
) -> None:
    """#514: the effect fence's verification read, sent as CoherentVolume sends
    it, after the reader's deny: denied, and the fence still holds the pair
    the reader captured before the commit. The reader's next hook Read is
    then admitted, so the fence read did not use the recovery up."""
    reader, writer = str(uuid.uuid4()), str(uuid.uuid4())
    held = _bytes_hash(plan_desk.file.read_bytes())
    captured = plan_desk.read(reader, want_owner_generation=True)
    plan_desk.commit(writer, b"v2\n")
    assert _denied(plan_desk.read(reader))

    assert _denied(plan_desk.read(reader, want_owner_generation=True, verify_only=True))
    status, fence = plan_desk.client.post(_U4_ROUTE, _u4_body(
        reader, "plan.md", version=captured["version"],
        generation=captured["owner_generation"], content_hash=held))
    assert status == 200 and fence["verdict"] == "hold", fence
    assert plan_desk.read(reader) == {"status": "fresh", "version": 2}


def test_the_recovery_survives_the_end_of_a_turn(plan_desk: _PlanDesk) -> None:
    """#514: the reader is denied, its turn ends, and its first Read in the
    next turn is admitted. Fails if a Stop drops the recovery."""
    reader, _writer = _stale_reader(plan_desk)
    assert _denied(plan_desk.read(reader))
    plan_desk.stop(reader)

    assert plan_desk.read(reader) == {"status": "fresh", "version": 2}


_HELPER = {"agent_id": "helper"}


def _ended_subagent_with_a_recovery(desk: _PlanDesk) -> tuple[str, str]:
    """A subagent ``helper`` of the returned parent session whose stale Read
    was denied, arming its recovery, and whose stop then reported it ended,
    which forgets its rows (#525) but not the recovery; and the writer whose
    v2 commit made its copy stale."""
    parent, writer = str(uuid.uuid4()), str(uuid.uuid4())
    assert desk.read(parent, **_HELPER)["status"] == "fresh"
    desk.commit(writer, b"v2\n")
    assert _denied(desk.read(parent, **_HELPER))
    desk.stop(parent, ended=True, **_HELPER)
    return parent, writer


def test_a_read_admitted_on_the_stale_arm_uses_up_the_recovery(plan_desk: _PlanDesk) -> None:
    """#514: an ended subagent's recovery is still armed, and its next Read,
    of the recorded bytes, finds no row, so it is admitted with the
    stale-read warning and re-granted. That Read uses up the recovery: after
    the writer's next commit the subagent's first Read is denied and only
    the Read after it is admitted. Fails if the stale arm's re-grant leaves
    the recovery armed."""
    parent, writer = _ended_subagent_with_a_recovery(plan_desk)

    warned = plan_desk.read(parent, **_HELPER)
    assert warned["status"] == "stale" and not _denied(warned), warned
    plan_desk.commit(writer, b"v3\n")
    assert _denied(plan_desk.read(parent, **_HELPER))
    assert plan_desk.read(parent, **_HELPER) == {"status": "fresh", "version": 3}


@pytest.mark.parametrize("field", ["name_kind", "want_owner_generation"])
def test_a_stale_arm_read_that_is_not_a_hook_read_leaves_the_recovery_alone(
    plan_desk: _PlanDesk, field: str,
) -> None:
    """#514: as on the deny arm, a pre-read that is not a hook read does not
    use up a recovery when the stale arm admits it, as the Node coordinator
    answers: the ended subagent's recovery is still armed after such a read
    of the recorded bytes. Fails if the stale arm's take ignores whether the
    read is a hook read."""
    parent, _writer = _ended_subagent_with_a_recovery(plan_desk)

    warned = plan_desk.read(parent, **_HELPER, **_NOT_A_HOOK_READ[field])
    assert warned["status"] == "stale" and not _denied(warned), warned
    coordinator = plan_desk.coordinator
    agent_id = coordinator.register_session(parent, _HELPER["agent_id"])
    artifact_id = coordinator.registry.lookup_artifact_id_by_name("plan.md")
    assert coordinator.take_stale_read_recovery(agent_id, artifact_id) is True


def test_a_recovery_left_armed_admits_no_read_with_no_row(plan_desk: _PlanDesk) -> None:
    """#514: an ended subagent's recovery is still armed, and the record of
    plan.md then claims no content (the all-f placeholder a legacy row or the
    strict-mode demo's seeding leaves), so the subagent's Read, with no row,
    is denied as a session that never read the file is. The recovery admits
    only a Read of a stale row, so that Read is denied, on every retry, with
    the text a never-read session gets, as the Node coordinator answers.
    Fails if a recovery left armed admits a Read with no row."""
    parent, _writer = _ended_subagent_with_a_recovery(plan_desk)
    registry = plan_desk.coordinator.registry
    artifact_id = registry.lookup_artifact_id_by_name("plan.md")
    # Written to the registry directly: no route records the placeholder here.
    registry.set_artifact_and_content(
        artifact_id,
        dataclasses.replace(registry.get_artifact(artifact_id), content_hash="f" * 64),
        "",
    )

    for _ in range(2):
        answer = plan_desk.read(parent, **_HELPER)
        assert _denied(answer) and _reason(answer) == _changed_outside_deny(2), answer


def test_warn_mode_still_admits_a_stale_read_with_its_warning(
    coordinator, client: _Client,
) -> None:
    """#514 leaves warn mode alone: on a tracked file that is not strict, the
    stale Read is admitted with the stale-read warning, as before."""
    desk = _PlanDesk(coordinator, client)
    desk.file.write_bytes(b"v1\n")
    reader, _writer = _stale_reader(desk)

    answer = desk.read(reader)
    assert answer["status"] == "stale", answer
    assert answer["hookSpecificOutput"]["permissionDecision"] == "allow", answer


@pytest.mark.parametrize("trigger", ["reclaim_heartbeat", "reclaim_max_hold"])
def test_a_holder_the_sweep_reclaimed_reads_after_one_deny(
    plan_desk: _PlanDesk, trigger: str,
) -> None:
    """#514: the holder took plan.md and went quiet, or held it too long, and
    the sweep reclaimed its grant with no peer waiting. Its next turn gets one
    deny, its next Read is admitted, and its Edit after that too."""
    from ccs.adapters.claude_code.lifecycle import LifecycleConfig, _sweep_stable_grants

    holder = str(uuid.uuid4())
    assert plan_desk.read(holder)["status"] == "fresh"
    assert plan_desk.edit(holder)["ok"] is True
    if trigger == "reclaim_heartbeat":
        config = LifecycleConfig(grant_heartbeat_timeout_sec=1, grant_max_hold_sec=999_999_999)
        now_tick = int(time.time()) + 999_999
    else:
        config = LifecycleConfig(grant_heartbeat_timeout_sec=999_999, grant_max_hold_sec=1)
        now_tick = int(time.time()) + 10
    assert _sweep_stable_grants(plan_desk.coordinator, config, now_tick) == 1

    assert _denied(plan_desk.read(holder))
    admitted = plan_desk.read(holder)
    assert (admitted["status"], admitted["version"], _denied(admitted)) == ("fresh", 1, False), admitted
    # The reclaim's notice rides the admitted Read, and tells the session to
    # read the file before editing it rather than to re-fetch and retry.
    notice = admitted["hookSpecificOutput"]["additionalContext"]
    assert "plan.md \u2014 reclaimed by the coordinator sweep" in notice, notice
    assert (
        "is NOT reflected in the coordinator's version. "
        "Read it again with the Read tool before you edit it." in notice
    ), notice
    assert "Re-fetch via pre-read" not in notice, notice
    assert plan_desk.edit(holder)["ok"] is True


def test_a_holder_reclaimed_after_its_own_commit_reads_after_one_deny(
    plan_desk: _PlanDesk,
) -> None:
    """#514: the holder committed v2 and kept the grant past the hold limit,
    so the sweep reclaimed it. One deny, then its Read is admitted at v2."""
    from ccs.adapters.claude_code.lifecycle import LifecycleConfig, _sweep_stable_grants

    holder = str(uuid.uuid4())
    assert plan_desk.read(holder)["status"] == "fresh"
    plan_desk.commit(holder, b"v2\n")
    config = LifecycleConfig(grant_heartbeat_timeout_sec=999_999, grant_max_hold_sec=1)
    assert _sweep_stable_grants(plan_desk.coordinator, config, int(time.time()) + 10) == 1

    assert _denied(plan_desk.read(holder))
    admitted = plan_desk.read(holder)
    assert (admitted["status"], admitted["version"], _denied(admitted)) == ("fresh", 2, False), admitted


def test_a_restart_after_the_deny_costs_one_more_deny(tmp_path: Path) -> None:
    """#514: the recovery lives in the coordinator's memory. The reader is
    denied, the coordinator stops and a new one starts on the same workspace:
    the reader's next Read is denied once more, and the Read after it is
    admitted. Fails if the restarted coordinator admits the first Read, or
    never admits one."""
    (tmp_path / ".coherence").mkdir()
    (tmp_path / ".coherence" / "strict_mode.yaml").write_text("- plan.md\n")
    (tmp_path / "plan.md").write_text("v1\n")

    def desk_on(server: CoordinatorHTTPServer) -> _PlanDesk:
        secret = load_secret(server.coordinator_root)
        assert secret is not None
        return _PlanDesk(server, _Client("127.0.0.1", server.port, secret))

    first = _restart_on(tmp_path, "before-the-restart")
    try:
        reader, _writer = _stale_reader(desk_on(first))
        assert _denied(desk_on(first).read(reader))
    finally:
        first.shutdown()
    second = _restart_on(tmp_path, "after-the-restart")
    try:
        assert _denied(desk_on(second).read(reader))
        assert desk_on(second).read(reader) == {"status": "fresh", "version": 2}
    finally:
        second.shutdown()


def test_a_caller_naming_a_bound_peer_without_its_principal_can_heal_its_stale_view(
    plan_desk: _PlanDesk,
) -> None:
    """Accepted behaviour since #514, pinned so the posture table cannot
    understate it. Pre-read accepts a request without its caller principal,
    so a caller naming a bound peer can send the peer's one deny, of any
    bytes, and then the Read of the recorded bytes that heals the peer's
    stale view, after which the peer's next edit is admitted whatever copy it
    was built from. A denied Bash or Grep command already re-grants the same
    way (#242). The table's harm text for the route says so, and no longer
    claims strict mode never re-grants."""
    from ccs.adapters.claude_code.coordinator_server import _CALLER_PRINCIPAL_POSTURE

    peer = _claimed(plan_desk.client)
    assert plan_desk.read(peer)["status"] == "fresh"
    plan_desk.commit(str(uuid.uuid4()), b"v2\n")

    assert _denied(plan_desk.read(peer.sid, content_hash=_bytes_hash(b"not the recorded bytes\n")))
    assert plan_desk.read(peer.sid) == {"status": "fresh", "version": 2}
    assert plan_desk.edit(peer)["ok"] is True

    harm = _CALLER_PRINCIPAL_POSTURE[("POST", "/hooks/pre-read")].harm
    assert "never re-grants" not in harm, harm
    assert (
        "heals the peer's stale view with at most two pre-reads: the first, of "
        "any bytes, arms the recovery unless the peer's own stale deny already "
        "did, and the second carries the hash of the recorded bytes, or any "
        "bytes when the record holds no content claim"
    ) in harm, harm
