# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Cross-agent coherence over a substrate binding (Unit 5).

These drive the coordinator-mediated layer with a REAL coordinator subprocess
(spawned via the shipped lifecycle, torn down in ``finally``) and a FAKE
in-memory substrate, so the coordinator-mediated behaviour — pull invalidation,
the divergence taxonomy, the never-ship-a-store commit path — is exercised
without a real Postgres or S3.

The fake models the shared substrate state (one row / one object) in a store
shared by every agent's binding view, mirroring reality: distinct agents, one
underlying artifact. It can script an ``UNKNOWN`` write (landed or not) so the
reconciliation dispatch is reachable, and it reconciles by the same
token-identity logic both real bindings use.
"""

from __future__ import annotations

import contextlib
import dataclasses
import errno
import hashlib
import http.server
import logging
import os
import socket
import subprocess
import sys
import threading
import traceback
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import NoReturn

import pytest

import ccs.adapters.substrate as substrate_module
from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer
from ccs.adapters.claude_code.fs_profile import FoldProfileResult
from ccs.adapters.claude_code.lifecycle import LifecycleConfig, stop_coordinator
from ccs.adapters.coherent_row import CoherentRow
from ccs.adapters.substrate import (
    CasConflict,
    CasUnknown,
    CasWriteResult,
    CasWritten,
    CoordinatedSubstrate,
    CoordinatorConflict,
    CoordinatorWin,
    ReconcileDecision,
    ReconcileVerdict,
    SubstrateCoordinatorSession,
)
from ccs.cli._coherence_client import CoordinatorUnavailable
from ccs.cli._coherence_client import get as coordinator_get
from ccs.core.exceptions import (
    BIND_CAUSE_BACKEND_MISMATCH,
    COMMIT_UNCONFIRMED_REASON,
    VERSION_MISMATCH_REASON,
    BackendBindRefused,
    CasVersionConflict,
    CoherenceDirRefused,
    CoherenceError,
    CommitUnconfirmed,
    CoordinatorFailed,
    CoordinatorUnreachable,
    PolicyFileRefused,
    StaleView,
    ViewWedged,
)
from ccs.core.substrate import CapabilityDescriptor, Tier
from ccs.testing.substrate_conformance import ConformanceSubstrate, InMemoryBinding
from tests.adapters.test_coherent_row import _FakeConnection
from tests.coherence_link_helpers import plant_link
from tests.coordinator_helpers import recorded_version, serve_in_process
from tests.loopback_helpers import refused_endpoint, refusing_port
from tests.pid_lock_helpers import write_coordinator_pid_file
from tests.test_coherence_client_tls import (
    _make_handler_class,
    _mint_bundle,
    _start_tls_server,
    requires_openssl,
)

REF = "workspace/shared.bin"


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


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


# --- fake substrate ---------------------------------------------------------


class _FakeStore:
    """The shared substrate state (one row / one object), shared by all views."""

    def __init__(self) -> None:
        self._data: dict[str, tuple[bytes, str]] = {}
        self._counter = 0

    def _mint(self) -> str:
        self._counter += 1
        return f"tok-{self._counter}"

    def seed(self, ref: str, data: bytes) -> str:
        token = self._mint()
        self._data[ref] = (data, token)
        return token

    def get(self, ref: str) -> tuple[bytes, str] | None:
        return self._data.get(ref)

    def set(self, ref: str, data: bytes) -> str:
        return self.seed(ref, data)

    def delete(self, ref: str) -> None:
        self._data.pop(ref, None)


def _descriptor(arm: str) -> CapabilityDescriptor:
    return CapabilityDescriptor(
        tier=Tier.NATIVE_CAS,
        version_source="fake row-version" if arm == "row" else "fake object ETag",
        least_privilege="fake",
        consistency_note="fake single-primary",
    )


class _FakeSubstrate:
    """A per-agent binding view over the shared store, implementing the
    reconciling-substrate surface with realistic token-identity logic."""

    def __init__(self, store: _FakeStore, arm: str = "object") -> None:
        self._store = store
        self._arm = arm
        self._descriptor = _descriptor(arm)
        self.cas_calls: list[tuple[str, str, bytes]] = []
        # A QUEUE of scripted outcomes (not a single slot): a re-drive path issues
        # a second cas_write, so tests must script both legs independently.
        self._scripts: list[tuple[str, bool]] = []
        self._errors: list[Exception | None] = []
        # Runs inside reconcile_after_unknown (before the verdict) — a seam to
        # inject a byte-identical peer's coordinator bump mid-commit.
        self.reconcile_hook = None

    @property
    def descriptor(self) -> CapabilityDescriptor:
        return self._descriptor

    def script_unknown(self, *, landed: bool, error: Exception | None = None) -> None:
        """Enqueue: the next scripted ``cas_write`` returns ``CasUnknown`` with
        the store's ``error``; ``landed`` applies the write to the store."""
        self._scripts.append(("unknown", landed))
        self._errors.append(error)

    def script_conflict(self) -> None:
        """Enqueue: the next scripted ``cas_write`` returns ``CasConflict`` (no
        write landed)."""
        self._scripts.append(("conflict", False))

    def script_ghost_conflict(self) -> None:
        """Enqueue: the next scripted ``cas_write`` applies the write (my bytes
        land under a fresh token — an in-flight ghost) THEN returns ``CasConflict``,
        so the re-drive sees a moved token carrying its own intended bytes."""
        self._scripts.append(("ghost", True))

    def read(self, artifact_ref: str) -> tuple[bytes, str]:
        entry = self._store.get(artifact_ref)
        if entry is None:
            raise KeyError(artifact_ref)
        return entry

    def cas_write(
        self, artifact_ref: str, *, expected_token: str, new_bytes: bytes
    ) -> CasWriteResult:
        self.cas_calls.append((artifact_ref, expected_token, bytes(new_bytes)))
        if self._scripts:
            kind, landed = self._scripts.pop(0)
            if kind == "unknown":
                if landed:
                    self._store.set(artifact_ref, bytes(new_bytes))
                return CasUnknown(error=self._errors.pop(0))
            if kind == "ghost":
                # The in-flight ghost landed my bytes under a fresh token, then the
                # (late) response is a conflict — the re-drive must detect the ghost.
                self._store.set(artifact_ref, bytes(new_bytes))
                return CasConflict()
            return CasConflict()
        entry = self._store.get(artifact_ref)
        if entry is None or entry[1] != expected_token:
            return CasConflict()
        return CasWritten(token=self._store.set(artifact_ref, bytes(new_bytes)))

    def reconcile_after_unknown(
        self, artifact_ref: str, *, expected_token: str, intended_hash: str
    ) -> ReconcileDecision:
        if self.reconcile_hook is not None:
            self.reconcile_hook()
        entry = self._store.get(artifact_ref)
        if entry is None:
            return ReconcileDecision(ReconcileVerdict.HOLD, None, None)
        observed_bytes, observed_token = entry
        if observed_token == expected_token:
            return ReconcileDecision(ReconcileVerdict.RE_DRIVE, observed_bytes, observed_token)
        if _sha256(observed_bytes) == intended_hash:
            return ReconcileDecision(ReconcileVerdict.CONVERGE, observed_bytes, observed_token)
        # The token moved and the bytes differ: object → CONFLICT, row → RE_DERIVE.
        verdict = ReconcileVerdict.CONFLICT if self._arm == "object" else ReconcileVerdict.RE_DERIVE
        return ReconcileDecision(verdict, observed_bytes, observed_token)


def _agent(
    store: _FakeStore, session: SubstrateCoordinatorSession, *, arm: str = "object"
) -> tuple[CoordinatedSubstrate, _FakeSubstrate]:
    fake = _FakeSubstrate(store, arm)
    return CoordinatedSubstrate(fake, session), fake


def _session(tmp_path: Path, fast_cfg: LifecycleConfig) -> SubstrateCoordinatorSession:
    return SubstrateCoordinatorSession(tmp_path, managed=("**",), config=fast_cfg)


# --- the store a joined coordinator serves from --------------------------------

_POSTGRES_URL = "postgresql://app:hunter2@db.invalid/ccs"


@contextlib.contextmanager
def _a_sqlite_coordinator(root: Path, cfg: LifecycleConfig) -> Iterator[None]:
    """A coordinator serving ``root`` from SQLite, started by a session whose
    environment selects nothing. Its ``/status`` names no ``registry_backend``."""
    starter = _session(root, cfg)
    try:
        assert "registry_backend" not in coordinator_get(starter._endpoint, "/status")
        yield
    finally:
        stop_coordinator(root)


def _status_answers(monkeypatch: pytest.MonkeyPatch, answer: Callable[[dict], object]) -> None:
    """The default ``/status`` tier answers ``answer(the real answer)``; every
    other GET is untouched."""
    real_get = substrate_module._coordinator_get

    def get(endpoint, path, **kwargs):  # noqa: ANN001, ANN003, ANN202
        doc = real_get(endpoint, path, **kwargs)
        return answer(doc) if path == "/status" else doc

    monkeypatch.setattr(substrate_module, "_coordinator_get", get)


def _recorded_claims(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """One session id per principal claim a session sends from now on."""
    claims: list[str] = []
    real_claim = substrate_module.claim_caller_principal

    def claim(endpoint, session_id, mint_nonce):  # noqa: ANN001, ANN202
        claims.append(session_id)
        return real_claim(endpoint, session_id, mint_nonce)

    monkeypatch.setattr(substrate_module, "claim_caller_principal", claim)
    return claims


def _assert_shows_no_url(err: BackendBindRefused) -> None:
    for text in (str(err), repr(err)):
        assert "hunter2" not in text and "db.invalid" not in text, text


def test_a_postgres_selected_session_refuses_to_join_a_coordinator_serving_from_sqlite(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``CCS_REGISTRY_URL`` set, and the coordinator already running for the
    workspace serves from SQLite: the session raises the refusal with cause
    ``backend_mismatch`` before it claims a principal, and shows no part of the
    URL. Prevents a Postgres-selected session writing through a SQLite store."""
    monkeypatch.delenv("CCS_REGISTRY_URL", raising=False)
    with _a_sqlite_coordinator(tmp_path, fast_cfg):
        monkeypatch.setenv("CCS_REGISTRY_URL", _POSTGRES_URL)
        claims = _recorded_claims(monkeypatch)
        with pytest.raises(BackendBindRefused) as raised:
            _session(tmp_path, fast_cfg)
        assert claims == []
    assert raised.value.cause == BIND_CAUSE_BACKEND_MISMATCH
    assert "serves this workspace from SQLite" in str(raised.value)
    _assert_shows_no_url(raised.value)


def test_a_postgres_selected_session_joins_a_coordinator_whose_status_names_postgres(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The control: the same join goes through once ``/status`` names Postgres."""
    monkeypatch.delenv("CCS_REGISTRY_URL", raising=False)
    with _a_sqlite_coordinator(tmp_path, fast_cfg):
        monkeypatch.setenv("CCS_REGISTRY_URL", _POSTGRES_URL)
        _status_answers(monkeypatch, lambda doc: {**doc, "registry_backend": "postgres"})
        claims = _recorded_claims(monkeypatch)
        session = _session(tmp_path, fast_cfg)
        assert claims == [session.session_id]


def _status_lost(doc: dict) -> object:
    raise CoordinatorUnavailable("scripted: no answer")


@pytest.mark.parametrize("answer", [_status_lost, lambda doc: [doc]], ids=["no_answer", "not_a_json_object"])
def test_a_postgres_selected_session_that_cannot_read_status_refuses_as_cannot_tell(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, answer: Callable[[dict], object]
) -> None:
    """A ``/status`` the session cannot read says nothing about the store, so a
    Postgres-selected session refuses, saying it cannot tell. Prevents an
    unreadable answer counting as a match."""
    monkeypatch.delenv("CCS_REGISTRY_URL", raising=False)
    with _a_sqlite_coordinator(tmp_path, fast_cfg):
        monkeypatch.setenv("CCS_REGISTRY_URL", _POSTGRES_URL)
        _status_answers(monkeypatch, answer)
        with pytest.raises(BackendBindRefused) as raised:
            _session(tmp_path, fast_cfg)
    assert raised.value.cause == BIND_CAUSE_BACKEND_MISMATCH
    assert "cannot tell which store the running coordinator serves from" in str(raised.value)
    _assert_shows_no_url(raised.value)


def test_a_session_with_no_url_reads_no_status_when_it_joins(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With nothing selected the join is as before: the session reads no
    ``/status`` at all."""
    monkeypatch.delenv("CCS_REGISTRY_URL", raising=False)
    with _a_sqlite_coordinator(tmp_path, fast_cfg):
        reads: list[str] = []
        _status_answers(monkeypatch, lambda doc: reads.append("status") or doc)
        _session(tmp_path, fast_cfg)
    assert reads == []


@pytest.mark.parametrize("name", ["tracked.yaml", "strict_mode.yaml"])
def test_a_session_refuses_a_policy_file_it_cannot_load_and_keeps_it(
    tmp_path: Path, fast_cfg: LifecycleConfig, name: str
) -> None:
    """#305: a session about to spawn the coordinator raises naming a policy file
    that loads as no entries, and its workspace, leaves it and the other file as
    they were, and starts no coordinator.

    Prevents the spawn deleting the user's entries. Refusing, not skipping the
    merge, because a session has no check after it attaches: a skipped merge would
    run it unenforced with no signal."""
    coherence_dir = tmp_path / ".coherence"
    coherence_dir.mkdir(mode=0o700)
    broken = coherence_dir / name
    broken.write_text("- docs/**\n- *.md\n")

    with pytest.raises(CoherenceError, match="is not valid YAML") as raised:
        SubstrateCoordinatorSession(tmp_path, managed=("data/**",), config=fast_cfg)

    assert str(raised.value).startswith(f"{tmp_path.resolve()}: .coherence/{name} is not valid YAML")
    assert broken.read_text() == "- docs/**\n- *.md\n"
    assert [path.name for path in coherence_dir.glob("*.yaml")] == [name]
    assert not (coherence_dir / "server.pid").exists()


def _session_policy_refusal(root: Path, cfg: LifecycleConfig) -> PolicyFileRefused:
    """What a session over ``root`` raises for its policy files; a session that
    attaches instead stops the coordinator it started before the test fails."""
    try:
        with pytest.raises(PolicyFileRefused) as raised:
            SubstrateCoordinatorSession(root, managed=("data/**",), config=cfg)
    finally:
        stop_coordinator(root)
    return raised.value


def test_a_session_raises_a_policy_file_it_cannot_load_as_the_typed_refusal(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """#499: the #305 refusal is a ``PolicyFileRefused`` naming the file, so a
    caller tells it apart by type. Prevents it reaching the caller as the plain
    ``CoherenceError`` every other start failure raises, or as a
    ``CoordinatorUnreachable`` a retry loop would wait on."""
    tracked = tmp_path / ".coherence" / "tracked.yaml"
    tracked.parent.mkdir(mode=0o700)
    tracked.write_text("- docs/**\n- *.md\n")

    refusal = _session_policy_refusal(tmp_path, fast_cfg)

    assert (refusal.reason, refusal.kind, refusal.path) == (
        "policy_file_refused", "policy_file_unloadable", str(tmp_path.resolve() / ".coherence" / "tracked.yaml"),
    )
    assert not isinstance(refusal, CoordinatorUnreachable)


def test_a_session_whose_strict_policy_replace_fails_says_tracked_was_written(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """#499: replacing ``strict_mode.yaml`` fails after ``tracked.yaml`` was
    replaced. The session raises a ``PolicyFileRefused`` that says which file
    was written and which was not, and starts no coordinator. Prevents a raw
    ``OSError`` that ``except CoherenceError`` misses, and a split pair that
    nothing reports."""
    root = tmp_path.resolve()
    real_replace = os.replace

    def replace_fails_for_strict_mode(src: object, dst: object) -> None:
        if Path(dst).name == "strict_mode.yaml":
            raise OSError(errno.ENOSPC, "No space left on device")
        real_replace(src, dst)

    with monkeypatch.context() as patched:
        patched.setattr(os, "replace", replace_fails_for_strict_mode)
        refusal = _session_policy_refusal(tmp_path, fast_cfg)

    assert (refusal.kind, refusal.path) == ("policy_write_failed", str(root / ".coherence" / "strict_mode.yaml"))
    assert str(refusal) == (
        f"{root}: .coherence/strict_mode.yaml could not be written (ENOSPC); "
        ".coherence/tracked.yaml was written and .coherence/strict_mode.yaml was not."
    )
    assert (root / ".coherence" / "tracked.yaml").read_text() == "- data/**\n"
    assert not (root / ".coherence" / "strict_mode.yaml").exists()
    assert not (root / ".coherence" / "server.pid").exists()


def test_a_session_joining_a_running_coordinator_is_not_refused_over_a_policy_file(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """Only the spawner merges: a coordinator loads its policy once, so a file broken
    after that changes nothing for a session joining it. Prevents the #305 refusal
    reaching a sibling, or the sibling rewriting the file."""
    _session(tmp_path, fast_cfg)
    try:
        broken = tmp_path / ".coherence" / "tracked.yaml"
        broken.write_text("- docs/**\n- *.md\n")

        assert _session(tmp_path, fast_cfg).session_id

        assert broken.read_text() == "- docs/**\n- *.md\n"
    finally:
        stop_coordinator(tmp_path)


def test_a_session_over_an_exited_coordinators_pid_file_writes_its_policy(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """#503: a stranger on a dead coordinator's port is not a coordinator
    already running. A session has no check after it attaches, so it must
    write its strict policy and start its own coordinator."""
    stranger = socket.socket()
    stranger.bind(("127.0.0.1", 0))
    stranger.listen()
    child = subprocess.Popen([sys.executable, "-c", "pass"])
    child.wait(60)
    coherence = tmp_path / ".coherence"
    coherence.mkdir(mode=0o700)
    (coherence / "server.pid").write_text(f"{child.pid}\n{stranger.getsockname()[1]}\n")
    try:
        assert _session(tmp_path, fast_cfg).session_id
        assert "**" in (coherence / "tracked.yaml").read_text()
    finally:
        stranger.close()
        stop_coordinator(tmp_path)


def test_a_session_refuses_a_symlinked_pid_file_and_leaves_its_target_alone(
    tmp_path: Path, fast_cfg: LifecycleConfig, tmp_path_factory: pytest.TempPathFactory
) -> None:
    """#464 and #498 through a session, which reads the pid file before it starts
    anything. Prevents that path writing through the link: it raises the refusal no
    retry clears, fail-closed, and the file the link names keeps its bytes. The
    listing pins the order: the strict policy is written before the start, so a
    check inside the start alone leaves policy files behind."""
    target = tmp_path_factory.mktemp("outside") / "target"
    target.write_bytes(b"keep\n")
    coherence_dir = tmp_path / ".coherence"
    coherence_dir.mkdir(mode=0o700)
    (coherence_dir / "server.pid").symlink_to(target)

    with pytest.raises(CoherenceDirRefused):
        _session(tmp_path, fast_cfg)

    assert (coherence_dir / "server.pid").is_symlink()
    assert target.read_bytes() == b"keep\n"
    assert sorted(os.listdir(coherence_dir)) == ["server.pid"]


def _session_refusal(root: Path, cfg: LifecycleConfig) -> CoherenceDirRefused:
    """What a session over ``root`` raises; a session that attaches instead
    stops the coordinator it started before the test fails."""
    try:
        with pytest.raises(CoherenceDirRefused) as raised:
            _session(root, cfg)
    finally:
        stop_coordinator(root)
    return raised.value


@pytest.mark.parametrize("name", ["tracked.yaml", "notes.txt"])
def test_a_session_refuses_a_link_before_it_writes_its_strict_policy(
    tmp_path: Path, fast_cfg: LifecycleConfig, name: str
) -> None:
    """#498: a link in ``.coherence`` raises the typed refusal before the session
    writes its strict policy. Prevents the merge replacing a linked policy file
    with a regular one (the start then finds no link and runs), or leaving policy
    files behind a refused start. Not a ``CoordinatorUnreachable``, so a caller's
    retry loop does not catch it."""
    coherence_dir = tmp_path / ".coherence"
    target = plant_link(coherence_dir, name, "existing")
    # A list the merge accepts, so the old order replaces the link and starts.
    target.write_bytes(b'- "docs/**"\n')

    refusal = _session_refusal(tmp_path, fast_cfg)

    assert refusal.reason == "coherence_dir_refused"
    assert not isinstance(refusal, CoordinatorUnreachable)
    assert (refusal.kind, refusal.path) == ("coherence_link", str(tmp_path.resolve() / ".coherence" / name))
    assert "mount a directory" in str(refusal)
    assert (coherence_dir / name).is_symlink()
    assert target.read_bytes() == b'- "docs/**"\n'
    assert sorted(os.listdir(coherence_dir)) == [name]


def test_a_session_does_not_join_the_coordinator_a_linked_pid_file_names(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """#498: a workspace whose pid file and secret link to another workspace's
    raises the refusal, and the other workspace's coordinator sees nothing of it.
    Prevents a cloned link joining a coordinator that guards another tree, with
    a bearer that coordinator accepts."""
    peer = tmp_path / "peer"
    root = tmp_path / "ws"
    peer.mkdir()
    peer_session = _session(peer, fast_cfg)
    try:
        coherence_dir = root / ".coherence"
        coherence_dir.mkdir(mode=0o700, parents=True)
        for link_name in ("hook.secret", "server.pid"):
            (coherence_dir / link_name).symlink_to(peer / ".coherence" / link_name)
        claims, statuses = _peer_requests(peer_session)

        refusal = _session_refusal(root, fast_cfg)

        assert refusal.path == str(root.resolve() / ".coherence" / "hook.secret")
        # The one more /status is the read below.
        assert _peer_requests(peer_session) == (claims, statuses + 1)
    finally:
        stop_coordinator(peer)


def _peer_requests(session: SubstrateCoordinatorSession) -> tuple[int, int]:
    """How many principal claims and ``/status`` reads a peer's coordinator has
    answered, this read included. A session that joins it claims a principal at
    start, before any read or write, so neither its sessions nor its files show
    it."""
    counters = coordinator_get(session._endpoint, "/status")["endpoint_counters"]
    return counters["principal_claim_total"], counters["status_total"]


# --- spawn: the pre-spawn policy write creates .coherence/ at 0700 ----------


def test_spawn_creates_coherence_dir_at_0700_without_tighten_warning(
    tmp_path: Path, fast_cfg: LifecycleConfig, caplog: pytest.LogCaptureFixture
) -> None:
    """The strict-policy write creates ``.coherence/`` ahead of the lifecycle
    and must do so at the 0700 the lifecycle requires; otherwise every fresh
    workspace spawns with a "tightened existing .coherence directory" warning
    about a directory the session itself created a moment earlier. umask is
    pinned to 022 so a permissive default ``mkdir`` is observable."""
    prior_umask = os.umask(0o022)
    try:
        caplog.set_level(logging.WARNING, logger="ccs.adapters.claude_code.lifecycle")
        _session(tmp_path, fast_cfg)
        assert ((tmp_path / ".coherence").stat().st_mode & 0o777) == 0o700
        tightened = [
            r.getMessage()
            for r in caplog.records
            if "tightened existing .coherence directory" in r.getMessage()
        ]
        assert tightened == []
    finally:
        os.umask(prior_umask)
        stop_coordinator(tmp_path)


# --- happy: pull invalidation before act (LOAD-BEARING) ---------------------


def test_peer_commit_denies_next_act_before_write(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    store = _FakeStore()
    store.seed(REF, b"v1")
    sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa)
        b, _fake_b = _agent(store, sb)
        _a_bytes, a_tok = a.read(REF)
        _b_bytes, b_tok = b.read(REF)

        b.commit(REF, expected_token=b_tok, new_bytes=b"v2")  # B wins; A invalidated

        # A's NEXT binding-mediated act is DENIED as the uniform typed conflict,
        # BEFORE the substrate is touched — the case a bare CAS never surfaces.
        with pytest.raises(StaleView):
            a.commit(REF, expected_token=a_tok, new_bytes=b"v2-from-A")
        assert fake_a.cas_calls == []  # deny-before-act: no substrate write attempted
    finally:
        stop_coordinator(tmp_path)


def test_read_rejects_unknown_on_stale_value(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    # A typo'd on_stale must fail closed (ValueError) rather than silently falling
    # through to the permissive 'allow' path — validated before the substrate is
    # even touched.
    store = _FakeStore()
    store.seed(REF, b"v1")
    sa = _session(tmp_path, fast_cfg)
    try:
        a, _fake_a = _agent(store, sa)
        with pytest.raises(ValueError):
            a.read(REF, on_stale="raize")
    finally:
        stop_coordinator(tmp_path)


def test_read_time_deny_surfaces_stale_view(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    store = _FakeStore()
    store.seed(REF, b"v1")
    sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
    try:
        a, _fa = _agent(store, sa)
        b, _fb = _agent(store, sb)
        a.read(REF)
        _b_bytes, b_tok = b.read(REF)
        b.commit(REF, expected_token=b_tok, new_bytes=b"v2")

        # on_stale='allow' (default) returns bytes; 'raise' surfaces StaleView.
        assert a.read(REF) == store.get(REF)
        with pytest.raises(StaleView):
            a.read(REF, on_stale="raise")
    finally:
        stop_coordinator(tmp_path)


def test_identity_stable_across_read_and_commit_fresh_after_reacquire(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _FakeStore()
    store.seed(REF, b"v1")
    seen: list[str] = []
    real_post = substrate_module._coordinator_post

    def spy(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
        if path in ("/hooks/pre-read", "/hooks/post-edit-cas"):
            seen.append(payload["session_id"])
        return real_post(endpoint, path, payload, **kwargs)

    monkeypatch.setattr(substrate_module, "_coordinator_post", spy)
    sa = _session(tmp_path, fast_cfg)
    try:
        a, _fa = _agent(store, sa)
        before = a.session_id
        _bytes, tok = a.read(REF)
        a.commit(REF, expected_token=tok, new_bytes=b"v2")
        # The pre-read AND the post-edit-cas resolve to the SAME identity.
        assert set(seen) == {before}

        a.reacquire(REF)
        assert a.session_id != before  # a fresh id is minted ONLY on reacquire
    finally:
        stop_coordinator(tmp_path)


# --- divergence 1: coordinator-leg UNKNOWN (late-land / degrade) -------------


def test_divergence1_coordinator_leg_unknown_no_re_drive(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _FakeStore()
    store.seed(REF, b"v1")
    real_post = substrate_module._coordinator_post

    def failing_commit(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
        if path == "/hooks/post-edit-cas":
            raise substrate_module.CoordinatorUnavailable("simulated commit timeout")
        return real_post(endpoint, path, payload, **kwargs)

    monkeypatch.setattr(substrate_module, "_coordinator_post", failing_commit)
    sa = _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa)
        _bytes, tok = a.read(REF)
        # Substrate write LANDS (WIN), but the coordinator bump times out.
        with pytest.raises(CommitUnconfirmed):
            a.commit(REF, expected_token=tok, new_bytes=b"v2")
        assert len(fake_a.cas_calls) == 1  # NEVER blind re-drive after a landed write
        assert store.get(REF)[0] == b"v2"  # the substrate write is durable
    finally:
        stop_coordinator(tmp_path)


# --- divergence 2: substrate UNKNOWN, per arm -------------------------------


def test_divergence2_converge_drives_bump_and_invalidates_peer(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """PG-arm / never-converge-wedge negative: a landed-unknown write CONVERGES
    and its coordinator bump STILL fires — the peer is invalidated (the bump is
    not stranded)."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa, arm="row")
        b, _fb = _agent(store, sb, arm="row")
        _ab, _atok = a.read(REF)
        _bb, b_tok = b.read(REF)

        fake_a.script_unknown(landed=True)  # A's write lands but the ack is lost
        result = a.commit(REF, expected_token=_atok, new_bytes=b"v2")

        assert result.converged is True
        assert result.summary == "converged"  # never "landed" — attribution disclaimed
        assert len(fake_a.cas_calls) == 1  # no re-drive of a landed write
        # The converge bump fired → the peer is invalidated (not stranded).
        with pytest.raises(StaleView):
            b.commit(REF, expected_token=b_tok, new_bytes=b"vB")
    finally:
        stop_coordinator(tmp_path)


def test_divergence2_re_drive_under_held_token(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """S3-arm: an UNKNOWN write that did NOT land (token unmoved) is re-driven
    ONCE under the held token, then lands and bumps."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    sa = _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa, arm="object")
        _ab, a_tok = a.read(REF)

        fake_a.script_unknown(landed=False)  # not landed → token unmoved → RE_DRIVE
        result = a.commit(REF, expected_token=a_tok, new_bytes=b"v2")

        assert result.converged is False  # a clean re-drive win, not a converge
        assert len(fake_a.cas_calls) == 2  # initial (unknown) + one re-drive
        assert store.get(REF)[0] == b"v2"
    finally:
        stop_coordinator(tmp_path)


def test_divergence2_converge_complete_on_byte_identical_peer(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """S3-arm: a landed-unknown write whose bump loses to a byte-IDENTICAL peer
    completes as converged (coordinator already holds the intended hash) — NO
    re-drive, NO second bump."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa, arm="object")
        b, _fb = _agent(store, sb, arm="object")
        _ab, a_tok = a.read(REF)
        _bb, _b_tok = b.read(REF)  # B is SHARED@v1 so it can bump the coordinator

        intended = _sha256(b"v2")

        def peer_bumps_first() -> None:
            # A byte-identical peer carries b"v2" to the coordinator first.
            sb.commit_cas(REF, expected_version=1, content_hash=intended)

        fake_a.script_unknown(landed=True)  # A's substrate write landed (b"v2")
        fake_a.reconcile_hook = peer_bumps_first
        result = a.commit(REF, expected_token=a_tok, new_bytes=b"v2")

        assert result.converged is True
        assert len(fake_a.cas_calls) == 1  # no re-drive, no second substrate write
    finally:
        stop_coordinator(tmp_path)


def test_divergence2_conflict_on_different_bytes(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """S3-arm: an UNKNOWN write where the token moved to DIFFERENT bytes. The
    write may never have landed, or a peer may have replaced it, and nothing
    here can tell which: ``CommitUnconfirmed``, never re-driven and never a
    conflict that says no write landed."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    sa = _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa, arm="object")
        _ab, a_tok = a.read(REF)

        fake_a.script_unknown(landed=False)
        store.set(REF, b"foreign")  # a foreign writer moved the substrate

        with pytest.raises(CommitUnconfirmed) as raised:
            a.commit(REF, expected_token=a_tok, new_bytes=b"v2")
        assert str(raised.value) == _NOT_CONFIRMED.format(ref=REF, why=_NOT_FOUND)
        assert len(fake_a.cas_calls) == 1  # never re-driven
    finally:
        stop_coordinator(tmp_path)


# --- never-ship-a-store on the wire -----------------------------------------


def test_commit_wire_payload_carries_hash_not_content(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _FakeStore()
    store.seed(REF, b"v1")
    captured: list[dict] = []
    real_post = substrate_module._coordinator_post

    def spy(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
        if path == "/hooks/post-edit-cas":
            captured.append(dict(payload))
        return real_post(endpoint, path, payload, **kwargs)

    monkeypatch.setattr(substrate_module, "_coordinator_post", spy)
    sa = _session(tmp_path, fast_cfg)
    try:
        a, _fa = _agent(store, sa)
        _bytes, tok = a.read(REF)
        a.commit(REF, expected_token=tok, new_bytes=b"v2")

        assert captured, "the commit must POST /hooks/post-edit-cas"
        for payload in captured:
            assert payload["content_hash"] == _sha256(b"v2")
            assert "content" not in payload  # bytes are NEVER sent
    finally:
        stop_coordinator(tmp_path)


# --- a substrate's names are keys, not workspace files ----------------------

#: A workspace disk that folds case, forced whatever disk the test runs on:
#: what is under test is how the substrate's names are keyed, not the disk.
_CASELESS = FoldProfileResult(profile="caseless", status="classified")
#: Two names a case-folding disk would take for one file.
_CASE_PAIR = ("ws-42", "WS-42")


def test_a_sessions_read_and_commit_send_their_name_as_a_key(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A substrate names a row or an object, never a workspace file, so both of
    its requests say so: the coordinator then keeps the name exactly as sent,
    neither tidied nor folded by what its workspace disk folds."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    sent: list[tuple[str, object]] = []
    real_post = substrate_module._coordinator_post

    def spy(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
        if path in ("/hooks/pre-read", "/hooks/post-edit-cas"):
            sent.append((path, payload.get("name_kind")))
        return real_post(endpoint, path, payload, **kwargs)

    monkeypatch.setattr(substrate_module, "_coordinator_post", spy)
    sa = _session(tmp_path, fast_cfg)
    try:
        a, _fa = _agent(store, sa)
        _bytes, token = a.read(REF)
        a.commit(REF, expected_token=token, new_bytes=b"v2")

        assert {route for route, _kind in sent} == {"/hooks/pre-read", "/hooks/post-edit-cas"}
        assert all(kind == "key" for _route, kind in sent), sent
    finally:
        stop_coordinator(tmp_path)


def _commit_each_of_the_pair(store: _FakeStore, root: Path, cfg: LifecycleConfig) -> None:
    """Session A reads and commits ``ws-42`` while session B holds a read of
    ``WS-42``, then B commits ``WS-42``. Were the two one row, A's commit
    would invalidate B's read and B's commit would be refused as stale. Each
    commit changes the bytes it read, so none is a no-op."""
    a, _fa = _agent(store, _session(root, cfg))
    b, _fb = _agent(store, _session(root, cfg))
    a_bytes, a_token = a.read("ws-42")
    b_bytes, b_token = b.read("WS-42")
    a.commit("ws-42", expected_token=a_token, new_bytes=a_bytes + b"+lower")
    b.commit("WS-42", expected_token=b_token, new_bytes=b_bytes + b"+upper")


def _rows_of_the_pair(server: CoordinatorHTTPServer) -> dict[str, tuple[object, int]]:
    """Each name's own row, as ``(id, version)``, looked up as a key."""
    rows = {}
    for name in _CASE_PAIR:
        artifact_id = server.registry.lookup_artifact_id_by_name(name, name_kind="key")
        assert artifact_id is not None, f"{name} has no row of its own"
        rows[name] = (artifact_id, server.registry.get_artifact(artifact_id).version)
    return rows


def test_keys_that_differ_only_by_case_stay_two_rows_on_a_caseless_coordinator_across_a_restart(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``ws-42`` and ``WS-42`` are two rows of a table (or two objects), so a
    coordinator whose disk folds case still keeps them apart,
    and its next start, which merges rows that spell one file, leaves them
    apart too. Keyed as files, they shared one row: one session's commit
    refused the other's as a stale view."""
    monkeypatch.setattr(CoordinatorHTTPServer, "_probe_fold_profile", lambda _self: _CASELESS)
    store = _FakeStore()
    for name in _CASE_PAIR:
        store.seed(name, b"v1")
    server = serve_in_process(tmp_path, "substrate-keys-before", tracked='"**"')
    try:
        assert server.registry.fold_index_profile == "caseless", "control: the coordinator folds case"
        _commit_each_of_the_pair(store, tmp_path, fast_cfg)
        before = _rows_of_the_pair(server)
    finally:
        server.shutdown()
    server = CoordinatorHTTPServer(tmp_path, port=0, instance_id="substrate-keys-after")
    server.serve_in_thread()
    write_coordinator_pid_file(tmp_path / ".coherence", server.port, pid=os.getpid())
    try:
        _commit_each_of_the_pair(store, tmp_path, fast_cfg)
        after = _rows_of_the_pair(server)
    finally:
        server.shutdown()

    assert before["ws-42"][0] != before["WS-42"][0]
    assert after == {name: (row, version + 1) for name, (row, version) in before.items()}


# --- forbidden: coordinator-bump-first --------------------------------------


def test_coordinator_bump_first_is_forbidden(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A write that FAILS the substrate CAS must never reach the coordinator —
    so a peer is never invalidated for a write that did not land."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    posts: list[str] = []
    real_post = substrate_module._coordinator_post

    def spy(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
        posts.append(path)
        return real_post(endpoint, path, payload, **kwargs)

    monkeypatch.setattr(substrate_module, "_coordinator_post", spy)
    sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
    try:
        a, _fa = _agent(store, sa)
        b, fake_b = _agent(store, sb)
        _ab, a_tok = a.read(REF)
        _bb, b_tok = b.read(REF)

        fake_b.script_conflict()  # B's substrate CAS fails
        with pytest.raises(CasVersionConflict):
            b.commit(REF, expected_token=b_tok, new_bytes=b"vB")
        # The failed substrate CAS never drove a coordinator bump.
        assert "/hooks/post-edit-cas" not in posts

        # A was NOT invalidated → A commits cleanly (proof the bump never fired).
        result = a.commit(REF, expected_token=a_tok, new_bytes=b"vA")
        assert result.version >= 2
    finally:
        stop_coordinator(tmp_path)


# --- crash-between-legs → coordinator-behind → ViewWedged -------------------


def test_crash_between_legs_surfaces_view_wedged(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A substrate write that lands while the coordinator bump is skipped (a
    crash between the legs) leaves the coordinator behind; a peer's next binding
    read is a wedged view. Recovery is reacquire (the carve-out: a non-re-reading
    peer stays unprotected)."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
    try:
        a, _fa = _agent(store, sa)
        b, _fb = _agent(store, sb)
        a.read(REF)  # seeds the coordinator artifact @ v1 / hash(v1)

        # A's substrate write lands but the coordinator bump never fires (crash).
        store.set(REF, b"v2-crashed")

        with pytest.raises(ViewWedged) as raised:
            b.read(REF)
        assert str(raised.value).endswith(
            "(coordinator-behind); read() once more after a moment, without reacquire(), and "
            "if this is raised again, stop and report it"
        )
        # reacquire recovers the fresh bytes without raising.
        rec_bytes, _rec_tok = b.reacquire(REF)
        assert rec_bytes == b"v2-crashed"
    finally:
        stop_coordinator(tmp_path)


def test_reading_once_more_under_another_clients_claim_writes_nothing(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """The wedge's advice, followed while another client holds the key's write
    claim: the refusal stays, so nothing reaches the store. A reacquire() would
    hide the claim, and the retry would land without a record and wedge the key."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa)
        _bytes, token = a.read(REF)
        _claim_the_write(sb, release=False)

        with pytest.raises(ViewWedged):
            a.commit(REF, expected_token=token, new_bytes=b"v2")
        with pytest.raises(ViewWedged):
            a.read(REF)

        assert fake_a.cas_calls == []
        assert store.get(REF) == (b"v1", token)
    finally:
        stop_coordinator(tmp_path)


def _gone_at_the_second_re_read(fake: _FakeSubstrate, store: _FakeStore) -> None:
    """A peer deletes the key after ``commit()`` has looked for its write once."""
    looks: list[int] = []

    def look() -> None:
        looks.append(1)
        if len(looks) == 2:
            store.delete(REF)

    fake.reconcile_hook = look


@pytest.mark.parametrize("found_gone_by", ["read", "reacquire", "commit", "commit-after-its-retry"])
def test_a_deleted_key_can_be_created_again_with_the_bytes_last_read(
    tmp_path: Path, fast_cfg: LifecycleConfig, found_gone_by: str
) -> None:
    """Whichever call finds the key gone, what this agent saw before is over with
    it: kept, the no-op guard would answer the create with success and store
    nothing."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    session = _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, session)
        _bytes, token = a.read(REF)
        if found_gone_by == "commit-after-its-retry":
            _gone_at_the_second_re_read(fake_a, store)
            fake_a.script_unknown(landed=False)
        else:
            store.delete(REF)
        if found_gone_by.startswith("commit"):
            fake_a.script_unknown(landed=False)
            with pytest.raises(ViewWedged, match="the operand is absent"):
                a.commit(REF, expected_token=token, new_bytes=b"v2")
            assert store.get(REF) is None, "control: the key is gone"
        else:
            with pytest.raises(KeyError):
                getattr(a, found_gone_by)(REF)
        fake_a.script_unknown(landed=True)

        created = a.commit(REF, expected_token="create", new_bytes=b"v1")

        assert created.noop is False
        assert store.get(REF)[0] == b"v1"
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize("failing_call", ["read", "reacquire"])
def test_a_failed_store_read_keeps_what_this_agent_saw(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, failing_call: str
) -> None:
    """A store that does not answer says nothing about the key. Committing the
    bytes last read stays a no-op after it, so no peer is invalidated for no
    change."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa)
        b, _fake_b = _agent(store, sb)
        _bytes, token = a.read(REF)
        b.read(REF)

        def down(artifact_ref: str) -> tuple[bytes, str]:
            raise CoherenceError("the store did not answer")

        with monkeypatch.context() as patched:
            patched.setattr(fake_a, "read", down)
            with pytest.raises(CoherenceError, match="did not answer"):
                getattr(a, failing_call)(REF)

        assert a.commit(REF, expected_token=token, new_bytes=b"v1").noop is True
        assert b.read(REF, on_stale="raise")[0] == b"v1"
        assert not fake_a.cas_calls
    finally:
        stop_coordinator(tmp_path)


# --- cross-substrate uniformity ---------------------------------------------


@pytest.mark.parametrize("arm", ["row", "object"])
def test_uniform_typed_conflict_across_substrates(
    tmp_path: Path, fast_cfg: LifecycleConfig, arm: str
) -> None:
    """The SAME typed deny (StaleView) fires for a row-shaped fake AND an
    object-shaped fake — the cross-substrate uniformity co-headline."""
    ref = f"workspace/{arm}.bin"
    store = _FakeStore()
    store.seed(ref, b"v1")
    sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
    try:
        a, _fa = _agent(store, sa, arm=arm)
        b, _fb = _agent(store, sb, arm=arm)
        _ab, a_tok = a.read(ref)
        _bb, b_tok = b.read(ref)
        b.commit(ref, expected_token=b_tok, new_bytes=b"v2")
        with pytest.raises(StaleView):
            a.commit(ref, expected_token=a_tok, new_bytes=b"vA")
    finally:
        stop_coordinator(tmp_path)


# --- admit-on-absent (the fence is inert by design) -------------------------


def test_admit_on_absent_occ_writer_commits(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """v1 captures no read_generation, so the OCC writer sits on the fence's
    admit-on-absent path: a clean commit LANDS (the substrate CAS arbitrates) —
    no fence rejection is claimed."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    sa = _session(tmp_path, fast_cfg)
    try:
        a, _fa = _agent(store, sa)
        _bytes, tok = a.read(REF)
        result = a.commit(REF, expected_token=tok, new_bytes=b"v2")
        assert result.version >= 2  # admitted; no stale_read_generation rejection
        assert result.converged is False
    finally:
        stop_coordinator(tmp_path)


# --- no-op: byte-identical commit mints no phantom advance ------------------


def test_noop_commit_touches_neither_leg(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Committing the exact bytes last observed advances NOTHING — no substrate
    write, no coordinator bump — so a byte-identical rewrite never invalidates a
    peer (Open Q C)."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    posts: list[str] = []
    real_post = substrate_module._coordinator_post

    def spy(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
        posts.append(path)
        return real_post(endpoint, path, payload, **kwargs)

    monkeypatch.setattr(substrate_module, "_coordinator_post", spy)
    sa = _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa)
        _bytes, tok = a.read(REF)
        result = a.commit(REF, expected_token=tok, new_bytes=b"v1")  # identical

        assert result.noop is True
        assert result.summary == "unchanged"
        assert fake_a.cas_calls == []  # no substrate write
        assert "/hooks/post-edit-cas" not in posts  # no coordinator bump
    finally:
        stop_coordinator(tmp_path)


# --- re-drive: retry outcomes (the honesty boundary) ------------------------


def test_re_drive_retry_conflict_is_unconfirmed(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """RE_DRIVE whose retry is refused raises ``CommitUnconfirmed`` after EXACTLY
    two substrate writes — never a third, never a blind win, and never a conflict
    that says no write landed: the first write's answer was lost."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    sa = _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa, arm="object")
        _ab, a_tok = a.read(REF)

        fake_a.script_unknown(landed=False)  # 1st: unknown, not landed → RE_DRIVE
        fake_a.script_conflict()  # 2nd (the re-drive): refused
        with pytest.raises(CommitUnconfirmed) as raised:
            a.commit(REF, expected_token=a_tok, new_bytes=b"v2")
        assert str(raised.value) == _NOT_CONFIRMED.format(ref=REF, why=_NOT_FOUND)
        assert len(fake_a.cas_calls) == 2
    finally:
        stop_coordinator(tmp_path)


def test_re_drive_retry_second_unknown_is_unconfirmed(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A SECOND unknown on the re-drive whose bytes a re-read does not find fails
    closed (CommitUnconfirmed) — it does NOT loop unbounded and NEVER bumps the
    coordinator."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    posts: list[str] = []
    real_post = substrate_module._coordinator_post

    def spy(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
        posts.append(path)
        return real_post(endpoint, path, payload, **kwargs)

    monkeypatch.setattr(substrate_module, "_coordinator_post", spy)
    sa = _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa, arm="object")
        _ab, a_tok = a.read(REF)

        fake_a.script_unknown(landed=False)  # 1st: unknown → RE_DRIVE
        fake_a.script_unknown(landed=False)  # 2nd: unknown again → fail-closed
        with pytest.raises(CommitUnconfirmed) as raised:
            a.commit(REF, expected_token=a_tok, new_bytes=b"v2")
        assert str(raised.value) == _NOT_CONFIRMED.format(ref=REF, why=_NOT_FOUND)
        assert len(fake_a.cas_calls) == 2  # no third attempt
        assert "/hooks/post-edit-cas" not in posts  # never bumped
    finally:
        stop_coordinator(tmp_path)


def test_a_retry_that_lands_with_its_answer_lost_completes_the_commit(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """The retry's own answer can be lost too. Its bytes are there, so the commit
    completes: left unrecorded, they would wedge every strict-mode reader."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa, arm="object")
        b, _fake_b = _agent(store, sb, arm="object")
        _bytes, token = a.read(REF)
        fake_a.script_unknown(landed=False)
        fake_a.script_unknown(landed=True)

        result = a.commit(REF, expected_token=token, new_bytes=b"v2")

        assert (result.converged, len(fake_a.cas_calls)) == (True, 2)
        assert b.read(REF)[0] == b"v2"
    finally:
        stop_coordinator(tmp_path)


def test_re_drive_detects_own_ghost_and_converges(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """RE_DRIVE whose retry conflicts because MY OWN in-flight ghost put landed
    converges (my bytes are present) and drives the bump — not a misleading peer
    conflict."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    sa = _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa, arm="object")
        _ab, a_tok = a.read(REF)

        fake_a.script_unknown(landed=False)  # 1st: unknown, not landed → RE_DRIVE
        fake_a.script_ghost_conflict()  # 2nd: ghost lands my bytes, THEN conflicts
        result = a.commit(REF, expected_token=a_tok, new_bytes=b"v2")

        assert result.converged is True  # my ghost carried my bytes
        assert len(fake_a.cas_calls) == 2
        assert store.get(REF)[0] == b"v2"
    finally:
        stop_coordinator(tmp_path)


# --- HOLD: absent operand wedges the view, never bumps ----------------------


def test_hold_verdict_wedges_without_bump(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unknown write whose operand is ABSENT at reconcile (a raced delete)
    HOLDs → ViewWedged, and NEVER fires the coordinator bump (no phantom advance
    on a deleted operand)."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    posts: list[str] = []
    real_post = substrate_module._coordinator_post

    def spy(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
        posts.append(path)
        return real_post(endpoint, path, payload, **kwargs)

    monkeypatch.setattr(substrate_module, "_coordinator_post", spy)
    sa = _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa, arm="object")
        _ab, a_tok = a.read(REF)

        fake_a.script_unknown(landed=False)
        fake_a.reconcile_hook = lambda: store.delete(REF)  # operand vanishes
        with pytest.raises(ViewWedged) as raised:
            a.commit(REF, expected_token=a_tok, new_bytes=b"v2")
        assert str(raised.value) == _ABSENT.format(ref=REF)
        assert len(fake_a.cas_calls) == 1
        assert "/hooks/post-edit-cas" not in posts  # HOLD never bumps
    finally:
        stop_coordinator(tmp_path)


# --- a bump that loses after the write landed is never a conflict ------------


def test_converged_bump_conflict_on_different_peer_raises(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A converged write whose bump loses to a DIFFERENT-bytes peer (the
    coordinator hash does not match my intended) is NOT a false converge that
    would mask a lost update, and not a conflict either: the substrate held these
    bytes, so an error saying no write landed would have the caller write twice."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa, arm="object")
        b, _fb = _agent(store, sb, arm="object")
        _ab, a_tok = a.read(REF)
        _bb, _b_tok = b.read(REF)  # B is SHARED@v1 so it can bump the coordinator

        def peer_bumps_different() -> None:
            sb.commit_cas(REF, expected_version=1, content_hash=_sha256(b"peer-different"))

        fake_a.script_unknown(landed=True)  # A's write landed (b"v2") → CONVERGE
        fake_a.reconcile_hook = peer_bumps_different
        with pytest.raises(CommitUnconfirmed) as raised:
            a.commit(REF, expected_token=a_tok, new_bytes=b"v2")
        assert str(raised.value) == _NOT_RECORDED_AFTER.format(landed=_CONVERGED.format(ref=REF))
        assert len(fake_a.cas_calls) == 1  # no re-drive of a landed write
    finally:
        stop_coordinator(tmp_path)


def test_clean_win_bump_conflict_raises(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A clean substrate win whose coordinator bump loses to a peer (a peer bumped
    between this agent's pre-read and its bump) landed, so it raises
    ``CommitUnconfirmed``, never a conflict that says no write did."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
    injected = {"done": False}
    real_post = substrate_module._coordinator_post

    def spy(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
        # Just before A's bump, let a peer bump the coordinator once (v1 → v2), so
        # A's clean-win bump at expected_version=1 conflicts. The guard keeps the
        # peer's own post-edit-cas from re-triggering the injection.
        if (
            path == "/hooks/post-edit-cas"
            and payload.get("session_id") == sa.session_id
            and not injected["done"]
        ):
            injected["done"] = True
            sb.commit_cas(REF, expected_version=1, content_hash=_sha256(b"peer"))
        return real_post(endpoint, path, payload, **kwargs)

    monkeypatch.setattr(substrate_module, "_coordinator_post", spy)
    try:
        a, fake_a = _agent(store, sa, arm="object")
        b, _fb = _agent(store, sb, arm="object")
        _ab, a_tok = a.read(REF)
        _bb, _b_tok = b.read(REF)  # B SHARED@v1 so its injected bump lands

        with pytest.raises(CommitUnconfirmed) as raised:
            a.commit(REF, expected_token=a_tok, new_bytes=b"vA")
        assert str(raised.value) == _NOT_RECORDED_AFTER.format(landed=_LANDED.format(ref=REF))
        assert len(fake_a.cas_calls) == 1  # a clean win, no reconcile/re-drive
    finally:
        stop_coordinator(tmp_path)


# --- the documented recovery applies a change once ---------------------------


def _append(agent: CoordinatedSubstrate, line: bytes) -> list[str]:
    """Append ``line`` by the recovery steps of ``docs/usage/byo-substrate.md``:
    a conflict or a stale view is re-read and tried again; an unconfirmed commit
    that says the change is made ends it; after any other the line is looked for
    before every attempt, and written again only if it is not there. Returns the
    name of every error the caller met."""
    met: list[str] = []
    data, token = agent.read(REF)
    for _attempt in range(4):
        try:
            agent.commit(REF, expected_token=token, new_bytes=data + line)
            return met
        except (CasVersionConflict, StaleView, CommitUnconfirmed) as error:
            met.append(type(error).__name__)
            if "The change is made" in str(error):
                return met
            data, token = agent.reacquire(REF)
            if "CommitUnconfirmed" in met and line in data:
                return met
    raise AssertionError(f"the caller gave up: {met}")


def _claim_the_write(session: SubstrateCoordinatorSession, *, release: bool) -> None:
    """Another client of the key takes its write claim, committing nothing."""
    claim = {"session_id": session.session_id, "path": REF, "name_kind": "key"}
    session._post("/hooks/pre-edit", claim, unknown=CoherenceError)
    if release:
        session._post("/hooks/session-stop", {"session_id": session.session_id}, unknown=CoherenceError)


#: What happens around A's commit once the substrate may hold its write: how the
#: write's answer went, where the other client acts, and what it does.
_AFTER_THE_WRITE = [
    pytest.param("answered", "before-the-bump", "builds", id="answered-peer-builds"),
    pytest.param("answered", "before-the-bump", "removes", id="answered-peer-removes"),
    pytest.param("lost", "before-the-bump", "removes", id="lost-peer-removes-after-the-re-read"),
    pytest.param("lost", "before-the-bump", "builds", id="lost-peer-builds-after-the-re-read"),
    pytest.param("lost", "before-the-re-read", "builds", id="lost-peer-builds-before-the-re-read"),
    pytest.param("late", "before-the-re-read", "builds", id="late-write-then-peer-builds"),
    pytest.param("answered", "before-the-bump", "claims-and-releases", id="answered-claim-released"),
    pytest.param("lost", "before-the-bump", "claims-and-releases", id="lost-claim-released"),
    pytest.param("answered", "before-the-bump", "claims", id="answered-claim-held"),
]


@pytest.mark.parametrize("arm", ["row", "object"])
@pytest.mark.parametrize(("answer", "when", "other"), _AFTER_THE_WRITE)
def test_a_change_whose_commit_was_refused_after_it_may_have_landed_is_applied_once(
    tmp_path: Path, fast_cfg: LifecycleConfig, answer: str, when: str, other: str, arm: str,
) -> None:
    """Two agents append to one artifact under a warn policy. A's write reaches
    the substrate and its commit is then refused. The refusal used to be a
    ``CasVersionConflict``, "no write landed", so a caller that followed the
    documented recovery re-read, re-merged and put its line in twice. The peer
    here never undoes A's line before A's commit has re-read: see the next test."""
    store = _FakeStore()
    store.seed(REF, b"n0\n")
    server = serve_in_process(tmp_path, "substrate-applied-once", tracked="workspace/**", strict=False)
    try:
        sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
        a, fake_a = _agent(store, sa, arm=arm)
        b, _fake_b = _agent(store, sb, arm=arm)
        b.read(REF)
        acted: list[str] = []

        def act_once() -> None:
            if acted:
                return
            acted.append(other)
            if other == "builds":
                assert _append(b, b"B\n") == [], "control: the peer's own commit succeeds"
            elif other == "removes":
                data, token = b.read(REF)
                b.commit(REF, expected_token=token, new_bytes=data.replace(b"A\n", b""))
            else:
                _claim_the_write(sb, release=other == "claims-and-releases")

        if when == "before-the-bump":
            bump = sa.commit_cas

            def refused_bump(*args, **kwargs):  # noqa: ANN002, ANN003, ANN202
                act_once()
                return bump(*args, **kwargs)

            sa.commit_cas = refused_bump  # type: ignore[method-assign]
            if answer == "lost":
                fake_a.script_unknown(landed=True)
        elif answer == "lost":
            fake_a.script_unknown(landed=True)
            fake_a.reconcile_hook = act_once
        else:  # the first write lands only while it is being re-driven
            fake_a.script_unknown(landed=False)
            fake_a.script_ghost_conflict()
            reads: list[int] = []

            def after_the_late_write() -> None:
                reads.append(1)
                if len(reads) == 2:
                    act_once()

            fake_a.reconcile_hook = after_the_late_write

        met = _append(a, b"A\n")

        assert acted == [other], "control: the other client acted once"
        left = 0 if other == "removes" else 1
        assert store.get(REF)[0].count(b"A\n") == left, (store.get(REF)[0], met)
        assert met == ["CommitUnconfirmed"]
        if other == "builds":
            assert store.get(REF)[0] == b"n0\nA\nB\n", "the peer's line is kept"
    finally:
        server.shutdown()


@pytest.mark.parametrize("arm", ["row", "object"])
def test_a_landed_change_undone_before_the_re_read_is_reported_as_unknown(
    tmp_path: Path, fast_cfg: LifecycleConfig, arm: str
) -> None:
    """The bytes are the same as if the write had never landed, so ``commit()``
    cannot tell. The error must name both and must not order the change again:
    that would undo what the peer did on purpose."""
    store = _FakeStore()
    store.seed(REF, b"n0\n")
    server = serve_in_process(tmp_path, "substrate-undone", tracked="workspace/**", strict=False)
    try:
        a, fake_a = _agent(store, _session(tmp_path, fast_cfg), arm=arm)
        b, _fake_b = _agent(store, _session(tmp_path, fast_cfg), arm=arm)

        def undo() -> None:
            data, token = b.read(REF)
            b.commit(REF, expected_token=token, new_bytes=data.replace(b"A\n", b""))

        fake_a.script_unknown(landed=True)
        fake_a.reconcile_hook = undo
        data, token = a.read(REF)

        with pytest.raises(CommitUnconfirmed) as raised:
            a.commit(REF, expected_token=token, new_bytes=data + b"A\n")

        assert str(raised.value) == _NOT_CONFIRMED.format(ref=REF, why=_NOT_FOUND)
        assert store.get(REF)[0] == b"n0\n", "control: the peer's removal stands"
    finally:
        server.shutdown()


def test_a_change_that_never_landed_is_made_again_after_its_answer_was_lost(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """The other half of the unknown: A's write never reached the substrate and a
    peer committed. The error does not say whether it landed; the caller finds
    its line missing and makes the change again, once."""
    store = _FakeStore()
    store.seed(REF, b"n0\n")
    server = serve_in_process(tmp_path, "substrate-never-landed", tracked="workspace/**", strict=False)
    try:
        sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
        a, fake_a = _agent(store, sa)
        b, _fake_b = _agent(store, sb)
        peer: list[list[str]] = []
        fake_a.script_unknown(landed=False)
        fake_a.reconcile_hook = lambda: peer or peer.append(_append(b, b"B\n"))

        met = _append(a, b"A\n")

        assert (peer, met) == ([[]], ["CommitUnconfirmed"])
        assert store.get(REF)[0] == b"n0\nB\nA\n"
    finally:
        server.shutdown()


def test_a_lost_write_that_arrives_after_the_caller_looked_is_not_made_again(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A row's write is still on its way when the caller looks and does not find
    it. The second attempt is refused by the substrate, truthfully as a conflict,
    because the first write has arrived by then. That is why the recovery says to
    look before every attempt: re-merging on that conflict writes the line twice."""
    store = _FakeStore()
    store.seed(REF, b"n0\n")
    server = serve_in_process(tmp_path, "substrate-late-arrival", tracked="workspace/**", strict=False)
    try:
        a, fake_a = _agent(store, _session(tmp_path, fast_cfg), arm="row")
        fake_a.script_unknown(landed=False)
        # The row binding re-derives on an unmoved version; it never re-drives.
        fake_a.reconcile_after_unknown = lambda *_args, **_kwargs: ReconcileDecision(  # type: ignore[method-assign]
            ReconcileVerdict.RE_DERIVE, *store.get(REF)
        )
        write = fake_a.cas_write

        def arrives_before_the_second_write(ref: str, *, expected_token: str, new_bytes: bytes) -> CasWriteResult:
            if len(fake_a.cas_calls) == 1:
                store.set(ref, fake_a.cas_calls[0][2])
            return write(ref, expected_token=expected_token, new_bytes=new_bytes)

        fake_a.cas_write = arrives_before_the_second_write  # type: ignore[method-assign]

        met = _append(a, b"A\n")

        assert met == ["CommitUnconfirmed", "CasVersionConflict"]
        assert (store.get(REF)[0], len(fake_a.cas_calls)) == (b"n0\nA\n", 2)
    finally:
        server.shutdown()


def _fails(*_args: object, **_kwargs: object) -> NoReturn:
    raise ConnectionError("the store is down")  # a driver's own type, not one of this package's


@pytest.mark.parametrize(
    ("fails", "why"),
    [
        ("the-re-read", "the re-read that looks for it failed"),
        ("the-retry", "its one retry failed"),
        ("the-second-re-read", "the re-read that looks for it failed"),
    ],
)
def test_a_store_that_stays_down_after_a_lost_answer_leaves_the_commit_unconfirmed(
    tmp_path: Path, fast_cfg: LifecycleConfig, fails: str, why: str
) -> None:
    """The outage that loses the write's answer often fails the next request too.
    The store has the write here, and the caller used to get the store's own
    error, the one a commit that wrote nothing gives: it made its change again."""
    store = _FakeStore()
    store.seed(REF, b"n0\n")
    server = serve_in_process(tmp_path, "substrate-stays-down", tracked="workspace/**", strict=False)
    try:
        a, fake_a = _agent(store, _session(tmp_path, fast_cfg))
        write, re_read = fake_a.cas_write, fake_a.reconcile_after_unknown
        re_reads: list[int] = []

        def write_then_fail(ref: str, *, expected_token: str, new_bytes: bytes) -> CasWriteResult:
            if fake_a.cas_calls and fails == "the-retry":
                store.set(ref, new_bytes)  # the first write arrives; the retry gets no answer
                _fails()
            return write(ref, expected_token=expected_token, new_bytes=new_bytes)

        def re_read_then_fail(ref: str, **kwargs: str) -> ReconcileDecision:
            re_reads.append(1)
            if fails == "the-re-read" or (fails == "the-second-re-read" and len(re_reads) == 2):
                _fails()
            return re_read(ref, **kwargs)

        fake_a.cas_write = write_then_fail  # type: ignore[method-assign]
        fake_a.reconcile_after_unknown = re_read_then_fail  # type: ignore[method-assign]
        fake_a.script_unknown(landed=fails == "the-re-read")
        if fails == "the-second-re-read":
            fake_a.script_ghost_conflict()
        data, token = a.read(REF)

        with pytest.raises(CommitUnconfirmed) as raised:
            a.commit(REF, expected_token=token, new_bytes=data + b"A\n")

        assert str(raised.value) == _NOT_CONFIRMED.format(ref=REF, why=why)
        assert str(raised.value.__cause__) == "the store is down"
        assert store.get(REF)[0] == b"n0\nA\n", "control: the store has the write"
        assert recorded_version(server, REF) == 1, "control: no bump was sent"
    finally:
        server.shutdown()


@pytest.mark.parametrize(
    ("then", "raises", "cause"),
    [
        ("the retry fails too", CommitUnconfirmed, "the second 503"),
        ("the retry is refused", CommitUnconfirmed, "the first 503"),
        ("another write is there", CommitUnconfirmed, "the first 503"),
        ("the operand is gone", ViewWedged, "the first 503"),
        ("the operand is gone after the retry fails too", ViewWedged, "the second 503"),
        ("the operand is gone after the retry is refused", ViewWedged, "the first 503"),
    ],
)
def test_the_error_a_store_answered_with_is_the_cause_of_the_unconfirmed_commit(
    tmp_path: Path, fast_cfg: LifecycleConfig, then: str, raises: type[CoherenceError], cause: str
) -> None:
    """A store that answers every write with a server error looks like a lost
    answer. Its own error is the only sign of which of the two it is."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    session = _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, session)
        _bytes, token = a.read(REF)
        fake_a.script_unknown(landed=False, error=RuntimeError("the first 503"))
        if "after the retry" in then:
            _gone_at_the_second_re_read(fake_a, store)
        if then.endswith("the retry fails too"):
            fake_a.script_unknown(landed=False, error=RuntimeError("the second 503"))
        elif then.endswith("the retry is refused"):
            fake_a.script_conflict()
        elif then == "another write is there":
            fake_a.reconcile_hook = lambda: store.set(REF, b"peer")
        else:
            fake_a.reconcile_hook = lambda: store.delete(REF)

        with pytest.raises(raises) as raised:
            a.commit(REF, expected_token=token, new_bytes=b"v2")

        assert type(raised.value) is raises
        assert str(raised.value.__cause__) == cause
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize("converged", [False, True], ids=["landed", "converged"])
@pytest.mark.parametrize(
    ("answer", "own_error"),
    [
        (substrate_module.CoordinatorUnavailable("timed out"), "timed out"),
        ({"degraded": True}, "degraded"),
        ({"ok": False, "reason": "internal: OperationalError"}, "internal: OperationalError"),
        ({"ok": False}, "no reason"),
    ],
    ids=["no-answer", "degraded", "failure-envelope", "no-reason"],
)
def test_a_lost_record_answer_says_that_the_change_is_made(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch,
    answer: Exception | dict[str, object], own_error: str, converged: bool,
) -> None:
    """The store has the write and only the coordinator's answer is lost. The
    error says so in the words every such error uses: a caller whose bytes
    cannot show its change, such as a counter, has nothing else to go by."""
    store = _FakeStore()
    store.seed(REF, b"5")
    server = serve_in_process(tmp_path, "substrate-record-lost", tracked="workspace/**", strict=False)
    real_post = substrate_module._coordinator_post

    def lose_the_record(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
        if path != "/hooks/post-edit-cas":
            return real_post(endpoint, path, payload, **kwargs)
        if isinstance(answer, Exception):
            raise answer
        return dict(answer)

    try:
        a, fake_a = _agent(store, _session(tmp_path, fast_cfg))
        _bytes, token = a.read(REF)
        monkeypatch.setattr(substrate_module, "_coordinator_post", lose_the_record)
        if converged:
            fake_a.script_unknown(landed=True)

        with pytest.raises(CommitUnconfirmed) as raised:
            a.commit(REF, expected_token=token, new_bytes=b"6")

        clause = (_CONVERGED if converged else _LANDED).format(ref=REF)
        said, _, detail = str(raised.value).partition(_RECORD_UNKNOWN_AFTER.format(landed=clause))
        assert (said, own_error in detail) == ("", True), str(raised.value)
        assert "retry" not in detail, "the last words must not undo the ones before them"
        assert store.get(REF)[0] == b"6", "control: the store has the write"
    finally:
        server.shutdown()


def test_only_an_error_about_a_write_the_store_has_says_that_the_change_is_made() -> None:
    """The recovery steps go by those words, so the error for an unknown outcome
    must not contain them, whatever its cause."""
    unknown = [
        substrate_module._not_confirmed_message(REF, why)
        for why in ("its one retry failed", _NOT_FOUND, "the re-read that looks for it failed")
    ]
    has_it = [
        template.format(landed=clause.format(ref=REF), reason="caller_principal_absent")
        for template in (_NOT_RECORDED_AFTER, _RECORD_UNKNOWN_AFTER, _PRINCIPAL_REFUSED_AFTER, _TLS_FAILED_AFTER)
        for clause in (_LANDED, _CONVERGED)
    ]

    assert all("The change is made" in message for message in has_it)
    assert not [message for message in unknown if "is made" in message or "landed" in message]


@pytest.mark.parametrize("refused_for", ["other_holder", "expected_version"])
def test_a_bump_refused_for_another_reason_after_the_write_landed_is_unconfirmed(
    refused_for: str, tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """The write landed and the coordinator refuses the bump for a reason that is
    no lost race: another client holds the key's write claim, or the coordinator
    is behind the version the bump names, which no peer caused. The caller used
    to get a bare ``CoherenceError`` saying the commit was rejected; it now
    learns that the substrate has the write, with that refusal as the cause."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    server = serve_in_process(tmp_path, "substrate-other-holder", tracked="workspace/**", strict=False)
    try:
        sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
        a, fake_a = _agent(store, sa)
        a.read(REF)
        if refused_for == "other_holder":
            _claim_the_write(sb, release=False)
        else:
            bump = sa.commit_cas
            sa.commit_cas = lambda ref, *, expected_version, content_hash: bump(  # type: ignore[method-assign]
                ref, expected_version=expected_version + 5, content_hash=content_hash
            )
        _bytes, token = a.reacquire(REF)

        with pytest.raises(CommitUnconfirmed) as raised:
            a.commit(REF, expected_token=token, new_bytes=b"v2")

        assert str(raised.value) == _NOT_RECORDED_AFTER.format(landed=_LANDED.format(ref=REF))
        assert refused_for in str(raised.value.__cause__)
        assert (store.get(REF)[0], len(fake_a.cas_calls)) == (b"v2", 1)
        assert recorded_version(server, REF) == 1, "control: no bump was recorded"
    finally:
        server.shutdown()


# --- never-ship-a-store, made load-bearing at composition -------------------


def test_binding_declaring_it_sends_content_is_refused() -> None:
    """A binding that declares SENDS_CONTENT_TO_COORDINATOR=True is refused at
    composition — the never-ship-a-store floor is enforced, not merely declared."""

    class _ContentLeakingBinding:
        SENDS_CONTENT_TO_COORDINATOR = True

    with pytest.raises(CoherenceError):
        CoordinatedSubstrate(_ContentLeakingBinding(), object())  # type: ignore[arg-type]


# --- coordinator commit classification (fail-closed) ------------------------


def test_classify_commit_ok_is_win() -> None:
    result = substrate_module._classify_commit({"ok": True, "version": 5}, expected_version=4)
    assert isinstance(result, CoordinatorWin) and result.version == 5


def test_classify_commit_degraded_body_is_unconfirmed() -> None:
    with pytest.raises(CommitUnconfirmed):
        substrate_module._classify_commit({"ok": False, "degraded": True}, expected_version=4)


def test_classify_commit_unconfirmed_reason_is_unconfirmed() -> None:
    with pytest.raises(CommitUnconfirmed):
        substrate_module._classify_commit(
            {"ok": False, "reason": COMMIT_UNCONFIRMED_REASON}, expected_version=4
        )


def test_classify_commit_retryable_reason_is_conflict() -> None:
    result = substrate_module._classify_commit(
        {"ok": False, "reason": VERSION_MISMATCH_REASON, "current_version": 7},
        expected_version=4,
    )
    assert isinstance(result, CoordinatorConflict) and result.current_version == 7


def test_classify_commit_unknown_reason_fails_closed() -> None:
    with pytest.raises(CoherenceError):
        substrate_module._classify_commit({"ok": False, "reason": "mystery"}, expected_version=4)


# A non-win answer whose reason is not a string says nothing this client can
# act on — it is not a retryable conflict and not a rejection it can name — so
# its outcome is unknown. The real coordinator always sends a string reason;
# these are what a proxy or a gateway in front of it could send.
_UNRECOGNISABLE_REASONS = pytest.mark.parametrize(
    "body",
    [
        {"ok": False, "reason": [VERSION_MISMATCH_REASON]},
        {"ok": False, "reason": {"reason": VERSION_MISMATCH_REASON}},
        {"ok": False, "reason": 7},
        {"ok": False},
    ],
    ids=["list", "object", "number", "absent"],
)


@_UNRECOGNISABLE_REASONS
def test_classify_commit_an_unrecognisable_reason_is_unconfirmed(body: dict) -> None:
    """Classified defensively: an unhashable reason is not a ``TypeError``
    from the membership test, and no reason that is not a string reads as a
    conflict or as a named rejection."""
    with pytest.raises(CommitUnconfirmed) as raised:
        substrate_module._classify_commit(body, expected_version=4)

    assert VERSION_MISMATCH_REASON not in str(raised.value)


@_UNRECOGNISABLE_REASONS
def test_an_unrecognisable_bump_answer_after_the_substrate_write_is_the_bump_legs_unknown(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, body: dict,
) -> None:
    """The substrate CAS lands; the coordinator's answer to the bump is not a
    win and carries no reason this client can classify. The bump's outcome
    is unknown, so it takes the existing unknown path — ``CommitUnconfirmed``
    (re-read; retry only if absent) — and is never re-driven. Before, a list
    or object reason escaped as a ``TypeError`` after the write had landed."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    real_post = substrate_module._coordinator_post

    def unrecognisable_bump(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
        if path == "/hooks/post-edit-cas":
            return dict(body)
        return real_post(endpoint, path, payload, **kwargs)

    monkeypatch.setattr(substrate_module, "_coordinator_post", unrecognisable_bump)
    sa = _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa)
        _bytes, tok = a.read(REF)

        with pytest.raises(CommitUnconfirmed):
            a.commit(REF, expected_token=tok, new_bytes=b"v2")

        assert store.get(REF)[0] == b"v2", "control: the substrate write landed"
        assert len(fake_a.cas_calls) == 1, "a landed write is never re-driven"
    finally:
        stop_coordinator(tmp_path)


class _Redirector(http.server.BaseHTTPRequestHandler):
    """Answers every POST with a redirect to ``location`` — which the test
    fills with the session's nonce and principal, as a coordinator (or a
    proxy in front of it) echoing what it was sent would. Never followed:
    the client refuses every 3xx before a second request is made."""

    code = 302
    location = ""
    seen: list[str] = []

    def do_POST(self) -> None:  # noqa: N802 — stdlib name
        type(self).seen.append(self.path)
        self.rfile.read(int(self.headers.get("Content-Length", "0")))
        self.send_response(type(self).code)
        self.send_header("Location", type(self).location)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *_args: object) -> None:
        return


@pytest.mark.parametrize(
    ("leg", "code", "principal"),
    [
        *[("bump", code, "presented") for code in (301, 302, 303, 307, 308)],
        ("bump", 302, "none"),
        ("pre-read", 302, "none"),
    ],
    ids=lambda value: str(value),
)
def test_a_redirected_bump_after_the_substrate_write_is_the_bump_legs_unknown(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch,
    leg: str, code: int, principal: str,
) -> None:
    """The substrate CAS lands; the coordinator bump is answered with a
    redirect, refused and never followed. Whether the bump landed is not
    known — what answered may have passed it on — and the substrate already
    holds the new bytes, so it is the bump leg's unknown like every other
    failure there: ``CommitUnconfirmed`` (re-read; retry only if absent),
    never re-driven. Before, the typed ``RedirectRefused`` escaped after the
    write had landed, reading as a refusal that changed nothing.

    What is reported is the status: the ``Location`` — the coordinator's
    text, echoing the nonce and principal here — is on neither the message
    nor the chain, including when no principal was presented (``none``),
    where the refusal once quoted it. ``pre-read`` is the control leg: redirected
    before the substrate is touched, the commit is refused with nothing
    written — not the unknown."""
    from ccs.cli._coherence_client import CoordinatorEndpoint

    store = _FakeStore()
    store.seed(REF, b"v1")
    _Redirector.code, _Redirector.seen = code, []
    httpd = http.server.HTTPServer(("127.0.0.1", 0), _Redirector)
    threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
    real_post = substrate_module._coordinator_post
    redirected = "/hooks/post-edit-cas" if leg == "bump" else "/hooks/pre-read"
    sa = _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa)
        _bytes, tok = a.read(REF)
        material = [sa._mint_nonce, sa._principal]
        if principal == "none":
            sa._principal = None  # the request presents no header (the refusal once named the Location then)
        _Redirector.location = f"http://127.0.0.1:1/{''.join(material)}"
        redirector = CoordinatorEndpoint(port=httpd.server_address[1], bearer=sa._endpoint.bearer)

        def redirect_one_leg(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
            return real_post(redirector if path == redirected else endpoint, path, payload, **kwargs)

        monkeypatch.setattr(substrate_module, "_coordinator_post", redirect_one_leg)
        with pytest.raises(CoherenceError) as raised:
            a.commit(REF, expected_token=tok, new_bytes=b"v2")

        assert _Redirector.seen == [redirected], "control: that leg was answered with the redirect"
        if leg == "bump":
            assert isinstance(raised.value, CommitUnconfirmed), type(raised.value)
            assert store.get(REF)[0] == b"v2", "control: the substrate write landed"
            assert len(fake_a.cas_calls) == 1, "a landed write is never re-driven"
        else:
            # A redirect is an answer from whatever was reached, so the read
            # leg keeps its plain error: not the unknown, not "unreachable".
            assert type(raised.value) is CoherenceError, type(raised.value)
            assert store.get(REF)[0] == b"v1" and fake_a.cas_calls == []
        assert f"HTTP {code}" in str(raised.value)
        rendered = "".join(traceback.format_exception(raised.value))
        assert all(isinstance(m, str) and m for m in material), "control: real values to look for"
        assert not [m for m in material if m in rendered], "a nonce or principal reached the error"
        assert "127.0.0.1:1" not in rendered, "the Location reached the error"
    finally:
        httpd.shutdown()
        httpd.server_close()
        stop_coordinator(tmp_path)


# --- a converged write whose completeness check fails, after it landed --------

# FROZEN duplicates of what a commit reports when the coordinator leg fails
# definitely after the substrate write is on the substrate — never built from
# the code. A confirmed write "landed"; a converged one claims no attribution.
_LANDED = "the substrate write to {ref!r} landed"
_CONVERGED = (
    "the substrate held the bytes this write intended for {ref!r} when it was "
    "re-read (converged: which write put them there is not claimed)"
)
_CHANGE_IS_MADE = (
    "The change is made: do not make it again, even if a later write has replaced "
    "it by now. reacquire() before your next change."
)
_NOT_RECORDED_AFTER = (
    "{landed}, but the coordinator refused to record it, for example because "
    "another session's commit or write claim came first. " + _CHANGE_IS_MADE
)
_RECORD_UNKNOWN_AFTER = (
    "{landed}, but whether the coordinator recorded it is not known. "
    + _CHANGE_IS_MADE
    + " The coordinator request's own error: "
)
_NOT_CONFIRMED = (
    "the substrate write to {ref!r} was not confirmed and {why}, so whether the "
    "store took it is not known. reacquire(), then look for the change itself in "
    "the current bytes, not for the whole of what you wrote. If it is there, it is "
    "done. If it is not, the store never took it or a later write undid it: make it "
    "again only if no other writer can have undone it on purpose. If the bytes cannot "
    "show it, as with a counter, stop and report it. Look again before each further "
    "attempt: the write can still arrive."
)
_ABSENT = (
    "unconfirmed substrate write to {ref!r}: the operand is absent or unusable, so "
    "the store never took the write or a later one removed or replaced it. No view is "
    "wedged by this; creating it is your decision (never auto re-create)"
)
_NOT_FOUND = "a re-read did not find the bytes it sent"
_PRINCIPAL_REFUSED_AFTER = (
    "{landed}, but the coordinator refused the caller principal of a request "
    "this commit sent ({reason}), so it recorded no bump from this write, and "
    "this write invalidated no peer. " + _CHANGE_IS_MADE
)
_TLS_FAILED_AFTER = (
    "{landed}, but a request this commit made to the coordinator failed TLS "
    "certificate verification, so it was never sent, and the coordinator "
    "recorded no bump from this write. " + _CHANGE_IS_MADE
)


@pytest.mark.parametrize(
    "failure",
    ["redirect-presented", "redirect-none", "unreachable", "http-503", "degraded", "principal-refused"],
)
def test_a_failed_completeness_check_of_a_converged_write_is_the_bump_legs_unknown(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, failure: str,
) -> None:
    """The substrate write lands under an unknown outcome and reconciles to
    CONVERGE. A byte-identical peer has already bumped the coordinator, so
    this writer's bump conflicts, and the pre-read that decides whether the
    converged write is complete — does the coordinator hold its hash? —
    fails. The substrate write has landed, so any failure there is the bump
    leg's unknown: ``CommitUnconfirmed`` (re-read; retry only if absent),
    never re-driven — as a principal refusal of the same request already
    was. Before, a redirect, an unreachable coordinator, a 5xx and a
    degraded answer each raised a plain ``CoherenceError`` after the write
    had landed.

    What a refusal reports is checked against state: the version DID
    advance here — the peer's identical bump — so the message names what
    this write did not do, not the version; and the write converged, so it
    claims no attribution for the bytes on the substrate. No nonce,
    principal or ``Location`` reaches the error."""
    from ccs.cli._coherence_client import CoordinatorEndpoint

    store = _FakeStore()
    store.seed(REF, b"v1")
    _Redirector.code, _Redirector.seen = (503 if failure == "http-503" else 302), []
    httpd = http.server.HTTPServer(("127.0.0.1", 0), _Redirector)
    threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
    real_post = substrate_module._coordinator_post
    sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa)
        b, _fb = _agent(store, sb)
        _ab, tok = a.read(REF)
        b.read(REF)  # B is SHARED@v1 so it can bump the coordinator
        material = [sa._mint_nonce, sa._principal]
        _Redirector.location = f"http://127.0.0.1:1/{''.join(material)}"
        answering = CoordinatorEndpoint(
            port=refusing_port() if failure == "unreachable" else httpd.server_address[1],
            bearer=sa._endpoint.bearer,
        )
        fake_a.script_unknown(landed=True)  # A's substrate write landed (b"v2")
        fake_a.reconcile_hook = lambda: sb.commit_cas(REF, expected_version=1, content_hash=_sha256(b"v2"))
        sent: list[str] = []

        def fail_the_check(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
            if payload.get("session_id") != sa.session_id:
                return real_post(endpoint, path, payload, **kwargs)
            if path == "/hooks/post-edit-cas" or not sent:
                sent.extend([path] if path == "/hooks/post-edit-cas" else [])
                return real_post(endpoint, path, payload, **kwargs)
            sent.append(path)
            if failure == "degraded":
                return {"status": "fresh", "version": 2, "degraded": True}
            if failure == "principal-refused":
                return real_post(endpoint, path, payload, extra_headers={_PRINCIPAL_HEADER: "X" * 43})
            if failure == "redirect-none":
                kwargs["extra_headers"] = None
            return real_post(answering, path, payload, **kwargs)

        monkeypatch.setattr(substrate_module, "_coordinator_post", fail_the_check)
        with pytest.raises(CommitUnconfirmed) as raised:
            a.commit(REF, expected_token=tok, new_bytes=b"v2")

        assert sent[:2] == ["/hooks/post-edit-cas", "/hooks/pre-read"], "control: the bump, then the check"
        assert store.get(REF)[0] == b"v2", "control: the substrate write landed"
        assert len(fake_a.cas_calls) == 1, "a landed write is never re-driven"
        if failure.startswith("redirect") or failure == "http-503":
            assert _Redirector.seen == ["/hooks/pre-read"], "control: the check was answered there"
        if failure == "principal-refused":
            assert str(raised.value) == _PRINCIPAL_REFUSED_AFTER.format(
                landed=_CONVERGED.format(ref=REF), reason="caller_principal_foreign"
            )
            observer = _session(tmp_path, fast_cfg)
            assert observer.pre_read(REF, None).version == 2, "the peer's identical bump advanced it"
        rendered = "".join(traceback.format_exception(raised.value))
        assert all(isinstance(m, str) and m for m in material), "control: real values to look for"
        assert not [m for m in material if m in rendered], "a nonce or principal reached the error"
        assert "127.0.0.1:1/" not in rendered, "the Location reached the error"
    finally:
        httpd.shutdown()
        httpd.server_close()
        stop_coordinator(tmp_path)


@requires_openssl
@pytest.mark.parametrize("leg", ["bump", "pre-read"])
def test_a_tls_failure_on_the_bump_after_the_substrate_write_is_the_bump_legs_unknown(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, leg: str,
) -> None:
    """One leg's request goes to an ``https://`` endpoint whose certificate
    does not verify against the system trust store, which fails that request
    as ``TlsVerificationFailed`` before it is sent. On the bump, after the
    substrate write landed, that is the bump leg's unknown —
    ``CommitUnconfirmed``, never re-driven — whose message says what
    happened; the verification failure is its cause. Before, the
    ``TlsVerificationFailed`` escaped after the write had landed.
    ``pre-read`` is the control leg: failed before the substrate is touched,
    the trust refusal stands, with nothing written. (This used to reach TLS
    through an ``https://`` proxy in the environment; coordinator requests
    now skip any configured proxy, so the endpoint itself is https here.)"""
    from ccs.core.exceptions import TlsVerificationFailed

    (tmp_path / "certs").mkdir()
    tls = _start_tls_server(_mint_bundle(tmp_path / "certs"), _make_handler_class())
    store = _FakeStore()
    store.seed(REF, b"v1")
    real_post = substrate_module._coordinator_post
    over_tls = "/hooks/post-edit-cas" if leg == "bump" else "/hooks/pre-read"
    sa = _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa)
        _bytes, tok = a.read(REF)

        def to_an_unverifiable_endpoint(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
            if path != over_tls:
                return real_post(endpoint, path, payload, **kwargs)
            # The test CA is in no system trust store, and no CA file is named.
            unverifiable = dataclasses.replace(
                endpoint, scheme="https", port=tls.port, ca_file=None
            )
            return real_post(unverifiable, path, payload, **kwargs)

        monkeypatch.setattr(substrate_module, "_coordinator_post", to_an_unverifiable_endpoint)
        with pytest.raises(CoherenceError) as raised:
            a.commit(REF, expected_token=tok, new_bytes=b"v2")

        assert tls.handler_cls.seen_authorizations == [], "nothing was sent past the handshake"
        if leg == "bump":
            assert isinstance(raised.value, CommitUnconfirmed), type(raised.value)
            assert str(raised.value) == _TLS_FAILED_AFTER.format(landed=_LANDED.format(ref=REF))
            assert isinstance(raised.value.__cause__, TlsVerificationFailed)
            assert store.get(REF)[0] == b"v2", "control: the substrate write landed"
            assert len(fake_a.cas_calls) == 1, "a landed write is never re-driven"
        else:
            assert isinstance(raised.value, TlsVerificationFailed), type(raised.value)
            assert store.get(REF)[0] == b"v1" and fake_a.cas_calls == []
    finally:
        tls.shutdown()
        stop_coordinator(tmp_path)


# --- caller principal (caller-principal plan, U5) ----------------------------
#
# The substrate session is a long-lived caller holding its principal in memory.
# Unlike CoherentVolume (whose re-mint keeps the session, KTD14), its
# reacquire() mints a NEW session id — so a reacquire is a new identity and
# claims its own principal; the commit route requires it.

_PRINCIPAL_HEADER = "Coherence-Caller-Principal"  # frozen duplicate of the wire name


def test_the_session_presents_its_principal_and_a_reacquire_claims_a_new_one(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every request presents the principal bound to the CURRENT session id —
    the commit route refuses one that does not — and a reacquire, which mints
    a new session, claims a new principal rather than reusing the old one
    (which would be foreign to the new session and refused). Commits land
    before and after the reacquire."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    seen: list[tuple[str, str, object]] = []
    real_post = substrate_module._coordinator_post

    def spy(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
        headers = kwargs.get("extra_headers") or {}
        seen.append((path, payload["session_id"], headers.get(_PRINCIPAL_HEADER)))
        return real_post(endpoint, path, payload, **kwargs)

    monkeypatch.setattr(substrate_module, "_coordinator_post", spy)
    sa = _session(tmp_path, fast_cfg)
    try:
        a, _fa = _agent(store, sa)
        _bytes, tok = a.read(REF)
        a.commit(REF, expected_token=tok, new_bytes=b"v2")
        first = sa._principal
        a.reacquire(REF)
        _bytes, tok = a.read(REF)
        a.commit(REF, expected_token=tok, new_bytes=b"v3")
        second = sa._principal

        assert first and second and first != second
        by_session: dict[str, set] = {}
        for _path, sid, principal in seen:
            by_session.setdefault(sid, set()).add(principal)
        assert len(by_session) == 2
        assert sorted(map(frozenset, by_session.values()), key=str) == sorted(
            [frozenset({first}), frozenset({second})], key=str
        )
        assert store.get(REF)[0] == b"v3"
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize("outcome", ["refused", "unconfirmed"])
def test_a_claim_that_does_not_bind_fails_closed(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, outcome: str
) -> None:
    """Fail-closed like every other coordinator failure on this client: a claim
    that did not bind raises at construction instead of running a session
    whose commits the coordinator would refuse. Both are answers, so neither
    is "coordinator unreachable": a refusal is typed as one, and an answered
    "unconfirmed" keeps the plain error."""
    from ccs.cli._coherence_client import PrincipalClaim
    from ccs.core.exceptions import CallerPrincipalRefused

    monkeypatch.setattr(
        substrate_module, "claim_caller_principal",
        lambda *_a: PrincipalClaim(outcome, detail="simulated"),  # type: ignore[arg-type]
        raising=False,
    )
    try:
        with pytest.raises(CoherenceError, match="caller principal") as raised:
            _session(tmp_path, fast_cfg)
        expected = CallerPrincipalRefused if outcome == "refused" else CoherenceError
        assert type(raised.value) is expected, type(raised.value)
    finally:
        stop_coordinator(tmp_path)


def _record_claims(monkeypatch: pytest.MonkeyPatch, nonces: list[str]) -> None:
    """Record the nonce every claim presents, forwarding it to the real claim."""
    real = substrate_module.claim_caller_principal

    def spy(endpoint, session_id, nonce):  # noqa: ANN001, ANN202
        nonces.append(nonce)
        return real(endpoint, session_id, nonce)

    monkeypatch.setattr(substrate_module, "claim_caller_principal", spy)


def test_a_reacquire_whose_claim_fails_keeps_the_previous_session_and_principal(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``reacquire`` claims for the NEW session id before adopting it: a claim
    that fails (unconfirmed — a transport blip, a watchdog-degraded claim)
    raises and leaves the previous session id, principal and nonce paired as
    they were, so the session keeps working. Before, the id was swapped first
    and the object was left naming the new session with the old session's
    principal — every later call refused as foreign until another reacquire."""
    from ccs.cli._coherence_client import PrincipalClaim

    store = _FakeStore()
    store.seed(REF, b"v1")
    sa = _session(tmp_path, fast_cfg)
    try:
        a, _fa = _agent(store, sa)
        _bytes, tok = a.read(REF)
        before = (sa.session_id, sa._principal, getattr(sa, "_mint_nonce", None))
        real = substrate_module.claim_caller_principal
        monkeypatch.setattr(
            substrate_module, "claim_caller_principal",
            lambda *_a: PrincipalClaim("unconfirmed", detail="simulated"),
        )
        with pytest.raises(CoherenceError, match="caller principal") as raised:
            sa.reacquire()
        monkeypatch.setattr(substrate_module, "claim_caller_principal", real)
        assert type(raised.value) is CoherenceError, "an answered 'unconfirmed' is not unreachable"

        assert (sa.session_id, sa._principal, getattr(sa, "_mint_nonce", None)) == before
        result = a.commit(REF, expected_token=tok, new_bytes=b"v2")
        assert result.version == 2 and store.get(REF)[0] == b"v2"
    finally:
        stop_coordinator(tmp_path)


def test_a_refused_principal_is_re_claimed_with_the_retained_nonce_and_retried_once(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A principal the coordinator does not hold for this session (as after
    its binding store was reset) is refused as foreign; the session claims
    again with the nonce it RETAINED from its own claim — never a new one —
    adopts the principal returned, and retries the refused request once. The
    read and the commit both land; nothing logs the principal or the nonce."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    nonces: list[str] = []
    _record_claims(monkeypatch, nonces)
    caplog.set_level(logging.DEBUG)
    sa = _session(tmp_path, fast_cfg)
    try:
        a, _fa = _agent(store, sa)
        bound = sa._principal
        sa._principal = "X" * 43

        _bytes, tok = a.read(REF)
        result = a.commit(REF, expected_token=tok, new_bytes=b"v2")

        assert result.version == 2
        assert len(nonces) == 2 and len(set(nonces)) == 1
        assert sa._principal == bound
        assert bound and bound not in caplog.text and nonces[0] not in caplog.text
    finally:
        stop_coordinator(tmp_path)


def test_a_definite_principal_refusal_is_typed_on_both_legs_never_commit_unconfirmed(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When the claim with the held nonce cannot cure the refusal (the session
    is bound under another nonce), the refusal surfaces as
    :class:`CallerPrincipalRefused` with the wire reason — on the read leg
    AND the commit leg. A principal refusal is definite (the coordinator
    committed nothing), so the commit leg must not call it
    ``CommitUnconfirmed``, which sends the caller into unknown-outcome
    reconciliation. Neither message carries a principal or a nonce."""
    from ccs.core.exceptions import CallerPrincipalRefused

    sa = _session(tmp_path, fast_cfg)
    try:
        bound = sa._principal
        sa._mint_nonce, sa._principal = "Z" * 43, "X" * 43
        with pytest.raises(CallerPrincipalRefused) as read_leg:
            sa.pre_read(REF, None)
        with pytest.raises(CallerPrincipalRefused) as commit_leg:
            sa.commit_cas(REF, expected_version=1, content_hash="a" * 64)

        for refusal in (read_leg.value, commit_leg.value):
            assert refusal.reason == "caller_principal_foreign"
            assert refusal.settled is True, "bound under another nonce never changes"
            assert not isinstance(refusal, CommitUnconfirmed)
            for secret in (bound, "Z" * 43, "X" * 43):
                assert secret and secret not in str(refusal)
    finally:
        stop_coordinator(tmp_path)


def test_a_refusal_whose_recovery_claim_is_unconfirmed_is_not_settled_and_the_next_request_claims_again(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The session presents a principal that is not the bound one; the request
    is refused and the recovery claim's answer is lost (a transport blip).
    The refusal raises typed but NOT settled: nothing was adopted from an
    unconfirmed claim, and the next request — refused again — claims again
    with the RETAINED nonce by itself, adopts the bound principal and lands.
    A refusal the claim answered (the bound-under-another-nonce arm, pinned
    above) is settled. Nothing rendered carries a principal or the nonce."""
    from ccs.cli._coherence_client import PrincipalClaim
    from ccs.core.exceptions import CallerPrincipalRefused

    caplog.set_level(logging.DEBUG)
    sa = _session(tmp_path, fast_cfg)
    try:
        bound, nonce = sa._principal, sa._mint_nonce
        assert bound and nonce, "control: the session claimed at construction"
        sa._principal = "X" * 43
        real = substrate_module.claim_caller_principal
        nonces: list[str] = []

        def lossy(endpoint, session_id, presented_nonce):  # noqa: ANN001, ANN202
            nonces.append(presented_nonce)
            claim = real(endpoint, session_id, presented_nonce)
            assert claim.outcome == "bound", "control: the lost claim really answered"
            if len(nonces) == 1:
                return PrincipalClaim("unconfirmed", detail="answer lost")
            return claim

        monkeypatch.setattr(substrate_module, "claim_caller_principal", lossy)

        with pytest.raises(CallerPrincipalRefused) as raised:
            sa.pre_read(REF, None)

        assert raised.value.reason == "caller_principal_foreign"
        assert raised.value.settled is False, "an unconfirmed recovery claim is not a settled refusal"
        assert sa._principal == "X" * 43, "a principal was adopted from an unconfirmed claim"
        assert nonces == [nonce], "the recovery claim presented the retained nonce"

        result = sa.pre_read(REF, None)

        assert result.version >= 0 and result.stale_denied is False
        assert nonces == [nonce, nonce], "the next request claimed again by itself, same nonce"
        assert sa._principal == bound
        rendered = str(raised.value) + caplog.text
        for secret in (bound, nonce, "X" * 43):
            assert secret not in rendered, "a principal or nonce was rendered"
    finally:
        stop_coordinator(tmp_path)


# --- a principal refusal of the bump, after the substrate write landed ---------


def test_a_bump_refused_for_its_principal_after_the_substrate_write_is_the_bump_legs_unknown(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """The substrate CAS lands; then the coordinator refuses the bump for its
    caller principal and recovery cannot cure it (the session is bound under
    a nonce this client no longer holds). The refusal itself is definite —
    the coordinator recorded NOTHING of this write — but the commit is not:
    the substrate holds the new bytes while the coordinator is behind them,
    the very state an unconfirmed bump leaves. So it goes through the bump
    leg's existing handling and surfaces as ``CommitUnconfirmed`` (re-read;
    retry only if absent; never re-drive), whose message says the substrate
    write landed and the coordinator recorded no bump from it, with the typed
    refusal as its cause.

    Raised bare, the refusal would invite its own recovery — a refused request
    changed nothing, so resend it once the principal is right — and that
    re-drives a commit whose substrate write already landed: the last arm
    shows the resend reporting this writer's own write as a conflict."""
    from ccs.core.exceptions import CallerPrincipalRefused

    store = _FakeStore()
    store.seed(REF, b"v1")
    sa = _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa)
        _bytes, tok = a.read(REF)
        bound, nonce = sa._principal, sa._mint_nonce
        # No principal, and a nonce the session was not bound with: the read
        # leg (accept class) is admitted, the bump (require class) is refused
        # as absent, and claiming again with this nonce is refused as claimed.
        sa._principal, sa._mint_nonce = None, "Z" * 43

        with pytest.raises(CommitUnconfirmed) as raised:
            a.commit(REF, expected_token=tok, new_bytes=b"v2")

        assert not isinstance(raised.value, CallerPrincipalRefused)
        cause = raised.value.__cause__
        assert isinstance(cause, CallerPrincipalRefused)
        assert cause.reason == "caller_principal_absent"
        message = str(raised.value)
        assert message == _PRINCIPAL_REFUSED_AFTER.format(
            landed=_LANDED.format(ref=REF), reason="caller_principal_absent"
        )
        for secret in (bound, nonce, "Z" * 43):
            assert secret and secret not in message
        assert store.get(REF)[0] == b"v2", "the substrate write is durable"
        assert len(fake_a.cas_calls) == 1, "a landed write is never re-driven"
        observer = _session(tmp_path, fast_cfg)
        assert observer.pre_read(REF, None).version == 1, "no bump was recorded from this write"

        sa._principal, sa._mint_nonce = bound, nonce
        with pytest.raises(CasVersionConflict):
            a.commit(REF, expected_token=tok, new_bytes=b"v2")
    finally:
        stop_coordinator(tmp_path)


def test_a_reacquire_adopts_the_nonce_its_claim_presented_with_the_session_id(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A successful reacquire adopts the new session id, its principal AND the
    nonce its claim presented — together. The nonce is what recovery claims
    again with: one kept from the previous session would be presented for a
    session it never bound, refused as ``caller_principal_claimed``, and the
    session would stay refused for good once its store was reset. Here the
    principal is made stale after the reacquire (as a reset leaves it) and the
    next request recovers with the reacquire's nonce and lands."""
    claims: list[tuple[str, str]] = []
    real = substrate_module.claim_caller_principal

    def spy(endpoint, session_id, nonce):  # noqa: ANN001, ANN202
        claims.append((session_id, nonce))
        return real(endpoint, session_id, nonce)

    monkeypatch.setattr(substrate_module, "claim_caller_principal", spy)
    store = _FakeStore()
    store.seed(REF, b"v1")
    sa = _session(tmp_path, fast_cfg)
    try:
        a, _fa = _agent(store, sa)
        _first_session, first_nonce = claims[0]
        a.reacquire(REF)
        new_session, new_nonce = claims[1]
        assert new_nonce != first_nonce
        assert (sa.session_id, sa._mint_nonce) == (new_session, new_nonce)

        sa._principal = "X" * 43
        _bytes, tok = a.read(REF)
        result = a.commit(REF, expected_token=tok, new_bytes=b"v2")

        assert result.version == 2 and store.get(REF)[0] == b"v2"
        assert claims[2:] == [(new_session, new_nonce)]
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize("scenario", ["the_claim_echoes", "the_retry_echoes"])
def test_no_coordinator_supplied_text_reaches_what_the_session_raises(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, scenario: str
) -> None:
    """A coordinator that echoes the nonce and principal it was sent in every
    free-text field — a claim's ``reason``/``detail``/``error``, a refusal's
    ``error``/``detail``, the status line's reason phrase — cannot get either
    into what the session raises on its claim and recovery paths: only a
    reason from the frozen vocabulary is repeated (anything else reads
    ``unrecognised``), and a failed request is reported by its status code."""
    import io
    import json
    import urllib.error

    from ccs.cli import _coherence_client

    sa = _session(tmp_path, fast_cfg)
    try:
        adopted = "Q" * 43
        held = (sa._principal, sa._mint_nonce, adopted)
        echo = " ".join(held)  # type: ignore[arg-type]
        real_claim_post = _coherence_client.post

        def claim_echoes(endpoint, path, body, **kwargs):  # noqa: ANN001, ANN003, ANN202
            if path != "/principal/claim":
                return real_claim_post(endpoint, path, body, **kwargs)
            if scenario == "the_retry_echoes":
                return {"ok": True, "principal": adopted}
            return {"ok": False, "reason": echo, "detail": echo, "error": echo}

        monkeypatch.setattr(_coherence_client, "post", claim_echoes)

        def error(status: int, body: dict) -> urllib.error.HTTPError:
            raw = io.BytesIO(json.dumps(body).encode())
            return urllib.error.HTTPError("/hooks/pre-read", status, echo, {}, raw)  # type: ignore[arg-type]

        answers = [
            error(400, {"error": echo, "detail": echo, "reason": "caller_principal_foreign"}),
            error(500, {"error": echo, "detail": echo}),
        ]
        real_post = substrate_module._coordinator_post

        def answering(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
            if path == "/hooks/pre-read":
                raise answers.pop(0)
            return real_post(endpoint, path, payload, **kwargs)

        monkeypatch.setattr(substrate_module, "_coordinator_post", answering)

        reported: list[str] = []
        with pytest.raises(CoherenceError) as raised:
            sa.pre_read(REF, None)
        reported.append(f"{type(raised.value).__name__}: {raised.value}")
        if scenario == "the_claim_echoes":
            with pytest.raises(CoherenceError) as raised_again:
                sa.reacquire()
            reported.append(f"{type(raised_again.value).__name__}: {raised_again.value}")
            assert all("unrecognised" in r for r in reported), reported
        else:
            assert "HTTP 500" in reported[0], reported
        for secret in held:
            assert secret and secret not in " ".join(reported)
    finally:
        stop_coordinator(tmp_path)


# --- the retry bound and the reason a second refusal carries -------------------


def _refuse_pre_read(
    monkeypatch: pytest.MonkeyPatch, reasons: list[str], sent: list[str | None]
) -> None:
    """Every ``/hooks/pre-read`` is refused for its principal, the n-th with
    ``reasons[n % len(reasons)]``; records the principal each one presented.
    Every other request goes to the coordinator."""
    import io
    import json
    import urllib.error

    real_post = substrate_module._coordinator_post

    def refusing(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
        if path != "/hooks/pre-read":
            return real_post(endpoint, path, payload, **kwargs)
        sent.append((kwargs.get("extra_headers") or {}).get(_PRINCIPAL_HEADER))
        reason = reasons[(len(sent) - 1) % len(reasons)]
        body = io.BytesIO(json.dumps({"error": "refused", "reason": reason}).encode())
        raise urllib.error.HTTPError(path, 400, "Bad Request", {}, body)  # type: ignore[arg-type]

    monkeypatch.setattr(substrate_module, "_coordinator_post", refusing)


def test_a_request_refused_again_after_recovery_is_retried_exactly_once(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The substrate session's twin of the volume's bound: refused as
    ``caller_principal_absent``, recovered (the claim with the held nonce
    returns a principal that differs from the one presented), and refused
    AGAIN as ``caller_principal_foreign`` — the request is retried exactly
    ONCE after exactly ONE claim, and the typed refusal carries the SECOND
    refusal's reason and says it was refused again. A session that kept
    re-claiming would turn one refused request into an unbounded loop."""
    from ccs.cli._coherence_client import PRINCIPAL_REFUSED_AGAIN, PrincipalClaim
    from ccs.core.exceptions import CallerPrincipalRefused

    sa = _session(tmp_path, fast_cfg)
    try:
        claims: list[str] = []

        def always_a_new_principal(_endpoint, _sid, nonce):  # noqa: ANN001, ANN202
            claims.append(nonce)
            return PrincipalClaim("bound", principal=f"{len(claims):043d}")

        monkeypatch.setattr(substrate_module, "claim_caller_principal", always_a_new_principal)
        sent: list[str | None] = []
        _refuse_pre_read(monkeypatch, ["caller_principal_absent", "caller_principal_foreign"], sent)
        held = sa._principal

        with pytest.raises(CallerPrincipalRefused) as raised:
            sa.pre_read(REF, None)

        assert sent == [held, "1".zfill(43)], "the refused request, then ONE retry under the new principal"
        assert claims == [sa._mint_nonce]
        assert raised.value.reason == "caller_principal_foreign"
        assert raised.value.settled is True, "refused again after a claim that answered is settled"
        assert "(caller_principal_foreign)" in str(raised.value)
        assert PRINCIPAL_REFUSED_AGAIN in str(raised.value)
    finally:
        stop_coordinator(tmp_path)


def test_no_coordinator_supplied_text_rides_the_chain_of_what_the_session_raises(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The read is refused, recovery adopts a new principal, and the retry is
    answered 500 with the held principal, the nonce and the adopted principal
    as the status line's reason phrase. The raised error names the status
    only — and nothing on its CHAIN carries the phrase, so a traceback prints
    no principal or nonce either."""
    import io
    import json
    import traceback
    import urllib.error

    from ccs.cli import _coherence_client

    sa = _session(tmp_path, fast_cfg)
    try:
        adopted = "Q" * 43
        held = (sa._principal, sa._mint_nonce, adopted)
        echo = " ".join(held)  # type: ignore[arg-type]
        real_claim_post = _coherence_client.post

        def claim_binds(endpoint, path, body, **kwargs):  # noqa: ANN001, ANN003, ANN202
            if path == "/principal/claim":
                return {"ok": True, "principal": adopted}
            return real_claim_post(endpoint, path, body, **kwargs)

        monkeypatch.setattr(_coherence_client, "post", claim_binds)
        statuses = [400, 500]
        real_post = substrate_module._coordinator_post

        def answering(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
            if path != "/hooks/pre-read":
                return real_post(endpoint, path, payload, **kwargs)
            status = statuses.pop(0)
            body = {"reason": "caller_principal_foreign"} if status == 400 else {"error": echo}
            raw = io.BytesIO(json.dumps(body).encode())
            raise urllib.error.HTTPError(path, status, echo, {}, raw)  # type: ignore[arg-type]

        monkeypatch.setattr(substrate_module, "_coordinator_post", answering)

        with pytest.raises(CoherenceError) as raised:
            sa.pre_read(REF, None)

        rendered = "".join(traceback.format_exception(raised.value))
        assert "HTTP 500" in rendered, "control: the retried request was the one answered 500"
        for secret in held:
            assert secret and secret not in rendered
    finally:
        stop_coordinator(tmp_path)


# --- the coordinator answers a pre-read with its failure envelope --------------
#
# The coordinator answers a pre-read it could not decide as HTTP 200 ``{ok:
# false, reason: "internal: <Type>"}``: the caller-principal gate's store read
# raising (a bound session whose binding is not cached, which is what a
# coordinator restart leaves, under a locked registry) or the pre-read work body
# raising. That answer confirms nothing: no version, no deny, no recorded hash.
# The substrate session presents its principal on every request, so a cold
# cache sends its every pre-read through the gate's store read.

#: FROZEN duplicate of the reason the coordinator's failure envelope carries
#: for the registry's own transient error (only the exception's type).
_INTERNAL_OPERATIONAL_ERROR = "internal: OperationalError"


def _fail_the_next(
    server, monkeypatch: pytest.MonkeyPatch, route: str = "/hooks/pre-read"
) -> None:
    """Make the coordinator answer the next request on ``route`` any session
    sends with its failure envelope, from the gate: the principal cache is
    emptied (a restart) and the one store read that follows raises (a locked
    registry). Every other request, before and after, is answered as usual."""
    import sqlite3

    real_post = substrate_module._coordinator_post
    real_lookup = server.registry.get_caller_principal
    armed = [True]
    lookup_fails = [False]

    def lookup(identity):  # noqa: ANN001, ANN202
        if lookup_fails[0]:
            lookup_fails[0] = False
            raise sqlite3.OperationalError("database is locked")
        return real_lookup(identity)

    def post(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
        if path == route and armed[0]:
            armed[0] = False
            with server.service._caller_principal_lock:
                server.service._caller_principals.clear()
            lookup_fails[0] = True
        return real_post(endpoint, path, payload, **kwargs)

    monkeypatch.setattr(server.registry, "get_caller_principal", lookup)
    monkeypatch.setattr(substrate_module, "_coordinator_post", post)


def test_a_read_answered_with_the_failure_envelope_fails_closed(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A read whose pre-read the coordinator answers with its failure envelope
    raises ``CoordinatorFailed``, as the volume's strict reads do, naming the
    envelope's reason, and records no observed hash. It is not a deny
    (``StaleView``): nothing was decided about this reader's view.

    Prevents the answer passing as a clean pre-read: version 0, no deny, so
    the read returned bytes whose registration nobody confirmed. Also
    prevents the two bindings typing one answer differently (#259)."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    server = serve_in_process(tmp_path, "substrate-read-envelope", tracked="workspace/**")
    try:
        sa = _session(tmp_path, fast_cfg)
        a, _fake = _agent(store, sa)
        _fail_the_next(server, monkeypatch)

        with pytest.raises(CoherenceError) as raised:
            a.read(REF)

        assert type(raised.value) is CoordinatorFailed, type(raised.value)
        assert _INTERNAL_OPERATIONAL_ERROR in str(raised.value)
        assert REF in str(raised.value)
        assert REF not in a._observed_hash, "an observed hash was recorded for an unconfirmed read"
    finally:
        server.shutdown()


def test_a_commit_whose_pre_read_is_answered_with_the_failure_envelope_writes_nothing(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A commit whose pre-read the coordinator answers with its failure
    envelope raises before the substrate is touched.

    Prevents a double-applied write: the envelope read as a clean pre-read
    skipped the peer-invalidation deny and seeded the bump with version 0, so
    the substrate write landed, the bump then lost with ``version_mismatch``,
    and the caller got ``CasVersionConflict``, whose text says no write
    landed. A caller that re-merges and retries applies the write twice."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    server = serve_in_process(tmp_path, "substrate-commit-envelope", tracked="workspace/**")
    try:
        sa = _session(tmp_path, fast_cfg)
        a, fake = _agent(store, sa)
        _bytes, token = a.read(REF)
        _fail_the_next(server, monkeypatch)

        with pytest.raises(CoherenceError) as raised:
            a.commit(REF, expected_token=token, new_bytes=b"v2")

        # Nothing has landed yet, so it is the read leg's typed failure (#259),
        # never CommitUnconfirmed, which would send the caller to reconcile a
        # write that never happened.
        assert type(raised.value) is CoordinatorFailed, type(raised.value)
        assert _INTERNAL_OPERATIONAL_ERROR in str(raised.value)
        assert fake.cas_calls == [], "the substrate was written on an unconfirmed pre-read"
        assert store.get(REF)[0] == b"v1"
    finally:
        server.shutdown()


def test_a_reacquire_answered_with_the_failure_envelope_raises_coordinator_failed(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A reacquire whose re-read the coordinator answers with its failure
    envelope raises ``CoordinatorFailed``, as a read does (#259): it is a read
    leg, and nothing was written."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    server = serve_in_process(tmp_path, "substrate-reacquire-envelope", tracked="workspace/**")
    try:
        sa = _session(tmp_path, fast_cfg)
        a, _fake = _agent(store, sa)
        a.read(REF)
        _fail_the_next(server, monkeypatch)

        with pytest.raises(CoherenceError) as raised:
            a.reacquire(REF)

        assert type(raised.value) is CoordinatorFailed, type(raised.value)
        assert _INTERNAL_OPERATIONAL_ERROR in str(raised.value)
    finally:
        server.shutdown()


#: What the status answers below carry as their reason phrase and body; the
#: session reports a status by its code alone.
_ANSWERED_TEXT = "text-the-coordinator-answered-with"


def _answer_after_the_work(monkeypatch: pytest.MonkeyPatch, route: str, status: int) -> None:
    """Answer every request on ``route`` with HTTP ``status`` once the
    coordinator has run it, as its dispatcher does for a handler that raised
    after its work, or a gateway after it forwarded; send every other request
    on as usual."""
    import io
    import json
    import urllib.error

    real_post = substrate_module._coordinator_post

    def post(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
        answer = real_post(endpoint, path, payload, **kwargs)
        if path != route:
            return answer
        raw = io.BytesIO(json.dumps({"error": _ANSWERED_TEXT}).encode())
        raise urllib.error.HTTPError(path, status, _ANSWERED_TEXT, {}, raw)  # type: ignore[arg-type]

    monkeypatch.setattr(substrate_module, "_coordinator_post", post)


@pytest.mark.parametrize("status", [500, 502, 503])
@pytest.mark.parametrize("call", ["read", "reacquire", "commit"])
def test_a_read_leg_answered_with_a_5xx_raises_coordinator_failed(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch,
    call: str, status: int,
) -> None:
    """A pre-read answered with an HTTP 5xx raises ``CoordinatorFailed``, as
    the same coordinator failure does when it arrives as the failure envelope,
    and as the volume's strict reads do (#433): the read, the reacquire, and
    the commit's pre-read, which is sent before the substrate is touched, so
    nothing is written. The text names the request and its status, and
    nothing the answer carried. Before, it raised the plain fail-closed
    ``CoherenceError``."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    server = serve_in_process(tmp_path, f"substrate-read-5xx-{call}-{status}", tracked="workspace/**")
    try:
        sa = _session(tmp_path, fast_cfg)
        a, fake = _agent(store, sa)
        _bytes, token = a.read(REF)
        _answer_after_the_work(monkeypatch, "/hooks/pre-read", status)

        with pytest.raises(CoherenceError) as raised:
            if call == "read":
                a.read(REF)
            elif call == "reacquire":
                a.reacquire(REF)
            else:
                a.commit(REF, expected_token=token, new_bytes=b"v2")

        assert type(raised.value) is CoordinatorFailed, type(raised.value)
        assert str(raised.value) == f"coordinator /hooks/pre-read failed (fail-closed): HTTP {status}"
        assert _ANSWERED_TEXT not in "".join(traceback.format_exception(raised.value))
        assert fake.cas_calls == [], "the substrate was written on an unconfirmed pre-read"
        assert store.get(REF)[0] == b"v1"
    finally:
        server.shutdown()


@pytest.mark.parametrize(("route", "status"), [("/hooks/pre-read", 400), ("/hooks/post-edit-cas", 500)])
def test_a_status_that_is_not_a_read_legs_5xx_keeps_its_error(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch,
    route: str, status: int,
) -> None:
    """Control: a 4xx on the read leg is a definite refusal and keeps the
    plain error; a 5xx on the bump, sent after the substrate write landed,
    keeps ``CommitUnconfirmed``, because the bytes are on the substrate
    whatever the coordinator did."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    server = serve_in_process(tmp_path, f"substrate-status-{status}", tracked="workspace/**")
    try:
        sa = _session(tmp_path, fast_cfg)
        a, _fake = _agent(store, sa)
        _bytes, token = a.read(REF)
        _answer_after_the_work(monkeypatch, route, status)

        with pytest.raises(CoherenceError) as raised:
            a.commit(REF, expected_token=token, new_bytes=b"v2")

        expected = CommitUnconfirmed if route == "/hooks/post-edit-cas" else CoherenceError
        assert type(raised.value) is expected, type(raised.value)
        assert f"HTTP {status}" in str(raised.value)
        if expected is CommitUnconfirmed:
            # An answer has no transport error below it: the request's own is the cause.
            assert str(raised.value.__cause__) == f"coordinator {route} failed (fail-closed): HTTP {status}"
    finally:
        server.shutdown()


@pytest.mark.parametrize(
    "answer",
    [
        {"ok": False, "reason": "internal error: registry busy"},
        {"ok": False, "reason": "x internal: y"},
        {"ok": False},
    ],
    ids=["prose", "prefix-mid-string", "no-reason"],
)
def test_a_read_answered_ok_false_outside_the_envelope_stays_untyped(
    tmp_path: Path,
    fast_cfg: LifecycleConfig,
    monkeypatch: pytest.MonkeyPatch,
    answer: dict[str, object],
) -> None:
    """Only a reason that starts with the envelope's exact prefix is typed. A
    pre-read answered ``ok: false`` with any other reason (what a coordinator
    that answers prose sends for a definite reject), or with none, keeps the
    read leg's untyped fail-closed error: ``CoordinatorFailed`` names a retry,
    which must never be offered for a definite reject."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    server = serve_in_process(tmp_path, "substrate-read-prose", tracked="workspace/**")
    try:
        sa = _session(tmp_path, fast_cfg)
        a, _fake = _agent(store, sa)
        real_post = substrate_module._coordinator_post

        def post(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
            if path == "/hooks/pre-read":
                return answer
            return real_post(endpoint, path, payload, **kwargs)

        monkeypatch.setattr(substrate_module, "_coordinator_post", post)
        with pytest.raises(CoherenceError) as raised:
            a.read(REF)

        assert type(raised.value) is CoherenceError, type(raised.value)
    finally:
        server.shutdown()


def test_a_converged_commit_that_cannot_check_the_coordinators_hash_is_unconfirmed(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A converged write whose bump lost to a peer checks whether the
    coordinator already holds its hash. When that check's pre-read is answered
    with the failure envelope the outcome is unknown, so the commit raises
    ``CommitUnconfirmed``: the bytes have landed and the bump was not proven.

    Prevents a COMPLETE nobody verified: the envelope carries no
    ``hash_differs``, which read as "the hashes match", so the commit reported
    itself converged and complete."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    server = serve_in_process(tmp_path, "substrate-converge-envelope", tracked="workspace/**")
    try:
        sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
        a, fake_a = _agent(store, sa)
        b, _fb = _agent(store, sb)
        _ab, a_tok = a.read(REF)
        _bb, _b_tok = b.read(REF)
        intended = _sha256(b"v2")

        def peer_bumps_first_then_the_check_fails() -> None:
            sb.commit_cas(REF, expected_version=1, content_hash=intended)
            _fail_the_next(server, monkeypatch)

        fake_a.script_unknown(landed=True)
        fake_a.reconcile_hook = peer_bumps_first_then_the_check_fails

        with pytest.raises(CommitUnconfirmed) as raised:
            a.commit(REF, expected_token=a_tok, new_bytes=b"v2")

        assert _INTERNAL_OPERATIONAL_ERROR in str(raised.value)
        assert len(fake_a.cas_calls) == 1, "a landed write was re-driven"
    finally:
        server.shutdown()


def _registered_with_no_content(session: SubstrateCoordinatorSession, store: _FakeStore) -> None:
    """The key's first touch is a write claim that ended without a commit, so
    the coordinator learned the key and no content, and no read adds any."""
    _claim_the_write(session, release=True)


def _registered_by_a_lost_commit(session: SubstrateCoordinatorSession, store: _FakeStore) -> None:
    """The key's first touch is a commit whose session never read it and whose
    substrate write lost. The next read records the content of the key."""
    first, _fake = _agent(store, session)
    with pytest.raises(CasVersionConflict):
        first.commit(REF, expected_token="tok-stale", new_bytes=b"lost")


def _registered_with_the_placeholder(session: SubstrateCoordinatorSession, store: _FakeStore) -> None:
    session.pre_read(REF, "f" * 64)


#: Whether the key is under a strict policy, how it was registered, and whether
#: the coordinator can say if it records the bytes of a converged write whose
#: bump was refused. The recorded rows hold the bytes this write replaced, so
#: there it does say no.
_CONVERGED_ON = [
    pytest.param(True, _registered_with_no_content, False, id="strict-no-content"),
    pytest.param(False, _registered_with_no_content, False, id="warn-no-content"),
    pytest.param(False, _registered_with_the_placeholder, False, id="warn-placeholder"),
    pytest.param(True, _registered_by_a_lost_commit, True, id="strict-content-from-the-read"),
    pytest.param(False, _registered_by_a_lost_commit, True, id="warn-content-from-the-read"),
    pytest.param(True, None, True, id="strict-recorded"),
    pytest.param(False, None, True, id="warn-recorded"),
]


@pytest.mark.parametrize(("strict", "register", "can_tell"), _CONVERGED_ON)
def test_a_converged_write_is_complete_only_when_the_coordinator_says_it_records_the_bytes(
    tmp_path: Path, fast_cfg: LifecycleConfig, strict: bool,
    register: Callable[[SubstrateCoordinatorSession, _FakeStore], None] | None, can_tell: bool,
) -> None:
    """The bytes landed and the bump was refused. A key the coordinator records
    no content for compares with nothing, which read as "it holds my bytes",
    so the commit reported itself complete with no bump recorded, no peer told
    and the version unmoved. Only a recorded match completes the commit now;
    the message says whether the coordinator recorded other bytes or cannot
    tell."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    server = serve_in_process(tmp_path, "substrate-no-content", tracked="workspace/**", strict=strict)
    try:
        first, sa, other = (_session(tmp_path, fast_cfg) for _ in range(3))
        if register is not None:
            register(first, store)
        a, fake_a = _agent(store, sa)
        _bytes, token = a.read(REF)
        fake_a.script_unknown(landed=True)
        fake_a.reconcile_hook = lambda: _claim_the_write(other, release=True)

        with pytest.raises(CommitUnconfirmed) as raised:
            a.commit(REF, expected_token=token, new_bytes=b"v2")

        landed = _CONVERGED.format(ref=REF)
        assert str(raised.value) == (
            _NOT_RECORDED_AFTER.format(landed=landed)
            if can_tell
            else _CANNOT_TELL_AFTER.format(landed=landed, why="content_claim_absent")
        )
        assert recorded_version(server, REF) == 1, "control: no bump was recorded"
        assert (store.get(REF)[0], len(fake_a.cas_calls)) == (b"v2", 1)
    finally:
        server.shutdown()


def test_a_converged_write_is_complete_when_its_hash_is_recorded_in_uppercase(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """The coordinator keeps a hash as it was sent, and the basis check compares
    it as text. A client that sent these bytes' hash in uppercase recorded these
    bytes all the same, so this is not a conflict to re-merge."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    server = serve_in_process(tmp_path, "substrate-uppercase", tracked="workspace/**")
    try:
        sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
        a, fake_a = _agent(store, sa)
        _bytes, token = a.read(REF)
        sb.pre_read(REF, _sha256(b"v1"))
        fake_a.script_unknown(landed=True)
        fake_a.reconcile_hook = lambda: sb.commit_cas(REF, expected_version=1, content_hash=_sha256(b"v2").upper())

        result = a.commit(REF, expected_token=token, new_bytes=b"v2")

        assert (result.converged, result.version, recorded_version(server, REF)) == (True, 2, 2)
    finally:
        server.shutdown()


_CANNOT_TELL_AFTER = _RECORD_UNKNOWN_AFTER + "the coordinator cannot say whether it records these bytes ({why})"


def test_a_commit_between_the_two_requests_of_the_completeness_check_is_unconfirmed(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A byte-identical peer completed this write, and another commit follows
    before the check asks about the version it read. The answer is about a
    version that is gone, so it is not a yes."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    server = serve_in_process(tmp_path, "substrate-moved-between", tracked="workspace/**")
    try:
        sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
        a, fake_a = _agent(store, sa)
        _bytes, token = a.read(REF)
        sb.pre_read(REF, _sha256(b"v1"))
        real_post = substrate_module._coordinator_post

        def another_commit_first(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
            if path == "/basis/check":
                sb.commit_cas(REF, expected_version=2, content_hash=_sha256(b"v3"))
            return real_post(endpoint, path, payload, **kwargs)

        monkeypatch.setattr(substrate_module, "_coordinator_post", another_commit_first)
        fake_a.script_unknown(landed=True)
        fake_a.reconcile_hook = lambda: sb.commit_cas(REF, expected_version=1, content_hash=_sha256(b"v2"))

        with pytest.raises(CommitUnconfirmed) as raised:
            a.commit(REF, expected_token=token, new_bytes=b"v2")

        assert str(raised.value) == _CANNOT_TELL_AFTER.format(
            landed=_CONVERGED.format(ref=REF), why="version_moved"
        )
        assert recorded_version(server, REF) == 3, "control: both commits were recorded"
    finally:
        server.shutdown()


@pytest.mark.parametrize(
    ("answer", "why"),
    [
        ({"ok": False, "reason": "internal: OperationalError"}, "no answer to the check"),
        ({"status": "ok"}, "no answer to the check"),
        ({"answer": "hold", "moved": [], "reason": "version_unconfirmed", "degraded": True}, "version_unconfirmed"),
    ],
    ids=["failure-envelope", "another-service", "degraded"],
)
def test_an_answer_that_does_not_compare_the_bytes_leaves_a_converged_write_unconfirmed(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, answer: dict[str, object], why: str
) -> None:
    """HTTP 200 with a body that is no comparison: the coordinator failed, was
    busy, or something else answered. None of them is a yes."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    server = serve_in_process(tmp_path, "substrate-no-comparison", tracked="workspace/**")
    try:
        sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
        a, fake_a = _agent(store, sa)
        _bytes, token = a.read(REF)
        sb.pre_read(REF, _sha256(b"v1"))
        real_post = substrate_module._coordinator_post
        sent: list[str] = []

        def no_comparison(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
            sent.append(path)
            return answer if path == "/basis/check" else real_post(endpoint, path, payload, **kwargs)

        monkeypatch.setattr(substrate_module, "_coordinator_post", no_comparison)
        fake_a.script_unknown(landed=True)
        fake_a.reconcile_hook = lambda: sb.commit_cas(REF, expected_version=1, content_hash=_sha256(b"v2"))

        with pytest.raises(CommitUnconfirmed) as raised:
            a.commit(REF, expected_token=token, new_bytes=b"v2")

        assert sent[-1] == "/basis/check"
        assert str(raised.value) == _CANNOT_TELL_AFTER.format(landed=_CONVERGED.format(ref=REF), why=why)
        assert len(fake_a.cas_calls) == 1, "a landed write was sent again"
    finally:
        server.shutdown()


def test_a_principal_refusal_of_the_check_keeps_its_type(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A direct caller branches on the type, on either request. The hint about an
    old coordinator belongs only to an answer that has no type of its own."""
    from ccs.core.exceptions import CallerPrincipalRefused

    server = serve_in_process(tmp_path, "substrate-refused-check", tracked="workspace/**")
    try:
        session = _session(tmp_path, fast_cfg)
        session.pre_read(REF, _sha256(b"v1"))
        real_post = substrate_module._coordinator_post

        def refused(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
            if path == "/basis/check":
                raise CallerPrincipalRefused("principal_mismatch", "another caller")
            return real_post(endpoint, path, payload, **kwargs)

        monkeypatch.setattr(substrate_module, "_coordinator_post", refused)

        with pytest.raises(CallerPrincipalRefused) as raised:
            session.coordinator_hash_matches(REF, _sha256(b"v1"))

        assert "0.17.0" not in str(raised.value)
    finally:
        server.shutdown()


def test_a_converged_write_on_a_coordinator_without_the_check_is_unconfirmed(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A coordinator older than the check answers 404. The byte-identical peer's
    commit is really there, and this client cannot tell it from a key with no
    recorded content, so it says that instead of claiming the write complete."""
    import io
    import urllib.error

    store = _FakeStore()
    store.seed(REF, b"v1")
    server = serve_in_process(tmp_path, "substrate-no-check", tracked="workspace/**")
    try:
        sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
        a, fake_a = _agent(store, sa)
        b, _fb = _agent(store, sb)
        _bytes, token = a.read(REF)
        b.read(REF)
        real_post = substrate_module._coordinator_post

        def older(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
            if path == "/basis/check":
                raise urllib.error.HTTPError(path, 404, "Not Found", {}, io.BytesIO(b"{}"))  # type: ignore[arg-type]
            return real_post(endpoint, path, payload, **kwargs)

        monkeypatch.setattr(substrate_module, "_coordinator_post", older)
        fake_a.script_unknown(landed=True)
        fake_a.reconcile_hook = lambda: sb.commit_cas(REF, expected_version=1, content_hash=_sha256(b"v2"))

        with pytest.raises(CommitUnconfirmed) as raised:
            a.commit(REF, expected_token=token, new_bytes=b"v2")

        assert "HTTP 404" in str(raised.value)
        assert "one older than 0.17.0, and the Claude Code plugin's, do not serve it" in str(raised.value)
        assert str(raised.value).startswith(_RECORD_UNKNOWN_AFTER.format(landed=_CONVERGED.format(ref=REF)))
        assert str(raised.value.__cause__) == "coordinator /basis/check failed (fail-closed): HTTP 404"
        assert len(fake_a.cas_calls) == 1, "a landed write was re-driven"
    finally:
        server.shutdown()


def test_a_converged_write_whose_check_gets_no_answer_carries_the_transport_error(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The check after a converged write can go unanswered. The error a caller
    gets is ``CommitUnconfirmed``, and the transport's own error is its direct
    cause, not one level further down."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    server = serve_in_process(tmp_path, "substrate-silent-check", tracked="workspace/**")
    try:
        sa, sb = _session(tmp_path, fast_cfg), _session(tmp_path, fast_cfg)
        a, fake_a = _agent(store, sa)
        b, _fb = _agent(store, sb)
        _bytes, token = a.read(REF)
        b.read(REF)
        real_post = substrate_module._coordinator_post

        def silent(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
            if path == "/basis/check":
                raise substrate_module.CoordinatorUnavailable("timed out")
            return real_post(endpoint, path, payload, **kwargs)

        monkeypatch.setattr(substrate_module, "_coordinator_post", silent)
        fake_a.script_unknown(landed=True)
        fake_a.reconcile_hook = lambda: sb.commit_cas(REF, expected_version=1, content_hash=_sha256(b"v2"))

        with pytest.raises(CommitUnconfirmed) as raised:
            a.commit(REF, expected_token=token, new_bytes=b"v2")

        assert isinstance(raised.value.__cause__, substrate_module.CoordinatorUnavailable), "the transport's error"
        assert "The change is made" in str(raised.value)
        assert len(fake_a.cas_calls) == 1, "a landed write was re-driven"
    finally:
        server.shutdown()


def test_a_bump_answered_with_the_failure_envelope_after_the_write_landed_is_unconfirmed(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The bump is sent only after the substrate write landed. When the
    coordinator answers it with its failure envelope, whether the bump landed
    is unknown, so the commit raises ``CommitUnconfirmed``: re-read before
    retrying, never re-drive. The write is not re-driven.

    Prevents a definite "rejected" for an outcome nobody knows: a caller told
    the commit was refused retries it and applies the write twice, or gives up
    while the substrate holds bytes the coordinator may never have recorded."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    server = serve_in_process(tmp_path, "substrate-bump-envelope", tracked="workspace/**")
    try:
        sa = _session(tmp_path, fast_cfg)
        a, fake = _agent(store, sa)
        _bytes, token = a.read(REF)
        _fail_the_next(server, monkeypatch, "/hooks/post-edit-cas")

        with pytest.raises(CommitUnconfirmed) as raised:
            a.commit(REF, expected_token=token, new_bytes=b"v2")

        assert _INTERNAL_OPERATIONAL_ERROR in str(raised.value)
        assert len(fake.cas_calls) == 1, "a landed write was re-driven"
        assert store.get(REF)[0] == b"v2", "control: the substrate write landed"
    finally:
        server.shutdown()


# --- no usable answer from the coordinator -------------------------------------
#
# The session has no degrade mode: a request that gets no usable answer — no
# coordinator to spawn or attach, a refused connect, an empty, unparseable or
# non-object reply — raises the typed ``CoordinatorUnreachable`` on every leg
# that commits nothing. After the substrate write landed it stays
# ``CommitUnconfirmed``: the bytes are on the substrate either way, so the
# recovery is to reconcile, never to retry. An ANSWER that decides nothing (a
# redirect, an error status, the failure envelope) keeps today's error.
#
# What these do not prove: one machine and loopback only; no partition; the
# coordinator is made unreachable by pointing a request at a port that
# refuses, not by killing a coordinator process.


def _claims_reach_a_refusing_port(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Send every claim from now on to a loopback port that refuses, through
    the REAL claim, so the claim itself reports that it got no answer.
    Returns the session id each claim named."""
    real = substrate_module.claim_caller_principal
    dead = refusing_port()
    named: list[str] = []

    def unreachable(endpoint, session_id, nonce):  # noqa: ANN001, ANN202
        named.append(session_id)
        claim = real(dataclasses.replace(endpoint, port=dead), session_id, nonce)
        assert claim.transport_failed, "control: the claim got no answer at all"
        return claim

    monkeypatch.setattr(substrate_module, "claim_caller_principal", unreachable)
    return named


@pytest.mark.parametrize("missing", ["coordinator", "endpoint"])
def test_a_session_that_finds_no_coordinator_at_start_is_unreachable(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, missing: str
) -> None:
    """Covers AE5 for the substrate session. Spawn-or-attach finding no
    coordinator (``-1``), or an endpoint that cannot be resolved, raises
    ``CoordinatorUnreachable`` — nothing will answer — where both raised the
    plain ``CoherenceError``. The strict policy is still written first."""
    from ccs.adapters.claude_code import lifecycle

    if missing == "coordinator":
        monkeypatch.setattr(lifecycle, "connect_or_spawn", lambda *_a, **_k: -1)
    else:
        def unresolved(_root):  # noqa: ANN001, ANN202
            raise substrate_module.CoordinatorUnavailable("coordinator port file missing")

        monkeypatch.setattr(substrate_module, "resolve_endpoint", unresolved)
    try:
        with pytest.raises(CoordinatorUnreachable) as raised:
            _session(tmp_path, fast_cfg)

        if missing == "coordinator":
            assert "could not spawn or attach" in str(raised.value)
        else:
            assert "endpoint unresolved" in str(raised.value)
            assert isinstance(raised.value.__cause__, substrate_module.CoordinatorUnavailable)
        assert (tmp_path / ".coherence" / "strict_mode.yaml").is_file(), "the policy is written first"
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize("when", ["start", "reacquire"])
def test_a_claim_that_gets_no_answer_is_unreachable_and_a_reacquire_keeps_its_identity(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, when: str
) -> None:
    """Covers AE5 for the substrate session. The caller-principal claim's
    connect is refused, at start and at a reacquire: ``CoordinatorUnreachable``,
    not the plain error an answered "unconfirmed" keeps. The reacquire claims
    before it swaps anything, so after the raise the session still names its
    old id, nonce and principal, and its next request lands under them."""
    try:
        if when == "start":
            named = _claims_reach_a_refusing_port(monkeypatch)
            with pytest.raises(CoordinatorUnreachable) as raised:
                _session(tmp_path, fast_cfg)
            assert len(named) == 1, "control: the start made its claim"
        else:
            sa = _session(tmp_path, fast_cfg)
            before = (sa.session_id, sa._mint_nonce, sa._principal)
            named = _claims_reach_a_refusing_port(monkeypatch)
            with pytest.raises(CoordinatorUnreachable) as raised:
                sa.reacquire()
            assert len(named) == 1 and named[0] != before[0], "control: claimed for a NEW id"
            assert (sa.session_id, sa._mint_nonce, sa._principal) == before
            assert sa.pre_read(REF, None).stale_denied is False, "the old identity still works"
        assert "caller principal not obtained" in str(raised.value)
    finally:
        stop_coordinator(tmp_path)


def test_a_read_refused_for_its_principal_whose_re_claim_gets_no_answer_is_unreachable(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Covers AE11 on the read leg. The read is refused for its principal and
    the recovery's re-claim with the held nonce gets no answer: that is
    ``CoordinatorUnreachable``, not an unsettled ``CallerPrincipalRefused``
    whose own recovery (claim again on the next request) cannot succeed with
    nothing answering. Nothing is adopted from the failed claim."""
    from ccs.core.exceptions import CallerPrincipalRefused

    store = _FakeStore()
    store.seed(REF, b"v1")
    sa = _session(tmp_path, fast_cfg)
    try:
        a, _fake = _agent(store, sa)
        sa._principal = "X" * 43  # not the bound one: the coordinator refuses it as foreign
        named = _claims_reach_a_refusing_port(monkeypatch)

        with pytest.raises(CoherenceError) as raised:
            a.read(REF)

        assert not isinstance(raised.value, CallerPrincipalRefused), raised.value
        assert type(raised.value) is CoordinatorUnreachable, type(raised.value)
        assert named == [sa.session_id], "control: the refusal was recovered with one re-claim"
        assert "caller_principal_foreign" in str(raised.value)
        assert sa._principal == "X" * 43, "a principal was adopted from a claim that got no answer"
        assert REF not in a._observed_hash
    finally:
        stop_coordinator(tmp_path)


def test_a_bump_refused_for_its_principal_whose_re_claim_gets_no_answer_stays_the_bump_legs_unknown(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Covers AE11 on the bump leg (R5). The substrate write landed; the bump
    is refused for its principal and the re-claim gets no answer. The
    substrate holds the new bytes either way, so this stays the bump leg's
    existing ``CommitUnconfirmed`` wrap of the refusal (reconcile, never
    retry), with the typed refusal as its cause — not ``CoordinatorUnreachable``,
    whose recovery is to rebuild and retry."""
    from ccs.core.exceptions import CallerPrincipalRefused

    store = _FakeStore()
    store.seed(REF, b"v1")
    sa = _session(tmp_path, fast_cfg)
    try:
        a, fake_a = _agent(store, sa)
        _bytes, tok = a.read(REF)
        # No principal: the read leg (accept class) is admitted, the bump
        # (require class) is refused as absent.
        sa._principal = None
        named = _claims_reach_a_refusing_port(monkeypatch)

        with pytest.raises(CoherenceError) as raised:
            a.commit(REF, expected_token=tok, new_bytes=b"v2")

        assert type(raised.value) is CommitUnconfirmed, type(raised.value)
        assert str(raised.value) == _PRINCIPAL_REFUSED_AFTER.format(
            landed=_LANDED.format(ref=REF), reason="caller_principal_absent"
        )
        assert isinstance(raised.value.__cause__, CallerPrincipalRefused)
        assert named == [sa.session_id], "control: the bump's refusal was recovered with one re-claim"
        assert store.get(REF)[0] == b"v2", "control: the substrate write landed"
        assert len(fake_a.cas_calls) == 1, "a landed write is never re-driven"
    finally:
        stop_coordinator(tmp_path)


@pytest.mark.parametrize("op", ["read", "commit"])
def test_a_read_or_commit_whose_pre_read_is_refused_is_unreachable_and_writes_nothing(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, op: str
) -> None:
    """The coordinator is gone: the port the session attached to refuses
    connections. A read's pre-read, and a commit's step-1 pre-read, raise
    ``CoordinatorUnreachable`` with today's message and the transport failure
    as the cause; a commit never reaches the substrate, so the substrate
    token is unchanged."""
    store = _FakeStore()
    store.seed(REF, b"v1")
    sa = _session(tmp_path, fast_cfg)
    try:
        a, fake = _agent(store, sa)
        _bytes, tok = a.read(REF)
        monkeypatch.setattr(sa, "_endpoint", refused_endpoint(sa._endpoint))

        with pytest.raises(CoherenceError) as raised:
            if op == "read":
                a.read(REF)
            else:
                a.commit(REF, expected_token=tok, new_bytes=b"v2")

        assert type(raised.value) is CoordinatorUnreachable, type(raised.value)
        assert str(raised.value).startswith("coordinator /hooks/pre-read failed (fail-closed): ")
        assert isinstance(raised.value.__cause__, substrate_module.CoordinatorUnavailable)
        assert fake.cas_calls == [], "the substrate was written with no coordinator answer"
        assert store.get(REF) == (b"v1", tok), "the substrate token moved"
    finally:
        stop_coordinator(tmp_path)


class _NotAnObject(http.server.BaseHTTPRequestHandler):
    """Answers every POST 200 with ``body``: empty, not JSON, or JSON that is
    not an object — none of which a coordinator sends, though a stranger on a
    reused port could."""

    body = b""
    seen: list[str] = []

    def do_POST(self) -> None:  # noqa: N802 — stdlib name
        type(self).seen.append(self.path)
        self.rfile.read(int(self.headers.get("Content-Length", "0")))
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(type(self).body)))
        self.end_headers()
        self.wfile.write(type(self).body)

    def log_message(self, *_args: object) -> None:
        return


@pytest.mark.parametrize("body", [b"", b"not json", b"[]"], ids=["empty", "non-json", "non-object"])
@pytest.mark.parametrize("leg", ["read", "bump"])
def test_a_2xx_that_is_not_an_object_is_unreachable_on_a_read_and_unconfirmed_on_the_bump(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, leg: str, body: bytes,
) -> None:
    """Covers AE6 for the substrate. A 2xx that is empty, not JSON, or not a
    JSON object is no usable answer. On a read it is ``CoordinatorUnreachable``;
    on the bump, after the substrate write landed, it stays ``CommitUnconfirmed``
    and the write is never re-driven."""
    from ccs.cli._coherence_client import CoordinatorEndpoint

    store = _FakeStore()
    store.seed(REF, b"v1")
    _NotAnObject.body, _NotAnObject.seen = body, []
    httpd = http.server.HTTPServer(("127.0.0.1", 0), _NotAnObject)
    threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
    real_post = substrate_module._coordinator_post
    answered = "/hooks/post-edit-cas" if leg == "bump" else "/hooks/pre-read"
    sa = _session(tmp_path, fast_cfg)
    try:
        a, fake = _agent(store, sa)
        _bytes, tok = a.read(REF)
        stranger = CoordinatorEndpoint(port=httpd.server_address[1], bearer=sa._endpoint.bearer)

        def answer_one_leg(endpoint, path, payload, **kwargs):  # noqa: ANN001, ANN003, ANN202
            return real_post(stranger if path == answered else endpoint, path, payload, **kwargs)

        monkeypatch.setattr(substrate_module, "_coordinator_post", answer_one_leg)
        with pytest.raises(CoherenceError) as raised:
            if leg == "read":
                a.read(REF)
            else:
                a.commit(REF, expected_token=tok, new_bytes=b"v2")

        assert _NotAnObject.seen == [answered], "control: that leg got this answer"
        if leg == "read":
            assert type(raised.value) is CoordinatorUnreachable, type(raised.value)
        else:
            assert type(raised.value) is CommitUnconfirmed, type(raised.value)
            assert store.get(REF)[0] == b"v2", "control: the substrate write landed"
            assert len(fake.cas_calls) == 1, "a landed write is never re-driven"
    finally:
        httpd.shutdown()
        httpd.server_close()
        stop_coordinator(tmp_path)


# --- the refusal result: what a lost compare-and-set reports ------------------


def test_a_refusal_reports_no_token_unless_the_binding_read_one() -> None:
    assert CasConflict().current_token is None


def test_a_refusal_takes_its_token_by_keyword_only() -> None:
    """A positional token reads like the comparand the caller lost with, so the
    field refuses one."""
    with pytest.raises(TypeError):
        CasConflict("5")  # type: ignore[misc]


def test_a_refusal_with_a_token_is_not_equal_to_a_bare_refusal() -> None:
    """Callers that compared a result with ``CasConflict()`` must use isinstance
    once a binding reports the token; both stay hashable."""
    reported = CasConflict(current_token="6")
    assert reported != CasConflict()
    assert reported == CasConflict(current_token="6")
    assert len({reported, CasConflict()}) == 2


def _kit_producer() -> tuple[ConformanceSubstrate, Callable[[bytes], None], Callable[[], str]]:
    binding = InMemoryBinding("row")
    binding.seed(REF, b"seed")
    return binding.make_view(), lambda data: binding.foreign_write(REF, data), lambda: binding.make_view().read(REF)[1]


def _row_producer() -> tuple[CoherentRow, Callable[[bytes], None], Callable[[], str]]:
    conn = _FakeConnection({REF: (b"seed", 1)})
    row = CoherentRow(table="workspace_rows", connection=conn)

    def write_outside(data: bytes) -> None:  # an UPDATE that skips the binding; the trigger bumps the version
        conn.rows[REF] = (data, conn.rows[REF][1] + 1)

    return row, write_outside, lambda: row.read(REF)[1]


@pytest.mark.parametrize("outside_writes", [1, 2])
@pytest.mark.parametrize("make_producer", [_kit_producer, _row_producer], ids=["kit-substrate", "coherent-row"])
def test_an_outside_write_reaches_the_agents_refused_cas_by_value(
    make_producer: Callable[[], tuple[object, Callable[[bytes], None], Callable[[], str]]], outside_writes: int
) -> None:
    """A writer outside the binding moves the artifact past the agent's token;
    the agent's compare-and-set at that token is refused and reports the token a
    read returns afterwards, through a shipped binding."""
    view, write_outside, read_back = make_producer()
    _bytes, stale = view.read(REF)  # type: ignore[attr-defined]
    for n in range(outside_writes):
        write_outside(f"outside-{n}".encode())
    moved = read_back()
    outcome = view.cas_write(REF, expected_token=stale, new_bytes=b"mine")  # type: ignore[attr-defined]
    assert isinstance(outcome, CasConflict)
    assert outcome.current_token == moved != stale


def test_the_coordinated_commit_keeps_the_token_out_of_its_conflict(
    tmp_path: Path, fast_cfg: LifecycleConfig
) -> None:
    """A commit through the session raises a conflict in the coordinator's version
    space; the substrate token, a row version or an ETag, never takes its place."""
    binding = InMemoryBinding("row")
    binding.seed(REF, b"v1")
    session = _session(tmp_path, fast_cfg)
    try:
        agent = CoordinatedSubstrate(binding.make_view(), session)
        _bytes, tok = agent.read(REF)
        binding.foreign_write(REF, b"outside")
        moved = binding.make_view().read(REF)[1]
        with pytest.raises(CasVersionConflict) as raised:
            agent.commit(REF, expected_token=tok, new_bytes=b"mine")
        assert raised.value.current_version == raised.value.expected_version
        bare = binding.make_view().cas_write(REF, expected_token=tok, new_bytes=b"mine")
        assert isinstance(bare, CasConflict) and bare.current_token == moved
    finally:
        stop_coordinator(tmp_path)
