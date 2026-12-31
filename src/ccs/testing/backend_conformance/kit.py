# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The conformance scenarios — parametrizable over a registry factory.

Every scenario is a plain function taking a :class:`RegistryFactory` (a callable
that mints a fresh registry of one arm, tracking handles to close at teardown).
The scenarios split into two structurally-distinct families — the split the plan
demands be MECHANICAL, not a naming convention:

**MUST-MATCH** (``assert_*`` functions taking only a :class:`RegistryFactory`):
contract behaviors that MUST be identical on every conforming arm — CAS
arbitration, the read-generation fence (including admit-on-absent and the
verdict staying sticky across a peer's fetch), single-writer under
barrier-forced contention, the generation pair every commit refusal carries,
and session fail-closed refusals. Each
hard-asserts the SAME correctness property regardless of arm. There is no arm
parameter and no expected-outcome parameter — the property is universal, so a
must-match function CANNOT express "arm X may differ".

The refusal-pair scenarios widen what the kit certifies for an outside backend:
beyond refusing the right commits with the right reason, a binding must report
the committer's recorded ``read_generation`` as ``captured_generation`` and the
artifact's ``owner_generation`` on every refusal, read from the snapshot that
decided it, and neither value when the committer has no recorded claim. One
scenario per entry point, each read by explicit attribute access:
:func:`assert_commit_cas_refusals_carry_the_generation_pair` (every reason,
including a ``version_mismatch`` that hides a superseded claim, and the
claimless case), :func:`assert_commit_all_refusals_carry_each_members_generation_pair`
(per member of one refused batch), and
:func:`assert_fenced_persist_raise_carries_the_generation_pair` (the
:class:`StaleReadGeneration` raised by ``set_artifact_and_content`` with
``fence_agent_id``). No check assumes an ordering between the two values beyond
what the reason implies: only ``stale_read_generation`` implies
``captured_generation < owner_generation``.

Two races then check that the pair comes from the decision snapshot while the
state it was read from keeps moving, which no sequential scenario can see:
:func:`assert_commit_refusal_pairs_come_from_the_decision_snapshot` (the commit race, both
commit routes) and
:func:`assert_fenced_persist_raise_pair_comes_from_the_decision_snapshot` (the fence race, the
fenced persist). This widens the kit further. An earlier decision kept
concurrent arbitration races out of it (``tests/test_registry_lock_coverage.py``
holds those), so as not to widen what it certifies for an outside backend; these
two are in it because a binding that reads the pair in a second step after
deciding passes every sequential check. Each race fails a starved run, one that covered too few
decision states to prove anything, with its own message, never as a snapshot
violation.

A third race, :func:`assert_capture_never_mixes_a_batch`, checks the session
capture the same way: a writer moves two artifacts together with
``commit_all`` while the capturer pins both, and every cut must show them at
one version. A binding that builds the cut from one read per artifact passes
every sequential session check and fails here.

:func:`assert_forget_agent_forgets_only_an_ended_identity` certifies the
member that removes an ended identity's records (#525), driven through
:class:`CoordinatorService` so the rows it removes are the ones a
coordinator leaves: refused with ``ForgetRefused`` while the identity holds a
write grant and not for a peer's, its transient state gone with its rows,
the row that records a sweep reclaim kept and left INVALID, and nobody
else's records touched.

Three scenarios certify the basis pair, the read a caller records its inputs
with and the commit that lands only while they are unchanged.
:func:`assert_basis_rows_find_rows_by_registration_and_name` (lookup only, and a
deleted row's registration never resolves again);
:func:`assert_moved_basis_reports_every_move_and_writes_nothing` (every moved or
vanished id reported, the target's too whether or not it is a member, and
nothing written); and
:func:`assert_peer_cannot_land_between_basis_compare_and_commit`, which stops
the commit between its compare and its write, starts a peer writer there and
requires it to land only after the commit. Where a second handle opens the same
store the peer writes through one, so only a compare inside the commit's own
transaction holds it off.

**BACKEND-DEFINED** (``assert_declared_*`` functions taking a
:class:`RegistryFactory` AND a :class:`RestartDeclaration`): behaviors the
contract explicitly lets backends DIVERGE on — restart survival, sweep timing.
The function asserts the arm behaves *as ITS OWN declaration says* — the caller
passes ``RestartDeclaration.SURVIVES`` for sqlite, ``RestartDeclaration.LOST``
for in-memory and ``RestartDeclaration.SURVIVES_HASH_ONLY`` for a store that
keeps no bodies, and the SAME function verifies each against its own declared
disposition. Because the signature REQUIRES a per-arm declaration, a
backend-defined scenario is structurally incapable of asserting cross-arm
identity — that is the mechanism that keeps the split honest (a reviewer cannot
accidentally turn restart-survival into a must-match assertion; the type won't
let them).

Five scenarios are in neither family, because only some backends can run them.
:func:`assert_liveness_is_backend_sourced` is for a backend whose store keeps the
time. It judges holders from another process whose clock is an hour out, so it
takes a :class:`StoreClockArm` beside the factory: how that process opens the
store, and how a heartbeat is moved back in it.
:func:`assert_arbitration_path_has_zero_retries` is for a backend whose store can
count the commits it was asked to decide, and takes what reads that number.

Three more are for a backend that declares ``compares_coordinator_epoch``: its
store keeps a number that an operator can advance, and compares it with the one
a commit names. :func:`assert_epoch_stale_rejected_inside_step` races commits
against advances from another process, so it also takes what opens the store
there; :func:`assert_absent_epoch_rejected_on_routed_write` and
:func:`assert_unissuable_comparand_is_rejected` take the factory alone. Each
fails a backend that does not declare it.

The :class:`RegistryFactory` protocol is deliberately narrow (mint one arm, close
handles) so a degraded-stub factory (the repository's
``tests/backend_conformance/test_kit_teeth.py``) plugs in identically — the
teeth test runs the SAME single-writer scenario against a wrapper whose
``commit_cas`` skips the grant arbitration, and the scenario FAILS it (proving
the kit discriminates).

This module ships in the package, so a backend outside this repository runs the
same scenarios against an installed wheel. It never imports from the
repository's test tree, and it imports and runs without pytest. A foreign
backend passes its own :class:`RegistryFactory` to each scenario function.
"""

from __future__ import annotations

import hashlib
import sqlite3
import sys
import threading
import time
import warnings
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import Enum
from functools import partial
from pathlib import Path
from typing import Protocol
from uuid import UUID, uuid4

from ccs.coordinator import sqlite_registry as _sqlite_registry_module
from ccs.coordinator.backend_contract import LivenessSource, LivenessSourceObligation, is_liveness_record
from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.registry_protocol import BasisMoved, HeldCommitRequest, LivenessThresholds, TransferRequest
from ccs.coordinator.service import CoordinatorService, ReleaseRequest
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.coordinator.store_steps import held_commit_store
from ccs.core.clock import monotonic_seconds
from ccs.core.exceptions import (
    CAS_UNISSUABLE_REASON,
    SESSION_INVALIDATED_REASON,
    STALE_READ_GENERATION_REASON,
    VERSION_MISMATCH_REASON,
    CasRetryable,
    CasUnissuable,
    EpochRefused,
    ForgetRefused,
    SessionInvalidated,
    StaleReadGeneration,
)
from ccs.core.states import MESIState, TransientState
from ccs.core.types import (
    Artifact,
    CommitAllEntry,
    ConflictDetail,
    DataPlaneDeferredRead,
    EpochClaim,
    FetchRequest,
    MultiCommitConflict,
    MultiCommitResult,
    SessionReadRejection,
    SnapshotSession,
    VersionedContent,
)
from ccs.testing.process_harness import ContenderContext, ContenderSpec, ProcessRaceHarness, run_in_subprocess

# The reclaim trigger the fence keys on (a RECLAIM_TRIGGER bumps owner_generation
# WITHOUT a version move — exactly what version-CAS cannot see). Named here as the
# wire-stable constant, matched by identity, never by substring.
_RECLAIM_TRIGGER = "reclaim_heartbeat"

# The voluntary-release trigger. It is NOT a reclaim, but it ends a write claim
# at an UNCHANGED version exactly as a reclaim does, so R9 requires it to move
# the ownership epoch too (EPOCH_BUMP_TRIGGERS = RECLAIM_TRIGGERS + this),
# whether the release leaves the holder INVALID or, when the holder gives back
# its own write grant, SHARED. Named here as the wire-stable constant, matched
# by identity, never by substring.
_RELEASE_TRIGGER = "invalidate"

# The handoff trigger: a transfer moves its giver INVALID under this trigger,
# distinct from the release so the state log can tell the two apart. Given up
# from EXCLUSIVE or MODIFIED it ends a write claim at an UNCHANGED version
# exactly as a release does, so it moves the ownership epoch too; given up from
# SHARED it revokes no write claim and must not. Named here as the wire-stable
# literal, matched by identity, never by substring.
_HANDOFF_TRIGGER = "handoff"

# The single-writer conflict reason the arbitration leg emits when a version-
# matching OCC writer meets a pessimistic M/E peer. The registries return it as a
# bare ``ConflictDetail`` literal (there is no exported OTHER_HOLDER_REASON
# constant — the Literal in ``core.types`` IS the wire contract), so the kit pins
# the literal here as its single source of truth.
OTHER_HOLDER_REASON = "other_holder"


# ---------------------------------------------------------------------------
# The factory protocol — the one seam every arm (and the degraded stub) plugs in.
# ---------------------------------------------------------------------------


class RegistryFactory(Protocol):
    """Mint a fresh registry of one arm. Every scenario takes one of these.

    ``__call__`` returns a registry satisfying (at least) ``RegistryBase``. The
    factory OWNS handle lifecycle: it tracks what it mints and closes durable
    handles when :meth:`close_all` runs (the pytest fixture calls it at teardown).
    A ``db_path`` is exposed so the restart scenario can re-open the SAME durable
    store on a fresh handle (the sqlite "restart"); an in-memory factory leaves it
    ``None`` (a fresh in-memory instance is a fresh, empty store — the declared
    restart-loss).

    A factory may also offer three members. None is declared here, so a factory
    without them still satisfies the protocol.

    - ``reopen(registry)`` closes a registry it minted and returns a new one on
      the same store, as after a restart.
    - ``opens_one_store = True`` says that every call opens the same store, for
      a store with no file to put in ``db_path``. Without it such a factory
      gets one handle, and the scenarios that race two writers then prove what
      that handle's own lock orders, never what the store arbitrates.
    - ``hold_basis_write(target)`` stops a commit under a basis between its
      compare and its write, for a store that does both in one call: a context
      manager that holds what a write to ``target`` waits for, and neither a
      compare nor a write to any other artifact does, and yields a call that
      says whether a commit waits there now.
    """

    def __call__(self) -> object:
        ...

    def close_all(self) -> None:
        ...

    @property
    def db_path(self) -> Path | None:
        ...


@dataclass
class InMemoryFactory:
    """Mints :class:`ArtifactRegistry`. Restart is LOSS: a fresh instance is a
    fresh empty store, so :attr:`db_path` is ``None`` — there is no shared store a
    "restart" could re-open."""

    retain_versions: bool = True

    def __call__(self) -> ArtifactRegistry:
        return ArtifactRegistry(retain_versions=self.retain_versions)

    def close_all(self) -> None:
        # In-memory registries hold no OS resource to release.
        return None

    @property
    def db_path(self) -> Path | None:
        return None


#: Serializes the swap below, so two threads minting handles at once cannot
#: restore each other's saved lock function out of order.
_WRITER_LOCK_SWAP = threading.Lock()


@contextmanager
def _without_the_single_writer_lock() -> Iterator[None]:
    """Open read-write handles that skip the store's single-writer lock.

    Every read-write :class:`SqliteArtifactRegistry` takes an exclusive lock
    beside its store, so a second handle on the same file is refused with
    ``StoreHeldError``. The concurrency arm needs two: what it proves is what
    the store's own transactions arbitrate between two writers, as on a file
    system with no ``flock``. The lock is taken only while a handle opens, so
    it is skipped only for the handles opened inside this block.
    """
    with _WRITER_LOCK_SWAP:
        saved = _sqlite_registry_module._take_writer_lock
        _sqlite_registry_module._take_writer_lock = lambda _db_path: None
        try:
            yield
        finally:
            _sqlite_registry_module._take_writer_lock = saved


@dataclass
class SqliteFactory:
    """Mints :class:`SqliteArtifactRegistry` handles over ONE db file under
    ``tmp_path`` (isolated per test; never the shared ``state.db``, never a
    ``user_version`` bump, never a foreign-lineage marker). Tracks every handle so
    :meth:`close_all` closes them at teardown. Two calls return two INDEPENDENT
    handles on the SAME file — the real two-connection concurrency arm — so the
    handles open without the store's single-writer lock."""

    tmp_path: Path
    retain_versions: bool = True
    _handles: list[SqliteArtifactRegistry] = field(default_factory=list)

    def __call__(self) -> SqliteArtifactRegistry:
        with _without_the_single_writer_lock():
            reg = SqliteArtifactRegistry(
                self.tmp_path / "conformance.db", retain_versions=self.retain_versions
            )
        self._handles.append(reg)
        return reg

    def reopen(self, registry: SqliteArtifactRegistry) -> SqliteArtifactRegistry:
        """The same file on a new handle, the first one closed, as after a
        restart."""
        registry.close()
        return self()

    def close_all(self) -> None:
        for reg in self._handles:
            reg.close()
        self._handles.clear()

    @property
    def db_path(self) -> Path | None:
        return self.tmp_path / "conformance.db"


# ---------------------------------------------------------------------------
# Small helpers shared across scenarios.
# ---------------------------------------------------------------------------


def _opens_one_store(factory: RegistryFactory) -> bool:
    """Whether every call of ``factory`` opens the same store."""
    return getattr(factory, "opens_one_store", factory.db_path is not None)


def _register(
    reg: object, artifact_id: UUID, *, version: int = 1, name: str = "plan.md"
) -> Artifact:
    art = Artifact(id=artifact_id, name=name, version=version, content_hash="h-init")
    reg.register_artifact(art, content="")  # type: ignore[attr-defined]
    return art


def _hash(label: str) -> str:
    return hashlib.sha256(label.encode()).hexdigest()


def _seed_shared_writer(reg: object, artifact_id: UUID, writer: UUID, *, tick: int = 1) -> None:
    """Put ``writer`` in SHARED on ``artifact_id`` (OCC-eligible; the grant is
    elected by the version check, not ``other_holder``)."""
    reg.set_agent_state(artifact_id, writer, MESIState.SHARED, tick=tick)  # type: ignore[attr-defined]


# ===========================================================================
# MUST-MATCH scenarios — identical correctness property on every arm.
# Signature: (factory) -> None. No arm param, no expected-outcome param.
# ===========================================================================


def assert_cas_arbitration_one_winner(factory: RegistryFactory) -> None:
    """CAS arbitration (MUST-MATCH). Two writers hold the SAME stale version N and
    each computes DISTINCT content from that one N; both call ``commit_cas`` under
    a barrier. EXACTLY one wins (returns ``(Artifact, list)``); the loser gets a
    typed ``ConflictDetail(version_mismatch)``; NEVER two winners, and the final
    version is N+1 (the loser's stale buffer did not clobber).

    Uses TWO independent handles on the durable arm (the real two-connection
    race); the in-memory arm degrades to two writers over the single store object.
    Only the correctness property is a hard assert; "did the threads overlap" is a
    ``RuntimeWarning`` (a constrained runner may serialize)."""
    writer_reg = factory()
    peer_reg = factory() if _opens_one_store(factory) else writer_reg
    artifact_id = uuid4()
    _register(writer_reg, artifact_id, version=1)

    writers = [uuid4(), uuid4()]
    # Each writer is SHARED on the store it commits through (sqlite: seed on both
    # handles' shared file; in-memory: one object).
    _seed_shared_writer(writer_reg, artifact_id, writers[0])
    _seed_shared_writer(peer_reg, artifact_id, writers[1])
    regs = {writers[0]: writer_reg, writers[1]: peer_reg}

    results: dict[UUID, object] = {}
    barrier = threading.Barrier(len(writers))
    overlap = threading.Event()
    in_flight = {"n": 0}
    lock = threading.Lock()

    def attempt(writer_id: UUID) -> None:
        content_hash = _hash(str(writer_id))  # FIXED stale buffer, keyed on identity
        barrier.wait()
        with lock:
            in_flight["n"] += 1
            if in_flight["n"] > 1:
                overlap.set()
        try:
            commit = partial(regs[writer_id].commit_cas, artifact_id, writer_id)  # type: ignore[attr-defined]
            results[writer_id] = _sent_until_the_store_answers(
                partial(commit, expected_version=1, content_hash=content_hash, tick=5)
            )
        finally:
            with lock:
                in_flight["n"] -= 1

    threads = [threading.Thread(target=attempt, args=(w,)) for w in writers]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    wins = [r for r in results.values() if isinstance(r, tuple)]
    conflicts = [r for r in results.values() if isinstance(r, ConflictDetail)]
    assert len(wins) == 1, f"single-writer CAS must elect exactly one winner, got {results}"
    assert len(conflicts) == 1, f"the loser must get a typed ConflictDetail, got {results}"
    # Two OCC (SHARED) writers → the loss is version-elected, so the reason is
    # ALWAYS version_mismatch (matched against the wire-stable constant).
    assert conflicts[0].reason == VERSION_MISMATCH_REASON, conflicts[0].reason
    assert conflicts[0].current_version == 2

    # The final version advanced by EXACTLY one — no double bump from the loser.
    final = writer_reg.get_artifact(artifact_id)  # type: ignore[attr-defined]
    assert final.version == 2
    winner_id = next(w for w, r in results.items() if isinstance(r, tuple))
    assert final.content_hash == _hash(str(winner_id)), "the loser silently clobbered the winner"

    if not overlap.is_set():
        warnings.warn(
            "CAS arbitration round did not observe overlapping in-flight writers; "
            "the runner may have serialized threads. The correctness property is "
            "still asserted; the race window was not stressed this run.",
            RuntimeWarning,
            stacklevel=2,
        )


def assert_single_writer_under_contention(factory: RegistryFactory) -> None:
    """Single-writer under contention (MUST-MATCH — the TEETH scenario). A
    pessimistic peer holds MODIFIED; an OCC writer at the CORRECT current version
    calls ``commit_cas``. The grant-arbitration leg of the R9 boundary MUST reject
    it with ``ConflictDetail(other_holder)`` — the version compare ALONE would let
    it through (the version matches), so this scenario isolates the grant leg.

    A barrier forces the OCC writer to fire while the M/E grant is held. The
    degraded stub (``test_kit_teeth.py``) skips exactly this grant check, so its
    OCC writer WINS while the M/E holder still holds — two writers — and this
    assertion fails on it. The failure message NAMES the missing tuple element
    (grant arbitration / other_holder)."""
    reg = factory()
    peer_reg = factory() if _opens_one_store(factory) else reg
    artifact_id = uuid4()
    _register(reg, artifact_id, version=1)

    holder = uuid4()
    occ_writer = uuid4()
    # The pessimistic peer takes MODIFIED (a genuine single-writer grant).
    reg.set_agent_state(artifact_id, holder, MESIState.MODIFIED, tick=1)  # type: ignore[attr-defined]
    # The OCC writer is SHARED and commits at the CORRECT current version (1) — so
    # only the grant leg, not the version leg, can reject it.
    _seed_shared_writer(peer_reg, artifact_id, occ_writer)

    barrier = threading.Barrier(2)
    result: dict[str, object] = {}

    def hold() -> None:
        barrier.wait()
        # The holder does nothing but keep MODIFIED live across the window.

    def commit() -> None:
        barrier.wait()
        result["occ"] = peer_reg.commit_cas(  # type: ignore[attr-defined]
            artifact_id, occ_writer, expected_version=1, content_hash=_hash("occ"), tick=5
        )

    th = threading.Thread(target=hold)
    tc = threading.Thread(target=commit)
    th.start()
    tc.start()
    th.join()
    tc.join()

    outcome = result["occ"]
    assert isinstance(outcome, ConflictDetail), (
        "single-writer VIOLATED: an OCC writer at the correct version WON while a "
        "peer held MODIFIED — the R9 grant-arbitration leg (other_holder over "
        "state_by_agent) was NOT enforced in the atomic step. The missing tuple "
        f"element is grant arbitration ({OTHER_HOLDER_REASON}); commit_cas returned "
        f"{outcome!r}"
    )
    assert outcome.reason == OTHER_HOLDER_REASON, (
        f"single-writer rejection carried the wrong reason: expected "
        f"{OTHER_HOLDER_REASON!r} (grant-arbitration leg), got {outcome.reason!r}"
    )
    # The version did NOT move — the arbitration rejected before any mutation.
    assert reg.get_artifact(artifact_id).version == 1  # type: ignore[attr-defined]


def assert_fence_rejects_superseded_read_generation(factory: RegistryFactory) -> None:
    """Read-generation fence — REJECT leg (MUST-MATCH). An agent acquires
    EXCLUSIVE (capturing its ``read_generation`` at the current ``owner_generation``);
    a sweep-class reclaim (``reclaim_heartbeat``) drives it to INVALID, which bumps
    ``owner_generation`` while the agent keeps its now-STALE ``read_generation``;
    the agent re-grants SHARED and commits at the correct version. The fence MUST
    reject it with ``ConflictDetail(stale_read_generation)`` — the version never
    moved, so version-CAS alone cannot catch this reclaim-zombie."""
    reg = factory()
    artifact_id = uuid4()
    _register(reg, artifact_id, version=1)
    agent = uuid4()

    # Acquire EXCLUSIVE → captures read_generation = owner_generation (0).
    reg.set_agent_state(artifact_id, agent, MESIState.EXCLUSIVE, tick=1)  # type: ignore[attr-defined]
    captured = reg.get_read_generation(artifact_id, agent)  # type: ignore[attr-defined]
    assert captured is not None, "an M/E acquire must capture a read_generation"

    # Sweep-class reclaim → INVALID with a RECLAIM_TRIGGER bumps owner_generation.
    reg.set_agent_state(  # type: ignore[attr-defined]
        artifact_id, agent, MESIState.INVALID, trigger=_RECLAIM_TRIGGER, tick=2
    )
    assert reg.get_owner_generation(artifact_id) > captured, (  # type: ignore[attr-defined]
        "a sweep-class reclaim must bump owner_generation past the captured "
        "read_generation, else the fence has nothing to reject"
    )

    # Re-grant SHARED (a re-read would land it back in S) WITHOUT a fresh capture:
    # a SHARED re-grant under any trigger but the agent's OWN "fetch" read does
    # not re-capture, so the stale read_generation survives.
    reg.set_agent_state(artifact_id, agent, MESIState.SHARED, trigger="peer_regrant", tick=3)  # type: ignore[attr-defined]

    result = reg.commit_cas(  # type: ignore[attr-defined]
        artifact_id, agent, expected_version=1, content_hash=_hash("zombie"), tick=4
    )
    assert isinstance(result, ConflictDetail), (
        "the fence FAILED to reject a reclaim-zombie: a superseded read_generation "
        f"committed while the version was unchanged, got {result!r}"
    )
    assert result.reason == STALE_READ_GENERATION_REASON, result.reason
    # No mutation — the version stayed put.
    assert reg.get_artifact(artifact_id).version == 1  # type: ignore[attr-defined]


def assert_peer_fetch_does_not_rearm_superseded_read_generation(factory: RegistryFactory) -> None:
    """Read-generation fence — PEER-FETCH leg (MUST-MATCH). The fence's verdict
    is STICKY: once a reclaimed holder's commit is refused
    ``stale_read_generation``, nothing ANOTHER agent does can make that same
    commit land — only the holder's OWN re-read or re-acquire re-captures. The
    reclaim-zombie is seeded exactly as in
    :func:`assert_fence_rejects_superseded_read_generation` (acquire, sweep-class
    reclaim, non-capturing SHARED re-grant); then a DIFFERENT agent reads the
    artifact through ``CoordinatorService.fetch`` — the producer of every
    ``"fetch"`` set. Afterwards the zombie's ``read_generation`` MUST be
    unchanged, its ``commit_cas`` at the unchanged version MUST still be refused,
    and the version MUST NOT move.

    The leg this pins: a peer's read is not the zombie's read. A backend whose
    ``"fetch"`` handling re-lists every non-INVALID holder under the capture
    trigger refreshes the zombie's operand on a read it never made, and the
    commit the fence just refused then LANDS at the very version it was refused
    at — a revoked write claim honored because someone ELSE read. Both shipped
    arms pass because ``fetch`` downgrades only an M/E holder and leaves a peer
    that is already SHARED alone, so no ``"fetch"`` set ever reaches the zombie;
    the re-arming wrapper in ``test_kit_teeth.py`` reproduces the re-listing
    inside the backend and FAILS here."""
    reg = factory()
    svc = CoordinatorService(reg)
    artifact_id = uuid4()
    _register(reg, artifact_id, version=1)
    zombie, peer = uuid4(), uuid4()

    # Acquire EXCLUSIVE → captures read_generation = owner_generation (0).
    reg.set_agent_state(artifact_id, zombie, MESIState.EXCLUSIVE, tick=1)  # type: ignore[attr-defined]
    captured = reg.get_read_generation(artifact_id, zombie)  # type: ignore[attr-defined]
    assert captured is not None, "an M/E acquire must capture a read_generation"

    # Sweep-class reclaim → INVALID with a RECLAIM_TRIGGER bumps owner_generation.
    reg.set_agent_state(  # type: ignore[attr-defined]
        artifact_id, zombie, MESIState.INVALID, trigger=_RECLAIM_TRIGGER, tick=2
    )
    epoch = reg.get_owner_generation(artifact_id)  # type: ignore[attr-defined]
    assert epoch > captured, (
        "a sweep-class reclaim must bump owner_generation past the captured "
        "read_generation, else the fence has nothing to reject"
    )

    # Re-grant SHARED WITHOUT a fresh capture (not the zombie's own "fetch" read),
    # so the superseded read_generation survives into the peer's read below.
    reg.set_agent_state(artifact_id, zombie, MESIState.SHARED, trigger="peer_regrant", tick=3)  # type: ignore[attr-defined]
    assert reg.get_read_generation(artifact_id, zombie) == captured, (  # type: ignore[attr-defined]
        "scenario precondition: a SHARED re-grant under a non-capture trigger must "
        "preserve the superseded read_generation"
    )

    # A DIFFERENT agent's genuine read, through the service. The zombie is a
    # non-INVALID peer, so the requester is granted SHARED and captures for
    # ITSELF — the one capture a fetch is allowed to make.
    response = svc.fetch(
        FetchRequest(artifact_id=artifact_id, requesting_agent_id=peer, requested_at_tick=4)
    )
    assert response.state_grant == MESIState.SHARED
    assert reg.get_read_generation(artifact_id, peer) == epoch, (  # type: ignore[attr-defined]
        "the requester's OWN read must capture the current owner_generation"
    )

    # The zombie's operand is untouched: nobody read on its behalf.
    rearmed = reg.get_read_generation(artifact_id, zombie)  # type: ignore[attr-defined]
    assert rearmed == captured, (
        "a PEER's fetch RE-ARMED the fence: the reclaimed holder's read_generation "
        f"moved from {captured} to {rearmed} on a read it never made. A backend must "
        "write an agent's read_generation only on that agent's OWN acquire or OWN "
        "read — never because another agent read the artifact"
    )
    result = reg.commit_cas(  # type: ignore[attr-defined]
        artifact_id, zombie, expected_version=1, content_hash=_hash("zombie"), tick=5
    )
    assert isinstance(result, ConflictDetail), (
        "a PEER's fetch RE-ARMED the fence: the reclaim-zombie's commit at the "
        f"unchanged version was ADMITTED after another agent read, got {result!r}"
    )
    assert result.reason == STALE_READ_GENERATION_REASON, result.reason
    # No mutation — the version stayed put.
    assert reg.get_artifact(artifact_id).version == 1  # type: ignore[attr-defined]


def assert_epoch_moves_on_voluntary_release(factory: RegistryFactory) -> None:
    """Read-generation fence — RELEASE-BUMP leg (MUST-MATCH). The epoch rule is
    not "the sweep did it" but "a write claim was revoked WITHOUT the version
    moving", which is the one condition version-CAS is structurally blind to. A
    voluntary release ends a claim at an unchanged version exactly as a reclaim
    does, so it MUST move ``owner_generation`` too.

    Without this leg a backend can revoke a grant through the release path,
    leave the epoch behind, and then ADMIT the very commit the reject leg above
    exists to catch — while still passing conformance. The failure is silent on
    both sides: the version never moves, so version-CAS sees nothing, and the
    epoch never moves, so the fence has nothing to compare.

    Contrast with :func:`assert_fence_rejects_superseded_read_generation`: that
    leg pins the fence's VERDICT, this one pins the operand the verdict needs.

    A release has two end states, and both are checked. The move to INVALID is
    the operator drain's. The move to SHARED is the holder's own release, at a
    failed edit or at the end of a turn, which gives the write claim back and
    keeps a read (:func:`_assert_release_to_reader_moves_epoch`)."""
    reg = factory()
    artifact_id = uuid4()
    _register(reg, artifact_id, version=1)
    agent, peer = uuid4(), uuid4()

    # Acquire EXCLUSIVE → captures read_generation at the current epoch.
    reg.set_agent_state(artifact_id, agent, MESIState.EXCLUSIVE, tick=1)  # type: ignore[attr-defined]
    before = reg.get_owner_generation(artifact_id)  # type: ignore[attr-defined]
    captured = reg.get_read_generation(artifact_id, agent)  # type: ignore[attr-defined]
    assert captured is not None, "an M/E acquire must capture a read_generation"

    # Voluntary release — NOT a reclaim, and the version does not move.
    reg.set_agent_state(  # type: ignore[attr-defined]
        artifact_id, agent, MESIState.INVALID, trigger=_RELEASE_TRIGGER, tick=2
    )
    assert reg.get_artifact(artifact_id).version == 1, (  # type: ignore[attr-defined]
        "the release leg must not move the version — that is the whole point"
    )
    assert reg.get_owner_generation(artifact_id) > before, (  # type: ignore[attr-defined]
        "a voluntary release revoked a write claim without moving "
        "owner_generation: the fence can never arm for this holder afterwards, "
        "because no sweep has an M/E grant left to reclaim"
    )

    # And the epoch move is load-bearing: the released holder's commit at the
    # unchanged version is now rejected, exactly as a reclaimed holder's is.
    reg.set_agent_state(artifact_id, agent, MESIState.SHARED, trigger="peer_regrant", tick=3)  # type: ignore[attr-defined]
    result = reg.commit_cas(  # type: ignore[attr-defined]
        artifact_id, agent, expected_version=1, content_hash=_hash("zombie"), tick=4
    )
    assert isinstance(result, ConflictDetail), (
        "the released holder's commit was ADMITTED at an unchanged version; the "
        f"release-path epoch move is not load-bearing, got {result!r}"
    )
    assert result.reason == STALE_READ_GENERATION_REASON, result.reason
    assert reg.get_artifact(artifact_id).version == 1  # type: ignore[attr-defined]

    # A peer-invalidation (the version-MOVING revoke class) must NOT bump: that
    # path is arbitrated by version-CAS, and bumping there would over-fence.
    reg.set_agent_state(artifact_id, peer, MESIState.EXCLUSIVE, tick=5)  # type: ignore[attr-defined]
    steady = reg.get_owner_generation(artifact_id)  # type: ignore[attr-defined]
    reg.set_agent_state(artifact_id, peer, MESIState.INVALID, trigger="commit", tick=6)  # type: ignore[attr-defined]
    assert reg.get_owner_generation(artifact_id) == steady, (  # type: ignore[attr-defined]
        "a version-moving peer invalidation must NOT move the epoch"
    )

    _assert_release_to_reader_moves_epoch(reg)


@dataclass(frozen=True)
class _HeldWriteClaim:
    """A write claim set up to be released, and the two generations the
    release is checked against."""

    artifact_id: UUID
    holder: UUID
    epoch: int  # owner_generation while the claim was held
    read_generation: int  # captured by the acquire


def _hold_write_claim(reg: object, shape: MESIState, name: str) -> _HeldWriteClaim:
    """Register ``name`` at version 1 and give a fresh holder an EXCLUSIVE or
    MODIFIED grant on it: the two shapes a release starts from."""
    artifact_id, holder = uuid4(), uuid4()
    _register(reg, artifact_id, version=1, name=name)
    reg.set_agent_state(artifact_id, holder, MESIState.EXCLUSIVE, tick=1)  # type: ignore[attr-defined]
    if shape == MESIState.MODIFIED:
        reg.set_agent_state(artifact_id, holder, MESIState.MODIFIED, tick=2)  # type: ignore[attr-defined]
    captured = reg.get_read_generation(artifact_id, holder)  # type: ignore[attr-defined]
    assert captured is not None, "an M/E acquire must capture a read_generation"
    assert reg.granted_at_tick(holder, artifact_id) is not None, (  # type: ignore[attr-defined]
        "scenario precondition: an M/E grant must record the tick it was granted at"
    )
    epoch = reg.get_owner_generation(artifact_id)  # type: ignore[attr-defined]
    return _HeldWriteClaim(artifact_id, holder, epoch, captured)


def _assert_kept_as_reader(reg: object, claim: _HeldWriteClaim, route: str) -> None:
    """The holder is a reader at the version it held, and its write grant is
    gone without a trace of a reclaim."""
    artifact_id, holder = claim.artifact_id, claim.holder
    state = reg.get_agent_state(artifact_id, holder)  # type: ignore[attr-defined]
    assert state == MESIState.SHARED, f"{route}: the released holder is {state}, not SHARED"
    assert reg.get_artifact(artifact_id).version == 1, (  # type: ignore[attr-defined]
        f"{route}: a release must not move the version"
    )
    assert reg.last_observed_version_for(artifact_id, holder) == 1, (  # type: ignore[attr-defined]
        f"{route}: the released holder no longer records the version it held"
    )
    assert reg.granted_at_tick(holder, artifact_id) is None, (  # type: ignore[attr-defined]
        f"{route}: the released holder still carries its write grant's tick"
    )
    assert reg.get_last_reclamation(holder, artifact_id) is None, (  # type: ignore[attr-defined]
        f"{route}: a release recorded a reclamation slot; only a sweep reclaim may"
    )


def _assert_old_claim_fenced(reg: object, claim: _HeldWriteClaim, route: str) -> None:
    """The epoch moved past the claim given back, the release captured nothing,
    and so the holder's commit on that claim is refused at the unchanged
    version."""
    artifact_id, holder = claim.artifact_id, claim.holder
    assert reg.get_owner_generation(artifact_id) > claim.epoch, (  # type: ignore[attr-defined]
        f"{route}: a release to SHARED gave up a write claim without moving "
        "owner_generation; landing SHARED instead of INVALID does not exempt it"
    )
    kept = reg.get_read_generation(artifact_id, holder)  # type: ignore[attr-defined]
    assert kept == claim.read_generation, (
        f"{route}: the release captured a read_generation ({claim.read_generation} "
        f"-> {kept}); a transition out of M/E captures nothing"
    )
    result = reg.commit_cas(  # type: ignore[attr-defined]
        artifact_id, holder, expected_version=1, content_hash=_hash(f"kept-{route}"), tick=9
    )
    assert isinstance(result, ConflictDetail), (
        f"{route}: the holder's commit on the claim it gave back was ADMITTED at "
        f"an unchanged version, got {result!r}"
    )
    assert result.reason == STALE_READ_GENERATION_REASON, f"{route}: {result.reason}"
    assert reg.get_artifact(artifact_id).version == 1  # type: ignore[attr-defined]


def _assert_release_to_reader_moves_epoch(reg: object) -> None:
    """Release-to-reader leg of :func:`assert_epoch_moves_on_voluntary_release`.
    A holder that gives back its own write grant keeps a read: EXCLUSIVE or
    MODIFIED to SHARED under the release trigger. Leaving M/E is what revokes
    the claim, so the epoch MUST move whichever state the holder lands in. A
    backend that bumps only on landing INVALID passes the leg above and ADMITS
    the given-back claim's commit here, at a version that never moved.

    Each shape runs twice: as the bare registry write, and through
    ``CoordinatorService.release_to_reader``, the operation the coordinator
    calls, which builds that write from this backend's own members."""
    for shape in (MESIState.EXCLUSIVE, MESIState.MODIFIED):
        label = shape.name.lower()
        claim = _hold_write_claim(reg, shape, f"kept-{label}.md")
        reg.set_agent_state(  # type: ignore[attr-defined]
            claim.artifact_id, claim.holder, MESIState.SHARED,
            trigger=_RELEASE_TRIGGER, tick=3, observed=False,
        )
        route = f"set_agent_state from {shape.name}"
        _assert_kept_as_reader(reg, claim, route)
        _assert_old_claim_fenced(reg, claim, route)

        claim = _hold_write_claim(reg, shape, f"kept-by-service-{label}.md")
        released = CoordinatorService(reg).release_to_reader(
            ReleaseRequest(agent_id=claim.holder, artifact_id=claim.artifact_id, issued_at_tick=3)
        )
        route = f"release_to_reader from {shape.name}"
        assert released, f"{route}: reported no write grant to release"
        _assert_kept_as_reader(reg, claim, route)
        _assert_old_claim_fenced(reg, claim, route)


def assert_epoch_moves_on_handoff(factory: RegistryFactory) -> None:
    """Read-generation fence — HANDOFF-BUMP leg (MUST-MATCH). The twin of
    :func:`assert_epoch_moves_on_voluntary_release` for the handoff trigger.
    A giver that hands a path off from EXCLUSIVE or MODIFIED ends its write
    claim at an unchanged version, exactly as a release does, so the move to
    INVALID MUST move ``owner_generation``; a giver that hands off a standing
    SHARED read revoked no write claim, so its move MUST NOT.

    Each leg fails a different backend. One that leaves the epoch behind on a
    write-shape handoff ADMITS the giver's late commit at the unchanged version
    — the lost update the handoff exists to prevent, invisible to version-CAS.
    One that bumps on a SHARED-shape handoff REJECTS every bystander that read
    the path, as ``stale_read_generation``, for a revocation that never
    happened. Both legs are made load-bearing below, not just observed."""
    reg = factory()
    exclusive_art, modified_art, shared_art = uuid4(), uuid4(), uuid4()
    # One artifact per hold shape, so each leg starts from its own clean epoch.
    for name, artifact_id in (
        ("exclusive.md", exclusive_art), ("modified.md", modified_art), ("shared.md", shared_art),
    ):
        _register(reg, artifact_id, version=1, name=name)
    giver, bystander = uuid4(), uuid4()

    # EXCLUSIVE giver: the acquire captures read_generation at the epoch.
    reg.set_agent_state(exclusive_art, giver, MESIState.EXCLUSIVE, tick=1)  # type: ignore[attr-defined]
    before = reg.get_owner_generation(exclusive_art)  # type: ignore[attr-defined]
    assert reg.get_read_generation(exclusive_art, giver) is not None, (  # type: ignore[attr-defined]
        "an M/E acquire must capture a read_generation"
    )
    reg.set_agent_state(  # type: ignore[attr-defined]
        exclusive_art, giver, MESIState.INVALID, trigger=_HANDOFF_TRIGGER, tick=2
    )
    assert reg.get_artifact(exclusive_art).version == 1  # type: ignore[attr-defined]
    assert reg.get_owner_generation(exclusive_art) > before, (  # type: ignore[attr-defined]
        "an EXCLUSIVE giver's handoff revoked its write claim without moving "
        "owner_generation: its late commit at the unchanged version can no "
        "longer be fenced"
    )
    # Load-bearing: the giver's commit at the unchanged version is rejected,
    # exactly as a released holder's is.
    reg.set_agent_state(exclusive_art, giver, MESIState.SHARED, trigger="peer_regrant", tick=3)  # type: ignore[attr-defined]
    result = reg.commit_cas(  # type: ignore[attr-defined]
        exclusive_art, giver, expected_version=1, content_hash=_hash("late"), tick=4
    )
    assert isinstance(result, ConflictDetail), (
        "the EXCLUSIVE giver's commit was ADMITTED at the unchanged version after "
        f"its handoff; the handoff-path epoch move is not load-bearing, got {result!r}"
    )
    assert result.reason == STALE_READ_GENERATION_REASON, result.reason
    assert reg.get_artifact(exclusive_art).version == 1  # type: ignore[attr-defined]

    # MODIFIED giver: the same move from M bumps the same way.
    reg.set_agent_state(modified_art, giver, MESIState.EXCLUSIVE, tick=5)  # type: ignore[attr-defined]
    reg.set_agent_state(modified_art, giver, MESIState.MODIFIED, tick=6)  # type: ignore[attr-defined]
    before = reg.get_owner_generation(modified_art)  # type: ignore[attr-defined]
    reg.set_agent_state(  # type: ignore[attr-defined]
        modified_art, giver, MESIState.INVALID, trigger=_HANDOFF_TRIGGER, tick=7
    )
    assert reg.get_artifact(modified_art).version == 1  # type: ignore[attr-defined]
    assert reg.get_owner_generation(modified_art) > before, (  # type: ignore[attr-defined]
        "a MODIFIED giver's handoff revoked its write claim without moving "
        "owner_generation"
    )

    # SHARED giver: a bystander read the path first, capturing the epoch; the
    # giver's own standing read is handed off.
    reg.set_agent_state(shared_art, bystander, MESIState.SHARED, trigger="fetch", tick=8)  # type: ignore[attr-defined]
    reg.set_agent_state(shared_art, giver, MESIState.SHARED, trigger="fetch", tick=9)  # type: ignore[attr-defined]
    before = reg.get_owner_generation(shared_art)  # type: ignore[attr-defined]
    reg.set_agent_state(  # type: ignore[attr-defined]
        shared_art, giver, MESIState.INVALID, trigger=_HANDOFF_TRIGGER, tick=10
    )
    assert reg.get_owner_generation(shared_art) == before, (  # type: ignore[attr-defined]
        "a SHARED giver's handoff moved owner_generation: no write claim was "
        "revoked, so the bump fences bystanders for nothing"
    )
    # Load-bearing: the bystander's commit at the unchanged version still wins.
    result = reg.commit_cas(  # type: ignore[attr-defined]
        shared_art, bystander, expected_version=1, content_hash=_hash("bystander"), tick=11
    )
    assert isinstance(result, tuple), (
        "a bystander's commit was REJECTED after a SHARED giver's handoff; the "
        f"handoff must not fence a reader whose claim nobody revoked, got {result!r}"
    )
    assert reg.get_artifact(shared_art).version == 2  # type: ignore[attr-defined]

    # The production path. No route calls set_agent_state with the handoff
    # trigger: transfer_grants moves the giver through each registry's own
    # INVALID move. Drive both shapes through it, and check that the move
    # leaves the giver's read_generation and last_observed_version as they
    # were -- a move that cleared the read_generation would ADMIT the late
    # commit below (admit-on-absent), whatever the epoch did.
    write_art, read_art = uuid4(), uuid4()
    _register(reg, write_art, version=1, name="handed-write.md")
    _register(reg, read_art, version=1, name="handed-read.md")
    holder, successor = uuid4(), uuid4()
    reg.set_agent_state(write_art, holder, MESIState.EXCLUSIVE, tick=12)  # type: ignore[attr-defined]
    reg.set_agent_state(read_art, bystander, MESIState.SHARED, trigger="fetch", tick=13)  # type: ignore[attr-defined]
    reg.set_agent_state(read_art, holder, MESIState.SHARED, trigger="fetch", tick=14)  # type: ignore[attr-defined]
    handed = (write_art, read_art)
    kept = {
        art: (
            reg.get_read_generation(art, holder),  # type: ignore[attr-defined]
            reg.last_observed_version_for(art, holder),  # type: ignore[attr-defined]
        )
        for art in handed
    }
    epochs = {art: reg.get_owner_generation(art) for art in handed}  # type: ignore[attr-defined]
    outcomes = reg.transfer_grants(  # type: ignore[attr-defined]
        TransferRequest(
            giver=uuid4(),
            successor=successor,
            holders={write_art: holder, read_art: holder},
            successor_known=True,
        ),
        tick=15,
    )
    assert len(outcomes) == 2 and all(o.transferred for o in outcomes), outcomes
    for art in handed:
        assert reg.get_agent_state(art, holder) == MESIState.INVALID  # type: ignore[attr-defined]
        assert (
            reg.get_read_generation(art, holder),  # type: ignore[attr-defined]
            reg.last_observed_version_for(art, holder),  # type: ignore[attr-defined]
        ) == kept[art], "transfer_grants rewrote the giver's read_generation or observed version"
    assert reg.get_owner_generation(write_art) > epochs[write_art], (  # type: ignore[attr-defined]
        "transfer_grants handed off a write grant without moving owner_generation"
    )
    assert reg.get_owner_generation(read_art) == epochs[read_art], (  # type: ignore[attr-defined]
        "transfer_grants moved owner_generation for a handed-off read"
    )
    reg.set_agent_state(write_art, holder, MESIState.SHARED, trigger="peer_regrant", tick=16)  # type: ignore[attr-defined]
    result = reg.commit_cas(  # type: ignore[attr-defined]
        write_art, holder, expected_version=1, content_hash=_hash("late-handed"), tick=17
    )
    assert isinstance(result, ConflictDetail), (
        "the giver's commit was ADMITTED at the unchanged version after a "
        f"transfer_grants handoff, got {result!r}"
    )
    assert result.reason == STALE_READ_GENERATION_REASON, result.reason


def assert_sweep_reclaim_records_its_cause(factory: RegistryFactory) -> None:
    """Reclaim-cause leg (MUST-MATCH). An M/E -> INVALID transition under a
    stable-grant sweep trigger records the pair's ``(trigger, tick)``
    reclamation slot in that SAME ``set_agent_state`` call. The sweep makes no
    second write, so a backend that leaves the slot out records no reclaim at
    all: ``/status`` reads every reclaim as an ordinary release, and the
    reclaimed holder's commit error never says its grant was reclaimed. The
    tick is the caller's, or the store's clock where the class declares
    ``LivenessSource.BACKEND_SOURCED``.

    The voluntary release revokes a write claim the same way but is not a
    reclaim, so it must record nothing."""
    reg = factory()
    artifact_id = uuid4()
    _register(reg, artifact_id, version=1)
    holder, releaser = uuid4(), uuid4()

    reg.set_agent_state(artifact_id, holder, MESIState.EXCLUSIVE, tick=1)  # type: ignore[attr-defined]
    reclaim = partial(
        reg.set_agent_state, artifact_id, holder, MESIState.INVALID, trigger=_RECLAIM_TRIGGER  # type: ignore[attr-defined]
    )
    rule = _StampRule(reg, getattr(getattr(reg, "liveness_record", None), "source", None))
    allowed = rule.allowed(7, lambda tick: reclaim(tick=tick))
    slot = reg.get_last_reclamation(holder, artifact_id)  # type: ignore[attr-defined]
    assert slot is not None and slot[0] == _RECLAIM_TRIGGER and slot[1] in allowed, (
        f"a sweep reclaim left the pair INVALID with reclamation slot {slot!r}: "
        "set_agent_state must record (trigger, tick) in the same write as the "
        "reclaim, because the sweep never writes the slot separately"
    )

    reg.set_agent_state(artifact_id, releaser, MESIState.EXCLUSIVE, tick=8)  # type: ignore[attr-defined]
    reg.set_agent_state(  # type: ignore[attr-defined]
        artifact_id, releaser, MESIState.INVALID, trigger=_RELEASE_TRIGGER, tick=9
    )
    assert reg.get_last_reclamation(releaser, artifact_id) is None, (  # type: ignore[attr-defined]
        "a voluntary release recorded a reclamation slot; only a sweep reclaim may"
    )


def assert_fence_admits_absent_read_generation(factory: RegistryFactory) -> None:
    """Read-generation fence — ADMIT-ON-ABSENT leg (MUST-MATCH). Reproduced EXACTLY
    per the fence-parity lesson (it has drifted once before). A plain OCC writer
    that NEVER established a fence claim (SHARED, no captured ``read_generation``)
    is ADMITTED even after ``owner_generation`` has been bumped by an UNRELATED
    agent's reclaim — the ``is not None`` predicate is load-bearing, and version-
    CAS (not the fence) is this writer's lost-update protection.

    Contrast with :func:`assert_fence_rejects_superseded_read_generation`: a
    PRESENT-and-superseded read_generation is rejected; an ABSENT one is admitted.
    Both legs run so the asymmetry is pinned, not just one side."""
    reg = factory()
    artifact_id = uuid4()
    _register(reg, artifact_id, version=1)

    # An UNRELATED agent acquires + is reclaimed, bumping owner_generation to > 0.
    other = uuid4()
    reg.set_agent_state(artifact_id, other, MESIState.EXCLUSIVE, tick=1)  # type: ignore[attr-defined]
    reg.set_agent_state(  # type: ignore[attr-defined]
        artifact_id, other, MESIState.INVALID, trigger=_RECLAIM_TRIGGER, tick=2
    )
    assert reg.get_owner_generation(artifact_id) > 0  # type: ignore[attr-defined]

    # A FRESH plain OCC writer: SHARED, never captured a read_generation (absent).
    plain = uuid4()
    _seed_shared_writer(reg, artifact_id, plain, tick=3)
    assert reg.get_read_generation(artifact_id, plain) is None, (  # type: ignore[attr-defined]
        "the admit-on-absent scenario requires the writer to have NO captured "
        "read_generation — a SHARED grant must not capture one"
    )

    result = reg.commit_cas(  # type: ignore[attr-defined]
        artifact_id, plain, expected_version=1, content_hash=_hash("plain-occ"), tick=4
    )
    assert isinstance(result, tuple), (
        "admit-on-absent VIOLATED: a plain OCC writer with NO fence claim was "
        f"rejected — version-CAS, not the fence, is its protection. Got {result!r}"
    )
    updated, _invalidated = result
    assert updated.version == 2, "the admitted OCC writer must WIN and bump the version"


def _pair_of(reg: object, artifact_id: UUID) -> tuple[int, int]:
    """``(version, owner_generation)`` via the one pair-atomic accessor."""
    got = reg.get_artifact_and_generation(artifact_id)  # type: ignore[attr-defined]
    assert got is not None, "artifact vanished mid-scenario"
    artifact, generation = got
    return artifact.version, generation


def assert_version_and_generation_pair_is_untearable(factory: RegistryFactory) -> None:
    """Pair-atomicity of ``get_artifact_and_generation`` (MUST-MATCH). The
    member's contract obliges a SINGLE-INSTANT snapshot: the two values must
    have coexisted, so a concurrent sweep reclaim (which moves the generation
    WITHOUT moving the version) can never tear the pair. A backend that serves
    it as two independent reads passes every other scenario in this kit while
    silently reopening the reclaim-zombie EFFECT hole — the effect gate captures
    a torn pair, the boundary read returns the same torn pair, and the escaping
    effect fires through a reclaim.

    Teeth without ground truth: a mutator strictly alternates commit
    (version + 1) and sweep-class reclaim (generation + 1) from (1, 0), so the
    true pair sequence is (1,0) → (2,0) → (2,1) → (3,1) → … and therefore
    ``version - generation`` is ALWAYS 1 or 2. A read that pairs an old version
    with a newer generation (or the reverse) lands outside that band and is
    reported as a tear. The alternation is pinned SEQUENTIALLY first, so a
    backend whose transitions do not produce it fails as a wrong precondition
    rather than as a phantom tear."""
    reg = factory()
    artifact_id = uuid4()
    _register(reg, artifact_id, version=1)

    def advance(round_index: int) -> None:
        """One commit (version + 1) then one reclaim (generation + 1). The
        re-acquire is load-bearing: ``commit_cas`` leaves the committer in
        SHARED, and only an M/E holder's reclaim bumps the generation."""
        agent = uuid4()
        reg.set_agent_state(  # type: ignore[attr-defined]
            artifact_id, agent, MESIState.EXCLUSIVE, trigger="write",
            tick=round_index,
        )
        result = reg.commit_cas(  # type: ignore[attr-defined]
            artifact_id, agent, expected_version=round_index + 1,
            content_hash=_hash(f"c{round_index}"), tick=round_index,
        )
        assert isinstance(result, tuple), (
            "scenario invariant: the single mutator's commit must WIN "
            f"(round {round_index}); a loss would desynchronize the band check"
        )
        reg.set_agent_state(  # type: ignore[attr-defined]
            artifact_id, agent, MESIState.EXCLUSIVE, trigger="write",
            tick=round_index,
        )
        reg.set_agent_state(  # type: ignore[attr-defined]
            artifact_id, agent, MESIState.INVALID, trigger=_RECLAIM_TRIGGER,
            tick=round_index,
        )
        # Re-check the alternation EVERY round, via the single-value accessors
        # rather than the pair read under test -- those cannot tear, so a
        # backend whose transition semantics differ fails here as an explicit
        # PRECONDITION error instead of being misreported as a torn pair.
        seen_version = reg.get_artifact(artifact_id).version  # type: ignore[union-attr]
        seen_generation = reg.get_owner_generation(artifact_id)  # type: ignore[attr-defined]
        assert (seen_version, seen_generation) == (round_index + 2, round_index + 1), (
            "scenario precondition: each round must move BOTH legs exactly once "
            "(a commit bumps the version, a sweep-class reclaim bumps the "
            f"generation); round {round_index} left the artifact at "
            f"({seen_version}, {seen_generation})"
        )

    assert _pair_of(reg, artifact_id) == (1, 0)
    advance(0)

    # Feedback coupling, not a fixed round count: the mutator keeps advancing
    # until the observer has finished ALL its reads, so every observed read
    # overlaps live mutation — a two-read backend cannot dodge the tear by the
    # mutator finishing early, and an atomic backend ends the scenario as soon
    # as the observer is done.
    observer_reads = 300
    observer_done = threading.Event()
    torn: list[tuple[int, int]] = []
    errors: list[BaseException] = []

    def mutate() -> None:
        try:
            i = 1
            while not observer_done.is_set() and i < 100_000:
                advance(i)
                i += 1
        except BaseException as exc:  # pragma: no cover - surfaced below
            errors.append(exc)
            observer_done.set()

    def observe() -> None:
        try:
            for _ in range(observer_reads):
                version, generation = _pair_of(reg, artifact_id)
                if version - generation not in (1, 2):
                    torn.append((version, generation))
        except BaseException as exc:  # pragma: no cover - surfaced below
            errors.append(exc)
        finally:
            observer_done.set()

    writer = threading.Thread(target=mutate, name="pair-mutator")
    reader = threading.Thread(target=observe, name="pair-observer")
    writer.start()
    reader.start()
    writer.join()
    reader.join()
    if errors:
        raise errors[0]
    assert not torn, (
        "get_artifact_and_generation returned a TORN pair — the two values never "
        "coexisted. The mutator alternates commit/reclaim from (1, 0), so "
        f"version - generation must stay in {{1, 2}}; observed {torn[:5]}. A "
        "backend must serve this member as ONE atomic snapshot (a single row "
        "read under the write lock, or an equivalent seqlock), never two reads."
    )


def _bump_owner_generation(reg: object, artifact_id: UUID, *, times: int) -> None:
    """Move ``owner_generation`` up ``times`` steps at an unchanged version, each
    step an unrelated agent's E-acquire and sweep-class reclaim. The refusal-pair
    scenarios start from a non-zero epoch so a reported pair cannot pass as a
    zero default or a constant."""
    for _ in range(times):
        other = uuid4()
        reg.set_agent_state(artifact_id, other, MESIState.EXCLUSIVE, tick=1)  # type: ignore[attr-defined]
        reg.set_agent_state(  # type: ignore[attr-defined]
            artifact_id, other, MESIState.INVALID, trigger=_RECLAIM_TRIGGER, tick=1
        )


def _reclaim_holder(reg: object, artifact_id: UUID, holder: UUID) -> None:
    """``holder`` acquires EXCLUSIVE, capturing the current epoch, and a
    sweep-class reclaim drives it to INVALID, moving the epoch past that claim
    at an unchanged version: the reclaim-zombie the fence exists for."""
    reg.set_agent_state(artifact_id, holder, MESIState.EXCLUSIVE, tick=2)  # type: ignore[attr-defined]
    captured = reg.get_read_generation(artifact_id, holder)  # type: ignore[attr-defined]
    assert captured is not None, "an M/E acquire must capture a read_generation"
    reg.set_agent_state(  # type: ignore[attr-defined]
        artifact_id, holder, MESIState.INVALID, trigger=_RECLAIM_TRIGGER, tick=3
    )
    assert reg.get_owner_generation(artifact_id) > captured, (  # type: ignore[attr-defined]
        "a sweep-class reclaim must bump owner_generation past the captured "
        "read_generation, else the fence has nothing to reject"
    )


def _claim_of(reg: object, artifact_id: UUID, agent: UUID) -> tuple[int | None, int | None]:
    """The pair a refusal of ``agent`` must report, read through the single-value
    accessors just before the commit (the scenarios are sequential, so nothing
    moves between this read and the decision). No recorded claim reads as
    ``(None, None)``: an owner generation alone names no lost token."""
    captured = reg.get_read_generation(artifact_id, agent)  # type: ignore[attr-defined]
    if captured is None:
        return None, None
    return captured, reg.get_owner_generation(artifact_id)  # type: ignore[attr-defined]


def _assert_pair_reported(
    got: tuple[int | None, int | None], expected: tuple[int | None, int | None], refusal: str
) -> None:
    """Fail unless ``refusal`` carried exactly the pair its decision read. Exact
    values only: no ordering between the two is assumed here."""
    if got == expected:
        return
    verdict = "DROPPED the generation pair" if got == (None, None) else "carried the WRONG generation pair"
    raise AssertionError(
        f"{refusal} {verdict}: the decision read captured_generation={expected[0]}, "
        f"owner_generation={expected[1]}; the refusal carried "
        f"captured_generation={got[0]}, owner_generation={got[1]}. A backend must "
        "report the committer's recorded read_generation and the artifact's "
        "owner_generation, from the snapshot the refusal was decided against, on "
        "every refusal reason, and neither value when the committer has no "
        "recorded claim"
    )


def _pair_on(detail: ConflictDetail) -> tuple[int | None, int | None]:
    return detail.captured_generation, detail.owner_generation


def assert_commit_cas_refusals_carry_the_generation_pair(factory: RegistryFactory) -> None:
    """Refusal pair — ``commit_cas`` leg (MUST-MATCH). Every refusal carries the
    committer's recorded ``read_generation`` as ``captured_generation`` and the
    artifact's ``owner_generation``, both from the snapshot the refusal was
    decided against, whatever the reason; both are ``None`` exactly when the
    committer has no recorded claim. Four refusals, one artifact each:

    1. ``stale_read_generation``: a reclaimed holder at the unchanged version.
    2. ``other_holder``: a reader whose claim is current, so the pair reads equal.
    3. ``version_mismatch`` with a superseded claim: a reclaimed holder whose
       peer has since committed. Version-CAS decides first, so the reason hides
       the lost token and only the pair names it.
    4. ``version_mismatch`` with no claim: a plain SHARED writer, ``None``/``None``.

    Every epoch is moved twice before the scenario starts, so a zero default or
    a constant fails, and in 1 and 3 so does a swapped pair. The pair is
    compared to the single-value accessors, never to an ordering: only
    ``stale_read_generation`` implies one."""
    reg = factory()
    fenced, held, overtaken, plain = uuid4(), uuid4(), uuid4(), uuid4()
    for name, artifact_id in (
        ("fenced.md", fenced), ("held.md", held), ("overtaken.md", overtaken), ("plain.md", plain),
    ):
        _register(reg, artifact_id, version=1, name=name)
        _bump_owner_generation(reg, artifact_id, times=2)
    agent, peer = uuid4(), uuid4()

    # (1) stale_read_generation: reclaimed, re-granted SHARED without a capture.
    _reclaim_holder(reg, fenced, agent)
    reg.set_agent_state(fenced, agent, MESIState.SHARED, trigger="peer_regrant", tick=4)  # type: ignore[attr-defined]
    expected = _claim_of(reg, fenced, agent)
    result = reg.commit_cas(  # type: ignore[attr-defined]
        fenced, agent, expected_version=1, content_hash=_hash("fenced"), tick=5
    )
    assert isinstance(result, ConflictDetail), result
    assert result.reason == STALE_READ_GENERATION_REASON, result.reason
    _assert_pair_reported(_pair_on(result), expected, f"commit_cas's {result.reason} refusal")

    # (2) other_holder: the agent's own read captures the current epoch, then a
    # pessimistic peer takes MODIFIED; the agent commits at the correct version.
    reg.set_agent_state(held, agent, MESIState.SHARED, trigger="fetch", tick=6)  # type: ignore[attr-defined]
    reg.set_agent_state(held, peer, MESIState.MODIFIED, tick=7)  # type: ignore[attr-defined]
    expected = _claim_of(reg, held, agent)
    assert expected[0] is not None, "the agent's own fetch read must capture a read_generation"
    result = reg.commit_cas(  # type: ignore[attr-defined]
        held, agent, expected_version=1, content_hash=_hash("held"), tick=8
    )
    assert isinstance(result, ConflictDetail), result
    assert result.reason == OTHER_HOLDER_REASON, result.reason
    _assert_pair_reported(_pair_on(result), expected, f"commit_cas's {result.reason} refusal")

    # (3) version_mismatch over a superseded claim: reclaimed, then a peer wins.
    _reclaim_holder(reg, overtaken, agent)
    _seed_shared_writer(reg, overtaken, peer, tick=9)
    won = reg.commit_cas(  # type: ignore[attr-defined]
        overtaken, peer, expected_version=1, content_hash=_hash("peer"), tick=10
    )
    assert isinstance(won, tuple), f"scenario precondition: the peer's commit must win, got {won!r}"
    reg.set_agent_state(overtaken, agent, MESIState.SHARED, trigger="peer_regrant", tick=11)  # type: ignore[attr-defined]
    expected = _claim_of(reg, overtaken, agent)
    result = reg.commit_cas(  # type: ignore[attr-defined]
        overtaken, agent, expected_version=1, content_hash=_hash("overtaken"), tick=12
    )
    assert isinstance(result, ConflictDetail), result
    assert result.reason == VERSION_MISMATCH_REASON, result.reason
    _assert_pair_reported(
        _pair_on(result), expected, f"commit_cas's {result.reason} refusal over a superseded claim"
    )

    # (4) version_mismatch with no claim: a plain SHARED writer behind a peer.
    _seed_shared_writer(reg, plain, peer, tick=13)
    won = reg.commit_cas(  # type: ignore[attr-defined]
        plain, peer, expected_version=1, content_hash=_hash("peer"), tick=14
    )
    assert isinstance(won, tuple), f"scenario precondition: the peer's commit must win, got {won!r}"
    _seed_shared_writer(reg, plain, agent, tick=15)
    assert reg.get_read_generation(plain, agent) is None, (  # type: ignore[attr-defined]
        "scenario precondition: a SHARED grant must not capture a read_generation"
    )
    result = reg.commit_cas(  # type: ignore[attr-defined]
        plain, agent, expected_version=1, content_hash=_hash("plain"), tick=16
    )
    assert isinstance(result, ConflictDetail), result
    assert result.reason == VERSION_MISMATCH_REASON, result.reason
    _assert_pair_reported(
        _pair_on(result), (None, None), f"commit_cas's {result.reason} refusal with no claim"
    )


def assert_commit_all_refusals_carry_each_members_generation_pair(factory: RegistryFactory) -> None:
    """Refusal pair — ``commit_all`` leg (MUST-MATCH). A refused batch names every
    failing member's own ``ConflictDetail``, and each carries THAT member's pair
    from the batch's CHECK snapshot, as :func:`assert_commit_cas_refusals_carry_the_generation_pair`
    requires of a single commit. One batch, three members:

    - fenced: the committer's claim was superseded at an unchanged version
      (``stale_read_generation``);
    - overtaken: the committer's claim is current but a peer has since committed
      (``version_mismatch``, the pair reads equal);
    - plain: no recorded claim, and a peer has since committed
      (``version_mismatch``, ``None``/``None``).

    The members' epochs differ, so a backend that reports one member's pair on
    another fails, as does one that reports the pair for one reason only."""
    reg = factory()
    fenced, overtaken, plain = uuid4(), uuid4(), uuid4()
    for name, artifact_id, bumps in (
        ("fenced.md", fenced, 2), ("overtaken.md", overtaken, 3), ("plain.md", plain, 2),
    ):
        _register(reg, artifact_id, version=1, name=name)
        _bump_owner_generation(reg, artifact_id, times=bumps)
    agent, peer = uuid4(), uuid4()

    _reclaim_holder(reg, fenced, agent)
    reg.set_agent_state(fenced, agent, MESIState.SHARED, trigger="peer_regrant", tick=4)  # type: ignore[attr-defined]

    # The agent's own read captures the epoch; the peer's win invalidates the
    # agent at a version move, which leaves the epoch and the claim alone.
    reg.set_agent_state(overtaken, agent, MESIState.SHARED, trigger="fetch", tick=5)  # type: ignore[attr-defined]
    for artifact_id in (overtaken, plain):
        _seed_shared_writer(reg, artifact_id, peer, tick=6)
        won = reg.commit_cas(  # type: ignore[attr-defined]
            artifact_id, peer, expected_version=1, content_hash=_hash("peer"), tick=7
        )
        assert isinstance(won, tuple), f"scenario precondition: the peer's commit must win, got {won!r}"
    reg.set_agent_state(overtaken, agent, MESIState.SHARED, trigger="peer_regrant", tick=8)  # type: ignore[attr-defined]
    _seed_shared_writer(reg, plain, agent, tick=8)

    expected = {artifact_id: _claim_of(reg, artifact_id, agent) for artifact_id in (fenced, overtaken, plain)}
    assert expected[overtaken][0] is not None, "the agent's own fetch read must capture a read_generation"
    assert expected[plain] == (None, None), (
        "scenario precondition: a SHARED grant must not capture a read_generation"
    )
    result = reg.commit_all(  # type: ignore[attr-defined]
        agent,
        {
            artifact_id: CommitAllEntry(expected_version=1, content_hash=_hash(f"batch-{artifact_id}"))
            for artifact_id in (fenced, overtaken, plain)
        },
        tick=9,
    )
    assert isinstance(result, MultiCommitConflict), result
    assert set(result.per_artifact) == {fenced, overtaken, plain}, (
        f"a refused batch must name every failing member, got {set(result.per_artifact)}"
    )
    for label, artifact_id, reason in (
        ("fenced", fenced, STALE_READ_GENERATION_REASON),
        ("overtaken", overtaken, VERSION_MISMATCH_REASON),
        ("plain", plain, VERSION_MISMATCH_REASON),
    ):
        detail = result.per_artifact[artifact_id]
        assert detail.reason == reason, f"{label}: {detail.reason}"
        _assert_pair_reported(
            _pair_on(detail), expected[artifact_id],
            f"commit_all's {reason} refusal for the {label} member",
        )


def assert_commit_all_refuses_a_recorded_member_that_must_be_new(factory: RegistryFactory) -> None:
    """A batch may mark a file that must not exist yet (MUST-MATCH). A path is
    registered at version 1 without content, and a first read records its content
    at the same version, so the version cannot tell the two apart. A marked member
    whose row has recorded content is refused ``version_mismatch`` in the step
    that commits, and holds the whole batch. One whose row has none lands."""
    reg = factory()
    agent, recorded, fresh = uuid4(), uuid4(), uuid4()
    _register(reg, recorded, name="recorded.md")
    reg.register_artifact(Artifact(id=fresh, name="fresh.md", version=1, content_hash=""), content="")  # type: ignore[attr-defined]
    before = [reg.get_artifact(artifact_id) for artifact_id in (recorded, fresh)]  # type: ignore[attr-defined]
    must_be_new = CommitAllEntry(expected_version=1, content_hash=_hash("new"), must_be_new=True)

    held = reg.commit_all(agent, {recorded: must_be_new, fresh: must_be_new})  # type: ignore[attr-defined]
    assert isinstance(held, MultiCommitConflict), (
        f"a member that must be new landed over recorded content: commit_all answered {held!r}"
    )
    reasons = {artifact_id: detail.reason for artifact_id, detail in held.per_artifact.items()}
    assert reasons == {recorded: VERSION_MISMATCH_REASON}, reasons
    after = [reg.get_artifact(artifact_id) for artifact_id in (recorded, fresh)]  # type: ignore[attr-defined]
    assert after == before, "a held batch must change neither member"

    unmarked = CommitAllEntry(expected_version=1, content_hash=_hash("read, then written"))
    landed = reg.commit_all(agent, {recorded: unmarked, fresh: must_be_new})  # type: ignore[attr-defined]
    assert isinstance(landed, MultiCommitResult), f"a file with no recorded content is new, got {landed!r}"
    assert dict(landed.versions) == {recorded: 2, fresh: 2}


def assert_fenced_persist_raise_carries_the_generation_pair(factory: RegistryFactory) -> None:
    """Refusal pair — fenced-persist leg (MUST-MATCH). The pessimistic commit's
    persist, ``set_artifact_and_content(fence_agent_id=...)``, raises
    :class:`StaleReadGeneration` for a committer whose claim was superseded, and
    the raise carries the two values the fence compared as
    ``captured_generation`` and ``owner_generation``. Inside the shipped service
    the decision hold covers this persist, so the raise is reachable only at
    registry level or through a second writer on the same store; the scenario
    drives it at registry level, and the version must not move."""
    reg = factory()
    artifact_id = uuid4()
    _register(reg, artifact_id, version=1)
    _bump_owner_generation(reg, artifact_id, times=2)
    holder = uuid4()
    _reclaim_holder(reg, artifact_id, holder)
    expected = _claim_of(reg, artifact_id, holder)

    late = Artifact(id=artifact_id, name="plan.md", version=2, content_hash=_hash("late"))
    try:
        reg.set_artifact_and_content(artifact_id, late, "late", fence_agent_id=holder)  # type: ignore[attr-defined]
    except StaleReadGeneration as exc:
        got = (exc.captured_generation, exc.owner_generation)
    else:
        raise AssertionError(
            "the fence FAILED to refuse a reclaim-zombie's persist: "
            "set_artifact_and_content(fence_agent_id=...) persisted over a "
            "superseded read_generation"
        )
    _assert_pair_reported(got, expected, "set_artifact_and_content's StaleReadGeneration raise")
    assert reg.get_artifact(artifact_id).version == 1  # type: ignore[attr-defined]


# ---------------------------------------------------------------------------
# The refusal-pair races: the pair comes from the decision snapshot even
# while the state it was read from keeps moving. The sequential scenarios above
# cannot see a binding that decides correctly and then reads the pair again.
# ---------------------------------------------------------------------------

# Fine-grained GIL switching, so a binding that reads the pair in a second step
# is preempted between the decision and that read.
_RACE_SWITCH_INTERVAL = 1e-6

# The races name their threads. A teeth stub that starves the mutator finds the
# thread it must wait for by these names.
COMMIT_RACE_COMMITTER_THREAD = "commit-race-committer"
COMMIT_RACE_MUTATOR_THREAD = "commit-race-mutator"
FENCE_RACE_ZOMBIE_THREAD = "fence-race-zombie"
FENCE_RACE_MUTATOR_THREAD = "fence-race-mutator"
CUT_RACE_CAPTURER_THREAD = "cut-race-capturer"
CUT_RACE_MUTATOR_THREAD = "cut-race-mutator"

_COMMIT_RACE_ATTEMPTS = 400
_FENCE_RACE_ATTEMPTS = 1000
_CUT_RACE_ATTEMPTS = 400
_MUTATOR_ROUND_CAP = 100_000

# Below this many distinct decision snapshots the mutator barely ran while the
# actor did, so a clean run would prove nothing. An actor that has made its
# attempts keeps going until its refusals reach the floor. It gives up only
# after this many times its attempts AND a minimum run time: on a loaded runner
# the mutator thread can start late or be descheduled for a while, and an
# in-memory actor makes ten thousand attempts in tens of milliseconds, so a
# budget counted in attempts alone ends the run before the mutator has run.
MIN_DISTINCT_SNAPSHOTS = 20
_ATTEMPT_CAP_FACTOR = 10
_MIN_RACE_SECONDS = 3.0

# A degraded binding fails on nearly every refusal; a few examples are enough
# to name the fault, and stopping early keeps its run short.
_VIOLATIONS_KEPT = 5

SNAPSHOT_VIOLATION = "NOT read from its decision snapshot"
CUT_VIOLATION = "MIXED two batches"
STARVED_RACE = "was STARVED"

# How the two refusal-pair races name their evidence when they fail.
_PAIR_VIOLATION = f"a refusal carried a generation pair {SNAPSHOT_VIOLATION}"
_PAIR_REMEDY = (
    "A backend must read captured_generation and owner_generation in "
    "the same step that decides the refusal, never in a second read after it"
)


@dataclass
class _RaceTally:
    """What one race's actor saw: the distinct decision snapshots its refusals
    reported, and every refusal whose pair no decision could have read."""

    snapshots: set[tuple[object, ...]] = field(default_factory=set)
    violations: list[str] = field(default_factory=list)
    attempts: int = 0
    seconds: float = 0.0

    def is_full(self) -> bool:
        return len(self.violations) >= _VIOLATIONS_KEPT


class _Race(Protocol):
    """One race: an actor that refuses or reads, a mutator that moves the
    state it acts on, and what the actor saw. ``violation`` and ``remedy``
    say what one violation is and what a backend must do instead; ``observed``
    names what the starvation floor counts."""

    name: str
    attempts: int
    thread_names: tuple[str, str]
    tally: _RaceTally
    violation: str
    remedy: str
    observed: str

    def attempt(self, index: int) -> None:
        ...

    def advance(self, round_index: int) -> None:
        ...


def _actor_is_done(race: _Race, index: int, elapsed: float) -> bool:
    if race.tally.is_full():
        return True
    if index >= race.attempts and len(race.tally.snapshots) >= MIN_DISTINCT_SNAPSHOTS:
        return True
    return index >= race.attempts * _ATTEMPT_CAP_FACTOR and elapsed >= _MIN_RACE_SECONDS


def _run_race(race: _Race) -> None:
    """Run the race's actor beside its mutator, each yielding after every
    attempt or round, until the actor is done; then judge what it saw. The
    actor starts first, so the starving teeth stub can find its thread."""
    actor_done, mutator_failed = threading.Event(), threading.Event()
    errors: list[BaseException] = []

    def mutate() -> None:
        try:
            round_index = 1
            while not actor_done.is_set() and round_index < _MUTATOR_ROUND_CAP:
                race.advance(round_index)
                round_index += 1
                time.sleep(0)
        except BaseException as exc:  # pragma: no cover - surfaced below
            errors.append(exc)
            mutator_failed.set()

    def act() -> None:
        started, index = time.monotonic(), 0
        try:
            while not mutator_failed.is_set() and not _actor_is_done(race, index, time.monotonic() - started):
                race.attempt(index)
                index += 1
                # Without this the actor re-takes the store's lock before the
                # waiting mutator wakes, and most attempts land on one state.
                time.sleep(0)
        except BaseException as exc:  # pragma: no cover - surfaced below
            errors.append(exc)
        finally:
            race.tally.attempts, race.tally.seconds = index, time.monotonic() - started
            actor_done.set()

    _join_with_fine_switching(
        threading.Thread(target=act, name=race.thread_names[0]),
        threading.Thread(target=mutate, name=race.thread_names[1]),
    )
    if errors:
        raise errors[0]
    _assert_race_outcome(race)


def _join_with_fine_switching(*threads: threading.Thread) -> None:
    previous = sys.getswitchinterval()
    sys.setswitchinterval(_RACE_SWITCH_INTERVAL)
    try:
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    finally:
        sys.setswitchinterval(previous)


def _assert_race_outcome(race: _Race) -> None:
    """A snapshot violation first: a wrong pair is evidence however few states the
    run covered. Only a clean run is judged on coverage."""
    tally = race.tally
    if tally.violations:
        raise AssertionError(f"{race.name}: {race.violation}; " + "; ".join(tally.violations) + f". {race.remedy}")
    if len(tally.snapshots) < MIN_DISTINCT_SNAPSHOTS:
        raise AssertionError(
            f"{race.name} {STARVED_RACE}: in {tally.attempts} attempts over {tally.seconds:.1f} s "
            f"{race.observed} only {len(tally.snapshots)} distinct "
            f"states (floor {MIN_DISTINCT_SNAPSHOTS}). The mutator "
            "barely ran while the actor did, so this run proved nothing either way; "
            "it is not a violation. Rerun it on a less loaded runner"
        )


def _commit_race_problem(reason: str, expected: int, current: int, pair: tuple[int | None, int | None]) -> str | None:
    """What makes one commit-race refusal impossible for a decision taken on a state
    the schedule passes through, or ``None``."""
    captured, owner = pair
    if captured is None or owner is None:
        return "the pair is missing, though the committer holds a recorded claim"
    if reason == STALE_READ_GENERATION_REASON and not (expected == current and captured < owner):
        return "stale_read_generation needs expected == current and captured < owner"
    if reason == VERSION_MISMATCH_REASON and not expected < current:
        return "version_mismatch needs expected < current"
    if reason == OTHER_HOLDER_REASON and expected != current:
        return "other_holder needs expected == current"
    if current - owner not in (0, 1):
        return (
            "the schedule moves the owner once and then the version once per "
            "round, so current_version - owner_generation stays in {0, 1}"
        )
    return None


class _CommitRace:
    """The commit race's two artifacts, three agents and true state. See
    :func:`assert_commit_refusal_pairs_come_from_the_decision_snapshot`."""

    name = "commit race"
    attempts = _COMMIT_RACE_ATTEMPTS
    thread_names = (COMMIT_RACE_COMMITTER_THREAD, COMMIT_RACE_MUTATOR_THREAD)
    violation, remedy, observed = _PAIR_VIOLATION, _PAIR_REMEDY, "its refusals landed on"

    def __init__(self, reg: object) -> None:
        self.reg = reg
        self.artifacts = (uuid4(), uuid4())
        self.committer, self.unrelated, self.peer = uuid4(), uuid4(), uuid4()
        for name, artifact_id in zip(("first.md", "second.md"), self.artifacts):
            _register(reg, artifact_id, version=1, name=name)
        # (version, owner_generation) per artifact, moved only by advance().
        self.truth = {artifact_id: (1, 0) for artifact_id in self.artifacts}
        # The version the committer was last told, per artifact.
        self.expected = {artifact_id: 1 for artifact_id in self.artifacts}
        self.tally = _RaceTally()

    def advance(self, round_index: int) -> None:
        """One mutator round, each move on both artifacts. The committer's
        fetch lands while the unrelated agent holds EXCLUSIVE and the reclaim
        right after it supersedes the claim, so the committer's claim is
        current only while a peer holds M/E: none of its commits can be
        admitted, and only the peer below moves the version."""
        reg, tick = self.reg, round_index
        for artifact_id in self.artifacts:
            reg.set_agent_state(artifact_id, self.unrelated, MESIState.EXCLUSIVE, tick=tick)  # type: ignore[attr-defined]
        for artifact_id in self.artifacts:
            reg.set_agent_state(artifact_id, self.committer, MESIState.SHARED, trigger="fetch", tick=tick)  # type: ignore[attr-defined]
        for artifact_id in self.artifacts:
            reg.set_agent_state(  # type: ignore[attr-defined]
                artifact_id, self.unrelated, MESIState.INVALID, trigger=_RECLAIM_TRIGGER, tick=tick
            )
        for artifact_id in self.artifacts:
            version, owner = self.truth[artifact_id]
            won = reg.commit_cas(  # type: ignore[attr-defined]
                artifact_id, self.peer, expected_version=version,
                content_hash=_hash(f"peer-{round_index}"), tick=tick,
            )
            assert isinstance(won, tuple), (
                f"scenario precondition: the claimless peer's commit must win (round {round_index}), got {won!r}"
            )
            self.truth[artifact_id] = (version + 1, owner + 1)
        self._recheck(round_index)

    def _recheck(self, round_index: int) -> None:
        # Single-value accessors, so a backend whose transitions differ fails
        # here as a precondition rather than as a phantom snapshot violation.
        for artifact_id in self.artifacts:
            version, owner = self.truth[artifact_id]
            seen = (
                self.reg.get_artifact(artifact_id).version,  # type: ignore[attr-defined]
                self.reg.get_owner_generation(artifact_id),  # type: ignore[attr-defined]
                self.reg.get_read_generation(artifact_id, self.committer),  # type: ignore[attr-defined]
            )
            assert seen == (version, owner, owner - 1), (
                "scenario precondition: each round must move the owner and the "
                "version once and leave the committer's claim one behind the "
                f"owner; round {round_index} left (version, owner, claim) at {seen}, "
                f"expected {(version, owner, owner - 1)}"
            )

    def attempt(self, index: int) -> None:
        """commit_cas on the first artifact, or a commit_all over both, in
        turn, each expecting the version this committer was last told."""
        refused = self._commit_first(index) if index % 2 == 0 else self._commit_both(index)
        for artifact_id, (entry, detail) in refused.items():
            self._check(entry, detail, (artifact_id, self.expected[artifact_id]))
            self.expected[artifact_id] = detail.current_version

    def _commit_first(self, index: int) -> dict[UUID, tuple[str, ConflictDetail]]:
        first = self.artifacts[0]
        result = self.reg.commit_cas(  # type: ignore[attr-defined]
            first, self.committer, expected_version=self.expected[first],
            content_hash=_hash(f"committer-{index}"), tick=index,
        )
        assert isinstance(result, ConflictDetail), (
            "commit_cas ADMITTED a commit no state of this schedule allows: the "
            f"committer's claim is current only while a peer holds EXCLUSIVE, got {result!r}"
        )
        return {first: ("commit_cas", result)}

    def _commit_both(self, index: int) -> dict[UUID, tuple[str, ConflictDetail]]:
        writes = {
            artifact_id: CommitAllEntry(
                expected_version=self.expected[artifact_id], content_hash=_hash(f"batch-{index}-{artifact_id}")
            )
            for artifact_id in self.artifacts
        }
        result = self.reg.commit_all(self.committer, writes, tick=index)  # type: ignore[attr-defined]
        assert isinstance(result, MultiCommitConflict), (
            "commit_all ADMITTED a batch no state of this schedule allows: the "
            f"committer's claim is current only while a peer holds EXCLUSIVE, got {result!r}"
        )
        return {artifact_id: ("commit_all", detail) for artifact_id, detail in result.per_artifact.items()}

    def _check(self, entry: str, detail: ConflictDetail, target: tuple[UUID, int]) -> None:
        artifact_id, expected = target
        pair = _pair_on(detail)
        self.tally.snapshots.add((artifact_id, detail.current_version, *pair))
        problem = _commit_race_problem(detail.reason, expected, detail.current_version, pair)
        if problem is not None:
            self.tally.violations.append(
                f"{entry}'s {detail.reason} refusal at expected_version={expected} "
                f"reported current_version={detail.current_version}, "
                f"captured_generation={pair[0]}, owner_generation={pair[1]} ({problem})"
            )


def assert_commit_refusal_pairs_come_from_the_decision_snapshot(factory: RegistryFactory) -> None:
    """Refusal pair under concurrency — the commit race (MUST-MATCH). The
    pair a refusal carries comes from the snapshot that decided it, never from
    a later read, on ``commit_cas`` and per ``commit_all`` member.

    A mutator repeats one round on two artifacts, yielding after each round:
    an unrelated agent acquires EXCLUSIVE; the committer's own ``"fetch"`` read
    re-captures its claim; a sweep-class reclaim of the unrelated agent moves
    ``owner_generation`` past that claim without moving the version; a
    claimless peer commits, moving the version. The committer's claim is
    therefore current only while a peer holds EXCLUSIVE, so none of its
    commits can be admitted and only the mutator moves the version. Meanwhile
    the committer alternates ``commit_cas`` on the first artifact and a
    ``commit_all`` over both, each time expecting the version it was last told.
    Every refusal must be consistent with its own reason:

    - ``stale_read_generation``: expected == current and captured < owner;
    - ``version_mismatch``: expected < current;
    - ``other_holder``: expected == current;

    and its ``(current_version, owner_generation)`` must be a state the
    schedule passes through. Each round moves the owner once and then the
    version once, so ``current_version - owner_generation`` stays in {0, 1}; a
    pair re-read after the decision leaves that band once the owner has moved
    past the decision's version. No check orders the two generations beyond
    what the reason implies.

    One departure from the kit's usual concurrency pattern: both threads share
    ONE store handle. A second SQLite handle for the mutator flakes with
    ``database is locked`` at this write rate, which would fail the race for a
    reason unrelated to the pair's snapshot.

    A starved run, whose refusals landed on fewer than
    :data:`MIN_DISTINCT_SNAPSHOTS` distinct decision snapshots, fails with its
    own message rather than as a snapshot violation: the mutator barely ran, so the
    run proved nothing either way."""
    race = _CommitRace(factory())
    # One sequential round first: the committer then holds a superseded claim,
    # and its first commit, expecting version 1, is refused.
    race.advance(0)
    _run_race(race)


class _FenceRace:
    """The fence race's artifact, two agents and true owner generation. See
    :func:`assert_fenced_persist_raise_pair_comes_from_the_decision_snapshot`."""

    name = "fence race"
    attempts = _FENCE_RACE_ATTEMPTS
    thread_names = (FENCE_RACE_ZOMBIE_THREAD, FENCE_RACE_MUTATOR_THREAD)
    violation, remedy, observed = _PAIR_VIOLATION, _PAIR_REMEDY, "its refusals landed on"

    def __init__(self, reg: object) -> None:
        self.reg = reg
        self.artifact_id = uuid4()
        _register(reg, self.artifact_id, version=1)
        self.zombie, self.unrelated = uuid4(), uuid4()
        reg.set_agent_state(self.artifact_id, self.zombie, MESIState.SHARED, trigger="fetch", tick=0)  # type: ignore[attr-defined]
        self.owner = 0
        # A persist the fence admits lands at the unchanged version, so the
        # race never moves the version.
        self.late = Artifact(id=self.artifact_id, name="plan.md", version=1, content_hash=_hash("zombie"))
        self.tally = _RaceTally()

    def advance(self, round_index: int) -> None:
        """An unrelated agent's reclaim (owner + 1), a yield, then the zombie's
        own read (claim := owner): owner - claim alternates between 1 and 0."""
        reg, artifact_id = self.reg, self.artifact_id
        reg.set_agent_state(artifact_id, self.unrelated, MESIState.EXCLUSIVE, tick=round_index)  # type: ignore[attr-defined]
        reg.set_agent_state(  # type: ignore[attr-defined]
            artifact_id, self.unrelated, MESIState.INVALID, trigger=_RECLAIM_TRIGGER, tick=round_index
        )
        self.owner += 1
        self._recheck(self.owner - 1, round_index)
        # The fence raises only between the reclaim and the zombie's own read.
        # Yield inside that window, or a busy runner almost never schedules the
        # zombie there and the run starves.
        time.sleep(0)
        reg.set_agent_state(artifact_id, self.zombie, MESIState.SHARED, trigger="fetch", tick=round_index)  # type: ignore[attr-defined]
        self._recheck(self.owner, round_index)

    def _recheck(self, claim: int, round_index: int) -> None:
        seen = (
            self.reg.get_owner_generation(self.artifact_id),  # type: ignore[attr-defined]
            self.reg.get_read_generation(self.artifact_id, self.zombie),  # type: ignore[attr-defined]
        )
        assert seen == (self.owner, claim), (
            "scenario precondition: a reclaim must move the owner once and the "
            "zombie's own fetch must re-capture it; round "
            f"{round_index} left (owner, claim) at {seen}, expected {(self.owner, claim)}"
        )

    def attempt(self, index: int) -> None:
        """One fenced persist by the zombie."""
        try:
            self.reg.set_artifact_and_content(  # type: ignore[attr-defined]
                self.artifact_id, self.late, "zombie", fence_agent_id=self.zombie
            )
        except StaleReadGeneration as exc:
            self._check((exc.captured_generation, exc.owner_generation))

    def _check(self, pair: tuple[int | None, int | None]) -> None:
        self.tally.snapshots.add(pair)
        captured, owner = pair
        if captured is not None and owner is not None and owner - captured == 1:
            return
        self.tally.violations.append(
            "set_artifact_and_content's StaleReadGeneration raise reported "
            f"captured_generation={captured}, owner_generation={owner} (every "
            "state this schedule passes through has owner - claim in {0, 1}, "
            "and the fence raises only at 1)"
        )


def assert_fenced_persist_raise_pair_comes_from_the_decision_snapshot(factory: RegistryFactory) -> None:
    """Refusal pair under concurrency — the fence race (MUST-MATCH). At the
    fenced persist: the :class:`StaleReadGeneration` raised by
    ``set_artifact_and_content(fence_agent_id=...)`` carries the two values the
    fence compared, never a later read of them.

    A mutator alternates an unrelated agent's sweep-class reclaim
    (``owner_generation`` + 1) with the zombie's own ``"fetch"`` read (claim :=
    owner), yielding after each reclaim and after each round. Every state the
    schedule passes through then has ``owner_generation - captured_generation``
    in {0, 1}, and the fence raises only at 1, so every raise must carry
    exactly 1. A pair re-read after the decision reports 0 once the zombie's
    next read has landed, or 2 or more once the next reclaim has. One store
    handle, and the starved-run floor, as in
    :func:`assert_commit_refusal_pairs_come_from_the_decision_snapshot`."""
    _run_race(_FenceRace(factory()))


class _CutRace:
    """The cut race's two artifacts, the one writer that moves them together,
    and what the capturer saw. See :func:`assert_capture_never_mixes_a_batch`."""

    name = "cut race"
    attempts = _CUT_RACE_ATTEMPTS
    thread_names = (CUT_RACE_CAPTURER_THREAD, CUT_RACE_MUTATOR_THREAD)
    violation = f"a captured cut {CUT_VIOLATION}"
    remedy = "A backend must read every version one capture pins in a single step, never one artifact at a time"
    observed = "its captures saw"

    def __init__(self, reg: object) -> None:
        self.reg = reg
        self.artifacts = (uuid4(), uuid4())
        for name, artifact_id in zip(("left.md", "right.md"), self.artifacts):
            _register(reg, artifact_id, version=1, name=name)
        self.writer, self.version = uuid4(), 1
        self.tally = _RaceTally()

    def advance(self, round_index: int) -> None:
        """One batch moving both artifacts from one version to the next."""
        writes = {
            artifact_id: CommitAllEntry(expected_version=self.version, content_hash=_hash(f"batch-{round_index}"))
            for artifact_id in self.artifacts
        }
        result = self.reg.commit_all(self.writer, writes, tick=round_index)  # type: ignore[attr-defined]
        assert isinstance(result, MultiCommitResult), (
            f"scenario precondition: the only writer's batch must land (round {round_index}), got {result!r}"
        )
        self.version += 1

    def attempt(self, index: int) -> None:
        """One capture of both artifacts, always under the same session token."""
        cut = self.reg.capture_version_vector(self.artifacts, "cut-race-session")  # type: ignore[attr-defined]
        assert isinstance(cut, dict), f"scenario precondition: both artifacts exist, got {cut!r}"
        left, right = (cut[artifact_id] for artifact_id in self.artifacts)
        self.tally.snapshots.add((left, right))
        if left != right:
            self.tally.violations.append(
                f"capture_version_vector pinned one artifact at version {left} and the other at {right}"
            )


def assert_capture_never_mixes_a_batch(factory: RegistryFactory) -> None:
    """Session capture under concurrency — the cut race (MUST-MATCH). A cut
    pinned by ``capture_version_vector`` is one consistent state of the store:
    it never shows one member of a ``commit_all`` batch from before the batch
    and another from after it.

    The only writer moves two artifacts together, from one version to the
    next, round after round, yielding after each; meanwhile the capturer pins
    both, so every cut must show them at one version. A capture that reads
    one artifact, lets the batch land and then reads the other reports two
    versions. One store handle, and the starved-run floor, as in
    :func:`assert_commit_refusal_pairs_come_from_the_decision_snapshot`."""
    _run_race(_CutRace(factory()))


def assert_session_fail_closed_on_foreign_and_reaped(factory: RegistryFactory) -> None:
    """Session fail-closed refusals (MUST-MATCH). Two typed refusals a conforming
    backend must reproduce identically, NEVER serving live HEAD:

    1. A FOREIGN caller (not the session owner) reading a live session RAISES
       :class:`SessionInvalidated` (owner-isolation, R13) — matched by its typed
       ``reason``, not a message substring.
    2. A REAPED / released token classifies as ``session_invalidated`` on read —
       a typed :class:`SessionReadRejection`, never a live-HEAD fall-through.
    """
    reg = factory()
    svc = CoordinatorService(reg)
    artifact_id = uuid4()
    art = Artifact(id=artifact_id, name="plan.md", version=1, content_hash="h")
    reg.register_artifact(art, content="PINNED-V1")  # type: ignore[attr-defined]

    owner = uuid4()
    session = svc.begin_session(read_set=[artifact_id], owner=owner)
    assert isinstance(session, SnapshotSession)
    token = session.session_token

    # (1) A foreign caller is rejected fail-closed (owner-isolation).
    try:
        svc.session_read(token, artifact_id, caller=uuid4())
    except SessionInvalidated as exc:
        assert exc.reason == SESSION_INVALIDATED_REASON, exc.reason
    else:
        raise AssertionError(
            "a FOREIGN caller was NOT rejected — session owner-isolation (R13) "
            "must fail closed, never serve another owner's cut"
        )

    # (2) A reaped/released token classifies session_invalidated on read.
    reg.release_session(token)  # type: ignore[attr-defined]
    result = svc.session_read(token, artifact_id, caller=owner)
    assert isinstance(result, SessionReadRejection), (
        "a released session token served (or crashed) instead of failing closed"
    )
    assert result.reason == SESSION_INVALIDATED_REASON, result.reason


# ---------------------------------------------------------------------------
# Forgetting an ended identity. Each obligation's failure text is named here
# so the teeth tests can tell which one a stub was caught dropping.
# ---------------------------------------------------------------------------

FORGET_REFUSED_WHILE_WRITING = "forgot an identity that holds a write grant"
FORGET_CHANGED_WHILE_REFUSING = "changed the identity's records and still refused"
FORGET_REFUSED_UNTYPED = "refused with a plain ValueError, not ForgetRefused"
FORGET_REFUSED_FOR_A_PEER = "refused on another identity's write grant"
FORGET_MISCOUNTED = "misreported how many rows it removed"
FORGET_KEPT_THE_HEARTBEAT = "left the ended identity's heartbeat"
FORGET_KEPT_THE_TRANSIENT = "left the ended identity's transient state"
FORGET_TOUCHED_A_PEER = "changed another identity's records"
FORGET_DROPPED_RECLAIM_ROW = "deleted the row that records a sweep reclaim"
FORGET_KEPT_A_READER = "left the ended identity reading"


@dataclass(frozen=True)
class _EndedIdentity:
    """An identity seeded through the service on three files beside a peer:
    ``read``, which both read and the peer then writes, so the peer holds a
    write grant there, and on which the identity is left mid-transition;
    ``reclaimed``, whose write grant the sweep took and which it then read
    again; ``held``, on which it holds a write grant."""

    ended: UUID
    peer: UUID
    read: UUID
    reclaimed: UUID
    held: UUID

    @property
    def files(self) -> tuple[UUID, UUID, UUID]:
        return (self.read, self.reclaimed, self.held)


def _read_as(svc: CoordinatorService, agent: UUID, artifact_id: UUID) -> MESIState:
    """Read ``artifact_id`` as ``agent`` through the service, returning the grant."""
    request = FetchRequest(artifact_id=artifact_id, requesting_agent_id=agent, requested_at_tick=1)
    return svc.fetch(request).state_grant


def _identity_records(reg: object, agent: UUID, files: tuple[UUID, ...]) -> tuple[object, ...]:
    """Every value the base contract reads back for one identity."""
    per_file = tuple(
        (
            reg.get_agent_state(artifact_id, agent),  # type: ignore[attr-defined]
            reg.get_agent_transient(artifact_id, agent),  # type: ignore[attr-defined]
            reg.get_transient_tick(artifact_id, agent),  # type: ignore[attr-defined]
            reg.get_read_generation(artifact_id, agent),  # type: ignore[attr-defined]
            reg.last_observed_version_for(artifact_id, agent),  # type: ignore[attr-defined]
            reg.get_last_reclamation(agent, artifact_id),  # type: ignore[attr-defined]
            reg.granted_at_tick(agent, artifact_id),  # type: ignore[attr-defined]
        )
        for artifact_id in files
    )
    return per_file, reg.last_heartbeat_tick(agent)  # type: ignore[attr-defined]


def _seed_ended_identity(reg: object, svc: CoordinatorService) -> _EndedIdentity:
    """Lay the identity's rows down with the service's own reads, writes and
    sweep, the way a coordinator does. It never sends a heartbeat before the
    sweep, so the sweep takes its write grant on ``reclaimed``. The peer,
    which sends none either, writes ``read`` only after the sweep, so its
    grant survives to the forget. Last, the identity starts a read of
    ``read`` again that has not completed: a transient state, with its tick."""
    world = _EndedIdentity(*(uuid4() for _ in range(5)))
    for name, artifact_id in zip(("forget-read.md", "forget-reclaimed.md", "forget-held.md"), world.files):
        _register(reg, artifact_id, name=name)
    _read_as(svc, world.peer, world.read)
    _read_as(svc, world.ended, world.read)
    svc.write(agent_id=world.ended, artifact_id=world.reclaimed, issued_at_tick=2)
    swept = svc.enforce_liveness(
        current_tick=10, thresholds=LivenessThresholds(transient_timeout=1_000, heartbeat_timeout=5, max_hold=1_000)
    )
    assert swept == 1, f"scenario precondition: the sweep reclaims one grant, reclaimed {swept}"
    _read_as(svc, world.peer, world.reclaimed)
    reread = _read_as(svc, world.ended, world.reclaimed)
    assert reread == MESIState.SHARED and reg.get_last_reclamation(world.ended, world.reclaimed), (  # type: ignore[attr-defined]
        "scenario precondition: a read after the reclaim is SHARED and keeps the reclaim record"
    )
    svc.write(agent_id=world.ended, artifact_id=world.held, issued_at_tick=11)
    svc.record_heartbeat(agent_id=world.ended, now_tick=11)
    svc.write(agent_id=world.peer, artifact_id=world.read, issued_at_tick=11)
    assert reg.get_agent_state(world.read, world.peer) == MESIState.EXCLUSIVE, (  # type: ignore[attr-defined]
        "scenario precondition: the peer holds a write grant on the file both read"
    )
    reg.set_agent_transient(world.read, world.ended, TransientState.ISG, entered_tick=11)  # type: ignore[attr-defined]
    return world


def _assert_forget_refused_while_writing(reg: object, world: _EndedIdentity) -> None:
    """While ``held`` is EXCLUSIVE the forget raises ``ForgetRefused`` naming
    the write grant and changes nothing, the other files' rows included."""
    before = _identity_records(reg, world.ended, world.files)
    try:
        removed = reg.forget_agent(world.ended)  # type: ignore[attr-defined]
    except ValueError as exc:
        assert isinstance(exc, ForgetRefused), (
            f"forget_agent {FORGET_REFUSED_UNTYPED} ({type(exc).__name__}): the coordinator "
            "passes over that refusal alone and answers any other error as a fault"
        )
        assert "write grant" in str(exc), f"forget_agent refused without naming the write grant: {exc}"
    else:
        raise AssertionError(
            f"forget_agent {FORGET_REFUSED_WHILE_WRITING} and removed {removed} rows: it must "
            "refuse, deleting nothing, while the identity is EXCLUSIVE or MODIFIED anywhere, "
            "or the grant its peers are refused on stops being visible to them"
        )
    assert _identity_records(reg, world.ended, world.files) == before, (
        f"forget_agent {FORGET_CHANGED_WHILE_REFUSING}: a refusal must delete nothing"
    )


def _forget_beside_a_peer_grant(reg: object, world: _EndedIdentity) -> int:
    """Forget the identity while the peer holds its write grant on ``read``.
    That grant is not the identity's, so it must not refuse the forget."""
    try:
        return reg.forget_agent(world.ended)  # type: ignore[attr-defined]
    except ValueError as exc:
        raise AssertionError(
            f"forget_agent {FORGET_REFUSED_FOR_A_PEER} ({exc}): only the identity's own "
            "EXCLUSIVE or MODIFIED row refuses its forget"
        ) from exc


def _assert_forget_removes_the_rest(reg: object, world: _EndedIdentity) -> None:
    """With the grant released, the read and released rows, the transient
    state on ``read`` and the heartbeat go, and the peer's records, its write
    grant included, stay as they were."""
    peer_before = _identity_records(reg, world.peer, world.files)
    removed = _forget_beside_a_peer_grant(reg, world)
    assert removed == 2, f"forget_agent {FORGET_MISCOUNTED}: it reported {removed}; the identity had 2"
    for artifact_id in (world.read, world.held):
        state = reg.get_agent_state(artifact_id, world.ended)  # type: ignore[attr-defined]
        assert state is None, f"forget_agent left the ended identity's {state} row"
    transient = (
        reg.get_agent_transient(world.read, world.ended),  # type: ignore[attr-defined]
        reg.get_transient_tick(world.read, world.ended),  # type: ignore[attr-defined]
    )
    assert transient == (None, None), f"forget_agent {FORGET_KEPT_THE_TRANSIENT} {transient}"
    heartbeat = reg.last_heartbeat_tick(world.ended)  # type: ignore[attr-defined]
    assert heartbeat is None, f"forget_agent {FORGET_KEPT_THE_HEARTBEAT} (tick {heartbeat})"
    assert _identity_records(reg, world.peer, world.files) == peer_before, (
        f"forget_agent {FORGET_TOUCHED_A_PEER}: it must remove the ended identity's records only"
    )


def _assert_reclaim_row_kept_unread(reg: object, world: _EndedIdentity) -> None:
    """The row recording the reclaim stays with its record, and INVALID."""
    slot = reg.get_last_reclamation(world.ended, world.reclaimed)  # type: ignore[attr-defined]
    assert slot is not None and slot[0] == _RECLAIM_TRIGGER, (
        f"forget_agent {FORGET_DROPPED_RECLAIM_ROW} (its record is now {slot!r}): /status "
        "reports a reclaim for a while after the holder is gone, so that row stays"
    )
    state = reg.get_agent_state(world.reclaimed, world.ended)  # type: ignore[attr-defined]
    assert state == MESIState.INVALID, (
        f"forget_agent {FORGET_KEPT_A_READER}: the reclaim row it kept is {state}, not "
        "INVALID, so an identity that reads nothing more still counts as a reader"
    )


def _assert_peers_no_longer_count_it(svc: CoordinatorService, world: _EndedIdentity) -> None:
    """What the forget is for: a peer's read of the released file is granted
    it alone, and a peer's write invalidates nothing of the ended identity."""
    grant = _read_as(svc, world.peer, world.held)
    assert grant == MESIState.EXCLUSIVE, f"a peer's read still shared the released file ({grant})"
    for artifact_id in (world.read, world.reclaimed):
        signals = svc.write(agent_id=world.peer, artifact_id=artifact_id, issued_at_tick=30)
        victims = {signal.victim_agent_id for signal in signals}
        assert world.ended not in victims, "a peer's write still invalidated the forgotten identity"


def assert_forget_agent_forgets_only_an_ended_identity(factory: RegistryFactory) -> None:
    """Forgetting an ended identity (MUST-MATCH), driven through
    :class:`CoordinatorService`, so the rows forgotten are the ones a
    coordinator's reads, writes, releases and sweep leave. ``forget_agent``
    must refuse with ``ForgetRefused``, deleting nothing, while the identity
    holds a write grant; once that grant is released, and although a peer
    holds one on a file both read, delete its other rows, its transient state
    and its heartbeat, report how many rows went, and change no one else's
    records; keep the row that records a sweep reclaim, with the record, and
    leave it INVALID although the identity had read the file again; and
    remove nothing on a second call.

    Each obligation fails a different backend. One that forgets past a held
    grant hides it from the peers it is refused to; one that deletes the
    reclaim row loses a reclaim ``/status`` still reports; one that keeps that
    row as it was leaves an identity that reads nothing listed as a reader;
    one that refuses on a peer's grant never forgets anyone beside a writer;
    one that refuses with a plain ``ValueError`` turns each refusal into a
    failed stop or sweep; one that keeps the transient state leaves part of
    the identity behind."""
    reg = factory()
    svc = CoordinatorService(reg)
    world = _seed_ended_identity(reg, svc)
    _assert_forget_refused_while_writing(reg, world)
    released = svc.release_to_reader(
        ReleaseRequest(agent_id=world.ended, artifact_id=world.held, issued_at_tick=12)
    )
    assert released, "scenario precondition: the identity's write grant is released"
    _assert_forget_removes_the_rest(reg, world)
    _assert_reclaim_row_kept_unread(reg, world)
    _assert_peers_no_longer_count_it(svc, world)
    assert reg.forget_agent(world.ended) == 0, "a second forget_agent removed rows"  # type: ignore[attr-defined]


def _registration_named(reg: object, name: str) -> str:
    """The registration of the one row named ``name``, read through ``basis_rows``."""
    rows = reg.basis_rows((), (name,))  # type: ignore[attr-defined]
    assert len(rows) == 1, f"scenario precondition: one row is named {name!r}, got {rows!r}"
    return rows[0].registration


def assert_basis_rows_find_rows_by_registration_and_name(factory: RegistryFactory) -> None:
    """Basis lookup (MUST-MATCH). ``basis_rows`` returns, for every row whose
    registration or exact name is asked, its id, name, current version and
    registration, a UUID in canonical dashed form. It is lookup only: a name no
    row carries returns nothing and mints no row. A deleted row's registration
    returns nothing, even once a row of the same name is registered in its
    place: a caller that recorded the old registration must see the input as
    replaced, never as the new row."""
    reg = factory()
    brief, plan, notes = uuid4(), uuid4(), uuid4()
    _register(reg, brief, version=3, name="brief.md")
    _register(reg, plan, version=1, name="plan.md")
    _register(reg, notes, version=2, name="notes.md")
    brief_registration = _registration_named(reg, "brief.md")
    assert brief_registration == str(UUID(brief_registration)), (
        f"a registration is a UUID in canonical dashed form, got {brief_registration!r}"
    )

    rows = reg.basis_rows((brief_registration,), ("notes.md", "absent.md"))  # type: ignore[attr-defined]
    assert {(row.artifact_id, row.name, row.version) for row in rows} == {
        (brief, "brief.md", 3),
        (notes, "notes.md", 2),
    }, f"basis_rows must return exactly the rows asked for, got {rows!r}"
    by_id = {row.artifact_id: row.registration for row in rows}
    assert by_id[brief] == brief_registration
    assert sorted(reg.artifact_ids()) == sorted([brief, plan, notes]), (  # type: ignore[attr-defined]
        "basis_rows minted a row for a name nobody registered"
    )

    reg.remove_artifact(brief)  # type: ignore[attr-defined]
    assert reg.basis_rows((brief_registration,), ()) == [], (  # type: ignore[attr-defined]
        "a deleted row's registration still resolved"
    )
    _register(reg, uuid4(), version=1, name="brief.md")
    assert reg.basis_rows((brief_registration,), ()) == [], (  # type: ignore[attr-defined]
        "a deleted row's registration resolved to the row registered in its place"
    )
    assert _registration_named(reg, "brief.md") != brief_registration


def _peer_cas(reg: object, artifact_id: UUID, *, expected: int) -> None:
    """A compare-and-swap by a fresh writer that holds no grant, moving
    ``artifact_id`` from ``expected`` to the next version."""
    won = reg.commit_cas(  # type: ignore[attr-defined]
        artifact_id, uuid4(), expected_version=expected, content_hash=_hash(f"peer-{expected}"), tick=3
    )
    assert isinstance(won, tuple), f"scenario precondition: the peer's commit must win, got {won!r}"


def _written_state(reg: object, artifact_id: UUID, agents: tuple[UUID, ...]) -> tuple[object, ...]:
    """Everything a commit writes on ``artifact_id``, as the base contract reads it."""
    artifact = reg.get_artifact(artifact_id)  # type: ignore[attr-defined]
    return (
        artifact.version,
        artifact.content_hash,
        reg.get_owner_generation(artifact_id),  # type: ignore[attr-defined]
        reg.get_state_map(artifact_id),  # type: ignore[attr-defined]
        reg.get_transient_map(artifact_id),  # type: ignore[attr-defined]
        tuple(reg.get_read_generation(artifact_id, agent) for agent in agents),  # type: ignore[attr-defined]
        tuple(reg.last_observed_version_for(artifact_id, agent) for agent in agents),  # type: ignore[attr-defined]
    )


def assert_moved_basis_reports_every_move_and_writes_nothing(factory: RegistryFactory) -> None:
    """A moved basis (MUST-MATCH). ``commit_cas_if_basis`` compares every basis
    id, and the target's expected version whether or not the target is listed,
    before any compare-and-swap leg. On any difference it returns
    :class:`BasisMoved` naming EVERY moved id with its current version, and
    ``None`` for an id no row carries, and writes nothing: the target keeps its
    version, content hash, epoch and every agent's state. A moved target is a
    basis move, never ``version_mismatch``; a vanished one is a basis move,
    never ``KeyError``. Stopping at the first moved member fails here: two
    members move and one vanishes."""
    reg = factory()
    brief, policy, dropped, approvals = uuid4(), uuid4(), uuid4(), uuid4()
    for name, artifact_id in (
        ("brief.md", brief), ("policy.md", policy), ("dropped.md", dropped), ("approvals.md", approvals),
    ):
        _register(reg, artifact_id, version=1, name=name)
    agent, reader = uuid4(), uuid4()
    reg.set_agent_state(approvals, reader, MESIState.SHARED, trigger="fetch", tick=1)  # type: ignore[attr-defined]
    _seed_shared_writer(reg, approvals, agent)
    _peer_cas(reg, brief, expected=1)
    _peer_cas(reg, policy, expected=1)
    _peer_cas(reg, policy, expected=2)
    reg.remove_artifact(dropped)  # type: ignore[attr-defined]
    before = _written_state(reg, approvals, (agent, reader))

    result = reg.commit_cas_if_basis(  # type: ignore[attr-defined]
        {brief: 1, policy: 1, dropped: 1, approvals: 1},
        approvals, agent, expected_version=1, content_hash=_hash("approved"), tick=5,
    )
    assert isinstance(result, BasisMoved), f"a moved basis must return BasisMoved, got {result!r}"
    assert dict(result.moved) == {brief: 2, policy: 3, dropped: None}, (
        f"every moved or vanished member must be named with its current version, got {result.moved!r}"
    )
    assert _written_state(reg, approvals, (agent, reader)) == before, (
        "a commit refused by its basis wrote to the target"
    )

    # The target outside the basis, moved: compared all the same.
    _peer_cas(reg, approvals, expected=1)
    moved_target = reg.commit_cas_if_basis(  # type: ignore[attr-defined]
        {brief: 2}, approvals, agent, expected_version=1, content_hash=_hash("approved"), tick=6
    )
    assert isinstance(moved_target, BasisMoved), (
        f"a moved target outside the basis must be a basis move, never a compare-and-swap refusal, got {moved_target!r}"
    )
    assert dict(moved_target.moved) == {approvals: 2}

    # The target outside the basis, vanished.
    reg.remove_artifact(approvals)  # type: ignore[attr-defined]
    vanished_target = reg.commit_cas_if_basis(  # type: ignore[attr-defined]
        {brief: 2}, approvals, agent, expected_version=2, content_hash=_hash("approved"), tick=7
    )
    assert isinstance(vanished_target, BasisMoved), (
        f"a vanished target must be a basis move, got {vanished_target!r}"
    )
    assert dict(vanished_target.moved) == {approvals: None}


# How long the peer writer is given to land while the basis commit is between
# its compare and its compare-and-swap. Its absence after this long is the
# observation; the effect gate's window tests use the same figure.
_BASIS_WINDOW_WAIT = 0.5
# The bound on every other wait in a race, the stopped commit's included. It is
# longer than the window, or the commit would go on inside it.
_BASIS_WAIT_BOUND = 10.0


def _sent_until_the_store_answers(call: Callable[[], object]) -> object:
    """What ``call`` answered, sent again while the store says that it changed
    nothing: ``database is locked`` on SQLite and ``CasRetryable`` from a
    database server. A slow runner can reach either behind another writer, and
    a race judges the order of the writers rather than a timeout."""
    deadline = time.monotonic() + _BASIS_WAIT_BOUND
    while True:
        try:
            return call()
        except (sqlite3.OperationalError, CasRetryable) as exc:
            busy = isinstance(exc, CasRetryable) or (getattr(exc, "sqlite_errorcode", 0) & 0xFF) == sqlite3.SQLITE_BUSY
            if not busy or time.monotonic() >= deadline:
                raise
            time.sleep(0.01)


_LANDED_IN_WINDOW = (
    "a peer writer landed between the basis compare and the commit: the compare does "
    "not run inside the commit's own transaction, so the target can commit on a basis "
    "that has already moved"
)
_HELD_TOO_WIDE = (
    "cannot tell: the hold keeps every writer off, not the commit alone: a write to an artifact outside "
    "the commit did not land while hold_basis_write(target) held"
)


def _wait_until(is_true: Callable[[], bool]) -> None:
    """Return once ``is_true``, or when the bound has passed."""
    deadline = time.monotonic() + _BASIS_WAIT_BOUND
    while not is_true() and time.monotonic() < deadline:
        time.sleep(0.01)


class _Sent:
    """One call on a thread of its own, and what it returned or raised."""

    def __init__(self, call: Callable[[], object]) -> None:
        self.answers: list[object] = []
        self.thread = threading.Thread(target=self._send, args=(call,), daemon=True)

    def _send(self, call: Callable[[], object]) -> None:
        try:
            self.answers.append(_sent_until_the_store_answers(call))
        except Exception as exc:  # noqa: BLE001 - the scenario reports it
            self.answers.append(exc)

    @property
    def landed(self) -> bool:
        return any(isinstance(answer, tuple) for answer in self.answers)


@contextmanager
def _joined_at_the_end(*calls: _Sent) -> Iterator[None]:
    """No call outlives the block, however it ends: the factory closes the
    handles they run on."""
    try:
        yield
    finally:
        for call in calls:
            if call.thread.ident is not None:
                call.thread.join(_BASIS_WAIT_BOUND)


@contextmanager
def _stopped_after_the_compare(reg: object, _target: UUID) -> Iterator[Callable[[], bool]]:
    """``hold_basis_write`` for a registry whose commit runs a named compare
    step (``_compare_basis``): the commit waits as that step returns."""
    real_compare = getattr(reg, "_compare_basis", None)
    assert real_compare is not None, (
        f"{type(reg).__name__} has no _compare_basis step to stop its commit at: its factory must offer "
        "hold_basis_write(target)"
    )
    compared, go_on = threading.Event(), threading.Event()

    def compare_then_wait(comparands: object) -> object:
        moved = real_compare(comparands)
        compared.set()
        go_on.wait(_BASIS_WAIT_BOUND)
        return moved

    reg._compare_basis = compare_then_wait  # type: ignore[attr-defined]  # noqa: SLF001
    try:
        yield compared.is_set
    finally:
        go_on.set()
        del reg._compare_basis  # type: ignore[attr-defined]  # noqa: SLF001


def assert_peer_cannot_land_between_basis_compare_and_commit(factory: RegistryFactory) -> None:
    """The basis compare and the target's compare-and-swap are one step
    (MUST-MATCH). The commit is stopped between the two, by the factory's
    ``hold_basis_write`` or else as the registry's named compare step
    (``_compare_basis``) returns, and a peer writer is given
    ``_BASIS_WINDOW_WAIT`` seconds to commit a non-target member. It must still
    be waiting when that window ends; the target then wins on the basis it was
    compared against, and the peer lands afterwards.

    Where a second handle opens the same store the peer writes through one, so
    the registry lock does not hold it off: only a compare that runs inside the
    commit's own transaction does. A backend that compares in a separate read
    and commits in a later transaction lets the peer land in between, and its
    commit then lands on a basis that has already moved. The in-memory arm runs
    both writers on one registry, where its lock is the serialization."""
    reg = factory()
    peer_reg = factory() if _opens_one_store(factory) else reg
    member, target = uuid4(), uuid4()
    _register(reg, member, version=1, name="brief.md")
    _register(reg, target, version=1, name="approvals.md")
    committed, landed = _race_a_stopped_basis_commit(factory, (reg, peer_reg), (member, target))
    assert isinstance(committed, tuple) and committed[0].version == 2, (
        f"the target must win on the unmoved basis, got {committed!r}"
    )
    assert isinstance(landed, tuple), f"the peer's own commit must land after the basis commit, got {landed!r}"
    assert reg.get_artifact(member).version == 2  # type: ignore[attr-defined]


def _race_a_stopped_basis_commit(
    factory: RegistryFactory, regs: tuple[object, object], ids: tuple[UUID, UUID]
) -> tuple[object, object]:
    """Stop the target's commit between its compare and its write, start the
    member's writer there, and let the commit go on once the window has ended:
    what each of the two answered."""
    (reg, peer_reg), (member, target) = regs, ids
    unrelated = _register(reg, uuid4(), name="unrelated.md").id
    commit = _Sent(partial(
        reg.commit_cas_if_basis,  # type: ignore[attr-defined]
        {member: 1}, target, uuid4(), expected_version=1, content_hash=_hash("approved"), tick=5,
    ))
    peer, elsewhere = (_Sent(_peer_write(peer_reg, artifact)) for artifact in (member, unrelated))
    hold = getattr(factory, "hold_basis_write", None) or partial(_stopped_after_the_compare, reg)
    with _joined_at_the_end(commit, peer, elsewhere), hold(target) as is_stopped:
        elsewhere.thread.start()
        elsewhere.thread.join(_BASIS_WAIT_BOUND)
        assert elsewhere.landed, _HELD_TOO_WIDE
        commit.thread.start()
        _wait_until(lambda: is_stopped() or bool(commit.answers))
        peer.thread.start()
        peer.thread.join(_BASIS_WINDOW_WAIT)
        stayed, landed_in_window = is_stopped() and not commit.answers, peer.landed
    assert stayed, f"cannot tell: the commit did not stay between its basis compare and its write: {commit.answers!r}"
    assert not landed_in_window, _LANDED_IN_WINDOW
    assert commit.answers and peer.answers, "one of the two writers never answered after the window ended"
    return commit.answers[0], peer.answers[0]


def _peer_write(reg: object, artifact_id: UUID) -> Callable[[], object]:
    """Another agent's compare-and-swap of a file at version 1."""
    commit = partial(reg.commit_cas, artifact_id, uuid4())  # type: ignore[attr-defined]
    return partial(commit, expected_version=1, content_hash=_hash("peer"), tick=6)


# ===========================================================================
# BACKEND-DEFINED scenarios — assert the arm behaves as ITS OWN declaration.
# Signature: (factory, declaration) -> None. The declaration param is what makes
# the split STRUCTURAL: a backend-defined function cannot assert cross-arm
# identity — it verifies each arm against the disposition it declared.
# ===========================================================================


class RestartDeclaration(Enum):
    """A backend's DECLARED restart-survival disposition (R11 / R6). The kit does
    NOT assert the two arms agree — it asserts EACH arm matches the disposition IT
    declared. Passing this per-arm is the mechanism that keeps restart-survival a
    backend-defined property and NOT a must-match one."""

    SURVIVES = "survives"
    """The backend re-homes ``session_meta`` / pins durably: a re-open of the SAME
    store on a fresh handle still finds the session cut and serves the owner's
    pinned bytes. The Tier-1 durability disposition (sqlite)."""

    SURVIVES_HASH_ONLY = "survives_hash_only"
    """The session cut and its owner survive, as under ``SURVIVES``, but the
    store keeps hashes, not bodies: the owner's read names the pinned version
    and its hash, and the bytes are the caller's to fetch."""

    LOST = "lost"
    """The backend is process-scoped: a fresh instance is a fresh, empty store —
    the session cut is GONE and a read fails closed. This is the HONEST in-memory
    declaration; it is NOT a Tier-1 / HA-statelessness claim, and the kit records
    it as such (asserted-as-declared, never flagged as a bug)."""


def assert_declared_restart_survival(
    factory: RegistryFactory, declaration: RestartDeclaration
) -> None:
    """Restart survival (BACKEND-DEFINED). Begin a session, then simulate a
    "restart" and assert the arm behaves as ``declaration`` says:

    - ``SURVIVES`` (durable arm): re-open the SAME store on a FRESH handle; the
      session cut is still readable AND the owner can still serve the pinned bytes
      (identity survived). Requires a factory whose calls open one store.
    - ``SURVIVES_HASH_ONLY`` (durable arm that keeps no bodies): the same, but the
      owner's read answers with the pinned version and its hash. The factory's
      ``reopen`` closes the first handle before that read, so it has to have one.
    - ``LOST`` (process-scoped arm): a FRESH instance has NO pins — the cut is
      ``None`` and a read FAILS CLOSED (``session_invalidated``), never live HEAD.
      The declared loss is asserted AS DECLARED — not treated as a regression.

    This function NEVER compares the two arms to each other. Each arm is checked
    only against the disposition it declared — that is the structural split."""
    if declaration is RestartDeclaration.LOST:
        _assert_restart_lost(factory)
        return
    _assert_restart_survived(_pinned_read_after_a_restart(factory, declaration), declaration)


def _assert_restart_survived(served: object, declaration: RestartDeclaration) -> None:
    """The owner's pinned read after the restart is what the arm declared."""
    if declaration is RestartDeclaration.SURVIVES_HASH_ONLY:
        assert isinstance(served, DataPlaneDeferredRead), (
            f"declared SURVIVES_HASH_ONLY but the owner's read after restart answered {served!r}, not the "
            "pinned version with its bytes left to the caller"
        )
        named = (served.version, served.content_hash)
        assert named == (1, "h"), f"the owner's read after restart named {named!r}, not the pinned version and its hash"
        return
    assert isinstance(served, VersionedContent), (
        "declared SURVIVES but the owner could not serve the pinned bytes after "
        "restart — the durable pin was not intact"
    )
    assert served.content == "SURVIVOR-V1"


def _pinned_read_after_a_restart(factory: RegistryFactory, declaration: RestartDeclaration) -> object:
    """What the owner of a session reads through it once the store was opened again."""
    assert _opens_one_store(factory), (
        "a declaration that sessions survive requires a durable store to re-open; the calls of this "
        "factory do not open one store (it has no db_path, or its opens_one_store is False), so it can "
        "only declare LOST"
    )
    reg1 = factory()
    artifact_id = UUID(int=0xF00D5E55)
    owner = UUID(int=0x0114E5)
    art = Artifact(id=artifact_id, name="plan.md", version=1, content_hash="h")
    reg1.register_artifact(art, content="SURVIVOR-V1")  # type: ignore[attr-defined]
    session = CoordinatorService(reg1).begin_session(read_set=[artifact_id], owner=owner)
    assert isinstance(session, SnapshotSession)
    token = session.session_token

    # The "restart": a new handle on the SAME store (the durable pin persisted).
    svc2 = CoordinatorService(_opened_again(factory, reg1, declaration))
    assert svc2.registry.get_session_cut(token) == {artifact_id: 1}, (
        "declared to survive but the session cut did NOT survive a re-open — the "
        "durable session_meta / pins did not re-home"
    )
    return svc2.session_read(token, artifact_id, caller=owner)


def _opened_again(factory: RegistryFactory, registry: object, declaration: RestartDeclaration) -> object:
    """A new handle on the store of ``registry``. Under ``SURVIVES`` the first
    one stays open, as the released scenario had it."""
    if declaration is not RestartDeclaration.SURVIVES_HASH_ONLY:
        return factory()
    reopen = getattr(factory, "reopen", None)
    assert reopen is not None, (
        "cannot tell: SURVIVES_HASH_ONLY needs reopen(registry) on the factory, which closes the first handle "
        "and returns a new one on the same store"
    )
    return reopen(registry)


def _assert_restart_lost(factory: RegistryFactory) -> None:
    assert not _opens_one_store(factory), (
        "a LOST declaration is for process-scoped arms; every call of this factory opens one store, "
        "so a 'fresh instance' would re-open it and survive"
    )
    reg1 = factory()
    artifact_id = UUID(int=0xF00D5E55)
    owner = UUID(int=0x0114E5)
    art = Artifact(id=artifact_id, name="plan.md", version=1, content_hash="h")
    reg1.register_artifact(art, content="EPHEMERAL-V1")  # type: ignore[attr-defined]
    session = CoordinatorService(reg1).begin_session(read_set=[artifact_id], owner=owner)
    assert isinstance(session, SnapshotSession)
    token = session.session_token

    # The "restart": a BRAND-NEW instance — no shared store, no pins. This is the
    # DECLARED loss, asserted as declared (never as a bug).
    reg2 = factory()
    svc2 = CoordinatorService(reg2)
    assert svc2.registry.get_session_cut(token) is None, (
        "declared LOST but the session cut survived a fresh instance — the "
        "process-scoped contract was violated (this would be the surprising case)"
    )
    result = svc2.session_read(token, artifact_id, caller=owner)
    assert isinstance(result, SessionReadRejection), (
        "declared LOST but session_read did not fail closed on a fresh instance — "
        "it must reject, NEVER serve live HEAD"
    )
    assert result.reason == SESSION_INVALIDATED_REASON, result.reason


# ===========================================================================
# R18 — liveness-source declaration check (a DECLARED-source assertion).
# ===========================================================================


class ReopenCheck(Enum):
    """What :func:`assert_declared_liveness_source_matches_contract` found when
    it opened the store again. A stamp that changed raises instead."""

    STAMPS_KEPT = "stamps_kept"
    NOT_APPLICABLE = "not_applicable"
    """The factory has no ``reopen``, so nothing was checked."""


LIVENESS_RECORD_MISSING = (
    "declares no whole liveness_record: set the class attribute liveness_record to a "
    "ccs.coordinator.backend_contract.LivenessSourceObligation that states its source, "
    "LivenessSource.CALLER_TICKS when it stores the ticks its callers send (R18_LIVENESS_SOURCE is that record) or "
    "LivenessSource.BACKEND_SOURCED when it stamps its own clock (BACKEND_SOURCED_LIVENESS), and "
    "survives_authority_failover as a bool"
)

#: The longest the kit waits for a store's clock to reach its next second.
_CLOCK_STEP_DEADLINE_SEC = 5.0

_Pair = tuple[UUID, UUID]


@dataclass(frozen=True)
class _StampRule:
    """What a stamp must read back as on ``registry``, by the source it
    declares: the tick it was sent, or its store's own clock."""

    registry: object
    source: object

    @property
    def is_store_clock(self) -> bool:
        return self.source is LivenessSource.BACKEND_SOURCED

    def allowed(self, sent: int, write: Callable[[int], object]) -> range:
        """Write with the tick ``sent``; the values its stamp may then hold."""
        if not self.is_store_clock:
            write(sent)
            return range(sent, sent + 1)
        before = self.registry.store_clock()  # type: ignore[attr-defined]
        write(sent)
        return range(before, self.registry.store_clock() + 1)  # type: ignore[attr-defined]

    def let_the_clock_move_past(self, stamp: int) -> None:
        """Until the store's clock is later than ``stamp``, so a stamp written
        anew cannot equal it."""
        deadline = time.monotonic() + _CLOCK_STEP_DEADLINE_SEC
        while self.registry.store_clock() <= stamp:  # type: ignore[attr-defined]
            assert time.monotonic() < deadline, "cannot tell: the store's clock did not move on"
            time.sleep(0.05)


_STAMP_WRITERS: dict[str, Callable[[object, _Pair, int], object]] = {
    "grant": lambda reg, pair, tick: reg.set_agent_state(*pair, MESIState.EXCLUSIVE, tick=tick),  # type: ignore[attr-defined]
    "transient": lambda reg, pair, tick: reg.set_agent_transient(  # type: ignore[attr-defined]
        *pair, TransientState.EIA, entered_tick=tick
    ),
    "heartbeat": lambda reg, pair, tick: reg.record_heartbeat(pair[1], tick),  # type: ignore[attr-defined]
}


def _stamps(reg: object, pair: _Pair) -> dict[str, int]:
    """Each stamp the registry holds for the pair, by the writer that made it."""
    artifact_id, agent = pair
    return {
        "grant": reg.granted_at_tick(agent, artifact_id),  # type: ignore[attr-defined]
        "transient": reg.get_transient_tick(artifact_id, agent),  # type: ignore[attr-defined]
        "heartbeat": reg.last_heartbeat_tick(agent),  # type: ignore[attr-defined]
    }


def assert_declared_liveness_source_matches_contract(
    factory: RegistryFactory, *, contract_record: LivenessSourceObligation | None = None
) -> ReopenCheck:
    """R18 liveness-source check. Assert that the registry's stamps are on the
    clock its class declares in ``liveness_record``, or in ``contract_record``
    when one is given.

    Under ``LivenessSource.CALLER_TICKS`` a grant, a transient and a heartbeat
    each read back as the tick they were sent. Under
    ``LivenessSource.BACKEND_SOURCED`` each reads back as the store's clock
    (``store_clock()``) at the time of the call, whatever tick was sent. A
    sweep trusts the declaration, so a wrong one ends live holders or keeps
    dead ones. A class that declares no whole record fails with
    :data:`LIVENESS_RECORD_MISSING`.

    A factory may offer ``reopen(registry)``: close the registry's handle and
    return a new one on the same store. The stamps must then read back
    unchanged, since a store that stamps anew when it is opened revives every
    holder that fell silent before. Without ``reopen`` that part is
    :attr:`ReopenCheck.NOT_APPLICABLE`, which is what this returns."""
    reg = factory()
    record = getattr(reg, "liveness_record", None) if contract_record is None else contract_record
    assert is_liveness_record(record), f"{type(reg).__name__} {LIVENESS_RECORD_MISSING}"
    rule = _StampRule(reg, record.source)
    pair = (uuid4(), uuid4())
    _register(reg, pair[0], version=1)
    for name, sent in (("grant", 1), ("transient", 3), ("heartbeat", 100), ("heartbeat", 250)):
        allowed = rule.allowed(sent, partial(_STAMP_WRITERS[name], reg, pair))
        stamp = _stamps(reg, pair)[name]
        assert stamp in allowed, (
            f"the {name} stamp reads {stamp!r}, not {allowed}, after the tick {sent} was sent to a registry "
            f"that declares {record.source}"
        )
    return _reopened_with_its_stamps(factory, rule, pair)


def _reopened_with_its_stamps(factory: RegistryFactory, rule: _StampRule, pair: _Pair) -> ReopenCheck:
    """Open the store again, where the factory can, and compare its stamps."""
    reopen = getattr(factory, "reopen", None)
    if reopen is None:
        return ReopenCheck.NOT_APPLICABLE
    kept = _stamps(rule.registry, pair)
    if rule.is_store_clock:
        rule.let_the_clock_move_past(max(kept.values()))
    after = _stamps(reopen(rule.registry), pair)
    assert after == kept, (
        f"the stamps changed when the store was opened again, from {kept} to {after}: a holder that fell silent "
        "before must not look alive after"
    )
    return ReopenCheck.STAMPS_KEPT


# ===========================================================================
# Whose clock judges a holder, asked from a process whose own clock is wrong.
# ===========================================================================


@dataclass(frozen=True)
class StoreClockArm:
    """What :func:`assert_liveness_is_backend_sourced` needs of a backend
    beside its factory. ``open_registry`` is called in another process, so it
    must pickle: a function or class a module defines, or a
    :func:`functools.partial` of one."""

    open_registry: Callable[[], object]
    """Open a registry on the store the factory's registries use."""
    set_heartbeat_back: Callable[[UUID, int], object]
    """Given an agent and a number of seconds, move that agent's last
    heartbeat that much earlier, in the store itself."""


#: How far the other process's clock is out: far past every threshold below.
_CLOCK_OUT_BY_SEC = 3600
_LIMITS = LivenessThresholds(transient_timeout=60, heartbeat_timeout=60, max_hold=1800)
#: A run that takes longer could let a holder with a fresh heartbeat fall due.
_LONGEST_RUN_SEC = 10


@dataclass(frozen=True)
class _OutsideRun:
    """What the other process did, and the store's clock before and after."""

    began: int
    ended: int
    stamps: dict[str, int]
    reclaimed: frozenset[_Pair]


def _act_with_a_wrong_clock(
    _ctx: ContenderContext, open_registry: Callable[[], object], lead: int, holder: _Pair
) -> _OutsideRun:
    """In a process of its own, whose ``time.time`` is then ``lead`` seconds
    out: take a grant, enter a transient state, send a heartbeat and sweep,
    each at the tick a coordinator there would send."""
    right = time.time
    time.time = lambda: right() + lead
    registry = open_registry()
    reclaimed: list[_Pair] = []
    try:
        began = registry.store_clock()  # type: ignore[attr-defined]
        for write in _STAMP_WRITERS.values():
            write(registry, holder, monotonic_seconds())
        stamps = _stamps(registry, holder)
        CoordinatorService(registry).enforce_liveness(  # type: ignore[arg-type]
            current_tick=monotonic_seconds(),
            thresholds=_LIMITS,
            on_reclaim=lambda artifact_id, agent, _trigger: reclaimed.append((artifact_id, agent)),
        )
        return _OutsideRun(began, registry.store_clock(), stamps, frozenset(reclaimed))  # type: ignore[attr-defined]
    finally:
        getattr(registry, "close", lambda: None)()


def assert_liveness_is_backend_sourced(factory: RegistryFactory, arm: StoreClockArm) -> None:
    """For a backend that declares ``LivenessSource.BACKEND_SOURCED``: assert
    that no caller's clock decides who is alive.

    Another process, its ``time.time`` one hour ahead of the store and then
    one hour behind, takes a grant, enters a transient state, sends a
    heartbeat and runs the coordinator's sweep. Each time, every stamp must be
    the store's own time, and the sweep must reclaim the holder whose last
    heartbeat is past the threshold and leave the one that just sent one.

    It sees a wrong clock only where the backend takes one from ``time.time``,
    or from the tick it is sent. A run too slow to judge fails with "cannot
    tell"."""
    reg = factory()
    source = getattr(getattr(reg, "liveness_record", None), "source", None)
    assert source is LivenessSource.BACKEND_SOURCED, (
        f"{type(reg).__name__} declares {source}: a registry that keeps its callers' ticks is checked by "
        "assert_declared_liveness_source_matches_contract"
    )
    for out_by in (_CLOCK_OUT_BY_SEC, -_CLOCK_OUT_BY_SEC):
        _assert_the_store_judged(reg, arm, out_by)


def _assert_the_store_judged(reg: object, arm: StoreClockArm, out_by: int) -> None:
    holder, silent = (uuid4(), uuid4()), (uuid4(), uuid4())
    for artifact_id, _agent in (holder, silent):
        _register(reg, artifact_id, name=f"{artifact_id.hex}.md")
    for name in ("grant", "heartbeat"):
        _STAMP_WRITERS[name](reg, silent, monotonic_seconds())
    arm.set_heartbeat_back(silent[1], _LIMITS.heartbeat_timeout + 2)
    began = reg.store_clock()  # type: ignore[attr-defined]
    # Counted from the store's clock, so this machine's own may be wrong too.
    lead = began - monotonic_seconds() + out_by
    run = run_in_subprocess(ContenderSpec(_act_with_a_wrong_clock, (arm.open_registry, lead, holder)))
    ended = reg.store_clock()  # type: ignore[attr-defined]
    where = f"with the caller's clock {abs(out_by)} seconds {'ahead' if out_by > 0 else 'behind'}, "
    assert began <= run.began <= run.ended <= ended, (
        f"{where}store_clock() answered {run.began} to {run.ended} there and {began} to {ended} here: "
        "it must be the store's clock, whoever asks"
    )
    _assert_stamps_are_the_stores_time(run, where)
    # Its grant, not the reported reclaims: a transient's end is not reported.
    kept = reg.get_agent_state(*holder)  # type: ignore[attr-defined]
    assert kept is MESIState.EXCLUSIVE, f"{where}the sweep ended the grant of the holder that had just sent a heartbeat"
    assert silent in run.reclaimed, f"{where}the sweep left the holder that had stopped sending heartbeats"
    slot = reg.get_last_reclamation(silent[1], silent[0])  # type: ignore[attr-defined]
    assert slot is not None and run.began <= slot[1] <= run.ended, (
        f"{where}the reclaim is recorded as {slot!r}, not at the store's time, {run.began} to {run.ended}"
    )


def _assert_stamps_are_the_stores_time(run: _OutsideRun, where: str) -> None:
    took = run.ended - run.began
    assert took <= _LONGEST_RUN_SEC, f"cannot tell: the run took {took} seconds"
    for name, stamp in run.stamps.items():
        assert run.began <= stamp <= run.ended, (
            f"{where}the {name} stamp reads {stamp!r}, not the store's time, {run.began} to {run.ended}"
        )


# ===========================================================================
# A commit is decided once, whatever the store answers.
# ===========================================================================


@dataclass(frozen=True)
class _CountedCommits:
    """Commits of one new file through one call, and what counts them."""

    reg: object
    call: str
    commits_decided: Callable[[], int]
    artifact_id: UUID = field(default_factory=uuid4)

    def assert_decided_once(self, version: int, *, wins: bool) -> None:
        before = self.commits_decided()
        answer = self._commit_off(version)
        times = self.commits_decided() - before
        refused = isinstance(answer, (ConflictDetail, MultiCommitConflict, BasisMoved))
        assert refused is not wins, f"{self.call} off version {version} answered {answer}"
        assert times > 0, (
            f"commits_decided() did not count one {self.call} that answered {answer}: it has to count every "
            "commit that reaches the store, one refused before its version is compared included"
        )
        assert times == 1, (
            f"the store decided {times} commits for one {self.call} that answered {answer}: whether a commit is "
            "sent again is its caller's to say"
        )

    def _commit_off(self, version: int) -> object:
        committer, given = uuid4(), {"expected_version": version, "content_hash": _hash("new")}
        if self.call == "commit_all":
            return self.reg.commit_all(committer, {self.artifact_id: CommitAllEntry(**given)})  # type: ignore[attr-defined]
        if self.call == "commit_cas_if_basis":
            basis = {self.artifact_id: version}
            return self.reg.commit_cas_if_basis(basis, self.artifact_id, committer, **given)  # type: ignore[attr-defined]
        return self.reg.commit_cas(self.artifact_id, committer, **given)  # type: ignore[attr-defined]


def assert_arbitration_path_has_zero_retries(factory: RegistryFactory, commits_decided: Callable[[], int]) -> None:
    """For a backend whose store can count the commits it was asked to decide:
    a commit is decided once, whether it wins, is off an old version, or meets
    another agent's write grant.

    A registry that sends a refused commit again by itself either repeats a
    question the store has answered, or commits off a version that its caller
    never read.

    ``commits_decided`` reads that number from the store: every commit that
    reached it, whatever refused it, and one that failed. A number the registry
    keeps would count its calls. Nothing else may commit meanwhile. The scenario
    says nothing about ``commit_held``, or about a commit whose answer never
    arrived."""
    reg = factory()
    for call in ("commit_cas", "commit_cas_if_basis", "commit_all"):
        commits = _CountedCommits(reg, call, commits_decided)
        _register(reg, commits.artifact_id, name=f"{commits.artifact_id.hex}.md")
        commits.assert_decided_once(1, wins=True)
        commits.assert_decided_once(1, wins=False)
        reg.set_agent_state(commits.artifact_id, uuid4(), MESIState.EXCLUSIVE, tick=1)  # type: ignore[attr-defined]
        commits.assert_decided_once(2, wins=False)


# ===========================================================================
# The coordinator epoch a commit names, compared in the step that commits.
# ===========================================================================

#: Every call that commits. A registry that compares the epoch takes them all,
#: ``commit_held`` included: a commit made of several calls could not compare.
_EPOCH_CALLS = ("commit_cas", "commit_cas_if_basis", "commit_all", "commit_held")
#: The cause of ``commit_held``'s refusal over the version.
_HELD_VERSION_MOVED = "commit_version_moved"
_NOT_COMPARING = "does not declare that its commits compare the coordinator epoch"
_MISSED_AN_ADVANCE = (
    "landed after an advance it did not take into account: the compare does not run inside the step that "
    "commits, or the step does not wait for an advance in flight"
)


@dataclass(frozen=True)
class _EpochRefusal:
    """Why a commit was refused, with the two numbers the refusal carries."""

    reason: str
    named: str | None = None
    stores: str | None = None


@dataclass(frozen=True)
class _EpochCommit:
    """One commit off version 1 by the agent that holds the file for writing,
    which each of the four calls takes a commit from."""

    call: str
    artifact_id: UUID
    agent_id: UUID

    def named(self, reg: object, claim: EpochClaim | None) -> int | _EpochRefusal:
        """Commit with ``claim``: the version that landed, or the refusal."""
        try:
            answer = _sent_until_the_store_answers(partial(getattr(self, "_" + self.call), reg, claim))
        except EpochRefused as refused:
            return _EpochRefusal(refused.reason, refused.named_epoch, refused.store_epoch)
        except CasUnissuable as refused:
            return _EpochRefusal(refused.reason)
        if isinstance(answer, MultiCommitConflict):
            answer = answer.per_artifact[self.artifact_id]
        if isinstance(answer, ConflictDetail):
            return _EpochRefusal(answer.reason, answer.named_epoch, answer.store_epoch)
        if isinstance(answer, _EpochRefusal):
            return answer
        return reg.get_artifact(self.artifact_id).version  # type: ignore[attr-defined]

    def _commit_cas(self, reg: object, claim: EpochClaim | None) -> object:
        return reg.commit_cas(  # type: ignore[attr-defined]
            self.artifact_id, self.agent_id, expected_version=1, content_hash=_hash("new"), epoch_claim=claim
        )

    def _commit_cas_if_basis(self, reg: object, claim: EpochClaim | None) -> object:
        answer = reg.commit_cas_if_basis(  # type: ignore[attr-defined]
            {self.artifact_id: 1}, self.artifact_id, self.agent_id,
            expected_version=1, content_hash=_hash("new"), epoch_claim=claim,
        )
        return _EpochRefusal(VERSION_MISMATCH_REASON) if isinstance(answer, BasisMoved) else answer

    def _commit_all(self, reg: object, claim: EpochClaim | None) -> object:
        entry = CommitAllEntry(expected_version=1, content_hash=_hash("new"))
        return reg.commit_all(self.agent_id, {self.artifact_id: entry}, epoch_claim=claim)  # type: ignore[attr-defined]

    def _commit_held(self, reg: object, claim: EpochClaim | None) -> object:
        request = HeldCommitRequest(
            artifact_id=self.artifact_id, agent_id=self.agent_id, identity=self.agent_id,
            expected_version=1, content_hash=_hash("new"),
        )
        try:
            return reg.commit_held(request, epoch_claim=claim)  # type: ignore[attr-defined]
        except CasRetryable as refused:
            if refused.cause != _HELD_VERSION_MOVED:
                raise
            return _EpochRefusal(VERSION_MISMATCH_REASON)


def _comparing_registry(factory: RegistryFactory) -> object:
    reg = factory()
    assert getattr(reg, "compares_coordinator_epoch", False) is True, f"{type(reg).__name__} {_NOT_COMPARING}"
    held_commit_store(reg)  # raises where the coordinator would refuse each commit under a grant
    return reg


def _commit_of_a_held_file(reg: object, call: str) -> _EpochCommit:
    commit = _EpochCommit(call, uuid4(), uuid4())
    _register(reg, commit.artifact_id, name=f"{commit.artifact_id.hex}.md")
    reg.set_agent_state(commit.artifact_id, commit.agent_id, MESIState.EXCLUSIVE, tick=1)  # type: ignore[attr-defined]
    return commit


def _assert_epoch_refusal(reg: object, commit: _EpochCommit, claim: EpochClaim, expected: _EpochRefusal) -> None:
    """The commit is refused as expected and has changed nothing."""
    before = _written_state(reg, commit.artifact_id, (commit.agent_id,))
    answer = commit.named(reg, claim)
    assert answer == expected, f"{commit.call} with {claim} answered {answer}, not {expected}"
    after = _written_state(reg, commit.artifact_id, (commit.agent_id,))
    assert after == before, f"{commit.call} refused with {expected.reason} changed {before} to {after}"


def _assert_current_epoch_lands(reg: object, commit: _EpochCommit) -> None:
    current = reg.current_epoch()  # type: ignore[attr-defined]
    answer = commit.named(reg, EpochClaim(current, required=True))
    assert answer == 2, f"{commit.call} naming the store's own number, {current}, answered {answer}"


def _advance(registry: object) -> str:
    return str(_sent_until_the_store_answers(partial(registry.advance_epoch, "a conformance run")))  # type: ignore[attr-defined]


def _advance_from_elsewhere(_ctx: ContenderContext, open_registry: Callable[[], object]) -> str:
    registry = open_registry()
    try:
        return _advance(registry)
    finally:
        getattr(registry, "close", lambda: None)()


def assert_epoch_stale_rejected_inside_step(factory: RegistryFactory, open_registry: Callable[[], object]) -> None:
    """For a backend that declares ``compares_coordinator_epoch``: a commit that
    names a number from before an advance is refused, by the step that commits.

    First one after the other: another process advances the store, and each of
    the four commit calls that names the old number is refused
    ``epoch_stale`` with both numbers, changes nothing, and lands with the new
    one. A commit that is behind on the version too is refused for the version,
    in each call's own way.

    Then at once: one process commits file after file under the number it has
    just read, and another advances and looks at the file being written. A
    file that was still at its old version after an advance may land only
    under that advance's number or a later one. A backend that compares in one
    transaction and commits in the next passes the first part, and is caught
    here when an advance falls between the two. The race is run again when no
    commit met an advance, and fails with "cannot tell" when none ever does.

    ``open_registry`` opens a registry on the store the factory's registries
    use. It is called in other processes, so it must pickle, as in
    :class:`StoreClockArm`."""
    reg = _comparing_registry(factory)
    for call in _EPOCH_CALLS:
        commit = _commit_of_a_held_file(reg, call)
        old = reg.current_epoch()  # type: ignore[attr-defined]
        new = run_in_subprocess(ContenderSpec(_advance_from_elsewhere, (open_registry,)))
        assert int(old) < int(new), f"an advance took the store's number from {old} to {new}"
        now = reg.current_epoch()  # type: ignore[attr-defined]
        assert now == new, f"current_epoch() answers {now} after another process advanced the store to {new}"
        _assert_epoch_refusal(reg, commit, EpochClaim(old, required=True), _EpochRefusal("epoch_stale", old, new))
        _assert_current_epoch_lands(reg, commit)
        answer = commit.named(reg, EpochClaim(old))
        assert getattr(answer, "reason", None) == VERSION_MISMATCH_REASON, (
            f"a {call} off an old version was answered {answer}: the epoch is compared last"
        )
    for _ in range(_RACES):
        commits = [_commit_of_a_held_file(reg, call) for call in _EPOCH_CALLS * _FILES_PER_CALL]
        if _commits_that_met_an_advance(commits, open_registry):
            return
    raise AssertionError("cannot tell: no commit met an advance")


#: How many files each call commits while another process advances, and how
#: often that is done anew when no commit met an advance.
_FILES_PER_CALL = 20
_RACES = 5
#: The advancing process pauses this long between two advances, and longer the
#: longer one file has waited, so a slow store gets on. After this many for one
#: file it stops: the committing process has failed, or needs to be left alone.
_BETWEEN_ADVANCES_SEC = 0.003
_ADVANCES_FOR_ONE_FILE = 80
#: The committing process pauses this long between reading the number and
#: naming it, so that on a fast store too some commits meet an advance.
_READ_TO_COMMIT_SEC = 0.002


def _commit_each_file(
    ctx: ContenderContext, open_registry: Callable[[], object], commits: list[_EpochCommit]
) -> tuple[list[str], int]:
    """Commit each file under the number just read, until it lands: the number
    each landed under, and how many tries were refused over it."""
    registry = open_registry()
    landed, refused = [], 0
    try:
        ctx.barrier_wait()
        for commit in commits:
            while True:
                number = registry.current_epoch()  # type: ignore[attr-defined]
                time.sleep(_READ_TO_COMMIT_SEC)
                answer = commit.named(registry, EpochClaim(number, required=True))
                if answer == 2:
                    landed.append(number)
                    break
                assert isinstance(answer, _EpochRefusal) and answer.reason == "epoch_stale", (commit.call, answer)
                refused += 1
        return landed, refused
    finally:
        getattr(registry, "close", lambda: None)()


def _advance_until_all_landed(
    ctx: ContenderContext, open_registry: Callable[[], object], commits: list[_EpochCommit]
) -> list[tuple[int, str]]:
    """Advance over and over: the place of the first file that had not landed
    once each advance had returned, and that advance's number."""
    registry = open_registry()
    seen: list[tuple[int, str]] = []
    first = waited = 0
    try:
        ctx.barrier_wait()
        while True:
            number = _advance(registry)
            before = first
            while first < len(commits) and registry.get_artifact(commits[first].artifact_id).version != 1:  # type: ignore[attr-defined]
                first += 1
            waited = waited + 1 if first == before else 0
            if first == len(commits) or waited > _ADVANCES_FOR_ONE_FILE:
                return seen
            seen.append((first, number))
            time.sleep(_BETWEEN_ADVANCES_SEC * (1 + waited))
    finally:
        getattr(registry, "close", lambda: None)()


def _commits_that_met_an_advance(commits: list[_EpochCommit], open_registry: Callable[[], object]) -> int:
    """Race them against advances: how many tries an advance refused, once no
    commit is seen to have missed one."""
    outcomes = ProcessRaceHarness().race(
        [ContenderSpec(run, (open_registry, commits)) for run in (_commit_each_file, _advance_until_all_landed)]
    ).outcomes
    assert not [one.error for one in outcomes if one.error], [one.error for one in outcomes]
    (landed, refused), seen = (one.value for one in outcomes)
    for place, number in seen:
        assert int(landed[place]) >= int(number), (
            f"a {commits[place].call} that names {landed[place]} {_MISSED_AN_ADVANCE} "
            f"(the store was at {number} while the file was still at its old version)"
        )
    return refused


def assert_absent_epoch_rejected_on_routed_write(factory: RegistryFactory) -> None:
    """For a backend that declares ``compares_coordinator_epoch``: a commit that
    names no number is refused ``epoch_required`` where the coordinator says
    that one is required, with the store's number, and changes nothing. Where
    none is required it lands, and so does one that brings no claim at all."""
    reg = _comparing_registry(factory)
    for call in _EPOCH_CALLS:
        commit = _commit_of_a_held_file(reg, call)
        expected = _EpochRefusal("epoch_required", None, reg.current_epoch())  # type: ignore[attr-defined]
        _assert_epoch_refusal(reg, commit, EpochClaim(None, required=True), expected)
        for claim in (EpochClaim(), None):
            answer = _commit_of_a_held_file(reg, call).named(reg, claim)
            assert answer == 2, f"{call} with {claim} answered {answer}, where no number is required"


def epochs_never_given_out(store_number: int) -> list[str]:
    """What a store at ``store_number`` cannot have given out: numbers above its
    own, text that is no plain decimal, and a label of another kind made of
    digits only."""
    now = str(store_number)
    above = [str(store_number + 1), "9" * 19]
    around_it = ["-" + now, "+" + now, "0" + now, " " + now, now + " ", now + "\n", now + ".0"]
    written_otherwise = ["0", *around_it, "1e3", "0x5"]
    no_decimal = ["", "abc", "9" * 20, "1" * 32, UUID(int=0xABC).hex, "\u0661\u0662", "5\x00", "\ud800"]
    return above + written_otherwise + no_decimal


def assert_unissuable_comparand_is_rejected(factory: RegistryFactory) -> None:
    """For a backend that declares ``compares_coordinator_epoch``: a commit that
    names what the store never gave out raises ``CasUnissuable``, whether or
    not a number is required, as often as it is sent, and changes nothing. It is no
    old number: a caller told ``epoch_stale`` reads again and goes on, on a
    view that came from another store."""
    reg = _comparing_registry(factory)
    unissuable = _EpochRefusal(CAS_UNISSUABLE_REASON)
    for call in _EPOCH_CALLS:
        commit = _commit_of_a_held_file(reg, call)
        for value in epochs_never_given_out(int(reg.current_epoch())):  # type: ignore[attr-defined]
            for required in (True, False):
                _assert_epoch_refusal(reg, commit, EpochClaim(value, required=required), unissuable)
        _assert_current_epoch_lands(reg, commit)
