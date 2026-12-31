# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Structural Protocols for the coordinator's artifact registries.

This module holds the registry CONTRACT the service layer depends on, extracted
as a pure refactor (zero behavior change). Before this extraction the two
registries (:class:`ccs.coordinator.registry.ArtifactRegistry` in-memory and
:class:`ccs.coordinator.sqlite_registry.SqliteArtifactRegistry` durable) were
duck-typed with NO shared interface; their parity was asserted piecemeal in
tests.

The two Protocols below name that shared surface explicitly (the authoritative
method set is the one pinned by ``tests/test_registry_protocol_parity.py``):

- :class:`RegistryBase` — the methods :class:`CoordinatorService` (the service
  layer) depends on. ``ArtifactRegistry`` and ``SqliteArtifactRegistry`` both
  satisfy it.
- :class:`SqliteExtended` — ``RegistryBase`` plus the SQLite-backed methods
  ``coordinator_server.py`` depends on (preemption notices, prefix lookups,
  ``resolve_or_register``, ``status_snapshot``, connection ``close``). Only
  ``SqliteArtifactRegistry`` satisfies it today.

Both are :func:`~typing.runtime_checkable` so ``isinstance`` (structural
presence-of-methods only) and the parity test can verify conformance. The
registries do NOT inherit these Protocols at runtime — conformance is structural,
backed by a ``TYPE_CHECKING``-guarded static assertion in each registry module
and by ``tests/test_registry_protocol_parity.py``.

To avoid an import cycle, this module imports ONLY domain types — never the
registry classes themselves (the registries import this module's Protocols under
``TYPE_CHECKING`` for the conformance assertion).
"""

from __future__ import annotations

import hashlib
import hmac
import json
import math
import time
from contextlib import AbstractContextManager
from dataclasses import dataclass, replace
from threading import Event
from types import MappingProxyType
from typing import (
    Any,
    Callable,
    Iterable,
    Mapping,
    Optional,
    Protocol,
    Sequence,
    TypeAlias,
    runtime_checkable,
)
from uuid import UUID

from ccs.core.basis import BASIS_MAX_MEMBERS, EffectBasisMember, ResolvedRow, classify_member
from ccs.core.exceptions import (
    CHECKPOINT_ALREADY_REGISTERED_REASON,
    CHECKPOINT_NOT_THE_RECEIVER_REASON,
    EFFECT_ALREADY_CONFIRMED_REASON,
    EFFECT_ALREADY_SETTLED_REASON,
    EFFECT_ATTEMPT_REPLACED_REASON,
    EFFECT_BASIS_STALE_REASON,
    EFFECT_KEY_REJECTED_REASON,
    EFFECT_NOT_FOUND_REASON,
    EFFECT_NOT_LEASED_REASON,
    EFFECT_NOT_OWNER_REASON,
    EFFECT_OUTCOME_UNKNOWN_REASON,
    EFFECT_OWNER_LIVE_REASON,
    EFFECT_PAYLOAD_MISMATCH_REASON,
    EFFECT_RECONCILER_ONLY_REASON,
    EFFECT_TAKEOVER_REQUIRED_REASON,
    HANDOFF_ENDED_REASON,
    HANDOFF_IN_FLIGHT_REASON,
    HANDOFF_NOT_HELD_REASON,
    HANDOFF_OTHER_HOLDER_REASON,
    HANDOFF_SELF_REASON,
    HANDOFF_SUCCESSOR_UNKNOWN_REASON,
    HANDOFF_VERSION_UNCONFIRMED_REASON,
    CheckpointRegistrationRefused,
    CommitNotAllowed,
    EffectInputInvalid,
    ForgetRefused,
    RegistryLockTimeout,
)
from ccs.core.states import MESIState, TransientState
from ccs.core.types import (
    EFFECT_SETTLED_STATES,
    EFFECT_STATE_CONFIRMED,
    EFFECT_STATE_UNKNOWN,
    TRANSFER_STATUS_DECLINED,
    TRANSFER_STATUS_PENDING,
    TRANSFER_STATUS_SUPERSEDED,
    TRANSFER_STATUS_WITHDRAWN,
    TRANSFER_STATUSES,
    Artifact,
    CasCorruption,
    CommitAllEntry,
    ConflictDetail,
    EffectBeginAdmitted,
    EffectBeginRefused,
    EffectLeaseNotConfirmed,
    EffectLeaseRenewed,
    EffectRecord,
    EffectRenewRefused,
    EffectSettled,
    EffectSettleRefused,
    EffectTakenOver,
    EffectTakeoverRefused,
    MultiCommitConflict,
    MultiCommitResult,
    TransferGrantOutcome,
    VersionedReadRejection,
    check_effect_timestamp,
    check_evidence_digest,
    check_settled_as,
    utf8_bytes_or_none,
)

from .effect_leases import EffectLeaseTable, LeaseHolder, NotConfirmed, Renewed, Replaced
from .fold_merge import NameKind
from .retention import RetentionPolicy

# Contract return types — DEFINED here in the contract module and re-exported by
# the concrete registries (registry.py / sqlite_registry.py import them back).
# They ARE part of the contract (the return types of its methods); this module
# deduplicated them here (each registry previously defined its own identical copy).
ReclamationSlot: TypeAlias = tuple[str, int]  # (trigger, tick)
# WIN = (updated_artifact, invalidated_agent_ids); loss = ConflictDetail;
# impossible state = CasCorruption. None is raised by the registry.
CasResult: TypeAlias = "tuple[Artifact, list[UUID]] | ConflictDetail | CasCorruption"
# Atomic multi-artifact publish (SB-18 / commit_all): WIN = MultiCommitResult
# (per-member new versions + the aggregated invalidated set); any member blocked =
# MultiCommitConflict (per-member ConflictDetail); any member corrupt = CasCorruption.
# All-or-nothing — never a partial batch. None is raised by the registry.
MultiCasResult: TypeAlias = "MultiCommitResult | MultiCommitConflict | CasCorruption"
# Snapshot consistent-cut capture: WIN = the pinned cut
# {artifact_id: version}; a read_set with an unknown id = VersionedReadRejection,
# NO pins inserted. Neither is raised by the registry.
CaptureResult: TypeAlias = "dict[UUID, int] | VersionedReadRejection"
# A commit under a basis: exactly a CasResult when every basis id (the target's
# included) is unchanged, else BasisMoved and nothing written. Its own alias, so
# commit_cas's result type does not widen for callers that never pass a basis.
BasisCasResult: TypeAlias = (
    "tuple[Artifact, list[UUID]] | ConflictDetail | CasCorruption | BasisMoved"
)


# ---------------------------------------------------------------------------
# Basis read and commit: shared by both registries so the compare cannot drift
# ---------------------------------------------------------------------------

#: The most ids one basis request may name: the variable limit of the oldest
#: SQLite build the store supports. A basis is read in ONE statement, so every
#: member is seen at one instant; a request that would not fit is refused whole,
#: never split across reads. Both registries refuse past it, so a caller sees
#: the same limit on either.
BASIS_MAX_BOUND_IDS = 999


@dataclass(frozen=True)
class BasisRow:
    """One row a basis lookup found: its id, exact name, current version, the
    registration it carries, a UUID in canonical dashed form that changes
    whenever a path is registered again, and the content hash its last write
    recorded (``None`` when none was). A backend that leaves the hash unset
    holds every member that names one as having no recorded hash."""

    artifact_id: UUID
    name: str
    version: int
    registration: str
    content_hash: str | None = None


@dataclass(frozen=True)
class BasisMoved:
    """A commit under a basis wrote nothing because an id moved.

    ``moved`` maps every compared id whose current version differs from the
    expected one, the target's included, to that current version, or to
    ``None`` when no row carries the id any more. The compare runs before any
    compare-and-swap leg, so a moved target never reads as ``version_mismatch``
    and a vanished one never raises ``KeyError``; nothing is counted and no
    conflict callback fires, because the target's own compare-and-swap never
    ran."""

    moved: Mapping[UUID, int | None]


def require_basis_bindable(count: int) -> None:
    """Raise ``ValueError`` when a basis request names more ids than one
    statement may bind (:data:`BASIS_MAX_BOUND_IDS`)."""
    if count > BASIS_MAX_BOUND_IDS:
        raise ValueError(
            f"a basis request names {count} ids; one statement binds at most "
            f"{BASIS_MAX_BOUND_IDS}"
        )


def basis_comparands(
    basis: Mapping[UUID, int], artifact_id: UUID, expected_version: int
) -> dict[UUID, int]:
    """Every id a commit under ``basis`` compares, with its expected version:
    the basis and the target at ``expected_version``, listed or not.

    A target listed at another version would give one row two comparands, so
    that is a malformed call (``ValueError``), as is a request past the
    statement cap."""
    if basis.get(artifact_id, expected_version) != expected_version:
        raise ValueError(
            f"the target {artifact_id} is listed in the basis at version "
            f"{basis[artifact_id]} but expected at version {expected_version}"
        )
    comparands = {**basis, artifact_id: expected_version}
    require_basis_bindable(len(comparands))
    return comparands


def moved_basis_ids(
    comparands: Mapping[UUID, int], current: Mapping[UUID, int]
) -> dict[UUID, int | None]:
    """Every comparand whose current version is not the expected one, mapped
    to that version, or to ``None`` when ``current`` has no row for it. All of
    them, never only the first: the caller re-derives from every input that
    moved."""
    return {
        artifact_id: current.get(artifact_id)
        for artifact_id, expected in comparands.items()
        if current.get(artifact_id) != expected
    }


# Foreign-write detection outcomes (detection-substrate plan R5). Exactly three
# classifications and nothing finer: a disk content the coordinator holds
# (``mediated``), one it does not and cannot explain (``foreign``), and one it
# declines to call foreign because a recent mediated commit to that artifact is
# witnessed inside the benign commit-to-disk lag window (``lag_suppressed``, R13
# — its own reported outcome so an operator can size the window's admitted
# false-negative, never folded into ``mediated``).
FOREIGN_WRITE_OUTCOMES: tuple[str, str, str] = ("foreign", "mediated", "lag_suppressed")


@dataclass(frozen=True)
class DetectionRun:
    """One coordinator run's observed detection interval (plan R8, R12 / KTD6).

    A cumulative tick count cannot tell a reader whether the detector observed a
    PARTICULAR span — a coordinator down for the middle of a session still
    presents a large count and a recent last tick. So each run records its own
    interval, and a coverage question is answered by intersecting the session's
    span with these intervals rather than by trusting a total.

    ``run_id`` is opaque and per-writer-open. An empty run list is the
    not-instrumented signal: the tables exist on every writer open whether or
    not the sweep thread was created, so the TABLE cannot carry that meaning and
    the ROW must.
    """

    run_id: str
    first_tick_unix: float
    last_tick_unix: float
    tick_count: int
    covered_count: int = 0
    """How many artifacts were in scope during this interval. A run that
    watched nothing and a run that watched five hundred and found nothing are
    different answers to "was this period clean?", and a tick count alone
    cannot tell them apart."""


@dataclass(frozen=True)
class UncoverableRun:
    """One coordinator run that had nothing it could ever watch.

    Deliberately NOT a :class:`DetectionRun` with a zero tick count. A detection
    run is an interval a coverage claim may be checked against; this is the
    absence of any such interval, plus the reason. Folding it into the same type
    would put a row that observed nothing into the sequence
    ``ForeignWriteReport.covers`` walks, and a workspace nothing ever polled
    would start answering coverage questions.

    ``reason`` is an opaque stable token, not a message: it is written by the
    detector and read by the offline report across a process and a release
    boundary, which is the one place a human-readable string turns into a
    parsing hazard.
    """

    run_id: str
    reason: str
    observed_at_unix: float


@dataclass(frozen=True)
class CheckpointRecord:
    """One workspace-checkpoint manifest header (WV plan Unit 2 / R1, R9).

    The contract row both registries store and return — DEFINED here (the
    contract module) like the other contract return types. Frozen: a manifest
    record is a fact; updates go through the targeted registry mutators
    (:meth:`RegistryBase.set_checkpoint_restore_status` /
    :meth:`RegistryBase.adjust_checkpoint_pin_refcount`), never in-place edits.

    ``owner`` is REQUIRED metadata (fail-closed: ``create_checkpoint`` raises on
    an absent owner — an ownerless manifest is unrepresentable). ``window_min`` /
    ``window_max`` are the skew-declared cut window's endpoints (monotonic
    seconds as captured by the engine). ``restore_status`` +
    ``restore_updated_at`` are the checkpoint-level restore-progress fields
    (durable because restore is crash-resumable); the vocabulary is the service
    layer's — the registry stores the string. ``pin_refcount`` is the Unit-6 GC
    pin bookkeeping (never negative; adjusted only through the registry).

    ``owner`` is PROVENANCE, not authorization (#191): who took the checkpoint.
    The restore registration never compares a controller with it, because the
    checkpoint is the join point between two writers and the one restoring it
    is routinely not the one that took it. Authorization reads the two fields
    below instead (schema v10):

    - ``receiver`` — the one controller allowed to register a restore of this
      checkpoint, named at creation; ``None`` (the default) admits any
      controller, which is the behaviour before #191;
    - ``registered_by`` — the controller whose registration claimed this
      checkpoint first, set once through
      :meth:`RegistryBase.claim_checkpoint_registration` and never rebound. A
      later registration by another controller is refused
      ``already_registered``; a retry by this one is not.
    """

    checkpoint_id: str
    name: str
    owner: UUID
    created_at: float
    created_at_tick: int
    window_min: float
    window_max: float
    restore_status: str = "none"
    restore_updated_at: float | None = None
    pin_refcount: int = 0
    receiver: UUID | None = None
    registered_by: UUID | None = None

    def require_registrable_by(self, controller: UUID) -> None:
        """Raise the controller refusal ``controller`` gets for this
        checkpoint (#191), or return: ``not_the_receiver`` when the checkpoint
        names another receiver, then ``already_registered`` when another
        controller claimed it (naming nobody). The owner is never compared.

        The one copy of the rule: the service's registration and progress
        gates and ``WorkspaceVersioner.restore`` all call it, so the
        in-process restore and the HTTP routes answer a checkpoint alike."""
        if self.receiver is not None and self.receiver != controller:
            raise CheckpointRegistrationRefused(
                self.checkpoint_id, CHECKPOINT_NOT_THE_RECEIVER_REASON
            )
        if self.registered_by is not None and self.registered_by != controller:
            raise CheckpointRegistrationRefused(
                self.checkpoint_id, CHECKPOINT_ALREADY_REGISTERED_REASON
            )


@dataclass(frozen=True)
class CheckpointMember:
    """One member row of a workspace-checkpoint manifest (WV plan Unit 2 / R1).

    Fixed-width capture facts only — tokens, fingerprints, flags, tiers,
    timestamps; NEVER content bytes. ``member_path`` keys the member within its
    checkpoint; ``artifact_id`` is the optional coordinator artifact ref (an S3
    member has none). ``native_token`` is the member's substrate CAS token as
    captured (opaque here). ``absent`` records absent-at-capture (ABSENT is a
    fact distinct from empty); ``dirty_during_window`` is the torn-cut flag.
    ``arbitration_tier`` (``native-cas`` / ``no-arbiter``) and ``restore_tier``
    (``restorable`` / ``restorable-unpinned`` / ``forward_only``) default to the
    WEAKEST claims — honesty is the default, upgrades are explicit.
    ``restore_outcome`` + ``deleted_at_restore`` are the per-member
    restore-progress columns: the typed terminal outcome a crash-resumable
    restore records, and the manifest-side delete record (``commit_all`` has no
    delete semantics, so delete legs are recorded here per the plan's
    restore-registration design).
    """

    member_path: str
    artifact_id: UUID | None
    native_token: str | None
    fingerprint: str | None
    captured_at: float
    absent: bool = False
    dirty_during_window: bool = False
    arbitration_tier: str = "no-arbiter"
    restore_tier: str = "forward_only"
    pin_state: str = "unpinned"
    restore_outcome: str | None = None
    deleted_at_restore: float | None = None

# Shared registry trigger constants — DEFINED here (canonical) and re-exported by
# both registries, which previously each kept an identical copy pinned equal by
# the dual-registry parity test.
#
# RECLAIM_TRIGGERS: the coordinator-side EVICTION triggers (the stable-grant
# sweep's reclaim_heartbeat / reclaim_max_hold + the transient-timeout fail-safe
# "timeout"). A SUBSET of the bump-gating set: an M/E -> INVALID transition
# carrying one of these bumps the artifact's owner_generation (the
# read-generation fence), because the claim was revoked WITHOUT a version move,
# which version-CAS cannot see. EPOCH_BUMP_TRIGGERS immediately below is the
# full bump set -- it adds the voluntary "invalidate" release and the
# HANDOFF_TRIGGER, which each end a claim at an unchanged version the same way
# without being a reclaim. The peer-invalidation triggers
# never bump, for different reasons each: "commit" moves the version, so
# version-CAS already catches a stale write; "write" (a peer's pessimistic
# acquire) moves NOTHING, and is kept out anyway -- see the note under
# EPOCH_BUMP_TRIGGERS for where that revocation IS fenced.
RECLAIM_TRIGGERS: frozenset[str] = frozenset(
    {"reclaim_heartbeat", "reclaim_max_hold", "timeout"}
)
# SWEEP_RECLAIM_TRIGGERS: the stable-grant sweep's own two triggers. An M/E ->
# INVALID transition under one of them records the pair's reclaim slot in the
# SAME write as the transition, so a reclaim is never stored without its cause:
# /status tells a reclaim from a release by that slot alone, and the next sweep
# skips an already-INVALID pair, so a slot written separately and lost would
# stay lost. "timeout" stays out: the transient sweep records no slot.
SWEEP_RECLAIM_TRIGGERS: frozenset[str] = RECLAIM_TRIGGERS - {"timeout"}
# HANDOFF_TRIGGER: the trigger a transfer moves its giver INVALID under (the
# targeted grant handoff, #185). Its own value, distinct from "invalidate", so
# the state log records a deliberate handoff as a handoff rather than as a
# release, and deliberately NOT a RECLAIM_TRIGGER: a handoff is the holder's own
# act, never an eviction. Wire-stable: renaming it without EPOCH_BUMP_TRIGGERS
# leaves the bump keyed on a string nothing emits.
HANDOFF_TRIGGER: str = "handoff"
# RELEASE_TRIGGER: the trigger a voluntary release moves its holder out of M/E
# under -- to SHARED on the holder's own release, to INVALID on
# service.invalidate. Named so every release site and EPOCH_BUMP_TRIGGERS share
# one value: a site that spelled it differently would release without moving
# the epoch. Wire-stable, as HANDOFF_TRIGGER is.
RELEASE_TRIGGER: str = "invalidate"
# WRITE_TRIGGER: the trigger a write's grant moves under, the writer's own to
# EXCLUSIVE and every copy it ends to INVALID. In none of the sets below; the
# note under EPOCH_BUMP_TRIGGERS says why.
WRITE_TRIGGER: str = "write"
# COMMIT_TRIGGER: the trigger a commit under a write grant moves agents under:
# its committer to MODIFIED, every copy it ends to INVALID. In none of the sets
# below either.
COMMIT_TRIGGER: str = "commit"
# EPOCH_BUMP_TRIGGERS: the triggers under which LEAVING M/E moves the ownership
# epoch, whatever state the agent lands in: INVALID, or SHARED on the holder's
# own release. The rule is not "the sweep did it" but "a write-claim was
# revoked WITHOUT the version moving" -- the one condition version-CAS is
# structurally blind to. That is every RECLAIM_TRIGGER plus "invalidate", the
# voluntary release, which likewise ends a claim at an unchanged version. The
# release has two end states. service.release_to_reader is the holder's own
# release (a failed post-edit, the end of a turn, a subagent stopping): it
# keeps a read, M/E -> SHARED (#513). service.invalidate moves the agent to
# INVALID; the operator drain keeps using it, because the bytes behind an
# orphaned grant may never have been committed. Leaving "invalidate" out let a
# release SUPPRESS the fence: the holder is no longer in M/E, so the sweep has
# no grant left to reclaim and the epoch never moves at all -- the identical
# end-state a sweep reclaim fences was silently admitted (NoSilentRevoke,
# formal/tla/Fencing.tla). Keying the bump on landing INVALID would reopen
# that hole for the release to SHARED: the release reads nothing and captures
# no read_generation, so only the moved epoch refuses the holder's late commit
# on the claim it gave back.
#
# HANDOFF_TRIGGER joins for the same reason: a giver that hands a path off from
# EXCLUSIVE or MODIFIED ends its write claim at an unchanged version exactly as
# a release does, so its late commit must meet the fence. Because the bump keys
# on leaving M/E, a giver handing off a standing SHARED read never moves the
# epoch -- it revoked no write claim, and a bump there would fence every
# bystander that read the path as though a writer had been reclaimed.
#
# The peer-invalidation triggers ("write" / "commit") stay OUT, unchanged.
# "commit" moves the version, so version-CAS already arbitrates a stale write.
# "write" -- a peer's pessimistic acquire -- revokes the holder's claim while
# moving NEITHER the version (no commit yet) NOR, per this exclusion, the
# epoch. It stays out because the per-ARTIFACT epoch is the wrong fence for
# preemption: bumping here would fence every bystander's read-generation at
# the next CAS for a revocation that version-CAS will arbitrate anyway once
# the acquirer commits, and it still could not cover a SHARED holder's
# preemption (bumps key on M/E revocations only). The preempted holder is
# fenced elsewhere, per operation class: its commit is refused by the M/E
# state check + version-CAS, and its ESCAPING EFFECT -- which has no commit to
# arbitrate -- is HELD by the effect gate's standing-grant re-check
# (adapters.effect_gate.check_fence: a stale-status re-validate read HOLDs
# even with the (version, generation) pair unchanged).
EPOCH_BUMP_TRIGGERS: frozenset[str] = RECLAIM_TRIGGERS | frozenset(
    {RELEASE_TRIGGER, HANDOFF_TRIGGER}
)
# CLAIM_CAPTURE_TRIGGERS: triggers under which a transition MAY be a genuine
# content read for read-generation capture (the E/M-acquire capture is keyed
# on the state transition, not the trigger). Membership is necessary, not
# sufficient: service.fetch() emits "fetch" on two legs -- the requester's own
# read (I/S -> S/E) and the downgrade of an M/E peer to SHARED -- and only the
# first is a claim. The capture site therefore also requires that the agent is
# not leaving M/E (and is not being granted INVALID); a peer's downgrade never
# refreshes the ex-holder's captured generation. Renaming the trigger without
# updating this would silently disable capture on reads.
CLAIM_CAPTURE_TRIGGERS: frozenset[str] = frozenset({"fetch"})
# FORGOTTEN_TRIGGER: the trigger a sweep ends a forgotten agent's leftover
# SHARED grant under, on a backend that sweeps in its store. In none of the
# sets above on purpose: a SHARED grant is no write claim, so ending one moves
# no epoch, records no reclaim, and is neither notified nor counted as one.
FORGOTTEN_TRIGGER: str = "forgotten"
# SWEEP_NO_GRANT_TIME: what a store's sweep answers for a MODIFIED or EXCLUSIVE
# pair with no grant time, which it cannot judge by age and leaves as it is. An
# answer, never a trigger: nothing is moved under it.
SWEEP_NO_GRANT_TIME: str = "no_grant_time"


# ---------------------------------------------------------------------------
# The transfer record (targeted grant handoff, #185)
# ---------------------------------------------------------------------------
#
# One record per artifact, kept by both registries and exposed through four
# base members: ``transfer_grants`` (the composite transfer), the read
# ``get_transfer_record``, the status write ``set_transfer_status`` and the
# eviction ``evict_transfer_records``. The decision order and the liveness
# predicate below are shared by both registries, which share no base class:
# each gathers a path's facts in its own critical section (one lock hold, or one
# ``BEGIN IMMEDIATE``) and decides with the same function, so the two backends
# cannot answer one request differently.

# Why a record exists, as a closed vocabulary (stored; add, never rename). A
# plain transfer is a ``handoff``; the giver's re-transfer of its own live
# record is a ``supersession``, and that record also names the successor it
# superseded, so a late re-send of the superseded tuple is recognised
# rather than read as a fresh supersession. The cause is its own column, never
# an id encoded into a string, so a later cause (#195's reclaim causes) adds a
# value without re-parsing the stored ones.
TRANSFER_CAUSE_HANDOFF = "handoff"
TRANSFER_CAUSE_SUPERSESSION = "supersession"
TRANSFER_CAUSES: frozenset[str] = frozenset(
    {TRANSFER_CAUSE_HANDOFF, TRANSFER_CAUSE_SUPERSESSION}
)

# The statuses that end a record whatever its version. Every other label
# leaves a record live while the artifact's version equals the version at
# transfer -- an overtaken record included.
TRANSFER_ENDED_STATUSES: frozenset[str] = frozenset(
    {TRANSFER_STATUS_DECLINED, TRANSFER_STATUS_WITHDRAWN}
)

# The statuses a stored record may carry. ``superseded`` never persists: the
# replacing record's cause carries it, and a stored superseded row would read as
# live (it is neither declined nor withdrawn) and fence its giver for nothing.
TRANSFER_STORED_STATUSES: frozenset[str] = TRANSFER_STATUSES - {
    TRANSFER_STATUS_SUPERSEDED
}


def require_storable_transfer_status(status: str) -> None:
    """Raise ``ValueError`` for a status no stored record may carry (anything
    outside :data:`TRANSFER_STORED_STATUSES`, ``superseded`` included). Both
    registries' ``set_transfer_status`` call it before touching any state, so
    the closed vocabulary is checked, and its refusal worded, in one place."""
    if status not in TRANSFER_STORED_STATUSES:
        raise ValueError(
            f"transfer status {status!r} cannot be stored; expected one of "
            f"{sorted(TRANSFER_STORED_STATUSES)}"
        )


def require_storable_transfer_cause(cause: str) -> None:
    """Raise ``ValueError`` for a cause outside :data:`TRANSFER_CAUSES`.
    Checked when a record is decided for a write, never when one is read
    back: a stored cause is add-only, so a cause a later build writes must
    not make this build's reads, ``/status`` or eviction fail."""
    if cause not in TRANSFER_CAUSES:
        raise ValueError(
            f"transfer cause {cause!r} cannot be stored; expected one of "
            f"{sorted(TRANSFER_CAUSES)}"
        )


# A claim the presented composite can hand on: a write grant or a standing read.
_HELD_STATES: frozenset[MESIState] = frozenset(
    {MESIState.EXCLUSIVE, MESIState.MODIFIED, MESIState.SHARED}
)


@dataclass(frozen=True, kw_only=True)
class TransferRecord:
    """One path's transfer record, as both registries store and return it.

    ``kw_only`` because four fields are ids of one type side by side; a
    positional swap would record the handoff pointed the wrong way.

    - ``giver`` -- the caller's session-level identity: what the fence keys on,
      so a re-minted incarnation or a subagent of the same session is fenced
      alike.
    - ``holder`` -- the composite that held the claim and moved INVALID.
    - ``successor`` -- the successor's session-level identity.
    - ``version_at_transfer`` -- the artifact version the handoff is fenced on.
    - ``hold_shape`` -- the grant given up: EXCLUSIVE, MODIFIED or SHARED.
    - ``cause`` -- one of :data:`TRANSFER_CAUSES`; ``superseded_successor`` is
      set exactly when the cause is a supersession.
    - ``status`` -- one of :data:`TRANSFER_STORED_STATUSES`. A label, not
      liveness: the read answers liveness beside the record.
    - ``counterparty`` -- the bystander an overtaken label names.
    - ``created_at`` / ``updated_at`` -- wall-clock unix seconds, since the
      coordinator's ticks reset on a restart.
    """

    artifact_id: UUID
    giver: UUID
    holder: UUID
    successor: UUID
    version_at_transfer: int
    hold_shape: MESIState
    cause: str
    superseded_successor: UUID | None
    status: str
    counterparty: UUID | None
    created_at: float
    updated_at: float


# INVALIDATION_MARKS: the in-flight mark a write leaves on a copy it ends, by
# the state the copy had. INVALID has none: such a copy is already ended.
INVALIDATION_MARKS: Mapping[MESIState, TransientState] = MappingProxyType(
    {
        MESIState.SHARED: TransientState.SIA,
        MESIState.EXCLUSIVE: TransientState.EIA,
        MESIState.MODIFIED: TransientState.MSA,
    }
)


@dataclass(frozen=True, kw_only=True)
class WriteRequest:
    """One agent's request to take an artifact for writing, as
    :meth:`WriteAcquireStore.acquire_write` decides it.

    - ``agent_id`` -- the agent that takes the grant. Any other agent is
      another holder, a subagent's parent included.
    - ``identity`` -- the session-level identity the handoff rules compare: a
      handoff names a session, whichever of its agents writes.
    - ``if_unheld`` -- take the artifact only if no other agent holds it for
      writing.
    - ``issued_at_tick`` -- the caller's tick, which the signals carry. A
      registry whose store keeps the time refuses one it cannot take before it
      asks the store, and does not store it.
    """

    artifact_id: UUID
    agent_id: UUID
    identity: UUID
    if_unheld: bool = False
    issued_at_tick: int = 0


@dataclass(frozen=True)
class WriteGrant:
    """A write grant the store gave: the artifact's version, and every agent
    whose copy it ended with the state that copy had."""

    version: int
    ended: tuple[tuple[UUID, MESIState], ...]


@dataclass(frozen=True, kw_only=True)
class HeldCommitRequest:
    """One agent's commit of an artifact it holds for writing, as
    :meth:`HeldCommitStore.commit_held` decides it.

    - ``agent_id`` -- the agent that holds the write grant.
    - ``identity`` -- the session-level identity the handoff rules compare, as
      in :class:`WriteRequest`.
    - ``expected_version`` -- the version the coordinator read. The commit
      writes the one after it.
    - ``content_hash`` and ``size_tokens`` -- what the new version records.
    - ``issued_at_tick`` -- the caller's tick, as in :class:`WriteRequest`.
    """

    artifact_id: UUID
    agent_id: UUID
    identity: UUID
    expected_version: int
    content_hash: str
    size_tokens: int | None = None
    issued_at_tick: int = 0


@dataclass(frozen=True, kw_only=True)
class GrantNotHeld:
    """What a commit under a write grant found when its agent held none: the
    state the agent has, the last sweep reclaim of its grant as (trigger,
    tick), and the generation pair, all read in the decision."""

    artifact_id: UUID
    agent_id: UUID
    state: MESIState | None
    reclamation: tuple[str, int] | None
    generation_pair: tuple[int | None, int]

    def refusal(self) -> CommitNotAllowed:
        """The refusal every registry's commit is told, in the same words."""
        found = f"commit_not_allowed agent={self.agent_id} artifact={self.artifact_id} state={self.state}"
        if self.reclamation is not None:
            # On the clock the registry's stamps are on: the store's own where
            # the store keeps the time.
            trigger, reclaimed_at_tick = self.reclamation
            found += f" reclaimed_by={trigger} at_tick={reclaimed_at_tick}"
        captured, owner = self.generation_pair
        return CommitNotAllowed(found, captured_generation=captured, owner_generation=owner)


@dataclass(frozen=True, kw_only=True)
class TransferRequest:
    """One transfer request, as :meth:`RegistryBase.transfer_grants` decides it.

    - ``giver`` -- the caller's session-level identity. The registry never
      derives it: the route passes the identity it derived from the session id,
      a library caller its own agent id.
    - ``successor`` -- the successor's session-level identity, already
      normalised by the caller (the registry never resolves a composite).
    - ``holders`` -- artifact id to the composite presented as holding the
      claim on that path (a volume presents the incarnation that holds
      its read or write there). Keyed by artifact, so a path is decided once.
    - ``successor_known`` -- whether the caller already resolved the successor
      through a name map the registry cannot see (the HTTP route's live map).
      The registry also counts a bound principal and a grant row as known.
    """

    giver: UUID
    successor: UUID
    holders: Mapping[UUID, UUID]
    successor_known: bool = False


def transfer_record_live(record: TransferRecord, current_version: int) -> bool:
    """A record's liveness, the one predicate both registries read it from.

    Live while the artifact's version still equals the version at transfer and
    the record was neither declined nor withdrawn, whatever its label otherwise
    says. The version leg is what a status-only reading misses: a version can
    move with no status write (a crash, or a failed label write, between a win
    and its completion), and such a record must read as not live everywhere at
    once. Each registry supplies ``current_version`` from inside the same hold
    or transaction that read the record."""
    return (
        current_version == record.version_at_transfer
        and record.status not in TRANSFER_ENDED_STATUSES
    )


class WatchdogAbort(Event):
    """A hook request's watchdog abort token that also records whether the
    request's work won ``abort_guard`` with it (#338).

    Every mutation a hook body makes that can leave state the caller was not
    told about (a ``service.write``, ``commit``, ``invalidate``, ``transfer``
    and the rest) runs under ``abort_guard`` with this token. A body that won
    that guard before its deadline and then outlived the deadline MAY have left
    that mutation in the registry without the caller's knowledge (a refused or
    conflicting attempt wins the guard and lands nothing); one that never won
    it landed no guarded mutation. ``guard_won`` is how the watchdog tells the
    two apart when the body finishes late. It is set on the body's own thread
    before the body returns, so the done-callback, which runs once the future
    has completed, reads it settled."""

    def __init__(self) -> None:
        super().__init__()
        self.guard_won = False


def refusal_with_generation_pair(
    reason: str, current: int, generation_pair: tuple[int | None, int]
) -> ConflictDetail:
    """One commit refusal, carrying the generation pair its decision read.

    ``generation_pair`` is the committer's ``(read_generation,
    owner_generation)`` from the same snapshot as ``current``. A committer with
    no recorded read_generation reports neither value: an owner generation
    alone names no lost token."""
    read_gen, owner_gen = generation_pair
    if read_gen is None:
        return ConflictDetail(reason, current)
    return ConflictDetail(
        reason, current, captured_generation=read_gen, owner_generation=owner_gen
    )


def note_guard_won(abort: Event | None) -> None:
    """Record on ``abort`` that ``abort_guard`` admitted the caller with it:
    the abort was not set when the guard won the registry lock (#338). Only a
    :class:`WatchdogAbort` records it; a plain ``Event`` carries no record."""
    if isinstance(abort, WatchdogAbort):
        abort.guard_won = True


def acquire_by_deadline(lock: Any, deadline: float | None) -> None:
    """Take the registry ``lock`` for ``abort_guard``, waiting at most until
    ``deadline`` (#238): a :func:`time.monotonic` instant past which this raises
    :class:`RegistryLockTimeout` having taken nothing. ``None`` waits as long as
    the lock is held. A free lock, or one this thread already holds, is taken
    at once, and a deadline already past is one non-blocking try."""
    timeout = -1 if deadline is None else max(0.0, deadline - time.monotonic())
    if not lock.acquire(timeout=timeout):
        raise RegistryLockTimeout(
            "another thread held the registry lock past the caller's "
            "deadline; nothing was read or written (#238)."
        )


#: ``status_snapshot``'s grant detail (#187): each pair's recorded grant tick,
#: ``{artifact_id: {agent_id: granted_at_tick}}``, then each agent's last
#: heartbeat tick, ``{agent_id: last_tick}``. Both are as the registry stamped
#: them, from its callers' ticks or its store's clock: whole unix seconds on
#: the HTTP coordinator.
GrantDetail: TypeAlias = tuple[dict[UUID, dict[UUID, int]], dict[UUID, int]]


#: What ``SqliteExtended.status_snapshot`` answers: the artifact rows and the
#: per-artifact state maps, then the transfer rows (#185) at ``[2]``, the
#: reclaim slots (#195) at ``[3]`` and the grant detail (#187) at ``[4]``. Each
#: keeps its index whatever else was asked for: a call for the reclaim slots
#: alone answers an empty ``[2]``, and one for the grant detail alone empty
#: ``[2]`` and ``[3]``.
StatusSnapshot: TypeAlias = (
    "tuple[dict[UUID, dict[str, Any]], dict[UUID, dict[UUID, MESIState]]]"
    " | tuple[dict[UUID, dict[str, Any]], dict[UUID, dict[UUID, MESIState]],"
    " dict[UUID, tuple[TransferRecord, bool]]]"
    " | tuple[dict[UUID, dict[str, Any]], dict[UUID, dict[UUID, MESIState]],"
    " dict[UUID, tuple[TransferRecord, bool]], dict[UUID, dict[UUID, ReclamationSlot]]]"
    " | tuple[dict[UUID, dict[str, Any]], dict[UUID, dict[UUID, MESIState]],"
    " dict[UUID, tuple[TransferRecord, bool]], dict[UUID, dict[UUID, ReclamationSlot]],"
    " GrantDetail]"
)


@dataclass(frozen=True, kw_only=True)
class TransferPathView:
    """What one path looks like to the composite transfer, read by a registry
    inside the hold or transaction that will also apply the decision.

    ``current_version`` is None when the artifact is absent; ``record`` and
    ``live`` come from the registry's liveness helper; ``holder_state`` is the
    presented composite's grant (None when it has no row);
    ``other_write_holder`` is whether any OTHER agent holds the path EXCLUSIVE
    or MODIFIED."""

    artifact_id: UUID
    holder: UUID
    current_version: int | None
    record: TransferRecord | None
    live: bool
    holder_state: MESIState | None
    other_write_holder: bool


@dataclass(frozen=True)
class TransferDecision:
    """One path's decision: the per-grant answer, the record to store (None:
    nothing is written), and whether the presented composite moves INVALID
    under the handoff trigger (a supersession writes the record alone)."""

    outcome: TransferGrantOutcome
    write: TransferRecord | None = None
    move_holder: bool = False


def decide_transfer_grant(
    request: TransferRequest,
    view: TransferPathView,
    *,
    successor_known: bool,
    now_unix: float,
) -> TransferDecision:
    """Decide one path of a transfer in the order below. Pure: it reads the view
    and writes nothing, so a registry decides EVERY path before it applies any.

    First the path's record is matched against the caller as giver:

    - (a) live, same successor: answered transferred with the record's status;
      nothing moves, so a re-send writes no second record.
    - (b) live, the successor this record's supersession replaced: refused as
      ended with the superseded status, so a late re-send never supersedes back.
    - (c) live, any other successor: supersedes. The stored holder stands in for
      the hold check only; the foreign write-holder, self and unknown refusals
      still run, and a refused supersession changes nothing.
    - (d) ended by decline or withdraw, same successor, unmoved version: refused
      as ended with that status.
    - (e) any other record naming the caller is treated as absent.

    Then, with no record naming the caller, the ordinary checks run on the
    presented composite, in order: hold, unconfirmed version, foreign write
    holder (not held already won), another giver's live record, self, unknown.

    A record decided for a write must carry a cause in :data:`TRANSFER_CAUSES`
    (``ValueError`` otherwise), raised here, before the registry applies any
    path.
    """
    record = view.record
    decided = None
    if record is not None and record.giver == request.giver:
        decided = _decide_on_own_record(
            request, view, record, successor_known=successor_known, now_unix=now_unix
        )
        if decided is None:
            record = None  # arm (e)
    if decided is None:
        decided = _decide_ordinary(
            request, view, record, successor_known=successor_known, now_unix=now_unix
        )
    if decided.write is not None:
        require_storable_transfer_cause(decided.write.cause)
    return decided


def _decide_on_own_record(
    request: TransferRequest,
    view: TransferPathView,
    record: TransferRecord,
    *,
    successor_known: bool,
    now_unix: float,
) -> TransferDecision | None:
    """Arms (a) to (d); None is arm (e)."""
    if view.live:
        if record.successor == request.successor:
            return TransferDecision(_transferred(record))
        if record.superseded_successor == request.successor:
            return TransferDecision(
                _ended(record, successor=request.successor, status=TRANSFER_STATUS_SUPERSEDED)
            )
        return _supersede(request, view, record, successor_known=successor_known, now_unix=now_unix)
    if (
        record.status in TRANSFER_ENDED_STATUSES
        and record.successor == request.successor
        and view.current_version == record.version_at_transfer
    ):
        return TransferDecision(
            _ended(record, successor=record.successor, status=record.status)
        )
    return None


def _supersede(
    request: TransferRequest,
    view: TransferPathView,
    record: TransferRecord,
    *,
    successor_known: bool,
    now_unix: float,
) -> TransferDecision:
    """Arm (c). No INVALID move: the stored holder's row moved at the first
    transfer, and the hold shape and version at transfer carry over."""
    refusal = _write_holder_refusal(view) or _successor_refusal(
        request, view, successor_known
    )
    if refusal is not None:
        return TransferDecision(refusal)
    write = TransferRecord(
        artifact_id=view.artifact_id,
        giver=request.giver,
        holder=record.holder,
        successor=request.successor,
        version_at_transfer=record.version_at_transfer,
        hold_shape=record.hold_shape,
        cause=TRANSFER_CAUSE_SUPERSESSION,
        superseded_successor=record.successor,
        status=TRANSFER_STATUS_PENDING,
        counterparty=None,
        created_at=now_unix,
        updated_at=now_unix,
    )
    return TransferDecision(_transferred(write), write=write)


def _decide_ordinary(
    request: TransferRequest,
    view: TransferPathView,
    record: TransferRecord | None,
    *,
    successor_known: bool,
    now_unix: float,
) -> TransferDecision:
    """The checks on the presented composite, then a plain handoff with the
    INVALID move; an ended record on the path is replaced."""
    holder_state, version = view.holder_state, view.current_version
    if holder_state is None or holder_state not in _HELD_STATES:
        return TransferDecision(_refused(view, HANDOFF_NOT_HELD_REASON))
    if version is None or version < 1:
        return TransferDecision(_refused(view, HANDOFF_VERSION_UNCONFIRMED_REASON))
    refusal = _write_holder_refusal(view)
    if refusal is None and record is not None and view.live:
        refusal = _refused(
            view, HANDOFF_IN_FLIGHT_REASON, giver=record.giver, successor=record.successor
        )
    refusal = refusal or _successor_refusal(request, view, successor_known)
    if refusal is not None:
        return TransferDecision(refusal)
    write = TransferRecord(
        artifact_id=view.artifact_id,
        giver=request.giver,
        holder=view.holder,
        successor=request.successor,
        version_at_transfer=version,
        hold_shape=holder_state,
        cause=TRANSFER_CAUSE_HANDOFF,
        superseded_successor=None,
        status=TRANSFER_STATUS_PENDING,
        counterparty=None,
        created_at=now_unix,
        updated_at=now_unix,
    )
    return TransferDecision(_transferred(write), write=write, move_holder=True)


def _write_holder_refusal(view: TransferPathView) -> TransferGrantOutcome | None:
    if view.other_write_holder:
        return _refused(view, HANDOFF_OTHER_HOLDER_REASON)
    return None


def _successor_refusal(
    request: TransferRequest, view: TransferPathView, successor_known: bool
) -> TransferGrantOutcome | None:
    """Self, then unknown. Self compares session-level identities only: the
    caller normalised both, and the registry never derives one."""
    if request.successor == request.giver:
        return _refused(view, HANDOFF_SELF_REASON)
    if not successor_known:
        return _refused(view, HANDOFF_SUCCESSOR_UNKNOWN_REASON)
    return None


def _refused(
    view: TransferPathView,
    reason: str,
    *,
    giver: UUID | None = None,
    successor: UUID | None = None,
) -> TransferGrantOutcome:
    return TransferGrantOutcome(
        artifact_id=view.artifact_id,
        transferred=False,
        reason=reason,
        giver=giver,
        successor=successor,
    )


def _transferred(record: TransferRecord) -> TransferGrantOutcome:
    return TransferGrantOutcome(
        artifact_id=record.artifact_id,
        transferred=True,
        giver=record.giver,
        successor=record.successor,
        version_at_transfer=record.version_at_transfer,
        hold_shape=record.hold_shape,
        status=record.status,
    )


def _ended(record: TransferRecord, *, successor: UUID, status: str) -> TransferGrantOutcome:
    return TransferGrantOutcome(
        artifact_id=record.artifact_id,
        transferred=False,
        reason=HANDOFF_ENDED_REASON,
        giver=record.giver,
        successor=successor,
        version_at_transfer=record.version_at_transfer,
        hold_shape=record.hold_shape,
        status=status,
    )


def forget_refusal(agent_id: UUID, artifact_id: UUID) -> ForgetRefused:
    """The error :meth:`RegistryBase.forget_agent` raises, having deleted
    nothing, while ``agent_id`` still holds a write grant. Built in one place
    so both registries refuse in the same words; ``artifact_id`` is one of the
    files the grant is held on."""
    return ForgetRefused(
        f"forget_not_allowed: agent={agent_id} artifact={artifact_id} holds a "
        "write grant (EXCLUSIVE or MODIFIED); nothing was forgotten"
    )


# ---------------------------------------------------------------------------
# Effect-outcome record decisions. Both registries call these with the record
# they hold for a key, inside the hold or transaction that applies the answer,
# so the begin and settle rules cannot drift between them. The two input checks
# below are shared the same way: both registries refuse the same basis and the
# same identities before anything is stored, and so is the basis re-check: each
# registry reads the rows the basis names inside the begin's hold or
# transaction, and the stale members are decided from them here.
# ---------------------------------------------------------------------------


def check_effect_basis_members(basis_members: object) -> tuple[EffectBasisMember, ...]:
    """The basis in the caller's order, or :class:`EffectInputInvalid` for one a
    record cannot hold: not a sequence, empty, past :data:`BASIS_MAX_MEMBERS`,
    a member that is not an :class:`EffectBasisMember`, a path that does not
    encode as UTF-8 or holds a NUL (the rule the key follows), or a path or a
    registration named twice (one input would then carry two reads)."""
    if isinstance(basis_members, (str, bytes)) or not isinstance(basis_members, Sequence):
        raise EffectInputInvalid("basis_members", "a basis is a sequence of effect basis members")
    members = tuple(basis_members)
    if not 1 <= len(members) <= BASIS_MAX_MEMBERS:
        raise EffectInputInvalid("basis_members", f"a basis names 1 to {BASIS_MAX_MEMBERS} members")
    if not all(isinstance(member, EffectBasisMember) for member in members):
        raise EffectInputInvalid("basis_members", "every basis member must be an EffectBasisMember")
    paths = [member.path for member in members]
    # A lone surrogate (``os.fsdecode`` of a non-UTF-8 file name) cannot be
    # bound by SQLite and would read as stale in memory, and a NUL is refused
    # as check_effect_key refuses one. Both are checked here, before any row
    # is read, so both registries answer alike.
    encoded_paths = [utf8_bytes_or_none(path) for path in paths]
    if any(encoded is None or b"\x00" in encoded for encoded in encoded_paths):
        raise EffectInputInvalid("basis_members", "every basis path must be UTF-8 text with no NUL")
    registrations = [m.registration for m in members if m.registration is not None]
    if len(set(paths)) != len(paths) or len(set(registrations)) != len(registrations):
        raise EffectInputInvalid("basis_members", "a basis names each path and each registration once")
    return members


def check_effect_identity(identity: object, input_name: str) -> None:
    """Raise :class:`EffectInputInvalid`, naming ``input_name``, unless
    ``identity`` is a UUID: a caller principal's identity, the only form a
    settle compares (the owner, the settler and a named reconciler)."""
    if not isinstance(identity, UUID):
        raise EffectInputInvalid(input_name, f"{input_name} must be a caller principal's identity UUID")


def check_effect_settle_inputs(
    settler: object,
    reconciler: object | None,
    settled_as: object,
    evidence_digest: object,
    settled_at: object,
) -> None:
    """Raise :class:`EffectInputInvalid` for a settle input no record can hold,
    before any row is read."""
    check_effect_identity(settler, "settler")
    if reconciler is not None:
        check_effect_identity(reconciler, "reconciler")
    check_settled_as(settled_as)
    check_evidence_digest(evidence_digest)
    check_effect_timestamp(settled_at, "settled_at")


def effect_basis_text(basis: Sequence[EffectBasisMember]) -> str:
    """The basis as every backend stores it: each member's wire form in the
    caller's order, as canonical JSON (sorted keys, compact separators,
    ASCII-only). One text for every backend, so a record and its
    :func:`effect_basis_digest` compare equal wherever they were written."""
    return json.dumps([member.to_wire() for member in basis], sort_keys=True, separators=(",", ":"))


def effect_basis_from_text(basis_text: str) -> tuple[EffectBasisMember, ...]:
    """The basis a stored :func:`effect_basis_text` holds, in its order."""
    return tuple(EffectBasisMember.from_wire(member) for member in json.loads(basis_text))


def effect_basis_digest(basis_text: str) -> str:
    """The SHA-256 hex of :func:`effect_basis_text`'s UTF-8 bytes, stored
    beside the text."""
    return hashlib.sha256(basis_text.encode("utf-8")).hexdigest()


def effect_record_from_row(row: Sequence[Any]) -> EffectRecord:
    """The record a stored row holds, its columns in the order ``key,
    payload_digest, state, owner, basis, begun_at, settled_at, settled_by,
    evidence_digest``; every backend reads its records back in this order."""
    key, payload_digest, state, owner, basis, begun_at, settled_at, settled_by, evidence_digest = row
    return EffectRecord(
        key=key,
        payload_digest=payload_digest,
        state=state,
        owner=UUID(hex=owner),
        basis=effect_basis_from_text(basis),
        begun_at=begun_at,
        settled_at=settled_at,
        settled_by=None if settled_by is None else UUID(hex=settled_by),
        evidence_digest=evidence_digest,
    )


def effect_basis_lookup(basis: Sequence[EffectBasisMember]) -> tuple[list[str], list[str]]:
    """The ``(registrations, names)`` to hand :meth:`RegistryBase.basis_rows`
    for ``basis``: every registration a member carries and every member's
    path, the rows :func:`stale_effect_basis_members` decides from."""
    registrations = [member.registration for member in basis if member.registration is not None]
    return registrations, [member.path for member in basis]


def stale_effect_basis_members(
    basis: Sequence[EffectBasisMember],
    rows: Sequence[BasisRow],
    owner_generations: Mapping[UUID, int],
) -> tuple[EffectBasisMember, ...]:
    """Every member of ``basis`` the store no longer backs, as passed and in
    request order, never only the first. Pure.

    ``rows`` is what :meth:`RegistryBase.basis_rows` returned for
    :func:`effect_basis_lookup` of ``basis``, and ``owner_generations`` the
    current owner generation of each of those rows, both read in the begin's
    own hold or transaction. A member is found as the basis check finds one in
    process: by its registration when it carries one, and then only while
    that row still carries the member's path; otherwise by its path, and only
    when exactly one row carries it (the in-memory registry lets two records
    share a name, and a member without a registration cannot say which it
    read, nor see its input deleted and registered again at the same path
    and version). It is stale when the basis check's classifier gives it a
    reason (no record, another registration, another version), or when it
    carries an owner generation and the row's differs: the grant was reclaimed
    or released with the version unchanged. ``None`` says no generation was
    read and is never compared."""
    return tuple(
        member for member in basis if _effect_member_is_stale(member, rows, owner_generations)
    )


def _effect_member_is_stale(
    member: EffectBasisMember, rows: Sequence[BasisRow], owner_generations: Mapping[UUID, int]
) -> bool:
    row, name_held = _effect_member_row(member, rows)
    reason = classify_member(
        recorded_version=member.version,
        recorded_registration=member.registration,
        is_tracked=True,
        row=None if row is None else ResolvedRow(row.version, row.registration),
        name_held_by_other_record=name_held,
    )
    if reason is not None or row is None:
        return True
    return (
        member.owner_generation is not None
        and owner_generations.get(row.artifact_id) != member.owner_generation
    )


def _effect_member_row(
    member: EffectBasisMember, rows: Sequence[BasisRow]
) -> tuple[BasisRow | None, bool]:
    """The row ``member`` read, or ``None`` with whether some other record
    carries its path (a replacement rather than a vanish)."""
    if member.registration is not None:
        found = next((row for row in rows if row.registration == member.registration), None)
        if found is not None and found.name == member.path:
            return found, False
        return None, found is not None or any(row.name == member.path for row in rows)
    named = [row for row in rows if row.name == member.path]
    return (named[0], False) if len(named) == 1 else (None, bool(named))


def decide_effect_begin(
    stored: EffectRecord | None,
    payload_digest: str,
    *,
    stale_members: Sequence[EffectBasisMember],
) -> EffectBeginRefused | None:
    """Decide a begin on a key from the record already stored for it and the
    basis members the store no longer backs. Pure.

    The stored record answers first. Any stored record refuses, carrying that
    record, so the caller sees the stored digest, whatever the basis: a retry
    whose inputs moved since the first attempt must still learn that the
    first attempt may have fired.

    - stored ``unknown``, whatever ``payload_digest`` is:
      ``effect_outcome_unknown``. The first attempt may already have fired, and
      a retry that re-derived its payload must not read as another effect;
    - stored ``confirmed`` or ``rejected`` with another digest:
      ``effect_payload_mismatch``;
    - stored ``confirmed`` with the same digest: ``effect_already_confirmed``;
    - stored ``rejected`` with the same digest: ``effect_key_rejected``.

    Only the two settled states are read as settled; any other stored state
    answers ``effect_outcome_unknown``.

    Only when ``stored`` is ``None`` is the basis consulted:
    ``stale_members`` (from :func:`stale_effect_basis_members`) non-empty
    refuses ``effect_basis_stale``, carrying every one of them and no record,
    and the registry stores nothing; empty admits (``None``), and the
    registry then inserts the ``unknown`` record. A registry reads the basis
    only when its read found no record, and passes ``()`` otherwise.
    """
    if stored is None:
        if stale_members:
            return EffectBeginRefused(EFFECT_BASIS_STALE_REASON, stale_members=tuple(stale_members))
        return None
    if stored.state not in EFFECT_SETTLED_STATES:
        return EffectBeginRefused(EFFECT_OUTCOME_UNKNOWN_REASON, stored)
    if stored.payload_digest != payload_digest:
        return EffectBeginRefused(EFFECT_PAYLOAD_MISMATCH_REASON, stored)
    if stored.state == EFFECT_STATE_CONFIRMED:
        return EffectBeginRefused(EFFECT_ALREADY_CONFIRMED_REASON, stored)
    return EffectBeginRefused(EFFECT_KEY_REJECTED_REASON, stored)


def decide_effect_settle(
    stored: EffectRecord | None,
    *,
    settler: UUID,
    reconciler: UUID | None,
    settled_as: str,
    evidence_digest: str,
    settled_at: float,
) -> EffectSettled | EffectSettleRefused:
    """Decide a settle of a key from the record stored for it. Pure.

    ``settled_as`` must be ``confirmed`` or ``rejected``, and
    ``evidence_digest`` a lowercase SHA-256 hex digest for either
    (:class:`~ccs.core.exceptions.EffectInputInvalid` otherwise, before
    anything else is read), so a settle never produces any other state and
    never a settled record without its proof's digest. Then, in order:

    - no stored record: ``effect_not_found``, carrying no record;
    - the settle authority. While a ``reconciler`` is named, ``settler`` must
      be it, else ``effect_reconciler_only``: the owner is then refused like
      any other identity. With none named, ``settler`` must be the identity
      that began the key, else ``effect_not_owner``. Either comparison is
      constant-time on the UUIDs' bytes;
    - the stored record is not ``unknown``: ``effect_already_settled``,
      carrying the stored state, settler and evidence digest.

    Every refusal carries the stored record. Otherwise the answer is
    :class:`EffectSettled` with the record to write: the stored one moved to
    ``settled_as`` at ``settled_at``, settled by ``settler`` with
    ``evidence_digest``, and everything the begin recorded unchanged.
    """
    check_settled_as(settled_as)
    check_evidence_digest(evidence_digest)
    if stored is None:
        return EffectSettleRefused(EFFECT_NOT_FOUND_REASON)
    if reconciler is not None:
        if not hmac.compare_digest(reconciler.bytes, settler.bytes):
            return EffectSettleRefused(EFFECT_RECONCILER_ONLY_REASON, stored)
    elif not hmac.compare_digest(stored.owner.bytes, settler.bytes):
        return EffectSettleRefused(EFFECT_NOT_OWNER_REASON, stored)
    if stored.state != EFFECT_STATE_UNKNOWN:
        return EffectSettleRefused(EFFECT_ALREADY_SETTLED_REASON, stored)
    return EffectSettled(
        replace(
            stored,
            state=settled_as,
            settled_at=settled_at,
            settled_by=settler,
            evidence_digest=evidence_digest,
        )
    )


# ---------------------------------------------------------------------------
# Leased effect keys. A key begun with a lease is settled by whoever presents the
# holder's attempt id, and taken over once its lease has ended. These rules stand
# beside the two above, which decide every key begun without one.
# ---------------------------------------------------------------------------


def _reconciler_refuses(caller: UUID, reconciler: UUID | None) -> bool:
    return reconciler is not None and not hmac.compare_digest(reconciler.bytes, caller.bytes)


def refuse_plain_settle_of_leased(
    stored: EffectRecord, *, settler: UUID, reconciler: UUID | None
) -> EffectSettleRefused:
    """The answer to a settle without an attempt field on a leased key: always a
    refusal, whoever asks and whether or not the lease still runs. The caller
    does not know about leases, so it gets a reason it can read."""
    if _reconciler_refuses(settler, reconciler):
        return EffectSettleRefused(EFFECT_RECONCILER_ONLY_REASON, stored)
    if stored.state != EFFECT_STATE_UNKNOWN:
        return EffectSettleRefused(EFFECT_ALREADY_SETTLED_REASON, stored)
    return EffectSettleRefused(EFFECT_NOT_OWNER_REASON, stored)


def refuse_attempt_settle(
    stored: EffectRecord | None,
    holder: LeaseHolder | None,
    *,
    settler: UUID,
    reconciler: UUID | None,
    attempt_sha256: str | None,
    lease_left: Callable[[LeaseHolder], float],
) -> EffectSettleRefused | None:
    """Decide a settle that may carry an attempt id, on a leased key or with an
    id: ``None`` when it may be taken. ``lease_left`` is asked last, and only
    without an attempt id. In order:

    - no stored record: ``effect_not_found``;
    - a named ``reconciler`` that is not ``settler``: ``effect_reconciler_only``;
    - the stored record is not ``unknown``: ``effect_already_settled``;
    - the key was begun without a lease: ``effect_not_leased``;
    - an attempt id that is not the holder's: ``effect_attempt_replaced``;
    - no attempt id: ``effect_owner_live`` while the lease runs, else
      ``effect_takeover_required``.

    The holder settles also after its own lease ended, as long as nobody took
    the key over."""
    if stored is None:
        return EffectSettleRefused(EFFECT_NOT_FOUND_REASON)
    if _reconciler_refuses(settler, reconciler):
        return EffectSettleRefused(EFFECT_RECONCILER_ONLY_REASON, stored)
    if stored.state != EFFECT_STATE_UNKNOWN:
        return EffectSettleRefused(EFFECT_ALREADY_SETTLED_REASON, stored)
    if holder is None:
        return EffectSettleRefused(EFFECT_NOT_LEASED_REASON, stored)
    if attempt_sha256 is not None:
        held = holder.is_attempt(attempt_sha256)
        return None if held else EffectSettleRefused(EFFECT_ATTEMPT_REPLACED_REASON, stored)
    left = lease_left(holder)
    if left > 0:
        return EffectSettleRefused(EFFECT_OWNER_LIVE_REASON, stored, lease_remaining=left)
    return EffectSettleRefused(EFFECT_TAKEOVER_REQUIRED_REASON, stored)


def refuse_effect_takeover(
    stored: EffectRecord | None,
    holder: LeaseHolder | None,
    *,
    taker: UUID,
    reconciler: UUID | None,
    lease_left: Callable[[LeaseHolder], float],
) -> EffectTakeoverRefused | None:
    """Decide a takeover: ``None`` when it may be taken. In order: no record; a
    named ``reconciler`` that is not ``taker``; already settled; begun without a
    lease; the lease still runs. ``lease_left`` is asked last, so it may mark the
    key as being taken over when it answers that no time is left."""
    if stored is None:
        return EffectTakeoverRefused(EFFECT_NOT_FOUND_REASON)
    if _reconciler_refuses(taker, reconciler):
        return EffectTakeoverRefused(EFFECT_RECONCILER_ONLY_REASON, stored)
    if stored.state != EFFECT_STATE_UNKNOWN:
        return EffectTakeoverRefused(EFFECT_ALREADY_SETTLED_REASON, stored)
    if holder is None:
        return EffectTakeoverRefused(EFFECT_NOT_LEASED_REASON, stored)
    left = lease_left(holder)
    if left > 0:
        return EffectTakeoverRefused(EFFECT_OWNER_LIVE_REASON, stored, lease_remaining=left)
    return None


def refuse_effect_renew(
    stored: EffectRecord | None, holder: LeaseHolder | None, attempt_sha256: str
) -> EffectRenewRefused | None:
    """Decide a renewal from the key's row: ``None`` when the attempt holds the
    key. Pure. In order: no record; begun without a lease; already settled;
    another attempt holds it."""
    if stored is None:
        return EffectRenewRefused(EFFECT_NOT_FOUND_REASON)
    if holder is None:
        return EffectRenewRefused(EFFECT_NOT_LEASED_REASON)
    if stored.state != EFFECT_STATE_UNKNOWN:
        return EffectRenewRefused(EFFECT_ALREADY_SETTLED_REASON)
    if not holder.is_attempt(attempt_sha256):
        return EffectRenewRefused(EFFECT_ATTEMPT_REPLACED_REASON)
    return None


def renewed_from_memory(
    leases: EffectLeaseTable, key: str, attempt_sha256: str
) -> EffectLeaseRenewed | EffectRenewRefused | EffectLeaseNotConfirmed | None:
    """The renewal's answer from the lease table alone, or ``None`` when the
    table does not hold the key and its row has to answer."""
    answer = leases.renew(key, attempt_sha256)
    if isinstance(answer, Renewed):
        return EffectLeaseRenewed(answer.remaining)
    if isinstance(answer, Replaced):
        return EffectRenewRefused(EFFECT_ATTEMPT_REPLACED_REASON)
    return EffectLeaseNotConfirmed() if isinstance(answer, NotConfirmed) else None


def settled_effect_record(
    stored: EffectRecord, *, settler: UUID, settled_as: str, evidence_digest: str, settled_at: float
) -> EffectRecord:
    """``stored`` moved to ``settled_as``, everything the begin recorded
    unchanged."""
    return replace(
        stored,
        state=settled_as,
        settled_at=settled_at,
        settled_by=settler,
        evidence_digest=evidence_digest,
    )


@runtime_checkable
class RegistryBase(Protocol):
    """The registry contract the service layer (:class:`CoordinatorService`)
    depends on — the methods shared by both the in-memory and SQLite-backed
    registries.

    Extracted as a pure refactor (no behavior change): it names the
    previously-implicit duck-type both registries already satisfied. The
    in-memory :class:`~ccs.coordinator.registry.ArtifactRegistry` is the
    canonical shape; the durable
    :class:`~ccs.coordinator.sqlite_registry.SqliteArtifactRegistry` mirrors it.

    Note on :meth:`get_content`: the in-memory registry returns ``Optional[str]``
    while the SQLite registry returns ``Optional[bytes]`` (it returns ``b""`` for
    known artifacts). The honest union return type is therefore
    ``str | bytes | None``.
    """

    def abort_guard(
        self, abort: "Event | None" = None, *, deadline: float | None = None
    ) -> AbstractContextManager[None]:
        """Hold the registry lock across the caller's whole sequence, failing
        closed with ``WatchdogAbandoned`` when ``abort`` is already set once the
        lock is won (A6). ``deadline`` (keyword-only, #238) is a
        :func:`time.monotonic` instant that bounds the wait: past it the guard
        raises ``RegistryLockTimeout``, having run nothing, instead of waiting
        on. A free or already-held lock is taken at once; ``None`` waits as long
        as the lock is held.

        Once the abort check passes, and before yielding, an implementation
        must call :func:`note_guard_won` with ``abort``: the watchdog logs a
        late body as CRITICAL only when its token won this guard (#338), so a
        guard that skips the call reports every late mutation at WARNING."""
        ...

    def adjust_checkpoint_pin_refcount(self, checkpoint_id: str, delta: int) -> int:
        """Atomically add ``delta`` to a checkpoint's pin refcount and return the
        new value. Raises ``KeyError`` for an unknown checkpoint and
        ``ValueError`` if the result would go negative (a release without a
        matching pin is a bookkeeping bug, fail-closed)."""
        ...

    def all_session_meta(self) -> "dict[str, tuple[UUID, int]]":
        """Every session with an owner, as ``{name: (owner, created_at_tick)}``,
        for the session sweep. The name is the session's token, which
        ``release_session`` accepts. A backend that keeps no tokens names a
        session it did not capture by a handle that ``release_session`` also
        accepts and that no read takes in place of the token."""
        ...

    def artifact_ids(self) -> list[UUID]:
        ...

    def basis_rows(
        self, registrations: "Iterable[str | UUID]", names: "Iterable[str]"
    ) -> list[BasisRow]:
        """Return a :class:`BasisRow` for every row whose registration or exact
        name is asked, each row once, and nothing for one no row carries.

        Lookup only, and read-only: it mints no row, grants nothing, captures
        no read_generation and counts nothing. One statement on SQLite (no
        ``BEGIN``) or one lock hold in memory, so every row is read at one
        instant. A registration is the row's UUID in canonical dashed form: on
        SQLite the row id, in memory a token minted on every
        ``register_artifact``, so it changes whenever a path is registered
        again. Raises ``ValueError`` for a registration that is not a UUID or a
        request past :data:`BASIS_MAX_BOUND_IDS`."""
        ...

    def bind_caller_principal(
        self, identity: UUID, principal: str, mint_nonce: str
    ) -> tuple[str, str]:
        """First-claim-wins bind of a caller principal to ``identity``: insert
        ``(principal, mint_nonce)`` only if ``identity`` has no binding yet, and
        return the BOUND pair either way — the caller's own on a first claim,
        the earlier claimant's otherwise. Never rebinds. One atomic step, so two
        concurrent first claims bind ONE principal. Deliberately its own store,
        never the session-meta one: the session sweep, the session cap and
        session release must not see it (a principal outlives both a grant and a
        snapshot session)."""
        ...

    def capture_version_vector(
        self,
        read_set: "Iterable[UUID]",
        session_token: str,
        *,
        owner: "UUID | None" = None,
        created_at_tick: int | None = None,
    ) -> CaptureResult:
        ...

    def clear_agent_transient(self, artifact_id: UUID, agent_id: UUID) -> None:
        ...

    def commit_cas(
        self,
        artifact_id: UUID,
        agent_id: UUID,
        *,
        expected_version: int,
        content_hash: str,
        size_tokens: int | None = None,
        content: bytes | str | None = None,
        tick: int = 0,
        trigger: str = "commit_cas",
    ) -> CasResult:
        ...

    def commit_cas_if_basis(
        self,
        basis: "Mapping[UUID, int]",
        artifact_id: UUID,
        agent_id: UUID,
        *,
        expected_version: int,
        content_hash: str,
        size_tokens: int | None = None,
        content: bytes | str | None = None,
        tick: int = 0,
        trigger: str = "commit_cas",
    ) -> BasisCasResult:
        """:meth:`commit_cas` on ``artifact_id``, only while every id in
        ``basis`` (id -> expected version) is still at its expected version.

        The target's ``expected_version`` is compared with the basis whether or
        not the target is listed. The compare runs first, inside the same
        serialized step as the compare-and-swap: on SQLite inside the target's
        ``BEGIN IMMEDIATE``, so a writer on a second store handle cannot land
        between them; in memory under the same hold of the registry lock. Any
        moved or vanished id returns :class:`BasisMoved` naming every one, and
        nothing is written, counted or reported to the conflict callbacks.
        Otherwise the result is exactly ``commit_cas``'s; no other basis id is
        rewritten.

        Raises ``ValueError`` when the basis lists the target at another
        version, or for a request past :data:`BASIS_MAX_BOUND_IDS`."""
        ...

    def commit_all(
        self,
        agent_id: UUID,
        writes: Mapping[UUID, CommitAllEntry],
        *,
        tick: int = 0,
        trigger: str = "commit_all",
    ) -> MultiCasResult:
        """Atomic multi-artifact publish (SB-18 / commit_all): commit ``writes``
        all-or-nothing — every member advances to its next version or none do and
        the batch is HELD. A genuinely new atomic multi-row op, never a loop of
        :meth:`commit_cas`. Implemented on BOTH backends with identical outcomes
        (parity). A member whose entry says ``must_be_new`` is refused as a
        ``version_mismatch`` once its row has recorded content, decided in the
        same step as its version."""
        ...

    def create_checkpoint(
        self,
        checkpoint: CheckpointRecord,
        members: Sequence[CheckpointMember],
    ) -> None:
        """Persist a checkpoint manifest — the header row (owner metadata
        INCLUDED, same transaction) plus every member row — atomically: all rows
        land or none do. Raises ``ValueError`` on an absent owner (fail-closed:
        an ownerless manifest is never persisted), on a duplicate
        ``checkpoint_id``, on duplicate member paths within the manifest, and on
        a header that arrives already ``registered_by`` someone (a registration
        claim is only ever made through :meth:`claim_checkpoint_registration`)."""
        ...

    def claim_checkpoint_registration(
        self, checkpoint_id: str, controller: UUID
    ) -> tuple[UUID, bool]:
        """Claim the restore registration of ``checkpoint_id`` for
        ``controller``, first claim wins (#191).

        One atomic compare-and-set: when the header's ``registered_by`` is
        unset it becomes ``controller``; when it is set it is left alone.
        Returns ``(holder, newly_claimed)``: the ``registered_by`` that holds
        AFTER the call, and whether THIS call set it. Both come from inside
        the atomic step, so the caller tells "I just claimed it", "I already
        held it" and "another controller does" without a second read that
        could race. Raises ``KeyError`` for an unknown checkpoint."""
        ...

    def evict_transfer_records(
        self, *, max_age_sec: float, now_unix: float | None = None
    ) -> int:
        """Delete every transfer record that is NOT live and older than
        ``max_age_sec``, and return how many went. Liveness is the read's
        (:func:`transfer_record_live`), so a live record is never evicted
        whatever its age. The age runs from the record's
        ``updated_at`` -- on sqlite from the later of that and the artifact's
        own last update, so a version-move ending survives until the giver's
        next touch can report it. ``now_unix`` defaults to the wall clock."""
        ...

    @property
    def coordinator_epoch(self) -> str:
        """What the coordinator's answers are stamped with. On the in-memory and
        SQLite registries it is a random label of the store, and on one that
        offers :class:`CoordinatorEpochStore` the store's number in decimal, as
        that registry last read it. A ``@property`` on each of them, answered
        without I/O; read by :class:`CoordinatorService` on the read-fence
        and session paths (``read_at_version`` / ``begin_session`` /
        ``session_read`` / ``session_commit``). Declared here so a backend typed
        against ``RegistryBase`` cannot omit it and pass ``isinstance`` yet fail
        at the first fence read."""
        ...

    def forget_agent(self, agent_id: UUID) -> int:
        """Remove the records of an identity that has ended (#525) and return
        how many of its per-file state rows went: its per-file states with
        everything recorded on them, its heartbeat and, on a registry that
        queues them, its preemption notices, all in one hold (sqlite: one
        ``BEGIN IMMEDIATE``). Other identities' records are untouched, a
        notice naming this identity as the preempter included, and a second
        call removes nothing and returns 0.

        A row that records a sweep reclaim stays, with that record, so
        ``/status`` can still report the reclaim; it is left INVALID, because
        an identity that has ended reads nothing and must stop counting as a
        reader of that file.

        A registry that records content from a read keeps one more, INVALID
        too: on an artifact at version 1 with no content recorded, the last row
        whose ``read_generation`` is still the owner generation. It can be all
        that shows an edit was open there, which is what
        :meth:`SqliteExtended.record_first_content` refuses on.

        Refused with :func:`forget_refusal`'s
        :class:`~ccs.core.exceptions.ForgetRefused` (a ``ValueError``),
        deleting nothing, while the identity holds any EXCLUSIVE or MODIFIED
        row: that grant is what its peers are refused on and what the sweep
        reclaims. The coordinator logs and passes over that refusal alone, so
        any other error raised here reads as a fault.

        Only for an identity that can never act again. A deleted row reads as
        never seen: a peer's write no longer invalidates the identity, and the
        fence admits its commit on the version alone, as it admits any
        committer with no recorded read generation."""
        ...

    def get_agent_state(self, artifact_id: UUID, agent_id: UUID) -> MESIState | None:
        ...

    def get_agent_transient(self, artifact_id: UUID, agent_id: UUID) -> TransientState | None:
        ...

    def get_artifact(self, artifact_id: UUID) -> Optional[Artifact]:
        ...

    def get_caller_principal(self, identity: UUID) -> str | None:
        """Return the caller principal bound to ``identity``, or ``None`` when
        the identity is unclaimed. The durable tier the service's validator
        falls back to when its in-process cache misses."""
        ...

    def get_checkpoint(self, checkpoint_id: str) -> CheckpointRecord | None:
        ...

    def get_checkpoint_members(self, checkpoint_id: str) -> list[CheckpointMember]:
        """Return the manifest's member rows ordered by ``member_path`` (empty
        list for an unknown checkpoint — the header getter tells known from
        unknown)."""
        ...

    def get_content(self, artifact_id: UUID) -> str | bytes | None:
        ...

    def get_content_at_version(self, artifact_id: UUID, version: int) -> str | bytes | None:
        ...

    def get_last_reclamation(
        self, agent_id: UUID, artifact_id: UUID
    ) -> ReclamationSlot | None:
        ...

    def get_owner_generation(self, artifact_id: UUID) -> int:
        ...

    def get_read_generation(self, artifact_id: UUID, agent_id: UUID) -> int | None:
        ...

    def get_session_cut(self, session_token: str) -> dict[UUID, int] | None:
        ...

    def get_session_meta(self, session_token: str) -> "tuple[UUID, int] | None":
        ...

    def get_state_map(self, artifact_id: UUID) -> dict[UUID, MESIState]:
        ...

    def get_transfer_record(
        self, artifact_id: UUID
    ) -> "tuple[TransferRecord, bool] | None":
        """Return the artifact's transfer record together with whether it is
        live, or None when the path has no record. Both halves come from ONE
        read under the registry lock (sqlite: one SELECT joining the
        artifact's version), so a concurrent version move cannot tear them:
        this is the one place the service reads liveness from. A
        plain read, so it serves a read-only open too."""
        ...

    def get_transient_map(self, artifact_id: UUID) -> dict[UUID, TransientState]:
        ...

    def get_transient_tick(self, artifact_id: UUID, agent_id: UUID) -> int | None:
        ...

    def get_artifact_and_generation(
        self, artifact_id: UUID
    ) -> "tuple[Artifact, int] | None":
        """Return ``(artifact, owner_generation)`` from ONE snapshot, or None if
        the artifact is absent. The pair MUST have coexisted at a single
        instant: a backend serving it as two independent reads lets a concurrent
        sweep reclamation (which bumps the generation WITHOUT a version move)
        tear the pair, silently reopening the reclaim-zombie EFFECT hole
        downstream (see ``adapters.effect_gate``). Any caller needing a
        version and its ownership epoch together must use this, never two
        separate accessors.
        """
        ...

    def get_version_record(
        self, artifact_id: UUID, version: int
    ) -> tuple[str | bytes, float] | None:
        ...

    def granted_at_tick(self, agent_id: UUID, artifact_id: UUID) -> int | None:
        ...

    def has_artifact(self, artifact_id: UUID) -> bool:
        ...

    def last_heartbeat_tick(self, agent_id: UUID) -> int | None:
        ...

    def last_observed_version_for(self, artifact_id: UUID, agent_id: UUID) -> int | None:
        """Return the artifact version whose bytes this agent last observed
        (SB-10: recorded atomically with every non-INVALID grant/commit upsert),
        or None when the pair was never observed. Absence semantics are part of
        the contract: never a 0-sentinel, and a transition to INVALID preserves
        the prior recorded value — this is the durable comparand the
        post-compaction stale flag is computed from."""
        ...

    def list_checkpoints(self) -> list[CheckpointRecord]:
        """Return every checkpoint header, ordered by ``(created_at,
        checkpoint_id)`` (deterministic for the CLI ``list`` verb)."""
        ...

    def record_heartbeat(self, agent_id: UUID, now_tick: int) -> None:
        ...

    def record_last_reclamation(
        self, agent_id: UUID, artifact_id: UUID, trigger: str, tick: int
    ) -> None:
        ...

    def register_artifact(self, artifact: Artifact, content: str) -> None:
        ...

    def release_session(self, session_token: str) -> None:
        ...

    def remove_artifact(self, artifact_id: UUID) -> None:
        ...

    def retention_meta(self) -> tuple[bool, RetentionPolicy | None]:
        ...

    def session_count(self) -> int:
        ...

    def set_agent_state(
        self,
        artifact_id: UUID,
        agent_id: UUID,
        state: MESIState,
        *,
        trigger: str = "unknown",
        tick: int = 0,
        content_hash: str | None = None,
        observed: bool = True,
    ) -> None:
        """Set one agent's MESI state on one artifact.

        ``observed`` says whether this transition certifies that the agent now
        holds the artifact's CURRENT bytes. Default ``True``: a non-INVALID
        target records the current version as its ``last_observed_version``.
        ``False`` is a grant that certifies no read -- the Claude Code
        pre-bash / pre-grep re-grant issued alongside a DENIED command, which
        never ran -- and leaves the recorded value exactly as a transition to
        INVALID does: the prior value kept, a never-observed pair still None.
        It never affects the state written, the grant tick, the epoch or the
        read-generation capture.

        Leaving M/E under an :data:`EPOCH_BUMP_TRIGGERS` trigger moves the
        artifact's ``owner_generation`` in the same write, whatever the target
        state: INVALID, or SHARED when a holder gives back its own write grant
        and keeps a read.

        An M/E -> INVALID transition under a :data:`SWEEP_RECLAIM_TRIGGERS`
        trigger also records the pair's reclaim slot, ``(trigger, tick)``, in
        the SAME write as the state and the epoch bump (sqlite: the same
        ``BEGIN IMMEDIATE``; in memory: the same lock hold, before the
        state-log emit), so the slot lands exactly when the transition does.
        The sweep makes no second write: a reclaimed pair is never left
        INVALID without the slot that tells it from a release.
        """
        ...

    def set_agent_transient(
        self,
        artifact_id: UUID,
        agent_id: UUID,
        transient_state: TransientState,
        *,
        entered_tick: int,
    ) -> None:
        ...

    def set_checkpoint_member_pin(
        self,
        checkpoint_id: str,
        member_path: str,
        *,
        pin_state: str,
        restore_tier: str | None = None,
    ) -> None:
        """Update a member's pin state; ``restore_tier`` (when given) rewrites
        the member's restore tier in the same step — the Unit-6 loud tier
        downgrade (``restorable`` -> ``restorable-unpinned`` on a failed pin
        leg). ``restore_tier=None`` leaves the tier untouched. Raises
        ``KeyError`` for an unknown (checkpoint, member) pair."""
        ...

    def set_checkpoint_member_restore(
        self,
        checkpoint_id: str,
        member_path: str,
        *,
        restore_outcome: str | None,
        deleted_at_restore: float | None = None,
    ) -> None:
        """Record a member's restore progress: BOTH columns are written to the
        given values (a full member-restore-state write — a new restore run's
        first write for a member resets any prior run's delete record). Raises
        ``KeyError`` for an unknown (checkpoint, member) pair."""
        ...

    def set_checkpoint_restore_status(
        self, checkpoint_id: str, status: str, *, updated_at: float
    ) -> None:
        """Update the checkpoint-level restore status + its ``updated_at``
        stamp. Raises ``KeyError`` for an unknown checkpoint."""
        ...

    def set_artifact_and_content(
        self,
        artifact_id: UUID,
        artifact: Artifact,
        content: str,
        *,
        last_writer: Optional[UUID] = None,
        fence_agent_id: Optional[UUID] = None,
    ) -> None:
        ...

    def set_transfer_status(
        self,
        artifact_id: UUID,
        status: str,
        *,
        counterparty: UUID | None = None,
        now_unix: float | None = None,
    ) -> None:
        """Write a record's label: ``status``, ``counterparty`` (None clears
        it) and ``updated_at``, all three. Unconditional -- it never checks
        liveness, because a win's label is written after the version already
        moved; the service decides from the record it read under the same
        hold. Raises ``ValueError`` for a status outside
        :data:`TRANSFER_STORED_STATUSES` (``superseded`` included) and
        ``KeyError`` when the path has no record; either way nothing is
        written."""
        ...

    def transfer_grants(
        self,
        request: TransferRequest,
        *,
        tick: int = 0,
        now_unix: float | None = None,
    ) -> list[TransferGrantOutcome]:
        """The composite transfer: decide every path of ``request`` with
        :func:`decide_transfer_grant`, then apply the admitted subset -- the
        record upsert, and for a plain handoff the presented composite's
        INVALID move under ``HANDOFF_TRIGGER`` (moving ``owner_generation``
        when it leaves EXCLUSIVE or MODIFIED) with one state-log entry per
        path -- all inside ONE lock hold and ONE transaction. A refused path is
        left untouched while the admitted ones commit; any raise mid-apply
        rolls every path back. Returns one outcome per path, in request
        order. The registry never derives an identity: the giver and the
        successor arrive session-level, the holders as presented."""
        ...

    def valid_holders(self, artifact_id: UUID) -> list[UUID]:
        ...


@runtime_checkable
class ForeignWriteDetection(Protocol):
    """The detection instrument's own surface, deliberately NOT part of
    :class:`SqliteExtended`.

    ``SqliteExtended`` is ``runtime_checkable`` and ``CoordinatorService`` uses
    an ``isinstance`` against it to choose between the durable
    ``resolve_or_register`` and a slower lock-guarded mint. A structural check
    passes only when EVERY member is present, so folding instrumentation into
    that protocol would silently demote a backend that implements the whole
    coordination surface but not this one — a behaviour change no author of
    such a backend could see coming.

    The separation also matches how :mod:`ccs.coordinator.backend_contract`
    classifies these members: observability exhaust the atomic write boundary
    never reads. A backend may implement this surface independently, and a
    backend that does not is simply un-instrumented.
    """

    def artifacts_with_detection_edge(self) -> set[UUID]:
        ...

    def clear_detection_edges(self, artifact_ids: list[UUID]) -> None:
        ...

    def close_detection_run(self) -> None:
        ...

    def detection_runs(self) -> list[DetectionRun]:
        ...

    def detection_uncoverable(self) -> list[UncoverableRun]:
        ...

    def foreign_write_totals(self) -> dict[UUID, dict[str, int]]:
        ...

    def record_detection_uncoverable(self, reason: str, now_unix: float) -> None:
        ...

    def record_detection_tick(self, now_unix: float, *, covered_count: int = 0) -> None:
        ...

    def record_foreign_write(
        self, artifact_id: UUID, outcome: str, disk_hash: str
    ) -> bool:
        ...


@runtime_checkable
class EffectRecordStore(Protocol):
    """The effect-outcome record's own surface, deliberately NOT part of
    :class:`RegistryBase` or :class:`SqliteExtended`.

    Both of those are ``runtime_checkable`` and ``isinstance``-checked, and a
    structural check passes only when EVERY member is present. Folding these
    verbs in would stop every backend that implements the coordination surface
    but keeps no effect records from satisfying them, the reason
    :class:`ForeignWriteDetection` stands apart too. A backend may implement
    this surface independently. The service answers an effect verb on a
    registry without it with
    :class:`~ccs.core.exceptions.EffectRecordUnsupported`, and never keeps a
    record in its own process instead: a record lost with that process would
    admit the same key again.

    A record names one external effect (a payment, a deploy, a message) under
    a caller-owned key. Its states describe that effect, which lives outside
    the library: the registry stores what the caller reports and never
    verifies it. No other registry member writes the record of a key begun
    without a lease, except that :meth:`EffectLeaseStore.effect_settle_attempt`
    settles it as :meth:`effect_settle` does. Only those two produce ``confirmed``
    or ``rejected``, for any key. No hold or transaction spans the effect itself:
    a begin commits before the effect runs, and a settle is fenced after it.

    The key, the payload digest, the settled state and the evidence digest
    are strings side by side, so every argument after ``key`` is
    keyword-only: a positional swap would store one as another.

    Every record stores the SHA-256 of its key beside the key. No record holds
    raw settle evidence: a settle carries only the digest the caller computed
    over its own proof.
    """

    def effect_begin(
        self,
        key: str,
        *,
        payload_digest: str,
        basis_members: Sequence[EffectBasisMember],
        owner: UUID,
        begun_at: float,
    ) -> EffectBeginAdmitted | EffectBeginRefused:
        """Record the intent to run the effect named by ``key``, before it runs.

        Inserts an ``unknown`` record holding ``payload_digest`` (the payload
        itself is never stored), ``basis_members`` in order, ``owner`` (the
        caller principal's identity) and ``begun_at`` (wall-clock epoch
        seconds), only when ``key`` has no record. One atomic step (sqlite:
        one ``BEGIN IMMEDIATE``; in memory: one lock hold), so of two begins
        racing on a key exactly one is admitted, and committed before it
        answers. A recorded key is refused as :func:`decide_effect_begin`
        decides, writing nothing and reading no basis row, whatever the
        basis. On a key with no record, the same atomic step first re-checks
        the basis: the rows :func:`effect_basis_lookup` names and their owner
        generations are read inside it, and any member
        :func:`stale_effect_basis_members` finds stale refuses
        ``effect_basis_stale``, carrying every stale member and no record,
        and nothing is stored.

        Branch on the outcome's type, never on ``record.state``: an admission
        and an ``effect_outcome_unknown`` refusal carry records that look
        alike. :attr:`EffectBeginAdmitted.durable` says whether the record
        survives a process restart."""
        ...

    def effect_settle(
        self,
        key: str,
        *,
        settler: UUID,
        settled_as: str,
        evidence_digest: str,
        settled_at: float,
        reconciler: UUID | None = None,
    ) -> EffectSettled | EffectSettleRefused:
        """Record the outcome reconciled for ``key``, after the effect: move
        its ``unknown`` record to ``settled_as`` (``confirmed`` or
        ``rejected``) at ``settled_at``, storing ``settler`` and
        ``evidence_digest`` (the lowercase SHA-256 hex digest the settler
        computed over its own proof; required for either outcome).

        ``reconciler`` is the identity the coordinator names as the one
        settler of every key, passed on each call, or ``None`` when it names
        none: then only the key's owner settles it. A key begun with a lease is
        refused here, whoever asks. Decided by
        :func:`decide_effect_settle` from the record read in the same atomic
        step that writes it, and the write is fenced on the record still
        being ``unknown``, so two settles never both land and a settled
        record never changes again. A refusal writes nothing."""
        ...

    def get_effect_record(self, key: str) -> EffectRecord | None:
        """Return the record for ``key``, or ``None`` for a key never begun
        (``not_attempted`` is never stored). A plain read. A key outside the
        effect key bound raises :class:`~ccs.core.exceptions.EffectInputInvalid`,
        which never repeats the key."""
        ...


@runtime_checkable
class EffectLeaseStore(Protocol):
    """Leases on effect keys: the surface of a store that can say whether the
    caller that began a key may still be running. Apart from
    :class:`EffectRecordStore`, so a store can keep effect records and no leases.

    A key is leased or not for life, by the begin that recorded it. The holder of
    a leased key renews its lease while its effect runs, and settles the key by
    its attempt id. Once a lease has ended, another caller takes the key over:
    it then holds the key, and the former holder can no longer renew or settle
    it. A takeover never runs the effect again.

    The store keeps who holds a key on the key's own record. When each lease ends
    it keeps in memory, by its own clock, so after a restart every leased key that
    is not settled has one full lease again, from :meth:`serve_effect_leases`. A
    renewal writes nothing.

    While :attr:`offers_effect_leases` is ``False`` nothing is stored. Every verb
    but the last raises :class:`~ccs.core.exceptions.EffectLeaseUnsupported`, with
    two exceptions: a store opened read-only refuses as it refuses every write,
    and a renewal answers :class:`~ccs.core.types.EffectLeaseNotConfirmed` on a
    store that was closed, and in a forked child of the process that opened it. A
    store that can be written but cannot lease still settles a key begun without a
    lease, with :meth:`EffectRecordStore.effect_settle`."""

    @property
    def offers_effect_leases(self) -> bool:
        """Whether this store can lease a key: decided when it was opened, and
        ``False`` once it is closed, and in a forked child of the process that
        opened it."""
        ...

    def effect_begin_leased(
        self,
        key: str,
        *,
        payload_digest: str,
        basis_members: Sequence[EffectBasisMember],
        owner: UUID,
        begun_at: float,
        lease_seconds: float,
    ) -> EffectBeginAdmitted | EffectBeginRefused:
        """:meth:`EffectRecordStore.effect_begin`, with a lease of
        ``lease_seconds`` on the key it admits. The record and its holder are
        stored in one atomic step, and :attr:`EffectBeginAdmitted.attempt` carries
        the caller's hold. A refusal is the one the plain begin answers, and
        leases nothing."""
        ...

    def effect_settle_attempt(
        self,
        key: str,
        *,
        settler: UUID,
        attempt_id: str | None,
        settled_as: str,
        evidence_digest: str,
        settled_at: float,
        reconciler: UUID | None = None,
    ) -> EffectSettled | EffectSettleRefused:
        """:meth:`EffectRecordStore.effect_settle` for a caller that knows about
        leases. A leased key is settled by whoever presents the holder's
        ``attempt_id``, under any identity. A key begun without a lease is settled
        as the plain verb settles it, and only without an ``attempt_id``. See
        :func:`refuse_attempt_settle` for the refusals."""
        ...

    def effect_takeover(
        self, key: str, *, taker: UUID, reconciler: UUID | None = None
    ) -> EffectTakenOver | EffectTakeoverRefused | EffectLeaseNotConfirmed:
        """Make ``taker`` the holder of a leased key whose lease has ended, with a
        lease of the same length. While a ``reconciler`` is named, only it takes a
        key over. The former holder's attempt id stops working in the same atomic
        step. See :func:`refuse_effect_takeover` for the refusals."""
        ...

    def effect_renew(
        self, key: str, *, attempt_id: str
    ) -> EffectLeaseRenewed | EffectRenewRefused | EffectLeaseNotConfirmed:
        """Give the holder a full lease from now. Writes nothing to the store, and
        for a key whose lease this process holds it waits for no other verb. See
        :func:`refuse_effect_renew` for the refusals."""
        ...

    def serve_effect_leases(self) -> None:
        """Give every leased key that is not settled a full lease from now. A
        server calls it once callers can reach it; a store used without a server
        calls it itself at the first verb of this surface. Calling it again gives
        a full lease again. Does nothing on a store that offers no leases."""
        ...


@dataclass(frozen=True)
class LivenessThresholds:
    """How long each kind of grant may go on before a sweep ends it: a
    transient state since it was entered, a MODIFIED or EXCLUSIVE grant since
    its holder's last heartbeat, and the same grant since it was taken. In the
    unit of the registry's own stamps, seconds on every shipped one. Carried as
    given and checked where they are used, so an unusable grant threshold does
    not stop a caller-tick registry's transient pass, which runs first."""

    transient_timeout: float
    heartbeat_timeout: float
    max_hold: float


def is_store_threshold(value: object) -> bool:
    """Whether a store that sweeps itself takes ``value`` as a threshold: a
    finite number of at least one second, and not a bool."""
    return isinstance(value, (int, float)) and not isinstance(value, bool) and 1 <= value < math.inf


@runtime_checkable
class LivenessSweepStore(Protocol):
    """The sweep of a backend whose store keeps the time, deliberately NOT
    part of :class:`RegistryBase` or :class:`SqliteExtended`, for the reason
    :class:`EffectRecordStore` gives.

    A backend that declares
    :attr:`~ccs.coordinator.backend_contract.LivenessSource.BACKEND_SOURCED`
    liveness stamps heartbeats and grants with its own clock, so a caller
    cannot judge them by a tick of its own: the store decides each reclaim, in
    one atomic step with the epoch bump. The service looks each method up on
    the instance rather than by ``isinstance``, so a proxy that delegates
    attributes keeps working on every Python version.
    """

    def sweep_candidates(self, thresholds: LivenessThresholds) -> list[tuple[UUID, UUID]]:
        """The ``(artifact_id, agent_id)`` pairs a sweep would act on now."""
        ...

    def sweep_pair(self, artifact_id: UUID, agent_id: UUID, thresholds: LivenessThresholds) -> str | None:
        """Judge one pair again by the store's clock and, when it is due, move
        it to INVALID, bumping the epoch in the same atomic step. A pair in a
        transient state is judged by the transient timeout alone; otherwise a
        MODIFIED or EXCLUSIVE pair by its heartbeat, a missing one being stale,
        then by how long it has held. Returns the trigger it moved the pair
        under, :data:`SWEEP_NO_GRANT_TIME`, or ``None`` when it left the pair,
        an artifact removed meanwhile included."""
        ...

    def store_clock(self) -> int:
        """The store's clock now, in the unit of its stamps."""
        ...


@runtime_checkable
class WriteAcquireStore(Protocol):
    """A write grant decided by the store in one step, deliberately NOT part
    of :class:`RegistryBase` or :class:`SqliteExtended`, for the reason
    :class:`EffectRecordStore` gives.

    On the in-memory and SQLite registries the coordinator checks who may
    write and then grants, in several calls under the registry's lock, which
    every writer of theirs waits for. A store other processes write to has no
    such lock, so another write or a handoff could land between the check and
    the grant. A registry whose store does both in one call names
    ``acquire_write`` in its ``one_step_operations``, and the service then
    makes that call (:mod:`~ccs.coordinator.store_steps`). It acts on one
    artifact, so only a registry that keeps names exact may offer it: with a
    fold index one file can have several.
    """

    def acquire_write(self, request: WriteRequest) -> WriteGrant:
        """Decide and apply one write grant, in one atomic step and in this
        order: the giver of a live handoff is refused with ``GiverFenced``;
        with ``if_unheld``, an artifact another agent holds for writing is
        refused with ``OtherHolder`` naming that agent; every other agent's
        copy goes INVALID, marked as :data:`INVALIDATION_MARKS` says; the
        agent goes EXCLUSIVE; and a handoff that was live is labelled
        completed when its successor writes, overtaken when anyone else does.
        A refusal changes no state, mark or label. A missing artifact raises
        ``KeyError``."""
        ...


@runtime_checkable
class HeldCommitStore(Protocol):
    """A commit under a write grant decided and applied by the store in one
    step. A separate capability for :class:`WriteAcquireStore`'s reason, and
    offered the same way: a registry names ``commit_held`` in its
    ``one_step_operations``.

    On the in-memory and SQLite registries the coordinator writes the new
    version and then ends the readers and marks the writer in later calls,
    under the registry's lock. On a store other processes write to, another
    agent could take the file or read the new version in between, and a call
    that failed would leave the rest undone. The request carries the content's
    hash and not the content, so a registry that keeps the bodies does not
    offer it. It acts on one artifact, so it may be offered whatever names the
    registry folds.
    """

    def commit_held(self, request: HeldCommitRequest) -> tuple[tuple[UUID, MESIState], ...]:
        """Decide and apply one commit under a write grant, in one atomic step
        and in this order: the giver of a live handoff is refused with
        ``GiverFenced``; an agent that does not hold the artifact for writing
        with ``CommitNotAllowed``; one whose claim is behind the owner
        generation with ``StaleReadGeneration``; and an artifact at another
        version than ``expected_version`` with ``CasRetryable``, cause
        ``commit_version_moved``, the grant untouched. Then the next version is
        written, every other agent's copy goes INVALID, marked as
        :data:`INVALIDATION_MARKS` says, and the agent goes MODIFIED, having
        observed the version it wrote. Returns each agent it ended with the
        state that copy had. A refusal changes no version, state or mark. A
        missing artifact raises ``KeyError``.

        A registry that declares ``compares_coordinator_epoch`` also takes the
        keyword ``epoch_claim``, and compares it after the version: it refuses
        with ``EpochRefused``, or with ``CasUnissuable`` for a number it never
        gave out."""
        ...


@runtime_checkable
class CoordinatorEpochStore(Protocol):
    """The coordinator epoch of a backend whose store keeps it as a number
    that only rises, deliberately NOT part of :class:`RegistryBase` or
    :class:`SqliteExtended`, for the reason :class:`EffectRecordStore` gives:
    the in-memory and SQLite registries offer none of the methods, and label
    each store with a random value that nothing advances.

    Every method answers the number in decimal, the form
    :attr:`RegistryBase.coordinator_epoch` has, and two answers compare as
    integers. Look each one up on the instance rather than by ``isinstance``,
    as with :class:`LivenessSweepStore`.
    """

    def current_epoch(self) -> str:
        """The number as the store last committed it, read now."""
        ...

    def get_artifact_generation_and_epoch(self, artifact_id: UUID) -> tuple[Artifact, int, str] | None:
        """What ``get_artifact_and_generation`` answers, with the number as
        third: of the same moment as the row or before it, never after. So a
        view that carries it is never marked with a number that came later."""
        ...

    def advance_epoch(self, reason: str) -> str:
        """Raise the number and record ``reason`` with it, in one atomic step
        of the store, and return the new one. It ends nothing by itself: no
        grant, session or record moves."""
        ...


@runtime_checkable
class SqliteExtended(RegistryBase, Protocol):
    """The extended registry surface ``coordinator_server.py`` depends on —
    :class:`RegistryBase` plus the methods that only the SQLite-backed
    registry (:class:`~ccs.coordinator.sqlite_registry.SqliteArtifactRegistry`)
    provides today.

    These cover the durable-store-only concerns: connection ``close``, durable
    name/prefix lookups, the preemption-notice surface (record/peek/pop/evict),
    ``resolve_or_register`` first-observation seeding, the ``status_snapshot``
    batch, and ``fold_bucket_peers``, the other rows of a file's fold bucket
    that the write path treats as the same file.
    """

    def artifact_names_under_prefix(self, prefix: str) -> list[str]:
        ...

    def artifacts_held_by_agent(
        self, agent_id: UUID, states: Iterable[MESIState]
    ) -> list[UUID]:
        ...

    def close(self) -> None:
        ...

    def evict_stale_notices(
        self, *, max_age_sec: float, now_unix: Optional[float] = None
    ) -> int:
        ...

    def fold_bucket_peers(self, artifact_id: UUID) -> list[UUID]:
        ...

    def get_artifact_updated_at(self, artifact_id: UUID) -> Optional[float]:
        ...

    def last_writer_for(self, artifact_id: UUID) -> Optional[UUID]:
        ...

    def lookup_artifact_id_by_name(
        self,
        parent_rel_path: str,
        *,
        key: str | None = None,
        disk_spelling: str | None = None,
        name_kind: NameKind = "file",
    ) -> UUID | None:
        ...

    def peek_preemption_notice(
        self, agent_id: UUID, artifact_id: UUID
    ) -> Optional[tuple[UUID, float]]:
        ...

    def pop_pending_notices(
        self, agent_id: UUID, *, consume_limit: int | None = None
    ) -> list[tuple[UUID, UUID, float]]:
        ...

    def pop_preemption_notice(
        self, agent_id: UUID, artifact_id: UUID
    ) -> Optional[tuple[UUID, float]]:
        ...

    def record_preemption_notice(
        self,
        *,
        victim_agent_id: UUID,
        artifact_id: UUID,
        preempter_agent_id: UUID,
        preempted_at_unix_ts: float,
    ) -> None:
        ...

    def resolve_or_register(
        self,
        parent_rel_path: str,
        content_hash: str,
        *,
        initial_owner: Optional[UUID] = None,
        key: str | None = None,
        disk_spelling: str | None = None,
        name_kind: NameKind = "file",
    ) -> UUID:
        ...

    def record_first_content(
        self, artifact_id: UUID, *, reader: UUID, content_hash: str
    ) -> bool:
        """Record the content of an artifact that has none recorded, from a
        read, and return whether this call did. The version does not move.

        Decided and written in one step. It records only when all of these hold,
        because only then was no edit admitted that could have left part of
        itself on disk, and no earlier version recorded:

        - no content is recorded, so a recorded hash is never replaced;
        - the artifact is at version 1, the one it was registered at;
        - its owner generation is the one it was registered at, which is 0
          unless the store continues the generation of a name removed before: no
          write claim was reclaimed, released or handed off without a commit
          since;
        - no agent holds a write claim, ``reader`` included, and none has a
          ``read_generation``, which every claim sets. It shows a claim that
          ended and left the owner generation as it was: by a take-over that
          stopped before its own grant, or by a peer's in-process ``fetch``.
          :meth:`RegistryBase.forget_agent` keeps the last row that has it;
        - ``reader`` holds a read grant.

        An agent's own in-process ``fetch`` sets ``read_generation`` too, and
        nothing tells it from a claim, so it refuses as well. No route of the
        coordinator makes one. Two claims are not seen once they have ended
        with the owner generation unmoved: one from before 0.9.1, which set
        none, and one whose agent a release up to 0.18.0 forgot, which deleted
        the row.

        A store that cannot do this in one step returns ``False`` and records
        nothing; a commit records the content there."""
        ...

    def status_snapshot(
        self,
        *,
        agent_ids: Iterable[UUID] | None = None,
        include_transfers: bool = False,
        include_reclamations: bool = False,
        include_grant_detail: bool = False,
    ) -> StatusSnapshot:
        """The artifact rows and the per-artifact state maps, read under ONE
        lock hold; ``agent_ids`` scopes the state half to the named agents.

        ``include_transfers`` (keyword-only, off by default) fills element
        ``[2]``, ``{artifact_id: (record, live)}`` for every artifact that has a
        transfer record, read inside the same hold and judged by the same
        liveness helper :meth:`RegistryBase.get_transfer_record` uses, so
        ``/status`` renders each record beside the version it was judged
        against.

        ``include_reclamations`` (keyword-only, off by default; #195) fills
        element ``[3]``, ``{artifact_id: {agent_id: (trigger, tick)}}`` for
        every pair that carries a reclaim slot, whatever its state, read from
        the same agent-state rows as the state maps; without
        ``include_transfers``, ``[2]`` is an empty dict, so neither element's
        index depends on the other flag. The slot is cleared only when the
        pair next acquires a write grant, so it says "this pair's last write
        grant ended in a sweep reclaim and it has held none since".

        ``include_grant_detail`` (keyword-only, off by default; #187) fills
        element ``[4]``, a :data:`GrantDetail`: every pair whose row carries a
        grant tick, whatever its state, and every agent's last heartbeat tick,
        read from the heartbeat rows so an agent with no state row is
        included and one with no heartbeat on record is absent. It also adds
        ``owner_generation`` to each artifact's metadata. ``[2]`` and ``[3]``
        are empty dicts when their own flags were not passed, so no element's
        index depends on another flag. All of it comes from the same hold as
        the state maps. Without any opt-in the answer is the two-element
        tuple, unchanged."""
        ...
