# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""In-memory artifact registry for coherence coordination."""

from __future__ import annotations

import logging
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Iterable,
    Iterator,
    Mapping,
    Optional,
    Sequence,
)
from uuid import UUID, uuid4

from ccs.core.basis import EffectBasisMember, canonical_registration
from ccs.core.exceptions import (
    STALE_READ_GENERATION_REASON,
    UNKNOWN_ARTIFACT_REASON,
    EffectLeaseUnsupported,
    StaleReadGeneration,
    WatchdogAbandoned,
)
from ccs.core.states import MESIState, TransientState
from ccs.core.types import (
    EFFECT_STATE_UNKNOWN,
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
    check_attempt_id,
    check_effect_key,
    check_effect_timestamp,
    check_lease_seconds,
    check_payload_digest,
)

# The registry contract return types (ReclamationSlot / CasResult / CaptureResult)
# live in the Protocol module (deduplicated there); re-exported here to keep
# `ccs.coordinator.registry.CasResult` a stable public import path.
from .backend_contract import R18_LIVENESS_SOURCE
from .effect_leases import (
    EffectLeaseTable,
    LeaseHolder,
    attempt_digest,
    new_attempt,
)
from .registry_protocol import (
    CLAIM_CAPTURE_TRIGGERS,
    EPOCH_BUMP_TRIGGERS,
    FOREIGN_WRITE_OUTCOMES,
    HANDOFF_TRIGGER,
    RECLAIM_TRIGGERS,  # noqa: F401 — re-exported; see the parity test
    SWEEP_RECLAIM_TRIGGERS,
    BasisCasResult,
    BasisMoved,
    BasisRow,
    CaptureResult,
    CasResult,
    CheckpointMember,
    CheckpointRecord,
    DetectionRun,
    ReclamationSlot,
    TransferDecision,
    TransferPathView,
    TransferRecord,
    TransferRequest,
    UncoverableRun,
    acquire_by_deadline,
    basis_comparands,
    check_effect_basis_members,
    check_effect_identity,
    check_effect_settle_inputs,
    decide_effect_begin,
    decide_effect_settle,
    decide_transfer_grant,
    effect_basis_lookup,
    forget_refusal,
    moved_basis_ids,
    note_guard_won,
    refusal_with_generation_pair,
    refuse_attempt_settle,
    refuse_effect_renew,
    refuse_effect_takeover,
    refuse_plain_settle_of_leased,
    renewed_from_memory,
    require_basis_bindable,
    require_storable_transfer_status,
    settled_effect_record,
    stale_effect_basis_members,
    transfer_record_live,
)
from .retention import RetentionPolicy, collectible_versions

CCS_STATE_LOG_SCHEMA_VERSION = "ccs.state_log.v2"

logger = logging.getLogger(__name__)

_M_OR_E_STATES: frozenset[MESIState] = frozenset({MESIState.MODIFIED, MESIState.EXCLUSIVE})


@dataclass
class ArtifactRecord:
    """Internal registry record for one artifact."""

    artifact: Artifact
    content: str
    state_by_agent: dict[UUID, MESIState] = field(default_factory=dict)
    transient_by_agent: dict[UUID, TransientState] = field(default_factory=dict)
    transient_tick_by_agent: dict[UUID, int] = field(default_factory=dict)
    last_writer: Optional[UUID] = None
    # Retained version snapshots, keyed by artifact version. The value is the
    # captured BODY. The annotation admits ``bytes`` because the ``commit_cas``
    # WIN path stores ``record.content``, which is ``bytes`` on the in-process
    # library path (``AgentRuntime.write_cas`` threads bytes through). The old
    # ``dict[int, str]`` annotation was wrong (a ``type: ignore`` papered over
    # it at the WIN site); corrected here as part of the value-shape change for
    # bounded retention. ``version_captured_at`` is a PARALLEL dict of capture
    # wall-clock timestamps (``time.time()``), one per retained version — kept
    # separate (rather than tupling the value) so the v0.5 pinned suites that
    # read ``version_history[v]`` as the body stay valid byte-for-byte. The two
    # dicts are always mutated together (capture and GC) so their key sets match.
    version_history: dict[int, bytes | str] = field(default_factory=dict)
    version_captured_at: dict[int, float] = field(default_factory=dict)
    granted_at_tick_by_agent: dict[UUID, int] = field(default_factory=dict)
    last_reclamation_by_agent: dict[UUID, ReclamationSlot] = field(default_factory=dict)
    # Read-generation fence (single-host Piece #2). owner_generation is the
    # per-artifact ownership epoch, bumped on every sweep reclamation;
    # read_generation_by_agent[ag] is the owner_generation an agent captured
    # when it last established its write-claim (a genuine read OR an E/M
    # acquire). An ABSENT key (== None) means the agent never established a
    # fence claim -- a plain OCC writer whose lost-update protection is
    # version-CAS, not the fence -- so the commit guard ADMITS it (version-CAS,
    # checked first, arbitrates); only a PRESENT-and-superseded read_generation
    # (captured < current owner_generation) is rejected. The counter only grows
    # (resets to 0 per construction in-memory).
    owner_generation: int = 0
    read_generation_by_agent: dict[UUID, int] = field(default_factory=dict)
    # SB-10 (compaction re-emission, R6/R7): the artifact version whose BYTES
    # an agent last observed, recorded atomically with every non-INVALID grant
    # transition (set_agent_state) and advanced by the commit WIN paths
    # (commit_cas / commit_all / the pessimistic service.commit's MODIFIED
    # upsert). An ABSENT key means never-observed (surfaced as None, never a
    # 0-sentinel); a transition to INVALID deliberately preserves the prior
    # value -- it is the durable comparand the post-compaction stale flag is
    # computed from. Mirrors the sqlite agent_states.last_observed_version
    # column (nullable INTEGER, schema v6).
    last_observed_version_by_agent: dict[UUID, int] = field(default_factory=dict)
    # The grant handoff's transfer record (#185): at most one per
    # artifact, held on the slot so dropping the slot drops it -- the in-memory
    # mirror of the sqlite row's cascade on artifact deletion. A stored label,
    # never liveness: liveness is read against ``artifact.version``
    # (``ArtifactRegistry._transfer_read``).
    transfer: TransferRecord | None = None
    # The registration a basis records: a fresh token for every record, so
    # every ``register_artifact`` mints one, including one that replaces a live
    # record under the same id. CCSStore re-registers a deleted key under its
    # deterministic id, so the id alone cannot tell the record a caller read
    # from the one registered in its place; the token can.
    registration: str = field(default_factory=lambda: str(uuid4()))


def _forget_on_record(record: ArtifactRecord, agent_id: UUID) -> int:
    """Drop one ended identity's state from one record, returning 1 when it
    removed a row here and 0 when it removed none, a kept reclaim row
    included. What a sqlite row holds is spread over the per-agent maps
    below, so they go together. A pair that records a sweep reclaim keeps all
    of them, as the sqlite row is kept whole, and only stops reading."""
    if agent_id in record.last_reclamation_by_agent:
        if agent_id in record.state_by_agent:
            record.state_by_agent[agent_id] = MESIState.INVALID
        return 0
    # A transient with no state is a row too: sqlite inserts one INVALID.
    had_row = agent_id in record.state_by_agent or agent_id in record.transient_by_agent
    for per_agent in (
        record.state_by_agent,
        record.transient_by_agent,
        record.transient_tick_by_agent,
        record.granted_at_tick_by_agent,
        record.read_generation_by_agent,
        record.last_observed_version_by_agent,
    ):
        per_agent.pop(agent_id, None)
    return int(had_row)


class ArtifactRegistry:
    """Canonical in-memory artifact directory and payload store.

    Concurrency contract: thread-safe, same as :class:`SqliteArtifactRegistry`.
    Every public method that touches mutable registry state serializes on one
    reentrant ``self._lock`` (the widened successor of the old capture-only
    lock). The only exemptions are accessors of fields immutable since
    construction, each named at its declaration site. Callers composing
    MULTI-call sequences (check-then-act across method boundaries) still need
    :meth:`abort_guard` to hold the lock across the whole sequence -- per-call
    serialization alone cannot make a decision and its write atomic.
    """

    # Its stamps are its callers' ticks. Every backend declares its own.
    liveness_record = R18_LIVENESS_SOURCE

    @contextmanager
    def abort_guard(
        self, abort: "threading.Event | None" = None, *, deadline: float | None = None
    ) -> Iterator[None]:
        """Hold ``self._lock`` across the caller's whole mutation, failing
        closed if the handler watchdog already timed out (finding A6). The
        same guarantee, word for word, as
        :meth:`SqliteArtifactRegistry.abort_guard`, so
        :class:`CoordinatorService` composes check-then-act sequences
        identically over either registry.

        The lock is what makes the guard mean something across MULTIPLE
        registry calls: each public method serializes itself, but a service
        sequence that reads, decides, then writes needs the decision and the
        write inside one hold. The RLock is reentrant, so the nested registry
        calls under the guard acquire freely.

        The abort check runs the instant the lock is won: by then the watchdog
        may have fired, returned ``degraded: true``, and SET ``abort`` -- the
        late "phantom grant" aborts before it lands. ``abort=None`` (every
        non-watchdog caller) is a plain lock acquire with no behavioural
        change.

        ``deadline`` (keyword-only, #238) bounds the wait for the lock with the
        same meaning as on the SQLite registry: past that
        :func:`time.monotonic` instant the guard raises
        :class:`RegistryLockTimeout` before the ``abort`` check and runs
        nothing; a free or already-held lock is taken at once; ``None`` waits
        as long as the lock is held.
        """
        acquire_by_deadline(self._lock, deadline)
        try:
            if abort is not None and abort.is_set():
                raise WatchdogAbandoned(
                    "handler watchdog timed out before this mutation ran; "
                    "aborting before it lands (A6)."
                )
            note_guard_won(abort)
            yield
        finally:
            self._lock.release()

    def __init__(
        self,
        *,
        state_log: Callable[[dict[str, Any]], None] | None = None,
        agent_names: dict[UUID, str] | None = None,
        instance_id: str | None = None,
        retain_versions: bool = False,
        retention_policy: RetentionPolicy | None = None,
    ) -> None:
        # KTD7 -- ``state_log`` (and every callback this registry accepts) now
        # runs while ``self._lock`` is HELD: it must never block on other
        # threads and may call back only into this registry's own (reentrant)
        # methods. The sqlite registry has always fired it inside its lock;
        # this makes the obligation symmetric.
        if state_log is not None and instance_id is None:
            raise ValueError(
                "instance_id must be provided when state_log is set; "
                "pass instance_id=str(uuid4()) or route through CCSStore which manages it automatically"
            )
        self._records: dict[UUID, ArtifactRecord] = {}
        self._heartbeat_by_agent: dict[UUID, int] = {}
        self._state_log = state_log
        self._agent_names = agent_names
        self._instance_id: str = instance_id if instance_id is not None else str(uuid4())
        # coordinator_epoch: a random label of this registry, stamped on
        # answers and compared by read_at_version with expected_epoch. Nothing
        # advances it, and it is no number a check of tokens could order
        # (R12_EPOCH).
        self._coordinator_epoch: str = uuid4().hex
        self._seq: int = 0
        # Retention is active iff ``retain_versions`` is True. The attribute is
        # kept TRUTHY and named ``_retain_versions`` because the recorder test
        # (tests/test_replay_recorder.py) asserts on this private name.
        self._retain_versions = retain_versions
        # ``retention_policy=None`` with ``retain_versions=True`` == today's
        # UNBOUNDED semantics (no GC) — this is the back-compat contract that
        # keeps the four pinned v0.5/recorder suites green. A policy is an
        # explicit opt-in to BOUNDED retention: GC runs only when this is set.
        self._retention_policy = retention_policy
        # Snapshot session pin store (SB-17 / TX-1, Unit 2 / R1, R4):
        # ``{session_token: {artifact_id: pinned_version}}``. The version a live
        # session pins is exempt from the inline retention GC (the exemptions
        # seam) until ``release_session`` drops it. Process-scoped only —
        # in-memory pins do NOT survive a restart (R6; restart-survival is
        # sqlite-only), which the parity harness asserts rather than masks.
        self._session_pins: dict[str, dict[UUID, int]] = {}
        # Durable owner-binding MIRROR (SB-17 / TX-1, R13/R6/R14):
        # ``{session_token: (owner, created_at_tick)}``. Symmetric with
        # :attr:`SqliteArtifactRegistry`'s ``session_meta`` table for API parity,
        # but PROCESS-SCOPED like the pins — a fresh in-memory instance (the
        # "restart") has none, so an in-memory session never survives a restart
        # (the asserted divergence). Lets the sweep enumerate sessions uniformly
        # across both registries via :meth:`all_session_meta`.
        self._session_meta: dict[str, tuple[UUID, int]] = {}
        # Workspace-checkpoint manifest store (WV plan Unit 2 / R1, R9):
        # ``{checkpoint_id: header}`` + ``{checkpoint_id: {member_path: member}}``.
        # The in-memory mirror of the sqlite ``workspace_checkpoints`` /
        # ``workspace_checkpoint_members`` tables for API parity. PROCESS-SCOPED
        # like the session pins — an in-memory manifest does NOT survive a
        # restart (restart-durability is sqlite-only; the parity harness asserts
        # the divergence rather than masking it). Guarded by ``_lock``
        # (the manifest create is a multi-row atomic insert, same class of
        # critical section as the session-pin capture).
        self._checkpoints: dict[str, CheckpointRecord] = {}
        self._checkpoint_members: dict[str, dict[str, CheckpointMember]] = {}
        # Caller-principal bindings (caller-principal plan, U4): ``{identity:
        # (principal, mint_nonce)}``, first claim wins, never rebound. The
        # in-memory mirror of the sqlite ``caller_principals`` table — its OWN
        # store, never ``_session_meta``, so the session sweep, cap and release
        # cannot see it. PROCESS-SCOPED like everything here (a fresh instance
        # has no bindings — the declared restart loss). Guarded by ``_lock``.
        self._caller_principals: dict[UUID, tuple[str, str]] = {}
        # Effect-outcome records: ``{key: record}``, one per caller-owned effect
        # key. The in-memory mirror of the sqlite ``effect_records`` table, its
        # own store so no other member can reach it. PROCESS-SCOPED like
        # everything here: a fresh instance has no records and admits the same
        # key again, which is why every admission here reports
        # ``durable=False``. Guarded by ``_lock``.
        self._effect_records: dict[str, EffectRecord] = {}
        # Who holds each leased effect key: ``{key: holder}``, for a settled key
        # too, so that a key stays leased for life. Guarded by ``_lock``. When
        # each lease ends is in ``_effect_leases``, which has a lock of its own,
        # always taken after this one.
        self._effect_holders: dict[str, LeaseHolder] = {}
        self._effect_leases = EffectLeaseTable()
        # Conflict-outcome instrumentation (guarantee-ladder U5 / R-4): counts
        # keyed by (artifact_id, agent_id, reason) for the three typed deny
        # reasons, incremented at the SAME branch that constructs the returned
        # ConflictDetail — never at the service layer, so wire and library
        # callers are counted identically. Observability only: NOT part of the
        # RegistryBase coordination contract (the protocol-parity guard pins
        # the Protocol surface, and this deliberately stays off it). Process-
        # scoped here; durable in the sqlite registry (KTD-9). Callbacks fire
        # after the deny is decided, each guarded — an observer raise must
        # never turn a typed deny into an exception. (Merge note: authored
        # against the old lock-free contract with a dedicated counter lock;
        # under the registry-wide lock below the deny branches already hold
        # self._lock, so the counter serializes there like all other state.)
        self._conflict_counts: dict[tuple[UUID, UUID, str], int] = {}
        # Foreign-write detection state (plan U2). ``_detection_last_hash`` is
        # KTD14's edge gate — the disk content last counted per artifact, held
        # here and never on the canonical hash a safety check reads.
        self._detection_counts: dict[UUID, dict[str, int]] = {}
        self._detection_last: dict[UUID, tuple[str, str]] = {}
        self._detection_run_id: str = uuid4().hex
        self._detection_run: DetectionRun | None = None
        self._detection_runs_closed: list[DetectionRun] = []
        self._detection_uncoverable: dict[str, UncoverableRun] = {}
        self.conflict_callbacks: list[Callable[[UUID, UUID, str], None]] = []
        # THE registry lock. Started life as a capture-only lock (the
        # multi-artifact session-pin critical sections); widened to serialize
        # EVERY public method that touches mutable registry state, because the
        # old "lock-free by contract, GIL per-access atomicity" policy only
        # ever covered a single dict access -- and the service layer composes
        # multi-access sequences (the fence check-then-persist, the sweep's
        # read-then-reclaim) that the GIL does not hold together. Reentrant so
        # a caller holding it via abort_guard can compose registry calls into
        # one atomic sequence, and so the internal cross-method calls
        # (commit paths -> set_agent_state) re-enter freely. Uncontended
        # RLock acquire measured ~168 ns; the widest method makes ~16 internal
        # acquires ~= 2.7 us per commit cycle -- noise against the sqlite arm.
        self._lock = threading.RLock()

    def _capture_version(
        self, record: ArtifactRecord, version: int, content: bytes | str
    ) -> None:
        """Snapshot ``content`` under ``version`` and run inline GC (R1, R3, R4).

        The single retention apply path shared by all three capture points
        (``register_artifact``, ``set_artifact_and_content``, the ``commit_cas``
        WIN). Stores the body and its capture timestamp, then — ONLY when a
        bounded policy is set — drops the versions :func:`collectible_versions`
        marks (the current version always survives; unbounded mode skips GC
        entirely, preserving today's semantics).

        Lock-free posture (registry contract): the version-history dict ops are
        plain GIL-atomic; a concurrent reader of ``get_content_at_version`` sees
        a consistent value at any single dict access, no ``BEGIN IMMEDIATE``.
        Caveat (Unit 2): the exemptions read below re-enters ``_lock``
        via ``_live_pins_for_artifact``. This method is ALWAYS invoked from
        within an already-held ``_lock`` (the version-move apply in
        ``commit_cas`` / ``set_artifact_and_content`` / ``register_artifact``),
        so the RLock re-entry is harmless and the dict ops stay GIL-atomic.
        """
        captured_at = time.time()  # one wall-clock read: stamp == GC reference.
        record.version_history[version] = content
        record.version_captured_at[version] = captured_at
        if self._retention_policy is None:
            return  # unbounded mode (retain_versions=True, no policy): no GC.
        # Exemptions seam (Unit 2 — the first GC producer to populate it): a
        # version pinned by ANY live snapshot session for this artifact is held
        # back from collection until its session is released (R4). Without this,
        # a bounded K/T policy could collect a pinned version out from under a
        # live cut, breaking the consistent-read guarantee.
        for dropped in collectible_versions(
            record.version_captured_at,
            current_version=version,
            policy=self._retention_policy,
            now=captured_at,
            exemptions=self._live_pins_for_artifact(record.artifact.id),
        ):
            record.version_history.pop(dropped, None)
            record.version_captured_at.pop(dropped, None)

    def _live_pins_for_artifact(self, artifact_id: UUID) -> set[int]:
        """Return the versions pinned by LIVE snapshot sessions for ``artifact_id``
        — the GC exemption set the inline retention GC honors (Unit 2 / R4).

        Mirrors ``Snapshot.tla``'s ``PinnedVersions(art)``. Taken under the
        capture lock so a concurrent ``capture_version_vector`` / ``release_session``
        sees a consistent pin store; the returned set is a plain snapshot the GC
        loop consumes after the lock is released. A session pins at most one
        version per artifact (the cut is a map), so the union is naturally
        deduplicated by the set."""
        with self._lock:
            return {
                pins[artifact_id]
                for pins in self._session_pins.values()
                if artifact_id in pins
            }

    def register_artifact(self, artifact: Artifact, content: str) -> None:
        """Insert artifact record into registry.

        The version-establishing mutation is performed under ``_lock``
        (Unit 2): a concurrent ``capture_version_vector`` reads N artifact
        versions + inserts the pin set under that same lock, so registering /
        moving a version cannot interleave a multi-artifact capture and tear its
        cut (read skew).

        Every call builds a new record, so the record carries a new
        registration even when it replaces a live one under the same id."""
        with self._lock:
            record = ArtifactRecord(artifact=artifact, content=content)
            if self._retain_versions:
                self._capture_version(record, artifact.version, content)
            self._records[artifact.id] = record

    def has_artifact(self, artifact_id: UUID) -> bool:
        """Return whether an artifact exists in registry."""
        with self._lock:
            return artifact_id in self._records

    def artifact_ids(self) -> list[UUID]:
        """Return all known artifact ids."""
        with self._lock:
            return list(self._records.keys())

    def basis_rows(
        self, registrations: Iterable[str | UUID], names: Iterable[str]
    ) -> list[BasisRow]:
        """See :meth:`RegistryBase.basis_rows`: one scan of the records under
        one hold of the lock, matching each record's registration token or its
        exact name."""
        wanted_registrations = {canonical_registration(r) for r in registrations}
        wanted_names = set(names)
        require_basis_bindable(len(wanted_registrations) + len(wanted_names))
        with self._lock:
            return [
                BasisRow(
                    artifact_id=artifact_id,
                    name=record.artifact.name,
                    version=record.artifact.version,
                    registration=record.registration,
                    content_hash=record.artifact.content_hash,
                )
                for artifact_id, record in self._records.items()
                if record.registration in wanted_registrations
                or record.artifact.name in wanted_names
            ]

    def get_artifact(self, artifact_id: UUID) -> Optional[Artifact]:
        """Return artifact metadata if present."""
        with self._lock:
            record = self._records.get(artifact_id)
            return record.artifact if record else None

    def get_content(self, artifact_id: UUID) -> Optional[str]:
        """Return artifact content if present."""
        with self._lock:
            record = self._records.get(artifact_id)
            return record.content if record else None

    @property
    def coordinator_epoch(self) -> str:
        """The registry's coordinator epoch (read-generation fence follow-on).

        Public accessor mirroring :attr:`SqliteArtifactRegistry.coordinator_epoch`
        so the two registries satisfy ONE duck-type (Unit 4 / R5): every
        ``read_at_version`` answer and rejection stamps this, and an optional
        ``expected_epoch`` is compared against it. The in-memory epoch is
        **per-construction** (minted fresh in ``__init__``, NOT persisted) — a
        new ``ArtifactRegistry`` gets a new epoch, so it cannot mismatch across a
        restart the way the durable sqlite epoch can; it exists for surface
        parity and for the same-process ``expected_epoch`` guard.

        Lock exemption: reads ``_coordinator_epoch``, assigned once in
        ``__init__`` and never mutated."""
        return self._coordinator_epoch

    @property
    def instance_id(self) -> str:
        """The registry's instance identity (minted per construction unless the
        caller supplied one).

        Public read-only accessor mirroring
        :attr:`SqliteArtifactRegistry.instance_id` so the two registries share
        one identity duck-type and consumers never reach into the private
        field.

        Lock exemption: reads ``_instance_id``, assigned once in ``__init__``
        and never mutated."""
        return self._instance_id

    def retention_meta(self) -> tuple[bool, RetentionPolicy | None]:
        """Return ``(retention_enabled, policy_or_None)`` (Unit 4 / R5 duck-type).

        Mirrors :meth:`SqliteArtifactRegistry.retention_meta` so ``read_at_version``
        derives ``retention_off`` and the T-expiry axis identically on both
        registries. In-memory there is no persisted meta — the answer is the
        live constructor state: ``_retain_versions`` is the enabled marker and
        ``_retention_policy`` the bound (``None`` ⇒ unbounded when enabled).
        ``retain_versions=False`` ⇒ ``(False, None)`` (retention never on).

        Lock exemption: reads ``_retain_versions`` and ``_retention_policy``,
        both assigned once in ``__init__`` and never mutated."""
        if not self._retain_versions:
            return False, None
        return True, self._retention_policy

    def get_owner_generation(self, artifact_id: UUID) -> int:
        """Return the artifact's ownership epoch (read-generation fence)."""
        with self._lock:
            return self._records[artifact_id].owner_generation

    def get_read_generation(self, artifact_id: UUID, agent_id: UUID) -> int | None:
        """Return the generation an agent captured at its last claim, or None if
        it never established a fence claim (a plain OCC writer that version-CAS,
        not the fence, arbitrates)."""
        with self._lock:
            record = self._records.get(artifact_id)
            return record.read_generation_by_agent.get(agent_id) if record else None

    def last_observed_version_for(self, artifact_id: UUID, agent_id: UUID) -> int | None:
        """Return the artifact version whose bytes this agent last observed
        (SB-10 R6/R7: recorded atomically with every non-INVALID grant/commit
        transition), or None when the pair was never observed — absence is an
        absent key, never a 0-sentinel, and a transition to INVALID preserved
        the prior recorded value. The post-compaction staleness comparand."""
        with self._lock:
            record = self._records.get(artifact_id)
            return record.last_observed_version_by_agent.get(agent_id) if record else None

    def get_artifact_and_generation(
        self, artifact_id: UUID
    ) -> tuple[Artifact, int] | None:
        """Return ``(artifact, owner_generation)`` as one pair-consistent
        snapshot, or None when the artifact is absent.

        Under the widened registry lock this method is serialized like every
        other, so the seqlock below is redundant -- kept deliberately, because
        its no-ABA argument is the only written record of WHY the pair read is
        safe, and it costs one extra field read. The pair is stitched with a
        seqlock on ``owner_generation``: within the
        life of one record the generation only ever increments (reclaims bump
        it; nothing decrements or resets it), so if it reads equal on both sides
        of the artifact read, the returned pair coexisted at the instant the
        artifact was read — a concurrent sweep bump retries rather than tearing
        the pair. ``record.artifact`` is a frozen dataclass swapped wholesale on
        a version move, so reading it is itself one atomic access.

        Scope of that no-ABA property: it holds for a LIVE record, which is what
        the seqlock needs. It is NOT an identity guarantee across the record's
        lifetime — deleting an artifact and re-registering the same name mints a
        fresh record back at ``(version=1, owner_generation=0)``, so a comparand
        pair captured before such a cycle can numerically match one read after
        it. Callers comparing pairs across a window (see
        ``adapters.effect_gate.gate``) inherit that boundary; it is unchanged
        from the version-only comparand that preceded the generation leg. Note
        the cycle needs an actual delete: no HTTP route, MCP tool, or CLI verb
        wires ``CoordinatorService.delete``, so none of the surfaces the gate
        runs over can drive it — but the in-process ``CCSStore.delete()`` can,
        so it is a reachable boundary, not an impossible one."""
        with self._lock:
            record = self._records.get(artifact_id)
            if record is None:
                return None
            while True:
                generation = record.owner_generation
                artifact = record.artifact
                if record.owner_generation == generation:
                    return artifact, generation

    def set_artifact_and_content(
        self,
        artifact_id: UUID,
        artifact: Artifact,
        content: str,
        *,
        last_writer: Optional[UUID] = None,
        fence_agent_id: Optional[UUID] = None,
    ) -> None:
        """Replace artifact metadata/content for an existing record.

        Read-generation fence (pessimistic ``commit()`` path): when
        ``fence_agent_id`` is given, reject -- atomically (GIL) with the persist
        -- if that committer's captured read_generation was superseded by a
        sweep reclamation (the race the service's earlier get_agent_state check
        misses). A ``None`` fence_agent_id (source-churn) is unguarded.
        """
        # One hold covers the fence check AND the persist: deciding on
        # read_generation outside the lock and writing inside it would be the
        # same check-then-act gap this widening exists to close. Also
        # serializes with a concurrent multi-artifact capture so the cut
        # cannot observe this artifact moved while a peer in the same
        # read-set is not (read skew).
        with self._lock:
            record = self._records[artifact_id]
            if fence_agent_id is not None:
                read_gen = record.read_generation_by_agent.get(fence_agent_id)
                if read_gen is not None and read_gen < record.owner_generation:
                    raise StaleReadGeneration(
                        f"{STALE_READ_GENERATION_REASON} agent={fence_agent_id} "
                        f"artifact={artifact_id} read_gen={read_gen} "
                        f"owner_gen={record.owner_generation}",
                        captured_generation=read_gen,
                        owner_generation=record.owner_generation,
                    )
            if self._retain_versions:
                self._capture_version(record, artifact.version, content)
            record.artifact = artifact
            record.content = content
            record.last_writer = last_writer

    def get_content_at_version(self, artifact_id: UUID, version: int) -> str | bytes | None:
        """Return content for a specific version, if retained.

        Returns the body with its original Python type (``bytes`` when the
        ``commit_cas`` WIN threaded bytes — matching the corrected
        ``version_history`` annotation); ``None`` when not retained. Mirrors
        :meth:`SqliteArtifactRegistry.get_content_at_version`'s widened type."""
        with self._lock:
            record = self._records.get(artifact_id)
            if record is None:
                return None
            return record.version_history.get(version)

    def get_version_record(
        self, artifact_id: UUID, version: int
    ) -> tuple[str | bytes, float] | None:
        """Return ``(content, captured_at)`` for a retained version, or ``None``.

        The single accessor Unit 4's ``read_at_version`` needs: the body AND its
        wall-clock capture timestamp (for ``VersionedContent.captured_at`` and the
        T-expiry check) in ONE call. Mirrors
        :meth:`SqliteArtifactRegistry.get_version_record` so the two registries
        share one duck-type.

        Single-scope (R5 atomicity): ``version_history`` and
        ``version_captured_at`` are always mutated together (capture and GC), so
        their key sets match; reading the body first and missing means the row is
        absent. Each dict read is GIL-atomic, but the PAIR is not: a concurrent
        inline GC can drop THIS version between the two reads, so the stamp is
        read defensively (``.get``) and an absent stamp after a present body is
        reported as absent — the row was collected mid-read. ``None`` when the
        artifact or the version is absent (never captured, K-evicted, or
        T-expired-then-swept)."""
        with self._lock:
            record = self._records.get(artifact_id)
            if record is None:
                return None
            content = record.version_history.get(version)
            if content is None:
                return None
            # One .get() per dict, no bare getitem: the GIL makes each dict access
            # atomic but NOT the pair — a concurrent inline GC (a peer thread's
            # capture under a bounded policy) can drop THIS version between the two
            # reads, and a getitem here would KeyError out of read_at_version's
            # never-raise contract. An absent stamp after a present body simply
            # means the row was GC'd mid-read ⇒ report it as not retained.
            captured_at = record.version_captured_at.get(version)
            if captured_at is None:
                return None
            return content, captured_at

    def get_state_map(self, artifact_id: UUID) -> dict[UUID, MESIState]:
        """Return copy of per-agent MESI states for an artifact."""
        with self._lock:
            record = self._records.get(artifact_id)
            return dict(record.state_by_agent) if record else {}

    def get_agent_state(self, artifact_id: UUID, agent_id: UUID) -> MESIState | None:
        """Return MESI state for one agent/artifact pair if present.

        Absent-artifact tolerance (this and every read accessor except the
        deliberately KeyError-raising ``get_owner_generation``): answers match
        sqlite's empty SELECT -- None/{}/[] -- because under the thread-safety
        contract a delete may land between a sweep's snapshot and its per-pair
        hold, and the hold's re-read must skip the vanished pair, not crash
        the walk."""
        with self._lock:
            record = self._records.get(artifact_id)
            return record.state_by_agent.get(agent_id) if record else None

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
        """Set MESI state for one agent/artifact pair.

        ``observed=False``: the grant certifies no read, so the recorded
        ``last_observed_version`` is left as it was (see the Protocol)."""
        with self._lock:
            record = self._records[artifact_id]
            from_state = record.state_by_agent.get(agent_id, MESIState.INVALID)
            record.state_by_agent[agent_id] = state

            # Crash-recovery bookkeeping (no log emit, no serialization). Runs
            # unconditionally and BEFORE the log emit so a state_log raise cannot
            # leave state_by_agent and granted_at_tick_by_agent inconsistent
            # (review fix COR-01 / REL-01: previously, a failed log emit left an
            # M∪E entry without a granted_at_tick slot, defeating max-hold reclaim).
            # Keeping the hot path branch-free preserves R5 byte-identity (these
            # are dict mutations only, never serialized) and avoids subtle
            # flag-on/flag-off divergence.
            new_in_me = state in _M_OR_E_STATES
            prev_in_me = from_state in _M_OR_E_STATES
            if new_in_me:
                if not prev_in_me:
                    # Set granted_at_tick on M∪E acquire only; M↔E transitions preserve the
                    # original grant tick (the agent has continuously held some M∪E grant).
                    record.granted_at_tick_by_agent[agent_id] = tick
                    # Slot clears on M∪E acquire ONLY (not on SHARED) — preserves the
                    # checkpoint-restore diagnostic across SHARED re-fetches.
                    record.last_reclamation_by_agent.pop(agent_id, None)
            elif prev_in_me:
                record.granted_at_tick_by_agent.pop(agent_id, None)
                # Read-generation fence: revoking this M/E grant WITHOUT moving the
                # version bumps the artifact's ownership epoch, atomically (GIL)
                # with the transition out of M/E (to INVALID, or to SHARED when
                # the holder releases its own grant and keeps a read), so a commit
                # by the ex-holder (or any pre-revocation holder) fails the
                # generation check. The sweep reclaims, the voluntary release
                # ("invalidate", whichever state it lands in) and the handoff
                # (HANDOFF_TRIGGER, a giver ending its write claim) all qualify —
                # see EPOCH_BUMP_TRIGGERS. The peer invalidations ("write" /
                # "commit") do not -- a "commit" moves the version and a
                # "write" preemption is fenced by grant-state at the effect
                # gate and by the M/E state check at commit, never by the
                # epoch (see registry_protocol.EPOCH_BUMP_TRIGGERS).
                if trigger in EPOCH_BUMP_TRIGGERS:
                    record.owner_generation += 1
                # A sweep reclaim records its slot here, with the transition and
                # before the log emit, so no failure after this point can leave
                # an INVALID pair that reads as a plain release (see
                # SWEEP_RECLAIM_TRIGGERS).
                if state == MESIState.INVALID and trigger in SWEEP_RECLAIM_TRIGGERS:
                    record.last_reclamation_by_agent[agent_id] = (trigger, tick)

            # Read-generation fence: capture the current ownership epoch into the
            # agent's read_generation ONLY on the agent's own claim -- an E/M
            # acquire (including a pessimistic acquire with no prior content
            # read) or a genuine fetch read into S/E. Atomic (GIL) with the grant.
            # Two guards on the fetch leg. INVALID: no current fetch path grants
            # INVALID, but a cache-miss-INVALID fetch must not mint a fresh claim
            # for an unfenced zombie. Not-leaving-M/E: service.fetch tags its
            # peer downgrade (M/E -> S) "fetch" too, and leaving M/E is a loss of
            # authority, never a claim -- refreshing here would re-arm a
            # superseded value and un-stick a stale_read_generation rejection.
            # service.fetch no longer rewrites an already-SHARED peer, so an
            # S -> S "fetch" reaching this predicate is always the agent's own
            # re-read, which must keep capturing (the reclaimed-reader recovery
            # path).
            if (new_in_me and not prev_in_me) or (
                trigger in CLAIM_CAPTURE_TRIGGERS
                and state != MESIState.INVALID
                and not prev_in_me
            ):
                record.read_generation_by_agent[agent_id] = record.owner_generation

            # SB-10 R6/R7: record the version whose bytes this agent now holds,
            # GIL-atomic with the state write above (parity: the sqlite side writes
            # it inside the same BEGIN IMMEDIATE as the upsert). Non-INVALID
            # targets only -- a transition TO INVALID preserves the prior recorded
            # value (the last version actually observed, the post-compaction
            # staleness comparand) and a never-observed agent keeps no key (absent
            # == None, never a 0-sentinel). A grant the caller says certifies no
            # read (``observed=False``: a denied command's re-grant) preserves
            # the same way -- a SHARED holder can then sit BELOW the current
            # version, which every reader treats as "behind", the safe side.
            if state != MESIState.INVALID and observed:
                record.last_observed_version_by_agent[agent_id] = record.artifact.version

            if self._state_log is not None:
                self._seq += 1
                entry = {
                    "tick": tick,
                    "artifact_id": str(artifact_id),
                    "agent_id": str(agent_id),
                    "agent_name": self._agent_names.get(agent_id) if self._agent_names is not None else None,
                    "from_state": from_state.name,
                    "to_state": state.name,
                    "trigger": trigger,
                    "version": record.artifact.version,
                    "content_hash": content_hash,
                    "sequence_number": self._seq,
                    "instance_id": self._instance_id,
                    "schema_version": CCS_STATE_LOG_SCHEMA_VERSION,
                }
                try:
                    self._state_log(entry)
                except Exception:
                    # Sequence number is reserved on success, not on attempt.
                    # Roll back so the next successful emission does not create a phantom gap.
                    self._seq -= 1
                    raise

    def _note_conflict(self, artifact_id: UUID, agent_id: UUID, reason: str) -> None:
        """Count one typed deny at its construction site and notify observers.

        Called ONLY where a ``ConflictDetail`` is actually returned to the
        caller (never for :class:`CasCorruption`, never mid-``commit_all``
        before the aggregate is decided). The compound get-then-set serializes
        on the registry-wide ``self._lock`` (already held at every deny
        branch; reentrant). KTD7 applies to ``conflict_callbacks``: they fire
        while that lock is HELD, must never block on other threads, and each
        is exception-guarded so an observer crash cannot alter the typed
        outcome already decided."""
        key = (artifact_id, agent_id, reason)
        with self._lock:
            self._conflict_counts[key] = self._conflict_counts.get(key, 0) + 1
        for callback in self.conflict_callbacks:
            try:
                callback(artifact_id, agent_id, reason)
            except Exception:  # noqa: BLE001 — observer isolation by design
                logger.exception("conflict callback raised; deny outcome unaffected")

    def conflict_outcome_totals(self) -> dict[tuple[UUID, UUID, str], int]:
        """Return the per-(artifact, agent, reason) typed-deny counts.

        Zero conflicts → an empty dict — zero is a reportable result, not an
        error. Process-scoped for this registry (parity divergence asserted,
        not masked: durability is the sqlite registry's job)."""
        with self._lock:
            return dict(self._conflict_counts)

    # ------------------------------------------------------------------
    # Foreign-write detection instrumentation (detection-substrate plan U2).
    # Behavioural parity with the sqlite registry; durability is deliberately
    # NOT claimed here, exactly as the conflict counters above declare.
    # ------------------------------------------------------------------

    def record_detection_tick(self, now_unix: float, *, covered_count: int = 0) -> None:
        """Record that the detector observed one tick in this interval.

        See :meth:`SqliteArtifactRegistry.record_detection_tick`. Only a tick
        whose poll actually succeeded reaches here — an advancing count over a
        broken poll would read as a quiet month."""
        with self._lock:
            run = self._detection_run
            if run is None:
                self._detection_run = DetectionRun(
                    run_id=self._detection_run_id,
                    first_tick_unix=now_unix,
                    last_tick_unix=now_unix,
                    tick_count=1,
                    covered_count=covered_count,
                )
            else:
                self._detection_run = DetectionRun(
                    run_id=run.run_id,
                    first_tick_unix=run.first_tick_unix,
                    last_tick_unix=now_unix,
                    tick_count=run.tick_count + 1,
                    covered_count=max(run.covered_count, covered_count),
                )

    def close_detection_run(self) -> None:
        """End the current observed interval and open a fresh one.

        See :meth:`SqliteArtifactRegistry.close_detection_run` — a failed tick
        must not let a later success extend an interval across the outage."""
        with self._lock:
            if self._detection_run is not None:
                self._detection_runs_closed.append(self._detection_run)
                self._detection_run = None
            self._detection_run_id = uuid4().hex

    def record_detection_uncoverable(self, reason: str, now_unix: float) -> None:
        """Record that this run found nothing it could ever watch here.

        See :meth:`SqliteArtifactRegistry.record_detection_uncoverable` for why
        this is a third fact rather than a tick row with a zero count."""
        with self._lock:
            self._detection_uncoverable[self._detection_run_id] = UncoverableRun(
                run_id=self._detection_run_id,
                reason=reason,
                observed_at_unix=now_unix,
            )

    def detection_uncoverable(self) -> list[UncoverableRun]:
        """Runs that found no watchable workspace; empty is a real answer."""
        with self._lock:
            return sorted(
                self._detection_uncoverable.values(),
                key=lambda run: run.observed_at_unix,
            )

    def record_foreign_write(
        self, artifact_id: UUID, outcome: str, disk_hash: str
    ) -> bool:
        """Count one newly observed on-disk content, edge-gated on that content.

        See :meth:`SqliteArtifactRegistry.record_foreign_write` for why the gate
        keys on content rather than on the tick, and why the suppressing value
        lives here rather than on the canonical hash."""
        if outcome not in FOREIGN_WRITE_OUTCOMES:
            raise ValueError(
                f"unknown foreign-write outcome {outcome!r}; "
                f"expected one of {FOREIGN_WRITE_OUTCOMES}"
            )
        # Keyed by the outcome name directly — this backend stores a dict, so
        # it has no column names to bind and needs no equivalent of the sqlite
        # registry's outcome-to-column map.
        with self._lock:
            if self._detection_last.get(artifact_id) == (disk_hash, outcome):
                return False
            self._detection_last[artifact_id] = (disk_hash, outcome)
            counts = self._detection_counts.setdefault(artifact_id, {})
            counts[outcome] = counts.get(outcome, 0) + 1
        return True

    def artifacts_with_detection_edge(self) -> set[UUID]:
        """Artifacts currently holding an edge-gate value."""
        with self._lock:
            return set(self._detection_last)

    def clear_detection_edges(self, artifact_ids: list[UUID]) -> None:
        """Re-arm detection for artifacts that are no longer diverging."""
        with self._lock:
            for artifact_id in artifact_ids:
                self._detection_last.pop(artifact_id, None)

    def foreign_write_totals(self) -> dict[UUID, dict[str, int]]:
        """Return per-artifact detection counts; zero detections is an empty
        mapping, a reportable result rather than an error."""
        with self._lock:
            return {art: dict(counts) for art, counts in self._detection_counts.items()}

    def detection_runs(self) -> list[DetectionRun]:
        """Return this run's observed interval, or an empty list when the
        detector never ticked — the not-instrumented signal."""
        with self._lock:
            runs = list(self._detection_runs_closed)
            if self._detection_run is not None:
                runs.append(self._detection_run)
            return runs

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
        """In-memory optimistic-concurrency compare-and-swap (plan Unit 2,
        parity with :meth:`SqliteArtifactRegistry.commit_cas`). Written fresh
        from the contract — there is no ``resolve_or_register`` precedent here
        and the two registries share no base class. One method-wide ``_lock``
        hold stands in for the sqlite ``BEGIN IMMEDIATE``: the arbitration
        legs and the apply are a single serialized step (U4).

        Same 3-outcome discrimination, version check BEFORE the holder check:

        - ``expected_version > current`` → :class:`CasCorruption` (no mutation).
        - ``expected_version < current`` → ``ConflictDetail("version_mismatch")``
          (no mutation).
        - version matches but another agent holds M/E → ``ConflictDetail(
          "other_holder")`` (no mutation).
        - else → WIN: version → ``current + 1``, committer S/I → SHARED (an OCC
          writer holds no grant — SHARED keeps its next commit_cas repeatable;
          MODIFIED would trip the service D4 precondition), peers → INVALID;
          returns ``(updated_artifact, invalidated_agent_ids)``.

        The state-log emit follows the same mutation-then-log + ``_seq``-rollback
        invariant as :meth:`set_agent_state`. To keep that invariant under a
        callback raise during peer/committer logging, the in-memory mutations
        are computed into a staging plan and applied only after all log entries
        emit successfully — so a raise leaves ``state_by_agent`` /
        ``granted_at_tick`` untouched (matching the sqlite ROLLBACK).

        ``content`` is the winning body. When provided (the in-process library
        path threads it from ``AgentRuntime.write_cas``) the WIN updates
        ``record.content`` to the NEW body, so a peer re-fetching after the win
        reads the winner's content at the new version — not the stale pre-CAS
        body, and (when versions are retained) captures that NEW body under
        ``next_version``. ``None`` (the cross-process / sqlite path, which stores
        no content) leaves the prior content-coherence behaviour unchanged AND
        skips the version capture (it is not retained under ``next_version``);
        previously the None path retained the stale OLD body under the new
        version, a latent history-poisoning bug now fixed.
        """
        with self._lock:
            record = self._records.get(artifact_id)
            if record is None:
                raise KeyError(f"artifact {artifact_id} not in registry")
            current = record.artifact.version
            # Every refusal reports this one snapshot: the claim pair is read
            # here, under the same hold and before the first early return, and
            # the fence below decides on these same values.
            read_gen = record.read_generation_by_agent.get(agent_id)
            generation_pair = (read_gen, record.owner_generation)

            if expected_version > current:
                return CasCorruption(current_version=current)
            if expected_version < current:
                detail = refusal_with_generation_pair("version_mismatch", current, generation_pair)
                self._note_conflict(artifact_id, agent_id, detail.reason)
                return detail
            other_holder = any(
                peer_id != agent_id and state in _M_OR_E_STATES
                for peer_id, state in record.state_by_agent.items()
            )
            if other_holder:
                detail = refusal_with_generation_pair("other_holder", current, generation_pair)
                self._note_conflict(artifact_id, agent_id, detail.reason)
                return detail

            # Read-generation fence: reject a committer whose CAPTURED read-claim
            # was superseded by a sweep reclamation. A reclaimed M/E holder kept its
            # stale read_generation (captured at acquire), so it is caught here even
            # though the version is unchanged and no peer holds M/E -- exactly what
            # version-CAS cannot catch. An ABSENT read_generation means the committer
            # never established a fence claim: a plain OCC writer whose lost-update
            # protection is version-CAS (checked above), so it is admitted. Strict->;
            # equality admits. Server-side; no commit_cas signature change.
            if read_gen is not None and read_gen < record.owner_generation:
                detail = refusal_with_generation_pair("stale_read_generation", current, generation_pair)
                self._note_conflict(artifact_id, agent_id, detail.reason)
                return detail

            # ---- WIN ----
            next_version = current + 1
            committer_from = record.state_by_agent.get(agent_id, MESIState.INVALID)
            peers = [
                (peer_id, state)
                for peer_id, state in record.state_by_agent.items()
                if peer_id != agent_id and state != MESIState.INVALID
            ]

            # Emit all state_log entries FIRST (peers then committer), reserving
            # _seq per emission. If any raises, _emit_state_log has already
            # decremented its own reservation; we decrement the ones that already
            # succeeded in this call and re-raise — nothing has mutated yet, so the
            # registry stays consistent (mutation-then-log parity).
            emitted_here = 0
            try:
                for peer_id, peer_from in peers:
                    emitted_here += self._emit_state_log(
                        artifact_id=artifact_id,
                        agent_id=peer_id,
                        from_state=peer_from,
                        to_state=MESIState.INVALID,
                        trigger=trigger,
                        tick=tick,
                        version=next_version,
                        content_hash=None,
                    )
                emitted_here += self._emit_state_log(
                    artifact_id=artifact_id,
                    agent_id=agent_id,
                    from_state=committer_from,
                    to_state=MESIState.SHARED,
                    trigger=trigger,
                    tick=tick,
                    version=next_version,
                    content_hash=content_hash,
                )
            except Exception:
                self._seq -= emitted_here
                raise

            # All logs emitted — now apply the mutations (cannot fail).
            updated = Artifact(
                id=artifact_id,
                name=record.artifact.name,
                version=next_version,
                content_hash=content_hash,
                size_tokens=size_tokens if size_tokens is not None else record.artifact.size_tokens,
                depends_on=record.artifact.depends_on,
            )
            # The whole method runs under ONE _lock hold (Unit 2 -> U4): the
            # arbitration legs above (version, holder, fence) and the apply
            # below are a single check-then-act -- deciding on a version read
            # outside the hold and applying inside it was the same class of gap
            # as the sweep race. A concurrent multi-artifact capture reads N
            # versions under this same lock, so the WIN cannot tear a cut
            # (read skew) either. The RLock re-enters for _capture_version.
            # Content coherence: when the caller threaded the winning body,
            # advance record.content to it so a peer re-fetch reads the NEW
            # content at the new version (without this, version + content_hash
            # bump but the body stays stale). content is None on the cross-process
            # / sqlite path (no content stored) — keep the prior body unchanged.
            if content is not None:
                record.content = content
            # Retention capture joins this APPLIED block (after every state_log
            # emit succeeded) so a callback raise above cannot leave phantom
            # history — parity with the stage-then-apply discipline for the MESI
            # mutations. content=None SKIPS capture entirely (R-fix): the old code
            # retained the OLD body under the NEW version when content was None —
            # a latent history-poisoning bug only observable through retention
            # reads. Now an unsupplied body simply means "no snapshot for this
            # version"; a later read of next_version misses (None).
            if self._retain_versions and content is not None:
                self._capture_version(record, next_version, content)
            record.artifact = updated
            record.last_writer = agent_id

            invalidated: list[UUID] = []
            for peer_id, peer_from in peers:
                record.state_by_agent[peer_id] = MESIState.INVALID
                if peer_from in _M_OR_E_STATES:
                    record.granted_at_tick_by_agent.pop(peer_id, None)
                invalidated.append(peer_id)

            # Committer S/I → SHARED, NOT MODIFIED: an OCC writer is optimistic and
            # holds no grant, so SHARED is the honest end-state and keeps the same
            # agent's next commit_cas repeatable (a sticky MODIFIED would trip the
            # service D4 "M/E callers use commit()" precondition). SHARED is not in
            # M∪E, so this is not an acquire — do NOT set granted_at_tick and do NOT
            # clear the reclaim slot (mirror set_agent_state's non-M/E-from-non-M/E
            # path, which leaves both untouched).
            record.state_by_agent[agent_id] = MESIState.SHARED
            # SB-10 R6/R7 (KTD4 first layer): the WIN advances the WRITER's
            # last_observed_version to the version it just produced; the
            # invalidated peers above keep their prior values.
            record.last_observed_version_by_agent[agent_id] = next_version

            return updated, invalidated

    def commit_cas_if_basis(
        self,
        basis: Mapping[UUID, int],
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
        """See :meth:`RegistryBase.commit_cas_if_basis`. The compare and the
        call into :meth:`commit_cas` share one hold of the lock (the RLock
        re-enters), so no writer on this registry lands between them; a moved
        basis returns before ``commit_cas`` runs, so nothing is written or
        counted for it."""
        comparands = basis_comparands(basis, artifact_id, expected_version)
        with self._lock:
            moved = self._compare_basis(comparands)
            if moved:
                return BasisMoved(moved=moved)
            return self.commit_cas(
                artifact_id,
                agent_id,
                expected_version=expected_version,
                content_hash=content_hash,
                size_tokens=size_tokens,
                content=content,
                tick=tick,
                trigger=trigger,
            )

    def _compare_basis(self, comparands: Mapping[UUID, int]) -> dict[UUID, int | None]:
        """The basis compare step: every comparand whose current version is
        not the expected one, ``None`` for one with no record. The caller
        holds the lock. Modeled in ``formal/tla/BasisGate.tla``: a change here
        re-runs its recipes 20-25."""
        current = {
            artifact_id: self._records[artifact_id].artifact.version
            for artifact_id in comparands
            if artifact_id in self._records
        }
        return moved_basis_ids(comparands, current)

    def commit_all(
        self,
        agent_id: UUID,
        writes: "Mapping[UUID, CommitAllEntry]",
        *,
        tick: int = 0,
        trigger: str = "commit_all",
    ) -> "MultiCommitResult | MultiCommitConflict | CasCorruption":
        """In-memory ATOMIC multi-artifact publish (SB-18 / commit_all, Unit 2).

        All-or-nothing: either EVERY member of ``writes`` advances to its next
        version, or ZERO do and the batch is HELD. This is a genuinely new atomic
        registry op — **NOT a loop of** :meth:`commit_cas` — structured as a single
        CHECK-all → STAGE → APPLY-total → (caller) BROADCAST-after-commit critical
        section, so no peer ever observes a partial batch (``NoPartialPublish``,
        ``AtomicPublish.tla``; parity with
        :meth:`SqliteArtifactRegistry.commit_all`).

        Outcomes (all typed returns, never a raise for a normal conflict):

        - Any member corrupt (``expected_version > current``) → :class:`CasCorruption`
          (the whole batch aborts; the service maps it to ``CoherenceError``).
        - Else any member a retry-eligible conflict → :class:`MultiCommitConflict`
          naming EVERY failing member's own :class:`ConflictDetail`
          (``version_mismatch`` / ``other_holder`` / ``stale_read_generation``).
        - Else WIN → :class:`MultiCommitResult` (``versions`` per member + the
          aggregated ``invalidated`` peer set for post-commit broadcast).

        CHECK is pure reads; STAGE computes every mutation; the state-log emit and
        the APPLY both roll back in full on any raise (snapshot-then-restore), so a
        mid-apply exception can never leave a torn batch.
        """
        with self._lock:
            if not writes:
                raise ValueError("commit_all requires a non-empty write-set")

            # ---- CHECK: every member, pure reads, no mutation (all-or-nothing) ----
            conflicts: dict[UUID, ConflictDetail] = {}
            for art_id, entry in writes.items():
                record = self._records.get(art_id)
                if record is None:
                    raise KeyError(f"artifact {art_id} not in registry")
                current = record.artifact.version
                # Per member, as in commit_cas: one snapshot decides and is reported.
                read_gen = record.read_generation_by_agent.get(agent_id)
                generation_pair = (read_gen, record.owner_generation)
                if entry.expected_version > current:
                    # Corruption aborts the whole batch (all-or-nothing); non-retryable.
                    return CasCorruption(current_version=current)
                recorded = current > 1 or bool(record.artifact.content_hash)
                if entry.expected_version < current or (entry.must_be_new and recorded):
                    conflicts[art_id] = refusal_with_generation_pair("version_mismatch", current, generation_pair)
                    continue
                other_holder = any(
                    peer_id != agent_id and state in _M_OR_E_STATES
                    for peer_id, state in record.state_by_agent.items()
                )
                if other_holder:
                    conflicts[art_id] = refusal_with_generation_pair("other_holder", current, generation_pair)
                    continue
                if read_gen is not None and read_gen < record.owner_generation:
                    conflicts[art_id] = refusal_with_generation_pair("stale_read_generation", current, generation_pair)
                    continue

            if conflicts:
                # Count each failing member only now that the aggregate deny is
                # decided — a mid-CHECK KeyError raise counts nothing.
                for art_id, detail in conflicts.items():
                    self._note_conflict(art_id, agent_id, detail.reason)
                return MultiCommitConflict(per_artifact=dict(conflicts))

            # ---- STAGE: compute all mutations (nothing applied yet) ----
            staged = []
            for art_id, entry in writes.items():
                record = self._records[art_id]
                next_version = record.artifact.version + 1
                committer_from = record.state_by_agent.get(agent_id, MESIState.INVALID)
                peers = [
                    (peer_id, state)
                    for peer_id, state in record.state_by_agent.items()
                    if peer_id != agent_id and state != MESIState.INVALID
                ]
                updated = Artifact(
                    id=art_id,
                    name=record.artifact.name,
                    version=next_version,
                    content_hash=entry.content_hash,
                    size_tokens=(
                        entry.size_tokens
                        if entry.size_tokens is not None
                        else record.artifact.size_tokens
                    ),
                    depends_on=record.artifact.depends_on,
                )
                staged.append((art_id, record, entry, next_version, committer_from, peers, updated))

            # ---- EMIT all state_log entries FIRST, across the whole batch, with a
            # running _seq rollback total so a raise leaves the registry unmutated. ----
            emitted_here = 0
            try:
                for art_id, record, entry, next_version, committer_from, peers, updated in staged:
                    for peer_id, peer_from in peers:
                        emitted_here += self._emit_state_log(
                            artifact_id=art_id,
                            agent_id=peer_id,
                            from_state=peer_from,
                            to_state=MESIState.INVALID,
                            trigger=trigger,
                            tick=tick,
                            version=next_version,
                            content_hash=None,
                        )
                    emitted_here += self._emit_state_log(
                        artifact_id=art_id,
                        agent_id=agent_id,
                        from_state=committer_from,
                        to_state=MESIState.SHARED,
                        trigger=trigger,
                        tick=tick,
                        version=next_version,
                        content_hash=entry.content_hash,
                    )
            except Exception:
                self._seq -= emitted_here
                raise

            # ---- APPLY (total): snapshot every affected record, apply all N, and
            # RESTORE ALL on any raise — a mid-apply exception can never leave a
            # partial batch (the plan's total-apply hardening). The method-wide
            # _lock hold (U4) already covers this block AND the CHECK legs above:
            # check-all and apply-total are one serialized step, as the contract
            # says of the sqlite BEGIN IMMEDIATE. ----
            invalidated: dict[UUID, list[UUID]] = {}
            versions: dict[UUID, int] = {}
            snapshots = [
                (
                    record,
                    record.artifact,
                    record.content,
                    dict(record.state_by_agent),
                    dict(record.granted_at_tick_by_agent),
                    record.last_writer,
                    # Retention history is mutated in-place by _capture_version
                    # (add + GC-pop); snapshot it too so a mid-apply raise restores
                    # it, matching sqlite's ROLLBACK (which undoes the version-
                    # history table). Cheap dict copies; retention is the only
                    # other per-record state the apply touches.
                    dict(record.version_history),
                    dict(record.version_captured_at),
                    # SB-10: the apply advances the committer's observed-version
                    # slot per member; a mid-apply raise must restore it with
                    # the rest (sqlite's ROLLBACK undoes the column write).
                    dict(record.last_observed_version_by_agent),
                )
                for _art, record, *_rest in staged
            ]
            try:
                for art_id, record, entry, next_version, committer_from, peers, updated in staged:
                    if entry.content is not None:
                        record.content = entry.content
                    if self._retain_versions and entry.content is not None:
                        self._capture_version(record, next_version, entry.content)
                    record.artifact = updated
                    record.last_writer = agent_id
                    member_invalidated: list[UUID] = []
                    for peer_id, peer_from in peers:
                        record.state_by_agent[peer_id] = MESIState.INVALID
                        if peer_from in _M_OR_E_STATES:
                            record.granted_at_tick_by_agent.pop(peer_id, None)
                        member_invalidated.append(peer_id)
                    if member_invalidated:
                        invalidated[art_id] = member_invalidated
                    record.state_by_agent[agent_id] = MESIState.SHARED
                    # SB-10 R6/R7 (KTD4 first layer): each member's WIN advances
                    # the WRITER's observed version to that member's
                    # next_version; invalidated peers keep theirs.
                    record.last_observed_version_by_agent[agent_id] = next_version
                    versions[art_id] = next_version
            except Exception:
                # Total apply: restore every mutated record, roll back the logs.
                for (rec, art_obj, content, state_by, granted, last_w, ver_hist, ver_at, observed) in snapshots:
                    rec.artifact = art_obj
                    rec.content = content
                    rec.state_by_agent = state_by
                    rec.granted_at_tick_by_agent = granted
                    rec.last_writer = last_w
                    rec.version_history = ver_hist
                    rec.version_captured_at = ver_at
                    rec.last_observed_version_by_agent = observed
                self._seq -= emitted_here
                raise

            # BROADCAST is the caller's (service) responsibility, AFTER this returns —
            # the per-artifact invalidations are published to the event bus only post-commit.
            return MultiCommitResult(
                versions=versions,
                invalidated={art: tuple(peers) for art, peers in invalidated.items()},
            )

    def capture_version_vector(
        self,
        read_set: "Iterable[UUID]",
        session_token: str,
        *,
        owner: "UUID | None" = None,
        created_at_tick: int | None = None,
    ) -> CaptureResult:
        """Atomically pin a consistent multi-artifact CUT (SB-17 / TX-1, Unit 2 /
        R1). Written fresh from the contract — parity with
        :meth:`SqliteArtifactRegistry.capture_version_vector` (the two registries
        share no base class), divergent ONLY on restart-survival (in-memory pins
        are process-scoped; the parity harness asserts the divergence).

        Captures ``{artifact_id: current_version}`` for every id in ``read_set``
        at ONE linearization point and records the pins under ``session_token``
        so the inline retention GC exempts those versions (R4). Non-mutating: it
        mints NO MESI grant and captures NO ``read_generation`` (it never calls
        ``set_agent_state`` / the fence-capture path) — a reader is not an owner.

        Atomicity (Unit 2): GIL per-access atomicity is per single dict
        access, which is insufficient across N artifacts. The multi-artifact
        version read AND the pin insert run under ``_lock`` so a peer
        ``commit_cas`` cannot interleave the reads and yield a torn
        (read-skewed) cut.

        Unknown-id validation (security, F7): the captured row-count must equal
        ``len(read_set)``. Any missing id → a typed
        :class:`~ccs.core.types.VersionedReadRejection` reusing the
        ``unknown_artifact`` reason, with NO pins inserted (no partial cut, no
        existence-probe oracle — the rejection is decided before any pin write).
        The first missing id (sorted for determinism) names the rejection.

        Args:
            read_set: The artifact ids to pin into the cut. An empty read_set
                pins an empty cut (a degenerate-but-valid session).
            session_token: The server-minted session identity the pins are keyed
                under (owner-binding is the service layer's concern; the registry
                only keys the pin store by this token).

        Returns:
            The pinned cut ``{artifact_id: version}`` on success, else a
            :class:`VersionedReadRejection` (``unknown_artifact``) — no pins
            inserted.
        """
        ids = list(read_set)
        with self._lock:
            # ONE linearization point: read every current version while holding
            # the capture lock. Every version-moving write — commit_cas WIN,
            # set_artifact_and_content, register_artifact — ALSO takes
            # _lock around its apply, so a peer write is serialized
            # entirely before or after this whole capture, never partially
            # visible within the cut. The atomicity depends on BOTH sides taking
            # the lock; do NOT remove it from either side.
            cut: dict[UUID, int] = {}
            missing: list[UUID] = []
            for artifact_id in ids:
                record = self._records.get(artifact_id)
                if record is None:
                    missing.append(artifact_id)
                    continue
                cut[artifact_id] = record.artifact.version
            # F7: validate row-count == len(read_set) BEFORE any pin insert. A
            # missing id rejects the WHOLE capture (no partial cut). Decided
            # inside the lock but it inserts nothing on this branch.
            if missing:
                return VersionedReadRejection(
                    reason=UNKNOWN_ARTIFACT_REASON,
                    artifact_id=sorted(missing, key=lambda a: a.int)[0],
                    requested_version=0,
                    current_version=None,
                    coordinator_epoch=self._coordinator_epoch,
                )
            # Insert the pins atomically with the read (same lock hold) so the
            # exemptions seam sees the full cut the instant it becomes live.
            self._session_pins[session_token] = dict(cut)
            # Mirror the durable owner-binding (R13/R6/R14) so the sweep can
            # enumerate sessions uniformly. Recorded even for an empty cut, and
            # only when the caller supplies an owner (direct test captures pass
            # none and create no session-meta entry).
            if owner is not None:
                self._session_meta[session_token] = (owner, int(created_at_tick or 0))
            return cut

    def release_session(self, session_token: str) -> None:
        """Drop a session's pins AND its owner-binding mirror so its pinned
        versions become collectible again (Unit 2 / R4). Idempotent — releasing
        an unknown/already-released token is a no-op (no raise), mirroring the
        sqlite ``DELETE`` semantics."""
        with self._lock:
            self._session_pins.pop(session_token, None)
            self._session_meta.pop(session_token, None)

    def get_session_meta(self, session_token: str) -> "tuple[UUID, int] | None":
        """Return ``(owner, created_at_tick)`` for ``session_token`` or ``None``
        (SB-17 / TX-1, R13/R6/R14). Parity with
        :meth:`SqliteArtifactRegistry.get_session_meta`; process-scoped here, so a
        fresh in-memory instance always returns ``None`` (in-memory sessions do
        not survive a restart — the asserted divergence)."""
        with self._lock:
            return self._session_meta.get(session_token)

    def all_session_meta(self) -> "dict[str, tuple[UUID, int]]":
        """Return ``{session_token: (owner, created_at_tick)}`` for every live
        session (SB-17 / TX-1, R6/R14). Parity with
        :meth:`SqliteArtifactRegistry.all_session_meta`; the sweep enumerates this
        UNION'd with its in-memory token set (identical here, since both are
        process-scoped)."""
        with self._lock:
            return dict(self._session_meta)

    def session_count(self) -> int:
        """Return the number of live sessions (SB-17 / TX-1, R14). Parity with
        :meth:`SqliteArtifactRegistry.session_count`; process-scoped, so a fresh
        instance is 0 (no durable survivors)."""
        with self._lock:
            return len(self._session_meta)

    def get_session_cut(self, session_token: str) -> dict[UUID, int] | None:
        """Return the pinned cut ``{artifact_id: version}`` for ``session_token``,
        or ``None`` if the token has no live cut (SB-17 / TX-1, Unit 3 / R2).

        The single accessor ``session_read`` needs to (a) tell a known token from
        an unknown/released one (``None`` ⇒ ``session_not_found``) and (b) read
        the per-artifact pinned version for the serve. Returns a COPY so a caller
        cannot mutate the live pin store. Parity with
        :meth:`SqliteArtifactRegistry.get_session_cut` (the two registries share
        no base class); divergent only on restart-survival (in-memory pins are
        process-scoped — a restart drops them and a post-restart token reads as
        ``None``, the Unit-5 fail-closed concern). Taken under ``_lock``
        so a concurrent capture/release sees a consistent pin store."""
        with self._lock:
            pins = self._session_pins.get(session_token)
            return dict(pins) if pins is not None else None

    # ------------------------------------------------------------------
    # Caller-principal bindings (caller-principal plan, U4)
    # ------------------------------------------------------------------

    def bind_caller_principal(
        self, identity: UUID, principal: str, mint_nonce: str
    ) -> tuple[str, str]:
        """First-claim-wins bind; returns the BOUND ``(principal, mint_nonce)``
        pair. Parity with :meth:`SqliteArtifactRegistry.bind_caller_principal`:
        the check and the insert share one ``_lock`` hold, so two concurrent
        first claims bind one principal."""
        with self._lock:
            return self._caller_principals.setdefault(identity, (principal, mint_nonce))

    def get_caller_principal(self, identity: UUID) -> str | None:
        """The principal bound to ``identity``, or ``None`` when unclaimed."""
        with self._lock:
            bound = self._caller_principals.get(identity)
        return bound[0] if bound is not None else None

    # ------------------------------------------------------------------
    # Effect-outcome records
    # ------------------------------------------------------------------

    def effect_begin(
        self,
        key: str,
        *,
        payload_digest: str,
        basis_members: Sequence[EffectBasisMember],
        owner: UUID,
        begun_at: float,
    ) -> EffectBeginAdmitted | EffectBeginRefused:
        """Record the intent to run the effect named by ``key``; see
        :meth:`EffectRecordStore.effect_begin
        <ccs.coordinator.registry_protocol.EffectRecordStore.effect_begin>`.
        The basis is compared with the records, and the ``unknown`` record
        inserted, in the hold that found no record, so of two racing begins
        exactly one is admitted and no writer lands between the compare and
        the admission. An admission reports ``durable=False``: the record
        lives as long as this instance, and a fresh one admits the same key
        again."""
        return self._begin_effect(key, payload_digest, basis_members, owner, begun_at, holder=None)

    def _begin_effect(
        self,
        key: str,
        payload_digest: str,
        basis_members: Sequence[EffectBasisMember],
        owner: UUID,
        begun_at: float,
        *,
        holder: LeaseHolder | None,
    ) -> EffectBeginAdmitted | EffectBeginRefused:
        """Both begins. The ``holder`` of a leased key is stored in the statement
        that stores its record, so an interrupt never leaves one without the
        other."""
        with self._lock:
            check_effect_key(key)
            check_payload_digest(payload_digest)
            basis = check_effect_basis_members(basis_members)
            check_effect_identity(owner, "owner")
            check_effect_timestamp(begun_at, "begun_at")
            stored = self._effect_records.get(key)
            stale = () if stored is not None else self._stale_effect_basis(basis)
            refused = decide_effect_begin(stored, payload_digest, stale_members=stale)
            # Library #623 will append this begin's decision-record entry
            # here, in this hold, whichever way it was decided; nothing is
            # appended today.
            if refused is not None:
                return refused
            record = EffectRecord(
                key=key,
                payload_digest=payload_digest,
                state=EFFECT_STATE_UNKNOWN,
                owner=owner,
                basis=basis,
                begun_at=begun_at,
            )
            admitted = EffectBeginAdmitted(record, durable=False)
            if holder is None:
                self._effect_records[key] = record
            else:
                self._effect_records[key], self._effect_holders[key] = record, holder
            return admitted

    def _stale_effect_basis(
        self, basis: tuple[EffectBasisMember, ...]
    ) -> tuple[EffectBasisMember, ...]:
        """The members of ``basis`` the records no longer back. The caller
        holds ``_lock``, which ``basis_rows`` re-enters, so the rows are read
        in the hold that applies the answer."""
        rows = self.basis_rows(*effect_basis_lookup(basis))
        generations = {row.artifact_id: self._records[row.artifact_id].owner_generation for row in rows}
        return stale_effect_basis_members(basis, rows, generations)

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
        """Record the outcome reconciled for ``key``; see
        :meth:`EffectRecordStore.effect_settle
        <ccs.coordinator.registry_protocol.EffectRecordStore.effect_settle>`.
        The record is read and replaced in one hold, so two settles never both
        land. A refusal writes nothing."""
        with self._lock:
            check_effect_key(key)
            check_effect_settle_inputs(settler, reconciler, settled_as, evidence_digest, settled_at)
            if key in self._effect_holders:
                return refuse_plain_settle_of_leased(
                    self._effect_records[key], settler=settler, reconciler=reconciler
                )
            answer = decide_effect_settle(
                self._effect_records.get(key),
                settler=settler,
                reconciler=reconciler,
                settled_as=settled_as,
                evidence_digest=evidence_digest,
                settled_at=settled_at,
            )
            if isinstance(answer, EffectSettled):
                self._effect_records[key] = answer.record
            return answer

    # -- leased effect keys --------------------------------------------------

    @property
    def offers_effect_leases(self) -> bool:
        """This store is private to its process, so ``False`` only in a forked
        child of it."""
        return self._effect_leases.made_here

    def _guard_effect_leases(self) -> None:
        # Before the lock: another thread may have held it at the fork.
        if not self.offers_effect_leases:
            raise EffectLeaseUnsupported(
                "this store was made by the process this one was forked from, which could hand on a key "
                "leased here; nothing was changed"
            )

    def serve_effect_leases(self) -> None:
        """See :meth:`EffectLeaseStore.serve_effect_leases
        <ccs.coordinator.registry_protocol.EffectLeaseStore.serve_effect_leases>`."""
        if not self.offers_effect_leases:
            return
        with self._lock:
            self._effect_leases.serve(
                {
                    key: holder
                    for key, holder in self._effect_holders.items()
                    if self._effect_records[key].state == EFFECT_STATE_UNKNOWN
                }
            )

    def _start_effect_leases(self) -> None:
        # The caller holds _lock.
        if not self._effect_leases.serving:
            self.serve_effect_leases()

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
        """See :meth:`EffectLeaseStore.effect_begin_leased
        <ccs.coordinator.registry_protocol.EffectLeaseStore.effect_begin_leased>`.
        The record and its holder are stored in one step."""
        self._guard_effect_leases()
        with self._lock:
            seconds = check_lease_seconds(lease_seconds, shortest=self._effect_leases.shortest_seconds)
            check_effect_identity(owner, "owner")
            attempt, holder = new_attempt(owner, takeovers=0, lease_seconds=seconds)
            self._start_effect_leases()
            answer = self._begin_effect(key, payload_digest, basis_members, owner, begun_at, holder=holder)
            if not isinstance(answer, EffectBeginAdmitted):
                return answer
            self._effect_leases.hold(key, holder)
            return replace(answer, attempt=attempt)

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
        """See :meth:`EffectLeaseStore.effect_settle_attempt
        <ccs.coordinator.registry_protocol.EffectLeaseStore.effect_settle_attempt>`.
        Decided and stored in one hold."""
        self._guard_effect_leases()
        with self._lock:
            digest = None if attempt_id is None else attempt_digest(check_attempt_id(attempt_id))
            holder = self._effect_holders.get(check_effect_key(key))
            if holder is None and digest is None:
                return self.effect_settle(
                    key,
                    settler=settler,
                    settled_as=settled_as,
                    evidence_digest=evidence_digest,
                    settled_at=settled_at,
                    reconciler=reconciler,
                )
            check_effect_settle_inputs(settler, reconciler, settled_as, evidence_digest, settled_at)
            self._start_effect_leases()
            stored = self._effect_records.get(key)
            refused = refuse_attempt_settle(
                stored,
                holder,
                settler=settler,
                reconciler=reconciler,
                attempt_sha256=digest,
                lease_left=lambda held: self._effect_leases.remaining(key, held),
            )
            if refused is not None:
                return refused
            settled = settled_effect_record(
                stored,
                settler=settler,
                settled_as=settled_as,
                evidence_digest=evidence_digest,
                settled_at=settled_at,
            )
            # The lease goes first: interrupted between the two, this must not
            # leave a settled key whose renewals are confirmed.
            self._effect_leases.drop(key)
            self._effect_records[key] = settled
            return EffectSettled(settled)

    def effect_takeover(
        self, key: str, *, taker: UUID, reconciler: UUID | None = None
    ) -> EffectTakenOver | EffectTakeoverRefused | EffectLeaseNotConfirmed:
        """See :meth:`EffectLeaseStore.effect_takeover
        <ccs.coordinator.registry_protocol.EffectLeaseStore.effect_takeover>`.
        Nothing here can end without an answer, so it always confirms one."""
        self._guard_effect_leases()
        with self._lock:
            check_effect_key(key)
            check_effect_identity(taker, "taker")
            if reconciler is not None:
                check_effect_identity(reconciler, "reconciler")
            self._start_effect_leases()
            stored = self._effect_records.get(key)
            former = self._effect_holders.get(key)
            try:
                refused = refuse_effect_takeover(
                    stored,
                    former,
                    taker=taker,
                    reconciler=reconciler,
                    lease_left=lambda held: self._effect_leases.start_takeover(key, held),
                )
                if refused is not None:
                    return refused
                attempt, holder = new_attempt(
                    taker, takeovers=former.takeovers + 1, lease_seconds=former.lease_seconds
                )
                self._effect_holders[key] = holder
                self._effect_leases.hold(key, holder)
            finally:
                self._effect_leases.end_takeover(key)
            return EffectTakenOver(stored, attempt)

    def effect_renew(
        self, key: str, *, attempt_id: str
    ) -> EffectLeaseRenewed | EffectRenewRefused | EffectLeaseNotConfirmed:
        """See :meth:`EffectLeaseStore.effect_renew
        <ccs.coordinator.registry_protocol.EffectLeaseStore.effect_renew>`.
        Takes the registry's lock only for a key whose lease is not held in
        memory, such as one that was settled or whose takeover did not finish."""
        check_effect_key(key)
        digest = attempt_digest(check_attempt_id(attempt_id))
        answer = renewed_from_memory(self._effect_leases, key, digest)
        if answer is not None:
            return answer
        with self._lock:
            self._start_effect_leases()
            holder = self._effect_holders.get(key)
            refused = refuse_effect_renew(self._effect_records.get(key), holder, digest)
            if refused is not None:
                return refused
            self._effect_leases.hold(key, holder)
            return EffectLeaseRenewed(holder.lease_seconds)

    def get_effect_record(self, key: str) -> EffectRecord | None:
        """The record for ``key``, or ``None`` for a key never begun here. A
        key no begin could record raises :class:`EffectInputInvalid`, as on
        SQLite."""
        with self._lock:
            check_effect_key(key)
            return self._effect_records.get(key)

    # ------------------------------------------------------------------
    # Transfer records (targeted grant handoff #185)
    # ------------------------------------------------------------------

    def transfer_grants(
        self,
        request: TransferRequest,
        *,
        tick: int = 0,
        now_unix: float | None = None,
    ) -> list[TransferGrantOutcome]:
        """The composite transfer; see :meth:`RegistryBase.transfer_grants`.

        One ``_lock`` hold covers the decisions and the apply. It STAGES: every
        path is decided first, every state-log entry is emitted next (rolling
        ``_seq`` back on a raise), and only then is anything mutated -- so a
        callback raise leaves the registry exactly as it was, the in-memory
        twin of the sqlite ROLLBACK (the ``commit_cas`` discipline)."""
        now = time.time() if now_unix is None else now_unix
        with self._lock:
            known = self._successor_known(request)
            staged = [
                (view, decide_transfer_grant(request, view, successor_known=known, now_unix=now))
                for view in (
                    self._transfer_view(artifact_id, holder)
                    for artifact_id, holder in request.holders.items()
                )
            ]
            emitted_here = 0
            try:
                for view, decision in staged:
                    if decision.move_holder:
                        emitted_here += self._emit_handoff_move(view, tick=tick)
            except Exception:
                self._seq -= emitted_here
                raise
            for view, decision in staged:
                self._apply_transfer(view, decision)
            return [decision.outcome for _view, decision in staged]

    def get_transfer_record(
        self, artifact_id: UUID
    ) -> tuple[TransferRecord, bool] | None:
        """The record and its liveness, read under one ``_lock`` hold."""
        with self._lock:
            slot = self._records.get(artifact_id)
            return self._transfer_read(slot) if slot is not None else None

    def set_transfer_status(
        self,
        artifact_id: UUID,
        status: str,
        *,
        counterparty: UUID | None = None,
        now_unix: float | None = None,
    ) -> None:
        """Write the label unconditionally; see
        :meth:`RegistryBase.set_transfer_status`."""
        require_storable_transfer_status(status)
        now = time.time() if now_unix is None else now_unix
        with self._lock:
            slot = self._records.get(artifact_id)
            if slot is None or slot.transfer is None:
                raise KeyError(f"no transfer record for artifact {artifact_id}")
            slot.transfer = replace(
                slot.transfer, status=status, counterparty=counterparty, updated_at=now
            )

    def evict_transfer_records(
        self, *, max_age_sec: float, now_unix: float | None = None
    ) -> int:
        """Drop not-live records older than ``max_age_sec``. In memory the age
        runs from the record's ``updated_at`` alone: the slot keeps no
        wall-clock stamp of the artifact's last update (the sqlite registry
        also weighs that one)."""
        now = time.time() if now_unix is None else now_unix
        cutoff = now - max_age_sec
        with self._lock:
            evicted = 0
            for slot in self._records.values():
                read = self._transfer_read(slot)
                if read is None:
                    continue
                record, live = read
                if not live and record.updated_at < cutoff:
                    slot.transfer = None
                    evicted += 1
            return evicted

    def _transfer_read(self, slot: ArtifactRecord) -> tuple[TransferRecord, bool] | None:
        """THE in-memory liveness helper: the slot's record judged
        against the slot's own artifact version. Every reader of liveness here
        -- the read, the composite transfer, the eviction -- goes through it.
        Caller holds ``_lock``."""
        if slot.transfer is None:
            return None
        return slot.transfer, transfer_record_live(slot.transfer, slot.artifact.version)

    def _transfer_view(self, artifact_id: UUID, holder: UUID) -> TransferPathView:
        """One path's facts for the decision. Caller holds ``_lock``."""
        slot = self._records.get(artifact_id)
        if slot is None:
            return TransferPathView(
                artifact_id=artifact_id,
                holder=holder,
                current_version=None,
                record=None,
                live=False,
                holder_state=None,
                other_write_holder=False,
            )
        read = self._transfer_read(slot)
        return TransferPathView(
            artifact_id=artifact_id,
            holder=holder,
            current_version=slot.artifact.version,
            record=read[0] if read is not None else None,
            live=read[1] if read is not None else False,
            holder_state=slot.state_by_agent.get(holder),
            other_write_holder=any(
                agent_id != holder and state in _M_OR_E_STATES
                for agent_id, state in slot.state_by_agent.items()
            ),
        )

    def _successor_known(self, request: TransferRequest) -> bool:
        """When the registry counts a successor as known: the caller
        resolved it, it has a bound principal, or it holds a grant row on some
        artifact (the library caller's arm -- a row in any state means the
        coordinator has seen the identity). Caller holds ``_lock``."""
        return (
            request.successor_known
            or request.successor in self._caller_principals
            or any(
                request.successor in slot.state_by_agent
                for slot in self._records.values()
            )
        )

    def _emit_handoff_move(self, view: TransferPathView, *, tick: int) -> int:
        """Emit the state-log entry for one path's INVALID move, before it is
        applied. Returns the ``_seq`` reservations made (0 or 1)."""
        slot = self._records[view.artifact_id]
        return self._emit_state_log(
            artifact_id=view.artifact_id,
            agent_id=view.holder,
            from_state=view.holder_state if view.holder_state is not None else MESIState.INVALID,
            to_state=MESIState.INVALID,
            trigger=HANDOFF_TRIGGER,
            tick=tick,
            version=slot.artifact.version,
            content_hash=None,
        )

    def _apply_transfer(self, view: TransferPathView, decision: TransferDecision) -> None:
        """Apply one decided path (cannot fail: dict writes only). The INVALID
        move reproduces :meth:`set_agent_state`'s leaving-M/E bookkeeping: the
        grant tick is dropped, and the epoch moves because the handoff trigger
        is in ``EPOCH_BUMP_TRIGGERS`` -- keyed on the set, as at that site, so
        the two can never disagree about which handoffs bump."""
        if decision.write is None:
            return
        slot = self._records[view.artifact_id]
        slot.transfer = decision.write
        if not decision.move_holder:
            return
        slot.state_by_agent[view.holder] = MESIState.INVALID
        if view.holder_state in _M_OR_E_STATES:
            slot.granted_at_tick_by_agent.pop(view.holder, None)
            if HANDOFF_TRIGGER in EPOCH_BUMP_TRIGGERS:
                slot.owner_generation += 1

    # ------------------------------------------------------------------
    # Workspace-checkpoint manifest store (WV plan Unit 2 / R1, R9)
    # ------------------------------------------------------------------

    def create_checkpoint(
        self,
        checkpoint: CheckpointRecord,
        members: Sequence[CheckpointMember],
    ) -> None:
        """Persist a checkpoint manifest atomically under ``_lock`` —
        the header (owner metadata included, same critical section: the
        in-memory mirror of the sqlite same-transaction rule) plus every member,
        or nothing. Parity with
        :meth:`SqliteArtifactRegistry.create_checkpoint`; divergent only on
        restart-survival (in-memory manifests are process-scoped).

        Fail-closed owner contract: an absent owner raises ``ValueError`` and
        nothing is stored. A duplicate ``checkpoint_id`` or duplicate member
        path raises ``ValueError`` with nothing stored (validated before the
        first insert — no partial manifest)."""
        if checkpoint.owner is None:
            raise ValueError(
                "create_checkpoint requires an owner: a checkpoint manifest "
                "without owner metadata is unrepresentable (fail-closed; the "
                "owner is provenance — who took it — and the restore "
                "registration's authorization reads the optional receiver "
                "instead)"
            )
        if checkpoint.registered_by is not None:
            raise ValueError(
                "create_checkpoint: a new manifest cannot arrive already "
                "registered — the registration claim is made only through "
                "claim_checkpoint_registration"
            )
        with self._lock:
            if checkpoint.checkpoint_id in self._checkpoints:
                raise ValueError(
                    f"create_checkpoint: duplicate checkpoint_id "
                    f"{checkpoint.checkpoint_id!r}"
                )
            member_by_path: dict[str, CheckpointMember] = {}
            for member in members:
                if member.member_path in member_by_path:
                    raise ValueError(
                        f"create_checkpoint: duplicate member path "
                        f"{member.member_path!r} in the manifest for checkpoint "
                        f"{checkpoint.checkpoint_id!r}"
                    )
                member_by_path[member.member_path] = member
            # Both dicts are written inside ONE lock hold, after every
            # validation passed — all rows land or none do (the in-memory
            # equivalent of the sqlite single transaction).
            self._checkpoints[checkpoint.checkpoint_id] = checkpoint
            self._checkpoint_members[checkpoint.checkpoint_id] = member_by_path

    def get_checkpoint(self, checkpoint_id: str) -> CheckpointRecord | None:
        """Return the checkpoint header, or ``None`` when unknown."""
        with self._lock:
            return self._checkpoints.get(checkpoint_id)

    def claim_checkpoint_registration(
        self, checkpoint_id: str, controller: UUID
    ) -> tuple[UUID, bool]:
        """First-claim-wins registration claim (#191) — read + set in one lock
        hold, so two concurrent claimants cannot both win. Returns ``(holder,
        newly_claimed)`` decided inside that lock hold; raises ``KeyError``
        for an unknown checkpoint. Parity with
        :meth:`SqliteArtifactRegistry.claim_checkpoint_registration`."""
        with self._lock:
            record = self._checkpoints.get(checkpoint_id)
            if record is None:
                raise KeyError(f"checkpoint {checkpoint_id!r} not in registry")
            if record.registered_by is not None:
                return record.registered_by, False
            self._checkpoints[checkpoint_id] = replace(
                record, registered_by=controller
            )
            return controller, True

    def list_checkpoints(self) -> list[CheckpointRecord]:
        """Return every checkpoint header, ordered by ``(created_at,
        checkpoint_id)`` (deterministic for the CLI ``list`` verb)."""
        with self._lock:
            return sorted(
                self._checkpoints.values(),
                key=lambda c: (c.created_at, c.checkpoint_id),
            )

    def get_checkpoint_members(self, checkpoint_id: str) -> list[CheckpointMember]:
        """Return the manifest's member rows ordered by ``member_path`` (empty
        list for an unknown checkpoint — :meth:`get_checkpoint` tells known from
        unknown)."""
        with self._lock:
            member_by_path = self._checkpoint_members.get(checkpoint_id, {})
            return [member_by_path[path] for path in sorted(member_by_path)]

    def set_checkpoint_restore_status(
        self, checkpoint_id: str, status: str, *, updated_at: float
    ) -> None:
        """Update the checkpoint-level restore status + its ``updated_at`` stamp.
        Raises ``KeyError`` for an unknown checkpoint (fail fast, no silent
        no-op). Frozen records are replaced, never mutated in place."""
        with self._lock:
            record = self._checkpoints.get(checkpoint_id)
            if record is None:
                raise KeyError(f"checkpoint {checkpoint_id!r} not in registry")
            self._checkpoints[checkpoint_id] = replace(
                record, restore_status=status, restore_updated_at=updated_at
            )

    def set_checkpoint_member_restore(
        self,
        checkpoint_id: str,
        member_path: str,
        *,
        restore_outcome: str | None,
        deleted_at_restore: float | None = None,
    ) -> None:
        """Record a member's restore progress: BOTH fields are written to the
        given values (a full member-restore-state write — a new restore run's
        first write for a member resets any prior run's delete record). Raises
        ``KeyError`` for an unknown (checkpoint, member) pair."""
        with self._lock:
            member = self._checkpoint_members.get(checkpoint_id, {}).get(member_path)
            if member is None:
                raise KeyError(
                    f"member {member_path!r} of checkpoint {checkpoint_id!r} "
                    f"not in registry"
                )
            self._checkpoint_members[checkpoint_id][member_path] = replace(
                member,
                restore_outcome=restore_outcome,
                deleted_at_restore=deleted_at_restore,
            )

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
        downgrade. ``restore_tier=None`` leaves the tier untouched. Raises
        ``KeyError`` for an unknown (checkpoint, member) pair."""
        with self._lock:
            member = self._checkpoint_members.get(checkpoint_id, {}).get(member_path)
            if member is None:
                raise KeyError(
                    f"member {member_path!r} of checkpoint {checkpoint_id!r} "
                    f"not in registry"
                )
            self._checkpoint_members[checkpoint_id][member_path] = replace(
                member,
                pin_state=pin_state,
                restore_tier=(
                    member.restore_tier if restore_tier is None else restore_tier
                ),
            )

    def adjust_checkpoint_pin_refcount(self, checkpoint_id: str, delta: int) -> int:
        """Atomically add ``delta`` to a checkpoint's pin refcount and return the
        new value (read + validate + write in one lock hold — two concurrent
        adjustments cannot lose an update). Raises ``KeyError`` for an unknown
        checkpoint and ``ValueError`` if the result would go negative (a release
        without a matching pin is a bookkeeping bug, fail-closed)."""
        with self._lock:
            record = self._checkpoints.get(checkpoint_id)
            if record is None:
                raise KeyError(f"checkpoint {checkpoint_id!r} not in registry")
            new_count = record.pin_refcount + delta
            if new_count < 0:
                raise ValueError(
                    f"pin refcount for checkpoint {checkpoint_id!r} would go "
                    f"negative ({record.pin_refcount} + {delta}); a release "
                    f"without a matching pin is a bookkeeping bug (fail-closed)"
                )
            self._checkpoints[checkpoint_id] = replace(
                record, pin_refcount=new_count
            )
            return new_count

    def _emit_state_log(
        self,
        *,
        artifact_id: UUID,
        agent_id: UUID,
        from_state: MESIState,
        to_state: MESIState,
        trigger: str,
        tick: int,
        version: int,
        content_hash: str | None,
    ) -> int:
        """Emit one ``state_log`` entry for the inlined CAS region. Returns 1 if
        ``_seq`` was bumped (0 if no state_log configured). On callback raise,
        decrements its own reservation and re-raises (mutation-then-log parity
        with :meth:`set_agent_state`)."""
        if self._state_log is None:
            return 0
        self._seq += 1
        entry = {
            "tick": tick,
            "artifact_id": str(artifact_id),
            "agent_id": str(agent_id),
            "agent_name": self._agent_names.get(agent_id) if self._agent_names is not None else None,
            "from_state": from_state.name,
            "to_state": to_state.name,
            "trigger": trigger,
            "version": version,
            "content_hash": content_hash,
            "sequence_number": self._seq,
            "instance_id": self._instance_id,
            "schema_version": CCS_STATE_LOG_SCHEMA_VERSION,
        }
        try:
            self._state_log(entry)
        except Exception:
            self._seq -= 1
            raise
        return 1

    def record_heartbeat(self, agent_id: UUID, now_tick: int) -> None:
        """Record an agent's heartbeat tick using max(prev, incoming) (R12 monotonicity)."""
        with self._lock:
            prev = self._heartbeat_by_agent.get(agent_id)
            if prev is None or now_tick > prev:
                self._heartbeat_by_agent[agent_id] = now_tick

    def last_heartbeat_tick(self, agent_id: UUID) -> int | None:
        """Return the last recorded heartbeat tick for an agent, if any."""
        with self._lock:
            return self._heartbeat_by_agent.get(agent_id)

    def record_last_reclamation(
        self, agent_id: UUID, artifact_id: UUID, trigger: str, tick: int
    ) -> None:
        """Record the most recent reclamation slot for an (agent, artifact) pair."""
        with self._lock:
            self._records[artifact_id].last_reclamation_by_agent[agent_id] = (trigger, tick)

    def get_last_reclamation(
        self, agent_id: UUID, artifact_id: UUID
    ) -> ReclamationSlot | None:
        """Return the most recent reclamation slot for an (agent, artifact) pair, if any."""
        with self._lock:
            record = self._records.get(artifact_id)
            if record is None:
                return None
            return record.last_reclamation_by_agent.get(agent_id)

    def granted_at_tick(self, agent_id: UUID, artifact_id: UUID) -> int | None:
        """Return the tick at which agent acquired its current M/E grant on artifact, if any."""
        with self._lock:
            record = self._records.get(artifact_id)
            if record is None:
                return None
            return record.granted_at_tick_by_agent.get(agent_id)

    def get_agent_transient(self, artifact_id: UUID, agent_id: UUID) -> TransientState | None:
        """Return transient state for one agent/artifact pair if present."""
        with self._lock:
            record = self._records.get(artifact_id)
            return record.transient_by_agent.get(agent_id) if record else None

    def set_agent_transient(
        self,
        artifact_id: UUID,
        agent_id: UUID,
        transient_state: TransientState,
        *,
        entered_tick: int,
    ) -> None:
        """Set transient state and entry tick for one agent/artifact pair."""
        with self._lock:
            self._records[artifact_id].transient_by_agent[agent_id] = transient_state
            self._records[artifact_id].transient_tick_by_agent[agent_id] = entered_tick

    def clear_agent_transient(self, artifact_id: UUID, agent_id: UUID) -> None:
        """Clear transient state and timestamp for one agent/artifact pair."""
        with self._lock:
            self._records[artifact_id].transient_by_agent.pop(agent_id, None)
            self._records[artifact_id].transient_tick_by_agent.pop(agent_id, None)

    def get_transient_map(self, artifact_id: UUID) -> dict[UUID, TransientState]:
        """Return copy of per-agent transient states for an artifact."""
        with self._lock:
            record = self._records.get(artifact_id)
            return dict(record.transient_by_agent) if record else {}

    def get_transient_tick(self, artifact_id: UUID, agent_id: UUID) -> int | None:
        """Return tick when agent entered transient state if present."""
        with self._lock:
            record = self._records.get(artifact_id)
            return record.transient_tick_by_agent.get(agent_id) if record else None

    def remove_artifact(self, artifact_id: UUID) -> None:
        """Remove artifact record and all associated state from registry."""
        with self._lock:
            self._records.pop(artifact_id, None)

    def valid_holders(self, artifact_id: UUID) -> list[UUID]:
        """Return agents that currently hold non-invalid entries."""
        with self._lock:
            record = self._records.get(artifact_id)
            if record is None:
                return []
            return [
                agent_id
                for agent_id, state in record.state_by_agent.items()
                if state != MESIState.INVALID
            ]

    def forget_agent(self, agent_id: UUID) -> int:
        """Forget an identity that has ended; see
        :meth:`RegistryBase.forget_agent`. One hold of the lock: every record
        is checked for a write grant before any is touched, so a refusal
        leaves them all as they were. This registry queues no notices."""
        with self._lock:
            for artifact_id, record in self._records.items():
                if record.state_by_agent.get(agent_id) in _M_OR_E_STATES:
                    raise forget_refusal(agent_id, artifact_id)
            removed = sum(_forget_on_record(record, agent_id) for record in self._records.values())
            self._heartbeat_by_agent.pop(agent_id, None)
            return removed


if TYPE_CHECKING:
    # Static conformance assertion (Phase 1, zero runtime change): a type checker
    # rejects this if ``ArtifactRegistry`` ever drifts from the ``RegistryBase``
    # contract the service layer depends on. Structural (no runtime inheritance);
    # no import cycle (registry_protocol imports only domain types).
    from .registry_protocol import RegistryBase

    def _conforms(r: ArtifactRegistry) -> RegistryBase:
        return r
