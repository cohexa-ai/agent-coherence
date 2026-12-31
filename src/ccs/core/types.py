# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Core domain dataclasses for artifact coherence."""

from __future__ import annotations

import hashlib
import math
from dataclasses import dataclass, field
from typing import Literal, Mapping, Optional
from uuid import UUID, uuid4

from .basis import EffectBasisMember
from .exceptions import (
    EFFECT_ATTEMPT_SETTLE_REFUSAL_REASONS,
    EFFECT_BASIS_STALE_REASON,
    EFFECT_BEGIN_REFUSAL_REASONS,
    EFFECT_NOT_FOUND_REASON,
    EFFECT_OWNER_LIVE_REASON,
    EFFECT_RENEW_REFUSAL_REASONS,
    EFFECT_SETTLE_REFUSAL_REASONS,
    EFFECT_TAKEOVER_REFUSAL_REASONS,
    EffectInputInvalid,
)
from .states import MESIState, TransientState
from .substrate import SHA256_HEX_RE


@dataclass(frozen=True)
class Artifact:
    """Named shared artifact tracked by the coherence coordinator."""

    id: UUID = field(default_factory=uuid4)
    name: str = ""
    version: int = 0
    content_hash: Optional[str] = None
    size_tokens: Optional[int] = None
    depends_on: tuple[UUID, ...] = ()


@dataclass(frozen=True)
class ArtifactCacheEntry:
    """Per-agent cached view of one artifact."""

    artifact_id: UUID
    state: MESIState
    local_version: int
    access_count: int = 0
    acquired_at_tick: int = 0
    expires_at_tick: Optional[int] = None
    transient_state: Optional[TransientState] = None
    transient_entered_tick: Optional[int] = None


@dataclass(frozen=True)
class ConflictDetail:
    """Typed result of an optimistic-concurrency commit that did NOT mutate.

    Returned (never raised) by the registry ``commit_cas`` primitive and the
    service ``commit_cas`` orchestration when a compare-and-swap loses the
    race. The retry-eligible reasons:

    - ``"version_mismatch"`` — the caller's ``expected_version`` is *behind*
      the registry's current version (another writer committed first). Two
      concurrent OCC writers (both SHARED) are arbitrated here: the serialized
      transaction lets the first win and the second observes this.
    - ``"other_holder"`` — the version matched, but a *pessimistic* peer holds
      MODIFIED or EXCLUSIVE during the OCC compute window (OCC-vs-pessimistic
      coexistence guard). Not how two OCC writers are arbitrated.
    - ``"stale_read_generation"`` — the version matched and no peer holds M/E,
      but the committer's CAPTURED read_generation was superseded by a sweep
      reclamation — the read-generation fence (Piece #2). Only the generation
      catches this; version-CAS cannot (the version is unchanged on a
      no-successor reclaim). An absent read_generation is NOT this conflict
      (a plain OCC writer is arbitrated by version-CAS).
    - ``"epoch_stale"`` / ``"epoch_required"`` — the coordinator epoch the
      commit names is behind the store's, or it names none where one is
      required. Decided last, when every other check has passed. Only a
      registry that declares that it compares the number returns either
      (``compares_coordinator_epoch``): the Postgres registry does.

    All are retry-eligible (re-read → recompute → retry). ``current_version``
    is the registry's authoritative version at the point the conflict was
    detected, so the caller can re-seed its retry. Corruption
    (``expected_version > current``) is signalled separately (it is never a
    ``ConflictDetail``) and the service layer raises ``CoherenceError`` for it.

    ``captured_generation`` is the committer's recorded read_generation and
    ``owner_generation`` the artifact's, both read from the snapshot the
    refusal was decided against, for every reason. Both are ``None`` exactly
    when the committer has no recorded read_generation. ``captured <
    owner`` means a write claim on the artifact ended without a version move
    after the committer's claim was recorded; the reason, not the pair, says
    why this commit lost, and no ordering between the two is guaranteed.
    Keyword-only so positional construction is unchanged; out of repr so a
    message that embeds one is unchanged; compared, so an exact assertion
    sees a dropped or over-filled pair.

    ``named_epoch`` and ``store_epoch`` are the coordinator epoch the commit
    named, ``None`` when it named none, and the store's own, both in decimal.
    Only the two epoch reasons carry them, in the same way.
    """

    reason: Literal[
        "version_mismatch", "other_holder", "stale_read_generation", "epoch_stale", "epoch_required"
    ]
    current_version: int
    captured_generation: Optional[int] = field(default=None, kw_only=True, repr=False)
    owner_generation: Optional[int] = field(default=None, kw_only=True, repr=False)
    named_epoch: Optional[str] = field(default=None, kw_only=True, repr=False)
    store_epoch: Optional[str] = field(default=None, kw_only=True, repr=False)


@dataclass(frozen=True)
class CasCorruption:
    """Typed registry signal that an OCC compare-and-swap saw an impossible
    state: ``expected_version > current_version``.

    A correct single-coordinator system cannot produce this — an honest writer
    only ever observes a version ≤ the current one. It indicates corruption or
    a second coordinator writing the same store. Kept DISTINCT from
    ``ConflictDetail`` (a retry-eligible conflict) so the service layer can map
    it to a non-retryable ``CoherenceError`` (plan R2). The registry returns
    this sentinel rather than raising so all in-transaction outcomes are typed
    returns and the ``BEGIN IMMEDIATE`` region stays a single clean commit path.
    """

    current_version: int


@dataclass(frozen=True)
class EpochClaim:
    """What a commit says about the coordinator epoch of the view it rests on.

    ``token`` is the number the client was answered with and sent back, as it
    arrived, or ``None`` when it sent none. ``required`` is the coordinator's
    own rule, never the request's: whether a commit without one is refused.
    Handed only to a registry that declares that it compares the two."""

    token: Optional[str] = None
    required: bool = False


@dataclass(frozen=True)
class MultiCommitResult:
    """The WIN aggregate of an atomic multi-artifact publish (SB-18 / commit_all).

    Returned (never raised) by the registry ``commit_all`` primitive when EVERY
    member of the write-set committed as one unit. ``versions`` maps each
    artifact id to its NEW (post-bump) version — the N-artifact analog of
    ``CasResult``'s single ``version``. ``invalidated`` maps each member artifact id
    to the peer agent ids whose cached views that member's commit invalidated — the
    caller (the service) builds one ``InvalidationSignal`` per (artifact, peer) and
    publishes them to the event bus AFTER the apply commits, never mid-batch
    (broadcast-after-commit). All-or-nothing: a ``MultiCommitResult`` means every
    member advanced; a partial batch is never a reachable outcome
    (``NoPartialPublish``, ``AtomicPublish.tla``). The registry return carries no
    ``coordinator_epoch`` — the service stamps that onto the wire response, exactly
    as the single-artifact CAS path does.
    """

    versions: Mapping[UUID, int]
    invalidated: Mapping[UUID, tuple[UUID, ...]]


@dataclass(frozen=True)
class MultiCommitConflict:
    """The all-or-nothing HELD aggregate of an atomic multi-artifact publish
    (SB-18 / commit_all).

    Returned (never raised) by the registry ``commit_all`` primitive when ANY
    member of the write-set was blocked, so ZERO members were mutated (the
    all-or-nothing bail). ``per_artifact`` names each FAILING member's own typed
    :class:`ConflictDetail` reason (``version_mismatch`` / ``other_holder`` /
    ``stale_read_generation``) independently — one held vector can fail different
    members for different reasons in a single call, so the aggregate carries a
    typed per-member reason map, never a flattened prose message (the
    typed-signal-not-substring house rule). The caller re-reads the named members
    at their ``current_version`` and re-publishes.

    Promoted from the frozen paper design's ``_PaperMultiCommitConflict``
    (``tests/test_sb18_non_foreclosure.py``) — same shape, composing the shipped
    ``ConflictDetail`` verbatim.
    """

    per_artifact: Mapping[UUID, ConflictDetail]


@dataclass(frozen=True)
class CommitAllEntry:
    """One member of an atomic multi-artifact publish write-set (SB-18 /
    commit_all). The per-artifact analog of ``commit_cas``'s keyword args —
    a single-shot version-checked comparand the caller supplies; the primitive
    NEVER re-reads or re-derives it (the split-comparand discipline).

    ``must_be_new`` says that the artifact may have no recorded content yet. A
    version cannot say it: a path is registered at version 1 without content,
    and the first content recorded for it leaves the version at 1. The member
    is refused as a ``version_mismatch`` once the row has any.
    """

    expected_version: int
    content_hash: str
    size_tokens: int | None = None
    content: bytes | str | None = None
    must_be_new: bool = False


@dataclass(frozen=True)
class WorkspaceRestoreWrite:
    """One WRITTEN file member handed to the restore-registration step (WV
    plan Unit 5 / R4–R5).

    Hash-only by construction: the coordinator registration of a restore is
    METADATA — ``fingerprint`` (the captured sha-256 the leg re-imposed on the
    substrate) is the only content-shaped field, and no variant of this entry
    ever carries bytes. ``member_path`` doubles as the coordinator artifact
    NAME (``resolve_or_register``'s key), which is how the registration
    resolves — never mints — content-carrying identity.
    """

    member_path: str
    fingerprint: str


@dataclass(frozen=True)
class WorkspaceRegistrationResult:
    """The typed terminal answer of one restore-registration call (WV plan
    Unit 5 / R4–R5) — ``CoordinatorService.register_workspace_restore``.

    A typed RETURN, never an exception (the ``ConflictDetail`` discipline).
    ``status`` is one of the closed
    :data:`ccs.core.exceptions.WORKSPACE_REGISTRATION_STATUSES` (matched by
    identity):

    - ``committed`` — the ``commit_all`` batch landed all-or-nothing:
      ``versions`` maps each registered member path to its NEW coordinator
      version (strictly greater than the pre-registration version — restore is
      a forward commit carrying old bytes, never a decrement) and ``signals``
      carries one :class:`InvalidationSignal` per (member, invalidated peer)
      for broadcast-after-commit;
    - ``empty_write_set`` — nothing needed a commit (every write was already
      registered — ``skipped`` names the hash-identical members — or the
      caller handed no writes): **``commit_all`` was never called** (it raises
      on an empty write-set, by contract);
    - ``refused`` — the batch was HELD: NOTHING committed (all-or-nothing) and
      ``refused`` names each failing member's own typed
      :class:`ConflictDetail` (``version_mismatch`` / ``other_holder`` /
      ``stale_read_generation`` — the last is the read-generation fence
      rejecting a superseded controller's late apply).

    ``skipped`` members were already registered at the manifest fingerprint
    (the artifact's current ``content_hash`` equals the write's fingerprint):
    the idempotency filter that makes crash-resumed registration exactly-once
    — a re-run of an already-landed registration re-answers without a second
    version bump. No commit invalidates the readers of such a member, so its
    reads end here unless the member is recorded ``restored``, which ended them:
    ``signals`` carries those too, under every status.

    ``retry_of_own_registration`` (#191) is ``True`` when this controller had
    already claimed the checkpoint's registration before this call — the call
    is a retry of its OWN registration, so an ``empty_write_set`` with
    ``skipped`` members reads "I registered this", never "someone else did".
    A registration claimed by a DIFFERENT controller never reaches a result:
    it is refused ``already_registered`` (:class:`~ccs.core.exceptions.
    CheckpointRegistrationRefused`).
    """

    checkpoint_id: str
    status: str
    detail: str
    versions: Mapping[str, int] = field(default_factory=dict)
    skipped: tuple[str, ...] = ()
    signals: tuple["InvalidationSignal", ...] = ()
    refused: Mapping[str, ConflictDetail] = field(default_factory=dict)
    retry_of_own_registration: bool = False


@dataclass(frozen=True)
class VersionedContent:
    """A successfully resolved retained version (plan item N v1, Unit 4 / R5).

    The WIN return of :meth:`CoordinatorService.read_at_version` — a typed
    return (the ``ConflictDetail`` discipline), never an exception. Carries the
    exact retained body and the forensic metadata a consumer needs:

    - ``content`` is the registry-committed body with its ORIGINAL Python type
      (``str`` for a TEXT row, ``bytes`` for a BLOB row — the sqlite
      affinity-NONE column round-trips by value; the in-memory record stores the
      body as-supplied). It is "the content the registry committed", not what
      reached any client's disk (the watchdog-ack honesty boundary).
    - ``captured_at`` is the wall-clock ``time.time()`` capture timestamp — kept
      on the success surface because forensic consumers need it (omitting it
      would bake a surface change into the first consumer's contract) and it is
      also the T-expiry reference.
    - ``coordinator_epoch`` is the epoch the registry answered under, stamped
      on every answer: a random label of the store on SQLite and in memory, and
      on Postgres the tenant's number, which only rises and does not name the
      store.

    The current version is never served here (``read_at_version`` rejects
    ``version == current`` with ``current_version``): this is a HISTORY surface.
    """

    artifact_id: UUID
    version: int
    content: str | bytes
    captured_at: float
    coordinator_epoch: str


@dataclass(frozen=True)
class VersionedReadRejection:
    """A typed read-at-version rejection (plan item N v1, Unit 4 / R5).

    The non-WIN return of :meth:`CoordinatorService.read_at_version` — a typed
    return (the ``ConflictDetail`` discipline), never an exception. ``reason`` is
    exactly one of the six wire-stable constants in
    :mod:`ccs.core.exceptions` (:data:`~ccs.core.exceptions.READ_AT_VERSION_REASONS`);
    consumers match with ``==`` against that set, never on a human message.

    **Carries NO content, NO content hash, NO body material** — only the reason,
    the requested/current versions, and the epoch. This is enforced by a test
    that pins the exact field set: a rejection is the one surface that must never
    leak bytes (e.g. an ``epoch_mismatch`` from a different store-incarnation, or
    a ``future_version`` that hints at a second coordinator), so the dataclass
    structurally cannot.

    Field semantics:

    - ``current_version`` is the registry's authoritative current version at the
      point the reason was decided, or ``None`` when it genuinely cannot be known
      (``unknown_artifact`` — there is no current version for a missing
      artifact). The single-scope read means a racing commit cannot mislabel it.
    - ``coordinator_epoch`` is the epoch the registry answered under, as on
      :class:`VersionedContent` — ALWAYS populated (``str``, never ``None``): the
      registry always has one, even for ``unknown_artifact`` (the artifact may be
      missing; the store is not).
    """

    reason: str
    artifact_id: UUID
    requested_version: int
    current_version: int | None
    coordinator_epoch: str


@dataclass(frozen=True)
class SnapshotSession:
    """A consistent multi-artifact snapshot session (SB-17 / TX-1, Unit 2 / R1).

    The WIN return of :meth:`CoordinatorService.begin_session` — a frozen value
    object (the ``VersionedContent`` typed-return discipline) that pins a
    coherent CUT of the read-set: a ``{artifact_id: version}`` vector captured at
    ONE linearization point so no peer commit is *partially* visible within the
    set (no cross-artifact read skew). The capture is non-mutating (it mints no
    MESI grant and captures no ``read_generation`` — a reader is not an owner).

    **R11 BINDING CONSTRAINT — the cut is an INSPECTABLE per-artifact map, NOT
    an opaque handle.** ``cut`` exposes every pinned ``(artifact_id, version)``
    pair by design: the paper SB-18 atomic multi-publish signature
    (``commit_all(session_token, writes) -> MultiCommitResult``) is constructible
    from v1 *only* because each artifact's ``expected_version`` can be read out
    of this map. An opaque token that hid the per-artifact versions would leave
    SB-18 no public way to obtain the expected-versions vector → foreclosed.
    Unit 2 freezes this inspectable shape; Unit 9's harness re-checks it
    mechanically. Do NOT replace ``cut`` with an opaque handle.

    Field semantics:

    - ``session_token`` is the server-minted, owner-bound session identity
      (``secrets.token_urlsafe``; R13). It is NOT a snapshot handle — the cut is
      carried inspectably in ``cut`` — it identifies the SESSION (for later
      ``session.read`` / ``session.commit`` / heartbeat / release calls) and is
      bound to the creating caller's identity at mint time.
    - ``cut`` is the pinned version-vector ``{artifact_id: version}`` — the
      consistent cut, one entry per read-set member, captured atomically. This is
      the load-bearing inspectable surface (see the R11 note above).
    - ``coordinator_epoch`` is the epoch the cut was captured under, as on
      :class:`VersionedContent` (a durable sqlite session survives restart only
      within the same epoch; an in-memory session does not survive at all — R6).
    - ``retain_versions`` is the deployment branch indicator: ``True`` when the
      store retains bodies durably (the LAZY serve branch — Unit 3 serves pinned
      bytes from ``artifact_versions``); ``False`` for the ``content=None`` /
      retention-off ICP (the EAGER serve branch is resolved at the serve layer
      in Unit 3, not here). Unit 2 records the branch; it captures the
      version-MAP only and does NOT capture bytes in the coordinator.
    """

    session_token: str
    cut: Mapping[UUID, int]
    coordinator_epoch: str
    retain_versions: bool


@dataclass(frozen=True)
class DataPlaneDeferredRead:
    """A pinned-version read the COORDINATOR cannot serve bytes for — the bytes
    live in the data plane (SB-17 / TX-1, Unit 3 / R2, the EAGER branch).

    The honest, typed signal of :meth:`CoordinatorService.session_read` when the
    session pins a real version but the coordinator holds NO body for it: the
    ``retain_versions=False`` / ``commit_cas(content=None)`` ICP, where bodies
    are never persisted in ``artifact_versions`` and the canonical bytes live in
    the CoherentVolume data plane. This is NOT an error and NOT a crash — it
    carries the pinned ``version`` + ``coordinator_epoch`` (+ ``content_hash`` if
    the registry knows it) so the caller can fetch the exact pinned bytes from
    the data plane. The actual data-plane byte serve is **Unit 6
    (CoherentVolume)** — this result is the boundary signal "coordinator pinned
    the version; ask the data plane for the bytes."

    **Carries NO body** by type (mirrors the :class:`VersionedReadRejection`
    no-leak discipline): only the pinned coordinates a data-plane fetch needs.
    The distinction from a rejection is deliberate — a rejection means "no valid
    pin"; this means "valid pin, bytes elsewhere".

    Field semantics:

    - ``artifact_id`` / ``version`` are the PINNED coordinates (the cut entry),
      not the current ones — the data plane must be asked for exactly this
      version's bytes.
    - ``content_hash`` is the pinned version's hash when the registry knows it
      (the artifact metadata carries a hash even when the body is not retained),
      else ``None`` — a hint the data-plane fetch can verify against; never a
      body.
    - ``coordinator_epoch`` is the epoch at this read, not at the cut, as on
      :class:`VersionedContent`.
    """

    artifact_id: UUID
    version: int
    content_hash: str | None
    coordinator_epoch: str


@dataclass(frozen=True)
class SessionReadRejection:
    """A typed :meth:`CoordinatorService.session_read` rejection (SB-17 / TX-1,
    Unit 3 / R2) — never a live-HEAD fall-through.

    The non-serve return when the call cannot be honored against a valid pin: a
    typed RETURN (the ``ConflictDetail`` / ``VersionedReadRejection`` discipline),
    never an exception and NEVER the current bytes served as if pinned. ``reason``
    is exactly one of the wire-stable constants in
    :data:`~ccs.core.exceptions.SESSION_READ_REASONS`; consumers match with
    ``==``, never on a human message.

    The reasons (Unit 5 ADDED the heartbeat-liveness ``session_invalidated`` axis):

    - ``session_not_found`` — the ``session_token`` has no pinned cut AND does not
      look like a server-minted token (a genuinely-never-opened / malformed
      token). Kept reachable additively as the clearly-bogus-token signal.
    - ``session_invalidated`` (Unit 5) — the pins are UNAVAILABLE for a token that
      was, or still structurally looks like, a real session: reaped by the
      session-liveness sweep (stale heartbeat), GC-raced, or wiped by an in-memory
      coordinator restart. Fails CLOSED here so a previously-valid token is NEVER
      served live HEAD as if still pinned (the post-restart-unknown safety case).
    - ``artifact_not_in_cut`` — the token IS a live session, but ``artifact_id``
      was not in its captured read-set. Reading an un-pinned artifact mid-session
      is out of scope (a session wanting fresh data starts a new session); it is
      rejected here, NOT served from live HEAD.

    **Carries NO body** by type (the no-leak discipline): only the reason, the
    artifact id, and the epoch. ``coordinator_epoch`` is ALWAYS populated.
    """

    reason: str
    artifact_id: UUID
    coordinator_epoch: str


@dataclass(frozen=True)
class SessionCommitRejection:
    """A typed :meth:`CoordinatorService.session_commit` VALIDATION rejection
    (SB-17 / TX-1, Unit 4 / R3) — never a silent fall-through.

    Returned (never raised) when the commit cannot even be ATTEMPTED against a
    valid pin: the token has no live cut, or the artifact was not in the captured
    read-set. It is the pre-commit gate ONLY — it is NOT how an OCC outcome is
    surfaced. The OCC taxonomy is preserved byte-for-byte from the shipped
    ``commit_cas``:

    - a lost race → the shipped :class:`ConflictDetail` (``version_mismatch`` /
      ``other_holder`` / ``stale_read_generation``), returned UNCHANGED;
    - corruption (``expected_version > current``) → a RAISED ``CoherenceError``
      (the service maps the registry's :class:`CasCorruption` sentinel), never a
      rejection.

    ``reason`` is exactly one of :data:`~ccs.core.exceptions.SESSION_COMMIT_REASONS`
    (the SAME token/pin vocabulary as :class:`SessionReadRejection`); consumers
    match ``reason == CONSTANT``, never on a human message.

    - ``session_not_found`` — the ``session_token`` has no pinned cut (unknown,
      never opened, or released; an in-memory restart also lands here until the
      Unit-5 liveness taxonomy splits it).
    - ``artifact_not_in_cut`` — the token IS a live session, but ``artifact_id``
      was not in its captured read-set. Committing an un-pinned artifact is out
      of scope (a session commits only against what it pinned).

    **Carries NO body** by type (the no-leak discipline shared with
    :class:`SessionReadRejection`): only the reason, the artifact id, and the
    epoch. ``coordinator_epoch`` is ALWAYS populated.
    """

    reason: str
    artifact_id: UUID
    coordinator_epoch: str


@dataclass(frozen=True)
class EffectHeld:
    """The effect-gate RE-VALIDATE step found the read-set moved — the effect was
    NOT fired (SB-17 / TX-1, Unit 6 / EO-5).

    The non-fire return of :meth:`CoordinatorService.effect_gate`: between
    ``begin_session`` (the pin) and the effect boundary, at least one read-set
    member's CURRENT version no longer equals its pinned version, so firing would
    act on stale input — or, in ATOMIC mode, the registry refused the commit
    (``conflict`` set; see that field). The gate HOLDS — it never fires an
    escaping effect and never lets the atomic commit land — and returns this
    typed value. NEVER an exception (the ``ConflictDetail`` discipline), and
    NEVER a partial fire.

    Recovery is to open a NEW session, re-read the fresh cut, re-decide, and
    re-gate — exactly like a ``version_mismatch`` HELD; the dead decision is not
    retry-eligible in place (its inputs changed underneath it).

    Field semantics:

    - ``moved`` is the per-artifact drift map ``{artifact_id: (pinned, current)}``
      for EVERY read-set member whose current version diverged from its pin — the
      full set, not just the first, so the caller can see the whole blast radius
      of the change it raced. ``current`` is ``None`` when the artifact vanished
      under the live pin (a deleted/GC-raced member is also "moved" — it can no
      longer be proven unchanged, so the gate holds fail-closed).
    - ``conflict`` is populated ONLY for the ATOMIC (``session.commit``) mode when
      the commit lost its OCC race AT the pinned base — the shipped
      :class:`ConflictDetail`, carried through verbatim so the caller sees the
      same taxonomy a bare ``session_commit`` would surface. It is ``None`` for
      an escaping-effect HELD (no commit was attempted) and for an atomic HELD
      caught at the pre-commit re-validate (``moved`` populated, no CAS attempted).
      With ``conflict.reason == "other_holder"`` (a peer holds the target, so no
      version changed) ``moved`` can be empty: nothing moved, but the commit
      could not land.
    - ``coordinator_epoch`` is the epoch the gate was evaluated under, as on
      :class:`VersionedContent`.
    """

    moved: Mapping[UUID, "tuple[int, int | None]"]
    coordinator_epoch: str
    conflict: Optional["ConflictDetail"] = None


@dataclass(frozen=True)
class EffectFired:
    """The effect-gate fired the effect — the read-set was unchanged AS OF the
    re-validate point (SB-17 / TX-1, Unit 6 / EO-5).

    The fire return of :meth:`CoordinatorService.effect_gate`. Its guarantee is
    mode-dependent and stated honestly (EO-5 / EO-7):

    - **ATOMIC mode** (the effect IS ``session.commit``): the whole read-set was
      re-validated and the commit rode the shipped ``commit_cas`` at the pinned
      base under one hold of the coordinator's locks, so for every writer using
      the same registry instance "unchanged" and "fire" are one atomic event —
      there is NO window. (A second read-write handle on the same SQLite store,
      which would be outside that hold, is refused at open where ``flock``
      exists (#453); see :meth:`CoordinatorService.effect_gate`.) ``commit``
      carries the ``(updated_artifact, signals)`` WIN tuple.
    - **ESCAPING mode** (the effect is a non-commit side effect — deploy / charge
      / click — a caller-supplied callable): the gate re-validated the whole
      vector and THEN fired the callable. The guarantee is "the read-set was
      unchanged **as of the re-validate point**", NOT "as of the fire point": a
      peer can commit a read-set member in the residual RE-VALIDATE→FIRE window,
      after the check passed but before the callable ran. The gate gates pre-fire
      and NEVER rolls back (EO-7), so this window is unclosable for escaping
      effects and is NOT claimed away. ``result`` carries whatever the callable
      returned (or ``None``).

    Field semantics:

    - ``revalidated_cut`` is the per-artifact version map ``{artifact_id: version}``
      proven equal to the pin at the re-validate point — the exact vector the fire
      decision was justified against.
    - ``commit`` is the ``session.commit`` WIN tuple in ATOMIC mode, else ``None``.
    - ``result`` is the escaping callable's return value in ESCAPING mode, else
      ``None``.
    - ``coordinator_epoch`` mirrors the other session results.
    """

    revalidated_cut: Mapping[UUID, int]
    coordinator_epoch: str
    commit: Optional["tuple[Artifact, list[InvalidationSignal]]"] = None
    result: object = None


@dataclass(frozen=True)
class InvalidationSignal:
    """Lightweight invalidation signal sent to agents.

    ``victim_agent_id`` identifies the peer invalidated by an in-tree
    coordinator or simulation operation. It lets callers that need side
    effects for the displaced holder use the result produced by that operation.

    ``victim_state`` records the victim's state immediately before
    invalidation. Consumers that surface write-grant preemption notices use it
    to distinguish M/E victims from shared readers, which have no write grant
    to report. It remains optional for compatibility with older signal
    producers and manually constructed signals.
    """

    artifact_id: UUID
    new_version: int
    issued_at_tick: int
    issuer_agent_id: UUID
    victim_agent_id: UUID | None = None
    victim_state: MESIState | None = None


@dataclass(frozen=True)
class EndedReads:
    """What ending the reads of one restored file did.

    ``version`` is the file's recorded version, ``None`` when the coordinator
    has no record of the file; a caller about to write passes it back as
    ``if_version`` afterwards. ``signals`` names each session whose read ended.
    """

    version: int | None = None
    signals: tuple[InvalidationSignal, ...] = ()


@dataclass(frozen=True)
class FetchRequest:
    """Request to fetch canonical artifact content/version."""

    artifact_id: UUID
    requesting_agent_id: UUID
    requested_at_tick: int


@dataclass(frozen=True)
class FetchResponse:
    """Fetch response containing granted state and content payload."""

    artifact_id: UUID
    version: int
    content: str
    state_grant: MESIState


@dataclass(frozen=True, kw_only=True)
class FenceComparands:
    """Everything the effect fence classifies, as ONE named, frozen value.

    The input to :func:`ccs.core.fence.classify_hold` — the branch table that
    decides whether an irreversible effect may still fire. Both surfaces that
    ask that question build one of these: the in-process wrapper
    (``adapters.effect_gate``) and the coordinator route that answers the same
    question over HTTP. One object, not eight positionals: two ints, two optional
    ints and four bools in a row is a transposition hazard, and this is the one
    path in the product where a silently swapped pair IS the lost update the
    fence exists to prevent. ``kw_only`` makes the swap unexpressible rather
    than merely unlikely, and NO field carries a default — a caller that
    forgets the grant state must fail at construction, naming the field it
    omitted, instead of silently gating on a fabricated "nothing was wrong".

    Field names come from the PROTOCOL, not from either caller's internals, so
    core never acquires volume-shaped vocabulary and the adapter stays the only
    place a private ``_last_read_*`` attribute is read:

    - ``expected_version`` / ``current_version`` — the value comparand:
      "is this still the version the decision was derived from". ``0`` is the
      "could not resolve" SENTINEL on either side (a degraded or pre-fence
      coordinator), never a comparable value; ``current_version is None`` means
      the input VANISHED between capture and re-validate.
    - ``expected_generation`` / ``current_generation`` — the authority
      comparand: "is the grant it was read under still standing". ``None`` is
      the sentinel for "the coordinator confirmed no generation" and is NEVER
      coerced to ``0``, which is a REAL generation. A sweep reclamation moves
      this pair while the version stays put — the drift a version-only check
      structurally cannot see.
    - ``read_refused`` — the coordinator REFUSED the re-validate read
      (strict-mode deny). A distinct, recoverable answer, and on the strict
      path it is how a sweep reclaim actually reaches a client.
    - ``split_pair`` — the coordinator refused the re-validate read BECAUSE
      the bytes are not the content it records at that version (the deny
      carried ``hash_differs``): the split pair a version-checked read
      refuses. Its recovery differs from a plain refusal's, since a reacquire
      does not record the bytes on disk; only a write does.
    - ``grant_did_not_stand`` — the re-validate read was served WITHOUT a
      standing grant. A peer's pessimistic write-acquire preempts a holder
      while moving NEITHER comparand (no commit yet, and ``trigger="write"``
      is outside ``EPOCH_BUMP_TRIGGERS``), so this is the only leg that sees it.
    - ``content_claim_present`` — the coordinator records SOME content claim
      for this artifact (see
      :func:`ccs.core.fence.coordinator_holds_content_claim`). ``False`` means
      it holds no hash at all and therefore cannot vouch that the bytes in hand
      are the content at the version it reports.
    """

    expected_version: int
    current_version: int | None
    expected_generation: int | None
    current_generation: int | None
    read_refused: bool
    split_pair: bool
    grant_did_not_stand: bool
    content_claim_present: bool



# ---------------------------------------------------------------------------
# Targeted grant handoff (#185): the transfer record's status
# vocabulary and the two typed outcomes the handoff answers with.
# ---------------------------------------------------------------------------
#
# The status a transfer record carries. Wire-stable constants matched by
# identity (add, never rename). A status is a LABEL, not liveness: a record is
# live while the artifact's version still equals the version at transfer and
# the status is neither declined nor withdrawn, whatever else it says.
#
# - ``pending`` -- the transfer landed; the successor has not acted.
# - ``completed`` -- the successor acquired, won a compare-and-swap, or accepted.
#   Completion alone never lifts the giver's fence.
# - ``declined`` -- the successor declined; the fence is off.
# - ``withdrawn`` -- the giver withdrew; the fence is off.
# - ``overtaken`` -- a third session acquired or won a compare-and-swap; the
#   record names it as the counterparty.
# - ``superseded`` -- the giver transferred the path again. No stored row
#   carries it: the replacing record's cause records the supersession, and a
#   re-sent superseded transfer answers this status.
TRANSFER_STATUS_PENDING = "pending"
TRANSFER_STATUS_COMPLETED = "completed"
TRANSFER_STATUS_DECLINED = "declined"
TRANSFER_STATUS_WITHDRAWN = "withdrawn"
TRANSFER_STATUS_OVERTAKEN = "overtaken"
TRANSFER_STATUS_SUPERSEDED = "superseded"
TRANSFER_STATUSES: frozenset[str] = frozenset(
    {
        TRANSFER_STATUS_PENDING,
        TRANSFER_STATUS_COMPLETED,
        TRANSFER_STATUS_DECLINED,
        TRANSFER_STATUS_WITHDRAWN,
        TRANSFER_STATUS_OVERTAKEN,
        TRANSFER_STATUS_SUPERSEDED,
    }
)


@dataclass(frozen=True, kw_only=True)
class TransferGrantOutcome:
    """One grant's answer to a transfer: transferred, or refused with its
    reason. A multi-path transfer answers one of these per path, and its
    top-level result is success only when every grant transferred.

    ``kw_only`` because ``giver`` and ``successor`` are two ids of one type side
    by side: a positional swap reports the giver as the successor, which is the
    handoff pointed the wrong way.

    - ``transferred`` -- the grant was handed off (or a re-send found its live
      record). ``reason`` is ``None`` then; otherwise it is the typed
      refusal reason (see
      :data:`ccs.core.exceptions.HANDOFF_TRANSFER_REFUSAL_REASONS`), and the
      grant was left exactly as it was.
    - ``giver`` / ``successor`` -- session-level ids: the normalised pair of a
      transferred grant, or the pending pair a ``handoff_in_flight`` refusal
      names. ``None`` where the answer names no record.
    - ``version_at_transfer`` -- the artifact version the handoff is fenced on.
    - ``hold_shape`` -- the grant given up: EXCLUSIVE, MODIFIED or SHARED.
    - ``status`` -- the record's status (one of :data:`TRANSFER_STATUSES`) where
      the answer reports one: a fresh or re-sent transfer, and the
      ``handoff_ended`` refusal.
    """

    artifact_id: UUID
    transferred: bool
    reason: str | None = None
    giver: UUID | None = None
    successor: UUID | None = None
    version_at_transfer: int | None = None
    hold_shape: MESIState | None = None
    status: str | None = None


@dataclass(frozen=True, kw_only=True)
class TransferVerbOutcome:
    """The answer to an accept, a decline or a withdraw of a path's handoff.

    - ``ok`` -- the verb was taken. An accept of a record a bystander overtook is
      taken but changes nothing, so it answers ``ok`` with the ``overtaken``
      status and its ``counterparty``; a client tells it from a completion by
      ``status``.
    - ``reason`` -- ``None`` when ``ok``; otherwise the typed refusal
      (``handoff_not_successor``, ``handoff_not_giver`` or ``handoff_not_live``,
      see :data:`ccs.core.exceptions.HANDOFF_REASONS`), and nothing changed.
    - ``status`` / ``counterparty`` -- the record's label after the verb, or
      the label a refusal carries. ``None`` when the path has no record at all.
    """

    artifact_id: UUID
    ok: bool
    reason: str | None = None
    status: str | None = None
    counterparty: UUID | None = None


# ---------------------------------------------------------------------------
# Effect-outcome record: its states, its input bounds, the record, and the
# typed outcomes a begin and a settle answer with.
# ---------------------------------------------------------------------------
#
# The state of one external effect (a payment, a deploy, a message) recorded
# under a caller-owned key. Wire-stable constants matched by identity (add,
# never rename). They describe an object outside the library: the library
# stores what the caller reports and never verifies it.
#
# - ``not_attempted`` -- the answer for a key with no record. Never stored.
# - ``unknown`` -- begun and not settled: the effect may or may not have
#   happened, so no begin on the key is admitted again.
# - ``confirmed`` -- settled: the caller reports that the effect happened.
# - ``rejected`` -- settled: the caller reports that it did not happen. The key
#   stays spent. To retry, the caller begins the effect's next retry key, and
#   only once its latest key is settled ``rejected``: the first key plus ``/2``
#   for the first retry, then ``/3`` in its place. When the begin of that
#   latest key answered ``durable`` ``False``, the caller starts again from the
#   first key instead, on a store that keeps its records.
EFFECT_STATE_NOT_ATTEMPTED = "not_attempted"
EFFECT_STATE_UNKNOWN = "unknown"
EFFECT_STATE_CONFIRMED = "confirmed"
EFFECT_STATE_REJECTED = "rejected"
EFFECT_STATES: frozenset[str] = frozenset(
    {
        EFFECT_STATE_NOT_ATTEMPTED,
        EFFECT_STATE_UNKNOWN,
        EFFECT_STATE_CONFIRMED,
        EFFECT_STATE_REJECTED,
    }
)
#: The states a settle may record.
EFFECT_SETTLED_STATES: frozenset[str] = frozenset({EFFECT_STATE_CONFIRMED, EFFECT_STATE_REJECTED})

#: The key's bound, checked before anything is stored: 1 to 255 UTF-8 bytes
#: with no NUL.
EFFECT_KEY_MAX_BYTES = 255


def utf8_bytes_or_none(text: str) -> bytes | None:
    # Callers raise their typed error after this returns, outside the handler: a
    # UnicodeEncodeError holds the whole input, and an error raised inside the
    # handler keeps it on __context__, even with ``from None``.
    try:
        return text.encode("utf-8")
    except UnicodeEncodeError:
        return None


def check_effect_key(key: object) -> str:
    """Return ``key`` unchanged when it is 1 to :data:`EFFECT_KEY_MAX_BYTES`
    UTF-8 bytes with no NUL, else raise :class:`EffectInputInvalid`."""
    bound = f"an effect key must be a string of 1 to {EFFECT_KEY_MAX_BYTES} UTF-8 bytes with no NUL"
    if not isinstance(key, str):
        raise EffectInputInvalid("key", bound)
    encoded = utf8_bytes_or_none(key)
    if encoded is None or not 0 < len(encoded) <= EFFECT_KEY_MAX_BYTES or b"\x00" in encoded:
        raise EffectInputInvalid("key", bound)
    return key


def _check_sha256_hex(digest: object, input_name: str) -> str:
    return _check_sha256_hex_form(digest, input_name, "64 lowercase hex characters (SHA-256)")


def _check_sha256_hex_form(value: object, input_name: str, form: str) -> str:
    if not isinstance(value, str) or SHA256_HEX_RE.match(value) is None:
        raise EffectInputInvalid(input_name, f"{input_name} must be {form}")
    return value


def check_payload_digest(digest: object) -> str:
    """Return ``digest`` unchanged when it is a lowercase SHA-256 hex digest,
    else raise :class:`EffectInputInvalid`."""
    return _check_sha256_hex(digest, "payload_digest")


def check_evidence_digest(digest: object) -> str:
    """Return ``digest`` unchanged when it is a lowercase SHA-256 hex digest,
    else raise :class:`EffectInputInvalid`. A settle needs one for either
    outcome: the digest the settler computed over its own proof that the
    effect was applied (``confirmed``) or was not (``rejected``)."""
    return _check_sha256_hex(digest, "evidence_digest")


def check_settled_as(settled_as: object) -> str:
    """Return ``settled_as`` unchanged when it is one of
    :data:`EFFECT_SETTLED_STATES`, else raise :class:`EffectInputInvalid`."""
    if not isinstance(settled_as, str) or settled_as not in EFFECT_SETTLED_STATES:
        raise EffectInputInvalid(
            "settled_as", f"settled_as must be {EFFECT_STATE_CONFIRMED!r} or {EFFECT_STATE_REJECTED!r}"
        )
    return settled_as


# An int within this bound is exact as a float, so it reads back unchanged from
# the REAL column SQLite stores it in.
_EFFECT_TIMESTAMP_INT_BOUND = 2**53


def check_effect_timestamp(value: object, input_name: str) -> float:
    """Return ``value`` unchanged when it is wall-clock epoch seconds a record
    can hold: a finite ``float``, or an ``int`` within ``±2**53``, never a
    ``bool``. Else raise :class:`EffectInputInvalid` naming ``input_name``
    (``begun_at`` or ``settled_at``), whose message never repeats the value.

    SQLite binds NaN as NULL, cannot bind an int past signed 64 bits and reads
    an int past ``2**53`` back rounded, so without this one registry would
    store what the other raises on or changes. The int bound is two
    comparisons, never a ``range`` membership, which scans for an ``int``
    subclass such as an ``IntEnum``."""
    if isinstance(value, bool) or not (
        (isinstance(value, float) and math.isfinite(value))
        or (
            isinstance(value, int)
            and -_EFFECT_TIMESTAMP_INT_BOUND <= value <= _EFFECT_TIMESTAMP_INT_BOUND
        )
    ):
        raise EffectInputInvalid(
            input_name,
            f"{input_name} must be finite wall-clock epoch seconds: a float, "
            "or an int within plus or minus 2**53, and not a bool",
        )
    return value


def _key_sha256(key: str) -> str:
    # surrogatepass keeps a record from raising on its own key; a checked key
    # holds no lone surrogate, so the digest is that of its UTF-8 bytes.
    return hashlib.sha256(key.encode("utf-8", "surrogatepass")).hexdigest()


@dataclass(frozen=True, kw_only=True)
class EffectRecord:
    """One external effect recorded under a caller-owned key.

    ``kw_only`` because the key, the payload digest and the state are three
    strings side by side, and a positional swap would store one as another.

    - ``key`` -- the caller-owned key that names the effect.
    - ``payload_digest`` -- the lowercase SHA-256 hex digest of the payload.
      The payload itself is never stored.
    - ``state`` -- ``unknown``, ``confirmed`` or ``rejected`` (see
      :data:`EFFECT_STATES`). A key with no record is ``not_attempted`` and
      has no record.
    - ``owner`` -- the identity of the caller principal that began the key.
      While the coordinator names no reconciler, only it may settle the key,
      or, when the key was begun with a lease, only the caller that holds it.
    - ``basis`` -- every input the decision read, in order, as the admitted
      begin recorded it.
    - ``begun_at`` / ``settled_at`` -- wall-clock epoch seconds;
      ``settled_at`` is ``None`` while the state is ``unknown``.
    - ``settled_by`` -- the identity that settled the key: the owner, the
      reconciler the coordinator named, or, for a key begun with a lease, the
      identity its holder settled it under. ``None`` while ``unknown``.
    - ``evidence_digest`` -- the lowercase SHA-256 hex digest the settler
      computed over its own proof of the outcome: that the effect was applied
      (``confirmed``) or was not (``rejected``). ``None`` while ``unknown``.
      The library never receives the proof itself, and never verifies the
      digest.
    - ``key_sha256`` -- the SHA-256 hex digest of the key's UTF-8 bytes,
      derived from ``key`` and never passed, so a log entry can name the key
      by its digest alone.

    No field holds raw evidence or a secret.
    """

    key: str
    payload_digest: str
    state: str
    owner: UUID
    basis: tuple[EffectBasisMember, ...]
    begun_at: float
    settled_at: float | None = None
    settled_by: UUID | None = None
    evidence_digest: str | None = None
    key_sha256: str = field(init=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "key_sha256", _key_sha256(self.key))


#: The shortest and the longest lease a key can be begun or taken over with, and
#: the length used when a caller states none. Seconds.
EFFECT_LEASE_MIN_SECONDS = 15.0
EFFECT_LEASE_MAX_SECONDS = 3600.0
EFFECT_LEASE_DEFAULT_SECONDS = 30.0


def check_lease_seconds(seconds: object, *, shortest: float = EFFECT_LEASE_MIN_SECONDS) -> float:
    """Return ``seconds`` as a ``float`` when it is a lease length from
    ``shortest`` to :data:`EFFECT_LEASE_MAX_SECONDS`, never a ``bool``, else
    raise :class:`EffectInputInvalid`."""
    if (
        isinstance(seconds, bool)
        or not isinstance(seconds, (int, float))
        or not shortest <= seconds <= EFFECT_LEASE_MAX_SECONDS
    ):
        raise EffectInputInvalid(
            "lease_seconds",
            f"lease_seconds must be a number from {shortest:g} to {EFFECT_LEASE_MAX_SECONDS:g}, and not a bool",
        )
    return float(seconds)


def check_attempt_id(attempt_id: object) -> str:
    """Return ``attempt_id`` unchanged when it has the form of an attempt id, 64
    lowercase hex characters, else raise :class:`EffectInputInvalid`, whose
    message never repeats it."""
    return _check_sha256_hex_form(attempt_id, "attempt_id", "64 lowercase hex characters")


@dataclass(frozen=True)
class EffectAttempt:
    """One caller's hold on a leased key, returned once: by the begin that was
    admitted, or by the takeover.

    - ``attempt_id`` -- a secret minted for this hold. Whoever presents it renews
      and settles the key, under any identity. The store keeps only its SHA-256,
      so a lost id cannot be read back, and no record, refusal or log shows it.
      It stays out of ``repr``. Do not log it.
    - ``token`` -- how often the key was taken over: 0 for the caller that began
      it, then one more at each takeover. Send it with the write, so that the
      target can refuse a write whose token is lower than the highest it was
      given for this key. Read it here and nowhere else.
    - ``lease_seconds`` -- how long the hold lasts without a renewal."""

    attempt_id: str = field(repr=False)
    token: int
    lease_seconds: float


@dataclass(frozen=True)
class EffectBeginAdmitted:
    """A begin was admitted: the key was fresh and is now recorded ``unknown``.
    Run the effect, then settle the key.

    Branch on the outcome's type, never on ``record.state``: an admitted record
    and the record an ``effect_outcome_unknown`` refusal carries look alike.

    ``durable`` says whether the record survives a process restart: ``True`` on
    the SQLite registry over a file-backed store, ``False`` on the in-memory
    registry and on a SQLite store kept in memory (``:memory:``), each of which
    admits the same key again after a restart. On the Postgres
    binding it says whether the admitting commit was flushed to disk on the
    server: the server's ``fsync`` at that commit. A caller guarding an effect
    that must not happen twice can refuse a non-durable admission.
    """

    record: EffectRecord
    durable: bool
    #: Set only when the begin asked for a lease: the caller's hold on the key.
    attempt: EffectAttempt | None = None


@dataclass(frozen=True)
class EffectBeginRefused:
    """A begin was refused. Nothing was written, and the effect must not run on
    this answer.

    ``reason`` is one of
    :data:`~ccs.core.exceptions.EFFECT_BEGIN_REFUSAL_REASONS`:

    - ``effect_basis_stale``: the key has no record, and the store no longer
      backs the basis. ``record`` is ``None``, and ``stale_members`` holds
      every stale member as the caller passed it, in request order, never
      only the first. The key stays fresh: re-read each, decide again, and
      begin again.
    - every other reason: the key is already recorded, and it answers by its
      record whatever the basis. ``record`` is the stored record, which shows
      the stored payload digest and state, and ``stale_members`` is empty.

    Branch on the outcome's type and ``reason``, never on ``record.state``.
    Every refusal is this one type, so a caller that stops on any refusal
    never fires on a key that is already recorded, nor on a basis with a
    member the begin found stale. The begin sees only what each member
    carries: a member without a registration is found by its path alone, so
    its input deleted and registered again at the same path and version is
    not stale unless the version, or an owner generation the member carries,
    also moved. Pass the registration the input was read under to see it. A
    read of bytes that were not the content of its version reports a
    registration that names no row, so passing it also refuses that read, from
    any caller.
    """

    reason: str
    record: EffectRecord | None = None
    stale_members: tuple[EffectBasisMember, ...] = ()

    def __post_init__(self) -> None:
        if self.reason not in EFFECT_BEGIN_REFUSAL_REASONS:
            raise ValueError(f"unknown effect begin refusal reason {self.reason!r}")
        members = tuple(self.stale_members)
        if not all(isinstance(member, EffectBasisMember) for member in members):
            raise ValueError("every stale member must be an EffectBasisMember")
        object.__setattr__(self, "stale_members", members)
        stale = self.reason == EFFECT_BASIS_STALE_REASON
        if stale != (self.record is None) or stale != bool(members):
            raise ValueError(
                "a stale-basis refusal carries its stale members and no record, and "
                "every other begin refusal carries the record and no stale member"
            )


@dataclass(frozen=True)
class EffectSettled:
    """A settle was taken: the record moved from ``unknown`` to the settled
    state, holding the settler's identity and the evidence digest."""

    record: EffectRecord


@dataclass(frozen=True)
class EffectSettleRefused:
    """A settle was refused, and nothing was written.

    ``reason`` is one of
    :data:`~ccs.core.exceptions.EFFECT_SETTLE_REFUSAL_REASONS`, or, for a settle
    that may carry an attempt id, one of
    :data:`~ccs.core.exceptions.EFFECT_ATTEMPT_SETTLE_REFUSAL_REASONS`. An
    ``effect_not_found`` refusal carries no record. Every other refusal carries
    the stored record: ``effect_already_settled`` reports the stored state,
    settler and evidence digest through it. ``lease_remaining`` is the time the
    lease has left, in seconds, and set only for ``effect_owner_live``.
    """

    reason: str
    record: EffectRecord | None = None
    lease_remaining: float | None = None

    def __post_init__(self) -> None:
        if self.reason not in EFFECT_SETTLE_REFUSAL_REASONS | EFFECT_ATTEMPT_SETTLE_REFUSAL_REASONS:
            raise ValueError(f"unknown effect settle refusal reason {self.reason!r}")
        if (self.record is None) != (self.reason == EFFECT_NOT_FOUND_REASON):
            raise ValueError("a not-found refusal carries no record, and every other settle refusal carries one")
        _check_lease_remaining(self.reason, self.lease_remaining)


def _check_lease_remaining(reason: str, lease_remaining: float | None) -> None:
    if (lease_remaining is None) != (reason != EFFECT_OWNER_LIVE_REASON):
        raise ValueError("only an owner-live refusal carries the time the lease has left, and it always does")


@dataclass(frozen=True)
class EffectTakenOver:
    """A takeover was taken: the caller now holds the key with ``attempt``, and
    whoever held it before can no longer renew or settle it.

    This is not permission to run the effect. The former holder may still be
    running, so first give the target ``attempt.token``, then look the effect up
    there, then settle the key."""

    record: EffectRecord
    attempt: EffectAttempt


@dataclass(frozen=True)
class EffectTakeoverRefused:
    """A takeover was refused, and nothing was written. ``reason`` is one of
    :data:`~ccs.core.exceptions.EFFECT_TAKEOVER_REFUSAL_REASONS`; ``record`` is
    the stored record, ``None`` only for ``effect_not_found``; and
    ``lease_remaining`` the time the lease has left, in seconds, set only for
    ``effect_owner_live``."""

    reason: str
    record: EffectRecord | None = None
    lease_remaining: float | None = None

    def __post_init__(self) -> None:
        if self.reason not in EFFECT_TAKEOVER_REFUSAL_REASONS:
            raise ValueError(f"unknown effect takeover refusal reason {self.reason!r}")
        if (self.record is None) != (self.reason == EFFECT_NOT_FOUND_REASON):
            raise ValueError("a not-found refusal carries no record, and every other takeover refusal carries one")
        _check_lease_remaining(self.reason, self.lease_remaining)


@dataclass(frozen=True)
class EffectLeaseRenewed:
    """The attempt still holds the key, for ``lease_remaining`` seconds from the
    moment the store answered."""

    lease_remaining: float


@dataclass(frozen=True)
class EffectRenewRefused:
    """The attempt does not hold the key, and never will again. ``reason`` is one
    of :data:`~ccs.core.exceptions.EFFECT_RENEW_REFUSAL_REASONS`. Do not run the
    effect on this answer."""

    reason: str

    def __post_init__(self) -> None:
        if self.reason not in EFFECT_RENEW_REFUSAL_REASONS:
            raise ValueError(f"unknown effect renew refusal reason {self.reason!r}")


@dataclass(frozen=True)
class EffectLeaseNotConfirmed:
    """The store cannot say now who holds the key: a takeover of it is being
    committed, the store ended a transaction in a state it cannot read, or this
    process closed the store, or was forked from the one that opened it. It is
    neither a renewal nor a refusal. Ask again, and do not run the effect on this
    answer. Only the first cause is sure to pass by itself: after another, ask the
    process that owns the store, or the store once it is reopened."""
