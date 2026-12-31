# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The generalized backend atomic-boundary contract — importable vocabulary.

This module formalizes what a registry backend must provide to host the
coordinator's atomic write-arbitration boundary. It is **pure vocabulary**:
enums, frozen dataclasses, and string constants with rich docstrings —
**zero networked code, zero I/O, zero behavior change** to anything shipped.
Nothing here connects to, reads from, or writes to any store.

It follows the :mod:`ccs.coordinator.registry_protocol` precedent (a module that
owns Protocols + shared types the two registries re-export). Where that module
names the registry SURFACE (the 71-member ``RegistryBase`` + ``SqliteExtended``
Protocols; the 9 detection members sit on their own ``ForeignWriteDetection``,
and the effect-outcome record's verbs on their own ``EffectRecordStore``),
this module names the CONTRACT that surface must satisfy for a
backend to host the atomic boundary: which members participate in the
single-writer atomic step (:data:`MEMBER_CLASSIFICATION`, with the effect verbs
classified apart in :data:`EFFECT_CLASSIFICATION` and, for leased keys,
:data:`EFFECT_LEASE_CLASSIFICATION`), what that atomic step
IS (:data:`R9_ATOMIC_BOUNDARY`), the conformance tiers (:class:`Tier`) and what
one backend declares at its tier (:class:`BackendTierRecord`), the
statelessness re-home inventory (:data:`STATELESSNESS_INVENTORY`), and the
liveness / epoch / content / credential / identity obligations (R18, R12, R13,
R14, R15).

**Non-goal.** A conforming backend is operated infrastructure the coordinator
depends on, never a store we ship: this contract does not, and must not, grow
into a store the project builds and operates.

**Scope.** This contract names the atomic primitive a registry backend must
expose. The coordinator builds its registry only on the registries this package
ships, so this contract is not a public extension point; this module adds no
backend implementation, no networked code and no deployment topology. R14/R15
appear here as documented OBLIGATION records with typed placeholders, never
implementations.

Layer discipline: this lives in ``ccs.coordinator`` (the application layer). It
imports ONLY from ``ccs.core`` and the sibling ``registry_protocol`` /
``retention`` modules — never from ``bus`` / ``transport`` / ``simulation``
(infrastructure) or any interface namespace (``output`` / ``cli`` / ``adapters``
/ ``validation`` / ``diagnose`` / ``replay`` / ``mcp``). ``tools/check_architecture.py``
enforces this.

Requirement labels: R2 (non-goal, above), R8 (member mapping), R9 (atomic
boundary), R10 (tiers), R11 (state inventory), R12 (epoch monotonicity), R13
(content posture), R14/R15 (documented obligations), R18 (liveness source).
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from enum import Enum
from typing import NamedTuple

from ccs.core.substrate import DurabilityRegime

# ---------------------------------------------------------------------------
# R8 — member classification enum + map
# ---------------------------------------------------------------------------


class MemberClass(Enum):
    """How a ``RegistryBase`` / ``SqliteExtended`` member relates to the R9
    single-writer atomic boundary, when the boundary is re-homed into a networked
    backend (R8). Exactly three classes — a value outside this enum is
    unrepresentable (:data:`MEMBER_CLASSIFICATION` is typed by it), which is the
    drift guard against an ad-hoc string slipping into the map.
    """

    ATOMIC_CLASS = "atomic_class"
    """The member participates in the single-writer atomic boundary (R9): the
    version-CAS **+** grant arbitration (``other_holder`` over ``state_by_agent``)
    **+** read-generation fence, arbitrated in ONE backend atomic step, OR the
    same-lock liveness sweep that shares that serialization. A Tier-1 backend must
    host every ATOMIC_CLASS member such that they compose into one atomic RMW (the
    sweep may keep separate-sweep semantics under an equivalent serialization
    guarantee — see :data:`R9_ATOMIC_BOUNDARY`). Authored from the ``service.py``
    call sites, NOT assumed."""

    INDEPENDENT = "independent"
    """The member is a mutation, but NOT part of the R9 boundary: it may be
    individually atomic in the backend without composing into the single-writer
    RMW. Examples: the grant-holder heartbeat record (liveness input, read by the
    sweep but written on its own), a session's durable-cut release, artifact
    registration/removal, the preemption-notice surface. A backend must make each
    individually durable but need not fold them into the boundary."""

    READ_ONLY = "read_only"
    """The member only READS registry state (never mutates). It serves the atomic
    boundary's inputs and the coordinator's read paths but is not itself part of
    the atomic mutation. A backend serves these as consistent reads; they carry no
    single-writer obligation of their own."""


@dataclass(frozen=True)
class MemberContract:
    """One ``RegistryBase`` / ``SqliteExtended`` member's classification (R8).

    Frozen so the map is immutable vocabulary. ``rationale`` records WHY the
    member lands in ``member_class`` — authored from the ``service.py`` call site,
    so a reviewer can check the classification against the code rather than trust
    it. ``surface`` records whether the member is on the base contract (every
    backend) or the SQLite-extended contract (the durable-store-only surface the
    HTTP server depends on).
    """

    name: str
    member_class: MemberClass
    surface: str  # "base" | "sqlite_extended" | "detection" | "effect"
    rationale: str


# The 80 members of RegistryBase (55 methods + 1 property), SqliteExtended
# (+15 methods) and ForeignWriteDetection (+9 methods), classified against the CoordinatorService call sites. The
# ATOMIC_CLASS members are the ones the service touches INSIDE its atomic
# mutation paths (``write`` / ``commit`` / ``commit_cas`` under ``abort_guard``;
# ``invalidate``; ``release_to_reader``; the sweep of stale write grants, the
# same-lock ``enforce_stable_grant_timeouts`` or the backend's own; the
# session capture). INDEPENDENT members are individually-durable mutations that
# do not compose into the R9 RMW. READ_ONLY members never mutate.
#
# The ``coordinator_epoch`` PROPERTY is included explicitly (property-omission
# teeth — ``@runtime_checkable`` cannot see properties, per the #133 lesson; a
# map that classified only methods would silently drop it, the exact gap that
# lesson exists to prevent).
_MEMBER_CONTRACTS: tuple[MemberContract, ...] = (
    # ---- ATOMIC_CLASS (base) ----------------------------------------------
    MemberContract(
        "commit_cas",
        MemberClass.ATOMIC_CLASS,
        "base",
        "THE atomic boundary. The version-CAS + grant arbitration (other_holder "
        "over state_by_agent) + read-generation fence all live INSIDE "
        "registry.commit_cas and return a CasResult in one serialized step "
        "(sqlite: BEGIN IMMEDIATE). service.commit_cas wraps it in abort_guard "
        "and maps the three outcomes; the arbitration itself is atomic here. "
        "Every ConflictDetail it returns, whatever the reason, carries the "
        "committer's recorded read_generation as captured_generation and the "
        "artifact's owner_generation, both read in the same step that decided "
        "the refusal, and neither value when the committer has no recorded "
        "claim. That pair widens what the conformance kit certifies for an "
        "outside backend: the kit fails a binding that drops it, and a race in "
        "the kit fails one that reads the pair in a second step after deciding, "
        "by checking every refusal against the states a concurrent reclaim, "
        "peer commit and re-capture pass through.",
    ),
    MemberContract(
        "commit_cas_if_basis",
        MemberClass.ATOMIC_CLASS,
        "base",
        "commit_cas gated on a caller-recorded basis, in the same serialized "
        "step: every basis id's version, and the target's expected version "
        "whether or not the target is listed, is compared FIRST, inside the "
        "target's own BEGIN IMMEDIATE (in-memory: the same _lock hold), and "
        "only an unchanged basis reaches the version-CAS, grant and fence "
        "legs, which are commit_cas's own. Any moved or vanished id returns "
        "BasisMoved naming every one and writes nothing: no version bump, no "
        "state change, no conflict count, no conflict callback. Comparing "
        "outside that step is the gap it closes: a writer on a second store "
        "handle could commit between a separate compare and the commit. The "
        "conformance kit starts such a writer from the compare step and fails "
        "a backend that lets it land first. Refuses more ids than one "
        "statement may bind (BASIS_MAX_BOUND_IDS).",
    ),
    MemberContract(
        "commit_all",
        MemberClass.ATOMIC_CLASS,
        "base",
        "THE N-artifact atomic boundary (SB-18). commit_all runs CHECK-all "
        "(version-CAS + other_holder + fence per member) then applies EVERY member "
        "or NONE, in one serialized step (sqlite: one BEGIN IMMEDIATE; in-memory: "
        "one _lock hold with snapshot-restore). All-or-nothing -- a partial "
        "batch is never observable (NoPartialPublish). A member marked "
        "must_be_new whose row has recorded content is refused as a version "
        "mismatch in that step, because a first read records content without "
        "moving the version. Returns a MultiCasResult; "
        "the aggregated invalidation broadcasts only after the commit. A genuinely "
        "new atomic op, never a loop of commit_cas. Each refused member's "
        "ConflictDetail carries that member's own captured_generation and "
        "owner_generation from the CHECK snapshot, as on commit_cas, and neither "
        "value for a member the committer holds no recorded claim on; the "
        "conformance kit certifies the pair per member, sequentially and under "
        "the same concurrent race as commit_cas.",
    ),
    MemberContract(
        "set_artifact_and_content",
        MemberClass.ATOMIC_CLASS,
        "base",
        "The pessimistic-commit version bump + content persist, carrying "
        "fence_agent_id so the read-generation fence check fires ATOMICALLY with "
        "the version move (service._commit_impl). A StaleReadGeneration raise "
        "here is the fence rejecting a reclaimed committer in the write's race "
        "window — part of the boundary, not a plain write. The raise carries "
        "the two values the fence compared, the committer's read_generation as "
        "captured_generation and the artifact's owner_generation, with its "
        "message unchanged; the conformance kit certifies the pair on the raise, "
        "and a race in the kit, which alternates a concurrent reclaim with the "
        "committer's own re-capture, fails a raise whose pair was read after "
        "the fence decided. A service on a registry that names commit_held in "
        "one_step_operations (HeldCommitStore), as the Postgres registry does, "
        "sends that one call instead, and the fence is one of its checks.",
    ),
    MemberContract(
        "set_agent_state",
        MemberClass.ATOMIC_CLASS,
        "base",
        "The MESI grant transition — the grant-arbitration leg of the boundary. "
        "Called inside every atomic mutation path (write/commit peer-invalidation "
        "+ grant, invalidate, release_to_reader, and the same-lock sweep's "
        "M/E->INVALID reclaim). "
        "A transition that leaves M/E, revoking the write claim WITHOUT moving "
        "the version, bumps owner_generation for the fence whatever state it "
        "lands in — the sweep reclaims (to INVALID), the voluntary invalidate "
        "release (to INVALID, or to SHARED when the holder gives back its own "
        "write grant and keeps a read) AND the handoff trigger "
        "(EPOCH_BUMP_TRIGGERS); the "
        "version-moving peer invalidations do not, because version-CAS already "
        "arbitrates those. Single-writer is checked after each such transition. "
        "A sweep reclaim (SWEEP_RECLAIM_TRIGGERS) records the pair's (trigger, "
        "tick) reclamation slot in the SAME write as the transition, so the slot "
        "commits or rolls back with the state and the epoch bump: a reclaim is "
        "never stored without its cause, which /status needs to tell it from a "
        "release. "
        "The read_generation capture rides the same transition and is keyed on "
        "the agent's OWN claim: an I/S->M/E acquire, or a genuine read the agent "
        "requested (CLAIM_CAPTURE_TRIGGERS plus the not-previously-in-M/E "
        "guard); a transition that takes the agent OUT of M/E captures nothing, "
        "so neither a peer's fetch that downgrades a holder nor the holder's "
        "own release to SHARED refreshes its captured generation.",
    ),
    MemberContract(
        "set_agent_transient",
        MemberClass.ATOMIC_CLASS,
        "base",
        "Sets the ISG/IED/EIA/SIA/MWB/MSA transient marking an in-flight grant "
        "arbitration. Written under abort_guard inside write/commit (the "
        "acquire/downgrade legs) and gates the sweep (a pair mid-transient is "
        "skipped). Part of the grant-arbitration state the boundary serializes.",
    ),
    MemberContract(
        "clear_agent_transient",
        MemberClass.ATOMIC_CLASS,
        "base",
        "Clears the arbitration transient at the end of a grant transition, "
        "under abort_guard inside write/commit/invalidate/release_to_reader. "
        "The completing half of "
        "the transient leg of the boundary.",
    ),
    MemberContract(
        "capture_version_vector",
        MemberClass.ATOMIC_CLASS,
        "base",
        "Atomically pins a consistent multi-artifact cut AND persists the durable "
        "session_meta owner-binding at ONE linearization point (begin_session). "
        "The snapshot-session surface is part of the boundary at Tier-1 (R9): the "
        "cut + durable owner are captured together or not at all.",
    ),
    MemberContract(
        "abort_guard",
        MemberClass.ATOMIC_CLASS,
        "base",
        "The context manager that wraps EVERY atomic mutation (write / commit / "
        "commit_cas / invalidate / release_to_reader). It is the boundary's "
        "serialization + fail-shut "
        "seam: a watchdog-aborted mutation fails closed at the write lock instead "
        "of landing as a phantom write. It orders the callers of one registry "
        "and no others: on the Postgres registry it holds that registry's own "
        "lock, and each call made inside it is a transaction of its own. So a "
        "backend must provide the same envelope for its own callers, and must "
        "decide inside one atomic step whatever has to hold against a writer "
        "that uses another registry on the store. Its keyword-only "
        "deadline bounds the wait for that envelope (#238): past it the guard "
        "raises RegistryLockTimeout having run nothing, so a request-thread "
        "read answers without the registry instead of blocking on a peer's "
        "hold. A backend must offer the same bounded wait.",
    ),
    MemberContract(
        "record_last_reclamation",
        MemberClass.INDEPENDENT,
        "base",
        "Writes a (trigger, tick) reclamation slot for one pair, in its OWN "
        "transaction. NOT the sweep's write: neither the coordinator's sweep nor "
        "a backend's own calls it, because set_agent_state records a sweep reclaim's slot in "
        "the same write as the M/E->INVALID transition — a separate write that "
        "failed or was cut short after the reclaim would leave an INVALID pair "
        "/status reads as a plain release, and the next sweep skips an INVALID "
        "pair, so nothing would repair it. Kept as an explicit, independent "
        "writer of the same slot (seeding a slot, e.g. in tests); the slot is "
        "read back by commit to explain a reclaimed-grant failure "
        "and by /status's operator view (status_snapshot's reclaim opt-in). "
        "Not part of the single-writer boundary (cf. the heartbeat record, "
        "likewise INDEPENDENT).",
    ),
    # ---- ATOMIC_CLASS reads consumed INSIDE the boundary -------------------
    MemberContract(
        "get_state_map",
        MemberClass.ATOMIC_CLASS,
        "base",
        "Reads state_by_agent — the grant-arbitration operand. Read INSIDE the "
        "atomic mutation loop of write/commit (to invalidate peers) and by the "
        "same-lock sweep to enumerate M/E holders and re-check single-writer. Its "
        "consistency with the concurrent grant transitions is what the boundary "
        "serializes: on the in-memory and SQLite registries the caller's "
        "abort_guard hold does it. The Postgres registry answers this call in a "
        "statement of its own and decides again under the artifact's anchor: "
        "commit_cas reads the holders there, and a grant that would make a second "
        "writer is refused by a unique index. A backend must decide inside its "
        "atomic step, whatever this call answered. "
        "An opted-in write's holder check (write(..., if_unheld=True)) also "
        "reads it before the first state write: a service-layer precondition "
        "whose atomicity with the grant comes from the write path's abort_guard "
        "hold, so it holds among the writers of one service. A backend that is "
        "to serve several coordinators must check and grant in one call. A "
        "registry whose store does names acquire_write in one_step_operations "
        "(WriteAcquireStore), as the Postgres registry does: a write there is "
        "that one call and does not read this member, so of two coordinators "
        "asked for a free file one is refused, naming the other's writer. A "
        "fetch still reads it and grants in a later call. More than one "
        "coordinator on a tenant is not supported all the same.",
    ),
    # ---- INDEPENDENT (base) -----------------------------------------------
    MemberContract(
        "register_artifact",
        MemberClass.INDEPENDENT,
        "base",
        "Seeds a new artifact + initial content (register_artifact). A durable "
        "insert, individually atomic, but not part of a single-writer RMW — on "
        "the shipped registries an artifact has no competing writer at first "
        "observation, since one process's registry lock orders every "
        "registration. On a store several coordinators share, two of them can "
        "first observe one name at once, so the shared Postgres registry "
        "serializes each name instead: registering, resolving and removing take "
        "a per-name lock in the store, so one name gets one live id and a "
        "registration waits out a removal of that name in flight.",
    ),
    MemberContract(
        "remove_artifact",
        MemberClass.INDEPENDENT,
        "base",
        "Deletes an artifact (delete). Individually durable; not part of the "
        "version-CAS/grant boundary (delete does not arbitrate a writer): on the "
        "shipped registries one process's registry lock orders it against "
        "every writer. A store several coordinators share has no such lock, so "
        "the shared Postgres registry removes anchor-first: it deletes the "
        "artifact's anchor row before anything else, which serializes the "
        "removal with every writer of that artifact as a commit's own anchor "
        "does — a writer already holding the anchor finishes first, and every "
        "later one finds the artifact missing. It still arbitrates no writer: "
        "the removal deletes the artifact whoever holds it. The holder signals "
        "service.delete sends are read in an earlier call, so on a shared store "
        "they can miss a grant made through another coordinator in between.",
    ),
    MemberContract(
        "record_heartbeat",
        MemberClass.INDEPENDENT,
        "base",
        "Records that an agent is alive: the caller's tick, as max(prev, incoming), "
        "where liveness_record says the registry keeps its callers' ticks, or the "
        "backend's own time where it says the backend keeps the time. A liveness "
        "INPUT the sweep reads, but written on its own outside any "
        "atomic mutation — individually durable, not part of the boundary. Its "
        "authoritative-source obligation is R18, not atomicity.",
    ),
    MemberContract(
        "release_session",
        MemberClass.INDEPENDENT,
        "base",
        "Drops a session's durable pins + session_meta owner-binding (reap / "
        "release / effect-gate teardown). Individually durable and idempotent; "
        "not part of the write-arbitration RMW.",
    ),
    MemberContract(
        "create_checkpoint",
        MemberClass.INDEPENDENT,
        "base",
        "Persists a workspace-checkpoint manifest (WV Unit 2): the header row + "
        "owner metadata + every member row in ONE registry transaction (sqlite: "
        "one BEGIN IMMEDIATE; in-memory: one _lock hold with validate-"
        "before-first-insert) — individually atomic, all rows or none. NOT part "
        "of the R9 single-writer RMW: the manifest records capture facts, it "
        "arbitrates no writer (the capture engine's version reads ride the "
        "session machinery; restore registration rides commit_all).",
    ),
    MemberContract(
        "set_checkpoint_restore_status",
        MemberClass.INDEPENDENT,
        "base",
        "Updates the checkpoint-level restore-progress status (crash-resumable "
        "restore's durable marker). Individually durable; not part of the "
        "write-arbitration RMW — the arbitration of restore WRITES happens in "
        "commit_all / the member legs, never in this bookkeeping update.",
    ),
    MemberContract(
        "set_checkpoint_member_restore",
        MemberClass.INDEPENDENT,
        "base",
        "Records one member's typed restore outcome + the manifest-side "
        "deleted_at_restore record (commit_all has no delete semantics, so "
        "delete legs are recorded here per the restore-registration design). "
        "Individually durable bookkeeping; arbitration lives in the member leg.",
    ),
    MemberContract(
        "set_checkpoint_member_pin",
        MemberClass.INDEPENDENT,
        "base",
        "Updates one member's pin state, optionally rewriting its restore tier "
        "in the same step (the Unit-6 loud restorable -> restorable-unpinned "
        "downgrade). Individually durable; not part of the R9 boundary.",
    ),
    MemberContract(
        "adjust_checkpoint_pin_refcount",
        MemberClass.INDEPENDENT,
        "base",
        "Atomic read-validate-write refcount adjustment (never below zero, "
        "fail-closed) for the Unit-6 GC pin legs. Individually atomic in the "
        "backend (one BEGIN IMMEDIATE / one lock hold) but not part of the "
        "single-writer RMW — it arbitrates pin bookkeeping, not artifact writes.",
    ),
    MemberContract(
        "claim_checkpoint_registration",
        MemberClass.INDEPENDENT,
        "base",
        "First-claim-wins compare-and-set of a checkpoint's registered_by "
        "(#191), returning the controller that holds the claim after the call "
        "(service.register_workspace_restore, before any artifact resolves). A "
        "backend must make the read and the conditional set one atomic step so "
        "two concurrent registrants cannot both win — but it is not part of the "
        "R9 RMW: it decides which controller may register a checkpoint, and the "
        "registration's writes are still arbitrated by commit_all.",
    ),
    MemberContract(
        "bind_caller_principal",
        MemberClass.INDEPENDENT,
        "base",
        "First-claim-wins insert-if-absent of an identity's caller principal + "
        "mint nonce, returning the BOUND pair (service.claim_caller_principal). "
        "A backend must make the insert and the read-back one atomic step so two "
        "concurrent first claims bind ONE principal — but it is not part of the "
        "R9 RMW: it decides which caller may name an identity, never a write. "
        "Its own store, never the session-meta one, so the session sweep, cap "
        "and release cannot reach it.",
    ),
    MemberContract(
        "transfer_grants",
        MemberClass.INDEPENDENT,
        "base",
        "The grant handoff's composite transfer (service transfer, #185): "
        "decides every path of a request -- the giver's own record first, then "
        "the hold, version, write-holder, other-giver, self and unknown checks "
        "-- and applies the admitted subset (record upsert, the presented "
        "composite's INVALID move under the handoff trigger, the state-log "
        "entry) in ONE serialized step (sqlite: one BEGIN IMMEDIATE; in-memory: "
        "one _lock hold, staged then applied after every emit). A backend must "
        "keep that decide-then-apply atomic and all-or-nothing, but it is not "
        "part of the R9 RMW: it arbitrates no writer and moves no version -- "
        "the caller gives up only its own claim, the release-class epoch move a "
        "voluntary invalidate also makes.",
    ),
    MemberContract(
        "set_transfer_status",
        MemberClass.INDEPENDENT,
        "base",
        "Writes a transfer record's label -- status, counterparty, updated_at "
        "-- for accept, decline, withdraw, completion and overtake. "
        "Unconditional: the service decides from the record it read under the "
        "same abort-guard hold, because a win's label is written after the "
        "version moved. Individually durable; not part of the boundary (a "
        "failed label write never changes a win's answer, and liveness reads "
        "the version, not the label).",
    ),
    MemberContract(
        "evict_transfer_records",
        MemberClass.INDEPENDENT,
        "base",
        "Deletes transfer records that are not live and older than an age "
        "(the sweep's eviction, beside the notice eviction). Liveness is the "
        "read's, so a live record is never evicted. Durable maintenance "
        "delete; not part of the boundary.",
    ),
    MemberContract(
        "forget_agent",
        MemberClass.INDEPENDENT,
        "base",
        "Deletes the records of an identity that has ended (#525) -- its "
        "agent-state rows, heartbeat and queued notices -- in one serialized "
        "step (sqlite: one BEGIN IMMEDIATE; in-memory: one _lock hold), and "
        "refuses with ForgetRefused (a ValueError), deleting nothing, while "
        "the identity holds an EXCLUSIVE or MODIFIED row; the coordinator "
        "treats any other error from it as a fault. A row that records a "
        "sweep reclaim stays, left INVALID. So does, on a backend whose "
        "record_first_content records, the last row whose read_generation is "
        "still the owner generation, on an artifact at version 1 with no "
        "content recorded. Not part of the boundary: it "
        "never removes a write grant, the only row other_holder arbitrates "
        "on, and the fence row it removes belongs to an identity that sends "
        "nothing more. That is also its obligation on the caller: a deleted "
        "row admits on absent, so only an identity that provably ended may "
        "be forgotten. A caller under a watchdog runs it inside "
        "abort_guard(abort), so a forget that arrives late deletes nothing.",
    ),
    # ---- READ_ONLY (base) --------------------------------------------------
    MemberContract(
        "coordinator_epoch",
        MemberClass.READ_ONLY,
        "base",
        "PROPERTY (not a method) — included explicitly per the #133 "
        "property-omission lesson. Read (never written by the service) on the "
        "read-fence and session paths to stamp results with the epoch they were "
        "read under. It does no I/O: a store that keeps the epoch answers the "
        "number it last read, and moves it only through its own capability "
        "(CoordinatorEpochStore), never through a member of this surface. "
        "READ_ONLY as a registry SURFACE; its re-home disposition is "
        "the strongest MUST_REHOME (R12) — the classification and the "
        "statelessness disposition are orthogonal axes.",
    ),
    MemberContract(
        "get_artifact",
        MemberClass.READ_ONLY,
        "base",
        "Reads artifact metadata + current version. The version operand every CAS "
        "reason is decided against, but the READ itself is non-mutating "
        "(_require_artifact, read_at_version, session paths, effect-gate "
        "re-validate).",
    ),
    MemberContract(
        "get_content",
        MemberClass.READ_ONLY,
        "base",
        "Reads current canonical body (fetch). Non-mutating serve.",
    ),
    MemberContract(
        "get_content_at_version",
        MemberClass.READ_ONLY,
        "base",
        "Reads a retained historical body by version. Non-mutating serve (only "
        "present under declared retention, R13).",
    ),
    MemberContract(
        "get_version_record",
        MemberClass.READ_ONLY,
        "base",
        "Reads a (body, captured_at) history row (read_at_version / session_read). "
        "Non-mutating; immutable once captured.",
    ),
    MemberContract(
        "get_agent_state",
        MemberClass.READ_ONLY,
        "base",
        "Reads one agent's MESI state as a PRECONDITION check before an atomic "
        "mutation (commit's M/E holder check; commit_cas's shared-or-invalid "
        "gate). The read is non-mutating; the atomicity lives in the subsequent "
        "commit_cas / set_artifact_and_content step, not here.",
    ),
    MemberContract(
        "get_agent_transient",
        MemberClass.READ_ONLY,
        "base",
        "Reads one agent's transient (commit_cas precondition; the sweep's "
        "skip-if-transient guard). Non-mutating read of arbitration state.",
    ),
    MemberContract(
        "get_transient_map",
        MemberClass.READ_ONLY,
        "base",
        "Reads all transients for an artifact (the scan of enforce_transient_timeouts, "
        "the pass over a registry that keeps its callers' ticks). "
        "Non-mutating.",
    ),
    MemberContract(
        "get_transient_tick",
        MemberClass.READ_ONLY,
        "base",
        "Reads when a transient was entered (transient-timeout age check). "
        "Non-mutating.",
    ),
    MemberContract(
        "get_last_reclamation",
        MemberClass.READ_ONLY,
        "base",
        "Reads the (trigger, tick) reclamation slot to EXPLAIN a reclaimed-grant "
        "commit failure (commit). Non-mutating; the sweep WRITES it inside "
        "set_agent_state's reclaim transition, which is ATOMIC_CLASS.",
    ),
    MemberContract(
        "get_owner_generation",
        MemberClass.READ_ONLY,
        "base",
        "Reads the per-artifact fence counter. Non-mutating; the BUMP happens "
        "inside the atomic reclaim (set_agent_state with a RECLAIM_TRIGGER).",
    ),
    MemberContract(
        "get_read_generation",
        MemberClass.READ_ONLY,
        "base",
        "Reads an agent's captured read-generation (the fence operand). "
        "Non-mutating; the fence CHECK against owner_generation is atomic inside "
        "commit_cas / set_artifact_and_content.",
    ),
    MemberContract(
        "last_observed_version_for",
        MemberClass.READ_ONLY,
        "base",
        "Reads the artifact version whose bytes an agent last observed (the "
        "SB-10 post-compaction staleness comparand). Non-mutating; the RECORD "
        "side rides the atomic non-INVALID upserts (set_agent_state and the "
        "commit_cas / commit_all WIN paths), which are already classified.",
    ),
    MemberContract(
        "get_artifact_and_generation",
        MemberClass.READ_ONLY,
        "base",
        "Reads an artifact together with the per-artifact fence counter as ONE "
        "snapshot. Non-mutating, but carries a consistency obligation beyond "
        "plain READ_ONLY: the two values must have coexisted, since a backend "
        "serving them as two reads lets a sweep reclaim tear the pair and "
        "silently reopens the reclaim-zombie EFFECT hole in adapters.effect_gate.",
    ),
    MemberContract(
        "granted_at_tick",
        MemberClass.READ_ONLY,
        "base",
        "Reads when a grant was granted (the sweep's max-hold age check). "
        "Non-mutating liveness input.",
    ),
    MemberContract(
        "last_heartbeat_tick",
        MemberClass.READ_ONLY,
        "base",
        "Reads a grant-holder's last heartbeat (the sweep's staleness check). "
        "Non-mutating liveness input; its authoritative source is R18.",
    ),
    MemberContract(
        "has_artifact",
        MemberClass.READ_ONLY,
        "base",
        "Existence check (invalidate / delete short-circuit). Non-mutating.",
    ),
    MemberContract(
        "artifact_ids",
        MemberClass.READ_ONLY,
        "base",
        "Enumerates artifact ids (the sweep + transient-timeout scans). "
        "Non-mutating.",
    ),
    MemberContract(
        "basis_rows",
        MemberClass.READ_ONLY,
        "base",
        "Resolves a basis by lookup only: the id, exact name, current version "
        "and registration of every row whose registration or exact name is "
        "asked, in ONE statement (sqlite, no BEGIN) or one _lock hold "
        "(in-memory), so every member is read at one instant. Mints no row, "
        "grants nothing, captures no read_generation, counts nothing. The "
        "registration is a UUID that changes whenever a path is registered "
        "again: the row id on sqlite, a token minted per registration "
        "in-memory. Refuses more ids than one statement may bind.",
    ),
    MemberContract(
        "valid_holders",
        MemberClass.READ_ONLY,
        "base",
        "Reads the non-INVALID holders of an artifact. Non-mutating serve.",
    ),
    MemberContract(
        "retention_meta",
        MemberClass.READ_ONLY,
        "base",
        "Reads (retain_versions, policy) — the deployment branch indicator (R13). "
        "Non-mutating.",
    ),
    MemberContract(
        "get_session_cut",
        MemberClass.READ_ONLY,
        "base",
        "Reads a session's pinned cut (session_read / session_commit / owner "
        "validation). Non-mutating; the cut was written atomically by "
        "capture_version_vector.",
    ),
    MemberContract(
        "get_checkpoint",
        MemberClass.READ_ONLY,
        "base",
        "Reads one workspace-checkpoint header (status / restore verbs). "
        "Non-mutating; the manifest was written atomically by create_checkpoint.",
    ),
    MemberContract(
        "get_checkpoint_members",
        MemberClass.READ_ONLY,
        "base",
        "Reads a manifest's member rows, ordered by member_path (restore / "
        "status enumeration). Non-mutating.",
    ),
    MemberContract(
        "list_checkpoints",
        MemberClass.READ_ONLY,
        "base",
        "Enumerates checkpoint headers (the CLI list verb). Non-mutating.",
    ),
    MemberContract(
        "get_session_meta",
        MemberClass.READ_ONLY,
        "base",
        "Reads one session's durable (owner, created_at_tick) — the durable "
        "fallback the service-level owner/lease maps fall back to across a "
        "restart. Non-mutating.",
    ),
    MemberContract(
        "all_session_meta",
        MemberClass.READ_ONLY,
        "base",
        "Reads ALL durable session metas (the liveness sweep enumerates the union "
        "of in-memory + durable sessions). Non-mutating.",
    ),
    MemberContract(
        "session_count",
        MemberClass.READ_ONLY,
        "base",
        "Counts live durable sessions for the begin_session max-sessions cap. "
        "Non-mutating; the cap decision is made under the SERVICE-level "
        "_session_lock, but this registry read is a plain count.",
    ),
    MemberContract(
        "get_caller_principal",
        MemberClass.READ_ONLY,
        "base",
        "Reads the caller principal bound to an identity — the durable tier "
        "service.validate_caller_principal falls back to when its in-process "
        "cache misses (after a restart). Non-mutating.",
    ),
    MemberContract(
        "get_transfer_record",
        MemberClass.READ_ONLY,
        "base",
        "Reads an artifact's transfer record together with whether it is live "
        "(the version at transfer still equals the artifact's version and the "
        "record was neither declined nor withdrawn), both from one read: the "
        "single place the service's giver check, re-send answer and "
        "completion/overtake decisions take liveness from. "
        "Non-mutating; a lock-only select that serves a read-only open. "
        "The giver fence built on it is a service-layer precondition, not a "
        "registry leg: its atomicity with the write comes from the service "
        "reading it inside the write path's abort_guard hold, so it holds among "
        "the writers of one service. A backend that is to serve several "
        "coordinators must read the record in the call that writes. The "
        "Postgres registry does so for a write grant and for the commit under "
        "it, in the calls acquire_write (WriteAcquireStore) and commit_held "
        "(HeldCommitStore) name, so a giver whose handoff landed through "
        "another coordinator is refused. A compare-and-swap commit still reads "
        "the record first and lands in a later call. More than one coordinator "
        "on a tenant is not supported all the same.",
    ),
    # ---- INDEPENDENT / READ_ONLY (sqlite_extended) ------------------------
    MemberContract(
        "resolve_or_register",
        MemberClass.INDEPENDENT,
        "sqlite_extended",
        "First-observation seeding of a durable artifact by path+hash. An "
        "individually-atomic upsert; not a single-writer RMW.",
    ),
    MemberContract(
        "record_first_content",
        MemberClass.INDEPENDENT,
        "sqlite_extended",
        "Records a read's content hash on an artifact registered without one. "
        "One conditional update, atomic by itself, that never moves the version "
        "and never replaces a recorded hash. A backend that cannot decide and "
        "write in one step records nothing and answers False: the gates then "
        "hold on the artifact until a commit, which is the safe direction.",
    ),
    MemberContract(
        "record_preemption_notice",
        MemberClass.INDEPENDENT,
        "sqlite_extended",
        "Records an adapter-side preemption notice for a sweep-reclaimed victim. "
        "A durable side-record threaded through the sweep's on_reclaim callback; "
        "best-effort and adapter-only, NOT part of the boundary (a notice failure "
        "must not stop the sweep).",
    ),
    MemberContract(
        "pop_preemption_notice",
        MemberClass.INDEPENDENT,
        "sqlite_extended",
        "Consumes one preemption notice (adapter enrichment path). A durable "
        "read-and-delete; individually atomic, not part of the boundary.",
    ),
    MemberContract(
        "pop_pending_notices",
        MemberClass.INDEPENDENT,
        "sqlite_extended",
        "Reads an agent's pending notices and consumes the ones the caller can "
        "deliver (``consume_limit``). Durable read-and-delete; not part of the "
        "boundary.",
    ),
    MemberContract(
        "evict_stale_notices",
        MemberClass.INDEPENDENT,
        "sqlite_extended",
        "Prunes aged preemption notices. Durable maintenance delete; not part of "
        "the boundary.",
    ),
    MemberContract(
        "close",
        MemberClass.INDEPENDENT,
        "sqlite_extended",
        "Closes the durable connection. Lifecycle, not a registry mutation; a "
        "networked backend's equivalent is disconnect, outside the boundary. "
        "It is terminal on both registries that have it. A later call that needs "
        "the store raises, such as one from a handler that outlived a shutdown "
        "drain: the Postgres registry opens no new connection for it, so it "
        "cannot write to the store.",
    ),
    MemberContract(
        "peek_preemption_notice",
        MemberClass.READ_ONLY,
        "sqlite_extended",
        "Reads (without consuming) a victim's preemption notice. Non-mutating.",
    ),
    MemberContract(
        "artifact_names_under_prefix",
        MemberClass.READ_ONLY,
        "sqlite_extended",
        "Durable prefix listing of artifact names. Non-mutating serve.",
    ),
    MemberContract(
        "artifacts_held_by_agent",
        MemberClass.READ_ONLY,
        "sqlite_extended",
        "Lists artifacts an agent holds in given MESI states. Non-mutating serve.",
    ),
    MemberContract(
        "get_artifact_updated_at",
        MemberClass.READ_ONLY,
        "sqlite_extended",
        "Reads an artifact's last-updated wall time. Non-mutating.",
    ),
    MemberContract(
        "last_writer_for",
        MemberClass.READ_ONLY,
        "sqlite_extended",
        "Reads the recorded last writer of an artifact. Non-mutating.",
    ),
    MemberContract(
        "lookup_artifact_id_by_name",
        MemberClass.READ_ONLY,
        "sqlite_extended",
        "Resolves a durable name to an artifact id: a key exactly, a file "
        "name through the coordinator's fold index when one is built. "
        "Non-mutating.",
    ),
    MemberContract(
        "fold_bucket_peers",
        MemberClass.READ_ONLY,
        "sqlite_extended",
        "Lists the other rows of an artifact's fold bucket (spellings of one "
        "file a start-time merge left apart), read from the coordinator's "
        "in-memory index. Read inside service.write's hold to refuse an "
        "opted-in writer on, or demote, another row's write holder; the read "
        "itself never mutates.",
    ),
    MemberContract(
        "status_snapshot",
        MemberClass.READ_ONLY,
        "sqlite_extended",
        "Batch read of the artifact + state maps for the /status surface, "
        "optionally scoping the state half to named agents. A keyword-only "
        "opt-in, off by default, adds each artifact's transfer record and its "
        "liveness, read inside the same lock hold so a record is judged "
        "against the version its row reports (#185). A second opt-in adds each "
        "pair's reclamation slot, read from the same agent-state rows (#195). "
        "A third adds each artifact's owner generation, each pair's grant tick "
        "and each agent's last heartbeat, in the same hold, so a reader can "
        "compute a grant's reclaim deadline from one consistent read (#187). "
        "Only /status opts in, and the default answer is unchanged. "
        "Non-mutating.",
    ),
    MemberContract(
        "record_foreign_write",
        MemberClass.INDEPENDENT,
        "detection",
        "Counts one newly observed on-disk content for an artifact, gated on the "
        "disk hash last counted for it. A mutation, but observability exhaust "
        "rather than coordination state: it decides nothing, and the boundary "
        "never reads it. A backend makes the read-compare-upsert individually "
        "atomic so two ticks cannot double-count one content; it must NOT fold "
        "it into the single-writer RMW, where it would put a detector's write "
        "on the arbitration path.",
    ),
    MemberContract(
        "record_detection_tick",
        MemberClass.INDEPENDENT,
        "detection",
        "Records that the detector observed one tick in this coordinator run. "
        "Individually durable liveness exhaust, outside the boundary — the same "
        "posture as the grant-holder heartbeat, and read only by the offline "
        "report that distinguishes a true zero from an instrument that never ran.",
    ),
    MemberContract(
        "foreign_write_totals",
        MemberClass.READ_ONLY,
        "detection",
        "Reads per-artifact detection counts. Non-mutating.",
    ),
    MemberContract(
        "detection_runs",
        MemberClass.READ_ONLY,
        "detection",
        "Reads the observed per-run detection intervals a coverage claim is "
        "checked against. Non-mutating.",
    ),
    MemberContract(
        "record_detection_uncoverable",
        MemberClass.INDEPENDENT,
        "detection",
        "Records that a coordinator run found no workspace it could ever poll — "
        "no git work tree — so the offline report can separate that from an "
        "instrument that broke and from one that never ran. Written once per "
        "became-uncoverable transition, outside the boundary; a backend need "
        "only make it individually durable. It must NOT be recorded as a "
        "detection tick: a tick asserts the detector looked, and a coverage "
        "claim is read off those intervals.",
    ),
    MemberContract(
        "detection_uncoverable",
        MemberClass.READ_ONLY,
        "detection",
        "Reads the runs that found no watchable workspace. Non-mutating.",
    ),
    MemberContract(
        "close_detection_run",
        MemberClass.INDEPENDENT,
        "detection",
        "Ends the current observed interval after a failed tick so a later "
        "success cannot extend it across the outage. Process-local bookkeeping "
        "outside the boundary; a backend need only ensure the next tick opens a "
        "distinct interval.",
    ),
    MemberContract(
        "clear_detection_edges",
        MemberClass.INDEPENDENT,
        "detection",
        "Re-arms detection for artifacts no longer diverging, clearing only the "
        "value that suppresses a repeat and never a count. Individually "
        "durable, outside the boundary.",
    ),
    MemberContract(
        "artifacts_with_detection_edge",
        MemberClass.READ_ONLY,
        "detection",
        "Reads which artifacts currently hold an edge-gate value. Non-mutating.",
    ),
)

MEMBER_CLASSIFICATION: dict[str, MemberContract] = {
    contract.name: contract for contract in _MEMBER_CONTRACTS
}
"""Every ``RegistryBase`` + ``SqliteExtended`` member → its :class:`MemberContract`
(R8). Keyed by member name. The key set must equal the 80-member Protocol surface
exactly — :mod:`tests.test_backend_contract` fails if ``registry_protocol.py``
gains or loses a member without a matching update here (bidirectional drift
guard). Includes the ``coordinator_epoch`` property (property-omission teeth).
The effect-outcome record's verbs are not here: see
:data:`EFFECT_CLASSIFICATION`.

The coordinator's bind gate
(:func:`ccs.coordinator.backend_selection.open_selected_registry`) reads this
map's names. Before it builds a backend, the backend's class hierarchy must
declare every name here plus ``holds_writer_lock`` and ``fold_index_profile``,
``complete = True``, ``is_principal_store_shared`` as a bool, and
``liveness_record`` as a whole :class:`LivenessSourceObligation`. The three
declarations must be plain class attributes: a property or a value set only on
an instance is no declaration. The effect verbs are not required."""


# The effect-outcome record's verbs, on their own ``EffectRecordStore`` Protocol
# and so in their own map. Kept out of MEMBER_CLASSIFICATION on purpose: a
# binding that derives the surface it hosts from that map would otherwise have
# to host these verbs before it could bind at all, though nothing in the
# coordination surface depends on them.
_EFFECT_CONTRACTS: tuple[MemberContract, ...] = (
    MemberContract(
        "effect_begin",
        MemberClass.INDEPENDENT,
        "effect",
        "Records the intent to run one external effect under a caller-owned "
        "key, before it runs: an insert-if-absent of an unknown record, with a "
        "recorded key refused as decide_effect_begin decides from the stored "
        "record, whatever the basis. A backend must make the insert and the "
        "conflict check one atomic step, so that of two racing begins on a key "
        "exactly one is admitted, and must make it durable before it answers, "
        "because the caller runs the effect on that answer. Inside that same "
        "atomic step, before the insert, a begin on a key with no record "
        "re-checks every basis member against the backend's current rows "
        "(version, registration, and the owner generation where the member "
        "carries one; stale_effect_basis_members decides) and refuses "
        "effect_basis_stale, storing nothing, when any is stale. Not part of "
        "the single-writer step: it arbitrates no writer, reads no grant state "
        "(only each basis row's owner-generation counter, read-only) and "
        "moves no version. It commits before the effect runs, so its critical "
        "section never spans the external call.",
    ),
    MemberContract(
        "effect_settle",
        MemberClass.INDEPENDENT,
        "effect",
        "Records the outcome reconciled for a key, after the effect: moves "
        "the record from unknown to confirmed or rejected and keeps the "
        "settler and the evidence digest, never the evidence, with refusals "
        "decided by decide_effect_settle in order (not found, reconciler "
        "only or not owner, already settled). A backend must make the read "
        "and the write one atomic step fenced on the record still being "
        "unknown, so two settles never both "
        "land and a settled record never changes again. A key begun with a "
        "lease is refused here whoever asks: only effect_settle_attempt "
        "settles it. No other member of this map writes an effect record. "
        "Outside the single-writer step, and never held across the external "
        "call.",
    ),
    MemberContract(
        "get_effect_record",
        MemberClass.READ_ONLY,
        "effect",
        "Reads one effect record by key, evidence digest included, or "
        "nothing for a key never begun. Non-mutating.",
    ),
)

EFFECT_CLASSIFICATION: dict[str, MemberContract] = {
    contract.name: contract for contract in _EFFECT_CONTRACTS
}
"""Every ``EffectRecordStore`` member → its :class:`MemberContract`, on the
``effect`` surface. Its key set equals the Protocol's members exactly:
:mod:`tests.test_effect_capability_guard` pins the two to each other and to the
parity test's frozen name set, and fails if any of the three drops a member."""


# Leases on effect keys, on their own ``EffectLeaseStore`` Protocol: a backend
# may keep effect records and offer no leases.
_EFFECT_LEASE_CONTRACTS: tuple[MemberContract, ...] = (
    MemberContract(
        "offers_effect_leases",
        MemberClass.READ_ONLY,
        "effect_lease",
        "Whether this store can lease a key: only one that no other process can "
        "lease on at the same time. While it is False every other member of this "
        "map refuses and stores nothing.",
    ),
    MemberContract(
        "effect_begin_leased",
        MemberClass.INDEPENDENT,
        "effect_lease",
        "The begin of effect_begin, with the key's holder stored in the same "
        "atomic step as the record: the digest of the attempt id, never the id, "
        "the identity, a takeover count of 0 and the lease's length. The caller "
        "gets the attempt id once.",
    ),
    MemberContract(
        "effect_settle_attempt",
        MemberClass.INDEPENDENT,
        "effect_lease",
        "The settle of effect_settle for a caller that knows about leases. "
        "refuse_attempt_settle decides on a leased key. A backend must fence the "
        "write on the holder it was decided for as well as on the record still "
        "being unknown, so a holder that was replaced never settles.",
    ),
    MemberContract(
        "effect_takeover",
        MemberClass.INDEPENDENT,
        "effect_lease",
        "Replaces the holder of a key whose lease has ended, as "
        "refuse_effect_takeover decides, and counts it. A backend must decide "
        "that the lease has ended and stop its renewal in one step, and fence the "
        "write on the holder it replaces, so of two racing takers one gets the "
        "key and a live holder is never replaced. It changes no recorded fact of "
        "the effect and runs nothing.",
    ),
    MemberContract(
        "effect_renew",
        MemberClass.INDEPENDENT,
        "effect_lease",
        "Gives the holder a full lease from now. Not a durable write: when a "
        "lease ends is kept by the one process that owns the store. When what is "
        "stored cannot be known, it answers that the lease is not confirmed.",
    ),
    MemberContract(
        "serve_effect_leases",
        MemberClass.INDEPENDENT,
        "effect_lease",
        "Gives every leased key that is not settled a full lease from now, "
        "because no holder could renew while the store was not served. A backend "
        "must never read an end it does not know as an ended lease.",
    ),
)

EFFECT_LEASE_CLASSIFICATION: dict[str, MemberContract] = {
    contract.name: contract for contract in _EFFECT_LEASE_CONTRACTS
}
"""Every ``EffectLeaseStore`` member → its :class:`MemberContract`, on the
``effect_lease`` surface, pinned the way :data:`EFFECT_CLASSIFICATION` is."""


# ---------------------------------------------------------------------------
# R9 — the atomic boundary definition
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class AtomicBoundary:
    """The R9 single-writer atomic boundary — the extended P0 tuple.

    A frozen documentation record, not runtime behavior. It names, in prose a
    backend implementer targets, the ONE atomic operation class a Tier-1 backend
    must host and the reference semantics it must reproduce.
    """

    tuple_elements: tuple[str, ...]
    """The three legs that MUST be arbitrated together in one atomic step:
    version-CAS, grant arbitration, and the read-generation fence. Single-writer
    enforcement is NOT the version compare alone — it is all three composing."""

    fence_admit_on_absent: str
    """The fence's load-bearing admit-on-absent asymmetry, stated EXACTLY (it has
    drifted once before — the fence-parity lesson)."""

    reference_semantics: str
    """What "atomic" references: the registry's single-process serialization AS A
    WHOLE — atomic mutations PLUS the same-lock liveness sweep."""

    liveness_eviction_note: str
    """Precision on where liveness eviction sits relative to the atomic RMW."""

    anti_patterns: tuple[str, ...]
    """Constructions that look like the one atomic step and are not."""


R9_ATOMIC_BOUNDARY = AtomicBoundary(
    tuple_elements=(
        "version-CAS (the artifact version compare-and-swap: a write wins only if "
        "the expected version still matches current)",
        "grant arbitration (other_holder over state_by_agent: no pessimistic peer "
        "may hold MODIFIED/EXCLUSIVE when an OCC writer commits; the MESI grant "
        "transition is part of the same step)",
        "read-generation fence (owner_generation vs the committer's captured "
        "read_generation: reject a writer whose M/E grant was revoked without "
        "the version moving — by the sweep OR by a voluntary invalidate release, "
        "whether that release leaves the holder INVALID or keeps it a reader "
        "(SHARED) — since version-CAS alone cannot see that; the captured operand is "
        "written only at the committer's own claim-establishing transitions, "
        "never by a peer's fetch)",
    ),
    # Reproduced verbatim from the shipped guard semantics + the fence-parity
    # lesson (docs/solutions/.../fence-admit-on-absent-...). Do NOT paraphrase:
    # an ABSENT read_generation is ADMITTED, and version-CAS arbitrates; only a
    # PRESENT-and-superseded read_generation is rejected.
    fence_admit_on_absent=(
        "An ABSENT read_generation is ADMITTED — version-CAS arbitrates it (a "
        "plain OCC writer that never established a fence claim; NoLostUpdate, the "
        "sibling invariant, is its protection). A PRESENT read_generation equal to "
        "owner_generation WINS (the version bumps). ONLY a PRESENT read_generation "
        "that is superseded (< owner_generation) is REJECTED as "
        "stale_read_generation. A reclaim-zombie is NEVER absent — it captured its "
        "read_generation atomically at the I/S->M/E acquire, the sweep preserved "
        "that value while bumping owner_generation, and no later transition that "
        "leaves its authority unchanged or reduces it refreshes the value: a "
        "voluntary release preserves it, a peer's fetch that downgrades it to "
        "SHARED captures nothing, and a peer's fetch never rewrites an "
        "already-SHARED holder, which is why the superseded value SURVIVES until "
        "the zombie's OWN re-acquire (I/S->M/E) or its OWN genuine read "
        "re-captures it — so admit-on-absent "
        "removes no fence coverage. The `is not None` predicate is load-bearing, "
        "not defensive: it separates the plain OCC writer (admit) from the "
        "reclaim-zombie (reject)."
    ),
    reference_semantics=(
        "The registry's single-process serialization AS A WHOLE: the atomic "
        "mutations (version-CAS + grant arbitration + fence, under one sqlite "
        "BEGIN IMMEDIATE transaction / one process lock) TOGETHER WITH the "
        "same-lock enforce_stable_grant_timeouts sweep. A backend re-homing the "
        "boundary reproduces this whole serialization, not merely the version "
        "compare."
    ),
    liveness_eviction_note=(
        "Liveness EVICTION is a SEPARATE sweep, NOT read inside commit_cas's "
        "transaction: a commit compares no stamp with a clock, so a holder past "
        "every threshold commits until a sweep has moved its pair. The sweep "
        "reclaims stale M/E grants (heartbeat / max-hold) and "
        "bumps owner_generation atomically with the M/E->INVALID transition — as "
        "does the voluntary invalidate release, to INVALID or to SHARED, so a "
        "release can never SUPPRESS "
        "the epoch move by getting there before the sweep. Where the stamps are "
        "callers' ticks, the coordinator sweeps (enforce_stable_grant_timeouts) "
        "under the SAME registry lock as the atomic mutations; where the backend "
        "keeps the time, the backend judges and moves each pair in one atomic "
        "step, serialized with the other writes of the pair's artifact. Per "
        "tier, a backend states whether liveness folds into the atomic RMW "
        "(Tier-1 may) or preserves the separate-sweep semantics WITH an equivalent "
        "serialization guarantee."
    ),
    anti_patterns=(
        "A single UPDATE guarded by the version (UPDATE ... WHERE version = ?), "
        "with the other checks added to the same statement. Its version check is "
        "atomic: an UPDATE that waited for the row checks its conditions again on "
        "the row as it now is. A check that reads another row, or this one again "
        "in a subquery, is not atomic. At READ COMMITTED it reads the snapshot the "
        "statement started with (PostgreSQL 18 manual, 13.2.1), and moving it into "
        "a WITH part changes nothing, since all parts share that snapshot (7.8.4). "
        "So the holder check misses a grant that landed while the statement "
        "waited, and the check for a reclaimed claim misses a reclaim wherever it "
        "reads a generation that way. The write then lands over a live grant, as "
        "test_a_single_update_commits_over_a_live_grant shows in "
        "tests/conformance/test_pg_three_leg_negative_controls.py. Instead, have "
        "every such call write one shared row first, and decide in the statements "
        "after it.",
        "A merge in place of the decision: a CRDT, or last writer wins per field, "
        "for the version, the grant state or the owner generation. Each of the "
        "three would get a winner of its own, and those can be different writers, "
        "so the result can be a state that no writer proposed. Merging content is "
        "another matter, and this contract does not speak of it.",
    ),
)


# ---------------------------------------------------------------------------
# R10 — conformance tiers
# ---------------------------------------------------------------------------


class Tier(Enum):
    """A backend's declared conformance tier (R10). Exactly two tiers.

    A backend declares a tier and the conformance kit verifies it. The kit builds
    Tier-1 verification NOW; Tier-2 is DEFINED here but its conformance machinery
    is a stated scope boundary — NOT built until a real Tier-2 candidate backend
    exists (speculative test infrastructure for an implementation class with zero
    candidates is not built).
    """

    TIER_1 = "tier_1_full_tuple"
    """FULL-TUPLE. The backend expresses the R9 boundary as ONE atomic RMW (a
    multi-key transaction or atomic script). Guarantee parity: full SingleWriter
    + NoStaleApply (+ session fail-closed lifecycle) with the shipped registry.
    The snapshot-session surface (pins + session_meta ownership + session leases)
    is REQUIRED at Tier-1 — it is shipped core; a backend without it cannot claim
    a stateless coordinator. QUALIFIES for the stateless-N-replica HA claim."""

    TIER_2 = "tier_2_lease_decomposed"
    """LEASE-DECOMPOSED. The backend provides per-artifact atomic version-CAS PLUS
    a lease/fencing-token primitive; the grant arbitration is re-derived rather
    than hosted as one RMW. Residual windows are documented per residual and
    test-demonstrated. NO NoStaleApply parity claim. Session support is an OPEN
    research question (the admit-on-absent fence + session-scoped uuid5 committer
    identity may impose ordering a lease primitive cannot express). Does NOT
    qualify for the HA claim. DEFINED here; its conformance-kit machinery is NOT
    built (scope boundary)."""


@dataclass(frozen=True)
class TierDeclaration:
    """A tier's obligations, parity, and HA qualification (R10). Frozen
    documentation vocabulary — the human-readable expansion of :class:`Tier`."""

    tier: Tier
    backend_must_provide: str
    guarantee_parity: str
    ha_qualifies: bool
    session_support: str


TIER_DECLARATIONS: dict[Tier, TierDeclaration] = {
    Tier.TIER_1: TierDeclaration(
        tier=Tier.TIER_1,
        backend_must_provide=(
            "The R9 boundary as ONE atomic RMW (multi-key transaction / atomic "
            "script): version-CAS + grant arbitration + read-generation fence "
            "arbitrated together, plus the same-lock liveness sweep semantics and "
            "the durable snapshot-session surface. A version CAS is decided per "
            "artifact, never per workspace, and a refused one moves nothing."
        ),
        guarantee_parity=(
            "Full SingleWriter + NoStaleApply parity with the shipped registry, "
            "plus the session fail-closed lifecycle."
        ),
        ha_qualifies=True,
        session_support=(
            "REQUIRED. Pins + session_meta ownership + session leases must re-home; "
            "a backend without them cannot claim a stateless coordinator."
        ),
    ),
    Tier.TIER_2: TierDeclaration(
        tier=Tier.TIER_2,
        backend_must_provide=(
            "Per-artifact atomic version-CAS + a lease/fencing-token primitive; "
            "grant arbitration re-derived from the lease rather than hosted as one "
            "RMW."
        ),
        guarantee_parity=(
            "Documented residual windows (named per residual, test-demonstrated). "
            "NO NoStaleApply parity claim."
        ),
        ha_qualifies=False,
        session_support=(
            "OPEN research question — the admit-on-absent fence and the "
            "session-scoped uuid5 committer identity may impose ordering a lease "
            "primitive cannot express; Tier-2 may exclude sessions or grow its "
            "residual list. Its conformance-kit machinery is NOT built here."
        ),
    ),
}


class Exemption(NamedTuple):
    """Something a backend's record does not cover, and why."""

    clause: str
    reason: str


@dataclass(frozen=True)
class SessionBounds:
    """How long one statement sent to a backend behind a connection may take. A
    registry call can send more than one."""

    lock_timeout_ms: int
    """The longest one wait for a lock may take: it bounds the caller that waits."""

    statement_timeout_ms: int
    """The longest one statement may run, its waits included: it bounds the
    caller that holds the lock."""

    connect_timeout_s: int

    tcp: tuple[tuple[str, int], ...]
    """The keepalive and unanswered-send settings, as the driver is given them."""

    needs_direct_connection: bool
    """Whether the two timeouts hold only on a server connection the registry
    keeps to itself, so not through a pooler that shares it."""


@dataclass(frozen=True)
class ThroughputBudget:
    """How often one artifact was written in one measurement, and the setup it
    came from. The figures are neither a limit nor a promise, and nothing fails
    when a run is slower. A cycle is one read and one commit off it, and a win
    is a cycle whose commit landed."""

    non_goal: str
    writers: int
    offered_cycles_per_s: tuple[int, int]
    """The lowest and the highest rate offered, by all writers together."""
    cycle_p50_ms: float
    cycle_p99_ms: tuple[float, float]
    """The lowest and the highest p99 over those rates."""
    full_speed_writers: tuple[int, ...]
    full_speed_cycles_per_s: tuple[int, int]
    """The range one artifact reached with no pause between cycles, at each
    count in ``full_speed_writers``."""
    full_speed_wins_per_s: tuple[tuple[int, float], ...]
    """Wins with no pause between cycles, as (writers, wins)."""
    neighbour_p99_ms: tuple[float, float]
    """The p99 on another artifact: alone, and beside one written at full speed."""
    provisional: bool
    conditions: tuple[str, ...]


@dataclass(frozen=True)
class BackendTierRecord:
    """What one backend declares at its tier: how it decides a commit, the setup
    that was checked, and what was not.

    A commit here is one that names the version it read: ``commit_cas``,
    ``commit_cas_if_basis`` and each member of ``commit_all``.

    A registry class carries its own as the class attribute ``tier_record``, so
    it is read without a store. The bind gate requires none. :class:`Tier` says
    what a tier may claim. A record claims only what it states, and
    ``exemptions`` names what the tier asks for and this backend lacks, or what
    nobody checked. ``None`` means that nobody measured the value, except where
    a field says otherwise. Code may read any field; the longer strings are for
    people."""

    tier: Tier

    engine: str
    engine_version: str
    """The version the registry's tests run on. A value measured on another
    setup names that setup beside it, as ``throughput.conditions`` does."""

    isolation_level: str
    """The isolation level every call runs at."""

    locking_discipline: str
    """How commits and changes of an agent's state on one artifact are put in
    order. It has to name what each of them writes, or locks for writing, in
    the store before it decides: a row, or the whole store. An advisory lock
    alone is not such an anchor."""

    granularity: str
    """What one decision covers."""

    leg_order: tuple[str, ...]
    """The refusals of ``commit_cas``, in the order they are checked; each member
    of ``commit_all`` is checked in the same order. ``commit_cas_if_basis`` first
    answers that its basis moved, and a commit under a write grant has refusals
    of its own."""

    holder_check: str
    """How another agent's write grant is found. ``predicate``: one query finds
    any other holder, whatever the number of agents. ``bounded_enumeration``:
    each possible holder is named in the call, up to ``holder_check_limit``.
    Neither word names a lock: ``locking_discipline`` says what keeps a new
    holder out."""

    holder_check_limit: int | None
    """The most holders one check can name. ``None``: no limit."""

    holder_key: str
    """What the holder check reads."""

    time_regime: str | None
    """``clock_authoritative`` when the backend's own clock decides that a grant
    ended, ``counter_authoritative`` when it has none and a counter decides.
    ``None``: its callers' clock does. A commit compares no time under any."""

    caller_timed: tuple[str, ...]
    """What still carries the caller's time, stored as sent."""

    server_nodes_tested: int
    """How many database servers had to hold a commit before it was
    acknowledged, in the setup that was tested."""

    durability_regime: DurabilityRegime
    """What an acknowledged commit survives while ``durability_facts`` hold."""

    durability_facts: tuple[str, ...]
    """The server settings ``durability_regime`` rests on."""

    post_state_visible_before_durable: tuple[tuple[str, bool | None], ...]
    """For each way a commit can be cut off, whether another connection can read
    its result before the result is durable."""

    session: SessionBounds | None
    """``None``: the backend is behind no connection."""

    throughput: ThroughputBudget | None
    exemptions: tuple[Exemption, ...]


# ---------------------------------------------------------------------------
# R11 — statelessness inventory
# ---------------------------------------------------------------------------


class Disposition(Enum):
    """A coordinator state item's re-home disposition on failover (R11)."""

    MUST_REHOME = "must_rehome"
    """The item MUST live in the shared backend for the coordinator to be
    stateless. If it does not re-home, a failover loses correctness or liveness."""

    DERIVABLE = "derivable"
    """The item can be left in-process because it is re-derivable from re-homed
    backend state after a failover (rebuilt on demand, no durable copy needed)."""

    SAFELY_LOST = "safely_lost"
    """The item can be left in-process and simply dropped on failover with no
    correctness consequence (at worst a benign efficiency/attribution loss).
    ``coordinator_epoch`` is NEVER eligible for this disposition (R12)."""


@dataclass(frozen=True)
class StateItem:
    """One coordinator state item + its R11 re-home disposition. Frozen."""

    name: str
    disposition: Disposition
    location: str  # "durable_registry" | "service_level" | "service_with_durable_fallback"
    consequence: str


STATELESSNESS_INVENTORY: tuple[StateItem, ...] = (
    StateItem(
        "artifacts / versions / content_hashes",
        Disposition.MUST_REHOME,
        "durable_registry",
        "The version operand of every CAS. If not re-homed, a failover cannot "
        "arbitrate writes — every version-CAS is decided against wrong state.",
    ),
    StateItem(
        "MESI grants (state_by_agent)",
        Disposition.MUST_REHOME,
        "durable_registry",
        "The grant-arbitration operand (other_holder). If not re-homed, "
        "single-writer cannot be enforced across coordinators — two could both "
        "grant EXCLUSIVE.",
    ),
    StateItem(
        "fence generations (owner_generation / read_generation)",
        Disposition.MUST_REHOME,
        "durable_registry",
        "The read-generation fence operands. If not re-homed, a reclaim-zombie "
        "write cannot be rejected — NoStaleApply is lost.",
    ),
    StateItem(
        "grant heartbeats",
        Disposition.MUST_REHOME,
        "durable_registry",
        "The liveness input the sweep reads. If not re-homed, one coordinator's "
        "heartbeats are invisible to another's sweep — grants mis-reclaimed or "
        "never reclaimed. Its VALUES re-home, but an authoritative time SOURCE is "
        "a separate obligation (R18).",
    ),
    StateItem(
        "session pins (consistent cuts)",
        Disposition.MUST_REHOME,
        "durable_registry",
        "The pinned cut a session reads/commits against. If not re-homed, a "
        "failover silently invalidates every live session (fail-closed, but an "
        "availability cliff the HA claim must own).",
    ),
    StateItem(
        "session_meta (durable owner + created_at_tick)",
        Disposition.MUST_REHOME,
        "service_with_durable_fallback",
        "The durable session owner-binding (sqlite schema v4, the #132 "
        "make-identity-survive-restart precedent). The SERVICE-level owner/lease "
        "maps are the fast tier; this durable table is the fallback. If not "
        "re-homed, a survived session cannot be owner-validated across a failover "
        "without opening an owner-isolation hole (R13).",
    ),
    StateItem(
        "session leases (heartbeat lease + creation tick + reaped tombstone)",
        Disposition.MUST_REHOME,
        "service_with_durable_fallback",
        "The session-liveness lease and absolute-age ceiling inputs. Today these "
        "live in SERVICE-level maps (_session_heartbeats / _session_created / "
        "_reaped_tombstone) under service._session_lock, with the durable "
        "session_meta as the restart fallback (a post-restart heartbeat rehydrates "
        "the in-memory lease from the durable owner+created tick). For a stateless "
        "coordinator the lease + ceiling must re-home too, else a failover drops "
        "them and the session's GC-starvation bounds go unenforced across replicas.",
    ),
    StateItem(
        "retention rows (version bodies, when retention declared)",
        Disposition.MUST_REHOME,
        "durable_registry",
        "Present ONLY under a declared retain-versions capability (R13). When "
        "declared they must re-home for a failover to serve pinned/historical "
        "bytes; with retention OFF there are no bodies to re-home (hash-only "
        "baseline).",
    ),
    StateItem(
        "coordinator_epoch",
        Disposition.MUST_REHOME,
        "durable_registry",
        "The number or label the coordinator's answers are stamped with; it "
        "outlives a coordinator's restart. NEVER eligible for SAFELY_LOST (R12): "
        "losing it invalidates every epoch a client holds at once. Always "
        "MUST_REHOME. NOTE: the "
        "shipped LOCAL epoch is an opaque uuid4 string; the backend epoch must be "
        "a monotonic-increasing integer (R12), which PostgresArtifactRegistry "
        "keeps in its store, one for each tenant.",
    ),
    StateItem(
        "caller-principal bindings (identity -> principal + mint nonce)",
        Disposition.MUST_REHOME,
        "service_with_durable_fallback",
        "The first-claim-wins binding a request's caller principal is checked "
        "against (sqlite schema v8, its own table). The SERVICE-level map is a "
        "cache in front of the durable table. On a store other coordinators "
        "bind into, which the registry declares (is_principal_store_shared), "
        "it is a positive-only cache: a bound answer is kept, since a binding "
        "is never rebound, and an unbound one is read from the store each "
        "time, so a principal bound through one coordinator is honored by "
        "every coordinator whatever it looked up first. On a single-writer "
        "store it also keeps an unbound answer until the service binds that "
        "identity itself, since no other writer binds there. If not re-homed, a "
        "failover forgets which identities are bound, so the next claimant of a "
        "bound identity would be issued a fresh principal and first-claim-wins "
        "would silently become last-failover-wins. Declared residual on the "
        "shared Postgres store: any holder of the coordinator role can recover "
        "the bound principal and mint nonce of every identity it names, and "
        "identities are readable in agent rows across tenants. Its principal "
        "table is unreadable by that role, which stops a table-wide read only; "
        "this is weaker than the session rows, which come back only to a caller "
        "naming a digest of the session's secret token.",
    ),
    StateItem(
        "transfer records (one per artifact: giver, holder, successor, version "
        "at transfer, status)",
        Disposition.MUST_REHOME,
        "durable_registry",
        "The grant handoff's record (sqlite schema v9, its own table), the "
        "operand of the giver's fence. If not re-homed, a failover forgets every "
        "live handoff, so a giver that handed a path off writes it again as "
        "though it never had -- the lost update the handoff exists to prevent.",
    ),
    StateItem(
        "effect records",
        Disposition.MUST_REHOME,
        "durable_registry",
        "The record of every external effect begun under a caller-owned key "
        "and how it settled, the operand of the begin refusal. If not "
        "re-homed, a failover forgets which keys are begun, so a retry after "
        "an ambiguous timeout is admitted again and fires the effect a second "
        "time -- the blind second fire the record exists to stop. The "
        "record's critical section never spans the external effect: begin "
        "commits before the effect runs, and settle is fenced on the record "
        "still being unknown after it, so a re-homed backend holds no lock or "
        "transaction across the external call. On the shared Postgres store "
        "the records are per tenant, in a table the coordinator role cannot "
        "read, and the store keeps no reconciler: each coordinator's own, "
        "passed on every settle, decides the settles that coordinator takes. "
        "Who holds a leased key is on its record and re-homes with it.",
    ),
    StateItem(
        "effect lease ends",
        Disposition.DERIVABLE,
        "registry_memory",
        "When the lease of each leased effect key ends, by the serving "
        "process's own clock. Not stored: after a restart every leased key that "
        "is not settled has one full lease again, from when the store is served. "
        "A loss therefore delays a takeover by at most one lease, and never "
        "takes a key from a holder that is alive.",
    ),
    StateItem(
        "reaped-session tombstone (attribution only)",
        Disposition.SAFELY_LOST,
        "service_level",
        "Precise 'definitely reaped' attribution for a dead token. Its LOSS is "
        "benign: an in-shape token still classifies session_invalidated via the "
        "shape predicate, so the fail-closed guarantee never depends on it — only "
        "the sharper attribution is lost. (The lease + creation-tick portions of "
        "the session-lease item above are MUST_REHOME; this attribution-only "
        "residue is the safely-lost part.)",
    ),
)
"""Every coordinator state item + its R11 re-home disposition. ``coordinator_epoch``
is MUST_REHOME and asserted never SAFELY_LOST by
:mod:`tests.test_backend_contract`. Session owner/lease maps are SERVICE-level
(``service._session_lock``) with a durable ``session_meta`` fallback — noted in
each item's ``location`` / ``consequence``."""


# ---------------------------------------------------------------------------
# R18 — liveness / clock source declaration
# ---------------------------------------------------------------------------


class LivenessSource(Enum):
    """Whose clock a registry's heartbeat, grant and transient stamps are on."""

    CALLER_TICKS = "caller_ticks"
    """The caller sends each instant and the registry stores it as sent. The
    coordinator sweeps by comparing those stamps with a tick of its own."""

    BACKEND_SOURCED = "backend_sourced"
    """The backend stamps each instant with its own clock and ignores the one a
    caller sends. The backend decides each reclaim
    (:class:`~ccs.coordinator.registry_protocol.LivenessSweepStore`); a sweep
    that compares its stamps with a caller's tick is refused."""


@dataclass(frozen=True)
class LivenessSourceObligation:
    """R18 — a conforming backend (or the coordinator above it) MUST supply an
    authoritative time/lease source. Each registry class declares its own
    record as the class attribute ``liveness_record``, which the bind gate
    requires. Only ``source`` and ``survives_authority_failover`` are read by
    code; the rest is prose.

    ``survives_authority_failover`` states whether the declared source stays
    authoritative when the node that keeps it is replaced by another. A backend
    declares ``True`` only when it can show that no stamp written before the
    change is judged against an earlier clock after it."""

    requirement: str
    conforming_sources: tuple[str, ...]
    non_conforming: str
    shipped_source: str
    source: LivenessSource
    survives_authority_failover: bool


R18_LIVENESS_SOURCE = LivenessSourceObligation(
    requirement=(
        "A registry states whose clock its heartbeat, grant, reclaim and "
        "transient stamps are on, and each of them is judged by that clock and no "
        "other. A stamp reads back after a close and a reopen as it was: liveness "
        "is never recomputed from a clock when a store is opened. The wire rule, "
        "for a backend that keeps the time: a caller sends durations, never "
        "instants. An instant a caller does send is not stored and not compared "
        "in the predicate that ends a grant."
    ),
    conforming_sources=(
        "the ticks of the one coordinator that both stamps and sweeps, stored as "
        "sent",
        "the backend's own clock, read inside the atomic step that stamps or "
        "judges",
        "a lease or TTL of the backend's own, only where its record can state "
        "survives_authority_failover = True and the end of a lease moves "
        "owner_generation in the same atomic step",
    ),
    non_conforming=(
        "Stamps of one clock judged by another: ticks from callers whose clocks "
        "differ, or a backend that keeps the time swept by a caller's tick, which "
        "the coordinator refuses with LivenessSourceMismatch. Either ends a live "
        "holder's grant early, or never ends a dead one's."
    ),
    shipped_source=(
        "CALLER-SUPPLIED LOGICAL TICKS under a SINGLE coordinator: one process "
        "stamps and sweeps, so its clock is the only one. More than one "
        "coordinator on a store is not supported in this release."
    ),
    source=LivenessSource.CALLER_TICKS,
    survives_authority_failover=False,
)
"""The record of the registries that keep their callers' ticks: in memory and
SQLite."""

BACKEND_SOURCED_LIVENESS = replace(
    R18_LIVENESS_SOURCE,
    shipped_source=(
        "The store's own clock, read inside the store's functions. The store also "
        "decides each reclaim, in the transaction that moves the owner generation. "
        "One node keeps that clock. One coordinator per tenant; more than one is "
        "not supported in this release."
    ),
    source=LivenessSource.BACKEND_SOURCED,
)
"""The record of a registry whose store keeps the time."""


def is_liveness_record(value: object) -> bool:
    """Whether ``value`` is a whole ``liveness_record``: the record type, with
    the two fields code reads typed as declared. Anything less is no
    declaration, whatever else it says."""
    return (
        isinstance(value, LivenessSourceObligation)
        and isinstance(value.source, LivenessSource)
        and isinstance(value.survives_authority_failover, bool)
    )


# ---------------------------------------------------------------------------
# R12 — epoch monotonicity
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class EpochObligation:
    """R12 — the backend coordinator_epoch contract. Frozen documentation.

    ``advancing_events`` pairs each event that has to raise the epoch, beside a
    restore (``restore_rule``), with who raises it; ``advance_cost`` is what any
    of them costs the clients."""

    backend_contract: str
    advancing_events: tuple[tuple[str, str], ...]
    advance_cost: str
    restore_rule: str
    shipped_local: str
    unissued_token: str


R12_EPOCH = EpochObligation(
    backend_contract=(
        "On a shared backend, coordinator_epoch is a MONOTONICALLY-INCREASING "
        "INTEGER kept in the store — NEVER a fresh random id (that would invalidate "
        "every epoch a client holds at once). A token "
        "from before an advance is provably older by comparison. A coordinator's "
        "restart over an intact store and a registry's reconnect leave it as it "
        "is, and the first bind of a tenant starts it, which is no advance. "
        "PostgresArtifactRegistry keeps one for each tenant. It is written at the "
        "store's clock in whole seconds, and an advance sets one above the last or "
        "the clock, whichever is higher, in one step that also records the reason, "
        "the login and the time. The registry answers it in decimal, so two "
        "compare as integers."
    ),
    advancing_events=(
        (
            "an explicit advance",
            "An operator runs agent-coherence-coordinator --advance-epoch in a "
            "workspace, which advances that workspace's tenant, or a program acting "
            "for one calls advance_epoch(reason) on a PostgresArtifactRegistry.",
        ),
        (
            "a second coordinator taking over a tenant",
            "The one that takes over has to advance the tenant's epoch before it "
            "serves. No shipped registry does this by itself.",
        ),
        (
            "another server taking over the store",
            "Every tenant's epoch has to be advanced on that server before it takes a "
            "commit. No shipped registry does this by itself.",
        ),
    ),
    advance_cost=(
        "Every token the tenant's clients hold is from before the advance, so each "
        "client that names one has to read again before a commit of its lands. An "
        "advance ends no grant, session or record, and a coordinator that was "
        "serving goes on serving. A commit names the epoch its view was read under "
        "(epoch_token). PostgresArtifactRegistry compares it in the step that "
        "commits, after every other check, and such a commit and an advance take "
        "turns, so the later of the two sees the earlier. A commit that rests on a session's cut names the epoch the "
        "session began under. A client on the coordinator's own machine names none, "
        "and an advance does not stop it."
    ),
    restore_rule=(
        "A store restored from an earlier copy holds that copy's number, so advance "
        "every tenant's epoch once before a coordinator serves from it. The number "
        "is then above every number given out since the copy was taken, once the "
        "server's clock is past the last of them. It is not if the clock was set "
        "back, if it runs behind the clock of the server that gave them out, or if "
        "the epoch had been advanced more often than one a second. Until that "
        "advance, a registry that already read a higher number refuses the store; "
        "one that starts on it cannot tell."
    ),
    shipped_local=(
        "The shipped LOCAL epoch is an opaque uuid4().hex string, seeded in "
        "registry_meta. It stays as-is (an incarnation label, not a monotonic "
        "counter): nothing advances it, and a store made again gets another."
    ),
    unissued_token=(
        "A token can also be one the store cannot place: the uuid4 label of a "
        "SQLite or in-memory registry, which clients still hold when their "
        "workspace moves to a store that keeps a number; the store's own id, which "
        "releases up to 0.18.0 answered on Postgres; any other text that is no "
        "decimal number; or a number above the store's own, which another store "
        "gave out, or this one after the copy it was restored from. It is neither stale nor "
        "absent: the store cannot say what its holder read, so a check must refuse "
        "it under a name of its own."
    ),
)


# ---------------------------------------------------------------------------
# R13 — content posture
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ContentPosture:
    """R13 — what a backend holds. Frozen documentation record."""

    baseline: str
    retention_capability: str
    disclosure_note: str


R13_CONTENT_POSTURE = ContentPosture(
    baseline=(
        "HASH-ONLY. The backend holds coherence metadata only: content_hash + "
        "version + the R9/R11 state. It NEVER holds artifact bodies at baseline."
    ),
    retention_capability=(
        "RETENTION is an explicit, DECLARED opt-in capability. A backend that "
        "declares it stores version bodies with the SAME gating as "
        "SqliteArtifactRegistry(retain_versions=True) — mirroring shipped "
        "semantics (KTD-13 held), parity with the reference backend."
    ),
    disclosure_note=(
        "With retention ON, artifact BODIES cross the network and rest in the "
        "backend — the disclosure / tenancy surface WIDENS and the deployment's "
        "security posture MUST say so."
    ),
)


# ---------------------------------------------------------------------------
# R14 / R15 — documented obligations only (NO implementation — Gate-B)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class BackendConnectObligation:
    """A backend-connect security obligation stated as documentation ONLY (R14 /
    R15). Its CODE is Gate-B backend-connect logic (credential read, fingerprint
    verification, rotation) — NOT implemented here. This is a typed placeholder
    that names the obligation so a conformance discussion has vocabulary, without
    any networked code."""

    requirement_id: str  # "R14" | "R15"
    obligation: str
    discipline: str
    open_at_planning: str


R14_CREDENTIAL = BackendConnectObligation(
    requirement_id="R14",
    obligation=(
        "The backend credential (DSN / password) arrives via a 0600 credential "
        "FILE — never inline env or config literal."
    ),
    discipline=(
        "Mirror the CCS_REMOTE_SECRET_FILE reader's regular-file-only open "
        "(O_NOFOLLOW | O_NONBLOCK, then an fstat type check) + mode-check + "
        "single-read discipline (a trust anchor is the same attack class as the "
        "bearer file: a symlink swap between check and read must not be possible)."
    ),
    open_at_planning=(
        "The rotation path (file-replace + re-read-on-reconnect vs "
        "restart-required, and the dual-credential overlap window if live) MUST be "
        "specified AT PLANNING — TBD, not decided here."
    ),
)


R15_BACKEND_IDENTITY = BackendConnectObligation(
    requirement_id="R15",
    obligation=(
        "The coordinator validates the backend target (allowlist) and verifies a "
        "schema/contract FINGERPRINT on FIRST connect AND re-verifies on ANY "
        "reconnect or failover. Mismatch is a FAIL-CLOSED refusal."
    ),
    discipline=(
        "A promoted replica or a re-pointed DSN with a foreign fingerprint is the "
        "SAME attacker-controlled-backend surface (SSRF) as a bad first connect — "
        "so re-verify every reconnect/failover, never just the first."
    ),
    open_at_planning=(
        "The fingerprint content (schema version + epoch + contract revision?) and "
        "where the allowlist lives are open at planning."
    ),
)
