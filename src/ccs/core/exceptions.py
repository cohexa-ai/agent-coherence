# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Domain exception hierarchy for coherence protocol operations."""

from __future__ import annotations

from typing import Protocol, TypeGuard
from uuid import UUID

from ccs.core.commit_landing import COMMIT_LANDING_TTL_SEC

# Wire-stable reason string for the retry-eligible OCC precondition where a peer
# invalidated the caller in the window BETWEEN its fresh read and its CAS. Defined
# ONCE here so the coordinator server's response mapping
# (``_handle_post_edit_cas``) and the CoherentVolume client matcher
# (``_classify_cas_response``) reference the SAME literal and cannot drift — a
# reword on one side would otherwise silently break the other's retry routing.
OCC_CALLER_TRANSIENT_REASON = "caller_in_transient_state"

# The caller itself already holds the artifact EXCLUSIVE or MODIFIED, so the
# compare-and-swap refuses it: that commit form is for a shared or invalid
# holder, and an exclusive holder commits with the pessimistic verb. The
# service has always put this token inside a refusal's prose message; it is a
# constant so the basis commit's target block carries it as a typed value.
OCC_IS_SHARED_OR_INVALID_ONLY_REASON = "occ_is_shared_or_invalid_only"

# Read-generation fence (Piece #2): the reason a commit is rejected because the
# committer's read_generation is older than the artifact's current
# owner_generation -- its captured claim was superseded by a sweep reclamation.
# Retry-eligible (reacquire + fresh read + re-commit). Shared by the
# ConflictDetail reason (OCC path) and the StaleReadGeneration exception
# (pessimistic path) so the two surfaces cannot drift.
STALE_READ_GENERATION_REASON = "stale_read_generation"

# The coordinator epoch a commit names: the number the coordinator answered the
# view with that the commit rests on. ``epoch_stale``: the store's number has
# advanced since. ``epoch_required``: the commit names none, and the coordinator
# takes none without. The Postgres registry compares the number and answers with
# either; the words are fixed here for every surface at once.
EPOCH_STALE_REASON = "epoch_stale"
EPOCH_REQUIRED_REASON = "epoch_required"
EPOCH_REFUSAL_REASONS: frozenset[str] = frozenset({EPOCH_STALE_REASON, EPOCH_REQUIRED_REASON})

#: The class reason of :class:`CasUnissuable`: a commit names a value that the
#: store has no record of giving out.
CAS_UNISSUABLE_REASON = "cas_unissuable"

# Effect-gate HOLD classes. A HOLD says "the effect did not fire"; the cause
# says WHY. Kept as typed constants (never substring-matched on the message) so
# an agent or operator can branch.
#
# Honest limits of the discriminator: VERSION_MOVED, GRANT_RECLAIMED,
# GRANT_PREEMPTED, INPUT_VANISHED and READ_DENIED are recoverable — reacquire,
# re-decide, re-gate. SPLIT_PAIR and CONTENT_CLAIM_ABSENT are recoverable too,
# but not by a reacquire: a hashed read records the bytes on disk where it can,
# and the rest stay unrecorded until a commit records them. GENERATION_UNCONFIRMED is the
# residual bucket and is NOT a clean
# permanent/transient signal: a degraded read, an unconfirmable foreign edit,
# and a coordinator that predates generation reporting, or that does not say
# whether it records the content (before 0.17.0), all land there. Treat it
# as "reacquire and re-gate first, for up to about a minute"; one that outlasts
# that may be an edit only a write records, and a HOLD that survives that too is the one that needs an
# operator (check the daemon's version). Splitting
# READ_DENIED out is what keeps the common strict-mode reclaim — which reaches
# the client as a deny, not as a missing field — from hiding in that bucket, and
# splitting CONTENT_CLAIM_ABSENT out keeps a coordinator that simply holds no
# content claim — whose fix is one write, not an operator — from hiding there too.
HOLD_VERSION_MOVED = "version_moved"
HOLD_GRANT_RECLAIMED = "grant_reclaimed"
# The grant the decision was read under did not STAND at the re-validate read
# while BOTH comparands stayed put — a peer's write-claim acquire preempts a
# holder without moving the version (no commit yet) or the ownership epoch
# (trigger="write" is outside EPOCH_BUMP_TRIGGERS; see registry_protocol).
HOLD_GRANT_PREEMPTED = "grant_preempted"
HOLD_INPUT_VANISHED = "input_vanished"
HOLD_VERSION_UNCONFIRMED = "version_unconfirmed"
# The coordinator refused the re-validate read because the bytes are not the
# content it records at the version, which has not moved: a peer's write()
# whose bytes landed before its commit, a change made outside the coordinator,
# a commit's disk write failed (#405), or a write whose commit never reached the
# coordinator (#526). The same answer a version-checked read refuses as the
# split pair (#264), hence the same value as SPLIT_PAIR_REASON. Split out of READ_DENIED because its recovery differs: a
# reacquire returns the bytes on disk but does not record them, so the hold
# repeats until the peer's commit lands or a write() records them.
HOLD_SPLIT_PAIR = "split_pair"
HOLD_READ_DENIED = "read_denied"
# The coordinator records NO content claim for this artifact at all — the
# recorded hash is absent, empty, or the all-``f`` launch-gate sentinel — so it
# cannot vouch that the bytes the decision was derived from ARE the content at
# the version it reports. Split OUT of the residual bucket because the caller's
# recovery differs: write the bytes through the coordinator once, which records
# them (the read before the fence could not), NOT "check the daemon's version
# and call an operator".
# Before this reason existed the empty-recorded-hash form did not HOLD at all:
# ``hash_differs`` needs a TRUTHY recorded hash on both sides, so the generation
# was never demoted and the effect fired against a value nothing backs.
HOLD_CONTENT_CLAIM_ABSENT = "content_claim_absent"
HOLD_GENERATION_UNCONFIRMED = "generation_unconfirmed"

# The closed, published set every consumer matches against
# (``hold_cause in HOLD_REASONS``). Same discipline as
# :data:`READ_AT_VERSION_REASONS` below: the EXACT string values are the WIRE
# CONTRACT, so a reason may be ADDED but is NEVER renamed or repurposed — a
# rename silently un-matches every consumer's branch and downgrades a HOLD it
# no longer recognises. Membership is the only legal test; never a substring of
# the human message (the typed-signal-not-substring house rule).
HOLD_REASONS: frozenset[str] = frozenset(
    {
        HOLD_VERSION_MOVED,
        HOLD_GRANT_RECLAIMED,
        HOLD_GRANT_PREEMPTED,
        HOLD_INPUT_VANISHED,
        HOLD_VERSION_UNCONFIRMED,
        HOLD_SPLIT_PAIR,
        HOLD_READ_DENIED,
        HOLD_CONTENT_CLAIM_ABSENT,
        HOLD_GENERATION_UNCONFIRMED,
    }
)

# What a keyed ``gate()`` call that did not run its effect tells about the key
# (``key_state`` on its ``StaleView`` hold or its ``EffectNotRun``). Not
# reasons: a begin refusal's own reason rides ``begin_outcome.reason``, so these
# never join a ``*_REASONS`` set. Matched by value, never by a message.
#
# - NOT_CHECKED: no begin was sent, so the key is as it was before the call.
# - FRESH: begin found the basis stale and stored nothing; the key stays fresh.
# - RECORDED: the key has a record. ``begin_outcome`` says whose: an admission
#   means this call began it and the effect did not run; a refusal means an
#   earlier attempt holds it.
# - UNKNOWN: begin raised, so whether a record exists is unknown. Conservative:
#   it also covers a begin that never left this process.
KEY_STATE_NOT_CHECKED = "not_checked"
KEY_STATE_FRESH = "fresh"
KEY_STATE_RECORDED = "recorded"
KEY_STATE_UNKNOWN = "unknown"
KEY_STATES: frozenset[str] = frozenset(
    {KEY_STATE_NOT_CHECKED, KEY_STATE_FRESH, KEY_STATE_RECORDED, KEY_STATE_UNKNOWN}
)

# Basis-check hold reasons. A basis check holds for the seven reasons below; the
# fence's four are reused by value (one string, one meaning). Two of the basis
# check's own say the member's path no longer names the thing that was read:
# ``basis_member_unmanaged`` (the path is now outside the managed set) and
# ``basis_member_replaced`` (the record was deleted and registered again, so a
# version number alone no longer identifies what was read). The third,
# ``basis_member_content_differs``, says a member named the hash of the bytes it
# read and the coordinator records another hash at that version. Kept apart from
# HOLD_REASONS because the fence's closed set is a wire contract of its own.
BASIS_MEMBER_UNMANAGED = "basis_member_unmanaged"
BASIS_MEMBER_REPLACED = "basis_member_replaced"
BASIS_MEMBER_CONTENT_DIFFERS = "basis_member_content_differs"

BASIS_HOLD_REASONS: frozenset[str] = frozenset(
    {
        HOLD_VERSION_MOVED,
        HOLD_INPUT_VANISHED,
        HOLD_VERSION_UNCONFIRMED,
        HOLD_CONTENT_CLAIM_ABSENT,
        BASIS_MEMBER_UNMANAGED,
        BASIS_MEMBER_REPLACED,
        BASIS_MEMBER_CONTENT_DIFFERS,
    }
)
"""The closed set a basis check answers with. ``input_vanished`` here excludes a
path that is untracked by policy: the fence folds that case into it, a basis
check reports it as ``basis_member_unmanaged`` because the caller's remedy
differs (the path left the managed set, it did not disappear).
``content_claim_absent`` keeps the fence's meaning: a member named a content
hash, and the coordinator records none for that path to compare it with."""

# ---------------------------------------------------------------------------
# read-at-version rejection vocabulary (plan item N v1, Unit 4 / R5)
# ---------------------------------------------------------------------------
#
# The EXACT string values below are the WIRE CONTRACT: ``read_at_version``
# returns a :class:`~ccs.core.types.VersionedReadRejection` whose ``reason`` is
# ONE of these, and every consumer (the Unit 6 replay resolver, SB-17 later)
# matches with ``reason == CONSTANT`` against :data:`READ_AT_VERSION_REASONS` —
# NEVER a substring of any human message (the typed-signal-not-substring house
# rule, ``docs/solutions/best-practices/typed-signal-not-substring-...``).
# Renaming a value here is a wire break; add, do not mutate.
#
# Six reasons, not seven: ``never_retained`` and ``beyond_horizon`` deliberately
# COLLAPSE into a single ``not_retained``. Once a retained history carries gaps
# (a T-expiry cleanup, or an off->on retention toggle), "never captured" and
# "captured then collected/expired" are UNDECIDABLE from persisted state, so a
# wire-stable constant must not encode a forensic distinction the store cannot
# honestly make (plan Key Decisions: "Rejection vocabulary (6 reasons ...)").
RETENTION_OFF_REASON = "retention_off"
"""Retention was never enabled for this store (``retention_meta()[0]`` False).

Distinct from ``not_retained``: the artifact_versions surface exists on every
v2 sqlite db, so table-presence cannot tell retention-on-unbounded from
retention-never-enabled — the persisted ``retention_enabled`` marker does."""

UNKNOWN_ARTIFACT_REASON = "unknown_artifact"
"""The artifact id is unknown to the registry (``get_artifact`` is None).

Deleted == never-existed: a post-delete read also lands here (delete cascades
the history rows), per the plan's deliberate collapse."""

NOT_RETAINED_REASON = "not_retained"
"""``1 <= version < current`` but no servable retained row exists — it was
never captured (e.g. ``commit_cas(content=None)``), K-evicted, or T-expired.
The single, deliberately-merged reason (see the module note above)."""

EPOCH_MISMATCH_REASON = "epoch_mismatch"
"""An ``expected_epoch`` was supplied and != the registry's
``coordinator_epoch`` — the store was reset (delete-and-recreate) since the
caller captured the epoch, so its retained history is from a different epoch."""

CURRENT_VERSION_REASON = "current_version"
"""``version == current``. The history surface serves HISTORY ONLY; current
content is read via the protocol fetch path (``artifacts`` stores hashes, not
bodies). A read-only consumer cannot obtain current bytes through any surface —
by design (plan Key Decisions: consequence of ``current_version``)."""

FUTURE_VERSION_REASON = "future_version"
"""``version > current``. Preserves the diagnostic ``commit_cas`` keeps via
:class:`~ccs.core.types.CasCorruption`: a requested version ABOVE the current
one suggests a second coordinator writing the same store."""

# The closed set every consumer matches against (``reason in
# READ_AT_VERSION_REASONS``). ``version < 1`` is NOT here — it is a ``ValueError``
# (caller misuse, house style), never a rejection reason.
READ_AT_VERSION_REASONS: frozenset[str] = frozenset(
    {
        RETENTION_OFF_REASON,
        UNKNOWN_ARTIFACT_REASON,
        NOT_RETAINED_REASON,
        EPOCH_MISMATCH_REASON,
        CURRENT_VERSION_REASON,
        FUTURE_VERSION_REASON,
    }
)

# ---------------------------------------------------------------------------
# session.read rejection reasons (SB-17 / TX-1, Unit 3 / R2)
# ---------------------------------------------------------------------------
#
# Wire-stable, ADDITIVE constants carried by
# :class:`~ccs.core.types.SessionReadRejection.reason`. ADDITIVE-only (R7): a NEW
# closed set, never folded into ``READ_AT_VERSION_REASONS`` — ``session_read`` is
# a distinct surface from the bare ``read_at_version`` history read. Consumers
# match ``reason == CONSTANT`` against :data:`SESSION_READ_REASONS`, never on a
# human message (the typed-signal-not-substring house rule). Unit 5 ADDED the
# heartbeat-liveness ``session_invalidated`` reason (a reaped / restart-wiped
# token lands there; a never-opened/malformed token stays ``session_not_found``).
SESSION_NOT_FOUND_REASON = "session_not_found"
"""The ``session_token`` has no pinned cut — unknown, never opened, or released
(``release_session``). A coordinator restart that wiped an in-memory session also
lands here in Unit 3 (the durable Unit-5 liveness/restart taxonomy is later)."""

SESSION_ARTIFACT_NOT_IN_CUT_REASON = "artifact_not_in_cut"
"""The token is a live session but the artifact was NOT in its captured read-set.
Reading an un-pinned artifact mid-session is out of scope and is REJECTED here,
never served from live HEAD (the no-fall-through guarantee)."""

# ---------------------------------------------------------------------------
# session liveness / fail-closed reason (SB-17 / TX-1, Unit 5 / R4)
# ---------------------------------------------------------------------------
#
# ADDITIVE (R7): the heartbeat-liveness fail-closed reason. A session whose pins
# are UNAVAILABLE — reaped by the session-liveness sweep (stale heartbeat),
# GC-raced, or wiped by an in-memory coordinator restart — fails CLOSED with
# this reason, NEVER a live-HEAD fall-through. It is deliberately DISTINCT from
# ``session_not_found``:
#
#   * ``session_invalidated`` — "your session DIED; re-establish it." The token
#     WAS (or structurally still looks like) a real server-minted session, but
#     its cut is gone. Returned for a token that is (a) in the bounded reaped-
#     tombstone, or (b) shaped like a server-minted token (the
#     ``looks_like_session_token`` format predicate) yet has no live cut — the
#     post-restart-unknown case MUST land here so a previously-valid token is
#     never served live HEAD as if still pinned.
#   * ``session_not_found`` — a genuinely-never-opened / malformed token (does
#     not match the server-minted format and is not in the tombstone). Kept
#     reachable additively so a clearly-bogus token is still distinguishable.
#
# Both are fail-closed (typed rejection, never live HEAD); the split only sharpens
# the operator/agent signal ("re-establish" vs "this was never a session"). Wire-
# stable: ADD, never rename ``session_not_found``; consumers match
# ``reason == CONSTANT``, never a substring.
SESSION_INVALIDATED_REASON = "session_invalidated"
"""A live session's pins are unavailable — reaped (stale heartbeat), GC-raced, or
wiped by an in-memory restart. Fails CLOSED (never live HEAD). Distinct from
``session_not_found`` (a never-opened/malformed token): a token that was, or
still structurally looks like, a real server-minted session lands HERE so it is
never mistaken for a fresh empty session and served live HEAD."""

# The closed set every ``session_read`` consumer matches against. ADDITIVE-only:
# disjoint from ``READ_AT_VERSION_REASONS`` (a separate surface, R7).
SESSION_READ_REASONS: frozenset[str] = frozenset(
    {
        SESSION_NOT_FOUND_REASON,
        SESSION_ARTIFACT_NOT_IN_CUT_REASON,
        SESSION_INVALIDATED_REASON,
    }
)

# ---------------------------------------------------------------------------
# session.commit rejection reasons (SB-17 / TX-1, Unit 4 / R3)
# ---------------------------------------------------------------------------
#
# Wire-stable, ADDITIVE constants carried by
# :class:`~ccs.core.types.SessionCommitRejection.reason` — the typed VALIDATION
# rejection of :meth:`CoordinatorService.session_commit` (the token has no pin /
# the artifact is not in the cut), NEVER a silent fall-through. The OCC OUTCOMES
# are NOT here: a lost-race surfaces as the shipped :class:`ConflictDetail`
# (returned unchanged) and corruption as a raised ``CoherenceError`` (the
# ``commit_cas`` taxonomy, preserved byte-for-byte). This set covers ONLY the
# pre-commit validation gate. The two reasons are SHARED with ``session_read``
# (the same token/pin checks), so they REUSE the Unit-3 literals rather than
# minting parallel ones — one token-validation vocabulary across the session
# surface. ADDITIVE-only (R7): a NEW closed set, disjoint from
# ``READ_AT_VERSION_REASONS``; consumers match ``reason == CONSTANT``, never a
# substring. Unit 5 ADDED ``session_invalidated`` (heartbeat-liveness): a reaped /
# restart-wiped token lands there; a never-opened/malformed one stays
# ``session_not_found``.
SESSION_COMMIT_REASONS: frozenset[str] = frozenset(
    {
        SESSION_NOT_FOUND_REASON,
        SESSION_ARTIFACT_NOT_IN_CUT_REASON,
        SESSION_INVALIDATED_REASON,
    }
)

# ---------------------------------------------------------------------------
# begin_session resource-cap rejection reasons (SB-17 / TX-1, Unit 7 / R14)
# ---------------------------------------------------------------------------
#
# ADDITIVE (R7): the resource-bound rejections of
# :meth:`CoordinatorService.begin_session`. ``begin_session`` already returns a
# typed :class:`~ccs.core.types.VersionedReadRejection` for an unknown id
# (``unknown_artifact``); these two reasons EXTEND that typed-return surface for
# the R14 caps that bound the snapshot blast radius (security-calibrated DEFAULTS,
# not post-hoc tuning):
#
#   * ``session_cap_exceeded`` — opening this session would exceed
#     ``max_sessions`` concurrent sessions (the many-sessions GC-starvation DoS
#     bound, threat-model #2). No token minted, no cut pinned.
#   * ``read_set_too_large`` — the ``read_set`` cardinality exceeds
#     ``max_read_set_cardinality`` (the enormous-single-read-set GC-starvation
#     bound, threat-model #2). No token minted, no cut pinned.
#
# Both are PRE-CAPTURE rejections (fail BEFORE any token mint / pin insert), so a
# rejected ``begin_session`` leaves NO half-open session. They reuse the
# ``VersionedReadRejection`` carrier (the same typed return ``begin_session``
# already produces) rather than minting a parallel rejection type. Wire-stable:
# ADD, never rename; consumers match ``reason == CONSTANT``, never a substring.
SESSION_CAP_EXCEEDED_REASON = "session_cap_exceeded"
"""``begin_session`` would exceed ``max_sessions`` concurrent sessions (R14). No
token minted, no cut pinned — the caller retries after a session is released or
reaped. Bounds the many-sessions GC-starvation DoS (threat-model #2)."""

SESSION_READ_SET_TOO_LARGE_REASON = "read_set_too_large"
"""``begin_session``'s ``read_set`` exceeds ``max_read_set_cardinality`` (R14). No
token minted, no cut pinned. Bounds the enormous-single-read-set GC-starvation
DoS (threat-model #2)."""

# The closed set every ``begin_session`` cap-rejection consumer matches against.
# ADDITIVE-only (R7): disjoint from ``READ_AT_VERSION_REASONS`` /
# ``SESSION_READ_REASONS`` / ``SESSION_COMMIT_REASONS``. ``begin_session`` may
# ALSO return ``unknown_artifact`` (the Unit-2 capture rejection), which stays in
# ``READ_AT_VERSION_REASONS``; these are the NET-NEW cap reasons only.
SESSION_BEGIN_CAP_REASONS: frozenset[str] = frozenset(
    {
        SESSION_CAP_EXCEEDED_REASON,
        SESSION_READ_SET_TOO_LARGE_REASON,
    }
)

# ---------------------------------------------------------------------------
# read-only store-open classification signals (Unit 6 hardening)
# ---------------------------------------------------------------------------
#
# Machine-readable signals carried by ``StoreNeedsRecoveryError.reason``
# (``ccs.coordinator.sqlite_registry``). INTERNAL routing values, not the wire
# contract: the CLI's JSON ``reason`` slugs (``needs_recovery`` / ``db_busy`` /
# ``db_corrupt``) stay owned by the resolver error classes. They are chosen by
# SQLite's error code in exactly ONE place
# (``classify_sqlite_operational_signal``), and every consumer branches on
# ``exc.reason == CONSTANT`` from here, never on a substring of the human
# message (the typed-signal-not-substring house rule,
# ``docs/solutions/best-practices/typed-signal-not-substring-...``).
STORE_SIGNAL_WAL_RECOVERY = "wal_recovery"
"""Another process holds the store's WAL index in a state a read-only reader
cannot rebuild (SQLITE_READONLY_RECOVERY). A crashed writer's WAL does not
produce this: a read-only open reads it in place. Remedy: retry once that
process exits, or resolve a copy of ``state.db`` and ``-wal``."""

STORE_SIGNAL_BUSY = "busy"
"""The store is locked by a concurrent writer (SQLITE_BUSY / SQLITE_LOCKED);
retry shortly."""

STORE_SIGNAL_UNREADABLE = "unreadable"
"""The store cannot be read as it is: this user cannot reach or read it,
SQLite must create a sidecar in a directory it cannot write, a writer left a
hot rollback journal, or another SQLite error. The message names the code
and the step that works; consumers fold this into their needs-recovery
surface."""

STORE_OPEN_SIGNALS: frozenset[str] = frozenset(
    {STORE_SIGNAL_WAL_RECOVERY, STORE_SIGNAL_BUSY, STORE_SIGNAL_UNREADABLE}
)

# ---------------------------------------------------------------------------
# cross-runtime store-open guard (sibling Node coordinator hazard)
# ---------------------------------------------------------------------------
#
# The sibling Node coordinator (the agent-coherence-plugin repo) shares the
# SAME ``<workspace>/.coherence/state.db`` path but maintains its OWN migration
# ledger: its v2 adds no schema objects (pending_notices validation) and its v3
# is ``ALTER TABLE agent_states ADD COLUMN deadline_tick`` — while THIS repo's
# v2 adds ``artifact_versions`` and its v3 (SB-17 / TX-1, Unit 2) adds
# ``session_pins``. So the two ledgers assign DIFFERENT meanings to
# ``PRAGMA user_version`` 2 AND 3 on the same file: a Node coordinator opening a
# Python-v3 db (or vice-versa) must DETECT and REJECT rather than silently
# misread the schema. The detection lives in
# ``SqliteArtifactRegistry._reject_foreign_ledger_db`` (the ``schema_runtime``
# lineage stamp + structural ``artifact_versions``/``session_pins`` /
# ``deadline_tick`` probes); the Node side mirrors it.
# ``CrossRuntimeSchemaError`` (defined in
# ``ccs.coordinator.sqlite_registry`` because it subclasses the
# coordinator-layer ``SchemaVersionError`` to keep existing catch-sites
# compatible; core must not import upward) carries THIS wire-stable reason so
# every consumer — and the Node side's mirror check — matches
# ``exc.reason == CONSTANT``, never a substring of the human message (the
# typed-signal-not-substring house rule,
# ``docs/solutions/best-practices/typed-signal-not-substring-...``).
# Renaming the value is a wire break; add, do not mutate.
CROSS_RUNTIME_SCHEMA_REASON = "cross_runtime_schema"

# ---------------------------------------------------------------------------
# schema-version refusal reasons (#345)
# ---------------------------------------------------------------------------
#
# ``SchemaVersionError.reason`` (defined in ``ccs.coordinator.sqlite_registry``
# for the same layering reason as the cross-runtime class above) says WHICH
# refusal a store open raised, so a host can tell "upgrade this build" from
# "this store is broken" without substring-matching the message (the
# typed-signal-not-substring house rule). The error's ``found_version`` is
# the store's raw ``user_version`` under the three version reasons (negative
# under ``schema_unrecognized``) and ``None`` under the other two, so a host
# branches on ``reason``, not on a version comparison. Wire-stable and
# ADDITIVE: renaming a value is a wire break; add, do not mutate.
SCHEMA_OLDER_REASON = "schema_older"
"""The store is at an older Python registry schema that a read-only open
will not migrate. Remedy: re-open it once with a writer (a coordinator start
migrates it)."""

SCHEMA_NEWER_REASON = "schema_newer"
"""The store is stamped past this build's schema: a newer Python coordinator,
or a sibling-runtime ledger this build does not recognize, wrote it. Remedy:
use a build that understands that schema; no build migrates down."""

SCHEMA_UNRECOGNIZED_REASON = "schema_unrecognized"
"""The store's ``user_version`` is negative: no coordinator build stamps it.
Remedy: restore the store from a backup."""

REGISTRY_META_INCOMPLETE_REASON = "registry_meta_incomplete"
"""``registry_meta`` lacks, or holds an unreadable value for, a key every store
carries (``instance_id``, ``sequence_number`` or ``coordinator_epoch``).
Raised after a migration step as well as on a current store, so the error
carries no found version. Remedy: restore the store from a backup."""

SCHEMA_VERSION_REASONS: frozenset[str] = frozenset(
    {
        SCHEMA_OLDER_REASON,
        SCHEMA_NEWER_REASON,
        SCHEMA_UNRECOGNIZED_REASON,
        REGISTRY_META_INCOMPLETE_REASON,
        CROSS_RUNTIME_SCHEMA_REASON,
    }
)

# ---------------------------------------------------------------------------
# one read-write handle per store (#453)
# ---------------------------------------------------------------------------
#
# ``StoreHeldError.reason`` (defined in ``ccs.coordinator.sqlite_registry`` for
# the same layering reason as the schema classes above). The workspace CLI's
# JSON envelope and the store check carry it, so it is wire-stable: add, do
# not mutate.
STORE_HELD_REASON = "store_held"
"""Another read-write handle has the store open: a coordinator, or a registry
in this or another process. A store has one writer. Remedy: go through that
handle (a coordinator's routes), open with ``read_only=True`` to read, or
retry once it closes."""

# ---------------------------------------------------------------------------
# caller-principal refusal reasons (coordinator caller principal, U4)
# ---------------------------------------------------------------------------
#
# The coordinator authenticates the WORKSPACE (one bearer secret), not the
# caller: a request's acting identity is a caller-asserted ``session_id``. A
# caller principal is a coordinator-issued value bound to one acting identity on
# the first claim of that identity, so a request naming the identity can be
# checked against it. The point is accident-resistance and attributability under
# the same-OS-user cooperative-trust model — bearer possession stays full
# authority by design — never a boundary against a process that can read
# ``.coherence/``.
#
# Wire-stable and ADDITIVE, matched by ``reason == CONSTANT`` (the
# typed-signal-not-substring house rule). Deliberately DISJOINT from
# :data:`HOLD_REASONS`: a principal refusal is a client error, never a hold — a
# hold invites a retry, and no retry supplies a principal the caller never had.
CALLER_PRINCIPAL_ABSENT_REASON = "caller_principal_absent"
"""The request names an identity but presents no caller principal. On the wire
a route sends it for an identity that is BOUND, and ``POST /hooks/pre-edit``
also for a request that opts in with ``if_unheld: true``, whatever identity it
names. Any other request presenting none for an identity nobody has claimed is
a client predating the principal, and is admitted."""

CALLER_PRINCIPAL_FOREIGN_REASON = "caller_principal_foreign"
"""The request presents a caller principal that is not the one bound to the
identity it names — minted for another identity, never minted, or presented
for an identity nobody has claimed."""

CALLER_PRINCIPAL_CLAIMED_REASON = "caller_principal_claimed"
"""A mint claim named an identity that is already bound, and did not present
the mint nonce the binding was made with. The first claim of an identity wins;
only a retry of THAT claim (same nonce) re-obtains its principal."""

CALLER_PRINCIPAL_REASONS: frozenset[str] = frozenset(
    {
        CALLER_PRINCIPAL_ABSENT_REASON,
        CALLER_PRINCIPAL_FOREIGN_REASON,
        CALLER_PRINCIPAL_CLAIMED_REASON,
    }
)

CALLER_PRINCIPAL_REFUSAL_REASONS: frozenset[str] = frozenset(
    {CALLER_PRINCIPAL_ABSENT_REASON, CALLER_PRINCIPAL_FOREIGN_REASON}
)
"""The ``reason`` a route's principal refusal carries: HTTP 400 with the body
``{"error": <prose>, "reason": <one of these>}``. A client classifies the
refusal by membership here, never by a substring of ``error``. A refused request
changed nothing — the gate runs before any mutation — so a client may retry it
once it holds the right principal. ``caller_principal_claimed`` is not one of
these: it answers a mint claim, in an HTTP 200 ``{ok: false}`` body."""

# ---------------------------------------------------------------------------
# targeted grant handoff vocabulary (#185)
# ---------------------------------------------------------------------------
#
# A session done with a path hands it to a named successor (a transfer); the
# giver is then fenced on that path while the handoff record is live (the
# artifact's version still equals the version at transfer and the record was
# neither declined nor withdrawn). Wire-stable and ADDITIVE: every value below
# is matched by ``reason == CONSTANT`` or by membership, never by a substring of
# a message (the typed-signal-not-substring house rule); add, never rename.
# Disjoint from :data:`HOLD_REASONS`: none of these invites the reacquire a hold
# does, and the giver's refusal must never be retried.
GIVER_FENCED_REASON = "handed_off"
"""The committer handed this path off and the handoff is still live, so its
write is refused on every write route -- the pessimistic acquire and commit,
the compare-and-swap commit and the batch commit. The refusal names the
successor and the version at transfer. It ends when the successor writes the
path, when the successor declines, or when the giver withdraws on its user's or
host's instruction; a retry, a reacquire or a re-read never ends it. Carried by
:class:`GiverFenced`."""

# Per-grant transfer refusals. A refused grant is left exactly as it was.
HANDOFF_SELF_REASON = "handoff_to_self"
"""The named successor is the caller's own session-level identity, directly or
through a composite (the caller's own subagent) that normalises to it. A
handoff is between sessions."""

HANDOFF_SUCCESSOR_UNKNOWN_REASON = "handoff_successor_unknown"
"""The successor id is well formed but names no identity the coordinator knows:
no bound principal, no registered session, no grant row, or a composite the
live name map no longer holds (it is lost on a coordinator restart)."""

HANDOFF_SUCCESSOR_MALFORMED_REASON = "handoff_successor_malformed"
"""The successor id is not a well-formed agent id."""

HANDOFF_NOT_HELD_REASON = "handoff_not_held"
"""The presented identity holds no claim on the path (no EXCLUSIVE or MODIFIED
grant and no standing SHARED read). Wins over a foreign write holder. Also the
answer to a re-sent transfer once the artifact's version has moved past the
version at transfer."""

HANDOFF_VERSION_UNCONFIRMED_REASON = "handoff_version_unconfirmed"
"""The path has no confirmed version (unconfirmed, or zero), so there is no
version at transfer to fence on. A definite refusal: nothing was written. Not
to be confused with :data:`HANDOFF_TRANSFER_UNCONFIRMED_REASON`, which says the
transfer's own outcome is unknown."""

HANDOFF_IN_FLIGHT_REASON = "handoff_in_flight"
"""Another session's handoff of this path is live. The refusal names that
pending giver and successor and, in static text, what ends it: the successor
declines, the giver withdraws, or any session writes the path. Only the giver of
a live handoff may transfer the path again (which supersedes its record)."""

HANDOFF_OTHER_HOLDER_REASON = "handoff_other_holder"
"""Another session holds this path EXCLUSIVE or MODIFIED, so the caller's claim
is not the write authority to hand on. When the caller also holds nothing
on the path, :data:`HANDOFF_NOT_HELD_REASON` is answered instead: the not-held
reason wins. Its own value, not the compare-and-swap route's ``other_holder``,
so a client can tell a refused grant of a transfer from a refused write by
membership in :data:`HANDOFF_TRANSFER_REFUSAL_REASONS`."""

HANDOFF_ENDED_REASON = "handoff_ended"
"""A re-sent transfer (same giver, successor, path and version) whose record has
ended at an unmoved version: declined, withdrawn, or superseded by the giver's
later transfer of the path. The refusal carries that status; nothing is
written."""

# Accept and decline (the successor's verbs) and withdraw (the giver's verb).
HANDOFF_NOT_SUCCESSOR_REASON = "handoff_not_successor"
"""An accept or decline by a session that is not the live record's successor.
The refusal carries the record's status."""

HANDOFF_NOT_GIVER_REASON = "handoff_not_giver"
"""A withdraw by a session that is not the live record's giver. The refusal
carries the record's status."""

HANDOFF_NOT_LIVE_REASON = "handoff_not_live"
"""An accept, decline or withdraw with no live record to act on: the record was
declined or withdrawn, or the artifact's version moved past the version at
transfer. The refusal carries the record's status."""

# One fail-closed degraded answer per verb: the coordinator could not confirm
# the outcome in time (a watchdog timeout). The outcome is UNKNOWN -- it may
# still land -- so a client never reads one of these as a refusal that changed
# nothing, nor as a success.
HANDOFF_TRANSFER_UNCONFIRMED_REASON = "handoff_transfer_unconfirmed"
HANDOFF_ACCEPT_UNCONFIRMED_REASON = "handoff_accept_unconfirmed"
HANDOFF_DECLINE_UNCONFIRMED_REASON = "handoff_decline_unconfirmed"
HANDOFF_WITHDRAW_UNCONFIRMED_REASON = "handoff_withdraw_unconfirmed"

HANDOFF_TRANSFER_REFUSAL_REASONS: frozenset[str] = frozenset(
    {
        HANDOFF_SELF_REASON,
        HANDOFF_SUCCESSOR_UNKNOWN_REASON,
        HANDOFF_SUCCESSOR_MALFORMED_REASON,
        HANDOFF_NOT_HELD_REASON,
        HANDOFF_VERSION_UNCONFIRMED_REASON,
        HANDOFF_IN_FLIGHT_REASON,
        HANDOFF_OTHER_HOLDER_REASON,
        HANDOFF_ENDED_REASON,
    }
)
"""The handoff-specific reasons a refused grant of a transfer carries in its
per-grant answer."""

HANDOFF_UNCONFIRMED_REASONS: frozenset[str] = frozenset(
    {
        HANDOFF_TRANSFER_UNCONFIRMED_REASON,
        HANDOFF_ACCEPT_UNCONFIRMED_REASON,
        HANDOFF_DECLINE_UNCONFIRMED_REASON,
        HANDOFF_WITHDRAW_UNCONFIRMED_REASON,
    }
)
"""The four degraded answers, one per verb: the outcome is unknown. A client
raises on these and returns every other handoff refusal as a typed value."""

HANDOFF_REASONS: frozenset[str] = (
    frozenset(
        {
            GIVER_FENCED_REASON,
            HANDOFF_NOT_SUCCESSOR_REASON,
            HANDOFF_NOT_GIVER_REASON,
            HANDOFF_NOT_LIVE_REASON,
        }
    )
    | HANDOFF_TRANSFER_REFUSAL_REASONS
    | HANDOFF_UNCONFIRMED_REASONS
)
"""Every wire reason the handoff adds -- the closed set a consumer, and the
protocol corpus's coverage check, matches against."""

# ---------------------------------------------------------------------------
# effect-outcome record vocabulary
# ---------------------------------------------------------------------------
#
# A caller that drives an external side effect (a payment, a deploy, a message)
# records it under a key it owns before the effect runs, and settles it after it
# reconciles the outcome. A begin on a key that is already recorded is refused,
# never admitted again: that refusal is what stops a blind second fire. A begin
# on a fresh key whose inputs moved since the caller read them is refused too,
# and stores nothing.
# Wire-stable and ADDITIVE, matched by ``reason == CONSTANT`` or by membership,
# never by a substring of a message; add, never rename. The library never
# receives settle evidence, only a digest the caller computed over its own
# proof, so a refusal carries the stored record whole.
EFFECT_OUTCOME_UNKNOWN_REASON = "effect_outcome_unknown"
"""A begin on a key whose record is still ``unknown``, whatever the payload
digest: the first attempt may already have fired. The refusal carries the
record, so the caller sees the stored digest. Reconcile the effect with its
provider and settle the key, ``rejected`` only when the effect did not happen
and cannot still happen: a worker still running, or a call already sent, may
yet fire it, and a search or a list that can lag behind may miss it. A call the
provider has only accepted or queued can still happen or fail. When you cannot
tell, leave the key ``unknown`` and report it. Never retry under a new key to
get past it."""

EFFECT_ALREADY_CONFIRMED_REASON = "effect_already_confirmed"
"""A begin with the recorded payload digest on a key settled ``confirmed``:
the effect happened. The refusal carries the record."""

EFFECT_KEY_REJECTED_REASON = "effect_key_rejected"
"""A begin with the recorded payload digest on a key settled ``rejected``: the
effect did not happen, and the key stays spent. To retry, the caller begins the
effect's next retry key, and only once its latest key is settled ``rejected``:
the first key plus ``/2`` for the first retry, then ``/3`` in its place. When
the begin of that latest key answered ``durable`` ``False``, the caller starts
again from the first key instead, on a store that keeps its records. From there,
each begin refused for this reason moves it on to the next retry key. The
library does not check this. Never shorten a key to make a retry key fit."""

EFFECT_PAYLOAD_MISMATCH_REASON = "effect_payload_mismatch"
"""A begin with a different payload digest on a key settled ``confirmed`` or
``rejected``: the key names another effect, or the same one with other payload
bytes, which alone do not make it another effect. The refusal carries the
record with the stored digest. An ``unknown`` record answers
:data:`EFFECT_OUTCOME_UNKNOWN_REASON` instead, whatever the digest."""

EFFECT_BASIS_STALE_REASON = "effect_basis_stale"
"""A begin on a key with no record whose basis the store no longer backs: a
member's version or registration moved; its path has no record or, for a
member without a registration, more than one record carries its path (pass
the member's registration); or, when the member carries an owner generation,
the generation moved with the version unchanged. Compared in the begin's
atomic step, before the insert. Nothing was stored and the key stays fresh.
The coordinator and ``CoherentVolume`` also answer it when they can tell that
a member's read returned bytes that were not the content of the version it
names: it carries the registration that read reported, or it carries none and
the same session read it. The refusal
carries no record and every stale member as the caller passed it, in request
order, never only the first. Do not fire: re-read every input it lists, decide
again, and begin again. A key that is already recorded answers
by its record instead, whatever the basis.

A member without a registration is found by its path alone, so it cannot see
its input deleted and registered again at the same path and version: the
begin is admitted unless the version, or an owner generation the member
carries, also moved. Pass the registration the input was read under."""

EFFECT_NOT_FOUND_REASON = "effect_not_found"
"""A settle of a key that has no record. Checked first; nothing was written."""

EFFECT_NOT_OWNER_REASON = "effect_not_owner"
"""A settle, while the coordinator names no reconciler, by an identity other
than the one that began the key. Checked after :data:`EFFECT_NOT_FOUND_REASON`.
A settle that says nothing about leases gets it too on a key begun with one,
whoever sends it, unless the reconciler rule or the settled state refused it
first: only the key's holder settles it, by its attempt id. The refusal carries
the record, and nothing was written."""

EFFECT_RECONCILER_ONLY_REASON = "effect_reconciler_only"
"""A settle by an identity other than the reconciler the coordinator names,
while it names one. Only that reconciler may then settle any key, from any
process, so the identity that began the key is refused too. Checked after
:data:`EFFECT_NOT_FOUND_REASON`, in place of :data:`EFFECT_NOT_OWNER_REASON`;
the refusal carries the record, and nothing was written."""

EFFECT_ALREADY_SETTLED_REASON = "effect_already_settled"
"""A settle of a key that is already ``confirmed`` or ``rejected``. The refusal
carries the stored record, with its state, settler and evidence digest, and
nothing was written."""

EFFECT_INPUT_INVALID_REASON = "effect_input_invalid"
"""The class reason of :class:`EffectInputInvalid`: a key, payload digest,
identity, settled state or evidence digest outside its bounds, refused before
anything is stored."""

EFFECT_RECORD_UNSUPPORTED_REASON = "effect_record_unsupported"
"""The class reason of :class:`EffectRecordUnsupported`: the registry in use
keeps no effect records."""

EFFECT_OWNER_LIVE_REASON = "effect_owner_live"
"""A settle without an attempt id, or a takeover, of a leased key whose lease is
still running. The refusal carries the time the lease has left. Wait that long,
then take the key over."""

EFFECT_TAKEOVER_REQUIRED_REASON = "effect_takeover_required"
"""A settle without an attempt id of a leased key whose lease has ended. The
holder may still be running, so take the key over first, and settle with the
attempt id the takeover returns."""

EFFECT_ATTEMPT_REPLACED_REASON = "effect_attempt_replaced"
"""A settle or a renewal with an attempt id that does not hold the key: another
caller took the key over, or the id belongs to another key. Do not run the
effect."""

EFFECT_NOT_LEASED_REASON = "effect_not_leased"
"""A takeover, a renewal, or a settle with an attempt id, of a key that was begun
without a lease. Such a key never gets one: its owner, or the reconciler the
coordinator names, settles it without an attempt id."""

EFFECT_LEASE_UNSUPPORTED_REASON = "effect_lease_unsupported"
"""The class reason of :class:`EffectLeaseUnsupported`: the store in use cannot
lease a key. Nothing was stored."""

EFFECT_BEGIN_REFUSAL_REASONS: frozenset[str] = frozenset(
    {
        EFFECT_OUTCOME_UNKNOWN_REASON,
        EFFECT_ALREADY_CONFIRMED_REASON,
        EFFECT_KEY_REJECTED_REASON,
        EFFECT_PAYLOAD_MISMATCH_REASON,
        EFFECT_BASIS_STALE_REASON,
    }
)
"""The reasons a refused begin carries. None of them is an admission: every
one but :data:`EFFECT_BASIS_STALE_REASON` says the key is already recorded,
and that one says the basis moved and nothing was stored."""

EFFECT_SETTLE_REFUSAL_REASONS: frozenset[str] = frozenset(
    {
        EFFECT_NOT_FOUND_REASON,
        EFFECT_NOT_OWNER_REASON,
        EFFECT_RECONCILER_ONLY_REASON,
        EFFECT_ALREADY_SETTLED_REASON,
    }
)
"""The reasons a refused settle carries, checked in this order: not found; then
the settle authority, reconciler only while a reconciler is named and not owner
while none is; then already settled. For a key begun with a lease not owner
comes last, and also while a reconciler is named. A refused settle changed
nothing."""

EFFECT_REASONS: frozenset[str] = (
    EFFECT_BEGIN_REFUSAL_REASONS
    | EFFECT_SETTLE_REFUSAL_REASONS
    | frozenset({EFFECT_INPUT_INVALID_REASON, EFFECT_RECORD_UNSUPPORTED_REASON})
)
"""Every wire reason the effect-outcome record adds."""

EFFECT_TAKEOVER_REFUSAL_REASONS: frozenset[str] = frozenset(
    {
        EFFECT_NOT_FOUND_REASON,
        EFFECT_RECONCILER_ONLY_REASON,
        EFFECT_ALREADY_SETTLED_REASON,
        EFFECT_NOT_LEASED_REASON,
        EFFECT_OWNER_LIVE_REASON,
    }
)
"""The reasons a refused takeover carries, checked in this order: not found;
reconciler only, while a reconciler is named; already settled; not leased; then
owner live. A refused takeover changed nothing."""

EFFECT_RENEW_REFUSAL_REASONS: frozenset[str] = frozenset(
    {
        EFFECT_NOT_FOUND_REASON,
        EFFECT_NOT_LEASED_REASON,
        EFFECT_ALREADY_SETTLED_REASON,
        EFFECT_ATTEMPT_REPLACED_REASON,
    }
)
"""The reasons a refused renewal carries, checked in this order: not found; not
leased; already settled; then attempt replaced. Each one is final for that
attempt."""

EFFECT_ATTEMPT_SETTLE_REFUSAL_REASONS: frozenset[str] = frozenset(
    {
        EFFECT_NOT_FOUND_REASON,
        EFFECT_RECONCILER_ONLY_REASON,
        EFFECT_ALREADY_SETTLED_REASON,
        EFFECT_NOT_LEASED_REASON,
        EFFECT_ATTEMPT_REPLACED_REASON,
        EFFECT_OWNER_LIVE_REASON,
        EFFECT_TAKEOVER_REQUIRED_REASON,
    }
)
"""The reasons a refused settle of a leased key carries, checked in this order:
not found; reconciler only, while a reconciler is named; already settled; not
leased; then, with an attempt id, attempt replaced; and without one, owner live
while the lease runs, else takeover required."""

EFFECT_LEASE_REASONS: frozenset[str] = frozenset(
    {
        EFFECT_OWNER_LIVE_REASON,
        EFFECT_TAKEOVER_REQUIRED_REASON,
        EFFECT_ATTEMPT_REPLACED_REASON,
        EFFECT_NOT_LEASED_REASON,
        EFFECT_LEASE_UNSUPPORTED_REASON,
    }
)
"""The reasons only a call about a lease can meet. No verb without a lease
answers one, so they stand apart from :data:`EFFECT_REASONS`."""


# ---------------------------------------------------------------------------
# MCP-C deny vocabulary (stale-write-guard-fs, 2026-06-18 plan, Unit 1)
# ---------------------------------------------------------------------------
#
# Each fail-closed coherence terminal carries a typed ``.reason`` CONSTANT on its
# class (below). The MCP deny mapper (``ccs.mcp.deny``) classifies by exception
# TYPE and reads ``.reason`` — NEVER a substring of the message, which stays the
# byte-stable coordinator ``permissionDecisionReason`` prose (the model's retry
# loop depends on that stability, auto-memory
# ``project_cc_strict_mode_retry_hazard``; the typed-signal-not-substring house
# rule). Renaming a value is a wire break; add, do not mutate. One exception
# carries a second value per instance: the split-pair read refusal (#264) is a
# :class:`StaleView` whose instance ``.reason`` is :data:`SPLIT_PAIR_REASON`,
# while the mapper keeps answering the class's :data:`STALE_VIEW_REASON`.
STALE_VIEW_REASON = "stale_view"
#: The instance reason of the :class:`StaleView` a read raises when the bytes
#: on disk are not the content the coordinator records at its current version
#: (#264; ``read()`` too since #405): a peer's commit whose bytes have not
#: landed yet, or an out-of-band edit. It names the split, not its cause. The
#: effect fence's hold for the same answer carries it as well, beside
#: ``hold_cause`` :data:`HOLD_SPLIT_PAIR`.
SPLIT_PAIR_REASON = "split_pair"
#: The instance reason of :class:`CommitLanding`: a plain write refused because
#: another session's compare-and-swap commit of the file has not reached disk
#: yet (#670). The MCP mapper keys it by its class like any other stale view.
COMMIT_LANDING_REASON = "commit_landing"
COMMIT_PREEMPTED_REASON = "commit_preempted"
VIEW_WEDGED_REASON = "view_wedged"
COMMIT_UNCONFIRMED_REASON = "commit_unconfirmed"
#: The class reason of :class:`CasRetryable`: the store refused one registry
#: call in a way that proves the call changed nothing, so re-reading and
#: retrying it is safe.
CAS_RETRYABLE_REASON = "cas_retryable"
#: The class reason of :class:`RetentionNotDeclared`: a registry that declares
#: no version retention was asked to keep or read a version's body.
RETENTION_NOT_DECLARED_REASON = "retention_not_declared"
#: The class reason of :class:`BackendBindRefused`: the coordinator refused to
#: start on the registry backend its environment selects. It never falls back
#: to another store.
BACKEND_BIND_REFUSED_REASON = "backend_bind_refused"
#: The class reason of :class:`BackendIncomplete`: the selected backend lacks a
#: member or a declaration the coordinator requires, so it was refused before
#: any connection.
BACKEND_INCOMPLETE_REASON = "backend_incomplete"
#: The causes a :class:`BackendBindRefused` carries. A closed set: a caller
#: branches on ``cause``, never on the message.
BIND_CAUSE_CONFIG = "config"
BIND_CAUSE_DRIVER_MISSING = "driver_missing"
BIND_CAUSE_STATE_LOG = "state_log"
BIND_CAUSE_BACKEND_PINNED = "backend_pinned"
BIND_CAUSE_WORKSPACE_MOVED = "workspace_moved"
BIND_CAUSE_PIN_UNREADABLE = "pin_unreadable"
BIND_CAUSE_OTHER_RUNTIME = "other_runtime"
BIND_CAUSE_STORE_UNAVAILABLE = "store_unavailable"
BIND_CAUSE_STORE_REFUSED = "store_refused"
BIND_CAUSE_FOLD_PROFILE = "fold_profile"
BIND_CAUSE_BACKEND_MISMATCH = "backend_mismatch"
BIND_REFUSAL_CAUSES: frozenset[str] = frozenset(
    {
        BIND_CAUSE_CONFIG,
        BIND_CAUSE_DRIVER_MISSING,
        BIND_CAUSE_STATE_LOG,
        BIND_CAUSE_BACKEND_PINNED,
        BIND_CAUSE_WORKSPACE_MOVED,
        BIND_CAUSE_PIN_UNREADABLE,
        BIND_CAUSE_OTHER_RUNTIME,
        BIND_CAUSE_STORE_UNAVAILABLE,
        BIND_CAUSE_STORE_REFUSED,
        BIND_CAUSE_FOLD_PROFILE,
        BIND_CAUSE_BACKEND_MISMATCH,
    }
)
#: The class reason of :class:`SecretRotationRefused`: a rotation of the
#: workspace's access key refused and left the old key in place.
SECRET_ROTATION_REFUSED_REASON = "secret_rotation_refused"
#: The class reason of :class:`SecretRotationUnconfirmed`: a rotation put the
#: new key in place but cannot tell whether a coordinator kept the old one.
SECRET_ROTATION_UNCONFIRMED_REASON = "secret_rotation_unconfirmed"
#: The causes a :class:`SecretRotationRefused` carries. A closed set: a caller
#: branches on ``cause``, never on the message.
ROTATION_CAUSE_COORDINATOR_RUNNING = "coordinator_running"
ROTATION_CAUSE_NODE_COORDINATOR_RUNNING = "node_coordinator_running"
ROTATION_CAUSE_NO_WORKSPACE_STATE = "no_workspace_state"
#: The workspace lock could not be taken; ``server.pid`` was replaced,
#: emptied, or written with lines that do not name the plugin's Node
#: coordinator while the rotation held it; or a check made under it could not
#: tell whether a coordinator serves.
ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE = "workspace_lock_unavailable"
ROTATION_CAUSE_UNSUPPORTED_PLATFORM = "unsupported_platform"
SECRET_ROTATION_CAUSES: frozenset[str] = frozenset(
    {
        ROTATION_CAUSE_COORDINATOR_RUNNING,
        ROTATION_CAUSE_NODE_COORDINATOR_RUNNING,
        ROTATION_CAUSE_NO_WORKSPACE_STATE,
        ROTATION_CAUSE_WORKSPACE_LOCK_UNAVAILABLE,
        ROTATION_CAUSE_UNSUPPORTED_PLATFORM,
    }
)
#: The prefix of the reason in the coordinator's failure envelope, HTTP 200
#: ``{"ok": false, "reason": "internal: <Type>"}``: what it answers when a
#: route's work, or the caller-principal gate's store read, raised. The answer
#: decides nothing, so a client reads the request's outcome as unknown. The
#: exception's type follows the prefix, which is why this one reason is matched
#: as a prefix; the prefix itself is fixed.
HANDLER_FAILURE_REASON_PREFIX = "internal: "
CAS_EXHAUSTED_REASON = "cas_exhausted"
INTERNAL_CONCURRENCY_REASON = "internal_concurrency_error"
# Option-A single-shot CAS (MCP-C Unit 5): the caller's expected_version no
# longer matches the coordinator's current version. Typed-conflict, NOT
# auto-merge — the agent re-reads at current_version, re-merges, and retries.
VERSION_MISMATCH_REASON = "version_mismatch"
# No usable answer from the coordinator; the write is NOT version-committed.
# Two producers share it: the MCP mapper synthesizes it for a volume that is
# not attached (Type B), and it is the class reason of
# :class:`CoordinatorUnreachable`, which the strict surfaces raise.
COORDINATOR_UNAVAILABLE_REASON = "coordinator_unavailable"
#: The class reason of :class:`CoordinatorFailed`: the coordinator answered a
#: read, or a volume's release of an earlier attempt's write grant (#401), with
#: its failure envelope (#259), or could not decide a refuse-mode grant request
#: in time.
COORDINATOR_FAILED_REASON = "coordinator_failed"
#: The coordinator's refusal of a ``pre-edit`` that opted in with
#: ``if_unheld: true`` and that it could not decide in time. A live, busy
#: coordinator answers it, so it is not :data:`COORDINATOR_UNAVAILABLE_REASON`.
#: A request that did not opt in still gets the degraded admit.
UNAVAILABLE_REASON = "unavailable"
#: The class reason of :class:`OtherHolder`: another agent holds the artifact
#: EXCLUSIVE or MODIFIED. A ``pre-edit`` that opted in with ``if_unheld: true``
#: is refused with it, and ``post-edit-cas`` returns the same value when a
#: commit meets a holder. The two routes ask different things of a client (back
#: off, against re-read and retry), so a client reads it by route. Not
#: :data:`HANDOFF_OTHER_HOLDER_REASON`, which refuses a transfer.
OTHER_HOLDER_REASON = "other_holder"


class CoherenceError(Exception):
    """Base error for coherence domain failures."""


def _is_handler_failure_reason(reason: object) -> bool:
    """Whether ``reason`` is the coordinator's failure envelope's: a string
    with :data:`HANDLER_FAILURE_REASON_PREFIX`, matched exactly, so a reason
    worded any other way stays an ordinary refusal (#259)."""
    return isinstance(reason, str) and reason.startswith(HANDLER_FAILURE_REASON_PREFIX)


def _is_generation(value: object) -> TypeGuard[int]:
    # bool is an int subclass, and True is no generation.
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _generation_pair(captured: object, owner: object) -> tuple[int, int] | None:
    """A commit refusal's ``(captured_generation, owner_generation)``, or
    ``None`` when the pair is absent or malformed.

    Generations start at 0 and only grow, so a negative, a bool, a non-int or
    a lone value is no generation, and half a pair names no lost token: the
    pair is kept or dropped whole. The one rule for every place that parses or
    emits the pair, so they cannot disagree. Never raises, because exception
    constructors call it with whatever a response body held."""
    if _is_generation(captured) and _is_generation(owner):
        return captured, owner
    return None


class _PairCarrier(Protocol):
    @property
    def captured_generation(self) -> int | None: ...

    @property
    def owner_generation(self) -> int | None: ...


def _generation_pair_fields(refusal: _PairCarrier) -> dict[str, int]:
    """A refusal's pair as two body or result keys, both or neither, so a
    response never carries a null or half a pair."""
    pair = _generation_pair(refusal.captured_generation, refusal.owner_generation)
    if pair is None:
        return {}
    captured, owner = pair
    return {"captured_generation": captured, "owner_generation": owner}


class _EpochCarrier(Protocol):
    """A refusal that may say which coordinator epochs it compared."""

    @property
    def named_epoch(self) -> str | None: ...

    @property
    def store_epoch(self) -> str | None: ...


def _epoch_fields(refusal: _EpochCarrier) -> dict[str, dict[str, str | None]]:
    """The two numbers of an epoch refusal as one body key, the one the commit
    named and the store's, or nothing for any other refusal. The key is not the
    one a view's number is answered under, so a client cannot take the store's
    number here for the number of what it read."""
    if refusal.store_epoch is None:
        return {}
    return {"epochs": {"named": refusal.named_epoch, "store": refusal.store_epoch}}


class _CarriesGenerationPair:
    """The keyword-only ``captured_generation`` / ``owner_generation`` a commit
    refusal carries, kept or dropped whole by :func:`_generation_pair` and
    never part of the message. Not an exception base, so it changes no
    ``except`` clause; the class defaults keep both attributes on a subclass
    that bypasses ``__init__``."""

    captured_generation: int | None = None
    owner_generation: int | None = None

    def __init__(
        self,
        *args: object,
        captured_generation: object = None,
        owner_generation: object = None,
    ) -> None:
        super().__init__(*args)
        self._adopt_generation_pair(captured_generation, owner_generation)

    def _adopt_generation_pair(self, captured: object, owner: object) -> None:
        pair = _generation_pair(captured, owner)
        if pair is not None:
            self.captured_generation, self.owner_generation = pair


class StaleReadGeneration(_CarriesGenerationPair, CoherenceError):
    """The read-generation fence rejected a commit: the committer's
    read_generation is older than the artifact's current owner_generation --
    its captured ownership/read-claim was superseded by a sweep reclamation.

    Raised on the pessimistic ``commit()`` path; the OCC
    ``commit_cas`` path returns a :class:`ConflictDetail` with the same reason
    instead. Retry-eligible: ``reacquire()`` + fresh read + re-commit. Carries
    ``STALE_READ_GENERATION_REASON`` so the client classifier matches it
    exactly (never on the human message).

    :attr:`captured_generation` and :attr:`owner_generation` are the two values
    the fence compared, as on :class:`ConflictDetail`. They are keyword-only
    and never enter the message, which stays whatever the raise site wrote;
    both are ``None`` (the class default) when no valid pair was passed."""

    reason = STALE_READ_GENERATION_REASON


#: What to do after each epoch refusal, shared by every message that names one.
_EPOCH_ADVICE: dict[str, str] = {
    EPOCH_STALE_REASON: (
        "(no write landed; the coordinator epoch has advanced since this view was "
        "read — reacquire and re-read, then make the change on what that returns)"
    ),
    EPOCH_REQUIRED_REASON: (
        "(no write landed; the commit names no coordinator epoch, and this "
        "coordinator takes none without — reacquire and re-read, then make the "
        "change on what that returns; if that is refused too, upgrade this client "
        "and give it the coordinator's https address)"
    ),
}


class EpochRefused(CoherenceError):
    """A commit under a write grant was refused over the coordinator epoch it
    names. Nothing landed, and the refusal says nothing about the grant.

    The form of the refusal for a commit that raises; a compare-and-swap
    returns a :class:`~ccs.core.types.ConflictDetail` with the same reason.
    ``reason`` is one of :data:`EPOCH_REFUSAL_REASONS`; any other is a
    ``ValueError``. :attr:`named_epoch` and :attr:`store_epoch` are the two
    numbers compared, as on :class:`~ccs.core.types.ConflictDetail`,
    keyword-only and never in the message. Pickles whole."""

    def __init__(self, reason: str, *, named_epoch: str | None = None, store_epoch: str | None = None) -> None:
        if reason not in EPOCH_REFUSAL_REASONS:
            raise ValueError(f"not a coordinator epoch refusal: {reason!r}")
        super().__init__(f"{reason} {_EPOCH_ADVICE[reason]}")
        self.reason = reason
        self.named_epoch = named_epoch
        self.store_epoch = store_epoch

    def __reduce__(self) -> tuple[type[EpochRefused], tuple[str], dict[str, str | None]]:
        return type(self), (self.reason,), {"named_epoch": self.named_epoch, "store_epoch": self.store_epoch}


class CommitNotAllowed(_CarriesGenerationPair, CoherenceError):
    """The coordinator refused a pessimistic commit because the committer does
    not hold the artifact's write grant (M or E): a sweep reclaimed it, a peer
    preempted it, or it never held one. Nothing landed.

    Raised by ``CoordinatorService.commit``. The message is the refusal's
    prose, ``commit_not_allowed ...`` (naming the reclaim trigger and tick
    when a sweep reclaimed the grant). A registry whose store takes the
    commit in one call raises it from that call, and a registry's fenced
    persist raises it when another writer took the grant first; the pair then
    comes from the store's deciding read.

    :attr:`captured_generation` is the read_generation the coordinator
    recorded at the committer's last claim; :attr:`owner_generation` is the
    artifact's ownership generation. Both are read in the same decision as
    the refusal. ``captured < owner`` means some write claim on the artifact
    ended without a version move after the committer's claim was recorded (a
    release, a reclaim or a handoff); it does not say why this committer
    lost, and the two are not ordered otherwise. Both are ``None`` (the class
    default) when the committer has no recorded claim. Keyword-only, never in
    the message; recovery follows the refusal, never the pair."""


class OccCallerTransientError(CoherenceError):
    """Retry-eligible OCC precondition: the caller is mid-transient at CAS time.

    Raised by ``CoordinatorService.commit_cas`` when a peer invalidated the
    caller between its fresh read and its commit-CAS — the registry left an
    invalidation transient that ``commit_cas`` rejects as a precondition. This
    is a LOST RACE, not corruption: a fresh identity (via ``reacquire()``) has
    no transient, so the client may retry.

    A dedicated type so the wire reason (:data:`OCC_CALLER_TRANSIENT_REASON`,
    surfaced by the coordinator server) is decoupled from the human-readable
    message — a reword of the message can no longer break the client's
    substring-free retry classification. The M/E-rejection and
    artifact-not-found branches of ``commit_cas`` stay plain
    :class:`CoherenceError`; only the transient precondition is retry-eligible.
    """


class SessionInvalidated(CoherenceError):
    """A snapshot session's pins are unavailable — fail-closed (SB-17 / TX-1,
    Unit 5 / R4). The session-liveness sweep reaped it (stale heartbeat), a GC
    race dropped a pinned body, or an in-memory coordinator restart wiped the
    pin store. The session can no longer serve its consistent cut, so any
    ``session_read`` / ``session_commit`` against it MUST fail closed — NEVER a
    live-HEAD fall-through.

    Carries :data:`SESSION_INVALIDATED_REASON` so a consumer classifies it by
    type / ``.reason`` (the typed-signal-not-substring house rule), distinct from
    a generic :class:`CoherenceError`. The service-layer ``session_read`` /
    ``session_commit`` surface returns the typed REJECTION
    (:class:`~ccs.core.types.SessionReadRejection` /
    :class:`~ccs.core.types.SessionCommitRejection`) carrying this same reason
    rather than raising, mirroring the ``ConflictDetail`` discipline; this
    exception is the raise-form for callers (e.g. an effect-gate, Unit 6) that
    want a hard failure on a dead session.

    Recovery is to OPEN A NEW SESSION (re-establish the cut + re-read), exactly
    like a ``version_mismatch`` HELD — the dead cut is not retry-eligible in
    place."""

    reason = SESSION_INVALIDATED_REASON


class CallerPrincipalRefused(CoherenceError):
    """A request's caller principal does not establish the identity it names,
    or a mint claim does not become an already-bound identity.

    ``reason`` is one of :data:`CALLER_PRINCIPAL_REASONS`; consumers branch on
    it, never on the message. The message never carries a principal or a mint
    nonce: it is written to logs and response ``detail`` fields, and a principal
    appears on exactly one response — the mint response that issues it.

    ``settled`` says whether the refusal is the session's settled state.
    ``True`` (the default): claiming again with the session's own nonce
    cannot cure it — the session is bound under another nonce, or the claim
    handed back the very principal that was refused — so every later request
    from this session meets the same answer, and only a new session claims
    its own. ``False``: the request was refused, but the recovery claim's
    ANSWER was lost (a transport blip, a watchdog-degraded claim), so nothing
    is known about the session's standing; the client claims again with the
    same nonce by itself — a long-lived volume, and a one-shot hook client
    holding no stored principal, before the next request; the substrate
    session, and a hook client whose stored principal is stale, when that
    request is refused — and the request may then be admitted. A consumer that tells an
    agent what to do next branches on this, never on the message: read as
    settled, a lost answer sends the agent to a new session for a state its
    next call cures.
    """

    def __init__(self, reason: str, message: str, *, settled: bool = True) -> None:
        super().__init__(message)
        self.reason = reason
        self.settled = settled

    def __reduce__(
        self,
    ) -> tuple[type[CallerPrincipalRefused], tuple[str, str], dict[str, object]]:
        return type(self), (self.reason, str(self)), {**self.__dict__, "args": self.args}


# A start's refusal of this workspace's ``.coherence`` (#498). One class-level
# reason, so every surface (the exception, ``--check-store``, the workspace
# envelope) answers one token; ``kind`` says which rule refused it. Wire-stable
# and ADDITIVE, matched by ``reason == CONSTANT`` / ``kind in KINDS``, never by
# a substring of the message.
COHERENCE_DIR_REFUSED_REASON = "coherence_dir_refused"
COHERENCE_LINK_KIND = "coherence_link"
"""``.coherence`` is a symlink, or an entry directly inside it is one."""

COHERENCE_NOT_A_DIRECTORY_KIND = "coherence_not_a_directory"
"""``.coherence`` exists and is not a directory: a regular file, FIFO, socket or
device."""

COHERENCE_SPECIAL_ENTRY_KIND = "coherence_special_entry"
"""An entry directly inside ``.coherence`` is a FIFO, socket or device, which no
coordinator creates and whose open can block a start."""

EFFECT_RECONCILER_INVALID_KIND = "effect_reconciler_invalid"
"""``.coherence/effect-reconciler.json`` is there and a start cannot read it as
exactly one reconciler: not a regular file, too large, unreadable, or not in
its one form. A start never reads such a file as naming no reconciler, which
would let each key's owner settle it."""

COHERENCE_DIR_REFUSAL_KINDS: frozenset[str] = frozenset(
    {
        COHERENCE_LINK_KIND,
        COHERENCE_NOT_A_DIRECTORY_KIND,
        COHERENCE_SPECIAL_ENTRY_KIND,
        EFFECT_RECONCILER_INVALID_KIND,
    }
)


class CoherenceDirRefused(CoherenceError):
    """A coordinator start refused this workspace's ``.coherence`` (#498): it is
    a symlink or not a directory, or it holds a symlink, FIFO, socket or device
    directly inside it, or an effect-reconciler file the start cannot read as
    one reconciler. Nothing was written, joined or probed.

    Not a :class:`CoordinatorUnreachable`: no retry, and no coordinator started
    later, clears it. A person replaces the link, mounts a directory at
    ``.coherence`` or rewrites the reconciler file, then builds a new volume or
    session. Carries
    :data:`COHERENCE_DIR_REFUSED_REASON` on the class; ``kind`` (one of
    :data:`COHERENCE_DIR_REFUSAL_KINDS`) says which rule refused it, and
    ``path`` is the refused path, raw: a CLI escapes it before printing. It
    rebuilds from its three fields, so it pickles whole across a process
    boundary.
    """

    reason = COHERENCE_DIR_REFUSED_REASON

    def __init__(self, kind: str, path: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind
        self.path = path

    def __reduce__(
        self,
    ) -> tuple[type[CoherenceDirRefused], tuple[str, str, str], dict[str, object]]:
        return type(self), (self.kind, self.path, str(self)), {**self.__dict__, "args": self.args}


# A volume's refusal of a path that names, or comes to reach, the workspace's
# coordinator state directory. One class-level reason; ``kind`` says which rule
# refused it. Wire-stable and ADDITIVE, matched by ``reason == CONSTANT`` /
# ``kind in KINDS``, never by a substring of the message.
WORKSPACE_PATH_REFUSED_REASON = "workspace_path_refused"
WORKSPACE_STATE_KIND = "coordinator_state"
"""The path, with its links followed, leads into a coordinator state
directory: a component named ``.coherence`` at any depth, in any letter case,
or the workspace's own state directory under another name. It holds a
coordinator's own files and never a workspace file."""

WORKSPACE_LINK_KIND = "link_on_path"
"""A directory or file on the path was a link when the volume opened it: one
put there after the path was resolved through its links, or one that loops,
which the resolve leaves in place. The volume follows neither."""

WORKSPACE_STATE_FILE_LINK_KIND = "state_file_link"
"""The file is another name, made by a hard link, for a file directly inside
the workspace's coordinator state directory, or that could not be ruled out
(the state directory could not be listed). Its bytes are a state file's."""

WORKSPACE_PATH_REFUSAL_KINDS: frozenset[str] = frozenset(
    {WORKSPACE_STATE_KIND, WORKSPACE_LINK_KIND, WORKSPACE_STATE_FILE_LINK_KIND}
)

_WORKSPACE_PATH_REFUSED_MESSAGES: dict[str, str] = {
    WORKSPACE_STATE_KIND: (
        "the path leads into a coordinator state directory (.coherence, at any depth), "
        "which holds no workspace file, so nothing in it was read or written"
    ),
    WORKSPACE_LINK_KIND: (
        "a directory or file on the path is a link the volume does not follow (one put "
        "there after the path was resolved, or one that loops), so nothing was read or "
        "written through it; name the file by a path that does not change"
    ),
    WORKSPACE_STATE_FILE_LINK_KIND: (
        "the file is another name (a hard link) for a file in the coordinator's state "
        "directory (.coherence), or that could not be ruled out, so it was neither read "
        "nor written; give the workspace its own copy of the file instead of a link"
    ),
}


class WorkspacePathRefused(CoherenceError):
    """A :class:`~ccs.adapters.coherent_volume.CoherentVolume` refused a path:
    with its links followed it is in a coordinator state directory, a link
    the volume does not follow was on it when the volume opened the file, or
    the file it opened is another name for a state file. Nothing in the state
    directory, and nothing through the link, was read, hashed, written or
    replaced.

    The message is fixed per ``kind`` (one of
    :data:`WORKSPACE_PATH_REFUSAL_KINDS`) and never contains the path, the
    workspace root or any file content. Neither a ``ValueError`` nor an
    ``OSError``, so no handler for a bad value or a disk error takes it for
    one. Carries :data:`WORKSPACE_PATH_REFUSED_REASON` on the class and
    rebuilds from its kind, so it pickles whole across a process boundary.
    """

    reason = WORKSPACE_PATH_REFUSED_REASON

    def __init__(self, kind: str) -> None:
        super().__init__(_WORKSPACE_PATH_REFUSED_MESSAGES[kind])
        self.kind = kind

    def __reduce__(self) -> tuple[type[WorkspacePathRefused], tuple[str], dict[str, object]]:
        return type(self), (self.kind,), {**self.__dict__, "args": self.args}


# A start's refusal of this workspace's policy file or its lock (#499). One
# class-level reason, so every surface answers one token; ``kind`` says which
# step refused it. Wire-stable and ADDITIVE, matched by
# ``reason == CONSTANT`` / ``kind in KINDS``, never by a substring of the message.
POLICY_FILE_REFUSED_REASON = "policy_file_refused"
POLICY_FILE_UNLOADABLE_KIND = "policy_file_unloadable"
"""The policy file cannot be loaded: it is unreadable, a link, not a regular
file, not valid YAML or not a list. It keeps the policy routes' own text."""

POLICY_LOCK_NOT_REGULAR_KIND = "policy_lock_not_regular"
"""The policy file's lock file is not a regular file: a link, directory, FIFO,
socket or device."""

POLICY_WRITE_FAILED_KIND = "policy_write_failed"
"""Creating ``.coherence``, creating or locking a lock file, or preparing or
replacing a policy file failed, for example on a full or read-only disk."""

POLICY_FILE_REFUSAL_KINDS: frozenset[str] = frozenset(
    {
        POLICY_FILE_UNLOADABLE_KIND,
        POLICY_LOCK_NOT_REGULAR_KIND,
        POLICY_WRITE_FAILED_KIND,
    }
)


class PolicyFileRefused(CoherenceError):
    """A coordinator start could not load, lock or write this workspace's
    policy file (#499). Nothing was started.

    Not a :class:`CoordinatorUnreachable`: no retry, and no coordinator started
    later, clears it. A person fixes the named file (or frees the disk), then
    starts again. Carries :data:`POLICY_FILE_REFUSED_REASON` on the class;
    ``kind`` (one of :data:`POLICY_FILE_REFUSAL_KINDS`) says which step
    refused it, and ``path`` is the absolute path of the file it concerns, raw:
    a CLI escapes it before printing. It rebuilds from its three fields, so it
    pickles whole across a process boundary.
    """

    reason = POLICY_FILE_REFUSED_REASON

    def __init__(self, kind: str, path: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind
        self.path = path

    def __reduce__(
        self,
    ) -> tuple[type[PolicyFileRefused], tuple[str, str, str], dict[str, object]]:
        return type(self), (self.kind, self.path, str(self)), {**self.__dict__, "args": self.args}


class GiverFenced(CoherenceError):
    """The committer handed this path off, and the handoff is still live: its
    write is refused, on the pessimistic route and the compare-and-swap route
    alike, and nothing landed.

    A terminal, never retried: no reacquire, re-read or re-merge ends the fence,
    because it is keyed on the giver's session-level identity, which a fresh
    incarnation keeps. It ends when the successor writes the path, when the
    successor declines, or when the giver withdraws on its user's or host's
    instruction -- so the giver stops and reports to its user or host.

    Carries :data:`GIVER_FENCED_REASON` on the class, so a consumer classifies it
    by type or ``.reason``, never by the message, plus ``successor`` (the
    session-level id the path was handed to) and ``version_at_transfer``.
    ``artifact_id`` names what was refused: the artifact id in process, a path
    on a client. ``successor`` is the id as the raise site has it -- a ``UUID``
    in process, the wire string on a client -- and the constructor never
    parses it, because an exception constructor must not raise.
    """

    reason = GIVER_FENCED_REASON

    def __init__(
        self, artifact_id: object, successor: UUID | str, version_at_transfer: int
    ) -> None:
        super().__init__(
            f"{GIVER_FENCED_REASON} artifact={artifact_id} successor={successor} "
            f"version_at_transfer={version_at_transfer} (no write landed: this was "
            "handed off to the successor at that version. The fence ends when the "
            "successor writes it, when the successor declines, or when the giver "
            "withdraws on its user's or host's instruction; stop and report, a "
            "retry cannot clear it)"
        )
        self.artifact_id = artifact_id
        self.successor = successor
        self.version_at_transfer = version_at_transfer

    def __reduce__(
        self,
    ) -> tuple[
        type[GiverFenced],
        tuple[object, UUID | str, int],
        dict[str, object],
    ]:
        return (
            type(self),
            (self.artifact_id, self.successor, self.version_at_transfer),
            {**self.__dict__, "args": self.args},
        )


class OtherHolder(CoherenceError):
    """Another agent holds the artifact EXCLUSIVE or MODIFIED, so a write that
    asked to take it only if nobody holds it is refused, and nothing changed
    hands: the holder keeps its grant and the caller gains none.

    The caller backs off, then reads the artifact again before it writes: a write
    built without reading overwrites whatever the holder committed once the
    artifact comes free. The holder lets go when it releases the artifact, hands
    it on, or is reclaimed: by the Python coordinator's sweep, or, on the Node
    coordinator, by an opted-in request once the grant is 30 minutes old.

    A registry whose writers run in several processes also raises it when a
    grant into EXCLUSIVE or MODIFIED meets another agent's grant that a
    different process recorded first; nothing changed hands then either.

    Carries :data:`OTHER_HOLDER_REASON` on the class, so a consumer classifies
    it by type or ``.reason``, never by the message, plus ``holder_agent_id``,
    the agent the decision found holding. ``artifact_id`` names what was
    refused: the artifact id in process, a path on a client. The holder is a
    ``UUID`` in process and the wire string on a client, and the constructor
    never parses either, because an exception constructor must not raise. It
    rebuilds from its two fields, so it pickles whole across a process
    boundary.
    """

    reason = OTHER_HOLDER_REASON

    def __init__(self, artifact_id: object, holder_agent_id: UUID | str | None) -> None:
        super().__init__(
            f"{OTHER_HOLDER_REASON} artifact={artifact_id} holder={holder_agent_id} "
            "(nothing changed hands: another agent holds this for writing. Back off, "
            "then read the file again before you write: a write built without reading "
            "overwrites what the holder committed. It is free once the holder releases "
            "it, hands it on, or is reclaimed)"
        )
        self.artifact_id = artifact_id
        self.holder_agent_id = holder_agent_id

    def __reduce__(self) -> tuple[type[OtherHolder], tuple[object, UUID | str | None]]:
        return (type(self), (self.artifact_id, self.holder_agent_id))


#: Why a refuse-mode volume refused a write through a link out of its managed set.
LINK_OUT_OF_MANAGED_REASON = "link_out_of_managed"


class LinkOutOfManaged(CoherenceError):
    """A volume built with ``on_held="refuse"`` was asked to write a path whose
    name lies under its managed globs but which reaches, through a link on the
    path, a file outside them. Nothing was sent and nothing was written.

    The refusal of a held file applies on managed paths only, so the write would
    take the file from whichever agent holds it, outside the guarantee the
    volume was built for. Write the target by its own path from a volume that
    may displace its holder, or point the link inside the managed set.

    Carries :data:`LINK_OUT_OF_MANAGED_REASON` on the class, so a consumer
    classifies it by type or ``.reason``, never by the message, plus ``path``
    (as the caller wrote it), ``link`` (the link on it, relative to the
    workspace root) and ``target`` (the file the write reaches, relative to the
    root). It rebuilds from those three, so it pickles whole across a process
    boundary.
    """

    reason = LINK_OUT_OF_MANAGED_REASON

    def __init__(self, path: str, link: str, target: str) -> None:
        super().__init__(
            f"{LINK_OUT_OF_MANAGED_REASON} path={path} link={link} target={target} "
            "(nothing was sent or written: the link lies under managed and leads to a "
            "file outside it, where refuse mode cannot keep the file from its holder. "
            "Write the target by its own path from a volume that may displace its "
            "holder, or point the link inside managed)"
        )
        self.path = path
        self.link = link
        self.target = target

    def __reduce__(self) -> tuple[type[LinkOutOfManaged], tuple[str, str, str]]:
        return (type(self), (self.path, self.link, self.target))


class CoherenceDegradedWarning(UserWarning):
    """Emitted once per adapter instance when a coherence error degrades to fallback.

    Canonical home so every adapter (CCSStore, OpenAIAgentsAdapter, ...) emits and
    catches the *same* class — ``from ccs.adapters import CoherenceDegradedWarning``
    must match whatever any adapter raises.
    """


class CoherenceTopologyWarning(UserWarning):
    """Emitted when an adapter is used in a topology its coherence model can't fully cover.

    Example: an OpenAI Agents run that combines a server-side ``conversation_id`` with
    multi-agent handoffs, where the SDK disables ``input_filter`` / nested handoff
    history — so handoff-history coherence is unavailable. Surfaced once, never silent.
    """


class HandoffPathsInvalid(ValueError):
    """A transfer named no path, or one path twice (two spellings of one file
    count): the caller's error, raised before anything is sent. A
    ``ValueError``, as ``atomic_publish``'s refusal of an empty or repeated
    write-set is, and its own type so a caller catches exactly it: a broader
    ``except ValueError`` around a transfer would also swallow a fault after
    the request went out, which must read as an unknown outcome instead."""


class ForgetRefused(ValueError):
    """A registry's ``forget_agent`` refused, deleting nothing, because the
    identity still holds a write grant (EXCLUSIVE or MODIFIED). A
    ``ValueError``, and its own type so the coordinator logs and passes over
    exactly this refusal: any other error inside a forget is a fault."""


class InvalidTransitionError(CoherenceError):
    """Raised when the MESI transition table rejects a state transition."""

    def __init__(self, from_state: str, to_state: str, trigger: str):
        super().__init__(f"invalid_transition from={from_state} to={to_state} trigger={trigger}")
        self.from_state = from_state
        self.to_state = to_state
        self.trigger = trigger


class InvariantViolationError(CoherenceError):
    """Raised when a runtime invariant check fails."""


class CasRetriesExhausted(_CarriesGenerationPair, CoherenceError):
    """Raised when an optimistic-concurrency commit-CAS retry loop is exhausted.

    The typed terminal failure for the OCC write path (plan Unit 5, R6 /
    R-OCC-6). When ``AgentRuntime.write_cas`` or ``CoherentVolume.write_cas`` has
    retried ``commit_cas`` the allowed number of times and every attempt was
    refused (``ConflictDetail``), the loop surfaces THIS rather than silently
    dropping the write. A ``CasRetriesExhausted`` therefore means *no mutation
    landed for this caller* — the cache is left at the latest observed
    (refreshed) version, never corrupted with an unconfirmed write.

    :attr:`last_conflict_reason` is the coordinator's reason for the LAST
    refusal, when the raise site has it; earlier attempts may have been refused
    for other reasons. ``version_mismatch`` is a lost race. ``other_holder`` is
    not: another agent holds the grant at an unchanged version. Against the
    cross-process coordinator (``CoherentVolume``) nothing the caller does
    releases it. The holder does: a Claude Code session at its turn end, a
    ``CoherentVolume`` when it calls ``release()`` on the file or ``close()``,
    or at its own next ``write_cas`` of that file or any ``write_cas`` retry,
    ``write_cas_at``, ``atomic_publish`` or ``reacquire()`` (a
    ``session-stop`` naming only that volume's ``session_id`` releases
    nothing). Otherwise the coordinator's reclaim
    does. In process (``AgentRuntime``) the loop's own re-fetch
    downgrades the holder, so ``other_holder`` there clears on the next attempt
    unless the holder re-acquires.

    A subclass of :class:`CoherenceError` so the deny-always-raises consumers
    (CoherentVolume / CCSStore strict mode) already treat it as a hard failure.

    Carries :data:`CAS_EXHAUSTED_REASON` (MCP-C Unit 1) so the deny mapper
    classifies it by type; the wire reason ``cas_exhausted`` is deliberately
    distinct from the ``cas_retries_exhausted`` prose token in the message.

    :attr:`captured_generation` and :attr:`owner_generation` are the LAST
    refusal's pair, as on :class:`ConflictDetail`: the committer's recorded
    claim and the artifact's ownership generation, read in that refusal's
    decision. Both are ``None`` when that refusal carried none (no recorded
    claim, or a coordinator that does not report them). Keyword-only and never
    in the message; recovery follows the reason, never the pair.
    """

    reason = CAS_EXHAUSTED_REASON
    #: Class defaults, so a subclass that bypasses ``__init__``
    #: (``ConditionalPutRetriesExhausted``) still has the attributes.
    last_conflict_reason: str | None = None

    def __init__(
        self,
        artifact_id: object,
        attempts: int,
        last_current_version: int,
        *,
        last_conflict_reason: str | None = None,
        captured_generation: object = None,
        owner_generation: object = None,
    ) -> None:
        # isinstance, not truthiness alone: the reason arrives from a JSON body,
        # and an exception constructor must never raise (see CasVersionConflict).
        if isinstance(last_conflict_reason, str) and last_conflict_reason:
            self.last_conflict_reason = last_conflict_reason
        self._adopt_generation_pair(captured_generation, owner_generation)
        if self.last_conflict_reason is None:
            # No reason known (a raise site that does not pass one): the text
            # this message has always had.
            outcome = "(no write landed — every commit_cas attempt lost the race)"
        else:
            # .get, never []: a reason the advice table has not learned yet still
            # produces a usable terminal.
            outcome = (
                f"last_reason={self.last_conflict_reason} "
                f"{_CAS_EXHAUSTED_ADVICE.get(self.last_conflict_reason, _CAS_CONFLICT_ADVICE_FALLBACK)}"
            )
        super().__init__(
            f"cas_retries_exhausted artifact={artifact_id} attempts={attempts} "
            f"last_current_version={last_current_version} {outcome}"
        )
        self.artifact_id = artifact_id
        self.attempts = attempts
        self.last_current_version = last_current_version

    def __reduce__(
        self,
    ) -> tuple[
        type[CasRetriesExhausted],
        tuple[object, int, int],
        dict[str, object],
    ]:
        return (
            type(self),
            (self.artifact_id, self.attempts, self.last_current_version),
            {**self.__dict__, "args": self.args},
        )


class StaleView(CoherenceError):
    """Pre-edit deny (MCP-C Unit 1): this instance's view is INVALID — a peer
    committed a newer version, so the coordinator denied the write BEFORE any
    disk mutation. Recoverable: ``reacquire()`` for fresh bytes, then write FROM
    them. Carries :data:`STALE_VIEW_REASON`; the message stays the verbatim
    coordinator ``permissionDecisionReason`` (matched by type, not substring).

    ``expected_version`` / ``current_version`` and ``expected_generation`` /
    ``current_generation`` carry the captured-vs-current drift when raised by
    ``adapters.effect_gate.gate()`` — the version pair answers "did the value
    move", the generation pair answers "was the grant it was read under
    reclaimed" (a sweep reclamation advances the generation WITHOUT a version
    move). On every other raise path (the coordinator deny sites) all four stay
    ``None``, so a generic ``except StaleView`` handler reads them uniformly.

    ``reason`` is :data:`STALE_VIEW_REASON` except on a split pair, whose
    instance carries :data:`SPLIT_PAIR_REASON` so a caller can tell it from
    every other stale view by value: the refusal an observing read raises for
    one (#264, #405), and the effect fence's ``split_pair`` hold. The MCP answer
    stays ``stale_view`` for all of them: the mapper reads the class
    constant."""

    reason = STALE_VIEW_REASON
    #: Version drift set by gate()'s HOLD; ``None`` on coordinator-raised instances.
    expected_version: int | None = None
    current_version: int | None = None
    #: On a HELD batch publish, the first conflicting member's own refusal
    #: reason (``version_mismatch`` / ``other_holder`` / ...). ``None``
    #: everywhere else, so a generic handler reads it uniformly.
    member_reason: str | None = None
    #: WHICH hold class fired, as a typed value (see the ``HOLD_*`` constants).
    #: ``None`` on coordinator-raised instances. Matched on this, never on the
    #: human message. ``HOLD_GENERATION_UNCONFIRMED`` alone does not say whether
    #: ``reacquire()`` clears the HOLD: it covers cases that clear and a
    #: coordinator that reports no generations, where it never does.
    hold_cause: str | None = None
    #: Ownership-epoch drift set by gate()'s HOLD; ``None`` on coordinator-raised
    #: instances AND when the coordinator never confirmed a generation.
    expected_generation: int | None = None
    current_generation: int | None = None
    #: Set only on a hold raised by ``gate()`` with ``idempotency_key=``:
    #: whether the key was checked and what it holds (a ``KEY_STATE_*`` value),
    #: and the begin's answer when one was asked for (an
    #: ``EffectBeginAdmitted`` or ``EffectBeginRefused``). ``None`` everywhere
    #: else. Typed ``object`` because this module cannot import the outcome
    #: types. The answer holds the key and its owner, so never log it as it is.
    key_state: str | None = None
    begin_outcome: object = None


class EffectNotRun(CoherenceError):
    """``gate()`` with ``idempotency_key=`` passed its fence but did not run the
    effect, because the begin did not admit a durable record for the key.

    ``key_state`` is a ``KEY_STATE_*`` value: ``fresh`` (the basis moved after
    the read and nothing was stored), ``recorded`` (the key has a record) or
    ``unknown`` (the begin raised; its exception is ``__cause__``).
    ``begin_outcome`` is the begin's answer, ``None`` when it raised: an
    ``EffectBeginAdmitted`` that was not durable, or an
    ``EffectBeginRefused``. ``record`` is the record that answer carries, or
    ``None``. Branch on ``key_state`` and the answer's type, never on the
    message, which names only the path and the recovery.

    The answer and the record hold the key and its owner, so never log them
    as they are. The three attributes pickle with the error; ``__cause__``
    does not cross a process boundary."""

    key_state: str | None = None
    begin_outcome: object = None
    record: object = None


class CommitLanding(StaleView):
    """A plain write was refused, and nothing was written, because another
    session's compare-and-swap commit of the file is recorded but its bytes have
    not replaced the file yet: writing now would be overwritten by that commit.

    Carries :data:`COMMIT_LANDING_REASON` on the class; consumers classify by
    type or ``.reason``, never by the message. ``path`` names the file,
    ``committed_version`` the version the commit recorded and ``expires_in_sec``
    how long the refusal can last. The constructor never parses its arguments.
    The message leaves out the version (it is relayed verbatim to a model, where
    a version reads as a value to compare-and-swap at) and tells the caller to
    wait a moment, so an ``except StaleView`` retry loop does not spin through
    the window.
    """

    reason = COMMIT_LANDING_REASON

    def __init__(self, path: object, committed_version: object, expires_in_sec: object) -> None:
        super().__init__(
            f"{COMMIT_LANDING_REASON}: nothing was written. Another session's compare-and-swap commit "
            "of this file has not reached disk yet. Do not mix plain write() with compare-and-swap "
            "writes (write_cas, write_cas_at, atomic_publish, commit_if_basis) on one file. "
            "Wait about a second, then read_with_version() and write_cas_at() at the version that read "
            f"returns. If reads still refuse after {COMMIT_LANDING_TTL_SEC:g} seconds, follow the message "
            "of that refusal: the bytes on disk can be another session's open edit, and a plain write() "
            "takes the file from it."
        )
        self.path = path
        self.committed_version = committed_version
        self.expires_in_sec = expires_in_sec

    def __reduce__(self) -> tuple[type[CommitLanding], tuple[object, object, object]]:
        return (type(self), (self.path, self.committed_version, self.expires_in_sec))


class CommitPreempted(_CarriesGenerationPair, CoherenceError):
    """Post-edit deny (MCP-C Unit 1): the EXCLUSIVE grant was preempted /
    sweep-reclaimed AFTER the atomic disk write but BEFORE the commit landed, so
    the bytes may already be on disk *un-versioned* (disk ahead of the
    coordinator version). NOT only a concurrent edge — a lone sequential writer's
    grant can age out mid-write (crash-recovery sweep, default-on). Recover by
    re-reading fresh bytes and reconciling the pending buffer (agent-driven; v1
    has no server reconcile primitive). Carries :data:`COMMIT_PREEMPTED_REASON`.

    :attr:`captured_generation` and :attr:`owner_generation` are the commit
    refusal's pair, as on :class:`CommitNotAllowed`: ``captured < owner`` means
    some write claim on the artifact ended without a version move after this
    writer's claim was recorded (a sweep reclaim, for one). Both are ``None``
    when the refusal carried none. Keyword-only and never in the message; the
    recovery above holds whatever they say."""

    reason = COMMIT_PREEMPTED_REASON


#: Why a plain write's commit was refused over the coordinator epoch it names,
#: for a caller whose bytes are on disk already.
_EPOCH_ON_DISK_ADVICE: dict[str, str] = {
    EPOCH_STALE_REASON: "the coordinator epoch has advanced since this view was read, so read the file again",
    EPOCH_REQUIRED_REASON: (
        "the commit names no coordinator epoch, and this coordinator takes none without, so read the "
        "file again; if that is refused too, upgrade this client and give it the coordinator's https address"
    ),
    CAS_UNISSUABLE_REASON: "the store in use has no record of giving out the epoch that the commit names",
}


class CommitEpochRefused(CommitPreempted):
    """A plain write's commit was refused over the coordinator epoch it names,
    after its bytes replaced the file. They are on disk with no recorded
    version, as after any :class:`CommitPreempted`, but no peer took the write
    grant: the volume gives it back when it raises this.

    ``reason`` is the coordinator's, one of :data:`EPOCH_REFUSAL_REASONS` or
    :data:`CAS_UNISSUABLE_REASON`; any other is a ``ValueError``. After the
    first two, read the file again and write on what that returns; after
    ``cas_unissuable`` the same write is refused again. :attr:`named_epoch` and
    :attr:`store_epoch` are as on :class:`EpochRefused`."""

    def __init__(self, reason: str, *, named_epoch: str | None = None, store_epoch: str | None = None) -> None:
        if reason not in _EPOCH_ON_DISK_ADVICE:
            raise ValueError(f"not a refusal over the coordinator epoch: {reason!r}")
        advice = _EPOCH_ON_DISK_ADVICE[reason]
        super().__init__(f"{reason} (the bytes are on disk, but the coordinator did not record them: {advice})")
        self.reason = reason
        self.named_epoch = named_epoch
        self.store_epoch = store_epoch

    def __reduce__(self) -> tuple[type[CommitEpochRefused], tuple[str], dict[str, str | None]]:
        return type(self), (self.reason,), {"named_epoch": self.named_epoch, "store_epoch": self.store_epoch}


class ViewWedged(CoherenceError):
    """OCC comparand wedged (MCP-C Unit 1): a ``write_cas`` comparand read stayed
    strict-denied across the bounded reacquire streak — the view never cleared to
    a usable state. Not retry-eligible in-loop: wait or escalate. Carries
    :data:`VIEW_WEDGED_REASON`."""

    reason = VIEW_WEDGED_REASON


class RemoteAuthFailed(CoherenceError):
    """Remote-coordinator bearer auth rejected (cross-host demo, R2): the
    coordinator returned ``401`` for the supplied secret. A misconfiguration —
    the remote ``CCS_REMOTE_SECRET_FILE`` does not match the coordinator's
    ``hook.secret`` — NOT an infra hiccup. It fails LOUD and CLOSED, typed
    distinctly from a watchdog-timeout degrade or a stale-view deny, so a remote
    client never silently degrades past a wrong secret."""


class InsecureTransportRefused(CoherenceError):
    """Refused to send a bearer token to a non-loopback coordinator over plain
    HTTP.

    Such a coordinator is reached over https with a verified certificate, and no
    setting admits anything else. Raised where an endpoint is minted and again
    at each request, before anything is sent. ``host`` is the refused host;
    ``retired_setting`` names a setting that used to admit plaintext and is
    still set, or is None."""

    def __init__(self, host: str, *, retired_setting: str | None = None) -> None:
        note = f"; {retired_setting} is set, but it is retired and no longer admits this" if retired_setting else ""
        super().__init__(
            f"refusing to send a bearer token to non-loopback host {host!r} over plain HTTP; set "
            "CCS_REMOTE_TLS=1, and CCS_REMOTE_CA_FILE when the coordinator's certificate comes from a "
            f"private CA, or use a coordinator on loopback{note}"
        )
        self.host = host
        self.retired_setting = retired_setting


class TlsVerificationFailed(CoherenceError):
    """The coordinator's TLS certificate did not verify against the trusted CA
    (Unit-1 client-side ``https://`` guard).

    Raised when a verified-TLS request fails certificate validation — a wrong /
    untrusted signing CA, a hostname/IP-SAN mismatch (e.g. a DNS-only cert on an
    IP-literal endpoint), an expired cert, a cert that the client's CA file itself
    holds, or any other :class:`ssl.SSLCertVerificationError`. The client *always*
    verifies (there is no insecure ``https`` mode), so this fails LOUD and CLOSED:
    the bearer is NOT retried over plaintext and no request reaches the peer — the
    connection ends before the HTTP exchange. Distinct from :class:`CoordinatorUnavailable`
    (a network hiccup that a caller might treat as transient); a verification
    failure is a trust decision, never a degrade. Carries the offending
    ``host``."""

    def __init__(self, host: str, detail: str = "") -> None:
        suffix = f": {detail}" if detail else ""
        super().__init__(
            f"TLS certificate verification failed for coordinator host {host!r}"
            f"{suffix}; the bearer was NOT sent — check the server certificate and "
            "the trusted CA (CCS_REMOTE_CA_FILE), then retry"
        )
        self.host = host
        self.detail = detail


class TlsConfigError(CoherenceError):
    """A TLS file or setting is unusable, on the client or on the coordinator.

    For a client, ``CCS_REMOTE_CA_FILE`` names a path that is missing, unreadable, a
    symlink (refused without being followed — a swapped trust anchor is the same
    attack class as a swapped bearer file), not a regular file (a FIFO, socket,
    device or directory, refused without being read), group/world-*writable*, empty
    of certificate text, not ASCII PEM, or holding a certificate that is not a
    certificate authority.

    For a coordinator, the certificate or key file fails the same checks, the key
    can be read by group or others, belongs to another certificate or needs a
    passphrase, or the certificate is self-signed.

    Fails CLOSED with an actionable message naming the path rather than surfacing a
    raw :class:`ssl.SSLError` / :class:`OSError`. Also raised if the client's built
    context ever fails its own hardening invariant (``check_hostname`` +
    ``CERT_REQUIRED``) — that guards against a future edit silently weakening
    verification. Carries the file's ``path`` (when applicable) and ``reason``.
    Unlike the snake_case ``reason`` token other classes in this module carry, this
    ``reason`` is the human message, the same text as ``str(exc)``: match this error
    by its type, never by ``reason``."""

    def __init__(self, reason: str, *, path: str | None = None) -> None:
        super().__init__(reason)
        self.path = path
        self.reason = reason


class RedirectRefused(CoherenceError):
    """The coordinator responded with a 3xx redirect; the client refuses to
    follow it (Unit-1 no-redirects-ever policy).

    The client talks to ONE fixed, operator-configured coordinator endpoint — no
    redirect is ever legitimate. A bare ``urlopen`` would auto-follow and
    urllib's default redirect handler *copies the Authorization header onto the
    new hop* before application code can intervene, so the bearer would ride an
    attacker-chosen URL. The client therefore refuses ANY 3xx (both ``http`` and
    ``https`` endpoints) before a second request is made — the bearer never
    leaves the configured endpoint. Carries the ``status``. The client never
    passes the ``Location`` it was sent as ``location``, only a placeholder:
    the ``Location`` is the redirector's text, and may echo a principal or a
    mint nonce it was sent."""

    def __init__(self, location: str, status: int | None = None) -> None:
        status_part = f" ({status})" if status is not None else ""
        super().__init__(
            f"coordinator returned a redirect{status_part} to {location!r}; refusing "
            "to follow — the coordinator is one fixed endpoint and following a "
            "redirect would leak the bearer onto another host"
        )
        self.location = location
        self.status = status


class CommitUnconfirmed(CoherenceError):
    """A commit's outcome is unknown (MCP-C Unit 1): a false-negative ack, NOT a
    confirmed loss. Raised when a commit request got no usable answer after it
    may have reached the coordinator, or an answer that decides nothing (the
    coordinator's failure envelope, #259, or, on a strict volume, an HTTP 5xx,
    which says nothing of whether the commit ran, #398): an OCC commit
    (``write_cas``, ``write_cas_at``, ``atomic_publish``), a pessimistic
    ``write()``'s post-edit, or any other commit request delivered and left
    unanswered. It does not by itself mean the request was delivered: the
    handoff verbs and the substrate's legs after its write landed raise it even
    when the request was never sent, because the outcome they must reconcile is
    the same. The write
    may or may not have landed; reconcile by re-reading, then retry only if
    absent. A pessimistic ``write()`` is the exception: its bytes are already
    on disk, a read that refuses stale bytes refuses them until a write of the
    path is recorded, so write the path again, which records it either way.
    A substrate ``commit()`` also raises it when its write did land and the
    coordinator refused to record it, or did not say. Its message then says "The
    change is made": do not make it again. Otherwise look for the change itself,
    not for the exact bytes sent: a peer may have built on them. If it is not
    there, make it again only if no other writer can have undone it on purpose.
    Carries :data:`COMMIT_UNCONFIRMED_REASON`."""

    reason = COMMIT_UNCONFIRMED_REASON


class CasRetryable(CoherenceError):
    """The store refused one registry call in a way that proves the call
    changed nothing: a serialization failure, a deadlock, a lock or statement
    timeout, a connection that could not be opened, or a lost connection
    during a read. Re-read, then retry now, as a version conflict asks.

    The cause ``commit_version_moved`` is a commit under a write grant that
    found the artifact at another version than the one its coordinator read,
    in a store that takes such a commit in one call. Its agent still holds the
    grant, so nothing need be read again: its next commit of the artifact is
    decided on the version there is. The cause ``commit_cancelled`` is a commit
    that lost its connection, and that the store will not take any more.

    It speaks for the call that raised it only. A caller that composes several
    registry calls must not read it as "the whole operation landed nothing":
    an earlier call in the same operation may have landed.

    ``artifact_id`` names what the call was about (one id, several, or
    ``None``); ``cause`` is a short token such as an SQLSTATE, never the
    driver's message. Rebuilds from those two fields, so it pickles whole.
    """

    reason = CAS_RETRYABLE_REASON

    def __init__(self, artifact_id: object, cause: str) -> None:
        super().__init__(
            f"{CAS_RETRYABLE_REASON} artifact={artifact_id} cause={cause} (nothing landed; re-read and retry)"
        )
        self.artifact_id = artifact_id
        self.cause = cause

    def __reduce__(self) -> tuple[type[CasRetryable], tuple[object, str]]:
        return (type(self), (self.artifact_id, self.cause))


class CasUnissuable(CoherenceError):
    """A commit names a value that the store has no record of giving out: not
    one from an earlier view, which would be stale, but another store's, or one
    from before this store was restored from a copy. Nothing landed. The same
    request is refused again, so it is not retry-eligible: find out which
    coordinator the value came from, or whether the store was restored.

    ``artifact_id`` names what the commit was about (one id, several, or
    ``None``); ``comparand`` names the refused value's field, never the value.
    Rebuilds from those two, so it pickles whole."""

    reason = CAS_UNISSUABLE_REASON

    def __init__(self, artifact_id: object, comparand: str) -> None:
        super().__init__(
            f"{CAS_UNISSUABLE_REASON} artifact={artifact_id} comparand={comparand} "
            "(nothing landed; the store in use has no record of giving this value out, "
            "so the same request is refused again)"
        )
        self.artifact_id = artifact_id
        self.comparand = comparand

    def __reduce__(self) -> tuple[type[CasUnissuable], tuple[object, str]]:
        return (type(self), (self.artifact_id, self.comparand))


class CasIndeterminate(CommitUnconfirmed):
    """A registry call that changes state lost its answer after it reached the
    store, so it may or may not have landed. It is not retry-eligible on its
    own: re-read what the call would have changed first. For a commit that is
    the artifact's commit token; for a grant or transient change, the agent's
    row; for a session capture, the session's pins; for an advance of the
    coordinator epoch, the epoch. The Postgres registry asks its store about a
    version-checked commit first, and raises this when it did not tell.

    An unconfirmed commit, so it carries :data:`COMMIT_UNCONFIRMED_REASON`.
    ``artifact_id`` and ``cause`` are as on :class:`CasRetryable`; the message
    never carries the driver's text. Rebuilds from its two fields, so it
    pickles whole.
    """

    def __init__(self, artifact_id: object, cause: str) -> None:
        super().__init__(
            f"{COMMIT_UNCONFIRMED_REASON} artifact={artifact_id} cause={cause} "
            "(outcome unknown; re-read before retrying)"
        )
        self.artifact_id = artifact_id
        self.cause = cause

    def __reduce__(self) -> tuple[type[CasIndeterminate], tuple[object, str]]:
        return (type(self), (self.artifact_id, self.cause))


class RetentionNotDeclared(CoherenceError):
    """A registry that keeps content hashes, not bodies, was asked to keep or
    read a version's body: constructed with ``retain_versions=True``, or asked
    for a historical body by version. Its ``retention_meta()`` declares no
    retention, so it refuses rather than answer as if a retained body had
    been collected.

    ``operation`` names what was refused: the constructor keyword or the
    member. Rebuilds from that one field, so it pickles whole. Branch on the
    type or on ``reason``, never on the message.
    """

    reason = RETENTION_NOT_DECLARED_REASON

    def __init__(self, operation: str) -> None:
        super().__init__(
            f"{RETENTION_NOT_DECLARED_REASON} operation={operation} "
            "(this registry declares no version retention, so it keeps no bodies)"
        )
        self.operation = operation

    def __reduce__(self) -> tuple[type[RetentionNotDeclared], tuple[str]]:
        return (type(self), (self.operation,))


class BackendBindRefused(CoherenceError):
    """The coordinator refused to start on the registry backend its
    environment selects. It never falls back to another store, so nothing was
    served.

    ``cause`` is one of :data:`BIND_REFUSAL_CAUSES`; constructing one with any
    other value raises ``ValueError``. ``detail`` is the line an operator
    reads. Whoever raises it builds that line from fields only: it carries no
    URL, host, port, user, password, file contents or driver text. Branch on
    the type, ``reason`` or ``cause``, never on the message. Rebuilds from its
    two fields, so it pickles whole.
    """

    reason = BACKEND_BIND_REFUSED_REASON

    def __init__(self, cause: str, detail: str) -> None:
        if cause not in BIND_REFUSAL_CAUSES:
            raise ValueError(f"unknown bind refusal cause: {cause!r}")
        super().__init__(f"{self.reason} cause={cause}: {detail}")
        self.cause = cause
        self.detail = detail

    def __reduce__(self) -> tuple[type[BackendBindRefused], tuple[str, str]]:
        return (type(self), (self.cause, self.detail))


class SecretRotationRefused(CoherenceError):
    """A rotation of the workspace's access key refused: ``hook.secret`` still
    holds the old key. A refusal raised before the rotation writes leaves what
    ``server.pid`` says as it was; where no ``server.pid`` was there, taking
    the workspace lock left an empty one, as a start does. The refusals made
    just before the rename, for a ``server.pid`` replaced, written or
    unreadable while the new key was written, come later: by then the
    rotation has emptied the file it locked, removed the temporary key
    files an earlier rotation left, and written its own, which it then tries
    to remove.

    ``cause`` is one of :data:`SECRET_ROTATION_CAUSES`; constructing one with
    any other value raises ``ValueError``. ``detail`` is the line an operator
    reads: where a coordinator serves, it names the step that stops it, with
    its pid where ``server.pid`` gives one; otherwise it says what the
    rotation could not do or check. It is built from paths, from pids and
    ports read as numbers, and, where the lock or the read of ``server.pid``
    failed, the operating system's error message; never from a key or a
    file's text. Branch on ``cause``, never on the message. Rebuilds from its
    two fields, so it pickles whole.
    """

    reason = SECRET_ROTATION_REFUSED_REASON

    def __init__(self, cause: str, detail: str) -> None:
        if cause not in SECRET_ROTATION_CAUSES:
            raise ValueError(f"unknown secret rotation refusal cause: {cause!r}")
        super().__init__(f"{self.reason} cause={cause}: {detail}")
        self.cause = cause
        self.detail = detail

    def __reduce__(self) -> tuple[type[SecretRotationRefused], tuple[str, str]]:
        return (type(self), (self.cause, self.detail))


class SecretRotationUnconfirmed(CoherenceError):
    """A rotation renamed the new key over ``hook.secret``, but its check after
    the rename found ``server.pid`` replaced or removed, so the lock it held
    no longer kept a coordinator from starting; or written, so a coordinator
    that runs without the lock published in it; or could not read it. A
    coordinator that started meanwhile may have read the old key and still
    accept it. Stop every coordinator for the workspace, then start one; it
    reads the new key.

    ``detail`` names the key file and ``server.pid`` and never carries a key.
    Rebuilds from ``detail``, so it pickles whole.
    """

    reason = SECRET_ROTATION_UNCONFIRMED_REASON

    def __init__(self, detail: str) -> None:
        super().__init__(f"{self.reason}: {detail}")
        self.detail = detail

    def __reduce__(self) -> tuple[type[SecretRotationUnconfirmed], tuple[str]]:
        return (type(self), (self.detail,))


class BackendIncomplete(BackendBindRefused):
    """The selected backend was refused before any connection: it lacks a
    member or an attribute the coordinator reads, or a declaration the gate
    requires. Every backend must declare ``complete = True``,
    ``is_principal_store_shared`` and ``liveness_record``.

    ``missing`` names each name that is absent or misdeclared. Its cause is
    :data:`BIND_CAUSE_CONFIG`: the selected backend cannot be served, whatever
    the store holds. Rebuilds from ``missing``, so it pickles whole.
    """

    reason = BACKEND_INCOMPLETE_REASON

    def __init__(self, missing: tuple[str, ...]) -> None:
        self.missing = tuple(missing)
        super().__init__(
            BIND_CAUSE_CONFIG,
            f"the selected registry backend lacks or does not declare: {', '.join(self.missing)}",
        )

    def __reduce__(self) -> tuple[type[BackendIncomplete], tuple[tuple[str, ...]]]:
        return (type(self), (self.missing,))


class CoordinatorUnreachable(CoherenceError):
    """No usable answer came from the coordinator. Either the request never
    reached it (no coordinator to spawn or attach, a refused connect), on any
    leg; or it reached it and got no usable answer (a silent listener, a reset,
    an empty, unparseable or non-object reply) on a leg that commits nothing. A
    commit request that reached it and went unanswered raises
    :class:`CommitUnconfirmed` instead, because it may have landed.

    No write was version-committed. A pessimistic ``write()`` that raises it
    from its commit has already put its bytes on disk, unrecorded, and its
    message says so: writing the path again records them, and re-reading does
    not. One that raises it from its grant request has written nothing, though
    the request may have taken the grant, which ``release()`` or
    ``reacquire()`` releases. An attached
    volume or substrate session keeps the endpoint it attached to, so recovery
    depends on what happened to that coordinator. If it only stalled (for
    example, a stopped process that resumes) and comes back on the same port,
    the next call on the same volume or session goes through (#389). If it
    went away, the volume or session never finds a coordinator started after
    it: build a new one (for the MCP server, restart it) once a coordinator is
    running again; see ``docs/guide.md``. Carries
    :data:`COORDINATOR_UNAVAILABLE_REASON`.

    ``answered`` is ``True`` only for an opted-in ``write()`` whose grant
    request the coordinator answered with a body that neither admits nor
    refuses: a coordinator answered, so no restart is called for, nothing was
    written, and the request may have taken the grant. Every other cause
    leaves it ``False``, the class default; a consumer reads it, never the
    message. It is a keyword with a default and the message comes in already
    built, so the exception pickles whole across a process boundary."""

    reason = COORDINATOR_UNAVAILABLE_REASON
    answered: bool = False

    def __init__(self, *args: object, answered: bool = False) -> None:
        super().__init__(*args)
        self.answered = answered


class CoordinatorFailed(CoherenceError):
    """The coordinator answered a read with its failure envelope, HTTP 200
    ``{"ok": false, "reason": "internal: <Type>"}`` (#259): the route's work,
    or the caller-principal gate's store read, raised inside it. The read is
    not confirmed as registered, so a strict volume or substrate session
    raises rather than hand out bytes no peer's commit would invalidate.

    A strict volume raises it too when the envelope answers the release its
    re-mint sends for an earlier attempt's write grant (#401), before
    ``write_cas``, ``write_cas_at``, ``atomic_publish`` or ``reacquire()``
    goes on. The grant may still stand (the envelope can follow a release that
    ran, and the client cannot tell), and a standing grant would refuse the
    volume's own commit as another agent's, so the operation stops there, with
    nothing committed; the grant stays recorded, and the next re-mint sends the
    release again.

    The same coordinator failure answered as an HTTP 5xx raises it too, for
    every strict volume request that commits nothing (a read, write()'s
    claim, that release, a publish's snapshot session) and for the
    substrate's read leg (#433). And a commit refused ``other_holder`` while
    the volume's own earlier write grant on the file is still unreleased
    raises it, in either ``on_error`` mode, naming that grant (#434): a retry
    sends the release again, where waiting for the holder waits on a peer
    that does not exist.

    ``get_effect_record()`` raises it, in either mode, for a ``degraded``
    answer as well: that route gives one body for a read cut short and for a
    read that failed.

    A refuse-mode ``write()`` raises it as well, with nothing written, for two
    answers to its grant request. ``unavailable``: the coordinator could not
    decide in time and the abandoned work may still take the grant, so retry, or
    call ``release()`` on the path if giving up. And a refusal naming this volume's own
    earlier incarnation, whose release did not land: a plain retry never sends
    that release again, so call ``reacquire()``.

    The envelope names only the exception's type, so nothing here tells a
    busy store, which clears by itself, from a fault that repeats on every
    call. One retry after a short wait is the recovery; a second failure is
    for the operator. A commit answered with the envelope raises
    :class:`CommitUnconfirmed` instead, because it may have landed. Carries
    :data:`COORDINATOR_FAILED_REASON`.

    ``needs_reacquire`` is ``True`` only for that refuse-mode ``write()``
    refused by this volume's own earlier incarnation: ``reacquire()`` is the
    recovery, because a retry never sends the release again. Every other
    cause leaves it ``False``, the class default, the commit refused by the
    volume's own grant included, whose retry does send it. A consumer reads it,
    never the message. It is a keyword with a default and the message comes in
    already built, so the exception pickles whole across a process boundary."""

    reason = COORDINATOR_FAILED_REASON
    needs_reacquire: bool = False

    def __init__(self, *args: object, needs_reacquire: bool = False) -> None:
        super().__init__(*args)
        self.needs_reacquire = needs_reacquire


class RefuseModeUnsupported(CoherenceError):
    """A volume built with ``on_held="refuse"`` refused to attach, before it
    sent anything, because the coordinator cannot be relied on to refuse: it
    does not advertise ``pre_edit_if_unheld``, or the volume cannot rely on the
    fold profile it read from it. Only refuse mode raises it, and no retry
    clears it: run a coordinator that can refuse, from the library's release,
    or use ``on_held="displace"``. A
    :class:`CoherenceError`, so every handler of that still catches it; a
    ``/status`` read that got no answer raises :class:`CoordinatorUnreachable`
    instead. Message only, so it pickles whole across a process boundary."""


class BasisCheckAbsent(CoherenceError):
    """The coordinator in use does not serve the basis routes: the Node
    coordinator, or a Python coordinator older than the routes. A basis check
    or a commit under a basis cannot be answered, and silence is never taken for
    unchanged, so the caller must run a Python coordinator that serves them.
    Message only, so it pickles whole across a process boundary."""


class EffectRecordUnsupported(CoherenceError):
    """The registry in use keeps no effect records, so an effect verb cannot be
    answered. The service never falls back to a record kept in its own process:
    a record lost with that process would admit the same key again. Carries
    :data:`EFFECT_RECORD_UNSUPPORTED_REASON`. Message only, so it pickles whole
    across a process boundary."""

    reason = EFFECT_RECORD_UNSUPPORTED_REASON


class EffectLeaseUnsupported(CoherenceError):
    """The store in use cannot lease an effect key, so a begin that asks for a
    lease, a takeover, a renewal and a settle that may carry an attempt id are
    refused, and nothing is stored: never a begin without the lease it asked for.
    A store that keeps no leases answers it, and so does a SQLite file opened
    without its writer lock, because a process this one cannot see could then hold
    a lease on the same file. A closed store answers it too, and so does a store in
    a forked child of the process that opened it, except that a renewal there is
    :class:`~ccs.core.types.EffectLeaseNotConfirmed`.
    Carries :data:`EFFECT_LEASE_UNSUPPORTED_REASON`. Message only, so it pickles
    whole across a process boundary."""

    reason = EFFECT_LEASE_UNSUPPORTED_REASON


class LivenessSourceMismatch(CoherenceError):
    """A sweep and its registry disagree about whose clock the registry's stamps
    are on, so nothing was swept. Either a pass that judges by a caller's tick
    was called on a registry whose store keeps the time, or the registry says
    its store keeps the time and does not offer the store's sweep. Never
    answered by falling back to the caller's clock: that would reclaim a live
    holder, or never reclaim a dead one, by the difference between two clocks.
    Message only, so it pickles whole across a process boundary."""


class StoreStepUnavailable(CoherenceError):
    """A registry declares that its store takes one of the coordinator's
    sequences in one call and does not offer the call, or its declaration could
    not be read. Nothing was changed. Never answered by running the sequence:
    another process's write could then land in the middle of it.
    Message only, so it pickles whole across a process boundary."""


class EffectInputInvalid(CoherenceError, ValueError):
    """An effect verb's input is outside its bounds: the key, the payload
    digest, the basis members, an identity, the settled state, the evidence
    digest or a timestamp. Raised before anything is stored, so nothing
    changed.

    ``input_name`` names the refused input. The message describes the bound and
    never echoes the value, so a value passed in the wrong argument cannot
    reach a log through it. A ``ValueError`` as well, as other refused inputs
    are.
    Carries :data:`EFFECT_INPUT_INVALID_REASON` and rebuilds from its two
    fields, so it pickles whole across a process boundary.
    """

    reason = EFFECT_INPUT_INVALID_REASON

    def __init__(self, input_name: str, message: str) -> None:
        super().__init__(message)
        self.input_name = input_name

    def __reduce__(
        self,
    ) -> tuple[type[EffectInputInvalid], tuple[str, str], dict[str, object]]:
        return type(self), (self.input_name, str(self)), {**self.__dict__, "args": self.args}


class PublishMaterializationError(CoherenceError):
    """An ``atomic_publish`` batch COMMITTED at the coordinator but then failed to
    materialize to disk. The coordinator has already advanced every member's
    version and content hash — this is NOT retryable as a fresh publish (a retry
    would version-mismatch). ``landed`` names the members whose new bytes reached
    disk; ``not_landed`` names the members still holding their old bytes. When
    ``landed`` is non-empty the on-disk set is TORN relative to the coordinator;
    when it is empty the disk is uniformly stale (coordinator ahead of disk).
    Recover by re-materializing each ``not_landed`` member with ``write()`` of
    the bytes this publish committed for it. Until those bytes reach disk, a
    version-checked read of that member (``read_with_version``) raises
    ``StaleView``: its disk bytes are not the content at the coordinator's
    version, so no version is returned for them."""

    def __init__(
        self,
        landed: "tuple[str, ...]",
        not_landed: "tuple[str, ...]",
        cause: BaseException | None = None,
    ) -> None:
        detail = f" ({cause})" if cause is not None else ""
        super().__init__(
            f"atomic_publish committed at the coordinator but disk materialization "
            f"failed{detail}: landed={list(landed)} not_landed={list(not_landed)}. "
            "The coordinator is ahead of disk — re-materialize each not_landed "
            "member with write() of the bytes this publish committed for it (a "
            "versioned read of it is refused until then); do NOT retry the "
            "publish (it would version-mismatch)."
        )
        self.landed = landed
        self.not_landed = not_landed

    def __reduce__(
        self,
    ) -> tuple[
        type[PublishMaterializationError],
        tuple[tuple[str, ...], tuple[str, ...]],
        dict[str, object],
    ]:
        return (
            type(self),
            (self.landed, self.not_landed),
            {**self.__dict__, "args": self.args},
        )


class InternalConcurrencyError(CoherenceError):
    """The single-op guard fired (MCP-C Unit 1): one CoherentVolume instance was
    used concurrently from another thread — a SERVER misuse bug (the MCP server
    serializes tool access), never an agent-recoverable deny. Mapped to
    :data:`INTERNAL_CONCURRENCY_REASON`, distinct from ``stale_view`` so it is
    never relayed to the model as a retryable view."""

    reason = INTERNAL_CONCURRENCY_REASON


#: Why a batch refused a member it named at version 0, a file that must not
#: exist yet. A client says these itself, before the batch is committed.
NEW_FILE_ON_DISK_REASON = "new_file_on_disk"
NEW_FILE_RECORDED_REASON = "new_file_recorded"
NEW_FILE_UNTRACKED_REASON = "new_file_untracked"
NEW_FILE_UNCHECKED_REASON = "new_file_unchecked"

_UNTRACKED_ADVICE = "have it tracked and then read it again, or leave it out of the batch"

#: Per-reason recovery advice for :class:`CasVersionConflict`'s message. The
#: reasons do not share a recovery: only a genuine lost race is fixed by
#: re-reading and re-merging.
_CAS_CONFLICT_ADVICE: dict[str, str] = {
    VERSION_MISMATCH_REASON: (
        "(no write landed; re-read at current and re-merge)"
    ),
    "other_holder": (
        "(no write landed; a peer holds the grant and the version has NOT "
        "moved — re-reading returns the same bytes, so back off and retry "
        "rather than re-merging)"
    ),
    STALE_READ_GENERATION_REASON: (
        "(no write landed; the claim this read was taken under was reclaimed "
        "— reacquire and re-read, a merge alone does not help)"
    ),
    OCC_CALLER_TRANSIENT_REASON: (
        "(no write landed; a peer invalidated this session between its read "
        "and its CAS — recover with a fresh identity)"
    ),
    **_EPOCH_ADVICE,
    NEW_FILE_ON_DISK_REASON: (
        "(nothing was published; version 0 in a batch means a file that must not "
        "exist yet, and this one is on disk — read it, make the change on what that "
        "returns and name the version it returns; if that is 0 too, the coordinator "
        f"does not track the file: {_UNTRACKED_ADVICE})"
    ),
    NEW_FILE_RECORDED_REASON: (
        "(nothing was published; version 0 in a batch means a file that must not "
        "exist yet, and the coordinator has content recorded for this one, though it "
        "was not on disk here: it was deleted, another agent is making it, or an earlier "
        "publish of it landed without an answer — look for the file again: if it is on "
        "disk now, read it, make the change on what that returns and name that version. "
        "Only if it is still missing and still to be made, write() it, read it, and "
        "publish at the version that read returns. Do so for each such file of the batch)"
    ),
    NEW_FILE_UNTRACKED_REASON: (
        "(nothing was published; the coordinator does not track this file, so it "
        "cannot say that it is new — have it tracked and publish the batch again, still "
        "at version 0, or leave it out of the batch)"
    ),
    NEW_FILE_UNCHECKED_REASON: (
        "(nothing was published; this coordinator does not say whether a file is new, "
        "as an earlier release does not — upgrade it, or write() the file, read it, and "
        "publish at the version that read returns)"
    ),
}

#: Used when the coordinator reports a reason this table does not know.
_CAS_CONFLICT_ADVICE_FALLBACK = "(no write landed; re-read before retrying)"

#: Per-reason text for :class:`CasRetriesExhausted`, keyed on the LAST refusal.
#: It differs from the single-refusal advice above: the retry loop has already
#: re-read and re-minted, so it says what the last refusal means for a caller
#: deciding whether to try again. Only ``version_mismatch`` is a lost race;
#: ``caller_in_transient_state`` also arrives when a peer's ``write()`` has
#: acquired the file and still holds it, with the version unmoved.
_CAS_EXHAUSTED_ADVICE: dict[str, str] = {
    VERSION_MISMATCH_REASON: (
        "(no write landed — the last commit_cas attempt lost the race: a peer "
        "committed first)"
    ),
    "other_holder": (
        "(no write landed — another agent still holds the grant at an unchanged "
        "version; retry after it releases, not in a loop)"
    ),
    STALE_READ_GENERATION_REASON: (
        "(no write landed — the grant the last read was taken under was "
        "reclaimed; reacquire and re-read)"
    ),
    OCC_CALLER_TRANSIENT_REASON: (
        "(no write landed — a peer's write() invalidated this caller between its "
        "last read and its CAS; that peer may still hold the grant)"
    ),
    **_EPOCH_ADVICE,
}


class CasVersionConflict(_CarriesGenerationPair, CoherenceError):
    """Option-A CAS rejected (MCP-C Unit 5). Typed-conflict, NOT auto-merge: NO
    write landed, and both versions are carried so the client can recover
    without another read.

    WHY it was rejected is :attr:`reason`, and its values do not share a
    recovery. ``version_mismatch`` is the lost race the class is named for — a
    peer committed in between, so re-read at ``current_version``, re-merge and
    retry. ``other_holder`` means a pessimistic peer holds the grant with the
    version UNCHANGED, so a re-read returns the same bytes and only backing off
    makes progress. ``stale_read_generation`` means the claim this read was
    taken under was reclaimed by the sweep: reacquire, then re-read.
    ``caller_in_transient_state`` means a peer invalidated this session between
    its read and its CAS: recover with a fresh identity. ``epoch_stale`` and
    ``epoch_required`` are about the coordinator epoch the commit names, which
    the Postgres registry compares: reacquire, then re-read. The four
    ``new_file_…`` reasons are a batch's, about a member named at version 0, a
    file that must not exist yet: the message says what each asks for.

    ``current_version`` is authoritative when the coordinator itself reported it
    (a volume's refused compare-and-swap). On a substrate-side CAS loss — where
    the coordinator was not re-read — it is best-effort (the version observed at
    pre-read time); a caller keys recovery on ``reacquire()`` (which re-reads
    fresh), not on the numeric.

    :attr:`captured_generation` and :attr:`owner_generation` are the
    coordinator refusal's pair, as on :class:`ConflictDetail`. Both are
    ``None`` when the refusal carried none, and on a conflict the client
    decided itself (no refusal body). Keyword-only and never in the message.
    """

    #: Class default, kept so ``except`` clauses and consumers that read the
    #: class attribute keep working. An instance raised from a wire refusal
    #: SHADOWS it with the coordinator's own reason.
    reason = VERSION_MISMATCH_REASON

    def __init__(
        self,
        artifact_id: object,
        expected_version: int,
        current_version: int,
        *,
        reason: str | None = None,
        captured_generation: object = None,
        owner_generation: object = None,
    ) -> None:
        """``reason`` is the coordinator's refusal reason when the raise site
        has one. The coordinator distinguishes ``version_mismatch``,
        ``other_holder``, ``stale_read_generation``,
        ``caller_in_transient_state``, ``epoch_stale`` and ``epoch_required``,
        and they need different recoveries, so
        collapsing them into the class default misdirected the caller. The
        worst case is ``other_holder``: the version has NOT moved, so
        "re-read at current and re-merge" produces a byte-identical CAS that
        fails identically until the holder releases.
        """
        # isinstance, not truthiness alone: ``reason`` arrives from a JSON
        # response body, and a non-string there (a list, a dict) would make the
        # advice lookup below raise TypeError INSIDE an exception constructor,
        # turning a recoverable conflict into an unhandled error at the raise
        # site. A constructor must never raise.
        self.reason = reason if isinstance(reason, str) and reason else VERSION_MISMATCH_REASON
        super().__init__(
            f"{self.reason} artifact={artifact_id} expected={expected_version} "
            f"current={current_version} "
            # .get, never []: an exception constructor must not raise. A reason
            # this table has not learned yet still produces a usable terminal.
            f"{_CAS_CONFLICT_ADVICE.get(self.reason, _CAS_CONFLICT_ADVICE_FALLBACK)}"
        )
        self.artifact_id = artifact_id
        self.expected_version = expected_version
        self.current_version = current_version
        self._adopt_generation_pair(captured_generation, owner_generation)

    def __reduce__(
        self,
    ) -> tuple[
        type[CasVersionConflict],
        tuple[object, int, int],
        dict[str, object],
    ]:
        return (
            type(self),
            (self.artifact_id, self.expected_version, self.current_version),
            {**self.__dict__, "args": self.args},
        )


class ScenarioValidationError(CoherenceError):
    """Raised when scenario configuration does not match schema expectations."""

    def __init__(self, path: str, message: str):
        super().__init__(f"scenario={path}: {message}")
        self.path = path


# ---------------------------------------------------------------------------
# Coherence-manifest load/validation errors (BYO-substrate, Unit 2 / R8, R9)
# ---------------------------------------------------------------------------
#
# The manifest is a named TRUST BOUNDARY: it wires artifact identities to
# substrate connection targets and credential references supplied by the
# builder. Every failure below is caught at LOAD/VALIDATE time — before any
# substrate connection is attempted — so a bad target or an inline literal
# secret can never reach a driver. Discipline mirrors the shipped
# plaintext-bearer guard (``ccs.cli._coherence_client._guard_plaintext_bearer``):
# the message names the HOST and the POSTURE only, NEVER a resolved credential
# value or a DSN that could carry one.


class ManifestError(CoherenceError):
    """A coherence manifest is malformed or fails validation (Unit 2 / R8, R9).

    The base for every load/validate rejection: an unknown top-level key, a
    missing/unknown tier, a forward-only artifact declaring a version_source
    (rejected via the descriptor's own validation), and the security subclasses
    below. Raised at config time, never mid-run."""


class SubstrateCredentialRefused(ManifestError):
    """A manifest connection credential is a suspected inline literal, not a
    reference form (Unit 2 / R8).

    Credentials must be one of the allowlisted reference forms
    (``secret-file:PATH``, ``secret:URI``, ``env:VARNAME``, ``aws-default``) so
    the secret value never lives in the manifest. An inline DSN, a bare key, an
    unknown prefix, or an inline password inside a DSN target is refused here.
    The message states the CATEGORY of violation only — it NEVER echoes the
    offending value, which may itself be the secret."""

    def __init__(self, detail: str) -> None:
        super().__init__(
            f"refusing a suspected inline secret in the manifest connection: {detail}. "
            "Credentials must be a reference form: secret-file:PATH (preferred), "
            "aws-default (zero-secret), secret:URI (allowlisted providers), or "
            "env:VARNAME (least-preferred)"
        )
        self.detail = detail


class SubstrateTargetDenied(ManifestError):
    """A manifest connection target resolves to a denied address (Unit 2 / R8, SSRF).

    The deny runs on the ``getaddrinfo``-RESOLVED address(es), not the literal
    string, so a DNS-rebind hostname and decimal/octal/hex IPv4 encodings are
    all classified. Hard-denied: the cloud metadata / link-local class
    (169.254.0.0/16, 100.64.0.0/10, metadata.google.internal, fd00:ec2::254,
    fe80::/10), unwrapped through any mapped/compat IPv6 wrapper. RFC-1918/4193
    private ranges are denied unless the per-manifest opt-in
    (``CCS_SUBSTRATE_ALLOW_PRIVATE``) is set. Carries ``host`` and a ``posture``
    describing the denied range — never a credential."""

    def __init__(self, host: str, posture: str) -> None:
        super().__init__(
            f"manifest connection target {host!r} is denied: {posture}"
        )
        self.host = host
        self.posture = posture


class SubstrateInsecureTransport(ManifestError):
    """A plaintext-credential substrate config points at a routable host without
    an ack (Unit 2 / R8 — the substrate analog of the plaintext-bearer guard).

    A Postgres DSN with ``sslmode=disable``/unset (libpq silently downgrades to
    plaintext) or a boto3 ``endpoint_url=http://`` to a non-loopback host ships
    the credential in cleartext. Refused unless the operator sets the DISTINCT
    ack ``CCS_SUBSTRATE_INSECURE`` (deliberately NOT ``CCS_REMOTE_COORDINATOR`` —
    a setting of the coordinator must not relax substrate egress). Carries
    ``host`` and ``posture``; never the credential."""

    def __init__(self, host: str, posture: str) -> None:
        super().__init__(
            f"refusing a plaintext substrate credential to routable host {host!r} "
            f"({posture}); set CCS_SUBSTRATE_INSECURE to acknowledge an "
            "out-of-band-secured link, or use TLS (postgres sslmode=require/"
            "verify-full, or an https S3 endpoint_url)"
        )
        self.host = host
        self.posture = posture


# ---------------------------------------------------------------------------
# Workspace-Versioning restore vocabulary (WV plan Unit 4 / R3)
# ---------------------------------------------------------------------------
#
# The restore engine (``ccs.adapters.workspace.WorkspaceVersioner.restore``)
# concludes with a per-member TERMINAL outcome for EVERY manifest member — the
# termination contract: bounded re-drive, absorbing outcomes, a complete typed
# report. Each outcome below is a wire-stable constant matched by IDENTITY
# (add, never rename); modality is part of the contract:
#
# - success  — ``restored`` (the leg landed the pinned state) /
#   ``converged`` (the live state already matched the manifest, so NO write was
#   issued — authorship is never claimed, mirroring ReconcileVerdict.CONVERGE);
# - absorbing — ``conflict`` (live-writer contention absorbed the bounded
#   re-drive budget, or a divergence the leg cannot converge), ``target_lost``
#   (the manifested restore pointer no longer resolves — expired/raced pin),
#   ``forward_only_skipped`` (nothing to restore; enumerated, never silent);
# - hold — ``held_unconfirmed`` (a write's outcome stayed UNKNOWN after the
#   binding's reconciliation read: HOLD, never best-effort — coordinator state
#   must never advance on it).
#
# Every outcome is terminal: a restore never leaves a member outcome-less once
# it concludes, and a crash-resumed run skips members already terminal.
RESTORE_OUTCOME_RESTORED = "restored"
RESTORE_OUTCOME_CONVERGED = "converged"
RESTORE_OUTCOME_CONFLICT = "conflict"
RESTORE_OUTCOME_HELD_UNCONFIRMED = "held_unconfirmed"
RESTORE_OUTCOME_TARGET_LOST = "target_lost"
RESTORE_OUTCOME_FORWARD_ONLY_SKIPPED = "forward_only_skipped"

# The modality split, machine-usable (the report and Unit-5 registration branch
# on these): success outcomes may carry a freshly minted pointer; absorbing and
# hold outcomes never do.
RESTORE_SUCCESS_OUTCOMES: frozenset[str] = frozenset(
    {RESTORE_OUTCOME_RESTORED, RESTORE_OUTCOME_CONVERGED}
)
RESTORE_ABSORBING_OUTCOMES: frozenset[str] = frozenset(
    {
        RESTORE_OUTCOME_CONFLICT,
        RESTORE_OUTCOME_TARGET_LOST,
        RESTORE_OUTCOME_FORWARD_ONLY_SKIPPED,
    }
)
RESTORE_HOLD_OUTCOMES: frozenset[str] = frozenset({RESTORE_OUTCOME_HELD_UNCONFIRMED})

# The closed set of member terminal outcomes. Consumers match membership /
# ``outcome == CONSTANT`` — never a substring of any human detail line.
RESTORE_MEMBER_OUTCOMES: frozenset[str] = (
    RESTORE_SUCCESS_OUTCOMES | RESTORE_ABSORBING_OUTCOMES | RESTORE_HOLD_OUTCOMES
)

# The outcomes that PROVE no write landed, readable from a durable row alone.
# ``converged`` short-circuits before every leg's write; ``forward_only_skipped``
# is enumerated and never driven; and every ``conflict`` construction site is
# either pre-write or says "no write landed" in its own detail (a budget
# exhausted, a wedged view, an absent member the v1 leg cannot recreate).
#
# ``target_lost`` is DELIBERATELY absent: the absorbing boundary catches an
# OSError raised from anywhere in a leg, including one raised after the live
# file was truncated and partially rewritten, so that outcome cannot vouch for
# the bytes. ``restored`` and ``held_unconfirmed`` wrote, or may have.
RESTORE_OUTCOMES_PROVING_NO_WRITE: frozenset[str] = frozenset(
    {
        RESTORE_OUTCOME_CONVERGED,
        RESTORE_OUTCOME_FORWARD_ONLY_SKIPPED,
        RESTORE_OUTCOME_CONFLICT,
    }
)

# ---------------------------------------------------------------------------
# Workspace-Versioning restore OBSERVATION vocabulary (restore-divergence
# signal / R1-R3)
# ---------------------------------------------------------------------------
#
# What a restore leg SAW of the live state immediately before it wrote, carried
# BESIDE the member outcome (``MemberRestoreOutcome.observation``) and never
# folded into it: a member restored over a peer's committed content still
# concludes ``restored``. Wire-stable constants matched by IDENTITY (add, never
# rename); no token here is a substring of another, because a consumer must
# never be able to classify one state by matching a fragment of a second.
#
# - ``observed_differs`` — the leg read a live state, compared it with the
#   capture, and they differ: the write discarded content committed after the
#   capture. This is the ONLY state that carries a pointer and a fingerprint,
#   both lifted from the read that produced the leg's CAS comparand.
# - ``no_live_state`` — the leg wrote onto nothing (create-on-absent); nothing
#   was discarded, so this state is not a divergence.
# - ``present_not_comparable`` — the leg established that live state EXISTED
#   but read no comparand for it (the delete leg's presence probe verifies no
#   content), so it reports the state alone: honest about what it destroyed,
#   silent about what that content was.
# - ``no_write_attempted`` — the member reached its terminal without a write
#   decision: converged, enumerated and skipped, or absorbed before any write
#   was issued (a wedged view, an exhausted re-drive budget). The DEFAULT,
#   because it is the truth at every such site. It is NOT the answer for an arm
#   that issued a write and could not learn the outcome — see ``not_recorded``.
# - ``not_recorded`` — this run holds no observation for the member, in either
#   of two ways. (1) No leg ran: a member resumed from a prior run, or a
#   concluded restore rebuilt from its durable rows, where the row's outcome
#   does not itself prove the member never wrote (see
#   RESTORE_OUTCOMES_PROVING_NO_WRITE — the observation is run-local by
#   decision, so a prior run's is unrecoverable). (2) A leg ran and its write
#   outcome was lost: an unconfirmed commit, a reconciled unknown write, or a
#   failure absorbed from anywhere inside the leg. Such a leg cannot say
#   whether IT destroyed live state or never reached it. An observation the run
#   never made is its own answer, never a clean one: consumers MUST NOT read it
#   as clean.
RESTORE_OBSERVATION_DIFFERS = "observed_differs"
RESTORE_OBSERVATION_NO_LIVE_STATE = "no_live_state"
RESTORE_OBSERVATION_PRESENT_NOT_COMPARABLE = "present_not_comparable"
RESTORE_OBSERVATION_NO_WRITE_ATTEMPTED = "no_write_attempted"
RESTORE_OBSERVATION_NOT_RECORDED = "not_recorded"

# The closed set of observation states. DELIBERATELY disjoint from
# RESTORE_MEMBER_OUTCOMES: the observation is an additive report value and the
# outcome vocabulary is unchanged, which is what keeps the coordinator's
# fail-closed check and the cross-implementation kit green with no edits.
RESTORE_OBSERVATION_STATES: frozenset[str] = frozenset(
    {
        RESTORE_OBSERVATION_DIFFERS,
        RESTORE_OBSERVATION_NO_LIVE_STATE,
        RESTORE_OBSERVATION_PRESENT_NOT_COMPARABLE,
        RESTORE_OBSERVATION_NO_WRITE_ATTEMPTED,
        RESTORE_OBSERVATION_NOT_RECORDED,
    }
)

# The states that observed NO comparand, so they can never name a pointer or a
# fingerprint: three never read one, and the delete leg's probe read presence
# only. Enforced at construction — a state carrying values it never observed
# would tell an operator the run compared content it never saw.
RESTORE_OBSERVATION_STATES_WITHOUT_COMPARAND: frozenset[str] = (
    RESTORE_OBSERVATION_STATES - {RESTORE_OBSERVATION_DIFFERS}
)

# Checkpoint-level restore status (the ``CheckpointRecord.restore_status``
# vocabulary — the registry stores the string, THIS is its meaning). Kept
# deliberately small: ``none`` (never restored) → ``in_progress`` (a restore
# run is driving legs; a checkpoint FOUND in this state by a fresh engine is a
# crashed run and is RESUMED, never refused) → ``registered`` (WV Unit 5: every
# member is terminal AND the coordinator-registration step ran to its answer —
# the durable idempotency marker; a resumed run finding this status skips
# registration, so a crash between the registration commit and ``concluded``
# can never double-register) → ``concluded`` (every member holds a terminal
# outcome; the report is reconstructible from durable rows). ``registered`` is
# written ONLY on a committed/empty registration — a REFUSED registration
# concludes without it so a later resume may re-attempt (the refusal may have
# been transient contention; the fence rejects a superseded controller again).
RESTORE_STATUS_NONE = "none"
RESTORE_STATUS_IN_PROGRESS = "in_progress"
RESTORE_STATUS_REGISTERED = "registered"
RESTORE_STATUS_CONCLUDED = "concluded"
RESTORE_STATUSES: frozenset[str] = frozenset(
    {
        RESTORE_STATUS_NONE,
        RESTORE_STATUS_IN_PROGRESS,
        RESTORE_STATUS_REGISTERED,
        RESTORE_STATUS_CONCLUDED,
    }
)

# ---------------------------------------------------------------------------
# Workspace-Versioning member PIN-STATE vocabulary (WV plan Unit 6 / R9)
# ---------------------------------------------------------------------------
#
# The ``CheckpointMember.pin_state`` vocabulary (the registry stores the
# string; THIS is its meaning). Wire-stable constants matched by IDENTITY
# (add, never rename). The honesty contract is the PAIR (restore_tier,
# pin_state): tier ``restorable`` is BACKED only when pin_state is ``held`` —
# every consumer (the Unit-8 ``status`` surface included) must render
# (``restorable``, ``unpinned``) as claimed-but-not-yet-backed, never as a
# guarantee. A pin that cannot be established never leaves tier ``restorable``
# (the fail-closed rule: the failed attempt writes the loud tier downgrade in
# the SAME registry write as its pin state).
#
# - ``unpinned`` — no pin established (the capture-time default; also the
#   honest durable state when pin orchestration was skipped via ``pin=False``
#   or died before this member's leg ran).
# - ``held`` — the pin the member's substrate offers is ESTABLISHED. S3: the
#   Object Lock legal hold is ON for the manifested versionId (a lifecycle
#   expiry and a version-targeted delete are refused by the substrate). File:
#   the captured version was VERIFIED retained-and-readable under the
#   coordinator's declared retention at pin time — v1's verification pin: the
#   tier stays ``restorable-unpinned`` because coordinator retention offers no
#   per-version hold (a bounded K/T policy may still evict; restore then
#   reports ``target_lost`` loudly — the R13 declared-retention disclosure).
# - ``pin_unavailable`` — the pin attempt RAN and could not be established
#   (no Object Lock configuration, the pinned version already gone, retention
#   off / the version not retained, or retained bytes that no longer match the
#   captured fingerprint). Always written together with the loud tier
#   downgrade — never a silent pass.
# - ``released`` — a previously ``held`` pin was dropped by the release path
#   (``WorkspaceVersioner.release_checkpoint``, or the engine beneath it);
#   TERMINAL — ``pin_checkpoint`` will not re-drive it, and there is still no
#   public checkpoint-DELETE verb in v1;
#   written together with the tier downgrade where the tier was ``restorable``
#   (the claim is no longer backed).
PIN_STATE_UNPINNED = "unpinned"
PIN_STATE_HELD = "held"
PIN_STATE_UNAVAILABLE = "pin_unavailable"
PIN_STATE_RELEASED = "released"
PIN_STATES: frozenset[str] = frozenset(
    {
        PIN_STATE_UNPINNED,
        PIN_STATE_HELD,
        PIN_STATE_UNAVAILABLE,
        PIN_STATE_RELEASED,
    }
)

# ---------------------------------------------------------------------------
# Workspace-Versioning restore REGISTRATION vocabulary (WV plan Unit 5 / R4-R5)
# ---------------------------------------------------------------------------
#
# The terminal answer of the coordinator-registration step that runs after
# every member holds a terminal outcome and before the restore concludes.
# Wire-stable constants matched by IDENTITY (add, never rename). The per-
# member-class registration split (the plan's restore-registration design):
#
# - WRITTEN file members (``restored``, no delete record, ``no-arbiter``
#   tier) register through ``commit_all`` — all-or-nothing, hash-only
#   (fingerprints, never content bytes), an S/I controller per D4;
# - WRITTEN S3 members are registered MANIFEST-SIDE ONLY: the coordinator
#   holds no artifact identity for a BYO substrate member (the substrate owns
#   identity — ``workspace_checkpoint_members.artifact_id`` is NULL for them
#   by design), so their registration IS the durable outcome row;
# - DELETED members are recorded manifest-side (``deleted_at_restore`` —
#   ``commit_all`` has no delete semantics);
# - an EMPTY commit write-set NEVER calls ``commit_all`` (it raises on empty).
WORKSPACE_REGISTRATION_COMMITTED = "committed"
WORKSPACE_REGISTRATION_EMPTY = "empty_write_set"
WORKSPACE_REGISTRATION_PRIOR_RUN = "registered_by_prior_run"
WORKSPACE_REGISTRATION_REFUSED = "refused"
WORKSPACE_REGISTRATION_STATUSES: frozenset[str] = frozenset(
    {
        WORKSPACE_REGISTRATION_COMMITTED,
        WORKSPACE_REGISTRATION_EMPTY,
        WORKSPACE_REGISTRATION_PRIOR_RUN,
        WORKSPACE_REGISTRATION_REFUSED,
    }
)

# Pre-flight restore refusal: the checkpoint id names no persisted manifest.
# One of the two typed restore pre-flight exceptions (the other is
# ``CheckpointRegistrationRefused`` below) — a restore that starts always
# CONCLUDES with a report (failures are per-member absorbing outcomes).
CHECKPOINT_UNKNOWN_REASON = "checkpoint_unknown"


class CheckpointUnknown(CoherenceError):
    """``restore(checkpoint_id)`` pre-flight refusal: no such checkpoint.

    Raised BEFORE any status/progress write — an unknown id must never mint an
    ``in_progress`` record. Carries :data:`CHECKPOINT_UNKNOWN_REASON`, matched
    by identity (the typed-signal-not-substring house rule), plus the offending
    ``checkpoint_id``.
    """

    reason = CHECKPOINT_UNKNOWN_REASON

    def __init__(self, checkpoint_id: str) -> None:
        super().__init__(
            f"checkpoint {checkpoint_id!r} is unknown: no persisted manifest — "
            "nothing was restored (list checkpoints and retry with a known id)"
        )
        self.checkpoint_id = checkpoint_id


# Restore-REGISTRATION pre-flight refusals (#191). Each is a typed reason a
# client branches on by identity, never by parsing prose; every one is raised
# BEFORE any artifact is resolved or minted and before ``commit_all`` runs, so
# a refused registration changes nothing.
#
# - ``not_a_checkpoint_member`` — a write names a path the checkpoint's
#   manifest does not describe (the stale-id case: a write-set registered
#   against a checkpoint from another round);
# - ``fingerprint_mismatch`` — the path IS a member, but the write's
#   fingerprint is not the one the manifest captured for it (a restore
#   registers the captured bytes, never a caller-chosen hash);
# - ``not_the_receiver`` — the checkpoint named a receiver at creation and the
#   registering controller is not it;
# - ``already_registered`` — another controller already registered this
#   checkpoint. The refusal names nobody: the caller learns only that it was
#   not first. A retry by the controller that DID register is not refused; its
#   result carries ``retry_of_own_registration=True`` instead.
CHECKPOINT_NOT_A_MEMBER_REASON = "not_a_checkpoint_member"
CHECKPOINT_FINGERPRINT_MISMATCH_REASON = "fingerprint_mismatch"
CHECKPOINT_NOT_THE_RECEIVER_REASON = "not_the_receiver"
CHECKPOINT_ALREADY_REGISTERED_REASON = "already_registered"
CHECKPOINT_REGISTRATION_REFUSAL_REASONS: frozenset[str] = frozenset(
    {
        CHECKPOINT_NOT_A_MEMBER_REASON,
        CHECKPOINT_FINGERPRINT_MISMATCH_REASON,
        CHECKPOINT_NOT_THE_RECEIVER_REASON,
        CHECKPOINT_ALREADY_REGISTERED_REASON,
    }
)


class CheckpointRegistrationRefused(CoherenceError):
    """A restore registration refused before anything was resolved (#191).

    ``reason`` is one of :data:`CHECKPOINT_REGISTRATION_REFUSAL_REASONS`,
    matched by identity (the typed-signal-not-substring house rule): the
    instance carries the module constant itself, never an equal copy.
    ``member_paths`` names the offending writes for the two membership reasons
    (the caller's own paths, nothing it did not send) and is empty for the two
    controller reasons. Neither controller reason names another controller.

    Raised by ``CoordinatorService.register_workspace_restore``; for the two
    controller reasons, also by the service's restore progress writes when
    given a ``controller`` (nothing written), and by
    ``WorkspaceVersioner.restore`` as a pre-flight refusal before any status
    write or member leg.
    """

    def __init__(
        self,
        checkpoint_id: str,
        reason: str,
        *,
        member_paths: "tuple[str, ...]" = (),
    ) -> None:
        canonical = {r: r for r in CHECKPOINT_REGISTRATION_REFUSAL_REASONS}
        if reason not in canonical:
            raise ValueError(
                f"unknown checkpoint registration refusal reason {reason!r}"
            )
        reason = canonical[reason]
        paths = list(member_paths)
        detail = {
            CHECKPOINT_NOT_A_MEMBER_REASON: (
                "the write-set names paths the checkpoint's manifest does not "
                f"describe: {paths!r}"
            ),
            CHECKPOINT_FINGERPRINT_MISMATCH_REASON: (
                "the write-set's fingerprints differ from the ones the manifest "
                f"captured for: {paths!r}"
            ),
            CHECKPOINT_NOT_THE_RECEIVER_REASON: (
                "the checkpoint names a receiver and this controller is not it"
            ),
            CHECKPOINT_ALREADY_REGISTERED_REASON: (
                "another controller already registered this checkpoint"
            ),
        }[reason]
        super().__init__(
            f"restore registration of checkpoint {checkpoint_id!r} refused "
            f"({reason}): {detail} — nothing was registered"
        )
        self.checkpoint_id = checkpoint_id
        self.reason = reason
        self.member_paths = tuple(member_paths)


class WatchdogAbandoned(RuntimeError):
    """A handler's 4s watchdog fired, so its still-running work was told to abort
    before it could mutate the registry (finding A6).

    Raised by the registries' ``abort_guard`` when the per-request abort
    :class:`threading.Event` is already set at the moment the mutation wins the
    registry write lock — i.e. the handler timed out (and the client already got
    ``degraded: true``) while this work was blocked on that lock. Aborting there
    is what stops the late "phantom grant" / grant-revocation from landing.

    The Claude Code coordinator's deny bodies raise it too, from
    ``_AnswerEffects.defer``, when the watchdog answered before the deny was
    decided (#236). There it means no deny was recorded, not that nothing
    mutated: registry work the body did before deciding (a pre-bash or
    pre-grep re-grant, for one) has already landed.

    Deliberately NOT a :class:`CoherenceError`: it never reaches a client. The
    only caller that ever sets the abort Event is the handler watchdog, which
    has already responded; this exception surfaces solely inside the abandoned
    pool future, where ``_on_watchdog_future_done_after_timeout`` treats it as a
    clean no-op (no phantom state landed). Every non-watchdog caller
    (CoherentVolume, CCSStore, the CLI) passes ``abort=None`` and never sees it.
    """


class RegistryLockTimeout(RuntimeError):
    """A bounded wait for the registry lock ran out before the lock was won
    (#238).

    Raised by the registries' ``abort_guard`` when the caller passed a
    ``deadline`` and another thread still held the registry lock when it
    passed. The guard took no hold and ran none of the caller's body, so
    nothing was read or written: the caller answers without the registry, as
    ``/status`` does with its degraded body and pre-grep with its freshness
    advisory.

    Deliberately NOT a :class:`CoherenceError`, like :class:`WatchdogAbandoned`:
    it never reaches a client as an error. Nor a :class:`TimeoutError`: since
    Python 3.11 that is the ``concurrent.futures`` timeout, which the handler
    watchdog catches as its own. Every caller that passes no deadline waits as
    long as the lock is held, as before, and never sees it.
    """
