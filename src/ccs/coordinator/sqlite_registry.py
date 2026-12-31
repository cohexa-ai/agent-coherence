# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""SQLite-WAL persistent artifact registry for cross-process coherence coordination.

This module is the persistence layer for the Claude Code coherence plugin
(per docs/plans/2026-05-13-001-feat-claude-code-coherence-plugin-v0.1-plan.md
Phase A Unit 1). It is a drop-in replacement for :class:`ArtifactRegistry`
that survives process restarts and is safe for multi-threaded access from
:class:`http.server.ThreadingHTTPServer` handler threads.

Contract divergence from in-memory ``ArtifactRegistry`` (per plan KTD-13):

  By default this registry does NOT persist artifact content. Only
  ``content_hash`` is stored. ``get_content(artifact_id)`` returns ``b""``
  (empty bytes) for known artifacts and ``None`` for unknown. This is
  deliberate — the plugin's hot path (Unit 4 HTTP hook handlers) never calls
  ``CoordinatorService.fetch``; it uses ``resolve_or_register`` / ``write`` /
  ``commit`` / ``invalidate`` directly. Avoiding content storage shrinks the
  disclosure surface if ``.coherence/state.db`` is accidentally committed to
  git (KTD-13 defense-in-depth).

  EXCEPTION — durable version retention (plan item N v1, Unit 3): when
  constructed with ``retain_versions=True`` (in-process embedders only; the
  HTTP coordinator-server constructor leaves it off), the BODY of each captured
  version is stored durably in the ``artifact_versions`` table (KTD-13 reversed
  for retained rows only). This is opt-in and reachable through
  ``get_content_at_version``, not ``get_content``. The file is held at mode 0600
  (race-free at creation) precisely because this puts content on disk; see the
  ``_DB_FILE_MODE`` note and ``docs/security.md``.

  The duck-typing parity test scoped for v0.1 covers the methods the plugin
  actually exercises; ``tests/test_coordinator.py`` patterns that exercise
  content-fetch semantics are NOT a v0.1 goal for this storage layer.

Schema: the v1 BASELINE only (KTD-3), kept for orientation. The live schema is
``SCHEMA_USER_VERSION`` (currently 12); the ``_migrate_vN_to_vM`` chain below is
the source of truth for everything the baseline does not show, including the
columns later versions add to ``agent_states`` (``read_generation``,
``last_observed_version``) and every table and index added after v1. Read a db's
own ``sqlite_master`` rather than this block when the exact shape matters.

  PRAGMA user_version = 1;
  CREATE TABLE artifacts (
    id              TEXT PRIMARY KEY,        -- UUID hex
    name            TEXT NOT NULL UNIQUE,    -- parent-repo-relative path
    version         INTEGER NOT NULL,
    content_hash    TEXT NOT NULL,
    size_tokens     INTEGER,
    last_writer_id  TEXT,                    -- agent UUID
    updated_at      REAL NOT NULL            -- coordinator epoch seconds
  );
  CREATE INDEX idx_artifacts_name ON artifacts(name);
  CREATE TABLE agent_states (
    artifact_id     TEXT NOT NULL,
    agent_id        TEXT NOT NULL,
    state           TEXT NOT NULL,           -- MESIState enum value
    transient_state TEXT,
    transient_tick  INTEGER,
    granted_at_tick INTEGER,
    last_reclaim_trigger TEXT,
    last_reclaim_tick INTEGER,
    PRIMARY KEY (artifact_id, agent_id)
  );
  CREATE TABLE heartbeats (
    agent_id   TEXT PRIMARY KEY,
    last_tick  INTEGER NOT NULL
  );
  CREATE TABLE registry_meta (
    key   TEXT PRIMARY KEY,
    value TEXT
  );

Thread safety: process-level RLock guards all mutating methods. SQLite
connection opened with ``check_same_thread=False`` so handler threads share
one connection (mutation-then-log invariant preserved by RLock + BEGIN
IMMEDIATE transactions).

One writer per store (#453): the RLock serializes only the callers of one
handle, so every read-write open takes an exclusive ``flock`` on
``<store>.writer-lock`` (:func:`writer_lock_path`) before it touches the store,
and a second one, in this or another process, raises :class:`StoreHeldError`.
``read_only=True`` takes no lock. A lock file that cannot be opened, or is not a
regular file, refuses the open. Only where ``flock`` does not exist (no
``fcntl``, or a file system whose flock does not work) does the open proceed
unlocked.
"""

from __future__ import annotations

import errno
import logging
import os
import sqlite3
import stat
import sys
import threading
import time
import warnings
import weakref
from contextlib import contextmanager, suppress
from dataclasses import dataclass, replace
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Iterable,
    Iterator,
    Mapping,
    NoReturn,
    Optional,
    Sequence,
    TypeVar,
)
from urllib.parse import quote
from uuid import UUID, uuid4

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows has no flock
    fcntl = None  # type: ignore[assignment]

from ccs.core.basis import EffectBasisMember, canonical_registration
from ccs.core.exceptions import (
    CROSS_RUNTIME_SCHEMA_REASON,
    REGISTRY_META_INCOMPLETE_REASON,
    SCHEMA_NEWER_REASON,
    SCHEMA_OLDER_REASON,
    SCHEMA_UNRECOGNIZED_REASON,
    STALE_READ_GENERATION_REASON,
    STORE_HELD_REASON,
    STORE_SIGNAL_BUSY,
    STORE_SIGNAL_UNREADABLE,
    STORE_SIGNAL_WAL_RECOVERY,
    UNKNOWN_ARTIFACT_REASON,
    EffectLeaseUnsupported,
    StaleReadGeneration,
    WatchdogAbandoned,
)
from ccs.core.invariants import check_monotonic_version, check_single_writer
from ccs.core.path_fold import FoldProfile, tidy_path
from ccs.core.states import MESIState, TransientState
from ccs.core.types import (
    EFFECT_STATE_UNKNOWN,
    TRANSFER_STATUS_WITHDRAWN,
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

from .backend_contract import R18_LIVENESS_SOURCE
from .effect_leases import (
    EffectLeaseTable,
    LeaseHolder,
    attempt_digest,
    new_attempt,
)
from .fold_merge import (
    FOLD_MERGE_TRIGGER,
    FoldBucket,
    FoldGroup,
    FoldMergeOutcome,
    FoldRow,
    MergeArtifactRow,
    MergeFacts,
    MergeNoticeRow,
    MergePlan,
    MergeSnapshot,
    MergeStateRow,
    NameKind,
    index_key_of,
    plan_fold_merge,
)

# Contract return types (ReclamationSlot / CasResult / CaptureResult) live in the
# Protocol module (deduplicated there); re-exported here to keep
# `ccs.coordinator.sqlite_registry.CasResult` a stable public import path.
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
    StatusSnapshot,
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
    effect_basis_digest,
    effect_basis_lookup,
    effect_basis_text,
    effect_record_from_row,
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

logger = logging.getLogger(__name__)

CCS_STATE_LOG_SCHEMA_VERSION = "ccs.state_log.v2"
"""Reuses the same schema version as in-memory registry (state_log emissions
are interchangeable from a downstream consumer's perspective)."""

SCHEMA_USER_VERSION = 12
"""Schema version stamped via ``PRAGMA user_version`` on init.

**v1 -> v2** (plan item N v1) added the durable ``artifact_versions`` table and
idempotently subsumed the fence-column + ``pending_notices`` no-version-bump
shims, so ``user_version=2`` GUARANTEES the complete v2 schema from every wild
v1 variant.

**v2 -> v3** (SB-17 / TX-1, Unit 2 / R1) adds the durable ``session_pins``
table (one row per ``(session_token, artifact_id)`` pinned version) so a
snapshot session's cut survives a coordinator restart (R6, sqlite-only). The
migration is idempotent (``CREATE TABLE IF NOT EXISTS`` + an in-txn version
stamp) and additive — it touches NO existing table, so the v2->v3 step is
purely a new-surface add.

**v3 -> v4** (SB-17 / TX-1, durable owner-binding) adds the ``session_meta``
table (the durable session owner + creation tick, so a survived session is
owner-validated post-restart — R13 holds across a restart) and the
``idx_session_pins_artifact`` index (the GC-exemption lookup probes
``session_pins`` by the non-leftmost-PK ``artifact_id`` on every commit). Both
are additive; the v3->v4 step is required because earlier commits of this branch
already stamped ``user_version=3`` with ``session_pins`` but WITHOUT
``session_meta`` — a bare in-place add would leave such a db unable to find
``session_meta`` (it opens via the write-free rehydrate path). The dedicated
``_migrate_v3_to_v4`` creates both for any v3 db; a Node-v3 db is rejected by
``_reject_foreign_ledger_db`` before reaching it.

**v4 -> v5** (Workspace Versioning, WV plan Unit 2 / R1, R9) adds the
``workspace_checkpoints`` + ``workspace_checkpoint_members`` tables (the durable
checkpoint MANIFEST: per-member tokens/fingerprints/tiers/flags + owner metadata
+ pin refcounts + restore-progress state — FIXED-WIDTH data only, never content
bytes) and the ``idx_workspace_checkpoints_name`` index. Additive-only (no
existing table touched). The step also carries the ``_V4_USER_VERSION`` literal
conversion: ``_migrate_v3_to_v4`` previously guarded AND stamped with the
``SCHEMA_USER_VERSION`` constant, so bumping the constant to 5 would have made a
v3-origin db stamp user_version=5 WITHOUT the v5 DDL — exactly the state the
structural probes refuse. It now stamps the intermediate literal 4 and the
chained ``_migrate_v4_to_v5`` lands the v5 DDL + the v5 stamp.

**v5 -> v6** (SB-10 / compaction re-emission, R6/R7, KTD3/KTD9) adds the
nullable ``agent_states.last_observed_version`` column — the durable
per-(agent, artifact) record of the artifact version whose BYTES that agent
last observed (written atomically with every non-INVALID state upsert and the
commit WIN paths; a transition to INVALID preserves the prior value and a
never-observed row stays NULL, never a 0-sentinel). It is the comparand the
post-compaction stale flag is computed from. Column-only and additive (no new
table, no index, and deliberately NOT joined to any GC/retention exemption
seam). The step also carries the ``_V5_USER_VERSION`` literal conversion —
the same trap as the v5 bump: ``_migrate_v4_to_v5`` stamped the constant while
it was the final chain step; it now stamps the intermediate literal 5 and the
chained ``_migrate_v5_to_v6`` lands the column + the v6 stamp. The column NAME
is not a lineage discriminator and must never be used as one: the Node ledger's
paired v4 adds an ``agent_states.last_observed_version`` of its own, so BOTH
ledgers carry it. The disjoint load-bearing fingerprint is
``agent_states.deadline_tick`` (Node-only, below — this repo must never add
that column), backed by the ``registry_meta.schema_runtime`` stamp.

**v6 -> v7** (SB-10 perf follow-up) indexes ``agent_states(agent_id)``.
Index-only; see ``_migrate_v6_to_v7``.

**v7 -> v8** (coordinator caller principal, U4) adds the ``caller_principals``
table: one row per acting identity, binding the caller principal the
coordinator minted on that identity's first claim, with the claimant's mint
nonce beside it (the retry proof, KTD11). Its OWN table on purpose — the
session-liveness sweep, the session cap and session release each touch only
``session_meta``, so a principal stored there would be reaped at the
absolute-age ceiling and would consume a snapshot-session slot; here it is
invisible to all three by construction (R4). Additive-only. The step carries
the ``_V7_USER_VERSION`` literal conversion (the re-stamp trap, fourth
arming): ``_migrate_v6_to_v7`` stamped the constant while it was the final
step and now stamps its own literal 7. FORWARD-ONLY: once a store opens at v8,
an earlier build refuses it (an unrecognized ``user_version`` raises; there is
no down step).

**v8 -> v9** (targeted grant handoff, #185) adds the ``transfer_records``
table: one row per artifact holding its current transfer record (giver,
holding composite, successor, version at transfer, hold shape, cause, status,
counterparty, wall-clock timestamps). Keyed on the artifact id with ``ON DELETE
CASCADE`` -- the ``pending_notices`` shape, not the ``caller_principals`` one --
so deleting an artifact drops its record exactly as the in-memory slot removal
does. Additive-only. The step carries the ``_V8_USER_VERSION`` literal
conversion (the re-stamp trap, fifth arming): ``_migrate_v7_to_v8`` stamped the
constant while it was the final step and now stamps its own literal 8.
FORWARD-ONLY like v8: an earlier build refuses a v9 store.

**v9 -> v10** (#191, the restore-registration receiver binding) adds two
nullable columns to ``workspace_checkpoints``: ``receiver`` (the one controller
allowed to register a restore of the checkpoint, named at creation; NULL admits
any controller) and ``registered_by`` (the controller whose registration
claimed the checkpoint first; set once by ``claim_checkpoint_registration``,
never rebound). Column-only and additive; every existing manifest migrates with
both NULL, which is exactly the pre-#191 behaviour (any controller registers,
nothing claimed yet). The step carries the ``_V9_USER_VERSION`` literal
conversion (the re-stamp trap, sixth arming): ``_migrate_v8_to_v9`` stamped the
constant while it was the final step and now stamps its own literal 9.
FORWARD-ONLY: once a store opens at v10, an earlier build refuses it.

**v10 -> v11** (the effect-outcome record) adds the ``effect_records`` table:
one row per caller-owned effect key, holding the key's SHA-256, the payload
digest (never the payload), the state, the owner, the basis as canonical JSON
beside its digest, the begin and settle timestamps, the settler and the
evidence digest the settler computed (never raw evidence).
Keyed on the effect key across the whole store, with no foreign key and so no
cascade: deleting an artifact never deletes an effect record. Additive-only.
The step carries the ``_V10_USER_VERSION`` literal conversion (the re-stamp
trap, seventh arming): ``_migrate_v9_to_v10`` stamped the constant while it
was the final step and now stamps its own literal 10. FORWARD-ONLY: once a
store opens at v11, an earlier build refuses it.

**v11 -> v12** (leased effect keys) adds four nullable columns to
``effect_records``: ``lease_attempt_sha256``, the SHA-256 of the holder's
attempt id (never the id), ``lease_holder``, the identity that began the key or
took it over, ``lease_takeovers``, how often it was taken over, and
``lease_seconds``, the lease's length. All four are NULL for a key begun without
a lease, and so for every key recorded before this version. When a lease ends is
not stored. Column-only and additive. The step carries the ``_V11_USER_VERSION``
literal conversion (the re-stamp trap, eighth arming): ``_migrate_v10_to_v11``
stamped the constant while it was the final step and now stamps its own literal
11. FORWARD-ONLY: once a store opens at v12, an earlier build refuses it, which
is the safe answer, because it would settle a key over a lease it cannot read.

**On the wire.** The Claude Code coordinator's ``/status`` reports this number
as ``registry_schema_version``, and the protocol corpus pins the literal in its
eight Python ``/status`` rows (``warn_mode/08``, ``warn_mode/27``,
``warn_mode/32``, ``warn_mode/61``, ``effect_record/21``, ``handoff/33``,
``handoff/34``, ``harness_identity/03``), so a bump must update those fixtures
too.

**CROSS-RUNTIME LEDGER DIVERGENCE (security).** The sibling Node coordinator
(agent-coherence-plugin) shares the SAME ``state.db`` path but keeps its OWN
ledger: its v3 is ``ALTER TABLE agent_states ADD COLUMN deadline_tick`` — a
DIFFERENT schema than this repo's v3. A Node coordinator opening a Python-v3 db
(or vice-versa) must DETECT and REJECT rather than silently misread; the
``schema_runtime`` lineage stamp + the structural ``session_pins``-presence
probe in ``_reject_foreign_ledger_db`` enforce that fail-closed posture.

After migration the normal open path performs **no writes** (no shim ALTERs,
no IF-NOT-EXISTS), which is the prerequisite that makes the read-only open mode
implementable. See ``_migrate_v1_to_v2`` / ``_migrate_v2_to_v3`` and
``docs/solutions/runtime-errors/sqlite-schema-init-non-atomic-leaves-unbootable-db-2026-05-18.md``."""

_V2_USER_VERSION = 2
"""The intermediate v2 stamp the v1->v2 migration writes (before the chained
v2->v3 step). Pinned as a literal because the v1->v2 migration must NOT jump
straight to ``SCHEMA_USER_VERSION`` — it lands the v2 schema, then
``_migrate_v2_to_v3`` adds ``session_pins`` and stamps v3, then
``_migrate_v3_to_v4`` adds ``session_meta``. A v1 db steps 1 -> 2 -> 3 -> 4."""

_V3_USER_VERSION = 3
"""The intermediate v3 stamp ``_migrate_v2_to_v3`` writes (session_pins only),
before the chained ``_migrate_v3_to_v4`` step adds ``session_meta`` + the
``session_pins`` artifact index and advances to ``SCHEMA_USER_VERSION``. A
literal because session_pins-at-v3 is a distinct on-disk state earlier commits
of this branch already produced."""

_V4_USER_VERSION = 4
"""The intermediate v4 stamp ``_migrate_v3_to_v4`` writes (session_meta + the
session_pins artifact index), before the chained ``_migrate_v4_to_v5`` step adds
the workspace-checkpoint tables and advances to ``SCHEMA_USER_VERSION``. A
literal for the same reason as ``_V2_USER_VERSION``/``_V3_USER_VERSION`` — and
the fix for the v5 migration trap: ``_migrate_v3_to_v4`` originally guarded AND
stamped with the ``SCHEMA_USER_VERSION`` constant (correct while the constant
was 4), so the v5 bump alone would have made a v3-origin db skip the v4->v5
step's loser-guard and get stamped 5 without the v5 DDL. Every intermediate
migration must pin its own stamp as a literal; only the FINAL step in the chain
may stamp the constant."""

_V5_USER_VERSION = 5
"""The intermediate v5 stamp ``_migrate_v4_to_v5`` writes (the
workspace-checkpoint tables + name index), before the chained
``_migrate_v5_to_v6`` step adds ``agent_states.last_observed_version`` and
advances to ``SCHEMA_USER_VERSION``. A literal for the same reason as the
earlier intermediates (the re-stamp trap): while ``_migrate_v4_to_v5`` was the
final step it correctly guarded/stamped the constant, but with the constant at
6 that would stamp a v4-origin db ``user_version=6`` WITHOUT the v6 column —
the chained v5->v6 loser-guard then no-ops and the write-free rehydrate never
adds it. Only the FINAL step in the chain may stamp the constant."""

_V6_USER_VERSION = 6
"""``_migrate_v5_to_v6``'s guard/stamp literal: it adds the
``agent_states.last_observed_version`` column and advances to v6 — NO LONGER
the final step once v7 (the ``agent_states(agent_id)`` index) landed. A
literal for the same reason as ``_V4_USER_VERSION``/``_V5_USER_VERSION``:
stamping the constant would mark a v5-origin db ``user_version=7`` WITHOUT
the index, and the chained v6->v7 loser-guard would no-op (the re-stamp
trap, third arming)."""

_V7_USER_VERSION = 7
"""``_migrate_v6_to_v7``'s guard/stamp literal: it adds the
``agent_states(agent_id)`` index and advances to v7 — NO LONGER the final step
once v8 (the ``caller_principals`` table) landed. Stamping the constant would
mark a v6-origin db ``user_version=8`` WITHOUT the table, and the chained
v7->v8 loser-guard would no-op (the re-stamp trap, fourth arming)."""

_V8_USER_VERSION = 8
"""``_migrate_v7_to_v8``'s guard/stamp literal: it adds the
``caller_principals`` table and advances to v8 — NO LONGER the final step once
v9 (the ``transfer_records`` table) landed. Stamping the constant would mark a
v7-origin db ``user_version=9`` WITHOUT the transfer table, and the chained
v8->v9 loser-guard would no-op (the re-stamp trap, fifth arming)."""

_V9_USER_VERSION = 9
"""``_migrate_v8_to_v9``'s guard/stamp literal: it adds the ``transfer_records``
table and advances to v9 — NO LONGER the final step once v10 (the
``workspace_checkpoints`` receiver/registration columns, #191) landed. Stamping
the constant would mark a v8-origin db ``user_version=10`` WITHOUT the columns,
and the chained v9->v10 loser-guard would no-op (the re-stamp trap, sixth
arming)."""

_V10_USER_VERSION = 10
"""``_migrate_v9_to_v10``'s guard/stamp literal: it adds the
``workspace_checkpoints`` receiver/registration columns (#191) and advances to
v10 — NO LONGER the final step once v11 (the ``effect_records`` table) landed.
Stamping the constant would mark a v9-origin db ``user_version=11`` WITHOUT the
effect table, and the chained v10->v11 loser-guard would no-op (the re-stamp
trap, seventh arming)."""

_V11_USER_VERSION = 11
"""``_migrate_v10_to_v11``'s guard/stamp literal: it adds the ``effect_records``
table and advances to v11 — NO LONGER the final step once v12 (the lease
columns) landed. Stamping the constant would mark a v10-origin db
``user_version=12`` WITHOUT the lease columns, and the chained v11->v12
loser-guard would no-op (the re-stamp trap, eighth arming)."""

_DB_FILE_MODE = 0o600
"""state.db (and its -wal/-shm sidecars) must be owner-read/write only.

Durable retention puts artifact *content* on disk (v1->v2), so the disclosure
posture of state.db now matches the audit log's: 0600, race-free at creation.
Pre-created via ``os.open(..., 0o600)`` BEFORE ``sqlite3.connect`` so the file
never exists at a broader umask mode; the migration re-applies it (and warns
once) to an operator-broadened pre-existing db. Mirrors
``adapters/claude_code/audit_log.py:_REQUIRED_MODE``."""

_M_OR_E_STATES: frozenset[MESIState] = frozenset({MESIState.MODIFIED, MESIState.EXCLUSIVE})

# Durable version-retention table (plan item N v1, Unit 3). One row per
# (artifact, version) retained snapshot. The ``content`` column is declared with
# NO type name on purpose: SQLite then gives it BLOB affinity (affinity NONE),
# which stores each value with its own storage class — a Python ``str`` binds as
# TEXT and a ``bytes`` binds as BLOB, and both round-trip back to the SAME Python
# type (``str``/``bytes``). A typed column (e.g. ``TEXT``/``BLOB``) would coerce
# one of them; affinity NONE is what makes the str-vs-bytes round-trip hold.
# ``captured_at`` is wall-clock ``time.time()`` (matches ``artifacts.updated_at``
# + the in-memory ``version_captured_at`` parallel dict). FK ON DELETE CASCADE
# (foreign_keys=ON) drops history when the artifact is removed.
_ARTIFACT_VERSIONS_DDL = """
CREATE TABLE artifact_versions (
    artifact_id TEXT NOT NULL,
    version     INTEGER NOT NULL,
    content,
    captured_at REAL NOT NULL,
    PRIMARY KEY (artifact_id, version),
    FOREIGN KEY (artifact_id) REFERENCES artifacts(id) ON DELETE CASCADE
)
"""

# Durable snapshot-session pin table (SB-17 / TX-1, Unit 2 / R1, R4). One row
# per (session_token, artifact_id) pinned version — the persisted mirror of the
# in-memory ``_session_pins`` dict. A live session's pinned version is exempt
# from the inline retention GC (the exemptions seam) until ``release_session``
# deletes its rows. Restart-survival is the whole point of the durable mirror
# (R6, sqlite-only): a coordinator restart re-reads the live pins so the cut is
# still held. NO foreign key to ``artifacts`` ON DELETE CASCADE here on
# PURPOSE: a pin must OUTLIVE a transient absence of its artifact only as far as
# the artifact actually exists — but the version-vector capture already
# rejected unknown ids before inserting, and the read-serve / liveness fail-
# closed path (Units 3/5) is what handles an artifact deleted out from under a
# live pin (typed SessionInvalidated, never wrong bytes). Keeping the pin table
# independent of the artifacts FK avoids a silent cascade-delete masking that
# fail-closed signal.
_SESSION_PINS_DDL = """
CREATE TABLE session_pins (
    session_token TEXT NOT NULL,
    artifact_id   TEXT NOT NULL,
    version       INTEGER NOT NULL,
    PRIMARY KEY (session_token, artifact_id)
)
"""

# The GC exemption read (``_live_pins_for_artifact_sql``, run on EVERY commit's
# retention pass) filters ``session_pins`` by ``artifact_id`` — the NON-leftmost
# column of the (session_token, artifact_id) PK, so without this index every
# commit does a full scan of session_pins (finding F6). The index makes the
# exemption lookup an index probe.
_SESSION_PINS_ARTIFACT_INDEX_DDL = (
    "CREATE INDEX idx_session_pins_artifact ON session_pins(artifact_id)"
)

# Durable session OWNER + creation tick (SB-17 / TX-1, R13/R6/R14). The pins in
# ``session_pins`` are durable and survive a coordinator restart, but the
# service-layer owner-binding + lease are in-memory and a restart wipes them —
# which would let ANY token-holder read a surviving cut post-restart (an
# owner-isolation bypass, finding F3). Persisting the owner alongside the pins
# lets post-restart validation fall back to the durable owner (R13 preserved
# across restart) while still serving the legitimate owner (R6 restart-survival
# preserved). ``created_at_tick`` survives too so the absolute-age ceiling (R14)
# can bound a durable session even after a restart wiped its in-memory state.
_SESSION_META_DDL = """
CREATE TABLE session_meta (
    session_token   TEXT PRIMARY KEY,
    owner           TEXT NOT NULL,
    created_at_tick INTEGER NOT NULL
)
"""

# Workspace-checkpoint manifest header (WV plan Unit 2 / R1, R9; schema v5).
# One row per named checkpoint: identity + owner metadata (owner is NOT NULL —
# an ownerless manifest is unrepresentable on disk, the fail-closed half of the
# owner-absent contract enforced in create_checkpoint), the skew-declared cut
# window [window_min, window_max] (monotonic-seconds endpoints; the clock caveat
# is a manifest-surface concern, not a storage one), the checkpoint-level
# restore-progress fields (restore_status + restore_updated_at — restore is
# crash-resumable, so its status must be durable), and the GC pin refcount
# (Unit 6's minimal pin legs: one refcount per checkpoint, adjusted through
# adjust_checkpoint_pin_refcount, never below zero). FIXED-WIDTH data only —
# ids/paths/tokens/flags/timestamps; NEVER content bytes (KTD-13 posture: the
# manifest points at member versions, it does not store them).
_WORKSPACE_CHECKPOINTS_DDL = """
CREATE TABLE workspace_checkpoints (
    checkpoint_id      TEXT PRIMARY KEY,
    name               TEXT NOT NULL,
    owner              TEXT NOT NULL,
    created_at         REAL NOT NULL,
    created_at_tick    INTEGER NOT NULL,
    window_min         REAL NOT NULL,
    window_max         REAL NOT NULL,
    restore_status     TEXT NOT NULL DEFAULT 'none',
    restore_updated_at REAL,
    pin_refcount       INTEGER NOT NULL DEFAULT 0,
    receiver           TEXT,
    registered_by      TEXT
)
"""

# Per-member manifest rows (WV plan Unit 2 / R1). One row per (checkpoint,
# member path): the member's native CAS token + fingerprint + capture timestamp,
# the ABSENT marker (absent-at-capture is a recorded fact, distinct from empty),
# the torn-cut flag (dirty_during_window), the two tier axes (arbitration_tier:
# native-cas / no-arbiter; restore_tier: restorable / restorable-unpinned /
# forward_only), per-member pin state, and the restore-progress columns
# (restore_outcome: the per-member typed terminal outcome a crash-resumable
# restore records durably; deleted_at_restore: the manifest-side delete record —
# ``commit_all`` has no delete semantics, so delete legs are recorded HERE, per
# the plan's restore-registration design). ``artifact_id`` is nullable and has
# NO foreign key to ``artifacts`` on PURPOSE (the session_pins rationale): an S3
# member has no coordinator artifact at all, and a file member's artifact being
# removed later must surface as a typed restore outcome (target-lost), never as
# a silent cascade-delete of manifest history. The parent-checkpoint FK DOES
# cascade: members belong to their manifest. Fixed-width data only.
_WORKSPACE_CHECKPOINT_MEMBERS_DDL = """
CREATE TABLE workspace_checkpoint_members (
    checkpoint_id       TEXT NOT NULL,
    member_path         TEXT NOT NULL,
    artifact_id         TEXT,
    native_token        TEXT,
    fingerprint         TEXT,
    captured_at         REAL NOT NULL,
    absent              INTEGER NOT NULL DEFAULT 0,
    dirty_during_window INTEGER NOT NULL DEFAULT 0,
    arbitration_tier    TEXT NOT NULL,
    restore_tier        TEXT NOT NULL,
    pin_state           TEXT NOT NULL DEFAULT 'unpinned',
    restore_outcome     TEXT,
    deleted_at_restore  REAL,
    PRIMARY KEY (checkpoint_id, member_path),
    FOREIGN KEY (checkpoint_id) REFERENCES workspace_checkpoints(checkpoint_id) ON DELETE CASCADE
)
"""

# Caller-principal bindings (schema v8; coordinator caller principal, U4). One
# row per acting identity (the session component's agent id, hex), first claim
# wins and a row is never rebound. ``principal`` is stored as issued because a
# retry presenting the same ``mint_nonce`` must receive the SAME principal back
# (R20); the nonce is stored as presented — hashing it would buy nothing while
# the principal it guards sits beside it in the same 0600 file. Its own table,
# never ``session_meta``: the session sweep (``all_session_meta``), the cap
# (``session_count``) and ``release_session`` read or delete only that table,
# so a principal here outlives every grant and snapshot session (R4). No FK:
# an identity is not an artifact.
_CALLER_PRINCIPALS_DDL = """
CREATE TABLE caller_principals (
    identity   TEXT PRIMARY KEY,
    principal  TEXT NOT NULL,
    mint_nonce TEXT NOT NULL
)
"""

# Transfer records (schema v9; targeted grant handoff #185). One row per
# artifact: the current handoff of that path. Keyed on the artifact id with ON
# DELETE CASCADE (the ``pending_notices`` shape, not ``caller_principals``'), so
# the library delete verb drops the record with the artifact, exactly as the
# in-memory slot removal does. Ids are stored as UUID hex and the hold shape as
# the MESIState name, the way ``agent_states`` stores ids and states.
# ``cause`` is a closed vocabulary (TRANSFER_CAUSES), checked when a record is
# decided for a write and never on read-back; ``superseded_successor`` is
# set exactly when the cause is a supersession, so a late re-send of the
# superseded tuple is recognised without parsing an id out of a string.
# ``status`` is a LABEL; liveness is never stored -- it is read by joining the
# artifact's version (``SqliteArtifactRegistry._transfer_read``). Timestamps are
# wall-clock unix seconds (the coordinator's ticks reset on restart).
_TRANSFER_RECORDS_DDL = """
CREATE TABLE transfer_records (
    artifact_id          TEXT PRIMARY KEY,
    giver                TEXT NOT NULL,
    holder               TEXT NOT NULL,
    successor            TEXT NOT NULL,
    version_at_transfer  INTEGER NOT NULL,
    hold_shape           TEXT NOT NULL,
    cause                TEXT NOT NULL,
    superseded_successor TEXT,
    status               TEXT NOT NULL,
    counterparty         TEXT,
    created_at           REAL NOT NULL,
    updated_at           REAL NOT NULL,
    FOREIGN KEY (artifact_id) REFERENCES artifacts(id) ON DELETE CASCADE
)
"""

# Effect-outcome records (schema v11, lease columns v12). One row per caller-owned key: the record
# of one external effect (a payment, a deploy, a message) begun under that key.
# ``key`` is the PRIMARY KEY across the whole store, not per artifact: a key
# names an effect, never a path. No FK on purpose: an effect that may have fired
# stays recorded whatever happens to the artifacts its decision read, so
# ``remove_artifact`` never cascades into this table (a child table of basis
# members keyed to artifacts would). ``basis`` is the ordered member list as
# canonical JSON (each member's wire form, ``sort_keys`` and compact
# separators) and ``basis_digest`` the SHA-256 hex of that text. ``key_sha256``
# is the SHA-256 hex of the key's UTF-8 bytes, so a log entry can name the key
# by its digest alone. ``owner`` is the beginning caller principal as UUID hex,
# the way ``agent_states`` stores ids. The payload itself is never stored, only
# ``payload_digest``. ``settled_by`` is the settling identity as UUID hex (the
# owner, a named reconciler, or whoever held a leased key) and
# ``evidence_digest`` the SHA-256 hex the settler computed over its own proof;
# no raw evidence is ever stored. Both, and ``settled_at``, stay NULL while the
# state is ``unknown``. No CHECK
# constraints (house style): the state vocabulary (EFFECT_STATES, never
# ``not_attempted``) and every bound are validated in Python before a row is
# written. Timestamps are wall-clock unix seconds. The four ``lease_`` columns say
# who holds a leased key; all are NULL for a key begun without a lease. The
# attempt id is stored only as its SHA-256, and when the lease ends is not stored
# at all: it lives in the memory of the one process that owns the store.
_EFFECT_RECORDS_DDL = """
CREATE TABLE effect_records (
    key             TEXT PRIMARY KEY,
    key_sha256      TEXT NOT NULL,
    payload_digest  TEXT NOT NULL,
    state           TEXT NOT NULL,
    owner           TEXT NOT NULL,
    basis           TEXT NOT NULL,
    basis_digest    TEXT NOT NULL,
    begun_at        REAL NOT NULL,
    settled_at      REAL,
    settled_by      TEXT,
    evidence_digest TEXT,
    lease_attempt_sha256 TEXT,
    lease_holder    TEXT,
    lease_takeovers INTEGER,
    lease_seconds   REAL
)
"""

_EFFECT_LEASE_COLUMNS = ("lease_attempt_sha256", "lease_holder", "lease_takeovers", "lease_seconds")

# The table as v11 made it, which ``_migrate_v10_to_v11`` still creates. Frozen:
# a column added later arrives by its own step.
_EFFECT_RECORDS_V11_DDL = """
CREATE TABLE IF NOT EXISTS effect_records (
    key             TEXT PRIMARY KEY,
    key_sha256      TEXT NOT NULL,
    payload_digest  TEXT NOT NULL,
    state           TEXT NOT NULL,
    owner           TEXT NOT NULL,
    basis           TEXT NOT NULL,
    basis_digest    TEXT NOT NULL,
    begun_at        REAL NOT NULL,
    settled_at      REAL,
    settled_by      TEXT,
    evidence_digest TEXT
)
"""

# The insert-if-absent a begin admits with: ``rowcount`` 1 is the admission.
# 0 cannot happen under ``BEGIN IMMEDIATE`` once the read in the same
# transaction found no record for the key; it is kept as the exactly-one
# backstop, on which the begin raises and the transaction rolls back rather
# than admit twice. ``ON CONFLICT(key) DO NOTHING`` rather than ``INSERT OR
# IGNORE``: only the key conflict is absorbed; a NOT NULL violation still
# raises.
_EFFECT_BEGIN_SQL = (
    "INSERT INTO effect_records (key, key_sha256, payload_digest, state, owner, basis, "
    "basis_digest, begun_at, lease_attempt_sha256, lease_holder, lease_takeovers, lease_seconds) "
    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(key) DO NOTHING"
)
# The settle, fenced on the record still being unknown: a settled record never
# changes again. Fenced on the holder it was decided for too: ``IS``, because the
# holder of a key begun without a lease is NULL.
_EFFECT_SETTLE_SQL = (
    "UPDATE effect_records SET state = ?, settled_at = ?, settled_by = ?, "
    "evidence_digest = ? WHERE key = ? AND state = ? AND lease_attempt_sha256 IS ?"
)
# The takeover, fenced the same way on the holder it replaces.
_EFFECT_TAKEOVER_SQL = (
    "UPDATE effect_records SET lease_attempt_sha256 = ?, lease_holder = ?, lease_takeovers = ? "
    "WHERE key = ? AND state = ? AND lease_attempt_sha256 IS ?"
)
# Who holds a leased key. Read apart from the record, whose columns are the same
# on every backend. ``_EFFECT_HOLDERS_SQL`` scans: a start reads it once.
_EFFECT_HOLDER_SQL = (
    "SELECT lease_attempt_sha256, lease_holder, lease_takeovers, lease_seconds "
    "FROM effect_records WHERE key = ?"
)
_EFFECT_HOLDERS_SQL = (
    "SELECT key, lease_attempt_sha256, lease_holder, lease_takeovers, lease_seconds "
    "FROM effect_records WHERE state = ? AND lease_attempt_sha256 IS NOT NULL"
)
# Column order is ``effect_record_from_row``'s contract. ``key_sha256`` is not
# read back: the record derives it from the key.
_EFFECT_READ_SQL = (
    "SELECT key, payload_digest, state, owner, basis, begun_at, settled_at, "
    "settled_by, evidence_digest FROM effect_records WHERE key = ?"
)


def _holder_columns(holder: LeaseHolder | None) -> tuple[Any, ...]:
    """``holder`` in the order of :data:`_EFFECT_LEASE_COLUMNS`."""
    if holder is None:
        return (None, None, None, None)
    return (holder.attempt_sha256, holder.identity.hex, holder.takeovers, holder.lease_seconds)


def _holder_from_columns(columns: Sequence[Any]) -> LeaseHolder:
    attempt_sha256, identity, takeovers, lease_seconds = columns
    return LeaseHolder(attempt_sha256, UUID(hex=identity), takeovers, lease_seconds)


# The durable transaction's settings as literal statements: a PRAGMA takes no
# bound parameter, so a level read back from the connection is restored through
# these maps rather than interpolated.
_SYNCHRONOUS_PRAGMAS = {
    0: "PRAGMA synchronous=OFF",
    1: "PRAGMA synchronous=NORMAL",
    2: "PRAGMA synchronous=FULL",
    3: "PRAGMA synchronous=EXTRA",
}
_FULLFSYNC_PRAGMAS = {0: "PRAGMA fullfsync=OFF", 1: "PRAGMA fullfsync=ON"}
# On macOS a plain fsync() returns before the drive has flushed its write cache;
# only F_FULLFSYNC waits for it, and SQLite issues that only when asked.
_FULL_SYNC_BARRIER = sys.platform == "darwin"


# The liveness join: a record's columns, then its artifact's version and last
# update, read by ONE statement so the version a record is judged against is
# the one that coexisted with it. ``_TRANSFER_READ_ALL_SQL`` serves every path
# (the eviction, and the status snapshot's opt-in); ``_TRANSFER_READ_SQL`` one
# path (the read, the composite transfer), the same statement narrowed by its
# WHERE, so the two can never disagree on the column order that is
# ``_transfer_read_from_row``'s contract.
_TRANSFER_READ_ALL_SQL = """
SELECT t.artifact_id, t.giver, t.holder, t.successor, t.version_at_transfer,
       t.hold_shape, t.cause, t.superseded_successor, t.status, t.counterparty,
       t.created_at, t.updated_at, a.version, a.updated_at
FROM transfer_records t JOIN artifacts a ON a.id = t.artifact_id
"""
_TRANSFER_READ_SQL = _TRANSFER_READ_ALL_SQL + "WHERE t.artifact_id = ?\n"

# The record upsert: insert, replace an ended record, or supersede a live one.
_TRANSFER_UPSERT_SQL = """
INSERT INTO transfer_records (
    artifact_id, giver, holder, successor, version_at_transfer, hold_shape,
    cause, superseded_successor, status, counterparty, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(artifact_id) DO UPDATE SET
    giver = excluded.giver,
    holder = excluded.holder,
    successor = excluded.successor,
    version_at_transfer = excluded.version_at_transfer,
    hold_shape = excluded.hold_shape,
    cause = excluded.cause,
    superseded_successor = excluded.superseded_successor,
    status = excluded.status,
    counterparty = excluded.counterparty,
    created_at = excluded.created_at,
    updated_at = excluded.updated_at
"""

# The CLI's ``list``/``restore <name>`` verbs resolve checkpoints by NAME, which
# is not the PK — without this index every name lookup is a full scan.
_WORKSPACE_CHECKPOINTS_NAME_INDEX_DDL = (
    "CREATE INDEX idx_workspace_checkpoints_name ON workspace_checkpoints(name)"
)

# The rows a request for a name that is not a file (a key: a substrate row or
# object, a remote-endpoint volume's name) created. Listed rows keep their
# exact name: they stay out of the fold index and the start-time merge. The
# same shape as the Node coordinator's, so whichever opens the store first
# creates the table the other reads.
_ARTIFACT_NAME_KINDS_DDL = """
CREATE TABLE IF NOT EXISTS artifact_name_kinds (
    artifact_id TEXT PRIMARY KEY REFERENCES artifacts(id) ON DELETE CASCADE,
    kind        TEXT NOT NULL
)
"""

_GROUPED_STATE_COLUMNS = (
    "artifact_id", "agent_id", "state", "transient_state", "transient_tick",
    "granted_at_tick", "last_reclaim_trigger", "last_reclaim_tick",
    "read_generation", "last_observed_version",
)

# Row ids bound by one name read; under the 999 variables older SQLite builds allow.
_NAMES_PER_QUERY = 500


def _in_clause(values: Sequence[object]) -> str:
    """``IN (?, ?, ...)`` placeholders for ``values``."""
    return f"IN ({', '.join('?' for _ in values)})"


def row_registration(artifact_id: UUID) -> str:
    """The registration a basis records for a row of this store: its id in
    canonical dashed form. The coordinator mints a fresh id for every row it
    registers, so a path deleted and registered again carries a new one. A
    caller holding a row id reads its registration here, with no query."""
    return str(artifact_id)


@dataclass
class _FoldIndex:
    """Fold key -> file-row ids (hex), lowest rowid first, each file row
    listed once under the key of its stored name by ``profile``. Built once
    per start after the merge; changed only after a commit that inserts or
    deletes a row, always under the registry lock."""

    profile: FoldProfile
    by_key: dict[str, list[str]]
    key_by_id: dict[str, str]

    def add(self, row_id: str, stored_name: str) -> None:
        key = index_key_of(stored_name, self.profile)
        self.by_key.setdefault(key, []).append(row_id)
        self.key_by_id[row_id] = key

    def forget(self, row_id: str) -> None:
        key = self.key_by_id.pop(row_id, None)
        if key is None:
            return
        remaining = [other for other in self.by_key.get(key, []) if other != row_id]
        if remaining:
            self.by_key[key] = remaining
        else:
            self.by_key.pop(key, None)


def _state_row_values(row: MergeStateRow) -> tuple[object, ...]:
    """``row`` in ``_GROUPED_STATE_COLUMNS`` order, the state stored by name."""
    return (
        row.artifact_id, row.agent_id, row.state.name, row.transient_state, row.transient_tick,
        row.granted_at_tick, row.last_reclaim_trigger, row.last_reclaim_tick,
        row.read_generation, row.last_observed_version,
    )


@dataclass(frozen=True)
class _NameRequest:
    """How one request names its row. ``stored_name`` is looked up exactly
    when ``index_key`` is None, is the name a new row takes, and is the name
    re-read after a lost insert race."""

    stored_name: str
    index_key: str | None
    is_key: bool


def _stored_as(request: _NameRequest, disk_spelling: str | None) -> _NameRequest:
    """``request`` storing a new row under the disk's spelling of the file,
    when the caller found one and the name is keyed by the fold index.
    Register and lookup both apply it, so the name a new row would take is
    the name a lookup falls back to."""
    if disk_spelling is None or request.index_key is None:
        return request
    return _NameRequest(disk_spelling, request.index_key, is_key=False)


# registry_meta keys persisting the retention policy on writer open (plan item
# N v1, Unit 3). ``retention_enabled`` is the explicit marker set even in the
# unbounded mode (retain_versions=True + policy=None → enabled with NULL axes):
# the artifact_versions table exists on EVERY v2 db, so table-presence alone
# cannot tell retention-on-unbounded from retention-never-enabled — a read-only
# resolver reads these keys to derive ``retention_off`` and the T-expiry axis.
_META_RETENTION_ENABLED = "retention_enabled"
_META_RETENTION_MAX_VERSIONS = "retention_max_versions"
_META_RETENTION_MAX_AGE_SECONDS = "retention_max_age_seconds"

# Cross-runtime lineage stamp (registry_meta). The sibling Node coordinator
# shares the SAME ``<workspace>/.coherence/state.db`` path but keeps its OWN
# migration ledger (its v2/v3 mean different schemas than this repo's v2), so
# ``PRAGMA user_version`` alone cannot say WHOSE ledger a file belongs to.
# This side stamps ``schema_runtime=python`` at fresh-create and at the v1->v2
# migration (inside those existing transactions — the v2 steady-state open
# stays write-free); the Node side mirrors with ``node`` (alignment issue).
# A present-and-foreign stamp is the STRONGEST cross-runtime marker — checked
# before any structural probing. Absence is NOT foreign: every db stamped
# before this marker shipped lacks the key.
_META_SCHEMA_RUNTIME = "schema_runtime"
_SCHEMA_RUNTIME_STAMP = "python"



class SchemaVersionError(RuntimeError):
    """Raised when an existing ``state.db`` carries an unexpected user_version.

    The message deliberately does **not** recommend deleting the database:
    as of v2 the store holds durable retained content + read-generation fence
    state, so a delete is destructive (it drops retained history AND the fence
    epoch). The forward path is upgrading the embedder binary to one that
    understands the schema, never ``rm state.db``.

    Typed fields (#345), so a host branches on attributes, never on the
    message (the typed-signal-not-substring house rule):

    - ``reason`` — one of :data:`ccs.core.exceptions.SCHEMA_VERSION_REASONS`
      on every raise in this module; ``None`` only for an embedder's own
      message-only construction.
    - ``found_version`` — the store's raw ``user_version`` under
      ``schema_older``, ``schema_newer`` and ``schema_unrecognized``. It is
      negative under ``schema_unrecognized``, and under ``schema_newer`` it may
      be a sibling runtime's ledger number this build does not recognize, so
      read it with ``reason``, never alone. ``None`` under
      ``registry_meta_incomplete`` (the check runs after every migration step,
      so the version is not what is wrong), under ``cross_runtime_schema`` (a
      Node ledger number means a different schema, #294), and for an
      embedder's own message-only construction.
    - ``expected_version`` — the schema this build serves.

    All three are keyword-only with defaults, so ``SchemaVersionError("m")``
    keeps working. Pickling keeps them: ``BaseException.__reduce__`` carries
    the instance ``__dict__`` and re-applies it after ``cls(message)``.
    """

    def __init__(
        self,
        message: str,
        *,
        reason: str | None = None,
        found_version: int | None = None,
        expected_version: int = SCHEMA_USER_VERSION,
    ) -> None:
        super().__init__(message)
        self.reason = reason
        self.found_version = found_version
        self.expected_version = expected_version


class CrossRuntimeSchemaError(SchemaVersionError):
    """The ``state.db`` was written under the sibling Node coordinator's ledger.

    The Node coordinator (agent-coherence-plugin) shares the same db path but
    assigns DIFFERENT meanings to ``user_version`` 2 and 3 (its v2 adds no
    schema objects; its v3 adds ``agent_states.deadline_tick``), so this
    Python coordinator fails CLOSED at open — it will neither read nor migrate
    a foreign-ledger db (migrating would corrupt the Node side's live state;
    reading would misinterpret its schema). Detection is in
    :meth:`SqliteArtifactRegistry._reject_foreign_ledger_db`.

    Subclasses :class:`SchemaVersionError` so every existing catch-site (the
    replay resolver's ``except SchemaVersionError`` mapping, CLI exit-code
    plumbing) handles it without change. ``reason`` is always
    :data:`ccs.core.exceptions.CROSS_RUNTIME_SCHEMA_REASON`; consumers match
    ``exc.reason == CONSTANT``, never a substring of the message (the
    typed-signal-not-substring house rule). Same anti-delete wording rule as
    the parent: the message must never advise removing the db — it holds the
    sibling runtime's live coordination state. ``found_version`` stays
    ``None``: a Node ledger number names a different schema than the same
    Python number (#294), so it is never comparable to ``expected_version``.
    """

    def __init__(self, message: str) -> None:
        super().__init__(message, reason=CROSS_RUNTIME_SCHEMA_REASON)


def _unrecognized_schema_error(header: str, current: int) -> SchemaVersionError:
    """The refusal of a negative ``user_version``, which no coordinator build
    stamps (#345). Its remedy is a backup restore on the writer and the
    read-only open alike: no build understands the store, so "upgrade" would
    send the user after a build that does not exist, and "re-open read-write
    to migrate" would loop, because the writer open refuses it too."""
    return SchemaVersionError(
        f"{header} No coordinator build stamps a negative user_version, so "
        f"the store was damaged or changed outside a coordinator. Restore it "
        f"from a backup rather than removing it — it may hold durable retained "
        f"content and read-generation fence state that a delete would destroy.",
        reason=SCHEMA_UNRECOGNIZED_REASON,
        found_version=current,
    )


def _read_only_uri(db_path: Path) -> str:
    """The ``mode=ro`` SQLite URI that opens exactly ``db_path`` (#418)."""
    # Quoted so SQLite reads the path as filename bytes, never URI syntax:
    # unquoted, a '#' or '?' cut it short and took mode=ro with it, so SQLite
    # opened (or created) the shorter path read-write, and a '%xx' decoded to
    # another name. safe="" so a leading '//' is not an authority; absolute() so
    # a bare ':memory:' is not the in-memory store; surrogateescape so an
    # undecodable filename byte still reaches the open. The same encoding as
    # ccs.diagnose._state_db (#183), which this layer may not import.
    encoded = quote(str(db_path.absolute()), safe="", errors="surrogateescape")
    return f"file:{encoded}?mode=ro"


#: ``os.stat`` errors for a path where no store can stand: the ones
#: ``Path.exists()`` reads as False, plus a name too long for the file system.
_PATH_NOT_THERE_ERRNOS = frozenset(
    {errno.ENOENT, errno.ENOTDIR, errno.ELOOP, errno.EBADF, errno.ENAMETOOLONG}
)


class ReadOnlyRegistryError(RuntimeError):
    """Base for read-only-open failures (the resolver / SB-17 inherit this).

    A read-only :class:`SqliteArtifactRegistry` (``mode=ro`` URI) never creates
    the store, never migrates it, and never changes ``state.db`` or its WAL.
    SQLite itself creates an empty ``-wal`` and a ``-shm`` beside a WAL store
    when they are missing, and rewrites ``-shm`` (#419): resolve a copy of
    ``state.db`` and ``-wal`` to leave an original untouched. The subclasses
    below give the CLI a typed,
    prose-free way to distinguish *why* a read-only open or call failed; they
    are exceptions (not the ``ConflictDetail`` typed-return discipline) because
    an open that cannot proceed has no value to return.
    """


class MissingDatabaseError(ReadOnlyRegistryError):
    """A read-only open was asked for a path that does not exist.

    A read-write open would *create* the file; read-only must NOT — a resolver
    pointed at the wrong path should fail loudly, never materialize a fresh
    empty ``.coherence/state.db``.
    """


class ReadOnlyMutationError(ReadOnlyRegistryError):
    """A mutating method was called on a read-only registry."""


class StoreNeedsRecoveryError(ReadOnlyRegistryError):
    """The read-only connection could not read the store as it is.

    A writer holds its lock (``busy``); another process holds a WAL index a
    read-only reader cannot rebuild (``wal_recovery``); or the store cannot be
    read as it is (``unreadable``): no access, a read-only directory SQLite
    cannot create a sidecar in, a hot rollback journal. A crashed writer's WAL
    is not among them: a ``mode=ro`` connection reads it in place, committed
    transactions visible and the unfinished one not (#419). The message names
    SQLite's error code and a step that works for it.

    ``reason`` is the machine-readable classification signal (one of
    ``ccs.core.exceptions.STORE_OPEN_SIGNALS``: ``wal_recovery`` / ``busy`` /
    ``unreadable``), set at the SINGLE classification point
    (:func:`classify_sqlite_operational_signal`). Consumers (the replay
    resolver) branch on ``exc.reason == CONSTANT`` — never on the human
    message — per the typed-signal house rule.
    """

    def __init__(self, message: str, *, reason: str = STORE_SIGNAL_UNREADABLE) -> None:
        super().__init__(message)
        self.reason = reason


_BUSY_SQLITE_CODES = frozenset({sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED})

#: How SQLite's own lock messages start. Only for an error that carries no
#: code: Python raises some OperationalErrors itself, and a decode error's text
#: quotes the stored bytes, so a substring anywhere would let data pick the label.
_BUSY_TEXT_PREFIXES = ("database is locked", "database table is locked")

# The operator step each read-only refusal names. A read-write open is named
# only where it works: in a read-only directory it fails the same way.
_COPY_STEP = (
    "or copy state.db and state.db-wal (never state.db-shm) to a writable "
    "directory and resolve the copy"
)
#: For a user who cannot read the store: a copy of retained content stays 0600.
_CROSS_USER_COPY_STEP = (
    "or have that user copy state.db and state.db-wal (never state.db-shm) into a "
    "directory only this user can reach, keeping the copy at mode 0600, and resolve the copy"
)
_BUSY_STEP = "A writer holds the store's lock and the open timed out waiting for it. Retry shortly."
_WAL_INDEX_STEP = (
    "Another process has the store open, and SQLite cannot rebuild its write-ahead "
    "log index for a read-only reader. Retry once that process exits; a copy of "
    "state.db and state.db-wal (never state.db-shm) taken after it exits resolves too."
)
_STEP_BY_SQLITE_CODE = {
    sqlite3.SQLITE_READONLY_ROLLBACK: (
        "A writer stopped mid-transaction and left state.db-journal, which a "
        "read-only open cannot roll back. One read-write SQLite open rolls it back, "
        "in a writable directory; to leave this store as it is, copy state.db and "
        "state.db-journal, open the copy read-write once (for example "
        "sqlite3.connect(path).execute('PRAGMA user_version')), and resolve the copy."
    ),
    sqlite3.SQLITE_READONLY_DIRECTORY: (
        "SQLite must create state.db-wal and state.db-shm beside the store and "
        "cannot: the directory is read-only, and a read-write open fails the same "
        "way. Make the directory writable for the resolve, or copy state.db to a "
        "writable directory and resolve the copy."
    ),
}
_UNREADABLE_FILE_STEP = (
    "This user cannot read state.db. Run the resolve as a user that can read it "
    f"(the user the coordinator runs as), {_CROSS_USER_COPY_STEP}."
)
_MISSING_SHM_STEP = (
    "SQLite must create state.db-shm beside the store's write-ahead log and "
    "cannot: this user cannot write the directory, and a read-write open fails "
    f"the same way. Make the directory writable for the resolve, {_COPY_STEP}."
)
_GENERIC_STEP = (
    f"Check that this user can read the store and write its directory, {_COPY_STEP}. "
    "If it can, retry once (a process out of file descriptors gets the same code); "
    "if it fails again, the store may be damaged: inspect a copy, not the original."
)


def _unreachable_store_step(exc: OSError) -> str:
    """The step for an ``os.stat`` failure on the store path that is not a
    missing file: an access error names a user, anything else a retry."""
    if exc.errno in (errno.EACCES, errno.EPERM):
        return (
            "A directory above it cannot be searched by this user. Run the resolve "
            f"as a user that can reach the store, {_CROSS_USER_COPY_STEP}."
        )
    return "Retry; if it fails again, check the file system the store is on."


def classify_sqlite_operational_signal(exc: sqlite3.OperationalError) -> str:
    """Classify an ``OperationalError`` from a read-only connection into one of
    the ``STORE_OPEN_SIGNALS`` (``busy`` / ``wal_recovery`` / ``unreadable``).

    By SQLite's extended error code (``sqlite_errorcode``, on every error
    SQLite raises since Python 3.11), never its message: SQLite renders every
    ``SQLITE_READONLY_*`` code as the same "attempt to write a readonly
    database" (#420). This is the ONE classification point (the
    typed-signal-not-substring house rule,
    ``docs/solutions/best-practices/typed-signal-not-substring-...``); every
    consumer matches the returned constant with ``==``, never the message.
    """
    code = getattr(exc, "sqlite_errorcode", None)
    if code is None:
        text = str(exc).lower()
        return STORE_SIGNAL_BUSY if text.startswith(_BUSY_TEXT_PREFIXES) else STORE_SIGNAL_UNREADABLE
    if (code & 0xFF) in _BUSY_SQLITE_CODES:
        return STORE_SIGNAL_BUSY
    if code == sqlite3.SQLITE_READONLY_RECOVERY:
        return STORE_SIGNAL_WAL_RECOVERY
    return STORE_SIGNAL_UNREADABLE


# ---------------------------------------------------------------------------
# Trial opens of a store COPY (the #345 store check)
# ---------------------------------------------------------------------------
#
# The store check (``ccs.adapters.claude_code.store_check``) predicts a
# coordinator start by running the start's own writer open on a private copy
# of the store. Every SQLite call it needs lives HERE, beside the registry
# that opens the coordinator store for writing: adapters, cli and mcp modules
# never import ``sqlite3`` (tests/coordinator/test_caller_principal.py::
# test_no_interface_module_owns_a_table sweeps those three), so SQLite
# failures cross into the adapter typed, as :class:`StoreSqliteError`.

#: Primary SQLite result codes that describe the side OPENING a store — its
#: disk, memory, file handles and locks — never the store's content.
_OPENER_SIDE_SQLITE_CODES = frozenset(
    {
        sqlite3.SQLITE_FULL,
        sqlite3.SQLITE_IOERR,
        sqlite3.SQLITE_CANTOPEN,
        sqlite3.SQLITE_PERM,
        sqlite3.SQLITE_NOMEM,
        sqlite3.SQLITE_READONLY,
        sqlite3.SQLITE_BUSY,
        sqlite3.SQLITE_LOCKED,
    }
)


class StoreSqliteError(RuntimeError):
    """A ``sqlite3.Error`` from a trial open of a store copy, typed (#345).

    ``reason`` is ``sqlite_<code name>`` lower-cased (``sqlite_notadb``,
    ``sqlite_corrupt``; ``sqlite_error`` when SQLite attached no code).
    ``opener_side`` is True when the PRIMARY result code is one of
    :data:`_OPENER_SIDE_SQLITE_CODES`: the failure is the opener's
    environment (a full or failing disk, memory, a lock), which says nothing
    about the store. Matched by attribute, never by message (the
    typed-signal-not-substring house rule).
    """

    def __init__(self, message: str, *, reason: str, opener_side: bool) -> None:
        super().__init__(message)
        self.reason = reason
        self.opener_side = opener_side

    @classmethod
    def from_sqlite(cls, exc: sqlite3.Error) -> "StoreSqliteError":
        # sqlite_errorcode/-name (Python >= 3.11) carry the EXTENDED code;
        # the low byte is the primary one. Absent on an error SQLite did not
        # raise itself, which then reads as the store's.
        code = getattr(exc, "sqlite_errorcode", None)
        name = getattr(exc, "sqlite_errorname", None) or "SQLITE_ERROR"
        return cls(
            " ".join(str(exc).split()),
            reason=name.lower(),
            opener_side=code is not None and (code & 0xFF) in _OPENER_SIDE_SQLITE_CODES,
        )


class StoreHeldError(RuntimeError):
    """A read-write open found another live read-write handle on the store.

    A store has one writer: a coordinator, or one registry in this or another
    process. The refused open touched nothing in the store. A
    ``read_only=True`` open takes no lock and stays allowed.

    - ``reason`` — always :data:`ccs.core.exceptions.STORE_HELD_REASON`.
    - ``lock_path`` — the lock file beside the store that the holder has
      locked.
    """

    reason = STORE_HELD_REASON

    def __init__(self, message: str, lock_path: str) -> None:
        super().__init__(message)
        self.lock_path = lock_path

    def __reduce__(self) -> tuple[type["StoreHeldError"], tuple[str, str]]:
        return type(self), (str(self), self.lock_path)


_WRITER_LOCK_SUFFIX = ".writer-lock"
_OpenedT = TypeVar("_OpenedT")

#: flock's "someone else holds a conflicting lock" errnos. EACCES: some systems
#: answer a conflicting non-blocking flock with it.
LOCK_CONTENDED_ERRNOS = frozenset({errno.EWOULDBLOCK, errno.EAGAIN, errno.EACCES})
#: flock's "this file system has no working flock" errnos: the only failures
#: that let a writer open go ahead without the lock.
_NO_FLOCK_ERRNOS = frozenset({errno.ENOLCK, errno.ENOTSUP, errno.EOPNOTSUPP})
#: The store check probes the lock with a shared lock it drops at once; a writer
#: open retries a contended lock this long before it reads it as a holder.
_CONTENDED_RETRY_SEC = 0.1
_CONTENDED_POLL_SEC = 0.01


class _WriterLock:
    """The open file description that holds ``flock`` on a store's lock file."""

    __slots__ = ("fd",)

    def __init__(self, fd: int) -> None:
        self.fd: int | None = fd
        _HELD_WRITER_LOCKS.add(self)

    def release(self) -> None:
        """Unlock and close. Idempotent, so a second close of a registry never
        frees a lock a later handle took."""
        fd, self.fd = self.fd, None
        _HELD_WRITER_LOCKS.discard(self)
        if fd is None:
            return
        if fcntl is not None:
            with suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


#: Every writer lock this process holds, so a forked child can drop its copies.
_HELD_WRITER_LOCKS: "set[_WriterLock]" = set()

#: Held while a lock file is opened and put in the set, and by a fork, so a child
#: never has a copy that is not in its set.
_opening_a_lock_file = threading.RLock()


def _drop_writer_locks_in_child() -> None:
    """Close a forked child's copies of its parent's writer locks.

    A flock belongs to the open file description, which a forked child shares:
    its copy would keep the store locked after the parent exits, and an unlock
    from it would free the live parent's lock. So close, never unlock.
    """
    global _opening_a_lock_file
    _opening_a_lock_file = threading.RLock()
    for lock in tuple(_HELD_WRITER_LOCKS):
        fd, lock.fd = lock.fd, None
        if fd is not None:
            with suppress(OSError):
                os.close(fd)
    _HELD_WRITER_LOCKS.clear()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(
        before=lambda: _opening_a_lock_file.acquire(),
        after_in_parent=lambda: _opening_a_lock_file.release(),
        after_in_child=_drop_writer_locks_in_child,
    )


def _warn_unlocked(path: str | Path, exc: OSError) -> None:
    logger.warning(
        "opening %s without the single-writer lock (%s): a second read-write "
        "open of this store will not be refused",
        path,
        exc,
    )


def _open_lock_file(lock_path: Path) -> int:
    """The lock file's descriptor, made private (0600). Raises ``OSError`` when
    the path cannot be opened or is not a regular file: a store whose lock
    cannot be taken is never opened unlocked. ``O_NOFOLLOW``: a link planted at
    the path is refused (ELOOP), never followed. ``O_NONBLOCK``: a FIFO there
    cannot hang the open."""
    flags = os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK
    fd = os.open(lock_path, flags, _DB_FILE_MODE)
    try:
        mode = os.fstat(fd).st_mode
        if not stat.S_ISREG(mode):
            code = errno.EISDIR if stat.S_ISDIR(mode) else errno.EINVAL
            raise OSError(code, "not a regular file, so it cannot hold the store's lock", str(lock_path))
        # A lock file that already existed keeps its mode through O_CREAT.
        with suppress(OSError):
            os.fchmod(fd, _DB_FILE_MODE)
    except BaseException:
        os.close(fd)
        raise
    return fd


def _flock_exclusive(fd: int) -> None:
    """``flock(LOCK_EX)``, retried for :data:`_CONTENDED_RETRY_SEC` while it is
    contended, so a shared probe held for an instant is not read as a holder."""
    deadline = time.monotonic() + _CONTENDED_RETRY_SEC
    while True:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return
        except OSError as exc:
            if exc.errno not in LOCK_CONTENDED_ERRNOS or time.monotonic() >= deadline:
                raise
            time.sleep(_CONTENDED_POLL_SEC)


def writer_lock_path(db_path: str | Path) -> Path:
    """The single-writer lock file of the store at ``db_path``: beside the
    store with every symlink resolved, so each path to one store names the
    same lock."""
    return Path(os.path.realpath(db_path) + _WRITER_LOCK_SUFFIX)


def _take_writer_lock(db_path: Path) -> _WriterLock | None:
    """Take the store's single-writer lock, or raise :class:`StoreHeldError`.

    The lock is ``flock`` on a lock file beside the store, never on the store:
    on Darwin a flock on the database file conflicts with SQLite's own locks.
    It is keyed on the resolved path, so a symlink to the store meets the same
    lock. None where there is no flock: no ``fcntl``, or a file system whose
    flock does not work (one WARNING), and for a bare ``:memory:`` path, which
    is a private store for each connection. Any other failure raises.
    """
    if fcntl is None or str(db_path) == ":memory:":
        return None
    lock_path = writer_lock_path(db_path)
    # Tracked from the open, so a fork or an interrupt mid-take frees it.
    with _opening_a_lock_file:
        lock = _WriterLock(_open_lock_file(lock_path))
    try:
        _flock_exclusive(lock.fd)
    except BaseException as exc:
        lock.release()
        if not isinstance(exc, OSError) or exc.errno not in (LOCK_CONTENDED_ERRNOS | _NO_FLOCK_ERRNOS):
            raise
        if exc.errno in LOCK_CONTENDED_ERRNOS:
            raise StoreHeldError(_store_held_message(db_path), str(lock_path)) from None
        _warn_unlocked(db_path, exc)
        return None
    return lock


def open_waiting_out_a_holder(
    open_store: Callable[[], _OpenedT], wait_sec: float, poll_sec: float
) -> _OpenedT:
    """``open_store()``, tried again every ``poll_sec`` while it raises
    :class:`StoreHeldError`, for up to ``wait_sec``; past that the error
    propagates."""
    deadline = time.monotonic() + wait_sec
    while True:
        try:
            return open_store()
        except StoreHeldError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(poll_sec)


def _store_held_message(db_path: Path) -> str:
    return (
        f"{db_path} is open for writing by another handle: a coordinator, or a "
        "registry in this or another process. A store has one writer: go "
        "through that handle, open with read_only=True to read, or retry once "
        "it closes."
    )


def read_copy_user_version(copy_path: str | Path) -> int:
    """``PRAGMA user_version`` of a store COPY as a writer open would read it:
    committed WAL frames applied, a hot journal rolled back (#345).

    A read-write connection, so it may write — replay the journal, build a
    ``-shm`` — which is why it is for a disposable copy only, never a live
    store. A plain path, never a ``file:`` URI, so a ``#`` or ``?`` in the
    path is never parsed as URI syntax. Raises :class:`StoreSqliteError`.
    """
    try:
        conn = sqlite3.connect(str(copy_path))
        try:
            return conn.execute("PRAGMA user_version").fetchone()[0]
        finally:
            conn.close()
    except sqlite3.Error as exc:
        raise StoreSqliteError.from_sqlite(exc) from exc


def trial_writer_open(copy_path: str | Path) -> None:
    """Run the writer open a coordinator start reaches
    (``CoordinatorHTTPServer`` → :class:`SqliteArtifactRegistry`) on a store
    COPY, then close it (#345).

    It MIGRATES, creates the schema, or replays a hot WAL/journal exactly as
    the start would — on ``copy_path``, which must be a disposable copy.
    Raises what that open raises (:class:`SchemaVersionError` and its
    cross-runtime subclass, ``OSError``), with any ``sqlite3.Error`` typed as
    :class:`StoreSqliteError`.
    """
    try:
        SqliteArtifactRegistry(copy_path).close()
    except sqlite3.Error as exc:
        raise StoreSqliteError.from_sqlite(exc) from exc


# The one place the outcome vocabulary is bound to the columns that store it.
# Both the write and the read side name their columns through this map, so a
# reorder of either FOREIGN_WRITE_OUTCOMES or the SELECT list cannot silently
# transpose two counts — an f-string convention on one side and a positional
# zip on the other could, and no equal-count test would catch it.
FOREIGN_WRITE_COLUMNS: dict[str, str] = {
    "foreign": "foreign_count",
    "mediated": "mediated_count",
    "lag_suppressed": "lag_suppressed_count",
}
assert tuple(FOREIGN_WRITE_COLUMNS) == FOREIGN_WRITE_OUTCOMES, (
    "the outcome vocabulary and its column map must stay in step"
)


def _foreign_write_column(outcome: str) -> str:
    """Resolve an outcome to its counter column, refusing anything else.

    The result is interpolated into SQL, so this is the trust boundary: only a
    value present in the fixed map above can reach the statement, which is what
    makes that interpolation safe from caller data."""
    try:
        return FOREIGN_WRITE_COLUMNS[outcome]
    except KeyError:
        raise ValueError(
            f"unknown foreign-write outcome {outcome!r}; "
            f"expected one of {FOREIGN_WRITE_OUTCOMES}"
        ) from None


# The version, size and owner generation of one artifact plus one agent's
# recorded claim on it, in ONE statement: the commit decision and the pair its
# refusal reports come from the same read. A missing agent row and a NULL
# claim both read as an absent claim.
_DECISION_SNAPSHOT_SQL = (
    "SELECT a.version, a.size_tokens, a.owner_generation, "
    "(SELECT s.read_generation FROM agent_states s "
    "WHERE s.artifact_id = a.id AND s.agent_id = ?) "
    "FROM artifacts a WHERE a.id = ?"
)


@dataclass(frozen=True)
class _ArtifactRow:
    """Internal row decoded from the artifacts table."""

    artifact: Artifact
    last_writer_id: Optional[UUID]


@dataclass(frozen=True)
class _CasCall:
    """One compare-and-swap's arguments, carried from the entry point that
    opened the transaction into the body that runs inside it."""

    artifact_id: UUID
    agent_id: UUID
    expected_version: int
    content_hash: str
    size_tokens: int | None
    content: bytes | str | None
    tick: int
    trigger: str


class SqliteArtifactRegistry:
    """SQLite-WAL persistent registry — drop-in for :class:`ArtifactRegistry`.

    Preserves the public surface of ``ArtifactRegistry`` for methods the
    plugin actually exercises (per KTD-13 contract divergence note above).
    Adds two methods needed by Unit 4 HTTP handlers: ``resolve_or_register``
    (KTD-9 first-observation seeding) and ``artifacts_held_by_agent``
    (KTD-11 session-stop release iteration).
    """

    # Declarations the coordinator's bind gate reads before it builds a
    # registry; every backend must make all three. Plain class constants, never
    # properties: Python 3.11's protocol ``isinstance`` reads properties.
    complete = True
    is_principal_store_shared = False
    # Its stamps are its callers' ticks.
    liveness_record = R18_LIVENESS_SOURCE

    def __init__(
        self,
        db_path: str | Path,
        *,
        state_log: Callable[[dict[str, Any]], None] | None = None,
        agent_names: dict[UUID, str] | None = None,
        instance_id: str | None = None,
        retain_versions: bool = False,
        retention_policy: RetentionPolicy | None = None,
        read_only: bool = False,
        on_migrated: Callable[[int], None] | None = None,
    ) -> None:
        if state_log is not None and instance_id is None:
            raise ValueError(
                "instance_id must be provided when state_log is set; "
                "pass instance_id=str(uuid4()) or route through the plugin coordinator "
                "which manages instance_id persistence in registry_meta"
            )
        if read_only and state_log is not None:
            raise ValueError(
                "read_only=True is incompatible with state_log: a read-only "
                "registry never mutates, so it emits no state_log entries"
            )

        self._db_path = Path(db_path)
        self._lock = threading.RLock()
        self._read_only = read_only
        # Retention is active iff retain_versions=True. ``retention_policy=None``
        # with retain_versions=True == today's UNBOUNDED semantics (no GC) — the
        # back-compat contract for the v0.5 audit auto-wiring. A policy is an
        # explicit opt-in to BOUNDED retention. ``_retain_versions`` stays the
        # private name the recorder test pins. (Mirrors ArtifactRegistry.)
        self._retain_versions = retain_versions
        self._retention_policy = retention_policy
        self._state_log = state_log
        self._agent_names = agent_names
        # Conflict-outcome observers (guarantee-ladder U5 / R-4). Fired after a
        # typed deny's counter upsert COMMITs; each call is exception-guarded so
        # an observer raise can never alter the decided outcome. Present on the
        # read-only handle too (the list simply never fires there — read-only
        # never reaches a commit path).
        self.conflict_callbacks: list[Callable[[UUID, UUID, str], None]] = []
        # This handle's foreign-write detection run identity. Minted per open,
        # never persisted until the first tick, so a coordinator that opened the
        # store but never ran the detector leaves no observation row at all —
        # which is exactly the not-instrumented signal ``detection_runs`` reads.
        self._detection_run_id: str = uuid4().hex
        # The registry schema version THIS open migrated the store from, or
        # None when it migrated nothing (a fresh create, a current store, a
        # read-only open, or a concurrent loser whose every step found the
        # racing winner's stamp) (#345). Set by the first migration step that
        # actually runs its body — each step marks itself only AFTER its
        # concurrent-loser early return — so the spawn can log an exact
        # "migrated from N" line; the dispatch's pre-lock read cannot, since a
        # loser dispatches on a version it then never migrates.
        self.migrated_from_version: int | None = None
        self._writer_lock: _WriterLock | None = None
        # Whether the store is a file, as the writer open reads it from the
        # connection; an effect admission reports it as ``durable``.
        self._file_backed = False
        # One identity per file: None until the coordinator's start builds it
        # (build_fold_index); until then, and on every other handle, file
        # names are looked up exactly as given.
        self._fold_index: _FoldIndex | None = None
        # When each effect lease ends. Its lock is always taken after ``_lock``,
        # and nothing it holds is on disk: see ``serve_effect_leases``.
        self._effect_leases = EffectLeaseTable()
        self._closed = False

        if read_only:
            self._open_read_only(instance_id)
            return

        self._db_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        # Before the first descriptor on the store opens: closing any descriptor
        # on a file drops this process's POSIX locks on it, so an open that
        # touched the store and then refused would free a holder's SQLite locks.
        try:
            self._writer_lock = _take_writer_lock(self._db_path)
            if self._writer_lock is not None:
                # A registry dropped without close() frees its lock when collected.
                # Not when the interpreter exits: its threads still run then, and
                # another process would own the store beside them. The system
                # frees the lock once this process, and so every thread, is gone.
                weakref.finalize(self, self._writer_lock.release).atexit = False
            self._conn = self._precreate_and_connect()
        except BaseException:
            self._release_writer_lock()
            raise
        # Every step past the connect can raise, and the caller then never gets
        # a registry to .close(): a kept exception's traceback would hold the
        # store open (#426), and its lock with it. The BaseException breadth
        # mirrors _open_read_only.
        try:
            self._finish_writer_open(instance_id, on_migrated)
        except BaseException:
            self._conn.close()
            self._release_writer_lock()
            raise

    def _precreate_and_connect(self) -> sqlite3.Connection:
        """The writer's connection, with the store and its sidecars created at
        0600 first."""
        # Race-free 0600: pre-create state.db at 0o600 via os.open BEFORE
        # sqlite3.connect, so the file never exists at a broader umask mode in
        # the window between creation and an explicit chmod (the audit_log
        # pattern). os.open is a no-op-ish touch when the file already exists
        # (O_CREAT without O_EXCL); the migration re-applies the mode to a
        # pre-existing, possibly operator-broadened db and warns once.
        self._precreate_file_0600(self._db_path)
        # The -wal/-shm sidecars are pre-created at 0600 BEFORE the connect
        # too: sidecar-creation timing inside sqlite is platform-dependent
        # (some kernels materialize -shm at connection open, not at the
        # journal_mode=WAL switch), so touching them only after the connect
        # would leave a window in which sqlite materializes them under the
        # process umask. With both pre-touches ahead of the connect, no
        # sidecar is ever created by sqlite itself; the tighten-after pass
        # below stays as belt-and-suspenders.
        self._precreate_file_0600(self._wal_path())
        self._precreate_file_0600(self._shm_path())
        # check_same_thread=False because ThreadingHTTPServer handler threads
        # all share one registry instance. Coupled with the RLock on every
        # mutating method, this preserves the mutation-then-log invariant.
        return sqlite3.connect(
            str(self._db_path),
            check_same_thread=False,
            isolation_level=None,  # autocommit; we manage transactions explicitly
        )

    def _release_writer_lock(self) -> None:
        if self._writer_lock is not None:
            self._writer_lock.release()

    def _finish_writer_open(
        self, instance_id: str | None, on_migrated: Callable[[int], None] | None
    ) -> None:
        """The steps of a writer open past the connect."""
        # Read from the connection, not the path: besides ':memory:', a SQLite
        # built to read URI filenames opens 'file::memory:' or '?mode=memory'
        # in memory although the connect passes no uri=True, and names no file.
        # The name is compared inside SQLite and never fetched: a path holding a
        # byte that is not UTF-8 (POSIX allows one) fails to decode in Python.
        (file_backed,) = self._conn.execute(
            "SELECT file <> '' FROM pragma_database_list WHERE name = 'main'"
        ).fetchone()
        self._file_backed = bool(file_backed)
        # WAL for concurrent readers + bounded busy_timeout for write contention.
        # synchronous=NORMAL is durable enough for non-financial use; an
        # effect-record write raises it to FULL for its own transaction
        # (_durable_txn), since its caller acts on the answer.
        #
        # busy_timeout=1500ms per v0.1.1 KTD-K REVISED ordering rule (lowered
        # from 2000ms). SQLite's busy_timeout is per-LOCK-ACQUISITION retry
        # budget, NOT per-transaction. A `write` transaction issues two lock
        # acquisitions (BEGIN IMMEDIATE acquires RESERVED + COMMIT promotes to
        # EXCLUSIVE), each consuming up to busy_timeout. Under sustained
        # contention, the prior 2000ms could compose to 4000ms cumulative —
        # equal to or above the 4s handler watchdog ceiling, racing the
        # SQLITE_BUSY return against the FuturesTimeout. The corrected formula
        # `busy_timeout ≤ (HANDLER_DEADLINE_SEC − safety) / max_lock_acquisitions`
        # gives `(4s − 0.5s safety) / 2 = 1.75s`; round down to 1500ms with
        # additional safety margin against multi-statement transactions that
        # may carry >2 lock acquisitions. See v0.1.1 plan KTD-K + the prior
        # version of this constant; do NOT raise without re-deriving against
        # the worst-case-lock-acquisition count for the hot path.
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA busy_timeout=1500")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        if _FULL_SYNC_BARRIER:
            # An effect record commits under fullfsync (_durable_txn); a later
            # checkpoint copies it into the main file and lets the WAL frames
            # holding it be overwritten, so the checkpoint needs the same
            # barrier, or a drive that reorders writes can lose the record.
            self._conn.execute("PRAGMA checkpoint_fullfsync=ON")
        self._conn.execute("PRAGMA foreign_keys=ON")
        # Tighten the sidecars again post-WAL-enable: if SQLite created them at
        # the journal_mode switch above (before our pre-touch could win the
        # race on some platforms), this chmod brings them to 0600.
        self._chmod_if_exists(self._wal_path())
        self._chmod_if_exists(self._shm_path())

        self._initialize_schema(instance_id)
        # Reported here, not at the end: the chain has committed, and the store
        # stays moved even if a later step of this open raises (#417).
        if on_migrated is not None and self.migrated_from_version is not None:
            try:
                on_migrated(self.migrated_from_version)
            except Exception:  # noqa: BLE001 — observer isolation by design
                logger.exception("on_migrated callback raised; store open unaffected")
        # Conflict-counter table (guarantee-ladder U5 / KTD-9): an idempotent
        # writer-open ensure, deliberately OUTSIDE the versioned migration
        # chain — the counters are observability exhaust, not coordination
        # state, so they must not force a schema-version bump (and must not
        # break the v7 write-free read-only open, which never runs this and
        # whose readers tolerate the table's absence).
        self._ensure_conflict_counters_table()
        # Foreign-write detection tables (detection-substrate plan U2 / KTD6,
        # KTD14). Same posture and the same reason as the conflict counters
        # above: observability exhaust, idempotent writer-open ensure, outside
        # the versioned migration chain, never run on the write-free read-only
        # open. One difference is load-bearing — because all three tables exist after
        # any writer open, whether or not the sweep thread was ever created
        # (``sweep_interval_sec <= 0`` skips it), the table's PRESENCE cannot
        # mean "the detector ran". Only an observation ROW can, which is what
        # ``detection_runs`` reads.
        self._ensure_foreign_write_tables()
        # The rows created for names that are not files (keys). Same posture
        # as the two ensures above: a new user_version would make an older
        # build refuse or re-stamp the store, an extra table does neither.
        self._conn.execute(_ARTIFACT_NAME_KINDS_DDL)
        # Persist the retention policy on writer open (incl. the explicit
        # unbounded marker) so a read-only resolver can derive T-expiry + the
        # retention_off reason from the store, not a process-local object.
        self._persist_retention_policy()
        # Policy is immutable per handle (see retention_meta) — cache once.
        self._retention_meta_cache = self._load_retention_meta()

    # ------------------------------------------------------------------
    # File-mode helpers (race-free 0600 — audit_log.py pattern)
    # ------------------------------------------------------------------

    def _wal_path(self) -> Path:
        return self._db_path.with_name(self._db_path.name + "-wal")

    def _shm_path(self) -> Path:
        return self._db_path.with_name(self._db_path.name + "-shm")

    @staticmethod
    def _precreate_file_0600(path: Path) -> None:
        """Create ``path`` at mode 0o600 if absent; leave an existing file as-is.

        ``os.open(O_CREAT|O_WRONLY, 0o600)`` applies the mode atomically at
        creation (subject to umask) so the file never exists at a broader mode
        in a creation->chmod window. We do NOT pass O_EXCL: a benign double-call
        (e.g. the file already there from a prior run) must not raise. The mode
        argument is ignored by the kernel when the file already exists — an
        operator-broadened existing db is re-tightened by the migration's chmod,
        not here.
        """
        try:
            fd = os.open(str(path), os.O_CREAT | os.O_WRONLY, _DB_FILE_MODE)
        except OSError:
            # Parent missing / permission — let sqlite3.connect surface the real
            # error rather than masking it here.
            return
        os.close(fd)

    @staticmethod
    def _chmod_if_exists(path: Path) -> None:
        """Best-effort tighten ``path`` to 0o600 if it exists."""
        try:
            os.chmod(str(path), _DB_FILE_MODE)
        except OSError:
            pass

    # ------------------------------------------------------------------
    # Schema lifecycle
    # ------------------------------------------------------------------

    def _initialize_schema(self, instance_id: str | None) -> None:
        """Apply schema, migrate, or verify user_version; seed registry_meta.

        The migration DISPATCH (the repo's first real one):

        - ``user_version == 0`` (brand-new file) → ``_apply_v2_schema``: the
          COMPLETE current schema (v2 tables + ``session_pins`` + ``session_meta``
          + the workspace-checkpoint tables (with the v10 receiver/registration
          columns) + the v6 ``last_observed_version`` column + the indexes + the
          v8 ``caller_principals`` table + the v9 ``transfer_records`` table +
          the ``effect_records`` table with its v12 lease columns) in one atomic transaction (no shim
          ever runs on a fresh db).
        - ``user_version == 1`` (any wild v1 variant) → ``_migrate_v1_to_v2`` then
          ``_migrate_v2_to_v3`` then ``_migrate_v3_to_v4`` then
          ``_migrate_v4_to_v5`` then ``_migrate_v5_to_v6``: idempotently subsumes
          BOTH additive shims (fence columns + epoch seed, and
          ``pending_notices``), adds ``artifact_versions`` (v2), ``session_pins``
          (v3), ``session_meta`` + the artifact index (v4), the
          workspace-checkpoint tables (v5), then the ``last_observed_version``
          column (v6). The wild v1 population is a 2x2 matrix ({±fence columns} x
          {±pending_notices}) because both shims shipped with no version bump;
          ``IF NOT EXISTS`` guards make each piece apply only when missing.
        - ``user_version == 2`` → the chained ``2 -> 3 -> 4 -> 5 -> 6`` steps.
        - ``user_version == 3`` → the chained ``3 -> 4 -> 5 -> 6`` steps: an
          existing v3 db (``session_pins`` present, ``session_meta`` ABSENT —
          earlier commits of that branch stamped it) gains ``session_meta`` + the
          index, then the workspace-checkpoint tables, then the v6 column.
          Without the v3 branch such a db would open write-free and crash on the
          first session op.
        - ``user_version == 4`` → ``_migrate_v4_to_v5`` then ``_migrate_v5_to_v6``.
        - ``user_version == 5`` → ``_migrate_v5_to_v6``: an existing v5 db gains
          the ``agent_states.last_observed_version`` column.
        - ``user_version == 6`` → ``_migrate_v6_to_v7`` (the agent_id index).
        - ``user_version == 7`` → ``_migrate_v7_to_v8``: the ``caller_principals``
          table.
        - ``user_version == 8`` → ``_migrate_v8_to_v9``: the ``transfer_records``
          table.
        - ``user_version == 9`` → ``_migrate_v9_to_v10``: the
          ``workspace_checkpoints.receiver`` / ``registered_by`` columns (#191).
        - ``user_version == 10`` → ``_migrate_v10_to_v11``: the
          ``effect_records`` table.
        - ``user_version == 11`` → ``_migrate_v11_to_v12``: the
          ``effect_records`` lease columns.
        - Every branch above ends at ``_migrate_v11_to_v12``, the final chain
          step.
        - ``user_version == 12`` (SCHEMA_USER_VERSION) → ``_rehydrate_meta``: the
          WRITE-FREE open path (no ALTER, no IF-NOT-EXISTS) — the prerequisite for
          read-only mode.
        - anything else → :class:`SchemaVersionError` (no destructive advice).

        A :class:`CrossRuntimeSchemaError` pre-empts ALL of the above when the
        db carries sibling-Node-ledger markers (``_reject_foreign_ledger_db``,
        called BEFORE any migration or rehydrate write).
        """
        with self._lock:
            current = self._conn.execute("PRAGMA user_version").fetchone()[0]
            # Cross-runtime fail-closed guard: read-only probes, BEFORE the
            # dispatch can migrate (v1/v2 branch) or write anything — migrating a
            # Node-ledger db would corrupt the sibling coordinator's live state.
            self._reject_foreign_ledger_db(current)
            if current == 0:
                self._apply_v2_schema(instance_id)
            elif current == 1:
                # v1 → v2 → v3 → v4 → v5 → v6: each step is its own atomic BEGIN
                # IMMEDIATE and rehydrates meta; the chain lands the full schema.
                self._migrate_v1_to_v2(instance_id)
                self._migrate_v2_to_v3(instance_id)
                self._migrate_v3_to_v4(instance_id)
                self._migrate_v4_to_v5(instance_id)
                self._migrate_v5_to_v6(instance_id)
                self._migrate_v6_to_v7(instance_id)
                self._migrate_v7_to_v8(instance_id)
                self._migrate_v8_to_v9(instance_id)
                self._migrate_v9_to_v10(instance_id)
                self._migrate_v10_to_v11(instance_id)
                self._migrate_v11_to_v12(instance_id)
            elif current == 2:
                # 2 → 3 → 4 → 5 → 6: session_pins, session_meta + index,
                # checkpoints, last_observed_version.
                self._migrate_v2_to_v3(instance_id)
                self._migrate_v3_to_v4(instance_id)
                self._migrate_v4_to_v5(instance_id)
                self._migrate_v5_to_v6(instance_id)
                self._migrate_v6_to_v7(instance_id)
                self._migrate_v7_to_v8(instance_id)
                self._migrate_v8_to_v9(instance_id)
                self._migrate_v9_to_v10(instance_id)
                self._migrate_v10_to_v11(instance_id)
                self._migrate_v11_to_v12(instance_id)
            elif current == _V3_USER_VERSION:
                # An existing v3 db (session_pins, NO session_meta — earlier
                # commits of that branch stamped it) → add session_meta + index,
                # then chain to v6. WITHOUT the v3 branch such a db would open
                # write-free and crash on the first session op with 'no such
                # table: session_meta'.
                self._migrate_v3_to_v4(instance_id)
                self._migrate_v4_to_v5(instance_id)
                self._migrate_v5_to_v6(instance_id)
                self._migrate_v6_to_v7(instance_id)
                self._migrate_v7_to_v8(instance_id)
                self._migrate_v8_to_v9(instance_id)
                self._migrate_v9_to_v10(instance_id)
                self._migrate_v10_to_v11(instance_id)
                self._migrate_v11_to_v12(instance_id)
            elif current == _V4_USER_VERSION:
                # An existing v4 db → the workspace-checkpoint tables (v5), then
                # the last_observed_version column (v6).
                self._migrate_v4_to_v5(instance_id)
                self._migrate_v5_to_v6(instance_id)
                self._migrate_v6_to_v7(instance_id)
                self._migrate_v7_to_v8(instance_id)
                self._migrate_v8_to_v9(instance_id)
                self._migrate_v9_to_v10(instance_id)
                self._migrate_v10_to_v11(instance_id)
                self._migrate_v11_to_v12(instance_id)
            elif current == _V5_USER_VERSION:
                # An existing v5 db → last_observed_version (v6), then the
                # agent_id index (v7).
                self._migrate_v5_to_v6(instance_id)
                self._migrate_v6_to_v7(instance_id)
                self._migrate_v7_to_v8(instance_id)
                self._migrate_v8_to_v9(instance_id)
                self._migrate_v9_to_v10(instance_id)
                self._migrate_v10_to_v11(instance_id)
                self._migrate_v11_to_v12(instance_id)
            elif current == _V6_USER_VERSION:
                # An existing v6 db (SB-10-era) → index agent_states(agent_id),
                # then the caller-principal table (v8), then the transfer
                # records (v9).
                self._migrate_v6_to_v7(instance_id)
                self._migrate_v7_to_v8(instance_id)
                self._migrate_v8_to_v9(instance_id)
                self._migrate_v9_to_v10(instance_id)
                self._migrate_v10_to_v11(instance_id)
                self._migrate_v11_to_v12(instance_id)
            elif current == _V7_USER_VERSION:
                # An existing v7 db → the caller-principal table (v8), then the
                # transfer records (v9).
                self._migrate_v7_to_v8(instance_id)
                self._migrate_v8_to_v9(instance_id)
                self._migrate_v9_to_v10(instance_id)
                self._migrate_v10_to_v11(instance_id)
                self._migrate_v11_to_v12(instance_id)
            elif current == _V8_USER_VERSION:
                # An existing v8 db → the transfer-record table (v9), then the
                # checkpoint receiver/registration columns (v10, #191).
                self._migrate_v8_to_v9(instance_id)
                self._migrate_v9_to_v10(instance_id)
                self._migrate_v10_to_v11(instance_id)
                self._migrate_v11_to_v12(instance_id)
            elif current == _V9_USER_VERSION:
                # An existing v9 db → the checkpoint receiver/registration
                # columns (v10, #191), then the effect-record table (v11).
                self._migrate_v9_to_v10(instance_id)
                self._migrate_v10_to_v11(instance_id)
                self._migrate_v11_to_v12(instance_id)
            elif current == _V10_USER_VERSION:
                # An existing v10 db → the effect-record table (v11), then its
                # lease columns (v12).
                self._migrate_v10_to_v11(instance_id)
                self._migrate_v11_to_v12(instance_id)
            elif current == _V11_USER_VERSION:
                # An existing v11 db → the effect table's lease columns (v12).
                self._migrate_v11_to_v12(instance_id)
            elif current == SCHEMA_USER_VERSION:
                # Existing v12 database — rehydrate; NO writes on this path (the
                # prerequisite for read-only open mode).
                self._rehydrate_meta(instance_id)
            elif current > SCHEMA_USER_VERSION:
                raise SchemaVersionError(
                    f"unexpected schema version {current}; this build expects "
                    f"{SCHEMA_USER_VERSION}. The database at {self._db_path} was "
                    f"written by a newer coordinator build — either a newer "
                    f"Python coordinator, or a sibling-runtime coordinator whose "
                    f"ledger this build does not recognize. Upgrade this embedder "
                    f"to a build that understands schema v{current} rather than "
                    f"removing the store — as of v2 it holds durable retained "
                    f"content and read-generation fence state that a delete would "
                    f"destroy.",
                    reason=SCHEMA_NEWER_REASON,
                    found_version=current,
                )
            else:
                # Only a negative value is left, and no build stamps one (#345).
                raise _unrecognized_schema_error(
                    f"unexpected schema version {current}; this build expects "
                    f"{SCHEMA_USER_VERSION}. The database is at {self._db_path}.",
                    current,
                )

    # ------------------------------------------------------------------
    # Cross-runtime fail-closed guard (sibling Node coordinator hazard)
    # ------------------------------------------------------------------

    @contextmanager
    def abort_guard(
        self, abort: "threading.Event | None" = None, *, deadline: float | None = None
    ) -> Iterator[None]:
        """Acquire the registry write lock, then fail closed if the handler
        watchdog already timed out (finding A6).

        The dominant reason a mutation handler exceeds its 4s budget is that it
        is blocked here — on the process-level ``RLock`` that serializes every
        registry mutation — while a peer handler holds it. By the time this
        handler wins the lock the watchdog may have already fired, returned
        ``degraded: true`` to the client, and SET ``abort``. Checking ``abort``
        the instant we win the lock, and holding the lock across the caller's
        whole mutation (the RLock is reentrant, so the inner registry calls
        re-enter freely), makes the late "phantom grant" abort before it lands.

        ``abort=None`` — every non-watchdog caller (CoherentVolume, CCSStore,
        the CLI) — is a plain lock acquire with no behavioural change.

        Residual (documented, finding A6): a ``BEGIN IMMEDIATE`` that starts
        AFTER this check and then blocks on CROSS-PROCESS SQLite write
        contention is not covered. That window is narrow — the RLock serializes
        this handle's writers, and the store has no other read-write handle: a
        second read-write open is refused while this one is open (#453), except
        where ``flock`` does not exist — and remains observed by
        ``watchdog_late_completion_total``.

        ``deadline`` (keyword-only, #238) bounds the wait for the lock: a
        :func:`time.monotonic` instant past which the guard stops waiting and
        raises :class:`RegistryLockTimeout`, before the ``abort`` check and
        without running the caller's body. It lets a read on a request thread
        (``/status``, pre-grep's lookup) answer without the registry while a
        peer holds the lock, instead of blocking for as long as it is held. A
        deadline already past is one non-blocking try. A free lock, or one this
        thread already holds, is taken at once whatever the deadline, so the
        guard re-enters exactly as the unbounded form does. ``deadline=None``
        waits as long as the lock is held, as before.
        """
        acquire_by_deadline(self._lock, deadline)
        try:
            if abort is not None and abort.is_set():
                raise WatchdogAbandoned(
                    "handler watchdog timed out while this mutation was blocked "
                    "on the registry write lock; aborting before it lands (A6)."
                )
            note_guard_won(abort)
            yield
        finally:
            self._lock.release()

    def _has_table(self, name: str) -> bool:
        """Read-only probe: does a table exist? (sqlite_master, no writes)."""
        row = self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
            (name,),
        ).fetchone()
        return row is not None

    def _has_column(self, table: str, column: str) -> bool:
        """Read-only probe: does ``table`` carry ``column``? PRAGMA table_info
        takes no bindings (callers pass internal literals only) and returns
        zero rows for a missing table — absent table reads as absent column."""
        return any(
            row[1] == column
            for row in self._conn.execute(f"PRAGMA table_info({table})").fetchall()
        )

    def _read_schema_runtime_stamp(self) -> str | None:
        """Return ``registry_meta.schema_runtime``, or None when the table or
        key is absent (a fresh file, or any db stamped before the marker
        shipped — absence is NOT foreign)."""
        if not self._has_table("registry_meta"):
            return None
        row = self._conn.execute(
            "SELECT value FROM registry_meta WHERE key = ?",
            (_META_SCHEMA_RUNTIME,),
        ).fetchone()
        return row[0] if row is not None else None

    def _reject_foreign_ledger_db(self, current: int) -> None:
        """Fail closed when the db carries sibling-Node-coordinator markers.

        Called by BOTH open paths (writer ``_initialize_schema`` and
        ``_open_read_only``) right after reading ``user_version`` and BEFORE
        any migration or rehydrate write; every probe is a plain read
        (SELECT / PRAGMA table_info), so the guard itself can never dirty a
        foreign db.

        WHY structural markers and not the version number: the Node
        coordinator shares this db path but its ledger's v2 adds NO schema
        objects (pending_notices validation) and its v3 ALTERs
        ``agent_states ADD COLUMN deadline_tick``, while THIS repo's v2 adds
        ``artifact_versions`` and its v3 adds ``session_pins`` — the same
        user_version means different schemas depending on the writer. THE LEDGER
        DIVERGENCE AT v3 IS THE SB-17 SECURITY CONCERN: a Node coordinator
        opening this build's Python-v3 db (or this build opening a Node-v3 db)
        must DETECT/REJECT, never silently misread. Detection order (strongest
        marker first):

        1. ``registry_meta.schema_runtime`` present and foreign — the explicit
           lineage stamp, checked regardless of version (this side stamps
           ``python``; the Node side mirrors with ``node``). This alone catches
           the cross-runtime v3 collision in both directions when the stamp is
           present (every Python db since the marker shipped carries it).
        2. ``user_version >= 3`` with ``agent_states.deadline_tick`` — the
           Node ledger's v3 ALTER. ``>= 3``, not ``== 3``: a future Node v4+
           still carries the column (columns are never dropped). A genuine
           Python-v3 db NEVER carries ``deadline_tick`` (this repo's v3 adds
           ``session_pins``, not that column), so this never false-positives on
           our own v3. Literal ``3`` (the Node ledger's version), deliberately
           not SCHEMA_USER_VERSION.
        3. ``user_version == 2`` WITHOUT ``artifact_versions`` — a Python-v2
           db ALWAYS has the table (the v1->v2 migration creates it atomically
           with the version stamp); a Node-v2 db never does. Literal ``2``:
           the check pins user_version-2 semantics even after the Python v3 bump.
        4. ``user_version == 3`` WITHOUT ``session_pins`` — a Python-v3 db
           ALWAYS has the table (the v2->v3 migration / fresh apply creates it
           atomically with the v3 stamp); a Node-v3 db (whose v3 is the
           ``deadline_tick`` ALTER) never does. This is the structural fallback
           for a Node-v3 db whose ``deadline_tick`` probe somehow missed (and
           defense-in-depth alongside the ``schema_runtime`` stamp). Literal
           ``3`` — pins Python-v3 semantics.
        5. ``user_version == 5`` WITHOUT ``workspace_checkpoints`` — a Python-v5
           db ALWAYS has the table (``_migrate_v4_to_v5`` / the fresh apply
           creates it atomically with the v5 stamp; the ``_V4_USER_VERSION``
           literal conversion is what makes that guarantee hold for every
           migration origin). NO ledger this build recognizes stamps 5 without
           it, so the state is foreign-or-corrupt either way and the fail-closed
           refusal is the honest response. Literal ``5`` — pins Python-v5
           semantics.

        The v6 bump (``agent_states.last_observed_version``, SB-10) adds NO
        probe by review (KTD9): it is a column on an existing table, and the
        Node ledger's paired v4 adds a column of the SAME name — so
        ``last_observed_version`` is COMMON to both ledgers and must never be
        probed as a lineage discriminator. What stays disjoint is probe 2's
        ``deadline_tick`` marker, which remains Node-only (this repo must never
        add that column), so probe 2 still neither misses a Node db nor
        false-positives on a Python v6 one.

        6. ``user_version`` 8 to 12 WITHOUT ``caller_principals`` — the v5
           probe's reasoning for the v8 table: ``_migrate_v7_to_v8`` / the
           fresh apply create it atomically with the v8 stamp (the
           ``_V7_USER_VERSION`` literal conversion makes that hold for every
           origin), and the Node ledger stops below v8, so the state is
           foreign-or-corrupt either way. Literals ``8``..``12`` — every
           Python store from v8 on carries the table (the later steps keep it),
           so the probe covers all.
        7. ``user_version`` 9 to 12 WITHOUT ``transfer_records`` — the same
           reasoning for the v9 table: ``_migrate_v8_to_v9`` / the fresh apply
           create it atomically with the v9 stamp (the ``_V8_USER_VERSION``
           literal conversion makes that hold for every origin), and no ledger
           this build recognizes stamps 9 or later without it. Literals
           ``9``..``12`` — the later steps keep the table.
        8. ``user_version`` 10 to 12 WITHOUT ``workspace_checkpoints.receiver``
           or ``registered_by`` — the same reasoning for the v10 columns:
           ``_migrate_v9_to_v10`` / the fresh apply land them atomically with
           the v10 stamp (the ``_V9_USER_VERSION`` literal conversion makes
           that hold for every origin), and the Node ledger stops below v8 and
           has no checkpoint tables. Literals ``10``..``12`` — the later
           steps keep the columns. Not ``9``: a v9 store legitimately lacks both
           columns (they arrive at v10), so a v9 probe for them would refuse
           every store a v9 build wrote.
        9. ``user_version`` 11 or 12 WITHOUT ``effect_records`` — the same
           reasoning for the v11 table: ``_migrate_v10_to_v11`` / the fresh
           apply create it atomically with the v11 stamp (the
           ``_V10_USER_VERSION`` literal conversion makes that hold for every
           origin), and no ledger this build recognizes stamps 11 or later
           without it. Not ``10``: a v10 store legitimately lacks the table.
        10. ``user_version == 12`` WITHOUT one of ``effect_records``'s four
           lease columns — the same reasoning for the v12 columns:
           ``_migrate_v11_to_v12`` / the fresh apply land them atomically with
           the v12 stamp (the ``_V11_USER_VERSION`` literal conversion makes
           that hold for every origin). Literal ``12`` only: a v11 store
           legitimately lacks them.

        ``user_version == 1`` is deliberately NOT blocked: the Node ledger's
        v1 is a byte-for-byte mirror of this repo's v1 schema, so the two are
        indistinguishable by design — the normal v1->v2 migration proceeds
        (documented residual risk).
        """
        runtime = self._read_schema_runtime_stamp()
        if runtime is not None and runtime != _SCHEMA_RUNTIME_STAMP:
            self._raise_cross_runtime(
                f"is stamped registry_meta.schema_runtime={runtime!r} "
                f"(this build stamps {_SCHEMA_RUNTIME_STAMP!r})"
            )
        if current >= 3 and self._has_column("agent_states", "deadline_tick"):
            self._raise_cross_runtime(
                f"is user_version={current} and carries the "
                f"agent_states.deadline_tick column (the Node ledger's v3 "
                f"watchdog marker; no Python schema has it)"
            )
        if current == 2 and not self._has_table("artifact_versions"):
            self._raise_cross_runtime(
                "is user_version=2 without the artifact_versions table (a "
                "Python-v2 store always has it; the Node ledger's v2 adds no "
                "schema objects)"
            )
        if current == 3 and not self._has_table("session_pins"):
            self._raise_cross_runtime(
                "is user_version=3 without the session_pins table (a "
                "Python-v3 store always has it; the Node ledger's v3 is the "
                "agent_states.deadline_tick ALTER, not session_pins)"
            )
        if current == 5 and not self._has_table("workspace_checkpoints"):
            self._raise_cross_runtime(
                "is user_version=5 without the workspace_checkpoints table (a "
                "Python-v5 store always has it — the v4->v5 migration creates "
                "it atomically with the v5 stamp; no ledger this build "
                "recognizes stamps 5 without it)"
            )
        if 8 <= current <= 12 and not self._has_table("caller_principals"):
            self._raise_cross_runtime(
                f"is user_version={current} without the caller_principals table "
                "(a Python-v8+ store always has it — the v7->v8 migration "
                "creates it atomically with the v8 stamp; no ledger this build "
                f"recognizes stamps {current} without it)"
            )
        if 9 <= current <= 12 and not self._has_table("transfer_records"):
            self._raise_cross_runtime(
                f"is user_version={current} without the transfer_records table "
                "(a Python-v9+ store always has it — the v8->v9 migration "
                "creates it atomically with the v9 stamp; no ledger this build "
                f"recognizes stamps {current} without it)"
            )
        if 10 <= current <= 12 and not (
            self._has_column("workspace_checkpoints", "receiver")
            and self._has_column("workspace_checkpoints", "registered_by")
        ):
            self._raise_cross_runtime(
                f"is user_version={current} without the workspace_checkpoints."
                "receiver and registered_by columns (a Python-v10+ store always "
                "has both — the v9->v10 migration adds them atomically with the "
                "v10 stamp; no ledger this build recognizes stamps "
                f"{current} without them)"
            )
        if 11 <= current <= 12 and not self._has_table("effect_records"):
            self._raise_cross_runtime(
                f"is user_version={current} without the effect_records table (a "
                "Python-v11+ store always has it — the v10->v11 migration "
                "creates it atomically with the v11 stamp; no ledger this build "
                f"recognizes stamps {current} without it)"
            )
        if current == 12 and not all(
            self._has_column("effect_records", column) for column in _EFFECT_LEASE_COLUMNS
        ):
            self._raise_cross_runtime(
                "is user_version=12 without the effect_records lease columns (a "
                "Python-v12 store always has all four — the v11->v12 migration "
                "adds them atomically with the v12 stamp; no ledger this build "
                "recognizes stamps 12 without them)"
            )

    def _raise_cross_runtime(self, detail: str) -> NoReturn:
        """Compose the single :class:`CrossRuntimeSchemaError` message shape.

        Wording rules: name the sibling Node coordinator as the likely writer,
        state the fail-closed posture, say that no tool converts the store,
        and name the selection that keeps the runtime that owns it. It must
        not offer ``--prepare-for-migration`` as a switch: that command only
        drains and stops a running Python coordinator, the Node coordinator
        does not serve its route, and this guard refuses the store just the
        same afterwards. Per the :class:`SchemaVersionError` rule, NEVER
        advise deleting the db — it holds the sibling runtime's live
        coordination state (and possibly retained content), which a delete
        destroys.
        """
        raise CrossRuntimeSchemaError(
            f"the database at {self._db_path} {detail}. The likely writer is "
            f"the sibling Node coordinator (agent-coherence-coordinator), "
            f"which shares this path but keeps its own migration ledger — the "
            f"two ledgers assign different meanings to the same user_version "
            f"numbers. This Python coordinator will not read or migrate a "
            f"foreign-ledger db, and no tool converts a store between "
            f"backends: `agent-coherence-coordinator --prepare-for-migration` "
            f"only drains and stops a running Python coordinator. To keep "
            f"using the runtime that owns this store, set "
            f'coherence.coordinator_backend = "node".'
        )

    def _apply_v2_schema(self, instance_id: str | None) -> None:
        """Create the COMPLETE current schema (v2 tables + the v3 ``session_pins``
        table + the v4 ``session_meta`` table/index + the v5 workspace-checkpoint
        tables + the v6 ``agent_states.last_observed_version`` column + the v7
        index + the v8 ``caller_principals``, v9 ``transfer_records`` and v11
        ``effect_records`` tables) + seed registry_meta, stamping
        ``user_version=SCHEMA_USER_VERSION``.
        Caller holds lock. (The method keeps its historical ``_apply_v2_schema``
        name; a fresh db is always built at the latest schema directly so no
        migration shim ever runs against it.)

        P1 ce-review fix (correctness): schema init must be atomic against
        SIGKILL. Earlier version ran executescript() THEN a separate PRAGMA
        user_version — SIGKILL between left user_version=0 with all tables
        present → next startup hit "table already exists" → DB permanently
        unbootable until manual rm.

        executescript() commits each statement in autocommit, so embedding
        the PRAGMA in the script only NARROWS the window — doesn't close it.
        The truly atomic fix is an explicit BEGIN IMMEDIATE / COMMIT wrapping
        all DDL + meta seed + PRAGMA user_version (which IS transactional
        when issued inside an explicit transaction per SQLite docs).

        A fresh db is created at v2 directly: the fence columns are inline in the
        ``artifacts``/``agent_states`` DDL, ``coordinator_epoch`` is seeded, and
        ``pending_notices`` + ``artifact_versions`` are created here — so NO shim
        (``_ensure_fence_columns`` / the ``pending_notices`` IF-NOT-EXISTS) ever
        runs against a fresh db, and the open path that follows is write-free.
        """
        c = self._conn
        seed_id = instance_id if instance_id is not None else str(uuid4())
        # Use individual execute() calls (NOT executescript) so the explicit
        # BEGIN IMMEDIATE transaction is honored uniformly across Python
        # versions — executescript() has version-dependent quirks around
        # auto-committing on entry.
        c.execute("BEGIN IMMEDIATE")
        try:
            c.execute(
                """
                CREATE TABLE artifacts (
                    id               TEXT PRIMARY KEY,
                    name             TEXT NOT NULL UNIQUE,
                    version          INTEGER NOT NULL,
                    owner_generation INTEGER NOT NULL DEFAULT 0,
                    content_hash     TEXT NOT NULL,
                    size_tokens      INTEGER,
                    last_writer_id   TEXT,
                    updated_at       REAL NOT NULL
                )
                """
            )
            c.execute("CREATE INDEX idx_artifacts_name ON artifacts(name)")
            c.execute(
                """
                CREATE TABLE agent_states (
                    artifact_id           TEXT NOT NULL,
                    agent_id              TEXT NOT NULL,
                    state                 TEXT NOT NULL,
                    transient_state       TEXT,
                    transient_tick        INTEGER,
                    granted_at_tick       INTEGER,
                    last_reclaim_trigger  TEXT,
                    last_reclaim_tick     INTEGER,
                    read_generation       INTEGER,
                    last_observed_version INTEGER,
                    PRIMARY KEY (artifact_id, agent_id),
                    FOREIGN KEY (artifact_id) REFERENCES artifacts(id) ON DELETE CASCADE
                )
                """
            )
            c.execute(
                "CREATE INDEX idx_agent_states_agent ON agent_states(agent_id)"
            )
            c.execute(
                """
                CREATE TABLE heartbeats (
                    agent_id   TEXT PRIMARY KEY,
                    last_tick  INTEGER NOT NULL
                )
                """
            )
            c.execute(
                """
                CREATE TABLE registry_meta (
                    key   TEXT PRIMARY KEY,
                    value TEXT
                )
                """
            )
            # A1: preemption notices. When one agent invalidates another's
            # M∪E grant (via CoordinatorService.write), the victim gets a
            # pending notice that surfaces on their next pre-read / pre-edit
            # hook. PRIMARY KEY (agent_id, artifact_id) means a second
            # preemption on the same (victim, artifact) UPSERTs — the
            # latest preempter wins, which is the right UX.
            c.execute(
                """
                CREATE TABLE pending_notices (
                    agent_id              TEXT NOT NULL,
                    artifact_id           TEXT NOT NULL,
                    preempter_agent_id    TEXT NOT NULL,
                    preempted_at_unix_ts  REAL NOT NULL,
                    PRIMARY KEY (agent_id, artifact_id),
                    FOREIGN KEY (artifact_id) REFERENCES artifacts(id) ON DELETE CASCADE
                )
                """
            )
            c.execute(_ARTIFACT_VERSIONS_DDL)
            # session_pins (v3, SB-17 Unit 2): a fresh db is created at the full
            # current schema directly — no v2->v3 shim ever runs against it.
            c.execute(_SESSION_PINS_DDL)
            c.execute(_SESSION_PINS_ARTIFACT_INDEX_DDL)
            c.execute(_SESSION_META_DDL)
            # Workspace-checkpoint manifest tables (v5, WV Unit 2): same rule —
            # the fresh apply lands the COMPLETE current schema so the v4->v5
            # migration never runs against a fresh db and the steady-state open
            # stays write-free.
            c.execute(_WORKSPACE_CHECKPOINTS_DDL)
            c.execute(_WORKSPACE_CHECKPOINT_MEMBERS_DDL)
            c.execute(_WORKSPACE_CHECKPOINTS_NAME_INDEX_DDL)
            # Caller-principal bindings (v8, caller-principal U4): same rule.
            c.execute(_CALLER_PRINCIPALS_DDL)
            # Transfer records (v9, grant handoff #185): same rule — the fresh
            # store and a migrated one must carry the identical table.
            c.execute(_TRANSFER_RECORDS_DDL)
            # Effect-outcome records (v11): same rule.
            c.execute(_EFFECT_RECORDS_DDL)
            seed_epoch = uuid4().hex
            # schema_runtime: the cross-runtime lineage stamp, seeded inside
            # THIS creation transaction (no extra txn) so the sibling Node
            # coordinator's mirror check can fail closed on an explicit marker
            # instead of structural probing.
            c.execute(
                "INSERT INTO registry_meta (key, value) "
                "VALUES (?, ?), (?, ?), (?, ?), (?, ?)",
                (
                    "instance_id", seed_id,
                    "sequence_number", "0",
                    "coordinator_epoch", seed_epoch,
                    _META_SCHEMA_RUNTIME, _SCHEMA_RUNTIME_STAMP,
                ),
            )
            # PRAGMA is transactional inside an explicit BEGIN; cannot take
            # parameter bindings, so SCHEMA_USER_VERSION (int constant) is
            # interpolated directly.
            c.execute(f"PRAGMA user_version = {SCHEMA_USER_VERSION}")
            c.execute("COMMIT")
        except BaseException:
            # BaseException catches KeyboardInterrupt mid-init too so the
            # partial state doesn't poison the next start.
            try:
                c.execute("ROLLBACK")
            except Exception:
                pass
            raise
        self._instance_id = seed_id
        self._seq = 0
        self._coordinator_epoch = seed_epoch

    def _rehydrate_meta(self, instance_id_override: str | None) -> None:
        """Load _instance_id + _seq + epoch from registry_meta. Caller holds lock.

        WRITE-FREE: a v2 db carries the complete schema (the migration subsumed
        every shim), so this open path issues NO DDL/DML — exactly what lets the
        same code be reused read-only. Earlier versions ran the
        ``pending_notices`` IF-NOT-EXISTS and the fence-column ALTERs here on
        EVERY open; those moved into ``_migrate_v1_to_v2`` and run once.

        Every refusal carries ``found_version=None`` (#345): this runs after EVERY
        migration step as well as on a current store, so ``user_version`` here
        can be anything from 2 to the current schema — and the version is not
        what is wrong.
        """
        rows = dict(
            self._conn.execute(
                "SELECT key, value FROM registry_meta WHERE key IN ('instance_id', 'sequence_number')"
            ).fetchall()
        )
        if "instance_id" not in rows or "sequence_number" not in rows:
            raise SchemaVersionError(
                f"registry_meta is missing required keys at {self._db_path}; "
                f"the database may be corrupted (a v2 store always carries these). "
                f"Restore from a backup rather than deleting — the store may hold "
                f"durable retained content.",
                reason=REGISTRY_META_INCOMPLETE_REASON,
            )
        # Caller's explicit instance_id wins (rare; typically used in tests).
        self._instance_id = instance_id_override or rows["instance_id"]
        try:
            self._seq = int(rows["sequence_number"])
        except (TypeError, ValueError) as exc:
            raise SchemaVersionError(
                f"registry_meta holds a sequence_number that is not an integer "
                f"({rows['sequence_number']!r}) at {self._db_path}; the database may "
                f"be corrupted. Restore from a backup rather than deleting — the "
                f"store may hold durable retained content.",
                reason=REGISTRY_META_INCOMPLETE_REASON,
            ) from exc
        epoch_row = self._conn.execute(
            "SELECT value FROM registry_meta WHERE key = 'coordinator_epoch'"
        ).fetchone()
        if epoch_row is None:
            raise SchemaVersionError(
                f"coordinator_epoch missing from registry_meta at {self._db_path}; "
                f"the database may be corrupted (a v2 store always seeds the epoch). "
                f"Restore from a backup rather than deleting — the store may hold "
                f"durable retained content and fence state.",
                reason=REGISTRY_META_INCOMPLETE_REASON,
            )
        self._coordinator_epoch = epoch_row[0]

    def _mark_migrated_from(self, version: int) -> None:
        """Record ``version`` as the schema this open migrated from, unless an
        earlier step of the same chain already did (#345). Each migration step
        calls it as its first statement AFTER its concurrent-loser early
        return, so a loser that migrates nothing records nothing.

        ``getattr``, not the attribute: the migration-step crash tests assemble
        a handle without ``__init__``. A plain attribute set in ``__init__``,
        not a class default, keeps it off the class's public surface, which
        the registry-lock coverage test enumerates."""
        if getattr(self, "migrated_from_version", None) is None:
            self.migrated_from_version = version

    def _migrate_v1_to_v2(self, instance_id: str | None) -> None:
        """Migrate any wild v1 db to v2 in ONE atomic transaction. Caller holds lock.

        Correctness-required (not housekeeping): v1 dbs in the wild form a 2x2
        matrix because BOTH the fence columns + ``coordinator_epoch`` seed AND
        the ``pending_notices`` table shipped as additive shims with no version
        bump. This migration idempotently subsumes BOTH shims and adds the new
        ``artifact_versions`` table, so after it ``user_version=2`` GUARANTEES
        the complete schema from EVERY v1 variant. Each piece is guarded
        (``PRAGMA table_info`` for columns, ``IF NOT EXISTS`` for tables,
        ``INSERT OR IGNORE`` for the epoch) so it applies only when missing.

        Atomicity discipline (learnings skeleton —
        sqlite-schema-init-non-atomic-leaves-unbootable-db): ONE explicit
        ``BEGIN IMMEDIATE`` wrapping all DDL + seed + the ``PRAGMA user_version``
        stamp (which IS transactional inside an explicit txn); individual
        ``execute()`` calls (NEVER ``executescript`` — its autocommit silently
        commits the pending BEGIN IMMEDIATE and varies by Python version);
        ``except BaseException`` ROLLBACK so a SIGKILL/Ctrl-C mid-migration
        leaves the v1 db intact (the next open re-migrates cleanly, never hits
        "table already exists"). Concurrent-loser path: two processes can BOTH
        read ``user_version == 1`` in the dispatch (a bare read, outside any
        txn) and both land here; they serialize on the ``BEGIN IMMEDIATE``
        write lock. The loser re-reads ``user_version`` INSIDE its txn, sees
        the winner already stamped v2, and no-ops (COMMIT immediately, zero
        DDL) before rehydrating — it does NOT re-run the migration body, so a
        future non-idempotent v3 step cannot be double-applied by the race.
        """
        c = self._conn
        c.execute("BEGIN IMMEDIATE")
        try:
            # Concurrent-loser guard: re-check the stamp now that the write
            # lock is held. The dispatch decision was made from a pre-lock
            # read; if a racing winner already advanced PAST v1 (to v2 or the
            # current v3), the v1->v2 body has nothing left to do — COMMIT the
            # empty txn and rehydrate. ``>= _V2_USER_VERSION`` (not ``==``)
            # because the winner may have already chained on to v3. The caller's
            # chained ``_migrate_v2_to_v3`` then runs its OWN loser-guarded txn,
            # which no-ops if v3 is already stamped.
            if c.execute("PRAGMA user_version").fetchone()[0] >= _V2_USER_VERSION:
                c.execute("COMMIT")
                self._rehydrate_meta(instance_id)
                return
            self._mark_migrated_from(1)
            art_cols = {
                row[1] for row in c.execute("PRAGMA table_info(artifacts)").fetchall()
            }
            state_cols = {
                row[1] for row in c.execute("PRAGMA table_info(agent_states)").fetchall()
            }
            # --- Subsume the fence-column shim (was _ensure_fence_columns) ---
            if "owner_generation" not in art_cols:
                c.execute(
                    "ALTER TABLE artifacts ADD COLUMN owner_generation "
                    "INTEGER NOT NULL DEFAULT 0"
                )
            if "read_generation" not in state_cols:
                # Nullable: a pre-fence grant captured no generation. NULL is the
                # absent operand the commit guard ADMITS (a writer that never
                # established a fence claim -- version-CAS arbitrates it); only a
                # present-and-superseded read_generation is rejected.
                c.execute("ALTER TABLE agent_states ADD COLUMN read_generation INTEGER")
            c.execute(
                "INSERT OR IGNORE INTO registry_meta (key, value) VALUES (?, ?)",
                ("coordinator_epoch", uuid4().hex),
            )
            # Cross-runtime lineage stamp, atomic with the v1->v2 stamp in
            # THIS transaction (no extra txn). A genuine v1 db never carries
            # the key (the marker postdates v1), but OR IGNORE keeps the step
            # idempotent alongside the other half-migrated-db guards. The
            # foreign-stamp case was already rejected at dispatch
            # (_reject_foreign_ledger_db runs before the migration).
            c.execute(
                "INSERT OR IGNORE INTO registry_meta (key, value) VALUES (?, ?)",
                (_META_SCHEMA_RUNTIME, _SCHEMA_RUNTIME_STAMP),
            )
            # --- Subsume the pending_notices shim (was the IF-NOT-EXISTS) ---
            c.execute(
                """
                CREATE TABLE IF NOT EXISTS pending_notices (
                    agent_id              TEXT NOT NULL,
                    artifact_id           TEXT NOT NULL,
                    preempter_agent_id    TEXT NOT NULL,
                    preempted_at_unix_ts  REAL NOT NULL,
                    PRIMARY KEY (agent_id, artifact_id),
                    FOREIGN KEY (artifact_id) REFERENCES artifacts(id) ON DELETE CASCADE
                )
                """
            )
            # --- The new v2 surface: durable retention table ---
            # IF NOT EXISTS guards the half-migrated-db case (table created by a
            # prior crashed migration whose user_version stamp never committed).
            c.execute(_ARTIFACT_VERSIONS_DDL.replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS", 1))
            # In-txn stamp: PRAGMA user_version is transactional inside an explicit
            # BEGIN; commits atomically with the DDL above. Cannot take bindings,
            # so the int constant is interpolated. Stamps the INTERMEDIATE v2 (not
            # the current SCHEMA_USER_VERSION) — the chained _migrate_v2_to_v3 adds
            # session_pins and advances to v3.
            c.execute(f"PRAGMA user_version = {_V2_USER_VERSION}")
            c.execute("COMMIT")
        except BaseException:
            try:
                c.execute("ROLLBACK")
            except Exception:
                pass
            raise
        # Load meta from the now-migrated db (write-free).
        self._rehydrate_meta(instance_id)
        # A v1 db predates durable content storage; v2 may now persist content,
        # so re-apply 0600 to a possibly operator-broadened file and warn ONCE
        # that the content-storage posture changed (audit_log drift pattern).
        self._tighten_existing_db_mode_and_warn()

    def _migrate_v2_to_v3(self, instance_id: str | None) -> None:
        """Migrate a v2 db to the intermediate v3 in ONE atomic transaction
        (SB-17 / TX-1, Unit 2). Caller holds lock. Chained to ``_migrate_v3_to_v4``
        by the open dispatcher (a v2 db steps 2 -> 3 -> 4).

        Additive-only: adds the ``session_pins`` table and stamps
        ``user_version=_V3_USER_VERSION`` — it touches NO existing table, so there
        is no shim to subsume and no content/mode posture change. Same atomicity
        discipline as ``_migrate_v1_to_v2`` (the
        sqlite-schema-init-non-atomic-leaves-unbootable-db learning): ONE explicit
        ``BEGIN IMMEDIATE`` wrapping the DDL + the ``PRAGMA user_version`` stamp,
        individual ``execute()`` calls (never ``executescript``), and ``except
        BaseException`` ROLLBACK so a SIGKILL mid-migration leaves the v2 db intact
        for a clean re-migrate. ``session_meta`` + the artifact index belong to
        the v3->v4 step (they were added after earlier commits already stamped v3).

        Concurrent-loser path: two processes can both read ``user_version == 2``
        (a bare pre-lock read) and both land here; they serialize on the
        ``BEGIN IMMEDIATE`` write lock. The loser re-reads ``user_version`` INSIDE
        its txn, sees the winner already at >= v3, and no-ops.
        """
        c = self._conn
        c.execute("BEGIN IMMEDIATE")
        try:
            if c.execute("PRAGMA user_version").fetchone()[0] >= _V3_USER_VERSION:
                # A racing winner already advanced to >= v3 — nothing to do here
                # (the chained v3->v4 step runs next regardless).
                c.execute("COMMIT")
                self._rehydrate_meta(instance_id)
                return
            self._mark_migrated_from(2)
            # IF NOT EXISTS guards the half-migrated-db case (table created by a
            # prior crashed migration whose user_version stamp never committed).
            c.execute(
                _SESSION_PINS_DDL.replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS", 1)
            )
            c.execute(f"PRAGMA user_version = {_V3_USER_VERSION}")
            c.execute("COMMIT")
        except BaseException:
            try:
                c.execute("ROLLBACK")
            except Exception:
                pass
            raise
        # Load meta from the now-migrated db (write-free).
        self._rehydrate_meta(instance_id)

    def _migrate_v3_to_v4(self, instance_id: str | None) -> None:
        """Migrate a v3 db (``session_pins`` present, ``session_meta`` absent) to
        the INTERMEDIATE v4 in ONE atomic transaction (SB-17 / TX-1, durable
        owner-binding). Caller holds lock. Chained to ``_migrate_v4_to_v5`` by
        the open dispatcher (a v3 db steps 3 -> 4 -> 5).

        Why a dedicated step rather than folding it into the v2->v3 add: earlier
        commits of the SB-17 branch already shipped ``user_version=3`` with
        ``session_pins`` but no ``session_meta``. Such a db opens via the
        write-free rehydrate path (``current == SCHEMA_USER_VERSION`` once that was
        4) and would NEVER gain ``session_meta`` — so every ``begin_session`` /
        liveness sweep would raise ``no such table: session_meta``. Routing
        ``current == 3`` through this step creates the table (and the
        ``session_pins`` artifact index) for any v3 db, fresh-this-build or
        earlier-branch.

        Guard + stamp use the ``_V4_USER_VERSION`` LITERAL, not the constant (the
        v5 migration trap, WV plan Unit 2 / review P1): while this was the final
        step it guarded and stamped ``SCHEMA_USER_VERSION``, which was correct at
        4 — but once the constant moved to 5, a v3-origin db running this step
        would have been stamped 5 WITHOUT the v5 DDL (and the chained v4->v5
        step's loser-guard would then see >= 5 and no-op), exactly the state the
        structural foreign-ledger probe refuses. Intermediate migrations pin
        their own stamp; only the final chain step stamps the constant.

        Additive-only (``session_meta`` + ``idx_session_pins_artifact``), same
        atomicity discipline as the other migrations. Idempotent via ``IF NOT
        EXISTS`` (a fresh-this-build db already created both in ``_apply_v2_schema``
        and never routes here; this step only fires for an existing v3 db).
        """
        c = self._conn
        c.execute("BEGIN IMMEDIATE")
        try:
            if c.execute("PRAGMA user_version").fetchone()[0] >= _V4_USER_VERSION:
                # A racing winner already advanced to >= v4 — nothing to do here
                # (the chained v4->v5 step runs next regardless).
                c.execute("COMMIT")
                self._rehydrate_meta(instance_id)
                return
            self._mark_migrated_from(3)
            c.execute(
                _SESSION_META_DDL.replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS", 1)
            )
            c.execute(
                _SESSION_PINS_ARTIFACT_INDEX_DDL.replace(
                    "CREATE INDEX", "CREATE INDEX IF NOT EXISTS", 1
                )
            )
            c.execute(f"PRAGMA user_version = {_V4_USER_VERSION}")
            c.execute("COMMIT")
        except BaseException:
            try:
                c.execute("ROLLBACK")
            except Exception:
                pass
            raise
        # Load meta from the now-migrated db (write-free).
        self._rehydrate_meta(instance_id)

    def _migrate_v4_to_v5(self, instance_id: str | None) -> None:
        """Migrate a v4 db to the INTERMEDIATE v5 in ONE atomic transaction (WV
        plan Unit 2 / R1, R9): add the ``workspace_checkpoints`` +
        ``workspace_checkpoint_members`` tables and the name index, then stamp
        ``user_version=5``. Caller holds lock. Chained to ``_migrate_v5_to_v6``
        by the open dispatcher (a v4 db steps 4 -> 5 -> 6).

        Guard + stamp use the ``_V5_USER_VERSION`` LITERAL, not the constant
        (the recurring re-stamp trap, third occurrence): while this was the
        final chain step it guarded and stamped ``SCHEMA_USER_VERSION``, which
        was correct at 5 — but once the constant moved to 6, a v4-origin db
        running this step would have been stamped 6 WITHOUT the v6 column (and
        the chained v5->v6 step's loser-guard would then see >= 6 and no-op).
        Intermediate migrations pin their own stamp; only the final chain step
        stamps the constant.

        Additive-only — it touches NO existing table, so there is no shim to
        subsume and no content/mode posture change (the new tables hold
        fixed-width manifest data only, never content bytes). Same atomicity
        discipline as every other migration (the
        sqlite-schema-init-non-atomic-leaves-unbootable-db learning): ONE
        explicit ``BEGIN IMMEDIATE`` wrapping all DDL + the ``PRAGMA
        user_version`` stamp, individual ``execute()`` calls (never
        ``executescript``), ``except BaseException`` ROLLBACK so a SIGKILL
        mid-migration leaves the v4 db intact for a clean re-migrate, and ``IF
        NOT EXISTS`` guards for the half-migrated-db case (tables created by a
        prior crashed migration whose stamp never committed).

        Concurrent-loser path: two processes can both read ``user_version == 4``
        (a bare pre-lock read) and both land here; they serialize on the ``BEGIN
        IMMEDIATE`` write lock. The loser re-reads ``user_version`` INSIDE its
        txn, sees the winner already at >= v5, and no-ops (the chained v5->v6
        step runs next regardless).

        NODE-LEDGER COORDINATION (checked at authoring, 2026-08-08, against the
        local agent-coherence-plugin checkout): the sibling Node coordinator's
        ledger tops out at ``user_version=3`` (``src/migrations/`` has exactly
        v1_initial / v2_validate_pending_notices / v3_watchdog_deadline; no
        migration consumes 4 or 5). Its ``rejectForeignLedgerDb`` runs BEFORE its
        version dispatch and refuses any Python-lineage db on three markers that
        every Python v2+ db carries — the ``schema_runtime='python'`` stamp, the
        ``artifact_versions`` table, and the ``artifacts.owner_generation``
        column — so a Python-v5 db is rejected by lineage before the integer 5 is
        ever interpreted against the Node ledger, and its ``startVersion >
        SCHEMA_USER_VERSION`` guard would refuse it even if the probes were
        bypassed. No Node-side change is required by this bump; the reverse
        direction (a future Node v4+/v5 db opened here) stays covered by the
        ``deadline_tick`` structural probe (``>= 3``, columns are never dropped)
        plus the ``schema_runtime='node'`` stamp.
        """
        c = self._conn
        c.execute("BEGIN IMMEDIATE")
        try:
            if c.execute("PRAGMA user_version").fetchone()[0] >= _V5_USER_VERSION:
                # A racing winner already advanced to >= v5 — nothing to do here
                # (the chained v5->v6 step runs next regardless).
                c.execute("COMMIT")
                self._rehydrate_meta(instance_id)
                return
            self._mark_migrated_from(4)
            c.execute(
                _WORKSPACE_CHECKPOINTS_DDL.replace(
                    "CREATE TABLE", "CREATE TABLE IF NOT EXISTS", 1
                )
            )
            c.execute(
                _WORKSPACE_CHECKPOINT_MEMBERS_DDL.replace(
                    "CREATE TABLE", "CREATE TABLE IF NOT EXISTS", 1
                )
            )
            c.execute(
                _WORKSPACE_CHECKPOINTS_NAME_INDEX_DDL.replace(
                    "CREATE INDEX", "CREATE INDEX IF NOT EXISTS", 1
                )
            )
            c.execute(f"PRAGMA user_version = {_V5_USER_VERSION}")
            c.execute("COMMIT")
        except BaseException:
            try:
                c.execute("ROLLBACK")
            except Exception:
                pass
            raise
        # Load meta from the now-migrated db (write-free).
        self._rehydrate_meta(instance_id)

    def _migrate_v5_to_v6(self, instance_id: str | None) -> None:
        """Migrate a v5 db to v6 in ONE atomic transaction (SB-10, R6/R7 /
        KTD9): add the nullable ``agent_states.last_observed_version`` column,
        then stamp ``user_version=6``. Caller holds lock. Guards and stamps
        the ``_V6_USER_VERSION`` literal — v7 (the agent_states(agent_id)
        index) made this a chained step, so stamping the constant would
        re-arm the re-stamp trap this module's docstrings catalogue.

        Column-only and additive — it creates no table and no index, so there
        is no shim to subsume and no content/mode posture change (the column
        holds a version INTEGER, never content bytes). Nullable on purpose: a
        pre-v6 grant observed no version under the new comparand, and NULL (not
        a 0-sentinel) is the absence the accessor surfaces as ``None``. Same
        atomicity discipline as every other migration (the
        sqlite-schema-init-non-atomic-leaves-unbootable-db learning): ONE
        explicit ``BEGIN IMMEDIATE`` wrapping the ALTER + the ``PRAGMA
        user_version`` stamp, individual ``execute()`` calls (never
        ``executescript``), ``except BaseException`` ROLLBACK so a SIGKILL
        mid-migration leaves the v5 db intact for a clean re-migrate, and a
        ``_has_column`` guard for the half-migrated-db case (column added by a
        prior crashed migration whose stamp never committed — ALTER TABLE has
        no IF NOT EXISTS, so the probe is the guard, mirroring
        ``_migrate_v1_to_v2``'s fence-column idiom).

        Concurrent-loser path: two processes can both read ``user_version == 5``
        (a bare pre-lock read) and both land here; they serialize on the ``BEGIN
        IMMEDIATE`` write lock. The loser re-reads ``user_version`` INSIDE its
        txn, sees the winner already at >= v6, and no-ops.

        NODE-LEDGER COORDINATION (KTD9 review): the sibling Node coordinator's
        ledger tops out at ``user_version=4``, and its paired v4 adds an
        ``agent_states.last_observed_version`` of its own — the column this step
        lands is therefore COMMON to both ledgers and must never be read as a
        lineage discriminator. Its ``rejectForeignLedgerDb`` refuses any
        Python-lineage db on markers every Python v2+ db carries (the
        ``schema_runtime='python'`` stamp, the ``artifact_versions`` table,
        ``artifacts.owner_generation``) BEFORE the integer 6 is interpreted
        against the Node ledger. The reverse direction stays covered by the
        ``deadline_tick`` structural probe (``>= 3``) plus the
        ``schema_runtime='node'`` stamp — this step adds
        ``last_observed_version``, never ``deadline_tick``, so the LOAD-BEARING
        ``agent_states`` fingerprint remains disjoint and adding only a shared
        column obliges NO new probe in ``_reject_foreign_ledger_db``.
        """
        c = self._conn
        c.execute("BEGIN IMMEDIATE")
        try:
            if c.execute("PRAGMA user_version").fetchone()[0] >= _V6_USER_VERSION:
                # A racing winner already advanced to v6 — nothing to do.
                c.execute("COMMIT")
                self._rehydrate_meta(instance_id)
                return
            self._mark_migrated_from(5)
            if not self._has_column("agent_states", "last_observed_version"):
                c.execute(
                    "ALTER TABLE agent_states ADD COLUMN last_observed_version INTEGER"
                )
            c.execute(f"PRAGMA user_version = {_V6_USER_VERSION}")
            c.execute("COMMIT")
        except BaseException:
            try:
                c.execute("ROLLBACK")
            except Exception:
                pass
            raise
        # Load meta from the now-migrated db (write-free).
        self._rehydrate_meta(instance_id)

    def _migrate_v6_to_v7(self, instance_id: str | None) -> None:
        """Migrate a v6 db to v7 in ONE atomic transaction (SB-10 perf
        follow-up): index ``agent_states(agent_id)``, then stamp
        ``user_version=7``. Caller holds lock. Guards and stamps the
        ``_V7_USER_VERSION`` literal — v8 (the ``caller_principals`` table)
        made this a chained step, so stamping the constant would re-arm the
        re-stamp trap (fourth arming).

        WHY: the post-compaction session-start builder reads ``agent_states``
        scoped by ``agent_id IN (...)`` (``status_snapshot(agent_ids=...)``),
        but the table is keyed ``(artifact_id, agent_id)`` and nothing indexed
        ``agent_id`` alone — the predicate still walked every page of a table
        nothing garbage-collects, on a hook path, twice per compaction, under
        this registry's lock. Measured on a 500k-row ledger with a four-agent
        session: 61ms -> 1.5ms (SCAN -> SEARCH), a gain that grows with
        accumulated agents — the dimension that grows forever. The write tax
        is a single-row upsert moving p50 ~24us -> ~40us.

        Index-only and additive: no table, no column, no content. ``CREATE
        INDEX IF NOT EXISTS`` is itself the half-migrated-db guard (a crash
        after the CREATE but before the stamp leaves a v6-stamped db whose
        re-migrate no-ops the CREATE), same atomicity discipline as every
        other step: ONE ``BEGIN IMMEDIATE`` wrapping CREATE + stamp,
        ``except BaseException`` ROLLBACK.

        NODE-LEDGER COORDINATION (KTD9): the sibling Node coordinator's v5
        lands the SAME index name — the pair moves together because the
        cross-runtime schema guard treats a one-sided ``user_version`` bump
        as a foreign ledger. An index carries no lineage signal (the guards
        probe columns, tables, and the ``schema_runtime`` stamp, never index
        names), so neither direction needs a new probe.

        Concurrent-loser path: both processes can read ``user_version == 6``
        pre-lock and both land here; they serialize on ``BEGIN IMMEDIATE``,
        and the loser re-reads the version inside its txn and no-ops.
        """
        c = self._conn
        c.execute("BEGIN IMMEDIATE")
        try:
            if c.execute("PRAGMA user_version").fetchone()[0] >= _V7_USER_VERSION:
                # A racing winner already advanced to v7 — nothing to do.
                c.execute("COMMIT")
                self._rehydrate_meta(instance_id)
                return
            self._mark_migrated_from(6)
            c.execute(
                "CREATE INDEX IF NOT EXISTS idx_agent_states_agent "
                "ON agent_states(agent_id)"
            )
            c.execute(f"PRAGMA user_version = {_V7_USER_VERSION}")
            c.execute("COMMIT")
        except BaseException:
            try:
                c.execute("ROLLBACK")
            except Exception:
                pass
            raise
        # Load meta from the now-migrated db (write-free).
        self._rehydrate_meta(instance_id)

    def _migrate_v7_to_v8(self, instance_id: str | None) -> None:
        """Migrate a v7 db to v8 in ONE atomic transaction (coordinator caller
        principal, U4): create the ``caller_principals`` table, then stamp
        ``user_version=8``. Caller holds lock. Guards and stamps the
        ``_V8_USER_VERSION`` literal — v9 (the ``transfer_records`` table) made
        this a chained step, so stamping the constant would re-arm the
        re-stamp trap (fifth arming).

        Table-only and additive: no existing table, column or index is touched.
        ``CREATE TABLE IF NOT EXISTS`` is the half-migrated-db guard (a crash
        after the CREATE but before the stamp rolls both back under the one
        transaction; a re-migrate re-creates). Same atomicity discipline as
        every other step: ONE ``BEGIN IMMEDIATE`` wrapping CREATE + stamp,
        individual ``execute()`` calls, ``except BaseException`` ROLLBACK.

        FORWARD-ONLY: an earlier build opening a v8 store raises on the
        unrecognized ``user_version``; there is no down step.

        NODE-LEDGER COORDINATION (KTD6): the sibling Node coordinator's ledger
        stops below v8, and its guard refuses a Python-lineage store on the
        ``schema_runtime='python'`` stamp and the ``artifact_versions`` table
        before it interprets the integer — so this Python-only bump needs no
        coordinated guard edit. This side adds probe 6 to
        ``_reject_foreign_ledger_db`` (v8 stamped WITHOUT the table), the v5
        precedent for a table-adding step.

        Concurrent-loser path: both processes can read ``user_version == 7``
        pre-lock and both land here; they serialize on ``BEGIN IMMEDIATE``,
        and the loser re-reads the version inside its txn and no-ops.
        """
        c = self._conn
        c.execute("BEGIN IMMEDIATE")
        try:
            if c.execute("PRAGMA user_version").fetchone()[0] >= _V8_USER_VERSION:
                # A racing winner already advanced to v8 — nothing to do.
                c.execute("COMMIT")
                self._rehydrate_meta(instance_id)
                return
            self._mark_migrated_from(7)
            c.execute(
                _CALLER_PRINCIPALS_DDL.replace(
                    "CREATE TABLE", "CREATE TABLE IF NOT EXISTS", 1
                )
            )
            c.execute(f"PRAGMA user_version = {_V8_USER_VERSION}")
            c.execute("COMMIT")
        except BaseException:
            try:
                c.execute("ROLLBACK")
            except Exception:
                pass
            raise
        # Load meta from the now-migrated db (write-free).
        self._rehydrate_meta(instance_id)

    def _migrate_v8_to_v9(self, instance_id: str | None) -> None:
        """Migrate a v8 db to v9 in ONE atomic transaction (targeted grant
        handoff, #185): create the ``transfer_records`` table, then stamp
        ``user_version=9``. Caller holds lock. Guards and stamps the
        ``_V9_USER_VERSION`` literal — v10 (#191's checkpoint columns) made this
        a chained step, so stamping the constant would re-arm the re-stamp trap
        (sixth arming).

        Table-only and additive: no existing table, column or index is touched,
        and the DDL is the very ``_TRANSFER_RECORDS_DDL`` the fresh apply runs,
        so a migrated store and a fresh one carry the identical table (key,
        columns and cascade). ``CREATE TABLE IF NOT EXISTS`` is the
        half-migrated-db guard (a crash after the CREATE but before the stamp
        rolls both back under the one transaction; a re-migrate re-creates).
        Same atomicity discipline as every other step: ONE ``BEGIN IMMEDIATE``
        wrapping CREATE + stamp, individual ``execute()`` calls, ``except
        BaseException`` ROLLBACK.

        FORWARD-ONLY: an earlier build opening a v9 store raises on the
        unrecognized ``user_version``; there is no down step.

        NODE-LEDGER COORDINATION: as for v8, the sibling Node coordinator's
        ledger stops below v8 and refuses a Python-lineage store on its
        ``schema_runtime`` stamp before it reads the integer, so this
        Python-only bump needs no coordinated guard edit. This side adds probe 7
        to ``_reject_foreign_ledger_db`` (v9 stamped WITHOUT the table).

        Concurrent-loser path: both processes can read ``user_version == 8``
        pre-lock and both land here; they serialize on ``BEGIN IMMEDIATE``,
        and the loser re-reads the version inside its txn and no-ops.
        """
        c = self._conn
        c.execute("BEGIN IMMEDIATE")
        try:
            if c.execute("PRAGMA user_version").fetchone()[0] >= _V9_USER_VERSION:
                # A racing winner already advanced to v9 — nothing to do.
                c.execute("COMMIT")
                self._rehydrate_meta(instance_id)
                return
            self._mark_migrated_from(8)
            c.execute(
                _TRANSFER_RECORDS_DDL.replace(
                    "CREATE TABLE", "CREATE TABLE IF NOT EXISTS", 1
                )
            )
            c.execute(f"PRAGMA user_version = {_V9_USER_VERSION}")
            c.execute("COMMIT")
        except BaseException:
            try:
                c.execute("ROLLBACK")
            except Exception:
                pass
            raise
        # Load meta from the now-migrated db (write-free).
        self._rehydrate_meta(instance_id)

    def _migrate_v9_to_v10(self, instance_id: str | None) -> None:
        """Migrate a v9 db to v10 in ONE atomic transaction (#191, the
        restore-registration receiver binding): add the nullable
        ``workspace_checkpoints.receiver`` and ``registered_by`` columns, then
        stamp ``user_version=10``. Caller holds lock. Guards and stamps the
        ``_V10_USER_VERSION`` literal — v11 (the ``effect_records`` table) made
        this a chained step, so stamping the constant would re-arm the re-stamp
        trap (seventh arming).

        Column-only and additive. Every existing manifest lands with both NULL:
        no receiver (any controller may register, the pre-#191 rule) and no
        registration claim (the first registration after the upgrade claims
        it). ALTER TABLE has no IF NOT EXISTS, so a ``_has_column`` probe per
        column is the half-migrated-db guard (the ``_migrate_v5_to_v6``
        idiom). Same atomicity discipline as every other step: ONE ``BEGIN
        IMMEDIATE`` wrapping both ALTERs + the stamp, ``except BaseException``
        ROLLBACK.

        FORWARD-ONLY: an earlier build opening a v10 store raises on the
        unrecognized ``user_version``; there is no down step.

        NODE-LEDGER COORDINATION: the sibling Node coordinator's ledger stops
        below v8 and has no checkpoint tables; its guard refuses a
        Python-lineage store on the ``schema_runtime='python'`` stamp before it
        interprets the integer, so this Python-only bump needs no coordinated
        guard edit. This side adds probe 8 to ``_reject_foreign_ledger_db``.

        Concurrent-loser path: both processes can read ``user_version == 9``
        pre-lock and both land here; they serialize on ``BEGIN IMMEDIATE``,
        and the loser re-reads the version inside its txn and no-ops.
        """
        c = self._conn
        c.execute("BEGIN IMMEDIATE")
        try:
            if c.execute("PRAGMA user_version").fetchone()[0] >= _V10_USER_VERSION:
                # A racing winner already advanced to v10 — nothing to do.
                c.execute("COMMIT")
                self._rehydrate_meta(instance_id)
                return
            self._mark_migrated_from(9)
            if not self._has_column("workspace_checkpoints", "receiver"):
                c.execute("ALTER TABLE workspace_checkpoints ADD COLUMN receiver TEXT")
            if not self._has_column("workspace_checkpoints", "registered_by"):
                c.execute(
                    "ALTER TABLE workspace_checkpoints ADD COLUMN registered_by TEXT"
                )
            c.execute(f"PRAGMA user_version = {_V10_USER_VERSION}")
            c.execute("COMMIT")
        except BaseException:
            try:
                c.execute("ROLLBACK")
            except Exception:
                pass
            raise
        # Load meta from the now-migrated db (write-free).
        self._rehydrate_meta(instance_id)

    def _migrate_v10_to_v11(self, instance_id: str | None) -> None:
        """Migrate a v10 db to v11 in ONE atomic transaction (the effect-outcome
        record): create the ``effect_records`` table, then stamp
        ``user_version=11``. Caller holds lock. Guards and stamps the
        ``_V11_USER_VERSION`` literal — v12 (the lease columns) made this a
        chained step, so stamping the constant would re-arm the re-stamp trap
        (eighth arming).

        Table-only and additive: no existing table, column or index is touched,
        and the DDL is the frozen ``_EFFECT_RECORDS_V11_DDL``: the lease columns
        arrive at the next step, last, where the fresh table has them too, so a
        migrated store and a fresh one carry the same table (key, columns, and
        no foreign key). ``CREATE TABLE IF NOT EXISTS`` is the
        half-migrated-db guard (a crash after the CREATE but before the stamp
        rolls both back under the one transaction; a re-migrate re-creates).
        Same atomicity discipline as every other step: ONE ``BEGIN IMMEDIATE``
        wrapping CREATE + stamp, individual ``execute()`` calls, ``except
        BaseException`` ROLLBACK.

        FORWARD-ONLY: an earlier build opening a v11 store raises on the
        unrecognized ``user_version``; there is no down step.

        NODE-LEDGER COORDINATION: as for v8 to v10, the sibling Node
        coordinator's ledger stops below v8 and refuses a Python-lineage store
        on its ``schema_runtime`` stamp before it reads the integer, so this
        Python-only bump needs no coordinated guard edit. This side adds probe 9
        to ``_reject_foreign_ledger_db`` (v11 stamped WITHOUT the table).

        Concurrent-loser path: both processes can read ``user_version == 10``
        pre-lock and both land here; they serialize on ``BEGIN IMMEDIATE``,
        and the loser re-reads the version inside its txn and no-ops.
        """
        c = self._conn
        c.execute("BEGIN IMMEDIATE")
        try:
            if c.execute("PRAGMA user_version").fetchone()[0] >= _V11_USER_VERSION:
                # A racing winner already advanced to v11 — nothing to do.
                c.execute("COMMIT")
                self._rehydrate_meta(instance_id)
                return
            self._mark_migrated_from(10)
            c.execute(_EFFECT_RECORDS_V11_DDL)
            c.execute(f"PRAGMA user_version = {_V11_USER_VERSION}")
            c.execute("COMMIT")
        except BaseException:
            try:
                c.execute("ROLLBACK")
            except Exception:
                pass
            raise
        # Load meta from the now-migrated db (write-free).
        self._rehydrate_meta(instance_id)

    def _migrate_v11_to_v12(self, instance_id: str | None) -> None:
        """Migrate a v11 db to v12 in ONE atomic transaction (leased effect
        keys): add the four nullable lease columns to ``effect_records``, then
        stamp ``user_version=12``. Caller holds lock. The FINAL step of the
        chain, so it stamps ``SCHEMA_USER_VERSION``.

        Column-only and additive. Every record that is already there lands with
        all four NULL: begun without a lease, which is what it was. ALTER TABLE
        has no IF NOT EXISTS, so a ``_has_column`` probe per column is the
        half-migrated-db guard (the ``_migrate_v9_to_v10`` idiom). Same atomicity
        discipline as every other step: ONE ``BEGIN IMMEDIATE`` wrapping the
        ALTERs + the stamp, ``except BaseException`` ROLLBACK.

        FORWARD-ONLY: an earlier build opening a v12 store raises on the
        unrecognized ``user_version``; there is no down step.

        NODE-LEDGER COORDINATION: as for v8 to v11, the sibling Node
        coordinator's ledger stops below v8 and refuses a Python-lineage store
        on its ``schema_runtime`` stamp before it reads the integer, so this
        Python-only bump needs no coordinated guard edit. This side adds probe
        10 to ``_reject_foreign_ledger_db`` (v12 stamped WITHOUT the columns).

        Concurrent-loser path: both processes can read ``user_version == 11``
        pre-lock and both land here; they serialize on ``BEGIN IMMEDIATE``,
        and the loser re-reads the version inside its txn and no-ops.
        """
        c = self._conn
        c.execute("BEGIN IMMEDIATE")
        try:
            if c.execute("PRAGMA user_version").fetchone()[0] >= SCHEMA_USER_VERSION:
                # A racing winner already advanced to v12 — nothing to do.
                c.execute("COMMIT")
                self._rehydrate_meta(instance_id)
                return
            self._mark_migrated_from(11)
            if not self._has_column("effect_records", "lease_attempt_sha256"):
                c.execute("ALTER TABLE effect_records ADD COLUMN lease_attempt_sha256 TEXT")
            if not self._has_column("effect_records", "lease_holder"):
                c.execute("ALTER TABLE effect_records ADD COLUMN lease_holder TEXT")
            if not self._has_column("effect_records", "lease_takeovers"):
                c.execute("ALTER TABLE effect_records ADD COLUMN lease_takeovers INTEGER")
            if not self._has_column("effect_records", "lease_seconds"):
                c.execute("ALTER TABLE effect_records ADD COLUMN lease_seconds REAL")
            c.execute(f"PRAGMA user_version = {SCHEMA_USER_VERSION}")
            c.execute("COMMIT")
        except BaseException:
            try:
                c.execute("ROLLBACK")
            except Exception:
                pass
            raise
        # Load meta from the now-migrated db (write-free).
        self._rehydrate_meta(instance_id)

    def _tighten_existing_db_mode_and_warn(self) -> None:
        """Re-apply 0600 to a pre-existing db whose mode an operator may have
        broadened, emitting a one-time stderr warning that the content-storage
        posture changed at v1->v2. Mirrors audit_log's mode-drift warning."""
        try:
            actual = stat.S_IMODE(self._db_path.stat().st_mode)
        except OSError:
            return
        if actual != _DB_FILE_MODE:
            logger.warning(
                "state.db at %s had mode %o (expected %o). The v1->v2 migration "
                "tightened it to %o: as of schema v2 this store persists durable "
                "retained artifact content, so it is now as sensitive as the "
                "content itself. Copies of state.db do NOT inherit 0600 and carry "
                "the same content — treat them accordingly.",
                self._db_path, actual, _DB_FILE_MODE, _DB_FILE_MODE,
            )
            self._chmod_if_exists(self._db_path)
        self._chmod_if_exists(self._wal_path())
        self._chmod_if_exists(self._shm_path())

    def _open_read_only(self, instance_id: str | None) -> None:
        """Open the store read-only: never creates the store, migrates, ALTERs,
        or changes ``state.db`` or its WAL.

        Used by the replay resolver (Unit 6) and SB-17 later. The
        ``file:...?mode=ro`` URI requires ``uri=True`` to be passed EXPLICITLY —
        without it sqlite3 treats the whole string as a literal filename and can
        silently fall back to read-write (and create the file). The path rides in
        that URI percent-encoded, so SQLite opens exactly the named file (#418).
        A missing path is a typed :class:`MissingDatabaseError` (a read-write
        open would create it; read-only must not materialize a fresh empty
        store), and so is one deleted between that check and the connect; any
        other failure of the connect is typed like a failed read on it. A v1
        (un-migrated) db is a typed :class:`SchemaVersionError` with NO
        migration attempted. A crashed writer's WAL is read in place: its
        committed transactions are visible, the unfinished one is not. SQLite
        creates ``-wal`` and ``-shm`` when they are missing and rewrites
        ``-shm`` (#419); where it cannot, the open raises
        :class:`StoreNeedsRecoveryError` naming the step that works.
        """
        self._check_read_only_store_path()
        # mode=ro + uri=True (explicit) — see docstring on the silent-rw hazard.
        try:
            self._conn = sqlite3.connect(
                _read_only_uri(self._db_path),
                uri=True,
                check_same_thread=False,
                isolation_level=None,
            )
        except sqlite3.OperationalError as exc:
            self._check_read_only_store_path(cause=exc)
            raise self._classify_readonly_operational_error(exc) from exc
        # Everything past the connect is validation that can raise a TYPED
        # error; without the close-on-raise the construction failure would leak
        # the open handle (the caller never gets a registry to .close()). The
        # BaseException breadth mirrors the transaction-rollback idiom: a
        # Ctrl-C mid-open must not orphan the connection either.
        try:
            # foreign_keys is a no-op for a read-only conn (no writes); set for
            # parity. Do NOT touch journal_mode (that is a write) — opening ro
            # against a WAL db is fine for reads. busy_timeout helps a reader
            # wait out a concurrent writer's lock.
            self._conn.execute("PRAGMA busy_timeout=1500")
            try:
                current = self._conn.execute("PRAGMA user_version").fetchone()[0]
                # Cross-runtime fail-closed guard (same classification as the
                # writer path): the probes are plain reads, so a locked or
                # unreadable store surfaces the SAME typed signal as the version
                # read.
                self._reject_foreign_ledger_db(current)
            except sqlite3.OperationalError as exc:
                raise self._classify_readonly_operational_error(exc) from exc
            if current > SCHEMA_USER_VERSION:
                # No Node marker matched above, so this is the future-Python
                # posture — but a sibling-runtime ledger is also a possible
                # writer, and the embedder cannot migrate DOWN, so the v1
                # remedy below would be wrong advice here.
                raise SchemaVersionError(
                    f"read-only open: database at {self._db_path} is schema "
                    f"v{current}, this build serves v{SCHEMA_USER_VERSION}. Either "
                    f"a newer Python coordinator or a sibling-runtime coordinator "
                    f"whose ledger this build does not recognize may have written "
                    f"it. Read-only mode performs NO migration — use a build that "
                    f"understands schema v{current}, then retry.",
                    reason=SCHEMA_NEWER_REASON,
                    found_version=current,
                )
            if current < 0:
                raise _unrecognized_schema_error(
                    f"read-only open: database at {self._db_path} is schema "
                    f"v{current}, this build serves v{SCHEMA_USER_VERSION}.",
                    current,
                )
            if current != SCHEMA_USER_VERSION:
                # Below the current schema, 0 included: read-only never creates
                # the schema a writer open would.
                raise SchemaVersionError(
                    f"read-only open: database at {self._db_path} is schema "
                    f"v{current}, this build serves v{SCHEMA_USER_VERSION}. Read-only "
                    f"mode performs NO migration — re-open the store once with the "
                    f"embedder (read-write) to migrate it, then retry.",
                    reason=SCHEMA_OLDER_REASON,
                    found_version=current,
                )
            try:
                self._rehydrate_meta(instance_id)
                # Policy is immutable per handle (see retention_meta) — cache once.
                self._retention_meta_cache = self._load_retention_meta()
            except sqlite3.OperationalError as exc:
                raise self._classify_readonly_operational_error(exc) from exc
        except BaseException:
            self._conn.close()
            raise

    def _check_read_only_store_path(self, *, cause: BaseException | None = None) -> None:
        """Raise unless a file the open could read stands at the store path,
        and refuse an empty store file with a write-ahead log beside it.

        ``os.stat``, not ``Path.exists()``, which raises ``PermissionError`` for
        a path under a directory this user cannot search, and ``OSError`` for a
        name too long for the file system (#437). A NUL stops here too
        (``ValueError``): encoded as ``%00`` it would cut the path short in
        SQLite and open the store before it. ``cause`` is the failed connect
        this check explains, when there is one.
        """
        try:
            found = os.stat(self._db_path)
        except ValueError as exc:
            raise self._missing_read_only_store_error() from (cause or exc)
        except OSError as exc:
            if exc.errno in _PATH_NOT_THERE_ERRNOS:
                raise self._missing_read_only_store_error() from (cause or exc)
            raise StoreNeedsRecoveryError(
                f"read-only open: this user cannot reach the store at "
                f"{self._db_path} ({exc.strerror}). {_unreachable_store_step(exc)}",
                reason=STORE_SIGNAL_UNREADABLE,
            ) from exc
        if stat.S_ISDIR(found.st_mode):
            raise StoreNeedsRecoveryError(
                f"read-only open: {self._db_path} is a directory, not a store "
                f"file; point the open at the state.db file inside it.",
                reason=STORE_SIGNAL_UNREADABLE,
            ) from cause
        # SQLite discards the WAL of an empty database file on its first read,
        # even read-only, and that log may hold every committed version.
        if found.st_size == 0 and os.path.lexists(self._sidecar_sqlite_opens("-wal")):
            raise StoreNeedsRecoveryError(
                f"read-only open: {self._db_path} is empty, and the write-ahead "
                f"log beside it holds the store's committed data, which a SQLite "
                f"open of the empty file would discard; nothing was opened. Copy "
                f"state.db and state.db-wal, keeping mode 0600, before anything "
                f"opens them, and restore the store from a backup.",
                reason=STORE_SIGNAL_UNREADABLE,
            ) from cause

    def _missing_read_only_store_error(self) -> MissingDatabaseError:
        return MissingDatabaseError(
            f"read-only open: no database at {self._db_path}. A read-only "
            f"registry never creates the file (that would materialize a fresh "
            f"empty store); point it at an existing coordinator state.db."
        )

    def _classify_readonly_operational_error(
        self, exc: sqlite3.OperationalError
    ) -> ReadOnlyRegistryError:
        """Map an OperationalError on a read-only connection to a typed error.

        Classification routes through the single
        :func:`classify_sqlite_operational_signal` seam; the signal rides on
        ``StoreNeedsRecoveryError.reason`` so consumers (the replay resolver)
        branch on the attribute, never re-parse the message. All three signals
        stay ONE exception type — "cannot read the store as it is" from the
        registry's perspective; the message names SQLite's code and the step
        that works for it.
        """
        signal = classify_sqlite_operational_signal(exc)
        code = getattr(exc, "sqlite_errorcode", None)
        code_name = getattr(exc, "sqlite_errorname", None) or "no SQLite code"
        return StoreNeedsRecoveryError(
            f"read-only open of the store at {self._db_path} failed "
            f"({code_name}: {exc}). {self._read_only_step(signal, code)}",
            reason=signal,
        )

    def _read_only_step(self, signal: str, code: int | None) -> str:
        """The step that works for this refusal (the ``_*_STEP`` texts)."""
        if signal == STORE_SIGNAL_BUSY:
            return _BUSY_STEP
        if signal == STORE_SIGNAL_WAL_RECOVERY:
            return _WAL_INDEX_STEP
        if code in _STEP_BY_SQLITE_CODE:
            return _STEP_BY_SQLITE_CODE[code]
        if code is not None and (code & 0xFF) == sqlite3.SQLITE_CANTOPEN:
            return self._cantopen_step()
        return _GENERIC_STEP

    def _cantopen_step(self) -> str:
        """SQLITE_CANTOPEN names no file: tell a store file this user cannot
        read apart from a ``-shm`` SQLite must create and cannot. ``os.path``
        checks, which answer False rather than raise: choosing a message must
        not replace the refusal (a ``-wal`` name past the file system's limit)."""
        if not os.access(self._db_path, os.R_OK):
            return _UNREADABLE_FILE_STEP
        wal, shm = self._sidecar_sqlite_opens("-wal"), self._sidecar_sqlite_opens("-shm")
        if os.path.exists(wal) and not os.path.exists(shm):
            return _MISSING_SHM_STEP
        return _GENERIC_STEP

    def _sidecar_sqlite_opens(self, suffix: str) -> str:
        """The sidecar SQLite uses for this store: beside the symlink's target,
        not beside the link, since SQLite resolves the path it opens."""
        return os.path.realpath(self._db_path) + suffix

    def _persist_retention_policy(self) -> None:
        """Persist the constructor retention policy to registry_meta (writer open).

        Stores ``retention_enabled`` (the explicit marker — set even in unbounded
        mode) plus the two axes (NULL when an axis is disabled or unbounded). A
        read-only resolver derives ``retention_off`` from the absence/0 of the
        marker and the T-expiry axis from the persisted ``max_age_seconds`` — so
        retention semantics are STORE-derived, not process-local. No open-time GC
        pass (dropped per plan): each writer's inline GC trusts its CONSTRUCTOR
        policy; the v1 one-writer-per-store assumption means the last writer
        open's persisted policy is what readers see.

        Write-free steady-state: the three keys are READ first and the UPSERT is
        skipped when the persisted values already match — a same-policy reopen
        issues no write at all (the property the write-free v2 open path
        documents, and what keeps a reopen from dirtying the WAL).
        """
        if self._read_only:
            return
        policy = self._retention_policy
        desired: dict[str, str | None] = {
            _META_RETENTION_ENABLED: "1" if self._retain_versions else "0",
            _META_RETENTION_MAX_VERSIONS: (
                str(policy.max_versions)
                if policy is not None and policy.max_versions is not None
                else None
            ),
            _META_RETENTION_MAX_AGE_SECONDS: (
                str(policy.max_age_seconds)
                if policy is not None and policy.max_age_seconds is not None
                else None
            ),
        }
        with self._lock:
            persisted = dict(
                self._conn.execute(
                    "SELECT key, value FROM registry_meta WHERE key IN (?, ?, ?)",
                    tuple(desired),
                ).fetchall()
            )
            # All three keys present AND equal (incl. NULL axes) ⇒ no write.
            # len() distinguishes an absent key from a present-NULL value.
            if len(persisted) == len(desired) and all(
                persisted[key] == value for key, value in desired.items()
            ):
                return
            # About to OVERWRITE a different persisted policy — warn first
            # (the operator-visible half of the single-writer-embedder
            # assumption; see _warn_on_policy_mismatch for the scope rules).
            self._warn_on_policy_mismatch(persisted, desired)
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                for key, value in desired.items():
                    self._conn.execute(
                        """
                        INSERT INTO registry_meta (key, value) VALUES (?, ?)
                        ON CONFLICT(key) DO UPDATE SET value = excluded.value
                        """,
                        (key, value),
                    )
                self._conn.execute("COMMIT")
            except BaseException:
                # Guarded ROLLBACK (the schema-init idiom): a COMMIT that failed
                # mid-promote may have already auto-rolled-back, in which case
                # the explicit ROLLBACK raises "no transaction is active" and
                # would mask the original error.
                try:
                    self._conn.execute("ROLLBACK")
                except (sqlite3.Error, OSError):
                    pass
                raise

    def _warn_on_policy_mismatch(
        self, persisted: dict[str, str | None], desired: dict[str, str | None]
    ) -> None:
        """Emit ONE RuntimeWarning when this writer's constructor retention
        policy is about to overwrite a DIFFERENT previously persisted one.

        WHY: the durable store's contract is one writer-embedder per store
        (see :meth:`retention_meta`); each writer's inline GC trusts its
        CONSTRUCTOR policy, so two embedders alternating with different
        policies flip-flop the persisted policy AND the GC behaviour readers
        derive from it — silently, unless surfaced here BEFORE the overwrite.

        Scope: both sides retention-ENABLED with differing K/T axes. A first
        persist (no keys yet) is setup, not a conflict; a matching reopen was
        already short-circuited by the caller; the enable/disable toggles stay
        silent (deliberate acts with their own documented semantics — see
        ``test_disable_retention_preserves_existing_rows``); read-only mode
        never reaches the caller at all.
        """
        if not self._retain_versions:
            return
        if persisted.get(_META_RETENTION_ENABLED) != "1":
            return  # nothing previously persisted with retention enabled
        # .get() folds absent-key and present-NULL to None — both mean "axis
        # unbounded/disabled", which is exactly the comparison we want here.
        p_k = persisted.get(_META_RETENTION_MAX_VERSIONS)
        p_t = persisted.get(_META_RETENTION_MAX_AGE_SECONDS)
        c_k = desired[_META_RETENTION_MAX_VERSIONS]
        c_t = desired[_META_RETENTION_MAX_AGE_SECONDS]
        if (p_k, p_t) == (c_k, c_t):
            return
        # stacklevel=4: warn() -> this helper -> _persist_retention_policy ->
        # __init__ -> the embedder's constructor call site (the actionable
        # frame: that is where the divergent policy is passed).
        warnings.warn(
            f"retention policy mismatch at {self._db_path}: the store persists "
            f"max_versions={p_k} / max_age_seconds={p_t}, but this writer was "
            f"constructed with max_versions={c_k} / max_age_seconds={c_t}; "
            f"overwriting with the constructor policy. The durable store "
            f"assumes a SINGLE writer-embedder per store — alternating "
            f"embedders with different policies flip-flop the persisted "
            f"policy and its GC behaviour.",
            RuntimeWarning,
            stacklevel=4,
        )

    def _load_retention_meta(self) -> tuple[bool, RetentionPolicy | None]:
        """Read ``(retention_enabled, persisted_policy_or_None)`` from
        registry_meta — the construction-time loader behind the
        :meth:`retention_meta` cache. One SELECT under the lock."""
        with self._lock:
            rows = dict(
                self._conn.execute(
                    "SELECT key, value FROM registry_meta WHERE key IN (?, ?, ?)",
                    (
                        _META_RETENTION_ENABLED,
                        _META_RETENTION_MAX_VERSIONS,
                        _META_RETENTION_MAX_AGE_SECONDS,
                    ),
                ).fetchall()
            )
        enabled = rows.get(_META_RETENTION_ENABLED) == "1"
        if not enabled:
            return False, None
        max_v = rows.get(_META_RETENTION_MAX_VERSIONS)
        max_a = rows.get(_META_RETENTION_MAX_AGE_SECONDS)
        if max_v is None and max_a is None:
            return True, None  # unbounded (NULL axes)
        return True, RetentionPolicy(
            max_versions=int(max_v) if max_v is not None else None,
            max_age_seconds=float(max_a) if max_a is not None else None,
        )

    def retention_meta(self) -> tuple[bool, RetentionPolicy | None]:
        """Return ``(retention_enabled, persisted_policy_or_None)``. Used by
        Unit 4's ``read_at_version`` (store-derived ``retention_off`` +
        T-expiry) on both the writer and the read-only resolver.
        ``retention_enabled=False`` ⇒ retention was never turned on for this
        store; ``True`` with a ``None`` policy ⇒ unbounded (NULL axes).

        Served from a construction-time cache, not a per-call SELECT: the
        policy is immutable per handle (a writer persists its constructor
        policy exactly once at open; nothing rewrites the keys while the handle
        lives), readers are short-lived, and the documented single-writer
        assumption means a peer writer changing the persisted policy mid-handle
        is outside the contract — so caching at construction is correct and
        keeps ``read_at_version`` loops off the DB for this lookup."""
        return self._retention_meta_cache

    def _guard_writable(self) -> None:
        """Raise if a mutator was called on a read-only registry."""
        if self._read_only:
            raise ReadOnlyMutationError(
                f"this SqliteArtifactRegistry was opened read-only "
                f"(mode=ro) against {self._db_path}; mutating methods are "
                f"rejected. Open it read-write (the embedder) to mutate."
            )

    @contextmanager
    def _durable_txn(self) -> Iterator[None]:
        """One ``BEGIN IMMEDIATE`` whose ``COMMIT`` is synced at
        ``synchronous=FULL`` (on macOS under ``fullfsync`` too), for a write
        whose caller acts on the answer: at the store's NORMAL, a commit
        acknowledged just before a power loss can be lost.

        SQLite refuses to change the level inside a transaction, and the level
        belongs to the one connection every handler thread shares. So, under
        the registry lock, the current settings are read, the durable ones set,
        and only then the transaction begun; the settings read first come back
        once it has committed or rolled back. They are left alone when a
        failed ``ROLLBACK`` leaves the transaction open: the restore would fail
        there and hide the error that got it there.

        Refuses with ``RuntimeError`` before issuing any statement when a
        transaction is already open on the connection: joined, it could not
        raise the level, and its ``ROLLBACK`` would discard the open
        transaction's work. A raise rather than an ``assert``, which ``-O``
        strips."""
        with self._lock:
            if self._conn.in_transaction:
                raise RuntimeError(
                    "a durable transaction cannot start while another is already "
                    "open on this connection"
                )
            restore = [_SYNCHRONOUS_PRAGMAS[self._conn.execute("PRAGMA synchronous").fetchone()[0]]]
            if _FULL_SYNC_BARRIER:
                restore.append(
                    _FULLFSYNC_PRAGMAS[self._conn.execute("PRAGMA fullfsync").fetchone()[0]]
                )
            try:
                self._conn.execute("PRAGMA synchronous=FULL")
                if _FULL_SYNC_BARRIER:
                    self._conn.execute("PRAGMA fullfsync=ON")
                self._conn.execute("BEGIN IMMEDIATE")
                try:
                    yield
                    self._conn.execute("COMMIT")
                except BaseException:
                    self._conn.execute("ROLLBACK")
                    raise
            finally:
                if self._conn.in_transaction:
                    # Neither committed nor rolled back: what this connection
                    # reads may never be stored, so no lease can be answered
                    # from it until the store is reopened.
                    self._effect_leases.stop()
                    logger.error(
                        "the store at %s is still in a transaction it could not end; "
                        "effect leases are not confirmed until the coordinator restarts",
                        self._db_path,
                    )
                else:
                    for statement in restore:
                        self._conn.execute(statement)

    def _capture_version_sql(
        self, artifact_id: UUID, version: int, content: bytes | str
    ) -> None:
        """Snapshot ``content`` under ``version`` + run inline K/T GC, INSIDE the
        caller's already-open ``BEGIN IMMEDIATE`` (crash-atomic with the commit /
        version-bump it captures — a rollback leaves neither phantom history nor
        a version move). Caller holds the lock and an open transaction; this adds
        NO new lock acquisition (busy_timeout derivation untouched).

        Mirrors the in-memory ``ArtifactRegistry._capture_version``: store body +
        wall-clock ``captured_at``, then (only when a bounded policy is set) drop
        the versions :func:`collectible_versions` marks — the current version is
        always exempt; unbounded mode (policy=None) skips GC entirely, preserving
        today's semantics. Decisions route through the persisted authoritative
        rows (this txn), never an in-memory mirror.

        ``content`` is stored against the affinity-NONE ``content`` column so a
        ``str`` round-trips TEXT and ``bytes`` round-trips BLOB by value. The
        single ``time.time()`` read is both the stamp and the GC reference.
        """
        c = self._conn
        captured_at = time.time()
        # REPLACE (not INSERT): re-capturing the same version (e.g. a retried
        # commit at the same version on the in-memory parity path) overwrites
        # rather than raising on the (artifact_id, version) PK.
        c.execute(
            "INSERT OR REPLACE INTO artifact_versions "
            "(artifact_id, version, content, captured_at) VALUES (?, ?, ?, ?)",
            (artifact_id.hex, version, content, captured_at),
        )
        if self._retention_policy is None:
            return  # unbounded mode (retain_versions=True, no policy): no GC.
        # Read the authoritative retained set for this artifact (this txn) and
        # compute the drop set with the SAME pure seam the in-memory path uses.
        rows = c.execute(
            "SELECT version, captured_at FROM artifact_versions WHERE artifact_id = ?",
            (artifact_id.hex,),
        ).fetchall()
        timestamps = {int(v): float(ts) for v, ts in rows}
        # Exemptions seam (Unit 2 — the first GC producer to populate it): every
        # version pinned by a LIVE snapshot session for this artifact is held
        # back from collection (R4). Read from session_pins in THIS same txn so
        # the exemption set is consistent with the capture (a concurrent
        # capture_version_vector / release_session serializes on the same
        # connection lock + BEGIN IMMEDIATE).
        for dropped in collectible_versions(
            timestamps,
            current_version=version,
            policy=self._retention_policy,
            now=captured_at,
            exemptions=self._live_pins_for_artifact_sql(artifact_id),
        ):
            c.execute(
                "DELETE FROM artifact_versions WHERE artifact_id = ? AND version = ?",
                (artifact_id.hex, dropped),
            )

    def _live_pins_for_artifact_sql(self, artifact_id: UUID) -> set[int]:
        """Return the versions pinned by LIVE snapshot sessions for ``artifact_id``
        (the GC exemption set, Unit 2 / R4) from the persisted ``session_pins``
        table. Mirrors the in-memory ``_live_pins_for_artifact`` and
        ``Snapshot.tla``'s ``PinnedVersions(art)``.

        MUST be called inside the caller's already-open ``BEGIN IMMEDIATE`` (it
        issues a bare ``SELECT`` on ``self._conn`` with no transaction of its
        own), so the exemption read is consistent with the capture/GC it feeds —
        a peer ``capture_version_vector`` / ``release_session`` serializes on the
        same connection lock and cannot half-apply between this read and the
        GC delete."""
        rows = self._conn.execute(
            "SELECT version FROM session_pins WHERE artifact_id = ?",
            (artifact_id.hex,),
        ).fetchall()
        return {int(r[0]) for r in rows}

    @property
    def coordinator_epoch(self) -> str:
        """The store's coordinator epoch (persisted in registry_meta).

        Read from ``registry_meta.coordinator_epoch`` at open (writer OR
        read-only), so a resolver opening the durable store read-only sees the
        same epoch the writer minted. Unit 4's ``read_at_version`` stamps this on
        every response/rejection and compares an optional ``expected_epoch``
        against it. Survives restart (unlike the in-memory registry's
        per-construction epoch). Epoch reset = delete-and-recreate the db, which
        also drops ``artifact_versions``."""
        return self._coordinator_epoch

    @property
    def instance_id(self) -> str:
        """The store's persisted instance identity (``registry_meta.instance_id``).

        Public read-only accessor mirroring :attr:`ArtifactRegistry.instance_id`
        so identity consumers (the replay resolver's ``--instance-id``
        cross-check, trace-manifest comparisons) never reach into the private
        field. Seeded at first create, stable across reopens."""
        return self._instance_id

    @property
    def holds_writer_lock(self) -> bool:
        """Whether this handle holds the store's single-writer lock: False for
        a read-only open, after close, and for a read-write open that
        proceeded unlocked where ``flock`` does not exist."""
        with self._lock:
            return self._writer_lock is not None and self._writer_lock.fd is not None

    def get_owner_generation(self, artifact_id: UUID) -> int:
        """Return the artifact's ownership epoch (read-generation fence)."""
        with self._lock:
            row = self._conn.execute(
                "SELECT owner_generation FROM artifacts WHERE id = ?", (artifact_id.hex,)
            ).fetchone()
            if row is None:
                raise KeyError(f"artifact {artifact_id} not in registry")
            return row[0]

    def get_artifact_and_generation(
        self, artifact_id: UUID
    ) -> Optional[tuple[Artifact, int]]:
        """Return ``(artifact, owner_generation)`` from ONE row read under the
        registry lock, or None when absent. Both live on the same ``artifacts``
        row, so a single SELECT cannot observe a torn pair even against a
        concurrent sweep reclamation's ``BEGIN IMMEDIATE`` bump."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT name, version, content_hash, size_tokens, owner_generation
                FROM artifacts WHERE id = ?
                """,
                (artifact_id.hex,),
            ).fetchone()
        if row is None:
            return None
        artifact = Artifact(
            id=artifact_id,
            name=row[0],
            version=row[1],
            content_hash=row[2] or None,
            size_tokens=row[3],
        )
        return artifact, row[4]

    def get_read_generation(self, artifact_id: UUID, agent_id: UUID) -> int | None:
        """Return the generation an agent captured at its last claim, or None if
        it never established a fence claim (a plain OCC writer that version-CAS,
        not the fence, arbitrates)."""
        with self._lock:
            row = self._conn.execute(
                "SELECT read_generation FROM agent_states "
                "WHERE artifact_id = ? AND agent_id = ?",
                (artifact_id.hex, agent_id.hex),
            ).fetchone()
            return row[0] if row is not None else None

    def last_observed_version_for(self, artifact_id: UUID, agent_id: UUID) -> int | None:
        """Return the artifact version whose bytes this agent last observed
        (SB-10 R6/R7: recorded atomically with every non-INVALID grant/commit
        upsert), or None when the pair was never observed — absence is NULL,
        never a 0-sentinel, and a transition to INVALID preserved the prior
        recorded value. The post-compaction staleness comparand."""
        with self._lock:
            row = self._conn.execute(
                "SELECT last_observed_version FROM agent_states "
                "WHERE artifact_id = ? AND agent_id = ?",
                (artifact_id.hex, agent_id.hex),
            ).fetchone()
            return row[0] if row is not None else None

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    def close(self) -> None:
        """Close the underlying SQLite connection, then free the single-writer
        lock. Idempotent.

        A writable store first empties its write-ahead log, so another name
        (a hard link) for the log keeps no rows once SQLite removes it. Effect
        leases stop before the lock is freed: from then on another process may
        own the store and hand a key to another holder."""
        with self._lock:
            self._closed = True
            self._effect_leases.stop()
            self._empty_write_ahead_log()
            try:
                self._conn.close()
            except sqlite3.ProgrammingError:
                pass
            self._release_writer_lock()

    def _empty_write_ahead_log(self) -> None:
        """Best effort: a store another connection is reading keeps its log,
        once SQLite has waited out the store's busy timeout for that reader,
        and a closed one has nothing to empty."""
        if self._read_only:
            return
        try:
            self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        except sqlite3.Error as exc:
            logger.debug("write-ahead log not emptied at close: %s", exc)

    def __enter__(self) -> "SqliteArtifactRegistry":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()

    # ------------------------------------------------------------------
    # ArtifactRegistry surface — artifact CRUD
    # ------------------------------------------------------------------

    def register_artifact(self, artifact: Artifact, content: str) -> None:
        """Insert artifact record. ``content_hash`` (KTD-13) is always stored;
        the ``content`` BODY is stored in ``artifact_versions`` ONLY when
        retention is active (``retain_versions=True``) — otherwise discarded.

        Threat-model note: with retention on, ``register_artifact`` puts the v1
        body of a merely-OBSERVED artifact on disk (per plan R2 + docs/security).

        With the fold index built, the new row is listed under the key of its
        name once the insert commits."""
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO artifacts (id, name, version, content_hash, size_tokens, last_writer_id, updated_at)
                    VALUES (?, ?, ?, ?, ?, NULL, ?)
                    """,
                    (
                        artifact.id.hex,
                        artifact.name,
                        artifact.version,
                        artifact.content_hash or "",
                        artifact.size_tokens,
                        time.time(),
                    ),
                )
                # Durable capture INSIDE this txn (crash-atomic with the insert).
                if self._retain_versions:
                    self._capture_version_sql(artifact.id, artifact.version, content)
                self._conn.execute("COMMIT")
            except BaseException:
                # P2 ce-review fix #14 (kieran-python): BaseException catches
                # KeyboardInterrupt/SystemExit mid-transaction so ROLLBACK fires
                # before propagation — otherwise the connection is left with an
                # uncommitted transaction that the next BEGIN IMMEDIATE sees.
                self._conn.execute("ROLLBACK")
                raise
            self._index_add(artifact.id.hex, artifact.name)

    def has_artifact(self, artifact_id: UUID) -> bool:
        """Return whether an artifact exists in registry."""
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM artifacts WHERE id = ?", (artifact_id.hex,)
            ).fetchone()
        return row is not None

    def artifact_ids(self) -> list[UUID]:
        """Return all known artifact ids."""
        with self._lock:
            rows = self._conn.execute("SELECT id FROM artifacts").fetchall()
        return [UUID(hex=r[0]) for r in rows]

    def basis_rows(
        self, registrations: Iterable[str | UUID], names: Iterable[str]
    ) -> list[BasisRow]:
        """See :meth:`RegistryBase.basis_rows`: one ``SELECT`` under the lock,
        no transaction, matching a registration against the row id it names
        (:func:`row_registration`) and a name exactly. Serves a read-only
        handle too."""
        row_ids = {UUID(canonical_registration(r)).hex for r in registrations}
        wanted_names = set(names)
        require_basis_bindable(len(row_ids) + len(wanted_names))
        with self._lock:
            rows = self._select_basis_rows(sorted(row_ids), sorted(wanted_names))
        return [
            BasisRow(
                artifact_id=UUID(hex=row_id),
                name=name,
                version=version,
                registration=row_registration(UUID(hex=row_id)),
                content_hash=content_hash or None,
            )
            for row_id, name, version, content_hash in rows
        ]

    def get_artifact(self, artifact_id: UUID) -> Optional[Artifact]:
        """Return artifact metadata if present."""
        row = self._fetch_artifact_row(artifact_id)
        return row.artifact if row else None

    def get_content(self, artifact_id: UUID) -> Optional[bytes]:
        """KTD-13 contract divergence: returns ``b""`` for known artifacts
        and ``None`` for unknown. SqliteArtifactRegistry does not persist
        content. The plugin hot path never calls fetch(), so this signature
        is preserved only for duck-typing safety."""
        return b"" if self.has_artifact(artifact_id) else None

    def set_artifact_and_content(
        self,
        artifact_id: UUID,
        artifact: Artifact,
        content: str,
        *,
        last_writer: Optional[UUID] = None,
        fence_agent_id: Optional[UUID] = None,
    ) -> None:
        """Replace artifact metadata for an existing record. ``content`` is
        ignored per KTD-13 — content_hash on the artifact is the source of
        truth for staleness comparison.

        Read-generation fence (pessimistic ``commit()`` path): when
        ``fence_agent_id`` is given, reject -- atomically with the version
        persist in this BEGIN IMMEDIATE -- if that committer's captured
        read_generation was superseded by a sweep reclamation. A ``None``
        fence_agent_id (source-churn) is unguarded.

        With retention active, the NEW ``content`` body is captured under the
        NEW version in ``artifact_versions``, atomically inside this txn (a fence
        reject raises before the capture, so no phantom history). Otherwise the
        body is discarded (KTD-13)."""
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                if fence_agent_id is not None:
                    rg_row = self._conn.execute(
                        "SELECT read_generation FROM agent_states "
                        "WHERE artifact_id = ? AND agent_id = ?",
                        (artifact_id.hex, fence_agent_id.hex),
                    ).fetchone()
                    if rg_row is not None and rg_row[0] is not None:
                        og_row = self._conn.execute(
                            "SELECT owner_generation FROM artifacts WHERE id = ?",
                            (artifact_id.hex,),
                        ).fetchone()
                        if og_row is None:
                            raise KeyError(f"artifact {artifact_id} not in registry")
                        owner_gen = og_row[0]
                        if rg_row[0] < owner_gen:
                            # Raise inside the try; the except below ROLLBACKs
                            # and re-raises (no double rollback).
                            raise StaleReadGeneration(
                                f"{STALE_READ_GENERATION_REASON} agent={fence_agent_id} "
                                f"artifact={artifact_id} read_gen={rg_row[0]} "
                                f"owner_gen={owner_gen}",
                                captured_generation=rg_row[0],
                                owner_generation=owner_gen,
                            )
                self._conn.execute(
                    """
                    UPDATE artifacts
                    SET name = ?, version = ?, content_hash = ?, size_tokens = ?,
                        last_writer_id = ?, updated_at = ?
                    WHERE id = ?
                    """,
                    (
                        artifact.name,
                        artifact.version,
                        artifact.content_hash or "",
                        artifact.size_tokens,
                        last_writer.hex if last_writer else None,
                        time.time(),
                        artifact_id.hex,
                    ),
                )
                # Durable capture of the NEW body under the NEW version, INSIDE
                # this txn (the fence reject above raises before we reach here).
                if self._retain_versions:
                    self._capture_version_sql(artifact_id, artifact.version, content)
                self._conn.execute("COMMIT")
            except BaseException:
                # P2 ce-review fix #14 (kieran-python): BaseException catches
                # KeyboardInterrupt/SystemExit mid-transaction so ROLLBACK fires
                # before propagation — otherwise the connection is left with an
                # uncommitted transaction that the next BEGIN IMMEDIATE sees.
                self._conn.execute("ROLLBACK")
                raise

    def get_content_at_version(
        self, artifact_id: UUID, version: int
    ) -> str | bytes | None:
        """Return the retained body for ``(artifact_id, version)``, or ``None``.

        Durable as of v2 (plan item N v1, Unit 3): reads the ``artifact_versions``
        table and returns the value with its original Python type — ``str`` for a
        TEXT row, ``bytes`` for a BLOB row (the affinity-NONE column round-trips
        by value). ``None`` when retention was never on, the row was K-evicted /
        T-expired, or it was never captured (e.g. ``commit_cas(content=None)``).
        Unit 4 builds the typed-reason surface (``not_retained`` vs ``retention_off``)
        above this raw getter.
        """
        with self._lock:
            row = self._conn.execute(
                "SELECT content FROM artifact_versions "
                "WHERE artifact_id = ? AND version = ?",
                (artifact_id.hex, version),
            ).fetchone()
        return row[0] if row is not None else None

    def get_version_record(
        self, artifact_id: UUID, version: int
    ) -> tuple[str | bytes, float] | None:
        """Return ``(content, captured_at)`` for a retained version, or ``None``.

        The single accessor Unit 4's ``read_at_version`` needs: the body AND its
        wall-clock ``captured_at`` (for ``VersionedContent.captured_at`` and the
        T-expiry check) in ONE call. Mirrors
        :meth:`ArtifactRegistry.get_version_record` so the two registries share
        one duck-type.

        Single-scope (R5 atomicity): the body and timestamp come from ONE row of
        ONE ``SELECT`` under ONE lock, so a racing writer's ``BEGIN IMMEDIATE``
        commit cannot interleave between reading the content and reading its
        stamp — they are consistent by construction (no separate-statement
        window two getters would have). Returns the body with its original Python
        type (TEXT→``str``, BLOB→``bytes``; affinity-NONE column). ``None`` when
        retention was never on, the row was K-evicted / T-expired, or it was
        never captured (e.g. ``commit_cas(content=None)``)."""
        with self._lock:
            row = self._conn.execute(
                "SELECT content, captured_at FROM artifact_versions "
                "WHERE artifact_id = ? AND version = ?",
                (artifact_id.hex, version),
            ).fetchone()
        if row is None:
            return None
        return row[0], float(row[1])

    def remove_artifact(self, artifact_id: UUID) -> None:
        """Remove artifact and cascade-delete agent_states + retained history.

        ``artifact_versions`` carries ``FOREIGN KEY ... ON DELETE CASCADE`` and
        ``PRAGMA foreign_keys=ON`` is set on the connection, so the retained
        history rows drop with the artifact (deleted ≡ never-existed)."""
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    "DELETE FROM artifacts WHERE id = ?", (artifact_id.hex,)
                )
                # FK cascade handles agent_states cleanup
                self._conn.execute("COMMIT")
            except BaseException:
                # P2 ce-review fix #14 (kieran-python): BaseException catches
                # KeyboardInterrupt/SystemExit mid-transaction so ROLLBACK fires
                # before propagation — otherwise the connection is left with an
                # uncommitted transaction that the next BEGIN IMMEDIATE sees.
                self._conn.execute("ROLLBACK")
                raise
            # After the commit: a delete that rolled back keeps its row listed.
            self._index_forget(artifact_id.hex)

    # ------------------------------------------------------------------
    # Snapshot consistent-cut capture + pin store (SB-17 / TX-1, Unit 2)
    # ------------------------------------------------------------------

    def capture_version_vector(
        self,
        read_set: Iterable[UUID],
        session_token: str,
        *,
        owner: UUID | None = None,
        created_at_tick: int | None = None,
    ) -> CaptureResult:
        """Atomically pin a consistent multi-artifact CUT (SB-17 / TX-1, Unit 2 /
        R1). Written fresh from the contract — parity with
        :meth:`ArtifactRegistry.capture_version_vector` (the two registries share
        no base class), divergent ONLY on restart-survival (sqlite pins are
        durable; in-memory pins are process-scoped — the parity harness asserts
        the divergence).

        ONE ``BEGIN IMMEDIATE`` under one lock acquisition does the entire
        multi-artifact version read + row-count validation + pin insert — the
        ``status_snapshot`` consistent-multi-artifact-read-under-one-lock pattern
        + ``commit_cas``'s ``BEGIN IMMEDIATE``. A peer ``commit_cas`` is
        serialized entirely before or after the whole capture, never partially
        visible within the cut (no read skew).

        Non-mutating on the coherence plane: it mints NO MESI grant and captures
        NO ``read_generation`` (it never touches ``agent_states`` / the fence
        path) — a reader is not an owner. It writes ONLY the ``session_pins``
        rows (the durable mirror of the cut).

        Unknown-id validation (security, F7): the captured row-count must equal
        ``len(read_set)``. Any missing id → a typed
        :class:`~ccs.core.types.VersionedReadRejection` (``unknown_artifact``)
        and the txn COMMITs having inserted NO pins (no partial cut, no
        existence-probe oracle — the rejection is decided before any pin write).

        Args:
            read_set: The artifact ids to pin into the cut. Empty → empty cut.
            session_token: The server-minted session identity the pins key under.

        Returns:
            The pinned cut ``{artifact_id: version}`` on success, else a
            :class:`VersionedReadRejection` (``unknown_artifact``) — no pins
            inserted.
        """
        self._guard_writable()
        ids = list(read_set)
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cut: dict[UUID, int] = {}
                missing: list[UUID] = []
                for artifact_id in ids:
                    row = self._conn.execute(
                        "SELECT version FROM artifacts WHERE id = ?",
                        (artifact_id.hex,),
                    ).fetchone()
                    if row is None:
                        missing.append(artifact_id)
                        continue
                    cut[artifact_id] = row[0]
                # F7: row-count == len(read_set) BEFORE any pin insert. A missing
                # id rejects the WHOLE capture — COMMIT the (pin-free) txn and
                # return the typed rejection. Nothing was written, so the COMMIT
                # just releases the lock.
                if missing:
                    self._conn.execute("COMMIT")
                    return VersionedReadRejection(
                        reason=UNKNOWN_ARTIFACT_REASON,
                        artifact_id=sorted(missing, key=lambda a: a.int)[0],
                        requested_version=0,
                        current_version=None,
                        coordinator_epoch=self._coordinator_epoch,
                    )
                # Insert the pins atomically with the version read (same txn) so
                # the exemptions seam sees the full cut the instant it is live.
                # INSERT OR REPLACE: re-binding a token (should not happen — the
                # service mints a fresh token per session) overwrites rather than
                # raising on the (session_token, artifact_id) PK.
                for artifact_id, version in cut.items():
                    self._conn.execute(
                        "INSERT OR REPLACE INTO session_pins "
                        "(session_token, artifact_id, version) VALUES (?, ?, ?)",
                        (session_token, artifact_id.hex, version),
                    )
                # Durable owner-binding (R13/R6/R14): persist the owner + creation
                # tick atomically with the pins so a post-restart read can fall
                # back to the durable owner (foreign caller rejected) and the
                # absolute-age ceiling can bound a survived session. Written even
                # for an empty cut (zero pins) so the owner-binding still survives.
                # Skipped only when the caller did not supply an owner (direct
                # registry-level test captures): those create no durable session.
                if owner is not None:
                    self._conn.execute(
                        "INSERT OR REPLACE INTO session_meta "
                        "(session_token, owner, created_at_tick) VALUES (?, ?, ?)",
                        (session_token, owner.hex, int(created_at_tick or 0)),
                    )
                self._conn.execute("COMMIT")
                return cut
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise

    def release_session(self, session_token: str) -> None:
        """Drop a session's pins AND its durable owner-binding so its pinned
        versions become collectible again (Unit 2 / R4). Idempotent — releasing
        an unknown/already-released token deletes zero rows (no raise), mirroring
        the in-memory ``dict.pop``. Drops ``session_pins`` and ``session_meta`` in
        ONE txn so a reap can never leave a durable owner without its pins (or
        vice versa)."""
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    "DELETE FROM session_pins WHERE session_token = ?",
                    (session_token,),
                )
                self._conn.execute(
                    "DELETE FROM session_meta WHERE session_token = ?",
                    (session_token,),
                )
                self._conn.execute("COMMIT")
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise

    def get_session_meta(self, session_token: str) -> tuple[UUID, int] | None:
        """Return the durable ``(owner, created_at_tick)`` for ``session_token``,
        or ``None`` if there is none (SB-17 / TX-1, R13/R6/R14). Survives a
        coordinator restart (unlike the service-layer in-memory owner-binding), so
        post-restart owner validation can fall back to this: the legitimate owner
        is still served (R6) and a leaked-token foreign caller is still rejected
        (R13). A token that pinned an empty cut still has a meta row (the owner was
        recorded regardless of pin count)."""
        with self._lock:
            row = self._conn.execute(
                "SELECT owner, created_at_tick FROM session_meta "
                "WHERE session_token = ?",
                (session_token,),
            ).fetchone()
        if row is None:
            return None
        return (UUID(hex=row[0]), int(row[1]))

    def all_session_meta(self) -> dict[str, tuple[UUID, int]]:
        """Return ``{session_token: (owner, created_at_tick)}`` for every durable
        session (SB-17 / TX-1, R6/R14). The session-liveness sweep enumerates this
        UNION'd with its in-memory token set so a durable session that survived a
        restart (in-memory state wiped) is still bounded by the absolute-age
        ceiling and its orphaned pins are eventually reaped. Bounded by
        ``max_sessions`` and read on the infrequent sweep only."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT session_token, owner, created_at_tick FROM session_meta"
            ).fetchall()
        return {r[0]: (UUID(hex=r[1]), int(r[2])) for r in rows}

    def session_count(self) -> int:
        """Return the number of LIVE sessions (SB-17 / TX-1, R14). Every session —
        in-memory OR a durable-only restart survivor — has exactly one
        ``session_meta`` row (written at ``begin_session``, dropped at
        reap/release), so this is the authoritative total the ``max_sessions`` cap
        must bound. Counting only the service-layer in-memory map would undercount
        durable survivors post-restart, letting the pinned-cut count transiently
        exceed the GC-starvation bound."""
        with self._lock:
            return int(
                self._conn.execute("SELECT COUNT(*) FROM session_meta").fetchone()[0]
            )

    def bind_caller_principal(
        self, identity: UUID, principal: str, mint_nonce: str
    ) -> tuple[str, str]:
        """First-claim-wins bind (coordinator caller principal, U4); returns the
        BOUND ``(principal, mint_nonce)`` pair. The insert-if-absent and the
        read-back share one ``BEGIN IMMEDIATE`` under ``_lock``, so two
        concurrent first claims bind ONE principal. ``ON CONFLICT(identity) DO
        NOTHING`` rather than ``INSERT OR IGNORE``: only the identity conflict
        is the first-claim-wins rule — a NOT NULL violation must still raise,
        never be silently ignored into a missing row."""
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    "INSERT INTO caller_principals (identity, principal, mint_nonce) "
                    "VALUES (?, ?, ?) ON CONFLICT(identity) DO NOTHING",
                    (identity.hex, principal, mint_nonce),
                )
                row = self._conn.execute(
                    "SELECT principal, mint_nonce FROM caller_principals "
                    "WHERE identity = ?",
                    (identity.hex,),
                ).fetchone()
                self._conn.execute("COMMIT")
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
        return (row[0], row[1])

    def get_caller_principal(self, identity: UUID) -> str | None:
        """The principal bound to ``identity``, or ``None`` when unclaimed.
        A plain read, so it serves a read-only open too."""
        with self._lock:
            row = self._conn.execute(
                "SELECT principal FROM caller_principals WHERE identity = ?",
                (identity.hex,),
            ).fetchone()
        return row[0] if row is not None else None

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
        The read of the key's record, the basis compare and the
        insert-if-absent share one durable transaction under ``_lock``, so of
        two racing begins exactly one is admitted and no writer, in this
        process or another, lands between the compare and the admission. A
        refusal runs no insert: the transaction ends with nothing written. An
        admission returns only after its commit is synced, and reports
        ``durable`` as whether the store is a file: a store SQLite keeps in
        memory forgets the record when it closes, so it reports ``False``."""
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
        """Both begins. The ``holder`` of a leased key is stored by the insert
        that admits it, so no reader ever sees one without the other."""
        self._guard_writable()
        with self._lock:
            check_effect_key(key)
            check_payload_digest(payload_digest)
            basis = check_effect_basis_members(basis_members)
            check_effect_identity(owner, "owner")
            check_effect_timestamp(begun_at, "begun_at")
            basis_text = effect_basis_text(basis)
            basis_digest = effect_basis_digest(basis_text)
            record = EffectRecord(
                key=key,
                payload_digest=payload_digest,
                state=EFFECT_STATE_UNKNOWN,
                owner=owner,
                basis=basis,
                begun_at=begun_at,
            )
            with self._durable_txn():
                stored = self._read_effect_record(key)
                stale = () if stored is not None else self._stale_effect_basis(basis)
                refused = decide_effect_begin(stored, payload_digest, stale_members=stale)
                # Library #623 will append this begin's decision-record entry
                # here, in this transaction, whichever way it was decided;
                # nothing is appended today. That is why a refusal (a recorded
                # key, or a stale basis) still ends in COMMIT rather than
                # ROLLBACK, although today it has written nothing: the entry
                # is meant to commit with it.
                if refused is None:
                    inserted = self._conn.execute(
                        _EFFECT_BEGIN_SQL,
                        (
                            key,
                            record.key_sha256,
                            payload_digest,
                            EFFECT_STATE_UNKNOWN,
                            owner.hex,
                            basis_text,
                            basis_digest,
                            begun_at,
                            *_holder_columns(holder),
                        ),
                    ).rowcount
                    if inserted != 1:
                        raise RuntimeError("an effect key with no record conflicted on insert")
        return EffectBeginAdmitted(record, durable=self._file_backed) if refused is None else refused

    def _stale_effect_basis(
        self, basis: tuple[EffectBasisMember, ...]
    ) -> tuple[EffectBasisMember, ...]:
        """The members of ``basis`` the store no longer backs. The caller
        holds ``_lock`` and the begin's open transaction: the rows and their
        owner generations are read on that connection, inside it, so the
        compare sees what the insert that follows commits against."""
        rows = self.basis_rows(*effect_basis_lookup(basis))
        generations = self._select_owner_generations([row.artifact_id.hex for row in rows])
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
        The record is read, decided and written in one durable transaction,
        and the write is fenced on the record still being ``unknown``. A
        refusal writes nothing."""
        self._guard_writable()
        with self._lock:
            check_effect_key(key)
            check_effect_settle_inputs(settler, reconciler, settled_as, evidence_digest, settled_at)
            with self._durable_txn():
                stored = self._read_effect_record(key)
                if stored is not None and self._read_effect_holder(key) is not None:
                    return refuse_plain_settle_of_leased(stored, settler=settler, reconciler=reconciler)
                answer = decide_effect_settle(
                    stored,
                    settler=settler,
                    reconciler=reconciler,
                    settled_as=settled_as,
                    evidence_digest=evidence_digest,
                    settled_at=settled_at,
                )
                if isinstance(answer, EffectSettled):
                    self._write_effect_settle(answer.record, holder=None)
        return answer

    def _write_effect_settle(self, settled: EffectRecord, *, holder: LeaseHolder | None) -> None:
        # The caller holds _lock and the open transaction that read the holder.
        written = self._conn.execute(
            _EFFECT_SETTLE_SQL,
            (
                settled.state,
                settled.settled_at,
                settled.settled_by.hex,
                settled.evidence_digest,
                settled.key,
                EFFECT_STATE_UNKNOWN,
                None if holder is None else holder.attempt_sha256,
            ),
        ).rowcount
        if written != 1:
            raise RuntimeError("the effect record was not unknown, or not the holder's, at its settle")

    # -- leased effect keys --------------------------------------------------

    @property
    def offers_effect_leases(self) -> bool:
        """Whether no other process can hold a lease on this store: a writer that
        holds the store's single-writer lock, or a store SQLite keeps in memory.
        ``False`` for a read-only open, after ``close``, in a forked child of the
        process that opened it, and for a file opened without that lock, where
        ``flock`` does not exist."""
        if not self._effect_leases.made_here:
            return False
        with self._lock:
            return (
                not self._read_only
                and not self._closed
                and (not self._file_backed or self.holds_writer_lock)
            )

    def _guard_effect_leases(self) -> None:
        self._guard_writable()
        if not self.offers_effect_leases:
            raise EffectLeaseUnsupported(
                f"the store at {self._db_path} is closed, or this process does not hold its single-writer "
                "lock, so another process could hold an effect lease on it; nothing was changed"
            )

    @contextmanager
    def _leasing(self) -> Iterator[None]:
        """The store's lock, for a verb that begins, settles or takes over a
        leased key. Asked before the lock, which another thread may have held when
        this process was forked, and under it, since a close may have come first."""
        self._guard_effect_leases()
        with self._lock:
            self._guard_effect_leases()
            yield

    def _effect_rows_unreadable(self) -> bool:
        # The caller holds _lock. With a transaction left open on the
        # connection, a row can show a holder that is never stored.
        return self._effect_leases.stopped or self._conn.in_transaction

    def serve_effect_leases(self) -> None:
        """See :meth:`EffectLeaseStore.serve_effect_leases
        <ccs.coordinator.registry_protocol.EffectLeaseStore.serve_effect_leases>`.
        One scan of the effect records, and none while a transaction is open."""
        if not self.offers_effect_leases:
            return
        with self._lock:
            if not self._effect_rows_unreadable():
                rows = self._conn.execute(_EFFECT_HOLDERS_SQL, (EFFECT_STATE_UNKNOWN,)).fetchall()
                self._effect_leases.serve({row[0]: _holder_from_columns(row[1:]) for row in rows})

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
        The lease starts once the record is committed. A failure between the two
        leaves the key held, not free: it has a full lease from when it is next
        asked about."""
        with self._leasing():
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
        Decided and written in one durable transaction, fenced on the holder.
        The key's lease is forgotten before the write, so however the write ends a
        later renewal reads the row, and is not confirmed for a settled key."""
        with self._leasing():
            check_effect_key(key)
            digest = None if attempt_id is None else attempt_digest(check_attempt_id(attempt_id))
            check_effect_settle_inputs(settler, reconciler, settled_as, evidence_digest, settled_at)
            self._start_effect_leases()
            with self._durable_txn():
                stored = self._read_effect_record(key)
                holder = self._read_effect_holder(key)
                if holder is None and digest is None:
                    answer = decide_effect_settle(
                        stored,
                        settler=settler,
                        reconciler=reconciler,
                        settled_as=settled_as,
                        evidence_digest=evidence_digest,
                        settled_at=settled_at,
                    )
                else:
                    answer = refuse_attempt_settle(
                        stored,
                        holder,
                        settler=settler,
                        reconciler=reconciler,
                        attempt_sha256=digest,
                        lease_left=lambda held: self._effect_leases.remaining(key, held),
                    ) or EffectSettled(
                        settled_effect_record(
                            stored,
                            settler=settler,
                            settled_as=settled_as,
                            evidence_digest=evidence_digest,
                            settled_at=settled_at,
                        )
                    )
                if isinstance(answer, EffectSettled):
                    self._effect_leases.drop(key)
                    self._write_effect_settle(answer.record, holder=holder)
        return answer

    def effect_takeover(
        self, key: str, *, taker: UUID, reconciler: UUID | None = None
    ) -> EffectTakenOver | EffectTakeoverRefused | EffectLeaseNotConfirmed:
        """See :meth:`EffectLeaseStore.effect_takeover
        <ccs.coordinator.registry_protocol.EffectLeaseStore.effect_takeover>`.
        Written in one durable transaction, fenced on the holder it replaces. A
        refusal leaves the lease as it was. When the write raises, the commit may
        have landed, so the key's lease is forgotten in memory: whoever its row
        then names has a full lease."""
        with self._leasing():
            check_effect_key(key)
            check_effect_identity(taker, "taker")
            if reconciler is not None:
                check_effect_identity(reconciler, "reconciler")
            if self._effect_rows_unreadable():
                return EffectLeaseNotConfirmed()
            self._start_effect_leases()
            try:
                with self._durable_txn():
                    stored = self._read_effect_record(key)
                    former = self._read_effect_holder(key)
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
                    self._write_effect_takeover(key, holder, former)
                self._effect_leases.hold(key, holder)
            finally:
                self._effect_leases.end_takeover(key)
        return EffectTakenOver(stored, attempt)

    def _write_effect_takeover(self, key: str, holder: LeaseHolder, former: LeaseHolder) -> None:
        # The caller holds _lock and the open transaction that read ``former``.
        written = self._conn.execute(
            _EFFECT_TAKEOVER_SQL,
            (
                holder.attempt_sha256,
                holder.identity.hex,
                holder.takeovers,
                key,
                EFFECT_STATE_UNKNOWN,
                former.attempt_sha256,
            ),
        ).rowcount
        if written != 1:
            raise RuntimeError("the effect key was not the former holder's at its takeover")

    def effect_renew(
        self, key: str, *, attempt_id: str
    ) -> EffectLeaseRenewed | EffectRenewRefused | EffectLeaseNotConfirmed:
        """See :meth:`EffectLeaseStore.effect_renew
        <ccs.coordinator.registry_protocol.EffectLeaseStore.effect_renew>`.
        Takes the store's lock, and reads the row, only for a key whose lease is
        not held in memory, such as one that was settled, one whose settle or
        takeover did not finish, or any key before the leases are served."""
        check_effect_key(key)
        digest = attempt_digest(check_attempt_id(attempt_id))
        answer = renewed_from_memory(self._effect_leases, key, digest)
        if answer is not None:
            return answer
        with self._lock:
            # First, so a store closed since the table answered is not confirmed.
            if self._effect_rows_unreadable():
                return EffectLeaseNotConfirmed()
            self._guard_effect_leases()
            self._start_effect_leases()
            holder = self._read_effect_holder(key)
            refused = refuse_effect_renew(self._read_effect_record(key), holder, digest)
            if refused is not None:
                return refused
            self._effect_leases.hold(key, holder)
            return EffectLeaseRenewed(holder.lease_seconds)

    def get_effect_record(self, key: str) -> EffectRecord | None:
        """The record for ``key``, or ``None`` for a key never begun. A plain
        read, so it serves a read-only open too. The key is checked first: one
        SQLite cannot bind (a lone surrogate) would raise an encoding error
        that holds the whole key."""
        with self._lock:
            check_effect_key(key)
            return self._read_effect_record(key)

    def _read_effect_record(self, key: str) -> EffectRecord | None:
        # The caller holds _lock (and, for the begin and settle, the transaction).
        row = self._conn.execute(_EFFECT_READ_SQL, (key,)).fetchone()
        return effect_record_from_row(row) if row is not None else None

    def _read_effect_holder(self, key: str) -> LeaseHolder | None:
        # The caller holds _lock. None for a key with no record, and for one
        # begun without a lease.
        row = self._conn.execute(_EFFECT_HOLDER_SQL, (key,)).fetchone()
        return None if row is None or row[0] is None else _holder_from_columns(row)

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

        ONE ``BEGIN IMMEDIATE``: every path is read and decided first, then the
        admitted subset is applied -- the record upsert, and for a plain
        handoff the agent-state upsert and the epoch bump INLINED (each public
        mutator opens its own transaction, so ``set_agent_state`` cannot be
        called here), each followed by its state-log entry. Any raise rolls
        back every path and every ``_seq`` reservation (COR-02)."""
        now = time.time() if now_unix is None else now_unix
        self._guard_writable()
        with self._lock:
            seq_incremented_count = 0
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                known = self._successor_known_in_txn(request)
                views = [
                    self._transfer_view_in_txn(artifact_id, holder)
                    for artifact_id, holder in request.holders.items()
                ]
                decisions = [
                    decide_transfer_grant(request, view, successor_known=known, now_unix=now)
                    for view in views
                ]
                for view, decision in zip(views, decisions):
                    seq_incremented_count += self._apply_transfer_in_txn(
                        view, decision, tick=tick
                    )
                self._conn.execute("COMMIT")
                seq_incremented_count = 0
            except BaseException:
                self._conn.execute("ROLLBACK")
                if seq_incremented_count:
                    self._seq -= seq_incremented_count
                raise
        return [decision.outcome for decision in decisions]

    def get_transfer_record(
        self, artifact_id: UUID
    ) -> tuple[TransferRecord, bool] | None:
        """The record and its liveness from ONE joined SELECT under the lock
        (no transaction), so it serves a read-only open too."""
        with self._lock:
            return self._transfer_read(artifact_id)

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
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cursor = self._conn.execute(
                    "UPDATE transfer_records SET status = ?, counterparty = ?, "
                    "updated_at = ? WHERE artifact_id = ?",
                    (
                        status,
                        counterparty.hex if counterparty is not None else None,
                        now,
                        artifact_id.hex,
                    ),
                )
                if cursor.rowcount == 0:
                    raise KeyError(f"no transfer record for artifact {artifact_id}")
                self._conn.execute("COMMIT")
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise

    def evict_transfer_records(
        self, *, max_age_sec: float, now_unix: float | None = None
    ) -> int:
        """Delete not-live records older than ``max_age_sec``, aged from the
        later of the record's ``updated_at`` and the artifact's own last
        update: a version move stamps the artifact, so the ending it
        caused survives the full age from the move, long enough for the
        giver's next touch to report it."""
        now = time.time() if now_unix is None else now_unix
        cutoff = now - max_age_sec
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                doomed = [
                    row[0]
                    for row in self._conn.execute(_TRANSFER_READ_ALL_SQL).fetchall()
                    if self._transfer_evictable(row, cutoff)
                ]
                for artifact_hex in doomed:
                    self._conn.execute(
                        "DELETE FROM transfer_records WHERE artifact_id = ?",
                        (artifact_hex,),
                    )
                self._conn.execute("COMMIT")
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
        return len(doomed)

    def _transfer_read(self, artifact_id: UUID) -> tuple[TransferRecord, bool] | None:
        """THE sqlite liveness helper: one SELECT joining the record to
        its artifact's version, judged by :func:`transfer_record_live`. The
        read, the composite transfer and the eviction all go through it (or
        its row converter). Caller holds the lock -- and, for a decision, the
        open transaction the decision's apply will commit in."""
        row = self._conn.execute(_TRANSFER_READ_SQL, (artifact_id.hex,)).fetchone()
        return self._transfer_read_from_row(row) if row is not None else None

    @staticmethod
    def _transfer_read_from_row(row: "tuple[Any, ...]") -> tuple[TransferRecord, bool]:
        """Convert one ``_TRANSFER_READ_SQL`` row into ``(record, live)``."""
        record = TransferRecord(
            artifact_id=UUID(hex=row[0]),
            giver=UUID(hex=row[1]),
            holder=UUID(hex=row[2]),
            successor=UUID(hex=row[3]),
            version_at_transfer=int(row[4]),
            hold_shape=MESIState[row[5]],
            cause=row[6],
            superseded_successor=UUID(hex=row[7]) if row[7] is not None else None,
            status=row[8],
            counterparty=UUID(hex=row[9]) if row[9] is not None else None,
            created_at=float(row[10]),
            updated_at=float(row[11]),
        )
        return record, transfer_record_live(record, int(row[12]))

    @classmethod
    def _transfer_evictable(cls, row: "tuple[Any, ...]", cutoff: float) -> bool:
        record, live = cls._transfer_read_from_row(row)
        return not live and max(record.updated_at, float(row[13])) < cutoff

    def _transfer_view_in_txn(self, artifact_id: UUID, holder: UUID) -> TransferPathView:
        """One path's facts for the decision, read inside the open transaction."""
        version_row = self._conn.execute(
            "SELECT version FROM artifacts WHERE id = ?", (artifact_id.hex,)
        ).fetchone()
        read = self._transfer_read(artifact_id)
        state_row = self._conn.execute(
            "SELECT state FROM agent_states WHERE artifact_id = ? AND agent_id = ?",
            (artifact_id.hex, holder.hex),
        ).fetchone()
        other_write_holder = self._conn.execute(
            "SELECT 1 FROM agent_states WHERE artifact_id = ? AND agent_id != ? "
            "AND state IN (?, ?) LIMIT 1",
            (artifact_id.hex, holder.hex, MESIState.MODIFIED.name, MESIState.EXCLUSIVE.name),
        ).fetchone()
        return TransferPathView(
            artifact_id=artifact_id,
            holder=holder,
            current_version=version_row[0] if version_row is not None else None,
            record=read[0] if read is not None else None,
            live=read[1] if read is not None else False,
            holder_state=MESIState[state_row[0]] if state_row is not None else None,
            other_write_holder=other_write_holder is not None,
        )

    def _successor_known_in_txn(self, request: TransferRequest) -> bool:
        """When the registry counts a successor as known: the caller resolved
        it, it has a bound principal, or it holds a grant row on some artifact
        (the library caller's arm --
        a row in any state means the coordinator has seen the identity; the
        lookup rides ``idx_agent_states_agent``)."""
        if request.successor_known:
            return True
        successor_hex = request.successor.hex
        if self._conn.execute(
            "SELECT 1 FROM caller_principals WHERE identity = ?", (successor_hex,)
        ).fetchone() is not None:
            return True
        return self._conn.execute(
            "SELECT 1 FROM agent_states WHERE agent_id = ? LIMIT 1", (successor_hex,)
        ).fetchone() is not None

    def _apply_transfer_in_txn(
        self, view: TransferPathView, decision: TransferDecision, *, tick: int
    ) -> int:
        """Apply one decided path inside the open transaction; return the
        ``_seq`` reservations its state-log entry made (0 or 1)."""
        record = decision.write
        if record is None:
            return 0
        self._conn.execute(
            _TRANSFER_UPSERT_SQL,
            (
                record.artifact_id.hex,
                record.giver.hex,
                record.holder.hex,
                record.successor.hex,
                record.version_at_transfer,
                record.hold_shape.name,
                record.cause,
                record.superseded_successor.hex if record.superseded_successor else None,
                record.status,
                record.counterparty.hex if record.counterparty else None,
                record.created_at,
                record.updated_at,
            ),
        )
        if not decision.move_holder:
            return 0
        return self._move_holder_invalid_in_txn(view, tick=tick)

    def _move_holder_invalid_in_txn(self, view: TransferPathView, *, tick: int) -> int:
        """The presented composite's INVALID move under the handoff trigger,
        inlined from :meth:`set_agent_state`'s leaving-M/E branch: the grant
        tick is dropped, the epoch moves because the trigger is in
        ``EPOCH_BUMP_TRIGGERS`` (keyed on the set, as at that site), the
        recorded ``last_observed_version`` and ``read_generation`` are left as
        they were, and the state-log entry follows the mutation."""
        trigger = HANDOFF_TRIGGER
        from_state = (
            view.holder_state if view.holder_state is not None else MESIState.INVALID
        )
        leaving_write_claim = from_state in _M_OR_E_STATES
        self._conn.execute(
            "UPDATE agent_states SET state = ?, granted_at_tick = "
            "CASE WHEN ? THEN NULL ELSE granted_at_tick END "
            "WHERE artifact_id = ? AND agent_id = ?",
            (
                MESIState.INVALID.name,
                1 if leaving_write_claim else 0,
                view.artifact_id.hex,
                view.holder.hex,
            ),
        )
        if leaving_write_claim and trigger in EPOCH_BUMP_TRIGGERS:
            self._conn.execute(
                "UPDATE artifacts SET owner_generation = owner_generation + 1 "
                "WHERE id = ?",
                (view.artifact_id.hex,),
            )
        return self._emit_state_log(
            artifact_id=view.artifact_id,
            agent_id=view.holder,
            from_state=from_state,
            to_state=MESIState.INVALID,
            trigger=trigger,
            tick=tick,
            version=view.current_version or 0,
            content_hash=None,
        )

    def get_session_cut(self, session_token: str) -> dict[UUID, int] | None:
        """Return the pinned cut ``{artifact_id: version}`` for ``session_token``,
        or ``None`` if the token has no live pin rows (SB-17 / TX-1, Unit 3 / R2).

        The single accessor ``session_read`` needs to (a) tell a known token from
        an unknown/released one (``None`` ⇒ ``session_not_found``) and (b) read
        the per-artifact pinned version for the serve. Reads the durable
        ``session_pins`` table under one lock, so a coordinator RESTART correctly
        re-serves a non-empty sqlite session (the durable mirror is the whole
        point of R6 restart-survival), where an in-memory session would read
        ``None`` post-restart — the asserted parity divergence.

        Degenerate empty-read-set caveat (documented divergence): an empty cut
        inserts ZERO ``session_pins`` rows, so sqlite cannot durably distinguish
        an empty LIVE session from an unknown token — both read ``None`` here. The
        in-memory mirror keeps an empty ``{}`` entry and returns it. This diverges
        ONLY for a session that pinned nothing, which has no servable
        ``session_read`` either way (no artifact is in its cut), so the
        downstream rejection is benign on both arms (``session_not_found`` on
        sqlite vs ``artifact_not_in_cut`` in-memory). The realistic non-empty
        read-set is identical on both registries."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT artifact_id, version FROM session_pins "
                "WHERE session_token = ?",
                (session_token,),
            ).fetchall()
        if not rows:
            return None
        return {UUID(hex=r[0]): int(r[1]) for r in rows}

    # ------------------------------------------------------------------
    # Workspace-checkpoint manifest store (WV plan Unit 2 / R1, R9)
    # ------------------------------------------------------------------

    def create_checkpoint(
        self,
        checkpoint: CheckpointRecord,
        members: Sequence[CheckpointMember],
    ) -> None:
        """Persist a checkpoint manifest atomically: the header row (owner
        metadata INCLUDED — written in the SAME transaction, per the plan's
        owner-metadata-same-txn rule) plus every member row land in ONE ``BEGIN
        IMMEDIATE``, or none do. Parity with
        :meth:`ArtifactRegistry.create_checkpoint`; divergent only on
        restart-survival (sqlite manifests are durable).

        Fail-closed owner contract: an absent owner raises ``ValueError`` BEFORE
        the transaction opens — an ownerless manifest is never persisted (the
        ``owner TEXT NOT NULL`` column is the schema-level backstop). A
        duplicate ``checkpoint_id`` or duplicate member path raises
        ``ValueError`` (mapped from the PK ``IntegrityError``) with the whole
        insert rolled back.
        """
        self._guard_writable()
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
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO workspace_checkpoints
                        (checkpoint_id, name, owner, created_at, created_at_tick,
                         window_min, window_max, restore_status,
                         restore_updated_at, pin_refcount, receiver)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        checkpoint.checkpoint_id,
                        checkpoint.name,
                        checkpoint.owner.hex,
                        checkpoint.created_at,
                        checkpoint.created_at_tick,
                        checkpoint.window_min,
                        checkpoint.window_max,
                        checkpoint.restore_status,
                        checkpoint.restore_updated_at,
                        checkpoint.pin_refcount,
                        checkpoint.receiver.hex
                        if checkpoint.receiver is not None
                        else None,
                    ),
                )
                for member in members:
                    self._conn.execute(
                        """
                        INSERT INTO workspace_checkpoint_members
                            (checkpoint_id, member_path, artifact_id, native_token,
                             fingerprint, captured_at, absent, dirty_during_window,
                             arbitration_tier, restore_tier, pin_state,
                             restore_outcome, deleted_at_restore)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            checkpoint.checkpoint_id,
                            member.member_path,
                            member.artifact_id.hex if member.artifact_id else None,
                            member.native_token,
                            member.fingerprint,
                            member.captured_at,
                            1 if member.absent else 0,
                            1 if member.dirty_during_window else 0,
                            member.arbitration_tier,
                            member.restore_tier,
                            member.pin_state,
                            member.restore_outcome,
                            member.deleted_at_restore,
                        ),
                    )
                self._conn.execute("COMMIT")
            except sqlite3.IntegrityError as exc:
                self._conn.execute("ROLLBACK")
                raise ValueError(
                    f"create_checkpoint: duplicate checkpoint_id "
                    f"{checkpoint.checkpoint_id!r} or duplicate member path in "
                    f"the manifest ({exc})"
                ) from exc
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise

    def get_checkpoint(self, checkpoint_id: str) -> CheckpointRecord | None:
        """Return the checkpoint header, or ``None`` when unknown."""
        with self._lock:
            row = self._conn.execute(
                "SELECT checkpoint_id, name, owner, created_at, created_at_tick, "
                "window_min, window_max, restore_status, restore_updated_at, "
                "pin_refcount, receiver, registered_by "
                "FROM workspace_checkpoints WHERE checkpoint_id = ?",
                (checkpoint_id,),
            ).fetchone()
        return self._checkpoint_record_from_row(row) if row is not None else None

    def claim_checkpoint_registration(
        self, checkpoint_id: str, controller: UUID
    ) -> tuple[UUID, bool]:
        """First-claim-wins registration claim (#191): read + conditional set
        in ONE ``BEGIN IMMEDIATE``, so two concurrent claimants (in this
        process or another) cannot both win. Returns ``(holder, newly_claimed)``
        decided inside that transaction; raises ``KeyError`` for an unknown
        checkpoint.
        Parity with :meth:`ArtifactRegistry.claim_checkpoint_registration`."""
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT registered_by FROM workspace_checkpoints "
                    "WHERE checkpoint_id = ?",
                    (checkpoint_id,),
                ).fetchone()
                if row is None:
                    raise KeyError(f"checkpoint {checkpoint_id!r} not in registry")
                if row[0] is not None:
                    self._conn.execute("COMMIT")
                    return UUID(hex=row[0]), False
                self._conn.execute(
                    "UPDATE workspace_checkpoints SET registered_by = ? "
                    "WHERE checkpoint_id = ? AND registered_by IS NULL",
                    (controller.hex, checkpoint_id),
                )
                self._conn.execute("COMMIT")
                return controller, True
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise

    def list_checkpoints(self) -> list[CheckpointRecord]:
        """Return every checkpoint header, ordered by ``(created_at,
        checkpoint_id)`` (deterministic for the CLI ``list`` verb)."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT checkpoint_id, name, owner, created_at, created_at_tick, "
                "window_min, window_max, restore_status, restore_updated_at, "
                "pin_refcount, receiver, registered_by FROM workspace_checkpoints "
                "ORDER BY created_at, checkpoint_id"
            ).fetchall()
        return [self._checkpoint_record_from_row(r) for r in rows]

    def get_checkpoint_members(self, checkpoint_id: str) -> list[CheckpointMember]:
        """Return the manifest's member rows ordered by ``member_path`` (empty
        list for an unknown checkpoint — :meth:`get_checkpoint` tells known from
        unknown)."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT member_path, artifact_id, native_token, fingerprint, "
                "captured_at, absent, dirty_during_window, arbitration_tier, "
                "restore_tier, pin_state, restore_outcome, deleted_at_restore "
                "FROM workspace_checkpoint_members WHERE checkpoint_id = ? "
                "ORDER BY member_path",
                (checkpoint_id,),
            ).fetchall()
        return [
            CheckpointMember(
                member_path=r[0],
                artifact_id=UUID(hex=r[1]) if r[1] else None,
                native_token=r[2],
                fingerprint=r[3],
                captured_at=float(r[4]),
                absent=bool(r[5]),
                dirty_during_window=bool(r[6]),
                arbitration_tier=r[7],
                restore_tier=r[8],
                pin_state=r[9],
                restore_outcome=r[10],
                deleted_at_restore=float(r[11]) if r[11] is not None else None,
            )
            for r in rows
        ]

    def set_checkpoint_restore_status(
        self, checkpoint_id: str, status: str, *, updated_at: float
    ) -> None:
        """Update the checkpoint-level restore status + its ``updated_at`` stamp
        (the crash-resumable restore's durable progress marker). Raises
        ``KeyError`` for an unknown checkpoint (fail fast, no silent no-op)."""
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cursor = self._conn.execute(
                    "UPDATE workspace_checkpoints "
                    "SET restore_status = ?, restore_updated_at = ? "
                    "WHERE checkpoint_id = ?",
                    (status, updated_at, checkpoint_id),
                )
                if cursor.rowcount == 0:
                    raise KeyError(f"checkpoint {checkpoint_id!r} not in registry")
                self._conn.execute("COMMIT")
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise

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
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cursor = self._conn.execute(
                    "UPDATE workspace_checkpoint_members "
                    "SET restore_outcome = ?, deleted_at_restore = ? "
                    "WHERE checkpoint_id = ? AND member_path = ?",
                    (restore_outcome, deleted_at_restore, checkpoint_id, member_path),
                )
                if cursor.rowcount == 0:
                    raise KeyError(
                        f"member {member_path!r} of checkpoint {checkpoint_id!r} "
                        f"not in registry"
                    )
                self._conn.execute("COMMIT")
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise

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
        leg). ``restore_tier=None`` leaves the tier untouched (COALESCE). Raises
        ``KeyError`` for an unknown (checkpoint, member) pair."""
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cursor = self._conn.execute(
                    "UPDATE workspace_checkpoint_members "
                    "SET pin_state = ?, restore_tier = COALESCE(?, restore_tier) "
                    "WHERE checkpoint_id = ? AND member_path = ?",
                    (pin_state, restore_tier, checkpoint_id, member_path),
                )
                if cursor.rowcount == 0:
                    raise KeyError(
                        f"member {member_path!r} of checkpoint {checkpoint_id!r} "
                        f"not in registry"
                    )
                self._conn.execute("COMMIT")
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise

    def adjust_checkpoint_pin_refcount(self, checkpoint_id: str, delta: int) -> int:
        """Atomically add ``delta`` to a checkpoint's pin refcount and return the
        new value — read + validate + write in ONE ``BEGIN IMMEDIATE`` so two
        concurrent adjustments cannot lose an update. Raises ``KeyError`` for an
        unknown checkpoint and ``ValueError`` if the result would go negative (a
        release without a matching pin is a bookkeeping bug, fail-closed — the
        refcount never wraps below zero)."""
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT pin_refcount FROM workspace_checkpoints "
                    "WHERE checkpoint_id = ?",
                    (checkpoint_id,),
                ).fetchone()
                if row is None:
                    raise KeyError(f"checkpoint {checkpoint_id!r} not in registry")
                new_count = int(row[0]) + delta
                if new_count < 0:
                    raise ValueError(
                        f"pin refcount for checkpoint {checkpoint_id!r} would go "
                        f"negative ({row[0]} + {delta}); a release without a "
                        f"matching pin is a bookkeeping bug (fail-closed)"
                    )
                self._conn.execute(
                    "UPDATE workspace_checkpoints SET pin_refcount = ? "
                    "WHERE checkpoint_id = ?",
                    (new_count, checkpoint_id),
                )
                self._conn.execute("COMMIT")
                return new_count
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise

    @staticmethod
    def _checkpoint_record_from_row(row: "tuple[Any, ...]") -> CheckpointRecord:
        """Decode one ``workspace_checkpoints`` row (column order matches the
        SELECTs above) into the contract dataclass."""
        return CheckpointRecord(
            checkpoint_id=row[0],
            name=row[1],
            owner=UUID(hex=row[2]),
            created_at=float(row[3]),
            created_at_tick=int(row[4]),
            window_min=float(row[5]),
            window_max=float(row[6]),
            restore_status=row[7],
            restore_updated_at=float(row[8]) if row[8] is not None else None,
            pin_refcount=int(row[9]),
            receiver=UUID(hex=row[10]) if row[10] is not None else None,
            registered_by=UUID(hex=row[11]) if row[11] is not None else None,
        )

    # ------------------------------------------------------------------
    # ArtifactRegistry surface — agent state map
    # ------------------------------------------------------------------

    def get_state_map(self, artifact_id: UUID) -> dict[UUID, MESIState]:
        """Return copy of per-agent MESI states for an artifact."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT agent_id, state FROM agent_states WHERE artifact_id = ?",
                (artifact_id.hex,),
            ).fetchall()
        return {UUID(hex=r[0]): MESIState[r[1]] for r in rows}

    def status_snapshot(
        self,
        *,
        agent_ids: Iterable[UUID] | None = None,
        include_transfers: bool = False,
        include_reclamations: bool = False,
        include_grant_detail: bool = False,
    ) -> StatusSnapshot:
        """PERF-1 single-query batch for /status. Returns:

        - ``artifact_by_id``: ``{artifact_id: {"name", "version",
          "last_writer_id", "updated_at"}}`` — every known artifact, one
          entry per row. ``last_writer_id`` is the committing agent's UUID
          (None until a commit lands); ``updated_at`` is the row's
          wall-clock stamp. Both ride the same SELECT so /status can
          attribute writers without re-opening the per-artifact N+1
          (``last_writer_for`` + ``get_artifact_updated_at`` per row).
        - ``state_by_artifact``: ``{artifact_id: {agent_id: MESIState}}`` —
          the per-artifact state map for every artifact (empty inner dict
          for artifacts no agent has ever held).

        Two queries (artifacts + agent_states joined by artifact_id), held
        under one lock so the snapshot is consistent. Replaces the old
        per-artifact loop that issued ``2 * N`` separate SELECTs
        (``get_artifact`` + ``get_state_map`` for each id) — eliminates
        the N+1 hot path in ``_handle_status``.

        ``agent_ids`` narrows the SECOND query to those agents (SB-10
        review). ``/status`` renders every holder and passes nothing, keeping
        the whole-ledger view; the session-start builder can only render its
        own session's parent + subagents, and it runs on a hook path twice
        per compaction — under this same lock — so it scopes. Nothing
        garbage-collects ``agent_states``, which makes the unscoped read grow
        with the workspace's entire coordination history. An EMPTY iterable
        means no agents, never all of them: the artifact half is still read,
        so the workspace-level emptiness signal is unaffected either way.

        The predicate IS index-backed. ``agent_states`` is keyed
        ``(artifact_id, agent_id)``, whose leftmost prefix does not serve
        ``agent_id`` alone, so ``idx_agent_states_agent`` covers that column:
        created with the table on a fresh db, and added to existing ones by
        ``_migrate_v6_to_v7`` (see that method for the KTD9 coordination with
        the sibling Node coordinator). The scoped form plans as a SEARCH
        through that index and only the unscoped form still reports ``SCAN
        agent_states`` --
        ``test_status_snapshot_scoped_query_is_index_backed`` in
        ``tests/test_sqlite_registry.py`` is what holds that, asserting the
        index name and the absence of ``SCAN`` rather than a full
        ``EXPLAIN QUERY PLAN`` rendering, which SQLite is free to reword
        between versions.

        That index is the only one this predicate needs; it is NOT a
        precedent for adding others freely. Any FURTHER index still needs the
        two-sided migration ``_migrate_v6_to_v7`` performed, because a
        one-sided ``user_version`` bump leaves a ledger the sibling runtime
        rejects as foreign (``_reject_foreign_ledger_db``, the
        ``registry_meta.schema_runtime`` stamp).

        What scoping bounds is the ``agent_states`` half, on both of its legs:

        - the SQL leg, which the index turned from a walk of every page into
          a lookup — 61ms -> 1.5ms on a 500k-row ledger with a four-agent
          session (measured in ``_migrate_v6_to_v7``); and
        - the per-row Python cost — a ``UUID(hex=...)`` and a ``MESIState``
          lookup for every row the caller would then discard — which stays
          the dominant term and is what the whole-call figure on that same
          ledger measures: 2804ms unscoped, 174ms scoped. That pair was
          recorded when neither form was index-backed, so its unscoped side
          is unchanged (still a SCAN) while its scoped side now carries the
          cheaper SQL leg underneath.

        The artifact half is NOT bounded by the scope: it always reads every
        artifact row and mints a ``UUID(hex=...)`` per artifact, so a scoped
        call on an artifact-heavy workspace stays O(all artifacts) however
        small the session is.

        ``include_transfers`` (#185) fills element ``[2]``,
        ``{artifact_id: (TransferRecord, live)}`` for every artifact that has
        a transfer record, read by a third query inside the same lock hold and
        judged by the one liveness helper, so each record's liveness matches
        the version its artifact row reports. Off by default: the default call
        answers the two-element tuple, and the session-start builder, which
        renders no record, never pays for the read. Only ``/status`` opts in.

        ``include_reclamations`` (#195) fills element ``[3]``,
        ``{artifact_id: {agent_id: (trigger, tick)}}`` for every pair carrying
        a reclaim slot, and always answers four elements: without
        ``include_transfers``, ``[2]`` is an empty dict, so neither element's
        index depends on the other flag. The slot columns ride the agent-state
        SELECT itself, so each pair's slot and state come from the same row
        and no second read lets a reclaim land between them. Off by default,
        like the transfer rows; only ``/status`` opts in.

        ``include_grant_detail`` (#187) fills element ``[4]``, a
        :data:`GrantDetail` pair, and always answers five elements, with
        ``[2]`` and ``[3]`` empty when their flags were not passed. Its first
        map is ``{artifact_id: {agent_id: granted_at_tick}}`` for every pair
        whose row carries a grant tick, whatever its state, from one more
        column on the agent-state SELECT. The caller projects by state: the
        live grant paths set the tick on an M/E acquire and clear it on leaving
        M/E, but a migrated or externally written ledger need not, and the
        state is what the sweep acts on. Its second map is ``{agent_id:
        last_tick}`` from one SELECT over the heartbeat rows, so it covers
        agents with no agent-state row and, like the artifact half, is not
        narrowed by ``agent_ids``; an agent with no heartbeat on record is
        absent. The flag also adds ``owner_generation`` to each artifact's
        metadata. All of it is read in the same hold as the state maps, and
        the default and scoped statements are unchanged. Off by default; only
        ``/status``'s operator tier opts in.
        """
        artifact_by_id: dict[UUID, dict[str, Any]] = {}
        state_by_artifact: dict[UUID, dict[UUID, MESIState]] = {}
        reclamation_by_artifact: dict[UUID, dict[UUID, ReclamationSlot]] = {}
        transfer_by_artifact: dict[UUID, tuple[TransferRecord, bool]] = {}
        granted_at_by_artifact: dict[UUID, dict[UUID, int]] = {}
        last_heartbeat_by_agent: dict[UUID, int] = {}
        artifact_columns = "id, name, version, last_writer_id, updated_at"
        columns = "artifact_id, agent_id, state"
        if include_reclamations:
            columns += ", last_reclaim_trigger, last_reclaim_tick"
        if include_grant_detail:
            artifact_columns += ", owner_generation"
            columns += ", granted_at_tick"
        # The grant tick follows the reclaim pair when that pair was selected.
        granted_at_column = 5 if include_reclamations else 3
        scoped_hexes = None if agent_ids is None else [a.hex for a in agent_ids]
        with self._lock:
            for row in self._conn.execute(
                f"SELECT {artifact_columns} FROM artifacts"
            ).fetchall():
                aid = UUID(hex=row[0])
                artifact_by_id[aid] = {
                    "name": row[1],
                    "version": row[2],
                    "last_writer_id": UUID(hex=row[3]) if row[3] else None,
                    "updated_at": float(row[4]),
                }
                if include_grant_detail:
                    artifact_by_id[aid]["owner_generation"] = row[5]
                state_by_artifact[aid] = {}
            if scoped_hexes is None:
                state_rows = self._conn.execute(
                    f"SELECT {columns} FROM agent_states"
                ).fetchall()
            elif scoped_hexes:
                placeholders = ", ".join("?" * len(scoped_hexes))
                state_rows = self._conn.execute(
                    f"SELECT {columns} FROM agent_states "
                    f"WHERE agent_id IN ({placeholders})",
                    scoped_hexes,
                ).fetchall()
            else:
                state_rows = []
            for row in state_rows:
                aid = UUID(hex=row[0])
                gid = UUID(hex=row[1])
                # Only artifacts present in artifact_by_id get state rows.
                # Defensive: skip orphans from race with concurrent delete.
                if aid not in state_by_artifact:
                    continue
                state_by_artifact[aid][gid] = MESIState[row[2]]
                if include_reclamations and row[3] is not None:
                    reclamation_by_artifact.setdefault(aid, {})[gid] = (row[3], row[4])
                if include_grant_detail and row[granted_at_column] is not None:
                    granted_at_by_artifact.setdefault(aid, {})[gid] = row[granted_at_column]
            if include_transfers:
                transfer_by_artifact = {
                    record.artifact_id: (record, live)
                    for record, live in map(
                        self._transfer_read_from_row,
                        self._conn.execute(_TRANSFER_READ_ALL_SQL).fetchall(),
                    )
                }
            if include_grant_detail:
                heartbeat_rows = self._conn.execute(
                    "SELECT agent_id, last_tick FROM heartbeats"
                ).fetchall()
        if include_grant_detail:
            # Parsed after the hold: the rows were read inside it, and every
            # agent ever seen keeps a heartbeat row, so this loop need not
            # lengthen the hold peers wait on.
            last_heartbeat_by_agent = {
                UUID(hex=agent_hex): last_tick for agent_hex, last_tick in heartbeat_rows
            }
            return (
                artifact_by_id,
                state_by_artifact,
                transfer_by_artifact,
                reclamation_by_artifact,
                (granted_at_by_artifact, last_heartbeat_by_agent),
            )
        if include_reclamations:
            return (artifact_by_id, state_by_artifact, transfer_by_artifact, reclamation_by_artifact)
        if include_transfers:
            return artifact_by_id, state_by_artifact, transfer_by_artifact
        return artifact_by_id, state_by_artifact

    def get_agent_state(self, artifact_id: UUID, agent_id: UUID) -> MESIState | None:
        """Return MESI state for one agent/artifact pair if present."""
        with self._lock:
            row = self._conn.execute(
                "SELECT state FROM agent_states WHERE artifact_id = ? AND agent_id = ?",
                (artifact_id.hex, agent_id.hex),
            ).fetchone()
        return MESIState[row[0]] if row else None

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

        Preserves the in-memory registry's mutation-then-log + sequence-rollback
        contract (registry.py:115-173). On state_log exception, the SQL is
        rolled back AND _seq is decremented so the next successful emission
        does not create a phantom gap.

        ``observed=False``: the grant certifies no read, so the recorded
        ``last_observed_version`` is left as it was (see the Protocol).
        """
        self._guard_writable()
        with self._lock:
            # COR-02: initialised outside the try so the except handler can
            # check it even if BEGIN IMMEDIATE or any pre-_seq SQL raises.
            seq_incremented_in_iteration = False
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                # Fetch prior state for the from→to log entry + bookkeeping decisions.
                prior_row = self._conn.execute(
                    "SELECT state, granted_at_tick FROM agent_states WHERE artifact_id = ? AND agent_id = ?",
                    (artifact_id.hex, agent_id.hex),
                ).fetchone()
                from_state = MESIState[prior_row[0]] if prior_row else MESIState.INVALID
                prior_granted_at = prior_row[1] if prior_row else None

                new_in_me = state in _M_OR_E_STATES
                prev_in_me = from_state in _M_OR_E_STATES

                # Crash-recovery bookkeeping: granted_at_tick set on M∪E acquire only;
                # M↔E transitions preserve the original grant tick (continuous M∪E hold).
                # Slot clears on M∪E acquire ONLY (not on SHARED) — preserves the
                # checkpoint-restore diagnostic across SHARED re-fetches.
                if new_in_me and not prev_in_me:
                    granted_at_tick = tick
                    clear_reclaim = True
                elif new_in_me and prev_in_me:
                    granted_at_tick = prior_granted_at  # preserve
                    clear_reclaim = False
                elif prev_in_me:
                    granted_at_tick = None  # drop the slot on M∪E release
                    clear_reclaim = False
                else:
                    granted_at_tick = prior_granted_at
                    clear_reclaim = False

                # Fetch artifact version for the log entry.
                version_row = self._conn.execute(
                    "SELECT version FROM artifacts WHERE id = ?", (artifact_id.hex,)
                ).fetchone()
                if version_row is None:
                    raise KeyError(f"artifact {artifact_id} not in registry")
                version = version_row[0]

                # Read-generation fence: when a transition out of M/E (to
                # INVALID, or to SHARED when the holder releases its own grant
                # and keeps a read) revokes the write claim WITHOUT moving the
                # version (a sweep reclaim, the voluntary "invalidate" release, or a handoff
                # under HANDOFF_TRIGGER — see EPOCH_BUMP_TRIGGERS), bump the
                # artifact's ownership epoch atomically with the state
                # transition in this BEGIN IMMEDIATE, so a commit by the
                # ex-holder fails the generation check.
                if prev_in_me and not new_in_me and trigger in EPOCH_BUMP_TRIGGERS:
                    self._conn.execute(
                        "UPDATE artifacts SET owner_generation = owner_generation + 1 "
                        "WHERE id = ?",
                        (artifact_id.hex,),
                    )

                # Upsert agent state. SB-10 R6/R7 rides the same statement: the
                # ``last_observed_version`` operand was SELECTed above in this
                # txn; non-INVALID targets record it (the version whose bytes
                # this agent now holds -- the post-compaction staleness
                # comparand), a transition TO INVALID preserves the prior
                # recorded value via the CASE guard, and a never-observed row
                # keeps NULL (never a 0-sentinel). ``observed=False`` (a grant
                # that certifies no read) takes the same preserving branch.
                observe = state != MESIState.INVALID and observed
                if prior_row is None:
                    self._conn.execute(
                        """
                        INSERT INTO agent_states (artifact_id, agent_id, state, granted_at_tick,
                                                  last_reclaim_trigger, last_reclaim_tick,
                                                  last_observed_version)
                        VALUES (?, ?, ?, ?, NULL, NULL, ?)
                        """,
                        (
                            artifact_id.hex,
                            agent_id.hex,
                            state.name,
                            granted_at_tick,
                            version if observe else None,
                        ),
                    )
                else:
                    if clear_reclaim:
                        self._conn.execute(
                            """
                            UPDATE agent_states
                            SET state = ?, granted_at_tick = ?, last_reclaim_trigger = NULL,
                                last_reclaim_tick = NULL,
                                last_observed_version =
                                    CASE WHEN ? THEN ? ELSE last_observed_version END
                            WHERE artifact_id = ? AND agent_id = ?
                            """,
                            (
                                state.name,
                                granted_at_tick,
                                1 if observe else 0,
                                version,
                                artifact_id.hex,
                                agent_id.hex,
                            ),
                        )
                    else:
                        # A sweep reclaim writes its slot in this same UPDATE,
                        # so the slot commits with the owner_generation bump
                        # above or rolls back with it (see
                        # SWEEP_RECLAIM_TRIGGERS): no later failure can leave
                        # an INVALID pair that reads as a plain release.
                        record_reclaim = (
                            prev_in_me
                            and state == MESIState.INVALID
                            and trigger in SWEEP_RECLAIM_TRIGGERS
                        )
                        self._conn.execute(
                            """
                            UPDATE agent_states
                            SET state = ?, granted_at_tick = ?,
                                last_observed_version =
                                    CASE WHEN ? THEN ? ELSE last_observed_version END,
                                last_reclaim_trigger =
                                    CASE WHEN ? THEN ? ELSE last_reclaim_trigger END,
                                last_reclaim_tick =
                                    CASE WHEN ? THEN ? ELSE last_reclaim_tick END
                            WHERE artifact_id = ? AND agent_id = ?
                            """,
                            (
                                state.name,
                                granted_at_tick,
                                1 if observe else 0,
                                version,
                                1 if record_reclaim else 0,
                                trigger,
                                1 if record_reclaim else 0,
                                tick,
                                artifact_id.hex,
                                agent_id.hex,
                            ),
                        )

                # Read-generation fence: capture the current ownership epoch into
                # the agent's read_generation ONLY on the agent's own claim -- an
                # E/M acquire (including an acquire with no prior content read)
                # or a genuine fetch read into S/E -- atomic with the grant in
                # this BEGIN IMMEDIATE. The agent_states row exists after the
                # upsert above. Two guards on the fetch leg. INVALID: a
                # cache-miss-INVALID fetch must not mint a fresh claim for an
                # unfenced zombie. Not-leaving-M/E: service.fetch tags its peer
                # downgrade (M/E -> S) "fetch" too, and leaving M/E is a loss of
                # authority, never a claim -- refreshing here would re-arm a
                # superseded value and un-stick a stale_read_generation
                # rejection. service.fetch no longer rewrites an already-SHARED
                # peer, so an S -> S "fetch" reaching this predicate is always
                # the agent's own re-read, which must keep capturing (the
                # reclaimed-reader recovery path).
                if (new_in_me and not prev_in_me) or (
                    trigger in CLAIM_CAPTURE_TRIGGERS
                    and state != MESIState.INVALID
                    and not prev_in_me
                ):
                    self._conn.execute(
                        "UPDATE agent_states SET read_generation = "
                        "(SELECT owner_generation FROM artifacts WHERE id = ?) "
                        "WHERE artifact_id = ? AND agent_id = ?",
                        (artifact_id.hex, artifact_id.hex, agent_id.hex),
                    )

                # Mutation-then-log: emit state_log BEFORE commit. If the callback
                # raises, ROLLBACK undoes the agent_states change AND we decrement
                # _seq so gap detection stays consistent.
                #
                # COR-02: track _seq mutation in this iteration so the outer
                # BaseException handler can also roll it back. Without this, a
                # COMMIT failure leaves in-memory _seq ahead of persisted
                # registry_meta.sequence_number — subsequent successful emissions
                # produce a phantom gap. The inner Exception-during-state_log
                # path already decrements; the outer ROLLBACK path now does too.
                if self._state_log is not None:
                    self._seq += 1
                    seq_incremented_in_iteration = True
                    entry = {
                        "tick": tick,
                        "artifact_id": str(artifact_id),
                        "agent_id": str(agent_id),
                        "agent_name": self._agent_names.get(agent_id) if self._agent_names is not None else None,
                        "from_state": from_state.name,
                        "to_state": state.name,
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
                        seq_incremented_in_iteration = False
                        raise
                    # Persist new _seq value so cross-restart consumers see continuity.
                    self._conn.execute(
                        "UPDATE registry_meta SET value = ? WHERE key = 'sequence_number'",
                        (str(self._seq),),
                    )

                self._conn.execute("COMMIT")
                # COMMIT succeeded — _seq is durably persisted; no rollback needed.
                seq_incremented_in_iteration = False
            except BaseException:
                # P2 ce-review fix #14 (kieran-python): BaseException catches
                # KeyboardInterrupt/SystemExit mid-transaction so ROLLBACK fires
                # before propagation — otherwise the connection is left with an
                # uncommitted transaction that the next BEGIN IMMEDIATE sees.
                self._conn.execute("ROLLBACK")
                # COR-02: if _seq was bumped in this iteration but COMMIT (or any
                # later step) failed, decrement to match the rolled-back DB state.
                if seq_incremented_in_iteration:
                    self._seq -= 1
                raise

    # ------------------------------------------------------------------
    # ArtifactRegistry surface — transient state
    # ------------------------------------------------------------------

    def get_agent_transient(self, artifact_id: UUID, agent_id: UUID) -> TransientState | None:
        """Return transient state for one agent/artifact pair if present."""
        with self._lock:
            row = self._conn.execute(
                "SELECT transient_state FROM agent_states WHERE artifact_id = ? AND agent_id = ?",
                (artifact_id.hex, agent_id.hex),
            ).fetchone()
        return TransientState[row[0]] if row and row[0] else None

    def set_agent_transient(
        self,
        artifact_id: UUID,
        agent_id: UUID,
        transient_state: TransientState,
        *,
        entered_tick: int,
    ) -> None:
        """Set transient state and entry tick for one agent/artifact pair."""
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                # Ensure row exists; the registry surface allows transient state
                # before stable state is set.
                self._conn.execute(
                    """
                    INSERT INTO agent_states (artifact_id, agent_id, state, transient_state, transient_tick)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(artifact_id, agent_id) DO UPDATE SET
                        transient_state = excluded.transient_state,
                        transient_tick = excluded.transient_tick
                    """,
                    (artifact_id.hex, agent_id.hex, MESIState.INVALID.name,
                     transient_state.name, entered_tick),
                )
                self._conn.execute("COMMIT")
            except BaseException:
                # P2 ce-review fix #14 (kieran-python): BaseException catches
                # KeyboardInterrupt/SystemExit mid-transaction so ROLLBACK fires
                # before propagation — otherwise the connection is left with an
                # uncommitted transaction that the next BEGIN IMMEDIATE sees.
                self._conn.execute("ROLLBACK")
                raise

    def clear_agent_transient(self, artifact_id: UUID, agent_id: UUID) -> None:
        """Clear transient state and timestamp for one agent/artifact pair."""
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    UPDATE agent_states
                    SET transient_state = NULL, transient_tick = NULL
                    WHERE artifact_id = ? AND agent_id = ?
                    """,
                    (artifact_id.hex, agent_id.hex),
                )
                self._conn.execute("COMMIT")
            except BaseException:
                # P2 ce-review fix #14 (kieran-python): BaseException catches
                # KeyboardInterrupt/SystemExit mid-transaction so ROLLBACK fires
                # before propagation — otherwise the connection is left with an
                # uncommitted transaction that the next BEGIN IMMEDIATE sees.
                self._conn.execute("ROLLBACK")
                raise

    def get_transient_map(self, artifact_id: UUID) -> dict[UUID, TransientState]:
        """Return copy of per-agent transient states for an artifact."""
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT agent_id, transient_state FROM agent_states
                WHERE artifact_id = ? AND transient_state IS NOT NULL
                """,
                (artifact_id.hex,),
            ).fetchall()
        return {UUID(hex=r[0]): TransientState[r[1]] for r in rows}

    def get_transient_tick(self, artifact_id: UUID, agent_id: UUID) -> int | None:
        """Return tick when agent entered transient state if present."""
        with self._lock:
            row = self._conn.execute(
                "SELECT transient_tick FROM agent_states WHERE artifact_id = ? AND agent_id = ?",
                (artifact_id.hex, agent_id.hex),
            ).fetchone()
        return row[0] if row else None

    # ------------------------------------------------------------------
    # ArtifactRegistry surface — heartbeat + crash-recovery bookkeeping
    # ------------------------------------------------------------------

    def record_heartbeat(self, agent_id: UUID, now_tick: int) -> None:
        """Record an agent's heartbeat tick using max(prev, incoming) (R12 monotonicity)."""
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO heartbeats (agent_id, last_tick) VALUES (?, ?)
                    ON CONFLICT(agent_id) DO UPDATE SET
                        last_tick = MAX(heartbeats.last_tick, excluded.last_tick)
                    """,
                    (agent_id.hex, now_tick),
                )
                self._conn.execute("COMMIT")
            except BaseException:
                # P2 ce-review fix #14 (kieran-python): BaseException catches
                # KeyboardInterrupt/SystemExit mid-transaction so ROLLBACK fires
                # before propagation — otherwise the connection is left with an
                # uncommitted transaction that the next BEGIN IMMEDIATE sees.
                self._conn.execute("ROLLBACK")
                raise

    def last_heartbeat_tick(self, agent_id: UUID) -> int | None:
        """Return the last recorded heartbeat tick for an agent, if any."""
        with self._lock:
            row = self._conn.execute(
                "SELECT last_tick FROM heartbeats WHERE agent_id = ?", (agent_id.hex,)
            ).fetchone()
        return row[0] if row else None

    def record_last_reclamation(
        self, agent_id: UUID, artifact_id: UUID, trigger: str, tick: int
    ) -> None:
        """Record the most recent reclamation slot for an (agent, artifact) pair."""
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    UPDATE agent_states
                    SET last_reclaim_trigger = ?, last_reclaim_tick = ?
                    WHERE artifact_id = ? AND agent_id = ?
                    """,
                    (trigger, tick, artifact_id.hex, agent_id.hex),
                )
                self._conn.execute("COMMIT")
            except BaseException:
                # P2 ce-review fix #14 (kieran-python): BaseException catches
                # KeyboardInterrupt/SystemExit mid-transaction so ROLLBACK fires
                # before propagation — otherwise the connection is left with an
                # uncommitted transaction that the next BEGIN IMMEDIATE sees.
                self._conn.execute("ROLLBACK")
                raise

    def get_last_reclamation(
        self, agent_id: UUID, artifact_id: UUID
    ) -> ReclamationSlot | None:
        """Return the most recent reclamation slot for an (agent, artifact) pair, if any."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT last_reclaim_trigger, last_reclaim_tick FROM agent_states
                WHERE artifact_id = ? AND agent_id = ?
                """,
                (artifact_id.hex, agent_id.hex),
            ).fetchone()
        if row is None or row[0] is None:
            return None
        return (row[0], row[1])

    def granted_at_tick(self, agent_id: UUID, artifact_id: UUID) -> int | None:
        """Return the tick at which agent acquired its current M/E grant on artifact, if any."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT granted_at_tick FROM agent_states
                WHERE artifact_id = ? AND agent_id = ?
                """,
                (artifact_id.hex, agent_id.hex),
            ).fetchone()
        return row[0] if row else None

    def valid_holders(self, artifact_id: UUID) -> list[UUID]:
        """Return agents that currently hold non-invalid entries."""
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT agent_id FROM agent_states
                WHERE artifact_id = ? AND state != ?
                """,
                (artifact_id.hex, MESIState.INVALID.name),
            ).fetchall()
        return [UUID(hex=r[0]) for r in rows]

    def forget_agent(self, agent_id: UUID) -> int:
        """Forget an identity that has ended; see
        :meth:`RegistryBase.forget_agent`. One ``BEGIN IMMEDIATE``: the
        write-grant check and every delete commit together, and a refusal
        rolls back having deleted nothing. The ``agent_id`` index serves the
        deletes; no schema change."""
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                removed = self._forget_agent_in_txn(agent_id)
                self._conn.execute("COMMIT")
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
        return removed

    def _forget_agent_in_txn(self, agent_id: UUID) -> int:
        """The forget's statements, inside the caller's open transaction."""
        held = self._conn.execute(
            "SELECT artifact_id FROM agent_states "
            "WHERE agent_id = ? AND state IN (?, ?) LIMIT 1",
            (agent_id.hex, MESIState.EXCLUSIVE.name, MESIState.MODIFIED.name),
        ).fetchone()
        if held is not None:
            raise forget_refusal(agent_id, UUID(hex=held[0]))
        removed = self._conn.execute(
            """
            DELETE FROM agent_states
            WHERE agent_id = ? AND last_reclaim_trigger IS NULL
              AND NOT EXISTS (SELECT 1 FROM artifacts AS a
                              WHERE a.id = agent_states.artifact_id AND a.version = 1
                                AND (a.content_hash IS NULL OR a.content_hash = '')
                                AND a.owner_generation = agent_states.read_generation
                                AND NOT EXISTS (SELECT 1 FROM agent_states AS other
                                                WHERE other.artifact_id = a.id
                                                  AND other.agent_id != agent_states.agent_id
                                                  AND other.read_generation = a.owner_generation))
            """,
            (agent_id.hex,),
        ).rowcount
        # The rows left record a reclaim, or are the last sign of an edit that
        # record_first_content refuses on. One the identity read again is
        # SHARED; an ended identity reads nothing, so it stays as the record only.
        self._conn.execute(
            "UPDATE agent_states SET state = ? WHERE agent_id = ? AND state != ?",
            (MESIState.INVALID.name, agent_id.hex, MESIState.INVALID.name),
        )
        self._conn.execute("DELETE FROM heartbeats WHERE agent_id = ?", (agent_id.hex,))
        self._conn.execute("DELETE FROM pending_notices WHERE agent_id = ?", (agent_id.hex,))
        return removed

    # ------------------------------------------------------------------
    # Plugin-only extensions (KTD-9 + KTD-11)
    # ------------------------------------------------------------------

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
        """KTD-9 first-observation seeding for the plugin's pre-read handler.

        Atomically: look the artifact up → if found, return its id;
        otherwise INSERT a new artifact at version 1 with the given content_hash
        and return the new id. Concurrent first-Reads from two sessions on
        the same fresh path converge to one row (BEGIN IMMEDIATE + UNIQUE
        constraint on artifacts.name absorbs the race; the second caller's
        INSERT raises IntegrityError, which we catch and re-fetch).

        How the name is looked up (one identity per file):

        - ``name_kind="key"``, a name that is not a file: exactly as given,
          and a new row is listed in ``artifact_name_kinds`` so it stays out
          of the fold index and the start-time merge. A file row of the same
          exact name is shared.
        - a file name, with the fold index built: by ``key`` (the request's
          fold key, computed from ``parent_rel_path`` when not given), so every
          spelling of one file reaches one row: a key with several rows (a
          bucket) reaches its lowest-rowid row and never mints another. A key
          with no bucket is looked up exactly, so a key row of the same exact
          name is shared. A new row takes ``disk_spelling`` when the caller
          found one, else the tidied request. The lookup, the insert and the
          index update all run under the registry lock, so two threads
          registering two spellings get one row.
        - a file name without the index (a coordinator without its writer
          lock, any other handle): exactly as given, as before.

        The ``initial_owner`` parameter is accepted for API symmetry with
        ``CoordinatorService.register_artifact`` but does NOT set a MESI grant
        here. Grant assignment is the caller's responsibility (the plugin's
        pre-read handler then calls ``set_agent_state(..., SHARED, ...)``).
        """
        del initial_owner  # parameter symmetry only; plugin handler sets state explicitly
        self._guard_writable()
        with self._lock:
            request = _stored_as(self._name_request(parent_rel_path, key, name_kind), disk_spelling)
            row_id, inserted = self._resolve_or_insert(request, content_hash)
            if inserted and not request.is_key:
                self._index_add(row_id, request.stored_name)
            return UUID(hex=row_id)

    def record_first_content(
        self, artifact_id: UUID, *, reader: UUID, content_hash: str
    ) -> bool:
        """See :meth:`SqliteExtended.record_first_content`. One UPDATE decides
        and writes, so no commit or claim can land in between. A set
        ``read_generation`` marks an agent that took a write claim. ``updated_at``
        and the last writer stay: nobody wrote the file."""
        self._guard_writable()
        with self._lock:
            recorded = self._conn.execute(
                """
                UPDATE artifacts SET content_hash = ?
                WHERE id = ? AND version = 1 AND owner_generation = 0
                  AND (content_hash IS NULL OR content_hash = '')
                  AND EXISTS (SELECT 1 FROM agent_states AS s
                              WHERE s.artifact_id = artifacts.id AND s.agent_id = ?
                                AND s.state = 'SHARED')
                  AND NOT EXISTS (SELECT 1 FROM agent_states AS s
                                  WHERE s.artifact_id = artifacts.id
                                    AND (s.state IN ('MODIFIED', 'EXCLUSIVE')
                                         OR s.read_generation IS NOT NULL))
                """,
                (content_hash, artifact_id.hex, reader.hex),
            )
            return recorded.rowcount == 1

    def _resolve_or_insert(self, request: _NameRequest, content_hash: str) -> tuple[str, bool]:
        """The request's row id, inserting it at version 1 on a miss, and
        whether this call inserted it. Caller holds the lock."""
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row_id = self._find_row_id(request)
            if row_id is not None:
                self._conn.execute("COMMIT")
                return row_id, False
            # First observation — insert.
            new_id = uuid4().hex
            self._insert_first_observation(new_id, request, content_hash)
            self._conn.execute("COMMIT")
            return new_id, True
        except sqlite3.IntegrityError as exc:
            # A racing insert of exactly this name: the lookup above reaches
            # every row of that name, key rows included.
            return self._winner_of_lost_insert(request.stored_name, exc), False
        except BaseException:
            # BaseException catches KeyboardInterrupt/SystemExit mid-transaction
            # so ROLLBACK fires before propagation.
            self._conn.execute("ROLLBACK")
            raise

    def _insert_first_observation(
        self, row_id: str, request: _NameRequest, content_hash: str
    ) -> None:
        """The new row at version 1, listed as a key when it is one. Caller
        holds the lock inside its transaction."""
        self._conn.execute(
            """
            INSERT INTO artifacts (id, name, version, content_hash, size_tokens,
                                   last_writer_id, updated_at)
            VALUES (?, ?, ?, ?, NULL, NULL, ?)
            """,
            (row_id, request.stored_name, 1, content_hash, time.time()),
        )
        if request.is_key:
            self._conn.execute(
                "INSERT INTO artifact_name_kinds (artifact_id, kind) VALUES (?, 'key')",
                (row_id,),
            )

    def _winner_of_lost_insert(self, parent_rel_path: str, exc: sqlite3.IntegrityError) -> str:
        """The row whose name the insert collided with, re-read after the
        rollback. Caller holds the lock inside the failed transaction.

        COR-04: a concurrent remove_artifact between ROLLBACK and re-fetch can
        leave the row absent; an explicit RuntimeError then says what happened
        instead of a bare "UNIQUE constraint failed" trace."""
        self._conn.execute("ROLLBACK")
        row = self._conn.execute(
            "SELECT id FROM artifacts WHERE name = ?", (parent_rel_path,)
        ).fetchone()
        if row is None:
            raise RuntimeError(
                f"resolve_or_register: lost INSERT race on {parent_rel_path!r} "
                "but the winning row was deleted before re-fetch. This "
                "indicates a concurrent remove_artifact running against the "
                "same name — caller should retry or treat the artifact as "
                f"absent. Original IntegrityError: {exc}"
            ) from exc
        return row[0]

    def _ensure_conflict_counters_table(self) -> None:
        """Create the conflict-counter table if absent (writer open only).

        Idempotent and outside the versioned migration chain by design (see
        the ``__init__`` call site): observability exhaust, not coordination
        state. Single DDL statement under autocommit; no explicit txn."""
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS conflict_counters (
                artifact_id  TEXT NOT NULL,
                agent_id     TEXT NOT NULL,
                reason       TEXT NOT NULL,
                count        INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (artifact_id, agent_id, reason)
            )
            """
        )

    def _ensure_foreign_write_tables(self) -> None:
        """Create the foreign-write detection tables if absent (writer open only).

        Three tables, matching the detector's three facts and R9's bound on what
        it may mutate.

        ``foreign_write_counters`` is ONE ROW PER ARTIFACT rather than one per
        (artifact, outcome). KTD10 drops the agent dimension the conflict
        counters carry, and KTD14 requires the last-counted disk hash to live in
        this table; a composite (artifact, outcome) key would replicate that
        single per-artifact fact across three rows and invite them to drift, so
        the outcome moves into a column each and the hash stays unique.

        ``foreign_write_observations`` is one row per coordinator run, not a
        single upserted marker: R12 asks whether the detector observed a
        particular SPAN, which a cumulative count cannot answer across a
        restart. Idempotent, single DDL statements under autocommit."""
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS foreign_write_counters (
                artifact_id           TEXT NOT NULL PRIMARY KEY,
                foreign_count         INTEGER NOT NULL DEFAULT 0,
                mediated_count        INTEGER NOT NULL DEFAULT 0,
                lag_suppressed_count  INTEGER NOT NULL DEFAULT 0,
                last_counted_hash     TEXT NOT NULL,
                last_counted_outcome  TEXT NOT NULL DEFAULT ''
            )
            """
        )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS foreign_write_observations (
                run_id           TEXT NOT NULL PRIMARY KEY,
                first_tick_unix  REAL NOT NULL,
                last_tick_unix   REAL NOT NULL,
                tick_count       INTEGER NOT NULL DEFAULT 0,
                covered_count    INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS foreign_write_uncoverable (
                run_id            TEXT NOT NULL PRIMARY KEY,
                reason            TEXT NOT NULL,
                observed_at_unix  REAL NOT NULL
            )
            """
        )

    def record_detection_tick(self, now_unix: float, *, covered_count: int = 0) -> None:
        """Record that the detector observed one tick in THIS observed interval.

        Written on every tick the poll completed, including a tick that found
        nothing — that is precisely what makes a later zero readable as zero. A
        tick whose poll RAISED must not reach here: an advancing count over a
        broken poll is the false-clean outcome the whole liveness row exists to
        prevent, so the caller records the tick only after the poll succeeded,
        and closes the interval when it did not.

        ``covered_count`` is how many artifacts were actually in scope. Without
        it a reader cannot tell a run that watched five hundred artifacts and
        found nothing from one that watched none, and those are very different
        answers to "was this period clean?".

        One statement, so no explicit transaction: the connection is opened
        autocommit, and this runs on every tick against the same lock and
        busy-timeout budget the request handlers share. Wrapping a lone
        statement would cost three sqlite round-trips per tick for no added
        atomicity."""
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO foreign_write_observations
                    (run_id, first_tick_unix, last_tick_unix, tick_count,
                     covered_count)
                VALUES (?, ?, ?, 1, ?)
                ON CONFLICT (run_id) DO UPDATE SET
                    last_tick_unix = excluded.last_tick_unix,
                    tick_count     = tick_count + 1,
                    covered_count  = MAX(covered_count, excluded.covered_count)
                """,
                (self._detection_run_id, now_unix, now_unix, covered_count),
            )

    def close_detection_run(self) -> None:
        """End the current observed interval and open a fresh one.

        Called when a tick failed. The interval a run row describes is read as
        continuously observed, so a run that ticked, went blind for a week, then
        ticked again would otherwise answer a coverage question for that whole
        week. Rotating the identity leaves the completed interval intact and
        lets the next success start a new one, so the hole is visible.

        Purely local: nothing is written until the next successful tick, so a
        coordinator that fails forever leaves no misleading row behind."""
        with self._lock:
            self._detection_run_id = uuid4().hex

    def record_detection_uncoverable(self, reason: str, now_unix: float) -> None:
        """Record that this run found nothing it could ever watch here.

        A THIRD table rather than a tick row or a column on one, because this is
        a third fact. An observation row means "the detector looked", and
        ``covers()`` reads a span of them as continuously watched; a row written
        here would make a workspace nothing ever polled answer a coverage
        question. A zero-tick row would be worse — the same claim with the
        evidence removed.

        One row per became-uncoverable transition, not per tick. The detector
        never stops polling; its caller gates this on the latch that gates the
        log, and closes that latch only once the note is durable — so a refused
        write (a locked store, no disk) is retried on the next tick. That retry
        lands on a FRESH run id: the caller closes the observed run before
        every attempt, and a close rotates the id. ``ON CONFLICT DO UPDATE``
        is therefore not the retry path. It is the sqlite counterpart of the
        in-memory twin's dict-key overwrite — an in-process re-call with no
        close between lands on the same id, and overwriting is cheaper than
        reasoning about whether one can happen. Single statement under
        autocommit, like every other write on this instrument."""
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO foreign_write_uncoverable
                    (run_id, reason, observed_at_unix)
                VALUES (?, ?, ?)
                ON CONFLICT (run_id) DO UPDATE SET
                    reason           = excluded.reason,
                    observed_at_unix = excluded.observed_at_unix
                """,
                (self._detection_run_id, reason, now_unix),
            )

    def detection_uncoverable(self) -> list[UncoverableRun]:
        """Runs that found no watchable workspace. Empty is a real answer.

        Absence of the table is tolerated on a READ-ONLY handle only, exactly as
        :meth:`detection_runs` does it: a store written before this shipped has
        no such table, and a read-only open never creates one. On a writer
        handle the table is created at open, so its absence is a fault in the
        store — reporting empty there would answer a question about the
        workspace with news about the schema."""
        with self._lock:
            try:
                rows = self._conn.execute(
                    "SELECT run_id, reason, observed_at_unix "
                    "FROM foreign_write_uncoverable ORDER BY observed_at_unix"
                ).fetchall()
            except sqlite3.OperationalError as exc:
                if self._read_only and "no such table" in str(exc):
                    return []
                raise
        return [
            UncoverableRun(
                run_id=run_id, reason=reason, observed_at_unix=float(observed_at)
            )
            for run_id, reason, observed_at in rows
        ]

    def record_foreign_write(
        self, artifact_id: UUID, outcome: str, disk_hash: str
    ) -> bool:
        """Count one newly observed on-disk content for ``artifact_id``.

        Returns ``True`` when the observation was counted and ``False`` when it
        was suppressed as already-counted. The gate is the edge trigger: git
        reports a path dirty against the index on EVERY invocation until it is
        staged and committed, and the canonical hash only advances on a mediated
        commit, so a level-triggered count would record one foreign edit on
        every tick for as long as it persists.

        The gate keys on content AND outcome. Content alone would freeze a
        classification that is allowed to change while the bytes do not: a
        mismatch suppressed as a commit-still-landing is re-examined once the
        window expires, and if no commit ever landed it becomes foreign. Keyed
        on content alone, that first benefit of the doubt would be permanent —
        the instrument would have recorded a real foreign write as benign and
        never revisited it.

        The suppressing values live HERE, in the detector's own table, never on
        ``artifacts.content_hash``: healing the comparand a safety check reads
        is the repeated defect this repo has already shipped three times."""
        column = _foreign_write_column(outcome)
        # One guarded upsert, no read-then-write: the WHERE clause on the
        # DO UPDATE arm turns a repeat of the same observation into a no-op, so
        # ``rowcount`` reports whether this observation was new. Same shape as
        # ``record_preemption_notice``'s guarded upsert. Single statement under
        # autocommit, so no explicit transaction and no read-modify-write
        # window for a concurrent tick to interleave into.
        with self._lock:
            cursor = self._conn.execute(
                f"""
                INSERT INTO foreign_write_counters
                    (artifact_id, {column}, last_counted_hash,
                     last_counted_outcome)
                VALUES (?, 1, ?, ?)
                ON CONFLICT (artifact_id) DO UPDATE SET
                    {column}             = {column} + 1,
                    last_counted_hash    = excluded.last_counted_hash,
                    last_counted_outcome = excluded.last_counted_outcome
                WHERE foreign_write_counters.last_counted_hash
                          != excluded.last_counted_hash
                   OR foreign_write_counters.last_counted_outcome
                          != excluded.last_counted_outcome
                """,
                (artifact_id.hex, disk_hash, outcome),
            )
        return cursor.rowcount > 0

    def artifacts_with_detection_edge(self) -> set[UUID]:
        """Artifacts currently holding an edge-gate value.

        Small by construction — only artifacts the detector has ever counted —
        so the caller can decide which clean artifacts need clearing without
        issuing a statement per clean artifact per tick."""
        with self._lock:
            try:
                rows = self._conn.execute(
                    "SELECT artifact_id FROM foreign_write_counters "
                    "WHERE last_counted_hash != ''"
                ).fetchall()
            except sqlite3.OperationalError as exc:
                if self._read_only and "no such table" in str(exc):
                    return set()
                raise
        return {UUID(hex=row[0]) for row in rows}

    def clear_detection_edges(self, artifact_ids: list[UUID]) -> None:
        """Re-arm detection for artifacts that are no longer diverging.

        Counts are untouched — this clears only the value that suppresses a
        repeat. An artifact reconciled back to the index has no live divergence,
        so holding its old content would make an identical later edit look
        already-counted and go unrecorded."""
        if not artifact_ids:
            return
        placeholders = ", ".join("?" for _ in artifact_ids)
        with self._lock:
            self._conn.execute(
                f"UPDATE foreign_write_counters "
                f"SET last_counted_hash = '', last_counted_outcome = '' "
                f"WHERE artifact_id IN ({placeholders})",
                [artifact_id.hex for artifact_id in artifact_ids],
            )

    def foreign_write_totals(self) -> dict[UUID, dict[str, int]]:
        """Return per-artifact detection counts, omitting zero buckets.

        Zero detections is an empty mapping — a reportable result, not an error.
        Tolerates a missing table ONLY on a read-only open of a store that
        predates the instrument; on a writer handle the ensure guarantees it, so
        an ``OperationalError`` there is a real failure and is re-raised."""
        # Name every column through the same mapping the write side uses, so a
        # reordering of either the outcome vocabulary or this SELECT cannot
        # silently transpose two labels — a positional zip would.
        outcomes = tuple(FOREIGN_WRITE_COLUMNS)
        selected = ", ".join(FOREIGN_WRITE_COLUMNS[name] for name in outcomes)
        with self._lock:
            try:
                rows = self._conn.execute(
                    f"SELECT artifact_id, {selected} FROM foreign_write_counters"
                ).fetchall()
            except sqlite3.OperationalError as exc:
                if self._read_only and "no such table" in str(exc):
                    return {}
                raise
        totals: dict[UUID, dict[str, int]] = {}
        for art_hex, *values in rows:
            counts = {
                name: value for name, value in zip(outcomes, values) if value
            }
            if counts:
                totals[UUID(hex=art_hex)] = counts
        return totals

    def detection_runs(self) -> list[DetectionRun]:
        """Return every recorded run interval, oldest first.

        An EMPTY list is the not-instrumented signal. It cannot be inferred from
        the table's absence: all three tables exist after any writer open, including
        one where ``sweep_interval_sec <= 0`` meant the sweep thread was never
        created and the detector never ran."""
        with self._lock:
            try:
                rows = self._conn.execute(
                    "SELECT run_id, first_tick_unix, last_tick_unix, tick_count, "
                    "covered_count FROM foreign_write_observations "
                    "ORDER BY first_tick_unix"
                ).fetchall()
            except sqlite3.OperationalError as exc:
                if self._read_only and "no such table" in str(exc):
                    return []
                raise
        return [
            DetectionRun(
                run_id=run_id,
                first_tick_unix=float(first),
                last_tick_unix=float(last),
                tick_count=int(count),
                covered_count=int(covered),
            )
            for run_id, first, last, count, covered in rows
        ]

    def _count_conflict_in_txn(
        self, artifact_id: UUID, agent_id: UUID, reason: str
    ) -> None:
        """Upsert one typed-deny count INSIDE the caller's open transaction.

        Must be issued before the branch's ``COMMIT`` so the increment commits
        atomically with the deny decision — a crash between deny and count can
        never leave the two disagreeing. (Guarantee-ladder U5 / R-4; durable so
        counts survive coordinator idle-shutdown respawns, KTD-9.)"""
        self._conn.execute(
            """
            INSERT INTO conflict_counters (artifact_id, agent_id, reason, count)
            VALUES (?, ?, ?, 1)
            ON CONFLICT (artifact_id, agent_id, reason)
            DO UPDATE SET count = count + 1
            """,
            (artifact_id.hex, agent_id.hex, reason),
        )

    def _fire_conflict_callbacks(
        self, artifact_id: UUID, agent_id: UUID, reason: str
    ) -> None:
        """Notify observers AFTER the counter upsert committed. Each call is
        exception-guarded: an observer crash never alters the typed outcome.
        A BaseException an observer deliberately lets through (e.g.
        KeyboardInterrupt) still reaches the outer handler, but the txn is
        already closed by then — the handler's ``in_transaction`` guard skips
        the now-moot ROLLBACK so the exception propagates cleanly instead of
        being shadowed by a "no transaction is active" error."""
        for callback in self.conflict_callbacks:
            try:
                callback(artifact_id, agent_id, reason)
            except Exception:  # noqa: BLE001 — observer isolation by design
                logger.exception("conflict callback raised; deny outcome unaffected")

    def conflict_outcome_totals(self) -> dict[tuple[UUID, UUID, str], int]:
        """Return the per-(artifact, agent, reason) typed-deny counts.

        Zero conflicts → an empty dict (zero is a reportable result). Tolerates
        a missing table ONLY on a read-only open of a pre-U5 db that never
        created it — reporting empty rather than raising. On a writer handle,
        ``_ensure_conflict_counters_table`` guarantees the table exists, so
        any ``OperationalError`` caught there is a real failure and is
        re-raised rather than silently swallowed."""
        # Read-under-lock convention (matches every sibling accessor on the
        # shared connection): an unlocked read could observe another thread's
        # uncommitted BEGIN IMMEDIATE upserts. RLock, so re-entrant callers
        # cannot deadlock.
        with self._lock:
            try:
                rows = self._conn.execute(
                    "SELECT artifact_id, agent_id, reason, count FROM conflict_counters"
                ).fetchall()
            except sqlite3.OperationalError as exc:
                if self._read_only and "no such table" in str(exc):
                    return {}
                raise
            return {
                (UUID(hex=art_hex), UUID(hex=agent_hex), reason): count
                for art_hex, agent_hex, reason, count in rows
            }

    def _deny(
        self, artifact_id: UUID, agent_id: UUID, detail: ConflictDetail
    ) -> ConflictDetail:
        """One typed deny: count it inside the open txn, COMMIT so the count
        lands atomically with the decision, fire observers only after the txn
        closes, and hand back the ConflictDetail. The caller builds ``detail``,
        pair included, from the decision's own read before this runs, so the
        read pair -> build -> count -> COMMIT -> fire -> return ordering holds
        and an observer re-entering after COMMIT cannot tear the pair. That
        ordering is a correctness invariant; single-sourced here so the three
        commit_cas branches cannot drift apart."""
        self._count_conflict_in_txn(artifact_id, agent_id, detail.reason)
        self._conn.execute("COMMIT")
        self._fire_conflict_callbacks(artifact_id, agent_id, detail.reason)
        return detail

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
        """Atomic optimistic-concurrency compare-and-swap commit (plan Unit 2,
        R1/R2/R4/R5/R8). Models :meth:`resolve_or_register`: one
        ``BEGIN IMMEDIATE`` under one lock acquisition does the entire
        version-check → discriminate → conditional-mutate sequence, so two
        cross-process OCC writers cannot both win the same version.

        Three-outcome discrimination (the version check PRECEDES the holder
        check so a just-committed winner's MODIFIED state never mis-fires
        ``other_holder`` for the loser):

        - ``expected_version > current`` → :class:`CasCorruption` (impossible
          from an honest single coordinator; service raises ``CoherenceError``).
          No mutation.
        - ``expected_version < current`` → ``ConflictDetail("version_mismatch")``.
          No mutation. (Two OCC writers — both SHARED — are arbitrated here.)
        - version matches **and** another agent holds M/E (a *pessimistic*
          peer; the OCC writer itself is S/I and does not count) →
          ``ConflictDetail("other_holder")``. No mutation.
        - else (version matches, no other M/E holder) → **WIN**: bump version
          to ``current + 1``, write ``content_hash`` + ``last_writer_id``,
          transition the committer S/I → SHARED, invalidate every non-INVALID
          peer to INVALID. Returns ``(updated_artifact, invalidated_agent_ids)``.

        The committer ends **SHARED, not MODIFIED**: an OCC writer is optimistic
        and never acquired EXCLUSIVE, so it holds no grant — SHARED is the honest
        end-state, and it keeps the same agent's subsequent commit_cas repeatable
        (a sticky MODIFIED would trip the service's D4 "M/E callers use commit()"
        precondition). ``size_tokens=None`` PRESERVES the persisted value (the
        cross-process path always passes None), matching the in-memory registry.

        The committer's bookkeeping and the per-peer invalidation are INLINED as
        raw SQL — :meth:`set_agent_state` opens its own ``BEGIN IMMEDIATE`` and
        cannot be called nested. This reproduces ``set_agent_state``'s contract
        for the participants it touches: SHARED is not in M∪E, so the committer's
        ``granted_at_tick`` is left untouched (preserved; no acquire) and its
        reclaim slot is NOT cleared, while a peer leaving M∪E drops its
        ``granted_at_tick`` slot; plus the mutation-then-log + ``_seq`` rollback
        invariant and the ``state_log`` emit per transition (KTD-13: compare on
        version, never content bytes).

        ``content`` is the winning body. KTD-13 still governs ``get_content``
        (the ``artifacts`` table persists no body; ``get_content`` returns
        ``b""``) and the content-hash remains the staleness source of truth —
        but with retention active the WIN captures ``content`` under
        ``next_version`` in ``artifact_versions``, atomically in this txn.
        ``content=None`` SKIPS the capture (mirror of the in-memory fix: the old
        path would have stored the stale OLD body under the NEW version — a
        latent history-poisoning bug; now an unsupplied body means no snapshot,
        and a later read of ``next_version`` misses). An embedder following the
        KTD-13 cross-process discipline (``content=None`` on every OCC commit)
        therefore gets NO durable capture — retention is inert for that workload
        by design.
        """
        call = _CasCall(
            artifact_id=artifact_id,
            agent_id=agent_id,
            expected_version=expected_version,
            content_hash=content_hash,
            size_tokens=size_tokens,
            content=content,
            tick=tick,
            trigger=trigger,
        )
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            return self._commit_cas_in_txn(call)

    def _commit_cas_in_txn(self, call: _CasCall) -> CasResult:
        """The compare-and-swap legs and the win, inside the caller's open
        ``BEGIN IMMEDIATE``.

        The caller holds ``self._lock`` and has just begun the transaction;
        this ends it on every path: ``COMMIT`` on a win, on each typed deny
        (through :meth:`_deny`, which counts it and then fires the conflict
        callbacks) and on corruption, and ``ROLLBACK`` with the ``_seq``
        rollback on any raise. The name read for the returned artifact runs
        after the ``COMMIT``, still under the lock. One body serves
        :meth:`commit_cas` and :meth:`commit_cas_if_basis`, so the commit a
        basis admits is exactly the commit ``commit_cas`` makes.
        """
        artifact_id, agent_id = call.artifact_id, call.agent_id
        expected_version, content_hash = call.expected_version, call.content_hash
        size_tokens, content = call.size_tokens, call.content
        tick, trigger = call.tick, call.trigger
        # Track every _seq increment in this call so the outer
        # BaseException handler can roll them ALL back if COMMIT (or any
        # later step) fails — mirrors set_agent_state's COR-02 contract,
        # generalized to the multiple emissions one CAS can produce.
        seq_incremented_count = 0
        try:
            version_row = self._conn.execute(
                _DECISION_SNAPSHOT_SQL, (agent_id.hex, artifact_id.hex)
            ).fetchone()
            if version_row is None:
                raise KeyError(f"artifact {artifact_id} not in registry")
            current, current_size_tokens, owner_gen, read_gen = version_row
            generation_pair = (read_gen, owner_gen)

            # 3-outcome discrimination. Each ConflictDetail branch resolves
            # via _deny (U5 instrumentation; see its docstring for the
            # count -> COMMIT -> fire ordering); corruption COMMITs a
            # genuinely read-only txn (corruption is not one of the three
            # counted reasons).
            if expected_version > current:
                self._conn.execute("COMMIT")
                return CasCorruption(current_version=current)
            if expected_version < current:
                return self._deny(
                    artifact_id,
                    agent_id,
                    refusal_with_generation_pair("version_mismatch", current, generation_pair),
                )
            # Version matches. Holder check is the OCC-vs-pessimistic guard;
            # exclude the committer itself (it is S/I, but be defensive).
            other_holder = self._conn.execute(
                """
                SELECT 1 FROM agent_states
                WHERE artifact_id = ? AND agent_id != ? AND state IN (?, ?)
                LIMIT 1
                """,
                (
                    artifact_id.hex,
                    agent_id.hex,
                    MESIState.MODIFIED.name,
                    MESIState.EXCLUSIVE.name,
                ),
            ).fetchone()
            if other_holder is not None:
                return self._deny(
                    artifact_id, agent_id, refusal_with_generation_pair("other_holder", current, generation_pair)
                )

            # Read-generation fence: reject a committer whose CAPTURED
            # read-claim was superseded by a sweep reclamation (a reclaimed
            # M/E holder kept its stale read_generation -- version unchanged,
            # no other M/E holder, so version-CAS cannot catch it). An ABSENT
            # read_generation (missing row or NULL) means a plain OCC writer
            # that never established a fence claim -- version-CAS protects it,
            # so admit. Strict->; equality admits. Server-side, no signature
            # change.
            if read_gen is not None and read_gen < owner_gen:
                return self._deny(
                    artifact_id,
                    agent_id,
                    refusal_with_generation_pair("stale_read_generation", current, generation_pair),
                )

            # ---- WIN: mutate atomically ----
            next_version = current + 1
            # Preserve the persisted size_tokens when the caller passes None
            # (the cross-process / coordinator-server path always does) —
            # matches the in-memory registry, where a None arg keeps the
            # prior value rather than NULLing it. Without this, every
            # cross-process OCC commit would silently zero size_tokens.
            resolved_size_tokens = (
                current_size_tokens if size_tokens is None else size_tokens
            )
            self._conn.execute(
                """
                UPDATE artifacts
                SET version = ?, content_hash = ?, size_tokens = ?,
                    last_writer_id = ?, updated_at = ?
                WHERE id = ?
                """,
                (
                    next_version,
                    content_hash,
                    resolved_size_tokens,
                    agent_id.hex,
                    time.time(),
                    artifact_id.hex,
                ),
            )

            # Invalidate every non-INVALID peer (inlined; cannot call
            # set_agent_state). Read the peers first so we can both emit a
            # per-peer state_log entry and return the id list for the
            # service's InvalidationSignal construction.
            peer_rows = self._conn.execute(
                """
                SELECT agent_id, state, granted_at_tick FROM agent_states
                WHERE artifact_id = ? AND agent_id != ? AND state != ?
                """,
                (artifact_id.hex, agent_id.hex, MESIState.INVALID.name),
            ).fetchall()
            invalidated: list[UUID] = []
            for peer_hex, peer_state_name, peer_granted in peer_rows:
                peer_from = MESIState[peer_state_name]
                # A peer leaving M∪E drops its granted_at_tick slot
                # (set_agent_state's "prev_in_me and not new_in_me" branch).
                peer_in_me = peer_from in _M_OR_E_STATES
                new_granted = None if peer_in_me else peer_granted
                self._conn.execute(
                    """
                    UPDATE agent_states
                    SET state = ?, granted_at_tick = ?
                    WHERE artifact_id = ? AND agent_id = ?
                    """,
                    (
                        MESIState.INVALID.name,
                        new_granted,
                        artifact_id.hex,
                        peer_hex,
                    ),
                )
                seq_incremented_count += self._emit_state_log(
                    artifact_id=artifact_id,
                    agent_id=UUID(hex=peer_hex),
                    from_state=peer_from,
                    to_state=MESIState.INVALID,
                    trigger=trigger,
                    tick=tick,
                    version=next_version,
                    content_hash=None,
                )
                invalidated.append(UUID(hex=peer_hex))

            # Transition the committer S/I → SHARED. An OCC writer holds NO
            # grant (it is optimistic — it never acquired EXCLUSIVE), so the
            # honest end-state is SHARED, NOT MODIFIED. A sticky MODIFIED
            # grant would make the SAME agent's next commit_cas/write_cas hit
            # the service D4 precondition (which rejects M/E callers) and hard-
            # fail; ending SHARED keeps OCC writes repeatable. SHARED is not
            # in M∪E, so this is NOT an acquire: do NOT set granted_at_tick to
            # ``tick`` and do NOT clear the reclaim slot (mirror
            # set_agent_state's non-M/E branch — preserve prior granted_at,
            # leave reclaim columns untouched). A fresh S/I committer holds no
            # grant slot, so the preserved value is None either way.
            committer_row = self._conn.execute(
                "SELECT state, granted_at_tick FROM agent_states "
                "WHERE artifact_id = ? AND agent_id = ?",
                (artifact_id.hex, agent_id.hex),
            ).fetchone()
            committer_from = (
                MESIState[committer_row[0]] if committer_row else MESIState.INVALID
            )
            # SB-10 R6/R7 (KTD4 first layer): the WIN advances the WRITER's
            # last_observed_version to next_version atomically in this txn
            # — it produced (and therefore observed) the new version's
            # bytes. Peers going INVALID above keep their prior value.
            if committer_row is None:
                self._conn.execute(
                    """
                    INSERT INTO agent_states (artifact_id, agent_id, state, granted_at_tick,
                                              last_reclaim_trigger, last_reclaim_tick,
                                              last_observed_version)
                    VALUES (?, ?, ?, NULL, NULL, NULL, ?)
                    """,
                    (artifact_id.hex, agent_id.hex, MESIState.SHARED.name, next_version),
                )
            else:
                # Preserve granted_at_tick (None for an S/I committer); the
                # reclaim columns are NOT touched — exactly set_agent_state's
                # "neither new nor prev in M∪E" path.
                prior_granted_at = committer_row[1]
                self._conn.execute(
                    """
                    UPDATE agent_states
                    SET state = ?, granted_at_tick = ?, last_observed_version = ?
                    WHERE artifact_id = ? AND agent_id = ?
                    """,
                    (MESIState.SHARED.name, prior_granted_at, next_version,
                     artifact_id.hex, agent_id.hex),
                )
            seq_incremented_count += self._emit_state_log(
                artifact_id=artifact_id,
                agent_id=agent_id,
                from_state=committer_from,
                to_state=MESIState.SHARED,
                trigger=trigger,
                tick=tick,
                version=next_version,
                content_hash=content_hash,
            )

            # Durable capture of the WINNING body under next_version, INSIDE
            # this txn (crash-atomic with the version bump). content=None
            # SKIPS capture (the in-memory parity fix): an unsupplied body
            # leaves next_version with no snapshot rather than poisoning it
            # with the stale OLD body. The non-OSError escape window (binding
            # a large bytes/str into the INSERT) is covered by the outer
            # BaseException ROLLBACK below.
            if self._retain_versions and content is not None:
                self._capture_version_sql(artifact_id, next_version, content)

            self._conn.execute("COMMIT")
            # COMMIT succeeded — _seq durably persisted; suppress rollback.
            seq_incremented_count = 0
        except BaseException:
            # BaseException (not Exception) so KeyboardInterrupt/SystemExit
            # mid-transaction still ROLLBACK before propagating — the same
            # idiom every mutating method here uses.
            if self._conn.in_transaction:
                # A deny branch above may have already COMMITted before
                # this raise (e.g. KeyboardInterrupt inside an observer
                # callback); a ROLLBACK with no open txn would itself
                # raise and shadow the real exception.
                self._conn.execute("ROLLBACK")
            # Roll the in-memory _seq back to match the rolled-back DB so
            # the next successful emission does not leave a phantom gap.
            if seq_incremented_count:
                self._seq -= seq_incremented_count
            raise

        updated = Artifact(
            id=artifact_id,
            name=self._artifact_name(artifact_id),
            version=next_version,
            content_hash=content_hash,
            size_tokens=resolved_size_tokens,
        )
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
        """See :meth:`RegistryBase.commit_cas_if_basis`.

        One ``BEGIN IMMEDIATE`` holds the store's write lock from the basis
        compare (:meth:`_compare_basis`) through the target's compare-and-swap,
        so a writer on another handle to this store cannot commit between
        them; the registry lock alone would hold off only this handle's
        writers. A moved basis ends the transaction with an explicit
        ``ROLLBACK`` before any compare-and-swap leg, so nothing is written or
        counted and no conflict callback fires; an unchanged one goes to the
        body :meth:`commit_cas` runs, which ends the transaction itself."""
        comparands = basis_comparands(basis, artifact_id, expected_version)
        call = _CasCall(
            artifact_id=artifact_id,
            agent_id=agent_id,
            expected_version=expected_version,
            content_hash=content_hash,
            size_tokens=size_tokens,
            content=content,
            tick=tick,
            trigger=trigger,
        )
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                moved = self._compare_basis(comparands)
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
            if moved:
                self._conn.execute("ROLLBACK")
                return BasisMoved(moved=moved)
            return self._commit_cas_in_txn(call)

    def _compare_basis(self, comparands: Mapping[UUID, int]) -> dict[UUID, int | None]:
        """The basis compare step, inside the caller's open transaction: every
        comparand whose current version is not the expected one, ``None`` for
        one with no row. Read by the statement :meth:`basis_rows` runs.
        Modeled in ``formal/tla/BasisGate.tla``: a change here re-runs its
        recipes 20-25."""
        rows = self._select_basis_rows([artifact_id.hex for artifact_id in comparands], [])
        current = {UUID(hex=row_id): version for row_id, _name, version, _hash in rows}
        return moved_basis_ids(comparands, current)

    def _select_basis_rows(
        self, row_ids: Sequence[str], names: Sequence[str]
    ) -> list[tuple[str, str, int, str]]:
        """The one statement a basis is read with: ``(id, name, version,
        content_hash)`` of every row whose id (hex) or exact name is listed,
        each row once. The caller holds the lock and has kept the lists within
        the statement cap."""
        clauses = []
        if row_ids:
            clauses.append(f"id {_in_clause(row_ids)}")
        if names:
            clauses.append(f"name {_in_clause(names)}")
        if not clauses:
            return []
        return self._conn.execute(
            f"SELECT id, name, version, content_hash FROM artifacts WHERE {' OR '.join(clauses)}",
            (*row_ids, *names),
        ).fetchall()

    def _select_owner_generations(self, row_ids: Sequence[str]) -> dict[UUID, int]:
        """The owner generation of every row whose id (hex) is listed. The
        caller holds the lock and has kept the list within the statement
        cap, as :meth:`basis_rows` does for the rows it came from."""
        if not row_ids:
            return {}
        rows = self._conn.execute(
            f"SELECT id, owner_generation FROM artifacts WHERE id {_in_clause(row_ids)}",
            tuple(row_ids),
        ).fetchall()
        return {UUID(hex=row_id): generation for row_id, generation in rows}

    def _has_recorded_content(self, artifact_id: UUID) -> bool:
        """Whether the row is past its registration: a commit moved it, or a
        first read recorded content at version 1. Caller holds the lock."""
        version, content_hash = self._conn.execute(
            "SELECT version, content_hash FROM artifacts WHERE id = ?", (artifact_id.hex,)
        ).fetchone()
        return version > 1 or bool(content_hash)

    def commit_all(
        self,
        agent_id: UUID,
        writes: "Mapping[UUID, CommitAllEntry]",
        *,
        tick: int = 0,
        trigger: str = "commit_all",
    ) -> "MultiCommitResult | MultiCommitConflict | CasCorruption":
        """Atomic multi-artifact publish (SB-18 / commit_all, Unit 2) — sqlite
        parity with :meth:`ArtifactRegistry.commit_all`.

        One ``BEGIN IMMEDIATE`` under one lock does CHECK-all → (bail with NO
        mutation on any conflict) → apply-all → ``COMMIT``, so the transaction
        gives all-or-nothing for free: a mid-apply raise ``ROLLBACK``s to zero
        (the total apply). This is a genuinely new atomic multi-row registry op,
        **NOT a loop of** :meth:`commit_cas`.

        Outcomes (typed returns, never raised for a normal conflict): any member
        corrupt (``expected_version > current``) → :class:`CasCorruption` (the
        whole batch aborts; the service maps it to ``CoherenceError``); else any
        member a retry-eligible conflict → :class:`MultiCommitConflict` naming
        EVERY failing member's :class:`ConflictDetail`; else WIN →
        :class:`MultiCommitResult` (``versions`` per member + the aggregated
        ``invalidated`` peer set, which the service publishes to the event bus
        AFTER the ``COMMIT`` — never mid-batch).
        """
        if not writes:
            raise ValueError("commit_all requires a non-empty write-set")
        self._guard_writable()
        with self._lock:
            seq_incremented_count = 0
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                # ---- CHECK: every member, no mutation (all-or-nothing) ----
                conflicts: dict[UUID, ConflictDetail] = {}
                current_by: dict[UUID, tuple[int, Any]] = {}
                for art_id, entry in writes.items():
                    row = self._conn.execute(
                        _DECISION_SNAPSHOT_SQL, (agent_id.hex, art_id.hex)
                    ).fetchone()
                    if row is None:
                        raise KeyError(f"artifact {art_id} not in registry")
                    current, size_tokens, owner_gen, read_gen = row
                    generation_pair = (read_gen, owner_gen)
                    current_by[art_id] = (current, size_tokens)
                    if entry.expected_version > current:
                        self._conn.execute("COMMIT")  # nothing mutated
                        return CasCorruption(current_version=current)
                    if entry.expected_version < current or (
                        entry.must_be_new and self._has_recorded_content(art_id)
                    ):
                        conflicts[art_id] = refusal_with_generation_pair("version_mismatch", current, generation_pair)
                        continue
                    other_holder = self._conn.execute(
                        "SELECT 1 FROM agent_states WHERE artifact_id = ? AND agent_id != ? "
                        "AND state IN (?, ?) LIMIT 1",
                        (art_id.hex, agent_id.hex, MESIState.MODIFIED.name, MESIState.EXCLUSIVE.name),
                    ).fetchone()
                    if other_holder is not None:
                        conflicts[art_id] = refusal_with_generation_pair("other_holder", current, generation_pair)
                        continue
                    if read_gen is not None and read_gen < owner_gen:
                        conflicts[art_id] = refusal_with_generation_pair(
                            "stale_read_generation", current, generation_pair
                        )
                        continue

                if conflicts:
                    # Count each failing member atomically with the aggregate
                    # deny (U5); this is the txn's only mutation.
                    for art_id, detail in conflicts.items():
                        self._count_conflict_in_txn(art_id, agent_id, detail.reason)
                    self._conn.execute("COMMIT")
                    for art_id, detail in conflicts.items():
                        self._fire_conflict_callbacks(art_id, agent_id, detail.reason)
                    return MultiCommitConflict(per_artifact=dict(conflicts))

                # ---- WIN: apply every member atomically in this one txn ----
                invalidated: dict[UUID, list[UUID]] = {}
                versions: dict[UUID, int] = {}
                for art_id, entry in writes.items():
                    current, current_size_tokens = current_by[art_id]
                    member_invalidated: list[UUID] = []
                    next_version = current + 1
                    resolved_size = (
                        current_size_tokens if entry.size_tokens is None else entry.size_tokens
                    )
                    self._conn.execute(
                        "UPDATE artifacts SET version = ?, content_hash = ?, size_tokens = ?, "
                        "last_writer_id = ?, updated_at = ? WHERE id = ?",
                        (next_version, entry.content_hash, resolved_size, agent_id.hex,
                         time.time(), art_id.hex),
                    )
                    peer_rows = self._conn.execute(
                        "SELECT agent_id, state, granted_at_tick FROM agent_states "
                        "WHERE artifact_id = ? AND agent_id != ? AND state != ?",
                        (art_id.hex, agent_id.hex, MESIState.INVALID.name),
                    ).fetchall()
                    for peer_hex, peer_state_name, peer_granted in peer_rows:
                        peer_from = MESIState[peer_state_name]
                        new_granted = None if peer_from in _M_OR_E_STATES else peer_granted
                        self._conn.execute(
                            "UPDATE agent_states SET state = ?, granted_at_tick = ? "
                            "WHERE artifact_id = ? AND agent_id = ?",
                            (MESIState.INVALID.name, new_granted, art_id.hex, peer_hex),
                        )
                        seq_incremented_count += self._emit_state_log(
                            artifact_id=art_id, agent_id=UUID(hex=peer_hex), from_state=peer_from,
                            to_state=MESIState.INVALID, trigger=trigger, tick=tick,
                            version=next_version, content_hash=None,
                        )
                        member_invalidated.append(UUID(hex=peer_hex))
                    if member_invalidated:
                        invalidated[art_id] = member_invalidated
                    committer_row = self._conn.execute(
                        "SELECT state, granted_at_tick FROM agent_states "
                        "WHERE artifact_id = ? AND agent_id = ?",
                        (art_id.hex, agent_id.hex),
                    ).fetchone()
                    committer_from = (
                        MESIState[committer_row[0]] if committer_row else MESIState.INVALID
                    )
                    # SB-10 R6/R7 (KTD4 first layer): each member's WIN advances
                    # the WRITER's last_observed_version to that member's
                    # next_version in this same txn; invalidated peers keep theirs.
                    if committer_row is None:
                        self._conn.execute(
                            "INSERT INTO agent_states (artifact_id, agent_id, state, granted_at_tick, "
                            "last_reclaim_trigger, last_reclaim_tick, last_observed_version) "
                            "VALUES (?, ?, ?, NULL, NULL, NULL, ?)",
                            (art_id.hex, agent_id.hex, MESIState.SHARED.name, next_version),
                        )
                    else:
                        self._conn.execute(
                            "UPDATE agent_states SET state = ?, granted_at_tick = ?, "
                            "last_observed_version = ? "
                            "WHERE artifact_id = ? AND agent_id = ?",
                            (MESIState.SHARED.name, committer_row[1], next_version,
                             art_id.hex, agent_id.hex),
                        )
                    seq_incremented_count += self._emit_state_log(
                        artifact_id=art_id, agent_id=agent_id, from_state=committer_from,
                        to_state=MESIState.SHARED, trigger=trigger, tick=tick,
                        version=next_version, content_hash=entry.content_hash,
                    )
                    if self._retain_versions and entry.content is not None:
                        self._capture_version_sql(art_id, next_version, entry.content)
                    versions[art_id] = next_version

                self._conn.execute("COMMIT")
                seq_incremented_count = 0
            except BaseException:
                if self._conn.in_transaction:
                    # A deny branch above may have already COMMITted before
                    # this raise (e.g. KeyboardInterrupt inside an observer
                    # callback); a ROLLBACK with no open txn would itself
                    # raise and shadow the real exception.
                    self._conn.execute("ROLLBACK")
                if seq_incremented_count:
                    self._seq -= seq_incremented_count
                raise

            return MultiCommitResult(
                versions=versions,
                invalidated={art: tuple(peers) for art, peers in invalidated.items()},
            )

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
        """Emit one ``state_log`` entry for a transition that already happened
        inside the CALLER's open ``BEGIN IMMEDIATE``. Returns 1 if ``_seq`` was
        bumped (so the caller can roll it back on a later failure), 0 otherwise.

        Reproduces the mutation-then-log + ``_seq`` rollback invariant from
        :meth:`set_agent_state` for the inlined CAS region: ``_seq`` is reserved
        on success, and if the callback raises we decrement and re-raise so the
        caller's ``ROLLBACK`` leaves no phantom gap. Caller holds the lock and
        an open transaction.
        """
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
        self._conn.execute(
            "UPDATE registry_meta SET value = ? WHERE key = 'sequence_number'",
            (str(self._seq),),
        )
        return 1

    def _artifact_name(self, artifact_id: UUID) -> str:
        """Read the artifact's name inside the caller's open transaction."""
        row = self._conn.execute(
            "SELECT name FROM artifacts WHERE id = ?", (artifact_id.hex,)
        ).fetchone()
        if row is None:  # pragma: no cover - guarded by caller's earlier SELECT
            raise KeyError(f"artifact {artifact_id} not in registry")
        return row[0]

    def artifacts_held_by_agent(
        self, agent_id: UUID, states: Iterable[MESIState]
    ) -> list[UUID]:
        """KTD-11 session-stop release iteration: return artifacts where the
        given agent holds any of the listed MESI states. Used by Unit 4's
        ``/hooks/session-stop`` handler to enumerate uncommitted grants for
        release via :meth:`CoordinatorService.release_to_reader`."""
        state_names = [s.name for s in states]
        if not state_names:
            return []
        placeholders = ",".join("?" * len(state_names))
        with self._lock:
            rows = self._conn.execute(
                f"""
                SELECT artifact_id FROM agent_states
                WHERE agent_id = ? AND state IN ({placeholders})
                """,
                (agent_id.hex, *state_names),
            ).fetchall()
        return [UUID(hex=r[0]) for r in rows]

    def lookup_artifact_id_by_name(
        self,
        parent_rel_path: str,
        *,
        key: str | None = None,
        disk_spelling: str | None = None,
        name_kind: NameKind = "file",
    ) -> UUID | None:
        """Read-only lookup of the row a name reaches, by the rules
        :meth:`resolve_or_register` uses: a key exactly, a file name through
        the fold index when it is built (``key``, or the key of
        ``parent_rel_path``), otherwise exactly as given.

        ``disk_spelling`` is the one register takes: a key the index has no
        bucket for is then looked up under the name a new row would take, so a
        key row named exactly like the disk spelling, which register's insert
        would collide with and return, is found here too."""
        with self._lock:
            request = _stored_as(self._name_request(parent_rel_path, key, name_kind), disk_spelling)
            row_id = self._find_row_id(request)
        return None if row_id is None else UUID(hex=row_id)

    def artifact_names_under_prefix(self, prefix: str) -> list[str]:
        """Return tracked-artifact paths registered under a directory prefix.

        Used by ``/hooks/pre-grep`` (v0.1.1 KTD-N) to find tracked artifacts
        a Grep operation would scan. Prefix matching uses SQL ``LIKE`` with
        ``escape`` to defang any ``%``/``_`` wildcards in the operator-
        supplied search root. Empty/``.``/``./`` prefix returns all
        registered artifacts (Grep over workspace root).

        On a disk that folds names (the fold index built under ``caseless``
        or ``nfd``), instead every file row whose fold key is the prefix's or
        lies under it, once per key: the key's lowest-rowid row, the one every
        other lookup reaches, sorted by UTF-8 bytes. Key rows are not listed.
        """
        with self._lock:
            index = self._fold_index
            if index is not None and index.profile != "none":
                return self._indexed_names_under(prefix, index)
            return self._names_like_prefix(prefix)

    def _names_like_prefix(self, prefix: str) -> list[str]:
        """The SQL prefix match. Caller holds the lock."""
        # Normalize prefix. Treat empty / "." / "./" as "all artifacts".
        if prefix in ("", ".", "./"):
            rows = self._conn.execute("SELECT name FROM artifacts").fetchall()
            return [r[0] for r in rows]
        # Strip trailing slash; ensure we don't accidentally claim
        # "docs/specs-internal/" as a child of "docs/specs/".
        normalized = prefix.rstrip("/") + "/"
        # Escape SQL LIKE wildcards.
        escaped = normalized.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        pattern = escaped + "%"
        exact_match = prefix.rstrip("/")
        # The LIKE-prefix query and the exact-match query are one
        # UNION under one lock hold, so a concurrent delete cannot tear the
        # result set between them.
        rows = self._conn.execute(
            """
            SELECT name FROM artifacts WHERE name LIKE ? ESCAPE '\\'
            UNION
            SELECT name FROM artifacts WHERE name = ?
            """,
            (pattern, exact_match),
        ).fetchall()
        return [r[0] for r in rows]

    def _indexed_names_under(self, prefix: str, index: _FoldIndex) -> list[str]:
        """Each bucket's head under ``prefix``. Caller holds the lock."""
        # Folding is per segment, so a key under the root's key starts with it and "/".
        root_key = index_key_of(tidy_path(prefix).rstrip("/"), index.profile)
        buckets = [
            ids for key, ids in index.by_key.items()
            if not root_key or key == root_key or key.startswith(f"{root_key}/")
        ]
        wanted = [row_id for ids in buckets for row_id in ids]
        # Past about half the indexed rows, one scan of the store costs less
        # than a lookup per row (measured at 50k rows).
        scan = 2 * len(wanted) > len(index.key_by_id)
        names_by_id = self._names_by_id(None if scan else wanted)
        heads: list[str] = []
        for ids in buckets:
            # A head gone from the store gives way to the bucket's next row.
            head = next((row_id for row_id in ids if row_id in names_by_id), None)
            if head is not None:
                heads.append(names_by_id[head])
        return sorted(heads, key=lambda name: name.encode("utf-8"))

    def _names_by_id(self, row_ids: list[str] | None) -> dict[str, str]:
        """Stored names by row id: of ``row_ids``, or of every row given None.
        Caller holds the lock."""
        if row_ids is None:
            return dict(self._conn.execute("SELECT id, name FROM artifacts").fetchall())
        names: dict[str, str] = {}
        for start in range(0, len(row_ids), _NAMES_PER_QUERY):
            batch = row_ids[start : start + _NAMES_PER_QUERY]
            names.update(
                self._conn.execute(
                    f"SELECT id, name FROM artifacts WHERE id {_in_clause(batch)}", batch
                ).fetchall()
            )
        return names

    # ------------------------------------------------------------------
    # One identity per file: the fold index, key rows, the start merge
    # ------------------------------------------------------------------

    def build_fold_index(self, profile: FoldProfile) -> list[FoldBucket]:
        """Key file rows by ``profile``: every row not listed as a key, in
        rowid order, once, under the fold of its stored name. Called once per
        start, after the merge, by a coordinator that holds the single-writer
        lock; until then names stay exact. Returns each key several file rows
        share (a bucket)."""
        with self._lock:
            index = _FoldIndex(profile=profile, by_key={}, key_by_id={})
            for row in self._file_rows_for_fold():
                index.add(row.id.hex, row.name)
            self._fold_index = index
            return [
                FoldBucket(key=key, ids=tuple(UUID(hex=row_id) for row_id in ids))
                for key, ids in index.by_key.items()
                if len(ids) > 1
            ]

    @property
    def fold_index_profile(self) -> FoldProfile | None:
        """The profile the fold index keys by, or None while names are exact."""
        with self._lock:
            return None if self._fold_index is None else self._fold_index.profile

    def file_rows_for_fold(self) -> list[FoldRow]:
        """Every row not listed as a key, lowest rowid first. Rowid order is
        insertion order: no AUTOINCREMENT, no VACUUM."""
        with self._lock:
            return self._file_rows_for_fold()

    def _file_rows_for_fold(self) -> list[FoldRow]:
        rows = self._conn.execute(
            "SELECT rowid, id, name FROM artifacts "
            "WHERE id NOT IN (SELECT artifact_id FROM artifact_name_kinds) ORDER BY rowid"
        ).fetchall()
        return [FoldRow(rowid=row[0], id=UUID(hex=row[1]), name=row[2]) for row in rows]

    def fold_bucket_peers(self, artifact_id: UUID) -> list[UUID]:
        """The other rows of the artifact's fold bucket (spellings of one file
        a merge left apart), lowest rowid first; empty without the index or
        when the artifact's key has one row."""
        with self._lock:
            index = self._fold_index
            key = None if index is None else index.key_by_id.get(artifact_id.hex)
            if index is None or key is None:
                return []
            return [UUID(hex=row_id) for row_id in index.by_key[key] if row_id != artifact_id.hex]

    def _name_request(self, name: str, key: str | None, name_kind: NameKind) -> _NameRequest:
        """How ``name`` is looked up and stored. Caller holds the lock."""
        index = self._fold_index
        if name_kind == "key" or index is None:
            return _NameRequest(name, None, is_key=name_kind == "key")
        fold = key if key is not None else index_key_of(name, index.profile)
        return _NameRequest(tidy_path(name), fold, is_key=False)

    def _find_row_id(self, request: _NameRequest) -> str | None:
        """The request's row id, or None. Caller holds the lock.

        A file request the index has no bucket for is then looked up exactly:
        a key row of the same exact name is not indexed, yet the insert would
        collide with it and register would return it, so lookup must too."""
        if request.index_key is not None:
            row_id = self._indexed_row_id(request.index_key)
            if row_id is not None:
                return row_id
        row = self._conn.execute(
            "SELECT id FROM artifacts WHERE name = ?", (request.stored_name,)
        ).fetchone()
        return None if row is None else row[0]

    def _indexed_row_id(self, key: str) -> str | None:
        """The lowest-rowid row of ``key``'s bucket. Each hit is re-read by id,
        inside the caller's transaction when it has one, and a row no longer in
        the store leaves the index, so the lookup moves on to the bucket's next
        row or misses. Caller holds the lock."""
        index = self._fold_index
        for row_id in list(index.by_key.get(key, ())) if index is not None else ():
            if self._conn.execute("SELECT 1 FROM artifacts WHERE id = ?", (row_id,)).fetchone():
                return row_id
            index.forget(row_id)
        return None

    def _index_add(self, row_id: str, stored_name: str) -> None:
        """List a committed file row. Caller holds the lock."""
        if self._fold_index is not None:
            self._fold_index.add(row_id, stored_name)

    def _index_forget(self, row_id: str) -> None:
        """Drop a committed delete from the index. Caller holds the lock."""
        if self._fold_index is not None:
            self._fold_index.forget(row_id)

    def merge_fold_group(self, group: FoldGroup, now_unix: float) -> FoldMergeOutcome:
        """Merge one group the start found, in one BEGIN IMMEDIATE that
        re-reads it: a group whose rows are gone, are listed as keys or no
        longer share the key, or whose rows to merge away hold retained
        history, is skipped and changes nothing. Every referencing table is
        rewritten before any row is deleted, the single-writer check runs
        before COMMIT, and one state-log entry per moved or demoted agent is
        written under ``fold_merge``; any failure rolls all of it back."""
        with self._lock:
            self._guard_writable()
            seq_before = self._seq
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                outcome = self._merge_group_in_txn(group, now_unix)
                self._conn.execute("COMMIT")
            except BaseException:
                self._conn.execute("ROLLBACK")
                self._seq = seq_before
                raise
            for removed_id in outcome.removed_ids:
                self._index_forget(removed_id.hex)
            return outcome

    def _merge_group_in_txn(self, group: FoldGroup, now_unix: float) -> FoldMergeOutcome:
        artifacts = self._group_artifacts(group.ids)
        stale = self._stale_group_reason(group, artifacts)
        if stale is not None:
            return FoldMergeOutcome(merged=False, reason=stale)
        facts = MergeFacts(group.disk_spelling, group.disk_hash, now_unix)
        plan = plan_fold_merge(self._group_snapshot(artifacts), facts)
        if self._holds_retained_history(plan.removed_ids):
            return FoldMergeOutcome(merged=False, reason="a row to merge away holds retained history")
        self._apply_merge_plan(plan, tuple(row.id for row in artifacts), now_unix)
        return FoldMergeOutcome(
            merged=True,
            survivor_id=UUID(hex=plan.survivor_id),
            removed_ids=tuple(UUID(hex=row_id) for row_id in plan.removed_ids),
            keeper_agent_id=None if plan.keeper_agent_id is None else UUID(hex=plan.keeper_agent_id),
            demoted_writers=tuple(UUID(hex=agent_id) for agent_id in plan.demoted_writers),
        )

    def _group_artifacts(self, ids: Sequence[UUID]) -> list[MergeArtifactRow]:
        hexes = [artifact_id.hex for artifact_id in ids]
        rows = self._conn.execute(
            "SELECT rowid, id, name, version, owner_generation, content_hash, size_tokens, "
            f"last_writer_id, updated_at FROM artifacts WHERE id {_in_clause(hexes)} "
            "ORDER BY rowid",
            hexes,
        ).fetchall()
        return [MergeArtifactRow(*row) for row in rows]

    def _stale_group_reason(
        self, group: FoldGroup, artifacts: Sequence[MergeArtifactRow]
    ) -> str | None:
        """Why the group the start found no longer holds, or None."""
        if len(group.ids) < 2 or len(artifacts) != len(set(group.ids)):
            return "a row is gone"
        hexes = [row.id for row in artifacts]
        listed = self._conn.execute(
            f"SELECT 1 FROM artifact_name_kinds WHERE artifact_id {_in_clause(hexes)}", hexes
        ).fetchone()
        if listed is not None:
            return "a row is listed as a key"
        if any(index_key_of(row.name, group.profile) != group.key for row in artifacts):
            return "a row no longer shares the key"
        return None

    def _group_snapshot(self, artifacts: Sequence[MergeArtifactRow]) -> MergeSnapshot:
        hexes = [row.id for row in artifacts]
        states = self._conn.execute(
            f"SELECT {', '.join(_GROUPED_STATE_COLUMNS)} FROM agent_states "
            f"WHERE artifact_id {_in_clause(hexes)}",
            hexes,
        ).fetchall()
        # The planner keeps the last of an agent's equal-time notices, so the
        # order is explicit, and the plugin's coordinator reads the same one.
        notices = self._conn.execute(
            "SELECT agent_id, artifact_id, preempter_agent_id, preempted_at_unix_ts "
            f"FROM pending_notices WHERE artifact_id {_in_clause(hexes)} "
            "ORDER BY agent_id, artifact_id",
            hexes,
        ).fetchall()
        return MergeSnapshot(
            artifacts=tuple(artifacts),
            states=tuple(
                MergeStateRow(row[0], row[1], MESIState[row[2]], *row[3:]) for row in states
            ),
            notices=tuple(MergeNoticeRow(*row) for row in notices),
        )

    def _holds_retained_history(self, row_ids: Sequence[str]) -> bool:
        """Whether a row to merge away holds retained versions: their numbers
        are that row's own, so they can neither move to the survivor nor be
        deleted with it without losing a committed write."""
        if not row_ids:
            return False
        return self._conn.execute(
            f"SELECT 1 FROM artifact_versions WHERE artifact_id {_in_clause(row_ids)} LIMIT 1",
            list(row_ids),
        ).fetchone() is not None

    def _apply_merge_plan(
        self, plan: MergePlan, group_ids: Sequence[str], now_unix: float
    ) -> None:
        """Write ``plan`` inside the merge's transaction: every referencing
        table first, the single-writer check, then the delete of the rows
        merged away, then the state log."""
        self._write_survivor_values(plan)
        self._replace_group_states(plan, group_ids)
        self._conn.execute(
            f"UPDATE transfer_records SET status = ?, updated_at = ? "
            f"WHERE artifact_id {_in_clause(group_ids)}",
            [TRANSFER_STATUS_WITHDRAWN, now_unix, *group_ids],
        )
        self._end_sessions_pinning(group_ids)
        if plan.removed_ids:
            self._conn.execute(
                "UPDATE workspace_checkpoint_members SET artifact_id = ? "
                f"WHERE artifact_id {_in_clause(plan.removed_ids)}",
                [plan.survivor_id, *plan.removed_ids],
            )
        self._sum_conflict_counters(plan.survivor_id, group_ids)
        self._sum_foreign_write_counters(plan, group_ids)
        check_single_writer(self._state_map_in_txn(plan.survivor_id))
        if plan.removed_ids:
            self._conn.execute(
                f"DELETE FROM artifacts WHERE id {_in_clause(plan.removed_ids)}",
                list(plan.removed_ids),
            )
        self._log_merge_transitions(plan, int(now_unix))

    def _write_survivor_values(self, plan: MergePlan) -> None:
        current = self._conn.execute(
            "SELECT version FROM artifacts WHERE id = ?", (plan.survivor_id,)
        ).fetchone()
        values = plan.values
        check_monotonic_version(current[0], values.version)
        self._conn.execute(
            "UPDATE artifacts SET version = ?, owner_generation = ?, content_hash = ?, "
            "size_tokens = ?, last_writer_id = ?, updated_at = ? WHERE id = ?",
            (
                values.version, values.owner_generation, values.content_hash,
                values.size_tokens, values.last_writer_id, values.updated_at, plan.survivor_id,
            ),
        )

    def _replace_group_states(self, plan: MergePlan, group_ids: Sequence[str]) -> None:
        """One state row and at most one notice per agent, on the survivor:
        an agent with rows on two spellings would otherwise collide on both
        tables' primary keys."""
        for table in ("pending_notices", "agent_states"):
            self._conn.execute(
                f"DELETE FROM {table} WHERE artifact_id {_in_clause(group_ids)}", list(group_ids)
            )
        columns = ", ".join(_GROUPED_STATE_COLUMNS)
        self._conn.executemany(
            f"INSERT INTO agent_states ({columns}) "
            f"VALUES ({', '.join('?' for _ in _GROUPED_STATE_COLUMNS)})",
            [_state_row_values(row) for row in plan.states],
        )
        self._conn.executemany(
            "INSERT INTO pending_notices (agent_id, artifact_id, preempter_agent_id, "
            "preempted_at_unix_ts) VALUES (?, ?, ?, ?)",
            [
                (row.agent_id, row.artifact_id, row.preempter_agent_id, row.preempted_at_unix_ts)
                for row in plan.notices
            ],
        )

    def _end_sessions_pinning(self, group_ids: Sequence[str]) -> None:
        """End every snapshot session whose cut pins a grouped row: a pinned
        version is a number in that row's own numbering, so it is never
        re-pointed. Its next call finds no session."""
        tokens = [
            row[0]
            for row in self._conn.execute(
                f"SELECT DISTINCT session_token FROM session_pins "
                f"WHERE artifact_id {_in_clause(group_ids)}",
                list(group_ids),
            ).fetchall()
        ]
        if not tokens:
            return
        for table in ("session_pins", "session_meta"):
            self._conn.execute(
                f"DELETE FROM {table} WHERE session_token {_in_clause(tokens)}", tokens
            )

    def _sum_conflict_counters(self, survivor_id: str, group_ids: Sequence[str]) -> None:
        in_group = _in_clause(group_ids)
        sums = self._conn.execute(
            f"SELECT agent_id, reason, SUM(count) FROM conflict_counters "
            f"WHERE artifact_id {in_group} GROUP BY agent_id, reason",
            list(group_ids),
        ).fetchall()
        self._conn.execute(
            f"DELETE FROM conflict_counters WHERE artifact_id {in_group}", list(group_ids)
        )
        self._conn.executemany(
            "INSERT INTO conflict_counters (artifact_id, agent_id, reason, count) "
            "VALUES (?, ?, ?, ?)",
            [(survivor_id, *row) for row in sums],
        )

    def _sum_foreign_write_counters(self, plan: MergePlan, group_ids: Sequence[str]) -> None:
        """Summed onto the survivor. The edge value takes the survivor's hash
        with no outcome, so a disk that differs from it is counted once
        more rather than suppressed by another spelling's gate."""
        in_group = _in_clause(group_ids)
        rows, *sums = self._conn.execute(
            "SELECT COUNT(*), SUM(foreign_count), SUM(mediated_count), SUM(lag_suppressed_count) "
            f"FROM foreign_write_counters WHERE artifact_id {in_group}",
            list(group_ids),
        ).fetchone()
        if rows == 0:
            return
        self._conn.execute(
            f"DELETE FROM foreign_write_counters WHERE artifact_id {in_group}", list(group_ids)
        )
        self._conn.execute(
            "INSERT INTO foreign_write_counters (artifact_id, foreign_count, mediated_count, "
            "lag_suppressed_count, last_counted_hash, last_counted_outcome) "
            "VALUES (?, ?, ?, ?, ?, '')",
            (plan.survivor_id, *sums, plan.values.content_hash),
        )

    def _state_map_in_txn(self, artifact_id: str) -> dict[str, MESIState]:
        rows = self._conn.execute(
            "SELECT agent_id, state FROM agent_states WHERE artifact_id = ?", (artifact_id,)
        ).fetchall()
        return {row[0]: MESIState[row[1]] for row in rows}

    def _log_merge_transitions(self, plan: MergePlan, tick: int) -> None:
        for transition in plan.transitions:
            self._emit_state_log(
                artifact_id=UUID(hex=plan.survivor_id),
                agent_id=UUID(hex=transition.agent_id),
                from_state=transition.from_state,
                to_state=transition.to_state,
                trigger=FOLD_MERGE_TRIGGER,
                tick=tick,
                version=plan.values.version,
                content_hash=None,
            )

    # ------------------------------------------------------------------
    # A1 — Preemption notices (silent-grant-revocation surfacing)
    # ------------------------------------------------------------------

    def record_preemption_notice(
        self,
        *,
        victim_agent_id: UUID,
        artifact_id: UUID,
        preempter_agent_id: UUID,
        preempted_at_unix_ts: float,
    ) -> None:
        """Record that ``victim_agent_id`` had its M∪E grant on ``artifact_id``
        invalidated by ``preempter_agent_id``. The next hook handler that
        sees ``victim_agent_id`` should pop and surface the notice.

        UPSERT semantics (F5 hardening): the row stays at the notice with
        the LATEST wall-clock timestamp, not the latest commit order. If
        Y commits at ts=100 then Z commits at ts=50 (out-of-order due to
        scheduling jitter), Y's notice wins because Y's preemption is the
        more recent fact about the world. The WHERE clause makes the
        update conditional on excluded.preempted_at_unix_ts being strictly
        greater than the existing row's.

        WHY THIS STAYS STRICT WHILE NODE'S IS `>=`. The Node coordinator
        relaxed the identical guard to `>=` (plugin PR #152). Not a parity
        drift to reconcile -- the two backends feed this comparison different
        clocks. Node stamps `Math.floor(Date.now() / 1000)`, so two
        preemptions of one (victim, artifact) pair inside the same second tie
        exactly, and a strict `>` there declines the second and leaves the row
        naming a session that no longer holds the grant. Here the caller
        passes float `time.time()`, so two preemptions arriving on separate
        requests do not produce an equal timestamp and the strict form does
        what this docstring says it does.

        The tripwire is the clock, not the operator. If anything ever floors
        or coarsens the timestamps this method is handed, Python inherits
        Node's bug and this guard must move to `>=` with it. No fixture can
        catch that -- a same-second race is not something the cross-backend
        corpus can express -- so this comment is the only warning there is.
        """
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO pending_notices
                        (agent_id, artifact_id, preempter_agent_id, preempted_at_unix_ts)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(agent_id, artifact_id) DO UPDATE SET
                        preempter_agent_id = excluded.preempter_agent_id,
                        preempted_at_unix_ts = excluded.preempted_at_unix_ts
                    WHERE excluded.preempted_at_unix_ts > pending_notices.preempted_at_unix_ts
                    """,
                    (
                        victim_agent_id.hex,
                        artifact_id.hex,
                        preempter_agent_id.hex,
                        preempted_at_unix_ts,
                    ),
                )
                self._conn.execute("COMMIT")
            except BaseException:
                # P2 ce-review fix #14 (kieran-python): BaseException catches
                # KeyboardInterrupt/SystemExit mid-transaction so ROLLBACK fires
                # before propagation — otherwise the connection is left with an
                # uncommitted transaction that the next BEGIN IMMEDIATE sees.
                self._conn.execute("ROLLBACK")
                raise

    def pop_pending_notices(
        self, agent_id: UUID, *, consume_limit: int | None = None
    ) -> list[tuple[UUID, UUID, float]]:
        """Atomically SELECT every pending notice for ``agent_id``, DELETE the
        ones the caller commits to consuming, and return ALL of them
        newest-first as ``(artifact_id, preempter_agent_id,
        preempted_at_unix_ts)``. Empty list if no pending notices.

        ``consume_limit`` is how many the CALLER can actually deliver.
        ``None`` (the default) means all of them — the ``session-stop`` drain,
        which returns the full structured array and so renders everything it
        removes. A prose caller passes its render cap instead: it renders the
        newest N, coalesces the rest into a count, and those rest stay queued
        for its next call. Deleting rows the response never showed destroyed
        the caller's only record of who preempted those artifacts, and the
        overflow count alone cannot drive a retry or a merge.

        The returned list is ordered newest-first so the caller's own cap
        selects the SAME rows this method deleted.
        """
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                rows = self._conn.execute(
                    """
                    SELECT artifact_id, preempter_agent_id, preempted_at_unix_ts
                    FROM pending_notices WHERE agent_id = ?
                    ORDER BY preempted_at_unix_ts DESC, artifact_id DESC
                    """,
                    (agent_id.hex,),
                ).fetchall()
                if consume_limit is None:
                    consumed = rows
                    if rows:
                        # Unlimited drain keeps the bulk DELETE: an IN-list of
                        # every row would bind one variable per notice and can
                        # exceed SQLITE_LIMIT_VARIABLE_NUMBER on an agent with
                        # a large pending set, raising instead of committing.
                        self._conn.execute(
                            "DELETE FROM pending_notices WHERE agent_id = ?",
                            (agent_id.hex,),
                        )
                else:
                    consumed = rows[:consume_limit]
                    if consumed:
                        placeholders = ", ".join("?" * len(consumed))
                        self._conn.execute(
                            "DELETE FROM pending_notices WHERE agent_id = ? "
                            f"AND artifact_id IN ({placeholders})",
                            (agent_id.hex, *(r[0] for r in consumed)),
                        )
                self._conn.execute("COMMIT")
            except BaseException:
                # P2 ce-review fix #14 (kieran-python): BaseException catches
                # KeyboardInterrupt/SystemExit mid-transaction so ROLLBACK fires
                # before propagation — otherwise the connection is left with an
                # uncommitted transaction that the next BEGIN IMMEDIATE sees.
                self._conn.execute("ROLLBACK")
                raise
        return [
            (UUID(hex=r[0]), UUID(hex=r[1]), float(r[2]))
            for r in rows
        ]

    def get_artifact_updated_at(self, artifact_id: UUID) -> Optional[float]:
        """Return the wall-clock unix timestamp of the artifact's last
        update, or None if the artifact is unknown.

        P2 ce-review fix #16 (maintainability + kieran-python): the plugin
        adapter previously reached into ``_conn`` and ``_lock`` directly
        to read this column — a layer violation that would break on any
        connection-pool refactor. This public accessor replaces that."""
        with self._lock:
            row = self._conn.execute(
                "SELECT updated_at FROM artifacts WHERE id = ?",
                (artifact_id.hex,),
            ).fetchone()
        return float(row[0]) if row else None

    def peek_preemption_notice(
        self, agent_id: UUID, artifact_id: UUID
    ) -> Optional[tuple[UUID, float]]:
        """Non-destructive lookup: is there a pending notice for this
        (agent, artifact) pair? Returns (preempter_agent_id, ts) or None.
        Kept for telemetry / status surface use. The post-edit failure path
        uses :meth:`pop_preemption_notice` instead (F4 single-consumer)."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT preempter_agent_id, preempted_at_unix_ts
                FROM pending_notices WHERE agent_id = ? AND artifact_id = ?
                """,
                (agent_id.hex, artifact_id.hex),
            ).fetchone()
        if row is None:
            return None
        return UUID(hex=row[0]), float(row[1])

    def pop_preemption_notice(
        self, agent_id: UUID, artifact_id: UUID
    ) -> Optional[tuple[UUID, float]]:
        """F4 hardening: atomically SELECT + DELETE the single notice for
        this (agent, artifact) pair. Returns (preempter_agent_id, ts) or
        None. Used by the post-edit failure path so the notice is consumed
        at the point it surfaces in the error reason, preventing the next
        pre-event from re-emitting the same preemption prose."""
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    """
                    SELECT preempter_agent_id, preempted_at_unix_ts
                    FROM pending_notices WHERE agent_id = ? AND artifact_id = ?
                    """,
                    (agent_id.hex, artifact_id.hex),
                ).fetchone()
                if row is not None:
                    self._conn.execute(
                        "DELETE FROM pending_notices WHERE agent_id = ? AND artifact_id = ?",
                        (agent_id.hex, artifact_id.hex),
                    )
                self._conn.execute("COMMIT")
            except BaseException:
                # P2 ce-review fix #14 (kieran-python): BaseException catches
                # KeyboardInterrupt/SystemExit mid-transaction so ROLLBACK fires
                # before propagation — otherwise the connection is left with an
                # uncommitted transaction that the next BEGIN IMMEDIATE sees.
                self._conn.execute("ROLLBACK")
                raise
        if row is None:
            return None
        return UUID(hex=row[0]), float(row[1])

    def evict_stale_notices(
        self, *, max_age_sec: float, now_unix: Optional[float] = None
    ) -> int:
        """F2 hardening: bound storage by deleting notices older than
        ``max_age_sec``. Returns rows deleted. Called periodically (e.g.
        on session register) so orphan notices for sessions that never
        return — e.g. dead Claude Code processes — don't accumulate.

        ``now_unix`` is parameterized so tests can pin the clock without
        monkey-patching ``time.time``; defaults to ``time.time()``.
        """
        if now_unix is None:
            # P3 ce-review fix #37: use module-level `time` import (was a
            # deferred `import time as _time` that shadowed the top-level
            # import and confused readers).
            now_unix = time.time()
        cutoff = now_unix - max_age_sec
        self._guard_writable()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cursor = self._conn.execute(
                    "DELETE FROM pending_notices WHERE preempted_at_unix_ts < ?",
                    (cutoff,),
                )
                deleted = cursor.rowcount
                self._conn.execute("COMMIT")
            except BaseException:
                # P2 ce-review fix #14 (kieran-python): BaseException catches
                # KeyboardInterrupt/SystemExit mid-transaction so ROLLBACK fires
                # before propagation — otherwise the connection is left with an
                # uncommitted transaction that the next BEGIN IMMEDIATE sees.
                self._conn.execute("ROLLBACK")
                raise
        return deleted

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def last_writer_for(self, artifact_id: UUID) -> Optional[UUID]:
        """COR-09: return the agent UUID that most recently committed to
        ``artifact_id``, or None if the artifact has no committed writer
        (first-observation-only, no successful post-edit yet).

        Reads ``artifacts.last_writer_id`` directly so the answer reflects
        actual commit history rather than current in-memory state. Closes
        the COR-09 gap where the state-map fallback could attribute the
        write to the very session receiving the stale-read warning.
        """
        with self._lock:
            row = self._conn.execute(
                "SELECT last_writer_id FROM artifacts WHERE id = ?",
                (artifact_id.hex,),
            ).fetchone()
        if row is None or row[0] is None:
            return None
        return UUID(hex=row[0])

    def _fetch_artifact_row(self, artifact_id: UUID) -> Optional[_ArtifactRow]:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT name, version, content_hash, size_tokens, last_writer_id
                FROM artifacts WHERE id = ?
                """,
                (artifact_id.hex,),
            ).fetchone()
        if row is None:
            return None
        artifact = Artifact(
            id=artifact_id,
            name=row[0],
            version=row[1],
            content_hash=row[2] or None,
            size_tokens=row[3],
        )
        last_writer_id = UUID(hex=row[4]) if row[4] else None
        return _ArtifactRow(artifact=artifact, last_writer_id=last_writer_id)


if TYPE_CHECKING:
    # Static conformance assertion (Phase 1, zero runtime change): a type checker
    # rejects this if ``SqliteArtifactRegistry`` ever drifts from the
    # ``SqliteExtended`` contract ``coordinator_server.py`` depends on. Structural
    # (no runtime inheritance); no import cycle (registry_protocol imports only
    # domain types).
    from .registry_protocol import SqliteExtended

    def _conforms(r: SqliteArtifactRegistry) -> SqliteExtended:
        return r
