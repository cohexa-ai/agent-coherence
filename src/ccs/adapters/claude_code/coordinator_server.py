# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Local HTTP coordinator for the Claude Code coherence plugin.

A stdlib HTTP server that wraps :class:`CoordinatorService` driven by
:class:`SqliteArtifactRegistry`. Every route sits behind shared-secret Bearer
auth and a Host-header check. The routes include:

- ``POST /hooks/pre-read``      — stale-read check, with a first-observation arm
- ``POST /hooks/pre-edit``      — acquire EXCLUSIVE; one writer at a time
- ``POST /hooks/post-edit``     — commit on success, release on failure
- ``POST /hooks/post-edit-cas`` — OCC commit; version-checked CAS,
  NO pre-edit acquire (the OCC writer stays S/I); fail-closed degrade
- ``POST /hooks/session-stop``  — release on end-of-turn
- ``POST /hooks/session-start`` — post-compaction re-grounding payload
- ``POST /policy/track``        — CLI hot-add to tracked.yaml
- ``POST /policy/untrack``      — CLI hot-add to ignored.yaml
- ``GET  /status``              — status CLI
- ``POST /principal/claim``     — caller-principal mint (Python-only)
- ``POST /handoff/transfer``    — hand claims to a named successor (#185;
  Python-only, like ``/handoff/accept``, ``/handoff/decline`` and
  ``/handoff/withdraw``)

Every route that names an acting identity (``session_id``) has a caller-
principal posture in :data:`_CALLER_PRINCIPAL_POSTURE`: require-class
routes refuse a request naming a CLAIMED identity without the principal minted
for it, accept-class routes admit and count one, every class refuses a foreign
principal, the mint is neither.

Every handler:
- Verifies ``Authorization: Bearer <secret>`` (constant-time)
- Verifies ``Host`` header is localhost / 127.0.0.1 (DNS-rebind guard)
- Records the calling agent's grant heartbeat only on session-stop and on the
  hook routes (pre-read, pre-edit, post-edit, post-edit-cas, pre-bash,
  pre-grep) whose request reaches a tracked path; an untracked fast path,
  session-start, ``/status`` and every other route record none
- Runs the coordinator call under a 4s ThreadPoolExecutor timeout
  (handler-side watchdog — keeps us under the 5s hook timeout even when
  SQLite contention exceeds busy_timeout=2000); a caller-principal gate that
  must read the registry runs under the same deadline, before the call.
  ``/status`` and pre-grep's registry lookup read on the request thread
  instead, bounding their wait for the registry lock by that deadline (#238)
- Converts ``CoherenceError`` to 200 ``{ok: false, reason}`` (NOT 500 — we
  want hooks to proceed gracefully on protocol violations, not block)
- Logs request/response at DEBUG, errors at WARNING

Lifecycle (spawn, port-file, idle-shutdown, sweep) lives in :mod:`lifecycle`,
which constructs ``CoordinatorHTTPServer(coordinator_root, ...)``.
"""

from __future__ import annotations

import base64
import errno
import http.server
import json
import logging
import os
import re
import secrets
import socket
import socketserver
import ssl
import stat
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FuturesTimeout
from contextlib import AbstractContextManager, ExitStack, contextmanager, nullcontext, suppress
from dataclasses import dataclass, replace
from datetime import date, datetime, timezone
from enum import Enum
from pathlib import Path
from types import ModuleType
from typing import (
    Any,
    Callable,
    Iterable,
    Iterator,
    Literal,
    Mapping,
    Protocol,
    Sequence,
    TypeVar,
    runtime_checkable,
)
from uuid import NAMESPACE_URL, UUID, uuid5

import yaml

from ccs.adapters.claude_code import audit_log as _audit_log
from ccs.adapters.claude_code import fs_profile as _fs_profile
from ccs.adapters.claude_code import hook_payloads as _payloads
from ccs.adapters.claude_code import session_audit_log as _session_audit
from ccs.adapters.claude_code.auth import (
    CALLER_PRINCIPAL_HEADER,
    assert_serve_transport_acknowledged,
    build_host_allowlist,
    ensure_secret,
    is_loopback_host,
    verify_bearer,
    verify_host,
)
from ccs.adapters.claude_code.backend_pin import (
    BackendPin,
    check_start,
    refuse_uncompared_epoch,
    settle_store,
    write_pin,
)
from ccs.adapters.claude_code.bash_path_detector import detect_tracked_paths
from ccs.adapters.claude_code.bash_write_detector import detect_tracked_writes
from ccs.adapters.claude_code.disk_content import hash_regular_file
from ccs.adapters.claude_code.door import (
    RequestName,
    file_key,
    file_request,
    file_requests,
    find_requested,
    is_strict_request,
    is_tracked_request,
    request_name,
    resolve_requested,
    stored_file_policy,
)
from ccs.adapters.claude_code.effect_reconciler import read_effect_reconciler
from ccs.adapters.claude_code.epoch_wire import (
    EPOCH_TOKEN_FIELD,
    WANT_EPOCH_FIELD,
    ReadRow,
    current_epoch,
    epoch_answer,
    read_epoch_claim,
    read_row,
    wants_epoch,
)
from ccs.adapters.claude_code.new_files_wire import (
    NEW_FILES_KEY,
    file_state,
    read_new_mark,
    read_new_paths,
)
from ccs.adapters.claude_code.policy import (
    MAX_POLICY_YAML_BYTES,
    POLICY_LOAD_ERRORS,
    UNTRACK_STRICT_PATH_REASON,
    PolicyMatchContext,
    PolicyScanRefusal,
    TrackedArtifactPolicy,
    load_policy_yaml,
    policy_bytes_too_large,
    policy_file_name,
    policy_scan_problem,
    policy_yaml_problem,
)
from ccs.adapters.claude_code.regular_file import (
    LinkRefused,
    NotRegularFile,
    ReadStatus,
    open_regular,
    read_regular_file,
)
from ccs.adapters.claude_code.server_tls import TlsServerConfig, load_server_context
from ccs.adapters.claude_code.state_dir import check_coherence_dir, lock_link_refusal, policy_link_refusal
from ccs.coordinator.backend_selection import (
    POSTGRES_BACKEND,
    SQLITE_BACKEND,
    RegistryArguments,
    open_selected_registry,
    read_backend_selection,
    selected_backend_kind,
    store_faults,
    store_schema_version,
)
from ccs.coordinator.fold_merge import (
    FoldGroup,
    FoldRow,
    ResolvedFile,
    colliding_rows,
    is_inside_root,
    same_file_groups,
)
from ccs.coordinator.liveness_clock import liveness_now, store_time_now
from ccs.coordinator.registry_protocol import (
    RECLAIM_TRIGGERS,
    CheckpointMember,
    RegistryBase,
    TransferRecord,
    WatchdogAbort,
)
from ccs.coordinator.service import (
    BASIS_MAX_MEMBERS,
    BasisResolve,
    CallerPrincipalUncached,
    CoordinatorService,
    LandingClaim,
    ReleaseRequest,
    mint_nonce_problem,
)
from ccs.coordinator.sqlite_registry import (
    SqliteArtifactRegistry,
    row_registration,
)
from ccs.core.basis import (
    ANSWER_HOLD,
    ANSWER_PROCEED,
    RECOVERY_RETRY,
    BasisCheckAnswer,
    BasisCommitAnswer,
    BasisMember,
    EffectBasisMember,
    TargetRefusal,
)
from ccs.core.clock import monotonic_seconds
from ccs.core.commit_landing import FileProbe, ProbeFailed, probe_file
from ccs.core.disk_spelling import native_spelling
from ccs.core.effect_wire import (
    BeginOutcome,
    begin_outcome_to_wire,
    record_answer_to_wire,
    settle_outcome_to_wire,
)
from ccs.core.exceptions import (
    BIND_CAUSE_FOLD_PROFILE,
    CALLER_PRINCIPAL_ABSENT_REASON,
    CALLER_PRINCIPAL_FOREIGN_REASON,
    CAS_UNISSUABLE_REASON,
    CHECKPOINT_UNKNOWN_REASON,
    COMMIT_LANDING_REASON,
    COMMIT_UNCONFIRMED_REASON,
    EFFECT_RECORD_UNSUPPORTED_REASON,
    EPOCH_REQUIRED_REASON,
    EPOCH_STALE_REASON,
    GIVER_FENCED_REASON,
    HANDLER_FAILURE_REASON_PREFIX,
    HANDOFF_ACCEPT_UNCONFIRMED_REASON,
    HANDOFF_DECLINE_UNCONFIRMED_REASON,
    HANDOFF_IN_FLIGHT_REASON,
    HANDOFF_NOT_HELD_REASON,
    HANDOFF_NOT_LIVE_REASON,
    HANDOFF_SUCCESSOR_MALFORMED_REASON,
    HANDOFF_SUCCESSOR_UNKNOWN_REASON,
    HANDOFF_TRANSFER_UNCONFIRMED_REASON,
    HANDOFF_WITHDRAW_UNCONFIRMED_REASON,
    HOLD_REASONS,
    HOLD_VERSION_UNCONFIRMED,
    OCC_CALLER_TRANSIENT_REASON,
    OCC_IS_SHARED_OR_INVALID_ONLY_REASON,
    OTHER_HOLDER_REASON,
    POLICY_FILE_UNLOADABLE_KIND,
    POLICY_LOCK_NOT_REGULAR_KIND,
    POLICY_WRITE_FAILED_KIND,
    RESTORE_MEMBER_OUTCOMES,
    RESTORE_STATUSES,
    SESSION_INVALIDATED_REASON,
    STALE_READ_GENERATION_REASON,
    UNAVAILABLE_REASON,
    BackendBindRefused,
    CallerPrincipalRefused,
    CasIndeterminate,
    CasRetryable,
    CasUnissuable,
    CheckpointRegistrationRefused,
    CheckpointUnknown,
    CoherenceError,
    CommitLanding,
    CommitNotAllowed,
    CommitUnconfirmed,
    EffectInputInvalid,
    EffectRecordUnsupported,
    EpochRefused,
    ForgetRefused,
    GiverFenced,
    OccCallerTransientError,
    OtherHolder,
    PolicyFileRefused,
    RegistryLockTimeout,
    SessionInvalidated,
    StaleReadGeneration,
    WatchdogAbandoned,
    _epoch_fields,
    _generation_pair_fields,
)
from ccs.core.fence import (
    classify_hold,
    confirmed_generation,
    coordinator_holds_content_claim,
)
from ccs.core.path_fold import FOLD_TABLE_UNICODE_VERSION, FoldProfile
from ccs.core.states import MESIState
from ccs.core.substrate import SHA256_HEX_RE, ArbitrationTier, RestoreTier
from ccs.core.types import (
    TRANSFER_STATUS_COMPLETED,
    TRANSFER_STATUS_OVERTAKEN,
    Artifact,
    ConflictDetail,
    DataPlaneDeferredRead,
    EffectBeginRefused,
    EpochClaim,
    FenceComparands,
    InvalidationSignal,
    MultiCommitConflict,
    SessionCommitRejection,
    SessionReadRejection,
    SnapshotSession,
    TransferGrantOutcome,
    TransferVerbOutcome,
    VersionedContent,
    VersionedReadRejection,
    WorkspaceRestoreWrite,
    check_effect_key,
    check_evidence_digest,
    check_payload_digest,
    check_settled_as,
)
from ccs.core.unconfirmed_reads import UnconfirmedReads, unconfirmed_registration

logger = logging.getLogger(__name__)

_T = TypeVar("_T")


# Finding #30 — typed interface for the `req` parameter passed to all
# endpoint handlers. The concrete implementation lives inside the
# _make_handler_class closure as a BaseHTTPRequestHandler subclass; the
# Protocol lets handlers declare the interface they need without coupling
# to the concrete class or breaking the closure structure.
@runtime_checkable
class _RequestProtocol(Protocol):
    """Minimal interface every endpoint handler expects from `req`."""

    headers: Any  # http.client.HTTPMessage (Mapping-like)
    path: str
    #: ``(method, route path)`` the dispatcher matched in ``_ROUTES``, set
    #: before the handler runs; keys the caller-principal posture lookup.
    _route_key: tuple[str, str]
    #: ``time.monotonic()`` instant this request's handler watchdog expires, or
    #: ``None`` while nothing has started it. The dispatcher resets it; the
    #: caller-principal gate starts it when it must read the registry, as does
    #: pre-bash's giver lookup (which puts it back when it times out), and the
    #: work body then waits only for what is left (:func:`_watchdog_deadline`).
    _watchdog_deadline: float | None
    #: What this request answers if it cannot be decided in time, when its
    #: handler chose that from the body before the caller-principal gate -- an
    #: opted-in pre-edit's refusal -- or ``None`` for the route's degraded
    #: envelope. The dispatcher resets it; :func:`_gate_degraded_answer` reads it.
    _degraded_response: dict | None

    def _read_json(self) -> dict | None:
        """Read + parse the request body as JSON. Returns None when the request
        is already settled: answered with a 4xx, or a stalled body dropped with
        no answer. The caller returns without writing."""
        ...

    def _json(self, status: int, body: dict) -> None:
        """Write a JSON response with the given HTTP status code. A client that
        stops reading it is dropped, and the call returns as usual."""
        ...


HANDLER_TIMEOUT_SEC = 4.0

HANDLER_READ_TIMEOUT_SEC = 2.0
"""How long a handler waits on each socket read, and on each
:data:`_ANSWER_WRITE_CHUNK_BYTES` of its answer, before it drops the connection
(#237). A connection takes one of the :data:`HANDLER_CONCURRENCY_LIMIT` handler
slots as soon as it is accepted, before it sends a byte, so without this a few
silent connections hold every slot. A client sends a whole request at once, so
2 s is ample, and it keeps the window those connections hold the slots under
:data:`HANDLER_TIMEOUT_SEC`. With TLS it bounds the whole handshake as well, so
a connection that finishes one late and then sends nothing holds its slot for
up to twice as long. It bounds each read, not the whole request, and
not the slots a peer can take: one that sends a byte before every read times out
(#393), or reconnects as each connection is dropped (#394), still keeps them."""

_ANSWER_WRITE_CHUNK_BYTES = 64 * 1024
"""How much of an answer one socket write sends. A socket timeout bounds a whole
``sendall``, so an answer written in one call was cut once it took longer than
:data:`HANDLER_READ_TIMEOUT_SEC` to drain, even to a client reading steadily
(#237). In chunks, only a client that stops reading for that long is dropped."""

_STATUS_CLIENT_TIMEOUT_SEC = 6.0
"""How long this package's ``/status`` clients wait for the answer: the
``agent-coherence-status`` console script, the volume's attach checks and MCP
``swg_status`` all read it through ``ccs.cli._coherence_client``, whose
``CLI_HTTP_TIMEOUT_SEC`` this duplicates (that module imports this one, so the
value cannot be imported back; a test pins the two equal). A client that waits
less can give up on a lock won at the wait cap before its answer arrives."""

_STATUS_READ_RESERVE_SEC = 4.0
"""#238: how much of :data:`_STATUS_CLIENT_TIMEOUT_SEC` ``/status``
keeps for its registry read, so a lock won late still answers before the
client gives up: the wait for the registry lock ends this long before the
client's timeout, or at the handler budget if that comes first. That caps the
wait at 2.0 s, which a held lock now spends before ``/status`` answers its
marked degraded body.

Sized from the slower of the two reads on a 500k-row ``agent_states`` ledger
(the size behind ``status_snapshot``'s 2804 ms figure), across four
artifact x agent shapes from 5000 x 100 to 100 x 5000, eight runs each on an
Intel Mac: the operator-tier read took 2.56-3.07 s and the default-tier read
2.34-2.53 s, and the whole operator-tier answer, read plus projection and
encoding, at most 3.19 s. The reserve is that answer plus a quarter."""

# v0.2 Unit 4: window for the "Read strict-deny → Bash cat strict-deny on
# same (session, path)" route-around detector. Phase 0 saw the model
# retry-loop and route-around behaviors complete within ~10s; 30s
# accommodates slow runners + provides a margin for the operator-visible
# strict_mode_routed_around_via_bash_total counter to remain accurate.
STRICT_DENY_ROUTE_AROUND_WINDOW_SEC = 30.0

# v0.1.1 KTD-G concurrency limits per plugin docs/known-issues/
# 2026-05-17-watchdog-races.md A7 fix. Watchdog pool size × 2 is the
# upper bound on both (i) work queue depth before we reject with 503,
# and (ii) concurrent HTTP handler threads. Two layers because:
#   - The queue-depth gate (item 1) catches submit-time overflow.
#   - The handler semaphore (item 2) caps thread creation upstream of
#     the watchdog pool, preventing a session that's slow-rolling N
#     overlapping requests from starving the watchdog pool's queue.
# Both are independently effective; running both is defense in depth.
_WATCHDOG_POOL_SIZE = 4
WATCHDOG_QUEUE_LIMIT = _WATCHDOG_POOL_SIZE * 2
HANDLER_CONCURRENCY_LIMIT = _WATCHDOG_POOL_SIZE * 2
"""Each endpoint's coordinator call is bounded to 4s by the watchdog;
leaves 1s of margin under the 5s Claude Code hook timeout (KTD-12 / Unit 4)."""

IN_FLIGHT_DRAIN_TIMEOUT_SEC = 5.0
"""KTD-I (Unit 5 L2): ``shutdown()`` waits up to this many seconds for
in-flight handlers to complete before closing the SQLite registry. After
the deadline, any still-running handlers are abandoned — they may raise
``sqlite3.ProgrammingError`` and return HTTP 500 to their clients. Better
a 500 than a wedged shutdown (silent hang vs observable failure)."""

SERVE_POLL_INTERVAL_SEC = 0.05
"""How often the accept loop checks for a shutdown request. ``shutdown()``
blocks until the loop notices, and every request restarts the loop's wait,
so a stop that follows a request waits close to one full interval. The
stdlib default of 0.5s made every coordinator stop take half a second."""

# ADV-004: a sentinel preempter UUID the stable-grant sweep uses when
# recording a preemption notice for an agent whose M/E grant it just
# reclaimed. The F4 enrichment in ``_handle_post_edit`` compares against
# this constant to distinguish "your grant was reclaimed by the sweep"
# from "your grant was preempted by another session" — both surface via
# the same notice table but communicate distinct failure modes to the
# model. UUID derived from a stable namespace string so it stays the
# same across processes, restarts, and instances.
SWEEP_RECLAMATION_PREEMPTER_ID: UUID = uuid5(
    NAMESPACE_URL, "ccs-coordinator-sweep:stable-grant-reclamation"
)

#: #195: the triggers the STABLE-grant sweep reclaims under
#: (``CoordinatorService.enforce_liveness``). The keys of the
#: ``sweep_reclaims_by_trigger`` counter and the values ``/status?detail=full``
#: reports under ``sessions[].reclaimed[path].trigger``: every reclaim trigger
#: but the transient sweep's ``timeout``, which records no reclamation slot.
_SWEEP_RECLAIM_TRIGGERS: tuple[str, ...] = tuple(sorted(RECLAIM_TRIGGERS - {"timeout"}))

#: #195: how long a reclaim keeps an otherwise-empty, unnamed agent listed in
#: ``/status?detail=full`` ``sessions[]``. The slot itself is durable and
#: clears only on that agent's next M/E acquire, and the commonest heartbeat
#: reclaim is a dead session that never acquires again, so without a bound
#: every crashed session would add a row that no restart and no operator
#: action removes. Past this age (the slot's tick is wall-clock seconds over
#: the HTTP transport) the row is dropped; a named session, or one that still
#: holds a grant, keeps its row and its ``reclaimed`` map regardless.
_RECLAIM_ONLY_ROW_MAX_AGE_SEC: int = 24 * 60 * 60

#: The states a write grant holds a pair in. ``/status``'s ``reclaimed`` map
#: never lists a pair in one of them (#195): a write grant clears the slot.
_M_OR_E_STATES: frozenset[MESIState] = frozenset({MESIState.MODIFIED, MESIState.EXCLUSIVE})

MAX_POLICY_PATHS_PER_REQUEST = 20
"""Cap on the number of paths /policy/track and /policy/untrack accept
in one request body (security-lens P1)."""

MAX_PATH_LEN = 1024
"""Cap on inbound path length to defend against memory/DoS and prose-injection
attacks. 1024 covers nested-deep paths in any realistic project."""

MAX_REQUEST_BODY_BYTES = 64 * 1024
"""R21 (Unit 6): hard cap on the Content-Length the HTTP server is willing
to read into memory. Matches MAX_POLICY_YAML_BYTES — generous for the
~1 KB hook payloads we actually expect, tight enough that a hostile or
buggy client cannot OOM the coordinator with a single oversized body.
Validated BEFORE rfile.read so we never allocate the offending buffer."""

MAX_SESSION_READ_SET_PATHS = 64
"""SB-17 Unit 8 (R14 wire mirror): cap on the number of read-set paths
``POST /session/begin`` accepts in one request, mirroring the service's
``SessionCapsConfig.max_read_set_cardinality`` default. A boundary reject
(loud 400) keeps a hostile client from forcing the path→id resolution loop
to walk an unbounded list before the service's own cap fires. The service
cap remains authoritative; this is defense-in-depth at the wire."""


def _resolve_coordinator_version() -> str:
    """KTD-J (Unit 8): surface the package version via /status so operators
    pasting status output into bug reports always include which build
    they're running. Reads ``ccs.__version__`` lazily so test fixtures
    that import this module before ``ccs`` is fully loaded don't crash."""
    try:
        from ccs import __version__ as _v
        return _v
    except Exception:  # pragma: no cover — defensive against import order
        return "unknown"


_COORDINATOR_VERSION: str = _resolve_coordinator_version()

_SESSION_ID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
                            re.IGNORECASE)
"""UUID4 shape. CC v2.1.131 fixtures (cc_hook_stdin/) confirm session_ids
are always UUIDs. Rejecting non-UUIDs closes the unbounded-agent_names
abuse vector (Adv #13)."""

_CONTENT_HASH_RE = re.compile(r"^[0-9a-f]{64}$", re.IGNORECASE)
"""SHA-256 hex shape. Rejecting malformed hashes closes the
caller-supplied-hash abuse vector (Adv #6) where a bearer-holding client
could mint v1 with attacker-chosen hash strings."""


# ----------------------------------------------------------------------
# Session → agent UUID derivation (matches src/ccs/adapters/base.py:82)
# ----------------------------------------------------------------------


def session_to_agent_id(session_id: str, subagent_id: str | None = None) -> UUID:
    """Deterministic UUID for a Claude Code session, matching the convention
    in :class:`CoherenceAdapterCore` so other adapters and the in-process
    library see the same agent identity.

    SB-25 composite identity: a subagent's hook payload carries the PARENT
    session_id plus a distinct ``agent_id`` — folding it into the uuid5 name
    makes each subagent a first-class coherence peer (correct ``last_writer``
    attribution + sibling-collision detection). ``subagent_id`` absent/empty
    ⇒ the original derivation, byte-identical (main-thread behavior
    unchanged). The fold string is mirrored byte-for-byte by the Node
    backend (``agent_id.ts``) — a one-char divergence would silently fork
    the shared ``agent_states`` rows.
    """
    if subagent_id:
        return uuid5(
            NAMESPACE_URL,
            f"ccs-agent:claude-session-{session_id}:subagent-{subagent_id}",
        )
    return uuid5(NAMESPACE_URL, f"ccs-agent:claude-session-{session_id}")


_AGENT_NAME_PREFIX = "claude-session-"
_SUBAGENT_NAME_INFIX = ":subagent-"


def session_to_agent_name(session_id: str, subagent_id: str | None = None) -> str:
    """Human-readable agent name for state_log and status display. SB-25:
    a subagent identity renders as ``claude-session-<sid>:subagent-<aid>``
    so /status keeps the parent linkage visible."""
    if subagent_id:
        return f"{_AGENT_NAME_PREFIX}{session_id}{_SUBAGENT_NAME_INFIX}{subagent_id}"
    return f"{_AGENT_NAME_PREFIX}{session_id}"


def caller_principal_identity(session_id: str) -> UUID:
    """The identity a caller principal binds to: the SESSION component of the
    acting identity, i.e. the parent session's agent id.

    A subagent carries its parent's ``session_id``, so it presents its parent's
    principal: the principal's unit of identity is the session, and it cannot
    separate a subagent from its parent (the subagent component stays
    caller-asserted and unverified — plan R3). Keyed by the uuid5 rather than
    the raw ``session_id`` so the store holds no raw session identifier."""
    return session_to_agent_id(session_id)


@dataclass(frozen=True)
class PresentedCaller:
    """The acting identity as ONE request presents it.

    ``session_id`` is body-supplied and caller-asserted — validated for UUID
    shape only; the coordinator authenticates the workspace bearer, not the
    caller. ``subagent_id`` is caller-asserted and unverified. ``principal`` is
    the caller principal the request carries, or ``None``. This value is what
    lets a route check the SESSION component of the acting identity against the
    principal the coordinator minted for it (plan U4 / R1, R3)."""

    session_id: str
    subagent_id: str | None
    principal: str | None

    def attributed_agent_id(
        self, service: CoordinatorService, *, cached_only: bool = False
    ) -> UUID:
        """The composite agent id a write by this caller is attributed to
        (``artifacts.last_writer_id``), with its SESSION component verified
        against the caller principal first.

        ``cached_only`` decides from the service's in-process binding cache and
        raises :class:`~ccs.coordinator.service.CallerPrincipalUncached` where
        the durable store would have to be read — the admission gate's way of
        keeping that read off the request thread (:func:`_admit_caller`).

        Raises :class:`~ccs.core.exceptions.CallerPrincipalRefused` when a
        principal is presented and does not match the session's binding
        (``caller_principal_foreign`` — including one presented for a session
        nobody claimed), or when none is presented for a session that IS bound
        (``caller_principal_absent``), so a refused caller never reaches a
        write. A caller presenting none for a session nobody ever claimed is a
        client that predates the principal: it is attributed under the plain
        composite, as before the principal existed (plan U6 / R16) — refusing
        it would only turn its writes silently unrecorded, since the shipped
        hook client reads any non-2xx as an allow. The composite over session
        and subagent is unchanged — two subagents of one session keep distinct
        writer ids, which the self-commit-lag comparison depends on."""
        identity = caller_principal_identity(self.session_id)
        if self.principal is None and not service.is_caller_principal_bound(
            identity, cached_only=cached_only
        ):
            return session_to_agent_id(self.session_id, self.subagent_id)
        service.validate_caller_principal(
            identity=identity, principal=self.principal, cached_only=cached_only
        )
        return session_to_agent_id(self.session_id, self.subagent_id)


# ----------------------------------------------------------------------
# Caller-principal route posture (caller-principal plan, U6)
# ----------------------------------------------------------------------
#
# Every route that reads a ``session_id`` is classified by the harm an ABSENT
# principal admits on it (KTD3) — not by retryability: a principal is an
# authorization operand, and no downstream invariant catches a request that
# acted as someone else. What the principal buys is accident-resistance and
# attributability under the same-OS-user cooperative trust model; on the hook
# surface it is stored under ``.coherence/``, so there it is convention-
# enforcement and a detectable unbound caller, never caller separation (KTD5).
#
# Enforcement is THIS coordinator's only: the sibling Node coordinator issues
# no principals, answers 404 on ``/principal/claim`` and ignores the header
# (KTD12). The protocol corpus pins that asymmetry.


class PrincipalPosture(Enum):
    """How a route treats the caller principal of the identity it names."""

    #: Refuse a foreign principal, and an absent one for an identity that is
    #: BOUND (HTTP 400 naming the header, with a typed ``reason``; never a
    #: hold — KTD9). An absent principal for an identity nobody ever claimed is
    #: an older client's: admitted and counted, as before the principal
    #: existed (R16, KTD15).
    #: One request is refused without a principal whatever identity it names:
    #: a pre-edit that opts in with ``if_unheld: true``.
    REQUIRE = "require"
    #: Refuse an absent principal whatever identity the request names, decided
    #: from the request alone before any binding is read, and refuse a foreign
    #: one. For routes no client older than the principal sends, where what a
    #: request may do rests on proving the identity it names.
    REQUIRE_PRESENTED = "require_presented"
    #: Admit an absent principal, bound identity or not, and count it (a local
    #: diagnostic, not a flip trigger — KTD4); refuse a foreign one, so a
    #: presented principal is always CHECKED, never ignored.
    ACCEPT = "accept"
    #: The route that issues principals. It cannot require one (that would be
    #: circular); its gate is the mint nonce (KTD11). The header is not read.
    MINT = "mint"


@dataclass(frozen=True)
class RoutePrincipalPosture:
    """One route's posture and the harm that places it there."""

    posture: PrincipalPosture
    harm: str


_REQUIRE = PrincipalPosture.REQUIRE
_REQUIRE_PRESENTED = PrincipalPosture.REQUIRE_PRESENTED
_ACCEPT = PrincipalPosture.ACCEPT

_CALLER_PRINCIPAL_POSTURE: dict[tuple[str, str], RoutePrincipalPosture] = {
    # -- the nine hook routes ------------------------------------------------
    ("POST", "/hooks/pre-read"): RoutePrincipalPosture(_ACCEPT, (
        "a read: registers or refreshes the named identity's SHARED view and "
        "records no attribution. Accepted behaviour for an absent principal, "
        "whether the identity is unbound or bound: the read drains the named "
        "identity's pending notices into its own response; in warn mode a "
        "stale read re-grants the identity SHARED and uses up its stale "
        "warning; and in strict mode, after a stale read is denied, the next "
        "read whose bytes are the recorded content re-grants it SHARED at the "
        "current version (#514), as a denied Bash or Grep command already "
        "does (#242). So a caller naming a bound peer without its principal "
        "takes the peer's notices and warning, which the peer never sees, and "
        "heals the peer's stale view with at most two pre-reads: the first, "
        "of any bytes, arms the recovery unless the peer's own stale deny "
        "already did, and the second carries the hash of the recorded bytes, "
        "or any bytes when the record holds no content claim. A strict-mode "
        "write route then admits the peer's next edit whatever copy it was "
        "built from")),
    ("POST", "/hooks/effect-fence"): RoutePrincipalPosture(_REQUIRE, (
        "gates an escaping effect on the named identity's grant standing: a "
        "caller naming a claimed peer without its principal would be answered "
        "about the PEER's grant and told an irreversible effect may fire")),
    ("POST", "/hooks/pre-edit"): RoutePrincipalPosture(_REQUIRE, (
        "acquires EXCLUSIVE under the named identity, preempting its holders, "
        "and drains its pending notices: a caller without a claimed identity's "
        "principal could take a grant it can then neither commit nor release "
        "(post-edit, either success value, and session-stop refuse it), so the "
        "grant would stand until the max-hold sweep while optimistic peers are "
        "refused other_holder. The trade-off, accepted: a claimed session whose "
        "client cannot present its principal (and cannot recover it by "
        "re-claiming with its stored nonce) has its pre-edit refused, and a "
        "hook client then proceeds uncoordinated, as on any other refusal: the "
        "edit gets no grant, no strict-mode deny and no invalidation of its "
        "peers. That was chosen over admitting an acquire the caller could "
        "neither commit nor release. The class does not stop preemption "
        "itself: a fresh, principal-bearing identity preempts identically "
        "unless its request opts in with if_unheld: true, which is refused "
        "with other_holder while another agent holds the path. An opted-in "
        "request must present its principal whether or not its session was "
        "ever claimed, on an untracked path too: the holder check admits the "
        "caller's own identity, so that identity has to be proven")),
    ("POST", "/hooks/post-edit"): RoutePrincipalPosture(_REQUIRE, (
        "commits a version and records artifacts.last_writer_id under the "
        "named identity (or, on success:false, releases its grant): a caller "
        "without a claimed peer's principal could write under the peer's name "
        "or drop the peer's grant")),
    ("POST", "/hooks/post-edit-cas"): RoutePrincipalPosture(_REQUIRE, (
        "the optimistic commit: bumps a version and records last_writer_id "
        "under the named identity")),
    ("POST", "/hooks/session-stop"): RoutePrincipalPosture(_REQUIRE, (
        "releases every EXCLUSIVE/MODIFIED grant the named identity holds and "
        "drains its notices, and with ended: true forgets its records: a caller "
        "without a claimed peer's principal could end the peer's work")),
    ("POST", "/hooks/session-start"): RoutePrincipalPosture(_ACCEPT, (
        "re-grounding of the named session; names peers only by agent id (R7). "
        "It shows the named identity's pending notices without draining them "
        "and writes only advisory state: the session's display name and, when "
        "the re-grounding is non-empty, its compact-pending flag, which the "
        "named identity's next admit delivers. Accepted behaviour for an "
        "absent principal: a caller naming a bound peer without its principal "
        "can arm that delivery; nothing a later check depends on changes")),
    ("POST", "/hooks/pre-bash"): RoutePrincipalPosture(_ACCEPT, (
        "a read, as pre-read: stale-read detection for paths a shell command "
        "names. Accepted behaviour for an absent principal, as pre-read's: it "
        "drains the named identity's pending notices into its own response, so "
        "a caller naming a bound peer without its principal takes the peer's "
        "notices")),
    ("POST", "/hooks/pre-grep"): RoutePrincipalPosture(_ACCEPT, (
        "a read, as pre-read: stale-read detection for a search root. Accepted "
        "behaviour for an absent principal, as pre-read's: it drains the named "
        "identity's pending notices into its own response, so a caller naming "
        "a bound peer without its principal takes the peer's notices")),
    # -- the five snapshot-session routes (KTD3's own exemption) -------------
    ("POST", "/session/begin"): RoutePrincipalPosture(_ACCEPT, (
        "opens a snapshot session owned by the named identity; the session "
        "token it returns is server-minted and reaches only this caller, and "
        "every later session route is gated by that token's owner binding")),
    ("POST", "/session/read"): RoutePrincipalPosture(_ACCEPT, (
        "gated by the server-minted session token's owner binding, which the "
        "caller cannot assert; an absent principal admits nothing more")),
    ("POST", "/session/commit"): RoutePrincipalPosture(_ACCEPT, (
        "writes attribution, but only through a server-minted session token "
        "bound to its owner, and /session/begin, which mints one for the "
        "session it names, is accept-class too. Accepted behaviour for an "
        "absent principal: a request that presents no principal and names a "
        "bound session commits as that session, so against a live handoff of "
        "the path it is fenced as that session when it is a live record's "
        "giver, completes the record as that session when it is the record's "
        "successor, and is stored as the counterparty of an overtake "
        "otherwise")),
    ("POST", "/session/commit_all"): RoutePrincipalPosture(_ACCEPT, (
        "as /session/commit, over a write-set")),
    ("POST", "/session/heartbeat"): RoutePrincipalPosture(_ACCEPT, (
        "keeps a snapshot session alive; the token's owner binding already "
        "refuses a request naming another session")),
    # -- the four workspace checkpoint-and-restore routes --------------------
    ("POST", "/workspace/checkpoint"): RoutePrincipalPosture(_REQUIRE, (
        "records durable checkpoint-manifest ownership under the named "
        "identity: a caller without a claimed identity's principal could "
        "record a manifest as that identity's. The body's optional "
        "receiver_session_id names a second identity, the one controller "
        "allowed to register a restore of the checkpoint (#191); it is "
        "recorded, not acted as, so the check applies to session_id only")),
    ("POST", "/workspace/restore/status"): RoutePrincipalPosture(_REQUIRE, (
        "writes durable restore progress that crash-resume acts on, as a "
        "controller derived from the named session: the checkpoint's receiver "
        "binding and registration claim (#191) refuse any other controller, "
        "so a caller without a claimed receiver's principal could conclude "
        "that receiver's restore. A caller naming an unclaimed identity is "
        "admitted as that identity, so the gate binds a controller only as "
        "far as its session claimed a principal")),
    ("POST", "/workspace/restore/member"): RoutePrincipalPosture(_REQUIRE, (
        "writes a member's durable restore terminal (the delete half of a "
        "registration), gated on the derived controller as "
        "/workspace/restore/status is")),
    ("POST", "/workspace/restore/register"): RoutePrincipalPosture(_REQUIRE, (
        "a version-bumping write registered under a controller identity "
        "derived from the named session: a caller without a claimed session's "
        "principal could register a restore as that session's")),
    # -- the mint itself -----------------------------------------------------
    ("POST", "/principal/claim"): RoutePrincipalPosture(PrincipalPosture.MINT, (
        "issues principals; requiring one would be circular, and its gate is "
        "the mint nonce (first claim wins, a retry must present the same nonce)")),
    # -- the four grant-handoff verbs (#185) ---------------------------------
    ("POST", "/handoff/transfer"): RoutePrincipalPosture(_REQUIRE, (
        "hands the claims the named identity presents to a successor and "
        "records the named session as the giver, fenced from writing those "
        "paths until the handoff ends: a caller without a claimed session's "
        "principal could give away that session's claim and leave it unable "
        "to write the path")),
    ("POST", "/handoff/accept"): RoutePrincipalPosture(_REQUIRE, (
        "marks a live handoff to the named session completed: a caller "
        "without the successor's principal could accept a handoff in its "
        "name")),
    ("POST", "/handoff/decline"): RoutePrincipalPosture(_REQUIRE, (
        "ends a live handoff to the named session and lifts its giver's "
        "fence: a caller without the successor's principal could refuse a "
        "handoff in its name and reopen the path to the giver")),
    ("POST", "/handoff/withdraw"): RoutePrincipalPosture(_REQUIRE, (
        "ends the named session's live handoff and lifts its fence: a caller "
        "without the giver's principal could withdraw the handoff, so the "
        "giver's late write would land where its successor was told to "
        "write")),
    # -- the basis check and the commit under a basis -------------------------
    ("POST", "/basis/check"): RoutePrincipalPosture(_ACCEPT, (
        "a read: compares the versions and registrations a caller recorded "
        "with the coordinator's rows and answers proceed or hold. The answer "
        "does not depend on who asks, and the check registers, grants, drains "
        "and records nothing for the named identity. Accepted behaviour for an "
        "absent principal: a caller naming a bound peer learns only what any "
        "caller asking about the same paths learns")),
    ("POST", "/basis/commit"): RoutePrincipalPosture(_REQUIRE, (
        "the optimistic commit under a recorded basis: bumps the target's "
        "version and records last_writer_id under the named identity, and "
        "completes or overtakes a handoff of the target as that identity")),
    # -- the effect-outcome record --------------------------------------------
    # No client older than the principal calls these, so none admits an absent
    # principal for an identity nobody claimed.
    ("POST", "/hooks/effect-begin"): RoutePrincipalPosture(_REQUIRE_PRESENTED, (
        "records an effect key with the named identity as its owner, the one "
        "identity that may settle it while no reconciler is named. Without a "
        "principal any bearer holder could begin a key as another session, "
        "own its settle, and park it unknown")),
    ("POST", "/hooks/effect-settle"): RoutePrincipalPosture(_REQUIRE_PRESENTED, (
        "records an effect's outcome as the named identity. While a reconciler "
        "is named only the reconciler may settle, and while none is only the "
        "identity that began the key; without a principal any bearer holder "
        "could settle as either, and mark an effect that ran as rejected")),
    ("POST", "/hooks/effect-record"): RoutePrincipalPosture(_REQUIRE_PRESENTED, (
        "reads an effect record, which names its owner and its settler. It "
        "writes nothing, and is served on the posture of the two routes that "
        "write one, so every effect route proves the identity it names")),
}
"""Route -> caller-principal posture, over EVERY route that reads a
``session_id`` and no other. The require-class harm is what an absent
principal admits for an identity a client has CLAIMED; a request naming an
identity nobody claimed (a client predating the principal) is admitted and
counted on the require and accept classes (the mint reads no principal), as it
was before, with two exceptions that refuse an absent principal whatever
identity the request names: a pre-edit that opts in
with ``if_unheld: true``, and every route of the require-presented class (the
effect begin, settle and record routes). An accept-class entry states what an absent principal is nonetheless
ALLOWED to do there — the accepted behaviour, not only the harm it rules out.
The lookup in :func:`_admit_caller` has no
default: a route missing here fails loudly (500) rather than falling to a
residual class, and a test pins the key set to the routes that read one."""

# Sent on a require-class route for a session that IS bound, and, whatever
# session it names, for an opted-in pre-edit and for any request to a
# require-presented route; an accept-class request, or a require-class one from
# a session nobody claimed, is admitted without a principal.
_CALLER_PRINCIPAL_ABSENT_ERROR = (
    f"missing {CALLER_PRINCIPAL_HEADER} header: this route requires the caller "
    f"principal that POST /principal/claim bound to the session_id it names "
    f"({CALLER_PRINCIPAL_ABSENT_REASON})"
)
# Sent on every class for a presented principal that is not the one bound to the
# named session — including one presented for a session nobody claimed, where
# nothing is bound and so no presented value can match.
_CALLER_PRINCIPAL_FOREIGN_ERROR = (
    f"the {CALLER_PRINCIPAL_HEADER} header is not the caller principal bound to "
    f"the session_id this request names ({CALLER_PRINCIPAL_FOREIGN_REASON})"
)
_CALLER_PRINCIPAL_ERRORS: dict[str, str] = {
    CALLER_PRINCIPAL_ABSENT_REASON: _CALLER_PRINCIPAL_ABSENT_ERROR,
    CALLER_PRINCIPAL_FOREIGN_REASON: _CALLER_PRINCIPAL_FOREIGN_ERROR,
}
"""The ``error`` text of a principal refusal, keyed by its reason. The 400 body
is ``{"error": <text>, "reason": <reason>}``: ``error`` keeps the key every
non-200 body carries (the CLI reads it), and ``reason`` is the typed key a
client classifies the refusal by — by equality against
:data:`~ccs.core.exceptions.CALLER_PRINCIPAL_REFUSAL_REASONS`, never by a
substring of ``error``. Each text names the header and ends with its reason, so
an absent principal and a foreign one stay distinguishable from either key (a
phase is diagnosable from the refusal alone). Neither carries a principal."""


def _admit_caller(
    req: _RequestProtocol,
    coordinator: CoordinatorHTTPServer,
    presented: PresentedCaller,
) -> UUID | None:
    """Apply the dispatched route's posture to ``presented``.

    Returns the composite agent id the request acts as, or ``None`` after
    writing the HTTP 400 refusal. On a require-class route, and whenever a
    principal IS presented, the id comes from
    :meth:`PresentedCaller.attributed_agent_id`, which owns the rule: a
    presented principal must be the bound one; none may be presented only for
    an identity nobody has claimed. An accept-class request presenting none is
    admitted under the unverified derivation; a require-presented one is
    refused, from the request alone, whatever identity it names. Every
    admission without a principal — accept-class, or require-class on an
    unbound identity — is counted (a local diagnostic); every refusal is
    counted separately and logged, by :func:`_refuse_caller`.

    The gate runs BEFORE any handler mutation — the display-name registration,
    the heartbeat, the re-grounding flag, a notice drain, a grant — so a
    refused request has changed nothing, and a client may retry it once it
    holds the right principal.

    It never waits longer than the handler watchdog: see
    :func:`_attributed_within_deadline`. A gate that cannot decide in time
    writes what the request's timed-out work body would answer (past a full
    watchdog queue, the 503) and returns ``None`` too — neither admitted nor
    refused, so it is counted by neither principal counter."""
    posture = _CALLER_PRINCIPAL_POSTURE[req._route_key].posture
    unverified = session_to_agent_id(presented.session_id, presented.subagent_id)
    if posture is PrincipalPosture.MINT:
        return unverified
    if posture is PrincipalPosture.ACCEPT and presented.principal is None:
        coordinator.increment_caller_principal_absent()
        return unverified
    if posture is PrincipalPosture.REQUIRE_PRESENTED and presented.principal is None:
        _refuse_caller(req, coordinator, CALLER_PRINCIPAL_ABSENT_REASON)
        return None
    try:
        agent_id = _attributed_within_deadline(req, coordinator, presented)
    except CallerPrincipalRefused as exc:
        _refuse_caller(req, coordinator, exc.reason)
        return None
    if agent_id is None:
        return None
    if presented.principal is None:
        # Require-class, admitted without a principal: the identity is unbound.
        coordinator.increment_caller_principal_absent()
    return agent_id


def _attributed_within_deadline(
    req: _RequestProtocol,
    coordinator: CoordinatorHTTPServer,
    presented: PresentedCaller,
) -> UUID | None:
    """:meth:`PresentedCaller.attributed_agent_id`, decided without waiting
    past the handler watchdog.

    The service's binding cache answers on this thread, touching no registry:
    a bound identity, and — after one read of the store — an unbound one
    (the negative tier, so a client that never claims stops costing a registry
    read per request). On a store other coordinators bind into, the service
    caches no unbound answer, so there a request naming an unbound identity
    is always a miss. Only a cache miss reads the durable store, and that read
    waits on the registry lock, so it runs in the watchdog pool and STARTS this
    request's watchdog deadline: the work body later gets only what the lookup
    left of it (:func:`_watchdog_deadline`), and gate plus body stay inside one
    ``HANDLER_TIMEOUT_SEC``. Were the read made here instead, a client that
    never claims (KTD15) would wait on registry contention with no deadline on
    every require-class route — pre-edit included.

    Returns the agent id, or ``None`` after writing the answer itself, one of
    three: the watchdog pool's queue-overflow 503; when the lookup is not done
    by the deadline, exactly what the request's timed-out work body would
    answer (:func:`_gate_degraded_answer`: the route's degraded envelope, or
    the answer its handler chose from the body), counted as a watchdog timeout
    like a timed-out work body; and when the lookup RAISED anything but a
    refusal — the registry read failing once ``busy_timeout`` elapsed, say —
    exactly the route's internal-error envelope, logged as a failed work body
    is (:func:`_answer_handler_error`). That last arm is what keeps the gate
    and the body on one error contract: were the raise left to the
    dispatcher's 500, a degrade-mode ``CoherentVolume`` would read the answer
    as "no coordinator" and write with no grant, where the typed 200 raises in
    both of its modes. Raises :class:`CallerPrincipalRefused` for a refusal
    decided within the deadline, which stays an HTTP 400."""
    service = coordinator.service
    try:
        return presented.attributed_agent_id(service, cached_only=True)
    except CallerPrincipalUncached:
        pass
    if _watchdog_queue_overflowed(req, coordinator):
        return None
    deadline = _start_watchdog_deadline(req)
    method, path = req._route_key
    try:
        return coordinator.run_admission_lookup(
            lambda: presented.attributed_agent_id(service), deadline=deadline
        )
    except CallerPrincipalRefused:
        raise
    except FuturesTimeout:
        coordinator.increment_watchdog_timeout()
        logger.warning(
            "caller-principal lookup on %s %s timed out after %ss; degrading",
            method, path, HANDLER_TIMEOUT_SEC,
        )
        req._json(200, _gate_degraded_answer(req))
        return None
    except Exception as exc:
        # Ordered after the refusal and the timeout: both are Exceptions too
        # (the futures timeout is the builtin TimeoutError since 3.11). The
        # lookup only reads, so nothing landed; the request was neither
        # admitted nor refused, so neither principal counter moves.
        _answer_handler_error(
            req, coordinator, exc, failed=f"caller-principal lookup on {method} {path}"
        )
        return None


def _refuse_caller(
    req: _RequestProtocol, coordinator: CoordinatorHTTPServer, reason: str
) -> None:
    """Answer a principal refusal: HTTP 400 ``{"error", "reason"}``.

    Counted and logged at INFO with the route and the reason BEFORE the answer
    goes out, so an operator can see a session being refused — the hook client
    exits 0 on a refusal and Claude Code shows no stderr, so nothing else
    would. Only the reason is read: neither the presented principal nor the
    bound one reaches the log, the counter or the body (R5)."""
    coordinator.increment_caller_principal_refused()
    method, path = req._route_key
    logger.info("caller principal refused on %s %s (%s)", method, path, reason)
    req._json(400, {"error": _CALLER_PRINCIPAL_ERRORS[reason], "reason": reason})


def _presented_caller(
    req: _RequestProtocol, session_id: str, subagent_id: str | None = None
) -> PresentedCaller:
    """The acting identity this request presents: the body's ``session_id``
    and subagent id, and the header's principal (an empty header is absent)."""
    principal = req.headers.get(CALLER_PRINCIPAL_HEADER) or None
    return PresentedCaller(session_id=session_id, subagent_id=subagent_id, principal=principal)


# ``monotonic_seconds`` moved to ``ccs.core.clock`` (WV plan Unit 3) so the
# workspace capture engine shares the coordinator's ONE wall-clock tick basis
# without importing this server module. Re-exported here under the same name —
# every existing import site (``lifecycle.py``'s lazy import, tests) is
# unchanged. See the ``ccs.core.clock.monotonic_seconds`` docstring for the
# wall-clock-not-monotonic rationale (the F1 sweep bug).


# ----------------------------------------------------------------------
# Boundary validators (Adv-review hardening A2 + A3 + A8)
# ----------------------------------------------------------------------


_SUBAGENT_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


def read_subagent_id(body: dict) -> str | None:
    """SB-25: optional subagent identity from the hook request body.

    Accepts the documented snake_case ``agent_id`` with a defensive fallback
    to the transcript-observed camelCase ``agentId`` (exact wire casing is
    pinned by the R6 live capture; until then both are honored). Additive +
    backward-compatible: absent, non-string, or out-of-shape values resolve
    to ``None`` — the parent identity — never a 400.
    """
    raw = _raw_subagent_id_value(body)
    # fullmatch (not match): Python's `$` also matches just before a trailing
    # newline, so `.match("abc\n")` would ACCEPT it — but JS's `$` does not,
    # so a trailing-newline id would fork the composite agent_id across
    # backends. fullmatch closes that byte-parity gap.
    if isinstance(raw, str) and _SUBAGENT_ID_RE.fullmatch(raw):
        return raw
    return None


def _raw_subagent_id_value(body: dict) -> object:
    """Raw subagent-id value, snake_case preferred (SB-25). Byte-parity with
    the Node reader: an explicitly-present ``agent_id`` (even null) is NOT
    overridden by ``agentId`` — only an ABSENT ``agent_id`` key falls back."""
    return body.get("agent_id", body.get("agentId"))


def has_subagent_id_field(body: dict) -> bool:
    """True iff the body carries a present, non-null, non-empty subagent-id
    value of ANY type — regardless of whether it passes :data:`_SUBAGENT_ID_RE`.
    Lets the destructive session-stop path distinguish "absent → legitimate
    parent stop" from "present-but-malformed → refuse, never degrade to
    releasing the parent's grants" (the P1 subagent-stop safety fix).

    Covering non-string types (int/list/dict/bool) matters: a present
    ``agent_id: 42`` must be REFUSED, not treated as absent and degraded to the
    parent identity. Read paths don't carry this guard — a malformed id
    degrading to parent attribution there is benign."""
    raw = _raw_subagent_id_value(body)
    return raw is not None and raw != ""


def has_malformed_subagent_id(body: dict) -> bool:
    """True iff the body carries a subagent id that is present but does not
    parse. An opted-in pre-edit refuses one rather than reading it as the
    parent, and the hook client checks the same rule before it sends one."""
    return has_subagent_id_field(body) and read_subagent_id(body) is None


_MALFORMED_SUBAGENT_ERROR = "agent_id must be 1-64 chars of [A-Za-z0-9_-]"
"""The 400 ``error`` for a present-but-malformed subagent id on a route that
refuses one rather than reading it as the parent (session-stop, the transfer,
an opted-in pre-edit) -- the effect fence's wording, so a client sees one
phrase for one fault."""

_AGENT_ID_RE = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|[0-9a-f]{32}",
    re.IGNORECASE,
)
"""The two spellings the coordinator publishes an agent id in: the hyphenated
form ``/status`` lists (``str(uuid)``) and the 32-hex form a stale summary
names a writer by (``uuid.hex``). Matched with ``fullmatch``; nothing else
``uuid.UUID`` would parse (braces, a ``urn:uuid:`` prefix) is accepted."""


def parse_agent_id(value: Any) -> UUID | None:
    """A successor id named on the wire, as a UUID; ``None`` when it is not a
    well-formed agent id in one of the two published spellings
    (:data:`_AGENT_ID_RE`). A transfer refuses every grant of a request whose
    successor is ``None`` here (``handoff_successor_malformed``)."""
    if not isinstance(value, str) or _AGENT_ID_RE.fullmatch(value) is None:
        return None
    return UUID(value)


def validate_session_id(
    session_id: Any,
) -> tuple[Literal["MISSING", "MALFORMED"], str] | None:
    """Return (error_kind, reason) if invalid, None if valid. UUID-shape required.

    AC-51 / finding #51: structured error kind lets callers branch on MISSING vs
    MALFORMED without string-prefix matching (``err.startswith(...)``).
    """
    if not isinstance(session_id, str):
        return ("MISSING", "missing session_id")
    if not _SESSION_ID_RE.match(session_id):
        return ("MALFORMED", "session_id must be a UUID (8-4-4-4-12 hex with hyphens)")
    return None


def validate_path(path: Any) -> str | None:
    """Server-side authoritative path check. Return reason if invalid,
    None if valid. The coordinator stores paths as parent-repo-relative
    — KTD-7 normalization happens client-side (the hook script must
    compute repo-relative from CC's absolute tool_input.file_path).
    The boundary validation here is defense-in-depth against bad hook
    clients AND prose-injection abuse (Adv #4 + Adv #11).

    M-02 layer-distinction note: this is the STRICTER server-side check
    (rejects non-string types, leading backslash, control characters,
    paths longer than MAX_PATH_LEN). The CLI-side counterpart is
    :func:`ccs.cli._coherence_client.validate_relative_path` — lighter
    (string-typed-input assumed, just empty/leading-slash/`..` checks),
    runs before the HTTP request is built for fast operator feedback.
    This function is the authoritative gate; do NOT remove either —
    they live at different layers of the trust boundary.
    """
    if not isinstance(path, str):
        return "path must be a string"
    if not path:
        return "path is empty"
    if len(path) > MAX_PATH_LEN:
        return f"path exceeds {MAX_PATH_LEN} chars"
    if path.startswith("/"):
        return "path must be relative (no leading /)"
    if path.startswith("\\"):
        return "path must be relative (no leading \\)"
    # ANY control character rejected — guards against newline injection into
    # additionalContext prose (Adv #11) and other terminal-control mischief.
    if any(ord(c) < 0x20 or ord(c) == 0x7F for c in path):
        return "path contains control characters"
    # .. traversal at any segment boundary
    parts = path.replace("\\", "/").split("/")
    if ".." in parts:
        return "path contains '..' traversal"
    return None


def _read_request_name(body: dict, coordinator: CoordinatorHTTPServer) -> RequestName | str:
    """The name a hook request's ``path`` and ``name_kind`` carry, through the
    request door, or the route's 400 path error: :func:`validate_path`'s
    reason, a missing or non-string path answered as ``missing or empty
    path``, which a ``name_kind`` other than ``"file"`` or ``"key"`` gets too.
    Keys pass the same validation, the length limit included."""
    path = body.get("path", "")
    path_err = validate_path(path)
    if path_err:
        return "missing or empty path" if path_err in ("path is empty", "path must be a string") else path_err
    name = request_name(coordinator, path, body.get("name_kind", "file"))
    return "missing or empty path" if name is None else name


def validate_content_hash(content_hash: Any, *, required: bool) -> str | None:
    """Return reason if invalid, None if valid. content_hash is OPTIONAL on
    pre-read (the caller may not have it yet) but REQUIRED on post-edit
    (the caller just wrote the file and computed it). Empty string is
    always rejected to avoid the silent-record-known-wrong-hash anti-pattern."""
    if content_hash is None and not required:
        return None
    if not isinstance(content_hash, str):
        return "content_hash must be a string"
    if not content_hash:
        return "content_hash is empty (omit the field instead if unknown)"
    if not _CONTENT_HASH_RE.match(content_hash):
        return "content_hash must be 64 hex characters (sha-256)"
    return None


# Sentinel recorded hash carrying no real content claim: launch-gate
# scenarios inject artifact rows with "f"*64 (no real SHA-256 matches it,
# guaranteeing hash_differs on the stale path). The other no-claim seed —
# "" from KTD-9 first observations without a caller hash — surfaces as
# ``None`` on the Artifact, so truthiness checks already exclude it. The
# fresh-SHARED mismatch signal must not fire against either.
_F_SENTINEL_CONTENT_HASH = "f" * 64

# Survivor #6 v1 (R2): a SHARED-holder hash mismatch is treated as the benign
# commit→disk-write lag (not a foreign edit) only when THIS session's own
# commit is within this window of the read. Generous on purpose — the flush
# after a commit_cas WIN is normally sub-second, so a value well above that
# avoids false-denies during a slow flush, at the cost of a narrow
# false-negative (a foreign edit within the window of a same-session commit).
# The fresh_shared_hash_mismatch counter remains the regression guard.
_SHARED_FOREIGN_DENY_LAG_WINDOW_SEC = 5.0


# ----------------------------------------------------------------------
# One identity per file: the start-time merge and the fold index
# ----------------------------------------------------------------------


def _resolve_row_file(canonical_root: str, name: str) -> ResolvedFile | None:
    """The file ``name`` reaches under the canonical root, through the
    platform's own resolver, so the spelling is the one the disk stores. None
    when the name reaches nothing, or something outside the root."""
    try:
        real_path = native_spelling(os.path.join(canonical_root, name))
        spelling = os.path.relpath(real_path, canonical_root)
        if not is_inside_root(spelling):
            return None
        info = os.stat(real_path)
    except (OSError, ValueError):
        # A name that reaches nothing (or holds a NUL a path cannot carry)
        # confirms nothing: it stays out of every group.
        return None
    return ResolvedFile(
        dev=info.st_dev, ino=info.st_ino, real_path=real_path, disk_spelling=spelling
    )


def find_fold_groups(
    rows: Sequence[FoldRow], profile: FoldProfile, root: Path
) -> list[FoldGroup]:
    """Read-only: the groups of file rows the disk confirms as one file, each
    with the disk's spelling of the file and the hash of its bytes in the
    format the hook clients and the volume record."""
    try:
        canonical_root = native_spelling(root)
    except OSError:
        return []
    groups: list[FoldGroup] = []
    for key, keyed in colliding_rows(rows, profile).items():
        resolved = [_resolve_row_file(canonical_root, row.name) for row in keyed]
        for grouped, file in same_file_groups(keyed, resolved):
            groups.append(FoldGroup(
                profile=profile, key=key, ids=tuple(row.id for row in grouped),
                disk_spelling=file.disk_spelling,
                disk_hash=hash_regular_file(Path(file.real_path)),
            ))
    return groups


def _merge_one_group(
    registry: SqliteArtifactRegistry, group: FoldGroup, now_unix: float
) -> None:
    rows = ", ".join(row_id.hex for row_id in group.ids)
    try:
        outcome = registry.merge_fold_group(group, now_unix)
    except Exception as exc:  # noqa: BLE001 — any failure, a state-log callback's included
        # The rows stay apart and the index serves them as one file; the next start retries.
        logger.warning("fold merge of rows %s failed and was rolled back: %s", rows, exc)
        return
    if not outcome.merged:
        logger.warning("fold merge of rows %s skipped: %s", rows, outcome.reason)
        return
    survivor = outcome.survivor_id.hex if outcome.survivor_id is not None else "?"
    keeper = outcome.keeper_agent_id.hex if outcome.keeper_agent_id is not None else "nobody"
    demoted = ", ".join(agent_id.hex for agent_id in outcome.demoted_writers) or "none"
    logger.info(
        "fold merge: rows %s merged into %s; write grant kept by %s; demoted writers: %s",
        rows, survivor, keeper, demoted,
    )


def _refuse_a_disk_postgres_cannot_key(backend: str, fold_profile: _fs_profile.FoldProfileResult) -> None:
    """Refuse a Postgres start unless the probe classified the workspace disk
    as folding no names. A Postgres store keeps no fold index and keys each
    file by the name as sent, so on a disk that folds, two spellings of one
    file would be two records with separate write grants."""
    if backend != POSTGRES_BACKEND:
        return
    if fold_profile.status == "classified" and fold_profile.profile == "none":
        return
    if fold_profile.status == "classified":
        found = f"folds names (fold profile {fold_profile.profile})"
    else:
        found = f"could not be classified ({fold_profile.reason})"
    raise BackendBindRefused(
        BIND_CAUSE_FOLD_PROFILE,
        f"the workspace disk {found}, and a Postgres-backed coordinator needs a disk that folds no names",
    )


def prepare_fold_index(
    registry: SqliteArtifactRegistry, root: Path, fold_profile: _fs_profile.FoldProfileResult
) -> None:
    """Once per start, after the store opened and the probe ran and before the
    service exists: merge the groups the disk confirms, then build the fold
    index and log each key several rows still share. Without the
    single-writer lock another coordinator may hold the same store, so names
    stay exact: nothing merges and no index is built."""
    if not registry.holds_writer_lock:
        logger.warning(
            "fold index: not built; without the single-writer lock names match exactly as given"
        )
        return
    profile = fold_profile.profile
    now_unix = time.time()
    for group in find_fold_groups(registry.file_rows_for_fold(), profile, root):
        _merge_one_group(registry, group, now_unix)
    for bucket in registry.build_fold_index(profile):
        # JSON keeps a newline in a name from splitting the log line.
        logger.warning(
            "fold bucket %s: rows %s resolve to %s",
            json.dumps(bucket.key, ensure_ascii=False),
            ", ".join(row_id.hex for row_id in bucket.ids),
            bucket.ids[0].hex,
        )


# ----------------------------------------------------------------------
# Server shell
# ----------------------------------------------------------------------


class CoordinatorHTTPServer:
    """Holds the wired-up coordinator state and a stdlib ThreadingHTTPServer.

    Caller (Unit 5 ``lifecycle.ensure_coordinator``) instantiates this then
    calls :meth:`serve_in_thread` to start a daemon-thread serving loop. The
    ``port`` attribute is populated once the OS picks one (port=0 binding).
    ``fold_profile`` is the workspace disk's fold profile, found once at
    construction (:mod:`ccs.adapters.claude_code.fs_profile`).
    ``holds_workspace_lock`` says the caller holds the workspace lock for the
    coordinator's life, as the lifecycle does: a Postgres store has no writer
    lock of its own, so without it the disk probe runs unlocked."""

    def __init__(
        self,
        coordinator_root: Path,
        *,
        port: int = 0,  # 0 = OS picks
        bind_host: str = "127.0.0.1",
        agent_names: dict[UUID, str] | None = None,
        state_log: Callable[[dict[str, Any]], None] | None = None,
        instance_id: str | None = None,
        on_migrated: Callable[[int], None] | None = None,
        holds_workspace_lock: bool = False,
        tls: TlsServerConfig | None = None,
    ) -> None:
        self.coordinator_root = Path(coordinator_root).resolve()
        self._holds_workspace_lock = holds_workspace_lock
        # #498: before the store open, the policy load and the secret read
        # below, any of which would follow a link in .coherence. Lifecycle
        # checks first; this catches a link made since, and a direct build.
        check_coherence_dir(self.coordinator_root)
        self.bind_host = bind_host
        # Host-header allowlist: loopback always, plus a validated non-loopback
        # bind. Validates bind_host here at construction — a disallowed bind
        # (wildcard, loopback alias, link-local, CGNAT, public, or non-loopback
        # without the CCS_REMOTE_COORDINATOR opt-in) raises.
        self.host_allowlist = build_host_allowlist(bind_host)
        # The bearer secret crosses a non-loopback bind's link, so such a bind is
        # admitted only by the transport guard, and only on a store that compares
        # the coordinator epoch. Both checks and the load of the certificate and
        # key run before the store opens and the socket binds: a refused start
        # leaves nothing behind.
        assert_serve_transport_acknowledged(bind_host, has_tls=tls is not None)
        refuse_uncompared_epoch(selected_backend_kind(), bind_host)
        self._tls_context = None if tls is None else load_server_context(tls)
        # Monotonic reference points (NOT wall-clock): idle/uptime deltas must
        # survive NTP steps and suspend/resume (finding L5). time.time() stays
        # reserved for operator-facing absolute timestamps elsewhere.
        self._started_at = time.monotonic()
        self._last_request_at = self._started_at
        self._shutting_down = False
        self._shutdown_sequence: Callable[[], object] | None = None
        # "draining" is a halfway state between
        # serving and shutting_down. While true, new pre-edit requests are
        # rejected (would mint an EXCLUSIVE that the agent can never
        # post-edit since shutdown is imminent). All other endpoints —
        # pre-read, post-edit, session-stop, status — continue to be
        # served so in-flight pre-edit→post-edit chains can complete
        # naturally. Set by /admin/prepare-for-migration; cleared only
        # at process exit (no rollback path).
        self._migration_draining = False
        self._agent_names: dict[UUID, str] = dict(agent_names or {})
        # R10 (Unit 6): explicit lock around _agent_names mutation. CPython's
        # GIL makes single-key dict assignment effectively atomic today, but
        # the project standard is "don't rely on GIL" so the contract holds
        # on PyPy / future free-threading builds and so the snapshot pattern
        # at _handle_status (list(items()) under the lock) sees a consistent
        # view. threading.Lock per pattern (NOT RLock — no nested acquisition).
        self._agent_names_lock = threading.Lock()
        # v0.1.1 KTD-G item 3: surface watchdog/concurrency degradation
        # rather than letting it stay silent. Counters are read by
        # _handle_status; incremented in _run_or_degrade (timeouts +
        # queue overflows) and _ThreadingHTTPServer.process_request
        # (handler concurrency overflows).
        #
        # REL-03 (free-threading-safe): under CPython's traditional
        # build, ``x += 1`` on an int attribute is effectively atomic
        # because the GIL serializes bytecode execution. Under Python
        # 3.13+ free-threaded builds (PEP 703) and on PyPy, that
        # guarantee is gone — concurrent threads can read-modify-write
        # the same counter and tear increments. These counters (and the
        # watchdog late-completion / late-abort pair, #338) are
        # operator-facing reliability signals (a missed bump means
        # an under-reported degradation event in a bug report), so
        # protect their mutation with a lock. Product-signal counters
        # (intra_task_acquire_release_total, stale_warning_*_total)
        # stay GIL-reliant per the reviewer's recommendation: they're
        # advisory ratios, not absolute counts.
        self._reliability_counter_lock = threading.Lock()
        self._watchdog_timeouts_total: int = 0
        self._watchdog_queue_overflows_total: int = 0
        # Silent 401 surface. Both hook clients refuse before they send
        # when hook.secret is missing, so a 401 from one means it holds a
        # key this coordinator does not hold: the file was replaced
        # while the coordinator ran (it reads the file once, at start),
        # or a client kept a key from before a rotation. Every request
        # from that client 401s and the client degrades silently, so the
        # counter + WARNING log are the only operator signal. 60s dedupe
        # avoids spamming the log in a burst.
        # ``self._last_401_warn_at`` is the monotonic timestamp of the
        # last warning emission.
        self._auth_401_total: int = 0
        self._last_401_warn_at: float = 0.0
        self._auth_401_warn_lock = threading.Lock()
        # P1 #5 detection-only: when ``run_with_watchdog`` raises
        # FuturesTimeout, the handler returns degraded — but the
        # underlying ``work()`` future is left running in the pool
        # (cancel_futures=False). If it eventually completes
        # successfully, any state it mutated (EXCLUSIVE grant from
        # ``service.write``, for instance) lands in the registry AFTER
        # the agent received a degraded response — a phantom grant the
        # agent will never post-edit. We can't cancel the future
        # without invasive cancel-token plumbing through service.write,
        # but we CAN detect it: every timed-out future gets a
        # done_callback that bumps this counter if the future eventually
        # finished without exception, and logs it at the level
        # :func:`_late_work_may_have_landed_a_guarded_mutation` picks
        # (#338). Operators see
        # the symptom via ``/status?detail=metrics`` even when the
        # cause is rare (4s deadline + 1.5s busy_timeout = real-world
        # only hits with a wedged SQLite or contended drive).
        self._watchdog_late_completion_total: int = 0
        # A6: a watchdog-timed-out future that aborted cleanly at the registry
        # write lock (abort_guard) before mutating — the mitigation working.
        # Also a deny body that reached its decision after the watchdog
        # answered (#236): that abort means no deny was recorded, not that
        # nothing mutated. Distinct from late_completion (which is an
        # UNmitigated phantom).
        self._watchdog_late_aborts_total: int = 0

        # KTD-I (Unit 5 L2) — in-flight handler counter. Incremented at
        # dispatch entry via :meth:`acquire_handler_slot`, decremented in
        # the handler's finally via :meth:`release_handler_slot`.
        # :meth:`shutdown` blocks on the counter reaching zero for up to
        # IN_FLIGHT_DRAIN_TIMEOUT_SEC before closing the SQLite registry,
        # so a handler mid-write doesn't see ProgrammingError on a closed
        # connection (silent hang → observable 500 at worst).
        self._in_flight_lock = threading.Lock()
        self._in_flight_zero = threading.Condition(self._in_flight_lock)
        self._in_flight = 0
        self._in_flight_drain_timed_out = False

        # KTD-H/I/L3 (Unit 5 L3) — cold-start timing populated by the
        # lifecycle winner path after self-probe completes. Telemetry
        # surface for the future /status endpoint (Unit 8). 0.0 until the
        # lifecycle module sets it; remains 0.0 when the server is
        # constructed directly in tests.
        self.cold_start_duration_ms: float = 0.0

        # #187 — the stable-grant sweep thresholds, in seconds, that the
        # lifecycle winner path started this coordinator's sweep with. Set
        # before serve_in_thread(), so no handler sees them change. None when
        # no sweep enforces them: the server was constructed directly (tests,
        # the corpus harness), or lifecycle ran no sweep or one whose passes
        # all fail (a threshold or the transient timeout below 1). Lifecycle
        # hands over plain values; this module never imports lifecycle (it
        # imports this one).
        self.grant_heartbeat_timeout_sec: int | None = None
        self.grant_max_hold_sec: int | None = None

        # KTD-J (Unit 8) — telemetry counters. CACHE, not persistent
        # state: reset to 0 on coordinator respawn (do NOT persist in
        # state.db per the plan rationale). Plain ints — CPython's
        # GIL guarantees atomicity for ``+= 1``; the contract is
        # "advisory, not auditable", so a missed increment on a
        # future free-threading build is acceptable.
        #
        # Per-endpoint request counters — drive operator visibility
        # into which hooks fire and how often. Surfaced via
        # /status?detail=full and /status?detail=metrics.
        self._endpoint_counters: dict[str, int] = {
            "pre_read_total": 0,
            "pre_edit_total": 0,
            "post_edit_total": 0,
            "post_edit_cas_total": 0,
            "session_stop_total": 0,
            "session_start_total": 0,
            "pre_bash_total": 0,
            "pre_grep_total": 0,
            "policy_track_total": 0,
            "policy_untrack_total": 0,
            "status_total": 0,
            # Registered in _ENDPOINT_COUNTER_NAMES *and* here, in one edit:
            # increment_endpoint_counter ignores an unknown name by contract,
            # so a route named there but missing here is counted nowhere while
            # still looking wired up at both call sites.
            "effect_fence_total": 0,
            # Same rule as effect_fence_total above: registered in
            # _ENDPOINT_COUNTER_NAMES too, or the mint is counted nowhere.
            "principal_claim_total": 0,
            # The four grant-handoff verbs (#185), on the same rule.
            "handoff_transfer_total": 0,
            "handoff_accept_total": 0,
            "handoff_decline_total": 0,
            "handoff_withdraw_total": 0,
            # The basis check and the commit under a basis, on the same rule.
            "basis_check_total": 0,
            "basis_commit_total": 0,
            # The three effect-record routes, on the same rule.
            "effect_begin_total": 0,
            "effect_settle_total": 0,
            "effect_record_total": 0,
        }
        self._endpoint_counters_lock = threading.Lock()

        # KTD-J product-signal counters. These shape v0.2 / hosted-tier
        # decisions, so each has documented economic meaning.
        #
        # intra_task_acquire_release_total: how often a session acquired
        # EXCLUSIVE and released within the same dispatch chain. Sizes
        # the hosted-tier upsell argument (signal that fine-grained
        # write protection is exercised, not idle).
        #
        # stale_warning_emitted_total: how often /hooks/pre-read or
        # /hooks/pre-bash returned a stale-summary response. Denominator
        # for the operator-computed re-read rate.
        #
        # stale_warning_reread_total: how often the agent re-read after
        # a stale warning (heuristic: same session re-reads same path
        # within HANDLER_TIMEOUT_SEC × 4 of receiving a stale warning).
        # Numerator for re-read rate; operator computes the ratio at
        # query time.
        self._intra_task_acquire_release_total: int = 0
        self._stale_warning_emitted_total: int = 0
        self._stale_warning_reread_total: int = 0

        # v0.2 Unit 4 (KTD-V minimal + KTD-J extension): strict-mode
        # telemetry counters surfaced via /status?detail=metrics. Three
        # counters:
        # - strict_mode_denials_total: bumped on every strict-mode deny
        #   emission across all 4 handlers (Read / Edit/Write / Bash /
        #   Grep). Operator-visible measure of strict mode's active
        #   workload.
        # - strict_mode_routed_around_via_bash_total: bumped in
        #   _handle_pre_bash when a strict-deny fires AND a prior Read
        #   strict-deny was logged for the same (session, path) within
        #   STRICT_DENY_ROUTE_AROUND_WINDOW_SEC (default 30). Measures
        #   the Phase 0 H4 routing pattern in live operation.
        # - audit_log_mode_drift_total: bumped when audit.log mode
        #   differs from 0o600 at append time. Operator chmod drift
        #   surfaces here without refusing the append.
        self._strict_mode_denials_total: int = 0
        self._strict_mode_routed_around_via_bash_total: int = 0
        self._audit_log_mode_drift_total: int = 0

        # Defense-in-depth signal (PR #108 follow-up, 2026-06-11):
        # fresh_shared_hash_mismatch_total counts pre-reads where a
        # SHARED holder supplied a content_hash that mismatches the
        # recorded (non-sentinel) artifact hash. A peer commit would
        # have left the session INVALID, so a mismatch here implies an
        # out-of-band write or the commit→disk-write lag observed via a
        # warn-mode re-grant. The fresh response stays an allow (the
        # plugin path is fail-open); this counter sizes the
        # false-positive rate before any strict-mode deny knob is added.
        self._fresh_shared_hash_mismatch_total: int = 0
        # effect_fence_holds_total: how often the /hooks/effect-fence verdict
        # answered HOLD. The denominator is the endpoint counter
        # ``effect_fence_total``; the ratio is what tells an operator whether
        # their agents are gating on state the coordinator can confirm.
        self._effect_fence_holds_total: int = 0
        # sweep_reclaims_total / sweep_reclaims_by_trigger (#195): how many M/E
        # grants the stable-grant sweep pulled, and why. Answers "did the sweep
        # pull anything" without the operator tier, and without being the
        # reclaimed session (the only reader of the cause until #195). Bumped by
        # the sweep loop (lifecycle._sweep_stable_grants) once per reclaim, AFTER
        # the registry hold is released. Process-local like every counter here:
        # it resets on respawn, so the durable answer for one pair is the
        # registry slot the operator tier reads, not this count. Keys are the
        # stable sweep's two triggers, seeded at 0 so a dashboard sees a stable
        # shape before the first reclaim.
        self._sweep_reclaims_total: int = 0
        self._sweep_reclaims_by_trigger: dict[str, int] = {
            trigger: 0 for trigger in _SWEEP_RECLAIM_TRIGGERS
        }
        # caller_principal_absent_total: requests admitted without a caller
        # principal — on an accept-class route, or on a require-class route for
        # an identity nobody claimed (plan U6 / KTD4). A LOCAL diagnostic an
        # operator reads on one workspace — "some caller here is not yet sending
        # a principal". Never a trigger for making a route require one: like
        # every counter here it is process-local, resets on respawn and on idle
        # shutdown, so a zero proves nothing about the callers out there.
        self._caller_principal_absent_total: int = 0
        # caller_principal_refused_total: requests a route REFUSED for their
        # caller principal — an absent one naming a bound identity, or a
        # foreign one on any class (plan U6). The operator-visible trace of a
        # session being refused: the endpoint counters count attempts, so a
        # refused request looks like any other there. Process-local like
        # every counter here.
        self._caller_principal_refused_total: int = 0
        # Survivor #6 v1 (R2) observability: how often a SHARED-holder hash
        # mismatch on a strict path was SUPPRESSED as the benign
        # commit→disk-write lag (this session's own recent commit) rather than
        # denied as a foreign edit. Pairs with strict_mode_denials_total to let
        # an operator size the lag-window (5s) false-negative exposure.
        self._shared_foreign_lag_suppressed_total: int = 0
        # handoff_giver_denials_total (#185): denies to the giver of a live
        # handoff, on pre-edit or on pre-bash for a shell write. Its own
        # counter, not the strict-mode one: the deny is not a stale-view deny
        # and fires in warn mode too.
        self._handoff_giver_denials_total: int = 0
        # pre_edit_other_holder_denials_total: opted-in pre-edits refused
        # because another agent held the path. Its own counter: the refusal is
        # neither a stale-view deny nor a principal refusal, and it writes no
        # conflict row, so nothing else in /status would show it.
        self._pre_edit_other_holder_denials_total: int = 0
        # pre_edit_commit_landing_refusals_total (#670): guarded pre-edits
        # refused because another session's compare-and-swap commit of the
        # file had not landed. Its own counter for the reason the
        # other-holder one has: nothing else in /status would show it.
        self._pre_edit_commit_landing_refusals_total: int = 0
        # commit_landing_expired_admits_total (#670): guarded pre-edits
        # admitted past a mark that only the bound lifted. The one sign that
        # a commit never landed, or landed after the bound over this write.
        self._commit_landing_expired_admits_total: int = 0
        # Per-(session, path) "recent strict-deny" memory for route-around
        # detection. Bounded by the registry's own (session, artifact)
        # cardinality at worst — same upper bound as _stale_warned_pairs.
        # GC happens lazily on every check_strict_deny_route_around call.
        self._recent_strict_denies: dict[tuple[str, str], float] = {}
        self._recent_strict_denies_lock = threading.Lock()

        # KTD-J re-read detection: a stale warning marks an (agent, artifact)
        # pair as "warned"; the next pre-read on that pair consumes the
        # marker and bumps :attr:`_stale_warning_reread_total`. Only that
        # agent's own pre-read clears an entry, so an agent that reads no
        # more keeps its entries, at most one per file it was warned on; a
        # stop that reports the agent ended (#525) drops them all with its
        # records (:meth:`forget_stale_warnings`).
        self._stale_warned_pairs: set[tuple[UUID, UUID]] = set()
        self._stale_warned_pairs_lock = threading.Lock()

        # Which versions each session read with bytes that were not their content,
        # so an effect begin of the session can refuse a member that names one
        # with no registration. Keyed by the session-level identity, since that
        # is who begins, and the row. Process-local: at most one entry per
        # session and row, lost on a restart.
        self._unconfirmed_reads = UnconfirmedReads()
        self._unconfirmed_reads_lock = threading.Lock()

        # #514: one entry per (agent, file) a strict stale-read deny was sent
        # to -- a pre-read deny on an INVALID row, or the strict pre-edit stale
        # deny. The agent's next Claude Code Read of the file is admitted when
        # its bytes are the recorded content, and takes the entry; any admitted
        # hook Read or pre-edit of the pair takes it too, and so does a Bash or
        # Grep command that re-grants the row (#242). Every path that makes the
        # row valid again must take it: an entry left behind lets a later stale
        # Read through with no deny. No version in it: a
        # commit after the deny is what that Read returns. Process-local, not
        # Python's stale-warned set: that one is armed by every first warning
        # and never by pre-edit. A restart loses the entries, which costs one
        # more deny and never admits a write from a stale copy.
        self._stale_read_recoveries: set[tuple[UUID, UUID]] = set()
        self._stale_read_recoveries_lock = threading.Lock()

        # SB-10 (KTD5): compact-pending flags, keyed by session_id. Set by
        # /hooks/session-start when it emitted a non-empty re-grounding
        # payload; consumed by the next qualifying parent allow via
        # _deliver_pending_reground (SB-10 U4) and expired on parent Stop.
        # PROCESS-LOCAL on purpose — a restarted coordinator loses the flag,
        # an accepted degradation (the restart is a bigger re-grounding event
        # than a compaction).
        self._compact_pending: set[str] = set()
        self._compact_pending_lock = threading.Lock()

        # Wire storage + coordinator service. The backend comes from this
        # process's environment; once Postgres has served here, the workspace
        # pin fixes it, the tenant and the store. Every start check but the
        # store's runs before any store is opened, and nothing falls back to
        # another backend.
        db_path = self.coordinator_root / ".coherence" / "state.db"
        selection = read_backend_selection()
        start = check_start(self.coordinator_root, selection.kind, state_log is not None)
        # Read at every start, before any store is opened: a file that names
        # no single reconciler refuses the start rather than naming none.
        self.effect_reconciler: UUID | None = read_effect_reconciler(self.coordinator_root)
        # Kept for /status: the backend this coordinator serves from.
        self.registry_backend: str = selection.kind
        # SQLite keeps every argument it always had. Postgres takes none of
        # them; a state-log sink with it was refused above.
        if selection.kind == SQLITE_BACKEND:
            arguments = RegistryArguments(
                db_path,
                state_log=state_log,
                agent_names=self._agent_names,
                instance_id=instance_id,
                on_migrated=on_migrated,
            )
        else:
            arguments = RegistryArguments(db_path)
        self.registry = open_selected_registry(selection, arguments, start.tenant)
        # A later step that raises leaves the caller no server to shutdown(), and
        # a kept exception's traceback would hold the store open (#426). The
        # watchdog pool has no thread until the first request, so only the store
        # needs closing here; the pin write closes the port it follows.
        try:
            pin = settle_store(self.coordinator_root, start, getattr(self.registry, "store_incarnation", None))
            self._finish_construction(port)
            self._pin_first_postgres_start(pin)
        except BaseException:
            self.registry.close()
            raise

    def _pin_first_postgres_start(self, pin: BackendPin | None) -> None:
        """Write the pin a first Postgres start minted, once every check has
        passed. The port is already bound, so a write that fails closes it."""
        if pin is None:
            return
        try:
            write_pin(self.coordinator_root, pin)
        except BaseException:
            self._server.server_close()
            raise

    def _finish_construction(self, port: int) -> None:
        """The steps of the constructor past the store open."""
        # After the store open, whose writer lock (for Postgres, the caller's
        # workspace lock) lets the probe sweep what a crashed start left, and
        # before the port exists, so every request is answered with the
        # profile known.
        self.fold_profile = self._probe_fold_profile()
        # Before the index, the service, the port and the pin: nothing is
        # served from, or pinned to, a store on a disk it cannot key.
        _refuse_a_disk_postgres_cannot_key(self.registry_backend, self.fold_profile)
        # The root as the disk spells it, which a request's disk spelling is
        # relative to: ``coordinator_root`` follows links but keeps the case it
        # was given in.
        self.canonical_root = native_spelling(self.coordinator_root)
        # Before the service, the sweeps and the watchdog pool exist, so no
        # request, reclaim or sweep can touch a row the merge is rewriting.
        prepare_fold_index(self.registry, self.coordinator_root, self.fold_profile)
        # Read once: the index is built once per start, and the request door
        # reads the profile before the untracked fast path, which must not
        # wait on the registry lock a long registry call may hold.
        self.fold_index_profile: FoldProfile | None = self.registry.fold_index_profile
        self.service = CoordinatorService(self.registry, effect_reconciler=self.effect_reconciler)
        self.policy = TrackedArtifactPolicy.load(self.coordinator_root)

        # Shared secret (auth) — generated on first spawn, persisted across restarts.
        self.secret = ensure_secret(self.coordinator_root)

        # Handler watchdog executor — bounded to a small pool, the work is
        # SQLite-bound and we want timeouts not parallelism. Size matches
        # _WATCHDOG_POOL_SIZE; KTD-G concurrency limits derive from this.
        self._watchdog = ThreadPoolExecutor(
            max_workers=_WATCHDOG_POOL_SIZE,
            thread_name_prefix="coord-wd",
        )

        # ThreadingHTTPServer — handlers see this instance via .server.coordinator.
        # KTD-G item 2: concurrency_limit caps handler threads at
        # HANDLER_CONCURRENCY_LIMIT (= pool_size × 2); requests above the
        # limit get a synchronous 503, or with TLS a plain close, without
        # spawning a handler thread.
        handler_cls = _make_handler_class(self)
        self._server = _ThreadingHTTPServer(
            (self.bind_host, port),
            handler_cls,
            concurrency_limit=HANDLER_CONCURRENCY_LIMIT,
            tls_context=self._tls_context,
        )
        self.port = self._server.server_port
        self._serve_thread: threading.Thread | None = None
        self._serve_loop_committed = False

    def _probe_fold_profile(self) -> _fs_profile.FoldProfileResult:
        """Classify the workspace disk once, logging one line that names the
        profile, or why the disk could not be classified."""
        result = _fs_profile.probe_fold_profile(
            _fs_profile.FoldProbeInput(
                root=self.coordinator_root,
                coherence_dir=self.coordinator_root / ".coherence",
                lock_state=self._probe_lock_state(),
                log=lambda line: logger.warning("fold probe: %s", line),
            )
        )
        log = logger.info if result.status == "classified" else logger.warning
        log("%s", _fs_profile.fold_profile_log_line(result))
        return result

    def _probe_lock_state(self) -> _fs_profile.LockState:
        """The lock that keeps a concurrent start from sweeping the probe's
        files: a SQLite store's own writer lock, the only one SQLite uses,
        or for Postgres, whose store has none, the workspace lock the caller
        holds."""
        if self.registry.holds_writer_lock:
            return "held"
        if self.registry_backend == POSTGRES_BACKEND and self._holds_workspace_lock:
            return "held"
        return "unlocked"

    def serve_in_thread(self) -> None:
        """Start the serving loop in a daemon thread."""
        if self._serve_thread is not None:
            return
        self._serve_thread = threading.Thread(
            target=self._serve,
            name="coord-http",
            daemon=True,
        )
        self._serve_thread.start()

    def _serve(self) -> None:
        """The serve thread's body. It commits to the serving loop under the
        lock :meth:`shutdown` sets its flag under, so exactly one of them wins
        and shutdown knows whether a loop will run.

        ``Thread.start`` cannot tell it: an interrupt can make it raise with
        the thread running or never created (#488). ``BaseServer.shutdown()``
        waits forever for a loop that never ran (#429), and a loop nothing
        stops spins on the closed socket."""
        with self._in_flight_lock:
            if self._shutting_down:
                return
            self._serve_loop_committed = True
        self._server.serve_forever(poll_interval=SERVE_POLL_INTERVAL_SEC)

    def install_shutdown_sequence(self, sequence: Callable[[], object]) -> None:
        """Have :meth:`request_shutdown` run ``sequence``, the owner's own
        stop, rather than :meth:`shutdown` alone.

        A coordinator the lifecycle spawned is stopped by the lifecycle's
        sequence, which also takes the port out of ``server.pid``, frees the
        workspace lock and lets a detached worker exit. :meth:`shutdown` alone
        closes the port and leaves all three, so the worker outlives it holding
        the lock and no new coordinator can start (#510)."""
        self._shutdown_sequence = sequence

    def request_shutdown(self) -> None:
        """Stop this coordinator the way its owner stops it: the installed
        sequence when there is one, else :meth:`shutdown`."""
        sequence = self._shutdown_sequence
        if sequence is None:
            self.shutdown()
        else:
            sequence()

    def shutdown(self) -> None:
        """Stop the server, drain in-flight handlers, close storage.

        KTD-I (Unit 5 L2): waits up to ``IN_FLIGHT_DRAIN_TIMEOUT_SEC`` for
        the in-flight counter to reach zero before closing the SQLite
        registry. Sets ``shutting_down`` BEFORE the drain so new dispatch
        attempts 503 immediately and don't replenish the counter. After
        the deadline, closes regardless — handlers still mid-write may
        raise ``sqlite3.ProgrammingError`` (becoming HTTP 500 to clients),
        which is observable. The alternative — wedging shutdown waiting
        for a stuck handler — is silent and worse.

        COR-07: actual wall-clock shutdown time can EXCEED
        ``IN_FLIGHT_DRAIN_TIMEOUT_SEC`` when watchdog timeouts have
        fired. The in-flight counter decrements when the handler
        thread returns (after FuturesTimeout), but the corresponding
        watchdog-pool future may still be running. The subsequent
        ``self._watchdog.shutdown(wait=True, cancel_futures=False)``
        waits for those orphaned futures to complete. Worst-case
        addition: one extra ``HANDLER_TIMEOUT_SEC`` (4s) per orphaned
        future. ``cancel_futures=True`` would shorten shutdown but
        risk aborting a SQLite write mid-transaction; documented
        trade-off, not a bug.
        """
        # REL-05 / finding #42: protect the check-then-set with a lock so
        # concurrent callers (idle thread + stop_coordinator) cannot both
        # observe _shutting_down=False and both enter the shutdown body.
        # _in_flight_lock is the right granularity: shutdown is what drives
        # the drain, so no new lock is needed.
        with self._in_flight_lock:
            if self._shutting_down:
                return
            self._shutting_down = True
            serve_loop_committed = self._serve_loop_committed
        try:
            # http.server.HTTPServer.shutdown() blocks on an Event set by
            # serve_forever's exit. With no loop committed (see _serve),
            # serve_forever never ran and never will, and the event was never
            # set — shutdown() would wait forever. Guard against that so unit
            # tests that construct a server purely for state manipulation
            # can still tear it down cleanly, and so can a start whose serve
            # thread could not start or was interrupted.
            #
            # COR-01: order is shutdown → drain → server_close → registry.close.
            # _server.shutdown() stops the serve_forever accept loop but does
            # NOT close in-flight handler threads (they own their accepted
            # sockets and finish writing on their own). Drain those slots
            # BEFORE server_close + registry.close, so the registry remains
            # open while a handler is still mid-transaction. Closing the
            # listening socket is independent of accepted-connection sockets
            # but keeping it open through the drain matches the canonical
            # shutdown ordering and removes a refactor footgun.
            if serve_loop_committed:
                self._server.shutdown()
        finally:
            # Nested, because this method runs once: a second interrupt during
            # the drain or the watchdog wait (#488) must not leave the port
            # accepting or the store open with nothing left to close them.
            try:
                self._drain_in_flight(IN_FLIGHT_DRAIN_TIMEOUT_SEC)
            finally:
                try:
                    self._server.server_close()
                except Exception:  # noqa: BLE001 - best-effort cleanup
                    logger.exception("server_close raised during shutdown")
                try:
                    self._watchdog.shutdown(wait=True, cancel_futures=False)
                finally:
                    self.registry.close()

    def acquire_handler_slot(self) -> bool:
        """KTD-I L2: atomic shutting_down check + counter increment.

        Returns False if shutdown has started between the dispatcher's
        outer ``shutting_down`` check and this call (race window of a few
        microseconds). Returns True iff the slot was acquired and the
        caller MUST pair with :meth:`release_handler_slot`."""
        with self._in_flight_lock:
            if self._shutting_down:
                return False
            self._in_flight += 1
            return True

    def release_handler_slot(self) -> None:
        """KTD-I L2: decrement the counter and notify drain waiters when
        it reaches zero. Safe to call from any handler thread's finally."""
        with self._in_flight_lock:
            self._in_flight -= 1
            if self._in_flight <= 0:
                self._in_flight = 0  # defensive — never go negative
                self._in_flight_zero.notify_all()

    def _drain_in_flight(self, timeout_sec: float) -> None:
        """Wait up to ``timeout_sec`` for in-flight handlers to complete.

        Sets :attr:`_in_flight_drain_timed_out` if the deadline elapses
        with handlers still running, so operators can observe the event
        via the eventual /status surface (deferred to Unit 8)."""
        if timeout_sec <= 0:
            return
        deadline = time.monotonic() + timeout_sec
        with self._in_flight_lock:
            while self._in_flight > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self._in_flight_drain_timed_out = True
                    logger.warning(
                        "shutdown drain timed out after %.1fs with %d handler(s) still in-flight; "
                        "closing registry anyway (KTD-I — observable 500 > wedged shutdown)",
                        timeout_sec, self._in_flight,
                    )
                    return
                self._in_flight_zero.wait(timeout=remaining)

    def __enter__(self) -> "CoordinatorHTTPServer":
        self.serve_in_thread()
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.shutdown()

    # ------------------------------------------------------------------
    # Server-side state & metrics surfaced to handlers
    # ------------------------------------------------------------------

    def mark_request(self) -> None:
        # Monotonic — see __init__ (L5). Feeds idle_seconds, not any wire timestamp.
        self._last_request_at = time.monotonic()

    @property
    def uptime_s(self) -> float:
        """Monotonic seconds since server start (NTP-/suspend-safe duration)."""
        return time.monotonic() - self._started_at

    @property
    def last_request_at(self) -> float:
        """Monotonic reference point of the most recent request that passed
        the Host and bearer checks (or server start if none yet). NOT a wall-clock timestamp — do not emit on the
        wire or convert to ISO (finding L5).

        P3 ce-review fix #39 (kieran-python): the idle-shutdown loop in
        lifecycle.py previously reached into the private
        ``_last_request_at`` with a ``# type: ignore[attr-defined]``.
        This public property removes the cross-module private access."""
        return self._last_request_at

    @property
    def idle_seconds(self) -> float:
        """Monotonic seconds since the most recent request that passed the
        Host and bearer checks (NTP-/suspend-safe)."""
        return time.monotonic() - self._last_request_at

    @property
    def migration_draining(self) -> bool:
        """ADV-001: True between the prepare-for-migration trigger and the
        scheduled shutdown. The dispatcher uses this to reject NEW write
        initiations (pre-edit) while still serving in-flight chains'
        completions (post-edit) and all read/observability endpoints."""
        return self._migration_draining

    @property
    def shutting_down(self) -> bool:
        return self._shutting_down

    @property
    def requires_epoch_token(self) -> bool:
        """Whether a commit must name the coordinator epoch it rests on. A rule
        of this coordinator, from the address it serves on, never of a request.
        It goes with each commit to a registry that compares the number."""
        return not is_loopback_host(self.bind_host)

    def register_session(
        self, session_id: str, subagent_id: str | None = None
    ) -> UUID:
        """Idempotent session registration. Returns the deterministic agent UUID.

        R10 (Unit 6): mutation is wrapped in ``_agent_names_lock`` so the
        check-then-set is atomic w.r.t. concurrent registrations AND so
        :meth:`agent_name_for` snapshots see a consistent dict — relying
        on the GIL is forbidden by the project standard."""
        agent_id = session_to_agent_id(session_id, subagent_id)
        with self._agent_names_lock:
            if agent_id not in self._agent_names:
                self._agent_names[agent_id] = session_to_agent_name(
                    session_id, subagent_id
                )
        return agent_id

    def session_identity_for(self, agent_id: UUID) -> UUID | None:
        """The session-level identity of ``agent_id`` while the live name map
        holds it -- itself for a session-level id, its session's for a
        subagent's or a volume incarnation's composite -- else ``None``.

        How a transfer normalises a successor named by a composite id (#185:
        the parties to a handoff are sessions). Read back from the display
        name :meth:`register_session` wrote (:func:`session_to_agent_name`'s
        scheme, the SB-25 source of truth :meth:`agents_for_session` also
        reads), and kept only when that name re-derives ``agent_id``, so a
        name written any other way never resolves. Process-local like the map: after a restart a composite id
        is unknown here even while it still holds a grant row, and a
        session-level id stays known only through its principal binding. The
        session id itself never leaves this method."""
        name = self.agent_name_for(agent_id)
        if name is None or not name.startswith(_AGENT_NAME_PREFIX):
            return None
        session_id, _, subagent_id = name[len(_AGENT_NAME_PREFIX):].partition(
            _SUBAGENT_NAME_INFIX
        )
        if validate_session_id(session_id) is not None:
            return None
        if session_to_agent_id(session_id, subagent_id or None) != agent_id:
            return None
        return caller_principal_identity(session_id)

    def forget_name(self, agent_id: UUID) -> None:
        """Drop the display name of an identity that has ended (#525).
        ``/status`` lists every named agent, and :meth:`session_identity_for`
        resolves a composite only while its name is held, so after this the
        identity is neither listed nor accepted as a handoff successor. A
        later hook call from the same id would register it afresh."""
        with self._agent_names_lock:
            self._agent_names.pop(agent_id, None)

    def agent_names_snapshot(self) -> list[tuple[UUID, str]]:
        """R10 (Unit 6): return a stable list snapshot of (agent_id, name)
        pairs taken under the lock — callers iterate over the snapshot
        rather than the live dict so a concurrent register_session cannot
        invalidate the iteration (RuntimeError: dictionary changed size)."""
        with self._agent_names_lock:
            return list(self._agent_names.items())

    def agent_name_for(self, agent_id: UUID) -> str | None:
        """R10 (Unit 6): single-key read under the lock. Returns None if
        the agent has never been registered."""
        with self._agent_names_lock:
            return self._agent_names.get(agent_id)

    def agents_for_session(self, session_id: str) -> list[tuple[UUID, str | None]]:
        """SB-10 U2: the session's coherence agents as ``(agent_id,
        subagent_name)`` pairs — the parent first (``subagent_name=None``,
        derivable via uuid5 WITHOUT prior registration), then registered
        subagents sorted by agent name (KTD8 group order).

        Enumeration is a prefix scan of the in-memory ``_agent_names`` map
        using the deterministic SB-25 naming scheme
        (``claude-session-<sid>:subagent-<name>``) — neither registry has a
        session→subagents accessor, and the adapter-owned map is the SB-25
        source of truth for registration. Session ids are fixed-shape UUIDs
        (A3 validation), so one session's prefix can never be a prefix of
        another's. Restart-empty maps are an accepted degradation (KTD5):
        subagents re-enter on their next hook call."""
        subagent_prefix = f"{_AGENT_NAME_PREFIX}{session_id}{_SUBAGENT_NAME_INFIX}"
        with self._agent_names_lock:
            subagents = [
                (agent_id, name[len(subagent_prefix):])
                for agent_id, name in self._agent_names.items()
                if name.startswith(subagent_prefix)
            ]
        # Same-prefix names sort identically by full name or by suffix; the
        # suffix is what the Subagent group prefix renders.
        subagents.sort(key=lambda pair: pair[1])
        parent: list[tuple[UUID, str | None]] = [
            (session_to_agent_id(session_id), None)
        ]
        return parent + subagents

    def increment_endpoint_counter(self, name: str) -> None:
        """KTD-J (Unit 8): bump a per-endpoint counter. Names match the
        keys in ``_endpoint_counters`` (e.g., ``pre_read_total``). Unknown
        names are silently ignored — counters are advisory; a typo in a
        future endpoint dispatch must not crash the request."""
        with self._endpoint_counters_lock:
            if name in self._endpoint_counters:
                self._endpoint_counters[name] += 1

    def endpoint_counters_snapshot(self) -> dict[str, int]:
        """KTD-J (Unit 8): stable snapshot of per-endpoint counters.
        Taken under the lock so concurrent increments cannot tear the
        view."""
        with self._endpoint_counters_lock:
            return dict(self._endpoint_counters)

    def increment_intra_task_acquire_release(self) -> None:
        """KTD-J product-signal counter. Increment when a session's
        EXCLUSIVE grant is released within the same dispatch chain that
        acquired it (post-edit on the same artifact as the pre-edit).
        Documents how often fine-grained write protection actually fires
        — feeds the v0.2 / hosted-tier upsell case."""
        # CPython GIL guarantees atomicity of += on a plain int; no
        # explicit lock needed for this advisory counter.
        self._intra_task_acquire_release_total += 1

    def increment_stale_warning_emitted(self) -> None:
        """KTD-J: denominator counter for operator-computed re-read rate."""
        self._stale_warning_emitted_total += 1

    def increment_stale_warning_reread(self) -> None:
        """KTD-J: numerator counter for operator-computed re-read rate."""
        self._stale_warning_reread_total += 1

    # Finding #31 — infrastructure counters now use the same public-method
    # pattern as product-signal counters. _run_or_degrade calls these
    # instead of reaching into private attributes directly.

    def increment_watchdog_timeout(self) -> None:
        """M-03 / finding #31: increment the watchdog-timeout operator counter.
        Mirrors the increment_* pattern for product-signal counters.
        REL-03: locked so free-threading Py 3.13+ and PyPy don't tear."""
        with self._reliability_counter_lock:
            self._watchdog_timeouts_total += 1

    def increment_watchdog_queue_overflow(self) -> None:
        """M-03 / finding #31: increment the watchdog queue-overflow counter.
        REL-03: locked."""
        with self._reliability_counter_lock:
            self._watchdog_queue_overflows_total += 1

    def increment_strict_mode_denial(self) -> None:
        """v0.2 Unit 4 (KTD-V minimal): increment the strict-mode denial
        counter. Called from every strict-deny branch in the 4 PreToolUse
        handlers. CPython GIL serializes ``x += 1`` on int attrs; counter
        is advisory so we don't lock for free-threading Py 3.13+ either —
        an undercount in a pathological race is acceptable given the
        denials-only nature of the metric."""
        self._strict_mode_denials_total += 1

    def increment_strict_mode_routed_around_via_bash(self) -> None:
        """v0.2 Unit 4: bumped only in _handle_pre_bash when the strict-
        deny fires AND a prior Read strict-deny was logged for the same
        (session, path) within the route-around window. Measures the
        Phase 0 H4 routing pattern live; the ratio against
        strict_mode_denials_total tells the operator whether their model
        is exhibiting the bypass behavior in production."""
        self._strict_mode_routed_around_via_bash_total += 1

    def increment_audit_log_mode_drift(self) -> None:
        """v0.2 Unit 4: bumped when audit_log.append_strict_deny detects
        mode drift on the existing audit.log (operator chmod changed
        away from 0o600). The append still proceeds — the counter is the
        operator-visible signal to fix the mode."""
        self._audit_log_mode_drift_total += 1

    def increment_fresh_shared_hash_mismatch(self) -> None:
        """PR #108 follow-up: bumped when pre-read's fresh-SHARED branch
        observes a caller content_hash that mismatches the recorded
        non-sentinel artifact hash. The response stays fresh/allow — the
        counter (plus the additive ``hash_differs`` response field) is
        the observable. Advisory counter, same GIL-atomicity contract as
        :meth:`increment_strict_mode_denial`."""
        self._fresh_shared_hash_mismatch_total += 1

    def increment_effect_fence_hold(self) -> None:
        """Bumped when ``/hooks/effect-fence`` answers HOLD rather than
        proceed. Counts VERDICTS THE HANDLER REACHED: a watchdog-degraded hold
        is returned by ``_run_or_degrade`` after the work body was abandoned
        and is counted by ``watchdog_timeouts_total`` instead, and a 400 never
        reached a verdict at all.

        Paired with ``effect_fence_total`` it is the operator's hold RATE — how
        often the fence actually stopped something. A counter that also ticked
        on a proceed would report a healthy workspace and a wedged one
        identically. Same GIL-atomicity contract as
        :meth:`increment_strict_mode_denial`."""
        self._effect_fence_holds_total += 1

    def record_sweep_reclaim(self, trigger: str) -> None:
        """#195: count one stable-grant reclaim by its trigger
        (``reclaim_heartbeat`` / ``reclaim_max_hold``). Called by the sweep
        loop after ``enforce_liveness`` returns, never from inside
        its per-pair registry hold. A trigger outside the seeded pair is still
        counted (in the total and under its own key) rather than dropped: a
        reclaim the counter cannot name is still a reclaim."""
        with self._reliability_counter_lock:
            self._sweep_reclaims_total += 1
            self._sweep_reclaims_by_trigger[trigger] = (
                self._sweep_reclaims_by_trigger.get(trigger, 0) + 1
            )

    def increment_caller_principal_absent(self) -> None:
        """Bumped when a route ADMITS a request that names an identity but
        presents no caller principal (plan U6): any accept-class route, and a
        require-class route naming an identity nobody has claimed (a client
        that predates the principal). A refusal is not counted here (it
        answered 400 and is counted by :meth:`increment_caller_principal_refused`),
        nor is a foreign principal (refused on every class). A local
        diagnostic, not a flip trigger (KTD4). Same GIL-atomicity contract as
        :meth:`increment_strict_mode_denial`."""
        self._caller_principal_absent_total += 1

    def increment_caller_principal_refused(self) -> None:
        """Bumped when a route REFUSES a request for its caller principal:
        absent for a bound identity, or foreign on any class (plan U6). Never
        bumped by an admission. Surfaced at every /status tier beside
        ``caller_principal_absent_total``. Same GIL-atomicity contract as
        :meth:`increment_strict_mode_denial`."""
        self._caller_principal_refused_total += 1

    def increment_shared_foreign_lag_suppressed(self) -> None:
        """Survivor #6 v1 (R2): bumped when a SHARED-holder hash mismatch on a
        strict path is suppressed as the benign commit→disk-write lag (this
        session's own recent commit) instead of denied. Lets an operator size
        the lag-window false-negative rate. Same GIL-atomicity contract as
        :meth:`increment_strict_mode_denial`."""
        self._shared_foreign_lag_suppressed_total += 1

    def increment_handoff_giver_denial(self) -> None:
        """#185: bumped once per deny to the giver of a live handoff, on
        pre-edit or on pre-bash for a shell write. The strict-mode denial and
        stale-warning counters are not bumped for it. Same GIL-atomicity contract as
        :meth:`increment_strict_mode_denial`."""
        self._handoff_giver_denials_total += 1

    def increment_pre_edit_other_holder_denial(self) -> None:
        """Bumped once per ``other_holder`` refusal of an opted-in
        ``/hooks/pre-edit`` when that refusal is the answer chosen: a refusal
        abandoned by the watchdog is answered ``unavailable`` and not counted.
        Counts this process's HTTP route only; a library caller refused by the
        service directly is not seen here. Same GIL-atomicity contract as
        :meth:`increment_strict_mode_denial`."""
        self._pre_edit_other_holder_denials_total += 1

    def increment_pre_edit_commit_landing_refusal(self) -> None:
        """Bumped once per ``commit_landing`` refusal of a guarded
        ``/hooks/pre-edit`` when that refusal is the answer sent: one the
        watchdog abandoned is not counted. Counts this process's HTTP route
        only. Same GIL-atomicity contract as
        :meth:`increment_strict_mode_denial`."""
        self._pre_edit_commit_landing_refusals_total += 1

    def increment_commit_landing_expired_admit(self) -> None:
        """Bumped once per guarded ``/hooks/pre-edit`` admitted past a
        commit-landing mark that only the bound lifted, when that admit is
        the answer sent. Same GIL-atomicity contract as
        :meth:`increment_strict_mode_denial`."""
        self._commit_landing_expired_admits_total += 1

    def record_strict_deny(self, session_id: str, path: str) -> None:
        """v0.2 Unit 4 route-around tracker — store the (session, path)
        pair with monotonic timestamp so a subsequent pre-bash deny on
        the same pair within STRICT_DENY_ROUTE_AROUND_WINDOW_SEC can be
        recognized as a route-around. #185: the giver's pre-edit deny is
        recorded here too, so a shell read routing around it is counted.
        Keyed by the file's fold key, so a deny under one spelling and a shell
        read under another the disk treats as the same file are one pair."""
        key = file_key(self, path)
        with self._recent_strict_denies_lock:
            self._recent_strict_denies[(session_id, key)] = time.monotonic()

    def check_strict_deny_route_around(self, session_id: str, path: str) -> bool:
        """v0.2 Unit 4: return True iff a prior strict-deny on (session,
        path) was recorded within STRICT_DENY_ROUTE_AROUND_WINDOW_SEC.
        Lazy GC: entries older than the window are evicted on every call
        so the dict's worst-case footprint stays bounded by active
        (session × path) cardinality within the window."""
        now = time.monotonic()
        cutoff = now - STRICT_DENY_ROUTE_AROUND_WINDOW_SEC
        key = file_key(self, path)
        with self._recent_strict_denies_lock:
            # Lazy GC.
            stale_keys = [
                k for k, ts in self._recent_strict_denies.items() if ts < cutoff
            ]
            for k in stale_keys:
                del self._recent_strict_denies[k]
            return (session_id, key) in self._recent_strict_denies

    def increment_watchdog_late_completion(self) -> None:
        """P1 #5: a watchdog-timed-out future eventually completed
        successfully — any state it mutated (e.g., an EXCLUSIVE grant
        from ``service.write``) is now in the registry without the
        agent's knowledge, since the handler had already returned a
        degraded response. Operator-visible via
        ``/status?detail=metrics`` so a phantom-grant cluster is
        diagnosable from a bug report. Counts every such completion, whether
        or not it may have changed state the caller was not told about; the
        log line says which (#338). REL-03: locked, as it is bumped from
        concurrent pool threads."""
        with self._reliability_counter_lock:
            self._watchdog_late_completion_total += 1

    def increment_watchdog_late_abort(self) -> None:
        """A6: a watchdog-timed-out future aborted at the registry write lock
        (``abort_guard``) before mutating — the late-completion mitigation
        working as intended. No phantom state landed. A deny body that
        reached its decision after the watchdog answered also lands here
        (#236, ``_AnswerEffects.defer``): no deny was recorded, though registry
        work the body did before deciding may have landed. Operator-visible via
        ``/status?detail=metrics`` so the abort rate is distinguishable from
        the unmitigated ``watchdog_late_completion_total`` residual. REL-03:
        locked, as it is bumped from concurrent pool threads."""
        with self._reliability_counter_lock:
            self._watchdog_late_aborts_total += 1

    def record_401(self) -> None:
        """Bump ``auth_401_total`` and (deduped to once per 60s) emit a
        WARNING log saying a request carried no key or a key this
        coordinator does not hold. The coordinator reads ``hook.secret``
        only when it starts, so the fix is a restart (file replaced while it
        ran) or reopening the client (it kept a key from before a rotation).
        Neither key nor the bearer is logged. We deliberately do NOT shut down the
        coordinator on 401 — it may be a single bad request."""
        self._auth_401_total += 1
        now = time.monotonic()
        with self._auth_401_warn_lock:
            if now - self._last_401_warn_at < 60.0:
                return
            self._last_401_warn_at = now
        logger.warning(
            "auth: 401 on request — it carried no key or a key this "
            "coordinator does not hold. The coordinator reads %s/.coherence/hook.secret "
            "only when it starts: if the file was replaced while it ran, "
            "restart the coordinator; if a client kept a key from before a "
            "rotation, reopen that client. Subsequent 401s within 60s "
            "suppressed; total: %d.",
            self.coordinator_root,
            self._auth_401_total,
        )

    def counters_snapshot(self) -> dict[str, Any]:
        """M-03 / finding #31: stable snapshot of ALL coordinator counters
        (per-endpoint + product-signal + infrastructure + watchdog).

        ``_handle_status`` uses this instead of reaching into private attrs,
        giving a single source-of-truth for the counter set.
        """
        # The sweep bumps the reclaim total and its by-trigger entry under one
        # lock hold; reading them under that hold too keeps the pair
        # consistent, so a total never counts a reclaim its map does not.
        with self._reliability_counter_lock:
            sweep_reclaims_total = self._sweep_reclaims_total
            sweep_reclaims_by_trigger = dict(self._sweep_reclaims_by_trigger)
        return {
            "watchdog_timeouts_total": self._watchdog_timeouts_total,
            "watchdog_queue_overflows_total": self._watchdog_queue_overflows_total,
            "watchdog_late_completion_total": self._watchdog_late_completion_total,
            "watchdog_late_aborts_total": self._watchdog_late_aborts_total,
            "handler_concurrency_overflows_total": (
                self._server.handler_concurrency_overflows_total
                if self._server is not None else 0
            ),
            "in_flight_drain_timed_out": self._in_flight_drain_timed_out,
            "cold_start_duration_ms": self.cold_start_duration_ms,
            "endpoint_counters": self.endpoint_counters_snapshot(),
            "intra_task_acquire_release_total": self._intra_task_acquire_release_total,
            "stale_warning_emitted_total": self._stale_warning_emitted_total,
            "strict_mode_denials_total": self._strict_mode_denials_total,
            "strict_mode_routed_around_via_bash_total": self._strict_mode_routed_around_via_bash_total,
            "audit_log_mode_drift_total": self._audit_log_mode_drift_total,
            "stale_warning_reread_total": self._stale_warning_reread_total,
            "fresh_shared_hash_mismatch_total": self._fresh_shared_hash_mismatch_total,
            "shared_foreign_lag_suppressed_total": self._shared_foreign_lag_suppressed_total,
            "handoff_giver_denials_total": self._handoff_giver_denials_total,
            "pre_edit_other_holder_denials_total": self._pre_edit_other_holder_denials_total,
            "pre_edit_commit_landing_refusals_total": self._pre_edit_commit_landing_refusals_total,
            "commit_landing_expired_admits_total": self._commit_landing_expired_admits_total,
            "effect_fence_holds_total": self._effect_fence_holds_total,
            "sweep_reclaims_total": sweep_reclaims_total,
            "sweep_reclaims_by_trigger": sweep_reclaims_by_trigger,
            "caller_principal_absent_total": self._caller_principal_absent_total,
            "caller_principal_refused_total": self._caller_principal_refused_total,
            "auth_401_total": self._auth_401_total,
        }

    def mark_stale_warned(self, agent_id: UUID, artifact_id: UUID) -> None:
        """KTD-J: stamp an (agent, artifact) pair as having received a
        stale warning. The next pre-read on the same pair consumes the
        marker via :meth:`consume_stale_marker` and bumps the re-read
        counter."""
        with self._stale_warned_pairs_lock:
            self._stale_warned_pairs.add((agent_id, artifact_id))

    def consume_stale_marker(self, agent_id: UUID, artifact_id: UUID) -> bool:
        """KTD-J: returns True (and clears the marker) if a stale warning
        had been emitted for this (agent, artifact) pair since the last
        consumption. Returns False otherwise. Used by pre-read entry to
        bump the re-read counter exactly once per warning cycle."""
        with self._stale_warned_pairs_lock:
            pair = (agent_id, artifact_id)
            if pair in self._stale_warned_pairs:
                self._stale_warned_pairs.remove(pair)
                return True
            return False

    def note_read_bytes(
        self, session: UUID, artifact: Artifact, content_hash: str | None, *, observed: bool
    ) -> None:
        """Remember whether ``session`` read ``artifact`` with bytes that are
        not its recorded content. A read with no hash says nothing.

        Reads of one session can finish out of order, one the deadline cut
        short among them, so a read of an earlier version than the marked one
        changes nothing. A row's version only rises, and a file registered
        again is another row."""
        source = (session, artifact.id)
        differs = _read_other_bytes(artifact, content_hash)
        confirmed = observed and content_hash is not None and not differs
        with self._unconfirmed_reads_lock:
            marked = self._unconfirmed_reads.marked_version(source)
            if marked is not None and marked > artifact.version:
                return
            self._unconfirmed_reads.note(source, artifact.version, differs=differs, confirmed=confirmed)

    def is_unconfirmed_read(self, session: UUID, artifact_id: UUID, version: int) -> bool:
        with self._unconfirmed_reads_lock:
            return self._unconfirmed_reads.names((session, artifact_id), version)

    def note_begin_refused(self, session: UUID, artifact_id: UUID, member: EffectBasisMember) -> None:
        with self._unconfirmed_reads_lock:
            self._unconfirmed_reads.refused((session, artifact_id), member.version, member.registration)

    def arm_stale_read_recovery(self, agent_id: UUID, artifact_id: UUID) -> None:
        """#514: record that a strict stale-read deny was sent to this pair, so
        its next Claude Code Read of the file can be admitted."""
        with self._stale_read_recoveries_lock:
            self._stale_read_recoveries.add((agent_id, artifact_id))

    def take_stale_read_recovery(self, agent_id: UUID, artifact_id: UUID) -> bool:
        """#514: clear the pair's entry and say whether there was one. One
        test-and-clear under the lock, so two Reads racing after one deny
        cannot both be admitted on it."""
        with self._stale_read_recoveries_lock:
            pair = (agent_id, artifact_id)
            if pair in self._stale_read_recoveries:
                self._stale_read_recoveries.remove(pair)
                return True
            return False

    def forget_stale_warnings(self, agent_id: UUID) -> None:
        """Drop every stale-warning marker of an identity that has ended
        (#525). Only the identity's own next pre-read on a file consumes its
        marker there, and an ended identity sends none, so without this its
        markers would stay for the life of the process."""
        with self._stale_warned_pairs_lock:
            ended = [pair for pair in self._stale_warned_pairs if pair[0] == agent_id]
            self._stale_warned_pairs.difference_update(ended)

    def mark_compact_pending(self, session_id: str) -> None:
        """SB-10 (KTD5): flag the session for deferred re-grounding delivery.
        Set only by /hooks/session-start after it built a NON-empty payload —
        an empty session must leave the deferred path unarmed (R5).
        Idempotent: a second compaction before delivery simply re-marks."""
        with self._compact_pending_lock:
            self._compact_pending.add(session_id)

    def consume_compact_pending(self, session_id: str) -> bool:
        """SB-10 (KTD5): ATOMIC test-and-clear of the compact-pending flag.

        The deferred-delivery unit's at-most-once contract (R2) hangs on
        this primitive: two concurrent qualifying admits must never both
        see True, so the check and the clear happen under one lock hold —
        a separate has/clear pair would reopen the TOCTOU window."""
        with self._compact_pending_lock:
            if session_id in self._compact_pending:
                self._compact_pending.remove(session_id)
                return True
            return False

    def has_compact_pending(self, session_id: str) -> bool:
        """SB-10 U4 (KTD6): NON-consuming advisory peek at the flag — the
        cheap process-local dict lookup the admit handlers hoist above
        their untracked fast-path exits, so no-flag traffic keeps today's
        exact response bytes and never touches the registry. Advisory
        only: the answer can go stale the instant the lock is released;
        the authoritative at-most-once decision stays with the locked
        test-and-clear in :meth:`consume_compact_pending` at the
        allow-attach seam."""
        with self._compact_pending_lock:
            return session_id in self._compact_pending

    def expire_compact_pending(self, session_id: str) -> None:
        """SB-10 (KTD5): drop an unconsumed flag without delivering. Wired
        to the parent Stop by the deferred-delivery unit (R2: the flag's
        lifetime ends at turn end; coordinator restart clears implicitly)."""
        with self._compact_pending_lock:
            self._compact_pending.discard(session_id)

    def run_with_watchdog(
        self,
        fn: Callable[[], Any],
        abort: threading.Event | None = None,
        *,
        deadline: float | None = None,
    ) -> Any:
        """Run a callable under the 4s handler-side timeout. Raises
        :class:`FuturesTimeout` on timeout (caller decides degradation).

        ``deadline`` is the request's watchdog deadline when something earlier
        in the request already started it (a ``time.monotonic()`` instant, see
        :func:`_watchdog_deadline`): ``fn`` then gets only the time left, and
        none at all — it is not submitted — once the deadline has passed.
        ``None`` gives ``fn`` the whole ``HANDLER_TIMEOUT_SEC``.

        A6 mitigation: when the future times out, ``cancel_futures`` is not
        set so the underlying work keeps running in the pool. If the caller
        passed an ``abort`` Event (the mutating handlers do, threaded into the
        ``service.*`` calls inside ``fn``), we SET it here — the work then
        fails closed via ``registry.abort_guard`` the instant it wins the
        registry write lock, so its mutation never lands after we returned a
        degraded response. A ``fn`` that ignores ``abort`` (the read-only
        handlers) is unaffected.

        Either way we attach a done_callback for the residual: a future that
        slips past the abort window and completes successfully bumps
        ``watchdog_late_completion_total`` and is logged at the level
        :func:`_late_work_may_have_landed_a_guarded_mutation` picks for
        ``abort`` (#338); one that aborts cleanly bumps
        ``watchdog_late_aborts_total`` so operators can see the mitigation
        working.
        """
        timeout = HANDLER_TIMEOUT_SEC if deadline is None else deadline - time.monotonic()
        if timeout <= 0:
            raise FuturesTimeout()
        future = self._watchdog.submit(fn)
        try:
            return future.result(timeout=timeout)
        except FuturesTimeout:
            if abort is not None:
                abort.set()
            future.add_done_callback(
                lambda done: self._on_watchdog_future_done_after_timeout(done, abort)
            )
            raise

    def run_admission_lookup(self, fn: Callable[[], Any], *, deadline: float) -> Any:
        """Run the caller-principal gate's durable-store lookup in the watchdog
        pool, waiting until ``deadline`` (a ``time.monotonic()`` instant) at
        most. Raises :class:`FuturesTimeout` when it is not done by then, and
        re-raises whatever ``fn`` raised — a refusal included. Pre-bash's giver
        lookup (:func:`_deny_giver_shell_write`) runs here too, for the same
        reason: it only reads.

        Unlike :meth:`run_with_watchdog` there is no abort and no late-completion
        accounting: the lookup only READS, so a late one lands no coordinator
        state (it can only fill the service's binding cache), and counting it as
        a late completion would report a phantom mutation that never happened."""
        future = self._watchdog.submit(fn)
        return future.result(timeout=max(0.0, deadline - time.monotonic()))

    def _on_watchdog_future_done_after_timeout(
        self, future: Any, abort: threading.Event | None
    ) -> None:
        """Callback wired by :meth:`run_with_watchdog` when its future
        timed out. Fires later (microseconds to many seconds) when the
        underlying work actually completes. We only count + log when
        the late completion produced state — i.e., the future finished
        without raising. A future that ultimately raised was a no-op
        in the registry; nothing phantom there. ``abort`` is the request's
        token, which decides the log level (#338)."""
        if future.cancelled():
            return
        try:
            future.result(timeout=0)
        except WatchdogAbandoned:
            # A6 mitigation fired: the late work aborted at the registry write
            # lock before mutating (no phantom state landed), or a late deny
            # body stopped before recording a deny nobody was sent (#236) —
            # counted separately so operators can see the guard working,
            # distinct from an unmitigated late completion.
            self.increment_watchdog_late_abort()
            return
        except Exception:
            # Late failure — no phantom state landed in the registry.
            return
        self.increment_watchdog_late_completion()
        if not _late_work_may_have_landed_a_guarded_mutation(abort):
            logger.warning(
                "watchdog late completion: a handler future timed out and its "
                "work finished afterwards without winning the registry write "
                "guard with its request's token, so it left no write grant "
                "(M/E), commit, release, handoff, checkpoint record or snapshot "
                "session the caller was not told about (a read grant or a "
                "consumed notice may still have landed). Counter total now: %d.",
                self._watchdog_late_completion_total,
            )
            return
        logger.critical(
            "watchdog late completion: a handler future timed out and its work "
            "finished afterwards, having won the registry write guard before the "
            "deadline. A mutation it made under that guard (a write grant, commit, "
            "release, handoff, checkpoint record, principal bind or snapshot "
            "session) may be in the registry without the caller's knowledge; a "
            "refused or conflicting attempt lands nothing. Check "
            "/status?detail=metrics for watchdog_late_completion_total and run "
            "agent-coherence-status --detail=full to look for orphaned M/E "
            "grants; a snapshot session opened this way is not listed there "
            "(its session_begin event is in .coherence/session-audit.log), and "
            "the liveness sweep reaps it. Counter total now: %d.",
            self._watchdog_late_completion_total,
        )


def _late_work_may_have_landed_a_guarded_mutation(abort: threading.Event | None) -> bool:
    """Whether a watchdog-abandoned body that completed may have landed a
    mutation under ``abort_guard`` with its request's ``abort`` (#338). Yes
    when its :class:`WatchdogAbort` won the guard; no when it never did, or
    when the body had no token to thread; cannot tell for a plain ``Event``,
    which records nothing -- answered yes, so the CRITICAL errs toward
    firing."""
    if abort is None:
        return False
    if isinstance(abort, WatchdogAbort):
        return abort.guard_won
    return True


class _ThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    """ThreadingMixIn + HTTPServer — concurrent hook handling per request,
    with v0.1.1 KTD-G item 2 handler concurrency semaphore.

    Per plugin docs/known-issues/2026-05-17-watchdog-races.md A7: without
    an upper bound on concurrent handler threads, a same-secret client
    issuing slow-rolling overlapping requests can saturate the watchdog
    pool's _work_queue. KTD-G item 2 caps thread creation upstream of
    the watchdog pool by acquiring a BoundedSemaphore (limit =
    HANDLER_CONCURRENCY_LIMIT = pool_size × 2) BEFORE spawning the
    handler thread. Excess requests receive HTTP 503 synchronously
    without spawning a thread; with TLS their connection is closed instead.

    The semaphore is bounded so over-release surfaces as ValueError —
    catches the bug where a handler exit path forgets the release
    rather than silently allowing extra concurrent handlers.
    """

    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        RequestHandlerClass: type,
        *,
        concurrency_limit: int,
        tls_context: ssl.SSLContext | None = None,
    ) -> None:
        super().__init__(server_address, RequestHandlerClass)
        self._tls_context = tls_context
        self._concurrency_sem = threading.BoundedSemaphore(concurrency_limit)
        # KTD-G item 3: surfaced in /status. REL-03 (free-threading-safe):
        # increment under a lock so concurrent process_request calls
        # don't tear the counter on Py 3.13+ free-threaded builds or
        # PyPy. The lock is on the hot path — but only the over-limit
        # case fires it (cold path), so the overhead is negligible.
        self.handler_concurrency_overflows_total: int = 0
        self._overflow_counter_lock = threading.Lock()

    def server_bind(self) -> None:
        """Bind without the stdlib's reverse-DNS lookup.

        Regression note: http.server.HTTPServer.server_bind calls
        socket.getfqdn() to populate self.server_name, which blocks on
        the host resolver — measured at 35 s on a macOS workstation
        with a stalled resolver, blowing the coordinator spawn's 10 s
        reachability window (_spawn_detached in cli/coherence_coordinator.py).
        We bind 127.0.0.1 only, so the FQDN is purely cosmetic: bind at
        the TCPServer layer and fill server_name/server_port from the
        bound address ourselves. Never call socket.getfqdn here.
        """
        socketserver.TCPServer.server_bind(self)
        self.server_name = self.server_address[0] or "localhost"
        self.server_port = self.server_address[1]

    def process_request(self, request: Any, client_address: Any) -> None:
        """Override ThreadingMixIn.process_request to gate handler spawn
        on the concurrency semaphore. If at limit, send 503 directly
        without spawning a thread. With TLS the connection is closed with no
        answer: one would need a handshake here, in the accept thread, where
        waiting on a silent peer stops every other client."""
        if not self._concurrency_sem.acquire(blocking=False):
            with self._overflow_counter_lock:
                self.handler_concurrency_overflows_total += 1
            if self._tls_context is None:
                self._send_concurrency_503(request)
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            # If thread spawn fails (rare), release so we don't leak a slot.
            self._concurrency_sem.release()
            raise

    def process_request_thread(self, request: Any, client_address: Any) -> None:
        """Override to release the concurrency semaphore in the handler
        thread's finally block, so the slot is freed when the handler
        completes (NOT when process_request returns — that happens
        immediately after thread spawn). With TLS the handshake runs here
        first, so a slow peer delays nobody but itself."""
        try:
            connection = request if self._tls_context is None else self._shake_hands(self._tls_context, request)
            if connection is not None:
                super().process_request_thread(connection, client_address)
        finally:
            self._concurrency_sem.release()

    def _shake_hands(self, tls_context: ssl.SSLContext, request: socket.socket) -> ssl.SSLSocket | None:
        """The connection once its TLS handshake is done, or None, closed, when
        the peer does not finish one within :data:`HANDLER_READ_TIMEOUT_SEC`,
        a bound on the whole handshake. The handshake is asked for outright: a
        wrapped socket whose peer has already gone skips its own and then
        reads plaintext."""
        connection = request
        try:
            request.settimeout(HANDLER_READ_TIMEOUT_SEC)
            connection = tls_context.wrap_socket(request, server_side=True, do_handshake_on_connect=False)
            connection.do_handshake()
        except OSError as exc:
            logger.debug("a connection ended before its TLS handshake did: %s", exc)
            self.shutdown_request(connection)
            return None
        return connection

    @staticmethod
    def _send_concurrency_503(request: Any) -> None:
        """Send a minimal 503 response without going through the full
        BaseHTTPRequestHandler pipeline (which would spawn a thread).
        Conforms to KTD-B.3 C1: single-key {error: lowercase phrase}.
        """
        body = b'{"error":"handler concurrency exceeded"}'
        response = (
            b"HTTP/1.1 503 Service Unavailable\r\n"
            b"Content-Type: application/json; charset=utf-8\r\n"
            b"Content-Length: " + str(len(body)).encode("ascii") + b"\r\n"
            b"Connection: close\r\n"
            b"\r\n"
            + body
        )
        try:
            request.sendall(response)
        except (OSError, BrokenPipeError):
            # Client gave up before we could respond; nothing to recover.
            pass


# ----------------------------------------------------------------------
# Request handler factory
# ----------------------------------------------------------------------


def _make_handler_class(coordinator: CoordinatorHTTPServer) -> type:
    """Build a BaseHTTPRequestHandler subclass closed over the coordinator
    instance. This is the stdlib idiom for handing per-server state to
    handlers without subclassing the server class."""

    class _Handler(http.server.BaseHTTPRequestHandler):
        # Use HTTP/1.1 with Connection: close per response (keep-alive is
        # not worth the complexity at hook-call rate).
        protocol_version = "HTTP/1.0"
        # StreamRequestHandler.setup() puts this on the socket; the stdlib
        # default, None, never times a read out.
        timeout = HANDLER_READ_TIMEOUT_SEC

        # ----------------------------------------------------------
        # stdlib hook overrides
        # ----------------------------------------------------------

        def log_message(self, fmt: str, *args: Any) -> None:
            # Silence stdout/stderr — we have our own logger.
            logger.debug("http %s - " + fmt, self.address_string(), *args)

        # ----------------------------------------------------------
        # Routing
        # ----------------------------------------------------------

        def do_POST(self) -> None:
            self._dispatch("POST")

        def do_GET(self) -> None:
            self._dispatch("GET")

        def _dispatch(self, method: str) -> None:
            # KTD-I L2: acquire_handler_slot does the atomic shutting_down
            # check + counter increment. If shutdown started between this
            # call and the dispatcher entry, the slot is denied and we 503
            # without touching the SQLite registry (which may already be
            # mid-close).
            if not coordinator.acquire_handler_slot():
                self._json(503, {"error": "coordinator shutting down"})
                return
            try:
                # Auth + Host check on every endpoint
                if not verify_host(self.headers.get("Host"), coordinator.host_allowlist):
                    self._json(403, {"error": "host header not allowlisted"})
                    logger.warning(
                        "rejected request with bad Host: %r", self.headers.get("Host")
                    )
                    return
                if not verify_bearer(self.headers.get("Authorization"), coordinator.secret):
                    coordinator.record_401()
                    self._json(401, {"error": "missing or invalid bearer token"})
                    return
                coordinator.mark_request()

                # Route. R12 (Unit 6): query string is intentionally
                # separated from the route key so /status?detail=full
                # dispatches to the same handler as /status, with the
                # handler reading the detail parameter for tier gating.
                raw_path = self.path
                if "?" in raw_path:
                    route_path, query = raw_path.split("?", 1)
                else:
                    route_path, query = raw_path, ""
                self._query_string = query  # consumed by status handler
                try:
                    handler = _ROUTES.get((method, route_path))
                    if handler is None:
                        self._json(404, {"error": f"unknown route {method} {route_path}"})
                        return
                    # While the coordinator drains before it stops,
                    # reject NEW write-initiation requests (pre-edit) with a
                    # structured error the agent can see. Existing in-flight
                    # pre-edit→post-edit chains are allowed to complete (the
                    # post-edit endpoint is NOT in this set), and all read +
                    # observability endpoints continue to serve. Without this
                    # gate, a pre-edit landing mid-migration mints an
                    # EXCLUSIVE grant that gets immediately invalidated by
                    # the migration handler, and the agent's matching
                    # post-edit hits a dead coordinator (silent failure).
                    if coordinator.migration_draining and (method, route_path) in _MIGRATION_REJECTED_ROUTES:
                        self._json(503, {"error": DRAIN_REFUSAL_ERROR})
                        return
                    # KTD-J (Unit 8): bump the per-endpoint counter BEFORE
                    # invoking the handler so timeouts/exceptions still
                    # show up in operator-visible counters. Contract:
                    # counts attempted requests, not successful ones.
                    counter_name = _ENDPOINT_COUNTER_NAMES.get((method, route_path))
                    if counter_name is not None:
                        coordinator.increment_endpoint_counter(counter_name)
                    # The route this request dispatched to, for the handler's
                    # caller-principal posture lookup (_admit_caller).
                    self._route_key = (method, route_path)
                    # No watchdog deadline yet: the caller-principal gate starts
                    # one only when it has to read the registry, and pre-bash's
                    # giver lookup only when the command writes a tracked path
                    # (a lookup that times out puts the deadline back).
                    self._watchdog_deadline = None
                    # No handler-chosen timeout answer yet: pre-edit picks one
                    # from its body before its caller-principal gate runs.
                    self._degraded_response = None
                    handler(self, coordinator)
                except Exception as exc:
                    logger.exception("unhandled error in handler for %s %s", method, route_path)
                    self._json(500, {"error": f"internal: {type(exc).__name__}"})
            finally:
                coordinator.release_handler_slot()

        # ----------------------------------------------------------
        # Helpers
        # ----------------------------------------------------------

        def _read_json(self) -> dict | None:
            try:
                n = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                self._json(400, {"error": "invalid Content-Length"})
                return None
            # ADV-005 (defensive): reject Content-Length:0 or missing with
            # an explicit 400 rather than silently returning {}. Every POST
            # endpoint expects a body with required fields; a missing body
            # used to fall through to per-field validate_* errors ("missing
            # session_id" etc.) which mask the actual cause. Loud-at-the-
            # right-layer fails fast for hook-client serialization bugs.
            if n <= 0:
                self._json(400, {"error": "missing or empty body (Content-Length:0)"})
                return None
            # R21 (Unit 6): cap the body BEFORE rfile.read so a hostile or
            # buggy client cannot allocate an oversized buffer in the
            # coordinator process. Validates Content-Length only — chunked
            # transfer encoding is not supported by http.server in any
            # case, so a missing/zero Content-Length already short-circuits
            # above.
            cap = _REQUEST_BODY_CAPS.get(self._route_key, MAX_REQUEST_BODY_BYTES)
            if n > cap:
                self._json(
                    413,
                    {
                        "error": (
                            f"request body exceeds {cap} bytes "
                            f"(Content-Length={n})"
                        )
                    },
                )
                return None
            try:
                raw = self.rfile.read(n)
            except TimeoutError:
                # Uncaught, _dispatch's catch-all would answer 500 and log an
                # ERROR for a client that only went quiet. Drop it instead, as
                # the stdlib does for a silent request line.
                self.close_connection = True
                return None
            try:
                obj = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                self._json(400, {"error": "invalid json"})
                return None
            if not isinstance(obj, dict):
                self._json(400, {"error": "body must be a JSON object"})
                return None
            return obj

        def _json(self, status: int, body: dict) -> None:
            data = json.dumps(body).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Connection", "close")
            answer = memoryview(data)
            try:
                self.end_headers()
                for start in range(0, len(answer), _ANSWER_WRITE_CHUNK_BYTES):
                    self.wfile.write(answer[start:start + _ANSWER_WRITE_CHUNK_BYTES])
            except TimeoutError:
                # The client stopped reading (#237). Uncaught, _dispatch's
                # catch-all would log an ERROR and write a 500 into the
                # half-sent answer, waiting out a second timeout to do it.
                self.close_connection = True

    return _Handler


# ----------------------------------------------------------------------
# Endpoint implementations
# ----------------------------------------------------------------------


def _handle_pre_read(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /hooks/pre-read — stale-read check + KTD-9 first-observation seeding.

    Notice-drain contract (COR-03 — fragile but correct; documented here
    so future refactors don't break the two-path discipline):

    A pre-read response can shape one of three ways:

    1. **Fresh (first observation OR already-seen valid grant)** —
       returns ``{"status": "fresh", ...}`` (no ``hookSpecificOutput``;
       additive keys like Unit 6 ``version`` ride along). The
       ``work_with_notice_surfacing`` wrapper at the bottom of
       this handler pops pending notices on this exact shape and
       attaches ``hookSpecificOutput.additionalContext`` onto the
       work() payload — additive keys must survive — if any
       notices were pending. Fresh response → wrapper drains.

    2. **Stale (peer commit invalidated us)** — the stale branch
       inside ``work()`` builds a ``hookSpecificOutput`` envelope
       AND pops + prepends pending notices itself (line ~890). The
       wrapper sees ``hookSpecificOutput`` present and SKIPS its own
       notice drain — single-consumer semantics, no double-pop.

    3. **Fresh with already-drained notices** — if ``work()`` itself
       drained (the stale path's behaviour), the wrapper's
       ``status == 'fresh' and 'hookSpecificOutput' not in result``
       check is False (hookSpecificOutput present) so no re-pop.

    The KTD-J ``consume_stale_marker`` call (re-read counter) fires
    BEFORE the fresh-path short-circuit so a re-read that returns
    fresh still bumps ``stale_warning_reread_total``. Moving the
    marker check after the short-circuit would silently break the
    counter; do not refactor without preserving this ordering.
    """
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    content_hash = body.get("content_hash") or None
    # Effect-gate opt-in: a truthy ``want_owner_generation`` asks the fresh and
    # warn-stale responses to carry the pair-consistent
    # ``(version, owner_generation)``. Absent (every shipped client), the
    # response shapes below are byte-unchanged.
    want_generation = bool(body.get("want_owner_generation"))
    # Basis opt-in: a truthy ``want_registration`` asks every admitted reply
    # that reports a version to carry the registration of the row that version
    # was read from (``null`` where it has none to report). Absent or false,
    # every reply is byte-unchanged; replies that report no version never
    # carry it.
    want_registration = bool(body.get("want_registration"))
    # The coordinator epoch opt-in: an admitted reply that reports a version of
    # a recorded row then carries the number that row was read under, from the
    # same read. No other reply carries it.
    want_epoch = wants_epoch(body)
    # Effect-gate verification read: the fence re-reads only to COMPARE
    # comparands and discards the body. Such a read must not mutate coordinator
    # state -- above all it must not re-grant SHARED to a preempted holder,
    # which would heal the grant loss the fence exists to detect and let a bare
    # re-check ADMIT (the write-preemption blind spot). It also must not consume
    # the victim's preemption notices or bump stale-warning telemetry the fence
    # throws away. Absent (every non-fence client), behavior is byte-unchanged.
    verify_only = bool(body.get("verify_only"))
    hook_read = _is_hook_read(body)

    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    name = _read_request_name(body, coordinator)
    if isinstance(name, str):
        req._json(400, {"error": name})
        return
    path = name.requested
    err = validate_content_hash(content_hash, required=False)
    if err:
        req._json(400, {"error": err})
        return

    if _admit_caller(req, coordinator, _presented_caller(req, session_id, read_subagent_id(body))) is None:
        return
    # Tracked-policy gate: untracked paths fast-path to {fresh} without
    # touching SQLite (R8 false-positive budget protection). SB-10 U4
    # (KTD6): the advisory compact-pending peek — a process-local dict
    # lookup, never a registry touch — is hoisted above this exit so a
    # pending re-grounding payload still reaches an untracked admit; with
    # no flag pending, response bytes and the no-registry behavior are
    # exactly today's.
    if not is_tracked_request(coordinator, name):
        _fast_path_json(req, coordinator, session_id, body, {"status": "fresh"})
        return

    agent_id = coordinator.register_session(session_id, read_subagent_id(body))
    caller = caller_principal_identity(session_id)
    now = monotonic_seconds()
    # #278: set by work() on an admitted read whose bytes changed outside the
    # coordinator -- the version they no longer match -- and read by the
    # wrapper, which attaches the notice once the notice drain has run.
    out_of_band_change: dict[str, int] = {}

    def work(seen: ReadRow | None = None) -> dict:
        """``seen`` is the row to classify the read against, for a read that is
        classified again; without it, the row as it is now."""
        coordinator.service.record_heartbeat(agent_id=agent_id, now_tick=now)
        artifact_id = find_requested(coordinator, name)

        if artifact_id is None:
            if want_epoch:
                # The number answered is read with the row, below, once the row and
                # the grant are there. A store that cannot give one fails the read
                # here instead, before it leaves either.
                current_epoch(coordinator.registry)
            # First observation per KTD-9 — seed v1 with the on-disk hash if
            # the caller supplied one, else use a sentinel.
            seed_hash = content_hash or ""
            artifact_id = resolve_requested(coordinator, name, seed_hash)
            # Grant SHARED to the first reader so subsequent reads see
            # themselves as known-fresh.
            with coordinator.registry.abort_guard():
                if not _holds_write_claim(coordinator.registry, artifact_id, agent_id):
                    coordinator.registry.set_agent_state(
                        artifact_id, agent_id, MESIState.SHARED,
                        trigger="first_read", tick=now, content_hash=seed_hash,
                    )
            # Unit 6: surface the version so an OCC writer can source
            # ``expected_version`` for a later ``post-edit-cas`` (additive —
            # status-based clients ignore it). First observation seeds v1.
            #
            # #322: the lookup, register, grant and this snapshot are separate
            # registry calls, and other requests' work bodies run between them.
            # A peer can register the path, read it and win a CAS in that span;
            # resolve_or_register then returns the peer's row as it is, and the
            # snapshot holds a version newer than the bytes this caller hashed.
            # Answering fresh at that version hands an OCC writer a comparand
            # its bytes do not match, so its CAS wins over the peer's update.
            # Hence grant FIRST, snapshot second: a commit that landed before
            # the grant shows here as a recorded hash other than the seed, and
            # one that lands after it invalidates the grant. Only a snapshot
            # still recording the seed is this caller's first observation; any
            # other is classified below as a read of a tracked artifact.
            seeded_pair = read_row(coordinator.registry, artifact_id, with_epoch=want_epoch)
            if seeded_pair is None or seeded_pair[0].content_hash == seed_hash:
                seeded_version = seeded_pair[0].version if seeded_pair else 1
                first: dict[str, Any] = {"status": "fresh", "version": seeded_version}
                # The generation rides the SAME snapshot as the version it is
                # reported beside (opt-in only, so shipped shapes stay
                # byte-identical) — never a second read a peer commit could
                # overtake.
                if want_generation and seeded_pair is not None:
                    first["owner_generation"] = seeded_pair[1]
                # From the same snapshot; ``null`` when the row was gone before
                # it, since the seeded version then has no row behind it.
                if want_registration:
                    first["registration"] = _reported_registration(
                        seeded_pair[0] if seeded_pair is not None else None, content_hash
                    )
                if seeded_pair is not None:
                    first.update(epoch_answer(seeded_pair.epoch))
                return first

        # KTD-J (Unit 8): if a prior pre-read on this exact (agent,
        # artifact) pair emitted a stale warning, count THIS call as the
        # re-read. Increment whether the re-read returns fresh or stale —
        # the agent attempted the read either way. A verify_only fence read is
        # NOT a genuine agent re-read: skip it so the marker survives for the
        # agent's next real read and the counter is not skewed.
        if not verify_only and coordinator.consume_stale_marker(agent_id, artifact_id):
            coordinator.increment_stale_warning_reread()

        # ONE pair-atomic read backs BOTH the branch classification (version,
        # content hash) and the ownership generation reported alongside it, so
        # the comparand pair a caller receives is the very snapshot this
        # response was classified from. Reading them separately is what let a
        # peer commit slip between the two and hand back a version newer than
        # the bytes and grant the response answers for.
        artifact_pair = (
            seen if seen is not None and seen.artifact.id == artifact_id
            else read_row(coordinator.registry, artifact_id, with_epoch=want_epoch)
        )
        if artifact_pair is None:
            # #224: the row vanished between the lookup and this read, so there
            # is nothing to classify and no version or generation to report.
            # Answer the admit an untracked path gets: pre-read never blocks on
            # a missing record. The fence holds on the same absence with
            # ``input_vanished``.
            return {"status": "fresh"}
        artifact, owner_generation, epoch = artifact_pair
        agent_state = coordinator.registry.get_agent_state(artifact_id, agent_id)

        # ONE clock read for the whole decision, handed IN rather than taken
        # inside, so the lag gate and every timestamp stamped from this verdict
        # share an instant — no intra-block skew, and the deny reason stays
        # stable within the call (KTD-P).
        _now = _payloads.now_unix()
        # THE classification, not a second copy of it. Everything below keys off
        # a field of this value; the mutations the handler owes each branch —
        # the two hash-mismatch counters, the strict-deny emission, the SHARED
        # re-grant, the stale-warned marker and the notice drain — stay here,
        # because the verdict must stay a pure query for the surfaces that ask
        # it WITHOUT granting anything (``/hooks/effect-fence``). The handler
        # decides what to DO; the decision only says which way.
        decision = decide_tracked_read(
            coordinator,
            path=path,
            artifact_id=artifact_id,
            agent_id=agent_id,
            artifact=artifact,
            owner_generation=owner_generation,
            agent_state=agent_state,
            caller_content_hash=content_hash,
            now_unix=_now,
            policy_context=name.policy,
        )
        coordinator.note_read_bytes(caller, artifact, content_hash, observed=not verify_only)

        if decision.holds_valid_grant:
            # Reader has a valid grant on the current version. Unit 6:
            # include the version so an OCC writer can source
            # ``expected_version`` (additive — status clients ignore it).
            fresh: dict[str, Any] = {"status": "fresh", "version": decision.version}
            # Defense-in-depth (PR #108 follow-up): a SHARED holder whose
            # supplied disk hash mismatches the recorded content is
            # anomalous — a peer commit would have left it INVALID — so a
            # mismatch implies an out-of-band write or the commit→disk-
            # write lag observed through a warn-mode re-grant. Surface it
            # additively: the key appears ONLY when firing (exact-shape
            # status clients are untouched) and the response stays an
            # allow — the plugin path is fail-open by design; a
            # strict-mode deny knob waits on this counter proving a
            # ~zero false-positive rate. Sentinel recorded hashes carry
            # no content claim and must not fire — ``fresh_hash_differs``
            # is the arm-specific predicate that already excludes them
            # (``None``, ``""`` and the all-``f`` launch-gate sentinel);
            # the STALE arm's ``stale_hash_differs`` deliberately keeps
            # them in, so reading either field on both arms would move the
            # strict-deny gate.
            if decision.fresh_hash_differs:
                coordinator.increment_fresh_shared_hash_mismatch()
                # Survivor #6 v1: promote the SHARED-holder mismatch from a
                # fail-open allow to a strict-mode deny. A still-SHARED reader
                # proves no peer commit since its grant, so the mismatch is this
                # session's own disk diverging from the canonical: either its
                # own un-flushed recent commit (the benign commit→disk-write
                # lag, R2 — suppress) or a foreign out-of-band edit (deny).
                # reacquire() forces the fresh re-read; KTD-T leaves the grant
                # untouched so retries re-deny byte-stably (no INVALID needed).
                # Warn mode reaches neither field: the verdict consults the
                # strict-mode gate before either can be set.
                if decision.commit_lag_suppressed:
                    # Benign commit→disk-write lag (R2): count the
                    # suppression so operators can size the lag-window
                    # false-negative rate, then fall through to the
                    # warn-mode hash_differs allow.
                    coordinator.increment_shared_foreign_lag_suppressed()
                elif decision.outcome == "denied":
                    shared_summary: _payloads.StaleSummary = {
                        "path": path,
                        "current_version": decision.version,
                        # A SHARED holder was granted on the current
                        # version; that is the version it last saw — the
                        # verdict resolved that per-arm already.
                        "prior_version_seen_by_session": decision.prior_version_seen,
                        "last_writer_session_id": (
                            _last_writer_for(coordinator, artifact_id)
                            or "<unknown>"
                        ),
                        "last_writer_at_unix_ts": (
                            _last_writer_unix_ts(coordinator, artifact_id)
                            or _now
                        ),
                        "warning_generated_at_unix_ts": _now,
                        # Flat True, not a re-read of the predicate: this arm
                        # denies only ON a mismatch, so the enclosing branch
                        # has already established it.
                        "hash_differs": True,
                    }
                    return _emit_pre_read_strict_deny(
                        coordinator,
                        agent_id=agent_id,
                        session_id=session_id,
                        artifact_id=artifact_id,
                        path=path,
                        summary=shared_summary,
                        source="pre_read_shared_hash_deny",
                        effects=effects,
                        out_of_band=True,
                    )
                fresh["hash_differs"] = True
                # #278: unless the caller's own commit explains it, the
                # mismatch is a change made outside the coordinator, and the
                # flag above is a key the model never sees. The notice is
                # attached after the notice drain, which only fires on a body
                # with no envelope yet.
                if not (
                    decision.commit_lag_suppressed
                    or _is_recent_self_commit_lag(
                        coordinator, artifact_id, agent_id, now_unix=_now
                    )
                ):
                    out_of_band_change["version"] = decision.version
            # The read is allowed. A SHARED grant that a denied Bash / Grep
            # command re-armed certifies no read, so this one is the read to
            # record. A verify_only fence read discards its bytes and must not.
            if not verify_only and agent_state == MESIState.SHARED:
                _record_held_read(
                    coordinator, artifact_id, agent_id, trigger="held_read", tick=now,
                )
                artifact, recorded_since = _with_first_content(coordinator, artifact_pair, agent_id, content_hash)
                if recorded_since is not None:
                    return work(recorded_since)
            # #514: an admitted Read uses up a recovery a shell read left
            # unused, so it cannot skip the deny of a later stale copy.
            if hook_read:
                coordinator.take_stale_read_recovery(agent_id, artifact_id)
            if want_generation and decision.owner_generation is not None:
                fresh["owner_generation"] = decision.owner_generation
            if want_registration:
                fresh["registration"] = _reported_registration(artifact, content_hash)
            fresh.update(epoch_answer(epoch))
            return fresh

        # Stale: either first time this session sees the artifact OR they
        # were invalidated by a peer commit. ``prior_version_seen`` is the
        # arm-resolved value (one below current for an INVALIDated session,
        # ``None`` for one with no prior grant), and ``stale_hash_differs`` is
        # this arm's predicate — the caller's bytes against whatever the
        # registry recorded, no-claim seeds INCLUDED, which is exactly how the
        # launch-gate scenarios reach their deny.
        #
        # last_writer_at_unix_ts is REAL — from the artifact's updated_at
        # in the registry (semantically honest, A5). warning_generated_at
        # is now() to guarantee per-invocation variation (A5 + structural
        # defense for v0.2 strict-mode flip).
        last_writer_id = _last_writer_for(coordinator, artifact_id)
        last_writer_ts = _last_writer_unix_ts(coordinator, artifact_id) or _payloads.now_unix()
        summary: _payloads.StaleSummary = {
            "path": path,
            "current_version": decision.version,
            "prior_version_seen_by_session": decision.prior_version_seen,
            "last_writer_session_id": last_writer_id or "<unknown>",
            "last_writer_at_unix_ts": last_writer_ts,
            "warning_generated_at_unix_ts": _payloads.now_unix(),
            "hash_differs": decision.stale_hash_differs,
        }

        # v0.2 KTD-O / KTD-P: strict-mode deny branch. The gate itself lives in
        # ``decide_tracked_read`` (the fence route answers off the same rule);
        # what stays here is the EMISSION, which records the deny, bumps the
        # counter and writes the audit row.
        #
        # Gate (refined 2026-05-24 per launch-gate finding): strict-deny
        # fires when the artifact is in strict mode AND the session
        # demonstrably lacks a fresh view of the current content. Two
        # branches:
        #
        # 1. ``agent_state == INVALID`` — true preemption. Session
        #    previously held SHARED on an older version; a peer commit
        #    invalidated it. The session's context still carries the
        #    stale beliefs. Strict-deny forces explicit re-read.
        #
        # 2. ``agent_state is None AND hash_differs`` — session has no
        #    prior grant on the artifact AND the content the session
        #    just hashed at the disk does not match what the registry
        #    last recorded as the canonical content. This catches the
        #    "agent has stale beliefs from somewhere else (CLAUDE.md
        #    at session start, an earlier subagent's prose summary, a
        #    file on disk that's been peer-updated)" pattern. If hashes
        #    MATCH, the session is observing the same bytes the
        #    registry recorded — no stale content to act on — falls
        #    through to warn-mode allow.
        #
        # The hash_differs branch was added because the original "any
        # None on existing artifact = deny" rule broke the unit-test
        # setup pattern (warn-mode-style multi-session setup where
        # both sessions read the same registered artifact). The hash
        # check disambiguates "session sees identical bytes" (safe)
        # from "session sees different bytes" (must re-acknowledge).
        # Multi-model launch-gate scenarios always trigger via the
        # hash-differs branch because the synthetic SQLite injection
        # uses a sentinel hash ("f" * 64) that no real SHA-256
        # matches.
        #
        # KTD-Q: this is the Read surface only. Pre-edit reverts to
        # INVALID-only because pre-edit has no caller content_hash to
        # apply the hash_differs disambiguation. Pre-bash + pre-grep
        # capture None|INVALID via the loop's `state is not None and
        # != INVALID: continue` filter — same effective gate as the
        # original Unit 2 design, applied per-detected-path.
        #
        # #514: deny once, then admit the next Read. The deny itself grants
        # nothing, so an Edit sent before the session reads again is still
        # refused (pre-edit refuses INVALID). The deny on an INVALID row arms
        # the pair's recovery -- only that deny and pre-edit's stale deny arm
        # it, and only such a row is admitted here: a recovery an ended
        # identity left armed does not admit its Read with no row, as on the
        # Node coordinator -- and the session's next
        # Claude Code Read of the file is admitted through the stale-arm
        # re-grant when the bytes it hashed are the recorded content, whatever
        # version the deny reported: a commit since then is what that Read
        # returns, as the deny text says. A Read of other bytes, or with no
        # hash because the file is gone, stays denied and keeps the recovery:
        # admitting it would record an observation of bytes the coordinator
        # never recorded, and the next Edit would build on them. Every other
        # pre-read caller (see ``_is_hook_read``) keeps the deny in place
        # across retries, and so does a session that never read the file: it
        # has no row to recover, so its deny arms nothing. That is also why
        # its deny always takes the disk-mismatch text, even on a record that
        # claims no content: its next Read is denied the same way, so the
        # text must not promise one.
        if decision.outcome == "denied":
            recorded_bytes = _reads_the_recorded_bytes(artifact, content_hash)
            if (
                hook_read
                and agent_state == MESIState.INVALID
                and recorded_bytes
                and coordinator.take_stale_read_recovery(agent_id, artifact_id)
            ):
                _regrant_unless_overtaken(
                    coordinator, artifact_id, agent_id,
                    classified_version=decision.version, tick=now, content_hash=content_hash,
                )
                # No registration and no epoch here: a request asking for either is
                # not a hook read, so it never reaches this admit.
                return {"status": "fresh", "version": decision.version}
            denied = _emit_pre_read_strict_deny(
                coordinator,
                agent_id=agent_id,
                session_id=session_id,
                artifact_id=artifact_id,
                path=path,
                summary=summary,
                source="pre_read_strict_deny",
                effects=effects,
                disk_differs=(agent_state is None) or not recorded_bytes,
                arm_recovery=hook_read and agent_state == MESIState.INVALID,
            )
            # The caller has the bytes all the same. Where they are known to be
            # the content of the version answered, a commit at that version may
            # rest on them, so it needs the number the row was read under. Bytes
            # that differ, or that nothing recorded can be held against, may be
            # from before that version and that number.
            is_that_content = recorded_bytes and coordinator_holds_content_claim(artifact.content_hash)
            return {**denied, **epoch_answer(epoch if is_that_content else None)}

        # Re-grant SHARED so this read doesn't re-fire stale on every call.
        # A verify_only fence read SKIPS the re-grant: healing the caller's
        # grant here would let its next bare re-check take the fresh branch and
        # ADMIT an effect whose grant a peer already revoked (the write-
        # preemption blind spot). Leaving it INVALID makes the HOLD
        # level-triggered — every bare re-check re-HOLDs until a real
        # reacquire() re-mints a live grant. The strict leg stays
        # level-triggered the same way for every caller that is not a hook
        # Read (see ``_is_hook_read``), a verify_only read included: since
        # #514 only a hook Read's strict deny is followed by an admitted
        # re-read. The client discards this read's bytes.
        if not verify_only:
            _regrant_unless_overtaken(
                coordinator, artifact_id, agent_id,
                classified_version=decision.version, tick=now, content_hash=content_hash,
            )
            artifact, recorded_since = _with_first_content(coordinator, artifact_pair, agent_id, content_hash)
            if recorded_since is not None:
                return work(recorded_since)
            # #514: an admitted Read uses up a recovery left armed -- by an
            # identity whose rows an ended stop forgot -- so it cannot skip
            # the deny of a later stale copy.
            if hook_read:
                coordinator.take_stale_read_recovery(agent_id, artifact_id)
        resp = _payloads.build_stale_response(summary)
        if want_generation and decision.owner_generation is not None:
            # The effect gate re-validates through THIS path after a sweep
            # reclaim (the zombie's re-read is warn-stale with the version
            # unchanged) — the attached generation is what lets it see the epoch
            # moved even though the version did not. It rides the SAME snapshot
            # the verdict classified from, which is what produced
            # summary.current_version, so the pair cannot disagree.
            resp["owner_generation"] = decision.owner_generation
        if want_registration:
            # Top-level beside the generation, from the snapshot that produced
            # summary.current_version.
            resp["registration"] = _reported_registration(artifact, content_hash)
        resp.update(epoch_answer(epoch))
        if not verify_only:
            # KTD-J (Unit 8): bump the stale-warning emission counter +
            # mark the pair so a follow-up pre-read counts as a re-read. A
            # fence verification read is not an agent-visible stale warning, so
            # skip both — the fence discards this response body.
            coordinator.increment_stale_warning_emitted()
            coordinator.mark_stale_warned(agent_id, artifact_id)
            # A1: if THIS session has pending preemption notices, prepend them
            # to the additionalContext so X learns about Y's revocation
            # alongside the stale-read warning. A verify_only read must NOT pop
            # them — the fence discards the body, so a destructive pop here
            # would drop the notice the agent needs on its next real read.
            notices = _pop_notices_for_answer(
                coordinator, abort, agent_id, consume_limit=_PREEMPTION_PROSE_VERBATIM_CAP
            )
            if notices:
                notice_text = _build_preemption_text(coordinator, notices)
                resp["hookSpecificOutput"]["additionalContext"] = (
                    notice_text + "\n\n" + resp["hookSpecificOutput"]["additionalContext"]
                )
        return resp

    # Wrap _run_or_degrade so we can also pop notices for the FRESH-response
    # path (work() returned {status: "fresh"} without going through stale logic).
    #
    # COR-08: graceful-degradation note — if work() raises before this
    # wrapper can drain notices, pop_pending_notices never runs and the
    # notice stays in the DB. That's intentional: the notice will surface
    # on the next successful pre-read for the same (agent, artifact) OR
    # on session-stop OR via the F2 sweep eviction at
    # notice_evict_max_age_sec. A transient SQLite error delays — but
    # does not lose — the notice surface.
    def work_with_notice_surfacing() -> dict:
        result = work()
        # A verify_only fence read discards this body, so a destructive notice
        # pop here would silently drop the preemption notice the agent needs on
        # its next real read — skip the drain for it (the stale branch skips its
        # own pop for the same reason).
        if (
            not verify_only
            and result.get("status") == "fresh"
            and "hookSpecificOutput" not in result
        ):
            notices = _pop_notices_for_answer(
                coordinator, abort, agent_id, consume_limit=_PREEMPTION_PROSE_VERBATIM_CAP
            )
            if notices:
                notice_text = _build_preemption_text(coordinator, notices)
                # Spread work()'s payload so additive fresh-path keys
                # (Unit 6 ``version``) survive the notice attachment —
                # rebuilding a literal dict here drops them.
                result = {
                    **result,
                    "hookSpecificOutput": _payloads.emit_allow(
                        source="pre_read_fresh_with_notice",
                        additional_context=notice_text,
                    ),
                }
        # #185: only while the path has a transfer record, the structured
        # handoff key on every arm but a strict deny (whose bytes stay the
        # corpus's), and on an admit the handoff prose in the context-only
        # envelope, after the notices.
        result = _attach_hook_handoff(coordinator, result, path=path, caller=caller)
        # #278: an admitted read whose bytes changed outside the coordinator
        # says so, after the notices and the handoff prose, as context only.
        if "version" in out_of_band_change and not verify_only:
            result = _attach_pretooluse_context(
                result,
                _payloads.OUT_OF_BAND_CHANGE_NOTICE_TEMPLATE.format(
                    path=path, version=out_of_band_change["version"]
                ),
            )
        # SB-10 U4 (KTD6): the deferred re-grounding seam sits AFTER the
        # deny decision inside work() — a strict deny returns untouched and
        # keeps the flag pending — and AFTER the notice drain above, so
        # notices render before the re-grounding block. The abort token
        # rides along so a timed-out request never consumes the
        # compact-pending flag.
        return _deliver_pending_reground(
            coordinator, session_id, body, result, abort=abort
        )

    # A6: pre-read never threaded an abort into its grants — its SHARED
    # re-grants are idempotent, so a late one is harmless. The token serves
    # the two pops that are NOT idempotent, the notice drain (#339) and the
    # re-grounding delivery: a zombie that outlives the degraded response
    # must not consume what the next live admit delivers.
    effects = _AnswerEffects()
    abort = effects.abort
    _run_or_degrade(
        req, coordinator, work_with_notice_surfacing, effects=effects,
    )


# ----------------------------------------------------------------------
# The effect fence, as a route
# ----------------------------------------------------------------------
#
# "May this irreversible effect still fire, and if not, WHY" asked over HTTP,
# for ONE artifact, from the five things only the caller knows: which session
# it is, which artifact it named, the version and the ownership generation it
# captured at read time, and the content hash of the bytes it actually holds.
#
# ON A ROUTE OF ITS OWN, not a flag on ``/hooks/pre-read``: that response
# already varies by freshness, and hanging a safety verdict off a shape with
# two forms invites the same misreading that produced the problem. A fence
# answer has exactly two forms and one vocabulary.
#
# THE LEG THIS SURFACE WAS BUILT FOR. ``hash_differs`` on the pre-read is a
# comparison, and never the coordinator's RECORDED hash, so "the claim matches"
# and "there is no claim at all" are one value there. This route reads the
# registry, so it can tell them apart, and ``coordinator_holds_content_claim``
# is what it asks. The in-process wrapper (``adapters.effect_gate``) learns the
# same thing from the pre-read's ``registration``, which is null for a row with
# no claim, and holds the same files. Passing ``True`` here would silently
# reproduce the very admit this route was built to close.
#
# PURE QUERY (R7). Nothing below grants, re-grants, registers, heartbeats,
# marks, pops or records. The pre-read path does all six around the same
# decision -- it registers the session BEFORE its work body (and session-start
# reads that map to decide whether a session was ever seen), records a
# heartbeat as the work body's first statement (the sweep reclaims grants on
# heartbeat staleness), re-grants SHARED on the stale arm, fires five
# mutations on a strict deny, and consumes the pending re-grounding flag on
# its untracked fast path. A verdict that did any of it would heal exactly the
# grant loss it is being asked about, turning a level-triggered HOLD into an
# edge-triggered one. This codebase has recorded three instances of a read on
# the safety path healing what it checks; this comment is here so the fence
# does not become the fourth.

_EFFECT_FENCE_VERDICT_PROCEED = "proceed"
"""The ONE affirmative answer: every leg of the fence confirmed."""

_EFFECT_FENCE_VERDICT_HOLD = "hold"
"""The other answer. Always carries ``reason``, drawn from
:data:`~ccs.core.exceptions.HOLD_REASONS`."""

_EFFECT_FENCE_VERSION_FIELD = "expected_version"
_EFFECT_FENCE_GENERATION_FIELD = "expected_generation"
_EFFECT_FENCE_HASH_FIELD = "content_hash"

_EFFECT_FENCE_DEGRADED_RESPONSE: dict = {
    "verdict": _EFFECT_FENCE_VERDICT_HOLD,
    "reason": HOLD_VERSION_UNCONFIRMED,
    "degraded": True,
    "held_by": "watchdog_timeout",
}
"""Watchdog-timeout envelope for ``/hooks/effect-fence``.

``_run_or_degrade``'s default is :data:`_DEFAULT_DEGRADED_RESPONSE` --
``{"status": "fresh", "degraded": true, ...}``, a PROCEED shape. That is the
right answer for a pre-read whose contract is fresh/stale and a catastrophic
one for a safety verdict: a handler that timed out ran no comparison at all,
so "fresh" would be a claim about state nothing looked at. The precedent is
:data:`_OCC_DEGRADED_RESPONSE`, which reads as failure for the same reason.

``version_unconfirmed`` is the honest reason rather than a new vocabulary
entry: ``FenceComparands`` already documents version ``0`` as the "could not
resolve" sentinel produced by *a degraded or pre-fence coordinator*, and a
watchdog timeout is precisely a coordinator that resolved nothing."""

_EFFECT_FENCE_INTERNAL_HOLD_RESPONSE: dict = {
    "verdict": _EFFECT_FENCE_VERDICT_HOLD,
    "reason": HOLD_VERSION_UNCONFIRMED,
    "degraded": True,
    "held_by": "handler_error",
}
"""Handler-exception envelope for ``/hooks/effect-fence``.

``_run_or_degrade``'s OTHER non-normal arm turns a handler exception into HTTP
200 ``{"ok": false, "reason": "internal: <Type>"}`` -- a shape carrying no
verdict and a ``reason`` from no published vocabulary, and one that NO
``degraded_response`` argument overrides. A client branching on ``verdict``
reads it as neither answer. The route therefore catches inside its own work
body and returns this, so the exception arm is a hold like every other
unconfirmed state. ``held_by`` is what distinguishes the two degraded arms for
an operator; a client needs only ``verdict``."""


def _read_expected_version(body: dict) -> tuple[int | None, str | None]:
    """Parse ``expected_version``. Returns ``(value, error)``.

    The comparand is parsed as an integer and NEVER coerced: no ``or 0``, no
    ``int(x or 0)``. A string ``"2"`` silently becoming ``2`` is a comparand
    the caller never captured being compared as though it had been, and ``0``
    is the "could not resolve" sentinel -- manufacturing one turns "I do not
    know" into a value the branch table then compares.

    ``bool`` is excluded explicitly because it IS an ``int`` subclass:
    ``isinstance(True, int)`` is ``True``, so a bare type check accepts
    ``True`` as version 1.
    """
    if _EFFECT_FENCE_VERSION_FIELD not in body:
        return None, f"missing {_EFFECT_FENCE_VERSION_FIELD}"
    raw = body[_EFFECT_FENCE_VERSION_FIELD]
    if isinstance(raw, bool) or not isinstance(raw, int):
        return None, f"{_EFFECT_FENCE_VERSION_FIELD} must be an integer"
    return raw, None


def _read_expected_generation(body: dict) -> tuple[int | None, str | None]:
    """Parse ``expected_generation``. Returns ``(value, error)``.

    OMITTED and NULL are deliberately different answers, and the distinction is
    the whole point of the field:

    - the key ABSENT is a client that never captured the comparand. A hold
      would invite a retry, and no number of identical retries can supply a
      value the caller does not have -- so it is a 400 naming the field.
    - the key present as ``null`` is a captured FACT: "the coordinator I read
      from confirmed no generation" (one too old to report them, a strict deny,
      a degraded read). That is representable in the fence vocabulary, so it
      flows through as the sentinel and lands on ``generation_unconfirmed``.

    ``None`` is never coerced to ``0``, which is a REAL generation.
    """
    if _EFFECT_FENCE_GENERATION_FIELD not in body:
        return None, f"missing {_EFFECT_FENCE_GENERATION_FIELD}"
    raw = body[_EFFECT_FENCE_GENERATION_FIELD]
    if raw is None:
        return None, None
    if isinstance(raw, bool) or not isinstance(raw, int):
        return None, f"{_EFFECT_FENCE_GENERATION_FIELD} must be an integer or null"
    return raw, None


def _effect_fence_no_record(
    expected_version: int, expected_generation: int | None,
) -> FenceComparands:
    """Comparands for "the coordinator holds no record of this artifact".

    Three ways to get here, one answer: the path is not tracked, it is tracked
    but was never observed, or the row vanished between the lookup and the
    read. ``current_version=None`` is the VANISH sentinel, so the branch table
    answers ``input_vanished`` on its first leg.

    Reached through the same classification as every other state rather than by
    returning a literal reason: the untracked case is exactly where pre-read
    answers with a fresh SHAPE carrying no version -- which a client reads as
    the zero sentinel -- and where the handler's first-observation branch
    answers by MUTATING (registering the row, seeding v1, granting SHARED). A
    verdict may do neither, so it holds on the absence instead of minting the
    record it was asked to check.
    """
    return FenceComparands(
        expected_version=expected_version,
        current_version=None,
        expected_generation=expected_generation,
        # No row means no generation and no claim; the read was neither refused
        # nor split (there was nothing to refuse) and no grant stood.
        current_generation=None,
        read_refused=False,
        split_pair=False,
        grant_did_not_stand=True,
        content_claim_present=False,
    )


def _effect_fence_comparands(
    coordinator: CoordinatorHTTPServer,
    *,
    name: RequestName,
    agent_id: UUID,
    expected_version: int,
    expected_generation: int | None,
    caller_content_hash: str,
    now_unix: float,
) -> FenceComparands:
    """Assemble the eight fence inputs from the registry and the request.

    Every registry call here is a READ through a non-mutating accessor:
    ``lookup_artifact_id_by_name`` (never ``resolve_or_register``, which mints
    a row), the pair-atomic ``get_artifact_and_generation``, and
    ``get_agent_state``. ``decide_tracked_read`` is the extracted pre-read
    classification with the handler's mutations left behind.
    """
    # The untracked exit is HELD, not fast-pathed. pre-read's twin returns
    # ``{"status": "fresh"}`` with no version here; copying that would turn
    # "the coordinator knows nothing about this file" into "the coordinator
    # agrees nothing moved".
    if not is_tracked_request(coordinator, name):
        return _effect_fence_no_record(expected_version, expected_generation)
    artifact_id = find_requested(coordinator, name)
    if artifact_id is None:
        return _effect_fence_no_record(expected_version, expected_generation)
    # ONE pair-atomic read backs the version, the canonical content hash and
    # the generation reported beside them -- reading them separately is what
    # lets a peer commit slip between the two and pair a fresh version with
    # bytes it never described.
    pair = coordinator.registry.get_artifact_and_generation(artifact_id)
    if pair is None:
        return _effect_fence_no_record(expected_version, expected_generation)
    artifact, owner_generation = pair

    decision = decide_tracked_read(
        coordinator,
        path=name.requested,
        artifact_id=artifact_id,
        agent_id=agent_id,
        artifact=artifact,
        owner_generation=owner_generation,
        agent_state=coordinator.registry.get_agent_state(artifact_id, agent_id),
        caller_content_hash=caller_content_hash,
        # ONE instant for the whole request: the lag gate inside the verdict
        # and anything else stamped from it must share a clock read (KTD-P).
        now_unix=now_unix,
        policy_context=name.policy,
    )

    # The mismatch the coordinator WOULD HAVE REPORTED on the wire for this
    # read, which is what the demotion rule is defined against: the fresh shape
    # carries ``fresh_hash_differs`` (no-claim recorded hashes excluded, so a
    # still-SHARED holder is never denied against content the coordinator never
    # claimed) and the stale shape carries ``stale_hash_differs`` (they are
    # kept IN). THE TWO ARE NOT ONE PREDICATE -- picking either one for both
    # arms moves the demotion in whichever direction the survivor points.
    hash_differs = (
        decision.fresh_hash_differs if decision.holds_valid_grant
        else decision.stale_hash_differs
    )
    refused = decision.outcome == "denied"

    return FenceComparands(
        expected_version=expected_version,
        current_version=decision.version,
        expected_generation=expected_generation,
        # The demotion normaliser, not a local rule: a real integer generation
        # is worth nothing as an AUTHORITY comparand when the coordinator
        # cannot vouch that the bytes in hand are the content at that version.
        current_generation=confirmed_generation(
            decision.owner_generation, content_hash_differs=hash_differs,
        ),
        # A strict-mode deny is a REFUSED re-validate read. It holds on the
        # refusal alone -- this route is precisely the caller the fence
        # docstring warns about, one holding the registry's real generation,
        # which would otherwise fall past that leg and either mislabel its hold
        # or proceed on a view the coordinator had just refused to serve.
        read_refused=refused,
        # A refusal of bytes that are not the content recorded at that version:
        # the deny the pre-read would have answered carries ``hash_differs``,
        # the split pair a version-checked read refuses (#405).
        split_pair=refused and hash_differs,
        # A peer's pessimistic write-acquire ends a holder's grant while moving
        # NEITHER comparand, so this is the only leg that can see it.
        grant_did_not_stand=not decision.holds_valid_grant,
        # ``None``, ``""`` and the all-f launch-gate sentinel are three spellings
        # of "nothing was recorded"; the core normaliser owns which is which.
        # Hard-coding ``True`` here would admit every no-claim artifact.
        content_claim_present=coordinator_holds_content_claim(artifact.content_hash),
    )


def _effect_fence_verdict(
    coordinator: CoordinatorHTTPServer,
    *,
    name: RequestName,
    agent_id: UUID,
    expected_version: int,
    expected_generation: int | None,
    caller_content_hash: str,
    now_unix: float,
) -> dict:
    """Classify, then serialise. ONE classification, shared with the in-process
    wrapper -- a second implementation of a safety rule is what
    ``ccs.core.fence`` exists to remove.

    Raises:
        AssertionError: ``classify_hold`` produced a reason outside the
            published set. The vocabulary is declared protocol (R3), so an
            unlisted reason is a drift fault, not a verdict; raising sends it
            into this route's own hold envelope rather than teaching a client a
            word no published set contains. Written as an explicit raise rather
            than ``assert`` so ``python -O`` cannot strip the check.
    """
    comparands = _effect_fence_comparands(
        coordinator,
        name=name,
        agent_id=agent_id,
        expected_version=expected_version,
        expected_generation=expected_generation,
        caller_content_hash=caller_content_hash,
        now_unix=now_unix,
    )
    reason = classify_hold(comparands)
    if reason is None:
        return {"verdict": _EFFECT_FENCE_VERDICT_PROCEED}
    if reason not in HOLD_REASONS:
        raise AssertionError(
            f"internal: classify_hold() returned {reason!r}, which is not a "
            f"member of HOLD_REASONS -- the published reason vocabulary and "
            f"the branch table have drifted; refusing to put it on the wire"
        )
    return {"verdict": _EFFECT_FENCE_VERDICT_HOLD, "reason": reason}


def _handle_effect_fence(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /hooks/effect-fence — may this irreversible effect still fire?

    Request (every field required; one artifact per call)::

        {"session_id": "<uuid>",          # grant standing is PER SESSION
         "path": "<repo-relative path>",
         "expected_version": <int>,       # the caller's captured comparands
         "expected_generation": <int|null>,
         "content_hash": "<64 hex>",      # the bytes the caller actually holds
         "agent_id": "<subagent id>"}     # optional, as on every hook route

    Response, always HTTP 200 for a protocol outcome::

        {"verdict": "proceed"}
        {"verdict": "hold", "reason": "<one of HOLD_REASONS>"}

    and HTTP 400 ``{"error": "<what to send>"}`` for a request that never
    reached a verdict. A MALFORMED REQUEST IS NEVER A HOLD: a hold invites a
    retry, and no number of retries supplies a comparand the caller never
    captured. The sharpest case is why it matters -- a caller resolving to an
    agent the coordinator has never seen legitimately produces a hold that no
    identical retry can clear, so if an incomplete request also answered
    "hold", the fixable and the unfixable would be one answer on the wire.

    THE PYTHON COORDINATOR ONLY. The sibling Node backend does not implement
    this route and answers 404 for it -- an unimplemented route is a visible
    gap, whereas two coordinators disagreeing about whether an effect may fire
    is a silent one.

    Stays OUT of ``_MIGRATION_REJECTED_ROUTES``: it initiates no write, and a
    drained fence would degrade to a hold for readers that have nothing to do
    with the migration.
    """
    body = req._read_json()
    if body is None:
        return

    session_id = body.get("session_id")

    # Validated in the order the sibling hook routes use, through the SAME
    # server-side gates: identity, then path, then the comparands, then the
    # hash. Skipping the path gate here would let an absolute or traversing
    # path fall through to the policy check, which answers False and therefore
    # HOLDS -- a 200 that looks like a safe answer while the boundary check
    # never ran.
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    name = _read_request_name(body, coordinator)
    if isinstance(name, str):
        req._json(400, {"error": name})
        return

    expected_version, version_err = _read_expected_version(body)
    if version_err:
        req._json(400, {"error": version_err})
        return
    expected_generation, generation_err = _read_expected_generation(body)
    if generation_err:
        req._json(400, {"error": generation_err})
        return

    # REQUIRED here, unlike on pre-read where the caller may not have it yet.
    # Without the caller's own content hash the generation demotion can never
    # fire, and the fence silently loses the one leg that catches a decision
    # derived from superseded bytes. Named as missing in its own words so a
    # caller can tell WHICH field it forgot.
    if body.get(_EFFECT_FENCE_HASH_FIELD) is None:
        req._json(400, {"error": f"missing {_EFFECT_FENCE_HASH_FIELD}"})
        return
    hash_err = validate_content_hash(body[_EFFECT_FENCE_HASH_FIELD], required=True)
    if hash_err:
        req._json(400, {"error": hash_err})
        return
    content_hash: str = body[_EFFECT_FENCE_HASH_FIELD]

    # DERIVED, never registered. ``register_session`` is a mutation the
    # pre-read path performs before its work body, and session-start reads the
    # resulting map to decide whether a session was ever seen -- so registering
    # here would let a verdict answer a LATER question about its own caller.
    # The derivation is deterministic, so an unknown session resolves to an
    # agent with no grant and holds, which is the correct answer.
    # A malformed subagent id is REFUSED here, not degraded to the parent.
    # ``read_subagent_id`` resolves an out-of-shape value to ``None`` -- the
    # parent identity -- and the session-stop guard's comment scopes that
    # allowance to "read paths (where degrading to parent attribution is
    # benign)". This is not one: grant standing is the single leg computed
    # PER AGENT, so answering about the parent would tell a preempted
    # subagent to proceed while the parent still holds SHARED. Every other
    # malformed field on this route answers 400; so does this one.
    if read_subagent_id(body) is None and has_subagent_id_field(body):
        req._json(400, {"error": "agent_id must be 1-64 chars of [A-Za-z0-9_-]"})
        return
    if _admit_caller(req, coordinator, _presented_caller(req, session_id, read_subagent_id(body))) is None:
        return
    agent_id = session_to_agent_id(session_id, read_subagent_id(body))

    def work() -> dict:
        try:
            verdict = _effect_fence_verdict(
                coordinator,
                name=name,
                agent_id=agent_id,
                expected_version=expected_version,
                expected_generation=expected_generation,
                caller_content_hash=content_hash,
                # ONE clock read for the whole request.
                now_unix=_payloads.now_unix(),
            )
        except Exception as exc:
            # The wrapper's exception arm answers ``{"ok": false, "reason":
            # "internal: ..."}`` and no parameter overrides it, so the route
            # owns this arm itself. See _EFFECT_FENCE_INTERNAL_HOLD_RESPONSE.
            logger.exception("effect fence verdict failed: %s", exc)
            verdict = dict(_EFFECT_FENCE_INTERNAL_HOLD_RESPONSE)
        if verdict["verdict"] == _EFFECT_FENCE_VERDICT_HOLD:
            # Advisory, and the ONE thing a fence call moves. It counts
            # verdicts the handler REACHED: a watchdog-degraded hold is
            # returned by the wrapper after this body was abandoned, and is
            # counted by ``watchdog_timeouts_total`` instead.
            coordinator.increment_effect_fence_hold()
        return verdict

    # No abort Event: the work body performs no REGISTRY write, so a late
    # completion cannot land coordinator state after the degraded response.
    # It can still land the advisory hold counter above, which is deliberate
    # -- that counter's contract is "verdicts the handler REACHED", and a
    # late completion did reach one. The degraded hold the caller actually
    # received is counted by ``watchdog_timeouts_total``.
    _run_or_degrade(
        req, coordinator, work, degraded_response=_EFFECT_FENCE_DEGRADED_RESPONSE,
    )


# ----------------------------------------------------------------------
# POST /basis/check and POST /basis/commit
# ----------------------------------------------------------------------
#
# A caller that read several files records, for each, the version (and the
# registration) it read. /basis/check answers whether every one is still what
# it read, at one instant; /basis/commit compare-and-swaps one target only
# while they all are. The service's check_basis and commit_if_basis do the
# work under one hold of its session lock and the registry lock; these routes
# add the strict schema, the request door (each member is found by lookup
# only, under the name every path-taking route computes), and an answer for
# every state the coordinator cannot confirm in time. Python coordinator only:
# the Node backend answers 404.

_BASIS_CHECK_ROUTE: tuple[str, str] = ("POST", "/basis/check")
_BASIS_COMMIT_ROUTE: tuple[str, str] = ("POST", "/basis/commit")

_BASIS_CHECK_FIELDS: frozenset[str] = frozenset({"session_id", "agent_id", "basis"})
_BASIS_COMMIT_FIELDS: frozenset[str] = _BASIS_CHECK_FIELDS | {"target", "content_hash", EPOCH_TOKEN_FIELD}
_BASIS_MEMBER_FIELDS: frozenset[str] = frozenset(
    {"path", "version", "registration", "name_kind", "content_hash"})
"""The strict schema of the two routes and of a member (the target is
described like one). A member's ``content_hash`` is the hash of the bytes it
read; the commit's top-level ``content_hash`` is the hash of those it writes.
Any other field is a 400, ``agentId`` and ``subagent_id`` included: the hook
routes' fallback spelling of the subagent id is not read here, so a request
has one reading."""

_BASIS_LOCK_RESERVE_SEC = 0.5
"""How long before the handler watchdog's deadline the basis routes stop
waiting for the service and registry locks. A lock won by then leaves the
evaluation (milliseconds, even at the member cap) time to answer before the
deadline, so contention gets the route's own definite answer that nothing ran
rather than the watchdog's."""


def _unconfirmed_check(held_by: str) -> dict:
    """The check's hold when it compared nothing: nothing is known to have
    moved, so the same request may succeed later (``retry``)."""
    answer = BasisCheckAnswer(
        answer=ANSWER_HOLD, reason=HOLD_VERSION_UNCONFIRMED, recovery=RECOVERY_RETRY,
    )
    return {**answer.to_wire(), "degraded": True, "held_by": held_by}


def _unknown_commit(held_by: str) -> dict:
    """The commit's hold when it may have landed. It carries no recovery
    class: retrying is wrong if it landed, and re-deriving is wrong if it did
    not, so the caller re-reads the target first."""
    return BasisCommitAnswer(
        answer=ANSWER_HOLD, reason=COMMIT_UNCONFIRMED_REASON, degraded=True, held_by=held_by,
    ).to_wire()


_BASIS_CHECK_DEGRADED_RESPONSE: dict = _unconfirmed_check("watchdog_timeout")
"""``/basis/check`` answered by the watchdog, or by its own work when the locks
were not won in time: one body for both, since neither compared anything. A
proceed shape here would be a claim about state nothing looked at."""

_BASIS_CHECK_INTERNAL_HOLD_RESPONSE: dict = _unconfirmed_check("handler_error")
"""``/basis/check`` when its work or its caller-principal gate raised."""

_BASIS_COMMIT_DEGRADED_RESPONSE: dict = _unknown_commit("watchdog_timeout")
"""``/basis/commit`` answered by the watchdog: its work may have won the
registry guard and may still land, so it never says nothing landed."""

_BASIS_COMMIT_INTERNAL_HOLD_RESPONSE: dict = _unknown_commit("handler_error")
"""``/basis/commit`` when its work or its gate raised, possibly after a win."""

_BASIS_COMMIT_NOTHING_RAN_RESPONSE: dict = BasisCommitAnswer(
    answer=ANSWER_HOLD, reason=HOLD_VERSION_UNCONFIRMED, recovery=RECOVERY_RETRY,
).to_wire()
"""``/basis/commit`` when its own work could not take the locks by its
deadline: nothing was read or written, so the same request may succeed later."""


@dataclass(frozen=True)
class _BasisRequest:
    """A validated basis request, as the service takes it: the members, a
    commit's target, content hash and coordinator epoch, and every request name
    the resolver looks up, computed before the hold."""

    subagent_id: str | None
    members: tuple[BasisMember, ...]
    names: Mapping[str, RequestName]
    target: BasisMember | None = None
    content_hash: str | None = None
    epoch_claim: EpochClaim | None = None


_ReadMember = tuple[BasisMember, RequestName]


def _unknown_fields(body: dict, allowed: frozenset[str]) -> str | None:
    """The 400 text naming every field of ``body`` outside ``allowed``."""
    extra = sorted(set(body) - allowed)
    return f"unknown field {', '.join(map(repr, extra))}" if extra else None


def _read_basis_member(raw: object, coordinator: CoordinatorHTTPServer, what: str) -> _ReadMember | str:
    """One member (or the target) and its request name, or the 400 text
    prefixed with ``what``. The path and ``name_kind`` pass the gate every
    path-taking route runs before any lookup; the version, registration and
    content hash are held to the rules :class:`BasisMember` enforces in
    process (``null`` names none)."""
    if not isinstance(raw, dict):
        return f"{what} must be an object of path, version, registration, name_kind and content_hash"
    unknown = _unknown_fields(raw, _BASIS_MEMBER_FIELDS)
    if unknown is not None:
        return f"{what}: {unknown}"
    name = _read_request_name(raw, coordinator)
    if isinstance(name, str):
        return f"{what}: {name}"
    try:
        member = BasisMember(
            name.requested, raw.get("version"), raw.get("registration"), name.kind,
            content_hash=raw.get("content_hash"),
        )
    except ValueError as exc:
        return f"{what}: {exc}"
    return member, name


def _names_one_row(one: _ReadMember, other: _ReadMember) -> bool:
    """Whether two described members reach one row as far as the request
    shows: the same path, two spellings the door keys alike, or the same
    registration. One row may carry only one comparand."""
    (member, name), (other_member, other_name) = one, other
    return (
        member.path == other_member.path
        or (name.kind, name.key) == (other_name.kind, other_name.key)
        or (member.registration is not None and member.registration == other_member.registration)
    )


def _read_basis_members(raw: object, coordinator: CoordinatorHTTPServer) -> list[_ReadMember] | str:
    """The basis, or the 400 text: a non-empty list of at most
    :data:`BASIS_MAX_MEMBERS` well-formed members, no two reaching one row."""
    if not isinstance(raw, list) or not raw:
        return "basis must be a non-empty list of members"
    if len(raw) > BASIS_MAX_MEMBERS:
        return f"basis names at most {BASIS_MAX_MEMBERS} members, got {len(raw)}"
    read: list[_ReadMember] = []
    for index, item in enumerate(raw):
        member = _read_basis_member(item, coordinator, f"basis[{index}]")
        if isinstance(member, str):
            return member
        if any(_names_one_row(member, earlier) for earlier in read):
            return f"basis[{index}]: basis names one path, file or registration twice"
        read.append(member)
    return read


def _read_basis_target(
    raw: object, read: list[_ReadMember], coordinator: CoordinatorHTTPServer
) -> _ReadMember | str:
    """The commit's target, or the 400 text. A target that names a member
    must be that member: the same file, version, registration and content
    hash, so one row never carries two comparands. An agreeing target is answered as the
    member itself, whatever spelling it used, so the service sees the very
    member it compares."""
    target = _read_basis_member(raw, coordinator, "target")
    if isinstance(target, str):
        return target
    named = [member for member in read if _names_one_row(target, member)]
    if not named:
        return target
    (member, name), (described, described_name) = named[0], target
    if len(named) > 1 or (
        name.kind, name.key, member.version, member.registration, member.content_hash
    ) != (
        described_name.kind, described_name.key, described.version, described.registration,
        described.content_hash,
    ):
        return "target names a basis member but disagrees with its path, version, registration or content hash"
    return named[0]


def _commit_hash_error(content_hash: object) -> str | None:
    """The 400 text for a commit's ``content_hash``, or ``None``: required,
    named when missing, and 64 lowercase hex like a member's, so every hash
    a commit records is one a member can name."""
    if content_hash is None:
        return "missing content_hash"
    if isinstance(content_hash, str) and SHA256_HEX_RE.match(content_hash):
        return None
    return "content_hash must be 64 lowercase hex characters (sha-256)"


def _read_basis_request(
    body: dict, coordinator: CoordinatorHTTPServer, *, commit: bool
) -> _BasisRequest | str:
    """A request whose session id is already valid, checked against the
    strict schema, or the 400 text: the fields, the basis, a commit's target
    and content hash, then the subagent id, which is refused when malformed
    rather than read as the parent, as the effect fence refuses it."""
    error = _unknown_fields(body, _BASIS_COMMIT_FIELDS if commit else _BASIS_CHECK_FIELDS)
    if error is not None:
        return error
    read = _read_basis_members(body.get("basis"), coordinator)
    if isinstance(read, str):
        return read
    target = _read_basis_target(body.get("target"), read, coordinator) if commit else None
    if isinstance(target, str):
        return target
    content_hash = body.get("content_hash")
    if commit:
        error = _commit_hash_error(content_hash)
        if error is not None:
            return error
    epoch_claim = read_epoch_claim(body, required=coordinator.requires_epoch_token) if commit else None
    if isinstance(epoch_claim, str):
        return epoch_claim
    if has_malformed_subagent_id(body):
        return _MALFORMED_SUBAGENT_ERROR
    described = [*read, *([target] if target is not None else [])]
    return _BasisRequest(
        subagent_id=read_subagent_id(body),
        members=tuple(member for member, _ in read),
        names={member.path: name for member, name in described},
        target=None if target is None else target[0],
        content_hash=content_hash if commit else None,
        epoch_claim=epoch_claim,
    )


def _basis_resolver(coordinator: CoordinatorHTTPServer, names: Mapping[str, RequestName]) -> BasisResolve:
    """The service's resolver over the request door, run inside its hold:
    the row a member's name reaches, by lookup only (never registering one,
    so an unknown member holds and no row is minted), and whether the path is
    tracked."""

    def resolve(member: BasisMember) -> tuple[UUID | None, bool]:
        name = names[member.path]
        return find_requested(coordinator, name), is_tracked_request(coordinator, name)

    return resolve


def _basis_lock_deadline(req: _RequestProtocol) -> float:
    """When a basis route stops waiting for the locks:
    :data:`_BASIS_LOCK_RESERVE_SEC` before the request's watchdog deadline,
    started now unless the caller-principal gate already started it."""
    return _start_watchdog_deadline(req) - _BASIS_LOCK_RESERVE_SEC


def _basis_lock_timed_out(
    coordinator: CoordinatorHTTPServer, effects: _AnswerEffects, answer: dict
) -> dict:
    """``answer`` for work that could not take the locks by its deadline,
    counted as a watchdog timeout when it is the answer sent. A body the
    watchdog already answered records nothing (``defer`` raises), so one
    request is never counted twice."""

    def record() -> None:
        coordinator.increment_watchdog_timeout()
        logger.warning("a basis request could not take the coordinator's locks in time; holding")

    effects.defer(record)
    return dict(answer)


def _handle_basis_check(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /basis/check — is every recorded input still what was read?

    Request::

        {"session_id": "<uuid>", "agent_id": "<subagent id>",   # agent_id optional
         "basis": [{"path": "<relative path>", "version": <int >= 1>,
                    "registration": "<uuid>", "name_kind": "file"|"key",
                    "content_hash": "<64 lowercase hex>"}, ...]}

    ``registration``, ``name_kind`` and ``content_hash`` are optional. A
    member naming the hash of the bytes it read is also compared on the hash
    its row records; a member without a registration is not compared on one.
    Answers, HTTP 200::

        {"answer": "proceed", "checked": {path: {"expected", "current"}}}
        {"answer": "hold", "moved": [{"path", "expected", "current", "reason"}],
         "recovery": "rederive"}

    and, when nothing could be compared in time or the work raised, the hold
    with ``reason: version_unconfirmed``, ``recovery: retry``, ``degraded`` and
    ``held_by``. A malformed request is a 400, never a hold.

    Accept-class: the answer does not depend on who asks, and the check
    registers, grants, drains and records nothing. Its work threads no abort
    into the service: having written nothing, a late one is a late completion,
    never the alarm about grants a late write may have left. Stays out of
    ``_MIGRATION_REJECTED_ROUTES``: it initiates no write."""
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    request = _read_basis_request(body, coordinator, commit=False)
    if isinstance(request, str):
        req._json(400, {"error": request})
        return
    if _admit_caller(req, coordinator, _presented_caller(req, session_id, request.subagent_id)) is None:
        return
    resolve = _basis_resolver(coordinator, request.names)
    deadline = _basis_lock_deadline(req)
    effects = _AnswerEffects()

    def work() -> dict:
        try:
            answer = coordinator.service.check_basis(
                request.members, resolve=resolve, deadline=deadline)
        except RegistryLockTimeout:
            return _basis_lock_timed_out(coordinator, effects, _BASIS_CHECK_DEGRADED_RESPONSE)
        return answer.to_wire()

    _run_or_degrade(
        req, coordinator, work, degraded_response=_BASIS_CHECK_DEGRADED_RESPONSE, effects=effects,
    )


def _refuses_an_exclusive_holder(exc: CoherenceError) -> bool:
    """Whether ``exc`` is the compare-and-swap's refusal of a caller that
    already holds the target EXCLUSIVE or MODIFIED. The service raises that
    precondition as a plain ``CoherenceError`` whose message carries the
    reason token, so the token identifies it; any other ``CoherenceError`` is
    no target refusal."""
    return f"reason={OCC_IS_SHARED_OR_INVALID_ONLY_REASON}" in str(exc)


def _target_precondition_hold(
    coordinator: CoordinatorHTTPServer, request: _BasisRequest, exc: CoherenceError
) -> dict:
    """The hold for a target whose compare-and-swap precondition refused the
    caller: the basis held and nothing was written, so ``moved`` is empty and
    the target block carries the stable token, with the target's current
    version read afterwards and, for a fenced giver, the successor and the
    version at transfer."""
    target = request.target
    assert target is not None  # a commit request always carries one
    artifact_id = find_requested(coordinator, request.names[target.path])
    current = None if artifact_id is None else coordinator.registry.get_artifact(artifact_id)
    version = None if current is None else current.version
    if isinstance(exc, GiverFenced):
        refusal = TargetRefusal(
            target.path, GIVER_FENCED_REASON, version,
            successor=str(exc.successor), version_at_transfer=exc.version_at_transfer,
        )
    elif isinstance(exc, OccCallerTransientError):
        refusal = TargetRefusal(target.path, OCC_CALLER_TRANSIENT_REASON, version)
    elif isinstance(exc, _EPOCH_REFUSALS):
        named, store = (exc.named_epoch, exc.store_epoch) if isinstance(exc, EpochRefused) else (None, None)
        refusal = TargetRefusal(target.path, exc.reason, version, named_epoch=named, store_epoch=store)
    else:
        refusal = TargetRefusal(target.path, OCC_IS_SHARED_OR_INVALID_ONLY_REASON, version)
    return BasisCommitAnswer(answer=ANSWER_HOLD, target=refusal).to_wire()


def _handle_basis_commit(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /basis/commit — compare-and-swap the target only while every
    recorded input is still what was read.

    Request: ``/basis/check``'s, plus ``"target"`` (described like a member;
    its ``version`` is the expected target version) and ``"content_hash"``
    (64 lowercase hex, the hash of the bytes written), and optionally one
    ``"epoch_token"`` for the whole commit. A target that names a member
    must be that member, its content hash included; any other target is
    compared on the hash it names. Answers, HTTP 200:

    - won: ``{"answer": "proceed", "committed": {"path", "version"}}``, plus
      the ``handoff`` key the compare-and-swap route attaches;
    - a member or the target moved: the check's hold, nothing written;
    - the basis held and the target's compare-and-swap was refused: ``hold``
      with an empty ``moved`` and ``target: {path, reason, current_version}``
      (plus the generation pair, or a fenced giver's ``successor`` and
      ``version_at_transfer``), no recovery class;
    - the locks not won in time: ``hold``, ``version_unconfirmed``, ``retry``;
    - answered by the watchdog, or the work raised: ``hold`` with
      ``reason: commit_unconfirmed``, ``degraded`` and ``held_by``, never a
      claim that nothing landed.

    Require-class, like ``/hooks/post-edit-cas``: the commit is attributed to
    the agent the caller-principal gate admits, and it has no untracked fast
    path (an untracked target holds). Refused while the coordinator drains before it stops."""
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    request = _read_basis_request(body, coordinator, commit=True)
    if isinstance(request, str):
        req._json(400, {"error": request})
        return
    agent_id = _admit_caller(req, coordinator, _presented_caller(req, session_id, request.subagent_id))
    if agent_id is None:
        return
    # The display name for /status; the attributed id is agent_id above.
    coordinator.register_session(session_id, request.subagent_id)
    # The session-level identity the giver fence keys on, as the
    # compare-and-swap route threads it.
    caller = caller_principal_identity(session_id)
    target = request.target
    assert target is not None  # a commit request always carries one
    resolve = _basis_resolver(coordinator, request.names)
    deadline = _basis_lock_deadline(req)
    now = monotonic_seconds()
    effects = _AnswerEffects()

    def work() -> dict:
        # #670: the client writes the target's bytes after the win, so the win
        # marks the target, as the compare-and-swap route's does.
        landing_claim = _landing_claim(coordinator, request.names[target.path], caller)
        try:
            result = coordinator.service.commit_if_basis(
                request.members, target, target.version,
                agent_id=agent_id, caller=caller, content_hash=request.content_hash,
                issued_at_tick=now, resolve=resolve, abort=effects.abort, deadline=deadline,
                landing_claim=landing_claim, epoch_claim=request.epoch_claim,
            )
        except RegistryLockTimeout:
            return _basis_lock_timed_out(coordinator, effects, _BASIS_COMMIT_NOTHING_RAN_RESPONSE)
        except (GiverFenced, OccCallerTransientError, *_EPOCH_REFUSALS) as exc:
            return _target_precondition_hold(coordinator, request, exc)
        except CoherenceError as exc:
            if not _refuses_an_exclusive_holder(exc):
                raise
            return _target_precondition_hold(coordinator, request, exc)
        answer = result.answer.to_wire()
        if not _commit_won(answer):
            return answer
        return _attach_handoff_key(
            coordinator, answer, path=target.path, caller=caller, won_at=target.version)

    # The watchdog's abort is the service's: work that reaches the registry
    # guard after the watchdog answered aborts there, and work that won it
    # first is reported as a late completion that may have landed.
    _run_or_degrade(
        req, coordinator, work, degraded_response=_BASIS_COMMIT_DEGRADED_RESPONSE, effects=effects,
    )


# ----------------------------------------------------------------------
# POST /hooks/effect-begin, /hooks/effect-settle and /hooks/effect-record
# ----------------------------------------------------------------------
#
# The effect-outcome record over HTTP. A caller begins a key before an
# irreversible effect runs, settles it with the outcome it reconciled after,
# and reads it back. The service and the registry decide every answer; these
# routes add the strict schema, the request door for the basis paths, a
# principal posture that requires a presented principal, and an answer for
# every state the coordinator cannot confirm in time. A begin or settle that
# may have landed never answers ``ok: true``. Python coordinator only: the
# Node backend answers 404.

_EFFECT_BEGIN_ROUTE: tuple[str, str] = ("POST", "/hooks/effect-begin")
_EFFECT_SETTLE_ROUTE: tuple[str, str] = ("POST", "/hooks/effect-settle")
_EFFECT_RECORD_ROUTE: tuple[str, str] = ("POST", "/hooks/effect-record")
_EFFECT_ROUTES: frozenset[tuple[str, str]] = frozenset(
    {_EFFECT_BEGIN_ROUTE, _EFFECT_SETTLE_ROUTE, _EFFECT_RECORD_ROUTE}
)

_EFFECT_RECORD_FIELDS: frozenset[str] = frozenset({"session_id", "agent_id", "key"})
_EFFECT_BEGIN_FIELDS: frozenset[str] = _EFFECT_RECORD_FIELDS | {"payload_digest", "basis"}
_EFFECT_SETTLE_FIELDS: frozenset[str] = _EFFECT_RECORD_FIELDS | {"settled_as", "evidence_digest"}
_EFFECT_MEMBER_FIELDS: frozenset[str] = frozenset(
    {"path", "version", "owner_generation", "registration", "name_kind"}
)
"""The strict schema of the three routes and of a basis member. Any other field
is a 400 naming it, ``agentId``, ``subagent_id`` and a member's
``content_hash`` included."""

EFFECT_BEGIN_MAX_BODY_BYTES = 1024 * 1024
"""The body cap of ``/hooks/effect-begin``; every other route keeps
:data:`MAX_REQUEST_BODY_BYTES`. The largest basis the service admits is 64
members whose paths are each at :data:`MAX_PATH_LEN` characters, and a
character JSON escapes as a surrogate pair takes 12 bytes: about 786 KB, plus
a key of at most 255 bytes and the envelope. A smaller cap would refuse with
413 a begin the service admits in process."""

_REQUEST_BODY_CAPS: dict[tuple[str, str], int] = {_EFFECT_BEGIN_ROUTE: EFFECT_BEGIN_MAX_BODY_BYTES}
"""The routes whose body cap is not :data:`MAX_REQUEST_BODY_BYTES`."""

_EFFECT_MEMBER_RULE = (
    "must be an object of path, version and, optionally, owner_generation, "
    "registration and name_kind: a path, a version of at least 1, a "
    "generation of at least 0 or null, a registration UUID or null, and "
    "file or key"
)

_EFFECT_WIRE_INPUTS: dict[str, str] = {"basis_members": "basis"}
"""The request field an input the service names is sent as, where the two
differ."""


def _effect_unconfirmed(held_by: str) -> dict:
    """A begin's or settle's answer when it may have landed: never ``ok:
    true``, which a client reads as admitted, and no reason a client reads
    as nothing written."""
    return {"ok": False, "degraded": True, "reason": COMMIT_UNCONFIRMED_REASON, "held_by": held_by}


_EFFECT_WRITE_DEGRADED_RESPONSE: dict = _effect_unconfirmed("watchdog_timeout")
"""``/hooks/effect-begin`` and ``/hooks/effect-settle`` answered by the
watchdog: the work may have won the registry lock and may still land."""

_EFFECT_WRITE_INTERNAL_RESPONSE: dict = _effect_unconfirmed("handler_error")
"""The same two routes when their work or their gate raised, possibly after
the write landed (a Postgres store's ``CasRetryable`` or ``CasIndeterminate``
included)."""

_EFFECT_RECORD_DEGRADED_RESPONSE: dict = {"ok": False, "degraded": True}
"""``/hooks/effect-record`` cut short or raising: no record and no reason, so
a client reads it as no answer, never as a key never begun."""

_EFFECT_UNSUPPORTED_ANSWER: dict = {"ok": False, "reason": EFFECT_RECORD_UNSUPPORTED_REASON}
"""Any effect route on a registry that keeps no effect records: nothing
reached it."""


@dataclass(frozen=True)
class _EffectCaller:
    """What every effect request carries: who acts, and the key."""

    session_id: str
    subagent_id: str | None
    key: str


@dataclass(frozen=True)
class _EffectBeginRequest:
    caller: _EffectCaller
    payload_digest: str
    basis: tuple[tuple[EffectBasisMember, RequestName], ...]


@dataclass(frozen=True)
class _EffectSettleRequest:
    caller: _EffectCaller
    settled_as: str
    evidence_digest: str


@dataclass(frozen=True)
class _EffectRecordRequest:
    caller: _EffectCaller


_EffectRequest = _EffectBeginRequest | _EffectSettleRequest | _EffectRecordRequest


@dataclass(frozen=True)
class _EffectCall:
    """The caller's session-level identity, which the service records as the
    owner or settler, and the watchdog's abort."""

    identity: UUID
    abort: WatchdogAbort


@dataclass(frozen=True)
class _EffectRoute:
    """One effect route: how it reads a request, what its work does, and what
    the watchdog answers in its place."""

    read: Callable[[dict, CoordinatorHTTPServer], _EffectRequest]
    act: Callable[[CoordinatorHTTPServer, Any, _EffectCall], dict]
    degraded: dict


def _effect_input_body(exc: EffectInputInvalid) -> dict:
    """The 400 for a refused effect input: its fixed text, the reason and the
    field, never the value."""
    field = _EFFECT_WIRE_INPUTS.get(exc.input_name, exc.input_name)
    return {"error": str(exc), "reason": exc.reason, "input": field}


def _present(body: dict, name: str) -> object:
    """``body[name]``, or the refusal naming it as missing."""
    if name not in body:
        raise EffectInputInvalid(name, f"missing {name}")
    return body[name]


def _read_effect_caller(body: dict, fields: frozenset[str]) -> _EffectCaller:
    """The session, the key and the subagent id, checked in that order after
    the schema; raises :class:`EffectInputInvalid` naming the first refused
    field. A malformed subagent id is refused, never read as the parent."""
    refused = validate_session_id(body.get("session_id"))
    if refused:
        raise EffectInputInvalid("session_id", refused[1])
    unknown = sorted(set(body) - fields)
    if unknown:
        raise EffectInputInvalid(unknown[0], f"unknown field: this route reads only {', '.join(sorted(fields))}")
    key = check_effect_key(_present(body, "key"))
    if has_malformed_subagent_id(body):
        raise EffectInputInvalid("agent_id", _MALFORMED_SUBAGENT_ERROR)
    return _EffectCaller(body["session_id"], read_subagent_id(body), key)


def _effect_member(raw: dict, name: RequestName) -> EffectBasisMember | None:
    """The member ``raw`` describes under ``name``, or ``None`` when one of
    its values is out of bounds. The constructor's own message repeats the
    value, so it is dropped here."""
    try:
        return EffectBasisMember(
            name.requested, raw["version"],
            owner_generation=raw.get("owner_generation"),
            registration=raw.get("registration"), name_kind=name.kind,
        )
    except (TypeError, ValueError):
        return None


def _read_effect_member(
    raw: object, coordinator: CoordinatorHTTPServer, index: int
) -> tuple[EffectBasisMember, RequestName]:
    """One basis member and its request name, through the door every
    path-taking route uses; a lookup only, made later. A member the
    coordinator does not track is refused: the begin's stale check treats
    every member as tracked, so a refusal for it would never clear."""
    refused = EffectInputInvalid("basis", f"basis[{index}] {_EFFECT_MEMBER_RULE}")
    if not isinstance(raw, dict) or not set(raw) <= _EFFECT_MEMBER_FIELDS or "version" not in raw:
        raise refused
    if raw.get("name_kind", "file") not in ("file", "key"):
        raise refused
    name = _read_request_name(raw, coordinator)
    if isinstance(name, str):
        raise EffectInputInvalid("basis", f"basis[{index}].path: {name}")
    member = _effect_member(raw, name)
    if member is None:
        raise refused
    if not is_tracked_request(coordinator, name):
        raise EffectInputInvalid("basis", f"basis[{index}] names a path this coordinator does not track")
    return member, name


def _read_effect_basis(
    raw: object, coordinator: CoordinatorHTTPServer
) -> tuple[tuple[EffectBasisMember, RequestName], ...]:
    """The basis: 1 to :data:`BASIS_MAX_MEMBERS` members, no two reaching one
    row as far as the request shows."""
    if not isinstance(raw, list) or not 1 <= len(raw) <= BASIS_MAX_MEMBERS:
        raise EffectInputInvalid("basis", f"basis must be a list of 1 to {BASIS_MAX_MEMBERS} members")
    read: list[tuple[EffectBasisMember, RequestName]] = []
    for index, item in enumerate(raw):
        entry = _read_effect_member(item, coordinator, index)
        if any(_names_one_row(entry, earlier) for earlier in read):
            raise EffectInputInvalid(
                "basis", f"basis[{index}] names a path, file or registration an earlier member names"
            )
        read.append(entry)
    return tuple(read)


def _read_effect_begin(body: dict, coordinator: CoordinatorHTTPServer) -> _EffectBeginRequest:
    caller = _read_effect_caller(body, _EFFECT_BEGIN_FIELDS)
    payload_digest = check_payload_digest(_present(body, "payload_digest"))
    basis = _read_effect_basis(_present(body, "basis"), coordinator)
    return _EffectBeginRequest(caller, payload_digest, basis)


def _read_effect_settle(body: dict, coordinator: CoordinatorHTTPServer) -> _EffectSettleRequest:
    caller = _read_effect_caller(body, _EFFECT_SETTLE_FIELDS)
    settled_as = check_settled_as(_present(body, "settled_as"))
    evidence_digest = check_evidence_digest(_present(body, "evidence_digest"))
    return _EffectSettleRequest(caller, settled_as, evidence_digest)


def _read_effect_record(body: dict, coordinator: CoordinatorHTTPServer) -> _EffectRecordRequest:
    return _EffectRecordRequest(_read_effect_caller(body, _EFFECT_RECORD_FIELDS))


def _stored_member(
    coordinator: CoordinatorHTTPServer, session: UUID, member: EffectBasisMember, name: RequestName
) -> tuple[EffectBasisMember, UUID | None]:
    """``member`` under the name of the row its request name reaches, so the
    store finds the row the caller read whatever spelling it sent. A name
    that reaches no row keeps its tidied form and reads as stale. The
    registration stays as sent, but a member that carries none and names a
    version ``session`` last read with other bytes gets one that names no row:
    the store then finds it stale, after the key's own record."""
    artifact_id = find_requested(coordinator, name)
    artifact = None if artifact_id is None else coordinator.registry.get_artifact(artifact_id)
    registration = member.registration
    if registration is None and artifact_id is not None and coordinator.is_unconfirmed_read(
        session, artifact_id, member.version
    ):
        registration = unconfirmed_registration()
    path = name.name if artifact is None else artifact.name
    return replace(member, path=path, registration=registration), artifact_id


def _begin_answer(outcome: BeginOutcome, sent: Mapping[EffectBasisMember, EffectBasisMember]) -> dict:
    """The begin's wire answer, each stale member as the caller sent it."""
    if isinstance(outcome, EffectBeginRefused) and outcome.stale_members:
        stale = tuple(sent.get(member, member) for member in outcome.stale_members)
        outcome = replace(outcome, stale_members=stale)
    return begin_outcome_to_wire(outcome)


def _act_effect_begin(
    coordinator: CoordinatorHTTPServer, request: _EffectBeginRequest, call: _EffectCall
) -> dict:
    """Resolve the basis, then begin: the lookups run in the watched work, so
    they share the route's deadline and its degraded answer."""
    sent: dict[EffectBasisMember, EffectBasisMember] = {}
    rows: dict[EffectBasisMember, UUID | None] = {}
    for member, name in request.basis:
        stored, artifact_id = _stored_member(coordinator, call.identity, member, name)
        sent[stored], rows[stored] = member, artifact_id
    outcome = coordinator.service.effect_begin(
        request.caller.key, payload_digest=request.payload_digest, basis_members=list(sent),
        caller=call.identity, begun_at=_payloads.now_unix(), abort=call.abort,
    )
    if isinstance(outcome, EffectBeginRefused):
        for stale in outcome.stale_members:
            if (artifact_id := rows.get(stale)) is not None:
                coordinator.note_begin_refused(call.identity, artifact_id, stale)
    return _begin_answer(outcome, sent)


def _act_effect_settle(
    coordinator: CoordinatorHTTPServer, request: _EffectSettleRequest, call: _EffectCall
) -> dict:
    outcome = coordinator.service.effect_settle(
        request.caller.key, caller=call.identity, settled_as=request.settled_as,
        evidence_digest=request.evidence_digest, settled_at=_payloads.now_unix(), abort=call.abort,
    )
    return settle_outcome_to_wire(outcome)


def _act_effect_record(
    coordinator: CoordinatorHTTPServer, request: _EffectRecordRequest, call: _EffectCall
) -> dict:
    return record_answer_to_wire(coordinator.service.get_effect_record(request.caller.key, abort=call.abort))


_EFFECT_BEGIN = _EffectRoute(_read_effect_begin, _act_effect_begin, _EFFECT_WRITE_DEGRADED_RESPONSE)
_EFFECT_SETTLE = _EffectRoute(_read_effect_settle, _act_effect_settle, _EFFECT_WRITE_DEGRADED_RESPONSE)
_EFFECT_RECORD = _EffectRoute(_read_effect_record, _act_effect_record, _EFFECT_RECORD_DEGRADED_RESPONSE)


def _serve_effect(req: _RequestProtocol, coordinator: CoordinatorHTTPServer, route: _EffectRoute) -> None:
    """Read and check the request, admit its caller, then run the route's work
    under the watchdog with its abort. A refused input answers 400 before the
    caller is admitted; the gate refuses an absent principal from the request
    alone; nothing reads the registry before both."""
    body = req._read_json()
    if body is None:
        return
    try:
        request = route.read(body, coordinator)
    except EffectInputInvalid as exc:
        req._json(400, _effect_input_body(exc))
        return
    caller = request.caller
    if _admit_caller(req, coordinator, _presented_caller(req, caller.session_id, caller.subagent_id)) is None:
        return
    call = _EffectCall(caller_principal_identity(caller.session_id), WatchdogAbort())

    def work() -> dict:
        try:
            return route.act(coordinator, request, call)
        except EffectRecordUnsupported:
            return dict(_EFFECT_UNSUPPORTED_ANSWER)

    _run_or_degrade(req, coordinator, work, degraded_response=route.degraded, abort=call.abort)


def _handle_effect_begin(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /hooks/effect-begin — record an effect's key before it runs.

    Request::

        {"session_id": "<uuid>", "agent_id": "<subagent id>",   # agent_id optional
         "key": "<1-255 UTF-8 bytes>", "payload_digest": "<64 hex>",
         "basis": [{"path": "<tracked path>", "version": <int >= 1>,
                    "owner_generation": <int >= 0 | null>,
                    "registration": "<uuid>" | null, "name_kind": "file"|"key"}, ...]}

    Answers, HTTP 200: ``{"ok": true, "record", "durable"}`` for an admitted
    begin, and ``{"ok": false, "reason", "record", "stale_members"}`` for a
    refused one, each stale member as the caller sent it. The owner is the
    caller's session-level identity: a subagent id is checked, never folded
    in. A refused input is HTTP 400 ``{"error", "reason":
    "effect_input_invalid", "input"}``. An answer that may have landed is
    ``{"ok": false, "degraded": true, "reason": "commit_unconfirmed",
    "held_by"}``. Registers no session. Refused while the coordinator drains before it stops."""
    _serve_effect(req, coordinator, _EFFECT_BEGIN)


def _handle_effect_settle(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /hooks/effect-settle — record the outcome reconciled for a key.

    Request: ``{session_id, agent_id?, key, settled_as, evidence_digest}``,
    ``settled_as`` being ``confirmed`` or ``rejected``. Answers, HTTP 200:
    ``{"ok": true, "record"}`` or ``{"ok": false, "reason", "record"}``.
    While a reconciler is named only it settles; while none is, only the
    identity that began the key. 400 and the degraded answer as for
    :func:`_handle_effect_begin`. Refused while the coordinator drains before it stops."""
    _serve_effect(req, coordinator, _EFFECT_SETTLE)


def _handle_effect_record(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /hooks/effect-record — read a key's record.

    Request: ``{session_id, agent_id?, key}``. Answers, HTTP 200: ``{"ok":
    true, "record"}``, or ``{"ok": false, "reason": "effect_not_found",
    "record": null}`` for a key never begun; cut short, ``{"ok": false,
    "degraded": true}``. Writes nothing and serves while the coordinator drains before it stops."""
    _serve_effect(req, coordinator, _EFFECT_RECORD)


def _handle_pre_edit(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /hooks/pre-edit — acquire EXCLUSIVE (KTD-1) + KTD-9 collision surfacing."""
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    name = _read_request_name(body, coordinator)
    if isinstance(name, str):
        req._json(400, {"error": name})
        return
    path = name.requested
    # Read once, so the timeout answer, at the gate or in the work body, and
    # the write's holder check all follow the same opt-in.
    opted_in = _opted_in_acquire_or_fail(body)
    # #670: read once too. A request that does not send it passes no probe
    # to the write, which then skips the check, so its answers are today's.
    guards_landing = _guards_commit_landing(body)
    want_epoch = wants_epoch(body)
    degraded_answer = _pre_edit_degraded_answer(opted_in)
    req._degraded_response = degraded_answer
    # An opted-in request with a present but malformed subagent id is
    # refused, not read as the parent: the holder check admits the caller's
    # own identity, so a subagent read as its parent would pass as that
    # parent's repeat and edit over its hold. Checked ahead of the principal
    # refusal and the untracked exit, as the effect fence checks it, so both
    # coordinators answer one body for this fault whatever else the request
    # carries. A request that did not opt in keeps reading it as the parent.
    if opted_in and has_malformed_subagent_id(body):
        req._json(400, {"error": _MALFORMED_SUBAGENT_ERROR})
        return
    presented = _presented_caller(req, session_id, read_subagent_id(body))
    if opted_in and presented.principal is None:
        # The holder check admits the caller's own identity, so an opted-in
        # request must prove the one it names, claimed session or not. Decided
        # from the request alone, ahead of the gate: no binding read to wait
        # on, and ahead of the untracked exit too. The existing reason, so a
        # claimed session gets the bytes it always got and keeps its typed
        # re-claim recovery.
        _refuse_caller(req, coordinator, CALLER_PRINCIPAL_ABSENT_REASON)
        return
    if _admit_caller(req, coordinator, presented) is None:
        return
    # SB-10 U4 (KTD6): advisory peek hoisted above the untracked exit —
    # see the pre-read twin for the no-flag byte/behavior guarantee.
    if not is_tracked_request(coordinator, name):
        _fast_path_json(req, coordinator, session_id, body, {"ok": True})
        return

    agent_id = coordinator.register_session(session_id, read_subagent_id(body))
    caller = caller_principal_identity(session_id)
    now = monotonic_seconds()
    # #185: the version this agent last observed on the path, read BEFORE
    # the acquire (which records the current version as observed), so the
    # successor's admit can warn when it never read the version it was handed.
    observed_before_acquire: int | None = None
    # #278: the recorded version whose content the file on disk no longer
    # holds, when no commit explains it -- set by an admitted acquire, read by
    # the wrapper that attaches the notice.
    out_of_band_version: int | None = None
    # #670: whether the acquire passed a commit-landing mark only the bound
    # had lifted -- set by an admitted acquire, counted by the wrapper once
    # the answer's last registry read is done.
    commit_landing_expired_admit = False
    # The coordinator epoch the acquire began under, for a request that asked.
    acquired_under: str | None = None

    def work() -> dict:
        nonlocal observed_before_acquire, out_of_band_version, commit_landing_expired_admit, acquired_under
        coordinator.service.record_heartbeat(agent_id=agent_id, now_tick=now)
        # Before the acquire: a number read after it could be newer than the
        # grant. A store that cannot give one fails the request here, with no
        # row and no grant left behind.
        if want_epoch:
            acquired_under = current_epoch(coordinator.registry)
        # Seed the artifact row if this is the first Edit on a fresh path.
        artifact_id = find_requested(coordinator, name)
        if artifact_id is None:
            artifact_id = resolve_requested(coordinator, name, "")

        # #185: the giver of a live handoff is denied AHEAD of the
        # strict-mode stale branch, and in warn mode too. The transfer left
        # the giver's claim INVALID, so on a strict path the stale branch
        # would otherwise answer first -- and in warn mode nothing would deny,
        # letting the giver re-take the path one turn later. The service's
        # one liveness member picks the envelope; this handler owns only the
        # ordering.
        handed = coordinator.service.live_handoff_given_by(artifact_id, caller)
        if handed is not None:
            return _giver_deny_response(
                coordinator, handed, session_id=session_id, path=path, caller=caller,
                source=_PRE_EDIT_GIVER_DENY_SOURCE, effects=effects,
            )
        observed_before_acquire = coordinator.registry.last_observed_version_for(
            artifact_id, agent_id
        )

        # v0.2 KTD-O / KTD-P: strict-mode stale-edit deny branch. If the
        # artifact is opted into strict mode AND the editor's prior state
        # is INVALID (preempted by a peer commit), deny before acquiring
        # EXCLUSIVE. The editor must re-read first to take a fresh
        # SHARED grant.
        #
        # Semantic guard (matches pre-read): strict-deny fires only on
        # editor_state == INVALID. A first-time editor (state is None on
        # an existing artifact) falls through to the normal acquire flow
        # — they have not acted on stale state, they're establishing a
        # new write claim. The strict-mode intent is "must re-read after
        # preemption," not "must read before any write."
        #
        # This is the Edit/Write surface of KTD-Q (the hooks.json matcher
        # routes both tools through /hooks/pre-edit).
        strict = is_strict_request(coordinator, name)
        if strict:
            artifact = coordinator.registry.get_artifact(artifact_id)
            editor_state = coordinator.registry.get_agent_state(artifact_id, agent_id)
            # Reverted to INVALID-only 2026-05-24 per the launch-gate
            # finding. Pre-edit has no caller content_hash so it cannot
            # apply the hash_differs disambiguation that pre-read uses
            # (see pre-read gate above). Treating None as stale here
            # would deny first-time editors on any tracked-strict
            # artifact even when their working content is current.
            # The original Unit 2 design — INVALID-only — is the right
            # gate for the Edit/Write surface: pre-edit strict-deny
            # fires after a session has been explicitly preempted.
            #
            # A preempted session can also hold SHARED without having read
            # the current version: a strict Bash / Grep deny re-arms SHARED
            # so the retry it invites goes through, and records no
            # observation because the command never ran (see
            # ``_apply_bash_grep_regrants``). Admitting that grant lets a
            # whole-file write from the copy read before the peer's commit
            # overwrite the commit (#275), so it is stale too until a retried
            # Bash command or a Read records the current version (a retried
            # Grep records none: it never showed the file). A SHARED holder
            # with no observation at all has acted on no version and is
            # admitted like a first-time editor.
            observed = (
                coordinator.registry.last_observed_version_for(artifact_id, agent_id)
                if editor_state == MESIState.SHARED else None
            )
            unobserved_shared = (
                artifact is not None
                and observed is not None
                and observed < artifact.version
            )
            editor_stale = editor_state == MESIState.INVALID or unobserved_shared
            if artifact is not None and artifact.version > 0 and editor_stale:
                last_writer_id = _last_writer_for(coordinator, artifact_id)
                last_writer_ts = (
                    _last_writer_unix_ts(coordinator, artifact_id) or _payloads.now_unix()
                )
                summary: _payloads.StaleSummary = {
                    "path": path,
                    "current_version": artifact.version,
                    "prior_version_seen_by_session": observed if unobserved_shared else _prior_version_observed(
                        coordinator, artifact_id, agent_id,
                        agent_state=editor_state,
                        current_version=artifact.version,
                    ),
                    "last_writer_session_id": last_writer_id or "<unknown>",
                    "last_writer_at_unix_ts": last_writer_ts,
                    "warning_generated_at_unix_ts": _payloads.now_unix(),
                    "hash_differs": False,  # pre-edit doesn't carry content_hash
                }
                def record_deny() -> None:
                    # #514: this deny is the session's one deny, so its next
                    # Read of the file can be admitted.
                    coordinator.arm_stale_read_recovery(agent_id, artifact_id)
                    coordinator.increment_stale_warning_emitted()
                    # v0.2 Unit 4 telemetry.
                    coordinator.increment_strict_mode_denial()
                    coordinator.record_strict_deny(session_id, path)
                    if not _audit_log.append_strict_deny(
                        coordinator.coordinator_root,
                        agent_id=session_id, path=path, tool="Edit",
                    ):
                        coordinator.increment_audit_log_mode_drift()
                effects.defer(record_deny)
                return {
                    "ok": False,
                    "hookSpecificOutput": _payloads.emit_strict_deny(
                        source="pre_edit_strict_deny", summary=summary,
                    ),
                    "status": "stale",
                    "summary": summary,
                }

        # Retain the acquisition time only when this same holder is later
        # confirmed in the write's lock-consistent invalidation signals.
        holder_id, holder_ts = _exclusive_holder(coordinator, artifact_id, exclude_agent=agent_id)
        # #278: also before the acquire, which revokes every peer's claim: a
        # peer's write still landing explains a mismatch on disk, by the rule
        # the foreign-write detector applies. Its bytes can reach the disk
        # before its commit does, and the collision warning already names it.
        peer_write_in_flight = _a_write_is_in_flight(
            coordinator.registry, artifact_id,
            now_unix=liveness_now(coordinator.registry, _payloads.now_unix()),
            window_sec=_SHARED_FOREIGN_DENY_LAG_WINDOW_SEC,
            exclude_agent=agent_id,
        )

        # #670: a guarded request on a strict path looks at its file here,
        # after the denials above and outside the registry hold, as late as it
        # can: the write compares the look with a peer's unlanded commit.
        editor_probe = _editor_probe(coordinator, path) if guards_landing and strict else None

        # Acquire EXCLUSIVE — this invalidates peers (KTD-1 single-writer).
        # ``caller`` is the session-level identity the giver fence keys on
        # (#185): the giver of a live handoff is refused whichever subagent or
        # incarnation it sends.
        try:
            invalidation_signals = coordinator.service.write(
                agent_id=agent_id, artifact_id=artifact_id, issued_at_tick=now,
                abort=abort, caller=caller, if_unheld=opted_in, editor_probe=editor_probe,
            )
        except GiverFenced as exc:
            # Ahead of the generic arm, which would answer the refusal as prose.
            # A transfer that landed between the check above and this acquire:
            # the typed error maps to the same deny.
            return _giver_deny_response(
                coordinator, exc, session_id=session_id, path=path, caller=caller,
                source=_PRE_EDIT_GIVER_DENY_SOURCE, effects=effects,
            )
        except OtherHolder as exc:
            # Ahead of the generic arm too. The holder named is the one the
            # write's own decision read, never the lookup above, which a
            # release and a new acquire may have outdated. Nothing was granted,
            # so no notice, pop or collision work follows; the wrapper leaves
            # this body as it is, so the key is attached here, and the count is
            # queued last, after the body's final registry read.
            refusal = _attach_handoff_key(coordinator, {
                "ok": False,
                "reason": OTHER_HOLDER_REASON,
                "holder_agent_id": exc.holder_agent_id.hex,
            }, path=path, caller=caller)
            effects.defer(coordinator.increment_pre_edit_other_holder_denial)
            return refusal
        except CommitLanding as exc:
            # #670, ahead of the generic arm as well: another session's
            # compare-and-swap commit of the file has not landed. Nothing was
            # granted or changed; as for other_holder, the key is attached
            # here and the count queued last. The expiry is whole seconds,
            # which a client reading integers accepts.
            refusal = _attach_handoff_key(coordinator, {
                "ok": False,
                "reason": COMMIT_LANDING_REASON,
                "committed_version": exc.committed_version,
                "expires_in_sec": int(exc.expires_in_sec),
            }, path=path, caller=caller)
            effects.defer(coordinator.increment_pre_edit_commit_landing_refusal)
            return refusal
        except CoherenceError as exc:
            return {"ok": False, "reason": str(exc)}
        commit_landing_expired_admit = invalidation_signals.commit_landing_expired_admit
        # #514: an admitted edit uses up a recovery left armed -- by an
        # identity whose rows an ended stop forgot -- so it cannot skip the
        # deny of a later stale copy.
        coordinator.take_stale_read_recovery(agent_id, artifact_id)

        # #278: pre-edit carries no content hash, and post-edit records
        # whatever it is sent, so a write built from an earlier read replaced a
        # change made outside the coordinator with nothing to notice it. The
        # coordinator runs on the workspace's host, so it reads the file
        # itself, after the acquire (a refused editor is not told) and before
        # the caller's write lands. It warns and never denies: in strict mode
        # a read is already refused until a commit lands, so a write is the
        # one way out.
        # Collision answers and notices share the acquire's lock-consistent
        # list of holders whose M/E grants were actually displaced.
        displaced: list[tuple[UUID, InvalidationSignal]] = []
        for signal in invalidation_signals:
            victim_id = signal.victim_agent_id
            if victim_id is None or signal.victim_state not in (
                MESIState.EXCLUSIVE,
                MESIState.MODIFIED,
            ):
                continue
            displaced.append((victim_id, signal))

        if not (peer_write_in_flight and displaced):
            out_of_band_version = _recorded_content_missing_from_disk(
                coordinator, artifact_id, agent_id, path=path, now_unix=_payloads.now_unix()
            )

        for victim_id, signal in displaced:
            coordinator.registry.record_preemption_notice(
                victim_agent_id=victim_id,
                artifact_id=signal.artifact_id,
                preempter_agent_id=signal.issuer_agent_id,
                preempted_at_unix_ts=_payloads.now_unix(),
            )

        # A stale or absent lookup cannot decide whether the write displaced a
        # holder; only keep it as a timestamp hint for the matching signal.
        if not displaced:
            holder_id, holder_ts = None, None
        elif holder_id != displaced[0][0]:
            holder_id, holder_ts = displaced[0][0], None

        # Pop any notices for THIS session (the caller of pre-edit) and
        # merge into the response (A1: surface on the victim's next hook
        # of any kind).
        notices = _pop_notices_for_answer(
            coordinator, abort, agent_id, consume_limit=_PREEMPTION_PROSE_VERBATIM_CAP
        )
        notice_text = _build_preemption_text(coordinator, notices) if notices else None

        if holder_id is not None:
            # Existing collision surfacing path. If we also have preemption
            # notices for this session, prepend them.
            # R7: name the incumbent by the agent id the registry holds it
            # under, not by the session id that id was derived from.
            resp = _payloads.build_collision_response(
                holder_session_id=holder_id.hex,
                holder_acquired_at_unix_ts=float(holder_ts or _payloads.now_unix()),
                path=path,
            )
            if notice_text:
                resp["hookSpecificOutput"]["additionalContext"] = (
                    notice_text + "\n\n" + resp["hookSpecificOutput"]["additionalContext"]
                )
            return resp

        if notice_text:
            # No collision, but THIS session was preempted previously —
            # promote {ok: true} into a hookSpecificOutput.
            return {
                "ok": True,
                "hookSpecificOutput": _payloads.emit_allow(
                    source="pre_edit_notice_only",
                    additional_context=notice_text,
                ),
            }
        return {"ok": True}

    def work_with_reground() -> dict:
        # SB-10 U4 (KTD6): allow-attach seam — after every deny decision
        # inside work(); notices are already merged into the result's
        # additionalContext, so the re-grounding block always lands last.
        # The abort token rides along so a timed-out request never
        # consumes the compact-pending flag. #185: while a record exists the
        # handoff key rides every arm but a deny and the other_holder and
        # commit_landing refusals (the giver's deny and those refusals carry
        # their own), and an admit
        # gets the handoff prose before the re-grounding block. work() runs
        # first, on its own line: it is what sets
        # ``observed_before_acquire``, which the attach then reads.
        produced = work()
        if produced.get("ok") is True:
            # Here, for every shape of an admit, and never on a refusal.
            produced = {**produced, **epoch_answer(acquired_under)}
        result = _attach_hook_handoff(
            coordinator, produced, path=path, caller=caller,
            acquired=True, observed=observed_before_acquire,
        )
        # #278: after the notices and the handoff prose, as context only, plus
        # a key for a client that reads keys rather than prose.
        if out_of_band_version is not None and produced.get("ok") is True:
            result = {
                **_attach_pretooluse_context(
                    result,
                    _payloads.OUT_OF_BAND_CHANGE_NOTICE_TEMPLATE.format(
                        path=path, version=out_of_band_version
                    ),
                ),
                "disk_differs": True,
            }
        answer = _deliver_pending_reground(
            coordinator, session_id, body, result, abort=abort
        )
        if commit_landing_expired_admit:
            # #670: queued after the answer's last registry read, so it counts
            # only an admit that is the answer sent.
            _defer_unless_abandoned(effects, coordinator.increment_commit_landing_expired_admit)
        return answer

    # On watchdog timeout this route answers degraded_answer: an ordinary
    # request is ADMITTED with the could-not-verify advisory
    # (_PRE_EDIT_DEGRADED_RESPONSE), and one that opted in with if_unheld is
    # refused as unavailable (_PRE_EDIT_UNAVAILABLE_RESPONSE). The answer is
    # chosen without the work body's decision, so the admit lets through the
    # strict-mode stale editor, or the giver of a live handoff, the body would
    # have denied. See the constants for the rule both answers keep.
    # A6: abort threaded into service.write so a late acquire aborts at the
    # registry lock instead of granting a phantom EXCLUSIVE (and silently
    # invalidating peers) the agent never saw.
    effects = _AnswerEffects()
    abort = effects.abort
    _run_or_degrade(
        req, coordinator, work_with_reground,
        degraded_response=degraded_answer, effects=effects,
    )


_OUTCOME_UNKNOWN_STORE_FAULTS: tuple[type[CoherenceError], ...] = (CommitUnconfirmed, CasRetryable)
"""The store faults a commit route re-raises to its failure envelope instead of
answering them in its generic ``CoherenceError`` arm. ``CommitUnconfirmed``
(an indeterminate store call, or a promotion refused after the version moved)
may follow a commit that landed. ``CasRetryable`` speaks only for the call that
raised it, and on a registry that commits in several calls an earlier one may
have landed. So the type does not settle the commit, and every client reads the
envelope as outcome unknown, where the generic arm's ``{ok: false, reason}``
reads as a refusal that landed nothing."""

_EPOCH_REFUSALS: tuple[type[CoherenceError], ...] = (EpochRefused, CasUnissuable)
"""The refusals over the coordinator epoch a commit names. Nothing landed, and
each names itself with a stable ``reason``, so a commit route answers it by that
value, ahead of its generic arm's prose."""


def _epoch_refused_body(exc: CoherenceError) -> dict:
    """The answer to a commit refused over the number it names: the reason and,
    unless the store never gave that number out, the two that were compared."""
    numbers = _epoch_fields(exc) if isinstance(exc, EpochRefused) else {}
    return {"ok": False, "reason": exc.reason, **numbers}


def _conflict_fields(detail: ConflictDetail) -> dict:
    """What an answered conflict says of itself: why, the version it found, and
    the pair of generations or of coordinator epochs that decided it."""
    return {
        "reason": detail.reason,
        "current_version": detail.current_version,
        **_generation_pair_fields(detail),
        **_epoch_fields(detail),
    }


def _handle_post_edit(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /hooks/post-edit — commit on success, release on failure (KTD-1)."""
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    content_hash = body.get("content_hash")  # required when success=true
    success = bool(body.get("success", True))
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    name = _read_request_name(body, coordinator)
    if isinstance(name, str):
        req._json(400, {"error": name})
        return
    path = name.requested
    # content_hash is required only on success — if the tool succeeded, the
    # hook script computed it from the worktree's post-write state.
    err = validate_content_hash(content_hash, required=bool(success))
    if err:
        req._json(400, {"error": err})
        return
    epoch_claim = read_epoch_claim(body, required=coordinator.requires_epoch_token)
    if isinstance(epoch_claim, str):
        req._json(400, {"error": epoch_claim})
        return
    # Require-class: the write is attributed to the id _admit_caller returns —
    # PresentedCaller.attributed_agent_id, the session component checked
    # against its caller principal (plan U6 / R3).
    agent_id = _admit_caller(
        req, coordinator, _presented_caller(req, session_id, read_subagent_id(body))
    )
    if agent_id is None:
        return
    if not is_tracked_request(coordinator, name):
        req._json(200, {"ok": True})
        return

    # Records the display name for /status; the attributed id is agent_id above.
    coordinator.register_session(session_id, read_subagent_id(body))
    caller = caller_principal_identity(session_id)
    now = monotonic_seconds()

    def work() -> dict:
        coordinator.service.record_heartbeat(agent_id=agent_id, now_tick=now)
        artifact_id = find_requested(coordinator, name)
        if artifact_id is None:
            # No prior pre-edit / pre-read; nothing to commit against.
            return {"ok": True, "note": "untracked-at-commit"}

        if not success:
            # Tool failure path — release the caller's own write grant without
            # bumping the version. It keeps a read of the version it held
            # (#513); a report from a caller holding no write grant changes
            # nothing.
            if coordinator.registry.has_artifact(artifact_id):
                # #185: the giver of a live handoff reporting a failed edit
                # holds nothing here -- its grant went to the successor -- so
                # this is not a clean release. Read BEFORE any release, and
                # change nothing: never a release, never a withdraw.
                handed = coordinator.service.live_handoff_given_by(artifact_id, caller)
                if handed is not None:
                    return _handed_off_release(path, handed)
                try:
                    coordinator.service.release_to_reader(
                        ReleaseRequest(agent_id=agent_id, artifact_id=artifact_id, issued_at_tick=now),
                        abort=abort,
                    )
                except CoherenceError as exc:
                    # Still held: not a clean success, so it answers per grant.
                    return {"ok": False, "reason": str(exc), "grants": [_held_grant(path, exc)]}
            return {"ok": True, "released": True}

        # Success path — commit and bump version. ``caller`` is the session-
        # level identity the giver fence keys on (#185).
        try:
            coordinator.service.commit(
                agent_id=agent_id,
                artifact_id=artifact_id,
                content="",  # KTD-13 — registry stores only the hash
                issued_at_tick=now,
                content_hash=content_hash,
                abort=abort,
                caller=caller,
                epoch_claim=epoch_claim,
            )
        except GiverFenced as exc:
            # Ahead of the generic arm, which would read a preemption notice
            # into it and answer the refusal as prose. The giver's edit was
            # in flight when the transfer landed: the handoff arm, never the
            # preemption or reclaim one, reaches it in the post-tool envelope.
            return _giver_commit_refused_body(exc, path=path)
        except _EPOCH_REFUSALS as exc:
            # Ahead of the generic arm too, which would consume the session's
            # preemption notice into this answer. The grant is untouched.
            return _epoch_refused_body(exc)
        except StaleReadGeneration as exc:
            # Read-generation fence: a sweep reclaimed this committer in the race
            # window between its grant and this commit. Surface the STABLE machine
            # reason (not str(exc)) so the client classifier matches exactly. The
            # reclaim already released the grant, so there is nothing to release
            # here. The {ok: false} body reads as a definite reject (fail-closed).
            # The pair is the one the fence compared, taken from the exception:
            # a registry read here could postdate the decision.
            current_artifact = coordinator.registry.get_artifact(artifact_id)
            body: dict = {"ok": False, "reason": STALE_READ_GENERATION_REASON}
            if current_artifact is not None:
                body["current_version"] = current_artifact.version
            return {**body, **_generation_pair_fields(exc)}
        except _OUTCOME_UNKNOWN_STORE_FAULTS:
            # Ahead of the generic arm, whose notice pop would answer a commit
            # the store may have recorded as a definite preemption, and
            # consume the notice it read into that answer.
            raise
        except CoherenceError as exc:
            # A1 + F4: if this commit failed because the grant was preempted
            # silently, enrich the reason with the preemption context so
            # the caller (and any stream-json telemetry) sees WHO took the
            # grant and WHEN — not just the generic CoherenceError text.
            #
            # F4 (P2): consume the notice here (single-consumer semantics) so
            # the next pre-event for this (agent, artifact) does NOT re-emit
            # the same preemption prose. The subagent flagged this as a
            # double-emit hazard — the post-edit-failure response IS the
            # surfacing channel for this specific case.
            #
            # Only the typed not-held refusal carries the pair, read in its own
            # decision; no other CoherenceError is probed for one.
            pair_keys = _generation_pair_fields(exc) if isinstance(exc, CommitNotAllowed) else {}
            popped = _consume_for_answer(
                coordinator, abort,
                lambda: coordinator.registry.pop_preemption_notice(agent_id, artifact_id),
            )
            if popped is not None:
                preempter_id, preempted_at = popped
                # ADV-004: distinguish sweep reclamation from peer preemption.
                # The sweep uses SWEEP_RECLAMATION_PREEMPTER_ID; matching it
                # means "your heartbeat went stale (or you held the grant past
                # max-hold) and the coordinator pulled the grant back" — a
                # different failure mode than "another session committed".
                if preempter_id == SWEEP_RECLAMATION_PREEMPTER_ID:
                    reason = (
                        f"commit_not_allowed: your M/E grant on {path} was "
                        f"reclaimed by the coordinator sweep (heartbeat "
                        f"timeout or max-hold ceiling) at "
                        f"{_iso_utc(preempted_at)}. Your edit landed in your "
                        f"local worktree but the coordinator's version was "
                        f"not bumped. Re-fetch the latest via pre-read and "
                        f"retry. Underlying coordinator error: {exc}"
                    )
                    return {"ok": False, "reason": reason, "reclaimed": True, **pair_keys}
                # R7: the popped notice carries the preempter's agent id.
                reason = (
                    f"commit_not_allowed: your EXCLUSIVE grant on {path} was "
                    f"preempted by agent {_payloads.short_session_id(preempter_id.hex)} at "
                    f"{_iso_utc(preempted_at)}. Your edit landed in your local "
                    f"worktree but will not be reflected in the coordinator's "
                    f"version. Underlying coordinator error: {exc}"
                )
                return {"ok": False, "reason": reason, "preempted": True, **pair_keys}
            return {"ok": False, "reason": str(exc), **pair_keys}
        # KTD-J (Unit 8): successful commit means an EXCLUSIVE grant was
        # acquired (pre-edit) and released (post-edit) within this same
        # turn → sizes the hosted-tier upsell case.
        coordinator.increment_intra_task_acquire_release()
        return {"ok": True}

    def work_with_handoff() -> dict:
        # #185: the handoff key on every arm while the path has a record.
        return _attach_handoff_key(coordinator, work(), path=path, caller=caller)

    # AC-05: post-edit's wire contract is {ok: bool}; ok-shape degraded
    # envelope keeps clients reading result.get("ok") safe on timeout.
    # A6: abort threaded into the release and the commit so a late post-edit
    # aborts at the registry lock instead of landing a phantom version bump or
    # release.
    abort = WatchdogAbort()
    _run_or_degrade(
        req, coordinator, work_with_handoff, degraded_response=_OK_DEGRADED_RESPONSE, abort=abort
    )


def _handle_post_edit_cas(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /hooks/post-edit-cas — OCC commit (plan Unit 6, R1–R3 + fail-closed).

    The optimistic-concurrency counterpart to ``/hooks/post-edit``. The hook
    flow is ``pre-read`` (→ SHARED, returns the artifact ``version``) →
    [agent edits] → ``post-edit-cas`` carrying that ``expected_version`` —
    it **never takes the** ``/hooks/pre-edit`` **EXCLUSIVE acquire** (the OCC
    writer stays S/I; the winner is elected by ``service.commit_cas``'s
    serialized version check, not a lock on the acquire). The pessimistic
    ``pre-edit`` → ``post-edit`` flow is untouched for strict-deny callers.

    Three outcomes map to STABLE, byte-consistent bodies (plan R2):

    - WIN → ``{ok: true, version: N+1}``.
    - :class:`~ccs.core.types.ConflictDetail` → ``{ok: false,
      reason: "version_mismatch"|"other_holder"|"stale_read_generation"
      |"epoch_stale"|"epoch_required", current_version: N}`` — a clean typed
      conflict, NOT a degrade. The client re-reads + retries. The last two are
      about the ``epoch_token`` a commit may carry, and only the Postgres
      registry answers with them. ``stale_read_generation`` is the read-generation
      fence: the caller's captured claim was superseded by a sweep reclamation.
      When the caller has a recorded claim the body also carries
      ``captured_generation`` and ``owner_generation``; otherwise neither key.
    - retry-eligible transient precondition
      (:class:`~ccs.core.exceptions.OccCallerTransientError`: a peer
      invalidated the caller between its read and this CAS) → ``{ok: false,
      reason: "caller_in_transient_state", current_version: N}`` carrying the
      STABLE :data:`~ccs.core.exceptions.OCC_CALLER_TRANSIENT_REASON` so the
      client (``CoherentVolume._classify_cas_response``) routes it to
      reacquire + retry independent of the exception's human message (AC2).
    - corruption / non-retryable precondition failure (``CoherenceError`` from
      ``commit_cas``: ``expected > current``, artifact missing, or caller in
      M/E) → ``{ok: false, reason: <verbatim>}`` the client raises on.

    Fail-closed degrade: on a watchdog timeout this endpoint returns the
    DISTINCT :data:`_OCC_DEGRADED_RESPONSE` (``{ok: false, degraded: true,
    reason: "commit_unconfirmed"}``), NOT the ``{ok: true, …}``
    :data:`_OK_DEGRADED_RESPONSE` the pessimistic post-edit uses — a
    timed-out CAS returning ``ok: true`` would let the client assume its
    write landed (the load-bearing fix; see :data:`_OCC_DEGRADED_RESPONSE`).
    """
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    content_hash = body.get("content_hash")  # always required on the OCC commit
    expected_version = body.get("expected_version")
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    name = _read_request_name(body, coordinator)
    if isinstance(name, str):
        req._json(400, {"error": name})
        return
    path = name.requested
    # The OCC commit always carries the bytes it just wrote — there is no
    # "release on failure" sub-mode here (that lives on the pessimistic
    # post-edit), so content_hash is unconditionally required.
    hash_err = validate_content_hash(content_hash, required=True)
    if hash_err:
        req._json(400, {"error": hash_err})
        return
    # expected_version is the OCC discriminator — a non-negative int the
    # client read from pre-read. Reject anything else at the boundary so a
    # malformed client cannot drive the CAS with a garbage comparand.
    if not isinstance(expected_version, int) or isinstance(expected_version, bool) or expected_version < 0:
        req._json(400, {"error": "expected_version must be a non-negative integer"})
        return
    epoch_claim = read_epoch_claim(body, required=coordinator.requires_epoch_token)
    if isinstance(epoch_claim, str):
        req._json(400, {"error": epoch_claim})
        return
    # Require-class: the write is attributed to the id _admit_caller returns —
    # PresentedCaller.attributed_agent_id, the session component checked
    # against its caller principal (plan U6 / R3).
    agent_id = _admit_caller(
        req, coordinator, _presented_caller(req, session_id, read_subagent_id(body))
    )
    if agent_id is None:
        return
    if not is_tracked_request(coordinator, name):
        req._json(200, {"ok": True})
        return

    # Records the display name for /status; the attributed id is agent_id above.
    coordinator.register_session(session_id, read_subagent_id(body))
    caller = caller_principal_identity(session_id)
    now = monotonic_seconds()

    def work() -> dict:
        coordinator.service.record_heartbeat(agent_id=agent_id, now_tick=now)
        artifact_id = find_requested(coordinator, name)
        if artifact_id is None:
            # No prior pre-read seeded the artifact; nothing to CAS against.
            # Mirror post-edit's untracked-at-commit fast path.
            return {"ok": True, "note": "untracked-at-commit"}

        # OCC commit — version-checked CAS. Does NOT take EXCLUSIVE: the
        # caller is S (from pre-read) or I (preempted); commit_cas rejects an
        # M/E caller (D4) by raising CoherenceError. ``caller`` is the
        # session-level identity the giver fence keys on (#185): a giver's
        # re-minted incarnation is refused, and a successor's completes the
        # record, not overtakes it. #670: the client writes the bytes after
        # its win, so the win marks the file, which is looked at first; until
        # the bytes replace it, another session's guarded plain write is
        # refused.
        landing_claim = _landing_claim(coordinator, name, caller)
        try:
            result = coordinator.service.commit_cas(
                agent_id=agent_id,
                artifact_id=artifact_id,
                expected_version=expected_version,
                content_hash=content_hash,
                issued_at_tick=now,
                abort=abort,
                caller=caller,
                landing_claim=landing_claim,
                epoch_claim=epoch_claim,
            )
        except GiverFenced as exc:
            # Ahead of the generic arm, which would answer the refusal as prose.
            return _giver_fenced_body(exc)
        except _EPOCH_REFUSALS as exc:
            # Ahead of the generic arm for the same reason.
            return _epoch_refused_body(exc)
        except OccCallerTransientError:
            # Retry-eligible (AC2): a peer invalidated the caller between its
            # read and this CAS. Surface a STABLE machine reason decoupled from
            # the exception's human message so the client's retry classifier
            # (CoherentVolume._classify_cas_response) matches exactly. Include
            # current_version when readily available (the caller is INVALID, so
            # the artifact still exists) so the client can advance its comparand.
            current_artifact = coordinator.registry.get_artifact(artifact_id)
            body: dict = {"ok": False, "reason": OCC_CALLER_TRANSIENT_REASON}
            if current_artifact is not None:
                body["current_version"] = current_artifact.version
            return body
        except _OUTCOME_UNKNOWN_STORE_FAULTS:
            # Outcome unknown, never the generic arm's corruption answer.
            raise
        except CoherenceError as exc:
            # Corruption (expected > current) or a non-retryable precondition
            # (caller in M/E) — the client raises on the {ok: false, reason}
            # body verbatim.
            return {"ok": False, "reason": str(exc)}

        if isinstance(result, ConflictDetail):
            # Retry-eligible typed conflict: NO mutation happened. Byte-stable
            # body the client maps to reacquire() + retry.
            return {"ok": False, **_conflict_fields(result)}

        updated, _signals = result
        # WIN: commit_cas already did the peer-invalidation + S/I→SHARED
        # transition atomically. A successful OCC commit acquired no separate
        # EXCLUSIVE grant (it ends SHARED, not MODIFIED), but it IS a write that
        # bumped the version, so it exercises fine-grained write protection —
        # mirror post-edit's signal.
        coordinator.increment_intra_task_acquire_release()
        return {"ok": True, "version": updated.version}

    def work_with_handoff() -> dict:
        # #185: the handoff key on every arm while the path has a record; a
        # WIN's carries the outcome it gave that record (completed for the
        # successor's win, overtaken for anyone else's). commit_cas does not
        # return it, so it is read back: the win moved the version, so
        # the record it labelled is never relabelled and the read is stable.
        result = work()
        won = _commit_won(result)
        return _attach_handoff_key(
            coordinator, result, path=path, caller=caller,
            won_at=expected_version if won else None,
        )

    # Fail-closed: the OCC commit degrades to a body that reads as FAILURE.
    # A timed-out commit_cas whose future the watchdog does NOT cancel may
    # still run to completion later. A6: the abort token (below) makes the
    # dominant case — work blocked on the registry write lock — abort before
    # it lands (tracked via watchdog_late_aborts_total). The residual is bounded
    # and honest: in the contended case the late CAS sees the advanced
    # version → version_mismatch, no mutation; in the uncontended case it
    # lands N+1 AFTER the client gave up — a phantom/duplicate version bump
    # from the SAME edit, NOT a lost write (NoLostUpdate still holds). Full
    # prevention (a per-attempt fencing/idempotency token) needs surface
    # beyond v1 (no new reservation / no migration) and is DEFERRED to the
    # cross-host follow-on. v1's only obligation: the client must never
    # mistake a degraded CAS for success — hence _OCC_DEGRADED_RESPONSE
    # ({ok: false, …}), never _OK_DEGRADED_RESPONSE.
    abort = WatchdogAbort()
    _run_or_degrade(
        req, coordinator, work_with_handoff, degraded_response=_OCC_DEGRADED_RESPONSE, abort=abort
    )


def _ended_error(body: dict) -> str | None:
    """The HTTP 400 ``error`` for a session-stop's malformed ``ended``, or
    ``None`` when it is absent or usable, in the Node backend's words. A JSON
    null is present, not absent. ``ended: true`` needs an ``agent_id``: a stop
    without one is a parent Stop, a session between turns, never an end."""
    if "ended" not in body:
        return None
    if not isinstance(body["ended"], bool):
        return "ended must be a boolean"
    if body["ended"] and not has_subagent_id_field(body):
        return "ended requires agent_id"
    return None


def _forget_ended_agent(
    coordinator: CoordinatorHTTPServer, agent_id: UUID, abort: threading.Event
) -> None:
    """Forget an identity its client reported ended (#525): its rows, its
    heartbeat and its notices, then its display name and its stale-warning
    markers. A grant still held after the stop's releases refuses the forget:
    the refusal is logged, every record stays, and the stop answers as it
    would have. Runs under the request's watchdog abort, so a stop the
    watchdog already answered forgets nothing."""
    try:
        coordinator.service.forget_agent(agent_id, abort=abort)
    except ForgetRefused as exc:
        logger.warning("session-stop kept the records of an ended agent: %s", exc)
        return
    coordinator.forget_name(agent_id)
    coordinator.forget_stale_warnings(agent_id)


def _handle_session_stop(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /hooks/session-stop — release uncommitted EXCLUSIVE grants (KTD-11)."""
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    # ``ended: true`` with an agent_id reports a CoherentVolume attempt the
    # volume no longer uses (#525): after the releases below, the identity is
    # forgotten (:func:`_forget_ended_agent`); absent or false, the stop
    # answers as before. Checked before the agent_id and principal checks, the
    # Node backend's order, so a body malformed in both gets one answer from
    # either backend; a stop without the key passes untouched.
    ended_err = _ended_error(body)
    if ended_err:
        req._json(400, {"error": ended_err})
        return
    ended = body.get("ended") is True

    subagent_id = read_subagent_id(body)
    # P1 subagent-stop safety: session-stop RELEASES grants, so a malformed
    # agent_id must NOT silently degrade to the parent identity — that would
    # release the PARENT's live grants. Absent agent_id = a legitimate parent
    # Stop (release the parent's own grants, unchanged). Present-but-invalid =
    # refuse, since the caller intended a scoped subagent release the server
    # can't resolve. The read paths (where degrading to parent attribution is
    # benign) deliberately do NOT carry this guard.
    #
    # #185: REFUSED (HTTP 400, the effect fence's answer to the same field,
    # before the principal gate as there), never ``{ok: true,
    # released_artifacts: []}`` -- that body reads as a release that found
    # nothing to release, so a client dropping its record on the answer would
    # forget a grant the coordinator still holds. Python-only: the Node
    # backend still answers the empty success.
    if subagent_id is None and has_subagent_id_field(body):
        req._json(400, {"error": _MALFORMED_SUBAGENT_ERROR})
        return
    if _admit_caller(req, coordinator, _presented_caller(req, session_id, subagent_id)) is None:
        return

    # SB-10 U4 (R2): the deferred re-grounding flag lives at most one
    # parent turn. A PARENT Stop — the wire carries NO agent_id field;
    # SubagentStop always carries one (SB-25) — ends that turn, so an
    # undelivered flag expires here instead of leaking into a later turn.
    # A SubagentStop (or a malformed subagent id, which also presents the
    # field and returned above) leaves the flag untouched: the parent turn
    # is still in flight and its next admit may yet deliver.
    if not has_subagent_id_field(body):
        coordinator.expire_compact_pending(session_id)

    agent_id = coordinator.register_session(session_id, subagent_id)
    now = monotonic_seconds()

    def work() -> dict:
        coordinator.service.record_heartbeat(agent_id=agent_id, now_tick=now)
        held = coordinator.registry.artifacts_held_by_agent(
            agent_id, {MESIState.EXCLUSIVE, MESIState.MODIFIED}
        )
        released: list[str] = []
        # One entry per grant asked for, in no guaranteed order (the held
        # rows come back unordered; a client matches entries by path):
        # answered only when a grant is still held (#185). A stop never withdraws or
        # declines a handoff: it releases EXCLUSIVE/MODIFIED rows alone.
        grants: list[dict] = []
        for artifact_id in held:
            artifact = coordinator.registry.get_artifact(artifact_id)
            if artifact is None:
                continue
            # The release decides from the state it reads inside its own hold,
            # not from this list, which is read before it: a row a peer's
            # acquire or commit left stale in between stays stale (#513).
            try:
                coordinator.service.release_to_reader(
                    ReleaseRequest(agent_id=agent_id, artifact_id=artifact_id, issued_at_tick=now),
                    abort=abort,
                )
            except CoherenceError as exc:
                logger.warning("session-stop release failed for %s: %s", artifact_id, exc)
                grants.append(_held_grant(artifact.name, exc))
                continue
            released.append(artifact.name)
            grants.append(_released_grant(artifact.name))

        # F1 (P0): pop any pending preemption notices for the ending session.
        # The phpmac canonical case: X was preempted, but X's next action was
        # a Bash/Grep (not a tracked file op), or the turn just ended — so
        # no pre-read / pre-edit / post-edit fires to drain the notice queue.
        # Without this drain, notices orphan indefinitely (or until F2 evict).
        # We surface them in the response body (telemetry-visible via
        # stream-json `--include-hook-events`) AND, opportunistically, as
        # `additionalContext` so any post-Stop processing or human-readable
        # log still carries the signal.
        pending = _pop_notices_for_answer(coordinator, abort, agent_id)
        notices_payload: list[dict] = []
        for art_id, preempter_id, ts in pending:
            art = coordinator.registry.get_artifact(art_id)
            # R7: this was the most reachable of the two paths — a structured
            # field carrying the preempter's session id in FULL, not just its
            # prose prefix. The keys are RENAMED rather than aliased, against
            # the module's usual additive-evolution rule: keeping
            # ``preempter_session_id`` alive would either go on emitting the
            # session id or hand a consumer that parses by exact shape an
            # agent id under a name promising a session id, which is the
            # worse of the two. The value is never absent now — the notice
            # row carries the agent id, so there is no unnamed-preempter arm
            # left to sentinel.
            notices_payload.append({
                "path": art.name if art else "<unknown-artifact>",
                "preempter_agent_id": preempter_id.hex,
                "preempter_agent_short": preempter_id.hex[:8],
                "preempted_at_unix_ts": ts,
                "preempted_at_iso": _iso_utc(ts),
            })

        # After the releases and the drain, so the answer is the one a stop
        # without the flag gets. A release refused above left its grant held,
        # so the forget refuses.
        if ended:
            _forget_ended_agent(coordinator, agent_id, abort)

        # A clean release keeps today's bytes, which the Node backend mirrors
        # (corpus warn_mode/18); only a stop that left a grant held answers
        # top-level false with the per-grant list (#185).
        clean = len(released) == len(grants)
        response: dict = {"ok": clean, "released_artifacts": released}
        if not clean:
            response["grants"] = grants
        if notices_payload:
            response["notices"] = notices_payload
            # Render prose for stream-json consumers / human inspection.
            response["hookSpecificOutput"] = {
                "hookEventName": "Stop",
                # Unbounded drain + full structured array in this same
                # response: the overflow is not deferred anywhere.
                "additionalContext": _build_preemption_text(
                    coordinator, pending, overflow_deferred=False
                ),
            }
        return response

    # AC-05: session-stop's wire contract is {ok: bool}; ok-shape degraded
    # envelope keeps clients reading result.get("ok") safe on timeout.
    # A6: abort threaded into the per-artifact release so a late release
    # aborts before revoking a grant the registry handed to the next session.
    abort = WatchdogAbort()
    _run_or_degrade(req, coordinator, work, degraded_response=_OK_DEGRADED_RESPONSE, abort=abort)


def _handle_session_start(
    req: _RequestProtocol, coordinator: CoordinatorHTTPServer
) -> None:
    """POST /hooks/session-start — SB-10 U2 post-compaction re-grounding.

    Returns the re-grounding ``additionalContext`` payload for a compacted
    session and arms the process-local compact-pending flag for deferred
    delivery on the next qualifying admit (consumed by
    ``_deliver_pending_reground`` at the allow-attach seam, SB-10 U4).
    The ``source == "compact"`` gate lives client-side (U3, the
    hook-client ladder): this endpoint trusts its caller and treats every
    request as a compact event (R1).

    Shape notes:
    - Empty session → literal ``{}`` and NO flag (R5): the deferred path
      must stay unarmed when there is nothing to deliver.
    - Optional ``agent_id`` resolves per SB-25 like the read paths, but the
      payload and the flag are SESSION-scoped either way — the parent agent
      id is derivable without prior registration, and the payload always
      covers the parent plus every registered subagent.
    - No heartbeat and no observation recording: the endpoint is read-only
      toward the registry (R6 — its own snapshot must never count as the
      session "seeing" bytes; KTD-2 liveness resumes with the session's
      next admit).
    """
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    subagent_id = read_subagent_id(body)
    if _admit_caller(req, coordinator, _presented_caller(req, session_id, subagent_id)) is None:
        return

    # R8 breadcrumb precondition: sample seen-ness BEFORE registration
    # erases it — registration below makes this session "seen" for every
    # later request, which is exactly what keeps the breadcrumb a
    # once-per-rotation signal rather than log spam.
    never_seen = coordinator.agent_name_for(session_to_agent_id(session_id)) is None
    coordinator.register_session(session_id)
    if subagent_id is not None:
        coordinator.register_session(session_id, subagent_id)

    abort = WatchdogAbort()

    def work() -> dict:
        text, workspace_has_state = _build_session_start_context(
            coordinator, session_id, abort=abort
        )
        if never_seen and workspace_has_state:
            # R8: a compact event for a session this coordinator never saw,
            # while the workspace demonstrably holds coordination state,
            # is the signature of a silent session-id rotation (or a
            # coordinator restart) — debug-level so it is an observable,
            # not an alarm.
            logger.debug(
                "session-start for never-seen session %s while the workspace "
                "holds coordination state — possible session-id rotation or "
                "coordinator restart (SB-10 R8)",
                session_id,
            )
        if text is None:
            return {}
        # Non-empty payload → arm deferred delivery (KTD5). Ordering matters:
        # the flag is set only AFTER a successful build, so a failed request,
        # or one that timed out before its build won the registry lock,
        # leaves the deferred path unarmed. A build already past the lock when
        # the deadline passes still arms it, and the next admit delivers it.
        coordinator.mark_compact_pending(session_id)
        return {
            "hookSpecificOutput": _payloads.emit_session_start(
                additional_context=text
            )
        }

    # A6 pattern: abort threads into the builder's registry guard
    # (_abort_guard_without_mark, which leaves the token unmarked: the build
    # only reads) so a request that timed out before its build won the
    # registry lock fails closed there instead of arming the flag after the
    # client already saw the degraded `{}`.
    _run_or_degrade(
        req,
        coordinator,
        work,
        degraded_response=_SESSION_START_DEGRADED_RESPONSE,
        abort=abort,
    )


def _handle_policy_track(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /policy/track — Unit 6 CLI add to tracked.yaml.

    P2 ce-review fixes:
    - #4 (security YAML injection): every path passes validate_path() which
      rejects control chars (newlines), absolute paths, and ../ traversal
      before being appended to tracked.yaml. Without this, a bearer-holding
      caller could POST {"paths":["real.md\\n- injected.yaml"]} and inject
      additional patterns. Rejecting newlines is not the whole defense: NEL,
      LS and PS are YAML line breaks too. The writer quotes every entry
      (#284), so no character can end an entry's line.
    - #11 (correctness 500→400): _append_policy_yaml's ValueError on YAML
      cap overflow, or on a file an entry could not take effect in, is
      caught and returned as HTTP 400 instead of falling through the
      catch-all as a 500.
    """
    body = req._read_json()
    if body is None:
        return
    paths = body.get("paths")
    if not isinstance(paths, list) or not all(isinstance(p, str) for p in paths):
        req._json(400, {"error": "paths must be a list of strings"})
        return
    if len(paths) > MAX_POLICY_PATHS_PER_REQUEST:
        req._json(400, {"error": f"max {MAX_POLICY_PATHS_PER_REQUEST} paths per request"})
        return
    # Pre-validate each path: filter out malformed entries (path traversal,
    # absolute paths, control chars including the newlines that previously
    # allowed YAML injection). Invalid paths join the response's `rejected`
    # list — preserves partial-accept semantics while defending against
    # injection into tracked.yaml.
    safe_paths: list[str] = []
    pre_rejected: list[dict] = []
    for p in paths:
        v_err = validate_path(p)
        if v_err is not None:
            pre_rejected.append({"path": p, "reason": v_err})
        else:
            safe_paths.append(p)
    yaml_path = coordinator.coordinator_root / ".coherence" / "tracked.yaml"
    try:
        added, rejected = _append_policy_yaml(yaml_path, safe_paths)
    except ValueError as exc:
        req._json(400, {"error": str(exc)})
        return
    # Reload the live policy so subsequent hook calls see the additions.
    #
    # COR-05: this is an atomic-swap-via-local-variable pattern. The RHS
    # evaluates fully (policy.reloaded() returns a new object)
    # before the attribute assignment fires. Single PyObject* write is
    # atomic on CPython, and even on free-threading builds the per-object
    # lock makes the swap visible to other threads as a single edge.
    # Handlers reading coordinator.policy bind it to a local at entry
    # (see pre-read / pre-edit / pre-bash / pre-grep) so a mid-handler
    # swap can't change which policy object the handler reasons about.
    #
    # #261: ``reloaded`` never narrows strict enforcement mid-run (a strict or
    # user-added pattern hand-removed from disk is kept until restart).
    new_policy = coordinator.policy.reloaded()
    coordinator.policy = new_policy
    req._json(200, {
        "ok": True, "added": added, "rejected": rejected + pre_rejected,
    })


def _untrack_strict_error(refused: list[dict]) -> str:
    named = "; ".join(
        f"{r['path']} (strict: {', '.join(r['strict_patterns'])})" for r in refused
    )
    return (
        f"refusing to untrack paths the coordinator enforces in strict mode: {named}. "
        "A strict path stays enforced while the coordinator runs; to untrack it, "
        "remove its entry from .coherence/strict_mode.yaml and restart the "
        f"coordinator ({UNTRACK_STRICT_PATH_REASON})"
    )


def _handle_policy_untrack(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /policy/untrack — Unit 6 CLI add to ignored.yaml.

    Same hardening as /policy/track: per-path validate_path call + ValueError
    → HTTP 400 mapping.

    #261: an entry (path or glob) that covers a path the live policy puts in
    strict mode is refused, and the whole request with it — HTTP 409
    ``{"ok": false, "error": <text>, "reason": "untrack_strict_path",
    "refused": [{"path", "strict_patterns"}], "rejected": [...]}`` — with
    nothing written to ignored.yaml. Untracking a strict path after a
    ``CoherentVolume`` (or any CAS writer) attached put it on the untracked
    fast path, where a CAS commit at any expected version is accepted: a
    silent lost update. Strict wins over ignore in the policy anyway
    (:meth:`TrackedArtifactPolicy.is_tracked`), so the refusal is what tells
    the operator the entry would not take effect; the way to stop enforcing a
    strict path is a coordinator restart without its strict entry.
    """
    body = req._read_json()
    if body is None:
        return
    paths = body.get("paths")
    if not isinstance(paths, list) or not all(isinstance(p, str) for p in paths):
        req._json(400, {"error": "paths must be a list of strings"})
        return
    if len(paths) > MAX_POLICY_PATHS_PER_REQUEST:
        req._json(400, {"error": f"max {MAX_POLICY_PATHS_PER_REQUEST} paths per request"})
        return
    # Same defense-in-depth + partial-accept as /policy/track.
    # AC-06 / finding #27: collect pre_rejected so the response is symmetric
    # with /policy/track's {ok, removed, rejected} shape. Previously, invalid
    # paths were silently dropped with no rejected field in the response.
    safe_paths: list[str] = []
    pre_rejected: list[dict] = []
    for p in paths:
        v_err = validate_path(p)
        if v_err is None:
            safe_paths.append(p)
        else:
            pre_rejected.append({"path": p, "reason": v_err})
    # Read without a lock, like every reload here (COR-05). That is safe only
    # because a reload keeps every strict pattern of the policy it reloads
    # (TrackedArtifactPolicy.reloaded), so the spawn-time strict set is never
    # dropped: a reload racing this check can add a strict pattern, which
    # strict-wins in is_tracked then enforces anyway. Two racing reloads are
    # last-writer-wins on coordinator.policy, so a pattern hand-added to
    # strict_mode.yaml inside that window can be lost; strict-wins still holds
    # for every pattern that survives. A change that lets a reload drop a
    # spawn-time strict pattern must make this check-then-append atomic with it.
    # The entries are patterns: validated, never tidied or folded here. On a
    # disk that folds names the coverage search folds both sides itself, so
    # an entry covers a strict path it reaches under any spelling the disk
    # treats as the same.
    policy = coordinator.policy
    coverage = policy.strict_patterns_covering_each(safe_paths, coordinator.fold_profile.profile)
    refused = [
        {"path": p, "strict_patterns": list(covering)}
        for p, covering in zip(safe_paths, coverage)
        if covering
    ]
    if refused:
        req._json(409, {
            "ok": False,
            "error": _untrack_strict_error(refused),
            "reason": UNTRACK_STRICT_PATH_REASON,
            "refused": refused,
            "rejected": pre_rejected,
        })
        return
    yaml_path = coordinator.coordinator_root / ".coherence" / "ignored.yaml"
    try:
        added, yaml_rejected = _append_policy_yaml(yaml_path, safe_paths)
    except ValueError as exc:
        req._json(400, {"error": str(exc)})
        return
    coordinator.policy = coordinator.policy.reloaded()
    req._json(200, {"ok": True, "removed": added, "rejected": yaml_rejected + pre_rejected})


def _clear_acknowledged_marker(registry: RegistryBase, artifact_id: UUID, agent_id: UUID) -> None:
    """Clear the pending-invalidation marker on a row a read is about to grant
    SHARED. Only a marked row is written, so a grant over an unmarked or new
    row costs no extra store write. The caller holds the registry lock."""
    if registry.get_agent_transient(artifact_id, agent_id) is not None:
        registry.clear_agent_transient(artifact_id, agent_id)


_NOT_A_HOOK_READ_FIELDS = (
    "want_owner_generation", "verify_only", "name_kind", "want_registration", WANT_EPOCH_FIELD,
)
"""Fields only a pre-read caller other than a Claude Code hook client sends:
CoherentVolume and the documented raw capture send the generation opt-in, the
effect fence sends ``verify_only``, the substrate sends ``name_kind``, a
caller recording a basis sends the registration opt-in, and a remote client
the coordinator epoch opt-in. A raw client may send either of the last two
alone. The hook clients send ``{session_id, path, content_hash,
agent_id}`` and nothing else."""


def _is_hook_read(body: dict) -> bool:
    """#514: whether a pre-read is a Claude Code hook Read, the one caller whose
    strict stale-read deny is recovered by reading again. Every other caller
    recovers with a new identity (``reacquire()`` or a new agent id), and the
    substrate's commit gate relies on its deny staying in place, so a request
    carrying any of :data:`_NOT_A_HOOK_READ_FIELDS` keeps today's deny. Decided
    by the field being present, whatever its value, so an explicit ``false``
    still marks a caller that is not a hook client."""
    return not any(field in body for field in _NOT_A_HOOK_READ_FIELDS)


def _is_same_hash(sent: str, recorded: str) -> bool:
    """Whether two content hashes name the same bytes. Compared by value: the
    request door takes a hash in either case and with a trailing newline, and
    the hook routes record it as sent."""
    return sent.strip().lower() == recorded.strip().lower()


def _read_other_bytes(artifact: Artifact, content_hash: str | None) -> bool:
    """Whether a read hashed bytes other than the recorded content. Not the
    answer's ``hash_differs``: the stale arm also flags a row that records no
    content, which says nothing about the bytes."""
    recorded = artifact.content_hash
    if content_hash is None or not coordinator_holds_content_claim(recorded):
        return False
    return not _is_same_hash(content_hash, recorded)


def _reported_registration(snapshot: Artifact | None, content_hash: str | None) -> str | None:
    """The registration an opted-in pre-read reports beside its version: the
    registration of the row the version was read from, so a basis recorded from
    this read can later tell that row from one registered in its place.

    A row's registration is its id in canonical dashed form, on either store
    the coordinator keeps its state in: every row it registers gets a fresh
    one, so a path deleted and registered again reports a new registration.
    ``None`` when no row snapshot backs the version, or when the row records no
    content claim and this read could not record one (``_with_first_content``):
    the version then vouches for no bytes, so a caller is told so rather than
    handed a token it would record. When the read hashed other bytes than the
    recorded content, a registration that names no row: the caller holds bytes
    the version does not vouch for, and nothing else in a basis member would
    say so."""
    if snapshot is None or not coordinator_holds_content_claim(snapshot.content_hash):
        return None
    if _read_other_bytes(snapshot, content_hash):
        return unconfirmed_registration()
    return row_registration(snapshot.id)


def _reads_the_recorded_bytes(artifact: Artifact, content_hash: str | None) -> bool:
    """Whether a read hashed the content the coordinator recorded, or the record
    holds no content to compare with. A missing hash -- the file is gone -- is
    not the recorded content. One rule for a stale-arm read acknowledging the
    write that made it stale and for a strict reader being admitted (#514)."""
    if not coordinator_holds_content_claim(artifact.content_hash):
        return True
    return content_hash is not None and _is_same_hash(content_hash, artifact.content_hash)


def _holds_write_claim(registry: RegistryBase, artifact_id: UUID, agent_id: UUID) -> bool:
    """Whether the session holds the file for writing. A read grant is decided
    from an earlier look at the row, and the session's own edit can start in
    between. Written over that claim, the grant would end it with nothing to
    show for it: the version and the owner generation both stay, so the edit's
    commit is refused and the next read records its bytes as the file's first
    content. Ask in the same hold as the grant."""
    return registry.get_agent_state(artifact_id, agent_id) in (MESIState.EXCLUSIVE, MESIState.MODIFIED)


def _regrant_unless_overtaken(
    coordinator: CoordinatorHTTPServer,
    artifact_id: UUID,
    agent_id: UUID,
    *,
    classified_version: int,
    tick: int,
    content_hash: str | None,
) -> None:
    """Grant SHARED for a stale-arm read the handler allowed, unless a peer
    commit landed after the read was classified (#335).

    The read was classified from one snapshot and the grant comes after it. A
    commit in between invalidates only rows that already exist, so a SHARED
    row created afterwards would stand at the peer's version while the caller
    holds bytes from before it, and the caller's next pre-edit, which refuses
    only INVALID, would be admitted over the peer's update. The check and the
    grant run under the registry lock every commit also takes, so no commit
    can land between them: a moved version leaves the caller INVALID instead,
    exactly as if the commit had come right after the grant, and records no
    observation of a version it never read.

    A read of the bytes the coordinator recorded also clears the pending-
    invalidation marker the peer's write left: it acknowledges that write. Kept
    on a SHARED row, the transient sweep expired it to INVALID a minute later,
    and the next read was warned stale with no new version (#523). A read of
    other bytes -- taken before a commit it is now granted at -- keeps it, so an
    optimistic commit built from those bytes is refused as mid-transition while
    the marker stands and its writer reads again. A file with no recorded
    content has had no commit since it was registered, so no read of it can
    predate one, and any read of it acknowledges.
    """
    registry = coordinator.registry
    with registry.abort_guard():
        if _holds_write_claim(registry, artifact_id, agent_id):
            return
        artifact = registry.get_artifact(artifact_id)
        overtaken = artifact is not None and artifact.version != classified_version
        read_the_recorded_bytes = artifact is not None and _reads_the_recorded_bytes(
            artifact, content_hash
        )
        if read_the_recorded_bytes and not overtaken:
            _clear_acknowledged_marker(registry, artifact_id, agent_id)
        registry.set_agent_state(
            artifact_id, agent_id,
            MESIState.INVALID if overtaken else MESIState.SHARED,
            trigger="post_stale_read_overtaken" if overtaken else "post_stale_read",
            tick=tick, content_hash=content_hash,
        )


def _with_first_content(
    coordinator: CoordinatorHTTPServer, row: ReadRow, agent_id: UUID, content_hash: str | None
) -> tuple[Artifact, ReadRow | None]:
    """The artifact of ``row`` as this admitted read leaves it: with a hash when none
    was recorded and this read recorded it. And the row read again, when
    another read recorded content since, at the same version. This read was
    classified as if nothing were recorded, so the caller classifies it again
    against that row. Without that, a reader whose bytes are not the recorded
    ones is never told, and the fence, which reads the file anew, finds the
    recorded bytes and proceeds.

    After a commit, which moves the version, the first classification stands:
    it names the version before the commit, which a compare-and-swap and the
    fence both refuse. The second one uses the row returned here, not a new
    look, for the same reason. The bytes from before a commit must not be handed
    out at the version after it, where a compare-and-swap built from them would
    win over the commit.

    A file first seen by a shell command, a read set or a read with no hash is
    registered without content, and every gate holds on it. The first read that
    sends its hash records it, as it does for a file nobody registered. The
    registry decides, in one step with the write, whether the bytes can stand
    for version 1; a refusal leaves the reply saying that nothing is recorded.
    The all-``f`` placeholder is no content, on either side.

    A store fault here fails the read. Answering as if nothing were recorded
    would hide other bytes that another read may have recorded just now."""
    artifact = row.artifact
    if artifact.content_hash or not coordinator_holds_content_claim(content_hash):
        return artifact, None
    assert content_hash is not None  # the check above
    registry = coordinator.registry
    if registry.record_first_content(artifact.id, reader=agent_id, content_hash=content_hash):
        return replace(artifact, content_hash=content_hash), None
    latest = read_row(registry, artifact.id, with_epoch=row.epoch is not None)
    if latest is None or latest.artifact.version != artifact.version or not latest.artifact.content_hash:
        return artifact, None
    return artifact, latest


def _record_held_read(
    coordinator: CoordinatorHTTPServer,
    artifact_id: UUID,
    agent_id: UUID,
    *,
    trigger: str,
    tick: int,
) -> None:
    """Record a read by a session that already holds SHARED on the path.

    A held grant usually certifies the current bytes already, which makes this
    a no-op. After a strict Bash / Grep deny it does not: that re-grant records
    no observation (see ``_apply_bash_grep_regrants``), so a retried Bash
    command -- or the Read the session takes instead -- finds the grant held,
    answers fresh, and is the session's first read at this version. Left
    unrecorded, the baseline stays at the version before the deny (never
    observed, on a first touch), and every message computed from it errs
    toward "nothing moved": a peer's commit loses its post-compaction flag and
    a later grant handover is reported as a write the session already read.

    The row is re-read under the registry lock because the caller classified
    the path before its deny decision: a peer's pre-edit or commit landing
    since leaves the row INVALID, and writing SHARED over it would clear a
    stale flag the session has not seen. Only SHARED is credited, so an E/M
    holder's grant is never touched, and the SHARED-to-SHARED write uses a
    trigger outside ``CLAIM_CAPTURE_TRIGGERS``, so the one thing it moves is
    ``last_observed_version``.
    """
    registry = coordinator.registry
    with registry.abort_guard():
        if registry.get_agent_state(artifact_id, agent_id) != MESIState.SHARED:
            return
        artifact = registry.get_artifact(artifact_id)
        observed = registry.last_observed_version_for(artifact_id, agent_id)
        if artifact is None or (observed is not None and observed >= artifact.version):
            return
        registry.set_agent_state(
            artifact_id, agent_id, MESIState.SHARED, trigger=trigger, tick=tick,
        )


def _apply_bash_grep_regrants(
    coordinator: CoordinatorHTTPServer,
    agent_id: UUID,
    regrants: list[tuple[UUID, str]],
    *,
    held: list[tuple[UUID, str]],
    command_runs: bool,
    tick: int,
) -> None:
    """Grant SHARED on every path a Bash / Grep command named, AFTER the deny
    decision, and record an observation only if the command will run.

    The grant is the same either way: strict pre-bash / pre-grep deny once and
    re-arm the session (Node's ``pre_bash.ts`` pins the same contract), so a
    retry of the command goes through. What depends on the decision is the
    OBSERVATION. ``set_agent_state`` records the current version as the
    agent's ``last_observed_version`` for any non-INVALID grant, and a denied
    command never ran -- crediting it told a session that a later grant
    handover left it at "the version you last saw", a version it was refused.
    An allowed command does run and does read the current bytes, exactly like
    pre-read's ``post_stale_read`` re-grant, so it must keep recording.

    ``held`` lists the paths the session already held SHARED going in. They
    need no grant, but a Bash command that runs reads them too, and the retry of
    a denied command is exactly that run -- see ``_record_held_read``. Grep
    passes none: its path set is every tracked file under its root, not what it
    showed, so crediting a held file would advance a baseline the session was
    just told to re-read.

    Keyed on the COMMAND's outcome, not the trigger and not the path's own
    strictness: a warn-only path inside a denied command was not read either.

    Each grant clears the peer write's pending-invalidation marker in the same
    hold, as pre-read's re-grant does, so the transient sweep cannot expire the
    granted read to INVALID (#523).

    Each grant, and each held path a running command reads, also uses up the
    session's strict stale-read recovery on that path (#514): the session now
    holds the file, so nothing is left to recover, and a recovery left armed
    would admit its Read of a later stale copy with no deny.
    """
    registry = coordinator.registry
    for artifact_id, trigger in regrants:
        with registry.abort_guard():
            if not _holds_write_claim(registry, artifact_id, agent_id):
                _clear_acknowledged_marker(registry, artifact_id, agent_id)
                registry.set_agent_state(
                    artifact_id, agent_id, MESIState.SHARED,
                    trigger=trigger, tick=tick, observed=command_runs,
                )
        coordinator.take_stale_read_recovery(agent_id, artifact_id)
    if command_runs:
        for artifact_id, trigger in held:
            _record_held_read(coordinator, artifact_id, agent_id, trigger=trigger, tick=tick)
            coordinator.take_stale_read_recovery(agent_id, artifact_id)


def _handle_pre_bash(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /hooks/pre-bash — KTD-N H4 mitigation.

    The v0.2 Phase 0 falsifiability experiment (see
    ``docs/probes/2026-05-19-ktd-e-falsifiability/REPORT.md``) confirmed
    that when a stale-read warning fires on Read, the model retries 2-5
    times then routes around via `Bash cat plan.md` — bypassing the
    coherence layer entirely if Bash is unhooked. KTD-N closes that gap
    for v0.1.1's warn mode (without this, marketplace cohort sees silent
    stale-read misses on the common Bash routing pattern).

    Detects tracked-artifact READS in the Bash command via
    ``bash_path_detector.detect_tracked_paths``. For each detected path,
    runs the same stale-vs-fresh logic as ``/hooks/pre-read``. False
    negatives are acceptable (adversarial obfuscation, command
    substitution, etc. are OUT of scope per KTD-N).

    First, though, a command that WRITES a path this session handed off
    under a live record (#185) gets the giver's pre-edit deny, byte for byte
    (:func:`_deny_giver_shell_write`); without such a record every answer
    below is unchanged. When that check cannot tell -- its lookup timed out --
    an admit below says so (#341): ``degraded: true`` and the could-not-verify
    advisory, as context only; a deny goes out as it is.

    Request: ``{session_id, command}``.
    Response:
      - the giver's deny (``{ok: false, reason: "handed_off", ...}`` with a
        ``hookSpecificOutput`` deny) if the command writes a path this
        session handed off under a live record
      - ``{status: "fresh"}`` if no tracked paths detected (fast path)
      - ``{status: "fresh"}`` if all detected paths are fresh
      - ``{status: "stale", hookSpecificOutput: {...}, stale_paths: [...]}``
        if any detected path is stale; ``additionalContext`` lists the
        affected paths and prepends any pending preemption notices
    """
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    command = body.get("command")

    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    if not isinstance(command, str) or not command.strip():
        req._json(400, {"error": "missing or empty command"})
        return
    if len(command) > 16384:
        # Bash commands beyond 16K are pathological; reject rather than
        # spend CPU on the regex pipeline. Matches MAX_REQUEST_BODY_BYTES
        # spirit (KTD-K item 4 / R21 — defense in depth).
        req._json(413, {"error": "command too long"})
        return

    if _admit_caller(req, coordinator, _presented_caller(req, session_id, read_subagent_id(body))) is None:
        return
    # #185: ahead of the read detection, which never looks for a write -- a
    # giver denied its Edit would otherwise append through the shell. Answers
    # only when a live record names this session as giver of a path the
    # command writes. #341: a lookup that timed out decided nothing, so every
    # admit below carries the could-not-verify advisory.
    giver_check = _deny_giver_shell_write(req, coordinator, session_id=session_id, command=command)
    if giver_check is _GiverShellCheck.ANSWERED:
        return
    giver_unverified = giver_check is _GiverShellCheck.UNVERIFIED
    # Detect tracked paths the command would read. is_tracked is the
    # policy gate — handler never touches SQLite for an untracked workspace.
    # SB-10 U4 (KTD6): advisory peek hoisted above the zero-tracked-reads
    # exit — see the pre-read twin for the no-flag byte/behavior guarantee.
    # The policy gate and the collapse of spellings by key both read each
    # token's name, so each token passes the door once.
    name_of = file_requests(coordinator)
    tracked_paths = detect_tracked_paths(
        command,
        lambda token: is_tracked_request(coordinator, name_of(token)),
        lambda token: name_of(token).key,
    )
    if not tracked_paths:
        base: dict = {"status": "fresh"}
        if giver_unverified:
            base = _with_giver_check_unverified(base)
        _fast_path_json(req, coordinator, session_id, body, base)
        return

    agent_id = coordinator.register_session(session_id, read_subagent_id(body))
    now = monotonic_seconds()

    def work() -> dict:
        coordinator.service.record_heartbeat(agent_id=agent_id, now_tick=now)
        stale_summaries: list[dict] = []
        # v0.2 KTD-Q: track the first strict + stale path encountered so we
        # can emit a strict-mode deny on the whole bash command. ANY strict-
        # stale match in the path set triggers deny per the plan's edge-case
        # contract (cat a.md b.md where a.md is strict → deny).
        strict_stale_first: dict | None = None
        # The SHARED grants this command earns, and the SHARED grants it
        # already holds, both applied only once the deny decision is known --
        # see _apply_bash_grep_regrants.
        regrants: list[tuple[UUID, str]] = []
        held: list[tuple[UUID, str]] = []
        for path in tracked_paths:
            name = name_of(path)
            artifact_id = find_requested(coordinator, name)
            if artifact_id is None:
                # First observation per KTD-9 — seed v1 + grant SHARED so
                # subsequent reads see fresh. ``detect_tracked_paths``
                # deduplicates by key, so deferring the grant cannot make a
                # later iteration read this file as stale.
                artifact_id = resolve_requested(coordinator, name, "")
                regrants.append((artifact_id, "first_bash_read"))
                continue
            agent_state = coordinator.registry.get_agent_state(artifact_id, agent_id)
            if agent_state is not None and agent_state != MESIState.INVALID:
                if agent_state == MESIState.SHARED:
                    held.append((artifact_id, "held_bash_read"))
                continue  # fresh on this path
            # Stale. Record summary; re-grant SHARED to suppress repeat fires.
            artifact = coordinator.registry.get_artifact(artifact_id)
            stale_summaries.append({
                "path": path,
                "current_version": artifact.version,
            })
            if strict_stale_first is None and is_strict_request(coordinator, name):
                last_writer_id = _last_writer_for(coordinator, artifact_id)
                last_writer_ts = (
                    _last_writer_unix_ts(coordinator, artifact_id) or _payloads.now_unix()
                )
                strict_stale_first = {
                    "path": path,
                    "current_version": artifact.version,
                    "prior_version_seen_by_session": _prior_version_observed(
                        coordinator, artifact_id, agent_id,
                        agent_state=agent_state,
                        current_version=artifact.version,
                    ),
                    "last_writer_session_id": last_writer_id or "<unknown>",
                    "last_writer_at_unix_ts": last_writer_ts,
                    "warning_generated_at_unix_ts": _payloads.now_unix(),
                    "hash_differs": False,
                }
            regrants.append((artifact_id, "post_stale_bash"))

        _apply_bash_grep_regrants(
            coordinator, agent_id, regrants,
            held=held, command_runs=strict_stale_first is None, tick=now,
        )

        # v0.2 KTD-Q strict-mode deny short-circuit. If any detected path in
        # the bash command is strict + stale, deny the whole command. The
        # reason references the first strict-stale path; multi-path bash
        # commands with multiple strict-stale paths re-deny on retry with
        # the next path's reason as the model resolves them one by one
        # (bounded by the model's own retry-loop per Phase 0 finding).
        if strict_stale_first is not None:
            denied_path = strict_stale_first["path"]

            def record_deny() -> None:
                coordinator.increment_stale_warning_emitted()
                # v0.2 Unit 4 telemetry: count the deny, check for route-around,
                # append audit-log line.
                coordinator.increment_strict_mode_denial()
                if coordinator.check_strict_deny_route_around(session_id, denied_path):
                    # H4 routing pattern observed in live operation — Read got
                    # strict-denied earlier on this (session, path), and now
                    # Bash is hitting the same artifact within the window.
                    coordinator.increment_strict_mode_routed_around_via_bash()
                coordinator.record_strict_deny(session_id, denied_path)
                if not _audit_log.append_strict_deny(
                    coordinator.coordinator_root,
                    agent_id=session_id, path=denied_path, tool="Bash",
                ):
                    coordinator.increment_audit_log_mode_drift()
            effects.defer(record_deny)
            summary_typed: _payloads.StaleSummary = strict_stale_first  # type: ignore[assignment]
            return {
                "hookSpecificOutput": _payloads.emit_strict_deny(
                    source="pre_bash_strict_deny", summary=summary_typed,
                ),
                "status": "stale",
                "stale_paths": [s["path"] for s in stale_summaries],
            }

        notices = _pop_notices_for_answer(
            coordinator, abort, agent_id, consume_limit=_PREEMPTION_PROSE_VERBATIM_CAP
        )

        if not stale_summaries and not notices:
            return {"status": "fresh"}

        # Build merged additionalContext: notices first (most-urgent),
        # then bash-multipath stale warning.
        parts: list[str] = []
        if notices:
            parts.append(_build_preemption_text(coordinator, notices))
        if stale_summaries:
            paths_str = ", ".join(
                f"{s['path']} (current v{s['current_version']})"
                for s in stale_summaries
            )
            parts.append(
                f"⚠ Bash command reads tracked artifacts that have been "
                f"updated since your session's last fresh read: {paths_str}. "
                f"The command will still execute (v0.1.1 is warn-only), but "
                f"consider re-reading via the Read tool before relying on "
                f"the output as ground truth."
            )

        resp: dict[str, Any] = {
            "hookSpecificOutput": _payloads.emit_allow(
                source="pre_bash_stale_warn",
                additional_context="\n\n".join(parts),
            ),
        }
        if stale_summaries:
            resp["status"] = "stale"
            resp["stale_paths"] = [s["path"] for s in stale_summaries]
            # KTD-J (Unit 8): one increment per stale RESPONSE, regardless
            # of how many paths the response summarizes.
            coordinator.increment_stale_warning_emitted()
        else:
            resp["status"] = "fresh"
        return resp

    def work_with_reground() -> dict:
        # SB-10 U4 (KTD6): allow-attach seam — after the strict-deny
        # decision inside work(); notices/stale prose render first. The
        # abort token rides along so a timed-out request never consumes
        # the compact-pending flag.
        result = work()
        if giver_unverified:
            result = _with_giver_check_unverified(result)
        return _deliver_pending_reground(
            coordinator, session_id, body, result, abort=abort
        )

    # A6: pre-bash never threaded an abort into its grants — its SHARED
    # re-grants are idempotent, and a late one still lands. The token serves
    # the two pops that are NOT idempotent, the notice drain (#339) and the
    # re-grounding delivery: a zombie that outlives the degraded response
    # must not consume what the next live admit delivers.
    effects = _AnswerEffects()
    abort = effects.abort
    _run_or_degrade(req, coordinator, work_with_reground, effects=effects)


class _GiverShellCheck(Enum):
    """What :func:`_deny_giver_shell_write` did. Three states, not a bool: a
    lookup that timed out found no record AND did not look, and answering it as
    "no record" is what let a giver's shell write through unannounced (#341)."""

    #: It wrote the answer: the giver's deny, the 503 or the error envelope.
    ANSWERED = "answered"
    #: No written path is tracked, or none is handed off by this session.
    CLEAR = "clear"
    #: The lookup timed out: whether the command writes a handed-off path is
    #: not known.
    UNVERIFIED = "unverified"


def _deny_giver_shell_write(
    req: _RequestProtocol,
    coordinator: CoordinatorHTTPServer,
    *,
    session_id: str,
    command: str,
) -> _GiverShellCheck:
    """Answer the giver's deny when ``command`` writes a path this session
    handed off under a live record (#185); return what it did.

    Detection is a pure string scan, so a command that writes no tracked path
    touches no registry (nor does one the detector fails on). Otherwise the
    giver lookup -- a read: no grant, no registration, no pop -- runs in the
    watchdog pool and STARTS the request's deadline, as the caller-principal
    gate's lookup does. A lookup that finishes in time keeps that deadline, so
    the lookup and whatever answers after it share one ``HANDLER_TIMEOUT_SEC``:
    a hit answers the giver's pre-edit deny through the guarded path, and no
    hit returns ``CLEAR``. A lookup that times out is counted like every
    timeout, puts the deadline back as it found it and returns ``UNVERIFIED``:
    the caller runs the checks after it on the budget they had before this one
    existed, and its admit says the check did not run (#341). A full watchdog
    queue answers the 503 and a raising lookup the internal-error envelope --
    the gate's two other exits."""
    written = _tracked_writes(coordinator, command)
    if not written:
        return _GiverShellCheck.CLEAR
    caller = caller_principal_identity(session_id)
    if _watchdog_queue_overflowed(req, coordinator):
        return _GiverShellCheck.ANSWERED
    prior_deadline = _watchdog_deadline(req)
    try:
        handed = coordinator.run_admission_lookup(
            lambda: _first_write_handed_off_by(coordinator, written, caller),
            deadline=_start_watchdog_deadline(req),
        )
    except FuturesTimeout:
        # The check stands aside: the read check after it must not inherit a
        # deadline the lookup spent, and degrade where it would have answered.
        req._watchdog_deadline = prior_deadline
        coordinator.increment_watchdog_timeout()
        logger.warning("pre-bash giver lookup timed out after %ss; answering without it", HANDLER_TIMEOUT_SEC)
        return _GiverShellCheck.UNVERIFIED
    except Exception as exc:
        _answer_handler_error(req, coordinator, exc, failed="pre-bash giver lookup")
        return _GiverShellCheck.ANSWERED
    if handed is None:
        return _GiverShellCheck.CLEAR
    path, record = handed
    effects = _AnswerEffects()

    def work() -> dict:
        return _giver_deny_response(
            coordinator, record, session_id=session_id, path=path, caller=caller,
            source=_PRE_BASH_GIVER_DENY_SOURCE, effects=effects,
        )

    _run_or_degrade(req, coordinator, work, effects=effects)
    return _GiverShellCheck.ANSWERED


def _with_giver_check_unverified(result: dict) -> dict:
    """``result`` as pre-bash answers it when its giver lookup timed out
    (#341). An admit says the check did not run: ``degraded: true`` and
    :data:`DEGRADED_FRESHNESS_ADVISORY`, appended after any stale warning or
    notice, or as context only on a bare admit. It decides nothing: the check
    that could have denied a giver's write did not run, so an ``allow`` the
    read check put on a stale warning is dropped -- in time that write is
    denied, and an admit that skipped Claude Code's own prompt for it would
    widen the decision (#337). A deny -- the strict-mode shell-read deny --
    goes out byte for byte. The admit test is the re-grounding seam's, which
    attaches after this."""
    if not _reground_qualifies(result):
        return result
    hso = result.get("hookSpecificOutput")
    if hso is not None:
        result = {**result, "hookSpecificOutput": {
            key: value for key, value in hso.items() if key != "permissionDecision"}}
    return {**_attach_pretooluse_context(result, DEGRADED_FRESHNESS_ADVISORY), "degraded": True}


def _tracked_writes(coordinator: CoordinatorHTTPServer, command: str) -> list[str]:
    """The tracked paths ``command`` writes, or none when the detector raises:
    a bug in the giver check must never take the read checks after it -- the
    strict-mode shell-read deny among them -- down with it."""
    name_of = file_requests(coordinator)
    try:
        # Both spellings of the root: the one the coordinator was given, and
        # the disk's, which a command may spell an absolute path with.
        return detect_tracked_writes(
            command,
            lambda path: is_tracked_request(coordinator, name_of(path)),
            root=(str(coordinator.coordinator_root), coordinator.canonical_root),
            key_of=lambda path: name_of(path).key,
        )
    except Exception:
        logger.warning("pre-bash write detection raised; answering without the giver check", exc_info=True)
        return []


def _first_write_handed_off_by(
    coordinator: CoordinatorHTTPServer, written: list[str], caller: UUID
) -> tuple[str, TransferRecord] | None:
    """The first of the ``written`` paths whose live transfer record names
    ``caller`` as giver, with that record, or ``None``. A read only: a path the
    registry does not know is looked up, never registered (a shell write must
    not seed an artifact the edit hooks would then treat as observed)."""
    for path in written:
        artifact_id = find_requested(coordinator, file_request(coordinator, path))
        if artifact_id is None:
            continue
        record = coordinator.service.live_handoff_given_by(artifact_id, caller)
        if record is not None:
            return path, record
    return None


def _handle_pre_grep(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /hooks/pre-grep — KTD-N H4 mitigation, Grep variant.

    Same threat model as ``/hooks/pre-bash`` but for the Grep tool:
    when the model uses Grep over a directory containing tracked
    artifacts, surface stale-read warnings for any artifacts the
    session has not freshened since peer commits.

    Request: ``{session_id, search_root}`` where ``search_root`` is
    the parent-repo-relative path Grep is scanning (== Grep tool's
    ``path`` arg, empty string for workspace root).

    Response shape mirrors /hooks/pre-bash.

    #238: the registry lookup that decides whether anything is tracked under
    the root runs on the request thread and waits for the registry lock only
    until the request's watchdog deadline, which it starts (or inherits from
    the caller-principal gate), so the lookup and everything after it -- the
    zero-tracked fast path's delivery, the work body -- share one
    ``HANDLER_TIMEOUT_SEC``. A lookup that runs out answers the
    "could not verify freshness" advisory (:data:`_DEFAULT_DEGRADED_RESPONSE`,
    as a timed-out work body does) having registered no session, recorded no
    heartbeat and left any pending re-grounding for the next request.
    """
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    search_root = body.get("search_root", "")

    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    # search_root may be "" (workspace root). If non-empty, apply path validator.
    if search_root != "":
        v = validate_path(search_root)
        if v is not None:
            req._json(400, {"error": v})
            return

    if _admit_caller(req, coordinator, _presented_caller(req, session_id, read_subagent_id(body))) is None:
        return
    # Find registry-known tracked artifacts under the search root.
    # SB-10 U4 (KTD6): advisory peek hoisted above the zero-tracked-
    # artifacts exit so a pending payload still reaches this admit.
    # #238: only this lookup is bounded here; the work body below
    # already runs under the watchdog, on what the lookup left of the deadline.
    try:
        with coordinator.registry.abort_guard(deadline=_start_watchdog_deadline(req)):
            tracked_paths = coordinator.registry.artifact_names_under_prefix(search_root)
    except RegistryLockTimeout:
        coordinator.increment_watchdog_timeout()
        logger.warning(
            "pre-grep could not take the registry lock within %ss; degrading",
            HANDLER_TIMEOUT_SEC,
        )
        req._json(200, _DEFAULT_DEGRADED_RESPONSE)
        return
    if not tracked_paths:
        _fast_path_json(req, coordinator, session_id, body, {"status": "fresh"})
        return

    agent_id = coordinator.register_session(session_id, read_subagent_id(body))
    now = monotonic_seconds()

    def work() -> dict:
        coordinator.service.record_heartbeat(agent_id=agent_id, now_tick=now)
        stale_summaries: list[dict] = []
        # v0.2 KTD-Q: track the first strict + stale path encountered so we
        # can emit strict-mode deny on the whole grep command. Mirrors pre-bash.
        strict_stale_first: dict | None = None
        regrants: list[tuple[UUID, str]] = []
        for path in tracked_paths:
            artifact_id = coordinator.registry.lookup_artifact_id_by_name(path)
            if artifact_id is None:
                continue  # registry-listed but raced away; skip
            agent_state = coordinator.registry.get_agent_state(artifact_id, agent_id)
            if agent_state is not None and agent_state != MESIState.INVALID:
                continue
            artifact = coordinator.registry.get_artifact(artifact_id)
            stale_summaries.append({
                "path": path,
                "current_version": artifact.version,
            })
            # A listed name is a stored row's own: no request spelled it.
            if (
                strict_stale_first is None
                and coordinator.policy.is_strict_mode(path, stored_file_policy(coordinator))
            ):
                last_writer_id = _last_writer_for(coordinator, artifact_id)
                last_writer_ts = (
                    _last_writer_unix_ts(coordinator, artifact_id) or _payloads.now_unix()
                )
                strict_stale_first = {
                    "path": path,
                    "current_version": artifact.version,
                    "prior_version_seen_by_session": _prior_version_observed(
                        coordinator, artifact_id, agent_id,
                        agent_state=agent_state,
                        current_version=artifact.version,
                    ),
                    "last_writer_session_id": last_writer_id or "<unknown>",
                    "last_writer_at_unix_ts": last_writer_ts,
                    "warning_generated_at_unix_ts": _payloads.now_unix(),
                    "hash_differs": False,
                }
            regrants.append((artifact_id, "post_stale_grep"))

        # No held paths: a Grep over a root does not read every file under it
        # -- see _apply_bash_grep_regrants.
        _apply_bash_grep_regrants(
            coordinator, agent_id, regrants,
            held=[], command_runs=strict_stale_first is None, tick=now,
        )

        # v0.2 KTD-Q strict-mode deny short-circuit. Same shape as pre-bash.
        if strict_stale_first is not None:
            denied_path = strict_stale_first["path"]

            def record_deny() -> None:
                coordinator.increment_stale_warning_emitted()
                # v0.2 Unit 4 telemetry — Grep does NOT contribute to the
                # route-around-via-bash counter (that's bash-specific by the
                # plan's KTD-J extension; Grep is a separate H4 surface).
                coordinator.increment_strict_mode_denial()
                coordinator.record_strict_deny(session_id, denied_path)
                if not _audit_log.append_strict_deny(
                    coordinator.coordinator_root,
                    agent_id=session_id, path=denied_path, tool="Grep",
                ):
                    coordinator.increment_audit_log_mode_drift()
            effects.defer(record_deny)
            summary_typed: _payloads.StaleSummary = strict_stale_first  # type: ignore[assignment]
            return {
                "hookSpecificOutput": _payloads.emit_strict_deny(
                    source="pre_grep_strict_deny", summary=summary_typed,
                ),
                "status": "stale",
                "stale_paths": [s["path"] for s in stale_summaries],
            }

        notices = _pop_notices_for_answer(
            coordinator, abort, agent_id, consume_limit=_PREEMPTION_PROSE_VERBATIM_CAP
        )

        if not stale_summaries and not notices:
            return {"status": "fresh"}

        parts: list[str] = []
        if notices:
            parts.append(_build_preemption_text(coordinator, notices))
        if stale_summaries:
            paths_str = ", ".join(
                f"{s['path']} (current v{s['current_version']})"
                for s in stale_summaries
            )
            parts.append(
                f"⚠ Grep search over tracked artifacts your session has "
                f"not freshened since peer commits: {paths_str}. The "
                f"results may reflect outdated content. Consider re-reading "
                f"via Read before acting on Grep output."
            )

        resp: dict[str, Any] = {
            "hookSpecificOutput": _payloads.emit_allow(
                source="pre_grep_stale_warn",
                additional_context="\n\n".join(parts),
            ),
        }
        if stale_summaries:
            resp["status"] = "stale"
            resp["stale_paths"] = [s["path"] for s in stale_summaries]
            # KTD-J (Unit 8): one increment per stale pre-grep response.
            coordinator.increment_stale_warning_emitted()
        else:
            resp["status"] = "fresh"
        return resp

    def work_with_reground() -> dict:
        # SB-10 U4 (KTD6): allow-attach seam — after the strict-deny
        # decision inside work(); notices/stale prose render first. The
        # abort token rides along so a timed-out request never consumes
        # the compact-pending flag.
        return _deliver_pending_reground(
            coordinator, session_id, body, work(), abort=abort
        )

    # A6: pre-grep never threaded an abort into its grants — its SHARED
    # re-grants are idempotent, and a late one still lands. The token serves
    # the two pops that are NOT idempotent, the notice drain (#339) and the
    # re-grounding delivery: a zombie that outlives the degraded response
    # must not consume what the next live admit delivers.
    effects = _AnswerEffects()
    abort = effects.abort
    _run_or_degrade(req, coordinator, work_with_reground, effects=effects)


# ----------------------------------------------------------------------
# Snapshot-session endpoints (SB-17 / TX-1, Unit 8 — R7 / R9 / R10a)
# ----------------------------------------------------------------------
#
# Four ADDITIVE routes — registered in the central ``_ROUTES`` table so they
# ride the SAME ``verify_bearer`` + ``verify_host`` seam every other endpoint
# uses (the dispatcher applies auth before any handler runs; there is NO
# parallel router). All four derive the CALLER/OWNER identity from the request
# body's ``session_id`` via :func:`session_to_agent_id` — the same derivation the
# hook endpoints use. That ``session_id`` is caller-asserted and validated for
# UUID shape only: the dispatcher authenticates the workspace bearer, not the
# caller, so the owner is whichever identity the request NAMES. (A caller
# principal, minted by ``POST /principal/claim``, is what a route can check the
# named identity against — plan U4; which routes require it is U6.) What the
# lock guarantees is narrower: no OTHER client-supplied identity field sets the
# owner. This is the R9 server-capture boundary lock:
#
#   * ``begin_session`` captures the cut SERVER-SIDE; the client cannot supply a
#     cut / pinned versions.
#   * ``/session/read`` and ``/session/commit`` carry ONLY the ``session_token``
#     (+ artifact path / content). Any client-supplied ``cut`` / ``pinned_*`` /
#     ``owner`` / ``caller`` field is IGNORED — the server reads the pinned cut
#     from the registry by token and derives the owner from the request's
#     ``session_id``. A forged / replayed token CANNOT forge or bypass the server-side
#     capture: a token with no live cut fails closed (``session_invalidated`` /
#     ``session_not_found``), and a foreign caller raises ``SessionInvalidated``.
#   * The day a client legitimately carries the cut is CROSS-HOST — out of scope
#     here; the boundary-lock test FAILS if anyone wires a client-carried cut in.


def _session_owner_from_request(
    coordinator: CoordinatorHTTPServer, session_id: str
) -> UUID:
    """Derive the session OWNER/CALLER identity from the request's
    ``session_id`` (R9 / R13), via the SAME :func:`session_to_agent_id`
    derivation the hook endpoints use through ``register_session``.

    The ``session_id`` is body-supplied and caller-asserted — validated for UUID
    shape only, never authenticated: the bearer authenticates the workspace,
    not the caller, so this returns whichever identity the request names. The
    guarantee is narrower than "the identity comes from auth": no client-supplied
    ``owner``/``caller`` field is ever consulted. Checking the named identity
    against its caller principal is :meth:`PresentedCaller.attributed_agent_id`
    (plan U4); which routes require that check is U6. Also registers the session
    so status/name lookups stay consistent with the hook surface."""
    return coordinator.register_session(session_id)


def _resolve_read_set(
    coordinator: CoordinatorHTTPServer, names: list[RequestName]
) -> list[UUID]:
    """Resolve the read set's names to artifact UUIDs, seeding a v1
    row (first observation, mirroring ``/hooks/pre-read``) for any name
    not yet known. Non-mutating w.r.t. coherence STATE for already-known
    artifacts (it only looks them up); a first-observation seed registers the
    artifact row exactly as pre-read does. The returned id order matches the
    input order so the begin handler can render a path-keyed cut; two
    spellings of one file resolve to one id, as a name sent twice does."""
    ids: list[UUID] = []
    for name in names:
        artifact_id = find_requested(coordinator, name)
        if artifact_id is None:
            artifact_id = resolve_requested(coordinator, name, "")
        ids.append(artifact_id)
    return ids


def _cut_by_requested_name(
    names: list[RequestName], ids: list[UUID], cut: Mapping[UUID, int]
) -> dict[str, int]:
    """The pinned cut keyed by the names the request sent (the client speaks
    paths; artifact UUIDs stay server-internal). Every spelling is a key of
    its own, even two spellings of one file pinned once, because the client
    looks each name up in the cut by the bytes it sent. A cut holds every id
    of the read set: a capture missing one is rejected whole."""
    return {name.requested: cut[aid] for name, aid in zip(names, ids)}


def _new_files_answer(
    coordinator: CoordinatorHTTPServer, names: list[RequestName], ids: list[UUID], asked: frozenset[str]
) -> dict[str, dict[str, str]]:
    """What the coordinator knows of the paths the opener expects to be new, or
    nothing when it named none. Looked up before the session is opened, so that a
    failure here leaves none open, and only advice: the commit decides
    (:mod:`~ccs.adapters.claude_code.new_files_wire`)."""
    if not asked:
        return {}
    return {NEW_FILES_KEY: {
        name.requested: file_state(
            coordinator.registry.get_artifact(artifact_id), is_tracked=is_tracked_request(coordinator, name))
        for name, artifact_id in zip(names, ids)
        if name.requested in asked
    }}


def _handle_session_begin(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /session/begin — open a consistent multi-artifact snapshot session.

    Request: ``{session_id, read_set: [<repo-rel path>, ...]}``, and optionally
    ``must_be_new``, the paths of the read set the caller means to create.

    The CALLER/OWNER is derived from the caller-asserted ``session_id``
    (R9/R13) — the client does NOT supply a separate owner field. The server
    resolves each read-set PATH to an artifact id (seeding first-observations
    like pre-read), captures the cut
    via ``service.begin_session``, and returns the server-minted
    ``session_token`` plus the INSPECTABLE path-keyed cut. The bytes are never
    captured here (version-map only); ``retain_versions`` tells the client which
    serve branch a later ``/session/read`` resolves.

    Responses:
      - WIN → ``{ok: true, session_token, cut: {path: version}, coordinator_epoch,
        retain_versions}``, with ``new_files: {path: "new" | "recorded" |
        "untracked"}`` for the paths of ``must_be_new``
      - typed rejection (unknown id / caps) → ``{ok: false, reason, ...}``
      - watchdog timeout → ``{ok: true, degraded: true}`` with no token; a
        late body still waiting for the registry lock stops there before
        opening a session (#340), and one already past it can still open
        one, which the liveness sweep reaps
    """
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    read_set = body.get("read_set")
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    if not isinstance(read_set, list) or not all(isinstance(p, str) for p in read_set):
        req._json(400, {"error": "read_set must be a list of repo-relative path strings"})
        return
    if len(read_set) > MAX_SESSION_READ_SET_PATHS:
        req._json(400, {"error": f"read_set exceeds {MAX_SESSION_READ_SET_PATHS} paths"})
        return
    for path in read_set:
        path_err = validate_path(path)
        if path_err:
            req._json(400, {"error": path_err})
            return
    new_paths = read_new_paths(body, read_set)
    if isinstance(new_paths, str):
        req._json(400, {"error": new_paths})
        return
    names = [file_request(coordinator, path) for path in read_set]

    # OWNER derived from the caller-asserted session_id, never an owner field (R9/R13).
    if _admit_caller(req, coordinator, _presented_caller(req, session_id)) is None:
        return
    owner = _session_owner_from_request(coordinator, session_id)
    now = monotonic_seconds()

    def work() -> dict:
        read_set_ids = _resolve_read_set(coordinator, names)
        new_files = _new_files_answer(coordinator, names, read_set_ids, new_paths)
        result = coordinator.service.begin_session(
            read_set=read_set_ids, owner=owner, created_at_tick=now, abort=abort,
        )
        if isinstance(result, VersionedReadRejection):
            # Typed cap / unknown-id rejection — NO session opened, no pins.
            return {"ok": False, "reason": result.reason}
        assert isinstance(result, SnapshotSession)
        # Content-free audit (R10a): begin event with ids + pinned versions.
        _session_audit.append_session_begin(
            coordinator.coordinator_root,
            session_token=result.session_token,
            cut=result.cut,
        )
        return {
            "ok": True,
            "session_token": result.session_token,
            "cut": _cut_by_requested_name(names, read_set_ids, result.cut),
            "coordinator_epoch": result.coordinator_epoch,
            "retain_versions": result.retain_versions,
            **new_files,
        }

    # A6 (#340): a begin answered degraded carries no token, so its late body
    # must not open a session: one still waiting for the registry lock aborts
    # there. One already past the lock when the deadline passes still opens
    # its session, and the liveness sweep reaps it.
    abort = WatchdogAbort()
    _run_or_degrade(req, coordinator, work, degraded_response=_OK_DEGRADED_RESPONSE, abort=abort)


def _session_read_content_fields(content: bytes | str) -> dict:
    """Render a pinned body for the /session/read response so the client can
    verify the hash CLIENT-SIDE (finding F5).

    A lossy ``decode("utf-8", "replace")`` corrupted non-UTF-8 bodies — the
    replacement chars made the client's hash unable to match the pinned
    ``content_hash``. So: serve valid-UTF-8 (incl. all text) as a plain
    ``content`` string (the unchanged, byte-stable wire shape), and EXACT-encode
    non-UTF-8 bytes as base64 under an explicit ``content_encoding: "base64"``
    flag (``content_b64``) so the round-trip is lossless. ``str`` content (the
    in-memory registry's stored text) serves directly."""
    if isinstance(content, bytes):
        try:
            return {"content": content.decode("utf-8")}
        except UnicodeDecodeError:
            return {
                "content_b64": base64.b64encode(content).decode("ascii"),
                "content_encoding": "base64",
            }
    return {"content": content}


def _handle_session_read(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /session/read — serve an artifact's PINNED version from a session.

    Request: ``{session_id, session_token, path}``.

    R9 boundary lock: the request carries ONLY the ``session_token`` + ``path``
    — NO client-supplied cut / pinned version / owner. The server reads the
    pinned version from the registry by token and derives the caller from the
    caller-asserted ``session_id``. A forged/replayed token or a foreign caller
    cannot forge or bypass the server-side capture.

    Responses:
      - coordinator-held pinned bytes (LAZY branch) → ``{ok: true, served:
        "content", version, content, coordinator_epoch}``. Non-UTF-8 bytes are
        served losslessly as ``{..., content_b64, content_encoding: "base64"}``
        instead of a (lossy) ``content`` string, so the client hash round-trips.
      - bytes live in the data plane (EAGER branch) → ``{ok: true, served:
        "data_plane_deferred", version, content_hash, coordinator_epoch}``
      - typed rejection (no valid pin) → ``{ok: false, reason, coordinator_epoch}``
      - foreign caller / dead session → ``{ok: false, reason: "session_invalidated"}``
    """
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    session_token = body.get("session_token")
    path = body.get("path", "")
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    if not isinstance(session_token, str) or not session_token:
        req._json(400, {"error": "missing or invalid session_token"})
        return
    path_err = validate_path(path)
    if path_err:
        req._json(400, {"error": path_err})
        return
    name = file_request(coordinator, path)

    if _admit_caller(req, coordinator, _presented_caller(req, session_id)) is None:
        return
    caller = _session_owner_from_request(coordinator, session_id)

    def work() -> dict:
        artifact_id = find_requested(coordinator, name)
        if artifact_id is None:
            # Unknown path → cannot be in any cut. Mirror the service's
            # not-in-cut signal rather than seeding a row a read can't serve.
            return {"ok": False, "reason": "artifact_not_in_cut"}
        try:
            result = coordinator.service.session_read(
                session_token, artifact_id, caller=caller,
            )
        except SessionInvalidated as exc:
            # Foreign caller / fenced-off session — fail closed. Content-free
            # invalidate audit (R10a).
            _session_audit.append_session_invalidate(
                coordinator.coordinator_root,
                session_token=session_token, reason=exc.reason,
            )
            return {"ok": False, "reason": exc.reason}
        if isinstance(result, VersionedContent):
            resp = {
                "ok": True,
                "served": "content",
                "version": result.version,
                "coordinator_epoch": result.coordinator_epoch,
            }
            resp.update(_session_read_content_fields(result.content))
            return resp
        if isinstance(result, DataPlaneDeferredRead):
            return {
                "ok": True,
                "served": "data_plane_deferred",
                "version": result.version,
                "content_hash": result.content_hash,
                "coordinator_epoch": result.coordinator_epoch,
            }
        assert isinstance(result, SessionReadRejection)
        if result.reason == SESSION_INVALIDATED_REASON:
            _session_audit.append_session_invalidate(
                coordinator.coordinator_root,
                session_token=session_token, reason=result.reason,
            )
        return {
            "ok": False,
            "reason": result.reason,
            "coordinator_epoch": result.coordinator_epoch,
        }

    _run_or_degrade(req, coordinator, work, degraded_response=_OK_DEGRADED_RESPONSE)


def _handle_session_commit(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /session/commit — single-artifact OCC commit against the pinned base.

    Request: ``{session_id, session_token, path, content}``, and optionally
    ``epoch_token``, which the Postgres registry compares and the SQLite and
    in-memory ones do not.

    Boundary lock: beside that, the request carries ONLY ``session_token`` +
    ``path`` + ``content`` — NO client-supplied cut / pinned version / expected_version /
    owner. The pinned ``expected_version`` is read SERVER-SIDE from the cut
    (``service.session_commit`` sources it from ``cut[artifact_id]``); a client
    cannot drive the CAS with a forged comparand. The caller is derived from the
    caller-asserted ``session_id``.

    Responses (preserving the shipped ``commit_cas`` taxonomy):
      - WIN → ``{ok: true, version: N+1, coordinator_epoch}``
      - retry-eligible ``ConflictDetail`` (HELD) → ``{ok: false, reason, current_version}``,
        plus ``captured_generation`` and ``owner_generation`` only when the committer
        has a recorded claim, and ``epochs`` when ``reason`` is ``epoch_stale`` or
        ``epoch_required``
      - typed validation rejection → ``{ok: false, reason, coordinator_epoch}``
      - corruption / foreign caller / dead session → ``{ok: false, reason}`` (raised
        ``CoherenceError`` / ``SessionInvalidated`` mapped to a fail-closed body)
    """
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    session_token = body.get("session_token")
    path = body.get("path", "")
    content = body.get("content")
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    if not isinstance(session_token, str) or not session_token:
        req._json(400, {"error": "missing or invalid session_token"})
        return
    path_err = validate_path(path)
    if path_err:
        req._json(400, {"error": path_err})
        return
    if not isinstance(content, str):
        req._json(400, {"error": "content must be a string"})
        return
    epoch_claim = read_epoch_claim(body, required=coordinator.requires_epoch_token)
    if isinstance(epoch_claim, str):
        req._json(400, {"error": epoch_claim})
        return
    name = file_request(coordinator, path)

    if _admit_caller(req, coordinator, _presented_caller(req, session_id)) is None:
        return
    caller = _session_owner_from_request(coordinator, session_id)
    now = monotonic_seconds()

    def work() -> dict:
        # Before the work: an answer never carries an epoch read after it.
        epoch = coordinator.registry.coordinator_epoch
        artifact_id = find_requested(coordinator, name)
        if artifact_id is None:
            return {"ok": False, "reason": "artifact_not_in_cut"}
        # Read the pinned base BEFORE the commit so the content-free audit can
        # record (pinned_version, committed_version) on a WIN. Server-side only.
        cut = coordinator.registry.get_session_cut(session_token)
        pinned_version = cut.get(artifact_id) if cut else None
        try:
            result = coordinator.service.session_commit(
                session_token, artifact_id, content, caller=caller, issued_at_tick=now,
                abort=abort, epoch_claim=epoch_claim,
            )
        except GiverFenced as exc:
            # The session owner is the caller identity the fence keys on
            # (#185); ahead of the generic arm, which answers prose.
            return _giver_fenced_body(exc)
        except _EPOCH_REFUSALS as exc:
            return _epoch_refused_body(exc)
        except SessionInvalidated as exc:
            _session_audit.append_session_invalidate(
                coordinator.coordinator_root,
                session_token=session_token, reason=exc.reason,
            )
            return {"ok": False, "reason": exc.reason}
        except _OUTCOME_UNKNOWN_STORE_FAULTS:
            # Outcome unknown, never the generic arm's corruption answer.
            raise
        except CoherenceError as exc:
            # Corruption (expected_version > current) — non-retryable. The
            # client raises on this {ok: false, reason} body.
            return {"ok": False, "reason": str(exc)}
        if isinstance(result, ConflictDetail):
            # HELD: nothing mutated. Byte-stable typed conflict the client maps
            # to "open a new session + re-read + retry".
            return {"ok": False, **_conflict_fields(result)}
        if isinstance(result, SessionCommitRejection):
            if result.reason == SESSION_INVALIDATED_REASON:
                _session_audit.append_session_invalidate(
                    coordinator.coordinator_root,
                    session_token=session_token, reason=result.reason,
                )
            return {
                "ok": False,
                "reason": result.reason,
                "coordinator_epoch": result.coordinator_epoch,
            }
        updated, _signals = result
        # Content-free commit audit (R10a): ids + versions, no body / no hash.
        _session_audit.append_session_commit(
            coordinator.coordinator_root,
            session_token=session_token,
            artifact_id=artifact_id,
            pinned_version=pinned_version if pinned_version is not None else updated.version - 1,
            committed_version=updated.version,
        )
        return {
            "ok": True,
            "version": updated.version,
            "coordinator_epoch": epoch,
        }

    # Fail-closed degrade: a timed-out session.commit must NOT read as success
    # (mirror the OCC commit endpoint — a degraded commit is a definite reject).
    abort = WatchdogAbort()
    _run_or_degrade(req, coordinator, work, degraded_response=_OCC_DEGRADED_RESPONSE, abort=abort)


def _names_repeat(names: list[RequestName]) -> bool:
    """Whether two of a request's names reach one row: the same bytes twice,
    or two spellings of one file, which share its key."""
    return len({name.key for name in names}) != len(names)


def _handle_session_commit_all(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /session/commit_all — atomic multi-artifact publish against the cut.

    Request: ``{session_id, session_token, writes: [{path, content}, ...]}``,
    and optionally one ``epoch_token`` for the whole batch, as in
    ``/session/commit``. A write may carry ``must_be_new: true``: the batch is
    then refused, that member as ``version_mismatch``, once content has been
    recorded for its file.

    The batch analog of ``/session/commit``: all-or-nothing over the write-set —
    either every member advances or none do, and a torn batch is never
    observable. Same boundary lock: beside that, the request carries ONLY
    ``session_token`` + a list of ``{path, content}`` — NO client-supplied cut / expected_version /
    owner. Each member's ``expected_version`` is read SERVER-SIDE from the pinned
    cut (``service.session_commit_all`` sources it from ``cut[artifact_id]``), so
    a client cannot drive any member's CAS with a forged comparand. The caller is
    derived from the caller-asserted ``session_id``.

    Responses (the batch generalization of ``/session/commit``):
      - WIN → ``{ok: true, versions: {path: N+1, ...}, coordinator_epoch}``
      - retry-eligible batch conflict (HELD, nothing mutated) → ``{ok: false,
        reason: "conflict", per_artifact: {path: {reason, current_version}}}``; a
        member whose committer has a recorded claim also carries
        ``captured_generation`` and ``owner_generation``
      - typed session rejection → ``{ok: false, reason, coordinator_epoch}``
      - corruption / foreign caller / dead session → ``{ok: false, reason}``
    """
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    session_token = body.get("session_token")
    writes = body.get("writes")
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    if not isinstance(session_token, str) or not session_token:
        req._json(400, {"error": "missing or invalid session_token"})
        return
    if not isinstance(writes, list) or not writes:
        req._json(400, {"error": "writes must be a non-empty list of {path, content}"})
        return
    if len(writes) > MAX_SESSION_READ_SET_PATHS:
        req._json(400, {"error": f"writes exceeds {MAX_SESSION_READ_SET_PATHS} paths"})
        return
    names: list[RequestName] = []
    contents: list[str] = []
    new_marks: list[bool] = []
    for item in writes:
        if not isinstance(item, dict):
            req._json(400, {"error": "each write must be a {path, content} object"})
            return
        path = item.get("path", "")
        content = item.get("content")
        path_err = validate_path(path)
        if path_err:
            req._json(400, {"error": path_err})
            return
        if not isinstance(content, str):
            req._json(400, {"error": "content must be a string"})
            return
        new_mark = read_new_mark(item)
        if isinstance(new_mark, str):
            req._json(400, {"error": new_mark})
            return
        names.append(file_request(coordinator, path))
        contents.append(content)
        new_marks.append(new_mark)
    # A duplicate path would collapse in the id-keyed map — reject it up front so
    # a silently-dropped member can't turn an all-or-nothing batch into a partial.
    # Two spellings of one file reach one row, so they repeat by key.
    if _names_repeat(names):
        req._json(400, {"error": "writes contains duplicate paths"})
        return
    epoch_claim = read_epoch_claim(body, required=coordinator.requires_epoch_token)
    if isinstance(epoch_claim, str):
        req._json(400, {"error": epoch_claim})
        return

    if _admit_caller(req, coordinator, _presented_caller(req, session_id)) is None:
        return
    caller = _session_owner_from_request(coordinator, session_id)
    now = monotonic_seconds()

    def work() -> dict:
        # Before the work: an answer never carries an epoch read after it.
        epoch = coordinator.registry.coordinator_epoch
        # Resolve every path -> artifact id. An unknown path can be in no cut, so
        # the WHOLE batch is refused (all-or-nothing) — mirror session_commit's
        # not-in-cut signal rather than seeding a row a commit can't source.
        path_by_id: dict[UUID, str] = {}
        name_by_id: dict[UUID, RequestName] = {}
        writes_map: dict[UUID, tuple[str, int | None]] = {}
        must_be_new: set[UUID] = set()
        for name, content, new_mark in zip(names, contents, new_marks):
            artifact_id = find_requested(coordinator, name)
            if artifact_id is None:
                return {"ok": False, "reason": "artifact_not_in_cut"}
            path_by_id[artifact_id] = name.requested
            name_by_id[artifact_id] = name
            writes_map[artifact_id] = (content, None)
            if new_mark:
                must_be_new.add(artifact_id)
        # Pinned bases read BEFORE the commit for the content-free WIN audit.
        cut = coordinator.registry.get_session_cut(session_token)
        # #670: the client writes every member's bytes after the win, so the
        # win marks each member, looked at first, as the compare-and-swap
        # route marks its file. The committer is the caller, never the
        # token-derived last writer.
        landing_claims = _landing_claims(coordinator, name_by_id, caller)
        try:
            result = coordinator.service.session_commit_all(
                session_token, writes_map, caller=caller, issued_at_tick=now,
                abort=abort, landing_claims=landing_claims, epoch_claim=epoch_claim,
                must_be_new=must_be_new,
            )
        except GiverFenced as exc:
            # One handed-off member refuses the whole batch (#185); the
            # body names which, ahead of the generic arm's prose.
            return _giver_fenced_body(exc, path=path_by_id.get(exc.artifact_id))
        except _EPOCH_REFUSALS as exc:
            # About the one token the batch carries, so no member is named.
            return _epoch_refused_body(exc)
        except SessionInvalidated as exc:
            _session_audit.append_session_invalidate(
                coordinator.coordinator_root,
                session_token=session_token, reason=exc.reason,
            )
            return {"ok": False, "reason": exc.reason}
        except _OUTCOME_UNKNOWN_STORE_FAULTS:
            # Outcome unknown, never the generic arm's corruption answer.
            raise
        except CoherenceError as exc:
            # Corruption (a member's expected_version > current) — non-retryable.
            return {"ok": False, "reason": str(exc)}
        if isinstance(result, MultiCommitConflict):
            # HELD: nothing mutated. Byte-stable typed per-member conflicts the
            # client maps to "open a new session + re-read + retry".
            return {
                "ok": False,
                "reason": "conflict",
                "per_artifact": {
                    path_by_id[aid]: _conflict_fields(detail) for aid, detail in result.per_artifact.items()
                },
            }
        if isinstance(result, SessionCommitRejection):
            if result.reason == SESSION_INVALIDATED_REASON:
                _session_audit.append_session_invalidate(
                    coordinator.coordinator_root,
                    session_token=session_token, reason=result.reason,
                )
            return {
                "ok": False,
                "reason": result.reason,
                "coordinator_epoch": result.coordinator_epoch,
            }
        updated, _signals = result
        # Content-free per-member commit audit (R10a): ids + versions, no body.
        versions_by_path: dict[str, int] = {}
        for aid, new_version in updated.versions.items():
            pinned = cut.get(aid) if cut else None
            _session_audit.append_session_commit(
                coordinator.coordinator_root,
                session_token=session_token,
                artifact_id=aid,
                pinned_version=pinned if pinned is not None else new_version - 1,
                committed_version=new_version,
            )
            versions_by_path[path_by_id[aid]] = new_version
        return {
            "ok": True,
            "versions": versions_by_path,
            "coordinator_epoch": epoch,
        }

    # Fail-closed degrade: a timed-out batch commit must NOT read as success —
    # same posture as /session/commit (a degraded commit is a definite reject).
    abort = WatchdogAbort()
    _run_or_degrade(req, coordinator, work, degraded_response=_OCC_DEGRADED_RESPONSE, abort=abort)


def _handle_session_heartbeat(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /session/heartbeat — refresh a session's heartbeat lease (R4).

    Request: ``{session_id, session_token}``.

    The OWNER is derived from the caller-asserted ``session_id`` — a request
    naming a different session cannot keep another agent's session alive (the
    service enforces the timing-safe owner-binding and returns False on
    mismatch; the response does NOT reveal whether the token exists).
    ``{ok: true, refreshed: bool}``.
    """
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    session_token = body.get("session_token")
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    if not isinstance(session_token, str) or not session_token:
        req._json(400, {"error": "missing or invalid session_token"})
        return

    if _admit_caller(req, coordinator, _presented_caller(req, session_id)) is None:
        return
    owner = _session_owner_from_request(coordinator, session_id)
    now = monotonic_seconds()

    def work() -> dict:
        refreshed = coordinator.service.record_session_heartbeat(
            session_token=session_token, owner=owner, now_tick=now,
        )
        return {"ok": True, "refreshed": refreshed}

    _run_or_degrade(req, coordinator, work, degraded_response=_OK_DEGRADED_RESPONSE)


# ----------------------------------------------------------------------
# Caller-principal mint (coordinator caller principal plan, U4)
# ----------------------------------------------------------------------
#
# The coordinator authenticates the WORKSPACE bearer, not the caller: the
# acting identity every route reads is the body-supplied ``session_id``. The
# mint binds a coordinator-issued caller principal to that identity on its
# first claim, so a route can later check a request naming the identity
# against it. Accident-resistance and attributability under same-OS-user
# cooperative trust: a process that can read ``.coherence/`` can read whatever
# a hook client stores there. Which routes REQUIRE the principal is U6's
# posture table, not this route's concern.

_PRINCIPAL_CLAIM_DEGRADED_RESPONSE: dict = {
    "ok": False,
    "degraded": True,
    "reason": "claim_unconfirmed",
}
"""Fail-closed degrade envelope for ``POST /principal/claim``: a timed-out claim
must NOT read as success and carries no principal. The watchdog abort fails a
late bind closed at the registry lock; if one lands anyway, the claimant
recovers it by retrying with the SAME mint nonce (R20)."""


def _handle_principal_claim(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /principal/claim — bind a caller principal to the acting identity
    on its first claim, or hand it back to a retry of that claim (U4 / R1, R2,
    R5, R20).

    Request: ``{session_id, mint_nonce}``. ``mint_nonce`` is generated by the
    claimant and persisted BEFORE this call (KTD11); it is the only thing that
    tells a retry of a claim whose response was lost from a second claimant.

    Responses:
      - bound → ``{ok: true, principal}`` — the ONLY response a principal ever
        crosses the wire in (R5). A retry presenting the same nonce gets the
        same principal.
      - identity already bound under a different nonce → ``{ok: false, reason:
        "caller_principal_claimed", detail}`` — the claimant does not become
        the identity (R2). Never a hold.
      - malformed ``session_id`` / ``mint_nonce`` → HTTP 400 naming the field.
      - watchdog degrade → :data:`_PRINCIPAL_CLAIM_DEGRADED_RESPONSE`.
    """
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    mint_nonce = body.get("mint_nonce")
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    nonce_err = mint_nonce_problem(mint_nonce)
    if nonce_err:
        req._json(400, {"error": nonce_err})
        return
    if _admit_caller(req, coordinator, _presented_caller(req, session_id)) is None:
        return
    identity = caller_principal_identity(session_id)

    def work() -> dict:
        try:
            principal = coordinator.service.claim_caller_principal(
                identity=identity, mint_nonce=mint_nonce, abort=abort,
            )
        except CallerPrincipalRefused as exc:
            return _typed_reason_response(exc)
        return {"ok": True, "principal": principal}

    abort = WatchdogAbort()
    _run_or_degrade(
        req, coordinator, work, degraded_response=_PRINCIPAL_CLAIM_DEGRADED_RESPONSE, abort=abort
    )


# ----------------------------------------------------------------------
# Targeted grant handoff (#185)
# ----------------------------------------------------------------------
#
# A session done with a path hands it to a named successor: the four verbs
# below, and what a handoff changes on the routes that already exist -- the
# giver's typed refusal on every write route, the per-grant answer of a
# release that is not a clean success, and the structured ``handoff`` key on
# the pre-read, pre-edit, post-edit and compare-and-swap bodies while a record
# exists. The service decides everything; these helpers only render it.
#
# PYTHON-ONLY, like the effect fence and the mint: the Node backend answers
# the four routes 404, and every body it mirrors stays byte-identical whenever
# no transfer record exists. A clean release keeps today's bytes.
#
# Identity: the giver, the successor and the record are SESSION-level agent
# ids -- ``caller_principal_identity(session_id)`` -- while the grant given up
# is the one the presented composite holds. Every route that reaches a
# write path passes that session-level identity to the service as ``caller``.
#
# Every id below is rendered ``str(uuid)``, the hyphenated spelling ``/status``
# lists agent ids in. A successor may be NAMED in either published spelling
# (:func:`parse_agent_id`).

MAX_TRANSFER_GRANTS = MAX_SESSION_READ_SET_PATHS
"""Cap on the grants one transfer names: the snapshot read-set's and the batch
publish's bound, for the same defense-in-depth reason."""

#: The caller's role in a record, as the ``handoff`` key's ``role`` says it.
#: Wire values, defined once beside the prose that renders each role.
_HANDOFF_ROLE_GIVER = _payloads.HANDOFF_ROLE_GIVER
_HANDOFF_ROLE_SUCCESSOR = _payloads.HANDOFF_ROLE_SUCCESSOR
_HANDOFF_ROLE_BYSTANDER = _payloads.HANDOFF_ROLE_BYSTANDER

#: Why a grant a release answer reports is no longer held. Wire values:
#: add, never rename. ``release`` is this request's own release, recorded under
#: the ``invalidate`` trigger as before; ``handoff`` is a grant its holder
#: handed to a successor earlier, which this request did not touch.
_GRANT_CAUSE_RELEASE = "release"
_GRANT_CAUSE_HANDOFF = "handoff"

_HANDOFF_IN_FLIGHT_DETAIL = (
    "another session's handoff of this path is live; it ends when its "
    "successor declines, its giver withdraws, or any session writes the path"
)
"""Static text beside a ``handoff_in_flight`` refusal, which also names the
pending giver and successor. No id, path or timestamp: byte-stable."""

_HANDOFF_TRANSFER_DEGRADED_RESPONSE: dict = {
    "ok": False,
    "degraded": True,
    "reason": HANDOFF_TRANSFER_UNCONFIRMED_REASON,
}
"""What ``/handoff/transfer`` answers when the watchdog cuts it short, whether
its caller-principal gate or its work body timed out: failed and UNCONFIRMED,
never a success. It names no grant: the transfer is all-or-nothing and
checks the watchdog abort once, when its registry hold is won, so a body cut
short while waiting lands nothing and one cut short inside the hold lands
every admitted path -- every grant is equally unconfirmed either way, and one
static body is what the gate's table can hold."""

_HANDOFF_ACCEPT_DEGRADED_RESPONSE: dict = {
    "ok": False,
    "degraded": True,
    "reason": HANDOFF_ACCEPT_UNCONFIRMED_REASON,
}
"""``/handoff/accept`` cut short by the watchdog: failed and unconfirmed.
A late body aborts at the registry lock, so the record is left as it was."""

_HANDOFF_DECLINE_DEGRADED_RESPONSE: dict = {
    "ok": False,
    "degraded": True,
    "reason": HANDOFF_DECLINE_UNCONFIRMED_REASON,
}
"""``/handoff/decline`` cut short by the watchdog: failed and unconfirmed."""

_HANDOFF_WITHDRAW_DEGRADED_RESPONSE: dict = {
    "ok": False,
    "degraded": True,
    "reason": HANDOFF_WITHDRAW_UNCONFIRMED_REASON,
}
"""``/handoff/withdraw`` cut short by the watchdog: failed and unconfirmed."""


def _giver_fenced_body(
    fence: GiverFenced | TransferRecord, *, path: str | None = None
) -> dict:
    """A fenced giver's refusal on a write route (#185): the typed reason
    with the successor and the version at transfer as top-level fields, so a
    client classifies it by ``reason`` and never by prose. ``path`` names the
    refused member of a multi-member write. ``fence`` is the raised
    :class:`GiverFenced`, or the live record a handler read the fence from:
    both carry the two facts, so no handler builds an exception to carry them.

    The hook routes add their envelope beside it: the pre-edit deny
    (:func:`_giver_deny_response`) and the post-edit handoff arm
    (:func:`_giver_commit_refused_body`). The compare-and-swap and snapshot
    routes answer it bare, and the giver's failed-edit report
    (:func:`_handed_off_release`) adds its per-grant list."""
    body: dict = {"ok": False, "reason": GIVER_FENCED_REASON}
    if path is not None:
        body["path"] = path
    body["successor"] = str(fence.successor)
    body["version_at_transfer"] = fence.version_at_transfer
    return body


_PRE_EDIT_GIVER_DENY_SOURCE = "pre_edit_handoff_giver_deny"
_PRE_BASH_GIVER_DENY_SOURCE = "pre_bash_handoff_giver_deny"
"""The routes' labels for the giver's deny (pre-bash answers it for a shell
write). Neither reaches a wire byte: both routes answer the same deny."""


def _giver_deny_response(
    coordinator: CoordinatorHTTPServer,
    fence: GiverFenced | TransferRecord,
    *,
    session_id: str,
    path: str,
    caller: UUID,
    source: str,
    effects: _AnswerEffects,
) -> dict:
    """The giver's pre-edit deny: the typed reason at the top
    level, the third byte-stable template in the deny envelope beside it, and
    the path's ``handoff`` key -- a deny's body is fixed by its emitter, so
    the key is attached here rather than by the route's wrapper. Pre-bash
    answers the same bytes for a shell write; ``source`` names the route and
    reaches no byte of the body.

    Bookkeeping copied from the strict block, minus what does not fit: the
    giver-deny counter only (this deny is neither a strict-mode nor a
    stale-view deny, and it fires in warn mode), the route-around detector's
    map so a shell read routing around it is counted, and no audit line (the
    strict appender would label it a strict deny with a raw session id).

    The bookkeeping is queued on ``effects``, recorded only when this deny is
    the answer sent (#236): a giver answered on a timeout is admitted, and must
    not be counted as denied."""
    def record_deny() -> None:
        coordinator.increment_handoff_giver_denial()
        coordinator.record_strict_deny(session_id, path)
    body = {
        **_giver_fenced_body(fence),
        "hookSpecificOutput": _payloads.emit_handoff_giver_deny(
            source=source,
            path=path,
            successor_id=str(fence.successor),
            version_at_transfer=fence.version_at_transfer,
        ),
    }
    answer = _attach_handoff_key(coordinator, body, path=path, caller=caller)
    effects.defer(record_deny)
    return answer


def _giver_commit_refused_body(exc: GiverFenced, *, path: str) -> dict:
    """The giver's post-edit refusal: the typed reason, and the
    handoff arm -- the three exits and the statement that the edit is on disk
    without a version -- through the post-tool context envelope. Rendered
    from the record the fence raised from, never from a notice row: notices
    carry no cause and are overwritten newest-wins."""
    return {
        **_giver_fenced_body(exc),
        "hookSpecificOutput": _payloads.emit_posttooluse_context(
            additional_context=_payloads.handoff_commit_refused_text(
                path=path,
                successor_id=str(exc.successor),
                version_at_transfer=exc.version_at_transfer,
            ),
        ),
    }


def _handoff_record_fields(record: TransferRecord, *, live: bool) -> dict:
    """The caller-independent half of the ``handoff`` key: who handed the path
    to whom, at which version, from which hold shape, how the record stands,
    and the bystander an overtaken label names. Session-level agent ids only
    -- no session id, no composite, no timestamp -- so the corpus can
    pin it. ``live`` is the registry's liveness, judged in one place per
    backend from the artifact's version and the status: a record whose
    version moved, or that was declined or withdrawn, is reported until the
    sweep evicts it, so the giver's next touch learns how it ended."""
    fields: dict = {
        "giver": str(record.giver),
        "successor": str(record.successor),
        "version_at_transfer": record.version_at_transfer,
        "hold_shape": record.hold_shape.name,
        "status": record.status,
        "live": live,
    }
    if record.counterparty is not None:
        fields["counterparty"] = str(record.counterparty)
    return fields


def _handoff_projection(record: TransferRecord, *, live: bool, caller: UUID) -> dict:
    """The ``handoff`` key: ``record`` projected for ``caller``'s role.

    The successor reads its provenance (who handed it the path, at which
    version, from which hold shape), a bystander the pair it is writing past,
    the giver its outcome -- the role first, then the record's fields."""
    if caller == record.giver:
        role = _HANDOFF_ROLE_GIVER
    elif caller == record.successor:
        role = _HANDOFF_ROLE_SUCCESSOR
    else:
        role = _HANDOFF_ROLE_BYSTANDER
    return {"role": role, **_handoff_record_fields(record, live=live)}


def _status_handoff_projection(
    record: TransferRecord, *, live: bool, operator_tier: bool
) -> dict:
    """The ``handoff`` key on a ``/status`` entry: the record's fields
    with no ``role``, because ``/status`` has no caller to be a party to the
    record -- it describes the workspace, and each party tells its own role by
    its session-level id. The operator tier adds the record's created
    wall-clock timestamp beside the entry's last-writer one; the default tier
    carries ids only."""
    projection = _handoff_record_fields(record, live=live)
    if operator_tier:
        projection["created_at_unix_ts"] = record.created_at
    return projection


def _win_outcome(record: TransferRecord, *, caller: UUID, won_at: int) -> str | None:
    """What a compare-and-swap win at ``won_at`` did to ``record``: completed
    (the successor's win) or overtaken (anyone else's), or ``None`` when the
    win labelled nothing -- the record was not live when it was admitted, or
    the label write failed, or a later transfer has since replaced it.

    The service labels only a record live at admission, whose version at
    transfer is the win's expected version, and the win then moved the
    version, so nothing relabels that record afterwards: the label read
    back here is the one the win wrote, when it names this caller."""
    if record.version_at_transfer != won_at:
        return None
    if record.status == TRANSFER_STATUS_COMPLETED and caller == record.successor:
        return TRANSFER_STATUS_COMPLETED
    if record.status == TRANSFER_STATUS_OVERTAKEN and record.counterparty == caller:
        return TRANSFER_STATUS_OVERTAKEN
    return None


def _commit_won(result: dict) -> bool:
    """Whether a commit route's answer is a compare-and-swap win, in either
    shape: ``ok`` with the new ``version``, or a basis commit's ``proceed``.
    Only a win passes its expected version to :func:`_attach_handoff_key`."""
    if result.get("answer") == ANSWER_PROCEED:
        return True
    return result.get("ok") is True and "version" in result


def _attach_handoff_key(
    coordinator: CoordinatorHTTPServer,
    result: dict,
    *,
    path: str,
    caller: UUID,
    won_at: int | None = None,
) -> dict:
    """``result`` with the ``handoff`` key added while ``path`` has a transfer
    record, else ``result`` itself, unchanged (byte-identical whenever no
    record exists). ``won_at`` is a compare-and-swap win's expected version;
    the key then also carries the win's ``outcome`` when it labelled the
    record.

    A read only -- nothing is granted, popped or marked -- so it may ride the
    safety-path reads too. The key is top-level: it never enters a
    ``hookSpecificOutput``.

    Best-effort: ``result`` is the answer to work that already landed (a
    grant, a win, notices popped), so a failed read answers ``result``
    without the key rather than turning that work into an error the client
    would act on. A missing key is therefore not proof the path has no
    record."""
    try:
        read = _read_handoff(coordinator, path)
        if read is None:
            return result
        record, live = read
        projection = _handoff_projection(record, live=live, caller=caller)
        if won_at is not None:
            outcome = _win_outcome(record, caller=caller, won_at=won_at)
            if outcome is not None:
                projection["outcome"] = outcome
    except Exception:  # noqa: BLE001 — any raise; the landed answer stands
        logger.warning(
            "handoff key not attached for %r after the answer was decided", path, exc_info=True
        )
        return result
    return {**result, "handoff": projection}


def _read_handoff(
    coordinator: CoordinatorHTTPServer, path: str
) -> tuple[TransferRecord, bool] | None:
    """``path``'s transfer record and its liveness, or ``None`` when the path
    is unknown or has no record. A read only."""
    artifact_id = coordinator.registry.lookup_artifact_id_by_name(path)
    if artifact_id is None:
        return None
    return coordinator.registry.get_transfer_record(artifact_id)


def _is_deny(result: dict) -> bool:
    """Does ``result`` carry a deny envelope (a strict deny or the giver's)?"""
    hso = result.get("hookSpecificOutput")
    return hso is not None and hso.get("permissionDecision") == "deny"


#: Pre-edit refusals that attach the ``handoff`` key themselves, before they
#: queue their count, so :func:`_attach_hook_handoff` must not read again.
_REFUSALS_THAT_ATTACH_THEIR_OWN_HANDOFF = frozenset({OTHER_HOLDER_REASON, COMMIT_LANDING_REASON})


def _attach_hook_handoff(
    coordinator: CoordinatorHTTPServer,
    result: dict,
    *,
    path: str,
    caller: UUID,
    acquired: bool = False,
    observed: int | None = None,
) -> dict:
    """The pre-read and pre-edit seam for a handoff, from ONE
    read of the record: :func:`_attach_handoff_key`'s, best-effort like it,
    so a failed read answers ``result`` with neither the key nor the prose.

    A deny is returned untouched: a strict deny keeps the corpus's bytes, and
    the giver's deny carries its own key. So are an opted-in pre-edit's
    ``other_holder`` refusal and a guarded one's ``commit_landing`` refusal
    (#670), each of which attaches its own key before it queues its count,
    so no read follows that count. Every other arm gets the
    ``handoff`` key while the path has a record, and an admit also gets the
    role's prose through the context-only envelope -- never the allow
    emitter, which would widen a permission decision. ``acquired`` marks the
    pre-edit's acquire, where ``observed`` (this agent's last observed
    version before it) decides the successor's read-first warning."""
    if _is_deny(result) or result.get("reason") in _REFUSALS_THAT_ATTACH_THEIR_OWN_HANDOFF:
        return result
    result = _attach_handoff_key(coordinator, result, path=path, caller=caller)
    projection = result.get("handoff")
    # No key, or a refusal body (``ok: false``), which gets the key only: the
    # admit test is the one the re-grounding attach uses.
    if projection is None or not _reground_qualifies(result):
        return result
    unread = acquired and (observed is None or observed < projection["version_at_transfer"])
    text = _payloads.handoff_context_text(projection, path=path, unread=unread)
    return result if text is None else _attach_pretooluse_context(result, text)


def _released_grant(path: str) -> dict:
    """A release answer's entry for a grant this request released."""
    return {"path": path, "held": False, "cause": _GRANT_CAUSE_RELEASE}


def _held_grant(path: str, exc: CoherenceError) -> dict:
    """A release answer's entry for a grant still held, with why: the typed
    reason (and the prose as ``detail``) when the error carries one, the
    error's text otherwise -- the release routes' existing reason."""
    fields = _typed_reason_response(exc)
    del fields["ok"]
    return {"path": path, "held": True, **fields}


def _handed_off_grant(path: str, record: TransferRecord) -> dict:
    """A release answer's entry for a grant its holder handed off: not
    held, handed to the successor at the version at transfer."""
    return {
        "path": path,
        "held": False,
        "cause": _GRANT_CAUSE_HANDOFF,
        "successor": str(record.successor),
        "version_at_transfer": record.version_at_transfer,
    }


def _handed_off_release(path: str, record: TransferRecord) -> dict:
    """The giver's failed-edit report on its live record: not a clean
    success. The typed giver reason and the per-grant entry, and nothing
    changed -- no release, and never a withdraw."""
    return {**_giver_fenced_body(record), "grants": [_handed_off_grant(path, record)]}


def _refused_transfer_grant(path: str, reason: str) -> dict:
    return {"path": path, "transferred": False, "reason": reason}


def _transfer_grant_entry(path: str, outcome: TransferGrantOutcome) -> dict:
    """One grant of a transfer answer, from the service's outcome: the
    normalised session-level ids, the version at transfer and the hold shape
    given up for a transferred grant; the typed reason, and whatever the
    refusal names (the pending pair, an ended record's status), otherwise."""
    entry: dict = {"path": path, "transferred": outcome.transferred}
    if outcome.reason is not None:
        entry["reason"] = outcome.reason
    if outcome.giver is not None:
        entry["giver"] = str(outcome.giver)
    if outcome.successor is not None:
        entry["successor"] = str(outcome.successor)
    if outcome.version_at_transfer is not None:
        entry["version_at_transfer"] = outcome.version_at_transfer
    if outcome.hold_shape is not None:
        entry["hold_shape"] = outcome.hold_shape.name
    if outcome.status is not None:
        entry["status"] = outcome.status
    if outcome.reason == HANDOFF_IN_FLIGHT_REASON:
        entry["detail"] = _HANDOFF_IN_FLIGHT_DETAIL
    return entry


def _transfer_answer(entries: list[dict]) -> dict:
    """The transfer's answer: success only when every named grant transferred,
    with one entry per grant in request order."""
    return {"ok": all(entry["transferred"] for entry in entries), "grants": entries}


def _parse_transfer_grants(
    coordinator: CoordinatorHTTPServer, grants: Any
) -> "list[tuple[RequestName, str | None]] | str":
    """The transfer's ``grants`` as ``(name, subagent id or None)`` pairs, or
    the 400 ``error`` naming what is wrong.

    A grant's ``agent_id`` names the incarnation (a subagent component) that
    holds the claim on that path, so a client presents a DIFFERENT composite
    per path; absent, the request's own ``agent_id`` applies. A
    malformed one is refused rather than read as the parent: the parent's
    grant is not the one the caller asked to give away."""
    if not isinstance(grants, list) or not grants:
        return "grants must be a non-empty list of {path, agent_id}"
    if len(grants) > MAX_TRANSFER_GRANTS:
        return f"grants exceeds {MAX_TRANSFER_GRANTS} paths"
    parsed: list[tuple[RequestName, str | None]] = []
    for item in grants:
        if not isinstance(item, dict):
            return "each grant must be a {path, agent_id} object"
        path = item.get("path", "")
        path_err = validate_path(path)
        if path_err:
            return path_err
        subagent = read_subagent_id(item)
        if subagent is None and has_subagent_id_field(item):
            return _MALFORMED_SUBAGENT_ERROR
        parsed.append((file_request(coordinator, path), subagent))
    # A duplicate path would collapse in the artifact-keyed request, and so
    # would two spellings of one file.
    if _names_repeat([name for name, _ in parsed]):
        return "grants contains duplicate paths"
    return parsed


def _handle_handoff_transfer(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /handoff/transfer — hand claims to a named successor (#185).

    Request::

        {"session_id": "<uuid>",            # the giver's session
         "agent_id": "<subagent id>",       # optional: the default holder
         "successor": "<agent id>",         # hyphenated or 32-hex
         "grants": [{"path": "<repo-relative path>",
                     "agent_id": "<subagent id>"},   # optional, per path
                    ...]}

    Each grant gives up the claim the composite
    ``session_to_agent_id(session_id, <grant agent_id or request agent_id>)``
    holds on its path -- a volume names, per path, the incarnation that holds
    its claim there. The giver recorded and fenced is the SESSION.

    The successor is named by a coordinator-published agent id. A
    composite the live name map holds is normalised to its session; an id the
    map does not hold is known only when a principal is bound to it (it is
    then a session-level id); anything else -- a composite the map lost on a
    restart, even one still holding a grant row -- is refused as unknown, and
    is never handed to the service, whose grant-row arm (for library callers
    with no name map) would count it known.

    Responses, HTTP 200 for every protocol outcome::

        {"ok": <every grant transferred>,
         "grants": [{"path", "transferred": true, "giver", "successor",
                     "version_at_transfer", "hold_shape", "status"} |
                    {"path", "transferred": false, "reason", ...}, ...]}

    in request order; a refused grant is left exactly as it was. A
    malformed successor refuses every grant (``handoff_successor_malformed``),
    an unknown one likewise (``handoff_successor_unknown``); a path the
    coordinator has never seen is not held. HTTP 400 for a request whose
    session, grant set or subagent id cannot be read; the principal gate's 400
    as on every require-class route; the watchdog's
    :data:`_HANDOFF_TRANSFER_DEGRADED_RESPONSE`.

    Stays OUT of ``_MIGRATION_REJECTED_ROUTES``: a transfer initiates no
    write, and the epoch move it makes is the release-class bump the drain
    performs itself."""
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    grants = _parse_transfer_grants(coordinator, body.get("grants"))
    if isinstance(grants, str):
        req._json(400, {"error": grants})
        return
    if body.get("successor") is None:
        req._json(400, {"error": "missing successor"})
        return
    default_subagent = read_subagent_id(body)
    if default_subagent is None and has_subagent_id_field(body):
        req._json(400, {"error": _MALFORMED_SUBAGENT_ERROR})
        return
    if _admit_caller(req, coordinator, _presented_caller(req, session_id, default_subagent)) is None:
        return
    coordinator.register_session(session_id, default_subagent)

    successor = parse_agent_id(body["successor"])
    if successor is None:
        # A malformed successor is refused per grant inside a 200, never a 400
        # and never a plain release -- the stated exception to the
        # malformed-optional rule.
        req._json(200, _transfer_answer([
            _refused_transfer_grant(name.requested, HANDOFF_SUCCESSOR_MALFORMED_REASON)
            for name, _ in grants
        ]))
        return
    giver = caller_principal_identity(session_id)
    named_session = coordinator.session_identity_for(successor)
    now = monotonic_seconds()

    def work() -> dict:
        resolved = named_session
        if resolved is None and coordinator.service.is_caller_principal_bound(successor):
            resolved = successor
        if resolved is None:
            return _transfer_answer([
                _refused_transfer_grant(name.requested, HANDOFF_SUCCESSOR_UNKNOWN_REASON)
                for name, _ in grants
            ])
        entries: dict[str, dict] = {}
        holders: dict[UUID, UUID] = {}
        path_by_id: dict[UUID, str] = {}
        for name, subagent in grants:
            path = name.requested
            artifact_id = find_requested(coordinator, name)
            if artifact_id is None:
                entries[path] = _refused_transfer_grant(path, HANDOFF_NOT_HELD_REASON)
                continue
            holders[artifact_id] = session_to_agent_id(session_id, subagent or default_subagent)
            path_by_id[artifact_id] = path
        if holders:
            # One registry hold decides and applies every path; the abort is
            # checked once, when the hold is won, so a watchdog abort lands
            # either nothing or every admitted path, never some of them.
            for outcome in coordinator.service.transfer(
                giver=giver,
                successor=resolved,
                holders=holders,
                successor_known=True,
                issued_at_tick=now,
                abort=abort,
            ):
                path = path_by_id[outcome.artifact_id]
                entries[path] = _transfer_grant_entry(path, outcome)
        return _transfer_answer([entries[name.requested] for name, _ in grants])

    abort = WatchdogAbort()
    _run_or_degrade(
        req, coordinator, work, degraded_response=_HANDOFF_TRANSFER_DEGRADED_RESPONSE, abort=abort
    )


def _verb_body(outcome: TransferVerbOutcome) -> dict:
    """An accept's, decline's or withdraw's answer: ``ok``, and the typed
    reason, the record's status and its counterparty where there are any."""
    body: dict = {"ok": outcome.ok}
    if outcome.reason is not None:
        body["reason"] = outcome.reason
    if outcome.status is not None:
        body["status"] = outcome.status
    if outcome.counterparty is not None:
        body["counterparty"] = str(outcome.counterparty)
    return body


def _settle_handoff(
    req: _RequestProtocol,
    coordinator: CoordinatorHTTPServer,
    body: dict,
    session_id: Any,
    *,
    settle: Callable[..., TransferVerbOutcome],
    degraded_response: dict,
) -> None:
    """The shared body of accept, decline and withdraw: validate, admit,
    register, then run ``settle`` (the service verb) for the path's record as
    the SESSION-level identity -- the parties to a handoff are sessions, so a
    subagent of the successor accepts for it.

    Request: ``{session_id, path}`` (an ``agent_id`` is read for the principal
    gate only). Responses: ``{ok, status?, counterparty?}``, or ``{ok: false,
    reason, status?}`` naming the typed refusal; a path with no record, or one
    the coordinator has never seen, answers ``handoff_not_live`` with no
    status; the watchdog answers ``degraded_response``. Out of the migration
    set like the transfer: none of the three initiates a write."""
    path = body.get("path", "")
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    path_err = validate_path(path)
    if path_err:
        msg = "missing or empty path" if path_err in ("path is empty", "path must be a string") else path_err
        req._json(400, {"error": msg})
        return
    name = file_request(coordinator, path)
    if _admit_caller(req, coordinator, _presented_caller(req, session_id, read_subagent_id(body))) is None:
        return
    coordinator.register_session(session_id, read_subagent_id(body))
    caller = caller_principal_identity(session_id)

    def work() -> dict:
        artifact_id = find_requested(coordinator, name)
        if artifact_id is None:
            return {"ok": False, "reason": HANDOFF_NOT_LIVE_REASON}
        return _verb_body(settle(artifact_id=artifact_id, caller=caller, abort=abort))

    abort = WatchdogAbort()
    _run_or_degrade(req, coordinator, work, degraded_response=degraded_response, abort=abort)


def _handle_handoff_accept(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /handoff/accept — the successor accepts a live handoff without
    writing: a pending record becomes completed and the giver's fence
    stands; an overtaken one is answered as it stands. See
    :func:`_settle_handoff`."""
    body = req._read_json()
    if body is None:
        return
    _settle_handoff(
        req, coordinator, body, body.get("session_id"),
        settle=coordinator.service.accept_transfer,
        degraded_response=_HANDOFF_ACCEPT_DEGRADED_RESPONSE,
    )


def _handle_handoff_decline(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /handoff/decline — the successor declines a live handoff:
    the record ends declined and the giver's fence lifts at once. See
    :func:`_settle_handoff`."""
    body = req._read_json()
    if body is None:
        return
    _settle_handoff(
        req, coordinator, body, body.get("session_id"),
        settle=coordinator.service.decline_transfer,
        degraded_response=_HANDOFF_DECLINE_DEGRADED_RESPONSE,
    )


def _handle_handoff_withdraw(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /handoff/withdraw — the giver withdraws its live handoff:
    the record ends withdrawn and the fence lifts. Nothing else withdraws: a
    session stop and a failed edit never do. See
    :func:`_settle_handoff`."""
    body = req._read_json()
    if body is None:
        return
    _settle_handoff(
        req, coordinator, body, body.get("session_id"),
        settle=coordinator.service.withdraw_transfer,
        degraded_response=_HANDOFF_WITHDRAW_DEGRADED_RESPONSE,
    )


# ----------------------------------------------------------------------
# Workspace-checkpoint endpoints (WV plan Unit 3 — R1/R2/R8)
# ----------------------------------------------------------------------
#
# Registered in the central ``_ROUTES`` table so they ride the SAME
# ``verify_bearer`` + ``verify_host`` seam as every other endpoint (no parallel
# router). The OWNER is derived from the caller-asserted ``session_id`` (the
# R9/R13 boundary lock — a client-supplied ``owner`` field is ignored), and the
# ``checkpoint_id`` is minted SERVER-SIDE by the service.
# The member rows themselves are CLIENT-captured facts (tokens, fingerprints,
# timestamps — the capture engine runs client-side against ITS substrates, the
# coordinator never sees the bytes); the boundary validates their SHAPE
# fail-closed (paths, 64-hex fingerprints, bounded opaque tokens, closed tier
# vocabularies) so a hostile client cannot store unbounded or malformed rows.

MAX_CHECKPOINT_MEMBERS = MAX_SESSION_READ_SET_PATHS
"""Cap on member rows per ``POST /workspace/checkpoint`` — the checkpoint
manifest analog of the session read-set cap (same defense-in-depth posture)."""

MAX_CHECKPOINT_NAME_LEN = 256
"""Cap on the checkpoint name (an operator label, not content)."""

MAX_NATIVE_TOKEN_LEN = 256
"""Cap on one member's opaque restore pointer — mirrors the never-ship-a-store
opaque-text bound (``ccs.core.substrate._MAX_OPAQUE_TEXT_LEN``): a token longer
than this is a content-proportional shadow wearing a token's name."""

_CHECKPOINT_TIER_VALUES: frozenset[str] = frozenset(t.value for t in RestoreTier)
_CHECKPOINT_ARBITRATION_VALUES: frozenset[str] = frozenset(
    t.value for t in ArbitrationTier
)

_CHECKPOINT_DEGRADED_RESPONSE: dict = {
    "ok": False,
    "degraded": True,
    "reason": "checkpoint_unconfirmed",
}
"""Fail-closed degrade envelope for ``POST /workspace/checkpoint`` (the
``_OCC_DEGRADED_RESPONSE`` posture): a watchdog-timed-out registration must
NOT read as success — the manifest may or may not have landed, and the abort
Event threaded into the service's ``abort_guard`` fails the late write closed
at the registry lock (the A6 session-commit lesson)."""


def _typed_reason_response(exc: BaseException) -> dict:
    """The stable-reason reject envelope for the workspace routes.

    A typed exception's identity-stable ``reason`` token goes on the wire (the
    ``/workspace/restore/register`` house pattern — clients classify by token
    identity, never by substring-matching prose), and the human prose rides in
    a separate ``detail`` field so nothing is lost. An exception carrying no
    ``reason`` falls back to its prose as before.
    """
    reason = getattr(exc, "reason", None)
    if isinstance(reason, str) and reason:
        return {"ok": False, "reason": reason, "detail": str(exc)}
    return {"ok": False, "reason": str(exc)}


def _unknown_checkpoint_response(exc: KeyError) -> dict:
    """The registry's unknown-checkpoint/member ``KeyError`` mapped to the SAME
    stable token ``/workspace/restore/register`` emits for that failure class
    (:data:`~ccs.core.exceptions.CHECKPOINT_UNKNOWN_REASON`), prose preserved
    in ``detail`` (``KeyError`` str() wraps its arg in quotes, so unwrap)."""
    detail = str(exc.args[0]) if exc.args else str(exc)
    return {"ok": False, "reason": CHECKPOINT_UNKNOWN_REASON, "detail": detail}


def _parse_checkpoint_member(item: object) -> "CheckpointMember | str":
    """Validate ONE wire member object into a :class:`CheckpointMember`, or
    return the boundary-rejection reason string (fail-closed shape gate)."""
    if not isinstance(item, dict):
        return "each member must be a JSON object"
    member_path = item.get("member_path", "")
    path_err = validate_path(member_path)
    if path_err:
        return f"member_path: {path_err}"
    native_token = item.get("native_token")
    if native_token is not None and (
        not isinstance(native_token, str)
        or not native_token
        or len(native_token) > MAX_NATIVE_TOKEN_LEN
    ):
        return (
            f"native_token must be null or a non-empty string of at most "
            f"{MAX_NATIVE_TOKEN_LEN} chars"
        )
    fingerprint = item.get("fingerprint")
    if fingerprint is not None and (
        not isinstance(fingerprint, str) or not _CONTENT_HASH_RE.match(fingerprint)
    ):
        return "fingerprint must be null or a 64-hex sha-256 digest"
    captured_at = item.get("captured_at")
    if isinstance(captured_at, bool) or not isinstance(captured_at, (int, float)):
        return "captured_at must be a number (monotonic_seconds basis)"
    absent = item.get("absent", False)
    dirty = item.get("dirty_during_window", False)
    if not isinstance(absent, bool) or not isinstance(dirty, bool):
        return "absent and dirty_during_window must be booleans"
    arbitration_tier = item.get("arbitration_tier", ArbitrationTier.NO_ARBITER.value)
    if arbitration_tier not in _CHECKPOINT_ARBITRATION_VALUES:
        return (
            f"arbitration_tier must be one of "
            f"{sorted(_CHECKPOINT_ARBITRATION_VALUES)}"
        )
    restore_tier = item.get("restore_tier", RestoreTier.FORWARD_ONLY.value)
    if restore_tier not in _CHECKPOINT_TIER_VALUES:
        return f"restore_tier must be one of {sorted(_CHECKPOINT_TIER_VALUES)}"
    return CheckpointMember(
        member_path=member_path,
        artifact_id=None,
        native_token=native_token,
        fingerprint=fingerprint,
        captured_at=float(captured_at),
        absent=absent,
        dirty_during_window=dirty,
        arbitration_tier=arbitration_tier,
        restore_tier=restore_tier,
    )


def _is_file_member(member: CheckpointMember) -> bool:
    """Whether a checkpoint member names a workspace file. The member wire
    carries no name kind, so its tiers say: only a file has no arbiter and
    state a restore can bring back. Any other member (an object, or one the
    checkpoint only enumerates) is a key, stored and matched exactly as
    sent."""
    return (
        member.arbitration_tier == ArbitrationTier.NO_ARBITER.value
        and member.restore_tier != RestoreTier.FORWARD_ONLY.value
    )


def _members_repeat(
    coordinator: CoordinatorHTTPServer, members: list[CheckpointMember]
) -> bool:
    """Whether a manifest names one member twice: the same bytes, or two
    spellings of one file, which a restore would register as one row."""
    paths = [member.member_path for member in members]
    file_keys = [file_key(coordinator, member.member_path) for member in members if _is_file_member(member)]
    return len(set(paths)) != len(paths) or len(set(file_keys)) != len(file_keys)


def _handle_workspace_checkpoint(
    req: _RequestProtocol, coordinator: CoordinatorHTTPServer
) -> None:
    """POST /workspace/checkpoint — persist one captured checkpoint manifest.

    Request: ``{session_id, name, window_min, window_max, members: [{
    member_path, native_token?, fingerprint?, captured_at, absent?,
    dirty_during_window?, arbitration_tier?, restore_tier?}, ...],
    receiver_session_id?}``.

    The OWNER is derived from the caller-asserted ``session_id`` (R9/R13); the
    ``checkpoint_id`` is minted server-side. The OPTIONAL
    ``receiver_session_id`` (#191) names the one session allowed to register a
    restore of this checkpoint: its controller identity is derived with the
    same function ``/workspace/restore/register`` applies to ITS
    ``session_id``, so the binding holds exactly as far as that derivation
    does — when the receiver session claims a caller principal, a register
    naming it must present that principal (the route is require-class). Absent
    or null admits any session, the pre-#191 behaviour. The registration is ONE registry
    transaction (header + owner + every member — the Unit-2 API), so a typed
    failure means NO partial manifest.

    NOT in ``_MIGRATION_REJECTED_ROUTES`` deliberately: a checkpoint create is
    durable metadata with no version bump and no MESI grant — like the policy
    mutations, it either lands durably (surviving the restart) or fails typed;
    there is no stranded-write hazard for the drain gate to prevent.

    Responses:
      - WIN → ``{ok: true, checkpoint_id, name, window_min, window_max,
        coordinator_epoch}``, plus ``receiver`` (the derived controller id as
        a string) only when the request named a ``receiver_session_id``
      - validation / registry rejection → ``{ok: false, reason}``; a typed
        ``CoherenceError`` carries its identity-stable ``reason`` token with
        the prose in ``detail``
      - watchdog degrade → ``{ok: false, degraded: true, reason:
        "checkpoint_unconfirmed"}`` (fail-closed; see
        :data:`_CHECKPOINT_DEGRADED_RESPONSE`)
    """
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    name = body.get("name")
    window_min = body.get("window_min")
    window_max = body.get("window_max")
    members = body.get("members")
    receiver_session_id = body.get("receiver_session_id")
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    if receiver_session_id is not None:
        rsid_err = validate_session_id(receiver_session_id)
        if rsid_err:
            req._json(400, {"error": f"receiver_session_id: {rsid_err[1]}"})
            return
    if not isinstance(name, str) or not name.strip():
        req._json(400, {"error": "name must be a non-empty string"})
        return
    if len(name) > MAX_CHECKPOINT_NAME_LEN:
        req._json(400, {"error": f"name exceeds {MAX_CHECKPOINT_NAME_LEN} chars"})
        return
    for label, value in (("window_min", window_min), ("window_max", window_max)):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            req._json(400, {"error": f"{label} must be a number"})
            return
    if window_max < window_min:
        req._json(400, {"error": "window_max must be >= window_min"})
        return
    if not isinstance(members, list) or not members:
        req._json(400, {"error": "members must be a non-empty list of member objects"})
        return
    if len(members) > MAX_CHECKPOINT_MEMBERS:
        req._json(400, {"error": f"members exceeds {MAX_CHECKPOINT_MEMBERS} rows"})
        return
    member_rows: list[CheckpointMember] = []
    for item in members:
        parsed = _parse_checkpoint_member(item)
        if isinstance(parsed, str):
            req._json(400, {"error": parsed})
            return
        member_rows.append(parsed)
    # A duplicate member path would reject registry-side mid-transaction;
    # reject it loud at the boundary instead (mirror the commit_all guard).
    if _members_repeat(coordinator, member_rows):
        req._json(400, {"error": "members contains duplicate member_path values"})
        return

    if _admit_caller(req, coordinator, _presented_caller(req, session_id)) is None:
        return
    owner = _session_owner_from_request(coordinator, session_id)
    # The receiver is derived, never registered: naming a session as the
    # receiver is not that session acting.
    receiver = (
        session_to_agent_id(receiver_session_id)
        if receiver_session_id is not None
        else None
    )
    now = monotonic_seconds()

    def work() -> dict:
        # Before the work: an answer never carries an epoch read after it.
        epoch = coordinator.registry.coordinator_epoch
        try:
            record = coordinator.service.create_workspace_checkpoint(
                name=name,
                owner=owner,
                members=member_rows,
                window_min=float(window_min),
                window_max=float(window_max),
                issued_at_tick=now,
                abort=abort,
                receiver=receiver,
            )
        except ValueError as exc:
            # Service/registry validation (defense-in-depth behind the
            # boundary checks above) — typed reject, nothing persisted.
            return {"ok": False, "reason": str(exc)}
        except CoherenceError as exc:
            # Typed domain failure: identity-stable reason token on the wire
            # (the restore/register posture), prose preserved in "detail".
            return _typed_reason_response(exc)
        body = {
            "ok": True,
            "checkpoint_id": record.checkpoint_id,
            "name": record.name,
            "window_min": record.window_min,
            "window_max": record.window_max,
            "coordinator_epoch": epoch,
        }
        # #191: present only when the request named a receiver.
        if record.receiver is not None:
            body["receiver"] = str(record.receiver)
        return body

    # Fail-closed degrade + abort threading (the A6 session-commit lesson):
    # a timed-out registration must NOT read as success, and the abort Event
    # fails the late write closed at the registry lock.
    abort = WatchdogAbort()
    _run_or_degrade(
        req, coordinator, work, degraded_response=_CHECKPOINT_DEGRADED_RESPONSE, abort=abort
    )


def _render_checkpoint_member(member: CheckpointMember) -> dict:
    return {
        "member_path": member.member_path,
        "native_token": member.native_token,
        "fingerprint": member.fingerprint,
        "captured_at": member.captured_at,
        "absent": member.absent,
        "dirty_during_window": member.dirty_during_window,
        "arbitration_tier": member.arbitration_tier,
        "restore_tier": member.restore_tier,
        "pin_state": member.pin_state,
        "restore_outcome": member.restore_outcome,
        "deleted_at_restore": member.deleted_at_restore,
    }


def _handle_workspace_checkpoints(
    req: _RequestProtocol, coordinator: CoordinatorHTTPServer
) -> None:
    """GET /workspace/checkpoints — list every checkpoint manifest.

    Non-mutating observability (the /status posture): reads the registry's
    checkpoint store directly and renders each header with its member rows —
    including the honesty surfaces a consumer must see per member
    (``restore_tier`` / ``arbitration_tier`` / ``absent`` /
    ``dirty_during_window`` / ``pin_state``). Deterministic order:
    ``(created_at, checkpoint_id)`` for headers, ``member_path`` for members
    (the registry contract).

    Degrades FAIL-CLOSED (``ok: false``) — a timed-out list must not read as
    "no checkpoints exist".
    """

    def work() -> dict:
        # Before the work: an answer never carries an epoch read after it.
        epoch = coordinator.registry.coordinator_epoch
        checkpoints = []
        for record in coordinator.registry.list_checkpoints():
            members = coordinator.registry.get_checkpoint_members(record.checkpoint_id)
            entry = {
                "checkpoint_id": record.checkpoint_id,
                "name": record.name,
                "owner": str(record.owner),
                "created_at": record.created_at,
                "created_at_tick": record.created_at_tick,
                "window_min": record.window_min,
                "window_max": record.window_max,
                "restore_status": record.restore_status,
                "restore_updated_at": record.restore_updated_at,
                "pin_refcount": record.pin_refcount,
            }
            # #191: who may register a restore and who did, each present only
            # when set (absent: anyone may; nobody has yet). Both are
            # controller ids of the same class as ``owner``.
            if record.receiver is not None:
                entry["receiver"] = str(record.receiver)
            if record.registered_by is not None:
                entry["registered_by"] = str(record.registered_by)
            entry["members"] = [_render_checkpoint_member(m) for m in members]
            checkpoints.append(entry)
        return {
            "ok": True,
            "checkpoints": checkpoints,
            "coordinator_epoch": epoch,
        }

    _run_or_degrade(
        req,
        coordinator,
        work,
        degraded_response={
            "ok": False,
            "degraded": True,
            "reason": "checkpoint_list_unconfirmed",
        },
    )


MAX_CHECKPOINT_ID_LEN = 128
"""Cap on a wire ``checkpoint_id`` (server-minted uuid4 strings are 36 chars;
the headroom absorbs future id shapes without admitting content-sized text)."""

_RESTORE_PROGRESS_DEGRADED_RESPONSE: dict = {
    "ok": False,
    "degraded": True,
    "reason": "restore_progress_unconfirmed",
}
"""Fail-closed degrade envelope for the restore progress routes (WV Unit 5):
a watchdog-timed-out status/outcome write must NOT read as recorded — the
abort Event threaded into the service's ``abort_guard`` fails the late write
closed at the registry lock (the A6 lesson)."""

_RESTORE_REGISTER_DEGRADED_RESPONSE: dict = {
    "ok": False,
    "degraded": True,
    "reason": "restore_registration_unconfirmed",
}
"""Fail-closed degrade envelope for ``POST /workspace/restore/register``: a
timed-out registration must read as FAILURE (the ``_OCC_DEGRADED_RESPONSE``
posture — it is a version-bumping commit path), never as success."""


def _restore_controller_refused_response(exc: CheckpointRegistrationRefused) -> dict:
    """The typed #191 refusal envelope shared by the restore routes:
    ``{ok: false, reason, detail, member_paths}``."""
    return {**_typed_reason_response(exc), "member_paths": list(exc.member_paths)}


_ASK_THE_STATUS_ROUTE = (
    "send /workspace/restore/status for this checkpoint and name the "
    "coordinator_epoch it answers as epoch_token"
)
_RESTORE_EPOCH_DETAIL: dict[str, str] = {
    EPOCH_REQUIRED_REASON: (
        "No version moved. This coordinator takes no registration that names no "
        f"coordinator epoch: {_ASK_THE_STATUS_ROUTE}."
    ),
    EPOCH_STALE_REASON: (
        "No version moved. The coordinator epoch has advanced since this restore was "
        "answered the number it names, and another agent may have written the files "
        f"since. Look at them, then {_ASK_THE_STATUS_ROUTE}."
    ),
    CAS_UNISSUABLE_REASON: (
        "No version moved. The store in use has no record of giving out the number this "
        "registration names. Make sure that it goes to the coordinator that answered it, "
        f"then {_ASK_THE_STATUS_ROUTE}."
    ),
}
"""What a restore refused over the coordinator epoch is told. It read no file,
so the advice of the other commit routes, to read again, does not help it."""


def _validate_checkpoint_id(checkpoint_id: Any) -> str | None:
    """Boundary shape check for a wire checkpoint id (reason, or None if ok)."""
    if not isinstance(checkpoint_id, str) or not checkpoint_id.strip():
        return "checkpoint_id must be a non-empty string"
    if len(checkpoint_id) > MAX_CHECKPOINT_ID_LEN:
        return f"checkpoint_id exceeds {MAX_CHECKPOINT_ID_LEN} chars"
    return None


def _handle_workspace_restore_status(
    req: _RequestProtocol, coordinator: CoordinatorHTTPServer
) -> None:
    """POST /workspace/restore/status — record checkpoint-level restore status.

    Request: ``{session_id, checkpoint_id, status}`` where ``status`` is one of
    the closed :data:`~ccs.core.exceptions.RESTORE_STATUSES` (boundary-gated
    here AND service-validated — fail-closed twice; crash-resume classifies by
    identity, so an unvetted string must never land). The remote half of the
    restore engine's ``CheckpointRestoreStore`` seam (the capture path's
    mirror: durable metadata write, abort-threaded, degrade fail-closed).

    NOT in ``_MIGRATION_REJECTED_ROUTES``: like the checkpoint create, this is
    durable metadata with no version bump — it lands durably or fails typed.
    An unknown checkpoint answers ``{ok: false, reason: "checkpoint_unknown",
    detail}`` — the register route's stable token, matched by identity.

    Who may write it (#191): the controller derived from ``session_id``, as
    on the register route. A checkpoint naming another receiver answers
    ``{ok: false, reason: "not_the_receiver", detail, member_paths: []}``;
    one another controller registered answers ``already_registered``. No
    claim is made here.

    ``coordinator_epoch`` in the answer is the store's number of this moment,
    read before the status is written: the one the registration that follows
    names as its ``epoch_token``.
    """
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    checkpoint_id = body.get("checkpoint_id")
    status = body.get("status")
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    cid_err = _validate_checkpoint_id(checkpoint_id)
    if cid_err:
        req._json(400, {"error": cid_err})
        return
    if status not in RESTORE_STATUSES:
        req._json(400, {"error": f"status must be one of {sorted(RESTORE_STATUSES)}"})
        return
    if _admit_caller(req, coordinator, _presented_caller(req, session_id)) is None:
        return
    # #191: the same controller the register route derives, gated the same way.
    controller = _session_owner_from_request(coordinator, session_id)
    now = monotonic_seconds()

    def work() -> dict:
        # Before the work: an answer never carries an epoch read after it. From
        # the store: the number this process read last may be an old one, and
        # the registration that names it would be refused.
        epoch = current_epoch(coordinator.registry)
        try:
            coordinator.service.set_workspace_checkpoint_restore_status(
                checkpoint_id,
                status,
                updated_at=float(now),
                abort=abort,
                controller=controller,
            )
        except KeyError as exc:
            # Unknown checkpoint — the register route's stable token, not prose.
            return _unknown_checkpoint_response(exc)
        except CheckpointRegistrationRefused as exc:
            return _restore_controller_refused_response(exc)
        except ValueError as exc:
            return {"ok": False, "reason": str(exc)}
        return {
            "ok": True,
            "checkpoint_id": checkpoint_id,
            "restore_status": status,
            "coordinator_epoch": epoch,
        }

    abort = WatchdogAbort()
    _run_or_degrade(
        req,
        coordinator,
        work,
        degraded_response=_RESTORE_PROGRESS_DEGRADED_RESPONSE,
        abort=abort,
    )


def _handle_workspace_restore_member(
    req: _RequestProtocol, coordinator: CoordinatorHTTPServer
) -> None:
    """POST /workspace/restore/member — record one member's terminal outcome.

    Request: ``{session_id, checkpoint_id, member_path, restore_outcome,
    deleted_at_restore?}``. ``restore_outcome`` is ``null`` (the explicit
    reset) or one of the closed
    :data:`~ccs.core.exceptions.RESTORE_MEMBER_OUTCOMES` (boundary-gated AND
    service-validated); ``deleted_at_restore`` is the manifest-side delete
    record — per the plan's registration split, delete legs register HERE,
    never through ``commit_all`` (which has no delete semantics). An unknown
    (checkpoint, member) pair answers ``{ok: false, reason:
    "checkpoint_unknown", detail}`` — the stable token, prose in ``detail``.
    Gated like ``/workspace/restore/status`` (#191): ``not_the_receiver`` /
    ``already_registered`` for a controller the checkpoint excludes, so the
    delete half of a registration has the same gate as the commit half.
    """
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    checkpoint_id = body.get("checkpoint_id")
    member_path = body.get("member_path")
    restore_outcome = body.get("restore_outcome")
    deleted_at_restore = body.get("deleted_at_restore")
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    cid_err = _validate_checkpoint_id(checkpoint_id)
    if cid_err:
        req._json(400, {"error": cid_err})
        return
    path_err = validate_path(member_path)
    if path_err:
        req._json(400, {"error": f"member_path: {path_err}"})
        return
    if restore_outcome is not None and restore_outcome not in RESTORE_MEMBER_OUTCOMES:
        req._json(
            400,
            {
                "error": (
                    f"restore_outcome must be null or one of "
                    f"{sorted(RESTORE_MEMBER_OUTCOMES)}"
                )
            },
        )
        return
    if deleted_at_restore is not None and (
        isinstance(deleted_at_restore, bool)
        or not isinstance(deleted_at_restore, (int, float))
    ):
        req._json(400, {"error": "deleted_at_restore must be null or a number"})
        return
    if _admit_caller(req, coordinator, _presented_caller(req, session_id)) is None:
        return
    # #191: the same controller the register route derives, gated the same way.
    controller = _session_owner_from_request(coordinator, session_id)

    def work() -> dict:
        # Before the work: an answer never carries an epoch read after it.
        epoch = coordinator.registry.coordinator_epoch
        try:
            coordinator.service.set_workspace_checkpoint_member_restore(
                checkpoint_id,
                member_path,
                restore_outcome=restore_outcome,
                deleted_at_restore=(
                    float(deleted_at_restore) if deleted_at_restore is not None else None
                ),
                abort=abort,
                controller=controller,
            )
        except KeyError as exc:
            # Unknown (checkpoint, member) pair — same stable token as the
            # register route's unknown-checkpoint class; "detail" says which.
            return _unknown_checkpoint_response(exc)
        except CheckpointRegistrationRefused as exc:
            return _restore_controller_refused_response(exc)
        except ValueError as exc:
            return {"ok": False, "reason": str(exc)}
        return {
            "ok": True,
            "checkpoint_id": checkpoint_id,
            "member_path": member_path,
            "restore_outcome": restore_outcome,
            "coordinator_epoch": epoch,
        }

    abort = WatchdogAbort()
    _run_or_degrade(
        req,
        coordinator,
        work,
        degraded_response=_RESTORE_PROGRESS_DEGRADED_RESPONSE,
        abort=abort,
    )


def _handle_workspace_restore_register(
    req: _RequestProtocol, coordinator: CoordinatorHTTPServer
) -> None:
    """POST /workspace/restore/register — the Unit-5 coordinator registration.

    Request: ``{session_id, checkpoint_id, writes: [{member_path,
    fingerprint}, ...]}``, and optionally ``epoch_token``, the number the
    restore's own ``/workspace/restore/status`` call was answered (never the
    checkpoint's) — the restore run's WRITTEN file members, hash-only
    (fingerprints, never content bytes; the boundary enforces 64-hex). The
    CONTROLLER identity derives from the caller-asserted ``session_id``
    (R9/R13), never a separate client field. One
    ``register_workspace_restore`` call → at most one all-or-nothing
    ``commit_all``; an empty ``writes`` answers the typed ``empty_write_set``
    (``commit_all`` never called, by contract).

    Registered peers holding a member are invalidated ATOMICALLY by the
    registry commit; peers learn through the protocol (their next read is
    strict-denied), so — matching the post-edit-cas house pattern — the
    response surfaces the invalidation COUNT rather than re-broadcasting
    signals.

    In ``_MIGRATION_REJECTED_ROUTES``: this is a version-bumping write
    initiation (the post-edit-cas strand hazard applies mid-drain).

    Who may register, and what (#191): the write-set must name members of
    the checkpoint at their captured fingerprints, the controller must be the
    checkpoint's receiver when it names one, and the first registering
    controller claims the checkpoint — see
    ``CoordinatorService.register_workspace_restore``.

    Responses:
      - WIN → ``{ok: true, status, detail, versions: {path: v}, skipped,
        refused: {path: reason}, invalidated, coordinator_epoch}`` (``status``
        from the closed WORKSPACE_REGISTRATION set; ``refused`` non-empty only
        on ``status == "refused"`` — nothing committed then, all-or-nothing;
        ``invalidated`` counts the reads that ended, under every status),
        plus ``retry_of_own_registration: true`` only when this session's
        controller had already claimed the checkpoint
      - unknown checkpoint → ``{ok: false, reason: "checkpoint_unknown"}``
      - registration refused → ``{ok: false, reason, detail, member_paths}``
        with ``reason`` one of ``not_a_checkpoint_member`` /
        ``fingerprint_mismatch`` (``member_paths`` names the offending writes)
        or ``not_the_receiver`` / ``already_registered`` (``member_paths``
        empty; neither names another controller). Nothing resolved, minted or
        committed.
      - refused over the coordinator epoch → ``{ok: false, reason, detail,
        epochs}`` with ``reason`` one of ``epoch_stale`` / ``epoch_required`` /
        ``cas_unissuable`` (no ``epochs``), and ``detail`` saying where the
        number comes from. Before the checkpoint is claimed, unless the store
        advanced after that look: then the claim stays with this controller,
        no version moved, and reads the registration had already ended stay
        ended, which this answer does not count.
      - watchdog degrade → fail-closed
        :data:`_RESTORE_REGISTER_DEGRADED_RESPONSE`
    """
    body = req._read_json()
    if body is None:
        return
    session_id = body.get("session_id")
    checkpoint_id = body.get("checkpoint_id")
    writes = body.get("writes")
    sid_err = validate_session_id(session_id)
    if sid_err:
        req._json(400, {"error": sid_err[1]})
        return
    cid_err = _validate_checkpoint_id(checkpoint_id)
    if cid_err:
        req._json(400, {"error": cid_err})
        return
    if not isinstance(writes, list):
        req._json(400, {"error": "writes must be a list of {member_path, fingerprint}"})
        return
    if len(writes) > MAX_CHECKPOINT_MEMBERS:
        req._json(400, {"error": f"writes exceeds {MAX_CHECKPOINT_MEMBERS} rows"})
        return
    entries: list[WorkspaceRestoreWrite] = []
    seen_keys: set[str] = set()
    for item in writes:
        if not isinstance(item, dict):
            req._json(400, {"error": "each write must be a JSON object"})
            return
        member_path = item.get("member_path", "")
        path_err = validate_path(member_path)
        if path_err:
            req._json(400, {"error": f"member_path: {path_err}"})
            return
        fingerprint = item.get("fingerprint")
        if not isinstance(fingerprint, str) or not _CONTENT_HASH_RE.match(fingerprint):
            req._json(400, {"error": "fingerprint must be a 64-hex sha-256 digest"})
            return
        # The service registers each write as a file, so two spellings of one
        # file would land on one row.
        member_key = file_key(coordinator, member_path)
        if member_key in seen_keys:
            req._json(400, {"error": "writes contains duplicate member_path values"})
            return
        seen_keys.add(member_key)
        entries.append(
            WorkspaceRestoreWrite(member_path=member_path, fingerprint=fingerprint)
        )

    epoch_claim = read_epoch_claim(body, required=coordinator.requires_epoch_token)
    if isinstance(epoch_claim, str):
        req._json(400, {"error": epoch_claim})
        return

    # CONTROLLER derived from the caller-asserted session_id, never a separate field (R9/R13).
    if _admit_caller(req, coordinator, _presented_caller(req, session_id)) is None:
        return
    controller = _session_owner_from_request(coordinator, session_id)
    now = monotonic_seconds()

    def work() -> dict:
        # Before the work: an answer never carries an epoch read after it.
        epoch = coordinator.registry.coordinator_epoch
        try:
            result = coordinator.service.register_workspace_restore(
                checkpoint_id=checkpoint_id,
                controller=controller,
                writes=entries,
                issued_at_tick=now,
                abort=abort,
                epoch_claim=epoch_claim,
            )
        except CheckpointUnknown as exc:
            return {"ok": False, "reason": exc.reason}
        except CheckpointRegistrationRefused as exc:
            return _restore_controller_refused_response(exc)
        except ValueError as exc:
            return {"ok": False, "reason": str(exc)}
        except _EPOCH_REFUSALS as exc:
            return {**_epoch_refused_body(exc), "detail": _RESTORE_EPOCH_DETAIL[exc.reason]}
        except OccCallerTransientError:
            # Retry-eligible: the controller is mid-transient (a peer's commit
            # invalidated it between read and CAS). Byte-stable reason.
            return {"ok": False, "reason": OCC_CALLER_TRANSIENT_REASON}
        except GiverFenced as exc:
            # The controller is the session-level identity, so a giver's
            # registration of a path it handed off is refused (#185);
            # ahead of the generic arm, which would answer it as prose.
            fenced = coordinator.registry.get_artifact(exc.artifact_id)
            return _giver_fenced_body(exc, path=fenced.name if fenced else None)
        except _OUTCOME_UNKNOWN_STORE_FAULTS:
            # Outcome unknown, never the generic arm's refusal.
            raise
        except CoherenceError as exc:
            return {"ok": False, "reason": str(exc)}
        body = {
            "ok": True,
            "checkpoint_id": checkpoint_id,
            "status": result.status,
            "detail": result.detail,
            "versions": dict(result.versions),
            "skipped": list(result.skipped),
            "refused": {
                path: conflict.reason for path, conflict in result.refused.items()
            },
            "invalidated": len(result.signals),
            "coordinator_epoch": epoch,
        }
        # #191: present only when this controller had already claimed.
        if result.retry_of_own_registration:
            body["retry_of_own_registration"] = True
        return body

    abort = WatchdogAbort()
    _run_or_degrade(
        req,
        coordinator,
        work,
        degraded_response=_RESTORE_REGISTER_DEGRADED_RESPONSE,
        abort=abort,
    )


def _handle_status(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """GET /status — drives the agent-coherence-status console script.

    R12 (Unit 6): three-tier disclosure model.

    | tier      | query                | extra requirement              |
    |-----------|----------------------|--------------------------------|
    | minimal   | (none) or detail=minimal | none                       |
    | metrics   | ?detail=metrics      | none — telemetry block only    |
    | full      | ?detail=full         | ``Coherence-Local-Operator: true`` header opt-in |

    ``minimal`` is the default and includes no absolute paths: the workspace
    root is reported as the sentinel ``.``, both as the top-level
    ``coordinator_root`` and as ``policy_summary.coordinator_root``. It
    carries no session names (R6: ``agent_name`` embeds the raw session id,
    so it is null below the operator tier; the non-reversible ``agent_id``
    and the per-artifact ``states`` map stay). ``metrics`` returns
    only the counter block — useful for operators scraping /status into a
    dashboard without leaking workspace state; it carries no sessions at
    all and is unaffected by R6. ``full`` is the legacy
    everything-block plus the absolute top-level ``coordinator_root``
    (``coordinator_pid`` is at the minimal tier too, P1 #7),
    gated by the explicit ``Coherence-Local-Operator: true`` header, an
    opt-in that keeps the operator's home-directory path and session names
    out of output fetched and pasted by accident. It is not a second factor:
    its value is a well-known string, so a same-user process that can read
    the bearer secret (Adversary 1 in auth.py) can send it too. Bearer auth,
    which the dispatcher enforces, is the only gate.

    #185: while a tracked artifact has a transfer record, its
    ``tracked_artifacts`` entry carries a ``handoff`` key at the minimal and
    full tiers, with session-level agent ids only; the full tier's key adds
    the record's ``created_at_unix_ts``. An entry with no record, and the
    metrics tier always, keep today's bytes.

    #195 — reclaim cause at the operator tier: every ``sessions[]`` row at
    ``detail=full`` carries ``reclaimed``, a map SIBLING to ``states``:
    ``{path: {"trigger": "reclaim_heartbeat" | "reclaim_max_hold", "reclaimed_at_unix_ts": int}}``
    for each artifact whose last write grant the stable-grant sweep pulled
    from this agent (the registry's ``last_reclaim_trigger`` /
    ``last_reclaim_tick`` slot). ``states`` keeps its meaning — held grants
    only, INVALID omitted — so a consumer that never reads ``reclaimed`` sees
    exactly today's body. A voluntary release, a peer preemption and a commit
    record no slot and leave ``reclaimed`` empty. The slot clears only on the
    next M/E acquire, so an entry means "this session's most recent write
    grant on this path was reclaimed and it has held none since": a re-read
    granted SHARED shows the path in ``states`` and keeps it in ``reclaimed``,
    and a peer invalidating that read leaves the original trigger and time.
    Over the hooks a re-read is granted SHARED even when no other session
    holds the path: the pre-read's re-grant of a stale or held reader does
    not capture the read generation, so the session's compare-and-swap stays
    refused ``stale_read_generation`` and the path stays listed until its
    next pre-edit, the M/E acquire that clears the slot. (Only the library's
    ``CoordinatorService.fetch`` grants a sole reader EXCLUSIVE.) A pair held
    M/E is never listed. Both maps come from one registry read.
    ``reclaimed_at_unix_ts`` is when the sweep reclaimed the grant, in whole
    unix seconds like the other ``*_unix_ts`` fields. The key is absent below
    the operator tier. An agent that is unnamed, holds nothing and is listed
    only for a reclaim gets a row only while its newest reclaim is younger
    than ``_RECLAIM_ONLY_ROW_MAX_AGE_SEC`` (24h), so dead sessions do not pile
    up.

    #187 — the inputs to a reclaim, at the operator tier: each
    ``tracked_artifacts`` entry carries ``owner_generation`` (an int), and
    each ``sessions[]`` row, reclaim-only rows included, carries ``grants``,
    ``{path: {"granted_at_unix_ts": int | None}}`` for exactly the paths the
    row holds EXCLUSIVE or MODIFIED, and ``last_heartbeat_unix_ts``, the
    agent's last heartbeat, or null with none on record. The state decides
    what ``grants`` lists, because the state is what the sweep acts on: a
    write grant with no tick on record is listed with a null time (no
    max-hold limit applies to it), and a read is never listed. The body also
    carries ``grant_heartbeat_timeout_sec`` and ``grant_max_hold_sec``, the
    thresholds the running sweep enforces, null when lifecycle started none.
    All of it comes from the same registry read as ``states`` and
    ``reclaimed``; the times are the sweep's tick basis, whole unix seconds.
    None of it appears below the operator tier.

    On a store that keeps the time itself (Postgres) those three stamps,
    ``granted_at_unix_ts``, ``last_heartbeat_unix_ts`` and
    ``reclaimed_at_unix_ts``, are the store's clock, not this host's. The
    operator tier then also carries ``store_clock_unix_ts``, an int: the
    store's clock, read in the same hold, and so the time to compute their ages
    from. A SQLite body has no such key, nor has a degraded answer or a lower
    tier. A store that cannot say what time it is gives the degraded answer.

    #278 — what the foreign-write detector found, at the operator tier: a
    ``tracked_artifacts`` entry the detector has counted anything for carries
    ``foreign_writes``, ``{"foreign": n, "lag_suppressed": n, "mediated": n}``
    with zero buckets omitted -- the store's per-file totals, which the offline
    report reads too. An entry with no counts, and every tier below, keep
    today's bytes.

    #238 — a bounded wait for the registry: the minimal and full tiers wait
    for the registry lock on the request thread, through the registry's own
    ``abort_guard(deadline=...)``, until the request's watchdog deadline
    (``HANDLER_TIMEOUT_SEC``) or until only ``_STATUS_READ_RESERVE_SEC`` of
    :data:`_STATUS_CLIENT_TIMEOUT_SEC` remains, whichever comes first. A lock
    won in time is read in one hold as before. Past that deadline the tier
    answers 200 with the keys it normally carries -- ``policy_summary`` with
    its pattern lists at the full tier, the counters, the thresholds at the
    full tier -- with ``tracked_artifacts`` and ``sessions`` null and
    ``"degraded": true`` added, and counts the timeout in
    ``watchdog_timeouts_total``, which that same body shows. Nothing is left
    running behind it. ``degraded`` never appears in a normal body, and a null
    list means "cannot tell", never "nothing tracked". A store that fails the
    read -- ``CasRetryable``, or the Postgres binding's refusal, which a
    closed registry or a reconnect its bind check refuses raises -- gets the
    same degraded answer, logged once, and counts no timeout, since no wait
    ran out. Any other failure of the read keeps the dispatcher's 500.
    Pre-grep bounds its registry lookup the same way (:func:`_handle_pre_grep`).

    AC-07 — metrics-tier stability contract (operator-facing):

      Fields PRESENT in the metrics tier are stable within a major
      version. ``coordinator_uptime_seconds``, ``coordinator_backend``,
      ``coordinator_version``, ``registry_schema_version`` (#294),
      ``pre_edit_if_unheld``, ``pre_edit_commit_landing`` (#670),
      ``pre_edit_commit_landing_refusals_total``,
      ``commit_landing_expired_admits_total``, ``watchdog_timeouts_total``,
      ``watchdog_queue_overflows_total``,
      ``handler_concurrency_overflows_total``,
      ``in_flight_drain_timed_out``, ``cold_start_duration_ms``,
      ``endpoint_counters``, ``intra_task_acquire_release_total``,
      ``stale_warning_emitted_total``, ``stale_warning_reread_total``,
      ``sweep_reclaims_total``, ``sweep_reclaims_by_trigger`` (#195),
      ``fold_profile``, ``fold_table_unicode``.

      ``fold_profile`` is how this coordinator keys file names: ``caseless``,
      ``nfd`` or ``none``, the profile the start found for the workspace
      disk, or ``cannot_tell`` for a disk it could not classify (or a start
      without the single-writer lock), which keys names as ``none``.
      ``fold_table_unicode`` is the Unicode version of the fold table. Both
      are facts about this start, so every tier and the degraded answer
      carry them.

      ``registry_schema_version`` is an int: the store format this
      coordinator writes, numbered on the ledger of the backend it serves
      from -- the SQLite registry's ``SCHEMA_USER_VERSION``, or the Postgres
      binding's schema version. Its VALUE moves with each schema step, which
      is the point of the field -- an older release refuses a store at a newer
      version -- while the KEY is stable like the rest. Only this coordinator
      sends it: the Node coordinator's body carries neither it nor
      ``coordinator_backend``, and its ``schema_version`` counts a different
      ledger.

      ``registry_backend`` is ``"postgres"`` on a coordinator that serves from
      a Postgres store, at every tier and in the degraded answer, and absent
      otherwise: its absence means SQLite, so a SQLite body keeps its bytes.
      Read ``registry_schema_version`` against it: one number on the two
      backends names two different schemas.

      ``pre_edit_if_unheld`` is JSON ``true``: this build refuses a pre-edit
      that sends ``if_unheld: true`` while another agent holds the path. An
      older build of this coordinator has no such key and ignores the flag,
      and the version does not tell the two apart. The Node coordinator
      sends the key at every tier from plugin releases after 0.6.0; plugin
      0.6.0 and earlier ignore the flag and send no key.

      ``pre_edit_commit_landing`` is JSON ``true``: this build refuses a
      pre-edit that sends ``on_commit_landing: "refuse"`` on a strict path
      while another session's compare-and-swap commit of the file is
      recorded and its bytes have not replaced the file (#670). An older
      build, and the Node coordinator, send no such key and ignore the
      request key. ``pre_edit_commit_landing_refusals_total`` counts those
      refusals; ``commit_landing_expired_admits_total`` counts such
      pre-edits admitted only because the commit's bound passed, the one
      sign that a commit never landed or landed after the bound.

      Fields may be ADDED in minor versions (additive change is
      non-breaking for dashboards using selective key access).

      Fields are REMOVED only in major versions and only after at
      least one minor-version release where the field is emitted
      ALONGSIDE its replacement as a deprecated alias (see AC-02
      for the ``coordinator_uptime_s`` → ``coordinator_uptime_seconds``
      precedent — alias ships through v0.1.x; remove at v0.2.0).

      Fields EXPLICITLY OMITTED from metrics tier vs. full tier:
      ``tracked_artifacts``, ``sessions``, ``policy_summary``,
      ``coordinator_root``, ``coordinator_pid``,
      ``grant_heartbeat_timeout_sec``, ``grant_max_hold_sec`` (#187),
      ``degraded`` (#238). Operators wanting
      these for a dashboard must call ``?detail=full`` with the
      ``Coherence-Local-Operator: true`` header.
    """
    detail = _parse_detail_query(getattr(req, "_query_string", ""))
    if detail == "full":
        if req.headers.get("Coherence-Local-Operator", "").lower() != "true":
            req._json(403, {
                "error": (
                    "detail=full requires the Coherence-Local-Operator: true "
                    "opt-in header in addition to the Bearer secret (R12)."
                ),
            })
            return

    counters = _status_counters(coordinator)
    if detail == "metrics":
        req._json(200, {"detail": "metrics", **counters})
        return

    # PERF-1: single batched snapshot — replaces 2N SELECTs (one
    # get_artifact + one get_state_map per artifact) with 2 SELECTs total
    # held under one registry lock so the view is consistent. #185: the
    # transfer rows ride the same hold as a third SELECT, so each record's
    # liveness is judged against the version its entry shows. #195: at the
    # operator tier, the only one that shows them, the reclaim slots ride the
    # agent-state SELECT itself, so a reclaim cannot land between the state a
    # row shows and the cause it lists. #187: the grant detail (each pair's
    # grant tick, each agent's heartbeat, each artifact's generation) rides
    # the same hold, at the operator tier only.
    #
    # #238: the hold is taken through the guard, which stops waiting at the
    # wait cap; the snapshot's own lock acquire then re-enters at once, so
    # the read is still one hold. Only the wait is bounded: a lock won by the
    # cap is read to the end, in the time the read reserve leaves.
    operator_tier = detail == "full"
    try:
        with coordinator.registry.abort_guard(deadline=_status_wait_deadline(req)):
            snapshot = coordinator.registry.status_snapshot(
                include_transfers=True,
                include_reclamations=operator_tier,
                include_grant_detail=operator_tier,
            )
            # #278: the foreign-write detector's per-file counts, at the
            # operator tier only (they say which files changed behind the
            # coordinator's back), in the same hold as the rows they annotate.
            foreign_writes_by_artifact = (
                coordinator.registry.foreign_write_totals() if operator_tier else {}
            )
            # Read with the stamps it is compared with, and only at the tier
            # that lists them. A store that cannot say makes the whole answer
            # "cannot tell": this host's clock is not a stand-in for it.
            store_now = store_time_now(coordinator.registry) if operator_tier else None
    except RegistryLockTimeout:
        # #238: counted BEFORE the counters are read, so the answer reports
        # its own timeout, and logged as a degraded hook is.
        coordinator.increment_watchdog_timeout()
        logger.warning(
            "/status could not take the registry lock within its budget; "
            "answering without the registry"
        )
        req._json(200, _degraded_status_body(coordinator, detail))
        return
    except store_faults() as exc:
        # The store failed the read: the same "cannot tell" answer, but no
        # wait ran out, so no watchdog timeout is counted. The fault's text
        # names no URL, user or driver message.
        logger.warning("/status could not read the store (%s); answering without the registry", exc)
        req._json(200, _degraded_status_body(coordinator, detail))
        return
    artifact_by_id, state_by_artifact, transfer_by_artifact = snapshot[:3]
    reclamation_by_artifact = snapshot[3] if operator_tier else {}
    granted_at_by_artifact, last_heartbeat_by_agent = (
        snapshot[4] if operator_tier else ({}, {})
    )
    named_agents = coordinator.agent_names_snapshot()

    tracked: list[dict] = []
    for artifact_id, meta in artifact_by_id.items():
        entry: dict[str, Any] = {
            "path": meta["name"],
            "version": meta["version"],
            "id": str(artifact_id),
        }
        if detail == "full":
            # #199 §2: writer attribution is workspace-state disclosure (it
            # names which session wrote what), so it rides the operator-gated
            # tier only — the minimal-tier question is #198's to settle.
            # Read from the same status_snapshot row, not per-artifact
            # last_writer_for calls, which would reopen the PERF-1 N+1.
            # ``last_writer_agent_id`` is the registry's own handle: it joins
            # against ``sessions[].agent_id`` (whose ``agent_name`` this tier
            # already shows) and survives a restart. No session id is derived
            # from it: the only way back from an agent id to a session is the
            # process-local name map, which the ``sessions[]`` join already
            # consults, and which is empty for a writer from before a restart.
            # The timestamp is null when nothing has committed: ``updated_at``
            # then stamps the first observation, not a write.
            writer = meta.get("last_writer_id")
            entry["last_writer_agent_id"] = str(writer) if writer else None
            entry["last_writer_at_unix_ts"] = meta.get("updated_at") if writer else None
            # #187: the ownership generation moves when a write claim ends
            # without a version move (a reclaim, a release, a handoff from
            # M/E), the one change a version comparison cannot see.
            entry["owner_generation"] = meta["owner_generation"]
            # #278: only on an entry the detector has counted something for,
            # so every other entry keeps its bytes.
            foreign_writes = foreign_writes_by_artifact.get(artifact_id)
            if foreign_writes:
                entry["foreign_writes"] = dict(foreign_writes)
        # #185: the path's transfer record, only while one exists, so an
        # entry with no record keeps today's bytes at every tier.
        transfer = transfer_by_artifact.get(artifact_id)
        if transfer is not None:
            record, live = transfer
            entry["handoff"] = _status_handoff_projection(
                record, live=live, operator_tier=detail == "full"
            )
        tracked.append(entry)

    # The HOLDER set comes from the registry; a NAME comes from the adapter.
    # They are not the same set. ``_agent_names`` is process-local, seeded
    # empty, and written only by ``register_session`` on hook traffic — so
    # walking it as the outer loop dropped every grant that outlived the
    # coordinator process that issued it, while the durable ``agent_states``
    # row kept arbitrating (a peer's pre-edit still collides against a holder
    # the payload never named). Build from the registry, then label.
    #
    # #187: the operator tier's ``grants`` are the write grants the
    # sweep can reclaim, projected by STATE in the same walk. The live grant
    # paths set the tick on an M/E acquire and clear it on leaving M/E, so
    # state and tick agree; a ledger another runtime wrote need not, and the
    # sweep acts on the state. So an M/E pair is listed even with no tick
    # (null: the max-hold limit does not apply to it) and a pair in any other
    # state is not, whatever tick it carries.
    states_by_agent: dict[UUID, dict[str, str]] = {}
    grants_by_agent: dict[UUID, dict[str, dict[str, int | None]]] = {}
    for artifact_id, meta in artifact_by_id.items():
        for agent_id, state in state_by_artifact[artifact_id].items():
            if state == MESIState.INVALID:
                continue
            states_by_agent.setdefault(agent_id, {})[meta["name"]] = state.name
            if operator_tier and state in _M_OR_E_STATES:
                grants_by_agent.setdefault(agent_id, {})[meta["name"]] = {
                    "granted_at_unix_ts": granted_at_by_artifact.get(artifact_id, {}).get(agent_id),
                }

    # #195: the reclaim cause, operator tier only (the same disclosure call as
    # #199's writer attribution: it says which session lost which path, and
    # when). A SIBLING map, never folded into ``states``: ``states`` is "what
    # this session holds", and every consumer that reads it (the status CLI,
    # dashboards, the corpus) keeps that answer byte-for-byte.
    #
    # It is history, not current state: the pair's last write grant ended in
    # a sweep reclaim and it has held none since. A re-read granted SHARED does
    # not version the edit the reclaim stranded, so the path stays listed
    # beside that SHARED state; only an M/E acquire clears the slot. Over the
    # hooks that is the session's next pre-edit: the pre-read re-grants a
    # stale reader SHARED even when no other session holds the path, and that
    # re-grant is not a claim, so the compare-and-swap stays refused too. A
    # pair still write-held is never listed, so a path is never both held for
    # writing and reclaimed.
    reclaimed_by_agent: dict[UUID, dict[str, dict[str, Any]]] = {}
    for artifact_id, slots in reclamation_by_artifact.items():
        meta = artifact_by_id[artifact_id]
        snap_states = state_by_artifact[artifact_id]
        for agent_id, (trigger, tick) in slots.items():
            # Defensive: a write grant clears the slot, so this runtime never
            # leaves one on a held pair; a ledger another writer touched might.
            if snap_states.get(agent_id) in _M_OR_E_STATES:
                continue
            reclaimed_by_agent.setdefault(agent_id, {})[meta["name"]] = {
                "trigger": trigger,
                "reclaimed_at_unix_ts": tick,
            }

    # R6: ``agent_name`` renders the raw session id verbatim
    # (``session_to_agent_name`` → ``claude-session-<sid>``, and the SB-25
    # subagent form carries it too), so every tier that listed a session row
    # republished that session's identifier alongside its per-artifact state.
    # Below the operator tier the row keeps ``agent_id`` — already a uuid5 of
    # the session id and documented at ``session_to_agent_id`` as not
    # reversible — and drops the name. Nothing new is derived here: a second
    # derivation would duplicate the one the Node backend is parity-pinned to.
    # The null-name row is the shape the unnamed-holder branch below already
    # emits and the status CLI already renders.
    name_visible = detail == "full"
    sessions: list[dict] = []
    named_ids: set[UUID] = set()
    def _row(agent_id: UUID, name: str | None) -> dict[str, Any]:
        row: dict[str, Any] = {
            "agent_name": name,
            "agent_id": str(agent_id),
            "states": states_by_agent.get(agent_id, {}),
        }
        if operator_tier:
            row["reclaimed"] = reclaimed_by_agent.get(agent_id, {})
            # #187: on every operator row, reclaim-only ones included -- a
            # heartbeat is per agent, and an agent with no ledger row (one
            # that only stopped) still has one on record.
            row["grants"] = grants_by_agent.get(agent_id, {})
            row["last_heartbeat_unix_ts"] = last_heartbeat_by_agent.get(agent_id)
        return row

    for agent_id, name in named_agents:
        named_ids.add(agent_id)
        sessions.append(_row(agent_id, name if name_visible else None))
    # ``agent_name`` is null rather than a guess: ``session_to_agent_id`` is a
    # uuid5 of the session id, so the session id is NOT recoverable from the
    # row. An entry keyed on the raw agent id is the honest answer, and it is
    # strictly more than the empty list these holders used to render as.
    # #195: at the operator tier an agent whose ONLY entry is a reclaim gets a
    # row too — a reclaimed session that never re-registered after a restart
    # is exactly the one a supervisor must not mistake for a clean finish.
    # ``reclaimed_by_agent`` is empty below that tier, so those rows are
    # unchanged.
    # The reclaim-only rows are bounded by the age of the agent's newest
    # reclaim (``_RECLAIM_ONLY_ROW_MAX_AGE_SEC``) so dead sessions do not
    # accumulate in the table for ever.
    reclaim_row_cutoff = (monotonic_seconds() if store_now is None else store_now) - _RECLAIM_ONLY_ROW_MAX_AGE_SEC
    recently_reclaimed = {
        agent_id
        for agent_id, paths in reclaimed_by_agent.items()
        if max(slot["reclaimed_at_unix_ts"] for slot in paths.values()) >= reclaim_row_cutoff
    }
    for agent_id in sorted(
        (states_by_agent.keys() | recently_reclaimed) - named_ids, key=str
    ):
        sessions.append(_row(agent_id, None))

    body = _status_body(coordinator, detail, counters)
    body["tracked_artifacts"] = tracked
    body["sessions"] = sessions
    if store_now is not None:
        body["store_clock_unix_ts"] = store_now
    req._json(200, body)


def _degraded_status_body(coordinator: CoordinatorHTTPServer, detail: str) -> dict[str, Any]:
    """#238: the tier's body built only from what needs no registry, its two
    registry lists null -- never empty, which a reader takes for "nothing
    tracked" -- and marked ``degraded``. The counters are read now, so the
    body reports a timeout counted just before it."""
    degraded = _status_body(coordinator, detail, _status_counters(coordinator))
    degraded["degraded"] = True
    return degraded


def _status_counters(coordinator: CoordinatorHTTPServer) -> dict[str, Any]:
    """The ``/status`` counter block, at every tier.

    Present at every tier so the telemetry-only consumer (?detail=metrics)
    doesn't pay for the artifact/session walk. KTD-J (Unit 8) adds
    per-endpoint + product-signal counters alongside the existing
    watchdog/concurrency counters. M-03 / finding #31: use
    counters_snapshot() instead of reaching into private attrs directly —
    single source of truth for the counter set. AC-02 cross-backend parity:
    KTD-J naming convention locks the full-word ``_seconds`` suffix for
    duration fields. Node emits ``coordinator_uptime_seconds``; Python now
    matches. The old ``coordinator_uptime_s`` field is emitted ALONGSIDE the
    new one for one release as a backward-compat alias (consumers can detect
    which field to read by checking which is present, or just read the
    canonical name). Deprecation note in docs/metrics.md (TODO)."""
    _uptime = coordinator.uptime_s
    return {
        "coordinator_uptime_seconds": _uptime,
        "coordinator_uptime_s": _uptime,  # AC-02: deprecated alias, removed in v0.2
        "coordinator_backend": "python",
        "coordinator_version": _COORDINATOR_VERSION,
        # #294: the store format this coordinator writes, for the backend it
        # serves from. Opening a store either brings it to that backend's
        # version or refuses it, so the constant names the served store without
        # a registry read -- the metrics tier and the degraded answer make none.
        # Never the bare ``schema_version``: the Node coordinator sends that
        # from its own migration ledger, whose numbers mean different schemas.
        "registry_schema_version": store_schema_version(coordinator.registry_backend),
        # Only a Postgres-backed coordinator names its backend, so a SQLite
        # body keeps its bytes and a reader takes the key's absence for SQLite.
        **_registry_backend_field(coordinator.registry_backend),
        # A pre-edit that sends ``if_unheld: true`` is refused while another
        # agent holds the path. A coordinator without this key ignores the flag
        # and displaces the holder, so a client that relies on the refusal reads
        # this first. A fact about this build: it makes no registry read, so the
        # metrics tier and the degraded answer carry it too.
        "pre_edit_if_unheld": True,
        # #670: a pre-edit that sends ``on_commit_landing: "refuse"`` on a
        # strict path is refused while another session's compare-and-swap
        # commit of the file has not landed. A coordinator without this key
        # ignores the key and admits the write. A fact about this build, like
        # the key above.
        "pre_edit_commit_landing": True,
        # How this coordinator keys file names, so a client keys its own
        # records alike: facts about this start, not registry reads, so the
        # metrics tier and the degraded answer carry them too.
        "fold_profile": _advertised_fold_profile(coordinator.fold_profile),
        "fold_table_unicode": FOLD_TABLE_UNICODE_VERSION,
        # Whether the workspace's reconciler file named a reconciler at this
        # start, so only it may settle an effect record. Never the identity:
        # a reconciler checks this before each pass, and the file can change
        # under a coordinator that runs on.
        "effect_reconciler_named": coordinator.effect_reconciler is not None,
        **coordinator.counters_snapshot(),
    }


def _registry_backend_field(backend: str) -> dict[str, str]:
    """``/status``'s ``registry_backend``: present only when the coordinator
    serves from Postgres, so its absence means SQLite."""
    return {"registry_backend": backend} if backend == POSTGRES_BACKEND else {}


def _advertised_fold_profile(result: _fs_profile.FoldProfileResult) -> str:
    """``/status``'s ``fold_profile``: the profile names are keyed by, or
    ``cannot_tell`` for a disk the start could not classify (keyed as
    ``none``), so it is not mistaken for one that folds nothing."""
    return "cannot_tell" if result.status == "cannot_tell" else result.profile


def _status_wait_deadline(req: _RequestProtocol) -> float:
    """#238: when ``/status`` stops waiting for the registry lock --
    the request's watchdog deadline, or the moment only
    ``_STATUS_READ_RESERVE_SEC`` remains of :data:`_STATUS_CLIENT_TIMEOUT_SEC`,
    whichever comes first, so a lock won at the cap still leaves the read time
    to answer before the client gives up. Nothing earlier in the request
    starts the deadline, so both are measured from now."""
    reserve_cap = time.monotonic() + _STATUS_CLIENT_TIMEOUT_SEC - _STATUS_READ_RESERVE_SEC
    return min(_start_watchdog_deadline(req), reserve_cap)


def _status_body(
    coordinator: CoordinatorHTTPServer, detail: str, counters: dict[str, Any]
) -> dict[str, Any]:
    """A minimal- or full-tier ``/status`` body with everything but its two
    registry lists, ``tracked_artifacts`` and ``sessions``, which it leaves
    null: the caller fills them from the snapshot, or a degraded answer (#238)
    sends them null. One builder, so the degraded body carries exactly the
    keys, in the order, the normal body of its tier does."""
    # The pattern lists are workspace-relative paths and globs. Publishing
    # them at the minimal/metrics tiers would expose the operator's directory
    # layout to non-operator callers — ask for them only at the full tier;
    # the counts are in the summary at every tier.
    policy_summary = coordinator.policy.summary(include_patterns=detail == "full")
    if detail != "full":
        # The summary carries the absolute root too: below the operator tier it
        # gets the same sentinel as the top-level key, or the default tier
        # publishes $HOME / directory layout through it anyway.
        policy_summary = {**policy_summary, "coordinator_root": "."}
    body: dict[str, Any] = {
        "detail": detail,
        "tracked_artifacts": None,
        "sessions": None,
        "policy_summary": policy_summary,
        # P1 #7: coordinator_pid is in the minimal tier too. Process IDs
        # are public on POSIX (anyone with `ps` sees them) so this is
        # not a disclosure beyond the trust boundary the threat model
        # already accepts. Operators use this field to verify "is the
        # coordinator I think is running actually mine" — restoring it
        # closes the regression Unit 6 R12 introduced when it moved pid
        # behind the operator-header gate. The contract is also
        # documented in CLAUDE.md and used by status-rendering CLIs.
        "coordinator_pid": os.getpid(),
        **counters,
    }
    if detail == "full":
        # Full tier still adds the absolute workspace root — that DOES
        # leak $HOME / directory layout and stays gated behind the
        # Coherence-Local-Operator: true header.
        body["coordinator_root"] = str(coordinator.coordinator_root)
        # #187 R4: the thresholds the running sweep enforces, so an operator
        # can compute when it reclaims each listed grant. None (null) when
        # lifecycle started no sweep, or one that cannot enforce them.
        body["grant_heartbeat_timeout_sec"] = coordinator.grant_heartbeat_timeout_sec
        body["grant_max_hold_sec"] = coordinator.grant_max_hold_sec
    else:
        # Minimal: the top-level root is the sentinel ".", like the summary's
        # own ``coordinator_root`` above.
        body["coordinator_root"] = "."
    return body


def _parse_detail_query(query: str) -> str:
    """R12 (Unit 6): map a raw ``?detail=...`` query string to one of
    ``{minimal, metrics, full}``. Unknown values fall back to ``minimal``
    so a typo never exposes more than the default tier."""
    if not query:
        return "minimal"
    for part in query.split("&"):
        if "=" not in part:
            continue
        key, _, value = part.partition("=")
        if key.strip() == "detail":
            v = value.strip().lower()
            if v in ("minimal", "metrics", "full"):
                return v
            return "minimal"
    return "minimal"


DRAIN_REFUSAL_ERROR = (
    "coordinator is stopping; it refused this request and recorded nothing. "
    "Retry once a coordinator serves this workspace again."
)

MIGRATION_DRAIN_TIMEOUT_SEC = 5.0
"""ADV-001: how long the migration handler waits for in-flight non-pre-edit
handlers (post-edit, pre-read, etc.) to complete before invalidating
remaining grants + scheduling shutdown. Same magnitude as
``IN_FLIGHT_DRAIN_TIMEOUT_SEC`` since the drain semantics are the same;
keeping them as separate constants documents intent."""


def _handle_prepare_for_migration(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> None:
    """POST /admin/prepare-for-migration — drain → release-all-grants → shutdown.

    The operator runs ``agent-coherence-coordinator --prepare-for-migration``
    to drain and stop this coordinator; it converts no store.

    ADV-001 (fix): the prior implementation invalidated grants
    synchronously then scheduled shutdown 100ms later. That race let a
    pre-edit landing at T=50ms mint an EXCLUSIVE grant that the
    invalidation step at T=51ms revoked — and the agent's matching
    post-edit at T=150ms hit a dead coordinator (silent failure).

    New sequence:

    1. Flip ``coordinator._migration_draining = True``. Dispatcher
       starts rejecting NEW write initiations (``_MIGRATION_REJECTED_ROUTES``)
       with HTTP 503 and ``DRAIN_REFUSAL_ERROR``.
       Other endpoints (post-edit, pre-read, session-stop, /status,
       policy mutations) continue to serve so in-flight chains can
       finish naturally.
    2. Background thread waits up to ``MIGRATION_DRAIN_TIMEOUT_SEC``
       for the in-flight handler counter to reach zero. In-flight
       pre-edit→post-edit pairs complete normally during this window.
    3. After drain, snapshot every (agent, artifact) pair still in
       MODIFIED or EXCLUSIVE state — these are orphaned grants from
       sessions that pre-edited but never post-edited (already broken).
       Invalidate each so the new backend doesn't inherit them. A store
       read that fails ends this walk, logged as one error, and step 4
       still runs.
    4. ~100ms later (kernel send buffer flush window for the response),
       stop the coordinator the way its owner does
       (:meth:`CoordinatorHTTPServer.request_shutdown`), so a spawned
       coordinator also frees the workspace lock and its worker exits.

    Returns immediately with ``{ok:true, draining:true,
    drain_timeout_ms}``. The CLI polls /status until the coordinator
    becomes TCP-unreachable; counts/errors land in the coordinator log
    rather than the HTTP response (the response goes out before the
    drain completes).

    Requires the same elevated-tier signal as /status?detail=full:
    Bearer + ``Coherence-Local-Operator: true`` header.

    Security note (SEC-01): the ``Coherence-Local-Operator: true``
    header value is a static, well-known string embedded in public
    source — it does NOT constitute a second factor against Adversary
    1 (same OS user who can read the 0600 hook.secret file). This
    endpoint is a DoS surface within the Adversary 1 boundary: a
    same-UID process with hook.secret access can force coordinator
    shutdown. Accepted per the v0.1 threat model. The header serves as
    an explicit opt-in signal for operator-automation tooling, not as
    a security gate.
    """
    if req.headers.get("Coherence-Local-Operator", "").lower() != "true":
        req._json(403, {
            "error": (
                "prepare-for-migration requires the Coherence-Local-Operator: "
                "true opt-in header (operator-only endpoint)."
            ),
        })
        return

    # Idempotent: a second call while already draining returns the same
    # accepted-but-already-running envelope.
    if coordinator.migration_draining:
        req._json(200, {
            "ok": True,
            "draining": True,
            "already_in_progress": True,
        })
        return

    coordinator._migration_draining = True
    SHUTDOWN_DELAY_MS = 100

    def _drain_invalidate_and_shutdown() -> None:
        """Background sequence: drain in-flight handlers (during which
        pre-edit→post-edit pairs complete naturally), invalidate any
        remaining M/E grants (orphans from sessions that pre-edited
        but never post-edited), schedule shutdown.
        """
        # Step 1: wait for in-flight handlers to drain. The current
        # handler holds one slot itself, so account for that by
        # comparing against 1 rather than 0. After this handler
        # returns, the counter drops to its true in-flight value
        # which the second pass observes.
        deadline = time.monotonic() + MIGRATION_DRAIN_TIMEOUT_SEC
        while time.monotonic() < deadline:
            with coordinator._in_flight_lock:
                # Strictly less than 2 means: just this handler still
                # in flight (1), or fewer (handler already returned).
                if coordinator._in_flight <= 1:
                    break
            time.sleep(0.020)

        # Step 2: invalidate any remaining M/E grants (orphans). A store read
        # that fails ends the walk as one logged error, and shutdown still
        # follows: the operator asked this coordinator to stop, and a drain
        # thread that died here would leave it serving. The catch is broad for
        # that reason, as the fold merge's is. The answer went out already.
        now = monotonic_seconds()
        released = 0
        errors: list[dict[str, str]] = []
        try:
            for artifact_id in list(coordinator.registry.artifact_ids()):
                state_map = coordinator.registry.get_state_map(artifact_id)
                for agent_id, state in list(state_map.items()):
                    if state not in (MESIState.MODIFIED, MESIState.EXCLUSIVE):
                        continue
                    artifact = coordinator.registry.get_artifact(artifact_id)
                    if artifact is None:
                        continue
                    try:
                        coordinator.service.invalidate(
                            agent_id=agent_id,
                            artifact_id=artifact_id,
                            new_version=artifact.version,
                            issuer_agent_id=agent_id,
                            issued_at_tick=now,
                        )
                        released += 1
                    except CoherenceError as exc:
                        errors.append({
                            "artifact_id": str(artifact_id),
                            "agent_id": str(agent_id),
                            "reason": str(exc),
                        })
        except Exception as exc:  # noqa: BLE001 — shutdown must follow whatever the walk raised
            logger.error(
                "prepare-for-migration stopped releasing grants (%s: %s); "
                "shutting down with the rest unreleased", type(exc).__name__, exc,
            )
        logger.info(
            "prepare-for-migration drained: released=%d errors=%d",
            released, len(errors),
        )
        if errors:
            for e in errors:
                logger.warning("prepare-for-migration invalidate error: %s", e)

        # Step 3: schedule shutdown ~100ms later so any further status
        # polls from the CLI see the draining state once before TCP
        # becomes unreachable.
        time.sleep(SHUTDOWN_DELAY_MS / 1000.0)
        try:
            # The owner's stop, not shutdown() alone (#510): it also frees
            # the workspace lock and lets a detached worker exit.
            coordinator.request_shutdown()
        except Exception:  # pragma: no cover — best-effort cleanup
            logger.exception("scheduled shutdown after prepare-for-migration failed")

    threading.Thread(
        target=_drain_invalidate_and_shutdown,
        name="prepare-for-migration-drain",
        daemon=True,
    ).start()

    req._json(200, {
        "ok": True,
        "draining": True,
        "drain_timeout_ms": int(MIGRATION_DRAIN_TIMEOUT_SEC * 1000),
        "shutdown_scheduled_in_ms": int(MIGRATION_DRAIN_TIMEOUT_SEC * 1000) + SHUTDOWN_DELAY_MS,
    })


_ROUTES: dict[tuple[str, str], Callable] = {
    ("POST", "/hooks/pre-read"): _handle_pre_read,
    # The effect fence: "may this irreversible effect still fire, and if not,
    # WHY". A route of its own rather than a flag on pre-read, whose response
    # already varies by freshness. Registered HERE so it rides the one
    # dispatcher seam (Host -> Bearer -> migration gate -> endpoint counter ->
    # handler) like every other route; read-only toward the registry, so it
    # stays out of _MIGRATION_REJECTED_ROUTES.
    ("POST", "/hooks/effect-fence"): _handle_effect_fence,
    ("POST", "/hooks/pre-edit"): _handle_pre_edit,
    ("POST", "/hooks/post-edit"): _handle_post_edit,
    # Unit 6: OCC commit. Version-checked CAS that bypasses the pre-edit
    # EXCLUSIVE acquire (the OCC writer stays S/I).
    ("POST", "/hooks/post-edit-cas"): _handle_post_edit_cas,
    ("POST", "/hooks/session-stop"): _handle_session_stop,
    # SB-10 U2 — post-compaction re-grounding. Registered HERE so it rides
    # the central verify_bearer + verify_host seam (KTD7: no operator
    # header, no parallel router). Read-only toward the registry; stays out
    # of _MIGRATION_REJECTED_ROUTES because it initiates no writes.
    ("POST", "/hooks/session-start"): _handle_session_start,
    # v0.1.1 KTD-N — H4 mitigation: catch model routing-around-via-Bash/Grep
    # to bypass the Read-only stale-read warning. Per the v0.2 Phase 0
    # falsifiability experiment, the model retries Read 2-5 times then
    # routes via `bash cat plan.md`; unhooked Bash means silent stale miss.
    ("POST", "/hooks/pre-bash"): _handle_pre_bash,
    ("POST", "/hooks/pre-grep"): _handle_pre_grep,
    ("POST", "/policy/track"): _handle_policy_track,
    ("POST", "/policy/untrack"): _handle_policy_untrack,
    # SB-17 / TX-1 Unit 8 — snapshot-session endpoints. Registered HERE so they
    # ride the central verify_bearer + verify_host seam the dispatcher applies
    # to every route (NO parallel router; R9 / Unit 8 endpoint-auth obligation).
    ("POST", "/session/begin"): _handle_session_begin,
    ("POST", "/session/read"): _handle_session_read,
    ("POST", "/session/commit"): _handle_session_commit,
    ("POST", "/session/commit_all"): _handle_session_commit_all,
    ("POST", "/session/heartbeat"): _handle_session_heartbeat,
    # Caller-principal plan U4 — the mint. Registered HERE so it rides the one
    # dispatcher seam (Host -> Bearer -> migration gate -> counter -> handler).
    # Out of _MIGRATION_REJECTED_ROUTES: a binding is durable metadata with no
    # version bump and no grant (the checkpoint-create rationale), and a
    # claimant that loses its response to a restart recovers it by nonce.
    # Python-only: the sibling Node coordinator answers 404 here; U6 declares
    # that asymmetry with a corpus fixture rather than leaving it silent.
    ("POST", "/principal/claim"): _handle_principal_claim,
    # #185 — the four grant-handoff verbs, require-class. Registered HERE so
    # they ride the one dispatcher seam. Out of _MIGRATION_REJECTED_ROUTES: a
    # transfer initiates no write, and its epoch move is the release-class
    # bump the drain performs itself; accept, decline and withdraw only
    # relabel a record. Python-only: the Node backend answers them 404.
    ("POST", "/handoff/transfer"): _handle_handoff_transfer,
    ("POST", "/handoff/accept"): _handle_handoff_accept,
    ("POST", "/handoff/decline"): _handle_handoff_decline,
    ("POST", "/handoff/withdraw"): _handle_handoff_withdraw,
    # The basis check and the commit under a basis. Registered HERE so they
    # ride the one dispatcher seam. The check initiates no write and serves
    # while the coordinator drains before it stops; the commit is a version-bumping write and is
    # refused then. Python-only: the Node backend answers them 404.
    _BASIS_CHECK_ROUTE: _handle_basis_check,
    _BASIS_COMMIT_ROUTE: _handle_basis_commit,
    # The effect-outcome record: begin, settle and read a key. Registered HERE
    # so they ride the one dispatcher seam. Begin and settle write and are
    # refused while the coordinator drains before it stops; the read serves. Python-only: the
    # Node backend answers them 404.
    _EFFECT_BEGIN_ROUTE: _handle_effect_begin,
    _EFFECT_SETTLE_ROUTE: _handle_effect_settle,
    _EFFECT_RECORD_ROUTE: _handle_effect_record,
    # WV plan Unit 3 — workspace-checkpoint endpoints. Registered HERE so they
    # ride the central verify_bearer + verify_host seam like every route. The
    # POST threads a watchdog abort Event into the service's abort_guard (the
    # A6 session-commit lesson: every new mutating route threads abort).
    ("POST", "/workspace/checkpoint"): _handle_workspace_checkpoint,
    ("GET", "/workspace/checkpoints"): _handle_workspace_checkpoints,
    # WV plan Unit 5 — restore progress + registration endpoints (the remote
    # half of the restore engine's CheckpointRestoreStore seam). Every
    # mutating handler threads a watchdog abort Event (the A6 lesson).
    ("POST", "/workspace/restore/status"): _handle_workspace_restore_status,
    ("POST", "/workspace/restore/member"): _handle_workspace_restore_member,
    ("POST", "/workspace/restore/register"): _handle_workspace_restore_register,
    ("GET", "/status"): _handle_status,
    ("POST", "/admin/prepare-for-migration"): _handle_prepare_for_migration,
}


# ADV-001: routes the dispatcher rejects with 503 while
# ``coordinator.migration_draining`` is True. Only NEW write-initiation
# requests belong here — post-edit must still serve (so in-flight chains
# can complete), policy mutations must still serve (operator may be
# clearing tracked artifacts as part of migration prep), and all reads
# + observability always serve. pre-bash / pre-grep don't initiate
# writes, so they stay out of this set.
_MIGRATION_REJECTED_ROUTES: set[tuple[str, str]] = {
    ("POST", "/hooks/pre-edit"),
    # Unit 6: the OCC commit is a self-contained NEW write initiation — it
    # has no prior pre-edit chain to complete (it bypasses the acquire), so
    # it belongs here with pre-edit. Letting it through mid-migration would
    # bump a version the imminent shutdown then strands; the client retries
    # after the coordinator restarts.
    ("POST", "/hooks/post-edit-cas"),
    # A snapshot session.commit is a version-bumping OCC write at the pinned base
    # — same hazard as post-edit-cas: letting it land mid-migration bumps a
    # version the imminent shutdown then strands. Reject it draining; the client
    # opens a fresh session + re-reads + re-commits after the restart. (begin /
    # read / heartbeat are non-mutating and stay out of this set.)
    ("POST", "/session/commit"),
    # session.commit_all is the batch OCC write — same strand hazard as
    # /session/commit, multiplied across the write-set. Reject it draining.
    ("POST", "/session/commit_all"),
    # The commit under a basis bumps the target's version: the same strand
    # hazard as /hooks/post-edit-cas. /basis/check writes nothing and serves.
    _BASIS_COMMIT_ROUTE,
    # An effect begin records a key and a settle its outcome: letting either
    # land mid-migration writes a record the imminent shutdown may strand on
    # the old store. The read of a record writes nothing and serves.
    _EFFECT_BEGIN_ROUTE,
    _EFFECT_SETTLE_ROUTE,
    # WV Unit 5: the restore registration is a version-bumping write
    # initiation (its commit_all rides the same strand hazard). The restore
    # PROGRESS routes (/workspace/restore/status, /workspace/restore/member)
    # stay out: durable metadata with no version bump — the checkpoint-create
    # rationale.
    ("POST", "/workspace/restore/register"),
}


# KTD-J (Unit 8): route → counter-name lookup. Used by ``_dispatch`` to
# bump per-endpoint counters BEFORE invoking the handler (contract:
# counts attempted requests, not successful ones, so a timeout or
# exception still shows up in operator-visible /status output).
_ENDPOINT_COUNTER_NAMES: dict[tuple[str, str], str] = {
    ("POST", "/hooks/pre-read"): "pre_read_total",
    ("POST", "/hooks/effect-fence"): "effect_fence_total",
    ("POST", "/hooks/pre-edit"): "pre_edit_total",
    ("POST", "/hooks/post-edit"): "post_edit_total",
    ("POST", "/hooks/post-edit-cas"): "post_edit_cas_total",
    ("POST", "/hooks/session-stop"): "session_stop_total",
    ("POST", "/hooks/session-start"): "session_start_total",
    ("POST", "/hooks/pre-bash"): "pre_bash_total",
    ("POST", "/hooks/pre-grep"): "pre_grep_total",
    ("POST", "/policy/track"): "policy_track_total",
    ("POST", "/policy/untrack"): "policy_untrack_total",
    ("GET", "/status"): "status_total",
    ("POST", "/principal/claim"): "principal_claim_total",
    ("POST", "/handoff/transfer"): "handoff_transfer_total",
    ("POST", "/handoff/accept"): "handoff_accept_total",
    ("POST", "/handoff/decline"): "handoff_decline_total",
    ("POST", "/handoff/withdraw"): "handoff_withdraw_total",
    _BASIS_CHECK_ROUTE: "basis_check_total",
    _BASIS_COMMIT_ROUTE: "basis_commit_total",
    _EFFECT_BEGIN_ROUTE: "effect_begin_total",
    _EFFECT_SETTLE_ROUTE: "effect_settle_total",
    _EFFECT_RECORD_ROUTE: "effect_record_total",
    # /admin/prepare-for-migration intentionally not counted — it
    # initiates shutdown, so counting it would never be observable via
    # subsequent /status calls (coordinator is already down).
}


# ----------------------------------------------------------------------
# Internals
# ----------------------------------------------------------------------


DEGRADED_FRESHNESS_ADVISORY = (
    "⚠ Coherence could not verify this file's freshness — the coordinator "
    "staleness check timed out under load. Proceeding WITHOUT a stale-read "
    "guarantee: if this file is shared with other agents or sessions, "
    "re-read it before relying on its contents."
)
"""What a hook answered on a watchdog timeout tells the model: the coherence
check did not run. One string, so every route that degrades to an admit says it
in the same words, and so does a pre-edit refused as unavailable for the same
timeout."""

_DEFAULT_DEGRADED_RESPONSE: dict = {
    "status": "fresh",
    "degraded": True,
    # A7: a degraded read must NOT silently masquerade as a verified-fresh read.
    # The handler timed out, so the staleness check never ran — surface an
    # advisory the model actually sees (the hook client passes hookSpecificOutput
    # straight through) instead of an empty allow. ``status`` stays "fresh" for
    # wire back-compat (clients branch on it); the advisory + ``degraded`` flag
    # are the honest signal that freshness is UNVERIFIED, not confirmed.
    # #337: context-only -- no ``permissionDecision``. An ``allow`` would skip
    # Claude Code's own permission prompt for the Read, Bash or Grep call
    # exactly when the check did not run, and in time a tracked fresh path is
    # answered with no decision at all.
    "hookSpecificOutput": _payloads.emit_pretooluse_context(
        additional_context=DEGRADED_FRESHNESS_ADVISORY,
    ),
}
"""AC-05 / A7: pre-read / pre-bash / pre-grep degrade to a fresh-shape envelope
because their wire contract uses ``{status: "fresh"|"stale"}``. A7: the envelope
now carries a ``hookSpecificOutput`` advisory so a watchdog-degraded read is
visible to the model rather than silently passing as a confirmed fresh read.
Endpoints whose contract is ``{ok: bool}`` pass an ok-shape envelope instead
(:data:`_OK_DEGRADED_RESPONSE`; pre-edit its own
:data:`_PRE_EDIT_DEGRADED_RESPONSE`) so the client doesn't see ``None`` from
``result.get("ok")``."""

_OK_DEGRADED_RESPONSE: dict = {"ok": True, "degraded": True}
"""AC-05: degraded envelope for {ok: bool}-shape endpoints (post-edit,
session-stop, and the snapshot-session begin/read/heartbeat routes). Pairs with
``_DEFAULT_DEGRADED_RESPONSE``. Pre-edit has its own
:data:`_PRE_EDIT_DEGRADED_RESPONSE`, which also carries an advisory."""

_PRE_EDIT_DEGRADED_RESPONSE: dict = {
    "ok": True,
    "degraded": True,
    "hookSpecificOutput": _payloads.emit_pretooluse_context(
        additional_context=DEGRADED_FRESHNESS_ADVISORY,
    ),
}
"""What ``/hooks/pre-edit`` answers when it cannot be decided in time and the
request did not opt in to acquire-or-fail: an ADMIT.

The rule both timed-out pre-edit answers carry: a timed-out acquire must not
answer in a shape that admits an edit the route would refuse when it is not
degraded. A request that opts in with ``if_unheld: true`` asked to be refused
rather than displace a live holder, so it gets
:data:`_PRE_EDIT_UNAVAILABLE_RESPONSE` instead: a timed-out request never
looked for a holder, and admitting it would let the caller edit over the holder
its opt-in was meant to protect. Decided in time, the same request meets the
refusal asked for in Cohexa-ai/agent-coherence#196 (``{"ok": false, "reason":
"other_holder"}`` instead of displacing a live holder); a timeout cannot answer
``other_holder``, which would report a holder nobody observed.

The rule bends for one refusal that exists today. Undegraded, a strict-mode
editor whose grant a peer invalidated gets the strict deny; on a timeout it is
admitted, because a hook must not block a tool call on coordinator load and
the answer is chosen without the body's decision. It is not admitted silently
(#236): the envelope carries :data:`DEGRADED_FRESHNESS_ADVISORY`, the words
the read routes use, so the model is told the check did not run. The advisory
is context-only -- no ``permissionDecision`` -- because an ``allow`` would skip
Claude Code's own permission prompt for the Edit or Write. Library callers are
stricter: ``CoherentVolume`` with ``on_error="strict"`` (its default) raises on
``degraded: true``.

Its own name, rather than a share of :data:`_OK_DEGRADED_RESPONSE`, so that
changing what a timed-out acquire answers cannot silently change what a
timed-out post-edit or session-stop answers."""

_PRE_EDIT_UNAVAILABLE_RESPONSE: dict = {
    "ok": False,
    "reason": UNAVAILABLE_REASON,
    "degraded": True,
    "hookSpecificOutput": _payloads.emit_pretooluse_context(
        additional_context=DEGRADED_FRESHNESS_ADVISORY,
    ),
}
"""What ``/hooks/pre-edit`` answers when a request that opted in with
``if_unheld: true`` cannot be decided in time, at its caller-principal gate or
in its work body: a refusal, never the admit.

The request asked not to displace a live holder, and the contention that makes
a holder worth respecting is the contention that times a handler out. Its
abandoned work body still carries the abort, so one that has not won the
registry lock takes no grant once this is sent. One that already won it
decides as an in-time request does: on a path another agent holds EXCLUSIVE or
MODIFIED it is refused and lands nothing, so a grant the caller was not told
about can land only on a path no other agent held. The advisory is the
degraded admit's, context-only -- no
``permissionDecision`` -- so a hook client that relays the body unread passes
the same advisory either way. The shape is pinned by
``tests/fixtures/wire/pre_edit_unavailable.json``."""

_ACQUIRE_OR_FAIL_REFUSAL_REASONS: frozenset[str] = frozenset(
    {UNAVAILABLE_REASON, OTHER_HOLDER_REASON}
)
"""Reasons an opted-in acquire-or-fail ``/hooks/pre-edit`` may refuse with:
the timeout refusal's (:data:`_PRE_EDIT_UNAVAILABLE_RESPONSE`), and the
in-time refusal's, answered while another agent holds the path EXCLUSIVE or
MODIFIED. The strict-mode deny is not listed: it is not opt-in and its reason
travels in ``hookSpecificOutput``."""

_SESSION_START_DEGRADED_RESPONSE: dict = {}
"""SB-10 U2 (KTD7): degrade envelope for ``/hooks/session-start`` — the
empty payload. Re-grounding is advisory (KD3): a watchdog timeout must look
exactly like "nothing to say", never block, and never claim state it could
not read. The compact-pending flag is armed INSIDE the timed work only
after a successful non-empty build (with the A6 abort threaded into the
builder's registry guard, :func:`_abort_guard_without_mark`), so a request
that timed out before its build won the registry lock leaves the deferred
path unarmed. A build already past the lock when the deadline passes still
arms it, and the session's next qualifying admit delivers the re-grounding."""

_OCC_DEGRADED_RESPONSE: dict = {
    "ok": False,
    "degraded": True,
    "reason": "commit_unconfirmed",
}
"""Plan Unit 6 (the load-bearing fix): degrade envelope for the OCC commit
endpoint (``/hooks/post-edit-cas``). Unlike the pessimistic endpoints — which
degrade to ``_OK_DEGRADED_RESPONSE`` (``{ok: true, …}``) so a generic client
reading ``result.get("ok")`` proceeds — a degraded/timed-out ``commit_cas``
MUST read as **failure**: returning ``ok: true`` would let the client assume
its write landed when the CAS never confirmed (and may still be running in the
watchdog pool — the late-completion residual). ``ok: false`` forces the
fail-closed client to raise. The residual is a phantom version bump, NOT a
lost update — full fencing is deferred to the cross-host follow-on (see
``_handle_post_edit_cas``)."""

_CALLER_GATE_DEGRADED_RESPONSE: dict[tuple[str, str], dict] = {
    ("POST", "/hooks/pre-read"): _DEFAULT_DEGRADED_RESPONSE,
    ("POST", "/hooks/effect-fence"): _EFFECT_FENCE_DEGRADED_RESPONSE,
    ("POST", "/hooks/pre-edit"): _PRE_EDIT_DEGRADED_RESPONSE,
    ("POST", "/hooks/post-edit"): _OK_DEGRADED_RESPONSE,
    ("POST", "/hooks/post-edit-cas"): _OCC_DEGRADED_RESPONSE,
    ("POST", "/hooks/session-stop"): _OK_DEGRADED_RESPONSE,
    ("POST", "/hooks/session-start"): _SESSION_START_DEGRADED_RESPONSE,
    ("POST", "/hooks/pre-bash"): _DEFAULT_DEGRADED_RESPONSE,
    ("POST", "/hooks/pre-grep"): _DEFAULT_DEGRADED_RESPONSE,
    ("POST", "/session/begin"): _OK_DEGRADED_RESPONSE,
    ("POST", "/session/read"): _OK_DEGRADED_RESPONSE,
    ("POST", "/session/commit"): _OCC_DEGRADED_RESPONSE,
    ("POST", "/session/commit_all"): _OCC_DEGRADED_RESPONSE,
    ("POST", "/session/heartbeat"): _OK_DEGRADED_RESPONSE,
    ("POST", "/workspace/checkpoint"): _CHECKPOINT_DEGRADED_RESPONSE,
    ("POST", "/workspace/restore/status"): _RESTORE_PROGRESS_DEGRADED_RESPONSE,
    ("POST", "/workspace/restore/member"): _RESTORE_PROGRESS_DEGRADED_RESPONSE,
    ("POST", "/workspace/restore/register"): _RESTORE_REGISTER_DEGRADED_RESPONSE,
    ("POST", "/handoff/transfer"): _HANDOFF_TRANSFER_DEGRADED_RESPONSE,
    ("POST", "/handoff/accept"): _HANDOFF_ACCEPT_DEGRADED_RESPONSE,
    ("POST", "/handoff/decline"): _HANDOFF_DECLINE_DEGRADED_RESPONSE,
    ("POST", "/handoff/withdraw"): _HANDOFF_WITHDRAW_DEGRADED_RESPONSE,
    _BASIS_CHECK_ROUTE: _BASIS_CHECK_DEGRADED_RESPONSE,
    _BASIS_COMMIT_ROUTE: _BASIS_COMMIT_DEGRADED_RESPONSE,
    _EFFECT_BEGIN_ROUTE: _EFFECT_WRITE_DEGRADED_RESPONSE,
    _EFFECT_SETTLE_ROUTE: _EFFECT_WRITE_DEGRADED_RESPONSE,
    _EFFECT_RECORD_ROUTE: _EFFECT_RECORD_DEGRADED_RESPONSE,
}
"""What a route answers when its caller-principal gate cannot decide within the
handler watchdog: exactly what its handler passes ``_run_or_degrade`` for a
timed-out work body. The request was neither admitted nor refused, so it gets
the route's ordinary degraded answer — never a principal refusal (nothing was
refused) and never an admission (nothing was checked). Keyed like
:data:`_CALLER_PRINCIPAL_POSTURE`, over every route whose gate can read the
registry, i.e. all but the mint; no default, so a missing route fails loudly. A
test compares each entry with the route's own timed-out work body, so the two
cannot drift. A request whose handler chose its own timeout answer from the
body before the gate -- an opted-in pre-edit -- gets that answer instead
(:func:`_gate_degraded_answer`), which is still what its work body would give."""


def _gate_degraded_answer(req: _RequestProtocol) -> dict:
    """What a caller-principal gate that cannot decide in time answers: the
    timeout answer this request's handler chose from the body, when it chose
    one, and otherwise the route's degraded envelope."""
    chosen = getattr(req, "_degraded_response", None)
    return chosen if chosen is not None else _CALLER_GATE_DEGRADED_RESPONSE[req._route_key]


def _opted_in_acquire_or_fail(body: dict) -> bool:
    """Whether a pre-edit ``body`` opted in to acquire-or-fail. Only a JSON
    ``true`` opts in: any other ``if_unheld`` -- ``"true"``, ``1``, ``null``, or
    none -- is an ordinary request and keeps its ordinary answers, so a client
    that sent ``"false"`` meaning no is never refused for it."""
    return body.get("if_unheld") is True


def _guards_commit_landing(body: dict) -> bool:
    """Whether a pre-edit ``body`` asks to be refused while another
    session's compare-and-swap commit of the file has not landed (#670).
    Only the exact string ``"refuse"`` opts in: any other
    ``on_commit_landing`` -- ``"warn"``, another spelling, ``true``,
    ``null``, or none -- is an ordinary request and keeps its ordinary
    answers."""
    return body.get("on_commit_landing") == "refuse"


def _pre_edit_degraded_answer(opted_in: bool) -> dict:
    """What a pre-edit answers if it cannot be decided in time, at either
    point it can time out: the ``unavailable`` refusal when it ``opted_in``
    (:func:`_opted_in_acquire_or_fail`), the degraded admit otherwise."""
    if opted_in:
        return _PRE_EDIT_UNAVAILABLE_RESPONSE
    return _PRE_EDIT_DEGRADED_RESPONSE


def _watchdog_deadline(req: _RequestProtocol) -> float | None:
    """The request's watchdog deadline, if a read ahead of the work body
    started one -- the caller-principal gate's store lookup, or pre-bash's
    giver lookup that finished in time -- and ``None`` (the full
    ``HANDLER_TIMEOUT_SEC``) otherwise."""
    return getattr(req, "_watchdog_deadline", None)


def _start_watchdog_deadline(req: _RequestProtocol) -> float:
    """The request's watchdog deadline, started now when nothing earlier in the
    request started it: a read made ahead of the work body then shares one
    ``HANDLER_TIMEOUT_SEC`` with it (see :func:`_attributed_within_deadline`)."""
    deadline = _watchdog_deadline(req)
    if deadline is None:
        deadline = time.monotonic() + HANDLER_TIMEOUT_SEC
        req._watchdog_deadline = deadline
    return deadline


def _watchdog_queue_overflowed(req: _RequestProtocol, coordinator: CoordinatorHTTPServer) -> bool:
    """KTD-G item 1: the queue-depth gate in front of the watchdog pool. When
    the pool's work queue is past :data:`WATCHDOG_QUEUE_LIMIT`, count it, write
    the 503 and return True — the caller submits nothing. Shared by
    :func:`_run_or_degrade` and the caller-principal gate's registry lookup, so
    neither path queues work the other would have refused."""
    # A defensive try because ThreadPoolExecutor's _work_queue attribute is
    # technically private — guard against future stdlib changes.
    try:
        qsize = coordinator._watchdog._work_queue.qsize()  # type: ignore[attr-defined]
    except AttributeError:
        qsize = 0
    if qsize <= WATCHDOG_QUEUE_LIMIT:
        return False
    coordinator.increment_watchdog_queue_overflow()  # finding #31
    logger.warning(
        "watchdog queue at %d items (limit %d); rejecting with 503",
        qsize,
        WATCHDOG_QUEUE_LIMIT,
    )
    req._json(503, {"error": "watchdog queue overloaded"})
    return True


class _AnswerEffects:
    """One hook request's link between its work body and the answer sent
    (#236). ``abort`` is the event the watchdog sets when it answers without
    the body. :meth:`defer` is how a deny queues its bookkeeping (counters,
    route-around marker, audit line), and :meth:`apply` records it once that
    deny is the answer sent."""

    def __init__(self) -> None:
        self.abort = WatchdogAbort()
        self._queued: list[Callable[[], None]] = []

    def defer(self, record: Callable[[], None]) -> None:
        """Queue a deny's ``record`` for :meth:`apply`, which runs it only if
        this deny is the answer sent. Raises :class:`WatchdogAbandoned` when
        the request already timed out.

        The raise is accounting only: the queue of a timed-out body is never
        applied, so a late body records nothing either way. Raising lets the
        watchdog count it as a late abort rather than a late completion, whose
        CRITICAL sends an operator looking for orphaned grants. Call it last
        before returning, after any registry read the body makes. A deadline
        that passes after this call still ends as a late completion with
        nothing recorded."""
        if self.abort.is_set():
            raise WatchdogAbandoned("deny abandoned: the watchdog already answered")
        self._queued.append(record)

    def apply(self) -> None:
        """Record what the work body queued for the answer it returned.

        Runs on the request's own thread once :meth:`run_with_watchdog`
        returned the body's answer, and before that answer is sent, so a
        client that has the answer also sees its records. A body that timed
        out never gets here, however late it finishes, so nothing records a
        decision the caller was not sent. The records cannot change the
        decision either: one that fails is logged, and the answer is still
        sent."""
        for effect in self._queued:
            try:
                effect()
            except Exception:
                logger.exception("recording a hook answer's bookkeeping failed; answering anyway")


def _defer_unless_abandoned(effects: _AnswerEffects, record: Callable[[], None]) -> None:
    """Queue an admit's ``record`` like :meth:`_AnswerEffects.defer`, without
    its raise when the watchdog already answered. An admit has landed its
    grant, so the late body must end as the late completion it is: raised
    out, it would count as a late abort, which says nothing landed. Its
    queue is never applied either way, so nothing is recorded."""
    try:
        effects.defer(record)
    except WatchdogAbandoned:
        return


def _run_or_degrade(
    req: _RequestProtocol,
    coordinator: CoordinatorHTTPServer,
    work: Callable[[], dict],
    *,
    degraded_response: dict | None = None,
    abort: threading.Event | None = None,
    effects: _AnswerEffects | None = None,
) -> None:
    """Run ``work`` under the handler-side watchdog. On timeout, log WARNING
    and return 200 with ``degraded_response`` (or the default fresh-shape
    envelope) so the user's tool call proceeds.

    AC-05: callers from ``{ok: bool}``-shape endpoints (post-edit,
    session-stop) pass ``degraded_response=_OK_DEGRADED_RESPONSE`` -- and
    pre-edit its own :data:`_PRE_EDIT_DEGRADED_RESPONSE`, or for a request that
    opted in to acquire-or-fail :data:`_PRE_EDIT_UNAVAILABLE_RESPONSE` -- so
    clients reading ``result.get("ok")`` never see ``None``. Callers
    from ``{status: ...}``-shape endpoints (pre-read, pre-bash, pre-grep)
    accept the default fresh-shape envelope.

    v0.1.1 KTD-G:
      - Item 1: queue-depth gate. Reject with HTTP 503 if the watchdog
        ThreadPoolExecutor's _work_queue is past WATCHDOG_QUEUE_LIMIT
        items. Prevents the silent-degradation cascade documented in
        plugin docs/known-issues/2026-05-17-watchdog-races.md A7 where
        queued tasks wait long enough in the executor queue that they
        race the future's timeout on submit-side.
      - Item 3: increment ``_watchdog_timeouts_total`` on FuturesTimeout
        so silent degradation becomes observable via /status.

    Item 2 (handler concurrency semaphore) lives in
    _ThreadingHTTPServer.process_request — gates BEFORE this function
    is reached.

    The watchdog deadline is the REQUEST's: when a registry read ahead of the
    work body already started it -- the caller-principal gate's lookup, or
    pre-bash's giver lookup when it finished in time -- ``work`` gets only what
    is left (:func:`_watchdog_deadline`). A giver lookup that timed out put the
    deadline back, so the work after it runs on the budget it always had.

    ``effects`` is where ``work`` queues the bookkeeping of the answer it
    returns (a deny's counters, marker and audit line). It is applied only
    when that answer is the one sent, never for a body that timed out (#236).
    Its ``abort`` is the event the watchdog sets, so a caller passes
    ``effects`` or ``abort``, not both.
    """
    if effects is not None:
        if abort is not None:
            raise TypeError("pass effects or abort, not both: effects carries the abort event")
        abort = effects.abort
    if _watchdog_queue_overflowed(req, coordinator):
        return

    try:
        result = coordinator.run_with_watchdog(
            work, abort=abort, deadline=_watchdog_deadline(req)
        )
    except FuturesTimeout:
        # KTD-G item 3: surface watchdog degradation via /status counter.
        coordinator.increment_watchdog_timeout()  # finding #31
        logger.warning("handler watchdog timeout after %ss; degrading", HANDLER_TIMEOUT_SEC)
        req._json(200, degraded_response if degraded_response is not None else _DEFAULT_DEGRADED_RESPONSE)
        return
    except Exception as exc:
        _answer_handler_error(req, coordinator, exc, failed="handler work")
        return
    if effects is not None:
        effects.apply()
    req._json(200, result)


_EFFECT_FENCE_ROUTE: tuple[str, str] = ("POST", "/hooks/effect-fence")
"""The effect fence's route, keyed as ``_ROUTES`` keys it: its work body owns
its own exception arm (a hold, see :data:`_EFFECT_FENCE_INTERNAL_HOLD_RESPONSE`)
and counts it as a hold, so its gate does too."""

_INTERNAL_ERROR_RESPONSE: dict[tuple[str, str], dict] = {
    _EFFECT_FENCE_ROUTE: _EFFECT_FENCE_INTERNAL_HOLD_RESPONSE,
    _BASIS_CHECK_ROUTE: _BASIS_CHECK_INTERNAL_HOLD_RESPONSE,
    _BASIS_COMMIT_ROUTE: _BASIS_COMMIT_INTERNAL_HOLD_RESPONSE,
    _EFFECT_BEGIN_ROUTE: _EFFECT_WRITE_INTERNAL_RESPONSE,
    _EFFECT_SETTLE_ROUTE: _EFFECT_WRITE_INTERNAL_RESPONSE,
    _EFFECT_RECORD_ROUTE: _EFFECT_RECORD_DEGRADED_RESPONSE,
}
"""The routes whose answer to a raise is a hold rather than the
``{"ok": false, "reason": "internal: <Type>"}`` envelope: a client branching
on ``verdict`` or ``answer`` must read an answer, and on these routes only a
hold is safe. The commit's is the outcome-unknown hold, since the raise may
follow a win."""


def _answer_handler_error(
    req: _RequestProtocol,
    coordinator: CoordinatorHTTPServer,
    exc: BaseException,
    *,
    failed: str,
) -> None:
    """The ONE exception arm for a request's work, whether the caller-principal
    gate's registry lookup raised or the handler's work body did: log the
    failure with its traceback and answer HTTP 200 with the route's
    internal-error envelope — ``{"ok": false, "reason": "internal: <Type>"}``,
    a shape the library types as a refused request (``StaleView`` on pre-edit)
    and no client reads as an absent coordinator.

    Why one arm and not two: every client reads a non-200 as "no coordinator
    available" and degrades, so a raise the gate let reach the dispatcher's
    500 would have a degrade-mode ``CoherentVolume`` write with no grant and
    no peer invalidation, while the same raise inside the work body answered
    the typed 200 it raises ``StaleView`` on. The routes in
    :data:`_INTERNAL_ERROR_RESPONSE` answer their own HOLD rather than this
    shape (a client branching on ``verdict`` or ``answer`` must read an
    answer), from the gate and the work body alike; the effect fence's body
    catches inside itself and counts its hold, so on that route the gate
    counts it too. Nothing else is counted: a raise is not a watchdog
    timeout, and a gate that decided nothing is neither an admission nor a
    refusal.

    ``failed`` names what raised, for the log. Only the exception's own text
    reaches the log and only its TYPE reaches the body; the lookup's operands
    (a presented principal) are in neither."""
    if isinstance(exc, EffectInputInvalid) and req._route_key in _EFFECT_ROUTES:
        # A refusal the service typed, raised inside the work after the
        # route's own checks (two spellings the door resolved to one row):
        # nothing was stored, so it is the route's 400, never a failure.
        req._json(400, _effect_input_body(exc))
        return
    logger.exception("%s failed: %s", failed, exc)
    internal = _INTERNAL_ERROR_RESPONSE.get(req._route_key)
    if internal is not None:
        if req._route_key == _EFFECT_FENCE_ROUTE:
            coordinator.increment_effect_fence_hold()
        req._json(200, dict(internal))
        return
    req._json(200, {"ok": False, "reason": f"{HANDLER_FAILURE_REASON_PREFIX}{type(exc).__name__}"})


def _exclusive_holder(
    coordinator: CoordinatorHTTPServer,
    artifact_id: UUID,
    *,
    exclude_agent: UUID,
) -> tuple[UUID | None, int | None]:
    """Return a current M/E holder and its acquisition-time hint for pre-edit.
    A holder of another row of the artifact's fold bucket counts: the
    acquire that follows takes that grant too. The time is as the registry
    stamped it, on the store's clock where the store keeps the time."""
    for row_id in _file_rows(coordinator.registry, artifact_id):
        for other_id, state in coordinator.registry.get_state_map(row_id).items():
            if other_id == exclude_agent:
                continue
            if state in (MESIState.EXCLUSIVE, MESIState.MODIFIED):
                granted_at = coordinator.registry.granted_at_tick(other_id, row_id)
                return other_id, granted_at
    return None, None


def _file_rows(registry: SqliteArtifactRegistry, artifact_id: UUID) -> tuple[UUID, ...]:
    """The artifact and the other rows of its fold bucket (spellings of one
    file a start-time merge left apart), which the coordinator serves as one
    file."""
    return (artifact_id, *registry.fold_bucket_peers(artifact_id))


def _iso_utc(unix_ts: float) -> str:
    """Format a unix timestamp as an ISO 8601 UTC string for prose."""
    return datetime.fromtimestamp(unix_ts, tz=timezone.utc).isoformat()


#: F3 hardening — render up to this many notices verbatim; coalesce the
#: rest into a single "Plus K more …" line that points at the status surface.
#: Chosen so the rendered prose stays comfortably under Claude Code's 10KB
#: additionalContext cap even with the prepended stale-read warning (each
#: verbatim line ≈ 250 bytes; budget of 3 × 250 + header/footer keeps total
#: well under 4KB before any stale-read prepend).
_PREEMPTION_PROSE_VERBATIM_CAP = 3

#: SB-10 U2 (R5) — same cap pattern for the post-compaction re-grounding
#: payload: at most this many artifact lines render verbatim; the rest
#: coalesce into one overflow line pointing at the status surface. Keeps the
#: payload constant-size regardless of how many artifacts a session touched,
#: comfortably under Claude Code's 10KB additionalContext ceiling even when
#: the preemption-notice block (its own cap above) is prepended.
_SESSION_START_ARTIFACT_VERBATIM_CAP = 3


def _build_preemption_text(
    coordinator: CoordinatorHTTPServer,
    notices: list[tuple[UUID, UUID, float]],
    *,
    overflow_deferred: bool = True,
) -> str:
    """A1 + F3: render pending preemption notices as additionalContext prose.

    notices: list of (artifact_id, preempter_agent_id, preempted_at_unix_ts).
    Variance per invocation comes from the timestamps (real preemption time)
    + the session-id prefixes.

    F3 hardening: render newest-first up to ``_PREEMPTION_PROSE_VERBATIM_CAP``
    notices in full. If more remain, coalesce them into a single overflow line.
    This bounds the prose to a constant-size block regardless of N and sidesteps
    Claude Code's 10KB additionalContext cap.

    On the four admit paths the overflow is a DEFERRAL, not a truncation:
    they pass that same cap as ``pop_pending_notices(consume_limit=...)``, so
    only the rendered rows are consumed and the rest surface on the session's
    next tracked-file operation (or age out via ``evict_stale_notices``). The
    overflow line used to name ``/agent-coherence status`` / ``GET /status`` as
    the place to read the rest — neither has ever carried notice data, and the
    rows had already been deleted by the call that under-reported them.

    ``overflow_deferred=False`` is for ``session-stop``, whose drain is
    UNBOUNDED and whose response returns every notice in its ``notices`` array.
    Nothing is queued there — the rows are gone and a stopping session has no
    next operation — so repeating the deferral promise would be false twice
    over. It names the response's own array instead, which is where they are.
    """
    # Sort newest first — the most recent preemption is the most informative
    # signal for the agent's next decision. The registry already returns rows
    # newest-first (ts DESC, artifact_id DESC) and this sort is STABLE, so the
    # verbatim slice below picks exactly the rows the drain consumed; the rest
    # are still queued. Changing either ordering without the other re-opens the
    # drop (rows deleted that this never renders).
    sorted_notices = sorted(notices, key=lambda n: n[2], reverse=True)
    verbatim = sorted_notices[:_PREEMPTION_PROSE_VERBATIM_CAP]
    overflow = sorted_notices[_PREEMPTION_PROSE_VERBATIM_CAP:]

    lines: list[str] = ["⚠ Coordinator notice: your EXCLUSIVE grant was preempted:"]
    for artifact_id, preempter_id, ts in verbatim:
        artifact = coordinator.registry.get_artifact(artifact_id)
        path = artifact.name if artifact else "<unknown-artifact>"
        # ADV-004: render sweep-reclaimed notices with a clear cause rather
        # than the awkward truncated sentinel UUID.
        if preempter_id == SWEEP_RECLAMATION_PREEMPTER_ID:
            lines.append(
                f"  • {path} — reclaimed by the coordinator sweep "
                f"(heartbeat timeout or max-hold ceiling) at {_iso_utc(ts)}. "
                f"Any local edit you made to this file will land in your "
                f"worktree but is NOT reflected in the coordinator's version. "
                # #514: a strict file's first Read after the reclaim is denied
                # and says to read again; the Read after it is admitted.
                f"Read it again with the Read tool before you edit it."
            )
            continue
        # R7: the notice row already carries the preempter's agent id, which
        # is what the registry stores and what /status publishes. Rendering
        # it directly also removes the restart degradation the reverse
        # lookup had — the agent-name map is process-local and starts empty,
        # so a preempter that survived a restart used to render "<unknown>".
        lines.append(
            f"  • {path} — preempted/revoked by agent "
            f"{_payloads.short_session_id(preempter_id.hex)} "
            f"at {_iso_utc(ts)}. Any local edit you made to this file will land "
            f"in your worktree but is NOT reflected in the coordinator's version."
        )
    if overflow:
        # Say where the unrendered notices actually ARE, which differs by
        # caller. The bounded admit paths leave them in the table, so they
        # surface on the next tracked-file operation. session-stop consumed
        # them all and hands them back structurally in the same response —
        # claiming they are "still queued" there would be false twice over
        # (deleted rows, and no next operation for a stopping session). The
        # line used to point at /status, which carries no notice data at any
        # disclosure tier, while the rows it named had just been deleted.
        if overflow_deferred:
            where = "still queued — they surface on your next tracked-file operation."
        else:
            where = "listed in full in the `notices` array of this response."
        lines.append(
            f"  • Plus {len(overflow)} more preemptions since your last "
            f"activity, {where}"
        )
    lines.append(
        "Re-read affected files before continuing if you need the latest "
        "coordinator-tracked version, or proceed knowing your edits remain "
        "local-only until you re-acquire and commit."
    )
    return "\n".join(lines)


def _consume_for_answer(
    coordinator: CoordinatorHTTPServer,
    abort: threading.Event,
    consume: Callable[[], _T],
) -> _T | None:
    """Run ``consume`` -- a pop of the caller's pending preemption notices --
    for the answer this request is building, or return None without running
    it when the watchdog already answered the request (#339).

    A notice is delivered once: the pop deletes what it returns. A body that
    outlived its deadline returns into nothing, so a pop it made would delete
    notices no caller is ever sent. ``abort`` is checked under the registry
    lock the pop runs under, so a body abandoned before its pop leaves every
    notice queued for the session's next hook. The guard does not mark the
    token: a drain cannot leave a grant behind, so it must not make a late
    read-only body look like one that may have (#338). The abandoned body is
    not raised out of either: it may already have landed a grant or a release,
    which the watchdog must still count as a late completion.

    A deadline that passes after the pop, while the body still renders its
    answer, still loses what it popped.

    A store fault on the pop (:class:`CasRetryable`, :class:`CasIndeterminate`)
    returns None too: a notice only enriches the answer, so its failed pop
    sends the answer unenriched rather than the failure envelope. A retryable
    pop deleted nothing; an indeterminate one may have, and loses what it
    popped as a late deadline does. Any other raise still reaches the
    envelope."""
    try:
        with _abort_guard_without_mark(coordinator.registry, abort):
            return consume()
    except WatchdogAbandoned:
        return None
    except (CasRetryable, CasIndeterminate) as exc:
        logger.warning("preemption notice pop failed; answering without notices: %s", exc)
        return None


def _pop_notices_for_answer(
    coordinator: CoordinatorHTTPServer,
    abort: threading.Event,
    agent_id: UUID,
    *,
    consume_limit: int | None = None,
) -> list[tuple[UUID, UUID, float]]:
    """The caller's pending preemption notices, popped for this answer through
    :func:`_consume_for_answer`: none when the request was already answered,
    which leaves them queued for the session's next hook (#339)."""
    return _consume_for_answer(
        coordinator, abort,
        lambda: coordinator.registry.pop_pending_notices(agent_id, consume_limit=consume_limit),
    ) or []


@contextmanager
def _abort_guard_without_mark(
    registry: SqliteArtifactRegistry, abort: threading.Event | None
) -> Iterator[None]:
    """``registry.abort_guard`` for a pass that reads or only consumes what it
    returns: the registry lock held across it, failing closed with
    :class:`WatchdogAbandoned` the instant the lock is won if the request
    already timed out (A6) -- but without marking ``abort`` as having won the
    guard, which tells the watchdog the late body may have landed a mutation
    the caller was not told about (#338). A request already abandoned fails
    before it waits for the lock: nothing clears an abort, so the wait could
    only end in the same raise."""
    _raise_if_abandoned(abort)
    with registry.abort_guard():
        _raise_if_abandoned(abort)
        yield


def _raise_if_abandoned(abort: threading.Event | None) -> None:
    if abort is not None and abort.is_set():
        raise WatchdogAbandoned(
            "handler watchdog timed out before this pass ran; "
            "aborting before it touches the registry (A6)."
        )


def _build_session_start_context(
    coordinator: CoordinatorHTTPServer,
    session_id: str,
    *,
    abort: threading.Event | None = None,
) -> tuple[str | None, bool]:
    """SB-10 U2: render the post-compaction re-grounding prose for a session.

    Returns ``(additional_context, workspace_has_state)`` where the context is
    ``None`` when the session holds no coordination state (R5's no-op arm) and
    ``workspace_has_state`` feeds the R8 breadcrumb decision in the handler.

    KTD2: the payload is rebuilt from registry truth on EVERY delivery, from
    ONE consistent read pass — the whole registry walk happens under a single
    registry-lock hold (:func:`_abort_guard_without_mark`; a plain re-entrant
    lock acquire for the inner read calls), so a peer commit cannot tear the
    view between the snapshot and the per-row last-observed / last-writer
    reads. The pass is read-only:
    R6 forbids this endpoint from recording observations, and the pending
    preemption notices are PEEKED, never popped — consumption ownership
    stays with the admit-endpoint drains.

    Rendering (KTD8, byte-mirrored by the Node coordinator):
    - header first; the existing preemption-notice prose (if any) next;
      then artifact lines — the parent agent's first, then each registered
      subagent's under a ``Subagent {name}:`` prefix, groups sorted by name,
      artifacts sorted by path within a group;
    - a held E/M/S row renders the event-anchored grant line with the
      CURRENT version; any other row (INVALID) renders the stale line only
      when the version advanced past a RECORDED last-observed value and the
      last writer is not this very agent (R7: never-observed admits, own
      edits are exempt — KTD4's second layer — and no 0-sentinel compares);
    - at most ``_SESSION_START_ARTIFACT_VERBATIM_CAP`` artifact lines render
      verbatim, the rest coalesce into the overflow line (R5);
    - the self-qualifying closing line is always last. No timestamps.
    """
    # Agent enumeration takes only the agent-names lock; done BEFORE the
    # registry lock so the two locks never nest in names→registry order.
    agents = coordinator.agents_for_session(session_id)

    with _abort_guard_without_mark(coordinator.registry, abort):
        # Scoped to THIS session's agents (SB-10 review): the walk below can
        # only render rows belonging to `agents`, this runs on a hook path
        # twice per compaction, and `agent_states` drops only an ended identity's rows —
        # so an unscoped read would pull the workspace's whole history through
        # the registry lock only to discard it. The artifact half stays
        # workspace-wide: R8's breadcrumb asks about the WORKSPACE.
        artifact_by_id, state_by_artifact = coordinator.registry.status_snapshot(
            agent_ids=[agent_id for agent_id, _ in agents]
        )
        workspace_has_state = bool(artifact_by_id)
        # KTD8: artifacts sorted by path (ASCII-lexicographic — identical to
        # the Node backend's default string sort for the path charset).
        sorted_artifacts = sorted(
            artifact_by_id.items(), key=lambda item: item[1]["name"]
        )
        notices: list[tuple[UUID, UUID, float]] = []
        groups: list[tuple[str | None, list[str]]] = []
        # last_writer depends only on the artifact; cache it across agents so
        # the loop stays O(pairs-with-state) single SELECTs, not O(A x P).
        last_writer_cache: dict[UUID, UUID | None] = {}
        for agent_id, subagent_name in agents:
            lines: list[str] = []
            for artifact_id, meta in sorted_artifacts:
                state = state_by_artifact.get(artifact_id, {}).get(agent_id)
                if state is None:
                    # A pending notice implies the victim held a grant, so its
                    # state row exists: preemption transitions the row to
                    # INVALID, and the only delete, forgetting an identity
                    # that ended, deletes its notices in the same hold.
                    # Stateless pairs cannot carry a notice and are skipped
                    # before any per-pair SQL.
                    continue
                pending = coordinator.registry.peek_preemption_notice(
                    agent_id, artifact_id
                )
                if pending is not None:
                    notices.append((artifact_id, pending[0], pending[1]))
                path = meta["name"]
                current = meta["version"]
                if state is not MESIState.INVALID:
                    lines.append(
                        _payloads.SESSION_START_GRANT_LINE_TEMPLATE.format(
                            state=state.name, path=path, version=current
                        )
                    )
                    continue
                last = coordinator.registry.last_observed_version_for(
                    artifact_id, agent_id
                )
                stale = last is not None and current > last
                if stale:
                    if artifact_id not in last_writer_cache:
                        last_writer_cache[artifact_id] = (
                            coordinator.registry.last_writer_for(artifact_id)
                        )
                    stale = last_writer_cache[artifact_id] != agent_id
                if stale:
                    lines.append(
                        _payloads.SESSION_START_STALE_LINE_TEMPLATE.format(
                            path=path, current=current, last=last
                        )
                    )
                else:
                    lines.append(
                        _payloads.SESSION_START_TOUCHED_LINE_TEMPLATE.format(
                            path=path, current=current
                        )
                    )
            if lines:
                groups.append((subagent_name, lines))
        if not groups and not notices:
            return None, workspace_has_state
        # Rendered inside the guard: _build_preemption_text re-reads artifact
        # names from the registry, and those reads belong to the same
        # consistent pass as the snapshot the notices came from.
        notice_text = (
            _build_preemption_text(coordinator, notices) if notices else None
        )

    rendered: list[str] = [_payloads.SESSION_START_HEADER]
    if notice_text is not None:
        rendered.append(notice_text)
    total_lines = sum(len(lines) for _, lines in groups)
    budget = _SESSION_START_ARTIFACT_VERBATIM_CAP
    for subagent_name, lines in groups:
        if budget <= 0:
            break
        take = lines[:budget]
        if subagent_name is not None:
            rendered.append(
                _payloads.SESSION_START_SUBAGENT_PREFIX_TEMPLATE.format(
                    name=subagent_name
                )
            )
        rendered.extend(take)
        budget -= len(take)
    overflow = total_lines - _SESSION_START_ARTIFACT_VERBATIM_CAP
    if overflow > 0:
        rendered.append(
            _payloads.SESSION_START_OVERFLOW_LINE_TEMPLATE.format(count=overflow)
        )
    rendered.append(_payloads.SESSION_START_CLOSING_LINE)
    return "\n".join(rendered), workspace_has_state


def _reground_qualifies(result: dict) -> bool:
    """SB-10 U4 (R8): does this admit response qualify to carry — and
    therefore consume — the deferred re-grounding payload?

    The payload attaches ONLY to allow envelopes. A response already
    carrying a ``hookSpecificOutput`` qualifies iff its decision is
    ``allow`` — a strict-mode deny must stay byte-identical (KTD-P) and
    must NOT consume: the flag survives for the next qualifying admit
    (AE3). An envelope-less response qualifies iff it is an admit body —
    ``{ok: true}`` (pre-edit) or ``{status: "fresh"}`` (pre-read /
    pre-bash / pre-grep). A service-refusal body (``{ok: false, ...}``)
    is neither a deny envelope nor an admit: no attach, no consume.

    A CONTEXT-ONLY envelope (no permission decision; the handoff prose
    puts one on a bare admit) decides nothing, so it qualifies exactly as
    the body under it would: otherwise prose on an admit would hold the
    re-grounding back past every touch of a handed-off path."""
    hso = result.get("hookSpecificOutput")
    if hso is not None and "permissionDecision" in hso:
        return hso["permissionDecision"] == "allow"
    return result.get("ok") is True or result.get("status") == "fresh"


def _claim_reground_context(
    coordinator: CoordinatorHTTPServer,
    session_id: str,
    body: dict,
    *,
    abort: threading.Event | None = None,
) -> str | None:
    """SB-10 U4: atomically claim the session's pending re-grounding
    delivery and rebuild its prose.

    Returns the payload text when THIS call wins the claim; ``None`` when
    the request carries a subagent identity (R8: a parent request carries
    NO agent_id field on the wire — a request presenting one must neither
    consume nor attach), when the caller's watchdog ``abort`` is already
    set (a doomed request must not consume the flag — the abort check runs
    BEFORE the pop so the delivery survives for the next live admit), when
    no flag is pending, when a concurrent admit won the pop (R2's
    at-most-once hangs on ``consume_compact_pending``'s locked
    test-and-clear), or when the rebuild came back empty (state drained
    since the compact event — nothing left worth re-grounding).

    KTD2 rebuild-at-delivery: the prose is rebuilt from registry truth via
    ``_build_session_start_context`` at the moment of attach, so the
    deferred payload says what a fresh /hooks/session-start would say NOW
    — never a snapshot cached at compact time. The session-scoped build
    covers the parent agent plus every registered subagent, and carries
    the R5 verbatim cap, so the delivery budget matches the direct path.

    Failure containment: re-grounding is advisory (KD3). A rebuild error
    after a won claim must not turn an otherwise-successful admit into an
    internal-error body, so the build is guarded and the delivery is
    forfeited (R2 permits at-most-once → zero) rather than propagated."""
    if has_subagent_id_field(body):
        return None
    if abort is not None and abort.is_set():
        return None
    if not coordinator.consume_compact_pending(session_id):
        return None
    try:
        text, _ = _build_session_start_context(coordinator, session_id, abort=abort)
        return text
    except Exception:  # advisory delivery must never break the admit it rides
        logger.exception(
            "deferred re-grounding rebuild failed for session %s; "
            "delivery forfeited",
            session_id,
        )
        return None


def _attach_pretooluse_context(result: dict, text: str) -> dict:
    """Merge advisory prose into an admit response: appended after an
    existing envelope's text, keeping its permission decision, or carried by
    a CONTEXT-ONLY PreToolUse envelope on a bare admit body. The one merge
    rule the deferred re-grounding (SB-10 U4) and the handoff prose (#185)
    share. Appending is what orders the blocks (KTD6): notices and stale
    warnings render first, then the handoff prose, then the re-grounding,
    which is attached last. Always the PreToolUse shape, never the
    SessionStart ``hookSpecificOutput`` shape."""
    hso = result.get("hookSpecificOutput")
    if hso is None:
        # WHY context-only rather than emit_allow: re-grounding is
        # advisory (KD3), and an advisory payload must NEVER widen a
        # permission decision. A bare body here is the untracked
        # fast-path admit — a tool call Claude Code would ordinarily
        # prompt the user about. Stamping permissionDecision "allow" on
        # it just to carry prose auto-approved that call once per
        # compaction, purely as a side effect of delivery.
        # Empirical basis: a PreToolUse hookSpecificOutput carrying only
        # hookEventName + additionalContext IS rendered to the model —
        # A/B capture against the installed Claude Code CLI 2.1.233 on
        # 2026-08-25 showed the marker-primed model quoting the injected
        # line verbatim with and without permissionDecision. The allow
        # bought nothing the context-only envelope does not already give.
        return {
            **result,
            "hookSpecificOutput": _payloads.emit_pretooluse_context(
                additional_context=text,
            ),
        }
    existing = hso.get("additionalContext")
    merged = dict(hso)
    merged["additionalContext"] = (
        text if existing is None else existing + "\n\n" + text
    )
    return {**result, "hookSpecificOutput": merged}


def _fast_path_json(
    req: _RequestProtocol,
    coordinator: CoordinatorHTTPServer,
    session_id: str,
    body: dict,
    base: dict,
) -> None:
    """SB-10 U4 (KTD6): shared exit for the four hoisted fast paths. The
    advisory peek keeps no-flag traffic registry-free with the exact
    pre-SB-10 response bytes; a pending flag routes through the deferred
    re-ground attach, which claims it atomically at the allow seam.

    The delivery rebuild walks the registry, so it runs under the same
    handler-side watchdog as the tracked seams (a slow/contended rebuild
    must not hang the hook past its budget). On timeout the response is
    the bare ``base`` — byte-identical to the no-flag fast path — and the
    abort token (A6 pattern, set by ``run_with_watchdog`` on timeout)
    stops the zombie delivery from consuming the flag or landing a
    payload nobody will read; a zombie that already won the pop forfeits
    the delivery (R2 permits at-most-once → zero)."""
    if coordinator.has_compact_pending(session_id):
        abort = WatchdogAbort()

        def deliver() -> dict:
            return _deliver_pending_reground(
                coordinator, session_id, body, base, abort=abort
            )

        try:
            base = coordinator.run_with_watchdog(
                deliver, abort=abort, deadline=_watchdog_deadline(req)
            )
        except FuturesTimeout:
            # KTD-G item 3 mirror of _run_or_degrade: surface the
            # degradation via the /status counter, then fall through to
            # the bare fast-path body.
            coordinator.increment_watchdog_timeout()
            logger.warning(
                "deferred re-grounding delivery timed out after %ss; "
                "degrading to the bare fast-path response",
                HANDLER_TIMEOUT_SEC,
            )
    req._json(200, base)


def _deliver_pending_reground(
    coordinator: CoordinatorHTTPServer,
    session_id: str,
    body: dict,
    result: dict,
    *,
    abort: threading.Event | None = None,
) -> dict:
    """SB-10 U4 (KTD6): the allow-attach seam shared by the four admit
    surfaces (pre-read, pre-edit, pre-bash, pre-grep). Runs AFTER any deny
    decision: a non-qualifying result is returned untouched — the same
    object, so deny bodies stay byte-identical — and only then does the
    atomic pop race; exactly one concurrent qualifying admit attaches.

    ``abort`` is the caller's per-request watchdog token (A6 pattern):
    threaded into the claim so a timed-out request neither consumes the
    flag (checked before the pop) nor holds the registry walk hostage
    (the rebuild aborts at the registry lock)."""
    if not _reground_qualifies(result):
        return result
    text = _claim_reground_context(coordinator, session_id, body, abort=abort)
    if text is None:
        return result
    return _attach_pretooluse_context(result, text)


def _last_writer_for(coordinator: CoordinatorHTTPServer, artifact_id: UUID) -> str | None:
    """Return the AGENT id (hex) of the artifact's last writer, if any.

    COR-09 (fixed): authoritative source is ``artifacts.last_writer_id``
    in the registry — set by the commit path on successful post-edit and
    NOT touched by reads or invalidations. Falls back to the state-map
    only when the registry doesn't have a recorded writer (e.g.,
    artifact created via first-observation seeding with no subsequent
    successful commit). The previous state-map fallback could attribute
    the write to the very session receiving the warning (agent appears
    in state_map as SHARED, becomes the "first known agent").

    R7: this used to run ``session_to_agent_id`` backwards through the
    adapter's agent-name map and return the recovered session id, so the
    stale/deny response handed to one session named a peer by that peer's
    session id. It returns the registry's own handle instead. Nothing new is
    derived — the agent id is a uuid5 of the session id that ``/status``
    already emits, and a second derivation here would duplicate the one the
    Node backend is parity-pinned to.

    The hex form (32 lowercase chars, no hyphens) rather than ``str(uuid)``:
    it is byte-identical to what Node's ``sessionToAgentId`` returns, and the
    value lands in a corpus field compared verbatim across both backends.
    """
    # COR-09 primary path: authoritative last_writer_id from the registry.
    committed_writer = coordinator.registry.last_writer_for(artifact_id)
    if committed_writer is not None:
        return committed_writer.hex
    # Fallback for artifacts that exist but never had a successful commit
    # (first-observation seeding with no post-edit yet). Best signal: an
    # agent currently in MODIFIED state (mid-commit, in case the write
    # is still in-flight).
    state_map = coordinator.registry.get_state_map(artifact_id)
    for agent_id, state in state_map.items():
        if state == MESIState.MODIFIED:
            return agent_id.hex
    # No committed writer + no MODIFIED holder → genuinely unknown.
    # Return None rather than the misleading "first state-map entry"
    # which could be the querying agent itself.
    return None


def _prior_version_observed(
    coordinator: CoordinatorHTTPServer,
    artifact_id: UUID,
    agent_id: UUID,
    *,
    agent_state: MESIState | None,
    current_version: int,
) -> int | None:
    """The version this agent last ACTUALLY observed, for the stale summary.

    ``None`` for an agent that has never held a grant on the artifact — there
    is no observation to report, and a 0-sentinel would read as "saw v0".

    R8. Every stale summary used to compute this as ``current_version - 1``,
    which is only correct if the invalidation came from a commit. When a peer
    merely TAKES the grant (Cohexa-ai/agent-coherence#196) the version does
    not move, so the inference reported a version the session never saw and
    made an unchanged version look changed — which is also what hid the false
    "was updated by" claim, because ``current > prior`` held unconditionally.

    ``agent_states.last_observed_version`` is the durable per-agent record
    (SB-10 R6/R7), written GIL-atomically with every non-INVALID grant and
    deliberately PRESERVED across the transition to INVALID: the last version
    whose bytes the agent actually held. The Node backend keeps the same
    column and reads it the same way.

    The old inference survives as the fallback for a NULL value, which two
    rows produce: a row that predates the column (a v5 database migrated
    forward leaves it NULL), and a row whose only grant certified no read
    (``observed=False``: the agent's first grant on the path came from a
    DENIED Bash/Grep command, see ``_apply_bash_grep_regrants``). That
    degrades to the old behaviour rather than to a worse one: ``current - 1``
    is always below current, so the summary takes the write wording and asks
    for a re-read.
    It cannot silently become the normal path, because both cases need an
    INVALID agent that never recorded an observation.
    """
    if agent_state != MESIState.INVALID:
        return None
    observed = coordinator.registry.last_observed_version_for(artifact_id, agent_id)
    if observed is not None:
        return observed
    return current_version - 1 if current_version > 0 else 0


def _last_writer_unix_ts(
    coordinator: CoordinatorHTTPServer, artifact_id: UUID
) -> float | None:
    """Return the REAL wall-clock time the artifact was last written, from
    `artifacts.updated_at` in the registry. None if the artifact is unknown.

    P2 ce-review fix #16: uses the public ``get_artifact_updated_at()``
    accessor on SqliteArtifactRegistry instead of reaching into ``_conn``
    + ``_lock`` directly. Layer violation closed."""
    return coordinator.registry.get_artifact_updated_at(artifact_id)


def _emit_pre_read_strict_deny(
    coordinator: CoordinatorHTTPServer,
    *,
    agent_id: UUID,
    session_id: str,
    artifact_id: UUID,
    path: str,
    summary: _payloads.StaleSummary,
    source: str,
    effects: _AnswerEffects,
    out_of_band: bool = False,
    disk_differs: bool = False,
    arm_recovery: bool = False,
) -> dict:
    """Single source of truth for emitting a pre-read strict-mode deny, used by
    both deny arms: the INVALID/None-grant path and the Survivor #6
    SHARED-holder foreign-edit path. Bumps the stale-warning + strict-denial
    telemetry, marks the (agent, artifact) pair for KTD-J re-read detection,
    records the (session, path) for pre-bash/pre-grep route-around, appends the
    audit row (counting mode drift on failure), and returns the byte-stable
    deny payload. Keeping both arms here means their telemetry and KTD-T
    byte-stable deny text cannot drift apart. The bookkeeping is queued on
    ``effects`` and recorded only when this deny is the answer sent (#236).
    ``out_of_band`` is the SHARED-holder arm's alone (#278): only a reader
    that still holds a valid grant is told its file changed outside the
    coordinator. ``disk_differs`` belongs to the arm for a reader with no
    valid grant (#514): its bytes are not the recorded content, so reading
    again does not clear the deny, and the text names what does instead of
    promising a Read. ``arm_recovery`` is the INVALID-row arm's, for a Claude
    Code Read (#514): it arms the recovery that admits the session's next
    Read."""
    if disk_differs:
        hook_output = _payloads.emit_disk_mismatch_deny(
            path=path,
            current_version=summary["current_version"],
            write_in_flight=_a_write_is_in_flight(
                coordinator.registry, artifact_id,
                now_unix=liveness_now(coordinator.registry, _payloads.now_unix()),
                window_sec=_SHARED_FOREIGN_DENY_LAG_WINDOW_SEC,
                exclude_agent=agent_id,
            ),
        )
    else:
        hook_output = _payloads.emit_strict_deny(
            source=source, summary=summary, out_of_band=out_of_band,
        )

    def record_deny() -> None:
        if arm_recovery:
            coordinator.arm_stale_read_recovery(agent_id, artifact_id)
        coordinator.increment_stale_warning_emitted()
        coordinator.mark_stale_warned(agent_id, artifact_id)
        coordinator.increment_strict_mode_denial()
        coordinator.record_strict_deny(session_id, path)
        if not _audit_log.append_strict_deny(
            coordinator.coordinator_root, agent_id=session_id, path=path, tool="Read",
        ):
            coordinator.increment_audit_log_mode_drift()
    effects.defer(record_deny)
    return {"hookSpecificOutput": hook_output, "status": "stale", "summary": summary}


def _is_recent_self_commit_lag(
    coordinator: CoordinatorHTTPServer,
    artifact_id: UUID,
    caller_agent_id: UUID,
    *,
    now_unix: float,
) -> bool:
    """Survivor #6 v1 (R2): is a SHARED-holder hash mismatch the benign
    commit→disk-write lag rather than a foreign edit?

    A still-SHARED reader proves no peer commit landed since its grant (a peer
    commit invalidates every non-INVALID peer), so the canonical hash is the
    reader's own granted-version hash and a disk-hash mismatch is the CALLER's
    own disk diverging. That is the legitimate lag iff the CALLER is the
    artifact's last committer AND that commit is recent — the registry advanced
    the canonical hash (e.g. a commit_cas WIN that leaves the writer SHARED) but
    the agent has not yet flushed the new bytes to disk. Any other last_writer,
    no last_writer, or a stale self-commit (something rewrote disk since) is a
    genuine out-of-band edit and must be denied.
    """
    # Compare the RAW committed-writer agent id against the CALLER's composite
    # agent id — matching the Node backend (`last_writer_id === agentId`). An
    # earlier version compared ATTRIBUTION strings via `_agent_id_to_session`,
    # but a subagent's attribution is its BARE agent_id, which COLLIDES across
    # two different parent sessions that present the same agent_id string — that
    # would suppress a genuine foreign-edit deny (adversarial review 2026-07-17)
    # and diverge from Node. The raw composite id is unique per (session,
    # subagent) and cannot collide. `_last_writer_for` is still used for the
    # DISPLAY attribution (the [:8] prose naming the writer), not this gate.
    if coordinator.registry.last_writer_for(artifact_id) != caller_agent_id:
        return False
    updated_at = _last_writer_unix_ts(coordinator, artifact_id)
    if updated_at is None:
        return False
    return (now_unix - updated_at) <= _SHARED_FOREIGN_DENY_LAG_WINDOW_SEC


# An acquired, uncommitted write claim is the registry's own evidence that a
# mediated write is in flight, which the commit timestamp cannot supply. Only
# EXCLUSIVE: a pre-edit acquire sets it, and the commit turns it MODIFIED, which
# says the write already landed (#278). A MODIFIED row stands until release or
# reclaim, up to half an hour, and excusing on it hid every out-of-band change
# made after a commit for that long.
_WRITE_IN_FLIGHT_STATE = MESIState.EXCLUSIVE


def _a_write_is_in_flight(
    registry,
    artifact_id: UUID,
    *,
    now_unix: float,
    window_sec: float,
    exclude_agent: UUID | None = None,
) -> bool:
    """Whether a session other than ``exclude_agent`` holds a write it acquired
    and has not committed, and was active within the window (#278).

    The one rule for "a write still landing explains this mismatch", shared by
    the sweep's foreign-write detection pass and pre-edit's out-of-band check.
    EXCLUSIVE alone, never MODIFIED: see ``_WRITE_IN_FLIGHT_STATE``. And the
    holder's last heartbeat must be recent, because a claim whose holder went
    quiet -- a handoff successor that ran pre-edit and stopped, a client that
    died before its commit -- explains nothing on disk, and its row stands until
    the sweep reclaims it. A holder with no heartbeat on record is given the
    benefit of the doubt, as every holder was before: only a recorded silence
    longer than the window ends it. A holder of another row of the artifact's
    fold bucket counts, since its bytes land on the same file.

    ``now_unix`` is compared with stored heartbeats, so it is the caller's
    reading from :func:`~ccs.coordinator.liveness_clock.liveness_now`: this
    host's clock on SQLite, the store's where the store keeps the time."""
    for row_id in _file_rows(registry, artifact_id):
        for agent_id, state in registry.get_state_map(row_id).items():
            if state != _WRITE_IN_FLIGHT_STATE or agent_id == exclude_agent:
                continue
            last_heartbeat = registry.last_heartbeat_tick(agent_id)
            if last_heartbeat is None or (now_unix - last_heartbeat) <= window_sec:
                return True
    return False


def _recorded_content_missing_from_disk(
    coordinator: CoordinatorHTTPServer,
    artifact_id: UUID,
    caller_agent_id: UUID,
    *,
    path: str,
    now_unix: float,
) -> int | None:
    """The recorded version whose content the file on disk no longer holds,
    when nothing the coordinator recorded explains it (#278); ``None`` otherwise.

    ``None`` when the record carries no content claim (a first edit's seed, the
    sentinels), when the file is not an observable regular file within the
    foreign-write detector's size cap, when the bytes match, and when the
    mismatch is the caller's own recent commit still reaching the disk. The read
    is the detector's: raw bytes, no symlink leaf, no blocking on a named pipe."""
    artifact = coordinator.registry.get_artifact(artifact_id)
    if artifact is None or not coordinator_holds_content_claim(artifact.content_hash):
        return None
    disk_hash = hash_regular_file(Path(coordinator.coordinator_root) / path)
    if disk_hash is None or disk_hash == artifact.content_hash:
        return None
    if _is_recent_self_commit_lag(coordinator, artifact_id, caller_agent_id, now_unix=now_unix):
        return None
    return artifact.version


def _landing_claim(
    coordinator: CoordinatorHTTPServer, name: RequestName, committer: UUID
) -> LandingClaim | None:
    """What a compare-and-swap commit of ``name`` passes so that a win marks
    the file until the committed bytes replace it (#670): the committer and
    the file as it is now, before the commit, at the path #278's disk check
    reads. Taken by the route whose client writes the bytes after its win.

    ``None`` for a key, which names no workspace file. A file that cannot be
    looked at is still marked, with :class:`ProbeFailed`: its clients may
    still write it, so leaving it unmarked would reopen the lost write. With
    nothing to compare a later look against, only a moved version or the
    bound lifts that mark."""
    if name.kind != "file":
        return None
    try:
        probe: FileProbe | ProbeFailed = probe_file(
            Path(coordinator.coordinator_root) / name.requested
        )
    except OSError as exc:
        logger.warning(
            "commit-landing probe of %r failed (%s); guarded writes of it are refused "
            "until its version moves or the commit-landing bound passes",
            name.requested, exc.strerror or type(exc).__name__,
        )
        probe = ProbeFailed()
    return LandingClaim(committer, probe)


def _landing_claims(
    coordinator: CoordinatorHTTPServer, names: Mapping[UUID, RequestName], committer: UUID
) -> dict[UUID, LandingClaim]:
    """:func:`_landing_claim` for each member of a multi-member commit, keyed
    by its artifact id; a member named by a key has no claim, is left out,
    and is not marked."""
    claims = {aid: _landing_claim(coordinator, name, committer) for aid, name in names.items()}
    return {aid: claim for aid, claim in claims.items() if claim is not None}


def _editor_probe(coordinator: CoordinatorHTTPServer, path: str) -> FileProbe | ProbeFailed:
    """A guarded pre-edit's look at its file (#670), at the path #278's disk
    check reads. A look that fails cannot show that a commit landed, so it is
    :class:`ProbeFailed`, which keeps a mark in force."""
    try:
        return probe_file(Path(coordinator.coordinator_root) / path)
    except OSError:
        return ProbeFailed()


# ----------------------------------------------------------------------
# The tracked-artifact pre-read decision, as a value
# ----------------------------------------------------------------------


@dataclass(frozen=True, kw_only=True)
class TrackedReadDecision:
    """The fresh / stale / denied verdict for an ALREADY-TRACKED artifact.

    ``_handle_pre_read`` answers this question today by interleaving the
    decision with the mutations it triggers — the fresh arm bumps two counters
    and can return a strict deny; the stale arm re-grants SHARED, marks the
    session stale-warned and drains notices — so a surface that must answer
    the SAME question WITHOUT granting anything cannot reach the answer by
    calling the handler. This type is that answer with the mutations left
    behind, so two surfaces branch off one classification rather than off two
    copies of a safety rule.

    Every field keys a branch a caller still has to take:

    ``outcome``
        which response to build: the fresh payload, the stale envelope, or
        the byte-stable strict deny.
    ``version``
        the fresh payload's ``version`` and the stale summary's
        ``current_version`` — both from the SAME pair-atomic snapshot the
        caller read, never a second read a peer commit could overtake.
    ``owner_generation``
        the effect-gate opt-in pair member. ``None`` means the snapshot
        carried none and the key is omitted rather than coerced to ``0``.
    ``fresh_hash_differs``
        the FRESH arm's mismatch: bumps ``fresh_shared_hash_mismatch_total``
        and sets ``hash_differs`` on the fresh payload.
    ``stale_hash_differs``
        the STALE arm's mismatch: the summary's ``hash_differs``, and half
        the no-prior-grant deny gate.
    ``commit_lag_suppressed``
        the fresh arm's deny was WITHHELD as the benign commit→disk-write lag
        (Survivor #6 R2); bumps ``shared_foreign_lag_suppressed_total``.
    ``holds_valid_grant``
        which arm produced the verdict, and therefore which ``source`` a deny
        carries (``pre_read_shared_hash_deny`` vs ``pre_read_strict_deny``) —
        ``denied`` alone cannot tell the two deny arms apart.
    ``prior_version_seen``
        the summary's ``prior_version_seen_by_session``, already resolved for
        the arm that ran: the current version for a still-granted holder, the
        registry's recorded ``last_observed_version`` for an INVALIDated one
        (R8 — see :func:`_prior_version_observed`; it used to be inferred as
        one below current, which is wrong whenever a peer took the grant
        without committing), ``None`` for a session with no prior grant.

    THE TWO HASH PREDICATES ARE NOT ONE PREDICATE, and folding them into one
    field silently moves the strict-deny gate in whichever direction the
    survivor points. ``fresh_hash_differs`` excludes the no-claim recorded
    hashes (``None``, ``""``, the all-``f`` launch-gate sentinel) because a
    still-SHARED holder must never be denied against content the coordinator
    never claimed. ``stale_hash_differs`` keeps them IN, because the
    launch-gate scenarios reach their deny THROUGH the stale arm and the
    sentinel is precisely what makes their hashes differ.
    """

    outcome: Literal["fresh", "stale", "denied"]
    version: int
    owner_generation: int | None
    fresh_hash_differs: bool
    stale_hash_differs: bool
    commit_lag_suppressed: bool
    holds_valid_grant: bool
    prior_version_seen: int | None


def decide_tracked_read(
    coordinator: CoordinatorHTTPServer,
    *,
    path: str,
    artifact_id: UUID,
    agent_id: UUID,
    artifact: Artifact,
    owner_generation: int | None,
    agent_state: MESIState | None,
    caller_content_hash: str | None,
    now_unix: float,
    policy_context: PolicyMatchContext | None = None,
) -> TrackedReadDecision:
    """Classify a pre-read of an already-tracked artifact. PURE QUERY.

    Takes the values the caller has ALREADY read — the pair-atomic
    ``(artifact, owner_generation)`` snapshot, this agent's MESI state, the
    hash the caller offered — and reads nothing further except
    ``policy.is_strict_mode``, the INVALIDated arm's ``last_observed_version``
    lookup, and, on the one arm that consults it, the lag gate's two registry
    lookups. All three are READS. It grants nothing, re-grants nothing,
    advances no observation baseline, bumps no counter, records no heartbeat,
    marks no stale pair, records no deny and pops no notice. That is the whole
    point: a read on the safety path must not mutate or heal what it checks,
    so a verdict surface can ANSWER without also committing to the effects
    ``_handle_pre_read`` performs around the same decision — a verdict that
    healed a grant would turn a level-triggered HOLD into an edge-triggered
    one.

    ``now_unix`` is the CALLER's single clock read (KTD-P): the lag gate and
    every summary timestamp stamped from this verdict must share one instant,
    so the clock is an argument rather than a call inside.

    The classification mirrors ``_handle_pre_read``'s tracked branch exactly.
    The untracked and first-observation branches are deliberately NOT covered:
    each reaches its answer BY mutating (registering the artifact, seeding v1,
    granting SHARED), so neither has a side-effect-free form to extract.

    Args:
        artifact: the artifact from the caller's snapshot. Non-optional —
            a row that vanished before the snapshot is the caller's branch to
            take, and both callers take it before calling: the fence holds
            with ``input_vanished`` and pre-read admits with no version
            (#224).
        policy_context: how the policy reads ``path`` -- the request door's
            context, which carries the disk's fold and spelling. Without one,
            ``path`` is read as a stored file name under the disk's fold.
    """
    strict_context = policy_context or stored_file_policy(coordinator)
    # A grant that is present and not INVALID is the fresh arm's admission
    # ticket: the holder was granted on the current version, and a peer commit
    # would have invalidated it.
    holds_valid_grant = agent_state is not None and agent_state != MESIState.INVALID

    # The FRESH arm's mismatch predicate. ``coordinator_holds_content_claim``
    # is the core fence's own no-claim normalisation — the same three spellings
    # of "nothing was recorded" (``None``, ``""``, the all-``f`` sentinel) that
    # the in-process fence refuses to treat as a content claim — so this
    # surface asks the shared rule instead of restating it against a local copy
    # of the sentinel literal.
    fresh_hash_differs = bool(
        caller_content_hash
        and coordinator_holds_content_claim(artifact.content_hash)
        and not _is_same_hash(caller_content_hash, artifact.content_hash)
    )
    # The STALE arm's mismatch predicate: the same comparison MINUS the
    # no-claim exclusion. Kept separate on purpose (see TrackedReadDecision).
    stale_hash_differs = bool(
        caller_content_hash
        and artifact.content_hash
        and not _is_same_hash(caller_content_hash, artifact.content_hash)
    )

    if holds_valid_grant:
        # Survivor #6 v1: a still-SHARED holder whose disk hash mismatches the
        # canonical content is this session's own disk diverging — either its
        # own un-flushed recent commit (benign lag, suppress) or a foreign
        # out-of-band edit (deny). Warn mode never denies here.
        commit_lag_suppressed = False
        outcome: Literal["fresh", "stale", "denied"] = "fresh"
        if fresh_hash_differs and coordinator.policy.is_strict_mode(path, strict_context):
            if _is_recent_self_commit_lag(
                coordinator, artifact_id, agent_id, now_unix=now_unix,
            ):
                commit_lag_suppressed = True
            else:
                outcome = "denied"
        return TrackedReadDecision(
            outcome=outcome,
            version=artifact.version,
            owner_generation=owner_generation,
            fresh_hash_differs=fresh_hash_differs,
            stale_hash_differs=stale_hash_differs,
            commit_lag_suppressed=commit_lag_suppressed,
            holds_valid_grant=True,
            # A SHARED holder was granted on the current version; that is the
            # version it last saw.
            prior_version_seen=artifact.version,
        )

    # No valid grant: either a peer commit INVALIDated this session, or it has
    # never seen this artifact.
    prior_version_seen = _prior_version_observed(
        coordinator, artifact_id, agent_id,
        agent_state=agent_state, current_version=artifact.version,
    )

    # v0.2 KTD-O / KTD-P deny gate, unchanged: strict mode AND the session
    # demonstrably lacks a fresh view — a true preemption (INVALID), or no
    # prior grant at all while the bytes it just hashed differ from the
    # canonical. Matching hashes mean the session is observing what the
    # registry recorded, so there is nothing stale to act on: warn-mode allow.
    denied = coordinator.policy.is_strict_mode(path, strict_context) and (
        agent_state == MESIState.INVALID
        or (agent_state is None and stale_hash_differs)
    )
    return TrackedReadDecision(
        outcome="denied" if denied else "stale",
        version=artifact.version,
        owner_generation=owner_generation,
        fresh_hash_differs=fresh_hash_differs,
        stale_hash_differs=stale_hash_differs,
        # The lag gate belongs to the fresh arm only: it answers "is this
        # holder's OWN un-flushed commit", and a caller with no standing grant
        # has no such commit to be waiting on.
        commit_lag_suppressed=False,
        holds_valid_grant=False,
        prior_version_seen=prior_version_seen,
    )


# R7: ``_agent_id_to_session`` used to live here — it reversed
# ``session_to_agent_id`` through the agent-name map so the five renderers
# below could print a session id. Every one of them now prints the agent id
# the registry already holds, and the helper is DELETED rather than left
# unused: kept around, the next renderer that wants a friendlier label reaches
# for it and re-introduces the mapping. SB-25 attribution is unaffected — a
# subagent's composite agent id is distinct per (session, subagent), so the
# short form still names the actual writer, and the parent linkage stays
# visible via ``agent_name`` on /status's operator tier.


_POLICY_REWRITE_HINT = (
    'Rewrite it with one entry per line, each a double-quoted string such as - "*.md", then retry.'
)


def _read_policy_entries(text: str | bytes, name: str) -> list[str]:
    """The string entries the policy loader reads from a policy YAML body, in
    file order; an empty or null document reads as none. Non-string items are
    dropped, as the loader drops them.

    Raises ValueError, which the policy routes answer as HTTP 400, naming the
    file when the body loads as no entries because it is not valid YAML or not
    a list: an entry appended to it would never apply (#284). Mirrors the
    Node coordinator's ``readPolicyEntries``, and the refusal text matches
    its own except for the parser's words."""
    try:
        raw = load_policy_yaml(text)
    except POLICY_LOAD_ERRORS as exc:
        raise ValueError(_invalid_policy_yaml_message(name, exc)) from None
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ValueError(
            f"{name} holds {_describe_yaml_value(raw)}, not a list, so it loads as no "
            f"entries; nothing was written. {_POLICY_REWRITE_HINT}"
        )
    return [item for item in raw if isinstance(item, str)]


def _invalid_policy_yaml_message(name: str, exc: Exception) -> str:
    return (
        f"{name} is not valid YAML, so it loads as no entries; nothing was written. "
        f"The parser stopped{policy_yaml_problem(exc)}. "
        f"{_invalid_policy_yaml_cause(exc)}{_POLICY_REWRITE_HINT}"
    )


def _invalid_policy_yaml_cause(exc: Exception) -> str:
    """The sentence naming what likely stopped the parser, with a trailing
    space, or none for a body the policy pre-scan refused: that body parsed,
    and its problem names what it holds."""
    if isinstance(exc, PolicyScanRefusal):
        return ""
    # PyYAML says "expected a single document in the stream" for a second ---,
    # in the context, which (unlike the problem) never quotes the file.
    if "single document" in (getattr(exc, "context", None) or ""):
        return "The file holds more than one YAML document; remove the extra --- separators. "
    return "An unclosed quote or bracket on an earlier line can cause this. "


def _describe_yaml_value(value: object) -> str:
    if isinstance(value, date):
        return "a date"
    if isinstance(value, bytes):
        return "binary data"
    if isinstance(value, (dict, set)):
        return "a mapping"
    if isinstance(value, str):
        return "a single string"
    if isinstance(value, bool):
        return "a boolean"
    if isinstance(value, (int, float)):
        return "a number"
    return f"a {type(value).__name__}"


def _append_policy_entries(yaml_path: Path, candidates: list[str]) -> list[str]:
    """Append each of ``candidates`` not already in the file, as a
    double-quoted YAML scalar, and return the ones appended. Called with the
    file's lock held, where there is one.

    Quoted, never plain (#284): a plain ``- <entry>`` line lets YAML read the
    entry as an alias, tag, comment, anchor, mapping, non-string or two lines
    (NEL, LS and PS are YAML line breaks), and one such entry stops the whole
    file parsing, which loads as no entries. PyYAML's own emitter is the one
    quoting that loads back exactly for every entry ``validate_path`` admits;
    ``json.dumps`` does not (it writes a surrogate pair for a character past
    the BMP, and with ``ensure_ascii=False`` leaves NEL raw)."""
    name = policy_file_name(yaml_path)
    data = _read_policy_bytes(yaml_path, name)
    current = _read_policy_entries(data, name)
    already_present = set(current)
    truly_new = [p for p in candidates if p not in already_present]
    if not truly_new:
        return []
    new_lines = yaml.safe_dump(
        truly_new, default_style='"', default_flow_style=False,
        allow_unicode=True, width=float("inf"),
    )
    try:
        existing = data.decode("utf-8")
    except UnicodeDecodeError:
        # PyYAML also reads UTF-16 by its byte-order mark; a UTF-8 line cannot
        # be appended to that.
        raise ValueError(
            f"{name} is not UTF-8 text, so it cannot take a new line; nothing was "
            f"written. {_POLICY_REWRITE_HINT}"
        ) from None
    new_content = existing.rstrip("\n") + "\n" + new_lines if existing else new_lines
    _refuse_unless_appendable(new_content, name, current + truly_new)
    _replace_policy_file(yaml_path, new_content)
    return truly_new


def _refuse_unless_appendable(new_content: str, name: str, expected: list[str]) -> None:
    """Raise ValueError, which the routes answer as HTTP 400, when
    ``new_content`` is past the policy size cap, past what the policy
    pre-scan admits, or does not load back as ``expected``. The cap first:
    past it, the round trip can refuse too, for the text the entries hold, and
    only the cap says what to do. Then the pre-scan, so a file the new entries
    take past the text bound is refused for that, not for its shape."""
    if policy_bytes_too_large(new_content):
        raise ValueError(f"policy YAML cap of {MAX_POLICY_YAML_BYTES} bytes would be exceeded")
    problem = policy_scan_problem(new_content)
    if problem is not None:
        raise ValueError(
            f"{name} would load as no entries with the new entries in it; nothing was written. "
            f"The parser would stop{problem}. {_POLICY_REWRITE_HINT}"
        )
    if _entries_or_none(new_content, name) != expected:
        raise ValueError(
            f"{name} cannot take a new line without breaking what it holds (such as a "
            '[ ... ] list, an indented list, a "..." end marker or a lone ~ or null); '
            f"nothing was written. {_POLICY_REWRITE_HINT}"
        )


def _read_policy_bytes(yaml_path: Path, name: str) -> bytes:
    """The policy file's bytes (PyYAML decodes them as the writer encodes,
    whatever the locale), or none for a missing file. Raises ValueError (the
    routes answer 400) for any other read failure: reading it as empty would
    replace a file holding every pattern with one holding only the new ones.
    The text for a failed read matches the Node coordinator's.

    Reads a regular file only, and never through a link (#498), because a
    repository can commit this file as one: the rename after the read would
    replace the link with a regular file holding the entries of the file it
    names, opening a FIFO with no writer blocks forever, and a device such as
    ``/dev/zero`` never reaches EOF. A file larger than MAX_POLICY_YAML_BYTES
    is not read past the cap, as the loader reads it."""
    result = read_regular_file(yaml_path, max_bytes=MAX_POLICY_YAML_BYTES)
    if result.status is ReadStatus.READ:
        return result.data
    if result.status is ReadStatus.ABSENT:
        return b""
    if result.status is ReadStatus.LINK:
        raise ValueError(policy_link_refusal(name))
    if result.status is ReadStatus.TOO_LARGE:
        raise ValueError(
            f"{name} is larger than {MAX_POLICY_YAML_BYTES} bytes, so it loads as no entries; nothing "
            "was written. Remove entries until it is smaller, then retry."
        )
    exc = result.error
    # A directory keeps its errno text, so the wire text matches the Node coordinator's.
    if exc is not None and (
        result.status is ReadStatus.UNREADABLE
        or (result.status is ReadStatus.NOT_REGULAR and exc.errno == errno.EISDIR)
    ):
        raise ValueError(f"{name} could not be read ({_errno_name(exc)}); nothing was written.")
    raise ValueError(f"{name} could not be read (not a regular file); nothing was written.")


def _errno_name(exc: OSError) -> str:
    """``exc``'s errno as its name (``ENOSPC``), or its text when it has none."""
    return errno.errorcode.get(exc.errno, str(exc)) if exc.errno else str(exc)


def _entries_or_none(text: str, name: str) -> list[str] | None:
    """The entries ``text`` loads as, or None when it loads as no entries."""
    try:
        return _read_policy_entries(text, name)
    except ValueError:
        return None


def _replace_policy_file(yaml_path: Path, content: str) -> None:
    """Write ``content`` to a fresh temp file beside ``yaml_path`` and rename
    it over the file, so a failed write (an encoding error, a full disk)
    leaves the old file whole where a truncating write left it empty. Same
    pattern as the Node writer."""
    tmp = _prepare_policy_file(yaml_path, content)
    try:
        os.replace(tmp, yaml_path)
    finally:
        tmp.unlink(missing_ok=True)


def _prepare_policy_file(yaml_path: Path, content: str) -> Path:
    """Write ``content`` to a fresh temp file beside ``yaml_path`` and return
    the temp's path, for :func:`os.replace` to put in place. The temp name is
    random and created exclusively, so a symlink planted at a predictable name
    is never followed. A temp that fails to be written is removed, and an
    error removing it is suppressed so the write's own error comes through."""
    data = content.encode("utf-8")
    tmp = yaml_path.with_name(f"{yaml_path.name}.{os.getpid()}.{secrets.token_hex(6)}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o666)
    try:
        _write_and_close(fd, data)
    except BaseException:
        with suppress(OSError):
            tmp.unlink(missing_ok=True)
        raise
    return tmp


def _write_and_close(fd: int, data: bytes) -> None:
    """Write ``data`` to ``fd`` whole, then close it. The descriptor is closed
    whatever fails, and a failed close never hides the write's own error.
    Plain ``os.write``, not ``os.fdopen``: a failed ``fdopen`` may or may not
    have closed the descriptor already, and closing it again could close one
    another thread just opened."""
    try:
        view = memoryview(data)
        while view:
            view = view[os.write(fd, view):]
    except BaseException:
        with suppress(OSError):
            os.close(fd)
        raise
    os.close(fd)


class _PolicyFileUnloadable(ValueError):
    """The start's policy merge cannot load a policy file: it is a link,
    unreadable, not a regular file, larger than MAX_POLICY_YAML_BYTES, not
    valid YAML or not a list; or the merged file would be larger than that
    cap. A ``ValueError`` carrying the routes' own text; ``path`` is the
    file's."""

    kind = POLICY_FILE_UNLOADABLE_KIND

    def __init__(self, yaml_path: Path, message: str) -> None:
        super().__init__(message)
        self.path = str(yaml_path)


class _PolicyWriteFailed(OSError):
    """An ``OSError`` at one step of the start's policy merge: creating or
    locking a lock file, or writing or replacing a policy file. ``path`` is the
    file the step failed on, ``errno_name`` the error's name (``ENOSPC``) and
    ``committed`` the policy files already replaced, in order. Still an
    ``OSError``, as the failure was before it was named."""

    kind = POLICY_WRITE_FAILED_KIND

    def __init__(
        self, path: Path, verb: str, error: OSError, committed: Sequence[Path] = (),
    ) -> None:
        self.path = str(path)
        self.errno_name = _errno_name(error)
        self.committed = tuple(str(written) for written in committed)
        super().__init__(_write_failed_text(path, verb, self.errno_name, committed))


def _write_failed_text(path: Path, verb: str, errno_name: str, committed: Sequence[Path]) -> str:
    name = policy_file_name(path)
    failed = f"{name} could not be {verb} ({errno_name});"
    if not committed:
        return f"{failed} nothing was written."
    written = " and ".join(policy_file_name(each) for each in committed)
    were = "was" if len(committed) == 1 else "were"
    return f"{failed} {written} {were} written and {name} was not."


@contextmanager
def _write_step(path: Path, verb: str, committed: Sequence[Path] = ()) -> Iterator[None]:
    """Raise an ``OSError`` from the block as :class:`_PolicyWriteFailed` for
    ``path``. Anything else propagates as itself."""
    try:
        yield
    except OSError as exc:
        raise _PolicyWriteFailed(path, verb, exc, committed) from exc


def merge_policy_globs(yaml_paths: Iterable[Path], globs: tuple[str, ...]) -> None:
    """Merge ``globs`` into each policy file. A file that already holds them is
    left as it is.

    Raises a ``ValueError`` (:class:`_PolicyFileUnloadable`), before writing
    any file, naming one that cannot be read, is larger than
    MAX_POLICY_YAML_BYTES, is not valid YAML or is not a list, with the
    routes' own refusal (#305), or one the merge would take past that cap.
    Reading it as empty would replace every entry in it with only these globs,
    at the restart that would otherwise report it in ``rejected_pattern_count``.

    Two phases (#499). A read without a lock refuses, or returns when no file
    needs a change, taking no lock and creating no file. Otherwise the merge
    holds every file's ``<name>.lock`` (the locks the policy routes take), in
    the order given, and reads again: that read decides the write, so a
    ``/policy/track`` or ``/policy/untrack`` that lands meanwhile keeps its
    entry. It prepares every changed file before it replaces any, then
    replaces them in the order given, so a failure before the first replace
    leaves every file as it was.

    A lock file that is not a regular file raises
    :class:`_PolicyLockNotRegular`. An ``OSError`` creating or locking a lock
    file, or writing or replacing a policy file, raises
    :class:`_PolicyWriteFailed`, naming the step, the file and the files
    already replaced. Nothing else is translated: it propagates as itself once
    the temp files are removed and the locks freed."""
    paths = tuple(yaml_paths)
    if not _policy_rewrites(paths, globs):
        return
    with _policy_locks(paths, typed_failures=True):
        _write_policy_files(_policy_rewrites(paths, globs))


def write_start_policy(root: Path, managed: tuple[str, ...]) -> None:
    """The policy writer a volume and a session run before they start a
    coordinator (#535): merge the ``managed`` globs into
    ``.coherence/tracked.yaml`` and ``.coherence/strict_mode.yaml``, which the
    coordinator loads once, at start. One writer keeps the ``.coherence``
    check, the locks and the order in one place.

    In order: return at once, checking and creating nothing, when no glob is
    managed; run :func:`check_coherence_dir`, whose
    :class:`~ccs.core.exceptions.CoherenceDirRefused` propagates as itself;
    create ``.coherence`` at mode 0o700, which the lifecycle requires (an
    existing one keeps its mode: tightening it is the lifecycle's job); then
    :func:`merge_policy_globs`, ``tracked.yaml`` before ``strict_mode.yaml``.

    Raises :class:`~ccs.core.exceptions.PolicyFileRefused`, its text
    ``<root>: <what failed>``, for a policy file that cannot be loaded, a lock
    file that is not a regular file, and an ``OSError`` creating
    ``.coherence``, creating or locking a lock file, or writing a policy file.
    Nothing else is translated: a bug or an interrupt propagates as itself, so
    that degrade mode never turns it into a quiet detach."""
    if not managed:
        return
    check_coherence_dir(root)
    coherence_dir = root / ".coherence"
    try:
        coherence_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    except OSError as exc:
        raise PolicyFileRefused(
            POLICY_WRITE_FAILED_KIND, str(coherence_dir),
            f"{root}: .coherence could not be created ({_errno_name(exc)}); nothing was written.",
        ) from exc
    try:
        merge_policy_globs((coherence_dir / "tracked.yaml", coherence_dir / "strict_mode.yaml"), managed)
    except (_PolicyFileUnloadable, _PolicyLockNotRegular, _PolicyWriteFailed) as signal:
        raise PolicyFileRefused(signal.kind, signal.path, f"{root}: {signal}") from signal


def _policy_rewrites(yaml_paths: Sequence[Path], globs: tuple[str, ...]) -> list[tuple[Path, str]]:
    """The new content of each file in ``yaml_paths`` that lacks one of
    ``globs``, in order. Reads every file before it returns, so one it cannot
    load refuses the merge before any is written."""
    rewrites: list[tuple[Path, str]] = []
    for yaml_path in yaml_paths:
        existing = _loadable_policy_entries(yaml_path)
        merged = sorted(set(existing) | set(globs))
        if merged != sorted(existing):
            rewrites.append((yaml_path, _merged_policy_text(yaml_path, merged)))
    return rewrites


def _merged_policy_text(yaml_path: Path, merged: list[str]) -> str:
    """``merged`` as the start merge writes it. Raises
    :class:`_PolicyFileUnloadable` when that is past MAX_POLICY_YAML_BYTES,
    which the loader would load as no entries."""
    content = yaml.safe_dump(merged, default_flow_style=False)
    if policy_bytes_too_large(content):
        raise _PolicyFileUnloadable(
            yaml_path,
            f"{policy_file_name(yaml_path)} would be larger than {MAX_POLICY_YAML_BYTES} bytes with the "
            "managed globs merged in; nothing was written. Remove entries until it is smaller, then retry.",
        )
    return content


def _loadable_policy_entries(yaml_path: Path) -> list[str]:
    name = policy_file_name(yaml_path)
    try:
        return _read_policy_entries(_read_policy_bytes(yaml_path, name), name)
    except ValueError as exc:
        raise _PolicyFileUnloadable(yaml_path, str(exc)) from None


def _write_policy_files(rewrites: Sequence[tuple[Path, str]]) -> None:
    """Prepare a temp file for every one of ``rewrites``, then replace the
    files in order. Every temp not put in place is removed whatever fails, an
    error removing one suppressed so it never hides the failure."""
    staged: list[tuple[Path, Path]] = []
    committed: list[Path] = []
    try:
        for yaml_path, content in rewrites:
            with _write_step(yaml_path, "written"):
                staged.append((yaml_path, _prepare_policy_file(yaml_path, content)))
        for yaml_path, tmp in staged:
            with _write_step(yaml_path, "written", tuple(committed)):
                os.replace(tmp, yaml_path)
            committed.append(yaml_path)
    finally:
        for _, tmp in staged[len(committed):]:
            with suppress(OSError):
                tmp.unlink(missing_ok=True)


class _PolicyLockNotRegular(ValueError):
    """A policy file's ``<name>.lock`` sidecar is a link or not a regular file,
    so it was not locked and nothing was written (#498, #534). A ``ValueError``,
    so the routes answer it as HTTP 400. ``path`` is the sidecar's path."""

    kind = POLICY_LOCK_NOT_REGULAR_KIND

    def __init__(self, lock_path: Path, message: str) -> None:
        super().__init__(message)
        self.path = str(lock_path)


def _lock_not_regular_text(name: str) -> str:
    return f"{name}.lock could not be read (not a regular file); nothing was written."


def _is_present_but_not_regular(path: Path) -> bool:
    try:
        return not stat.S_ISREG(os.lstat(path).st_mode)
    except OSError:
        return False


def _open_policy_lock(yaml_path: Path) -> int:
    """Open ``yaml_path``'s ``<name>.lock`` sidecar, creating it at mode 0o600,
    and return the descriptor. Raises :class:`_PolicyLockNotRegular` with the
    routes' text for a link or anything else that is not a regular file there,
    and the open's own ``OSError`` otherwise."""
    lock_path = _policy_lock_path(yaml_path)
    name = policy_file_name(yaml_path)
    try:
        # No-follow (#498): O_CREAT through a dangling link creates the file it
        # names, outside .coherence.
        return open_regular(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    except LinkRefused:
        raise _PolicyLockNotRegular(lock_path, lock_link_refusal(name)) from None
    except NotRegularFile:
        # A FIFO or device put there while the coordinator runs (a start refuses
        # one): the 400 a policy file that is not regular gets.
        raise _PolicyLockNotRegular(lock_path, _lock_not_regular_text(name)) from None
    except OSError:
        # A directory or socket fails the open itself, before the regular-file
        # check (#534): EISDIR, or EOPNOTSUPP on macOS and ENXIO on Linux. Told
        # apart here rather than in the no-follow reader, so every other reader
        # still reads a socket as unreadable.
        if _is_present_but_not_regular(lock_path):
            raise _PolicyLockNotRegular(lock_path, _lock_not_regular_text(name)) from None
        raise


def _policy_lock_path(yaml_path: Path) -> Path:
    return yaml_path.with_suffix(yaml_path.suffix + ".lock")


def _release_policy_lock(fcntl_module: ModuleType, fd: int) -> None:
    with suppress(OSError):
        fcntl_module.flock(fd, fcntl_module.LOCK_UN)
    with suppress(OSError):
        os.close(fd)


def _lock_step(yaml_path: Path, verb: str, typed_failures: bool) -> AbstractContextManager[None]:
    return _write_step(_policy_lock_path(yaml_path), verb) if typed_failures else nullcontext()


@contextmanager
def _policy_locks(yaml_paths: Sequence[Path], *, typed_failures: bool = False) -> Iterator[None]:
    """Hold an exclusive lock on each policy file's ``<name>.lock`` sidecar,
    taken in the order given and released in reverse, ``LOCK_UN`` before
    ``close``, with release errors suppressed. The wait has no bound. Raises
    what :func:`_open_policy_lock` raises.

    With ``typed_failures``, an ``OSError`` opening or locking a sidecar is
    raised as :class:`_PolicyWriteFailed`, naming that step (``created`` or
    ``locked``) and the sidecar; the start's policy merge asks for that. The
    routes leave it off and get the ``OSError`` itself, which they answer as
    before.

    Two writers that each read a policy file and replace it cannot then
    interleave and lose each other's entries. ``flock``, never ``lockf`` or
    ``fcntl`` record locks: two holders in one process each open their own
    descriptor, and only ``flock`` makes those exclude each other. A sidecar is
    never removed: removing one lets two holders lock two different inodes.

    Without ``fcntl`` (Windows, where lifecycle already disables the
    coordinator) it takes no lock and creates no sidecar."""
    try:
        import fcntl as _fcntl
    except ImportError:
        yield
        return
    with ExitStack() as held:
        for yaml_path in yaml_paths:
            with _lock_step(yaml_path, "created", typed_failures):
                fd = _open_policy_lock(yaml_path)
            held.callback(_release_policy_lock, _fcntl, fd)
            with _lock_step(yaml_path, "locked", typed_failures):
                _fcntl.flock(fd, _fcntl.LOCK_EX)
        yield


def _append_policy_yaml(yaml_path: Path, new_paths: list[str]) -> tuple[list[str], list[dict]]:
    """Append valid patterns to a YAML file. Returns (added, rejected).
    Raises ValueError, which the routes answer as HTTP 400, when the file
    would exceed MAX_POLICY_YAML_BYTES, an entry could not take effect in
    it (see :func:`_append_policy_entries`), or its lock sidecar is a link
    or not a regular file (#498, #534); nothing is written then.

    The read-modify-write runs under the file's lock (:func:`_policy_locks`),
    so two concurrent /policy/track or /policy/untrack requests cannot both
    read the same file and the second write drop the first's additions.

    COR-06: callers pre-validate via ``validate_path`` (or equivalent)
    and pass only safe paths. The local re-check below is a defensive
    second pass that catches accidentally-bypassed validation BUT in
    the normal flow the ``rejected`` list it returns from this branch
    is always empty (everything passes the caller's check already).
    Kept as defense-in-depth — removing it would couple this helper to
    the caller's validation discipline, which is a tighter contract
    than the function's current "self-contained validate-and-write"
    behaviour. Tests should assert callers reject before reaching here.
    """
    yaml_path.parent.mkdir(parents=True, exist_ok=True)
    # Validate each path the same way TrackedArtifactPolicy does. This
    # validation is pure (no I/O) so it lives outside the lock window.
    # Defense-in-depth per COR-06: callers pre-validate, but this loop
    # ensures the YAML write is never reached with traversal patterns.
    added: list[str] = []
    rejected: list[dict] = []
    for p in new_paths:
        if not p:
            rejected.append({"path": p, "reason": "empty"})
            continue
        if p.startswith("/"):
            rejected.append({"path": p, "reason": "absolute path"})
            continue
        if ".." in Path(p).parts:
            rejected.append({"path": p, "reason": "contains '..'"})
            continue
        added.append(p)

    if not added:
        return added, rejected
    with _policy_locks([yaml_path]):
        return _append_policy_entries(yaml_path, added), rejected
