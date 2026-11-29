# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A registry on a shared Postgres store, for coordinators on several hosts.

:class:`PostgresArtifactRegistry` hosts the coordinator's atomic members on the
schema :func:`ccs.coordinator.postgres.provisioning.render_provisioning_sql`
renders. Every change is one call to one of that schema's ``SECURITY DEFINER``
functions, sent as its own autocommit statement. Each function takes the
anchor row of every artifact it changes before it reads that artifact, and
re-checks everything it decides on under that lock, so writers in different
processes or hosts are arbitrated by the store, not by a lock in any one
process. Reads are single tenant-scoped statements.

Incomplete. ``complete`` is ``False``: the members the coordinator's atomic
paths need, the session, checkpoint and transfer-record members, and the reads
they depend on are hosted (:data:`HOSTED_MEMBERS`), and every other member
raises ``NotImplementedError`` naming itself. Nothing in the library selects this
registry yet, and it is not a supported backend.

The read-generation fence, stated exactly: An ABSENT read-generation is
ADMITTED (version-CAS arbitrates it -- a plain OCC writer that never
established a fence claim). A PRESENT read-generation equal to the owner
generation WINS. Only a PRESENT and superseded read-generation is REJECTED. A
reclaim-zombie is never absent, so admit-on-absent removes no coverage.

Across hosts, each call is atomic, not each sequence of calls. The
coordinator's own multi-call paths (write, fetch, invalidate, release, and
the not-held refusal's generation pair) were atomic only because one process
held its registry lock across them. ``abort_guard`` still takes this
registry's in-process lock, with its deadline and abort semantics, but a
writer on another host does not wait for it. The store keeps the single
writer and refuses a stale persist; what remains is reported, not silently
lost:

- A persist can land and a later call in the same commit (the peer
  invalidation, or the committer's promotion) then fail on a timeout or a
  lost connection; the version has moved and the error describes only the
  call that raised it.
- A peer on another host can revoke or downgrade the committer's grant
  between its persist and its promotion. The store then refuses the
  promotion, and since the coordinator persists before it promotes, the
  refusal raises :class:`~ccs.core.exceptions.CommitUnconfirmed`: the write
  may have landed, so the caller re-reads.
- A commit the store refuses after the coordinator marked the committer's
  transient (the persist's write-grant refusal, or a refused promotion)
  leaves that transient for the transient sweep to clear.
- Two writers on two hosts can both pass a write's holder check; the second
  revokes the first's fresh grant, and the first writer's later persist or
  commit is refused.
- A grant refused with ``OtherHolder`` leaves the path's earlier writes
  (transients, peers moved to INVALID) for the transient sweep to clear.
- A sweep re-reads and then reclaims in separate calls, so a grant renewed in
  between can be reclaimed; the fence then refuses the victim's next commit.
- A transfer record's status write relabels whatever record the path holds
  when it runs. When another host supersedes the record between a caller's
  read and its status write (settling a handoff, or labelling it after an
  acquire), the new record takes the label meant for the old one and the
  caller is told its write landed. A status write conditioned on the record
  read is not offered yet.

Errors. The store's answer, never its message, decides what a failed call
raises. A connection lost after a call was sent raises
:class:`~ccs.core.exceptions.CasIndeterminate` for a call that changes state
and :class:`~ccs.core.exceptions.CasRetryable` for a read, and the next call
reconnects. A server that answered with an error on a live connection rolled
the statement back, so the outcome is known: a serialization failure, a
deadlock, or a lock or statement timeout raises ``CasRetryable`` (nothing
landed), as does a connection that could not be opened or was lost during
the bind check; a missing artifact raises ``KeyError``; a missing comparand or
an artifact named twice in a batch raises ``ValueError``; any other
error raises :class:`PostgresBindingError` naming only its SQLSTATE. No
raised error carries the driver's message or chains the driver's exception.

Transfers. ``transfer_grants`` decides every path with the decision the
shipped registries share, from one read of the paths, and sends the result to
one function that takes each path's anchor and writes only if the paths are
as decided; paths that moved in between are decided again, a few times at
most. The holder's move goes through the grant transition.

Sessions. The store keys a session by the SHA-256 of its token and lists it
only by the SHA-256 of that key, so no token leaves this process. The sweep's
enumeration names a session this registry captured by its token and any other
by a :class:`SessionHandle`, which ``release_session`` accepts and every read
ignores.

Binding. The constructor refuses, before connecting, an unsafe schema name
and a tenant that is empty, holds NUL, or is the store's reserved tenant. It
then refuses, at bind and on every reconnect, a session that is not at READ
COMMITTED, a schema whose ``schema_version()`` is not the one this module was
written for, a session whose ``lock_timeout`` and ``statement_timeout`` are
not the configured ones (a pooler that drops startup options), and, after the
first bind, a store whose incarnation id has changed. The timeouts are
connection options, so they bound the bind check itself; a lock or statement
timeout there raises ``CasRetryable``. Keys are ``UUID.hex``, as the SQLite
registry stores them, and states are stored by name.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import logging
import threading
import time
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING, Any, NamedTuple
from uuid import UUID, uuid4

from ccs.coordinator.backend_contract import MEMBER_CLASSIFICATION
from ccs.coordinator.postgres import provisioning as _prov
from ccs.coordinator.registry_protocol import (
    CLAIM_CAPTURE_TRIGGERS,
    EPOCH_BUMP_TRIGGERS,
    HANDOFF_TRIGGER,
    SWEEP_RECLAIM_TRIGGERS,
    BasisCasResult,
    BasisMoved,
    BasisRow,
    CaptureResult,
    CasResult,
    CheckpointMember,
    CheckpointRecord,
    MultiCasResult,
    ReclamationSlot,
    RetentionPolicy,
    TransferDecision,
    TransferPathView,
    TransferRecord,
    TransferRequest,
    acquire_by_deadline,
    basis_comparands,
    decide_transfer_grant,
    note_guard_won,
    refusal_with_generation_pair,
    require_basis_bindable,
    require_storable_transfer_status,
    transfer_record_live,
)
from ccs.core.basis import canonical_registration
from ccs.core.exceptions import (
    COMMIT_UNCONFIRMED_REASON,
    STALE_READ_GENERATION_REASON,
    UNKNOWN_ARTIFACT_REASON,
    CasIndeterminate,
    CasRetryable,
    CommitNotAllowed,
    CommitUnconfirmed,
    OtherHolder,
    StaleReadGeneration,
    WatchdogAbandoned,
)
from ccs.core.states import MESIState, TransientState
from ccs.core.types import (
    Artifact,
    CasCorruption,
    CommitAllEntry,
    MultiCommitConflict,
    MultiCommitResult,
    TransferGrantOutcome,
    VersionedReadRejection,
)

if TYPE_CHECKING:
    from threading import Event

__all__ = [
    "HOSTED_MEMBERS",
    "PostgresArtifactRegistry",
    "PostgresBindingError",
    "PostgresRegistryConfig",
    "SessionHandle",
]

logger = logging.getLogger(__name__)

_BIGINT_MIN = -(2**63)
_BIGINT_MAX = 2**63 - 1

_SERIALIZATION_FAILURE = "40001"
_DEADLOCK_DETECTED = "40P01"
_QUERY_CANCELED = "57014"
_LOCK_NOT_AVAILABLE = "55P03"
_NO_DATA_FOUND = "P0002"

# The server rolled the statement back on each of these, so nothing landed.
_RETRYABLE_SQLSTATES = frozenset({_SERIALIZATION_FAILURE, _DEADLOCK_DETECTED, _QUERY_CANCELED, _LOCK_NOT_AVAILABLE})
_MISSING_SQLSTATES = frozenset({_prov.MISSING_ARTIFACT_SQLSTATE, _NO_DATA_FOUND})

_SQL_BIND_CHECK = (
    "SELECT current_setting('transaction_isolation'), "
    "(SELECT setting::bigint FROM pg_settings WHERE name = 'lock_timeout'), "
    "(SELECT setting::bigint FROM pg_settings WHERE name = 'statement_timeout'), "
    "{sch}.schema_version(), "
    "(SELECT commit_token FROM {sch}.artifacts WHERE tenant_id = %s AND artifact_id = %s)"
)
_SQL_ARTIFACT = (
    "SELECT name, version, content_hash, size_tokens, owner_generation "
    "FROM {sch}.artifacts WHERE tenant_id = %s AND artifact_id = %s"
)
_SQL_AGENT_ROW = (
    "SELECT state, transient_state, transient_tick, read_generation, granted_at_tick, "
    "last_reclaim_trigger, last_reclaim_tick, last_observed_version "
    "FROM {sch}.agent_states WHERE tenant_id = %s AND artifact_id = %s AND agent = %s"
)
_SQL_BASIS_ROWS = (
    "SELECT artifact_id, name, version FROM {sch}.artifacts "
    "WHERE tenant_id = %s AND (artifact_id = ANY(%s) OR name = ANY(%s))"
)
_SQL_AGENT_ROWS = (
    "SELECT agent, state, transient_state FROM {sch}.agent_states WHERE tenant_id = %s AND artifact_id = %s"
)
_CHECKPOINT_COLUMNS = (
    "checkpoint_id, name, owner, created_at, created_at_tick, window_min, window_max, "
    "restore_status, restore_updated_at, pin_refcount, receiver, registered_by"
)
_SQL_CHECKPOINT = (
    f"SELECT {_CHECKPOINT_COLUMNS} FROM {{sch}}.workspace_checkpoints WHERE tenant_id = %s AND checkpoint_id = %s"
)
# Binary order, as the SQLite registry and a Python sort have it.
_SQL_CHECKPOINTS = (
    f"SELECT {_CHECKPOINT_COLUMNS} FROM {{sch}}.workspace_checkpoints WHERE tenant_id = %s "
    'ORDER BY created_at, checkpoint_id COLLATE "C"'
)
_SQL_TRANSFER_RECORD = (
    "SELECT to_jsonb(t) - 'tenant_id', a.version FROM {sch}.transfer_records t "
    "JOIN {sch}.artifacts a ON a.tenant_id = t.tenant_id AND a.artifact_id = t.artifact_id "
    "WHERE t.tenant_id = %s AND t.artifact_id = %s"
)
_SQL_CHECKPOINT_MEMBERS = (
    "SELECT member_path, artifact_id, native_token, fingerprint, captured_at, absent, dirty_during_window, "
    "arbitration_tier, restore_tier, pin_state, restore_outcome, deleted_at_restore "
    "FROM {sch}.workspace_checkpoint_members WHERE tenant_id = %s AND checkpoint_id = %s "
    'ORDER BY member_path COLLATE "C"'
)


class _ArtifactRow(NamedTuple):
    """One row of ``_SQL_ARTIFACT``, in its column order."""

    name: str
    version: int
    content_hash: str | None
    size_tokens: int | None
    owner_generation: int


class _AgentRow(NamedTuple):
    """One row of ``_SQL_AGENT_ROW``, in its column order."""

    state: str
    transient_state: str | None
    transient_tick: int | None
    read_generation: int | None
    granted_at_tick: int | None
    last_reclaim_trigger: str | None
    last_reclaim_tick: int | None
    last_observed_version: int | None


_CALL_SET_AGENT_STATE = (
    "SELECT outcome, holder, captured_generation, owner_gen "
    "FROM {sch}.set_agent_state(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
)
_CALL_SET_TRANSIENT = "SELECT {sch}.set_agent_transient(%s, %s, %s, %s, %s)"
_CALL_PERSIST = (
    "SELECT outcome, captured_generation, owner_gen "
    "FROM {sch}.set_artifact_and_content(%s, %s, %s, %s, %s, %s, %s, %s, %s)"
)
_CALL_CLEAR_TRANSIENT = "SELECT {sch}.clear_agent_transient(%s, %s, %s)"
_CALL_SESSION_CUT = "SELECT artifact_id, version FROM {sch}.session_cut(%s, %s)"
_CALL_SESSION_OWNER = "SELECT owner, created_at_tick FROM {sch}.session_owner(%s, %s)"
_CALL_SESSION_HANDLES = "SELECT reap_handle, owner, created_at_tick FROM {sch}.session_handles(%s)"
_CALL_SESSION_TOTAL = "SELECT {sch}.session_total(%s)"
_CALL_RELEASE_SESSION = "SELECT {sch}.release_session(%s, %s)"
_CALL_CAPTURE = (
    "SELECT missing, cut_ids, cut_versions FROM {sch}.capture_version_vector(%s, %s, %s, %s, %s)"
)
_CALL_COMMIT_IF_BASIS = (
    "SELECT outcome, current_version, captured_generation, owner_gen, invalidated, "
    "artifact_name, artifact_size_tokens, moved_ids, moved_versions "
    "FROM {sch}.commit_cas_if_basis(%s, %s, %s, %s, %s, %s, %s, %s, %s)"
)
_CALL_COMMIT_ALL = (
    "SELECT member, outcome, current_version, captured_generation, owner_gen, invalidated "
    "FROM {sch}.commit_all(%s, %s, %s, %s, %s, %s, %s)"
)
_CALL_COMMIT_CAS = (
    "SELECT outcome, current_version, captured_generation, owner_gen, invalidated, "
    "artifact_name, artifact_size_tokens FROM {sch}.commit_cas(%s, %s, %s, %s, %s, %s, %s)"
)
_CALL_CREATE_CHECKPOINT = "SELECT {sch}.create_checkpoint(%s, %s::jsonb, %s::jsonb)"
_CALL_CHECKPOINT_STATUS = "SELECT {sch}.set_checkpoint_restore_status(%s, %s, %s, %s)"
_CALL_MEMBER_RESTORE = "SELECT {sch}.set_checkpoint_member_restore(%s, %s, %s, %s, %s)"
_CALL_MEMBER_PIN = "SELECT {sch}.set_checkpoint_member_pin(%s, %s, %s, %s, %s)"
_CALL_REFCOUNT = "SELECT outcome, current_count FROM {sch}.adjust_checkpoint_pin_refcount(%s, %s, %s)"
_CALL_CLAIM = "SELECT holder, newly_claimed FROM {sch}.claim_checkpoint_registration(%s, %s, %s)"
_CALL_TRANSFER_PATHS = "SELECT {sch}.transfer_paths(%s, %s, %s, %s)::text"
_CALL_TRANSFER_GRANTS = (
    "SELECT outcome, views FROM {sch}.transfer_grants(%s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, %s, %s)"
)
_CALL_TRANSFER_STATUS = "SELECT {sch}.set_transfer_status(%s, %s, %s, %s, %s)"
_CALL_EVICT_TRANSFERS = "SELECT {sch}.evict_transfer_records(%s, %s)"


class PostgresBindingError(RuntimeError):
    """The store refused to bind, or refused a call for a reason that is not
    an arbitration outcome: a session not at READ COMMITTED, a schema of
    another version, a store whose incarnation changed, or a server error the
    binding has no typed outcome for. ``sqlstate`` names the server's code
    when there was one; the driver's message is never included."""

    def __init__(self, message: str, sqlstate: str | None = None) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate


@dataclass(frozen=True)
class PostgresRegistryConfig:
    """Where the registry's store is and how long a call may wait. The DSN is
    left out of the repr, since it can carry a password."""

    dsn: str = field(repr=False)
    schema: str
    tenant: str
    lock_timeout_ms: int = 1500
    statement_timeout_ms: int = 3500
    connect_timeout_s: int = 5

    def __post_init__(self) -> None:
        _prov._validate_schema(self.schema)  # noqa: SLF001 - one validator for the schema name
        _require_tenant(self.tenant)
        for name in ("lock_timeout_ms", "statement_timeout_ms", "connect_timeout_s"):
            if _require_int(name, getattr(self, name)) <= 0:
                raise ValueError(f"{name} must be positive")


class _Kind(Enum):
    """Whether a call only reads, which decides what a lost answer means."""

    READ = "read"
    MUTATE = "mutate"


@dataclass(frozen=True)
class _Call:
    """One statement: what it is about (for the error), and how to send it."""

    kind: _Kind
    about: object
    sql: str
    params: tuple[object, ...]


# A link that stops answering must fail the call, not hold the registry lock
# until the kernel gives up: keepalives probe an idle socket, and
# tcp_user_timeout bounds unacknowledged sends a little past the server's own
# statement timeout (Linux; other platforms ignore it).
_KEEPALIVE_IDLE_S = 10
_KEEPALIVE_INTERVAL_S = 5
_KEEPALIVE_COUNT = 3
_TCP_SLACK_MS = 2000


def _session_options(cfg: PostgresRegistryConfig, dsn_options: str | None) -> str:
    """The DSN's own startup options, then the timeouts, in force before the
    first statement takes any lock. A later ``-c`` wins, and a value without a
    unit is milliseconds."""
    timeouts = f"-c lock_timeout={cfg.lock_timeout_ms} -c statement_timeout={cfg.statement_timeout_ms}"
    return f"{dsn_options} {timeouts}" if dsn_options else timeouts


def _tcp_bounds(cfg: PostgresRegistryConfig) -> dict[str, int]:
    return {
        "keepalives": 1,
        "keepalives_idle": _KEEPALIVE_IDLE_S,
        "keepalives_interval": _KEEPALIVE_INTERVAL_S,
        "keepalives_count": _KEEPALIVE_COUNT,
        "tcp_user_timeout": cfg.statement_timeout_ms + _TCP_SLACK_MS,
    }


def _require_int(name: str, value: object) -> int:
    """An int in bigint range; a bool, a None or a float is refused."""
    if isinstance(value, bool) or not isinstance(value, int) or not _BIGINT_MIN <= value <= _BIGINT_MAX:
        raise ValueError(f"{name} must be an int in bigint range, not {value!r}")
    return value


def _token_bytes(token: object) -> bytes:
    """The token as the UTF-8 it is hashed from. Postgres text cannot hold a
    NUL; the token itself stays out of the message, since it is a bearer
    value."""
    if not isinstance(token, str) or "\x00" in token:
        raise ValueError("unusable session token")
    try:
        return token.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError("unusable session token") from None


class SessionHandle(str):
    """A session named by its reap handle rather than its token, as
    :meth:`PostgresArtifactRegistry.all_session_meta` lists a session that
    registry did not capture. ``release_session`` releases the session it
    names; a read under it finds nothing. Recognised by type, never by its
    text, so a string that arrives from a caller is always read as a token."""

    __slots__ = ()


def _session_key(token: str) -> str:
    """What the store keys a session by: the SHA-256 of its token, so the
    token itself never reaches the store."""
    return hashlib.sha256(_token_bytes(token)).hexdigest()


def _reap_handle(key: str) -> str:
    """What the store lists a session by: the SHA-256 of its key's bytes,
    matching the store's own generated column."""
    return hashlib.sha256(bytes.fromhex(key)).hexdigest()


def _require_tenant(tenant: object) -> str:
    if not isinstance(tenant, str) or not tenant or "\x00" in tenant or tenant == _prov.SENTINEL_TENANT_ID:
        raise ValueError(f"unusable tenant: {tenant!r}")
    return tenant


@dataclass(frozen=True)
class _CasWrite:
    """An optimistic commit's request, checked before anything is sent."""

    expected_version: int
    content_hash: str
    size_tokens: int | None

    def __post_init__(self) -> None:
        _require_int("expected_version", self.expected_version)
        if self.size_tokens is not None:
            _require_int("size_tokens", self.size_tokens)
        if not isinstance(self.content_hash, str):
            raise ValueError(f"content_hash must be a string, not {self.content_hash!r}")


_REFUSALS = frozenset(
    {_prov.OUTCOME_VERSION_MISMATCH, _prov.OUTCOME_OTHER_HOLDER, _prov.OUTCOME_STALE_READ_GENERATION}
)


def _unknown_outcome(outcome: object) -> PostgresBindingError:
    return PostgresBindingError(f"the store returned an unknown outcome {outcome!r}")


def _cas_result(artifact_id: UUID, row: tuple[Any, ...], content_hash: str) -> CasResult:
    """The shipped outcome of one arbitration row: the won artifact and the
    agents it invalidated, a refusal carrying its deciding pair, or corruption."""
    outcome, current, captured, owner, invalidated, name, size_tokens = row
    if outcome == _prov.OUTCOME_WIN:
        artifact = Artifact(
            id=UUID(hex=_key(artifact_id)),
            name=name,
            version=current,
            content_hash=content_hash,
            size_tokens=size_tokens,
        )
        return artifact, [UUID(hex=agent) for agent in invalidated]
    if outcome == _prov.OUTCOME_CORRUPTION:
        return CasCorruption(current)
    if outcome in _REFUSALS:
        return refusal_with_generation_pair(outcome, current, (captured, owner))
    raise _unknown_outcome(outcome)


_COMMIT_TRIGGER = "commit"


@dataclass(frozen=True)
class _TransitionFlags:
    """What a transition's trigger means, decided here from the shipped
    trigger sets so the store never keeps a second copy of them."""

    bumps_epoch: bool
    reclaims: bool
    captures_claim: bool
    promotes_commit: bool

    @classmethod
    def for_trigger(cls, trigger: str) -> _TransitionFlags:
        return cls(
            bumps_epoch=trigger in EPOCH_BUMP_TRIGGERS,
            reclaims=trigger in SWEEP_RECLAIM_TRIGGERS,
            captures_claim=trigger in CLAIM_CAPTURE_TRIGGERS,
            promotes_commit=trigger == _COMMIT_TRIGGER,
        )


def _transition_refusal(artifact_id: UUID, agent_id: UUID, row: tuple[Any, ...]) -> Exception | None:
    """The typed refusal of one transition row, or None for a win."""
    outcome, holder, _captured, _owner = row
    if outcome == _prov.OUTCOME_WIN:
        return None
    if outcome == _prov.OUTCOME_OTHER_HOLDER:
        return OtherHolder(artifact_id, UUID(hex=holder) if holder else None)
    if outcome == _prov.OUTCOME_NOT_HELD:
        # Only a commit's promotion is refused this way, and the coordinator
        # promotes after its persist landed: "nothing landed" would be false.
        return CommitUnconfirmed(
            f"{COMMIT_UNCONFIRMED_REASON} agent={agent_id} artifact={artifact_id} "
            "(the write grant changed before the promotion)"
        )
    return _unknown_outcome(outcome)


def _persist_refusal(artifact_id: UUID, agent_id: UUID | None, row: tuple[Any, ...]) -> Exception | None:
    """The typed refusal of one persist row, or None when it landed."""
    outcome, captured, owner = row
    if outcome == _prov.OUTCOME_WIN:
        return None
    if outcome == _prov.OUTCOME_STALE_READ_GENERATION:
        return StaleReadGeneration(
            f"{STALE_READ_GENERATION_REASON} agent={agent_id} artifact={artifact_id} "
            f"read_gen={captured} owner_gen={owner}",
            captured_generation=captured,
            owner_generation=owner,
        )
    if outcome == _prov.OUTCOME_NOT_HELD:
        return CommitNotAllowed(
            f"commit_not_allowed agent={agent_id} artifact={artifact_id} (write grant revoked)",
            captured_generation=captured,
            owner_generation=owner,
        )
    return _unknown_outcome(outcome)


def _multi_result(members: Mapping[str, UUID], rows: list[tuple[Any, ...]]) -> MultiCasResult:
    """The shipped outcome of a batch: corruption outranks every refusal, any
    refusal refuses the batch, and otherwise every member won."""
    refusals = {}
    versions, invalidated = {}, {}
    for member, outcome, current, captured, owner, peers in rows:
        artifact_id = members[member]
        if outcome == _prov.OUTCOME_CORRUPTION:
            return CasCorruption(current)
        if outcome == _prov.OUTCOME_WIN:
            versions[artifact_id] = current
            if peers:
                invalidated[artifact_id] = tuple(UUID(hex=agent) for agent in peers)
        elif outcome in _REFUSALS:
            refusals[artifact_id] = refusal_with_generation_pair(outcome, current, (captured, owner))
        else:
            raise _unknown_outcome(outcome)
    if refusals:
        return MultiCommitConflict(per_artifact=refusals)
    return MultiCommitResult(versions=versions, invalidated=invalidated)


def _key(value: UUID | str) -> str:
    """The stored key of an artifact or agent id: its 32-digit hex form,
    whatever spelling the caller passed."""
    return (value if isinstance(value, UUID) else UUID(str(value))).hex


# The same refusals, in the same words, as the shipped registries.
_OWNERLESS_CHECKPOINT = (
    "create_checkpoint requires an owner: a checkpoint manifest "
    "without owner metadata is unrepresentable (fail-closed; the "
    "owner is provenance — who took it — and the restore "
    "registration's authorization reads the optional receiver "
    "instead)"
)
_PREREGISTERED_CHECKPOINT = (
    "create_checkpoint: a new manifest cannot arrive already "
    "registered — the registration claim is made only through "
    "claim_checkpoint_registration"
)


def _require_new_checkpoint(checkpoint: CheckpointRecord) -> None:
    if checkpoint.owner is None:
        raise ValueError(_OWNERLESS_CHECKPOINT)
    if checkpoint.registered_by is not None:
        raise ValueError(_PREREGISTERED_CHECKPOINT)


def _hex(value: UUID | None) -> str | None:
    return None if value is None else _key(value)


def _uuid(value: str | None) -> UUID | None:
    return None if value is None else UUID(hex=value)


def _checkpoint_json(checkpoint: CheckpointRecord) -> str:
    """The header as the store's row type reads it; ``registered_by`` is set
    only by a claim."""
    header = {
        name: getattr(checkpoint, name)
        for name in ("checkpoint_id", "name", "created_at", "created_at_tick", "window_min", "window_max")
    }
    header.update(
        owner=_hex(checkpoint.owner),
        receiver=_hex(checkpoint.receiver),
        restore_status=checkpoint.restore_status,
        restore_updated_at=checkpoint.restore_updated_at,
        pin_refcount=_require_int("pin_refcount", checkpoint.pin_refcount),
    )
    return json.dumps(header)


def _members_json(members: Iterable[CheckpointMember]) -> str:
    rows = [{**dataclasses.asdict(member), "artifact_id": _hex(member.artifact_id)} for member in members]
    return json.dumps(rows)


def _checkpoint_record(row: tuple[Any, ...]) -> CheckpointRecord:
    (checkpoint_id, name, owner, created_at, tick, window_min, window_max, *rest) = row
    restore_status, restore_updated_at, pin_refcount, receiver, registered_by = rest
    return CheckpointRecord(
        checkpoint_id=checkpoint_id,
        name=name,
        owner=UUID(hex=owner),
        created_at=created_at,
        created_at_tick=tick,
        window_min=window_min,
        window_max=window_max,
        restore_status=restore_status,
        restore_updated_at=restore_updated_at,
        pin_refcount=pin_refcount,
        receiver=_uuid(receiver),
        registered_by=_uuid(registered_by),
    )


def _checkpoint_member(row: tuple[Any, ...]) -> CheckpointMember:
    path, artifact_id, *rest = row
    return CheckpointMember(path, _uuid(artifact_id), *rest)


def _checkpoint_missing(checkpoint_id: str) -> KeyError:
    return KeyError(f"checkpoint {checkpoint_id!r} not in registry")


def _member_missing(checkpoint_id: str, member_path: str) -> KeyError:
    return KeyError(f"member {member_path!r} of checkpoint {checkpoint_id!r} not in registry")


# How many decisions a transfer makes before it gives up on paths that keep
# moving between its read and its apply.
_TRANSFER_DECISIONS = 3
# What the handoff trigger means for the holder's INVALID move, from the
# shipped trigger sets, as for every other transition.
_HANDOFF_FLAGS = _TransitionFlags.for_trigger(HANDOFF_TRIGGER)


@dataclass(frozen=True)
class _Transfer:
    """One transfer request, its clock, and its paths in request order."""

    request: TransferRequest
    now: float
    artifact_ids: tuple[UUID, ...]
    holders: tuple[UUID, ...]

    @classmethod
    def of(cls, request: TransferRequest, now: float) -> _Transfer:
        artifact_ids = tuple(UUID(hex=_key(artifact_id)) for artifact_id in request.holders)
        holders = tuple(UUID(hex=_key(holder)) for holder in request.holders.values())
        return cls(request, now, artifact_ids, holders)

    def params(self) -> tuple[list[str], list[str], str]:
        """The paths and successor as the store's functions take them."""
        ids = [artifact_id.hex for artifact_id in self.artifact_ids]
        return ids, [holder.hex for holder in self.holders], _key(self.request.successor)


def _transfer_record(row: Mapping[str, Any]) -> TransferRecord:
    """A stored record as the shipped registries return it; a cause this
    build does not know is read back as stored."""
    return TransferRecord(
        artifact_id=UUID(hex=row["artifact_id"]),
        giver=UUID(hex=row["giver"]),
        holder=UUID(hex=row["holder"]),
        successor=UUID(hex=row["successor"]),
        version_at_transfer=row["version_at_transfer"],
        hold_shape=MESIState[row["hold_shape"]],
        cause=row["cause"],
        superseded_successor=_uuid(row["superseded_successor"]),
        status=row["status"],
        counterparty=_uuid(row["counterparty"]),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _transfer_view(artifact_id: UUID, holder: UUID, path: Mapping[str, Any]) -> TransferPathView:
    version = path["version"]
    record = _transfer_record(path["record"]) if path["record"] else None
    state = path["holder_state"]
    return TransferPathView(
        artifact_id=artifact_id,
        holder=holder,
        current_version=version,
        record=record,
        live=record is not None and version is not None and transfer_record_live(record, version),
        holder_state=MESIState[state] if state else None,
        other_write_holder=path["other_write_holder"],
    )


def _transfer_decisions(transfer: _Transfer, seen: str) -> list[TransferDecision]:
    """Every path decided with the shared decision, from one read of them."""
    document = json.loads(seen)
    known = transfer.request.successor_known or document["known"]
    views = map(_transfer_view, transfer.artifact_ids, transfer.holders, document["paths"])
    return [
        decide_transfer_grant(transfer.request, view, successor_known=known, now_unix=transfer.now)
        for view in views
    ]


def _record_json(record: TransferRecord) -> dict[str, Any]:
    return {
        **dataclasses.asdict(record),
        "artifact_id": _hex(record.artifact_id),
        "giver": _hex(record.giver),
        "holder": _hex(record.holder),
        "successor": _hex(record.successor),
        "superseded_successor": _hex(record.superseded_successor),
        "counterparty": _hex(record.counterparty),
        "hold_shape": MESIState(record.hold_shape).name,
    }


def _transfer_writes(transfer: _Transfer, decisions: list[TransferDecision]) -> tuple[str, list[str]]:
    """The records the decisions write, and the paths whose holder moves."""
    writes = [_record_json(decision.write) for decision in decisions if decision.write is not None]
    moves = [a.hex for a, decision in zip(transfer.artifact_ids, decisions) if decision.move_holder]
    return json.dumps(writes), moves


def _classify(exc: BaseException, call: _Call, lost: bool) -> Exception:
    """The typed outcome of a driver error, decided by whether the connection
    survived it, its SQLSTATE and the call's kind, never by its message.

    A server that answered with an error on a live connection rolled the
    statement back, so that outcome is known. Only a connection lost after
    the call was sent leaves a change's outcome unknown."""
    state = getattr(exc, "sqlstate", None)
    if lost:
        cause = state or "connection_lost"
        return CasRetryable(call.about, cause) if call.kind is _Kind.READ else CasIndeterminate(call.about, cause)
    if state in _RETRYABLE_SQLSTATES:
        return CasRetryable(call.about, state)
    if state in _MISSING_SQLSTATES:
        return KeyError(f"artifact {call.about} not in registry")
    if state == _prov.NULL_COMPARAND_SQLSTATE:
        return ValueError(f"missing comparand for artifact {call.about}")
    if state == _prov.DUPLICATE_MEMBER_SQLSTATE:
        return ValueError(f"an artifact is named twice among {call.about}")
    if state == _prov.DUPLICATE_CHECKPOINT_SQLSTATE:
        return ValueError(
            f"create_checkpoint: duplicate checkpoint_id {call.about!r} or duplicate member path in the manifest"
        )
    return PostgresBindingError(f"the store refused the call (sqlstate {state})", state)


class PostgresArtifactRegistry:
    """The coordinator's registry on a shared Postgres store. See the module
    docstring for what it hosts, what it refuses at bind, and what a failed
    call raises."""

    complete = False
    # A class default, so the property below answers before __init__ ran:
    # Python 3.11's isinstance against the protocol calls every property.
    _incarnation: str | None = None

    def __init__(self, config: PostgresRegistryConfig) -> None:
        try:
            import psycopg  # noqa: PLC0415 - deferred so the module imports without the extra
        except ImportError as exc:
            raise ImportError(
                "the Postgres registry needs the coherent-row extra: pip install 'agent-coherence[coherent-row]'"
            ) from exc
        self._pg: Any = psycopg
        self._config = config
        self._lock = threading.RLock()
        self._incarnation = None
        self._conn: Any = None
        # Reap handle to token, for the sessions this registry captured, so
        # its enumeration names them by token as the shipped registries do.
        self._captured: dict[str, str] = {}
        with self._lock:
            self._conn = self._connect()

    # -- connection -------------------------------------------------------------

    def _sql(self, template: str) -> str:
        return template.format(sch=self._config.schema)

    def _connect(self) -> Any:
        """A new autocommit connection that passed the bind checks."""
        cfg = self._config
        try:
            conn = self._pg.connect(
                cfg.dsn,
                autocommit=True,
                connect_timeout=cfg.connect_timeout_s,
                options=_session_options(cfg, self._pg.conninfo.conninfo_to_dict(cfg.dsn).get("options")),
                **_tcp_bounds(cfg),
            )
        except self._pg.Error:
            raise CasRetryable(None, "connect") from None
        try:
            self._check_session(conn)
        except BaseException:
            conn.close()
            raise
        return conn

    def _check_session(self, conn: Any) -> None:
        """Refuse a session or schema this registry was not written for, in
        one statement bounded by the connection's own timeouts."""
        params = (_prov.SENTINEL_TENANT_ID, _prov.STORE_INCARNATION_ARTIFACT_ID)
        try:
            with conn.cursor() as cur:
                cur.execute(self._sql(_SQL_BIND_CHECK), params)
                isolation, lock_ms, statement_ms, version, token = cur.fetchone()
        except self._pg.Error as exc:
            lost = conn.closed or isinstance(exc, self._pg.InterfaceError)
            if lost or exc.sqlstate in _RETRYABLE_SQLSTATES:
                raise CasRetryable(None, "bind") from None
            raise PostgresBindingError(
                f"the store failed the bind check (sqlstate {exc.sqlstate})", exc.sqlstate
            ) from None
        self._require_timeouts(lock_ms, statement_ms)
        self._accept_session(isolation, version, token)

    def _require_timeouts(self, lock_ms: int, statement_ms: int) -> None:
        cfg = self._config
        if (lock_ms, statement_ms) != (cfg.lock_timeout_ms, cfg.statement_timeout_ms):
            raise PostgresBindingError(
                f"the session's timeouts are lock {lock_ms} ms and statement {statement_ms} ms, "
                f"not the configured {cfg.lock_timeout_ms} ms and {cfg.statement_timeout_ms} ms"
            )

    def _accept_session(self, isolation: str, version: int, token: str | None) -> None:
        if isolation != "read committed":
            raise PostgresBindingError(f"the session runs at {isolation}, not READ COMMITTED")
        if version != _prov.SCHEMA_VERSION:
            raise PostgresBindingError(f"schema version {version}, this registry needs {_prov.SCHEMA_VERSION}")
        if token is None:
            raise PostgresBindingError("the store has no incarnation id")
        incarnation = UUID(token).hex
        if self._incarnation is not None and incarnation != self._incarnation:
            raise PostgresBindingError("the store's incarnation changed since this registry bound to it")
        self._incarnation = incarnation

    def _live_connection(self) -> Any:
        if self._conn is None or self._conn.closed:
            self._conn = self._connect()
        return self._conn

    def _drop_connection(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None:
            try:
                conn.close()
            except self._pg.Error:
                logger.debug("closing a lost Postgres connection failed", exc_info=True)

    def _run(self, call: _Call) -> list[tuple[Any, ...]]:
        """Send one statement on this registry's connection and return its
        rows, raising the typed outcome of any failure."""
        with self._lock:
            conn = self._live_connection()
            try:
                with conn.cursor() as cur:
                    cur.execute(call.sql, call.params)
                    return cur.fetchall() if cur.description else []
            except self._pg.Error as exc:
                # The driver marks a connection it lost as closed, and the
                # next call reconnects through _live_connection.
                lost = conn.closed or isinstance(exc, self._pg.InterfaceError)
                raise _classify(exc, call, lost) from None

    def _read(self, template: str, *params: object) -> list[tuple[Any, ...]]:
        about = params[0] if params else None
        return self._run(_Call(_Kind.READ, about, self._sql(template), (self._config.tenant, *params)))

    def _read_session(self, template: str, session_token: str) -> list[tuple[Any, ...]]:
        # Not labelled with the token: an error names no bearer value.
        key = _session_key(session_token)
        return self._run(_Call(_Kind.READ, None, self._sql(template), (self._config.tenant, key)))

    def _mutate(self, template: str, about: object, params: tuple[object, ...]) -> list[tuple[Any, ...]]:
        """One call to a definer function, the tenant passed first."""
        return self._run(_Call(_Kind.MUTATE, about, self._sql(template), (self._config.tenant, *params)))

    def close(self) -> None:
        """Close the connection. A later call reconnects."""
        with self._lock:
            self._drop_connection()

    # -- guard ------------------------------------------------------------------

    @contextmanager
    def abort_guard(self, abort: Event | None = None, *, deadline: float | None = None) -> Iterator[None]:
        """Hold this registry's lock across the caller's sequence, as the
        shipped registries do: bounded by ``deadline``, and refusing with
        ``WatchdogAbandoned`` when ``abort`` is set once the lock is won. The
        lock serializes this process's calls only; see the module docstring."""
        acquire_by_deadline(self._lock, deadline)
        try:
            if abort is not None and abort.is_set():
                raise WatchdogAbandoned(
                    "handler watchdog timed out while this mutation was blocked "
                    "on the registry lock; aborting before it lands."
                )
            note_guard_won(abort)
            yield
        finally:
            self._lock.release()

    # -- commits ----------------------------------------------------------------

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
        """One optimistic commit, arbitrated by the store in one call: the
        version, another agent's write grant and the committer's fence claim,
        in that order after corruption. A win invalidates every other copy and
        leaves the committer SHARED; a refusal carries the pair that decided
        it. ``content``, ``tick`` and ``trigger`` are accepted and unused: the
        store keeps hashes, not bodies, and keeps no state log."""
        write = _CasWrite(expected_version, content_hash, size_tokens)
        params = (_key(artifact_id), _key(agent_id), write.expected_version, content_hash, uuid4().hex, size_tokens)
        (row,) = self._mutate(_CALL_COMMIT_CAS, artifact_id, params)
        return _cas_result(artifact_id, row, content_hash)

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
        """``commit_cas`` on the target only while every basis id, and the
        target at ``expected_version``, is unchanged, compared in the same
        call under the anchors of all of them. Any moved or vanished id
        returns ``BasisMoved`` naming every one, and nothing is written."""
        write = _CasWrite(expected_version, content_hash, size_tokens)
        comparands = basis_comparands(basis, artifact_id, write.expected_version)
        keyed = {_key(member): _require_int("basis version", version) for member, version in comparands.items()}
        params = (
            _key(artifact_id),
            _key(agent_id),
            write.expected_version,
            content_hash,
            uuid4().hex,
            size_tokens,
            list(keyed),
            list(keyed.values()),
        )
        (row,) = self._mutate(_CALL_COMMIT_IF_BASIS, artifact_id, params)
        if row[0] == _prov.OUTCOME_BASIS_MOVED:
            return BasisMoved(moved={UUID(hex=member): version for member, version in zip(row[7], row[8])})
        return _cas_result(artifact_id, row[:7], content_hash)

    def basis_rows(self, registrations: Iterable[str | UUID], names: Iterable[str]) -> list[BasisRow]:
        """Every row whose registration (its id, dashed) or exact name is
        asked, each once, in one tenant-scoped read."""
        row_ids = sorted({UUID(canonical_registration(value)).hex for value in registrations})
        wanted = sorted(set(names))
        require_basis_bindable(len(row_ids) + len(wanted))
        if not row_ids and not wanted:
            return []
        rows = self._read(_SQL_BASIS_ROWS, row_ids, wanted)
        return [
            BasisRow(artifact_id=UUID(hex=row_id), name=name, version=version, registration=str(UUID(hex=row_id)))
            for row_id, name, version in rows
        ]

    def capture_version_vector(
        self,
        read_set: Iterable[UUID],
        session_token: str,
        *,
        owner: UUID | None = None,
        created_at_tick: int | None = None,
    ) -> CaptureResult:
        """Pin a consistent cut of ``read_set`` under ``session_token`` and,
        given an ``owner``, bind the session to it, in one call: the cut is one
        read, so it never mixes a batch's members from before and after it. A
        missing artifact returns ``VersionedReadRejection`` naming the lowest
        missing id, and nothing is written."""
        session_key = _session_key(session_token)
        keys = sorted({_key(artifact_id) for artifact_id in read_set})
        tick = None if created_at_tick is None else _require_int("created_at_tick", created_at_tick)
        params = (session_key, keys, _hex(owner), tick)
        with self._lock:
            ((missing, ids, versions),) = self._mutate(_CALL_CAPTURE, [UUID(hex=key) for key in keys], params)
            # Only a session with an owner row is ever listed, so only its
            # token is worth keeping.
            if missing is None and owner is not None:
                self._captured[_reap_handle(session_key)] = session_token
        if missing is not None:
            return self._unknown_artifact_rejection(missing)
        return {UUID(hex=member): version for member, version in zip(ids or (), versions or ())}

    def _unknown_artifact_rejection(self, missing: str) -> VersionedReadRejection:
        return VersionedReadRejection(
            reason=UNKNOWN_ARTIFACT_REASON,
            artifact_id=UUID(hex=missing),
            requested_version=0,
            current_version=None,
            coordinator_epoch=self.coordinator_epoch,
        )

    def get_session_cut(self, session_token: str) -> dict[UUID, int] | None:
        """The session's pinned versions, or None when it has no pins."""
        rows = self._read_session(_CALL_SESSION_CUT, session_token)
        return {UUID(hex=member): version for member, version in rows} or None

    def get_session_meta(self, session_token: str) -> tuple[UUID, int] | None:
        """The session's owner and creation tick, or None when it has none."""
        rows = self._read_session(_CALL_SESSION_OWNER, session_token)
        return (UUID(hex=rows[0][0]), rows[0][1]) if rows else None

    def release_session(self, session_token: str) -> None:
        """Drop the session's pins and owner row in one call; an unknown
        token or handle changes nothing. Takes a token, or a
        :class:`SessionHandle` from :meth:`all_session_meta`."""
        if isinstance(session_token, SessionHandle):
            handle = str(session_token)
        else:
            handle = _reap_handle(_session_key(session_token))
        with self._lock:
            self._mutate(_CALL_RELEASE_SESSION, None, (handle,))
            self._captured.pop(handle, None)

    def all_session_meta(self) -> dict[str, tuple[UUID, int]]:
        """Every session with an owner in this tenant, as ``{name: (owner,
        created_at_tick)}``. A session this registry captured is named by its
        token; any other by a :class:`SessionHandle`, since the store keeps no
        token to return."""
        with self._lock:
            rows = self._read(_CALL_SESSION_HANDLES)
            # Forget the tokens of sessions released elsewhere, so the map
            # stays bounded by the sessions the store still holds.
            listed = {handle for handle, _, _ in rows}
            self._captured = {handle: token for handle, token in self._captured.items() if handle in listed}
            return {self._session_name(handle): (UUID(hex=owner), tick) for handle, owner, tick in rows}

    def _session_name(self, handle: str) -> str:
        return self._captured.get(handle) or SessionHandle(handle)

    def session_count(self) -> int:
        """How many sessions in this tenant have an owner row."""
        ((count,),) = self._read(_CALL_SESSION_TOTAL)
        return count

    def commit_all(
        self,
        agent_id: UUID,
        writes: Mapping[UUID, CommitAllEntry],
        *,
        tick: int = 0,
        trigger: str = "commit_all",
    ) -> MultiCasResult:
        """Commit every member or none, in one call: the store takes the
        members' anchors in one shared order, decides each member as
        ``commit_cas`` does, and applies all of them only when none was
        refused. ``tick`` and ``trigger`` are accepted and unused."""
        if not writes:
            raise ValueError("commit_all needs at least one write")
        members = {_key(artifact_id): UUID(hex=_key(artifact_id)) for artifact_id in writes}
        checked = [
            _CasWrite(entry.expected_version, entry.content_hash, entry.size_tokens) for entry in writes.values()
        ]
        params = (
            _key(agent_id),
            list(members),
            [write.expected_version for write in checked],
            [write.content_hash for write in checked],
            [write.size_tokens for write in checked],
            [uuid4().hex for _ in checked],
        )
        rows = self._mutate(_CALL_COMMIT_ALL, sorted(members.values()), params)
        return _multi_result(members, rows)

    def set_artifact_and_content(
        self,
        artifact_id: UUID,
        artifact: Artifact,
        content: str,
        *,
        last_writer: UUID | None = None,
        fence_agent_id: UUID | None = None,
    ) -> None:
        """Persist the artifact as given, in one call. With ``fence_agent_id``
        the store first applies the read-generation fence, raising
        ``StaleReadGeneration`` with the pair it compared, then refuses an
        agent whose write grant another writer revoked with
        ``CommitNotAllowed``; neither writes anything. ``content`` is accepted
        and unused: the store keeps the hash, not the body. A missing artifact
        raises ``KeyError``."""
        size = None if artifact.size_tokens is None else _require_int("size_tokens", artifact.size_tokens)
        params = (
            _key(artifact_id),
            None if fence_agent_id is None else _key(fence_agent_id),
            artifact.name,
            _require_int("version", artifact.version),
            artifact.content_hash,
            size,
            None if last_writer is None else _key(last_writer),
            uuid4().hex,
        )
        (row,) = self._mutate(_CALL_PERSIST, artifact_id, params)
        refusal = _persist_refusal(artifact_id, fence_agent_id, row)
        if refusal is not None:
            raise refusal

    # -- transitions --------------------------------------------------------------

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
        """Move the agent to ``state`` in one call, with every rule the
        trigger carries applied by the store under the anchor. Raises
        ``OtherHolder`` when another agent holds the artifact for writing, and
        ``CommitUnconfirmed`` when a commit would promote an agent that no
        longer holds the artifact for writing, since the commit's persist ran
        first; neither changes anything.
        ``content_hash`` is accepted and unused: this registry keeps no state
        log."""
        flags = _TransitionFlags.for_trigger(trigger)
        params = (
            _key(artifact_id),
            _key(agent_id),
            MESIState(state).name,
            trigger,
            _require_int("tick", tick),
            flags.bumps_epoch,
            flags.reclaims,
            flags.captures_claim,
            flags.promotes_commit,
            bool(observed),
        )
        (row,) = self._mutate(_CALL_SET_AGENT_STATE, artifact_id, params)
        refusal = _transition_refusal(artifact_id, agent_id, row)
        if refusal is not None:
            raise refusal

    def set_agent_transient(
        self, artifact_id: UUID, agent_id: UUID, transient_state: TransientState, *, entered_tick: int
    ) -> None:
        """Mark the agent's in-flight transition; creates an INVALID row when
        the agent has none. KeyError when the artifact does not exist."""
        name = TransientState(transient_state).name
        params = (_key(artifact_id), _key(agent_id), name, _require_int("entered_tick", entered_tick))
        self._mutate(_CALL_SET_TRANSIENT, artifact_id, params)

    def clear_agent_transient(self, artifact_id: UUID, agent_id: UUID) -> None:
        """Clear the agent's transient; a missing artifact or row changes nothing."""
        self._mutate(_CALL_CLEAR_TRANSIENT, artifact_id, (_key(artifact_id), _key(agent_id)))

    # -- checkpoints --------------------------------------------------------------

    def create_checkpoint(self, checkpoint: CheckpointRecord, members: Sequence[CheckpointMember]) -> None:
        """Write the manifest's header and every member in one call, or none
        of them. An ownerless or already-registered header is refused before
        sending; a duplicate id or member path raises ``ValueError``."""
        _require_new_checkpoint(checkpoint)
        params = (_checkpoint_json(checkpoint), _members_json(members))
        self._mutate(_CALL_CREATE_CHECKPOINT, checkpoint.checkpoint_id, params)

    def get_checkpoint(self, checkpoint_id: str) -> CheckpointRecord | None:
        rows = self._read(_SQL_CHECKPOINT, checkpoint_id)
        return _checkpoint_record(rows[0]) if rows else None

    def list_checkpoints(self) -> list[CheckpointRecord]:
        """Every header in this tenant, by creation time, then id."""
        return [_checkpoint_record(row) for row in self._read(_SQL_CHECKPOINTS)]

    def get_checkpoint_members(self, checkpoint_id: str) -> list[CheckpointMember]:
        """The manifest's members by path; empty for an unknown checkpoint."""
        return [_checkpoint_member(row) for row in self._read(_SQL_CHECKPOINT_MEMBERS, checkpoint_id)]

    def set_checkpoint_restore_status(self, checkpoint_id: str, status: str, *, updated_at: float) -> None:
        """Set the restore status and its stamp; ``KeyError`` when unknown."""
        ((found,),) = self._mutate(_CALL_CHECKPOINT_STATUS, checkpoint_id, (checkpoint_id, status, updated_at))
        if not found:
            raise _checkpoint_missing(checkpoint_id)

    def set_checkpoint_member_restore(
        self,
        checkpoint_id: str,
        member_path: str,
        *,
        restore_outcome: str | None,
        deleted_at_restore: float | None = None,
    ) -> None:
        """Write both of a member's restore fields; ``KeyError`` when the
        checkpoint or member is unknown."""
        params = (checkpoint_id, member_path, restore_outcome, deleted_at_restore)
        ((found,),) = self._mutate(_CALL_MEMBER_RESTORE, checkpoint_id, params)
        if not found:
            raise _member_missing(checkpoint_id, member_path)

    def set_checkpoint_member_pin(
        self,
        checkpoint_id: str,
        member_path: str,
        *,
        pin_state: str,
        restore_tier: str | None = None,
    ) -> None:
        """Set a member's pin state, and its restore tier when given;
        ``KeyError`` when the checkpoint or member is unknown."""
        params = (checkpoint_id, member_path, pin_state, restore_tier)
        ((found,),) = self._mutate(_CALL_MEMBER_PIN, checkpoint_id, params)
        if not found:
            raise _member_missing(checkpoint_id, member_path)

    def adjust_checkpoint_pin_refcount(self, checkpoint_id: str, delta: int) -> int:
        """Add ``delta`` under the header's row lock and return the new count.
        ``KeyError`` when unknown; ``ValueError`` when it would go negative,
        which changes nothing."""
        params = (checkpoint_id, _require_int("delta", delta))
        ((outcome, count),) = self._mutate(_CALL_REFCOUNT, checkpoint_id, params)
        if outcome == _prov.OUTCOME_MISSING:
            raise _checkpoint_missing(checkpoint_id)
        if outcome == _prov.OUTCOME_NEGATIVE:
            raise ValueError(
                f"pin refcount for checkpoint {checkpoint_id!r} would go negative ({count} + {delta}); "
                "a release without a matching pin is a bookkeeping bug (fail-closed)"
            )
        return count

    def claim_checkpoint_registration(self, checkpoint_id: str, controller: UUID) -> tuple[UUID, bool]:
        """First claim wins, decided by the store: ``(holder, newly_claimed)``.
        ``KeyError`` for an unknown checkpoint."""
        ((holder, newly_claimed),) = self._mutate(_CALL_CLAIM, checkpoint_id, (checkpoint_id, _key(controller)))
        if holder is None:
            raise _checkpoint_missing(checkpoint_id)
        return UUID(hex=holder), newly_claimed

    # -- transfer records -----------------------------------------------------------

    def transfer_grants(
        self,
        request: TransferRequest,
        *,
        tick: int = 0,
        now_unix: float | None = None,
    ) -> list[TransferGrantOutcome]:
        """Decide every path with the shared transfer decision, then apply the
        admitted ones in one call that takes each path's anchor first and
        writes only while the paths are as decided. Paths that moved in
        between are decided again, up to a bound, then ``CasRetryable``. The
        moved holder goes INVALID through the grant transition; no state log
        is kept."""
        with self._lock:
            transfer = _Transfer.of(request, time.time() if now_unix is None else now_unix)
            tick = _require_int("tick", tick)
            seen = self._transfer_read(transfer)
            for _ in range(_TRANSFER_DECISIONS):
                decisions = _transfer_decisions(transfer, seen)
                moved = self._transfer_apply(transfer, (seen, decisions), tick)
                if moved is None:
                    return [decision.outcome for decision in decisions]
                seen = moved
            raise CasRetryable(list(transfer.artifact_ids), "transfer_moved")

    def _transfer_read(self, transfer: _Transfer) -> str:
        ((views,),) = self._read(_CALL_TRANSFER_PATHS, *transfer.params())
        return views

    def _transfer_apply(
        self, transfer: _Transfer, decided: tuple[str, list[TransferDecision]], tick: int
    ) -> str | None:
        """Apply the decisions; None when they landed, else the fresh read."""
        seen, decisions = decided
        writes, moves = _transfer_writes(transfer, decisions)
        params = (*transfer.params(), seen, writes, moves, tick, _HANDOFF_FLAGS.bumps_epoch)
        ((outcome, fresh),) = self._mutate(_CALL_TRANSFER_GRANTS, list(transfer.artifact_ids), params)
        if outcome == _prov.OUTCOME_WIN:
            return None
        if outcome == _prov.OUTCOME_MOVED:
            return fresh
        raise _unknown_outcome(outcome)

    def get_transfer_record(self, artifact_id: UUID) -> tuple[TransferRecord, bool] | None:
        """The path's record and whether it is live, from one read that joins
        the artifact's version."""
        rows = self._read(_SQL_TRANSFER_RECORD, _key(artifact_id))
        if not rows:
            return None
        record = _transfer_record(rows[0][0])
        return record, transfer_record_live(record, rows[0][1])

    def set_transfer_status(
        self,
        artifact_id: UUID,
        status: str,
        *,
        counterparty: UUID | None = None,
        now_unix: float | None = None,
    ) -> None:
        """Relabel the path's record after its anchor. ``ValueError`` for a
        status no record may carry, ``KeyError`` when there is no record."""
        require_storable_transfer_status(status)
        now = time.time() if now_unix is None else now_unix
        params = (_key(artifact_id), status, _hex(counterparty), now)
        ((found,),) = self._mutate(_CALL_TRANSFER_STATUS, artifact_id, params)
        if not found:
            raise KeyError(f"no transfer record for artifact {artifact_id}")

    def evict_transfer_records(self, *, max_age_sec: float, now_unix: float | None = None) -> int:
        """Delete every record that is not live and is older than
        ``max_age_sec``, aged from the later of its own update and its
        artifact's; returns how many."""
        now = time.time() if now_unix is None else now_unix
        ((count,),) = self._mutate(_CALL_EVICT_TRANSFERS, None, (now - max_age_sec,))
        return count

    # -- reads ------------------------------------------------------------------

    @property
    def coordinator_epoch(self) -> str:
        """The store's incarnation id, read at bind: the same for every
        registry bound to the same store, different after a re-provision."""
        return self._incarnation or ""

    def retention_meta(self) -> tuple[bool, RetentionPolicy | None]:
        """Hash-only: the store keeps no artifact bodies, so no retention."""
        return (False, None)

    def _artifact_row(self, artifact_id: UUID) -> _ArtifactRow | None:
        rows = self._read(_SQL_ARTIFACT, _key(artifact_id))
        return _ArtifactRow(*rows[0]) if rows else None

    def _agent_row(self, artifact_id: UUID, agent_id: UUID) -> _AgentRow | None:
        rows = self._read(_SQL_AGENT_ROW, _key(artifact_id), _key(agent_id))
        return _AgentRow(*rows[0]) if rows else None

    def get_artifact(self, artifact_id: UUID) -> Artifact | None:
        """The artifact's metadata, or None when this tenant has no such artifact."""
        found = self.get_artifact_and_generation(artifact_id)
        return found[0] if found else None

    def get_artifact_and_generation(self, artifact_id: UUID) -> tuple[Artifact, int] | None:
        """The artifact and its owner generation from one row read, or None."""
        row = self._artifact_row(artifact_id)
        if row is None:
            return None
        artifact = Artifact(
            id=UUID(hex=_key(artifact_id)),
            name=row.name,
            version=row.version,
            content_hash=row.content_hash or None,
            size_tokens=row.size_tokens,
        )
        return artifact, row.owner_generation

    def get_owner_generation(self, artifact_id: UUID) -> int:
        """The artifact's owner generation; KeyError when it does not exist."""
        row = self._artifact_row(artifact_id)
        if row is None:
            raise KeyError(f"artifact {artifact_id} not in registry")
        return row.owner_generation

    def get_state_map(self, artifact_id: UUID) -> dict[UUID, MESIState]:
        """Every agent's stable state on the artifact, INVALID rows included."""
        rows = self._read(_SQL_AGENT_ROWS, _key(artifact_id))
        return {UUID(hex=agent): MESIState[state] for agent, state, _ in rows}

    def get_transient_map(self, artifact_id: UUID) -> dict[UUID, TransientState]:
        """Every agent's transient state on the artifact, where one is set."""
        rows = self._read(_SQL_AGENT_ROWS, _key(artifact_id))
        return {UUID(hex=agent): TransientState[transient] for agent, _, transient in rows if transient}

    def get_agent_state(self, artifact_id: UUID, agent_id: UUID) -> MESIState | None:
        row = self._agent_row(artifact_id, agent_id)
        return MESIState[row.state] if row else None

    def get_agent_transient(self, artifact_id: UUID, agent_id: UUID) -> TransientState | None:
        row = self._agent_row(artifact_id, agent_id)
        return TransientState[row.transient_state] if row and row.transient_state else None

    def get_transient_tick(self, artifact_id: UUID, agent_id: UUID) -> int | None:
        row = self._agent_row(artifact_id, agent_id)
        return row.transient_tick if row else None

    def get_read_generation(self, artifact_id: UUID, agent_id: UUID) -> int | None:
        """The generation the agent captured at its last claim, or None when it
        never established one."""
        row = self._agent_row(artifact_id, agent_id)
        return row.read_generation if row else None

    def granted_at_tick(self, agent_id: UUID, artifact_id: UUID) -> int | None:
        row = self._agent_row(artifact_id, agent_id)
        return row.granted_at_tick if row else None

    def get_last_reclamation(self, agent_id: UUID, artifact_id: UUID) -> ReclamationSlot | None:
        row = self._agent_row(artifact_id, agent_id)
        if row is None or row.last_reclaim_trigger is None:
            return None
        return (row.last_reclaim_trigger, row.last_reclaim_tick)

    def last_observed_version_for(self, artifact_id: UUID, agent_id: UUID) -> int | None:
        row = self._agent_row(artifact_id, agent_id)
        return row.last_observed_version if row else None


#: The ``RegistryBase`` members this registry hosts. Every other base member
#: raises ``NotImplementedError`` naming itself.
HOSTED_MEMBERS = frozenset(
    {
        "abort_guard",
        "adjust_checkpoint_pin_refcount",
        "all_session_meta",
        "basis_rows",
        "capture_version_vector",
        "claim_checkpoint_registration",
        "clear_agent_transient",
        "commit_all",
        "commit_cas",
        "commit_cas_if_basis",
        "coordinator_epoch",
        "create_checkpoint",
        "evict_transfer_records",
        "get_agent_state",
        "get_agent_transient",
        "get_artifact",
        "get_artifact_and_generation",
        "get_checkpoint",
        "get_checkpoint_members",
        "get_last_reclamation",
        "get_owner_generation",
        "get_read_generation",
        "get_session_cut",
        "get_session_meta",
        "get_state_map",
        "get_transient_map",
        "get_transfer_record",
        "get_transient_tick",
        "granted_at_tick",
        "last_observed_version_for",
        "list_checkpoints",
        "release_session",
        "retention_meta",
        "session_count",
        "set_agent_state",
        "set_agent_transient",
        "set_artifact_and_content",
        "set_checkpoint_member_pin",
        "set_checkpoint_member_restore",
        "set_checkpoint_restore_status",
        "set_transfer_status",
        "transfer_grants",
    }
)


def _unhosted(name: str) -> Any:
    def member(self: PostgresArtifactRegistry, *args: object, **kwargs: object) -> Any:
        raise NotImplementedError(f"{name} is not hosted by the Postgres registry yet")

    member.__name__ = member.__qualname__ = name
    member.__doc__ = "Not hosted yet: raises NotImplementedError."
    return member


def _stub_unhosted_members() -> None:
    """Define every base member this registry does not host, so the class is a
    structural ``RegistryBase`` whose gaps fail loudly at call time."""
    base = {name for name, contract in MEMBER_CLASSIFICATION.items() if contract.surface == "base"}
    missing = [name for name in HOSTED_MEMBERS if name not in vars(PostgresArtifactRegistry)]
    if missing:
        raise TypeError(f"hosted members not defined: {sorted(missing)}")
    for name in sorted(base - HOSTED_MEMBERS):
        setattr(PostgresArtifactRegistry, name, _unhosted(name))


_stub_unhosted_members()
