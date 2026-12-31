# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's leaf: its configuration and its error, the statement a member
sends, how a failed call is typed, and the checks a member applies to its
arguments before anything is sent. It imports nothing else of the binding."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from uuid import UUID

from ccs.coordinator.postgres._vocab import (
    CANCELLED_COMMIT_SQLSTATE,
    DUPLICATE_CHECKPOINT_SQLSTATE,
    DUPLICATE_MEMBER_SQLSTATE,
    EFFECT_INPUT_SQLSTATE,
    FORGET_REFUSED_SQLSTATE,
    MISSING_ARTIFACT_SQLSTATE,
    MISSING_EPOCH_SQLSTATE,
    NULL_COMPARAND_SQLSTATE,
    REGISTRATION_REFUSED_SQLSTATE,
    SENTINEL_TENANT_ID,
    _validate_schema,
)
from ccs.core.exceptions import CasIndeterminate, CasRetryable, EffectInputInvalid, ForgetRefused

_BIGINT_MIN = -(2**63)
_BIGINT_MAX = 2**63 - 1

_SERIALIZATION_FAILURE = "40001"
_DEADLOCK_DETECTED = "40P01"
_QUERY_CANCELED = "57014"
_LOCK_NOT_AVAILABLE = "55P03"
_NO_DATA_FOUND = "P0002"

# The server rolled the statement back on each of these, so nothing landed.
_RETRYABLE_SQLSTATES = frozenset({_SERIALIZATION_FAILURE, _DEADLOCK_DETECTED, _QUERY_CANCELED, _LOCK_NOT_AVAILABLE})
_MISSING_SQLSTATES = frozenset({MISSING_ARTIFACT_SQLSTATE, _NO_DATA_FOUND})

# The cause of a commit that the store was made to refuse for good.
COMMIT_CANCELLED = "commit_cancelled"


class PostgresBindingError(RuntimeError):
    """The store refused to bind, or refused a call for a reason that is not
    an arbitration outcome: a session not at READ COMMITTED, a schema of
    another version, a store missing a function the binding calls, a login
    with more privilege than the coordinator role where that is refused, a
    store whose incarnation changed, a registry already closed, or a server
    error the binding has no typed outcome for. ``sqlstate`` names the
    server's code when there was one; the driver's message is never
    included."""

    def __init__(self, message: str, sqlstate: str | None = None) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate


class AdvanceStillBehind(PostgresBindingError):
    """An advance of the coordinator epoch that was made, and whose number is
    still below one this registry read before: the store went back to an
    earlier state. Any other :class:`PostgresBindingError` from an advance
    means that none was made."""


@dataclass(frozen=True)
class PostgresRegistryConfig:
    """Where the registry's store is, how long a call may wait, and whether
    the login must be the coordinator's own role. The DSN and the password
    are left out of the repr. The password, when set, reaches the driver as
    its own argument, never joined into the DSN. With ``require_app_role``,
    the bind refuses a login holding more privilege than the provisioning
    script grants the coordinator role. ``lost_commit_timeout_ms`` is how long
    the store is asked about a commit whose answer was lost, and the step that
    is open when it ends goes on."""

    dsn: str = field(repr=False)
    schema: str
    tenant: str
    lock_timeout_ms: int = 1500
    statement_timeout_ms: int = 3500
    connect_timeout_s: int = 5
    password: str | None = field(default=None, repr=False)
    require_app_role: bool = False
    lost_commit_timeout_ms: int = 2000

    def __post_init__(self) -> None:
        _validate_schema(self.schema)  # the script's own validator, so the two never disagree
        _require_tenant(self.tenant)
        for name in ("lock_timeout_ms", "statement_timeout_ms", "connect_timeout_s", "lost_commit_timeout_ms"):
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


def _require_tenant(tenant: object) -> str:
    if not isinstance(tenant, str) or not tenant or "\x00" in tenant or tenant == SENTINEL_TENANT_ID:
        raise ValueError(f"unusable tenant: {tenant!r}")
    return tenant


def _unknown_outcome(outcome: object) -> PostgresBindingError:
    return PostgresBindingError(f"the store returned an unknown outcome {outcome!r}")


def _key(value: UUID | str) -> str:
    """The stored key of an artifact or agent id: its 32-digit hex form,
    whatever spelling the caller passed."""
    return (value if isinstance(value, UUID) else UUID(str(value))).hex


def _hex(value: UUID | None) -> str | None:
    return None if value is None else _key(value)


def _uuid(value: str | None) -> UUID | None:
    return None if value is None else UUID(hex=value)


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
    if state == CANCELLED_COMMIT_SQLSTATE:
        return CasRetryable(call.about, COMMIT_CANCELLED)
    if state in _MISSING_SQLSTATES:
        return KeyError(f"artifact {call.about} not in registry")
    if state == NULL_COMPARAND_SQLSTATE:
        return ValueError(f"missing comparand for artifact {call.about}")
    if state == DUPLICATE_MEMBER_SQLSTATE:
        return ValueError(f"an artifact is named twice among {call.about}")
    if state == REGISTRATION_REFUSED_SQLSTATE:
        return ValueError(
            f"artifact {call.about} cannot be registered: its id or its name is live, or its id was removed"
        )
    if state == FORGET_REFUSED_SQLSTATE:
        # The words the shipped registries refuse in, naming the agent alone:
        # which file holds the grant is in the server's message, never read.
        return ForgetRefused(
            f"forget_not_allowed: agent={call.about} holds a write grant (EXCLUSIVE or MODIFIED); "
            "nothing was forgotten"
        )
    if state == DUPLICATE_CHECKPOINT_SQLSTATE:
        return ValueError(
            f"create_checkpoint: duplicate checkpoint_id {call.about!r} or duplicate member path in the manifest"
        )
    if state == MISSING_EPOCH_SQLSTATE:
        return PostgresBindingError(
            "the store holds no coordinator epoch for this tenant, though this registry read one before: "
            "its row was removed",
            state,
        )
    if state == EFFECT_INPUT_SQLSTATE:
        # The binding checks every input first, so only a call that skipped
        # those checks reaches this. Which input it was is in the server's
        # message, which is never read: the label is the key's digest.
        return EffectInputInvalid("effect", f"the store refused an effect input for key {call.about}")
    return PostgresBindingError(f"the store refused the call (sqlstate {state})", state)
