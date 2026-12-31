# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The provisioning script's shared vocabulary, a leaf of this package.

The identifier validators, the outcomes and private SQLSTATEs the store's
functions return, the function names and argument types that REVOKE and GRANT
name, the fragments more than one family renders, and the names every function
slice is formatted with. The family renderers, the script's assembly and the
binding import it; it imports nothing else from this package.
"""

from __future__ import annotations

import re
from collections.abc import Iterable

from ccs.coordinator.registry_protocol import (
    CLAIM_CAPTURE_TRIGGERS,
    EPOCH_BUMP_TRIGGERS,
    FOREIGN_WRITE_OUTCOMES,
    FORGOTTEN_TRIGGER,
    HANDOFF_TRIGGER,
    RECLAIM_TRIGGERS,
    SWEEP_RECLAIM_TRIGGERS,
    TRANSFER_ENDED_STATUSES,
)
from ccs.core.exceptions import (
    CAS_UNISSUABLE_REASON,
    EPOCH_REQUIRED_REASON,
    EPOCH_STALE_REASON,
    GIVER_FENCED_REASON,
    OTHER_HOLDER_REASON,
    STALE_READ_GENERATION_REASON,
    VERSION_MISMATCH_REASON,
)
from ccs.core.states import MESIState, TransientState

_IDENTIFIER_RE = re.compile(r"^[a-z_][a-z0-9_]*$")
# Postgres truncates a longer identifier silently, so two long names could
# render as one object.
_MAX_IDENTIFIER_BYTES = 63
_RESERVED_SCHEMAS = frozenset({"public"})
# After TO, public means every role even when quoted, and the others are
# keywords when bare. Refusing all five keeps a reader of the script from
# mistaking a quoted ordinary role for one of them.
_RESERVED_ROLES = frozenset({"public", "none", "current_user", "session_user", "current_role"})
# The one grantee that is not an identifier: the provisioning user, rendered
# as the keyword, for an owner-only setup such as a test database.
_PROVISIONING_ROLE = "CURRENT_USER"


def _validate_identifier(name: str) -> str:
    """Refuse any identifier that could smuggle SQL into the emitted DDL or
    name a system object."""
    if (
        not isinstance(name, str)
        or not _IDENTIFIER_RE.fullmatch(name)
        or len(name) > _MAX_IDENTIFIER_BYTES
        or name.startswith("pg_")
    ):
        raise ValueError(f"unsafe SQL identifier: {name!r}")
    return name


def _validate_schema(name: str) -> str:
    if _validate_identifier(name) in _RESERVED_SCHEMAS:
        raise ValueError(f"unsafe SQL identifier: {name!r}")
    return name


def _render_role(name: str) -> str:
    """The grantee as the script names it: quoted, or the provisioning keyword."""
    if name == _PROVISIONING_ROLE:
        return name
    if _validate_identifier(name) in _RESERVED_ROLES:
        raise ValueError(f"unsafe SQL identifier: {name!r}")
    return f'"{name}"'


# The functions' typed outcomes. Those a caller is refused with alias the
# shipped reason constants, so the words the SQL returns and the words a Python
# caller maps them to are one symbol each.
OUTCOME_WIN = "win"
OUTCOME_VERSION_MISMATCH = VERSION_MISMATCH_REASON
OUTCOME_OTHER_HOLDER = OTHER_HOLDER_REASON
OUTCOME_STALE_READ_GENERATION = STALE_READ_GENERATION_REASON
OUTCOME_HANDED_OFF = GIVER_FENCED_REASON
OUTCOME_EPOCH_REQUIRED = EPOCH_REQUIRED_REASON
OUTCOME_CAS_UNISSUABLE = CAS_UNISSUABLE_REASON
OUTCOME_EPOCH_STALE = EPOCH_STALE_REASON
OUTCOME_CORRUPTION = "corruption"
OUTCOME_NOT_HELD = "not_held"
OUTCOME_BASIS_MOVED = "basis_moved"
OUTCOME_MISSING = "missing"
OUTCOME_NEGATIVE = "negative"
OUTCOME_MOVED = "moved"
# An effect begin's answers besides moved: its record was inserted, or the key
# already had one.
OUTCOME_ADMITTED = "admitted"
OUTCOME_RECORDED = "recorded"
# What became of a commit that its caller asks about: recorded, as above, or it
# never landed and now never can.
OUTCOME_CANCELLED = "cancelled"

_OUTCOME_FIELDS = {
    "win": OUTCOME_WIN,
    "version_mismatch": OUTCOME_VERSION_MISMATCH,
    "stale_read_generation": OUTCOME_STALE_READ_GENERATION,
    "corruption": OUTCOME_CORRUPTION,
}


# Function names a binding uses. Replacing a function in place cannot rename
# it, nor change a parameter's name or default, or the result: such a change
# needs a step of the upgrade that drops the function first (_upgrade_steps).
ARBITRATION_FUNCTION = "commit_cas"
PERSIST_FUNCTION = "persist_artifact"
CANCEL_COMMIT_FUNCTION = "cancel_commit"
GRANT_TRANSITION_FUNCTION = "set_agent_state"
SCHEMA_VERSION_FUNCTION = "schema_version"

# The function whose grants tell an upgrade which role the coordinators use. No
# step may drop it: one that did would take the grants of every role but the one
# the script runs for.
GRANT_WITNESS_FUNCTION = "register_artifact"

# The function that decides a commit, rendered from the arbitration template.
# No role but the schema's owner may call it: every commit reaches it through
# ARBITRATION_FUNCTION, which counts its refusals, so none can skip the count.
DECIDE_FUNCTION = "decide_commit_cas"

# What schema_version() returns. Once a release carries a version, any change to
# the script rendered for it takes the next number, with a step of the upgrade
# (_upgrade_steps) for a new table, a function whose header changed, or stored
# data. Under a version no release carries yet, applying the upgrade script
# again installs a new function or a changed body, never a changed header or
# table.
SCHEMA_VERSION = 5

# The private SQLSTATEs of the functions' own refusals. Class CC is not one
# Postgres uses, so no server error can be mistaken for one of these.
MISSING_ARTIFACT_SQLSTATE = "CC001"
NULL_COMPARAND_SQLSTATE = "CC002"
DUPLICATE_MEMBER_SQLSTATE = "CC003"
DUPLICATE_CHECKPOINT_SQLSTATE = "CC004"
OUTSIDE_REQUEST_SQLSTATE = "CC005"
REGISTRATION_REFUSED_SQLSTATE = "CC006"
FORGET_REFUSED_SQLSTATE = "CC007"
EFFECT_INPUT_SQLSTATE = "CC008"
# A read or an advance of the coordinator epoch in a tenant that has none, or a
# commit that names or needs one there.
MISSING_EPOCH_SQLSTATE = "CC010"
# A commit whose token was cancelled before it landed.
CANCELLED_COMMIT_SQLSTATE = "CC011"
# The upgrade script's own refusal: a caller that does not own the schema, a
# store it does not move, a role the store's functions are not granted to, or a
# new object that grants more than provisioning does. No function the binding
# calls raises it.
UPGRADE_REFUSED_SQLSTATE = "CC009"

# The counter column each foreign-write outcome is kept in, named from the
# shipped vocabulary. The record function's CASE and the binding's totals read
# both name the columns through this one map, so neither can pair an outcome
# with another outcome's column.
FOREIGN_WRITE_COLUMNS = {outcome: f"{outcome}_count" for outcome in FOREIGN_WRITE_OUTCOMES}

# The reserved key of the store-incarnation sentinel rows. No anchor row is
# ever written for it, so no function can reach these rows.
SENTINEL_TENANT_ID = "__ccs_store__"
STORE_INCARNATION_ARTIFACT_ID = "__ccs_store_incarnation__"

# The longest reason an advance of the coordinator epoch keeps.
EPOCH_REASON_MAX_CHARS = 500

_ONE_WRITER_INDEX = "agent_states_one_me_holder"

# The argument types that name each function in REVOKE and GRANT.
_ARBITRATION_ARG_TYPES = "text, text, text, bigint, text, text, bigint, text, boolean"
_TRANSITION_ARG_TYPES = "text, text, text, text, text, bigint, boolean, boolean, boolean, boolean, boolean"
_SET_TRANSIENT_ARG_TYPES = "text, text, text, text, bigint"
_PERSIST_ARG_TYPES = "text, text, text, text, bigint, text, bigint, text, text"
_CANCEL_COMMIT_ARG_TYPES = "text, text, text"
_COMMIT_ALL_ARG_TYPES = "text, text, text[], bigint[], text[], bigint[], text[], boolean[], text, boolean"
_BASIS_ARG_TYPES = "text, text, text, bigint, text, text, bigint, text[], bigint[], text, boolean"
_CAPTURE_ARG_TYPES = "text, text, text[], text, bigint"
_SESSION_READ_ARG_TYPES = "text, text"
_SESSION_LIST_ARG_TYPES = "text"
_CLEAR_TRANSIENT_ARG_TYPES = "text, text, text"
_CREATE_CHECKPOINT_ARG_TYPES = "text, jsonb, jsonb"
_CHECKPOINT_STATUS_ARG_TYPES = "text, text, text, double precision"
_MEMBER_RESTORE_ARG_TYPES = "text, text, text, text, double precision"
_MEMBER_PIN_ARG_TYPES = "text, text, text, text, text"
_REFCOUNT_ARG_TYPES = "text, text, bigint"
_CLAIM_ARG_TYPES = "text, text, text"
_TRANSFER_PATHS_ARG_TYPES = "text, text[], text[], text"
_TRANSFER_ARG_TYPES = "text, text[], text[], text, jsonb, jsonb, text[], bigint, boolean"
_TRANSFER_STATUS_ARG_TYPES = "text, text, text, text, double precision"
_EVICT_ARG_TYPES = "text, double precision"
_REGISTER_ARG_TYPES = "text, text, text, bigint, text, bigint"
_REMOVE_ARG_TYPES = "text, text"
_RESOLVE_ARG_TYPES = "text, text, text, text"
_FIRST_CONTENT_ARG_TYPES = "text, text, text, text"
_BIND_PRINCIPAL_ARG_TYPES = "text, text, text, text"
_GET_PRINCIPAL_ARG_TYPES = "text, text"
_HEARTBEAT_ARG_TYPES = "text, text, bigint"
_RECLAMATION_ARG_TYPES = "text, text, text, text, bigint"
_FORGET_ARG_TYPES = "text, text"
_SWEEP_CANDIDATES_ARG_TYPES = "text, double precision, double precision, double precision"
_SWEEP_PAIR_ARG_TYPES = "text, text, text, double precision, double precision, double precision"
_RECORD_NOTICE_ARG_TYPES = "text, text, text, text, double precision"
_POP_NOTICE_ARG_TYPES = "text, text, text"
_POP_NOTICES_ARG_TYPES = "text, text, bigint"
_RECORD_TICK_ARG_TYPES = "text, text, double precision, bigint"
_RECORD_UNCOVERABLE_ARG_TYPES = "text, text, text, double precision"
_RECORD_FOREIGN_WRITE_ARG_TYPES = "text, text, text, text"
_CLEAR_EDGES_ARG_TYPES = "text, text[]"
_EFFECT_READ_ARG_TYPES = "text, text"
_EFFECT_BASIS_ARG_TYPES = "text, text[], text[]"
_EFFECT_BEGIN_ARG_TYPES = "text, text, text, text, text, text, text, double precision, text[], text[], jsonb"
_EFFECT_SETTLE_ARG_TYPES = "text, text, text, double precision, text, text"
_START_EPOCH_ARG_TYPES = "text"
_CURRENT_EPOCH_ARG_TYPES = "text"
_ADVANCE_EPOCH_ARG_TYPES = "text, text"
_ACQUIRE_WRITE_ARG_TYPES = "text, text, text, text, boolean, double precision"
_COMMIT_HELD_ARG_TYPES = "text, text, text, text, bigint, text, bigint, text, text, boolean"
_SCHEMA_VERSION_SIG = "{sch}." + SCHEMA_VERSION_FUNCTION + "()"


def _sql_quoted(words: Iterable[str]) -> str:
    """Fixed vocabulary words as a parenthesised SQL list, in the order given."""
    return "(" + ", ".join(f"'{word}'" for word in words) + ")"


def _sql_names(states: Iterable[MESIState | TransientState]) -> str:
    """The states' names as a parenthesised SQL list, the names every
    registry stores them under."""
    return _sql_quoted(state.name for state in states)


# The M/E holder predicate, one fragment shared by every statement that asks
# whether another agent holds the artifact for writing.
_HOLDER_STATES_SQL = _sql_names((MESIState.MODIFIED, MESIState.EXCLUSIVE))
_STATES_SQL = _sql_names(MESIState)
_TRANSIENT_STATES_SQL = _sql_names(TransientState)

# The transaction-scoped lock on one agent's queued notices, keyed by tenant
# and agent under a prefix of its own; a key shared with another lock only
# adds a wait. Every write of one agent's notices takes it before touching
# them: a record and both pops first of all, and a forget after its anchors.
# No call holding it then waits for an anchor, so it never closes a cycle
# with the anchors.
_NOTICE_LOCK_SQL = (
    "PERFORM pg_advisory_xact_lock(hashtextextended('preemption notice:' || p_tenant_id || ':' || p_agent, 0));"
)

# The transaction-scoped lock on one tenant's coordinator epoch, keyed by
# schema and tenant. An advance takes it alone. A commit that names a number, or
# needs one, shares it with the others and takes it after its last anchor, so no
# call that holds it waits for an anchor and none closes a cycle. An advance
# queues for it like any other, which a row lock would not let it do: commits
# that kept sharing the row held an advance off until they stopped.
_EPOCH_LOCK_KEY_SQL = "hashtextextended('{sch}:epoch:' || p_tenant_id, 0)"

# The last check of a commit, in each function that decides one: the number the
# commit names against the tenant's. It sets the outcome, or leaves it NULL. The
# lock and the read are two statements, so the read sees what an advance that
# held the lock committed. A number is one the store can have given out only when
# it is a positive decimal without a leading zero and is not above the store's;
# the CASE casts no other text, and in parentheses its THEN does not end the
# condition.
# Whether one is needed is the coordinator's rule; when that is not said, it is.
_EPOCH_CHECK_SQL = """\
IF p_epoch_token IS NOT NULL OR p_epoch_required IS NOT FALSE THEN
    PERFORM pg_advisory_xact_lock_shared({lock_key});
    SELECT e.epoch INTO store_epoch FROM coordinator_epochs e WHERE e.tenant_id = p_tenant_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: the tenant has no coordinator epoch'
            USING ERRCODE = '{missing_epoch}';
    END IF;
    IF p_epoch_token IS NULL THEN
        outcome := '{epoch_required}';
    ELSIF (CASE WHEN p_epoch_token ~ '^[1-9][0-9]{{0,18}}$'
                THEN p_epoch_token::numeric > store_epoch ELSE true END) THEN
        outcome := '{cas_unissuable}';
    ELSIF p_epoch_token::numeric < store_epoch THEN
        outcome := '{epoch_stale}';
    END IF;
END IF;"""


def _indented(sql: str, indent: int) -> str:
    """``sql`` for a placeholder ``indent`` spaces in."""
    first, *rest = sql.splitlines()
    return "\n".join([first, *(" " * indent + line for line in rest)])


def _epoch_check(sch: str, indent: int) -> str:
    """The epoch check for a placeholder ``indent`` spaces in."""
    sql = _EPOCH_CHECK_SQL.format(
        lock_key=_EPOCH_LOCK_KEY_SQL.format(sch=sch),
        missing_epoch=MISSING_EPOCH_SQLSTATE,
        epoch_required=OUTCOME_EPOCH_REQUIRED,
        cas_unissuable=OUTCOME_CAS_UNISSUABLE,
        epoch_stale=OUTCOME_EPOCH_STALE,
    )
    return _indented(sql, indent)


def _store_seconds(instant: str) -> str:
    """The SQL ``instant`` as the whole unix seconds every stamp is kept in,
    rounded down as Python's ``int(time.time())`` is; a bare cast rounds up
    from the half second."""
    return f"floor(extract(epoch FROM {instant}))::bigint"


# The store's clock as it is read, and as it stood when the call's transaction
# began.
_STORE_CLOCK_SQL = _store_seconds("clock_timestamp()")
_CALL_START_SQL = _store_seconds("now()")

# How long the mark of a forgotten agent stays at least, in seconds. A grant
# asked for before the forget can become visible after it, and only the mark
# says it is a leftover. Fixed in the stored function, never a parameter: a
# caller that could send 0 would drop the marks.
_FORGET_HORIZON_SEC = 300


_TRIGGER_MEANINGS = (EPOCH_BUMP_TRIGGERS, SWEEP_RECLAIM_TRIGGERS, CLAIM_CAPTURE_TRIGGERS)


def _sweep_trigger_rows(indent: int) -> str:
    """What each trigger a sweep moves a pair under means, as the rows of a
    VALUES list: the trigger, then whether it moves the owner generation,
    records a reclaim, and captures a read claim. The store holds this copy of
    the shipped sets because a sweep is decided there, so a change to a set
    changes a stored function and needs the next :data:`SCHEMA_VERSION`."""
    rows = (
        (f"'{trigger}'", *(str(trigger in means).lower() for means in _TRIGGER_MEANINGS))
        for trigger in sorted(RECLAIM_TRIGGERS | {FORGOTTEN_TRIGGER})
    )
    return _indented(",\n".join(f"({', '.join(row)})" for row in rows), indent)


# Every name the functions render that is the same in every schema: outcomes,
# private SQLSTATEs, triggers and fixed state lists.
_FUNCTION_FIELDS = {
    "transition_fn": GRANT_TRANSITION_FUNCTION,
    # A basis commit delegates through the public commit, never straight to
    # the decision, so its refusals are counted as commit_cas's are.
    "arbitration_fn_name": ARBITRATION_FUNCTION,
    "decide_fn": DECIDE_FUNCTION,
    "persist_fn": PERSIST_FUNCTION,
    "cancel_fn": CANCEL_COMMIT_FUNCTION,
    "corruption": OUTCOME_CORRUPTION,
    "basis_moved": OUTCOME_BASIS_MOVED,
    "version_mismatch": OUTCOME_VERSION_MISMATCH,
    "other_holder": OUTCOME_OTHER_HOLDER,
    "handed_off": OUTCOME_HANDED_OFF,
    "win": OUTCOME_WIN,
    "not_held": OUTCOME_NOT_HELD,
    "stale_read_generation": OUTCOME_STALE_READ_GENERATION,
    "epoch_required": OUTCOME_EPOCH_REQUIRED,
    "cas_unissuable": OUTCOME_CAS_UNISSUABLE,
    "epoch_stale": OUTCOME_EPOCH_STALE,
    "missing": OUTCOME_MISSING,
    "negative": OUTCOME_NEGATIVE,
    "moved": OUTCOME_MOVED,
    "admitted": OUTCOME_ADMITTED,
    "recorded": OUTCOME_RECORDED,
    "cancelled": OUTCOME_CANCELLED,
    "null_comparand": NULL_COMPARAND_SQLSTATE,
    "duplicate_member": DUPLICATE_MEMBER_SQLSTATE,
    "duplicate_checkpoint": DUPLICATE_CHECKPOINT_SQLSTATE,
    "outside_request": OUTSIDE_REQUEST_SQLSTATE,
    "registration_refused": REGISTRATION_REFUSED_SQLSTATE,
    "forget_refused": FORGET_REFUSED_SQLSTATE,
    "effect_input_invalid": EFFECT_INPUT_SQLSTATE,
    "missing_artifact": MISSING_ARTIFACT_SQLSTATE,
    "missing_epoch": MISSING_EPOCH_SQLSTATE,
    "handoff": HANDOFF_TRIGGER,
    "ended_statuses": _sql_quoted(sorted(TRANSFER_ENDED_STATUSES)),
    "holder_states": _HOLDER_STATES_SQL,
    "lock_agent_notices": _NOTICE_LOCK_SQL,
    "schema_version": SCHEMA_VERSION,
    "store_clock": _STORE_CLOCK_SQL,
}


def _format_tables(template: str, sch: str, **fragments: object) -> str:
    """One family's tables: ``template`` with the schema, the sentinel's
    reserved tenant and the family's own ``fragments`` filled in."""
    return template.format(sch=sch, sentinel_tenant=SENTINEL_TENANT_ID, **fragments)


def _format_functions(template: str, sch: str, **fragments: object) -> str:
    """One family's functions: ``template`` with the schema, the family's own
    ``fragments`` and every name in :data:`_FUNCTION_FIELDS` filled in, once."""
    return template.format(sch=sch, **fragments, **_FUNCTION_FIELDS)
