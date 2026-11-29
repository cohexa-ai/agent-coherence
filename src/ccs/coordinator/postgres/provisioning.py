# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The Postgres binding's provisioning schema, emitted as SQL text.

:func:`render_provisioning_sql` returns the schema the binding needs as one
script: the tables, the ``SECURITY DEFINER`` functions a binding calls
(``commit_cas``, ``commit_cas_if_basis``, ``commit_all``, ``set_agent_state``,
``set_artifact_and_content``, the transient pair, ``capture_version_vector``,
the session reads ``session_cut`` and ``session_owner``, the sweep's
``session_handles``, ``session_total`` and ``release_session``, the
checkpoint writes and the transfer-record functions), and their privileges.
This module only emits text, as
:func:`ccs.adapters.coherent_row.provisioning_sql` does: it imports no
database driver and nothing in the library applies the script.

Applying the script. Send it whole, as one batch with no parameters: a single
``execute(script)``, or ``psql -v ON_ERROR_STOP=1 --single-transaction -f``.
Postgres runs a multi-statement batch as one implicit transaction, so a
failure anywhere leaves nothing behind and no function is visible before its
privileges are set. A connection with autocommit off must commit afterwards.
Never split the script, and never pass parameters: the driver would read the
``%`` in the functions' error messages as placeholders. Unlike a hand-run
script, it does not wrap itself in ``BEGIN`` and ``COMMIT``: an embedded
``COMMIT`` would end a caller's open transaction partway through, and after a
failed statement an embedded ``BEGIN`` would leave an autocommit connection
inside an aborted transaction. ``GRANT USAGE ON SCHEMA`` comes last, so even
a split apply lets no other role reach a function before its ``REVOKE``.

Preconditions: the schema does not exist, the role exists, the provisioning
user holds CREATE on the database, and no default privileges or event
triggers grant on the new schema, tables or functions. ``REVOKE ... FROM
PUBLIC`` does not remove a grant made that way.

The functions are written for READ COMMITTED, Postgres's default. Under
REPEATABLE READ or SERIALIZABLE, a call that waits on another call's anchor
update fails with a serialization error instead of returning an outcome;
other behavior under those levels is unmeasured.

Roles and trust. The provisioning user owns the schema and the functions run
as that owner, so a dedicated owner that cannot log in, is not a superuser and
does not bypass row-level security is recommended. ``role`` gets EXECUTE on
the functions, SELECT on the artifact, agent-state, commit-token, checkpoint
and transfer-record tables and USAGE on the schema, nothing more: no write privilege on any table, so every
change goes through a function, and no CREATE in the schema, which would let
it shadow a table inside the functions' pinned ``search_path``. EXECUTE is the
only authorization for a change. Sessions are keyed by the SHA-256 of their
token, computed by the binding, so no token reaches the store and a key that
is not such a digest is refused. The session tables are not readable: a
session's pins and owner come back only from ``session_cut`` and
``session_owner``, which take its key. The sweep's enumeration lists each
session by its reap handle, the SHA-256 of its key, which releases the session
but reads nothing, so the role can list, count and release sessions but read
only one it can already name. The SELECT the role does hold is table-wide,
across tenants. The tenant, agent and state a caller passes are
taken as given, never checked against the caller, so grant EXECUTE only to the
coordinator's own role.
Passing ``"CURRENT_USER"`` as the role grants to the provisioning user itself;
that suits an owner-only test database, since a caller that owns the schema
can bypass the functions altogether.

Identifiers. Postgres takes no bind parameters in DDL, so the schema and role
are interpolated into the script, and each passes a validator first:
lowercase letters, digits and underscores, at most 63 bytes, and no ``pg_``
prefix. The schema may not be ``public``. The role may not be ``public``,
``none``, ``current_user``, ``session_user`` or ``current_role``, each of
which names a special role after ``TO``. The role is then double-quoted; the
schema is left bare, so each function's pinned setting reads exactly
``search_path=<schema>, pg_temp``. Mixed-case role names are refused.

One writer. A partial unique index admits at most one MODIFIED or EXCLUSIVE
holder per tenant and artifact, and a CHECK admits only the four state names.
The grant transition turns a violation of that index into ``other_holder``
and leaves the grants as they were; any other error is raised. It returns
``win``, ``other_holder``, or ``not_held`` when a commit would promote an agent
that no longer holds the artifact, and never demotes a holder, so a caller
must read its result.

Commits. ``commit_cas`` decides from one read taken under the anchor and
returns that read's generation pair with every outcome. A win moves the
version, invalidates every other agent holding a copy and leaves the
committer SHARED, so it never adds a writer and never meets the index. It
refuses a missing expected version with an error rather than skipping the
version check.

Commit tokens. Every write that lands records its commit token and the
version it wrote in ``commit_tokens``, in the same call: a won commit, each
member of a won batch, and a fenced persist, at an unchanged version too. The
artifacts row keeps only the latest token, so this record is what tells a
caller whose commit went unanswered whether it landed after later commits
replaced that token. A token used again on the same artifact keeps the latest
version it wrote, a call with no token records nothing, and nothing in the
script prunes the record.

Cost. A grant transition to MODIFIED or EXCLUSIVE makes its write in an
exception block, which Postgres runs as a subtransaction, so it uses a second
transaction ID; one to SHARED or INVALID skips the block. ``commit_cas`` has
no such block. On Postgres 17 the block added about 50 to 70 microseconds of
server time, within the noise of a client round trip. The effect of the
extra transaction IDs under load is unmeasured.

Store incarnation. The script seeds an artifacts row and an agent_states row
at the reserved key (:data:`SENTINEL_TENANT_ID`,
:data:`STORE_INCARNATION_ARTIFACT_ID`): version 0, no content hash, state
INVALID. Both carry one id the server mints while provisioning, as the
artifacts row's ``commit_token`` and the agent_states row's ``agent``. A CHECK
refuses any anchor row in the reserved tenant, so every function the script
renders raises on the key and cannot change these rows. A different id means
the store was wiped or provisioned again; the same id proves nothing more,
since a copy of the database carries it too.

Errors and version. A function's own refusal of malformed input carries a
private SQLSTATE that Postgres never raises itself:
:data:`MISSING_ARTIFACT_SQLSTATE` when the artifact has no anchor row,
:data:`NULL_COMPARAND_SQLSTATE` for a missing expected version,
:data:`DUPLICATE_MEMBER_SQLSTATE` for an artifact named twice in one batch,
:data:`DUPLICATE_CHECKPOINT_SQLSTATE` for a checkpoint id or member path
written twice, and :data:`OUTSIDE_REQUEST_SQLSTATE` for a transfer that would
write a path its request does not name. A caller matches the code, never the message. ``schema_version()`` returns
:data:`SCHEMA_VERSION`, so a binding can refuse a store rendered by another
version of this module.

What this does not do. Nothing in the library applies the script. The
internal binding in :mod:`ccs.coordinator.postgres.registry` calls the
functions, but nothing selects that binding yet; it is not a supported
backend, and the schema may change without a migration until a binding ships
on it. ``tenant_id`` partitions the keys but does not isolate tenants: any
role with EXECUTE acts in any tenant. The one-writer rule binds roles that
hold only EXECUTE; the schema's owner, or a superuser, can drop the index or
write around the functions.
"""

from __future__ import annotations

import re
from collections.abc import Iterable

from ccs.coordinator.registry_protocol import HANDOFF_TRIGGER, TRANSFER_ENDED_STATUSES
from ccs.core.exceptions import (
    OTHER_HOLDER_REASON,
    STALE_READ_GENERATION_REASON,
    VERSION_MISMATCH_REASON,
)
from ccs.core.states import MESIState, TransientState

__all__ = [
    "ARBITRATION_FUNCTION",
    "GRANT_TRANSITION_FUNCTION",
    "MISSING_ARTIFACT_SQLSTATE",
    "DUPLICATE_CHECKPOINT_SQLSTATE",
    "DUPLICATE_MEMBER_SQLSTATE",
    "NULL_COMPARAND_SQLSTATE",
    "OUTCOME_BASIS_MOVED",
    "OUTCOME_CORRUPTION",
    "OUTCOME_MISSING",
    "OUTCOME_MOVED",
    "OUTCOME_NEGATIVE",
    "OUTCOME_NOT_HELD",
    "OUTCOME_OTHER_HOLDER",
    "OUTCOME_STALE_READ_GENERATION",
    "OUTCOME_VERSION_MISMATCH",
    "OUTCOME_WIN",
    "OUTSIDE_REQUEST_SQLSTATE",
    "SCHEMA_VERSION",
    "SCHEMA_VERSION_FUNCTION",
    "SENTINEL_TENANT_ID",
    "STORE_INCARNATION_ARTIFACT_ID",
    "render_provisioning_sql",
]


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


# The arbitration function's typed outcomes. Three alias the shipped reason
# constants, so the words the SQL returns and the words a Python caller maps
# them to are one symbol each.
OUTCOME_WIN = "win"
OUTCOME_VERSION_MISMATCH = VERSION_MISMATCH_REASON
OUTCOME_OTHER_HOLDER = OTHER_HOLDER_REASON
OUTCOME_STALE_READ_GENERATION = STALE_READ_GENERATION_REASON
OUTCOME_CORRUPTION = "corruption"
OUTCOME_NOT_HELD = "not_held"
OUTCOME_BASIS_MOVED = "basis_moved"
OUTCOME_MISSING = "missing"
OUTCOME_NEGATIVE = "negative"
OUTCOME_MOVED = "moved"

_OUTCOME_FIELDS = {
    "win": OUTCOME_WIN,
    "version_mismatch": OUTCOME_VERSION_MISMATCH,
    "stale_read_generation": OUTCOME_STALE_READ_GENERATION,
    "corruption": OUTCOME_CORRUPTION,
}

# Function names a binding uses. Their names and parameter names are final
# once anything binds to them: renaming a function means DROP and CREATE, which
# resets its privileges to PUBLIC.
ARBITRATION_FUNCTION = "commit_cas"
GRANT_TRANSITION_FUNCTION = "set_agent_state"
SCHEMA_VERSION_FUNCTION = "schema_version"

# What schema_version() returns. Raise it whenever a change to the rendered
# script would break a binding written against the previous one.
SCHEMA_VERSION = 1

# The private SQLSTATEs of the functions' own refusals. Class CC is not one
# Postgres uses, so no server error can be mistaken for one of these.
MISSING_ARTIFACT_SQLSTATE = "CC001"
NULL_COMPARAND_SQLSTATE = "CC002"
DUPLICATE_MEMBER_SQLSTATE = "CC003"
DUPLICATE_CHECKPOINT_SQLSTATE = "CC004"
OUTSIDE_REQUEST_SQLSTATE = "CC005"

# The reserved key of the store-incarnation sentinel rows. No anchor row is
# ever written for it, so no function can reach these rows.
SENTINEL_TENANT_ID = "__ccs_store__"
STORE_INCARNATION_ARTIFACT_ID = "__ccs_store_incarnation__"

_ONE_WRITER_INDEX = "agent_states_one_me_holder"

# The argument types that name each function in REVOKE and GRANT.
_ARBITRATION_ARG_TYPES = "text, text, text, bigint, text, text, bigint"
_TRANSITION_ARG_TYPES = "text, text, text, text, text, bigint, boolean, boolean, boolean, boolean, boolean"
_SET_TRANSIENT_ARG_TYPES = "text, text, text, text, bigint"
_PERSIST_ARG_TYPES = "text, text, text, text, bigint, text, bigint, text, text"
_COMMIT_ALL_ARG_TYPES = "text, text, text[], bigint[], text[], bigint[], text[]"
_BASIS_ARG_TYPES = "text, text, text, bigint, text, text, bigint, text[], bigint[]"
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

_READABLE_TABLES = (
    "artifacts",
    "agent_states",
    "commit_tokens",
    "workspace_checkpoints",
    "workspace_checkpoint_members",
    "transfer_records",
)
# A session key is a SHA-256 digest in lowercase hex; its reap handle is the
# SHA-256 of the key's 32 bytes. Both are rendered into the session tables.
_KEY_IS_DIGEST_SQL = "session_key ~ '^[0-9a-f]{64}$'"


def _handle_of(key_sql: str) -> str:
    """The reap handle of the session key ``key_sql`` evaluates to."""
    return f"encode(sha256(decode({key_sql}, 'hex')), 'hex')"


def _session_lock(handle_sql: str) -> str:
    """Take the session's transaction-scoped lock, keyed by tenant and reap
    handle. A capture and a release both take it before touching the
    session's rows: a capture that committed between a release's two deletes
    would leave pins with no owner row, and the sweep lists sessions only by
    their owner rows."""
    return f"PERFORM pg_advisory_xact_lock(hashtextextended(p_tenant_id || ':' || {handle_sql}, 0));"


_REAP_HANDLE_SQL = f"GENERATED ALWAYS AS ({_handle_of('session_key')}) STORED"
_SCHEMA_VERSION_SIG = "{sch}." + SCHEMA_VERSION_FUNCTION + "()"

_SCHEMA_DDL = """\
CREATE SCHEMA {sch};

-- tenant_id leads every key and every function's parameters. It is the
-- tenant the caller names; nothing here checks it against the caller.
-- version and owner_generation sit on one row, so the arbitration function
-- reads both in one single-row SELECT that cannot return a torn pair.
-- commit_token travels in the same atomic step as the version it names. An
-- artifact's name is unique within its tenant.
CREATE TABLE {sch}.artifacts (
    tenant_id        text NOT NULL,
    artifact_id      text NOT NULL,
    name             text NOT NULL,
    version          bigint NOT NULL,
    owner_generation bigint NOT NULL DEFAULT 0,
    content_hash     text,
    commit_token     text,
    size_tokens      bigint,
    last_writer_id   text,
    updated_at       timestamptz,
    PRIMARY KEY (tenant_id, artifact_id),
    UNIQUE (tenant_id, name)
);

-- state holds one of the four stable state names, so a short code such as
-- 'M' fails loudly instead of slipping past the index below; transient_state,
-- when set, one of the six transient names. A grant into MODIFIED or
-- EXCLUSIVE records its tick; a sweep reclaim records its cause beside it.
CREATE TABLE {sch}.agent_states (
    tenant_id             text NOT NULL,
    artifact_id           text NOT NULL,
    agent                 text NOT NULL,
    state                 text NOT NULL,
    read_generation       bigint,
    transient_state       text,
    transient_tick        bigint,
    granted_at_tick       bigint,
    last_reclaim_trigger  text,
    last_reclaim_tick     bigint,
    last_observed_version bigint,
    PRIMARY KEY (tenant_id, artifact_id, agent),
    CHECK (state IN {states}),
    CHECK (transient_state IN {transient_states})
);

-- At most one MODIFIED or EXCLUSIVE holder per tenant and artifact. The grant
-- transition turns a violation into other_holder; a commit never adds a
-- holder, and any other write that would add a second one fails.
CREATE UNIQUE INDEX {one_writer_index} ON {sch}.agent_states (tenant_id, artifact_id)
    WHERE state IN {holder_states};

-- The forced-write target: every arbitration call and every grant transition
-- updates this artifact's anchor row first, so they all serialize on one row
-- lock whichever agent_states rows they touch. The reserved sentinel tenant
-- may hold no anchor row, so no function can ever reach its rows.
CREATE TABLE {sch}.anchor (
    tenant_id     text NOT NULL,
    artifact_id   text NOT NULL,
    forced_writes bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, artifact_id),
    CHECK (tenant_id <> '{sentinel_tenant}')
);

-- A session's pinned cut: one row per artifact it read, written together
-- with the session's owner binding below. Neither table admits the reserved
-- tenant: a capture of nothing finds no missing artifact there, so only these
-- checks keep it from writing an owner row under the sentinel's tenant.
-- A session is keyed by the SHA-256 of its token, which the binding computes,
-- so no token reaches the store; anything but a digest is refused. The key
-- reads a session's rows. The reap handle, the SHA-256 of the key, is all the
-- enumeration lists: it releases a session but reads nothing.
CREATE TABLE {sch}.session_pins (
    tenant_id     text NOT NULL,
    session_key   text NOT NULL,
    artifact_id   text NOT NULL,
    version       bigint NOT NULL,
    reap_handle   text NOT NULL {reap_handle},
    PRIMARY KEY (tenant_id, session_key, artifact_id),
    CHECK (tenant_id <> '{sentinel_tenant}'),
    CHECK ({key_is_digest})
);
CREATE INDEX session_pins_by_handle ON {sch}.session_pins (tenant_id, reap_handle);

CREATE TABLE {sch}.session_meta (
    tenant_id       text NOT NULL,
    session_key     text NOT NULL,
    owner           text NOT NULL,
    created_at_tick bigint NOT NULL,
    reap_handle     text NOT NULL {reap_handle},
    PRIMARY KEY (tenant_id, session_key),
    CHECK (tenant_id <> '{sentinel_tenant}'),
    CHECK ({key_is_digest})
);
CREATE INDEX session_meta_by_handle ON {sch}.session_meta (tenant_id, reap_handle);

-- Every commit token a write landed with, and the version it wrote, recorded
-- in the same call that moved the artifact. The artifact row keeps only the
-- latest token, so a caller that never heard its commit's answer finds out
-- here whether it landed, even after later commits replaced that token. A
-- token used again on the same artifact keeps the latest version it wrote.
-- Nothing here prunes these rows.
CREATE TABLE {sch}.commit_tokens (
    tenant_id    text NOT NULL,
    artifact_id  text NOT NULL,
    commit_token text NOT NULL,
    won_version  bigint NOT NULL,
    PRIMARY KEY (tenant_id, artifact_id, commit_token),
    CHECK (tenant_id <> '{sentinel_tenant}')
);

-- A workspace checkpoint's manifest: one header row and one row per member,
-- written together by create_checkpoint. Members carry a version token and a
-- fingerprint, never bytes. A member's artifact id has no foreign key: a
-- member may name no coordinator artifact, and removing one later must not
-- erase the manifest's history. Members go with their header.
CREATE TABLE {sch}.workspace_checkpoints (
    tenant_id          text NOT NULL,
    checkpoint_id      text NOT NULL,
    name               text NOT NULL,
    owner              text NOT NULL,
    created_at         double precision NOT NULL,
    created_at_tick    bigint NOT NULL,
    window_min         double precision NOT NULL,
    window_max         double precision NOT NULL,
    restore_status     text NOT NULL DEFAULT 'none',
    restore_updated_at double precision,
    pin_refcount       bigint NOT NULL DEFAULT 0,
    receiver           text,
    registered_by      text,
    PRIMARY KEY (tenant_id, checkpoint_id),
    CHECK (tenant_id <> '{sentinel_tenant}'),
    CHECK (pin_refcount >= 0)
);
CREATE INDEX workspace_checkpoints_by_name ON {sch}.workspace_checkpoints (tenant_id, name);

CREATE TABLE {sch}.workspace_checkpoint_members (
    tenant_id           text NOT NULL,
    checkpoint_id       text NOT NULL,
    member_path         text NOT NULL,
    artifact_id         text,
    native_token        text,
    fingerprint         text,
    captured_at         double precision NOT NULL,
    absent              boolean NOT NULL DEFAULT false,
    dirty_during_window boolean NOT NULL DEFAULT false,
    arbitration_tier    text NOT NULL,
    restore_tier        text NOT NULL,
    pin_state           text NOT NULL DEFAULT 'unpinned',
    restore_outcome     text,
    deleted_at_restore  double precision,
    PRIMARY KEY (tenant_id, checkpoint_id, member_path),
    FOREIGN KEY (tenant_id, checkpoint_id) REFERENCES {sch}.workspace_checkpoints ON DELETE CASCADE,
    CHECK (tenant_id <> '{sentinel_tenant}')
);

-- One transfer record per artifact: the current handoff of that path, gone
-- with its artifact. Liveness is never stored; a reader joins the artifact's
-- version. The cause carries no CHECK: it is add-only, so a row a later build
-- wrote must still read here.
CREATE TABLE {sch}.transfer_records (
    tenant_id            text NOT NULL,
    artifact_id          text NOT NULL,
    giver                text NOT NULL,
    holder               text NOT NULL,
    successor            text NOT NULL,
    version_at_transfer  bigint NOT NULL,
    hold_shape           text NOT NULL,
    cause                text NOT NULL,
    superseded_successor text,
    status               text NOT NULL,
    counterparty         text,
    created_at           double precision NOT NULL,
    updated_at           double precision NOT NULL,
    PRIMARY KEY (tenant_id, artifact_id),
    FOREIGN KEY (tenant_id, artifact_id) REFERENCES {sch}.artifacts ON DELETE CASCADE,
    CHECK (tenant_id <> '{sentinel_tenant}')
);

-- A transfer counts a successor as known when it has a grant row on any
-- artifact; this index serves that lookup.
CREATE INDEX agent_states_by_agent ON {sch}.agent_states (tenant_id, agent);"""

_GRANT_LEG_SQL = f"""\
-- Grant leg. This statement takes a fresh snapshot: if the anchor update
    -- above waited out a peer's grant transition, the rows read here are the
    -- peer's committed rows, which a single-statement construction cannot see.
    PERFORM 1 FROM agent_states s
        WHERE s.tenant_id = p_tenant_id
          AND s.artifact_id = p_artifact_id
          AND s.agent <> p_agent
          AND s.state IN {_HOLDER_STATES_SQL}
        FOR UPDATE;
    IF FOUND THEN
        outcome := '{OUTCOME_OTHER_HOLDER}'; current_version := v_version; RETURN;
    END IF;"""

# The one-writer trap, ending a block that writes agent_states. A violation of
# the one-writer index rolls the block back and becomes the deny; any other
# error, another unique violation included, is a fault and stays loud.
_ONE_WRITER_TRAP_SQL = f"""\
EXCEPTION WHEN unique_violation THEN
    GET STACKED DIAGNOSTICS v_constraint = CONSTRAINT_NAME;
    IF v_constraint IS DISTINCT FROM '{_ONE_WRITER_INDEX}' THEN
        RAISE;
    END IF;
    {{deny}}"""

# A won commit's writes, shared by commit_cas and each member of commit_all:
# the version moves, every other agent holding a copy is invalidated (dropping
# its grant tick if it held the artifact for writing), and the committer ends
# SHARED, having observed the new version, with its claim and grant tick
# untouched. Rendered with the names of the caller's variables.
_WIN_WRITES_SQL = """\
UPDATE artifacts a
    SET version = a.version + 1,
        content_hash = {content_hash},
        commit_token = {commit_token},
        size_tokens = coalesce({size_tokens}, a.size_tokens),
        last_writer_id = p_agent,
        updated_at = now()
    WHERE a.tenant_id = p_tenant_id AND a.artifact_id = {artifact}
    RETURNING a.name, a.size_tokens INTO artifact_name, artifact_size_tokens;
INSERT INTO commit_tokens AS t (tenant_id, artifact_id, commit_token, won_version)
    SELECT p_tenant_id, {artifact}, {commit_token}, {version} + 1 WHERE {commit_token} IS NOT NULL
    ON CONFLICT (tenant_id, artifact_id, commit_token) DO UPDATE SET won_version = excluded.won_version;
WITH moved AS (
    UPDATE agent_states s
        SET state = 'INVALID',
            granted_at_tick = CASE WHEN s.state IN {holder_states} THEN NULL ELSE s.granted_at_tick END
        WHERE s.tenant_id = p_tenant_id AND s.artifact_id = {artifact}
          AND s.agent <> p_agent AND s.state <> 'INVALID'
        RETURNING s.agent
)
SELECT coalesce(array_agg(m.agent ORDER BY m.agent), '{{}}') INTO invalidated FROM moved m;
INSERT INTO agent_states AS s (tenant_id, artifact_id, agent, state, last_observed_version)
    VALUES (p_tenant_id, {artifact}, p_agent, 'SHARED', {version} + 1)
    ON CONFLICT (tenant_id, artifact_id, agent) DO UPDATE
        SET state = 'SHARED', last_observed_version = excluded.last_observed_version;"""

_ARBITRATION_FN_DDL = """\
CREATE FUNCTION {sch}.{fn_name}(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text,
    p_expected_version bigint,
    p_content_hash text,
    p_commit_token text,
    p_size_tokens bigint DEFAULT NULL,
    OUT outcome text,
    OUT current_version bigint,
    OUT captured_generation bigint,
    OUT owner_gen bigint,
    OUT invalidated text[],
    OUT artifact_name text,
    OUT artifact_size_tokens bigint
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_version bigint;
BEGIN
    -- A comparison with NULL is never true, so a missing expected version
    -- would pass both version checks below; refuse it before any write.
    IF p_expected_version IS NULL THEN
        RAISE EXCEPTION 'ccs: no expected version for artifact %', p_artifact_id
            USING ERRCODE = '{null_comparand}';
    END IF;

    -- Lock chain first: a forced write on this artifact's anchor row
    -- serializes this call against every concurrent grant transition,
    -- including inserts of new agent_states rows that no lock on existing
    -- rows can see. A denied call still commits this write by design: the
    -- no-mutation guarantee covers artifacts and agent_states only.
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: no anchor row for artifact %', p_artifact_id
            USING ERRCODE = '{missing_artifact}';
    END IF;

    -- The decision snapshot: the version, the owner generation and the
    -- committer's recorded claim from one read under the anchor, so every
    -- refusal reports the pair that decided it. STRICT: a missing artifact
    -- is a loud error, never a typed outcome.
    SELECT a.version, a.owner_generation, s.read_generation
        INTO STRICT v_version, owner_gen, captured_generation
        FROM artifacts a
        LEFT JOIN agent_states s
          ON s.tenant_id = a.tenant_id AND s.artifact_id = a.artifact_id AND s.agent = p_agent
        WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;
    current_version := v_version;

    -- Version leg. An expected version ahead of the stored one is corruption
    -- and outranks everything, another holder included; one behind is the
    -- ordinary conflict.
    IF p_expected_version > v_version THEN
        outcome := '{corruption}'; RETURN;
    END IF;
    IF p_expected_version < v_version THEN
        outcome := '{version_mismatch}'; RETURN;
    END IF;

    {grant_leg}

    -- Fence leg. An absent read_generation (no row, or NULL) is admitted and
    -- the version decides; only a present read_generation behind the
    -- artifact's owner generation is refused. Reached only with the version
    -- unmoved.
    IF captured_generation IS NOT NULL AND captured_generation < owner_gen THEN
        outcome := '{stale_read_generation}'; RETURN;
    END IF;

    -- Win, in the same transaction as the decision. The version moves, every
    -- other agent holding a copy is invalidated (dropping its grant tick if it
    -- held the artifact for writing), and the committer ends SHARED, having
    -- observed the new version, with its claim and grant tick untouched. No
    -- write here adds a MODIFIED or EXCLUSIVE holder, so none can meet the
    -- one-writer index.
    {win_writes}
    outcome := '{win}'; current_version := v_version + 1;
END;
$ccs$;"""

# One agent_states write for a stable-state transition, every column computed
# beforehand from the row read under the anchor. Rendered twice: inside the
# one-writer trap for a MODIFIED or EXCLUSIVE target, bare otherwise.
_STATE_UPSERT_SQL = """\
INSERT INTO agent_states AS s (tenant_id, artifact_id, agent, state, read_generation, granted_at_tick,
                               last_reclaim_trigger, last_reclaim_tick, last_observed_version)
    VALUES (p_tenant_id, p_artifact_id, p_agent, p_state, captured_generation, v_granted,
            v_reclaim_trigger, v_reclaim_tick, v_observed)
    ON CONFLICT (tenant_id, artifact_id, agent) DO UPDATE
        SET state = excluded.state,
            read_generation = excluded.read_generation,
            granted_at_tick = excluded.granted_at_tick,
            last_reclaim_trigger = excluded.last_reclaim_trigger,
            last_reclaim_tick = excluded.last_reclaim_tick,
            last_observed_version = excluded.last_observed_version;"""

_FUNCTIONS_DDL = """\
-- The arbitration function: one SECURITY DEFINER plpgsql function owns all
-- three legs and is called as one SELECT. It runs inside the calling
-- statement's transaction; on an autocommit connection the whole decision is
-- one transaction.
{arbitration_fn}

-- Commit one artifact only while a recorded basis still holds. The target's
-- and every basis member's anchor are locked FOR UPDATE in one statement, in
-- the order of the stored ids, so no writer of any of them can land until
-- this call ends, and two basis commits never wait on each other in a cycle.
-- Exclusive locks keep a busy basis artifact's own writer from starving.
-- The basis is then compared in one read: an id whose anchor is gone has
-- vanished, whatever row remains, so the reserved sentinel key reads as
-- vanished. Any moved or vanished id is returned with its current version, or
-- NULL, and nothing is written; otherwise the call is exactly commit_cas.
CREATE FUNCTION {sch}.commit_cas_if_basis(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text,
    p_expected_version bigint,
    p_content_hash text,
    p_commit_token text,
    p_size_tokens bigint,
    p_basis_ids text[],
    p_basis_versions bigint[],
    OUT outcome text,
    OUT current_version bigint,
    OUT captured_generation bigint,
    OUT owner_gen bigint,
    OUT invalidated text[],
    OUT artifact_name text,
    OUT artifact_size_tokens bigint,
    OUT moved_ids text[],
    OUT moved_versions bigint[]
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    IF p_expected_version IS NULL OR p_basis_versions IS NULL
       OR array_position(p_basis_versions, NULL) IS NOT NULL
       OR cardinality(p_basis_versions) IS DISTINCT FROM cardinality(p_basis_ids) THEN
        RAISE EXCEPTION 'ccs: no expected version for artifact % or a member of its basis', p_artifact_id
            USING ERRCODE = '{null_comparand}';
    END IF;
    PERFORM 1 FROM (
        SELECT n.artifact_id FROM anchor n
        WHERE n.tenant_id = p_tenant_id AND n.artifact_id = ANY(p_basis_ids || p_artifact_id)
        ORDER BY n.artifact_id COLLATE "C"
        FOR UPDATE
    ) locked;
    SELECT array_agg(b.id ORDER BY b.id COLLATE "C"), array_agg(a.version ORDER BY b.id COLLATE "C")
        INTO moved_ids, moved_versions
        FROM unnest(p_basis_ids, p_basis_versions) AS b(id, expected)
        LEFT JOIN anchor n ON n.tenant_id = p_tenant_id AND n.artifact_id = b.id
        LEFT JOIN artifacts a
          ON n.artifact_id IS NOT NULL AND a.tenant_id = p_tenant_id AND a.artifact_id = b.id
        WHERE a.version IS DISTINCT FROM b.expected;
    IF moved_ids IS NOT NULL THEN
        outcome := '{basis_moved}'; RETURN;
    END IF;
    SELECT c.outcome, c.current_version, c.captured_generation, c.owner_gen, c.invalidated,
           c.artifact_name, c.artifact_size_tokens
        INTO outcome, current_version, captured_generation, owner_gen, invalidated,
             artifact_name, artifact_size_tokens
        FROM {sch}.{arbitration_fn_name}(
            p_tenant_id, p_artifact_id, p_agent, p_expected_version, p_content_hash, p_commit_token, p_size_tokens
        ) c;
END;
$ccs$;

-- Commit several artifacts at once, all or none. Every member's anchor is
-- taken first, in one order every batch shares, so two batches over the same
-- artifacts never deadlock; a missing member is a loud error before anything
-- is decided. Each member is then decided from its own read, in the same order
-- of legs as commit_cas: corruption on any member ends the call at once, and
-- any refused member refuses the batch, returning every refused member with
-- its pair and writing nothing. Otherwise every member takes a won commit's
-- writes. No member write adds a writer, so the call opens no subtransaction.
CREATE FUNCTION {sch}.commit_all(
    p_tenant_id text,
    p_agent text,
    p_artifact_ids text[],
    p_expected_versions bigint[],
    p_content_hashes text[],
    p_size_tokens bigint[],
    p_commit_tokens text[]
)
RETURNS TABLE (
    member text,
    outcome text,
    current_version bigint,
    captured_generation bigint,
    owner_gen bigint,
    invalidated text[],
    artifact_name text,
    artifact_size_tokens bigint
)
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_order int[];
    v_i int;
    v_versions bigint[];
    v_version bigint;
    v_refused boolean := false;
BEGIN
    -- A comparison with NULL is never true, so a member without an expected
    -- version would pass both version checks; refuse the batch first.
    IF p_expected_versions IS NULL OR array_position(p_expected_versions, NULL) IS NOT NULL
       OR cardinality(p_expected_versions) IS DISTINCT FROM cardinality(p_artifact_ids) THEN
        RAISE EXCEPTION 'ccs: no expected version for a member of the batch'
            USING ERRCODE = '{null_comparand}';
    END IF;
    -- A member named twice would be decided twice at one version and then
    -- moved twice; refuse the batch first.
    IF cardinality(p_artifact_ids) <> (SELECT count(*) FROM (SELECT DISTINCT unnest(p_artifact_ids)) d) THEN
        RAISE EXCEPTION 'ccs: an artifact is named twice in the batch'
            USING ERRCODE = '{duplicate_member}';
    END IF;
    SELECT array_agg(i ORDER BY p_artifact_ids[i] COLLATE "C") INTO v_order
        FROM generate_subscripts(p_artifact_ids, 1) AS i;
    FOREACH v_i IN ARRAY v_order LOOP
        UPDATE anchor SET forced_writes = forced_writes + 1
            WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_ids[v_i];
        IF NOT FOUND THEN
            RAISE EXCEPTION 'ccs: no anchor row for artifact %', p_artifact_ids[v_i]
                USING ERRCODE = '{missing_artifact}';
        END IF;
    END LOOP;

    FOREACH v_i IN ARRAY v_order LOOP
        member := p_artifact_ids[v_i];
        SELECT a.version, a.owner_generation, s.read_generation
            INTO STRICT current_version, owner_gen, captured_generation
            FROM artifacts a
            LEFT JOIN agent_states s
              ON s.tenant_id = a.tenant_id AND s.artifact_id = a.artifact_id AND s.agent = p_agent
            WHERE a.tenant_id = p_tenant_id AND a.artifact_id = member;
        outcome := NULL;
        IF p_expected_versions[v_i] > current_version THEN
            outcome := '{corruption}';
            RETURN NEXT;
            RETURN;
        ELSIF p_expected_versions[v_i] < current_version THEN
            outcome := '{version_mismatch}';
        ELSIF EXISTS (
            SELECT 1 FROM agent_states h
            WHERE h.tenant_id = p_tenant_id AND h.artifact_id = member
              AND h.agent <> p_agent AND h.state IN {holder_states}
        ) THEN
            outcome := '{other_holder}';
        ELSIF captured_generation IS NOT NULL AND captured_generation < owner_gen THEN
            outcome := '{stale_read_generation}';
        END IF;
        IF outcome IS NOT NULL THEN
            v_refused := true;
            RETURN NEXT;
        END IF;
        v_versions[v_i] := current_version;
    END LOOP;
    IF v_refused THEN
        RETURN;
    END IF;

    FOREACH v_i IN ARRAY v_order LOOP
        member := p_artifact_ids[v_i];
        v_version := v_versions[v_i];
        {member_win_writes}
        outcome := '{win}';
        current_version := v_version + 1;
        captured_generation := NULL;
        owner_gen := NULL;
        RETURN NEXT;
    END LOOP;
END;
$ccs$;

-- The only sanctioned way to change an agent's stable state: the anchor
-- forced write, then every rule a transition carries, decided from the row
-- read under that lock. The caller passes what its trigger means (whether
-- leaving MODIFIED or EXCLUSIVE moves the owner generation, records a sweep
-- reclaim, captures a read claim, or is a commit's own promotion) and the
-- function applies it to the state it finds:
--   * leaving MODIFIED or EXCLUSIVE moves the owner generation when the
--     trigger says so, and a sweep reclaim to INVALID records its cause;
--   * taking MODIFIED or EXCLUSIVE, or a read claim from outside them,
--     captures the owner generation as the agent's claim; nothing else
--     touches the claim;
--   * taking MODIFIED or EXCLUSIVE records the grant tick and clears the
--     reclaim cause; leaving them drops the tick;
--   * any state but INVALID, when observed, records the version seen.
-- Returns win, other_holder (another agent holds the artifact for writing;
-- it is never demoted) or not_held (a commit's promotion of an agent that no
-- longer holds the artifact for writing), with the claim and owner generation
-- it decided on.
CREATE FUNCTION {sch}.{transition_fn}(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text,
    p_state text,
    p_trigger text DEFAULT 'unknown',
    p_tick bigint DEFAULT 0,
    p_bumps_epoch boolean DEFAULT false,
    p_reclaims boolean DEFAULT false,
    p_captures_claim boolean DEFAULT false,
    p_promotes_commit boolean DEFAULT false,
    p_observed boolean DEFAULT true,
    OUT outcome text,
    OUT holder text,
    OUT captured_generation bigint,
    OUT owner_gen bigint
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_version bigint;
    v_prior text;
    v_prior_granted bigint;
    v_prior_trigger text;
    v_prior_tick bigint;
    v_prior_observed bigint;
    v_prev_me boolean;
    v_new_me boolean;
    v_granted bigint;
    v_reclaim_trigger text;
    v_reclaim_tick bigint;
    v_observed bigint;
    v_constraint text;
BEGIN
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: no anchor row for artifact %', p_artifact_id
            USING ERRCODE = '{missing_artifact}';
    END IF;

    SELECT a.version, a.owner_generation, s.state, s.read_generation, s.granted_at_tick,
           s.last_reclaim_trigger, s.last_reclaim_tick, s.last_observed_version
        INTO STRICT v_version, owner_gen, v_prior, captured_generation, v_prior_granted,
             v_prior_trigger, v_prior_tick, v_prior_observed
        FROM artifacts a
        LEFT JOIN agent_states s
          ON s.tenant_id = a.tenant_id AND s.artifact_id = a.artifact_id AND s.agent = p_agent
        WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;
    v_prev_me := coalesce(v_prior IN {holder_states}, false);
    v_new_me := p_state IN {holder_states};

    -- A commit promotes its committer only while the committer still holds
    -- the artifact for writing: a peer that revoked or downgraded the grant in
    -- between, or a caller that never held it, is refused.
    IF p_promotes_commit AND v_new_me AND NOT v_prev_me THEN
        outcome := '{not_held}'; RETURN;
    END IF;

    IF v_prev_me AND NOT v_new_me AND p_bumps_epoch THEN
        UPDATE artifacts a SET owner_generation = a.owner_generation + 1
            WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id
            RETURNING a.owner_generation INTO owner_gen;
    END IF;
    IF (v_new_me AND NOT v_prev_me) OR (p_captures_claim AND p_state <> 'INVALID' AND NOT v_prev_me) THEN
        captured_generation := owner_gen;
    END IF;
    v_granted := CASE WHEN v_new_me AND NOT v_prev_me THEN p_tick
                      WHEN v_prev_me AND NOT v_new_me THEN NULL
                      ELSE v_prior_granted END;
    v_reclaim_trigger := CASE WHEN v_new_me AND NOT v_prev_me THEN NULL
                              WHEN v_prev_me AND p_state = 'INVALID' AND p_reclaims THEN p_trigger
                              ELSE v_prior_trigger END;
    v_reclaim_tick := CASE WHEN v_new_me AND NOT v_prev_me THEN NULL
                           WHEN v_prev_me AND p_state = 'INVALID' AND p_reclaims THEN p_tick
                           ELSE v_prior_tick END;
    v_observed := CASE WHEN p_state <> 'INVALID' AND p_observed THEN v_version ELSE v_prior_observed END;

    -- Only a MODIFIED or EXCLUSIVE state can violate the one-writer index, so
    -- only those pay for the block, which Postgres runs as a subtransaction.
    -- Such a transition never moved the owner generation above.
    IF v_new_me THEN
        BEGIN
            {upsert_trapped}
        {transition_trap}
        END;
    ELSE
        {upsert}
    END IF;
    outcome := '{win}';
END;
$ccs$;

-- The pessimistic persist: write the artifact as given, after the fence and
-- the holder check a concurrent writer on another host could otherwise slip
-- past. With a fence agent, a present claim behind the owner generation is
-- refused first (stale_read_generation), then an agent whose grant another
-- writer revoked (not_held: its row is INVALID); an agent with no row is
-- admitted, as the fence admits an absent claim. Without one, the write is
-- unconditional. A missing artifact is a loud error either way.
CREATE FUNCTION {sch}.set_artifact_and_content(
    p_tenant_id text,
    p_artifact_id text,
    p_fence_agent text,
    p_name text,
    p_version bigint,
    p_content_hash text,
    p_size_tokens bigint,
    p_last_writer text,
    p_commit_token text,
    OUT outcome text,
    OUT captured_generation bigint,
    OUT owner_gen bigint
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_state text;
BEGIN
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: no anchor row for artifact %', p_artifact_id
            USING ERRCODE = '{missing_artifact}';
    END IF;
    SELECT a.owner_generation, s.state, s.read_generation
        INTO STRICT owner_gen, v_state, captured_generation
        FROM artifacts a
        LEFT JOIN agent_states s
          ON s.tenant_id = a.tenant_id AND s.artifact_id = a.artifact_id AND s.agent = p_fence_agent
        WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;
    IF p_fence_agent IS NOT NULL THEN
        IF captured_generation IS NOT NULL AND captured_generation < owner_gen THEN
            outcome := '{stale_read_generation}'; RETURN;
        END IF;
        IF v_state = 'INVALID' THEN
            outcome := '{not_held}'; RETURN;
        END IF;
    END IF;
    UPDATE artifacts a
        SET name = p_name,
            version = p_version,
            content_hash = p_content_hash,
            size_tokens = p_size_tokens,
            last_writer_id = p_last_writer,
            commit_token = p_commit_token,
            updated_at = now()
        WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;
    INSERT INTO commit_tokens AS t (tenant_id, artifact_id, commit_token, won_version)
        SELECT p_tenant_id, p_artifact_id, p_commit_token, p_version WHERE p_commit_token IS NOT NULL
        ON CONFLICT (tenant_id, artifact_id, commit_token) DO UPDATE SET won_version = excluded.won_version;
    outcome := '{win}';
END;
$ccs$;

-- Pin a session's cut and bind its owner, together or not at all. Every
-- version is read in one statement, so the cut is one consistent snapshot of
-- committed writes, a batch included, and the pins are written from exactly
-- those values. No anchor is taken: nothing here writes an artifact. An
-- artifact exists when its anchor does, as for every other function, so the
-- reserved sentinel key reads as missing. Any missing id returns the lowest
-- one and writes nothing. It takes the session's lock first, the one a release
-- takes, so a release never runs between its writes.
CREATE FUNCTION {sch}.capture_version_vector(
    p_tenant_id text,
    p_session_key text,
    p_artifact_ids text[],
    p_owner text,
    p_created_at_tick bigint,
    OUT missing text,
    OUT cut_ids text[],
    OUT cut_versions bigint[]
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    {lock_session_by_key}
    SELECT array_agg(w.id ORDER BY w.id COLLATE "C"),
           array_agg(a.version ORDER BY w.id COLLATE "C"),
           min(w.id COLLATE "C") FILTER (WHERE a.version IS NULL)
        INTO cut_ids, cut_versions, missing
        FROM (SELECT DISTINCT unnest(p_artifact_ids) AS id) w
        LEFT JOIN anchor n ON n.tenant_id = p_tenant_id AND n.artifact_id = w.id
        LEFT JOIN artifacts a
          ON n.artifact_id IS NOT NULL AND a.tenant_id = p_tenant_id AND a.artifact_id = w.id;
    IF missing IS NOT NULL THEN
        cut_ids := NULL;
        cut_versions := NULL;
        RETURN;
    END IF;
    INSERT INTO session_pins AS p (tenant_id, session_key, artifact_id, version)
        SELECT p_tenant_id, p_session_key, c.id, c.version
        FROM unnest(cut_ids, cut_versions) AS c(id, version)
        ORDER BY c.id COLLATE "C"
        ON CONFLICT (tenant_id, session_key, artifact_id) DO UPDATE SET version = excluded.version;
    IF p_owner IS NOT NULL THEN
        INSERT INTO session_meta AS m (tenant_id, session_key, owner, created_at_tick)
            VALUES (p_tenant_id, p_session_key, p_owner, coalesce(p_created_at_tick, 0))
            ON CONFLICT (tenant_id, session_key) DO UPDATE
                SET owner = excluded.owner, created_at_tick = excluded.created_at_tick;
    END IF;
END;
$ccs$;

-- Read one session's pins or its owner. The role cannot read the session
-- tables, so it learns a session's rows only by naming its key; nothing here
-- lists keys.
CREATE FUNCTION {sch}.session_cut(
    p_tenant_id text,
    p_session_key text
)
RETURNS TABLE (artifact_id text, version bigint)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
    SELECT p.artifact_id, p.version FROM session_pins p
        WHERE p.tenant_id = p_tenant_id AND p.session_key = p_session_key
$ccs$;

CREATE FUNCTION {sch}.session_owner(
    p_tenant_id text,
    p_session_key text
)
RETURNS TABLE (owner text, created_at_tick bigint)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
    SELECT m.owner, m.created_at_tick FROM session_meta m
        WHERE m.tenant_id = p_tenant_id AND m.session_key = p_session_key
$ccs$;

-- The sweep's view of a tenant's sessions: each owner row's reap handle,
-- owner and creation tick, and how many there are. A handle releases a
-- session; it reads nothing.
CREATE FUNCTION {sch}.session_handles(
    p_tenant_id text
)
RETURNS TABLE (reap_handle text, owner text, created_at_tick bigint)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
    SELECT m.reap_handle, m.owner, m.created_at_tick FROM session_meta m
        WHERE m.tenant_id = p_tenant_id
        ORDER BY m.reap_handle COLLATE "C"
$ccs$;

CREATE FUNCTION {sch}.session_total(
    p_tenant_id text
)
RETURNS bigint
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
    SELECT count(*) FROM session_meta m WHERE m.tenant_id = p_tenant_id
$ccs$;

-- Drop a session's pins and its owner row together, by its reap handle. A
-- handle that names nothing changes nothing. Under the session's lock, a
-- capture in flight lands first and its rows go too.
CREATE FUNCTION {sch}.release_session(
    p_tenant_id text,
    p_reap_handle text
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    {lock_session_by_handle}
    DELETE FROM session_pins p WHERE p.tenant_id = p_tenant_id AND p.reap_handle = p_reap_handle;
    DELETE FROM session_meta m WHERE m.tenant_id = p_tenant_id AND m.reap_handle = p_reap_handle;
END;
$ccs$;

-- Mark or clear an agent's in-flight transient state, in the same lock chain.
-- Marking creates an INVALID row when the agent has none; a missing artifact
-- is a loud error. Clearing a missing artifact or row changes nothing.
CREATE FUNCTION {sch}.set_agent_transient(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text,
    p_transient text,
    p_tick bigint
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: no anchor row for artifact %', p_artifact_id
            USING ERRCODE = '{missing_artifact}';
    END IF;
    INSERT INTO agent_states AS s (tenant_id, artifact_id, agent, state, transient_state, transient_tick)
        VALUES (p_tenant_id, p_artifact_id, p_agent, 'INVALID', p_transient, p_tick)
        ON CONFLICT (tenant_id, artifact_id, agent) DO UPDATE
            SET transient_state = excluded.transient_state, transient_tick = excluded.transient_tick;
END;
$ccs$;

CREATE FUNCTION {sch}.clear_agent_transient(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    UPDATE agent_states s SET transient_state = NULL, transient_tick = NULL
        WHERE s.tenant_id = p_tenant_id AND s.artifact_id = p_artifact_id AND s.agent = p_agent;
END;
$ccs$;

-- Write a checkpoint's header and every member, all or none. Both arrive as
-- jsonb and are read through the tables' own row types. A duplicate id or
-- member path refuses the whole manifest.
CREATE FUNCTION {sch}.create_checkpoint(
    p_tenant_id text,
    p_header jsonb,
    p_members jsonb
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    INSERT INTO workspace_checkpoints (tenant_id, checkpoint_id, name, owner, created_at, created_at_tick,
                                       window_min, window_max, restore_status, restore_updated_at,
                                       pin_refcount, receiver)
        SELECT p_tenant_id, h.checkpoint_id, h.name, h.owner, h.created_at, h.created_at_tick,
               h.window_min, h.window_max, h.restore_status, h.restore_updated_at, h.pin_refcount, h.receiver
        FROM jsonb_populate_record(NULL::workspace_checkpoints, p_header) h;
    INSERT INTO workspace_checkpoint_members (tenant_id, checkpoint_id, member_path, artifact_id, native_token,
                                              fingerprint, captured_at, absent, dirty_during_window,
                                              arbitration_tier, restore_tier, pin_state, restore_outcome,
                                              deleted_at_restore)
        SELECT p_tenant_id, p_header->>'checkpoint_id', m.member_path, m.artifact_id, m.native_token,
               m.fingerprint, m.captured_at, m.absent, m.dirty_during_window, m.arbitration_tier,
               m.restore_tier, m.pin_state, m.restore_outcome, m.deleted_at_restore
        FROM jsonb_populate_recordset(NULL::workspace_checkpoint_members, p_members) m;
EXCEPTION WHEN unique_violation THEN
    RAISE EXCEPTION 'ccs: duplicate checkpoint or member path'
        USING ERRCODE = '{duplicate_checkpoint}';
END;
$ccs$;

-- A checkpoint's restore labels, each one statement that reports whether a
-- row matched.
CREATE FUNCTION {sch}.set_checkpoint_restore_status(
    p_tenant_id text,
    p_checkpoint_id text,
    p_status text,
    p_updated_at double precision
)
RETURNS boolean
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    UPDATE workspace_checkpoints c SET restore_status = p_status, restore_updated_at = p_updated_at
        WHERE c.tenant_id = p_tenant_id AND c.checkpoint_id = p_checkpoint_id;
    RETURN FOUND;
END;
$ccs$;

CREATE FUNCTION {sch}.set_checkpoint_member_restore(
    p_tenant_id text,
    p_checkpoint_id text,
    p_member_path text,
    p_restore_outcome text,
    p_deleted_at_restore double precision
)
RETURNS boolean
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    UPDATE workspace_checkpoint_members m
        SET restore_outcome = p_restore_outcome, deleted_at_restore = p_deleted_at_restore
        WHERE m.tenant_id = p_tenant_id AND m.checkpoint_id = p_checkpoint_id AND m.member_path = p_member_path;
    RETURN FOUND;
END;
$ccs$;

-- A member's pin state; a NULL restore tier leaves the tier as it was.
CREATE FUNCTION {sch}.set_checkpoint_member_pin(
    p_tenant_id text,
    p_checkpoint_id text,
    p_member_path text,
    p_pin_state text,
    p_restore_tier text
)
RETURNS boolean
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    UPDATE workspace_checkpoint_members m
        SET pin_state = p_pin_state, restore_tier = coalesce(p_restore_tier, m.restore_tier)
        WHERE m.tenant_id = p_tenant_id AND m.checkpoint_id = p_checkpoint_id AND m.member_path = p_member_path;
    RETURN FOUND;
END;
$ccs$;

-- Add a delta to a checkpoint's pin refcount under its row lock. Returns win
-- with the new count, missing, or negative with the count left unchanged.
CREATE FUNCTION {sch}.adjust_checkpoint_pin_refcount(
    p_tenant_id text,
    p_checkpoint_id text,
    p_delta bigint,
    OUT outcome text,
    OUT current_count bigint
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    SELECT c.pin_refcount INTO current_count FROM workspace_checkpoints c
        WHERE c.tenant_id = p_tenant_id AND c.checkpoint_id = p_checkpoint_id
        FOR UPDATE;
    IF NOT FOUND THEN
        outcome := '{missing}'; RETURN;
    END IF;
    IF current_count + p_delta < 0 THEN
        outcome := '{negative}'; RETURN;
    END IF;
    UPDATE workspace_checkpoints c SET pin_refcount = c.pin_refcount + p_delta
        WHERE c.tenant_id = p_tenant_id AND c.checkpoint_id = p_checkpoint_id
        RETURNING c.pin_refcount INTO current_count;
    outcome := '{win}';
END;
$ccs$;

-- First claim wins: one conditional update sets the holder only where none is
-- set. When it matches nothing, a fresh statement reads the holder that won,
-- or NULL when the checkpoint does not exist.
CREATE FUNCTION {sch}.claim_checkpoint_registration(
    p_tenant_id text,
    p_checkpoint_id text,
    p_controller text,
    OUT holder text,
    OUT newly_claimed boolean
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    UPDATE workspace_checkpoints c SET registered_by = p_controller
        WHERE c.tenant_id = p_tenant_id AND c.checkpoint_id = p_checkpoint_id AND c.registered_by IS NULL
        RETURNING c.registered_by INTO holder;
    newly_claimed := FOUND;
    IF NOT newly_claimed THEN
        SELECT c.registered_by INTO holder FROM workspace_checkpoints c
            WHERE c.tenant_id = p_tenant_id AND c.checkpoint_id = p_checkpoint_id;
    END IF;
END;
$ccs$;

-- What a transfer decides on, one entry per requested path in request order:
-- the artifact's version (NULL when it has no anchor), its transfer record,
-- the presented holder's state, and whether another agent holds the path for
-- writing; and whether the successor holds a grant row anywhere in the
-- tenant. The binding decides from this document and the apply below checks
-- it again under the anchors.
CREATE FUNCTION {sch}.transfer_paths(
    p_tenant_id text,
    p_artifact_ids text[],
    p_holders text[],
    p_successor text
)
RETURNS jsonb
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
    SELECT jsonb_build_object(
        'known', EXISTS (SELECT 1 FROM agent_states k WHERE k.tenant_id = p_tenant_id AND k.agent = p_successor),
        'paths', coalesce(jsonb_agg(jsonb_build_object(
            'version', a.version,
            'record', CASE WHEN t.artifact_id IS NULL THEN NULL ELSE to_jsonb(t) - 'tenant_id' END,
            'holder_state', h.state,
            'other_write_holder', EXISTS (
                SELECT 1 FROM agent_states o
                WHERE o.tenant_id = p_tenant_id AND o.artifact_id = w.id AND o.agent <> w.holder
                  AND o.state IN {holder_states}
            )
        ) ORDER BY w.ord), '[]'::jsonb)
    )
    FROM unnest(p_artifact_ids, p_holders) WITH ORDINALITY AS w(id, holder, ord)
    LEFT JOIN anchor n ON n.tenant_id = p_tenant_id AND n.artifact_id = w.id
    LEFT JOIN artifacts a ON n.artifact_id IS NOT NULL AND a.tenant_id = p_tenant_id AND a.artifact_id = w.id
    LEFT JOIN transfer_records t
      ON a.artifact_id IS NOT NULL AND t.tenant_id = p_tenant_id AND t.artifact_id = w.id
    LEFT JOIN agent_states h
      ON a.artifact_id IS NOT NULL AND h.tenant_id = p_tenant_id AND h.artifact_id = w.id AND h.agent = w.holder
$ccs$;

-- Apply a transfer the binding decided, only while the paths are as it saw
-- them. Every path's anchor takes a forced write first, in one shared order,
-- and a path with no anchor is skipped; the paths are then read again in a
-- fresh statement. If that read differs from the one decided on, nothing is
-- written and the fresh read comes back for a new decision. Otherwise every
-- record is upserted and every moved holder goes INVALID through the grant
-- transition, under the handoff trigger. A write or move outside the
-- request's paths is refused.
CREATE FUNCTION {sch}.transfer_grants(
    p_tenant_id text,
    p_artifact_ids text[],
    p_holders text[],
    p_successor text,
    p_seen jsonb,
    p_writes jsonb,
    p_moves text[],
    p_tick bigint,
    p_bumps_epoch boolean,
    OUT outcome text,
    OUT views text
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_id text;
    v_fresh jsonb;
BEGIN
    IF EXISTS (SELECT 1 FROM jsonb_array_elements(p_writes) r WHERE NOT (r->>'artifact_id' = ANY(p_artifact_ids)))
       OR EXISTS (SELECT 1 FROM unnest(p_moves) m(id) WHERE NOT (m.id = ANY(p_artifact_ids))) THEN
        RAISE EXCEPTION 'ccs: a transfer writes a path the request does not name'
            USING ERRCODE = '{outside_request}';
    END IF;
    FOR v_id IN SELECT u.id FROM unnest(p_artifact_ids) u(id) ORDER BY u.id COLLATE "C" LOOP
        UPDATE anchor SET forced_writes = forced_writes + 1
            WHERE tenant_id = p_tenant_id AND artifact_id = v_id;
    END LOOP;
    v_fresh := transfer_paths(p_tenant_id, p_artifact_ids, p_holders, p_successor);
    IF v_fresh IS DISTINCT FROM p_seen THEN
        outcome := '{moved}'; views := v_fresh::text; RETURN;
    END IF;
    INSERT INTO transfer_records AS t (tenant_id, artifact_id, giver, holder, successor, version_at_transfer,
                                       hold_shape, cause, superseded_successor, status, counterparty,
                                       created_at, updated_at)
        SELECT p_tenant_id, r.artifact_id, r.giver, r.holder, r.successor, r.version_at_transfer, r.hold_shape,
               r.cause, r.superseded_successor, r.status, r.counterparty, r.created_at, r.updated_at
        FROM jsonb_populate_recordset(NULL::transfer_records, p_writes) r
        ON CONFLICT (tenant_id, artifact_id) DO UPDATE
            SET giver = excluded.giver, holder = excluded.holder, successor = excluded.successor,
                version_at_transfer = excluded.version_at_transfer, hold_shape = excluded.hold_shape,
                cause = excluded.cause, superseded_successor = excluded.superseded_successor,
                status = excluded.status, counterparty = excluded.counterparty,
                created_at = excluded.created_at, updated_at = excluded.updated_at;
    PERFORM {transition_fn}(p_tenant_id, m.id, p_holders[array_position(p_artifact_ids, m.id)], 'INVALID',
                            '{handoff}', p_tick, p_bumps_epoch, false, false, false, true)
        FROM unnest(p_moves) m(id);
    outcome := '{win}';
END;
$ccs$;

-- Relabel a path's record, after the path's anchor, so a label never changes
-- between a transfer's decision and its write. Returns whether a record was
-- there to relabel.
CREATE FUNCTION {sch}.set_transfer_status(
    p_tenant_id text,
    p_artifact_id text,
    p_status text,
    p_counterparty text,
    p_updated_at double precision
)
RETURNS boolean
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    UPDATE transfer_records t SET status = p_status, counterparty = p_counterparty, updated_at = p_updated_at
        WHERE t.tenant_id = p_tenant_id AND t.artifact_id = p_artifact_id;
    RETURN FOUND;
END;
$ccs$;

-- Delete every record that is not live and is older than the cutoff, aged
-- from the later of its own update and its artifact's. A record is live while
-- its artifact's version equals the version at transfer and its status is not
-- one that ends it. Returns how many went.
CREATE FUNCTION {sch}.evict_transfer_records(
    p_tenant_id text,
    p_cutoff double precision
)
RETURNS integer
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_count integer;
BEGIN
    DELETE FROM transfer_records t USING artifacts a
        WHERE t.tenant_id = p_tenant_id AND a.tenant_id = t.tenant_id AND a.artifact_id = t.artifact_id
          AND NOT (a.version = t.version_at_transfer AND t.status NOT IN {ended_statuses})
          AND greatest(t.updated_at, extract(epoch FROM a.updated_at)::double precision) < p_cutoff;
    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END;
$ccs$;

-- The version of this script, so a binding can refuse a store it was not
-- written for.
CREATE FUNCTION {version_sig}
RETURNS integer
LANGUAGE sql
IMMUTABLE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$ SELECT {schema_version} $ccs$;

-- Revoke and grant in the same transaction as the CREATE, so PUBLIC never
-- has an EXECUTE window.
{revokes}"""

# The server mints the id once, so the two rows can be compared and the
# rendered script stays the same on every call.
_SENTINEL_DDL = """\
-- The store-incarnation sentinel: one id, minted by the server, on an
-- artifacts row and an agent_states row at a reserved key. A wiped or
-- re-provisioned store carries a different id. The key has no anchor row, so
-- no function can change these rows.
INSERT INTO {sch}.artifacts (tenant_id, artifact_id, name, version, owner_generation, content_hash, commit_token)
    VALUES ('{tenant}', '{artifact}', '{artifact}', 0, 0, NULL, pg_catalog.gen_random_uuid()::text);
INSERT INTO {sch}.agent_states (tenant_id, artifact_id, agent, state, read_generation)
    SELECT tenant_id, artifact_id, commit_token, 'INVALID', NULL
    FROM {sch}.artifacts
    WHERE tenant_id = '{tenant}' AND artifact_id = '{artifact}';"""

_GRANTS_DDL = """\
{executes}
GRANT SELECT ON {readable_tables} TO {role};
GRANT USAGE ON SCHEMA {sch} TO {role};"""

_HEADER = """\
-- The coordinator's Postgres binding schema. Apply this script as one batch
-- with no parameters: a single execute, or
-- psql -v ON_ERROR_STOP=1 --single-transaction -f <file>. Never split it.
-- A connection with autocommit off must commit afterwards. Preconditions: the
-- schema does not exist, the role exists, the provisioning user holds CREATE
-- on the database, and no default privileges or event triggers grant on the
-- schema, tables or functions it creates."""


def _one_writer_trap(deny: str, indent: int) -> str:
    """The trap for a placeholder ``indent`` spaces in, ending in ``deny``."""
    first, *rest = _ONE_WRITER_TRAP_SQL.format(deny=deny).splitlines()
    return "\n".join([first, *(" " * indent + line for line in rest)])


def _win_writes(artifact: str, values: str, indent: int) -> str:
    """The won commit's writes for one artifact variable, given the content
    hash, commit token, size and deciding version variables, in that order."""
    content_hash, commit_token, size_tokens, version = (name.strip() for name in values.split(","))
    sql = _WIN_WRITES_SQL.format(
        artifact=artifact,
        content_hash=content_hash,
        commit_token=commit_token,
        size_tokens=size_tokens,
        version=version,
        holder_states=_HOLDER_STATES_SQL,
    )
    return _indented(sql, indent)


def _arbitration_fn_ddl(sch: str, fn_name: str, grant_leg: str) -> str:
    """One template for the real arbitration function and any variant of it
    that a test builds by replacing the grant leg."""
    _validate_identifier(fn_name)
    return _ARBITRATION_FN_DDL.format(
        sch=sch,
        fn_name=fn_name,
        grant_leg=grant_leg,
        win_writes=_win_writes("p_artifact_id", "p_content_hash, p_commit_token, p_size_tokens, v_version", 4),
        missing_artifact=MISSING_ARTIFACT_SQLSTATE,
        null_comparand=NULL_COMPARAND_SQLSTATE,
        **_OUTCOME_FIELDS,
    )


def _signatures(sch: str) -> list[str]:
    """Every function the script creates, as REVOKE and GRANT name it."""
    return [
        f"{sch}.{ARBITRATION_FUNCTION}({_ARBITRATION_ARG_TYPES})",
        f"{sch}.commit_cas_if_basis({_BASIS_ARG_TYPES})",
        f"{sch}.commit_all({_COMMIT_ALL_ARG_TYPES})",
        f"{sch}.{GRANT_TRANSITION_FUNCTION}({_TRANSITION_ARG_TYPES})",
        f"{sch}.set_artifact_and_content({_PERSIST_ARG_TYPES})",
        f"{sch}.capture_version_vector({_CAPTURE_ARG_TYPES})",
        f"{sch}.session_cut({_SESSION_READ_ARG_TYPES})",
        f"{sch}.session_owner({_SESSION_READ_ARG_TYPES})",
        f"{sch}.session_handles({_SESSION_LIST_ARG_TYPES})",
        f"{sch}.session_total({_SESSION_LIST_ARG_TYPES})",
        f"{sch}.release_session({_SESSION_READ_ARG_TYPES})",
        f"{sch}.create_checkpoint({_CREATE_CHECKPOINT_ARG_TYPES})",
        f"{sch}.set_checkpoint_restore_status({_CHECKPOINT_STATUS_ARG_TYPES})",
        f"{sch}.set_checkpoint_member_restore({_MEMBER_RESTORE_ARG_TYPES})",
        f"{sch}.set_checkpoint_member_pin({_MEMBER_PIN_ARG_TYPES})",
        f"{sch}.adjust_checkpoint_pin_refcount({_REFCOUNT_ARG_TYPES})",
        f"{sch}.claim_checkpoint_registration({_CLAIM_ARG_TYPES})",
        f"{sch}.transfer_paths({_TRANSFER_PATHS_ARG_TYPES})",
        f"{sch}.transfer_grants({_TRANSFER_ARG_TYPES})",
        f"{sch}.set_transfer_status({_TRANSFER_STATUS_ARG_TYPES})",
        f"{sch}.evict_transfer_records({_EVICT_ARG_TYPES})",
        f"{sch}.set_agent_transient({_SET_TRANSIENT_ARG_TYPES})",
        f"{sch}.clear_agent_transient({_CLEAR_TRANSIENT_ARG_TYPES})",
        _SCHEMA_VERSION_SIG.format(sch=sch),
    ]


def _indented(sql: str, indent: int) -> str:
    """``sql`` for a placeholder ``indent`` spaces in."""
    first, *rest = sql.splitlines()
    return "\n".join([first, *(" " * indent + line for line in rest)])


def _transition_deny() -> str:
    """The trap's deny: name the holder the index met, then refuse."""
    return (
        "SELECT h.agent INTO holder FROM agent_states h WHERE h.tenant_id = p_tenant_id "
        f"AND h.artifact_id = p_artifact_id AND h.agent <> p_agent AND h.state IN {_HOLDER_STATES_SQL};\n"
        f"    outcome := '{OUTCOME_OTHER_HOLDER}'; RETURN;"
    )


# Every name the functions render that is the same in every schema: outcomes,
# private SQLSTATEs, triggers and fixed state lists.
_FUNCTION_FIELDS = {
    "transition_fn": GRANT_TRANSITION_FUNCTION,
    "arbitration_fn_name": ARBITRATION_FUNCTION,
    "corruption": OUTCOME_CORRUPTION,
    "basis_moved": OUTCOME_BASIS_MOVED,
    "version_mismatch": OUTCOME_VERSION_MISMATCH,
    "other_holder": OUTCOME_OTHER_HOLDER,
    "win": OUTCOME_WIN,
    "not_held": OUTCOME_NOT_HELD,
    "stale_read_generation": OUTCOME_STALE_READ_GENERATION,
    "missing": OUTCOME_MISSING,
    "negative": OUTCOME_NEGATIVE,
    "moved": OUTCOME_MOVED,
    "null_comparand": NULL_COMPARAND_SQLSTATE,
    "duplicate_member": DUPLICATE_MEMBER_SQLSTATE,
    "duplicate_checkpoint": DUPLICATE_CHECKPOINT_SQLSTATE,
    "outside_request": OUTSIDE_REQUEST_SQLSTATE,
    "missing_artifact": MISSING_ARTIFACT_SQLSTATE,
    "handoff": HANDOFF_TRIGGER,
    "ended_statuses": _sql_quoted(sorted(TRANSFER_ENDED_STATUSES)),
    "holder_states": _HOLDER_STATES_SQL,
    "schema_version": SCHEMA_VERSION,
    "lock_session_by_key": _session_lock(_handle_of("p_session_key")),
    "lock_session_by_handle": _session_lock("p_reap_handle"),
}


def _render_functions(sch: str, signatures: list[str]) -> str:
    """Every function, then the REVOKEs that close PUBLIC's EXECUTE on them."""
    return _FUNCTIONS_DDL.format(
        sch=sch,
        arbitration_fn=_arbitration_fn_ddl(sch, ARBITRATION_FUNCTION, _GRANT_LEG_SQL),
        transition_trap=_one_writer_trap(_transition_deny(), 8),
        upsert_trapped=_indented(_STATE_UPSERT_SQL, 12),
        upsert=_indented(_STATE_UPSERT_SQL, 8),
        member_win_writes=_win_writes(
            "member", "p_content_hashes[v_i], p_commit_tokens[v_i], p_size_tokens[v_i], v_version", 8
        ),
        version_sig=signatures[-1],
        revokes="\n".join(f"REVOKE ALL ON FUNCTION {sig} FROM PUBLIC;" for sig in signatures),
        **_FUNCTION_FIELDS,
    )


def _render_tables(sch: str) -> str:
    return _SCHEMA_DDL.format(
        sch=sch,
        states=_STATES_SQL,
        transient_states=_TRANSIENT_STATES_SQL,
        one_writer_index=_ONE_WRITER_INDEX,
        holder_states=_HOLDER_STATES_SQL,
        sentinel_tenant=SENTINEL_TENANT_ID,
        reap_handle=_REAP_HANDLE_SQL,
        key_is_digest=_KEY_IS_DIGEST_SQL,
    )


def _render_grants(sch: str, role: str, signatures: list[str]) -> str:
    """EXECUTE on every function, SELECT on the readable tables, then USAGE."""
    readable = ", ".join(f"{sch}.{table}" for table in _READABLE_TABLES)
    grantee = _render_role(role)
    executes = "\n".join(f"GRANT EXECUTE ON FUNCTION {sig} TO {grantee};" for sig in signatures)
    return _GRANTS_DDL.format(sch=sch, role=grantee, readable_tables=readable, executes=executes)


def render_provisioning_sql(schema: str, role: str) -> str:
    """The binding schema for ``schema``, callable by ``role``, as one SQL
    script. Raises ValueError on an unsafe schema or role name."""
    sch = _validate_schema(schema)
    signatures = _signatures(sch)
    functions = _render_functions(sch, signatures)
    sentinel = _SENTINEL_DDL.format(sch=sch, tenant=SENTINEL_TENANT_ID, artifact=STORE_INCARNATION_ARTIFACT_ID)
    grants = _render_grants(sch, role, signatures)
    return f"{_HEADER}\n\n{_render_tables(sch)}\n{functions}\n\n{sentinel}\n\n{grants}"
