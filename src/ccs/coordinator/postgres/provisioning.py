# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The Postgres binding's provisioning schema, emitted as SQL text.

:func:`render_provisioning_sql` returns the schema the binding needs as one
script: the tables, the ``SECURITY DEFINER`` functions a binding calls
(``commit_cas``, ``commit_cas_if_basis``, ``commit_all``, ``set_agent_state``,
``set_artifact_and_content``, the transient pair, ``capture_version_vector``,
the session reads ``session_cut`` and ``session_owner``, the sweep's
``session_handles``, ``session_total`` and ``release_session``, the
checkpoint writes, the transfer-record functions, ``register_artifact``,
``remove_artifact`` and ``resolve_or_register``, ``bind_caller_principal``
and ``get_caller_principal``, ``record_heartbeat``,
``record_last_reclamation`` and ``forget_agent``,
``record_preemption_notice``, ``pop_preemption_notice``,
``pop_pending_notices`` and ``evict_stale_notices``, and
``record_detection_tick``, ``record_detection_uncoverable``,
``record_foreign_write`` and ``clear_detection_edges``, and the effect-record
functions ``effect_read``, ``effect_basis_view``, ``effect_begin_apply`` and
``effect_settle_apply``), the commit decision
``decide_commit_cas`` that ``commit_cas`` calls, and their privileges.
This module only emits text, as
:func:`ccs.adapters.coherent_row.provisioning_sql` does: it imports no
database driver and nothing in the library applies the script.

Applying the script. Send it whole, as one batch with no parameters: a single
``execute(script)``, or ``psql -v ON_ERROR_STOP=1 --single-transaction -f``.
Postgres runs a multi-statement batch as one implicit transaction, so a failure
anywhere leaves nothing behind and no function is visible before its privileges
are set. A connection with autocommit off must commit afterwards. Never split
the script, and never pass parameters: the driver would read the ``%`` in the
functions' error messages as placeholders. The script sets ``search_path`` to
``pg_catalog`` until its transaction ends, so a caller that keeps the
transaction open names a schema for whatever it runs next. Unlike a hand-run
script, it does not wrap itself in ``BEGIN`` and ``COMMIT``: an embedded
``COMMIT`` would end a caller's open transaction partway through, and after a
failed statement an embedded ``BEGIN`` would leave an autocommit connection
inside an aborted transaction. ``GRANT USAGE ON SCHEMA`` comes last, so even a
split apply lets no other role reach a function before its ``REVOKE``.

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
every function but the commit decision, SELECT on the artifact, agent-state,
commit-token, checkpoint, transfer-record, heartbeat, notice, foreign-write
detection and conflict-counter tables and USAGE on the schema, nothing more:
no write privilege on any table, so every change goes through a function, and
no CREATE in the schema, which would let it shadow a table inside the
functions' pinned ``search_path``. EXECUTE is the only authorization for a
change. Sessions are keyed by the SHA-256 of their
token, computed by the binding, so no token reaches the store and a key that
is not such a digest is refused. The session tables are not readable: a
session's pins and owner come back only from ``session_cut`` and
``session_owner``, which take its key. The sweep's enumeration lists each
session by its reap handle, the SHA-256 of its key, which releases the session
but reads nothing, so the role can list, count and release sessions but read
only one it can already name. The removed-name and retired-id tables are not
readable either: only the registration functions read them. Nor is the
caller-principal table: a principal comes back only from
``bind_caller_principal`` and ``get_caller_principal``, which take its
identity, and nothing lists identities. That is less than the session tables
get. A session is read only by naming its key, the digest of a secret token;
an identity is no secret, since an identity is the agent id of a session's
own writes and the role reads agent rows across tenants, and a bind of an
identity already bound returns the principal and mint nonce bound to it. So
any role holding EXECUTE can recover the principal and mint nonce of every
identity it names; the unreadable table stops only a table-wide read. Nor
is the effect-record table: a record comes back only from ``effect_read``,
which takes its key, and nothing lists keys. The
SELECT the role does hold is table-wide, across tenants. The tenant, agent and state a
caller passes are taken as given, never checked against the caller, so grant
EXECUTE only to the coordinator's own role.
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

Commits. ``commit_cas`` returns the answer of ``decide_commit_cas``, which
decides from one read taken under the anchor and returns that read's
generation pair with every outcome. A win moves the version, invalidates
every other agent holding a copy and leaves the committer SHARED, so it never
adds a writer and never meets the index. It refuses a missing expected
version with an error rather than skipping the version check. Only the
schema's owner may call ``decide_commit_cas``: every commit, a basis commit
included, reaches it through ``commit_cas``.

Conflict counts. ``conflict_counters`` keeps, per tenant, artifact, agent and
reason, how many times a commit was refused. ``commit_cas`` adds one for
each ``version_mismatch``, ``other_holder`` and ``stale_read_generation`` it
returns, in the transaction that refused, so a basis commit's refusal is
counted there too; a moved basis returns before ``commit_cas`` and counts
nothing. ``commit_all`` adds one for each member it refused, once no later
member turned the batch into corruption. A win, corruption and a grant
transition's refusal count nothing. No foreign key: a removal leaves the
counts, and nothing in the script prunes them.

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
since a copy of the database carries it too. An upgrade keeps the id:
:func:`render_upgrade_sql` touches neither row, and an upgrade script must
never change them, since whatever recorded the store's id would otherwise
take the upgraded store for another one.

Errors and version. A function's own refusal of malformed input carries a
private SQLSTATE that Postgres never raises itself:
:data:`MISSING_ARTIFACT_SQLSTATE` when the artifact has no anchor row, or a
notice names an artifact the tenant does not have,
:data:`NULL_COMPARAND_SQLSTATE` for a missing argument a function needs,
such as an expected version or a principal to bind,
:data:`DUPLICATE_MEMBER_SQLSTATE` for an artifact named twice in one batch,
:data:`DUPLICATE_CHECKPOINT_SQLSTATE` for a checkpoint id or member path
written twice, :data:`OUTSIDE_REQUEST_SQLSTATE` for a transfer that would
write a path its request does not name,
:data:`REGISTRATION_REFUSED_SQLSTATE` for a registration whose id or name a
live artifact has, or whose id was removed, and
:data:`FORGET_REFUSED_SQLSTATE` for a forget of an agent that holds a write
grant, and :data:`EFFECT_INPUT_SQLSTATE` for an effect begin or settle with
a missing or malformed input. A caller matches the code, never
the message. ``schema_version()`` returns :data:`SCHEMA_VERSION`, so a
binding can refuse a store rendered by another version of this module.

Registration. Register, resolve and remove each take a lock on the
artifact's name for the rest of their call, after at most one contended
anchor: removal deletes the anchor first, registration inserts it first, and
resolution takes the name's lock before it inserts an anchor no other call
can hold, so the anchors and the name locks never wait on each other in a
cycle. A name's owner generation starts at 0 and, once the name is removed,
continues one above the last generation it reached, whatever id registers
it next; a removed id is never registered again. Both records sit in tables
the role cannot read, and nothing in the script prunes them.

Caller principals. The first principal and mint nonce claimed for an
identity in a tenant are bound and never rebound or deleted. A bind inserts
the pair if the identity has none and then, in a statement of its own, reads
the pair bound, so a bind that met a concurrent first claim waits for it and
returns the winner's pair. A transfer counts a successor with a principal
bound in the tenant as known, from the same read its apply checks again.

Liveness and agent records. A heartbeat keeps the highest tick an agent's
callers sent, and a reclamation record is written on one agent's row after
the artifact's anchor, a no-op when the anchor or the row is missing. Both
store the caller's tick as sent; no function stamps them with the server's
clock. The heartbeat table is keyed by tenant and agent, with no foreign key,
so a removal leaves it. ``forget_agent`` reads the artifacts the agent has
rows on, takes their anchors in binary order, then refuses if any row of the
agent is MODIFIED or EXCLUSIVE; otherwise it deletes the agent's rows on those
anchored artifacts, except one that records a sweep reclaim, which it keeps as
INVALID, and deletes the agent's heartbeat and queued notices. A row granted
on another artifact while it ran is left as it is.

Notices. ``pending_notices`` queues at most one preemption notice per agent
and artifact, in the caller's clock, and its foreign key to the artifact
refuses a notice for an artifact the tenant does not have and takes an
artifact's notices when its row goes. A record raises the foreign key's
violation as :data:`MISSING_ARTIFACT_SQLSTATE`, in an exception block, a
subtransaction; that covers a record that waited out a removal in flight,
which no read before the insert could see. A record and both pops take a
lock on the agent's notices before anything else, and a forget takes it after
its anchors, before it deletes the agent's notices. No call holding that lock
then waits for an anchor, so the anchors, the name locks and the notice locks
never wait on each other in a cycle. Two pops of one agent run one after the
other, and one notice is returned to one of them only. A record replaces a queued notice
only with a strictly newer one, and a pop returns the agent's notices newest
first, at one time highest artifact id first in binary order, deleting only
as many of the first as the caller asked for. Eviction deletes the tenant's
notices older than a cutoff the caller computes from its own clock.

Detection. ``foreign_write_counters`` keeps each artifact's count of each
outcome and its edge, the disk hash and outcome last counted, which
suppresses a repeat until ``clear_detection_edges`` clears it; a record
returns whether it counted, and a clear leaves the counts. Each outcome
names its counter through a CASE over the fixed outcome words, never through
a caller's text. ``foreign_write_observations`` keeps one interval per
detector run and ``foreign_write_uncoverable`` one note per run that had
nothing to watch, both in the caller's clock. No detection table refers to
an artifact, so a removal leaves them, and the edge is one per artifact,
shared by every coordinator on the tenant.

Effect records. ``effect_records`` keeps one row per key in a tenant: the
key's SHA-256, the payload and basis digests, the owner, the basis as the
canonical text every registry stores, and once settled the outcome, who
settled it and an evidence digest; never a payload or evidence body. A begin
is decided by the binding from ``effect_read`` and ``effect_basis_view``;
``effect_begin_apply`` then locks the anchors of the rows the decision read,
answers ``recorded`` when the key was recorded meanwhile, answers ``moved``
when those rows changed, and otherwise inserts the record and reports
whether its commit is durable. ``effect_settle_apply`` settles a record
still ``unknown`` and returns whether it did. Both pin
``synchronous_commit`` on for their own transaction. CHECKs hold the digests
to lowercase hex, the state to ``unknown``, ``confirmed`` or ``rejected``,
and the settled fields present exactly when settled. No foreign key: a
removal leaves the records, and nothing in the script prunes them. The table
is created only when missing and the functions are created or replaced in
place, so the same text upgrades a store of the previous version.

Upgrading. :func:`render_upgrade_sql` moves a store at version 1 to
:data:`SCHEMA_VERSION`: it adds the effect-record table and functions, grants
the functions to ``role`` alone, and stamps the version last, all in one
transaction applied as this script is. Its first statement takes a
transaction-scoped advisory lock keyed to the schema, so a second upgrade
waits for the first and then finds the store at the new version. Before it
changes anything it refuses, with :data:`UPGRADE_REFUSED_SQLSTATE`, a caller
that does not own the schema, a store at any version but 1 or this one, and a
store at version 1 that already has an ``effect_records`` table. After its
grants it refuses again when the new table carries any grant or a new
function grants EXECUTE to a role but the owner and ``role``, which a default
privilege added since provisioning would do. A failure anywhere leaves the
store at version 1 as it was. On a store already at this version every
statement it runs is idempotent and changes nothing. Its preconditions are
provisioning's: run it as the schema's owner, a role that is not a superuser
and does not bypass row-level security.

Layout. This module assembles the script. Each family's tables and functions
are rendered by its own private module (commits, sessions, checkpoints,
transfers, the artifact lifecycle, caller principals, liveness and agent
records, notices, foreign-write detection, conflict counts, effect records)
over the shared names in ``_vocab``, and joined here in a fixed order;
:func:`_signatures` lists every function once, in the order REVOKE and GRANT
name them, and GRANT leaves out the owner's own.

What this does not do. Nothing in the library applies the script. The
binding in :mod:`ccs.coordinator.postgres.registry` calls the functions, and a
coordinator builds that binding when ``CCS_REGISTRY_URL`` selects Postgres
(:mod:`ccs.coordinator.backend_selection`); the guide's section "Keeping
coordinator state in Postgres" shows how to render and apply this script.
An upgrade with :func:`render_upgrade_sql` moves a store forward where it is
and keeps its id. A schema change with no such step means provisioning the
store again, which gives it a new id, so every workspace pinned to it is
refused until each one is drained and its pin removed. ``tenant_id``
partitions the keys but does not isolate tenants: any role with EXECUTE acts
in any tenant. The one-writer rule binds roles that hold only EXECUTE; the
schema's owner, or a superuser, can drop the index or write around the
functions.
"""

from __future__ import annotations

import hashlib

from ccs.coordinator.postgres._ddl_agents import render_agent_functions, render_agent_tables
from ccs.coordinator.postgres._ddl_checkpoints import render_checkpoint_functions, render_checkpoint_tables
from ccs.coordinator.postgres._ddl_commits import _arbitration_fn_ddl as _arbitration_fn_ddl
from ccs.coordinator.postgres._ddl_commits import (
    render_commit_functions,
    render_commit_tables,
    render_core_tables,
    render_transient_functions,
)
from ccs.coordinator.postgres._ddl_counters import render_counter_tables
from ccs.coordinator.postgres._ddl_detection import render_detection_functions, render_detection_tables
from ccs.coordinator.postgres._ddl_effects import render_effect_functions, render_effect_tables
from ccs.coordinator.postgres._ddl_lifecycle import render_lifecycle_functions, render_lifecycle_tables
from ccs.coordinator.postgres._ddl_notices import render_notice_functions, render_notice_tables
from ccs.coordinator.postgres._ddl_principals import render_principal_functions, render_principal_tables
from ccs.coordinator.postgres._ddl_sessions import render_session_functions, render_session_tables
from ccs.coordinator.postgres._ddl_transfers import render_transfer_functions, render_transfer_tables
from ccs.coordinator.postgres._vocab import (
    _ARBITRATION_ARG_TYPES,
    _BASIS_ARG_TYPES,
    _BIND_PRINCIPAL_ARG_TYPES,
    _CAPTURE_ARG_TYPES,
    _CHECKPOINT_STATUS_ARG_TYPES,
    _CLAIM_ARG_TYPES,
    _CLEAR_EDGES_ARG_TYPES,
    _CLEAR_TRANSIENT_ARG_TYPES,
    _COMMIT_ALL_ARG_TYPES,
    _CREATE_CHECKPOINT_ARG_TYPES,
    _EFFECT_BASIS_ARG_TYPES,
    _EFFECT_BEGIN_ARG_TYPES,
    _EFFECT_READ_ARG_TYPES,
    _EFFECT_SETTLE_ARG_TYPES,
    _EVICT_ARG_TYPES,
    _FORGET_ARG_TYPES,
    _GET_PRINCIPAL_ARG_TYPES,
    _HEARTBEAT_ARG_TYPES,
    _MEMBER_PIN_ARG_TYPES,
    _MEMBER_RESTORE_ARG_TYPES,
    _PERSIST_ARG_TYPES,
    _POP_NOTICE_ARG_TYPES,
    _POP_NOTICES_ARG_TYPES,
    _RECLAMATION_ARG_TYPES,
    _RECORD_FOREIGN_WRITE_ARG_TYPES,
    _RECORD_NOTICE_ARG_TYPES,
    _RECORD_TICK_ARG_TYPES,
    _RECORD_UNCOVERABLE_ARG_TYPES,
    _REFCOUNT_ARG_TYPES,
    _REGISTER_ARG_TYPES,
    _REMOVE_ARG_TYPES,
    _RESOLVE_ARG_TYPES,
    _SCHEMA_VERSION_SIG,
    _SESSION_LIST_ARG_TYPES,
    _SESSION_READ_ARG_TYPES,
    _SET_TRANSIENT_ARG_TYPES,
    _TRANSFER_ARG_TYPES,
    _TRANSFER_PATHS_ARG_TYPES,
    _TRANSFER_STATUS_ARG_TYPES,
    _TRANSITION_ARG_TYPES,
    ARBITRATION_FUNCTION,
    DECIDE_FUNCTION,
    DUPLICATE_CHECKPOINT_SQLSTATE,
    DUPLICATE_MEMBER_SQLSTATE,
    EFFECT_INPUT_SQLSTATE,
    FORGET_REFUSED_SQLSTATE,
    GRANT_TRANSITION_FUNCTION,
    MISSING_ARTIFACT_SQLSTATE,
    NULL_COMPARAND_SQLSTATE,
    OUTCOME_ADMITTED,
    OUTCOME_BASIS_MOVED,
    OUTCOME_CORRUPTION,
    OUTCOME_MISSING,
    OUTCOME_MOVED,
    OUTCOME_NEGATIVE,
    OUTCOME_NOT_HELD,
    OUTCOME_OTHER_HOLDER,
    OUTCOME_RECORDED,
    OUTCOME_STALE_READ_GENERATION,
    OUTCOME_VERSION_MISMATCH,
    OUTCOME_WIN,
    OUTSIDE_REQUEST_SQLSTATE,
    REGISTRATION_REFUSED_SQLSTATE,
    SCHEMA_VERSION,
    SCHEMA_VERSION_FUNCTION,
    SENTINEL_TENANT_ID,
    STORE_INCARNATION_ARTIFACT_ID,
    UPGRADE_REFUSED_SQLSTATE,
    _format_functions,
    _render_role,
    _validate_schema,
)
from ccs.coordinator.postgres._vocab import _HOLDER_STATES_SQL as _HOLDER_STATES_SQL
from ccs.coordinator.postgres._vocab import _PROVISIONING_ROLE as _PROVISIONING_ROLE
from ccs.coordinator.postgres._vocab import _validate_identifier as _validate_identifier

__all__ = [
    "ARBITRATION_FUNCTION",
    "DECIDE_FUNCTION",
    "GRANT_TRANSITION_FUNCTION",
    "MISSING_ARTIFACT_SQLSTATE",
    "DUPLICATE_CHECKPOINT_SQLSTATE",
    "DUPLICATE_MEMBER_SQLSTATE",
    "EFFECT_INPUT_SQLSTATE",
    "FORGET_REFUSED_SQLSTATE",
    "NULL_COMPARAND_SQLSTATE",
    "OUTCOME_ADMITTED",
    "OUTCOME_BASIS_MOVED",
    "OUTCOME_CORRUPTION",
    "OUTCOME_MISSING",
    "OUTCOME_MOVED",
    "OUTCOME_NEGATIVE",
    "OUTCOME_NOT_HELD",
    "OUTCOME_OTHER_HOLDER",
    "OUTCOME_RECORDED",
    "OUTCOME_STALE_READ_GENERATION",
    "OUTCOME_VERSION_MISMATCH",
    "OUTCOME_WIN",
    "OUTSIDE_REQUEST_SQLSTATE",
    "REGISTRATION_REFUSED_SQLSTATE",
    "SCHEMA_VERSION",
    "SCHEMA_VERSION_FUNCTION",
    "SENTINEL_TENANT_ID",
    "STORE_INCARNATION_ARTIFACT_ID",
    "UPGRADE_REFUSED_SQLSTATE",
    "render_provisioning_sql",
    "render_upgrade_sql",
]


_READABLE_TABLES = (
    "artifacts",
    "agent_states",
    "commit_tokens",
    "workspace_checkpoints",
    "workspace_checkpoint_members",
    "transfer_records",
    "heartbeats",
    "pending_notices",
    "foreign_write_counters",
    "foreign_write_observations",
    "foreign_write_uncoverable",
    "conflict_counters",
)

_VERSION_DDL = """\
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

_SEARCH_PATH_DDL = """\
-- Until this transaction ends, a name written without a schema below is found
-- in pg_catalog only, whatever else is on the path.
SET LOCAL search_path = pg_catalog, pg_temp;"""


def _signatures(sch: str) -> list[str]:
    """Every function the script creates, as REVOKE and GRANT name it."""
    return [
        f"{sch}.{DECIDE_FUNCTION}({_ARBITRATION_ARG_TYPES})",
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
        f"{sch}.register_artifact({_REGISTER_ARG_TYPES})",
        f"{sch}.remove_artifact({_REMOVE_ARG_TYPES})",
        f"{sch}.resolve_or_register({_RESOLVE_ARG_TYPES})",
        f"{sch}.bind_caller_principal({_BIND_PRINCIPAL_ARG_TYPES})",
        f"{sch}.get_caller_principal({_GET_PRINCIPAL_ARG_TYPES})",
        f"{sch}.record_heartbeat({_HEARTBEAT_ARG_TYPES})",
        f"{sch}.record_last_reclamation({_RECLAMATION_ARG_TYPES})",
        f"{sch}.forget_agent({_FORGET_ARG_TYPES})",
        f"{sch}.record_preemption_notice({_RECORD_NOTICE_ARG_TYPES})",
        f"{sch}.pop_preemption_notice({_POP_NOTICE_ARG_TYPES})",
        f"{sch}.pop_pending_notices({_POP_NOTICES_ARG_TYPES})",
        f"{sch}.evict_stale_notices({_EVICT_ARG_TYPES})",
        f"{sch}.record_detection_tick({_RECORD_TICK_ARG_TYPES})",
        f"{sch}.record_detection_uncoverable({_RECORD_UNCOVERABLE_ARG_TYPES})",
        f"{sch}.record_foreign_write({_RECORD_FOREIGN_WRITE_ARG_TYPES})",
        f"{sch}.clear_detection_edges({_CLEAR_EDGES_ARG_TYPES})",
        *_effect_signatures(sch),
        _SCHEMA_VERSION_SIG.format(sch=sch),
    ]


def _effect_signatures(sch: str) -> list[str]:
    """The effect-record functions, as REVOKE and GRANT name them."""
    return [
        f"{sch}.effect_read({_EFFECT_READ_ARG_TYPES})",
        f"{sch}.effect_basis_view({_EFFECT_BASIS_ARG_TYPES})",
        f"{sch}.effect_begin_apply({_EFFECT_BEGIN_ARG_TYPES})",
        f"{sch}.effect_settle_apply({_EFFECT_SETTLE_ARG_TYPES})",
    ]


def _owner_only(sch: str) -> frozenset[str]:
    """The functions no role but the owner may call: the commit decision,
    which every commit reaches through ``commit_cas``, so none skips the
    count of a refusal."""
    return frozenset({f"{sch}.{DECIDE_FUNCTION}({_ARBITRATION_ARG_TYPES})"})


def _render_tables(sch: str) -> str:
    """Every family's tables, in the order the script creates them."""
    slices = (
        render_core_tables(sch),
        render_session_tables(sch),
        render_commit_tables(sch),
        render_checkpoint_tables(sch),
        render_transfer_tables(sch),
        render_lifecycle_tables(sch),
        render_principal_tables(sch),
        render_effect_tables(sch),
        render_agent_tables(sch),
        render_notice_tables(sch),
        render_detection_tables(sch),
        render_counter_tables(sch),
    )
    return "\n\n".join(slices)


def _revokes(signatures: list[str]) -> str:
    return "\n".join(f"REVOKE ALL ON FUNCTION {sig} FROM PUBLIC;" for sig in signatures)


def _executes(signatures: list[str], grantee: str) -> str:
    return "\n".join(f"GRANT EXECUTE ON FUNCTION {sig} TO {grantee};" for sig in signatures)


def _render_functions(sch: str, signatures: list[str]) -> str:
    """Every family's functions, then the version function and the REVOKEs
    that close PUBLIC's EXECUTE on all of them."""
    revokes = _revokes(signatures)
    slices = (
        render_commit_functions(sch),
        render_session_functions(sch),
        render_transient_functions(sch),
        render_checkpoint_functions(sch),
        render_transfer_functions(sch),
        render_lifecycle_functions(sch),
        render_principal_functions(sch),
        render_effect_functions(sch),
        render_agent_functions(sch),
        render_notice_functions(sch),
        render_detection_functions(sch),
        _format_functions(_VERSION_DDL, sch, version_sig=signatures[-1], revokes=revokes),
    )
    return "\n\n".join(slices)


def _render_grants(sch: str, role: str, signatures: list[str]) -> str:
    """EXECUTE on every function but the owner's own, SELECT on the readable
    tables, then USAGE."""
    readable = ", ".join(f"{sch}.{table}" for table in _READABLE_TABLES)
    grantee = _render_role(role)
    granted = [sig for sig in signatures if sig not in _owner_only(sch)]
    executes = _executes(granted, grantee)
    return _GRANTS_DDL.format(sch=sch, role=grantee, readable_tables=readable, executes=executes)


def render_provisioning_sql(schema: str, role: str) -> str:
    """The binding schema for ``schema``, callable by ``role``, as one SQL
    script. Raises ValueError on an unsafe schema or role name."""
    sch = _validate_schema(schema)
    signatures = _signatures(sch)
    functions = _render_functions(sch, signatures)
    sentinel = _SENTINEL_DDL.format(sch=sch, tenant=SENTINEL_TENANT_ID, artifact=STORE_INCARNATION_ARTIFACT_ID)
    grants = _render_grants(sch, role, signatures)
    return f"{_HEADER}\n\n{_SEARCH_PATH_DDL}\n\n{_render_tables(sch)}\n{functions}\n\n{sentinel}\n\n{grants}"


_UPGRADE_FROM = 1

_UPGRADE_HEADER = """\
-- Upgrade the coordinator's Postgres binding schema from version {previous} to
-- version {version}. Apply this script as the provisioning script is applied: as
-- one batch with no parameters, a single execute, or
-- psql -v ON_ERROR_STOP=1 --single-transaction -f <file>. Never split it.
-- A connection with autocommit off must commit afterwards. Run it as the
-- schema's owner, a role that is not a superuser and does not bypass
-- row-level security. A failure anywhere leaves the store as it was."""

_UPGRADE_GUARD_DDL = """\
-- One upgrade of this schema at a time: a second waits here until the first
-- ends, then reads the version the first stamped.
SELECT pg_catalog.pg_advisory_xact_lock({lock_key});

{search_path}

-- Refuse before changing anything unless the caller owns the schema, so the
-- new objects are owned as provisioning's are, and unless the store is at a
-- version this upgrade knows. A store at version {previous} has no effect-record
-- table, so one found there is not this script's to keep.
DO $ccs$
DECLARE
    found integer;
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_namespace n JOIN pg_catalog.pg_roles r ON r.oid = n.nspowner
        WHERE n.nspname = '{sch}' AND r.rolname = current_user
    ) THEN
        RAISE EXCEPTION 'ccs: only the owner of schema {sch} may upgrade it'
            USING ERRCODE = '{upgrade_refused}';
    END IF;
    found := {sch}.schema_version();
    IF found NOT IN ({previous}, {version}) THEN
        RAISE EXCEPTION 'ccs: schema {sch} is at version %, which this upgrade does not move', found
            USING ERRCODE = '{upgrade_refused}';
    END IF;
    IF found = {previous} AND pg_catalog.to_regclass('{sch}.effect_records') IS NOT NULL THEN
        RAISE EXCEPTION 'ccs: schema {sch} is at version {previous} but already has an effect_records table'
            USING ERRCODE = '{upgrade_refused}';
    END IF;
END;
$ccs$;"""

_UPGRADE_GRANT_CHECK_DDL = """\
-- Refuse unless the new table carries no grant and each new function grants
-- EXECUTE to the owner and the role alone: a default privilege added since
-- provisioning would otherwise widen them.
DO $ccs$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_catalog.pg_class c,
            pg_catalog.aclexplode(coalesce(c.relacl, pg_catalog.acldefault('r', c.relowner))) a
        WHERE c.oid = '{sch}.effect_records'::regclass AND a.grantee <> c.relowner
    ) OR EXISTS (
        SELECT 1 FROM pg_catalog.pg_proc p,
            pg_catalog.aclexplode(coalesce(p.proacl, pg_catalog.acldefault('f', p.proowner))) a
        WHERE p.oid IN ({effect_functions})
          AND a.grantee <> p.proowner
          AND a.grantee IS DISTINCT FROM (SELECT r.oid FROM pg_catalog.pg_roles r WHERE r.rolname = {role_name})
    ) THEN
        RAISE EXCEPTION 'ccs: a grant on the effect records of schema {sch} reaches another role'
            USING ERRCODE = '{upgrade_refused}';
    END IF;
END;
$ccs$;"""

_UPGRADE_STAMP_DDL = """\
-- Stamped last, so a binding reads the new version only once everything above
-- is in place. Replacing the function keeps its owner and its grants.
CREATE OR REPLACE FUNCTION {version_sig}
RETURNS integer
LANGUAGE sql
IMMUTABLE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$ SELECT {version} $ccs$;"""


def _upgrade_lock_key(sch: str) -> int:
    """The advisory lock an upgrade of ``sch`` takes: fixed per schema, so two
    upgrades of one schema queue and upgrades of two schemas do not."""
    digest = hashlib.sha256(f"ccs schema upgrade {sch}".encode()).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


def render_upgrade_sql(schema: str, role: str) -> str:
    """The script that moves the binding schema ``schema`` from version 1 to
    :data:`SCHEMA_VERSION`, granting the new functions to ``role``. Raises
    ValueError on an unsafe schema or role name."""
    sch = _validate_schema(schema)
    grantee = _render_role(role)
    effect = _effect_signatures(sch)
    versions = {"previous": _UPGRADE_FROM, "version": SCHEMA_VERSION}
    guard = _UPGRADE_GUARD_DDL.format(
        sch=sch,
        lock_key=_upgrade_lock_key(sch),
        search_path=_SEARCH_PATH_DDL,
        upgrade_refused=UPGRADE_REFUSED_SQLSTATE,
        **versions,
    )
    check = _UPGRADE_GRANT_CHECK_DDL.format(
        sch=sch,
        effect_functions=",\n                        ".join(f"'{sig}'::regprocedure" for sig in effect),
        role_name="current_user" if role == _PROVISIONING_ROLE else f"'{role}'",
        upgrade_refused=UPGRADE_REFUSED_SQLSTATE,
    )
    slices = (
        _UPGRADE_HEADER.format(**versions),
        guard,
        render_effect_tables(sch),
        render_effect_functions(sch),
        _revokes(effect),
        _executes(effect, grantee),
        check,
        _UPGRADE_STAMP_DDL.format(sch=sch, version_sig=_SCHEMA_VERSION_SIG.format(sch=sch), **versions),
    )
    return "\n\n".join(slices)
