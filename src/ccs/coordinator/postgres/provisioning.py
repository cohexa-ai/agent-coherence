# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The Postgres binding's provisioning schema, emitted as SQL text.

:func:`render_provisioning_sql` returns the schema the binding needs as one
script: the tables, the ``SECURITY DEFINER`` functions a binding calls
(``commit_cas``, ``commit_cas_if_basis``, ``commit_all``, ``set_agent_state``,
``persist_artifact``, the transient pair, ``capture_version_vector``,
the session reads ``session_cut`` and ``session_owner``, the session sweep's
``session_handles``, ``session_total`` and ``release_session``, the
checkpoint writes, the transfer-record functions, ``register_artifact``,
``remove_artifact``, ``resolve_or_register`` and ``record_first_content``,
``bind_caller_principal`` and ``get_caller_principal``, ``record_heartbeat``,
``record_last_reclamation`` and ``forget_agent``, the sweep's
``sweep_candidates`` and ``sweep_pair``,
``record_preemption_notice``, ``pop_preemption_notice``,
``pop_pending_notices`` and ``evict_stale_notices``, and
``record_detection_tick``, ``record_detection_uncoverable``,
``record_foreign_write`` and ``clear_detection_edges``, and the effect-record
functions ``effect_read``, ``effect_basis_view``, ``effect_begin_apply`` and
``effect_settle_apply``, the coordinator epoch's ``start_epoch``,
``current_epoch`` and ``advance_epoch``, and ``acquire_write`` and
``commit_held``, a write grant and the commit under it in one call each), the
commit decision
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
which takes its key, and nothing lists keys. Nor are the marks of forgotten
agents, which only the sweep functions use. The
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
included, reaches it through ``commit_cas``. ``commit_all`` takes a word for
each member on whether it must be new, and refuses such a member as a version
mismatch once it has recorded content, a first read's included.

Conflict counts. ``conflict_counters`` keeps, per tenant, artifact, agent and
reason, how many times a commit was refused. ``commit_cas`` adds one for
each ``version_mismatch``, ``other_holder``, ``stale_read_generation``,
``epoch_stale`` and ``epoch_required`` it returns, in the transaction that
refused, so a basis commit's refusal is counted there too; a moved basis
returns before ``commit_cas`` and counts nothing. ``commit_all`` adds one for
each member it refused, once no later member turned the batch into
corruption. ``commit_held`` counts the two epoch refusals and nothing else. A
win, corruption, ``cas_unissuable`` and a grant transition's refusal count
nothing. No foreign key: a removal leaves the counts, and nothing in the
script prunes them.

Commit tokens. Every write that lands records its commit token and the
version it wrote in ``commit_tokens``, in the same call: a won commit, each
member of a won batch, and a fenced persist, at an unchanged version too. The
artifacts row keeps only the latest token, so this record is what tells a
caller whose commit went unanswered whether it landed after later commits
replaced that token. A token used again on the same artifact keeps the latest
version it wrote, a call with no token records nothing, and nothing in the
script prunes the record.

Lost answers. ``cancel_commit`` is for a commit whose caller never heard its
answer. It returns ``recorded`` with the version the token won, or records the
token at version 0 and returns ``cancelled``: no write lands with that token
any more, however late it reaches the server. A call that comes to write it is
refused with :data:`CANCELLED_COMMIT_SQLSTATE` and changes nothing. One that a
check before that refuses gets that refusal, and is counted as any refusal is.
``cancel_commit`` waits for a commit that has written the token and is still
open, for a removal, and for a basis commit or an effect begin that has the
artifact's anchor, but for no other commit. For a removed artifact it returns
``missing``. It pins ``synchronous_commit`` on for its own transaction.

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
grant, :data:`EFFECT_INPUT_SQLSTATE` for an effect begin or settle with
a missing or malformed input, and :data:`CANCELLED_COMMIT_SQLSTATE` for a
commit whose token was cancelled. A caller matches the code, never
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
the role cannot read, and nothing in the script prunes them. The content of an
artifact registered without any is recorded by a commit, or from a read by
``record_first_content``.

Caller principals. The first principal and mint nonce claimed for an
identity in a tenant are bound and never rebound or deleted. A bind inserts
the pair if the identity has none and then, in a statement of its own, reads
the pair bound, so a bind that met a concurrent first claim waits for it and
returns the winner's pair. A transfer counts a successor with a principal
bound in the tenant as known, from the same read its apply checks again.

Liveness and agent records. A heartbeat stores the time it was taken, and a
reclamation record is written on one agent's row after the artifact's anchor,
a no-op when the anchor or the row is missing. Those two, a grant's stamp and
a transient's are the server's clock, in whole seconds since the epoch, read
after any wait for the anchor. Each function still takes the caller's tick
and neither stores nor compares it. The heartbeat table is keyed by tenant and
agent, with no foreign key, so a removal leaves it.

Forgetting. ``forget_agent`` reads the artifacts the agent has rows on, takes
their anchors in binary order, then refuses if any row of the agent is
MODIFIED or EXCLUSIVE; otherwise it deletes the agent's rows on those anchored
artifacts, except two kinds, which it keeps as INVALID: one that records a
sweep reclaim, and, on an artifact at version 1 with no content recorded, the
last one whose read generation is still the owner generation, which
``record_first_content`` refuses on. It also deletes the agent's heartbeat and
queued notices. A row granted on another artifact while it ran is left for the
sweep: the call records the agent and the server's time in
``forgotten_agents``, the later time winning, except in the reserved tenant.
``sweep_candidates`` drops that mark once it is 300 seconds old and the agent
has no SHARED row, no row in a transient state, and no write grant that began
before the mark was 300 seconds old.

The sweep. ``sweep_candidates`` lists the pairs of an artifact and an agent a
sweep would act on, and ``sweep_pair`` judges one of them again under the
artifact's anchor and moves it to INVALID when it is due, through
``set_agent_state``, so the owner generation and the state move in one
transaction or not at all. Both judge with one rendered expression, in this
order: a pair in a transient state by its transient timeout alone; otherwise a
MODIFIED or EXCLUSIVE pair by the agent's heartbeat, a missing one being
stale, and then by how long it has held; otherwise a SHARED pair is due when
its agent is marked as forgotten. They compare the stamps the store
keeps with the store's clock as it stood when the call began, so call each in
a transaction of its own. The thresholds are parameters, in seconds; one that
is missing, not finite or below 1 is refused with
:data:`NULL_COMPARAND_SQLSTATE`. What each trigger does to the owner
generation and the reclaim record is rendered from the registries' own trigger
sets, so a change to one changes a stored function and the version with it. A
commit compares nothing with a clock: a holder past every threshold commits
until a sweep has moved its pair.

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
removal leaves the records, and nothing in the script prunes them.

Coordinator epoch. ``coordinator_epochs`` keeps one number per tenant, which
only rises, and ``epoch_advances`` one row per advance: the number it set, the
reason given, the login that called and the store's clock. Provisioning writes
neither. ``start_epoch`` writes a tenant's number at the store's clock when it
has none, which a coordinator's first bind calls; ``current_epoch`` reads it;
``advance_epoch`` sets it to one above the last or to the store's clock,
whichever is higher, and writes the advance's row in the same transaction,
with ``synchronous_commit`` on. A read or an advance in a tenant with no
number raises :data:`MISSING_EPOCH_SQLSTATE`. Each function that commits takes
the number the commit names, or NULL, and whether one is required. A commit
that names one, or needs one, compares it last, after every other check has
passed: it answers ``epoch_required`` for none, ``cas_unissuable`` for one the
store cannot have given out and ``epoch_stale`` for one below the tenant's,
each with the tenant's number, and raises the same SQLSTATE when there is none.
Such commits share a transaction-scoped advisory lock keyed to the schema and
the tenant, and an advance takes that lock alone, so of a commit and an advance
that meet, the later one sees the earlier. A commit that names none and needs
none takes no such lock and does not read the number.

A store restored from a dump has the dump's number until it is advanced once;
that advance is above every number given out since the dump, once the store's
clock is past the last of them. It is not if the clock was set back, if it runs
behind the clock of the server that gave them out, or if the number had been
advanced more often than once a second.

Upgrading. :func:`render_upgrade_sql` moves a store at any earlier version to
:data:`SCHEMA_VERSION`, in one transaction applied as this script is. Drain
every workspace on the store first (``agent-coherence-coordinator
--prepare-for-migration`` in each): a coordinator checks the version only when
it connects, so one left running keeps its old code on the upgraded store. Once
the store is at version 5 the commits of such a coordinator fail: every
function that moves an artifact's version has another name or other parameters
than before. The script takes a transaction-scoped advisory lock keyed to the
schema, so a second upgrade waits for the first and then finds the store at the new
version. Before it changes anything it refuses, with
:data:`UPGRADE_REFUSED_SQLSTATE`, a caller that does not own the schema, a
store at no version it moves, a store that already has a table a later version
adds or lacks one its own version has, and a ``role`` the store's functions are
not granted to by name: a superuser, a member of the granted role, or the owner
in place of it would leave the coordinator's role without the functions the
upgrade adds. A store whose functions are granted to several roles is upgraded
for one of them, and the script is then run once for each other: until then the
other role may not call the functions a step dropped and the script created
again, the commits among them.

It then runs every version's step in order (:mod:`._upgrade_steps`: new tables,
functions whose header changed dropped, stored data changed), whatever version
it found, and creates or replaces every function but ``schema_version()`` with
its REVOKE and GRANT. So a changed body reaches the store without a step of its
own, and a function the store lacks comes back, except the two the script
starts from: ``schema_version``, and ``register_artifact``, whose grants it
reads to find the role, and which no step drops. Last it refuses when a table or function it created grants
anything provisioning does not, which a default privilege added since would do,
and stamps the version. A grant on an object the store already had is left as
it is. A failure anywhere leaves the store as it was, and on a store already at
this version the script changes nothing. Its preconditions are provisioning's:
run it as the schema's owner, a role that is not a superuser and does not
bypass row-level security. Postgres cannot replace a function whose parameter
names, defaults or result differ, so a development store whose functions differ
that way under an unchanged version fails the script and has to be provisioned
again.

Layout. This module assembles the script. Each family's tables and functions
are rendered by its own private module (commits, sessions, checkpoints,
transfers, the artifact lifecycle, caller principals, heartbeats and agent
records, the sweep, notices, foreign-write detection, conflict counts, effect
records, the coordinator epoch, the write grant)
over the shared names in ``_vocab``, and joined here in a fixed order;
:func:`_signatures` lists every function once, in the order REVOKE and GRANT
name them, and GRANT leaves out the owner's own.

What this does not do. Nothing in the library applies the script. The
binding in :mod:`ccs.coordinator.postgres.registry` calls the functions, and a
coordinator builds that binding when ``CCS_REGISTRY_URL`` selects Postgres
(:mod:`ccs.coordinator.backend_selection`); the guide's section "Keeping
coordinator state in Postgres" shows how to render and apply this script.
An upgrade with :func:`render_upgrade_sql` moves a store forward where it is
and keeps its id. Provisioning a store again gives it a new id, so every
workspace pinned to it is refused until each one is drained and its pin
removed. ``tenant_id``
partitions the keys but does not isolate tenants: any role with EXECUTE acts
in any tenant. The one-writer rule binds roles that hold only EXECUTE; the
schema's owner, or a superuser, can drop the index or write around the
functions.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable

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
from ccs.coordinator.postgres._ddl_epoch import render_epoch_functions, render_epoch_tables
from ccs.coordinator.postgres._ddl_lifecycle import render_lifecycle_functions, render_lifecycle_tables
from ccs.coordinator.postgres._ddl_liveness import render_liveness_functions, render_liveness_tables
from ccs.coordinator.postgres._ddl_notices import render_notice_functions, render_notice_tables
from ccs.coordinator.postgres._ddl_principals import render_principal_functions, render_principal_tables
from ccs.coordinator.postgres._ddl_sessions import render_session_functions, render_session_tables
from ccs.coordinator.postgres._ddl_transfers import render_transfer_functions, render_transfer_tables
from ccs.coordinator.postgres._ddl_writes import render_write_functions
from ccs.coordinator.postgres._upgrade_steps import UPGRADE_STEPS
from ccs.coordinator.postgres._vocab import (
    _ACQUIRE_WRITE_ARG_TYPES,
    _ADVANCE_EPOCH_ARG_TYPES,
    _ARBITRATION_ARG_TYPES,
    _BASIS_ARG_TYPES,
    _BIND_PRINCIPAL_ARG_TYPES,
    _CANCEL_COMMIT_ARG_TYPES,
    _CAPTURE_ARG_TYPES,
    _CHECKPOINT_STATUS_ARG_TYPES,
    _CLAIM_ARG_TYPES,
    _CLEAR_EDGES_ARG_TYPES,
    _CLEAR_TRANSIENT_ARG_TYPES,
    _COMMIT_ALL_ARG_TYPES,
    _COMMIT_HELD_ARG_TYPES,
    _CREATE_CHECKPOINT_ARG_TYPES,
    _CURRENT_EPOCH_ARG_TYPES,
    _EFFECT_BASIS_ARG_TYPES,
    _EFFECT_BEGIN_ARG_TYPES,
    _EFFECT_READ_ARG_TYPES,
    _EFFECT_SETTLE_ARG_TYPES,
    _EVICT_ARG_TYPES,
    _FIRST_CONTENT_ARG_TYPES,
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
    _START_EPOCH_ARG_TYPES,
    _SWEEP_CANDIDATES_ARG_TYPES,
    _SWEEP_PAIR_ARG_TYPES,
    _TRANSFER_ARG_TYPES,
    _TRANSFER_PATHS_ARG_TYPES,
    _TRANSFER_STATUS_ARG_TYPES,
    _TRANSITION_ARG_TYPES,
    ARBITRATION_FUNCTION,
    CANCEL_COMMIT_FUNCTION,
    CANCELLED_COMMIT_SQLSTATE,
    DECIDE_FUNCTION,
    DUPLICATE_CHECKPOINT_SQLSTATE,
    DUPLICATE_MEMBER_SQLSTATE,
    EFFECT_INPUT_SQLSTATE,
    FORGET_REFUSED_SQLSTATE,
    GRANT_TRANSITION_FUNCTION,
    GRANT_WITNESS_FUNCTION,
    MISSING_ARTIFACT_SQLSTATE,
    MISSING_EPOCH_SQLSTATE,
    NULL_COMPARAND_SQLSTATE,
    OUTCOME_ADMITTED,
    OUTCOME_BASIS_MOVED,
    OUTCOME_CANCELLED,
    OUTCOME_CAS_UNISSUABLE,
    OUTCOME_CORRUPTION,
    OUTCOME_EPOCH_REQUIRED,
    OUTCOME_EPOCH_STALE,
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
    PERSIST_FUNCTION,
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
    "CANCELLED_COMMIT_SQLSTATE",
    "DECIDE_FUNCTION",
    "GRANT_TRANSITION_FUNCTION",
    "MISSING_ARTIFACT_SQLSTATE",
    "MISSING_EPOCH_SQLSTATE",
    "DUPLICATE_CHECKPOINT_SQLSTATE",
    "DUPLICATE_MEMBER_SQLSTATE",
    "EFFECT_INPUT_SQLSTATE",
    "FORGET_REFUSED_SQLSTATE",
    "NULL_COMPARAND_SQLSTATE",
    "OUTCOME_ADMITTED",
    "OUTCOME_BASIS_MOVED",
    "OUTCOME_CANCELLED",
    "OUTCOME_CAS_UNISSUABLE",
    "OUTCOME_CORRUPTION",
    "OUTCOME_EPOCH_REQUIRED",
    "OUTCOME_EPOCH_STALE",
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
        f"{sch}.{PERSIST_FUNCTION}({_PERSIST_ARG_TYPES})",
        f"{sch}.{CANCEL_COMMIT_FUNCTION}({_CANCEL_COMMIT_ARG_TYPES})",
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
        f"{sch}.record_first_content({_FIRST_CONTENT_ARG_TYPES})",
        f"{sch}.bind_caller_principal({_BIND_PRINCIPAL_ARG_TYPES})",
        f"{sch}.get_caller_principal({_GET_PRINCIPAL_ARG_TYPES})",
        f"{sch}.record_heartbeat({_HEARTBEAT_ARG_TYPES})",
        f"{sch}.record_last_reclamation({_RECLAMATION_ARG_TYPES})",
        f"{sch}.forget_agent({_FORGET_ARG_TYPES})",
        f"{sch}.sweep_candidates({_SWEEP_CANDIDATES_ARG_TYPES})",
        f"{sch}.sweep_pair({_SWEEP_PAIR_ARG_TYPES})",
        f"{sch}.record_preemption_notice({_RECORD_NOTICE_ARG_TYPES})",
        f"{sch}.pop_preemption_notice({_POP_NOTICE_ARG_TYPES})",
        f"{sch}.pop_pending_notices({_POP_NOTICES_ARG_TYPES})",
        f"{sch}.evict_stale_notices({_EVICT_ARG_TYPES})",
        f"{sch}.record_detection_tick({_RECORD_TICK_ARG_TYPES})",
        f"{sch}.record_detection_uncoverable({_RECORD_UNCOVERABLE_ARG_TYPES})",
        f"{sch}.record_foreign_write({_RECORD_FOREIGN_WRITE_ARG_TYPES})",
        f"{sch}.clear_detection_edges({_CLEAR_EDGES_ARG_TYPES})",
        f"{sch}.effect_read({_EFFECT_READ_ARG_TYPES})",
        f"{sch}.effect_basis_view({_EFFECT_BASIS_ARG_TYPES})",
        f"{sch}.effect_begin_apply({_EFFECT_BEGIN_ARG_TYPES})",
        f"{sch}.effect_settle_apply({_EFFECT_SETTLE_ARG_TYPES})",
        f"{sch}.start_epoch({_START_EPOCH_ARG_TYPES})",
        f"{sch}.current_epoch({_CURRENT_EPOCH_ARG_TYPES})",
        f"{sch}.advance_epoch({_ADVANCE_EPOCH_ARG_TYPES})",
        f"{sch}.acquire_write({_ACQUIRE_WRITE_ARG_TYPES})",
        f"{sch}.commit_held({_COMMIT_HELD_ARG_TYPES})",
        _SCHEMA_VERSION_SIG.format(sch=sch),
    ]


def _owner_only(sch: str) -> frozenset[str]:
    """The functions no role but the owner may call: the commit decision,
    which every commit reaches through ``commit_cas``, so none skips the
    count of a refusal."""
    return frozenset({f"{sch}.{DECIDE_FUNCTION}({_ARBITRATION_ARG_TYPES})"})


def _granted_signatures(sch: str, signatures: list[str]) -> list[str]:
    """Those of ``signatures`` the coordinator's role may call."""
    owner_only = _owner_only(sch)
    return [sig for sig in signatures if sig not in owner_only]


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
        render_liveness_tables(sch),
        render_notice_tables(sch),
        render_detection_tables(sch),
        render_counter_tables(sch),
        render_epoch_tables(sch),
    )
    return "\n\n".join(slices)


def _revokes(signatures: list[str]) -> str:
    return "\n".join(f"REVOKE ALL ON FUNCTION {sig} FROM PUBLIC;" for sig in signatures)


def _executes(signatures: list[str], grantee: str) -> str:
    return "\n".join(f"GRANT EXECUTE ON FUNCTION {sig} TO {grantee};" for sig in signatures)


def _render_families(sch: str) -> str:
    """Every family's functions: all the script creates but the version's."""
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
        render_liveness_functions(sch),
        render_notice_functions(sch),
        render_detection_functions(sch),
        render_epoch_functions(sch),
        render_write_functions(sch),
    )
    return "\n\n".join(slices)


def _render_functions(sch: str, signatures: list[str]) -> str:
    """Every family's functions, then the version function and the REVOKEs
    that close PUBLIC's EXECUTE on all of them."""
    version = _format_functions(_VERSION_DDL, sch, version_sig=signatures[-1], revokes=_revokes(signatures))
    return f"{_render_families(sch)}\n\n{version}"


def _render_grants(sch: str, role: str, signatures: list[str]) -> str:
    """EXECUTE on every function but the owner's own, SELECT on the readable
    tables, then USAGE."""
    readable = ", ".join(f"{sch}.{table}" for table in _READABLE_TABLES)
    grantee = _render_role(role)
    executes = _executes(_granted_signatures(sch, signatures), grantee)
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


_UPGRADE_HEADER = """\
-- Upgrade the coordinator's Postgres binding schema from any earlier version
-- to version {version}. First stop every coordinator on this store: run
-- agent-coherence-coordinator --prepare-for-migration in each workspace. One
-- left running keeps its old code on the upgraded store, and its commits fail
-- there. If the functions are granted to more than one role, apply the script
-- for each: until its own run, the commits of another role fail too. Apply this
-- script as the provisioning script is applied: as one batch with no
-- parameters, a single execute, or
-- psql -v ON_ERROR_STOP=1 --single-transaction -f <file>. Never split it.
-- A connection with autocommit off must commit afterwards. Run it as the
-- schema's owner, a role that is not a superuser and does not bypass
-- row-level security. A failure anywhere leaves the store as it was."""

# Where the guard keeps what the store had, for the check at the end: a
# setting local to the transaction, so no object is created for it.
_UPGRADE_FOUND_SETTING = "ccs_upgrade.found"

_UPGRADE_GUARD_DDL = """\
-- One upgrade of this schema at a time: a second waits here until the first
-- ends, then reads the version the first stamped.
SELECT pg_catalog.pg_advisory_xact_lock({lock_key});

{search_path}

-- Refuse before changing anything unless the caller owns the schema, so the
-- new objects are owned as provisioning's are; the store is at a version this
-- script moves, with no table of a later one, which would not be this
-- script's to keep, and every table of its own, which nothing below would
-- create; and the role holds EXECUTE on {witness_fn} by a grant of
-- its own. A superuser may call it without one and a member of the granted
-- role inherits it, but functions granted to either would not reach the role
-- the coordinators use, and nor would functions left to the owner alone.
-- {witness_fn} is found by its name, since its arguments may differ in an
-- older store, and no step drops it, so its grants say which roles the store
-- was provisioned for. Then note which tables and functions the store has, for the check
-- at the end.
DO $ccs$
DECLARE
    v_version integer;
    v_name text;
    v_grantees text[];
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_namespace n JOIN pg_catalog.pg_roles r ON r.oid = n.nspowner
        WHERE n.nspname = '{sch}' AND r.rolname = current_user
    ) THEN
        RAISE EXCEPTION 'ccs: only the owner of schema {sch} may upgrade it'
            USING ERRCODE = '{upgrade_refused}';
    END IF;
    v_version := {sch}.schema_version();
    IF v_version IS NULL OR v_version NOT BETWEEN 1 AND {version} THEN
        RAISE EXCEPTION 'ccs: schema {sch} is at version %, which this upgrade does not move', v_version
            USING ERRCODE = '{upgrade_refused}';
    END IF;
    SELECT t.name INTO v_name FROM (VALUES {tables}) AS t(version, name)
        WHERE t.version > v_version AND pg_catalog.to_regclass('{sch}.' || t.name) IS NOT NULL
        ORDER BY t.version, t.name LIMIT 1;
    IF v_name IS NOT NULL THEN
        RAISE EXCEPTION 'ccs: schema {sch} is at version % but already has a table named %', v_version, v_name
            USING ERRCODE = '{upgrade_refused}';
    END IF;
    SELECT t.name INTO v_name FROM (VALUES {tables}) AS t(version, name)
        WHERE t.version <= v_version AND pg_catalog.to_regclass('{sch}.' || t.name) IS NULL
        ORDER BY t.version, t.name LIMIT 1;
    IF v_name IS NOT NULL THEN
        RAISE EXCEPTION 'ccs: schema {sch} is at version % but has no table named %', v_version, v_name
            USING ERRCODE = '{upgrade_refused}';
    END IF;
    SELECT array_agg(r.rolname ORDER BY r.rolname <> current_user, r.rolname) INTO v_grantees
        FROM pg_catalog.pg_proc p
        CROSS JOIN LATERAL pg_catalog.aclexplode(
            coalesce(p.proacl, pg_catalog.acldefault('f', p.proowner))) a
        JOIN pg_catalog.pg_roles r ON r.oid = a.grantee
        WHERE p.pronamespace = '{sch}'::regnamespace AND p.proname = '{witness_fn}' AND a.privilege_type = 'EXECUTE';
    IF v_grantees IS NULL OR {role_name} <> ALL (v_grantees) THEN
        RAISE EXCEPTION 'ccs: role % holds no EXECUTE of its own on {witness_fn} of schema {sch}', {role_name}
            USING ERRCODE = '{upgrade_refused}';
    END IF;
    IF {role_name} = current_user AND cardinality(v_grantees) > 1 THEN
        RAISE EXCEPTION 'ccs: {witness_fn} of schema {sch} is granted to %: render the upgrade for that role',
            array_to_string(v_grantees[2:], ', ')
            USING ERRCODE = '{upgrade_refused}';
    END IF;
    PERFORM pg_catalog.set_config('{found_setting}', (
        SELECT string_agg(o.key, ',') FROM (
            SELECT 'table ' || c.oid FROM pg_catalog.pg_class c WHERE c.relnamespace = '{sch}'::regnamespace
            UNION ALL
            SELECT 'function ' || p.oid FROM pg_catalog.pg_proc p WHERE p.pronamespace = '{sch}'::regnamespace
        ) AS o(key)
    ), true);
END;
$ccs$;"""

_UPGRADE_FUNCTIONS_HEADER = """\
-- Every function but schema_version(), as provisioning creates it. Replacing
-- one keeps its owner and its grants; one the store lacked, or a step above
-- dropped, is created here."""

_UPGRADE_CHECK_DDL = """\
-- Refuse when anything this script created grants more than provisioning
-- does: a default privilege added since would widen it. The list names what
-- the role may hold on each object; the owner holds the rest. A table or
-- function the store had before this script is not looked at.
DO $ccs$
DECLARE
    v_found text[] := string_to_array(current_setting('{found_setting}'), ',');
    v_grant record;
BEGIN
    SELECT o.kind, o.name, a.privilege_type AS privilege, coalesce(r.rolname, 'PUBLIC') AS grantee INTO v_grant
        FROM (
            SELECT 'table' AS kind, c.oid AS id, c.relname::text AS name, c.relowner AS owner,
                   coalesce(c.relacl, pg_catalog.acldefault('r', c.relowner)) AS acl
                FROM pg_catalog.pg_class c
                WHERE c.relnamespace = '{sch}'::regnamespace AND c.relkind IN ('r', 'p')
            UNION ALL
            SELECT 'function', p.oid, p.proname::text, p.proowner,
                   coalesce(p.proacl, pg_catalog.acldefault('f', p.proowner))
                FROM pg_catalog.pg_proc p WHERE p.pronamespace = '{sch}'::regnamespace
        ) o
        CROSS JOIN LATERAL pg_catalog.aclexplode(o.acl) a
        LEFT JOIN pg_catalog.pg_roles r ON r.oid = a.grantee
        WHERE (o.kind || ' ' || o.id) <> ALL (v_found) AND a.grantee <> o.owner
          AND NOT EXISTS (
            SELECT 1 FROM (VALUES
                {allowed}
            ) AS allowed(kind, name, privilege)
            WHERE r.rolname = {role_name} AND allowed.kind = o.kind AND allowed.name = o.name
              AND allowed.privilege = a.privilege_type
          )
        ORDER BY o.kind, o.name, grantee, privilege LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'ccs: the new % % of schema {sch} grants % to %, which provisioning does not',
            v_grant.kind, v_grant.name, v_grant.privilege, v_grant.grantee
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


def _tables(sch: str) -> list[tuple[int, str]]:
    """Every table with the version that added it. The first version is
    whatever no step adds."""
    added = [(step.version, table) for step in UPGRADE_STEPS for table in step.tables]
    later = {table for _, table in added}
    created = re.findall(rf"^CREATE TABLE (?:IF NOT EXISTS )?{sch}\.(\w+) \(", _render_tables(sch), re.MULTILINE)
    return [*((1, table) for table in created if table not in later), *added]


def _granted_to_role(sch: str) -> list[tuple[str, str, str]]:
    """What the role holds on each object, as (kind, name, privilege)."""
    names = (sig.removeprefix(f"{sch}.").partition("(")[0] for sig in _granted_signatures(sch, _signatures(sch)))
    return [
        *(("table", table, "SELECT") for table in _READABLE_TABLES),
        *(("function", name, "EXECUTE") for name in names),
    ]


def _recreate_functions(sch: str, grantee: str) -> str:
    """Every function but the version's, created or replaced in place, with
    the REVOKE and GRANT provisioning gives each."""
    signatures = _signatures(sch)[:-1]
    functions = re.sub("^CREATE FUNCTION ", "CREATE OR REPLACE FUNCTION ", _render_families(sch), flags=re.MULTILINE)
    executes = _executes(_granted_signatures(sch, signatures), grantee)
    return "\n\n".join((_UPGRADE_FUNCTIONS_HEADER, functions, _revokes(signatures), executes))


def _sql_rows(rows: Iterable[tuple[int | str, ...]]) -> str:
    """Fixed vocabulary rows as the lines of a VALUES list."""
    return ",\n                ".join(
        "(" + ", ".join(str(value) if isinstance(value, int) else f"'{value}'" for value in row) + ")" for row in rows
    )


def render_upgrade_sql(schema: str, role: str) -> str:
    """The script that moves the binding schema ``schema`` from any earlier
    version to :data:`SCHEMA_VERSION`, for a store whose functions are granted
    to ``role``. Raises ValueError on an unsafe schema or role name."""
    sch = _validate_schema(schema)
    grantee = _render_role(role)
    fields = {
        "sch": sch,
        "version": SCHEMA_VERSION,
        "witness_fn": GRANT_WITNESS_FUNCTION,
        "role_name": "current_user" if role == _PROVISIONING_ROLE else f"'{role}'",
        "found_setting": _UPGRADE_FOUND_SETTING,
        "upgrade_refused": UPGRADE_REFUSED_SQLSTATE,
    }
    guard = {"lock_key": _upgrade_lock_key(sch), "search_path": _SEARCH_PATH_DDL, "tables": _sql_rows(_tables(sch))}
    slices = (
        _UPGRADE_HEADER.format(version=SCHEMA_VERSION),
        _UPGRADE_GUARD_DDL.format(**guard, **fields),
        *(step.render(sch) for step in UPGRADE_STEPS),
        _recreate_functions(sch, grantee),
        _UPGRADE_CHECK_DDL.format(allowed=_sql_rows(_granted_to_role(sch)), **fields),
        _UPGRADE_STAMP_DDL.format(sch=sch, version=SCHEMA_VERSION, version_sig=_SCHEMA_VERSION_SIG.format(sch=sch)),
    )
    return "\n\n".join(slices)
