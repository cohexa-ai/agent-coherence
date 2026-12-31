# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A registry on a Postgres store, for one coordinator per workspace on one machine.

:class:`PostgresArtifactRegistry` hosts the coordinator's registry on the
schema :func:`ccs.coordinator.postgres.provisioning.render_provisioning_sql`
renders. Every change is one call to one of that schema's ``SECURITY DEFINER``
functions, sent as its own autocommit statement. Each function takes the
anchor row of every artifact it changes before it reads that artifact, and
re-checks everything it decides on under that lock, so writers in different
processes or hosts are arbitrated by the store, not by a lock in any one
process. Reads are single tenant-scoped statements.

Single point of failure. One Postgres primary orders every decision of every
coordinator on the store, so it is their single point of failure: while it
cannot be reached, nothing is decided and each call raises as Errors below
says. Nothing here replicates the store or fails it over, and a store that
answers with another incarnation id after the first bind is refused.

Complete. ``complete`` is ``True``: the class hosts every member of the
registry contract. That is every base member: artifact registration and
removal, the session, checkpoint and transfer-record members, caller
principals, heartbeats, reclamation records, forgetting an agent, and the
reads they depend on. It is every member of the foreign-write detection
surface and of the SQLite-extended surface too, the preemption notices, the
extended reads and the status snapshot among them, so the class satisfies
all three registry protocols. It also hosts the effect-outcome record, the
separate ``EffectRecordStore`` capability: see Effect records below.

Declaration. ``tier_record`` states how the store decides a commit, the server
version and settings that was checked on, the bounds on one statement, and,
under ``exemptions``, what this registry lacks or nobody tested. The bind does
not read it.

Selection. A coordinator builds this registry when ``CCS_REGISTRY_URL``
selects Postgres (:mod:`ccs.coordinator.backend_selection`), with
``require_app_role`` set and under the tenant the workspace pin names. A bind
it refuses refuses the coordinator's start; nothing falls back to SQLite.
``store_incarnation`` reports the bound store's incarnation id, which a first
start records in the workspace pin and every later start compares before it
serves. It is no registry member, and the pin never takes the id from
``coordinator_epoch``. Constructed directly, it runs only the bind checks
below.

Layout. This module composes the class from one mixin per family, each in its
own private module over the binding's leaf ``_wire``: the connection, the
guard and the core reads (``_connection``), the conflict counts and callbacks
(``_counters``), the commits and transitions (``_arbitration``, built on the
counts), the write grant (``_writes``), a commit whose answer was lost
(``_lost_commit``), registration, removal and an artifact's body reads
(``_lifecycle``), sessions, checkpoints, transfer records, caller
principals, heartbeats, reclamation records and forgetting an agent
(``_agents``), the sweep (``_liveness``), preemption notices (``_notices``), foreign-write detection
(``_detection``), effect records (``_effects``), the coordinator epoch
(``_epoch``), and the extended reads and the status snapshot (``_snapshot``).
This module adds the constructor and the transfer decision, looked up here on
every transfer.

Effect records. A record is kept per tenant, and the store keeps only its
digests, never a payload or evidence body. A begin and a settle each read
and decide here with the shared rules, then apply in one call that checks
again what was decided on: a begin under the anchors of the rows its basis
names, so no commit to an input lands between its compare and its insert,
and of two racing begins on one key exactly one is admitted; a settle fenced
on the record still being ``unknown``. Each commits with
``synchronous_commit`` on, and an admission's ``durable`` reports whether
its own commit was written durably (the server's ``fsync`` at that commit),
which covers a crash and restart of that server and nothing beyond it. The
reconciler is the caller's per call, as on the shipped registries; the store
keeps none, so on a tenant shared by coordinators each one's reconciler
decides the settles it takes.
A lost answer to a begin or a settle raises ``CasIndeterminate``: the record
may have been written, so the caller reads it.

Coordinator epoch. The store keeps one number per tenant that only rises, and
``coordinator_epoch`` answers it in decimal as this registry last read it: at
every bind, before a session's cut is taken, at ``current_epoch``, with a row
at ``get_artifact_generation_and_epoch`` and at its own advance. So two
registries on a tenant can answer different numbers for a while, never one
above the store's. The first bind of a tenant writes the number at the store's
clock; a restart, a reconnect and an upgrade leave it as it is.
``advance_epoch(reason)`` raises it to one above the last or to the clock,
whichever is higher, and records the reason, the login and the store's time in
the same step, with ``synchronous_commit`` on. The three methods are the
``CoordinatorEpochStore`` capability. An advance ends no grant, session or
record, and a coordinator that was serving goes on serving. What it ends is
what was read before it: a commit that names the number it read under, or has
to name one, is compared with the store's inside the call that decides it and
refused when the number is below. A commit that names none, and of which none
is required, is not compared: that is every commit made in this process and
every one of a client on the coordinator's own machine. A store whose number is below one this registry read, or that
lost it, went back to an earlier state: a reconnect and every call that reads
the number then raise :class:`PostgresBindingError`. After a restore, advance
the number once before a coordinator serves from the store: a registry that
starts on it holds no earlier number to tell by.

Hash-only. The store keeps content hashes, not bodies, as the SQLite registry
does without retention: ``retention_meta()`` answers ``(False, None)``,
``get_content`` answers empty bytes for a registered artifact and ``None``
for an unknown one, and the two version reads raise
:class:`~ccs.core.exceptions.RetentionNotDeclared`.

The read-generation fence, stated exactly: An ABSENT read-generation is
ADMITTED (version-CAS arbitrates it -- a plain OCC writer that never
established a fence claim). A PRESENT read-generation equal to the owner
generation WINS. Only a PRESENT and superseded read-generation is REJECTED. A
reclaim-zombie is never absent, so admit-on-absent removes no coverage.

Across hosts, each call is atomic, not each sequence of calls. The
coordinator's own multi-call paths (fetch, invalidate and release) were atomic
only because one process held its registry lock across them. ``abort_guard``
still takes this registry's in-process lock, with its deadline and abort
semantics, but a writer in another process does not wait for it. The store
keeps the single writer and refuses a stale commit; what remains is reported,
not silently lost:

- A read that takes a grant (``CoordinatorService.fetch``) looks at the
  holders and then grants in later calls. When one of those is refused with
  ``OtherHolder``, the reader's own transient is left for the transient sweep
  to clear.
- A transfer record's status write relabels whatever record the path holds
  when it runs. When another host supersedes the record between a caller's
  read and its status write (settling a handoff, or labelling it after a won
  compare-and-swap commit), the new record takes the label meant for the old
  one and the caller is told its write landed. No status write is conditioned
  on the record read.

The coordinator does not commit by the persist and the promotion here. A caller
that does can have its persist land and a later call fail, or be refused once
another writer has taken the grant. The version has then moved, and the refused
promotion raises :class:`~ccs.core.exceptions.CommitUnconfirmed`.

A write grant is one call. ``one_step_operations`` names ``acquire_write``, so
the coordinator sends a write whole, and the store does the rest in one
transaction under the artifact's anchor. It refuses the giver of a handoff that
is still live, then, when the caller asked for it, a writer that would displace
another holder. Else it ends every other agent's copy, gives the caller
EXCLUSIVE and labels the live handoff. A refusal leaves nothing behind but the
anchor's count, and a call that fails leaves nothing at all, unless its answer
was lost: then the grant may stand. What it does not see is a commit that was
recorded through another process and whose bytes are not on disk yet: that mark
is in the memory of the process that recorded the commit.

A commit under a write grant is one call too. ``one_step_operations`` names
``commit_held``. Under the artifact's anchor the store refuses the giver of a
live handoff, an agent that does not hold the artifact for writing, one whose
claim is out of date, and a commit whose coordinator read another version than
the one there is. Else it writes the version, ends every other agent's copy and
marks the writer MODIFIED. So a commit that fails partway leaves nothing behind,
and one that landed ends no copy and no grant taken after it. The last of those
refusals is :class:`~ccs.core.exceptions.CasRetryable` with the cause
``commit_version_moved``: the grant stands, and nothing retries for the caller.
A lost answer leaves the whole commit in doubt, never a part of it.

Lost answers. A version-checked commit, one of ``commit_cas``,
``commit_cas_if_basis``, ``commit_all`` and ``commit_held``, does not leave that
doubt to its caller when its connection ends before the answer. The registry
connects again and has the store cancel the commit, by a token the commit
carried. If it had landed, the caller gets the win, whatever was written since.
If not, it can never land, even when it still arrives, and the registry sends it
again under a new token and gives the caller the store's answer to that. This
goes on for ``lost_commit_timeout_ms`` and the one statement or connect that is
open then, with the registry's lock held. A connect has at least two seconds for
each address of the server. Two answers are left for the rest.
:class:`~ccs.core.exceptions.CasIndeterminate` says that the store did not tell
in that time, that the artifact is gone, or that the registry refuses the store
it reached. ``CasRetryable`` with the cause ``commit_cancelled`` says that nothing
landed and nothing was sent again, because the time was over or the caller had
been given up on. A win found this way names every copy that is not valid by
then, one that something else ended included, but not that of an agent that has
read the artifact again since. The store is not asked about the persist, a
grant, a state change or any other change: they raise ``CasIndeterminate`` as
Errors below says.

Registration. Registering, resolving and removing an artifact each take a
lock on its name in the store, so two coordinators resolving one new name get
one id, and a registration waits out a removal of its name in flight. Two
rules go beyond the SQLite and in-memory registries, which keep neither:

- A name's owner generation starts at 0 and, once the name is removed,
  continues one above the last generation it reached, whatever id registers
  it next, so a generation pair read before a removal never equals one read
  after it. The shipped registries restart a re-registered name at 0.
- A removed id is never registered again: ``register_artifact`` raises
  ``ValueError`` for it, as for an id or a name a live artifact has, so a
  session pin or a recorded basis naming the id keeps naming a vanished
  artifact.

A removal deletes the artifact's anchor first, so it waits out every writer
already holding the artifact, every later writer finds the artifact missing,
and a basis commit naming it answers ``BasisMoved`` with the artifact
vanished. Its agent rows, commit tokens, transfer record and queued notices
go with it; session pins and checkpoint members that name it stay. Names are
matched exactly as given, as on a SQLite registry with no fold index: the
fold arguments of ``resolve_or_register`` and ``lookup_artifact_id_by_name``
are accepted and unused, and no name kind is stored.

Errors. The store's answer, never its message, decides what a failed call
raises. A connection lost after a call was sent raises
:class:`~ccs.core.exceptions.CasIndeterminate` for a call that changes state,
a version-checked commit only when the store did not tell, and
:class:`~ccs.core.exceptions.CasRetryable` for a read, and the next call
reconnects. A server that answered with an error on a live connection rolled
the statement back, so the outcome is known: a serialization failure, a
deadlock, or a lock or statement timeout raises ``CasRetryable`` (nothing
landed), as does a connection that could not be opened or was lost during
the bind check; a missing artifact raises ``KeyError``; a missing comparand,
an artifact named twice in a batch, or a refused registration raises
``ValueError``; a forget refused for a write grant raises
:class:`~ccs.core.exceptions.ForgetRefused`, a ``ValueError``; any other error
raises :class:`PostgresBindingError` naming only its SQLSTATE. No raised
error carries the driver's message or chains the driver's exception. Declared
divergences from the SQLite registry's errors: a registration naming a live
id or name raises ``ValueError`` where the SQLite registry lets
``sqlite3.IntegrityError`` out; a notice for an artifact the store does not
hold raises ``KeyError`` where the SQLite registry raises
``sqlite3.IntegrityError`` from its foreign key; and ``ForgetRefused`` names
the agent but not the file, where the SQLite registry's names one file the
grant is held on: the file is only in the store's message, which is never
read.

Transfers. ``transfer_grants`` decides every path with the decision the
shipped registries share, from one read of the paths, and sends the result to
one function that takes each path's anchor and writes only if the paths are
as decided; paths that moved in between are decided again, a few times at
most. The holder's move goes through the grant transition. A successor is
known when the caller resolved it, when a principal is bound to it in the
tenant, or when it holds a grant row there.

Caller principals. The first principal and mint nonce claimed for an
identity in the tenant are bound and never rebound: a claim inserts the pair
if the identity has none and then, in a statement of its own, reads the pair
bound, so a claim that met a concurrent first claim on another host waits for
it and returns the winner's pair. The store's principal table is not
readable by the calling role; a principal comes back only from the two
functions that take its identity. This registry declares, through
``is_principal_store_shared``, that other coordinators bind principals in its
store, so a coordinator service keeps only bound answers in its cache and
reads the store again for an identity it last found unbound; a principal
bound through one coordinator is then honoured by every other.

Clocks. Heartbeat, grant, reclamation and transient stamps are the store's
clock, in whole seconds since the epoch, read inside the store's function
after any wait for the artifact's anchor. The tick a caller passes to those
members must be an int and is neither stored nor compared. Effect-record
times, the tick a session was created at, transfer-record, checkpoint and
notice times, and detection tick and note times are the caller's, stored as
sent. ``artifacts.updated_at`` is the server's clock:
``get_artifact_updated_at`` and ``status_snapshot`` answer it in seconds
since the epoch, and transfer-record eviction ages a record from the later
of its own time and that one, so it compares the caller's cutoff with the
server's clock too.

Liveness and agent records. A heartbeat stores the time the store took it, so
a stamp from a clock that ran ahead lasts only until the agent's next one. A
grant's stamp is the start of the unbroken hold: going from EXCLUSIVE to
MODIFIED keeps it. A reclamation record is written on the agent's row after the
artifact's anchor, and a missing artifact or row makes it a no-op.
``valid_holders`` lists the agents that are not INVALID, in binary order of
their keys.

Forgetting an agent reads the artifacts it has rows on once, takes their
anchors in binary order, and then, in a statement of its own, checks every
row of the agent for a write grant, refusing on any. A grant landing on an
artifact the agent already has a row on is therefore waited out and refuses
the forget, or lands after it; the forget deletes and invalidates rows only on
the artifacts whose anchors it took, and deletes the agent's heartbeat and
every notice queued for it. It leaves a mark, the agent and the store's time,
by which the sweep ends a SHARED grant that landed beside the forget.

The sweep. The store decides each reclaim: ``sweep_candidates`` lists the pairs
due, and ``sweep_pair`` judges one of them again under the artifact's anchor
and moves it, the owner generation and the state in that one call. A grant
renewed or a heartbeat sent before the call reads the pair is seen, and a pair
is judged by the store's clock, never by an instant this process sends. The
class declares this in ``liveness_record``, so the coordinator service calls
these members and refuses its own two passes over this registry. A holder past
every threshold still commits until a sweep has moved its pair.

Notices. A preemption notice is queued per agent and artifact and replaced
only by a strictly newer one; a pop returns an agent's notices newest first,
at one time highest artifact id first in binary order, and deletes as many of
the first as the caller can deliver. Every write of one agent's notices takes
that agent's lock in the store, so across coordinators a notice is delivered
at most once: of two pops of one agent, the later reads only what the earlier
left. A notice goes with its artifact, one recorded while the artifact's
removal is in flight included: that record waits for the removal and then
raises ``KeyError``.

Detection. Each registry mints its own detector run id when it is built,
with no I/O, and ``close_detection_run`` replaces it without writing, so
each coordinator on a tenant records its own runs and a tick after a close
opens a new one. Foreign-write counts and the edge that suppresses a repeat,
the content and outcome last counted, are kept per artifact, as the SQLite
registry keeps them; no detection table refers to an artifact, so a removal
leaves its records.

Conflict counts. Every refused commit is counted per tenant, artifact, agent
and reason, as both shipped registries count it, by the store function that
refused it and in the same transaction: each ``version_mismatch``,
``other_holder`` and ``stale_read_generation`` of ``commit_cas``, a basis
commit's refusal through it, and each refused member of a refused
``commit_all``. A moved basis, corruption, a win and a refused grant count
nothing, and nor does a batch that a later member turned into corruption.
``conflict_outcome_totals`` reads the tenant's counts, so every handle on the
tenant reads the same totals, after a close and a reopen too, and a handle
for another tenant reads none of them; a removal leaves an artifact's counts.
``conflict_callbacks`` are this process's own: they fire for each refusal
whose answer reached this process, after the call returns and the binding
has let go of the lock it took for that call, where the SQLite registry fires
them before it lets go of its lock, and a refused ``commit_all`` fires them
in binary order of its members' keys, where the SQLite registry follows the
order of the caller's mapping. A callback's ``Exception`` is logged and
changes no answer, and a ``BaseException`` propagates with the count already
in the store. Neither is a member of the registry protocols.

Extended reads and status. An agent's holdings, the names under a prefix,
an artifact's update time and its last writer are each one tenant-scoped
read. A prefix matches the names under it as the SQLite registry's ``LIKE``
matches them, ``%`` and ``_`` literally and ASCII letters in either case, and
the name equal to it exactly. No fold index is kept, so ``fold_bucket_peers``
answers no peers without reading the store. ``status_snapshot`` reads every
part of its answer, each part scoped to the tenant, in one statement, where
the SQLite registry reads its parts under one lock hold; it is not offered as
a consistent read of several artifacts across hosts.

Close. ``close`` is terminal, as the SQLite registry's is: it drops the
connection, and a later call raises :class:`PostgresBindingError` without
opening a new one, so a handler that outlives a coordinator's shutdown drain
cannot write to the store.

Sessions. The store keys a session by the SHA-256 of its token and lists it
only by the SHA-256 of that key, so no token leaves this process. The sweep's
enumeration names a session this registry captured by its token and any other
by a :class:`SessionHandle`, which ``release_session`` accepts and every read
ignores.

Binding. The constructor refuses ``retain_versions=True`` with
:class:`~ccs.core.exceptions.RetentionNotDeclared` before it imports the
driver, and refuses, before connecting, an unsafe schema name and a tenant
that is empty, holds NUL, or is the store's reserved tenant. A configured
password reaches the driver as its own argument, never joined into the DSN,
and the configuration's repr shows neither. The constructor then refuses,
in one statement at bind and on every reconnect, a session that is not at
READ COMMITTED, a schema whose ``schema_version()`` is not the one this
module was written for, a session whose ``lock_timeout`` and
``statement_timeout`` are not the configured ones (a pooler that drops
startup options), a store in which any function the provisioning script
creates does not resolve, which the upgrade script puts back unless it is
one of the two that script starts from, and, after the first bind, a store
whose incarnation id has changed. The function list is the script's own,
read at bind. With ``require_app_role`` set in the
configuration, it also refuses a login with more privilege than the
provisioning script grants the coordinator role: a superuser login, a
session whose role differs from its login (set through the URL's options or
the role's own defaults), or a login that, itself or through any role it may
switch to, an un-inherited membership included, holds the create privilege
on the schema, the insert or update privilege on any column of any of its
tables, the delete, truncate or trigger privilege on any of them, or the
select privilege on any column of a table the script does not let the
coordinator role read. The schema's tables are read from the catalog, so a
table added after provisioning is covered. A dev store whose
function bodies differ under the same signatures, at the same schema
version, passes the check: the upgrade script replaces every body. The
timeouts are connection options, so they bound the bind check itself; a
lock or statement timeout there raises ``CasRetryable``. A connection that
passed reads the coordinator epoch next, in a statement of its own. Keys are
``UUID.hex``, as the SQLite registry stores them, and states are stored by
name.

Residuals. Beyond the commit paths above, these remain across coordinators
and are stated here rather than lost:

- An id one coordinator resolved or registered can be removed through another
  before the caller's next call, which then raises ``KeyError``.
- ``CoordinatorService.delete`` lists an artifact's holders and then removes
  it in separate calls, between which it holds only this process's lock. A
  grant made through another coordinator in between gets no invalidation
  signal, a holder released there in between is still signalled, and a
  commit landing in between leaves the signals naming the version read
  before it.
- ``forget_agent`` leaves a grant on an artifact the agent had no row on when
  the forget read its rows, if it lands while the forget runs. A MODIFIED or
  EXCLUSIVE one either refuses the forget, when it committed before the
  write-holder check, or is left with no heartbeat, so the sweep reclaims it;
  a SHARED one is counted as a reader until the next sweep ends it. The mark
  that sweep reads stays at least 300 seconds, so a grant that first becomes
  visible later than that is not ended.
- An identity used again after it was forgotten loses its SHARED grants at
  each sweep, for as long as it takes new ones between sweeps, and has to read
  again. A forget is for an identity that never acts again.
- Any holder of the coordinator role can recover the bound principal and
  mint nonce of every identity it names, since a claim of a bound identity
  returns the pair bound to it, and identities are readable in agent rows
  across tenants. The unreadable principal table stops a table-wide read
  only. Session rows are read only by naming a digest of a secret token;
  principals have no such protection, and closing this needs a store-side
  check that never returns a principal to a caller lacking it, a change to
  the principal members.
- One coordinator per tenant; more than one is not supported in this release.
- Notice times come from the calling host's clock, so with clocks apart the
  replacement rule and eviction compare times from different clocks.
- Detection by more than one observer is not claimed. Every coordinator on a
  tenant shares one edge per artifact, so a host whose tree is clean can
  clear the edge of content another host still sees, which that host then
  counts again; and ``detection_runs`` lists the runs of every coordinator on
  the tenant, so a coordinator whose own detector never ran reads another's
  runs as coverage, and an empty answer means no coordinator there ran one.
- A refusal whose answer is lost was counted by then. A version-checked commit
  is sent again and refused again, so it counts twice and fires its callbacks
  once. A cancelled attempt that reaches the server after the next one has won
  is refused over its version, which is counted too and fires nothing.
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from typing import Any
from uuid import UUID

from ccs.coordinator.backend_contract import BACKEND_SOURCED_LIVENESS
from ccs.coordinator.postgres._agents import _AgentMixin
from ccs.coordinator.postgres._arbitration import _ArbitrationMixin
from ccs.coordinator.postgres._arbitration import _TransitionFlags as _TransitionFlags
from ccs.coordinator.postgres._checkpoints import _CheckpointMixin
from ccs.coordinator.postgres._detection import _DetectionMixin, _new_run_id
from ccs.coordinator.postgres._effects import _EffectMixin
from ccs.coordinator.postgres._epoch import _EpochMixin
from ccs.coordinator.postgres._lifecycle import _LifecycleMixin
from ccs.coordinator.postgres._liveness import _LivenessMixin
from ccs.coordinator.postgres._notices import _NoticeMixin
from ccs.coordinator.postgres._principals import _PrincipalMixin
from ccs.coordinator.postgres._sessions import SessionHandle, _SessionMixin
from ccs.coordinator.postgres._sessions import _reap_handle as _reap_handle
from ccs.coordinator.postgres._sessions import _session_key as _session_key
from ccs.coordinator.postgres._snapshot import _SnapshotMixin
from ccs.coordinator.postgres._tier_record import POSTGRES_TIER_RECORD
from ccs.coordinator.postgres._transfers import _TransferMixin
from ccs.coordinator.postgres._wire import PostgresBindingError, PostgresRegistryConfig
from ccs.coordinator.postgres._wire import _Call as _Call
from ccs.coordinator.postgres._wire import _classify as _classify
from ccs.coordinator.postgres._wire import _key as _key
from ccs.coordinator.postgres._wire import _Kind as _Kind
from ccs.coordinator.postgres._wire import _require_int as _require_int
from ccs.coordinator.postgres._wire import _session_options as _session_options
from ccs.coordinator.postgres._wire import _tcp_bounds as _tcp_bounds
from ccs.coordinator.postgres._writes import _WriteMixin
from ccs.coordinator.registry_protocol import TransferDecision, TransferPathView, TransferRequest, decide_transfer_grant
from ccs.core.exceptions import RetentionNotDeclared

__all__ = [
    "PostgresArtifactRegistry",
    "PostgresBindingError",
    "PostgresRegistryConfig",
    "SessionHandle",
]


class PostgresArtifactRegistry(
    _ArbitrationMixin,
    _LifecycleMixin,
    _SessionMixin,
    _CheckpointMixin,
    _TransferMixin,
    _PrincipalMixin,
    _AgentMixin,
    _LivenessMixin,
    _NoticeMixin,
    _DetectionMixin,
    _EffectMixin,
    _EpochMixin,
    _WriteMixin,
    _SnapshotMixin,
):
    """The coordinator's registry on a shared Postgres store. See the module
    docstring for what it hosts, what it refuses at bind, what a failed call
    raises, and what remains across coordinators."""

    complete = True
    # Coordinators on other hosts bind principals in this store, so an
    # identity a service found unbound can be bound without that service
    # binding it; the service reads this once and caches bound answers only.
    is_principal_store_shared = True
    # The store decides each reclaim by its own clock, so the service calls its
    # sweep and refuses the two passes that compare stamps with a caller's tick.
    liveness_record = BACKEND_SOURCED_LIVENESS
    # The coordinator's sequences this store takes in one call, each a method of
    # that name; the service runs the others itself (ccs.coordinator.store_steps).
    one_step_operations = frozenset({"acquire_write", "commit_held"})
    # Every commit call takes the coordinator epoch the commit names and
    # compares it in the store (ccs.coordinator.store_steps).
    compares_coordinator_epoch = True
    # What this binding declares at its tier. A plain class attribute, so it is
    # read without a store.
    tier_record = POSTGRES_TIER_RECORD
    # The two attributes the coordinator's server reads beyond the registry
    # protocols: this registry holds no single-writer lock, so names stay
    # exact, and keeps no fold index. Plain class attributes, never
    # properties: Python 3.11's protocol ``isinstance`` reads properties.
    holds_writer_lock = False
    fold_index_profile = None

    def __init__(self, config: PostgresRegistryConfig, *, retain_versions: bool = False) -> None:
        # The keyword the SQLite registry takes, refused before anything else:
        # this store keeps no bodies, so it has no versions to retain.
        if retain_versions:
            raise RetentionNotDeclared("retain_versions")
        try:
            import psycopg  # noqa: PLC0415 - deferred so the module imports without the extra
        except ImportError as exc:
            raise ImportError(
                "the Postgres registry needs the coherent-row extra: pip install 'agent-coherence[coherent-row]'"
            ) from exc
        self._pg: Any = psycopg
        self._config = config
        self._lock = threading.RLock()
        # This process's observers of refused commits, as the shipped
        # registries keep them: a plain list, never a property.
        self.conflict_callbacks: list[Callable[[UUID, UUID, str], None]] = []
        self._incarnation = None
        self._epoch = None
        self._conn: Any = None
        # Reap handle to token, for the sessions this registry captured, so
        # its enumeration names them by token as the shipped registries do.
        self._captured: dict[str, str] = {}
        # This registry's detector run, minted here and written only by its
        # first tick, so a coordinator whose detector never ticks leaves no run.
        self._detection_run_id = _new_run_id()
        with self._lock:
            self._conn = self._connect()

    def _decide_transfer(self, request: TransferRequest, view: TransferPathView, **context: Any) -> TransferDecision:
        """The shared transfer decision, looked up in this module each time it
        is called, so replacing ``decide_transfer_grant`` here changes what
        every transfer decides."""
        return decide_transfer_grant(request, view, **context)

