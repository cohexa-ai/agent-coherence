# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's connection and its core reads.

One autocommit connection per registry, checked at bind and on every
reconnect; one statement per call, sent under the registry's lock, a failure
typed by its SQLSTATE; the coordinator epoch as last read; a terminal close;
the guard that holds that lock across a caller's sequence; and the single-row
reads of an artifact and its agents.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, NamedTuple
from uuid import UUID

from ccs.coordinator.postgres._vocab import SCHEMA_VERSION, SENTINEL_TENANT_ID, STORE_INCARNATION_ARTIFACT_ID
from ccs.coordinator.postgres._wire import (
    _RETRYABLE_SQLSTATES,
    PostgresBindingError,
    PostgresRegistryConfig,
    _Call,
    _classify,
    _key,
    _Kind,
    _session_options,
    _tcp_bounds,
)
from ccs.coordinator.postgres.provisioning import _READABLE_TABLES, _signatures
from ccs.coordinator.registry_protocol import RetentionPolicy, acquire_by_deadline, note_guard_won
from ccs.core.exceptions import CasRetryable, WatchdogAbandoned
from ccs.core.states import MESIState, TransientState
from ccs.core.types import Artifact

if TYPE_CHECKING:
    from threading import Event

# The binding logs under its public module's name, wherever the code sits.
logger = logging.getLogger("ccs.coordinator.postgres.registry")

_SQL_BIND_CHECK = (
    "SELECT current_setting('transaction_isolation'), "
    "(SELECT setting::bigint FROM pg_settings WHERE name = 'lock_timeout'), "
    "(SELECT setting::bigint FROM pg_settings WHERE name = 'statement_timeout'), "
    "{sch}.schema_version(), "
    "(SELECT commit_token FROM {sch}.artifacts WHERE tenant_id = %s AND artifact_id = %s), "
    # Every function the provisioning script creates resolves. The list is
    # the script's own, read at bind, so a function a later script adds is
    # checked with no edit here.
    "NOT EXISTS (SELECT 1 FROM pg_catalog.unnest(%s::text[]) AS f(sig) "
    "WHERE pg_catalog.to_regprocedure(f.sig) IS NULL), "
    # Whether the login holds more than the coordinator role. The login, not
    # the role its session runs as: a superuser whose session switched to the
    # coordinator role, or a login that may switch to the owner without
    # inheriting it, would pass a check of current_user alone. So every role
    # the login may switch to counts, and for each: CREATE on the schema;
    # SELECT on any column of a table the script does not let the role read;
    # INSERT or UPDATE on any column of any table; DELETE, TRUNCATE or TRIGGER
    # on any table, a view or foreign table included, as GRANT ... ON TABLE
    # names them. The tables come from the catalog, so one added after
    # provisioning counts too. Privilege names are written in lowercase, as
    # Postgres accepts them, so none reads as a statement that writes a table.
    "(EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = session_user AND rolsuper) "
    "OR current_user <> session_user "
    "OR EXISTS (SELECT 1 FROM pg_catalog.pg_roles m JOIN pg_catalog.pg_namespace n ON n.nspname = %s "
    "WHERE pg_catalog.pg_has_role(session_user, m.oid, 'member') "
    "AND (pg_catalog.has_schema_privilege(m.oid, n.oid, 'create') "
    "OR EXISTS (SELECT 1 FROM pg_catalog.pg_class c "
    "WHERE c.relnamespace = n.oid AND c.relkind IN ('r', 'p', 'v', 'm', 'f') "
    "AND ((c.relname <> ALL (%s::text[]) AND pg_catalog.has_any_column_privilege(m.oid, c.oid, 'select')) "
    "OR pg_catalog.has_any_column_privilege(m.oid, c.oid, 'insert') "
    "OR pg_catalog.has_any_column_privilege(m.oid, c.oid, 'update') "
    "OR pg_catalog.has_table_privilege(m.oid, c.oid, 'delete') "
    "OR pg_catalog.has_table_privilege(m.oid, c.oid, 'truncate') "
    "OR pg_catalog.has_table_privilege(m.oid, c.oid, 'trigger')))))), "
    "current_setting('fsync'), current_setting('synchronous_commit')"
)
# What the owner of a store this registry refuses does next. The drain comes
# first because the version is checked only when a coordinator connects.
_UPGRADE_ADVICE = (
    "stop every coordinator on the store (agent-coherence-coordinator --prepare-for-migration in each "
    "workspace), then apply the script render_upgrade_sql renders"
)
_NEWER_STORE_ADVICE = "a later release upgraded this store: upgrade this package"

_OVER_PRIVILEGED = (
    "the login has more privilege than the coordinator role is granted: bind as a login that is not a "
    "superuser, does not switch to another role, and holds, itself or through any role it may switch to, "
    "no create privilege on the schema, no insert, update, delete, truncate or trigger privilege on its "
    "tables, and no select privilege beyond the tables the provisioning script grants"
)
_MALFORMED_INCARNATION = "the store's incarnation id is not a UUID, so the binding cannot tell which store it is"
# The driver gives a connect no less than this.
_LEAST_CONNECT_TIMEOUT_SEC = 2
_CALL_START_EPOCH = "SELECT {sch}.start_epoch(%s)"
_CALL_CURRENT_EPOCH = "SELECT {sch}.current_epoch(%s)"
_SQL_ARTIFACT = (
    "SELECT name, version, content_hash, size_tokens, owner_generation "
    "FROM {sch}.artifacts WHERE tenant_id = %s AND artifact_id = %s"
)
# The row and the tenant's coordinator epoch in one statement: the function is
# STABLE, so it answers from the snapshot the row is read from, and an advance
# that commits meanwhile shows in neither or in both.
_SQL_ARTIFACT_WITH_EPOCH = (
    "SELECT name, version, content_hash, size_tokens, owner_generation, {sch}.current_epoch(tenant_id) "
    "FROM {sch}.artifacts WHERE tenant_id = %s AND artifact_id = %s"
)
_SQL_AGENT_ROW = (
    "SELECT state, transient_state, transient_tick, read_generation, granted_at_tick, "
    "last_reclaim_trigger, last_reclaim_tick, last_observed_version "
    "FROM {sch}.agent_states WHERE tenant_id = %s AND artifact_id = %s AND agent = %s"
)
_SQL_AGENT_ROWS = (
    "SELECT agent, state, transient_state FROM {sch}.agent_states WHERE tenant_id = %s AND artifact_id = %s"
)


def _require_time(deadline: float | None) -> None:
    """Refuse to go on past ``deadline``, a :func:`time.monotonic` instant."""
    if deadline is not None and time.monotonic() >= deadline:
        raise CasRetryable(None, "out_of_time")


class _ArtifactRow(NamedTuple):
    """One row of ``_SQL_ARTIFACT``, in its column order."""

    name: str
    version: int
    content_hash: str | None
    size_tokens: int | None
    owner_generation: int

    def as_pair(self, artifact_id: UUID) -> tuple[Artifact, int]:
        """The artifact this row records and its owner generation."""
        artifact = Artifact(
            id=UUID(hex=_key(artifact_id)),
            name=self.name,
            version=self.version,
            content_hash=self.content_hash or None,
            size_tokens=self.size_tokens,
        )
        return artifact, self.owner_generation


class _BindRow(NamedTuple):
    """The bind statement's answer, in its column order."""

    isolation: str
    lock_ms: int
    statement_ms: int
    version: int
    token: str | None
    functions_present: bool
    over_privileged: bool
    fsync: str
    synchronous_commit: str


def _incarnation_hex(token: str) -> str:
    """The store's incarnation token as 32 lowercase hex digits. A token that
    is no UUID leaves the binding unable to tell which store it is talking
    to, so it is refused with fixed words, raised outside the handler so
    neither the token nor the parse error rides along."""
    try:
        incarnation: str | None = UUID(token).hex
    except ValueError:
        incarnation = None
    if incarnation is None:
        raise PostgresBindingError(_MALFORMED_INCARNATION)
    return incarnation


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


class _ConnectionMixin:
    """The connection every family's members send their calls on, the guard,
    and the core reads. The composing class's constructor sets the fields
    annotated here."""

    # A class default, so the property below answers before __init__ ran:
    # Python 3.11's isinstance against the protocol calls every property.
    _incarnation: str | None = None
    # The tenant's coordinator epoch as this registry last read it, None
    # before a bind. A class default for the same reason.
    _epoch: int | None = None
    # Set by close, never cleared: a closed registry dials nothing again.
    _closed: bool = False
    # The abort of the call that holds the guard, None outside one.
    _abort: Event | None = None
    # The server's fsync and synchronous_commit as the last bind read them.
    _bind_durability: tuple[str, str] | None = None
    _pg: Any
    _config: PostgresRegistryConfig
    _lock: threading.RLock
    _conn: Any

    # -- connection -------------------------------------------------------------

    def _sql(self, template: str) -> str:
        return template.format(sch=self._config.schema)

    def _connect(self, deadline: float | None = None) -> Any:
        """A new autocommit connection that passed the bind checks and read
        the tenant's coordinator epoch. That read is a statement of its own:
        a store at an earlier version lacks its function, and has to be
        refused by its version. With a ``deadline`` the connect gets the
        time that is left, or the driver's least when that is less, for each
        address of the server, and no step starts after it."""
        cfg = self._config
        timeout = cfg.connect_timeout_s
        if deadline is not None:
            timeout = min(timeout, max(_LEAST_CONNECT_TIMEOUT_SEC, int(deadline - time.monotonic())))
        # The password is the driver's own argument, so it never sits in a
        # string that could be logged or echoed with the DSN.
        password = {} if cfg.password is None else {"password": cfg.password}
        try:
            conn = self._pg.connect(
                cfg.dsn,
                autocommit=True,
                connect_timeout=timeout,
                options=_session_options(cfg, self._pg.conninfo.conninfo_to_dict(cfg.dsn).get("options")),
                **password,
                **_tcp_bounds(cfg),
            )
        except self._pg.Error:
            raise CasRetryable(None, "connect") from None
        try:
            _require_time(deadline)
            self._check_session(conn)
            _require_time(deadline)
            self._refresh_epoch(conn)
            _require_time(deadline)
        except BaseException:
            conn.close()
            raise
        return conn

    def _bind_params(self) -> tuple[object, ...]:
        """The bind statement's parameters, in its placeholder order."""
        schema = self._config.schema
        return (SENTINEL_TENANT_ID, STORE_INCARNATION_ARTIFACT_ID, _signatures(schema), schema, list(_READABLE_TABLES))

    def _check_session(self, conn: Any) -> None:
        """Refuse a session, schema or login this registry was not written
        for, in one statement bounded by the connection's own timeouts."""
        try:
            with conn.cursor() as cur:
                cur.execute(self._sql(_SQL_BIND_CHECK), self._bind_params())
                row = _BindRow(*cur.fetchone())
        except self._pg.Error as exc:
            lost = conn.closed or isinstance(exc, self._pg.InterfaceError)
            if lost or exc.sqlstate in _RETRYABLE_SQLSTATES:
                raise CasRetryable(None, "bind") from None
            raise PostgresBindingError(
                f"the store failed the bind check (sqlstate {exc.sqlstate})", exc.sqlstate
            ) from None
        self._require_timeouts(row.lock_ms, row.statement_ms)
        self._accept_session(row.isolation, row.version, row.token)
        self._require_posture(row.functions_present, row.over_privileged)
        self._note_durability(row.fsync, row.synchronous_commit)

    def _note_durability(self, fsync: str, synchronous_commit: str) -> None:
        """Keep the server's durability settings as this bind read them. An
        effect record's ``durable`` is read from its own commit instead, since
        a reload can change either setting after the bind, and the effect
        functions pin ``synchronous_commit`` on for their own transactions."""
        self._bind_durability = (fsync, synchronous_commit)
        if fsync != "on":
            logger.warning("the Postgres store runs with fsync off, so an effect record it admits is not durable")

    def _require_timeouts(self, lock_ms: int, statement_ms: int) -> None:
        cfg = self._config
        if (lock_ms, statement_ms) != (cfg.lock_timeout_ms, cfg.statement_timeout_ms):
            raise PostgresBindingError(
                f"the session's timeouts are lock {lock_ms} ms and statement {statement_ms} ms, "
                f"not the configured {cfg.lock_timeout_ms} ms and {cfg.statement_timeout_ms} ms"
            )

    def _require_posture(self, functions_present: bool, over_privileged: bool) -> None:
        """Refuse a store missing a function this registry calls, and, when
        the config requires the coordinator role, a login holding more."""
        if not functions_present:
            raise PostgresBindingError(f"the store lacks a function this registry calls: {_UPGRADE_ADVICE}")
        if over_privileged and self._config.require_app_role:
            raise PostgresBindingError(_OVER_PRIVILEGED)

    def _accept_session(self, isolation: str, version: int, token: str | None) -> None:
        if isolation != "read committed":
            raise PostgresBindingError(f"the session runs at {isolation}, not READ COMMITTED")
        if version != SCHEMA_VERSION:
            advice = _UPGRADE_ADVICE if version < SCHEMA_VERSION else _NEWER_STORE_ADVICE
            raise PostgresBindingError(f"schema version {version}, this registry needs {SCHEMA_VERSION}; {advice}")
        if token is None:
            raise PostgresBindingError("the store has no incarnation id")
        incarnation = _incarnation_hex(token)
        if self._incarnation is not None and incarnation != self._incarnation:
            raise PostgresBindingError("the store's incarnation changed since this registry bound to it")
        self._incarnation = incarnation

    def _live_connection(self, deadline: float | None = None) -> Any:
        if self._closed:
            raise PostgresBindingError("the registry is closed")
        if self._conn is None or self._conn.closed:
            self._conn = self._connect(deadline)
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
            return self._send(self._live_connection(), call)

    def _send(self, conn: Any, call: _Call) -> list[tuple[Any, ...]]:
        try:
            with conn.cursor() as cur:
                cur.execute(call.sql, call.params)
                return cur.fetchall() if cur.description else []
        except self._pg.Error as exc:
            # The driver marks a connection it lost as closed, and the
            # next call reconnects through _live_connection.
            lost = conn.closed or isinstance(exc, self._pg.InterfaceError)
            raise _classify(exc, call, lost) from None

    def _refresh_epoch(self, conn: Any = None) -> str:
        """Read the tenant's coordinator epoch, on ``conn`` while it is being
        bound, and keep it. Only a registry that holds no number asks the
        store to write one for a tenant without: a row that goes missing later
        is refused. Either call may be sent again after a lost answer, so
        both are typed as reads. The caller holds the registry's lock."""
        template = _CALL_START_EPOCH if self._epoch is None else _CALL_CURRENT_EPOCH
        call = _Call(_Kind.READ, None, self._sql(template), (self._config.tenant,))
        ((epoch,),) = self._run(call) if conn is None else self._send(conn, call)
        return self._note_epoch(epoch)

    def _note_epoch(self, epoch: int) -> str:
        """Keep ``epoch`` and return it in decimal. The number only rises, so
        a lower one means the store went back to an earlier state, and
        everything this process learned from the later one is in doubt."""
        if self._epoch is not None and epoch < self._epoch:
            raise PostgresBindingError(
                f"the store's coordinator epoch is {epoch}, below the {self._epoch} this registry read before: "
                "the store went back to an earlier state. If it is the one to serve from, run "
                "agent-coherence-coordinator --advance-epoch --reason '<reason>' in the workspace, or "
                + self._sql("SELECT {sch}.advance_epoch('<tenant>', '<reason>')")
                + " on the store with the tenant from the workspace's pin, then try again"
            )
        self._epoch = epoch
        return str(epoch)

    def _read(self, template: str, *params: object) -> list[tuple[Any, ...]]:
        about = params[0] if params else None
        return self._run(_Call(_Kind.READ, about, self._sql(template), (self._config.tenant, *params)))

    def _mutate(self, template: str, about: object, params: tuple[object, ...]) -> list[tuple[Any, ...]]:
        """One call to a definer function, the tenant passed first."""
        return self._run(_Call(_Kind.MUTATE, about, self._sql(template), (self._config.tenant, *params)))

    def close(self) -> None:
        """Close the connection for good, as the SQLite registry's close is
        terminal: a later call raises ``PostgresBindingError`` without
        dialling, so a handler that outlives a coordinator's shutdown cannot
        write to the store."""
        with self._lock:
            self._closed = True
            self._drop_connection()

    # -- guard ------------------------------------------------------------------

    @contextmanager
    def abort_guard(self, abort: Event | None = None, *, deadline: float | None = None) -> Iterator[None]:
        """Hold this registry's lock across the caller's sequence, as the
        shipped registries do: bounded by ``deadline``, and refusing with
        ``WatchdogAbandoned`` when ``abort`` is set once the lock is won. The
        lock serializes this process's calls only; see the registry module's
        docstring. ``abort`` is kept for the length of the hold: a commit whose
        answer was lost is not sent again once it is set."""
        acquire_by_deadline(self._lock, deadline)
        outer = self._abort
        try:
            if abort is not None and abort.is_set():
                raise WatchdogAbandoned(
                    "handler watchdog timed out while this mutation was blocked "
                    "on the registry lock; aborting before it lands."
                )
            note_guard_won(abort)
            self._abort = outer if abort is None else abort
            yield
        finally:
            self._abort = outer
            self._lock.release()

    def _is_aborted(self) -> bool:
        """Whether the caller that holds the guard has been given up on."""
        return self._abort is not None and self._abort.is_set()

    # -- reads ------------------------------------------------------------------

    @property
    def coordinator_epoch(self) -> str:
        """The tenant's coordinator epoch as this registry last read it, in
        decimal, or empty before a bind. Two of them compare as integers, not
        as text. It is read at every bind, before a session's cut is taken,
        by ``current_epoch``, with a row by
        ``get_artifact_generation_and_epoch`` and at this registry's own
        advance; another registry's advance shows at the next of those. Reading it here sends
        nothing: ``begin_session`` reads it once its cut is pinned, where a
        failed read would report an opened session as an error, and so does an
        ``isinstance`` check on Python 3.11."""
        return "" if self._epoch is None else str(self._epoch)

    @property
    def store_incarnation(self) -> str:
        """The bound store's incarnation id as 32 lowercase hex digits, or
        empty before a bind. Only this binding has it: a workspace that
        served from this store records it, and refuses to start against a
        store that answers another one. It names the store, where
        ``coordinator_epoch`` counts within a tenant of it: two tenants may
        hold one number, and an advance changes the number, not the store."""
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
        return None if row is None else row.as_pair(artifact_id)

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

    def last_observed_version_for(self, artifact_id: UUID, agent_id: UUID) -> int | None:
        row = self._agent_row(artifact_id, agent_id)
        return row.last_observed_version if row else None
