# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's connection and its core reads.

One autocommit connection per registry, checked at bind and on every
reconnect; one statement per call, sent under the registry's lock, a failure
typed by its SQLSTATE; the guard that holds that lock across a caller's
sequence; and the single-row reads of an artifact and its agents.
"""

from __future__ import annotations

import logging
import threading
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
    "current_setting('fsync'), current_setting('synchronous_commit')"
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
_SQL_AGENT_ROWS = (
    "SELECT agent, state, transient_state FROM {sch}.agent_states WHERE tenant_id = %s AND artifact_id = %s"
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


class _ConnectionMixin:
    """The connection every family's members send their calls on, the guard,
    and the core reads. The composing class's constructor sets the fields
    annotated here."""

    # A class default, so the property below answers before __init__ ran:
    # Python 3.11's isinstance against the protocol calls every property.
    _incarnation: str | None = None
    # The server's fsync and synchronous_commit as the last bind read them.
    _bind_durability: tuple[str, str] | None = None
    _pg: Any
    _config: PostgresRegistryConfig
    _lock: threading.RLock
    _conn: Any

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
        params = (SENTINEL_TENANT_ID, STORE_INCARNATION_ARTIFACT_ID)
        try:
            with conn.cursor() as cur:
                cur.execute(self._sql(_SQL_BIND_CHECK), params)
                isolation, lock_ms, statement_ms, version, token, fsync, synchronous_commit = cur.fetchone()
        except self._pg.Error as exc:
            lost = conn.closed or isinstance(exc, self._pg.InterfaceError)
            if lost or exc.sqlstate in _RETRYABLE_SQLSTATES:
                raise CasRetryable(None, "bind") from None
            raise PostgresBindingError(
                f"the store failed the bind check (sqlstate {exc.sqlstate})", exc.sqlstate
            ) from None
        self._require_timeouts(lock_ms, statement_ms)
        self._accept_session(isolation, version, token)
        self._note_durability(fsync, synchronous_commit)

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

    def _accept_session(self, isolation: str, version: int, token: str | None) -> None:
        if isolation != "read committed":
            raise PostgresBindingError(f"the session runs at {isolation}, not READ COMMITTED")
        if version != SCHEMA_VERSION:
            upgrade = " (apply the script render_upgrade_sql renders to move it)" if version < SCHEMA_VERSION else ""
            raise PostgresBindingError(f"schema version {version}, this registry needs {SCHEMA_VERSION}{upgrade}")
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

    def _mutate(self, template: str, about: object, params: tuple[object, ...]) -> list[tuple[Any, ...]]:
        """One call to a definer function, the tenant passed first."""
        return self._run(_Call(_Kind.MUTATE, about, self._sql(template), (self._config.tenant, *params)))

    def close(self) -> None:
        """Close the connection. A later call reconnects, where the SQLite
        registry's close is terminal (see the registry module's docstring)."""
        with self._lock:
            self._drop_connection()

    # -- guard ------------------------------------------------------------------

    @contextmanager
    def abort_guard(self, abort: Event | None = None, *, deadline: float | None = None) -> Iterator[None]:
        """Hold this registry's lock across the caller's sequence, as the
        shipped registries do: bounded by ``deadline``, and refusing with
        ``WatchdogAbandoned`` when ``abort`` is set once the lock is won. The
        lock serializes this process's calls only; see the registry module's
        docstring."""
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

    def last_observed_version_for(self, artifact_id: UUID, agent_id: UUID) -> int | None:
        row = self._agent_row(artifact_id, agent_id)
        return row.last_observed_version if row else None
