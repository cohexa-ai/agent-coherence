# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's coordinator epoch: the read of the tenant's number, alone or
with an artifact's row, and the advance, which the store decides and records in
one call. The number this
registry last read, and the checks on it, sit with the connection, which reads
it at every bind."""

from __future__ import annotations

from typing import NamedTuple
from uuid import UUID

from ccs.coordinator.postgres._connection import _SQL_ARTIFACT_WITH_EPOCH, _ArtifactRow, _ConnectionMixin
from ccs.coordinator.postgres._vocab import _EPOCH_LOCK_KEY_SQL, _STORE_CLOCK_SQL, EPOCH_REASON_MAX_CHARS
from ccs.coordinator.postgres._wire import AdvanceStillBehind, PostgresBindingError, _Call, _key, _Kind
from ccs.core.types import Artifact

_CALL_ADVANCE_EPOCH = "SELECT {sch}.advance_epoch(%s, %s)"
_SQL_DESCRIBE_STORE = f"SELECT current_database(), session_user, {_STORE_CLOCK_SQL}"
# For an administrator, never sent by this binding. A 64-bit advisory key shows
# in pg_locks as its two halves, with objsubid 1.
_LOCK_HOLDERS_QUERY = (
    "SELECT a.pid, a.usename, a.application_name, a.state, a.xact_start FROM pg_catalog.pg_locks l "
    "JOIN pg_catalog.pg_stat_activity a ON a.pid = l.pid WHERE l.locktype = 'advisory' AND l.granted "
    "AND l.objsubid = 1 AND l.database = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database()) "
    "AND (l.classid::bigint << 32 | l.objid::bigint) = {key};"
)


class StoreDescription(NamedTuple):
    """Which store a registry is bound to, as the store names it, and its
    clock in whole unix seconds. ``login`` is the one an advance records, and
    ``server`` the host and port the driver connected to: a copy on another
    server can have all the other names of its original."""

    server: str
    database: str
    schema: str
    login: str
    clock: int


def epoch_lock_holders_query(schema: str, tenant: str) -> str:
    """The query that shows an administrator which sessions hold the lock an
    advance of ``tenant``'s epoch waits for. ``schema`` is a bound registry's
    own, so it is a plain identifier; a quote in ``tenant`` is doubled."""
    quoted = "'" + tenant.replace("'", "''") + "'"
    key = _EPOCH_LOCK_KEY_SQL.format(sch=schema).replace("p_tenant_id", quoted)
    return _LOCK_HOLDERS_QUERY.format(key=key)


def require_reason(reason: object) -> str:
    """Text the store keeps as given: not blank, no longer than the store's
    bound, with no NUL and nothing UTF-8 cannot carry."""
    if not isinstance(reason, str) or not reason.strip() or "\x00" in reason:
        raise ValueError("the reason must be text that is not blank and holds no NUL")
    if len(reason) > EPOCH_REASON_MAX_CHARS:
        raise ValueError(f"the reason must be at most {EPOCH_REASON_MAX_CHARS} characters, not {len(reason)}")
    try:
        reason.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError("the reason must be text UTF-8 can carry") from None
    return reason


class _EpochMixin(_ConnectionMixin):
    """The members of ``CoordinatorEpochStore``."""

    def current_epoch(self) -> str:
        """The tenant's coordinator epoch as the store last committed it, in
        decimal; ``coordinator_epoch`` answers it from then on. A read never
        waits for an advance in flight."""
        with self._lock:
            return self._refresh_epoch()

    def get_artifact_generation_and_epoch(self, artifact_id: UUID) -> tuple[Artifact, int, str] | None:
        """The artifact, its owner generation and the tenant's coordinator
        epoch from one statement, or None when there is no such artifact. The
        number is never newer than the row: one read in a call of its own
        after the row could be."""
        with self._lock:
            rows = self._read(_SQL_ARTIFACT_WITH_EPOCH, _key(artifact_id))
            if not rows:
                return None
            *columns, epoch = rows[0]
            artifact, generation = _ArtifactRow(*columns).as_pair(artifact_id)
            return artifact, generation, self._note_epoch(epoch)

    def advance_epoch(self, reason: str) -> str:
        """Raise the tenant's coordinator epoch in the store, record
        ``reason``, the login and the store's time with it, and return the new
        number in decimal. Another registry on the tenant sees it at its next
        read of the number.

        Nothing retries it. When the answer is lost it raises
        :class:`~ccs.core.exceptions.CasIndeterminate`: the number may have
        risen, and advancing again only raises it further. On a store that
        went back to an earlier state, one advance may still stay below the
        number this registry read before. The advance is kept, and
        :class:`AdvanceStillBehind` says so."""
        text = require_reason(reason)
        with self._lock:
            ((epoch,),) = self._mutate(_CALL_ADVANCE_EPOCH, None, (text,))
            try:
                return self._note_epoch(epoch)
            except PostgresBindingError as exc:
                raise AdvanceStillBehind(f"the advance to {epoch} was made and recorded, but {exc}") from None

    def describe_store(self) -> StoreDescription:
        """Which store this registry is bound to and what its clock says now,
        for an operator who has to see where a command acted."""
        call = _Call(_Kind.READ, None, _SQL_DESCRIBE_STORE, ())
        with self._lock:
            ((database, login, clock),) = self._run(call)
            reached = self._conn.info
            server = f"{reached.host}:{reached.port}"
        return StoreDescription(server, database, self._config.schema, login, clock)
