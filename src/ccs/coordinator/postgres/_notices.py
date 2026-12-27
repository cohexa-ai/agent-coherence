# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's preemption notices: at most one queued per agent and
artifact, gone with the artifact. Each write is one call to the store, which
takes the agent's notice lock there, so across coordinators a notice is
popped by one caller only. Times are the caller's, in the caller's clock; the
store never stamps its own."""

from __future__ import annotations

import time
from uuid import UUID

from ccs.coordinator.postgres._connection import _ConnectionMixin
from ccs.coordinator.postgres._wire import _key, _require_int

_SQL_PEEK_NOTICE = (
    "SELECT preempter, preempted_at FROM {sch}.pending_notices "
    "WHERE tenant_id = %s AND agent = %s AND artifact_id = %s"
)

_CALL_RECORD_NOTICE = "SELECT {sch}.record_preemption_notice(%s, %s, %s, %s, %s)"
_CALL_POP_NOTICE = "SELECT notice_preempter, notice_at FROM {sch}.pop_preemption_notice(%s, %s, %s)"
_CALL_POP_NOTICES = (
    "SELECT notice_artifact, notice_preempter, notice_at FROM {sch}.pop_pending_notices(%s, %s, %s)"
)
_CALL_EVICT_NOTICES = "SELECT {sch}.evict_stale_notices(%s, %s)"


class _NoticeMixin(_ConnectionMixin):
    """Recording, popping, reading and evicting preemption notices."""

    def record_preemption_notice(
        self,
        *,
        victim_agent_id: UUID,
        artifact_id: UUID,
        preempter_agent_id: UUID,
        preempted_at_unix_ts: float,
    ) -> None:
        """Queue a notice that ``preempter_agent_id`` preempted
        ``victim_agent_id`` on the artifact, in one call. A queued notice is
        replaced only by a strictly newer one. An artifact the store does not
        hold raises ``KeyError``, a notice racing the artifact's removal
        included, where the SQLite registry raises ``sqlite3.IntegrityError``
        (see the registry module's docstring)."""
        victim, preempter = _key(victim_agent_id), _key(preempter_agent_id)
        params = (victim, _key(artifact_id), preempter, preempted_at_unix_ts)
        self._mutate(_CALL_RECORD_NOTICE, artifact_id, params)

    def pop_preemption_notice(self, agent_id: UUID, artifact_id: UUID) -> tuple[UUID, float] | None:
        """Return the preempter and time of the agent's notice on the
        artifact and delete it, in one call; None when there is none. Of two
        callers popping one notice, one gets it."""
        rows = self._mutate(_CALL_POP_NOTICE, artifact_id, (_key(agent_id), _key(artifact_id)))
        if not rows:
            return None
        ((preempter, preempted_at),) = rows
        return UUID(hex=preempter), preempted_at

    def pop_pending_notices(
        self, agent_id: UUID, *, consume_limit: int | None = None
    ) -> list[tuple[UUID, UUID, float]]:
        """Return every notice queued for the agent as ``(artifact_id,
        preempter_agent_id, preempted_at_unix_ts)``, newest first and, at one
        time, highest artifact id first, and delete the first
        ``consume_limit`` of them, or all when it is None, in one call. Two
        callers popping one agent's notices never both consume one."""
        limit = None if consume_limit is None else _require_int("consume_limit", consume_limit)
        rows = self._mutate(_CALL_POP_NOTICES, agent_id, (_key(agent_id), limit))
        return [(UUID(hex=artifact), UUID(hex=preempter), at) for artifact, preempter, at in rows]

    def peek_preemption_notice(self, agent_id: UUID, artifact_id: UUID) -> tuple[UUID, float] | None:
        """The preempter and time of the agent's notice on the artifact,
        without deleting it; None when there is none."""
        rows = self._read(_SQL_PEEK_NOTICE, _key(agent_id), _key(artifact_id))
        return (UUID(hex=rows[0][0]), rows[0][1]) if rows else None

    def evict_stale_notices(self, *, max_age_sec: float, now_unix: float | None = None) -> int:
        """Delete every notice in the tenant older than ``max_age_sec``
        against ``now_unix``, the caller's clock (now when None), and return
        how many went."""
        now = time.time() if now_unix is None else now_unix
        ((count,),) = self._mutate(_CALL_EVICT_NOTICES, None, (now - max_age_sec,))
        return count
