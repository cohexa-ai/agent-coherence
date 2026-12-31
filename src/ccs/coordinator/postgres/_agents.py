# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's liveness and agent records: each agent's heartbeat, the
reclamation record on one agent's row, the holders of an artifact, and the
forget of an agent that has ended, each one call to the store. The store stamps
a heartbeat and a reclamation with its own clock; the tick a caller sends is
checked and otherwise unused."""

from __future__ import annotations

from uuid import UUID

from ccs.coordinator.postgres._connection import _ConnectionMixin
from ccs.coordinator.postgres._wire import _key, _require_int
from ccs.coordinator.registry_protocol import ReclamationSlot
from ccs.core.states import MESIState

_SQL_HEARTBEAT = "SELECT last_tick FROM {sch}.heartbeats WHERE tenant_id = %s AND agent = %s"
_SQL_VALID_HOLDERS = (
    "SELECT agent FROM {sch}.agent_states WHERE tenant_id = %s AND artifact_id = %s AND state <> %s "
    'ORDER BY agent COLLATE "C"'
)

_CALL_RECORD_HEARTBEAT = "SELECT {sch}.record_heartbeat(%s, %s, %s)"
_CALL_RECORD_RECLAMATION = "SELECT {sch}.record_last_reclamation(%s, %s, %s, %s, %s)"
_CALL_FORGET = "SELECT {sch}.forget_agent(%s, %s)"


class _AgentMixin(_ConnectionMixin):
    """Heartbeats, reclamation records, holders and forgetting an agent."""

    # -- heartbeats ---------------------------------------------------------------

    def record_heartbeat(self, agent_id: UUID, now_tick: int) -> None:
        """Stamp the agent's heartbeat with the store's clock, in one call.
        ``now_tick`` is checked and not stored."""
        self._mutate(_CALL_RECORD_HEARTBEAT, agent_id, (_key(agent_id), _require_int("now_tick", now_tick)))

    def last_heartbeat_tick(self, agent_id: UUID) -> int | None:
        """When the agent last sent a heartbeat, in whole seconds of the
        store's clock, or None when it never has."""
        rows = self._read(_SQL_HEARTBEAT, _key(agent_id))
        return rows[0][0] if rows else None

    # -- reclamation records ------------------------------------------------------

    def record_last_reclamation(self, agent_id: UUID, artifact_id: UUID, trigger: str, tick: int) -> None:
        """Record ``trigger`` on the agent's row, stamped with the store's
        clock, in one call that takes the artifact's anchor first. ``tick`` is
        checked and not stored. A missing artifact or row changes nothing and
        raises nothing."""
        params = (_key(artifact_id), _key(agent_id), trigger, _require_int("tick", tick))
        self._mutate(_CALL_RECORD_RECLAMATION, artifact_id, params)

    def get_last_reclamation(self, agent_id: UUID, artifact_id: UUID) -> ReclamationSlot | None:
        """The trigger last recorded on the agent's row and when, by the
        store's clock, or None."""
        row = self._agent_row(artifact_id, agent_id)
        if row is None or row.last_reclaim_trigger is None:
            return None
        return (row.last_reclaim_trigger, row.last_reclaim_tick)

    # -- holders and forgetting -----------------------------------------------------

    def valid_holders(self, artifact_id: UUID) -> list[UUID]:
        """The agents not INVALID on the artifact, in binary order of their
        keys; empty for an artifact this tenant does not have."""
        rows = self._read(_SQL_VALID_HOLDERS, _key(artifact_id), MESIState.INVALID.name)
        return [UUID(hex=agent) for (agent,) in rows]

    def forget_agent(self, agent_id: UUID) -> int:
        """Remove the records of an agent that has ended and return how many
        of its rows went, in one call. It takes the anchor of every artifact
        the agent has a row on, so it waits out any grant on one of them, and
        raises :class:`~ccs.core.exceptions.ForgetRefused`, changing nothing,
        while the agent holds a write grant anywhere. Two kinds of row stay,
        INVALID: one that records a sweep reclaim, and the last sign of an edit
        on an artifact with no content recorded, as
        :meth:`~ccs.coordinator.registry_protocol.RegistryBase.forget_agent`
        says. The heartbeat goes. A row granted on an
        artifact the agent had no row on, landing while the call ran, is left
        for the sweep, which ends it by the mark this call leaves (see the
        registry module's docstring)."""
        ((removed,),) = self._mutate(_CALL_FORGET, agent_id, (_key(agent_id),))
        return removed
