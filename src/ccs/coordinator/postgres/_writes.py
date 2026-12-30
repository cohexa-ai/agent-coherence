# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's write grant: the call by which the store checks who may take
an artifact for writing and gives it to them, in one transaction."""

from __future__ import annotations

import time
from typing import Any
from uuid import UUID

from ccs.coordinator.postgres._connection import _ConnectionMixin
from ccs.coordinator.postgres._vocab import OUTCOME_HANDED_OFF, OUTCOME_OTHER_HOLDER, OUTCOME_WIN
from ccs.coordinator.postgres._wire import _key, _require_int, _unknown_outcome
from ccs.coordinator.registry_protocol import WriteGrant, WriteRequest
from ccs.core.exceptions import GiverFenced, OtherHolder
from ccs.core.states import MESIState

_CALL_ACQUIRE_WRITE = (
    "SELECT outcome, current_version, holder, successor, version_at_transfer, ended_agents, ended_states "
    "FROM {sch}.acquire_write(%s, %s, %s, %s, %s, %s)"
)


def _write_grant(artifact_id: UUID, row: tuple[Any, ...]) -> WriteGrant:
    """The grant one row answers, or its typed refusal raised."""
    outcome, version, holder, successor, version_at_transfer, agents, states = row
    if outcome == OUTCOME_WIN:
        ended = tuple((UUID(hex=agent), MESIState[state]) for agent, state in zip(agents, states, strict=True))
        return WriteGrant(version=version, ended=ended)
    if outcome == OUTCOME_HANDED_OFF:
        raise GiverFenced(artifact_id, UUID(hex=successor), version_at_transfer)
    if outcome == OUTCOME_OTHER_HOLDER:
        raise OtherHolder(artifact_id, UUID(hex=holder))
    raise _unknown_outcome(outcome)


class _WriteMixin(_ConnectionMixin):
    """The member of ``WriteAcquireStore``."""

    def acquire_write(self, request: WriteRequest) -> WriteGrant:
        """Take the artifact for writing in one call to the store, as
        :class:`~ccs.coordinator.registry_protocol.WriteAcquireStore` states.
        A handoff's label is stamped with this process's clock, as every
        transfer record is; ``issued_at_tick`` is checked and not stored. When
        the answer is lost it raises
        :class:`~ccs.core.exceptions.CasIndeterminate`: the grant may stand,
        with every other copy ended."""
        _require_int("issued_at_tick", request.issued_at_tick)
        params = (
            _key(request.artifact_id),
            _key(request.agent_id),
            _key(request.identity),
            bool(request.if_unheld),
            time.time(),
        )
        (row,) = self._mutate(_CALL_ACQUIRE_WRITE, request.artifact_id, params)
        return _write_grant(request.artifact_id, row)
