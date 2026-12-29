# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's sweep: the pairs the store would reclaim, the call that
judges and moves one of them there, and the store's clock. The decision, the
owner generation's move and the state's are one call each, so nothing is
decided here from rows read earlier."""

from __future__ import annotations

import math
from uuid import UUID

from ccs.coordinator.postgres._connection import _ConnectionMixin
from ccs.coordinator.postgres._vocab import _STORE_CLOCK_SQL
from ccs.coordinator.postgres._wire import _Call, _key, _Kind, _unknown_outcome
from ccs.coordinator.registry_protocol import (
    FORGOTTEN_TRIGGER,
    RECLAIM_TRIGGERS,
    SWEEP_NO_GRANT_TIME,
    LivenessThresholds,
)

_CALL_CANDIDATES = "SELECT artifact_id, agent FROM {sch}.sweep_candidates(%s, %s, %s, %s)"
_CALL_SWEEP_PAIR = "SELECT {sch}.sweep_pair(%s, %s, %s, %s, %s, %s)"
_SQL_STORE_CLOCK = f"SELECT {_STORE_CLOCK_SQL}"

_SWEEP_ANSWERS = RECLAIM_TRIGGERS | {FORGOTTEN_TRIGGER, SWEEP_NO_GRANT_TIME, None}


def _seconds(thresholds: LivenessThresholds) -> tuple[float, float, float]:
    """The thresholds in the order the store's functions take them, each a
    finite number of at least one second. The store refuses the same values;
    refusing here first names the one that is wrong."""
    values = {
        "transient_timeout": thresholds.transient_timeout,
        "heartbeat_timeout": thresholds.heartbeat_timeout,
        "max_hold": thresholds.max_hold,
    }
    for name, value in values.items():
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 1 <= value < math.inf:
            raise ValueError(f"{name} must be a finite number of at least 1 second, not {value!r}")
    return tuple(values.values())


class _LivenessMixin(_ConnectionMixin):
    """The members of ``LivenessSweepStore``."""

    def sweep_candidates(self, thresholds: LivenessThresholds) -> list[tuple[UUID, UUID]]:
        """The ``(artifact_id, agent_id)`` pairs :meth:`sweep_pair` would act
        on now, in binary order of their keys, in one call. The store first
        drops the marks of forgotten agents that nothing needs any more; a
        call whose answer was lost may be made again."""
        params = (self._config.tenant, *_seconds(thresholds))
        rows = self._run(_Call(_Kind.READ, None, self._sql(_CALL_CANDIDATES), params))
        return [(UUID(hex=artifact), UUID(hex=agent)) for artifact, agent in rows]

    def sweep_pair(self, artifact_id: UUID, agent_id: UUID, thresholds: LivenessThresholds) -> str | None:
        """Judge one pair in the store, under the artifact's anchor and by the
        store's clock, and move it when it is due: one call, so a grant
        renewed before it is seen and one renewed after it waits. Returns the
        trigger it moved the pair under,
        :data:`~ccs.coordinator.registry_protocol.SWEEP_NO_GRANT_TIME` for a
        write grant it could not judge, or ``None`` when it left the pair."""
        params = (_key(artifact_id), _key(agent_id), *_seconds(thresholds))
        ((answer,),) = self._mutate(_CALL_SWEEP_PAIR, artifact_id, params)
        if answer not in _SWEEP_ANSWERS:
            raise _unknown_outcome(answer)
        return answer

    def store_clock(self) -> int:
        """The store's clock now, in whole unix seconds rounded down, as the
        store's own stamps are kept."""
        ((now,),) = self._run(_Call(_Kind.READ, None, _SQL_STORE_CLOCK, ()))
        return now
