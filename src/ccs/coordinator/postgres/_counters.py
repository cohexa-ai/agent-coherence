# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's conflict counts: how many times each agent's commit of each
artifact was refused on the tenant, for each reason, and the callbacks this
process fires after a commit it sent comes back refused.

The store counts a refusal in the transaction that refused it, so every
handle on a tenant reads the same totals, after a close and a reopen too, and
a handle for another tenant reads none of them. Callbacks are this process's
own and fire only for a refusal whose answer reached it.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from uuid import UUID

from ccs.coordinator.postgres._connection import _ConnectionMixin, logger

_SQL_CONFLICT_TOTALS = "SELECT artifact_id, agent, reason, count FROM {sch}.conflict_counters WHERE tenant_id = %s"


class _CounterMixin(_ConnectionMixin):
    """The tenant's conflict totals and this process's conflict callbacks.
    The composing class's constructor sets ``conflict_callbacks``, a plain
    list rather than a property: Python 3.11's runtime protocol check reads
    every property, before the constructor has run too."""

    conflict_callbacks: list[Callable[[UUID, UUID, str], None]]

    def conflict_outcome_totals(self) -> dict[tuple[UUID, UUID, str], int]:
        """Each (artifact, agent, reason) count of refused commits on the
        tenant, in one read; empty when no commit there was refused."""
        return {
            (UUID(hex=artifact), UUID(hex=agent), reason): count
            for artifact, agent, reason, count in self._read(_SQL_CONFLICT_TOTALS)
        }

    def _fire_conflict_callbacks(self, refusals: Iterable[tuple[UUID, UUID, str]]) -> None:
        """Tell every callback of each refusal, after the store committed it
        and its count. A callback's ``Exception`` is logged and never changes
        the refusal the caller gets; a ``BaseException`` propagates, with the
        count already in the store."""
        for artifact_id, agent_id, reason in refusals:
            for callback in self.conflict_callbacks:
                try:
                    callback(artifact_id, agent_id, reason)
                except Exception:  # noqa: BLE001 - one observer's failure must not reach the caller
                    logger.exception("conflict callback raised; deny outcome unaffected")
