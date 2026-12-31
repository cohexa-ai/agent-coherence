# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's write grant and the commit under it: the call by which the
store checks who may take an artifact for writing and gives it to them, and the
call that commits what they wrote, each in one transaction."""

from __future__ import annotations

import time
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from ccs.coordinator.postgres._arbitration import _EPOCH_COMPARAND, _epoch_params, _stale_read_generation
from ccs.coordinator.postgres._counters import _CounterMixin
from ccs.coordinator.postgres._lost_commit import _Commit, _Landed, _LostCommitMixin
from ccs.coordinator.postgres._vocab import (
    OUTCOME_CAS_UNISSUABLE,
    OUTCOME_EPOCH_REQUIRED,
    OUTCOME_EPOCH_STALE,
    OUTCOME_HANDED_OFF,
    OUTCOME_NOT_HELD,
    OUTCOME_OTHER_HOLDER,
    OUTCOME_STALE_READ_GENERATION,
    OUTCOME_VERSION_MISMATCH,
    OUTCOME_WIN,
)
from ccs.coordinator.postgres._wire import _key, _require_int, _unknown_outcome
from ccs.coordinator.registry_protocol import (
    GrantNotHeld,
    HeldCommitRequest,
    WriteGrant,
    WriteRequest,
)
from ccs.core.exceptions import CasRetryable, CasUnissuable, EpochRefused, GiverFenced, OtherHolder
from ccs.core.states import MESIState
from ccs.core.types import EpochClaim

_CALL_ACQUIRE_WRITE = (
    "SELECT outcome, current_version, holder, successor, version_at_transfer, ended_agents, ended_states "
    "FROM {sch}.acquire_write(%s, %s, %s, %s, %s, %s)"
)
_CALL_COMMIT_HELD = (
    "SELECT outcome, captured_generation, owner_gen, successor, version_at_transfer, held_state, "
    "reclaim_trigger, reclaim_tick, ended_agents, ended_states, store_epoch "
    "FROM {sch}.commit_held(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
)

# The cause of a commit refused because the artifact is at another version than
# the one its coordinator read, while its agent still holds the write grant.
_COMMIT_VERSION_MOVED = "commit_version_moved"


def _ended_copies(agents: Sequence[str], states: Sequence[str]) -> tuple[tuple[UUID, MESIState], ...]:
    """Each agent whose copy a call ended, with the state that copy had."""
    return tuple((UUID(hex=agent), MESIState[state]) for agent, state in zip(agents, states, strict=True))


def _write_grant(artifact_id: UUID, row: tuple[Any, ...]) -> WriteGrant:
    """The grant one row answers, or its typed refusal raised."""
    outcome, version, holder, successor, version_at_transfer, agents, states = row
    if outcome == OUTCOME_WIN:
        return WriteGrant(version=version, ended=_ended_copies(agents, states))
    if outcome == OUTCOME_HANDED_OFF:
        raise GiverFenced(artifact_id, UUID(hex=successor), version_at_transfer)
    if outcome == OUTCOME_OTHER_HOLDER:
        raise OtherHolder(artifact_id, UUID(hex=holder))
    raise _unknown_outcome(outcome)


@dataclass(frozen=True)
class _HeldCommitAnswer:
    """One row of the store's answer to a commit under a write grant."""

    outcome: str
    captured_generation: int | None
    owner_generation: int
    successor: str | None
    version_at_transfer: int | None
    held_state: str | None
    reclaim_trigger: str | None
    reclaim_tick: int | None
    ended_agents: Sequence[str] | None
    ended_states: Sequence[str] | None
    store_epoch: int | None

    def refusal(self, request: HeldCommitRequest, claim: EpochClaim | None) -> Exception | None:
        """The typed refusal, or None when the commit landed."""
        if self.outcome == OUTCOME_WIN:
            return None
        if self.outcome == OUTCOME_HANDED_OFF:
            return GiverFenced(request.artifact_id, UUID(hex=self.successor), self.version_at_transfer)
        if self.outcome == OUTCOME_NOT_HELD:
            return self._not_held(request)
        if self.outcome == OUTCOME_STALE_READ_GENERATION:
            pair = self.captured_generation, self.owner_generation
            return _stale_read_generation(request.artifact_id, request.agent_id, pair)
        if self.outcome == OUTCOME_VERSION_MISMATCH:
            return CasRetryable(request.artifact_id, _COMMIT_VERSION_MOVED)
        if self.outcome in (OUTCOME_EPOCH_STALE, OUTCOME_EPOCH_REQUIRED):
            named = claim.token if claim else None
            return EpochRefused(self.outcome, named_epoch=named, store_epoch=str(self.store_epoch))
        if self.outcome == OUTCOME_CAS_UNISSUABLE:
            return CasUnissuable(request.artifact_id, _EPOCH_COMPARAND)
        return _unknown_outcome(self.outcome)

    def _not_held(self, request: HeldCommitRequest) -> Exception:
        reclaimed = None if self.reclaim_trigger is None else (self.reclaim_trigger, self.reclaim_tick)
        return GrantNotHeld(
            artifact_id=request.artifact_id,
            agent_id=request.agent_id,
            state=None if self.held_state is None else MESIState[self.held_state],
            reclamation=reclaimed,
            generation_pair=(self.captured_generation, self.owner_generation),
        ).refusal()


def _won_held_row(landed: _Landed) -> tuple[Any, ...]:
    """The row the store answers a commit under a write grant with, for one that
    landed unheard. Its agent held the one write grant there is, so each copy it
    ended was a shared one."""
    states = [MESIState.SHARED.name] * len(landed.ended)
    return (OUTCOME_WIN, None, None, None, None, None, None, None, landed.ended, states, None)


class _WriteMixin(_LostCommitMixin, _CounterMixin):
    """The members of ``WriteAcquireStore`` and ``HeldCommitStore``."""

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

    def commit_held(
        self, request: HeldCommitRequest, *, epoch_claim: EpochClaim | None = None
    ) -> tuple[tuple[UUID, MESIState], ...]:
        """Commit under a write grant in one call to the store, as
        :class:`~ccs.coordinator.registry_protocol.HeldCommitStore` states;
        ``issued_at_tick`` is checked and not stored. The coordinator epoch it
        names is compared last: an old or a missing one raises
        ``EpochRefused``, which is counted and fires the conflict callbacks as
        a refused compare-and-swap does, and one the store cannot have given
        out ``CasUnissuable``. When the answer is lost the store is asked
        first. :class:`~ccs.core.exceptions.CasIndeterminate` says that it did
        not tell: the whole commit landed, or none of it."""
        _require_int("issued_at_tick", request.issued_at_tick)
        size = None if request.size_tokens is None else _require_int("size_tokens", request.size_tokens)
        expected = _require_int("expected_version", request.expected_version)
        target, agent = _key(request.artifact_id), _key(request.agent_id)
        asked = (target, agent, _key(request.identity), expected, request.content_hash, size)
        epoch = _epoch_params(epoch_claim)
        (row,) = self._commit(
            _Commit(
                _CALL_COMMIT_HELD, request.artifact_id, agent, {target: expected},
                lambda tokens: (*asked, *tokens, *epoch),
                _won_held_row,
            )
        )
        answer = _HeldCommitAnswer(*row)
        refusal = answer.refusal(request, epoch_claim)
        if isinstance(refusal, EpochRefused):
            self._fire_conflict_callbacks([(request.artifact_id, request.agent_id, refusal.reason)])
        if refusal is not None:
            raise refusal
        return _ended_copies(answer.ended_agents, answer.ended_states)
