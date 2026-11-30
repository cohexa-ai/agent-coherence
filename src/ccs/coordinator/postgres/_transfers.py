# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's transfer family: transfers decided here from one read of
their paths and applied by one call that re-checks them, and the record reads,
relabels and evictions."""

from __future__ import annotations

import dataclasses
import json
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from ccs.coordinator.postgres._arbitration import _TransitionFlags
from ccs.coordinator.postgres._connection import _ConnectionMixin
from ccs.coordinator.postgres._vocab import OUTCOME_MOVED, OUTCOME_WIN
from ccs.coordinator.postgres._wire import _hex, _key, _require_int, _unknown_outcome, _uuid
from ccs.coordinator.registry_protocol import (
    HANDOFF_TRIGGER,
    TransferDecision,
    TransferPathView,
    TransferRecord,
    TransferRequest,
    require_storable_transfer_status,
    transfer_record_live,
)
from ccs.core.exceptions import CasRetryable
from ccs.core.states import MESIState
from ccs.core.types import TransferGrantOutcome

_SQL_TRANSFER_RECORD = (
    "SELECT to_jsonb(t) - 'tenant_id', a.version FROM {sch}.transfer_records t "
    "JOIN {sch}.artifacts a ON a.tenant_id = t.tenant_id AND a.artifact_id = t.artifact_id "
    "WHERE t.tenant_id = %s AND t.artifact_id = %s"
)
_CALL_TRANSFER_PATHS = "SELECT {sch}.transfer_paths(%s, %s, %s, %s)::text"
_CALL_TRANSFER_GRANTS = (
    "SELECT outcome, views FROM {sch}.transfer_grants(%s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, %s, %s)"
)
_CALL_TRANSFER_STATUS = "SELECT {sch}.set_transfer_status(%s, %s, %s, %s, %s)"
_CALL_EVICT_TRANSFERS = "SELECT {sch}.evict_transfer_records(%s, %s)"

# How many decisions a transfer makes before it gives up on paths that keep
# moving between its read and its apply.
_TRANSFER_DECISIONS = 3
# What the handoff trigger means for the holder's INVALID move, from the
# shipped trigger sets, as for every other transition.
_HANDOFF_FLAGS = _TransitionFlags.for_trigger(HANDOFF_TRIGGER)


@dataclass(frozen=True)
class _Transfer:
    """One transfer request, its clock, and its paths in request order."""

    request: TransferRequest
    now: float
    artifact_ids: tuple[UUID, ...]
    holders: tuple[UUID, ...]

    @classmethod
    def of(cls, request: TransferRequest, now: float) -> _Transfer:
        artifact_ids = tuple(UUID(hex=_key(artifact_id)) for artifact_id in request.holders)
        holders = tuple(UUID(hex=_key(holder)) for holder in request.holders.values())
        return cls(request, now, artifact_ids, holders)

    def params(self) -> tuple[list[str], list[str], str]:
        """The paths and successor as the store's functions take them."""
        ids = [artifact_id.hex for artifact_id in self.artifact_ids]
        return ids, [holder.hex for holder in self.holders], _key(self.request.successor)


def _transfer_record(row: Mapping[str, Any]) -> TransferRecord:
    """A stored record as the shipped registries return it; a cause this
    build does not know is read back as stored."""
    return TransferRecord(
        artifact_id=UUID(hex=row["artifact_id"]),
        giver=UUID(hex=row["giver"]),
        holder=UUID(hex=row["holder"]),
        successor=UUID(hex=row["successor"]),
        version_at_transfer=row["version_at_transfer"],
        hold_shape=MESIState[row["hold_shape"]],
        cause=row["cause"],
        superseded_successor=_uuid(row["superseded_successor"]),
        status=row["status"],
        counterparty=_uuid(row["counterparty"]),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _transfer_view(artifact_id: UUID, holder: UUID, path: Mapping[str, Any]) -> TransferPathView:
    version = path["version"]
    record = _transfer_record(path["record"]) if path["record"] else None
    state = path["holder_state"]
    return TransferPathView(
        artifact_id=artifact_id,
        holder=holder,
        current_version=version,
        record=record,
        live=record is not None and version is not None and transfer_record_live(record, version),
        holder_state=MESIState[state] if state else None,
        other_write_holder=path["other_write_holder"],
    )


# The shared transfer decision's shape: a request and one path's view, then
# ``successor_known`` and ``now_unix`` by keyword.
_Decide = Callable[..., TransferDecision]


def _transfer_decisions(transfer: _Transfer, seen: str, decide: _Decide) -> list[TransferDecision]:
    """Every path decided with ``decide``, from one read of them."""
    document = json.loads(seen)
    known = transfer.request.successor_known or document["known"]
    views = map(_transfer_view, transfer.artifact_ids, transfer.holders, document["paths"])
    return [decide(transfer.request, view, successor_known=known, now_unix=transfer.now) for view in views]


def _record_json(record: TransferRecord) -> dict[str, Any]:
    return {
        **dataclasses.asdict(record),
        "artifact_id": _hex(record.artifact_id),
        "giver": _hex(record.giver),
        "holder": _hex(record.holder),
        "successor": _hex(record.successor),
        "superseded_successor": _hex(record.superseded_successor),
        "counterparty": _hex(record.counterparty),
        "hold_shape": MESIState(record.hold_shape).name,
    }


def _transfer_writes(transfer: _Transfer, decisions: list[TransferDecision]) -> tuple[str, list[str]]:
    """The records the decisions write, and the paths whose holder moves."""
    writes = [_record_json(decision.write) for decision in decisions if decision.write is not None]
    moves = [a.hex for a, decision in zip(transfer.artifact_ids, decisions) if decision.move_holder]
    return json.dumps(writes), moves


class _TransferMixin(_ConnectionMixin):
    """The transfer-record members. The composing class supplies
    ``_decide_transfer``, the shared decision every path is decided with."""

    def transfer_grants(
        self,
        request: TransferRequest,
        *,
        tick: int = 0,
        now_unix: float | None = None,
    ) -> list[TransferGrantOutcome]:
        """Decide every path with the shared transfer decision, then apply the
        admitted ones in one call that takes each path's anchor first and
        writes only while the paths are as decided. Paths that moved in
        between are decided again, up to a bound, then ``CasRetryable``. The
        moved holder goes INVALID through the grant transition; no state log
        is kept."""
        with self._lock:
            transfer = _Transfer.of(request, time.time() if now_unix is None else now_unix)
            tick = _require_int("tick", tick)
            seen = self._transfer_read(transfer)
            for _ in range(_TRANSFER_DECISIONS):
                decisions = _transfer_decisions(transfer, seen, self._decide_transfer)
                moved = self._transfer_apply(transfer, (seen, decisions), tick)
                if moved is None:
                    return [decision.outcome for decision in decisions]
                seen = moved
            raise CasRetryable(list(transfer.artifact_ids), "transfer_moved")

    def _transfer_read(self, transfer: _Transfer) -> str:
        ((views,),) = self._read(_CALL_TRANSFER_PATHS, *transfer.params())
        return views

    def _transfer_apply(
        self, transfer: _Transfer, decided: tuple[str, list[TransferDecision]], tick: int
    ) -> str | None:
        """Apply the decisions; None when they landed, else the fresh read."""
        seen, decisions = decided
        writes, moves = _transfer_writes(transfer, decisions)
        params = (*transfer.params(), seen, writes, moves, tick, _HANDOFF_FLAGS.bumps_epoch)
        ((outcome, fresh),) = self._mutate(_CALL_TRANSFER_GRANTS, list(transfer.artifact_ids), params)
        if outcome == OUTCOME_WIN:
            return None
        if outcome == OUTCOME_MOVED:
            return fresh
        raise _unknown_outcome(outcome)

    def get_transfer_record(self, artifact_id: UUID) -> tuple[TransferRecord, bool] | None:
        """The path's record and whether it is live, from one read that joins
        the artifact's version."""
        rows = self._read(_SQL_TRANSFER_RECORD, _key(artifact_id))
        if not rows:
            return None
        record = _transfer_record(rows[0][0])
        return record, transfer_record_live(record, rows[0][1])

    def set_transfer_status(
        self,
        artifact_id: UUID,
        status: str,
        *,
        counterparty: UUID | None = None,
        now_unix: float | None = None,
    ) -> None:
        """Relabel the path's record after its anchor. ``ValueError`` for a
        status no record may carry, ``KeyError`` when there is no record."""
        require_storable_transfer_status(status)
        now = time.time() if now_unix is None else now_unix
        params = (_key(artifact_id), status, _hex(counterparty), now)
        ((found,),) = self._mutate(_CALL_TRANSFER_STATUS, artifact_id, params)
        if not found:
            raise KeyError(f"no transfer record for artifact {artifact_id}")

    def evict_transfer_records(self, *, max_age_sec: float, now_unix: float | None = None) -> int:
        """Delete every record that is not live and is older than
        ``max_age_sec``, aged from the later of its own update and its
        artifact's; returns how many."""
        now = time.time() if now_unix is None else now_unix
        ((count,),) = self._mutate(_CALL_EVICT_TRANSFERS, None, (now - max_age_sec,))
        return count
