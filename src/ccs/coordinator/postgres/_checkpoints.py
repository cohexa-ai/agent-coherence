# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's checkpoint family: a workspace checkpoint's manifest, its
restore labels, its pin refcount and its registration claim, one call each."""

from __future__ import annotations

import dataclasses
import json
from collections.abc import Iterable, Sequence
from typing import Any
from uuid import UUID

from ccs.coordinator.postgres._connection import _ConnectionMixin
from ccs.coordinator.postgres._vocab import OUTCOME_MISSING, OUTCOME_NEGATIVE
from ccs.coordinator.postgres._wire import _hex, _key, _require_int, _uuid
from ccs.coordinator.registry_protocol import CheckpointMember, CheckpointRecord

_CHECKPOINT_COLUMNS = (
    "checkpoint_id, name, owner, created_at, created_at_tick, window_min, window_max, "
    "restore_status, restore_updated_at, pin_refcount, receiver, registered_by"
)
_SQL_CHECKPOINT = (
    f"SELECT {_CHECKPOINT_COLUMNS} FROM {{sch}}.workspace_checkpoints WHERE tenant_id = %s AND checkpoint_id = %s"
)
# Binary order, as the SQLite registry and a Python sort have it.
_SQL_CHECKPOINTS = (
    f"SELECT {_CHECKPOINT_COLUMNS} FROM {{sch}}.workspace_checkpoints WHERE tenant_id = %s "
    'ORDER BY created_at, checkpoint_id COLLATE "C"'
)
_SQL_CHECKPOINT_MEMBERS = (
    "SELECT member_path, artifact_id, native_token, fingerprint, captured_at, absent, dirty_during_window, "
    "arbitration_tier, restore_tier, pin_state, restore_outcome, deleted_at_restore "
    "FROM {sch}.workspace_checkpoint_members WHERE tenant_id = %s AND checkpoint_id = %s "
    'ORDER BY member_path COLLATE "C"'
)

_CALL_CREATE_CHECKPOINT = "SELECT {sch}.create_checkpoint(%s, %s::jsonb, %s::jsonb)"
_CALL_CHECKPOINT_STATUS = "SELECT {sch}.set_checkpoint_restore_status(%s, %s, %s, %s)"
_CALL_MEMBER_RESTORE = "SELECT {sch}.set_checkpoint_member_restore(%s, %s, %s, %s, %s)"
_CALL_MEMBER_PIN = "SELECT {sch}.set_checkpoint_member_pin(%s, %s, %s, %s, %s)"
_CALL_REFCOUNT = "SELECT outcome, current_count FROM {sch}.adjust_checkpoint_pin_refcount(%s, %s, %s)"
_CALL_CLAIM = "SELECT holder, newly_claimed FROM {sch}.claim_checkpoint_registration(%s, %s, %s)"

# The same refusals, in the same words, as the shipped registries.
_OWNERLESS_CHECKPOINT = (
    "create_checkpoint requires an owner: a checkpoint manifest "
    "without owner metadata is unrepresentable (fail-closed; the "
    "owner is provenance — who took it — and the restore "
    "registration's authorization reads the optional receiver "
    "instead)"
)
_PREREGISTERED_CHECKPOINT = (
    "create_checkpoint: a new manifest cannot arrive already "
    "registered — the registration claim is made only through "
    "claim_checkpoint_registration"
)


def _require_new_checkpoint(checkpoint: CheckpointRecord) -> None:
    if checkpoint.owner is None:
        raise ValueError(_OWNERLESS_CHECKPOINT)
    if checkpoint.registered_by is not None:
        raise ValueError(_PREREGISTERED_CHECKPOINT)


def _checkpoint_json(checkpoint: CheckpointRecord) -> str:
    """The header as the store's row type reads it; ``registered_by`` is set
    only by a claim."""
    header = {
        name: getattr(checkpoint, name)
        for name in ("checkpoint_id", "name", "created_at", "created_at_tick", "window_min", "window_max")
    }
    header.update(
        owner=_hex(checkpoint.owner),
        receiver=_hex(checkpoint.receiver),
        restore_status=checkpoint.restore_status,
        restore_updated_at=checkpoint.restore_updated_at,
        pin_refcount=_require_int("pin_refcount", checkpoint.pin_refcount),
    )
    return json.dumps(header)


def _members_json(members: Iterable[CheckpointMember]) -> str:
    rows = [{**dataclasses.asdict(member), "artifact_id": _hex(member.artifact_id)} for member in members]
    return json.dumps(rows)


def _checkpoint_record(row: tuple[Any, ...]) -> CheckpointRecord:
    (checkpoint_id, name, owner, created_at, tick, window_min, window_max, *rest) = row
    restore_status, restore_updated_at, pin_refcount, receiver, registered_by = rest
    return CheckpointRecord(
        checkpoint_id=checkpoint_id,
        name=name,
        owner=UUID(hex=owner),
        created_at=created_at,
        created_at_tick=tick,
        window_min=window_min,
        window_max=window_max,
        restore_status=restore_status,
        restore_updated_at=restore_updated_at,
        pin_refcount=pin_refcount,
        receiver=_uuid(receiver),
        registered_by=_uuid(registered_by),
    )


def _checkpoint_member(row: tuple[Any, ...]) -> CheckpointMember:
    path, artifact_id, *rest = row
    return CheckpointMember(path, _uuid(artifact_id), *rest)


def _checkpoint_missing(checkpoint_id: str) -> KeyError:
    return KeyError(f"checkpoint {checkpoint_id!r} not in registry")


def _member_missing(checkpoint_id: str, member_path: str) -> KeyError:
    return KeyError(f"member {member_path!r} of checkpoint {checkpoint_id!r} not in registry")


class _CheckpointMixin(_ConnectionMixin):
    """The checkpoint members."""

    def create_checkpoint(self, checkpoint: CheckpointRecord, members: Sequence[CheckpointMember]) -> None:
        """Write the manifest's header and every member in one call, or none
        of them. An ownerless or already-registered header is refused before
        sending; a duplicate id or member path raises ``ValueError``."""
        _require_new_checkpoint(checkpoint)
        params = (_checkpoint_json(checkpoint), _members_json(members))
        self._mutate(_CALL_CREATE_CHECKPOINT, checkpoint.checkpoint_id, params)

    def get_checkpoint(self, checkpoint_id: str) -> CheckpointRecord | None:
        rows = self._read(_SQL_CHECKPOINT, checkpoint_id)
        return _checkpoint_record(rows[0]) if rows else None

    def list_checkpoints(self) -> list[CheckpointRecord]:
        """Every header in this tenant, by creation time, then id."""
        return [_checkpoint_record(row) for row in self._read(_SQL_CHECKPOINTS)]

    def get_checkpoint_members(self, checkpoint_id: str) -> list[CheckpointMember]:
        """The manifest's members by path; empty for an unknown checkpoint."""
        return [_checkpoint_member(row) for row in self._read(_SQL_CHECKPOINT_MEMBERS, checkpoint_id)]

    def set_checkpoint_restore_status(self, checkpoint_id: str, status: str, *, updated_at: float) -> None:
        """Set the restore status and its stamp; ``KeyError`` when unknown."""
        ((found,),) = self._mutate(_CALL_CHECKPOINT_STATUS, checkpoint_id, (checkpoint_id, status, updated_at))
        if not found:
            raise _checkpoint_missing(checkpoint_id)

    def set_checkpoint_member_restore(
        self,
        checkpoint_id: str,
        member_path: str,
        *,
        restore_outcome: str | None,
        deleted_at_restore: float | None = None,
    ) -> None:
        """Write both of a member's restore fields; ``KeyError`` when the
        checkpoint or member is unknown."""
        params = (checkpoint_id, member_path, restore_outcome, deleted_at_restore)
        ((found,),) = self._mutate(_CALL_MEMBER_RESTORE, checkpoint_id, params)
        if not found:
            raise _member_missing(checkpoint_id, member_path)

    def set_checkpoint_member_pin(
        self,
        checkpoint_id: str,
        member_path: str,
        *,
        pin_state: str,
        restore_tier: str | None = None,
    ) -> None:
        """Set a member's pin state, and its restore tier when given;
        ``KeyError`` when the checkpoint or member is unknown."""
        params = (checkpoint_id, member_path, pin_state, restore_tier)
        ((found,),) = self._mutate(_CALL_MEMBER_PIN, checkpoint_id, params)
        if not found:
            raise _member_missing(checkpoint_id, member_path)

    def adjust_checkpoint_pin_refcount(self, checkpoint_id: str, delta: int) -> int:
        """Add ``delta`` under the header's row lock and return the new count.
        ``KeyError`` when unknown; ``ValueError`` when it would go negative,
        which changes nothing."""
        params = (checkpoint_id, _require_int("delta", delta))
        ((outcome, count),) = self._mutate(_CALL_REFCOUNT, checkpoint_id, params)
        if outcome == OUTCOME_MISSING:
            raise _checkpoint_missing(checkpoint_id)
        if outcome == OUTCOME_NEGATIVE:
            raise ValueError(
                f"pin refcount for checkpoint {checkpoint_id!r} would go negative ({count} + {delta}); "
                "a release without a matching pin is a bookkeeping bug (fail-closed)"
            )
        return count

    def claim_checkpoint_registration(self, checkpoint_id: str, controller: UUID) -> tuple[UUID, bool]:
        """First claim wins, decided by the store: ``(holder, newly_claimed)``.
        ``KeyError`` for an unknown checkpoint."""
        ((holder, newly_claimed),) = self._mutate(_CALL_CLAIM, checkpoint_id, (checkpoint_id, _key(controller)))
        if holder is None:
            raise _checkpoint_missing(checkpoint_id)
        return UUID(hex=holder), newly_claimed
