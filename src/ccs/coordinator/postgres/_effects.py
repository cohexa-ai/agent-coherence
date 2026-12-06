# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's effect records. A begin is decided here from the key's
record and the rows its basis names, with the shared rules every registry
uses, then admitted by one call that checks both again under the basis rows'
anchors. A settle is decided from the record, then written by one call fenced
on the record still being unknown. Every call is labelled with the key's
SHA-256, so no error the binding raises carries the key itself."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from ccs.coordinator.postgres._connection import _ConnectionMixin
from ccs.coordinator.postgres._vocab import OUTCOME_ADMITTED, OUTCOME_MOVED, OUTCOME_RECORDED
from ccs.coordinator.postgres._wire import PostgresBindingError, _Call, _Kind, _unknown_outcome
from ccs.coordinator.registry_protocol import (
    BasisRow,
    check_effect_basis_members,
    check_effect_identity,
    decide_effect_begin,
    decide_effect_settle,
    effect_basis_digest,
    effect_basis_from_text,
    effect_basis_lookup,
    effect_basis_text,
    require_basis_bindable,
    stale_effect_basis_members,
)
from ccs.core.basis import EffectBasisMember, canonical_registration
from ccs.core.exceptions import CasRetryable
from ccs.core.types import (
    EFFECT_STATE_UNKNOWN,
    EffectBeginAdmitted,
    EffectBeginRefused,
    EffectRecord,
    EffectSettled,
    EffectSettleRefused,
    check_effect_key,
    check_effect_timestamp,
    check_evidence_digest,
    check_payload_digest,
    check_settled_as,
)

_CALL_EFFECT_READ = (
    "SELECT key, payload_digest, state, owner, basis, begun_at, settled_at, settled_by, evidence_digest "
    "FROM {sch}.effect_read(%s, %s)"
)
_CALL_EFFECT_BASIS = "SELECT {sch}.effect_basis_view(%s, %s, %s)::text"
_CALL_EFFECT_BEGIN = (
    "SELECT outcome, durable FROM {sch}.effect_begin_apply(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)"
)
_CALL_EFFECT_SETTLE = "SELECT {sch}.effect_settle_apply(%s, %s, %s, %s, %s, %s)"
# How many decisions a begin or settle makes before it gives up on a store
# that keeps changing between its read and its apply.
_EFFECT_DECISIONS = 3


@dataclass(frozen=True)
class _Begin:
    """One begin as the store's functions take it: the record it would
    insert, its basis text and digest, and the ids and names its basis
    rows are looked up by."""

    record: EffectRecord
    basis_text: str
    artifact_ids: list[str]
    names: list[str]

    @classmethod
    def of(cls, record: EffectRecord) -> _Begin:
        registrations, names = effect_basis_lookup(record.basis)
        artifact_ids = sorted({UUID(canonical_registration(value)).hex for value in registrations})
        wanted = sorted(set(names))
        require_basis_bindable(len(artifact_ids) + len(wanted))
        return cls(record, effect_basis_text(record.basis), artifact_ids, wanted)

    @property
    def label(self) -> str:
        return self.record.key_sha256


def _label(key: str) -> str:
    """What an effect call is labelled with: the SHA-256 of its key."""
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def _effect_record(row: Sequence[Any]) -> EffectRecord:
    key, payload_digest, state, owner, basis, begun_at, settled_at, settled_by, evidence_digest = row
    return EffectRecord(
        key=key,
        payload_digest=payload_digest,
        state=state,
        owner=UUID(hex=owner),
        basis=effect_basis_from_text(basis),
        begun_at=begun_at,
        settled_at=settled_at,
        settled_by=None if settled_by is None else UUID(hex=settled_by),
        evidence_digest=evidence_digest,
    )


def _stale_members(basis: tuple[EffectBasisMember, ...], seen: str) -> tuple[EffectBasisMember, ...]:
    """The members of ``basis`` the viewed rows no longer back."""
    rows = json.loads(seen)
    found = [
        BasisRow(UUID(hex=row["artifact_id"]), row["name"], row["version"], str(UUID(hex=row["artifact_id"])))
        for row in rows
    ]
    generations = {UUID(hex=row["artifact_id"]): row["owner_generation"] for row in rows}
    return stale_effect_basis_members(basis, found, generations)


def _answer_by_record(stored: EffectRecord | None, payload_digest: str) -> EffectBeginRefused:
    """The refusal a recorded key answers with. A record is never deleted, so
    a key the store said was recorded always reads back."""
    refused = decide_effect_begin(stored, payload_digest, stale_members=())
    if refused is None:
        raise PostgresBindingError("the store said an effect key was recorded, then returned no record")
    return refused


class _EffectMixin(_ConnectionMixin):
    """The effect-record members of ``EffectRecordStore``."""

    def effect_begin(
        self,
        key: str,
        *,
        payload_digest: str,
        basis_members: Sequence[EffectBasisMember],
        owner: UUID,
        begun_at: float,
    ) -> EffectBeginAdmitted | EffectBeginRefused:
        """Record the intent to run the effect named by ``key``; see
        :meth:`EffectRecordStore.effect_begin
        <ccs.coordinator.registry_protocol.EffectRecordStore.effect_begin>`.
        A recorded key answers by its record. A fresh key's basis is checked
        against the rows it names, and an admission is one call that locks
        those rows' anchors, answers by the record when the key was recorded
        meanwhile, and inserts only while the rows are as decided; rows that
        moved in between are decided again, up to a bound, then
        ``CasRetryable``. ``durable`` reports whether the admitting commit was
        written durably."""
        check_effect_key(key)
        check_payload_digest(payload_digest)
        basis = check_effect_basis_members(basis_members)
        check_effect_identity(owner, "owner")
        check_effect_timestamp(begun_at, "begun_at")
        begin = _Begin.of(
            EffectRecord(
                key=key,
                payload_digest=payload_digest,
                state=EFFECT_STATE_UNKNOWN,
                owner=owner,
                basis=basis,
                begun_at=begun_at,
            )
        )
        with self._lock:
            for _ in range(_EFFECT_DECISIONS):
                answer = self._begin_once(begin)
                if answer is not None:
                    return answer
            raise CasRetryable(begin.label, "effect_basis_moved")

    def _begin_once(self, begin: _Begin) -> EffectBeginAdmitted | EffectBeginRefused | None:
        """One decision and its apply; None when the basis rows moved between
        the two."""
        record = begin.record
        stored = self._effect_read(record.key, begin.label)
        if stored is not None:
            return _answer_by_record(stored, record.payload_digest)
        seen = self._effect_basis_view(begin)
        refused = decide_effect_begin(None, record.payload_digest, stale_members=_stale_members(record.basis, seen))
        if refused is not None:
            return refused
        outcome, durable = self._effect_begin_apply(begin, seen)
        if outcome == OUTCOME_ADMITTED:
            return EffectBeginAdmitted(record, durable=bool(durable))
        if outcome == OUTCOME_RECORDED:
            return _answer_by_record(self._effect_read(record.key, begin.label), record.payload_digest)
        if outcome == OUTCOME_MOVED:
            return None
        raise _unknown_outcome(outcome)

    def effect_settle(
        self,
        key: str,
        *,
        settler: UUID,
        settled_as: str,
        evidence_digest: str,
        settled_at: float,
        reconciler: UUID | None = None,
    ) -> EffectSettled | EffectSettleRefused:
        """Record the outcome reconciled for ``key``; see
        :meth:`EffectRecordStore.effect_settle
        <ccs.coordinator.registry_protocol.EffectRecordStore.effect_settle>`.
        The record is read and decided here, then written by one call fenced
        on it still being ``unknown``; a settle that lost to another is
        decided again from the record that won. ``reconciler`` is this call's
        alone: the store keeps none, so on a tenant shared by coordinators
        each one's own reconciler decides the settles it takes."""
        check_effect_key(key)
        check_effect_identity(settler, "settler")
        if reconciler is not None:
            check_effect_identity(reconciler, "reconciler")
        check_settled_as(settled_as)
        check_evidence_digest(evidence_digest)
        check_effect_timestamp(settled_at, "settled_at")
        label = _label(key)
        with self._lock:
            for _ in range(_EFFECT_DECISIONS):
                answer = decide_effect_settle(
                    self._effect_read(key, label),
                    settler=settler,
                    reconciler=reconciler,
                    settled_as=settled_as,
                    evidence_digest=evidence_digest,
                    settled_at=settled_at,
                )
                if not isinstance(answer, EffectSettled) or self._effect_settle_apply(answer.record, settler, label):
                    return answer
            raise CasRetryable(label, "effect_settle_moved")

    def get_effect_record(self, key: str) -> EffectRecord | None:
        """The record for ``key`` in this tenant, or ``None`` for a key never
        begun."""
        check_effect_key(key)
        return self._effect_read(key, _label(key))

    def _effect_read(self, key: str, label: str) -> EffectRecord | None:
        rows = self._effect_call(_Kind.READ, label, _CALL_EFFECT_READ, (key,))
        return _effect_record(rows[0]) if rows else None

    def _effect_basis_view(self, begin: _Begin) -> str:
        ((seen,),) = self._effect_call(_Kind.READ, begin.label, _CALL_EFFECT_BASIS, (begin.artifact_ids, begin.names))
        return seen

    def _effect_begin_apply(self, begin: _Begin, seen: str) -> tuple[str, bool | None]:
        record = begin.record
        params = (
            record.key,
            record.key_sha256,
            record.payload_digest,
            record.owner.hex,
            begin.basis_text,
            effect_basis_digest(begin.basis_text),
            record.begun_at,
            begin.artifact_ids,
            begin.names,
            seen,
        )
        ((outcome, durable),) = self._effect_call(_Kind.MUTATE, begin.label, _CALL_EFFECT_BEGIN, params)
        return outcome, durable

    def _effect_settle_apply(self, settled: EffectRecord, settler: UUID, label: str) -> bool:
        params = (settled.key, settled.state, settled.settled_at, settler.hex, settled.evidence_digest)
        ((written,),) = self._effect_call(_Kind.MUTATE, label, _CALL_EFFECT_SETTLE, params)
        return bool(written)

    def _effect_call(self, kind: _Kind, label: str, template: str, params: tuple[object, ...]) -> list[tuple[Any, ...]]:
        """One effect statement in this tenant, labelled with the key's
        digest: ``_read`` would label it with the key itself."""
        return self._run(_Call(kind, label, self._sql(template), (self._config.tenant, *params)))
