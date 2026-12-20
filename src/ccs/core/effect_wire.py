"""The JSON form of an effect record and of each begin, settle and record answer.

One encoding, shared by the coordinator's effect routes and every client that
reads them. Identities travel as dashed lowercase UUID strings. ``key_sha256``
never travels: a reader derives it from the key.

Each decoder takes exactly the keys its encoder writes, rebuilds through the
types' own checks, and refuses a reason outside its outcome's set. Anything
else raises ``ValueError`` with fixed text that never repeats a value: a
client reads such an answer as one it cannot read, the same as a lost one.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any, TypeVar
from uuid import UUID

from ccs.core.basis import EffectBasisMember
from ccs.core.exceptions import EFFECT_NOT_FOUND_REASON
from ccs.core.types import (
    EFFECT_SETTLED_STATES,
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
)

BeginOutcome = EffectBeginAdmitted | EffectBeginRefused
SettleOutcome = EffectSettled | EffectSettleRefused

_T = TypeVar("_T")

_SETTLE_FIELDS = ("settled_at", "settled_by", "evidence_digest")
_RECORD_KEYS = frozenset(
    {"key", "payload_digest", "state", "owner", "basis", "begun_at", *_SETTLE_FIELDS}
)
_MEMBER_KEYS = frozenset({"path", "version", "owner_generation", "registration", "name_kind"})
_ADMITTED_KEYS = frozenset({"ok", "record", "durable"})
_BEGIN_REFUSED_KEYS = frozenset({"ok", "reason", "record", "stale_members"})
_TAKEN_KEYS = frozenset({"ok", "record"})
_REFUSED_KEYS = frozenset({"ok", "reason", "record"})


def record_to_wire(record: EffectRecord) -> dict[str, Any]:
    """``record`` as plain JSON types, identities as dashed UUID strings."""
    return {
        "key": record.key,
        "payload_digest": record.payload_digest,
        "state": record.state,
        "owner": str(record.owner),
        "basis": [member.to_wire() for member in record.basis],
        "begun_at": record.begun_at,
        "settled_at": record.settled_at,
        "settled_by": None if record.settled_by is None else str(record.settled_by),
        "evidence_digest": record.evidence_digest,
    }


def record_from_wire(wire: object) -> EffectRecord:
    """The record :func:`record_to_wire` wrote, or ``ValueError``."""
    return _decoded(_record, wire, "record")


def begin_outcome_to_wire(outcome: BeginOutcome) -> dict[str, Any]:
    """An admitted begin as ``{"ok": true, "record", "durable"}``; a refused
    one as ``{"ok": false, "reason", "record", "stale_members"}``."""
    if isinstance(outcome, EffectBeginAdmitted):
        return {"ok": True, "record": record_to_wire(outcome.record), "durable": outcome.durable}
    return {
        "ok": False,
        "reason": outcome.reason,
        "record": _record_or_none(outcome.record),
        "stale_members": [member.to_wire() for member in outcome.stale_members],
    }


def begin_outcome_from_wire(wire: object) -> BeginOutcome:
    """The begin outcome :func:`begin_outcome_to_wire` wrote, or ``ValueError``."""
    return _decoded(_begin_outcome, wire, "begin answer")


def settle_outcome_to_wire(outcome: SettleOutcome) -> dict[str, Any]:
    """A taken settle as ``{"ok": true, "record"}``; a refused one as
    ``{"ok": false, "reason", "record"}``, the record ``null`` only for
    ``effect_not_found``."""
    if isinstance(outcome, EffectSettled):
        return {"ok": True, "record": record_to_wire(outcome.record)}
    return {"ok": False, "reason": outcome.reason, "record": _record_or_none(outcome.record)}


def settle_outcome_from_wire(wire: object) -> SettleOutcome:
    """The settle outcome :func:`settle_outcome_to_wire` wrote, or ``ValueError``."""
    return _decoded(_settle_outcome, wire, "settle answer")


def record_answer_to_wire(record: EffectRecord | None) -> dict[str, Any]:
    """A key's record as ``{"ok": true, "record"}``, or
    ``{"ok": false, "reason": "effect_not_found", "record": null}``."""
    if record is None:
        return {"ok": False, "reason": EFFECT_NOT_FOUND_REASON, "record": None}
    return {"ok": True, "record": record_to_wire(record)}


def record_answer_from_wire(wire: object) -> EffectRecord | None:
    """The record :func:`record_answer_to_wire` wrote, ``None`` for a key
    with no record, or ``ValueError``."""
    return _decoded(_record_answer, wire, "record answer")


def _decoded(decode: Callable[[Any], _T], wire: object, what: str) -> _T:
    try:
        return decode(wire)
    except (TypeError, ValueError):
        raise ValueError(f"an effect {what} on the wire is not one this library can read") from None


def _exact_fields(wire: object, keys: frozenset[str]) -> Mapping[str, Any]:
    if not isinstance(wire, Mapping) or set(wire) != keys:
        raise ValueError("unexpected keys")
    return wire


def _ok(wire: object) -> bool:
    ok = wire.get("ok") if isinstance(wire, Mapping) else None
    if not isinstance(ok, bool):
        raise ValueError("ok must be a bool")
    return ok


def _record_or_none(record: EffectRecord | None) -> dict[str, Any] | None:
    return None if record is None else record_to_wire(record)


def _identity(text: object) -> UUID:
    if not isinstance(text, str):
        raise ValueError("an identity is a string")
    identity = UUID(text)
    if str(identity) != text:
        raise ValueError("an identity travels as a dashed lowercase UUID")
    return identity


def _members(wire: object) -> tuple[EffectBasisMember, ...]:
    if not isinstance(wire, list):
        raise ValueError("members travel as a list")
    return tuple(EffectBasisMember.from_wire(_exact_fields(item, _MEMBER_KEYS)) for item in wire)


def _settle_fields(fields: Mapping[str, Any]) -> dict[str, Any]:
    state = fields["state"]
    if state == EFFECT_STATE_UNKNOWN:
        if any(fields[name] is not None for name in _SETTLE_FIELDS):
            raise ValueError("an unknown record carries no settle")
        return {}
    if state not in EFFECT_SETTLED_STATES:
        raise ValueError("a record is unknown, confirmed or rejected")
    return {
        "settled_at": check_effect_timestamp(fields["settled_at"], "settled_at"),
        "settled_by": _identity(fields["settled_by"]),
        "evidence_digest": check_evidence_digest(fields["evidence_digest"]),
    }


def _record(wire: object) -> EffectRecord:
    fields = _exact_fields(wire, _RECORD_KEYS)
    return EffectRecord(
        key=check_effect_key(fields["key"]),
        payload_digest=check_payload_digest(fields["payload_digest"]),
        state=fields["state"],
        owner=_identity(fields["owner"]),
        basis=_members(fields["basis"]),
        begun_at=check_effect_timestamp(fields["begun_at"], "begun_at"),
        **_settle_fields(fields),
    )


def _optional_record(wire: object) -> EffectRecord | None:
    return None if wire is None else _record(wire)


def _begin_outcome(wire: object) -> BeginOutcome:
    if _ok(wire):
        fields = _exact_fields(wire, _ADMITTED_KEYS)
        if not isinstance(fields["durable"], bool):
            raise ValueError("durable must be a bool")
        return EffectBeginAdmitted(record=_record(fields["record"]), durable=fields["durable"])
    fields = _exact_fields(wire, _BEGIN_REFUSED_KEYS)
    return EffectBeginRefused(
        fields["reason"],
        record=_optional_record(fields["record"]),
        stale_members=_members(fields["stale_members"]),
    )


def _settle_outcome(wire: object) -> SettleOutcome:
    if _ok(wire):
        return EffectSettled(record=_record(_exact_fields(wire, _TAKEN_KEYS)["record"]))
    fields = _exact_fields(wire, _REFUSED_KEYS)
    return EffectSettleRefused(fields["reason"], record=_optional_record(fields["record"]))


def _record_answer(wire: object) -> EffectRecord | None:
    if _ok(wire):
        return _record(_exact_fields(wire, _TAKEN_KEYS)["record"])
    fields = _exact_fields(wire, _REFUSED_KEYS)
    if fields["reason"] != EFFECT_NOT_FOUND_REASON or fields["record"] is not None:
        raise ValueError("a record answer refuses only an absent key")
    return None
