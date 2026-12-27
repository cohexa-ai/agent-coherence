"""The JSON form of an effect record and of each begin, settle and record answer."""

from __future__ import annotations

import json
from typing import Any
from uuid import UUID

import pytest

from ccs.core.basis import EffectBasisMember
from ccs.core.effect_wire import (
    begin_outcome_from_wire,
    begin_outcome_to_wire,
    record_answer_from_wire,
    record_answer_to_wire,
    record_from_wire,
    record_to_wire,
    settle_outcome_from_wire,
    settle_outcome_to_wire,
)
from ccs.core.exceptions import (
    EFFECT_ALREADY_CONFIRMED_REASON,
    EFFECT_ALREADY_SETTLED_REASON,
    EFFECT_BASIS_STALE_REASON,
    EFFECT_BEGIN_REFUSAL_REASONS,
    EFFECT_KEY_REJECTED_REASON,
    EFFECT_NOT_FOUND_REASON,
    EFFECT_NOT_OWNER_REASON,
    EFFECT_OUTCOME_UNKNOWN_REASON,
    EFFECT_PAYLOAD_MISMATCH_REASON,
    EFFECT_RECONCILER_ONLY_REASON,
    EFFECT_SETTLE_REFUSAL_REASONS,
)
from ccs.core.types import (
    EffectBeginAdmitted,
    EffectBeginRefused,
    EffectRecord,
    EffectSettled,
    EffectSettleRefused,
)

_OWNER = UUID("6f1c2b0e-5d3a-5b7e-9c41-2a8f3e6d4b10")
_SETTLER = UUID("0d8e7f6a-1b2c-5d3e-8f4a-5b6c7d8e9f01")
_REGISTRATION = "3f2b8c1d-4e5a-4b6c-8d7e-9f0a1b2c3d4e"
_PAYLOAD = "a" * 64
_EVIDENCE = "b" * 64
_MEMBERS = (
    EffectBasisMember("notes.md", 3, owner_generation=2, registration=_REGISTRATION),
    EffectBasisMember("plan.md", 1),
)
# The state each begin refusal's record is in when the service answers it.
_BEGIN_REFUSAL_STATES = {
    EFFECT_OUTCOME_UNKNOWN_REASON: "unknown",
    EFFECT_ALREADY_CONFIRMED_REASON: "confirmed",
    EFFECT_KEY_REJECTED_REASON: "rejected",
    EFFECT_PAYLOAD_MISMATCH_REASON: "confirmed",
}


def _record(state: str = "unknown") -> EffectRecord:
    settled = state != "unknown"
    return EffectRecord(
        key="invoice-42",
        payload_digest=_PAYLOAD,
        state=state,
        owner=_OWNER,
        basis=_MEMBERS,
        begun_at=1700000000.25,
        settled_at=1700000060.5 if settled else None,
        settled_by=_SETTLER if settled else None,
        evidence_digest=_EVIDENCE if settled else None,
    )


def _through_json(wire: dict[str, Any]) -> Any:
    return json.loads(json.dumps(wire))


def test_an_unknown_record_encodes_as_plain_json_with_dashed_identities() -> None:
    wire = record_to_wire(_record())

    assert wire == {
        "key": "invoice-42",
        "payload_digest": _PAYLOAD,
        "state": "unknown",
        "owner": "6f1c2b0e-5d3a-5b7e-9c41-2a8f3e6d4b10",
        "basis": [
            {
                "path": "notes.md",
                "version": 3,
                "owner_generation": 2,
                "registration": _REGISTRATION,
                "name_kind": "file",
            },
            {
                "path": "plan.md",
                "version": 1,
                "owner_generation": None,
                "registration": None,
                "name_kind": "file",
            },
        ],
        "begun_at": 1700000000.25,
        "settled_at": None,
        "settled_by": None,
        "evidence_digest": None,
    }
    assert _through_json(wire) == wire


def test_a_settled_record_carries_its_settler_and_evidence_digest() -> None:
    wire = record_to_wire(_record("rejected"))

    assert (wire["state"], wire["settled_at"], wire["settled_by"], wire["evidence_digest"]) == (
        "rejected",
        1700000060.5,
        "0d8e7f6a-1b2c-5d3e-8f4a-5b6c7d8e9f01",
        _EVIDENCE,
    )


@pytest.mark.parametrize("state", ["unknown", "confirmed", "rejected"])
def test_a_record_reads_back_equal_after_a_trip_through_json(state: str) -> None:
    record = _record(state)

    assert record_from_wire(_through_json(record_to_wire(record))) == record


@pytest.mark.parametrize("durable", [True, False])
def test_an_admitted_begin_carries_its_record_and_durability(durable: bool) -> None:
    outcome = EffectBeginAdmitted(record=_record(), durable=durable)

    wire = begin_outcome_to_wire(outcome)

    assert wire == {"ok": True, "record": record_to_wire(_record()), "durable": durable}
    assert begin_outcome_from_wire(_through_json(wire)) == outcome


@pytest.mark.parametrize("reason", sorted(_BEGIN_REFUSAL_STATES))
def test_a_begin_refused_on_a_recorded_key_carries_the_record(reason: str) -> None:
    outcome = EffectBeginRefused(reason, record=_record(_BEGIN_REFUSAL_STATES[reason]))

    wire = begin_outcome_to_wire(outcome)

    assert wire == {
        "ok": False,
        "reason": reason,
        "record": record_to_wire(_record(_BEGIN_REFUSAL_STATES[reason])),
        "stale_members": [],
    }
    assert begin_outcome_from_wire(_through_json(wire)) == outcome


def test_a_stale_basis_refusal_keeps_its_members_in_request_order() -> None:
    stale = (_MEMBERS[1], _MEMBERS[0])
    outcome = EffectBeginRefused(EFFECT_BASIS_STALE_REASON, stale_members=stale)

    wire = begin_outcome_to_wire(outcome)

    assert wire["record"] is None
    assert [member["path"] for member in wire["stale_members"]] == ["plan.md", "notes.md"]
    assert begin_outcome_from_wire(_through_json(wire)) == outcome


def test_every_begin_refusal_reason_has_a_round_trip_case() -> None:
    assert set(_BEGIN_REFUSAL_STATES) | {EFFECT_BASIS_STALE_REASON} == EFFECT_BEGIN_REFUSAL_REASONS


def test_a_taken_settle_carries_the_settled_record() -> None:
    outcome = EffectSettled(record=_record("confirmed"))

    wire = settle_outcome_to_wire(outcome)

    assert wire == {"ok": True, "record": record_to_wire(_record("confirmed"))}
    assert settle_outcome_from_wire(_through_json(wire)) == outcome


@pytest.mark.parametrize(
    "reason",
    [EFFECT_NOT_OWNER_REASON, EFFECT_RECONCILER_ONLY_REASON, EFFECT_ALREADY_SETTLED_REASON],
)
def test_a_settle_refused_on_a_recorded_key_carries_the_record(reason: str) -> None:
    outcome = EffectSettleRefused(reason, record=_record())

    wire = settle_outcome_to_wire(outcome)

    assert wire == {"ok": False, "reason": reason, "record": record_to_wire(_record())}
    assert settle_outcome_from_wire(_through_json(wire)) == outcome


def test_a_settle_of_an_absent_key_carries_no_record() -> None:
    outcome = EffectSettleRefused(EFFECT_NOT_FOUND_REASON)

    wire = settle_outcome_to_wire(outcome)

    assert wire == {"ok": False, "reason": EFFECT_NOT_FOUND_REASON, "record": None}
    assert settle_outcome_from_wire(_through_json(wire)) == outcome


def test_every_settle_refusal_reason_has_a_round_trip_case() -> None:
    covered = {
        EFFECT_NOT_FOUND_REASON,
        EFFECT_NOT_OWNER_REASON,
        EFFECT_RECONCILER_ONLY_REASON,
        EFFECT_ALREADY_SETTLED_REASON,
    }
    assert covered == EFFECT_SETTLE_REFUSAL_REASONS


def test_a_record_answer_reads_back_the_record_or_none() -> None:
    present = record_answer_to_wire(_record("confirmed"))
    absent = record_answer_to_wire(None)

    assert present == {"ok": True, "record": record_to_wire(_record("confirmed"))}
    assert absent == {"ok": False, "reason": EFFECT_NOT_FOUND_REASON, "record": None}
    assert record_answer_from_wire(_through_json(present)) == _record("confirmed")
    assert record_answer_from_wire(_through_json(absent)) is None


def _record_wire(**changes: Any) -> dict[str, Any]:
    wire = record_to_wire(_record())
    wire.update(changes)
    return wire


@pytest.mark.parametrize(
    "wire",
    [
        pytest.param(_record_wire(extra=1), id="unknown key"),
        pytest.param({k: v for k, v in _record_wire().items() if k != "owner"}, id="missing key"),
        pytest.param(_record_wire(key_sha256="c" * 64), id="key digest on the wire"),
        pytest.param(_record_wire(owner=_OWNER.hex), id="undashed identity"),
        pytest.param(_record_wire(owner=str(_OWNER).upper()), id="uppercase identity"),
        pytest.param(_record_wire(owner=f"{{{_OWNER}}}"), id="braced identity"),
        pytest.param(_record_wire(state="not_attempted"), id="state a record never holds"),
        pytest.param(_record_wire(settled_at=1700000060.5), id="unknown record with a settle time"),
        pytest.param(_record_wire(state="confirmed"), id="settled record with no settler"),
        pytest.param(_record_wire(payload_digest="A" * 64), id="uppercase digest"),
        pytest.param(_record_wire(begun_at=True), id="timestamp as a bool"),
        pytest.param(_record_wire(basis=[{"path": "notes.md", "version": 3}]), id="member missing keys"),
        pytest.param(_record_wire(basis="notes.md"), id="basis not a list"),
        pytest.param(["not", "an", "object"], id="not an object"),
    ],
)
def test_a_record_the_codec_cannot_read_raises_value_error(wire: Any) -> None:
    with pytest.raises(ValueError):
        record_from_wire(wire)


@pytest.mark.parametrize(
    "wire",
    [
        pytest.param({"ok": False, "reason": "effect_not_found", "record": None, "stale_members": []}, id="settle reason"),
        pytest.param({"ok": False, "reason": "made_up", "record": None, "stale_members": []}, id="unknown reason"),
        pytest.param(
            {"ok": False, "reason": "made_up", "record": record_to_wire(_record()), "stale_members": []},
            id="unknown reason with a record",
        ),
        pytest.param({"ok": True, "record": record_to_wire(_record())}, id="admitted with no durability"),
        pytest.param({"ok": True, "record": record_to_wire(_record()), "durable": 1}, id="durability not a bool"),
        pytest.param({"ok": 1, "record": record_to_wire(_record()), "durable": True}, id="ok not a bool"),
        pytest.param({"ok": False, "degraded": True, "reason": "commit_unconfirmed", "held_by": "watchdog_timeout"}, id="degraded"),
    ],
)
def test_a_begin_answer_the_codec_cannot_read_raises_value_error(wire: Any) -> None:
    with pytest.raises(ValueError):
        begin_outcome_from_wire(wire)


@pytest.mark.parametrize(
    "wire",
    [
        pytest.param({"ok": False, "reason": EFFECT_OUTCOME_UNKNOWN_REASON, "record": None}, id="begin reason"),
        pytest.param({"ok": False, "reason": EFFECT_NOT_OWNER_REASON, "record": None}, id="refusal missing its record"),
        pytest.param({"ok": True, "record": None}, id="taken with no record"),
        pytest.param({"ok": False, "reason": "made_up", "record": record_to_wire(_record())}, id="unknown reason"),
    ],
)
def test_a_settle_answer_the_codec_cannot_read_raises_value_error(wire: Any) -> None:
    with pytest.raises(ValueError):
        settle_outcome_from_wire(wire)


def test_a_record_answer_with_another_reason_raises_value_error() -> None:
    with pytest.raises(ValueError):
        record_answer_from_wire({"ok": False, "reason": EFFECT_NOT_OWNER_REASON, "record": None})
