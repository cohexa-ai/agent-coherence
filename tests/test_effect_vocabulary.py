# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The effect-outcome record's vocabulary: its states, reasons, bounds and
value types.

Every reason and state pinned here is a WIRE value a client branches on with
``reason == CONSTANT``, never a substring of a message, so each is pinned to a
hand-written literal and must not collide with any other reason a client could
receive. The library never receives settle evidence: a settle carries only a
digest the caller computed over its own proof, so a record holds no raw
evidence and no secret, and a refusal carries the stored record whole.
"""

from __future__ import annotations

import hashlib
import math
import os
import pickle
import subprocess
import sys
from dataclasses import FrozenInstanceError, fields
from pathlib import Path
from uuid import UUID, uuid4

import pytest

from ccs.core import basis as basis_module
from ccs.core import exceptions as exceptions_module
from ccs.core.basis import NAME_KIND_FILE, NAME_KIND_KEY, EffectBasisMember
from ccs.core.exceptions import (
    CAS_RETRYABLE_REASON,
    EFFECT_ALREADY_CONFIRMED_REASON,
    EFFECT_ALREADY_SETTLED_REASON,
    EFFECT_BASIS_STALE_REASON,
    EFFECT_BEGIN_REFUSAL_REASONS,
    EFFECT_INPUT_INVALID_REASON,
    EFFECT_KEY_REJECTED_REASON,
    EFFECT_NOT_FOUND_REASON,
    EFFECT_NOT_OWNER_REASON,
    EFFECT_OUTCOME_UNKNOWN_REASON,
    EFFECT_PAYLOAD_MISMATCH_REASON,
    EFFECT_REASONS,
    EFFECT_RECONCILER_ONLY_REASON,
    EFFECT_RECORD_UNSUPPORTED_REASON,
    EFFECT_SETTLE_REFUSAL_REASONS,
    CoherenceError,
    EffectInputInvalid,
    EffectRecordUnsupported,
)
from ccs.core.types import (
    EFFECT_KEY_MAX_BYTES,
    EFFECT_SETTLED_STATES,
    EFFECT_STATE_CONFIRMED,
    EFFECT_STATE_NOT_ATTEMPTED,
    EFFECT_STATE_REJECTED,
    EFFECT_STATE_UNKNOWN,
    EFFECT_STATES,
    TRANSFER_STATUSES,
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

_DIGEST = "a" * 64
_EVIDENCE_DIGEST = hashlib.sha256(b'{"receipt": "r-17", "amount": 12}').hexdigest()
_OWNER = UUID(int=42)
_SETTLER = UUID(int=43)

# (constant, the literal it must carry). Pairs, not a dict keyed on the
# constant: a dict would silently merge two constants sharing a value.
_REASON_LITERALS = [
    (EFFECT_OUTCOME_UNKNOWN_REASON, "effect_outcome_unknown"),
    (EFFECT_ALREADY_CONFIRMED_REASON, "effect_already_confirmed"),
    (EFFECT_KEY_REJECTED_REASON, "effect_key_rejected"),
    (EFFECT_PAYLOAD_MISMATCH_REASON, "effect_payload_mismatch"),
    (EFFECT_BASIS_STALE_REASON, "effect_basis_stale"),
    (EFFECT_NOT_FOUND_REASON, "effect_not_found"),
    (EFFECT_NOT_OWNER_REASON, "effect_not_owner"),
    (EFFECT_RECONCILER_ONLY_REASON, "effect_reconciler_only"),
    (EFFECT_ALREADY_SETTLED_REASON, "effect_already_settled"),
    (EFFECT_INPUT_INVALID_REASON, "effect_input_invalid"),
    (EFFECT_RECORD_UNSUPPORTED_REASON, "effect_record_unsupported"),
]


def _record(**overrides: object) -> EffectRecord:
    values: dict[str, object] = {
        "key": "charge-order-17",
        "payload_digest": _DIGEST,
        "state": EFFECT_STATE_CONFIRMED,
        "owner": _OWNER,
        "basis": (EffectBasisMember("orders/17.json", 3, owner_generation=2),),
        "begun_at": 1700000000.5,
        "settled_at": 1700000004.25,
        "settled_by": _SETTLER,
        "evidence_digest": _EVIDENCE_DIGEST,
    }
    values.update(overrides)
    return EffectRecord(**values)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# reasons and states
# ---------------------------------------------------------------------------


def test_every_effect_reason_is_pinned_and_distinct() -> None:
    for constant, literal in _REASON_LITERALS:
        assert constant == literal
    values = [constant for constant, _ in _REASON_LITERALS]
    assert len(set(values)) == len(values) == 11
    assert EFFECT_REASONS == set(values)


def test_begin_and_settle_refusals_are_separate_closed_sets() -> None:
    """A begin refusal says the key is already recorded, or that the basis
    moved and nothing was stored; a settle refusal says the settle changed
    nothing. A client reading one as the other would branch into the wrong
    recovery."""
    assert EFFECT_BEGIN_REFUSAL_REASONS == {
        "effect_outcome_unknown",
        "effect_already_confirmed",
        "effect_key_rejected",
        "effect_payload_mismatch",
        "effect_basis_stale",
    }
    assert EFFECT_SETTLE_REFUSAL_REASONS == {
        "effect_not_found",
        "effect_not_owner",
        "effect_reconciler_only",
        "effect_already_settled",
    }
    assert EFFECT_BEGIN_REFUSAL_REASONS.isdisjoint(EFFECT_SETTLE_REFUSAL_REASONS)
    assert EFFECT_BEGIN_REFUSAL_REASONS < EFFECT_REASONS
    assert EFFECT_SETTLE_REFUSAL_REASONS < EFFECT_REASONS


def test_effect_reasons_collide_with_no_existing_reason() -> None:
    """A shared value would route an effect refusal into another refusal's
    recovery; ``cas_retryable`` in particular invites the retry an
    unknown outcome forbids."""
    existing: set[str] = set()
    for name, value in vars(exceptions_module).items():
        if name.startswith("EFFECT_") or not name.isupper():
            continue
        if isinstance(value, str) and name.endswith("REASON"):
            existing.add(value)
        elif isinstance(value, frozenset | set) and name.endswith("REASONS"):
            existing |= {item for item in value if isinstance(item, str)}
    for name, value in vars(basis_module).items():
        if isinstance(value, frozenset) and name.endswith("REASONS"):
            existing |= value
    assert len(existing) > 40  # the scan found the reason blocks, not an empty set
    assert CAS_RETRYABLE_REASON in existing
    assert EFFECT_REASONS.isdisjoint(existing)
    assert CAS_RETRYABLE_REASON not in EFFECT_REASONS


def test_effect_states_are_pinned_and_disjoint_from_every_reason_and_status() -> None:
    """A body carries ``state`` beside ``reason``; neither may read as the other."""
    assert (EFFECT_STATE_NOT_ATTEMPTED, EFFECT_STATE_UNKNOWN, EFFECT_STATE_CONFIRMED, EFFECT_STATE_REJECTED) == (
        "not_attempted",
        "unknown",
        "confirmed",
        "rejected",
    )
    assert EFFECT_STATES == {"not_attempted", "unknown", "confirmed", "rejected"}
    assert EFFECT_SETTLED_STATES == {"confirmed", "rejected"}
    assert EFFECT_STATES.isdisjoint(EFFECT_REASONS)
    assert EFFECT_STATES.isdisjoint(TRANSFER_STATUSES)


# ---------------------------------------------------------------------------
# the basis member
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("args", "kwargs"),
    [
        (("notes/a.md", 0), {}),
        (("", 3), {}),
        (("notes/a.md", 3), {"name_kind": "directory"}),
        (("notes/a.md", True), {}),
        (("notes/a.md", 3), {"registration": "not-a-uuid"}),
        (("notes/a.md", 3), {"owner_generation": -1}),
        (("notes/a.md", 3), {"owner_generation": True}),
        (("notes/a.md", 3), {"owner_generation": "2"}),
    ],
    ids=[
        "version-zero",
        "empty-path",
        "unknown-name-kind",
        "bool-version",
        "malformed-registration",
        "negative-generation",
        "bool-generation",
        "string-generation",
    ],
)
def test_effect_basis_member_refuses_a_member_that_names_no_read(
    args: tuple[object, ...], kwargs: dict[str, object]
) -> None:
    with pytest.raises(ValueError):
        EffectBasisMember(*args, **kwargs)  # type: ignore[arg-type]


def test_effect_basis_member_keeps_an_absent_generation_absent() -> None:
    """``None`` says no generation was read; ``0`` is a real generation."""
    assert EffectBasisMember("notes/a.md", 3).owner_generation is None
    assert EffectBasisMember("notes/a.md", 3, owner_generation=0).owner_generation == 0


def test_effect_basis_member_takes_its_optional_fields_by_keyword_only() -> None:
    """Version and generation are two ints side by side; a positional swap
    would record the generation as the version read."""
    with pytest.raises(TypeError):
        EffectBasisMember("notes/a.md", 3, 2)  # type: ignore[misc]


def test_effect_basis_member_canonicalises_its_registration_and_round_trips_the_wire() -> None:
    registration = uuid4()
    member = EffectBasisMember(
        "cfg/limits",
        9,
        owner_generation=4,
        registration=registration.hex,
        name_kind=NAME_KIND_KEY,
    )
    assert member.registration == str(registration)
    wire = member.to_wire()
    assert wire == {
        "path": "cfg/limits",
        "version": 9,
        "owner_generation": 4,
        "registration": str(registration),
        "name_kind": NAME_KIND_KEY,
    }
    assert EffectBasisMember.from_wire(wire) == member
    bare = EffectBasisMember("notes/a.md", 1)
    assert bare.name_kind == NAME_KIND_FILE
    assert EffectBasisMember.from_wire(bare.to_wire()) == bare


def test_basis_max_members_is_one_constant_served_from_core_and_the_service() -> None:
    from ccs.coordinator.service import BASIS_MAX_MEMBERS as service_bound
    from ccs.core.basis import BASIS_MAX_MEMBERS as core_bound

    assert core_bound == 64
    assert service_bound == core_bound


# ---------------------------------------------------------------------------
# the record
# ---------------------------------------------------------------------------


def test_record_holds_no_raw_evidence_only_its_digest() -> None:
    """The library never receives settle evidence, so no record field can
    hold it: a settle stores the settler and the digest the caller computed."""
    names = {field.name for field in fields(EffectRecord)}
    assert "evidence" not in names
    assert {"settled_by", "evidence_digest", "key_sha256"} <= names
    assert not hasattr(EffectRecord, "without_evidence")


def test_record_pickles_whole() -> None:
    record = _record()
    restored = pickle.loads(pickle.dumps(record))
    assert restored == record
    assert (restored.settled_by, restored.evidence_digest) == (_SETTLER, _EVIDENCE_DIGEST)
    assert restored.key_sha256 == record.key_sha256
    assert restored.basis == record.basis


@pytest.mark.parametrize("key", ["charge-order-17", "billing/café/charge"], ids=["ascii", "non-ascii"])
def test_record_derives_the_key_sha256_from_the_keys_utf8_bytes(key: str) -> None:
    """A log entry can then name the key by its digest alone."""
    record = _record(key=key)
    assert record.key_sha256 == hashlib.sha256(key.encode("utf-8")).hexdigest()


def test_record_key_sha256_is_derived_never_passed() -> None:
    """A passed digest could disagree with the key it sits beside."""
    with pytest.raises(TypeError):
        _record(key_sha256="b" * 64)


def test_an_unknown_record_has_no_settler_and_no_evidence_digest() -> None:
    record = EffectRecord(
        key="k",
        payload_digest=_DIGEST,
        state=EFFECT_STATE_UNKNOWN,
        owner=_OWNER,
        basis=(EffectBasisMember("a.md", 1),),
        begun_at=1.0,
    )
    assert (record.settled_at, record.settled_by, record.evidence_digest) == (None, None, None)


def test_record_is_frozen_and_keyword_only() -> None:
    record = _record()
    with pytest.raises(FrozenInstanceError):
        record.state = EFFECT_STATE_REJECTED  # type: ignore[misc]
    with pytest.raises(TypeError):
        EffectRecord("k", _DIGEST, EFFECT_STATE_UNKNOWN, _OWNER, (), 1.0)  # type: ignore[misc]


# ---------------------------------------------------------------------------
# begin and settle outcomes
# ---------------------------------------------------------------------------


def test_begin_admitted_says_whether_the_record_survives_a_restart() -> None:
    record = _record(state=EFFECT_STATE_UNKNOWN, settled_at=None, settled_by=None, evidence_digest=None)
    assert EffectBeginAdmitted(record, durable=True).durable is True
    assert EffectBeginAdmitted(record, durable=False).durable is False


# Every begin refusal but the stale basis answers a recorded key by its record.
_RECORDED_KEY_REASONS = sorted(EFFECT_BEGIN_REFUSAL_REASONS - {EFFECT_BASIS_STALE_REASON})


@pytest.mark.parametrize("reason", _RECORDED_KEY_REASONS)
def test_begin_refused_carries_the_stored_record_whole_and_pickles_whole(reason: str) -> None:
    record = _record()
    refused = EffectBeginRefused(reason, record)
    assert refused.reason == reason
    assert refused.record == record
    restored = pickle.loads(pickle.dumps(refused))
    assert restored == refused


def test_begin_refused_refuses_a_reason_outside_its_closed_set() -> None:
    with pytest.raises(ValueError):
        EffectBeginRefused(EFFECT_NOT_OWNER_REASON, _record())


_STALE = (
    EffectBasisMember("orders/17.json", 3, owner_generation=2),
    EffectBasisMember("budget.md", 7, registration=str(UUID(int=7))),
)


def test_a_stale_basis_refusal_carries_every_stale_member_in_order_and_no_record() -> None:
    """The key has no record, so there is none to carry: the members the store
    no longer backs are the answer, as the caller passed them, in its order."""
    refused = EffectBeginRefused(EFFECT_BASIS_STALE_REASON, stale_members=_STALE)

    assert refused.reason == EFFECT_BASIS_STALE_REASON
    assert refused.record is None
    assert refused.stale_members == _STALE
    assert pickle.loads(pickle.dumps(refused)) == refused


def test_a_stale_basis_refusal_keeps_its_members_as_a_tuple() -> None:
    refused = EffectBeginRefused(EFFECT_BASIS_STALE_REASON, stale_members=list(_STALE))  # type: ignore[arg-type]

    assert refused.stale_members == _STALE
    assert isinstance(refused.stale_members, tuple)


@pytest.mark.parametrize("reason", _RECORDED_KEY_REASONS)
def test_a_recorded_key_refusal_carries_no_stale_member(reason: str) -> None:
    assert EffectBeginRefused(reason, _record()).stale_members == ()


@pytest.mark.parametrize(
    ("reason", "record", "stale_members"),
    [
        (EFFECT_BASIS_STALE_REASON, None, ()),
        (EFFECT_BASIS_STALE_REASON, "record", _STALE),
        (EFFECT_BASIS_STALE_REASON, "record", ()),
        (EFFECT_BASIS_STALE_REASON, None, ("orders/17.json",)),
        (EFFECT_OUTCOME_UNKNOWN_REASON, None, ()),
        (EFFECT_OUTCOME_UNKNOWN_REASON, None, _STALE),
        (EFFECT_OUTCOME_UNKNOWN_REASON, "record", _STALE),
        (EFFECT_ALREADY_CONFIRMED_REASON, "record", _STALE[:1]),
    ],
    ids=[
        "stale-no-member", "stale-with-record-and-members", "stale-with-record-only",
        "stale-member-not-an-effect-basis-member", "unknown-no-record", "unknown-members-no-record",
        "unknown-record-and-members", "confirmed-record-and-member",
    ],
)
def test_begin_refused_carries_a_record_or_stale_members_never_both_never_neither(
    reason: str, record: object, stale_members: tuple[object, ...]
) -> None:
    """A stale basis carries its members and no record; every other begin
    refusal carries the record and no member. One type for every refusal, so
    a caller that stops on any refusal never fires on a stale basis."""
    with pytest.raises(ValueError):
        EffectBeginRefused(
            reason,
            _record() if record == "record" else None,
            stale_members=stale_members,  # type: ignore[arg-type]
        )


def test_settled_carries_the_settled_record() -> None:
    record = _record()
    assert EffectSettled(record).record is record


def test_already_settled_carries_the_stored_state_settler_and_evidence_digest() -> None:
    record = _record(state=EFFECT_STATE_REJECTED)
    refused = EffectSettleRefused(EFFECT_ALREADY_SETTLED_REASON, record)
    assert refused.record == record
    assert (refused.record.state, refused.record.settled_by, refused.record.evidence_digest) == (
        EFFECT_STATE_REJECTED,
        _SETTLER,
        _EVIDENCE_DIGEST,
    )
    assert pickle.loads(pickle.dumps(refused)) == refused


@pytest.mark.parametrize("reason", [EFFECT_NOT_OWNER_REASON, EFFECT_RECONCILER_ONLY_REASON])
def test_an_authority_refusal_carries_the_stored_record(reason: str) -> None:
    record = _record(state=EFFECT_STATE_UNKNOWN, settled_at=None, settled_by=None, evidence_digest=None)
    refused = EffectSettleRefused(reason, record)
    assert refused.record == record
    assert pickle.loads(pickle.dumps(refused)) == refused


def test_reconciler_only_is_a_settle_refusal_and_never_a_begin_one() -> None:
    assert EFFECT_RECONCILER_ONLY_REASON in EFFECT_SETTLE_REFUSAL_REASONS
    assert EFFECT_RECONCILER_ONLY_REASON not in EFFECT_BEGIN_REFUSAL_REASONS
    with pytest.raises(ValueError):
        EffectBeginRefused(EFFECT_RECONCILER_ONLY_REASON, _record())


def test_not_found_refusal_carries_no_record_and_every_other_carries_one() -> None:
    assert EffectSettleRefused(EFFECT_NOT_FOUND_REASON).record is None
    with pytest.raises(ValueError):
        EffectSettleRefused(EFFECT_NOT_FOUND_REASON, _record())
    with pytest.raises(ValueError):
        EffectSettleRefused(EFFECT_ALREADY_SETTLED_REASON)
    with pytest.raises(ValueError):
        EffectSettleRefused(EFFECT_RECONCILER_ONLY_REASON)
    with pytest.raises(ValueError):
        EffectSettleRefused(EFFECT_OUTCOME_UNKNOWN_REASON, _record())


# ---------------------------------------------------------------------------
# exceptions
# ---------------------------------------------------------------------------


def test_effect_record_unsupported_is_a_typed_coherence_error_that_pickles_whole() -> None:
    err = EffectRecordUnsupported("this registry keeps no effect records")
    err.add_note("context")
    assert isinstance(err, CoherenceError)
    assert EffectRecordUnsupported.reason == EFFECT_RECORD_UNSUPPORTED_REASON
    restored = pickle.loads(pickle.dumps(err))
    assert type(restored) is EffectRecordUnsupported
    assert restored.args == err.args
    assert restored.__notes__ == ["context"]


def test_effect_input_invalid_is_a_value_error_that_pickles_whole() -> None:
    err = EffectInputInvalid("key", "effect key must be 1 to 255 UTF-8 bytes")
    err.add_note("context")
    assert isinstance(err, CoherenceError)
    assert isinstance(err, ValueError)
    assert err.reason == EFFECT_INPUT_INVALID_REASON
    assert err.input_name == "key"
    restored = pickle.loads(pickle.dumps(err))
    assert type(restored) is EffectInputInvalid
    assert restored.args == err.args
    assert restored.input_name == "key"
    assert restored.__dict__ == err.__dict__
    assert restored.__notes__ == ["context"]


# ---------------------------------------------------------------------------
# input bounds
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "key",
    ["k", "é" * 127 + "k", "x" * EFFECT_KEY_MAX_BYTES, "orders/17:charge"],
    ids=["one-byte", "multibyte-at-the-bound", "ascii-at-the-bound", "punctuation"],
)
def test_effect_key_within_its_bounds_is_returned_unchanged(key: str) -> None:
    assert len(key.encode("utf-8")) <= EFFECT_KEY_MAX_BYTES
    assert check_effect_key(key) == key


@pytest.mark.parametrize(
    "key",
    ["", "x" * (EFFECT_KEY_MAX_BYTES + 1), "é" * 128, "a\x00b", "a\ud800", b"bytes-key", None, 17],
    ids=["empty", "one-past", "multibyte-one-past", "nul", "lone-surrogate", "bytes", "none", "int"],
)
def test_effect_key_outside_its_bounds_is_refused_typed(key: object) -> None:
    with pytest.raises(EffectInputInvalid) as caught:
        check_effect_key(key)
    assert caught.value.input_name == "key"


def test_payload_digest_is_lowercase_sha256_hex() -> None:
    digest = hashlib.sha256(b"payload").hexdigest()
    assert check_payload_digest(digest) == digest
    for bad in (digest.upper(), digest[:-1], digest + "0", "g" * 64, digest + "\n", None, digest.encode()):
        with pytest.raises(EffectInputInvalid) as caught:
            check_payload_digest(bad)
        assert caught.value.input_name == "payload_digest"


def test_settled_as_is_confirmed_or_rejected_only() -> None:
    assert check_settled_as(EFFECT_STATE_CONFIRMED) == EFFECT_STATE_CONFIRMED
    assert check_settled_as(EFFECT_STATE_REJECTED) == EFFECT_STATE_REJECTED
    for bad in (EFFECT_STATE_UNKNOWN, EFFECT_STATE_NOT_ATTEMPTED, "CONFIRMED", None):
        with pytest.raises(EffectInputInvalid) as caught:
            check_settled_as(bad)
        assert caught.value.input_name == "settled_as"


@pytest.mark.parametrize("settled_as", [EFFECT_STATE_CONFIRMED, EFFECT_STATE_REJECTED])
def test_evidence_digest_is_lowercase_sha256_hex(settled_as: str) -> None:
    """Both outcomes need one: for ``rejected`` it is the proof that the
    effect was not applied."""
    digest = hashlib.sha256(settled_as.encode()).hexdigest()
    assert check_evidence_digest(digest) == digest


@pytest.mark.parametrize(
    "digest",
    [
        None,
        "",
        _EVIDENCE_DIGEST.upper(),
        _EVIDENCE_DIGEST[:-1],
        _EVIDENCE_DIGEST + "0",
        "g" * 64,
        _EVIDENCE_DIGEST + "\n",
        _EVIDENCE_DIGEST.encode(),
    ],
    ids=["none", "empty", "uppercase", "short", "long", "not-hex", "trailing-newline", "bytes"],
)
def test_evidence_digest_outside_its_shape_is_refused_typed(digest: object) -> None:
    with pytest.raises(EffectInputInvalid) as caught:
        check_evidence_digest(digest)
    assert caught.value.input_name == "evidence_digest"


@pytest.mark.parametrize(
    "timestamp",
    [1_700_000_000.5, 1_700_000_000, 0, -1.5, 2**53, -(2**53), 1e300],
    ids=["float", "int", "zero", "negative", "int-at-2-53", "int-at-minus-2-53", "large-float"],
)
def test_effect_timestamp_within_its_bounds_is_returned_unchanged(timestamp: float) -> None:
    assert check_effect_timestamp(timestamp, "begun_at") is timestamp


@pytest.mark.parametrize("input_name", ["begun_at", "settled_at"])
@pytest.mark.parametrize(
    "timestamp",
    [None, math.nan, math.inf, -math.inf, True, False, "1", 2**53 + 1, -(2**53) - 1, 2**63, 10**400],
    ids=[
        "none", "nan", "plus-inf", "minus-inf", "true", "false", "string",
        "int-past-2-53", "int-past-minus-2-53", "int-past-64-bits", "int-past-float",
    ],
)
def test_effect_timestamp_outside_its_bounds_is_refused_typed(timestamp: object, input_name: str) -> None:
    """A bool is an int to Python and NaN compares unequal to itself; an int
    past 2**53 reads back rounded from SQLite, and one past signed 64 bits is
    one SQLite cannot bind. Each is refused as the
    named input, not stored by one registry and raised raw by another."""
    with pytest.raises(EffectInputInvalid) as caught:
        check_effect_timestamp(timestamp, input_name)
    assert caught.value.input_name == input_name
    assert caught.value.__context__ is None


def test_an_int_subclass_timestamp_is_answered_at_once() -> None:
    """An IntEnum or other int subclass is bounded like an int, and answered
    at once: a ``range`` membership test scans such a value element by
    element while holding the GIL, so it runs in a child with a timeout and
    a regression fails here instead of hanging the suite."""
    script = (
        "import enum\n"
        "from ccs.core.exceptions import EffectInputInvalid\n"
        "from ccs.core.types import check_effect_timestamp\n"
        "class Stamp(int): pass\n"
        "class At(enum.IntEnum):\n    NOW = 1_700_000_000\n    FAR = 2**60\n"
        "assert check_effect_timestamp(Stamp(1_700_000_000), 'begun_at') == 1_700_000_000\n"
        "assert check_effect_timestamp(At.NOW, 'begun_at') is At.NOW\n"
        "for bad in (Stamp(2**60), At.FAR):\n"
        "    try:\n        check_effect_timestamp(bad, 'settled_at')\n"
        "    except EffectInputInvalid:\n        pass\n"
        "    else:\n        raise AssertionError('not refused')\n"
    )
    src = Path(__file__).resolve().parents[1] / "src"
    env = {**os.environ, "PYTHONPATH": str(src)}
    done = subprocess.run(
        [sys.executable, "-c", script], env=env, capture_output=True, text=True, timeout=60
    )
    assert done.returncode == 0, done.stderr


def test_effect_timestamp_refusal_never_repeats_the_value() -> None:
    marker = "tok_live_SECRET42"
    with pytest.raises(EffectInputInvalid) as caught:
        check_effect_timestamp(marker, "settled_at")
    assert marker not in str(caught.value)
    assert marker not in repr(caught.value)
