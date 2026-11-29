# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The effect-outcome record's vocabulary: its states, reasons, bounds and
value types.

Every reason and state pinned here is a WIRE value a client branches on with
``reason == CONSTANT``, never a substring of a message, so each is pinned to a
hand-written literal and must not collide with any other reason a client could
receive. Settle evidence is caller data the library stores and never shows: no
repr, refusal or exception may carry it.
"""

from __future__ import annotations

import hashlib
import pickle
from dataclasses import FrozenInstanceError
from uuid import UUID, uuid4

import pytest

from ccs.core import basis as basis_module
from ccs.core import exceptions as exceptions_module
from ccs.core.basis import NAME_KIND_FILE, NAME_KIND_KEY, EffectBasisMember
from ccs.core.exceptions import (
    CAS_RETRYABLE_REASON,
    EFFECT_ALREADY_CONFIRMED_REASON,
    EFFECT_ALREADY_SETTLED_REASON,
    EFFECT_BEGIN_REFUSAL_REASONS,
    EFFECT_INPUT_INVALID_REASON,
    EFFECT_KEY_REJECTED_REASON,
    EFFECT_NOT_FOUND_REASON,
    EFFECT_NOT_OWNER_REASON,
    EFFECT_OUTCOME_UNKNOWN_REASON,
    EFFECT_PAYLOAD_MISMATCH_REASON,
    EFFECT_REASONS,
    EFFECT_RECORD_UNSUPPORTED_REASON,
    EFFECT_SETTLE_REFUSAL_REASONS,
    CoherenceError,
    EffectInputInvalid,
    EffectRecordUnsupported,
)
from ccs.core.types import (
    EFFECT_EVIDENCE_MAX_BYTES,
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
    check_effect_evidence,
    check_effect_key,
    check_payload_digest,
    check_settled_as,
)

_MARKER = "EVIDENCE-MARKER-7f3a"
_EVIDENCE = '{"receipt": "' + _MARKER + '", "amount": 12}'
_DIGEST = "a" * 64
_OWNER = UUID(int=42)

# (constant, the literal it must carry). Pairs, not a dict keyed on the
# constant: a dict would silently merge two constants sharing a value.
_REASON_LITERALS = [
    (EFFECT_OUTCOME_UNKNOWN_REASON, "effect_outcome_unknown"),
    (EFFECT_ALREADY_CONFIRMED_REASON, "effect_already_confirmed"),
    (EFFECT_KEY_REJECTED_REASON, "effect_key_rejected"),
    (EFFECT_PAYLOAD_MISMATCH_REASON, "effect_payload_mismatch"),
    (EFFECT_NOT_FOUND_REASON, "effect_not_found"),
    (EFFECT_NOT_OWNER_REASON, "effect_not_owner"),
    (EFFECT_ALREADY_SETTLED_REASON, "effect_already_settled"),
    (EFFECT_INPUT_INVALID_REASON, "effect_input_invalid"),
    (EFFECT_RECORD_UNSUPPORTED_REASON, "effect_record_unsupported"),
]


def _record(**overrides: object) -> EffectRecord:
    fields: dict[str, object] = {
        "key": "charge-order-17",
        "payload_digest": _DIGEST,
        "state": EFFECT_STATE_CONFIRMED,
        "owner": _OWNER,
        "basis": (EffectBasisMember("orders/17.json", 3, owner_generation=2),),
        "begun_at": 1700000000.5,
        "settled_at": 1700000004.25,
        "evidence": _EVIDENCE,
    }
    fields.update(overrides)
    return EffectRecord(**fields)  # type: ignore[arg-type]


def _assert_marker_free(value: object) -> None:
    # Only bytes this test process just produced are ever unpickled here.
    assert _MARKER not in str(value)
    assert _MARKER not in repr(value)
    assert _MARKER.encode() not in pickle.dumps(value)


# ---------------------------------------------------------------------------
# reasons and states
# ---------------------------------------------------------------------------


def test_every_effect_reason_is_pinned_and_distinct() -> None:
    for constant, literal in _REASON_LITERALS:
        assert constant == literal
    values = [constant for constant, _ in _REASON_LITERALS]
    assert len(set(values)) == len(values) == 9
    assert EFFECT_REASONS == set(values)


def test_begin_and_settle_refusals_are_separate_closed_sets() -> None:
    """A begin refusal says the key is already recorded; a settle refusal
    says the settle changed nothing. A client reading one as the other would
    branch into the wrong recovery."""
    assert EFFECT_BEGIN_REFUSAL_REASONS == {
        "effect_outcome_unknown",
        "effect_already_confirmed",
        "effect_key_rejected",
        "effect_payload_mismatch",
    }
    assert EFFECT_SETTLE_REFUSAL_REASONS == {
        "effect_not_found",
        "effect_not_owner",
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


def test_record_repr_and_str_never_show_the_evidence() -> None:
    record = _record()
    assert _MARKER not in str(record)
    assert _MARKER not in repr(record)


def test_record_pickles_whole_with_its_evidence() -> None:
    record = _record()
    restored = pickle.loads(pickle.dumps(record))
    assert restored == record
    assert restored.evidence == _EVIDENCE
    assert restored.basis == record.basis


def test_record_derives_the_evidence_sha256_and_keeps_it_without_the_evidence() -> None:
    record = _record()
    expected = hashlib.sha256(_EVIDENCE.encode("utf-8")).hexdigest()
    assert record.evidence_sha256 == expected

    stripped = record.without_evidence()
    assert stripped.evidence is None
    assert stripped.evidence_sha256 == expected
    assert stripped.state == record.state
    assert stripped.key == record.key
    _assert_marker_free(stripped)


def test_record_refuses_an_evidence_sha256_that_does_not_match_its_evidence() -> None:
    with pytest.raises(ValueError) as caught:
        _record(evidence_sha256="b" * 64)
    _assert_marker_free(caught.value)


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
    record = _record(state=EFFECT_STATE_UNKNOWN, settled_at=None, evidence=None)
    assert EffectBeginAdmitted(record, durable=True).durable is True
    assert EffectBeginAdmitted(record, durable=False).durable is False


@pytest.mark.parametrize("reason", sorted(EFFECT_BEGIN_REFUSAL_REASONS))
def test_begin_refused_carries_the_record_without_evidence_and_pickles_whole(reason: str) -> None:
    refused = EffectBeginRefused(reason, _record())
    assert refused.reason == reason
    assert refused.record.evidence is None
    assert refused.record.evidence_sha256 == _record().evidence_sha256
    _assert_marker_free(refused)
    restored = pickle.loads(pickle.dumps(refused))
    assert restored == refused


def test_begin_refused_refuses_a_reason_outside_its_closed_set() -> None:
    with pytest.raises(ValueError):
        EffectBeginRefused(EFFECT_NOT_OWNER_REASON, _record())


def test_settled_carries_the_settled_record() -> None:
    record = _record()
    assert EffectSettled(record).record is record


def test_already_settled_carries_the_stored_state_and_evidence_sha256_never_the_evidence() -> None:
    refused = EffectSettleRefused(EFFECT_ALREADY_SETTLED_REASON, _record(state=EFFECT_STATE_REJECTED))
    assert refused.record is not None
    assert refused.record.state == EFFECT_STATE_REJECTED
    assert refused.record.evidence_sha256 == hashlib.sha256(_EVIDENCE.encode("utf-8")).hexdigest()
    assert refused.record.evidence is None
    _assert_marker_free(refused)
    assert pickle.loads(pickle.dumps(refused)) == refused


def test_not_owner_refusal_carries_the_record_without_evidence() -> None:
    refused = EffectSettleRefused(EFFECT_NOT_OWNER_REASON, _record())
    assert refused.record is not None and refused.record.evidence is None
    _assert_marker_free(refused)


def test_not_found_refusal_carries_no_record_and_every_other_carries_one() -> None:
    assert EffectSettleRefused(EFFECT_NOT_FOUND_REASON).record is None
    with pytest.raises(ValueError):
        EffectSettleRefused(EFFECT_NOT_FOUND_REASON, _record())
    with pytest.raises(ValueError):
        EffectSettleRefused(EFFECT_ALREADY_SETTLED_REASON)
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


def test_evidence_within_its_bounds_is_returned_byte_verbatim() -> None:
    spaced = '{ "b" : 1 ,\n "a" : [ 1.50 ] }'
    assert check_effect_evidence(spaced) == spaced
    at_bound = '"' + "x" * (EFFECT_EVIDENCE_MAX_BYTES - 2) + '"'
    assert len(at_bound.encode("utf-8")) == EFFECT_EVIDENCE_MAX_BYTES
    assert check_effect_evidence(at_bound) == at_bound
    assert check_effect_evidence("0") == "0"


@pytest.mark.parametrize(
    "evidence",
    [
        "",
        '"' + "x" * (EFFECT_EVIDENCE_MAX_BYTES - 1) + '"',
        "NaN",
        '{"amount": Infinity}',
        b'{"a": 1}',
        None,
    ],
    ids=["empty", "one-past", "nan", "infinity", "bytes", "none"],
)
def test_evidence_outside_its_bounds_is_refused_typed(evidence: object) -> None:
    with pytest.raises(EffectInputInvalid) as caught:
        check_effect_evidence(evidence)
    assert caught.value.input_name == "evidence"


@pytest.mark.parametrize(
    "evidence",
    [
        '{"receipt": "' + _MARKER + '", ',
        '{"receipt": "' + _MARKER + '\ud800"}',
        '"' + _MARKER + "x" * EFFECT_EVIDENCE_MAX_BYTES + '"',
    ],
    ids=["malformed-json", "lone-surrogate", "oversize"],
)
def test_refused_evidence_never_reaches_the_error_or_its_chain(evidence: str) -> None:
    """A decoder's own error holds the whole input (``JSONDecodeError.doc``,
    ``UnicodeEncodeError.object``) and an exception raised while handling it
    keeps it on ``__context__`` even with ``from None``. The typed refusal is
    raised outside that handler, so nothing in its chain holds the evidence."""
    with pytest.raises(EffectInputInvalid) as caught:
        check_effect_evidence(evidence)
    err = caught.value
    assert err.__cause__ is None
    assert err.__context__ is None
    _assert_marker_free(err)
    assert all(_MARKER not in str(value) for value in vars(err).values())


@pytest.mark.parametrize(
    "check", [check_effect_key, check_payload_digest, check_settled_as], ids=["key", "digest", "settled-as"]
)
def test_evidence_passed_in_the_wrong_slot_never_reaches_the_error(check: object) -> None:
    """A caller that swaps evidence into another argument is refused without
    the refusal echoing what it was given."""
    oversize = _EVIDENCE + " " * 300
    with pytest.raises(EffectInputInvalid) as caught:
        check(oversize)  # type: ignore[operator]
    _assert_marker_free(caught.value)


def test_deeply_nested_evidence_within_the_byte_bound_answers_typed() -> None:
    """Some decoders refuse deep nesting with ``RecursionError``. Evidence
    inside the byte bound is either accepted verbatim or refused with the
    typed error, never an untyped one carrying the input in its frames."""
    depth = EFFECT_EVIDENCE_MAX_BYTES // 2
    nested = "[" * depth + "]" * depth
    try:
        assert check_effect_evidence(nested) == nested
    except EffectInputInvalid as err:
        assert err.input_name == "evidence"
        assert err.__context__ is None
