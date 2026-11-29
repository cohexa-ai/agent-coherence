# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The effect-outcome record's begin and settle rules, decided in one place.

Both registries call ``decide_effect_begin`` and ``decide_effect_settle`` with
the record they hold for a key, so the rule cannot drift between them. Pinned
here for every stored state against the same and another payload digest (a
begin) and the same and another owner (a settle):

- a begin on a key with no record is admitted; on a recorded key it is refused.
  An ``unknown`` record answers ``effect_outcome_unknown`` whatever the digest,
  because the first attempt may already have fired;
- a settle is refused in order: not found, not owner, already settled. It only
  moves ``unknown`` to ``confirmed`` or ``rejected``, keeping the evidence
  verbatim.
"""

from __future__ import annotations

import hashlib
import hmac
from uuid import UUID

import pytest

from ccs.coordinator.registry_protocol import decide_effect_begin, decide_effect_settle
from ccs.core.basis import EffectBasisMember
from ccs.core.exceptions import (
    EFFECT_ALREADY_CONFIRMED_REASON,
    EFFECT_ALREADY_SETTLED_REASON,
    EFFECT_KEY_REJECTED_REASON,
    EFFECT_NOT_FOUND_REASON,
    EFFECT_NOT_OWNER_REASON,
    EFFECT_OUTCOME_UNKNOWN_REASON,
    EFFECT_PAYLOAD_MISMATCH_REASON,
    EffectInputInvalid,
)
from ccs.core.types import (
    EFFECT_STATE_CONFIRMED,
    EFFECT_STATE_NOT_ATTEMPTED,
    EFFECT_STATE_REJECTED,
    EFFECT_STATE_UNKNOWN,
    EffectBeginRefused,
    EffectRecord,
    EffectSettled,
    EffectSettleRefused,
)

_KEY = "charge-order-17"
_DIGEST = "a" * 64
_OTHER_DIGEST = "b" * 64
_OWNER = UUID(int=42)
_OTHER_OWNER = UUID(int=43)
_BASIS = (EffectBasisMember("plan.md", 3), EffectBasisMember("budget.md", 7, owner_generation=2))
_BEGUN_AT = 1_700_000_000.0
_SETTLED_AT = 1_700_000_050.0
_STORED_EVIDENCE = '{"receipt": "STORED-EVIDENCE-MARKER"}'
_NEW_EVIDENCE = '{"receipt": "NEW-EVIDENCE-MARKER", "amount": 12}'


def _stored(state: str) -> EffectRecord:
    """The record a registry holds for ``_KEY`` in ``state``."""
    if state == EFFECT_STATE_UNKNOWN:
        return EffectRecord(
            key=_KEY,
            payload_digest=_DIGEST,
            state=state,
            owner=_OWNER,
            basis=_BASIS,
            begun_at=_BEGUN_AT,
        )
    return EffectRecord(
        key=_KEY,
        payload_digest=_DIGEST,
        state=state,
        owner=_OWNER,
        basis=_BASIS,
        begun_at=_BEGUN_AT,
        settled_at=_BEGUN_AT + 1,
        evidence=_STORED_EVIDENCE,
    )


def _settle(
    stored: EffectRecord | None, *, owner: UUID = _OWNER, settled_as: str = EFFECT_STATE_CONFIRMED
) -> EffectSettled | EffectSettleRefused:
    return decide_effect_settle(
        stored,
        owner=owner,
        settled_as=settled_as,
        evidence=_NEW_EVIDENCE,
        settled_at=_SETTLED_AT,
    )


# ---------------------------------------------------------------------------
# begin
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("digest", [_DIGEST, _OTHER_DIGEST])
def test_begin_on_a_key_with_no_record_is_admitted(digest: str) -> None:
    assert decide_effect_begin(None, digest) is None


# (stored state, digest the new begin carries, the reason it must answer).
_BEGIN_MATRIX = [
    (EFFECT_STATE_UNKNOWN, _DIGEST, EFFECT_OUTCOME_UNKNOWN_REASON),
    (EFFECT_STATE_UNKNOWN, _OTHER_DIGEST, EFFECT_OUTCOME_UNKNOWN_REASON),
    (EFFECT_STATE_CONFIRMED, _DIGEST, EFFECT_ALREADY_CONFIRMED_REASON),
    (EFFECT_STATE_CONFIRMED, _OTHER_DIGEST, EFFECT_PAYLOAD_MISMATCH_REASON),
    (EFFECT_STATE_REJECTED, _DIGEST, EFFECT_KEY_REJECTED_REASON),
    (EFFECT_STATE_REJECTED, _OTHER_DIGEST, EFFECT_PAYLOAD_MISMATCH_REASON),
]


@pytest.mark.parametrize(
    ("state", "digest", "reason"),
    _BEGIN_MATRIX,
    ids=[f"{s}-{'same' if d == _DIGEST else 'other'}" for s, d, _ in _BEGIN_MATRIX],
)
def test_begin_on_a_recorded_key_is_refused(state: str, digest: str, reason: str) -> None:
    stored = _stored(state)

    decided = decide_effect_begin(stored, digest)

    assert isinstance(decided, EffectBeginRefused)
    assert decided.reason == reason
    # The carried record is the stored one, so the caller sees the stored
    # digest, never the one it sent; its evidence stays behind.
    assert decided.record == stored.without_evidence()
    assert decided.record.payload_digest == _DIGEST
    assert decided.record.evidence is None


def test_an_unknown_record_never_answers_a_payload_mismatch() -> None:
    """A retry after a timeout often decides again and sends a new payload. A
    mismatch there would hide that the first attempt may have fired and invite
    a new key and a second fire."""
    decided = decide_effect_begin(_stored(EFFECT_STATE_UNKNOWN), _OTHER_DIGEST)

    assert decided is not None
    assert decided.reason != EFFECT_PAYLOAD_MISMATCH_REASON


# ---------------------------------------------------------------------------
# settle
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("owner", [_OWNER, _OTHER_OWNER], ids=["same-owner", "other-owner"])
def test_settle_of_a_key_with_no_record_is_not_found(owner: UUID) -> None:
    decided = _settle(None, owner=owner)

    assert isinstance(decided, EffectSettleRefused)
    assert decided.reason == EFFECT_NOT_FOUND_REASON
    assert decided.record is None


@pytest.mark.parametrize("settled_as", [EFFECT_STATE_CONFIRMED, EFFECT_STATE_REJECTED])
def test_the_owner_settles_an_unknown_record(settled_as: str) -> None:
    stored = _stored(EFFECT_STATE_UNKNOWN)

    decided = _settle(stored, settled_as=settled_as)

    assert isinstance(decided, EffectSettled)
    record = decided.record
    assert record.state == settled_as
    assert record.evidence == _NEW_EVIDENCE
    assert record.evidence_sha256 == hashlib.sha256(_NEW_EVIDENCE.encode("utf-8")).hexdigest()
    assert record.settled_at == _SETTLED_AT
    # Everything the begin recorded is kept as it was.
    assert (record.key, record.payload_digest, record.owner, record.basis, record.begun_at) == (
        _KEY,
        _DIGEST,
        _OWNER,
        _BASIS,
        _BEGUN_AT,
    )


# (stored state, settling owner, the reason it must answer). Not-owner is
# checked before already-settled: another identity settling a settled key is
# answered not-owner.
_SETTLE_REFUSALS = [
    (EFFECT_STATE_UNKNOWN, _OTHER_OWNER, EFFECT_NOT_OWNER_REASON),
    (EFFECT_STATE_CONFIRMED, _OWNER, EFFECT_ALREADY_SETTLED_REASON),
    (EFFECT_STATE_CONFIRMED, _OTHER_OWNER, EFFECT_NOT_OWNER_REASON),
    (EFFECT_STATE_REJECTED, _OWNER, EFFECT_ALREADY_SETTLED_REASON),
    (EFFECT_STATE_REJECTED, _OTHER_OWNER, EFFECT_NOT_OWNER_REASON),
]


@pytest.mark.parametrize("settled_as", [EFFECT_STATE_CONFIRMED, EFFECT_STATE_REJECTED])
@pytest.mark.parametrize(
    ("state", "owner", "reason"),
    _SETTLE_REFUSALS,
    ids=[f"{s}-{'same' if o == _OWNER else 'other'}-owner" for s, o, _ in _SETTLE_REFUSALS],
)
def test_settle_refusals_in_order(state: str, owner: UUID, reason: str, settled_as: str) -> None:
    stored = _stored(state)

    decided = _settle(stored, owner=owner, settled_as=settled_as)

    assert isinstance(decided, EffectSettleRefused)
    assert decided.reason == reason
    # The stored record, never the settle's: state and evidence digest as
    # stored, the evidence itself left behind.
    assert decided.record == stored.without_evidence()
    assert decided.record.evidence is None


def test_owner_is_matched_by_value_not_identity() -> None:
    same_value = UUID(str(_OWNER))
    assert same_value is not _OWNER

    decided = _settle(_stored(EFFECT_STATE_UNKNOWN), owner=same_value)

    assert isinstance(decided, EffectSettled)


def test_owner_is_compared_in_constant_time_on_bytes(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[tuple[object, object]] = []
    real = hmac.compare_digest

    def _spy(a: object, b: object) -> bool:
        seen.append((a, b))
        return real(a, b)

    monkeypatch.setattr(hmac, "compare_digest", _spy)

    _settle(_stored(EFFECT_STATE_UNKNOWN), owner=_OTHER_OWNER)

    assert seen == [(_OWNER.bytes, _OTHER_OWNER.bytes)]


@pytest.mark.parametrize("stored_state", [None, EFFECT_STATE_UNKNOWN])
@pytest.mark.parametrize("settled_as", [EFFECT_STATE_UNKNOWN, EFFECT_STATE_NOT_ATTEMPTED, "bogus"])
def test_settle_moves_a_record_only_to_confirmed_or_rejected(
    stored_state: str | None, settled_as: str
) -> None:
    stored = None if stored_state is None else _stored(stored_state)

    with pytest.raises(EffectInputInvalid) as caught:
        _settle(stored, settled_as=settled_as)

    assert caught.value.input_name == "settled_as"
