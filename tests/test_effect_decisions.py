# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The effect-outcome record's begin and settle rules, decided in one place.

Both registries call ``decide_effect_begin`` and ``decide_effect_settle`` with
the record they hold for a key, so the rule cannot drift between them. Pinned
here for every stored state against the same and another payload digest (a
begin) and the owner, a named reconciler and anyone else (a settle):

- a begin on a key with no record is admitted; on a recorded key it is refused.
  An ``unknown`` record answers ``effect_outcome_unknown`` whatever the digest,
  because the first attempt may already have fired;
- a settle is refused in order: not found, then the settle authority, then
  already settled. While a reconciler is named only it may settle, and anyone
  else, the owner included, is refused ``effect_reconciler_only``; with none
  named only the owner may, and anyone else is refused ``effect_not_owner``;
- a settle only moves ``unknown`` to ``confirmed`` or ``rejected``, storing the
  settler and the evidence digest. Both outcomes need a digest.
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
    EFFECT_RECONCILER_ONLY_REASON,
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
_OTHER = UUID(int=43)
_RECONCILER = UUID(int=44)
_BASIS = (EffectBasisMember("plan.md", 3), EffectBasisMember("budget.md", 7, owner_generation=2))
_BEGUN_AT = 1_700_000_000.0
_SETTLED_AT = 1_700_000_050.0
_STORED_EVIDENCE_DIGEST = hashlib.sha256(b"stored proof").hexdigest()
_NEW_EVIDENCE_DIGEST = hashlib.sha256(b"new proof").hexdigest()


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
        settled_by=_OWNER,
        evidence_digest=_STORED_EVIDENCE_DIGEST,
    )


def _settle(
    stored: EffectRecord | None,
    *,
    settler: UUID = _OWNER,
    reconciler: UUID | None = None,
    settled_as: str = EFFECT_STATE_CONFIRMED,
    evidence_digest: object = _NEW_EVIDENCE_DIGEST,
) -> EffectSettled | EffectSettleRefused:
    return decide_effect_settle(
        stored,
        settler=settler,
        reconciler=reconciler,
        settled_as=settled_as,
        evidence_digest=evidence_digest,  # type: ignore[arg-type]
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
    # digest, never the one it sent.
    assert decided.record == stored
    assert decided.record.payload_digest == _DIGEST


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


@pytest.mark.parametrize("reconciler", [None, _RECONCILER], ids=["none-named", "reconciler-named"])
@pytest.mark.parametrize("settler", [_OWNER, _OTHER, _RECONCILER], ids=["owner", "other", "reconciler"])
def test_settle_of_a_key_with_no_record_is_not_found(settler: UUID, reconciler: UUID | None) -> None:
    decided = _settle(None, settler=settler, reconciler=reconciler)

    assert isinstance(decided, EffectSettleRefused)
    assert decided.reason == EFFECT_NOT_FOUND_REASON
    assert decided.record is None


# (the named reconciler, the settler that may settle). With none named the
# owner settles; with one named only the reconciler does.
_AUTHORISED = [(None, _OWNER), (_RECONCILER, _RECONCILER)]
_AUTHORISED_IDS = ["owner-none-named", "reconciler-named"]


@pytest.mark.parametrize("settled_as", [EFFECT_STATE_CONFIRMED, EFFECT_STATE_REJECTED])
@pytest.mark.parametrize(("reconciler", "settler"), _AUTHORISED, ids=_AUTHORISED_IDS)
def test_the_authorised_settler_settles_an_unknown_record(
    reconciler: UUID | None, settler: UUID, settled_as: str
) -> None:
    stored = _stored(EFFECT_STATE_UNKNOWN)

    decided = _settle(stored, settler=settler, reconciler=reconciler, settled_as=settled_as)

    assert isinstance(decided, EffectSettled)
    record = decided.record
    assert record.state == settled_as
    assert (record.settled_by, record.evidence_digest, record.settled_at) == (
        settler,
        _NEW_EVIDENCE_DIGEST,
        _SETTLED_AT,
    )
    # Everything the begin recorded is kept as it was, the owner included.
    assert (record.key, record.payload_digest, record.owner, record.basis, record.begun_at) == (
        _KEY,
        _DIGEST,
        _OWNER,
        _BASIS,
        _BEGUN_AT,
    )
    assert record.key_sha256 == stored.key_sha256


# (stored state, named reconciler, settler, the reason it must answer). The
# authority is checked before already-settled: a settler without it is refused
# for its authority whatever the stored state.
_SETTLE_REFUSALS = [
    (EFFECT_STATE_UNKNOWN, None, _OTHER, EFFECT_NOT_OWNER_REASON),
    (EFFECT_STATE_UNKNOWN, None, _RECONCILER, EFFECT_NOT_OWNER_REASON),
    (EFFECT_STATE_CONFIRMED, None, _OWNER, EFFECT_ALREADY_SETTLED_REASON),
    (EFFECT_STATE_CONFIRMED, None, _OTHER, EFFECT_NOT_OWNER_REASON),
    (EFFECT_STATE_REJECTED, None, _OWNER, EFFECT_ALREADY_SETTLED_REASON),
    (EFFECT_STATE_REJECTED, None, _OTHER, EFFECT_NOT_OWNER_REASON),
    (EFFECT_STATE_UNKNOWN, _RECONCILER, _OWNER, EFFECT_RECONCILER_ONLY_REASON),
    (EFFECT_STATE_UNKNOWN, _RECONCILER, _OTHER, EFFECT_RECONCILER_ONLY_REASON),
    (EFFECT_STATE_CONFIRMED, _RECONCILER, _RECONCILER, EFFECT_ALREADY_SETTLED_REASON),
    (EFFECT_STATE_CONFIRMED, _RECONCILER, _OWNER, EFFECT_RECONCILER_ONLY_REASON),
    (EFFECT_STATE_REJECTED, _RECONCILER, _RECONCILER, EFFECT_ALREADY_SETTLED_REASON),
    (EFFECT_STATE_REJECTED, _RECONCILER, _OTHER, EFFECT_RECONCILER_ONLY_REASON),
]
_NAMES = {_OWNER: "owner", _OTHER: "other", _RECONCILER: "reconciler", None: "none"}


@pytest.mark.parametrize("settled_as", [EFFECT_STATE_CONFIRMED, EFFECT_STATE_REJECTED])
@pytest.mark.parametrize(
    ("state", "reconciler", "settler", "reason"),
    _SETTLE_REFUSALS,
    ids=[f"{s}-named-{_NAMES[r]}-by-{_NAMES[b]}" for s, r, b, _ in _SETTLE_REFUSALS],
)
def test_settle_refusals_in_order(
    state: str, reconciler: UUID | None, settler: UUID, reason: str, settled_as: str
) -> None:
    stored = _stored(state)

    decided = _settle(stored, settler=settler, reconciler=reconciler, settled_as=settled_as)

    assert isinstance(decided, EffectSettleRefused)
    assert decided.reason == reason
    # The stored record, never the settle's: state, settler and evidence
    # digest as stored.
    assert decided.record == stored


@pytest.mark.parametrize(("reconciler", "settler"), _AUTHORISED, ids=_AUTHORISED_IDS)
def test_the_settler_is_matched_by_value_not_identity(reconciler: UUID | None, settler: UUID) -> None:
    same_value = UUID(str(settler))
    assert same_value is not settler

    decided = _settle(_stored(EFFECT_STATE_UNKNOWN), settler=same_value, reconciler=reconciler)

    assert isinstance(decided, EffectSettled)


def _spy_compare_digest(monkeypatch: pytest.MonkeyPatch) -> list[tuple[object, object]]:
    seen: list[tuple[object, object]] = []
    real = hmac.compare_digest

    def _spy(a: object, b: object) -> bool:
        seen.append((a, b))
        return real(a, b)

    monkeypatch.setattr(hmac, "compare_digest", _spy)
    return seen


def test_with_none_named_the_owner_is_compared_in_constant_time_on_bytes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen = _spy_compare_digest(monkeypatch)

    _settle(_stored(EFFECT_STATE_UNKNOWN), settler=_OTHER)

    assert seen == [(_OWNER.bytes, _OTHER.bytes)]


@pytest.mark.parametrize("settler", [_OWNER, _OTHER, _RECONCILER], ids=["owner", "other", "reconciler"])
def test_a_named_reconciler_is_compared_in_constant_time_on_bytes_and_the_owner_never(
    monkeypatch: pytest.MonkeyPatch, settler: UUID
) -> None:
    """While a reconciler is named, the owner is no authority at all: the one
    comparison made is the reconciler's."""
    seen = _spy_compare_digest(monkeypatch)

    _settle(_stored(EFFECT_STATE_UNKNOWN), settler=settler, reconciler=_RECONCILER)

    assert seen == [(_RECONCILER.bytes, settler.bytes)]


@pytest.mark.parametrize("stored_state", [None, EFFECT_STATE_UNKNOWN])
@pytest.mark.parametrize("settled_as", [EFFECT_STATE_UNKNOWN, EFFECT_STATE_NOT_ATTEMPTED, "bogus"])
def test_settle_moves_a_record_only_to_confirmed_or_rejected(
    stored_state: str | None, settled_as: str
) -> None:
    stored = None if stored_state is None else _stored(stored_state)

    with pytest.raises(EffectInputInvalid) as caught:
        _settle(stored, settled_as=settled_as)

    assert caught.value.input_name == "settled_as"


@pytest.mark.parametrize("stored_state", [None, EFFECT_STATE_UNKNOWN])
@pytest.mark.parametrize("settled_as", [EFFECT_STATE_CONFIRMED, EFFECT_STATE_REJECTED])
@pytest.mark.parametrize(
    "evidence_digest",
    [None, "", _NEW_EVIDENCE_DIGEST.upper(), _NEW_EVIDENCE_DIGEST[:-1], _NEW_EVIDENCE_DIGEST + "0"],
    ids=["none", "empty", "uppercase", "short", "long"],
)
def test_either_outcome_without_an_evidence_digest_is_refused(
    stored_state: str | None, settled_as: str, evidence_digest: object
) -> None:
    """A ``rejected`` settle needs its proof that the effect was not applied as
    much as a ``confirmed`` one needs its proof that it was."""
    stored = None if stored_state is None else _stored(stored_state)

    with pytest.raises(EffectInputInvalid) as caught:
        _settle(stored, settled_as=settled_as, evidence_digest=evidence_digest)

    assert caught.value.input_name == "evidence_digest"
