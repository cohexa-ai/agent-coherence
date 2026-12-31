# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The vocabulary of leased effect keys: reasons, bounds and value types.

As in ``test_effect_vocabulary.py``, each reason is a value a caller branches on,
so it is pinned to a hand-written literal. An attempt id is a secret, so no
refusal and no ``repr`` shows one.
"""

from __future__ import annotations

import math
import pickle

import pytest

from ccs.core import basis as basis_module
from ccs.core import exceptions as exceptions_module
from ccs.core.exceptions import (
    EFFECT_ATTEMPT_REPLACED_REASON,
    EFFECT_ATTEMPT_SETTLE_REFUSAL_REASONS,
    EFFECT_LEASE_REASONS,
    EFFECT_LEASE_UNSUPPORTED_REASON,
    EFFECT_NOT_LEASED_REASON,
    EFFECT_OWNER_LIVE_REASON,
    EFFECT_REASONS,
    EFFECT_RENEW_REFUSAL_REASONS,
    EFFECT_TAKEOVER_REFUSAL_REASONS,
    EFFECT_TAKEOVER_REQUIRED_REASON,
    CoherenceError,
    EffectInputInvalid,
    EffectLeaseUnsupported,
)
from ccs.core.types import (
    EFFECT_LEASE_DEFAULT_SECONDS,
    EFFECT_LEASE_MAX_SECONDS,
    EFFECT_LEASE_MIN_SECONDS,
    EffectAttempt,
    EffectRecord,
    EffectRenewRefused,
    EffectSettleRefused,
    EffectTakeoverRefused,
    check_attempt_id,
    check_lease_seconds,
)
from tests.effect_lease_helpers import DIGEST, KEY, OWNER

_ATTEMPT_ID = "5e" * 32
_RECORD = EffectRecord(key=KEY, payload_digest=DIGEST, state="unknown", owner=OWNER, basis=(), begun_at=1.0)
_REASON_LITERALS = [
    (EFFECT_OWNER_LIVE_REASON, "effect_owner_live"),
    (EFFECT_TAKEOVER_REQUIRED_REASON, "effect_takeover_required"),
    (EFFECT_ATTEMPT_REPLACED_REASON, "effect_attempt_replaced"),
    (EFFECT_NOT_LEASED_REASON, "effect_not_leased"),
    (EFFECT_LEASE_UNSUPPORTED_REASON, "effect_lease_unsupported"),
]


def test_every_lease_reason_is_pinned_and_distinct() -> None:
    for constant, literal in _REASON_LITERALS:
        assert constant == literal
    values = [constant for constant, _ in _REASON_LITERALS]
    assert len(set(values)) == len(values) == 5
    assert EFFECT_LEASE_REASONS == set(values)


def test_what_a_refused_lease_call_can_answer_is_closed() -> None:
    assert EFFECT_TAKEOVER_REFUSAL_REASONS == {
        "effect_not_found",
        "effect_reconciler_only",
        "effect_already_settled",
        "effect_not_leased",
        "effect_owner_live",
    }
    assert EFFECT_RENEW_REFUSAL_REASONS == {
        "effect_not_found",
        "effect_not_leased",
        "effect_already_settled",
        "effect_attempt_replaced",
    }
    assert EFFECT_ATTEMPT_SETTLE_REFUSAL_REASONS == {
        "effect_not_found",
        "effect_reconciler_only",
        "effect_already_settled",
        "effect_not_leased",
        "effect_attempt_replaced",
        "effect_owner_live",
        "effect_takeover_required",
    }


def test_no_lease_reason_is_any_other_reason() -> None:
    """A caller that knows no leases must never read one of these as a reason it
    already handles."""
    existing = set(EFFECT_REASONS)
    for module in (exceptions_module, basis_module):
        for name, value in vars(module).items():
            if name.startswith("EFFECT_") or not name.isupper():
                continue
            if isinstance(value, str) and name.endswith("REASON"):
                existing.add(value)
            elif isinstance(value, frozenset | set) and name.endswith("REASONS"):
                existing |= {item for item in value if isinstance(item, str)}
    assert len(existing) > 50  # the scan found the reasons, not an empty set
    assert EFFECT_LEASE_REASONS.isdisjoint(existing)


def test_the_lease_lengths_are_pinned() -> None:
    assert (EFFECT_LEASE_MIN_SECONDS, EFFECT_LEASE_DEFAULT_SECONDS, EFFECT_LEASE_MAX_SECONDS) == (15.0, 30.0, 3600.0)


@pytest.mark.parametrize("seconds", [15, 15.0, 30, 3600, 3600.0])
def test_a_lease_length_within_its_bounds_is_returned_as_a_float(seconds: float) -> None:
    checked = check_lease_seconds(seconds)
    assert checked == seconds
    assert type(checked) is float


@pytest.mark.parametrize(
    "seconds",
    [14.999, 0, -30, 3600.001, 10**400, math.inf, -math.inf, math.nan, True, None, "30", 30j],
    ids=lambda value: str(value)[:12],
)
def test_a_lease_length_outside_its_bounds_is_refused(seconds: object) -> None:
    with pytest.raises(EffectInputInvalid) as refused:
        check_lease_seconds(seconds)
    assert refused.value.input_name == "lease_seconds"


@pytest.mark.parametrize(
    "attempt_id",
    [_ATTEMPT_ID.upper(), _ATTEMPT_ID[:-1], _ATTEMPT_ID + "5", _ATTEMPT_ID + "\n", "g" * 64, "", None, 5, b"5e" * 32],
)
def test_an_attempt_id_of_another_form_is_refused_and_never_repeated(attempt_id: object) -> None:
    with pytest.raises(EffectInputInvalid) as refused:
        check_attempt_id(attempt_id)
    assert refused.value.input_name == "attempt_id"
    assert "5e5e" not in str(refused.value).lower()


def test_an_attempt_shows_no_id() -> None:
    assert check_attempt_id(_ATTEMPT_ID) == _ATTEMPT_ID
    assert repr(EffectAttempt(_ATTEMPT_ID, 2, 30.0)) == "EffectAttempt(token=2, lease_seconds=30.0)"


@pytest.mark.parametrize("answer", [EffectTakeoverRefused, EffectSettleRefused])
def test_only_a_live_owner_comes_with_the_time_left(answer) -> None:
    """A caller waits that long before it takes the key over, so a refusal that
    says the owner is live without it, or carries it for another reason, is a
    fault of the store."""
    assert answer("effect_owner_live", _RECORD, 12.5).lease_remaining == 12.5
    assert answer("effect_already_settled", _RECORD).lease_remaining is None
    for reason, record, left in [
        ("effect_owner_live", _RECORD, None),
        ("effect_already_settled", _RECORD, 12.5),
        ("effect_not_found", None, 12.5),
    ]:
        with pytest.raises(ValueError, match="time the lease has left"):
            answer(reason, record, left)


@pytest.mark.parametrize("answer", [EffectTakeoverRefused, EffectSettleRefused])
def test_every_refusal_but_not_found_carries_the_record(answer) -> None:
    assert answer("effect_not_found").record is None
    for reason, record in [("effect_not_found", _RECORD), ("effect_not_leased", None)]:
        with pytest.raises(ValueError, match="carries no record"):
            answer(reason, record)


@pytest.mark.parametrize(
    ("answer", "reason"),
    [
        (EffectTakeoverRefused, "effect_attempt_replaced"),
        (EffectSettleRefused, "effect_outcome_unknown"),
        (EffectRenewRefused, "effect_owner_live"),
    ],
)
def test_a_reason_of_another_call_is_refused(answer, reason: str) -> None:
    with pytest.raises(ValueError, match="unknown effect"):
        answer(reason) if answer is EffectRenewRefused else answer(reason, _RECORD)


def test_a_store_without_leases_raises_an_error_that_pickles_whole() -> None:
    error = EffectLeaseUnsupported("this store leases no key")
    assert isinstance(error, CoherenceError)
    copy = pickle.loads(pickle.dumps(error))
    assert (type(copy), copy.reason, str(copy)) == (EffectLeaseUnsupported, "effect_lease_unsupported", str(error))
