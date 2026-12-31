# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What the tests of leased effect keys share: a clock they set, and the verbs
with one valid value for every input a test does not name."""

from __future__ import annotations

import hashlib
from typing import Any
from uuid import UUID

from ccs.coordinator.effect_leases import EffectLeaseTable
from ccs.core.types import EFFECT_STATE_CONFIRMED, EffectAttempt, EffectBeginAdmitted, EffectTakenOver
from tests.effect_basis_helpers import BasisInput, current_basis

KEY = "charge-order-17"
OWNER, TAKER, OTHER, RECONCILER = (UUID(int=number) for number in (42, 43, 44, 45))
TTL = 30.0
DIGEST = hashlib.sha256(b"charge order 17: 12 EUR").hexdigest()
EVIDENCE_DIGEST = hashlib.sha256(b'{"receipt": "r-17"}').hexdigest()
NOT_AN_ATTEMPT = "0" * 64
_INPUT = BasisInput("orders/17.json", 3, with_generation=True)


class Clock:
    """Seconds that pass only when a test says so."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def use_clock(registry: Any, clock: Clock) -> Any:
    """``registry`` with its leases timed by ``clock``. Before the first lease."""
    registry._effect_leases = EffectLeaseTable(clock=clock)  # noqa: SLF001 -- no public seam for the clock
    return registry


def begin_leased(registry: Any, key: Any = KEY, **changed: Any) -> Any:
    inputs = {"payload_digest": DIGEST, "owner": OWNER, "begun_at": 1.0, "lease_seconds": TTL, **changed}
    inputs.setdefault("basis_members", current_basis(registry, _INPUT))
    return registry.effect_begin_leased(key, **inputs)


def begin_plain(registry: Any, key: str = KEY, **changed: Any) -> Any:
    inputs = {"payload_digest": DIGEST, "owner": OWNER, "begun_at": 1.0, **changed}
    inputs.setdefault("basis_members", current_basis(registry, _INPUT))
    return registry.effect_begin(key, **inputs)


def settle_attempt(registry: Any, attempt_id: Any, key: Any = KEY, **changed: Any) -> Any:
    return registry.effect_settle_attempt(key, attempt_id=attempt_id, **_settle_inputs(changed))


def settle_plain(registry: Any, key: str = KEY, **changed: Any) -> Any:
    return registry.effect_settle(key, **_settle_inputs(changed))


def _settle_inputs(changed: dict[str, Any]) -> dict[str, Any]:
    return {
        "settler": OWNER,
        "settled_as": EFFECT_STATE_CONFIRMED,
        "evidence_digest": EVIDENCE_DIGEST,
        "settled_at": 2.0,
        **changed,
    }


def leased(registry: Any, key: str = KEY, **changed: Any) -> EffectAttempt:
    """The hold of an admitted leased begin."""
    answer = begin_leased(registry, key, **changed)
    assert isinstance(answer, EffectBeginAdmitted), answer
    return answer.attempt


def taken_over(registry: Any, key: str = KEY, taker: UUID = TAKER) -> EffectAttempt:
    """The hold of a takeover that must succeed."""
    answer = registry.effect_takeover(key, taker=taker)
    assert isinstance(answer, EffectTakenOver), answer
    return answer.attempt
