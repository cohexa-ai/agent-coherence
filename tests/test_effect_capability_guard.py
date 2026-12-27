# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Drift guard for the effect-outcome record's capability surface.

The effect verbs sit on their own ``EffectRecordStore`` Protocol and are
classified in their own ``EFFECT_CLASSIFICATION`` map, outside the coordination
surface the other guard files pin. Without this file, dropping a member from
any one of the three places that name the surface passes all of them. So the
three are pinned to each other here:

- the Protocol's members;
- the frozen ``EFFECT_METHODS`` in the parity test;
- the keys of ``EFFECT_CLASSIFICATION``.

No effect member may also sit on ``RegistryBase``, ``SqliteExtended`` or the
detection surface: those are ``isinstance``-checked, and a member added there
would demote every backend that keeps no effect records.
"""

from __future__ import annotations

import pytest

from ccs.coordinator.backend_contract import EFFECT_CLASSIFICATION, MEMBER_CLASSIFICATION
from ccs.coordinator.registry_protocol import (
    EffectRecordStore,
    ForeignWriteDetection,
    RegistryBase,
    SqliteExtended,
)
from tests.test_registry_protocol_parity import (
    BASE_METHODS,
    BASE_PROPERTIES,
    DETECTION_METHODS,
    EFFECT_METHODS,
    EXTENDED_ONLY_METHODS,
)


def _public_names(protocol: type) -> set[str]:
    """Every public member a Protocol declares, methods and properties alike."""
    return {name for name in dir(protocol) if not name.startswith("_")}


def test_protocol_members_equal_the_frozen_effect_methods() -> None:
    assert _public_names(EffectRecordStore) == EFFECT_METHODS


def test_classification_keys_equal_the_frozen_effect_methods() -> None:
    assert set(EFFECT_CLASSIFICATION) == EFFECT_METHODS


def test_no_effect_member_sits_on_the_coordination_or_detection_surface() -> None:
    """Read from the Protocols themselves as well as the frozen sets, so a verb
    folded into ``RegistryBase`` fails here even when nobody updates the
    parity test."""
    coordination = (
        _public_names(RegistryBase)
        | _public_names(SqliteExtended)
        | _public_names(ForeignWriteDetection)
    )
    frozen = BASE_METHODS | BASE_PROPERTIES | EXTENDED_ONLY_METHODS | DETECTION_METHODS
    effect = _public_names(EffectRecordStore) | EFFECT_METHODS | set(EFFECT_CLASSIFICATION)
    assert not effect & coordination
    assert not effect & frozen
    assert not effect & set(MEMBER_CLASSIFICATION)


def test_a_stub_with_every_effect_verb_is_an_effect_record_store() -> None:
    class _EffectOnly:
        pass

    for name in EFFECT_METHODS:
        setattr(_EffectOnly, name, lambda self, *a, **k: None)
    assert isinstance(_EffectOnly(), EffectRecordStore)


@pytest.mark.parametrize("omitted", sorted(EFFECT_METHODS))
def test_a_stub_missing_one_effect_verb_is_not_an_effect_record_store(omitted: str) -> None:
    """The service decides whether a registry keeps effect records with this
    ``isinstance``, so it must discriminate on every member."""

    class _AlmostEffect:
        pass

    for name in EFFECT_METHODS - {omitted}:
        setattr(_AlmostEffect, name, lambda self, *a, **k: None)
    assert not isinstance(_AlmostEffect(), EffectRecordStore)
