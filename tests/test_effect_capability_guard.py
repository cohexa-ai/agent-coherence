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

Leases on effect keys have a surface of their own, ``EffectLeaseStore``, pinned
the same three ways.

No effect member may also sit on ``RegistryBase``, ``SqliteExtended`` or the
detection surface: those are ``isinstance``-checked, and a member added there
would demote every backend that keeps no effect records.
"""

from __future__ import annotations

import pytest

from ccs.coordinator.backend_contract import (
    EFFECT_CLASSIFICATION,
    EFFECT_LEASE_CLASSIFICATION,
    MEMBER_CLASSIFICATION,
)
from ccs.coordinator.postgres.registry import PostgresArtifactRegistry
from ccs.coordinator.registry_protocol import (
    EffectLeaseStore,
    EffectRecordStore,
    ForeignWriteDetection,
    RegistryBase,
    SqliteExtended,
)
from tests.test_registry_protocol_parity import (
    BASE_METHODS,
    BASE_PROPERTIES,
    DETECTION_METHODS,
    EFFECT_LEASE_METHODS,
    EFFECT_METHODS,
    EXTENDED_ONLY_METHODS,
)


def _public_names(protocol: type) -> set[str]:
    """Every public member a Protocol declares, methods and properties alike."""
    return {name for name in dir(protocol) if not name.startswith("_")}


_SURFACES = {
    "records": (EffectRecordStore, EFFECT_METHODS, EFFECT_CLASSIFICATION),
    "leases": (EffectLeaseStore, EFFECT_LEASE_METHODS, EFFECT_LEASE_CLASSIFICATION),
}
_EVERY_SURFACE = pytest.mark.parametrize(
    ("protocol", "names", "classification"), list(_SURFACES.values()), ids=list(_SURFACES)
)


@_EVERY_SURFACE
def test_protocol_members_equal_the_frozen_names(protocol, names, classification) -> None:
    assert _public_names(protocol) == names


@_EVERY_SURFACE
def test_classification_keys_equal_the_frozen_names(protocol, names, classification) -> None:
    assert set(classification) == names


@_EVERY_SURFACE
def test_no_effect_member_sits_on_the_coordination_or_detection_surface(protocol, names, classification) -> None:
    """Read from the Protocols themselves as well as the frozen sets, so a verb
    folded into ``RegistryBase`` fails here even when nobody updates the
    parity test."""
    coordination = (
        _public_names(RegistryBase)
        | _public_names(SqliteExtended)
        | _public_names(ForeignWriteDetection)
    )
    frozen = BASE_METHODS | BASE_PROPERTIES | EXTENDED_ONLY_METHODS | DETECTION_METHODS
    effect = _public_names(protocol) | names | set(classification)
    assert not effect & coordination
    assert not effect & frozen
    assert not effect & set(MEMBER_CLASSIFICATION)


def test_no_lease_member_sits_on_the_record_surface() -> None:
    """Added there, it would take the effect records from every store without leases."""
    assert not _public_names(EffectLeaseStore) & _public_names(EffectRecordStore)


@_EVERY_SURFACE
def test_a_stub_with_every_member_is_such_a_store(protocol, names, classification) -> None:
    stub = type("_Stub", (), {name: lambda self, *a, **k: None for name in names})
    assert isinstance(stub(), protocol)


@pytest.mark.parametrize(
    ("protocol", "names", "omitted"),
    [(protocol, names, name) for protocol, names, _ in _SURFACES.values() for name in sorted(names)],
    ids=lambda value: value if isinstance(value, str) else "",
)
def test_a_stub_missing_one_member_is_not_such_a_store(protocol, names, omitted: str) -> None:
    """The service decides what a registry can do with this ``isinstance``, so
    it must discriminate on every member."""
    stub = type("_AlmostStub", (), {name: lambda self, *a, **k: None for name in names - {omitted}})
    assert not isinstance(stub(), protocol)


def test_the_postgres_binding_offers_no_lease_member() -> None:
    """It keeps effect records without leases, so a leased begin is refused there."""
    assert not EFFECT_LEASE_METHODS & set(dir(PostgresArtifactRegistry))
