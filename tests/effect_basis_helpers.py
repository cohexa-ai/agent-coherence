# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Effect basis members that the registry backs as it is now.

A begin on a key with no record compares every basis member with the store in
its admission step, and refuses ``effect_basis_stale`` when one has moved or
names no record. A test that means to be admitted therefore begins with
members read from the registry it begins on: :func:`current_basis` registers
each input that has no record yet and reads its version, and the registration
and owner generation the input asks for, back from that registry.

Only ``RegistryBase`` members are used, so any backend's registry serves.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

from ccs.core.basis import NAME_KIND_FILE, EffectBasisMember
from ccs.core.types import Artifact


@dataclass(frozen=True)
class BasisInput:
    """One input a test's decision reads: its path, the version it is first
    registered at, which optional fields its member carries, and its kind of
    name."""

    path: str
    version: int = 1
    with_generation: bool = False
    with_registration: bool = False
    name_kind: str = NAME_KIND_FILE


def register_input(registry: Any, path: str, *, version: int = 1) -> UUID:
    """The id of the record named ``path``, registered at ``version`` first
    when no record carries the name."""
    rows = registry.basis_rows((), (path,))
    if rows:
        return rows[0].artifact_id
    artifact_id = uuid4()
    registry.register_artifact(
        Artifact(id=artifact_id, name=path, version=version, content_hash=f"h-{path}"), content=""
    )
    return artifact_id


def current_member(registry: Any, spec: BasisInput) -> EffectBasisMember:
    """The member for ``spec`` as the registry holds its record now."""
    (row,) = registry.basis_rows((), (spec.path,))
    generation = registry.get_owner_generation(row.artifact_id) if spec.with_generation else None
    return EffectBasisMember(
        spec.path,
        row.version,
        owner_generation=generation,
        registration=row.registration if spec.with_registration else None,
        name_kind=spec.name_kind,
    )


def current_basis(registry: Any, *inputs: BasisInput) -> tuple[EffectBasisMember, ...]:
    """Register every input with no record yet, then read each member back, in
    the order given."""
    for spec in inputs:
        register_input(registry, spec.path, version=spec.version)
    return tuple(current_member(registry, spec) for spec in inputs)
