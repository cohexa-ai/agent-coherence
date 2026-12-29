# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What a heartbeat, grant, transient or reclaim stamp reads back as, for a
test that runs on more than one registry: the tick the caller sent, or the
store's own clock. The table below says which, apart from the declaration the
classes carry, so a class that declares the wrong one fails here."""

from __future__ import annotations

from ccs.coordinator.backend_contract import LivenessSource
from ccs.coordinator.postgres.registry import PostgresArtifactRegistry
from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry

EXPECTED_SOURCE = {
    ArtifactRegistry: LivenessSource.CALLER_TICKS,
    SqliteArtifactRegistry: LivenessSource.CALLER_TICKS,
    PostgresArtifactRegistry: LivenessSource.BACKEND_SOURCED,
}
# Wide enough for a slow run, and far from every tick these tests send.
_TOLERANCE_SEC = 60


class _StoreTime:
    """Equal to a whole second near the store's clock as it was read."""

    __hash__ = None  # type: ignore[assignment]

    def __init__(self, now: int) -> None:
        self._now = now

    def __eq__(self, other: object) -> bool:
        return type(other) is int and abs(other - self._now) <= _TOLERANCE_SEC

    def __repr__(self) -> str:
        return f"<within {_TOLERANCE_SEC} s of the store's clock, {self._now}>"


def stamped(registry: object, sent: int) -> object:
    """What a stamp written with the tick ``sent`` must equal when read back."""
    source = EXPECTED_SOURCE[type(registry)]
    assert type(registry).liveness_record.source is source  # type: ignore[attr-defined]
    return sent if source is LivenessSource.CALLER_TICKS else _StoreTime(registry.store_clock())  # type: ignore[attr-defined]
