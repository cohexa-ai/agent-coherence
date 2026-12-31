# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Tests for agent local cache behavior."""

from __future__ import annotations

import threading
from collections.abc import Callable
from uuid import uuid4

import pytest

from ccs.agent.cache import ArtifactCache
from ccs.core.states import MESIState
from ccs.core.types import ArtifactCacheEntry


def test_cache_get_put_and_has_valid() -> None:
    cache = ArtifactCache()
    artifact_id = uuid4()
    assert cache.get(artifact_id) is None
    assert cache.has_valid(artifact_id) is False

    entry = ArtifactCacheEntry(
        artifact_id=artifact_id,
        state=MESIState.SHARED,
        local_version=3,
    )
    cache.put(artifact_id, entry)
    assert cache.get(artifact_id) == entry
    assert cache.has_valid(artifact_id) is True


def test_invalidate_existing_entry() -> None:
    cache = ArtifactCache()
    artifact_id = uuid4()
    cache.put(
        artifact_id,
        ArtifactCacheEntry(
            artifact_id=artifact_id,
            state=MESIState.EXCLUSIVE,
            local_version=7,
        ),
    )

    cache.invalidate(artifact_id, invalidated_version=5, issued_at_tick=10)
    invalid = cache.get(artifact_id)
    assert invalid is not None
    assert invalid.state == MESIState.INVALID
    assert invalid.local_version == 5
    assert cache.has_valid(artifact_id) is False


def test_invalidate_missing_entry_creates_placeholder() -> None:
    cache = ArtifactCache()
    artifact_id = uuid4()
    cache.invalidate(artifact_id, invalidated_version=2, issued_at_tick=4)

    invalid = cache.get(artifact_id)
    assert invalid is not None
    assert invalid.state == MESIState.INVALID
    assert invalid.local_version == 2
    assert invalid.acquired_at_tick == 4


# --- invalidate_all tests ---


def test_invalidate_all_transitions_all_entries_to_invalid() -> None:
    cache = ArtifactCache()
    ids = [uuid4() for _ in range(3)]
    states = [MESIState.MODIFIED, MESIState.EXCLUSIVE, MESIState.SHARED]
    for aid, state in zip(ids, states):
        cache.put(aid, ArtifactCacheEntry(artifact_id=aid, state=state, local_version=5))

    cache.invalidate_all()

    for aid in ids:
        entry = cache.get(aid)
        assert entry is not None
        assert entry.state == MESIState.INVALID
        assert entry.local_version == 5


def test_invalidate_all_with_version_clamps_each_entry() -> None:
    cache = ArtifactCache()
    ids = [uuid4() for _ in range(3)]
    for i, aid in enumerate(ids):
        cache.put(aid, ArtifactCacheEntry(artifact_id=aid, state=MESIState.EXCLUSIVE, local_version=i + 1))

    cache.invalidate_all(invalidated_version=2)

    assert cache.get(ids[0]).local_version == 1  # min(1, 2) = 1
    assert cache.get(ids[1]).local_version == 2  # min(2, 2) = 2
    assert cache.get(ids[2]).local_version == 2  # min(3, 2) = 2
    for aid in ids:
        assert cache.get(aid).state == MESIState.INVALID


def test_invalidate_all_empty_cache_is_noop() -> None:
    cache = ArtifactCache()
    cache.invalidate_all()
    assert cache.entries() == {}


def test_invalidate_all_already_invalid_entry_idempotent() -> None:
    cache = ArtifactCache()
    aid = uuid4()
    cache.put(aid, ArtifactCacheEntry(artifact_id=aid, state=MESIState.INVALID, local_version=3))

    cache.invalidate_all()

    entry = cache.get(aid)
    assert entry.state == MESIState.INVALID
    assert entry.local_version == 3


def test_invalidate_all_does_not_create_placeholders() -> None:
    cache = ArtifactCache()
    aid = uuid4()
    cache.put(aid, ArtifactCacheEntry(artifact_id=aid, state=MESIState.SHARED, local_version=1))

    cache.invalidate_all()

    unknown = uuid4()
    assert cache.get(unknown) is None


def test_put_if_unchanged_replaces_only_the_entry_that_was_read() -> None:
    cache = ArtifactCache()
    aid = uuid4()
    first, second, third = (
        ArtifactCacheEntry(artifact_id=aid, state=MESIState.SHARED, local_version=version) for version in (1, 2, 3)
    )
    assert cache.put_if_unchanged(aid, first, second) is False
    assert cache.get(aid) is None

    cache.put(aid, first)
    assert cache.put_if_unchanged(aid, first, second) is True
    assert cache.put_if_unchanged(aid, first, third) is False
    assert cache.get(aid) is second

    cache.invalidate(aid)
    assert cache.put_if_unchanged(aid, second, third) is False
    assert cache.get(aid).state == MESIState.INVALID


@pytest.mark.parametrize(
    "change",
    [
        lambda cache, entry: cache.put(entry.artifact_id, entry),
        lambda cache, entry: cache.put_if_unchanged(entry.artifact_id, entry, entry),
        lambda cache, entry: cache.invalidate(entry.artifact_id),
        lambda cache, entry: cache.invalidate_all(),
    ],
    ids=["put", "put_if_unchanged", "invalidate", "invalidate_all"],
)
def test_a_change_waits_for_a_holder_of_the_lock(change: Callable[[ArtifactCache, ArtifactCacheEntry], None]) -> None:
    cache = ArtifactCache()
    entry = ArtifactCacheEntry(artifact_id=uuid4(), state=MESIState.SHARED, local_version=1)
    cache.put(entry.artifact_id, entry)
    other = threading.Thread(target=change, args=(cache, entry), daemon=True)
    with cache.lock:
        other.start()
        other.join(0.05)
        assert other.is_alive()
    other.join(10)
    assert not other.is_alive()
