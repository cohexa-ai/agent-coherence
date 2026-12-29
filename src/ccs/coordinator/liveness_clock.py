# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Which clock a registry's liveness stamps are on, and the time now on it.

A heartbeat, grant or reclaim time is only comparable with a reading of the
clock that stamped it. A registry whose callers send the time
(``LivenessSource.CALLER_TICKS``) is compared with the caller's own clock; one
whose store keeps the time (``BACKEND_SOURCED``) with the store's. Every reader
of a stored stamp asks here, so none picks the clock by itself.

A store that cannot be read raises, and nothing here answers with the caller's
clock instead: a time from the wrong clock can call a live agent quiet.
"""

from __future__ import annotations

from ccs.core.exceptions import LivenessSourceMismatch

from .backend_contract import LivenessSource
from .registry_protocol import LivenessSweepStore

# What a registry whose store sweeps must answer to, read off the protocol so a
# method added there is looked for here.
_LIVENESS_SWEEP_METHODS: tuple[str, ...] = tuple(
    name for name in vars(LivenessSweepStore) if not name.startswith("_")
)


def stamps_are_caller_ticks(registry: object) -> bool:
    """Whether the registry's stamps are its callers' ticks, as every
    registry's are that does not declare otherwise. Read from the instance, so
    a proxy that delegates attributes answers for what it wraps."""
    record = _registry_attribute(registry, "liveness_record")
    return getattr(record, "source", None) is not LivenessSource.BACKEND_SOURCED


def liveness_store(registry: object) -> LivenessSweepStore:
    """The registry as a store that sweeps itself, or
    :class:`LivenessSourceMismatch` before any call reaches it. Each method is
    looked up on the instance: a runtime protocol's ``isinstance`` looks past a
    proxy's ``__getattr__`` on Python 3.12 and later."""
    missing = [name for name in _LIVENESS_SWEEP_METHODS if not callable(_registry_attribute(registry, name))]
    if missing:
        raise LivenessSourceMismatch(
            f"the store of the registry in use ({type(registry).__name__}) keeps the time, and the "
            f"registry does not offer its sweep: {', '.join(missing)} missing"
        )
    return registry


def store_time_now(registry: object) -> int | None:
    """The store's clock now, or ``None`` on a registry that keeps its callers'
    ticks and so has no clock of its own."""
    return None if stamps_are_caller_ticks(registry) else liveness_store(registry).store_clock()


def liveness_now(registry: object, caller_now: float) -> float:
    """The time now on the clock the registry's stamps are on: ``caller_now``
    on a registry that keeps its callers' ticks, else the store's clock."""
    store_now = store_time_now(registry)
    return caller_now if store_now is None else store_now


def _registry_attribute(registry: object, name: str) -> object:
    """``name`` as the registry instance has it, or ``None`` when it has none.
    A read that fails says neither, so it is a mismatch: judging by the wrong
    clock would be a guess."""
    try:
        return getattr(registry, name, None)
    except Exception as exc:
        raise LivenessSourceMismatch(
            f"cannot tell how the registry in use ({type(registry).__name__}) keeps the time: "
            f"reading its {name} failed"
        ) from exc
