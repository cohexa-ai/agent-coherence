# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Which of the coordinator's sequences a registry's store takes in one call.

A sequence of registry calls is one decision only among the callers of one
registry object, whose lock spans it. A registry whose store other processes
write to can offer such a sequence as one call, and says so in
``one_step_operations``: the names of the calls. The service then makes that
call. On a registry that declares none it runs the sequence.

A registry that declares a call and does not have it, or whose declaration
cannot be read, is refused. The sequence would be the wrong answer there: it
would let another process in between without a word.
"""

from __future__ import annotations

from ccs.core.exceptions import StoreStepUnavailable

from .registry_protocol import HeldCommitStore, WriteAcquireStore


def write_acquire_store(registry: object) -> WriteAcquireStore | None:
    """The registry as a store that takes a write in one call, or ``None``
    when it declares no such call."""
    return registry if _takes(registry, "acquire_write") else None


def held_commit_store(registry: object) -> HeldCommitStore | None:
    """The registry as a store that takes a commit under a write grant in one
    call, or ``None`` when it declares no such call."""
    return registry if _takes(registry, "commit_held") else None


def _takes(registry: object, operation: str) -> bool:
    """Whether the registry's store takes ``operation`` in one call. Both the
    declaration and the method are read from the instance, so a proxy that
    delegates attributes answers for what it wraps."""
    try:
        declared = operation in getattr(registry, "one_step_operations", ())
        offered = callable(getattr(registry, operation, None))
    except Exception as exc:
        raise StoreStepUnavailable(
            f"cannot tell whether the store of the registry in use ({type(registry).__name__}) "
            f"takes {operation} in one call: reading it failed"
        ) from exc
    if declared and not offered:
        raise StoreStepUnavailable(
            f"the registry in use ({type(registry).__name__}) declares that its store takes "
            f"{operation} in one call, and does not offer it"
        )
    return declared
