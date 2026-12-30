# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Which of the coordinator's sequences a registry's store takes in one call,
and whether its commits compare the coordinator epoch.

A sequence of registry calls is one decision only among the callers of one
registry object, whose lock spans it. A registry whose store other processes
write to can offer such a sequence as one call, and says so in
``one_step_operations``: the names of the calls. The service then makes that
call. On a registry that declares none it runs the sequence.

A registry that declares a call and does not have it, or whose declaration
cannot be read, is refused. The sequence would be the wrong answer there: it
would let another process in between without a word.

A registry whose commits compare the coordinator epoch a commit names with the
store's own says so with ``compares_coordinator_epoch = True``. Every commit
call it takes then gets the keyword ``epoch_claim``, an
:class:`~ccs.core.types.EpochClaim`, and a call that does not accept it fails
before it reaches the store. The Postgres registry declares it. The in-memory
and the SQLite one keep a label that no advance raises, so they get the calls
their protocol names.

A registration of a restore takes its checkpoint for good before it commits, so
the service looks at the number once before that as well
(:func:`refuse_outlived_epoch`). The commit decides.
"""

from __future__ import annotations

import re

from ccs.core.exceptions import (
    CAS_UNISSUABLE_REASON,
    EPOCH_REQUIRED_REASON,
    EPOCH_STALE_REASON,
    CasUnissuable,
    EpochRefused,
    StoreStepUnavailable,
)
from ccs.core.types import EpochClaim

from .registry_protocol import HeldCommitStore, WriteAcquireStore


def write_acquire_store(registry: object) -> WriteAcquireStore | None:
    """The registry as a store that takes a write in one call, or ``None``
    when it declares no such call."""
    return registry if _takes(registry, "acquire_write") else None


def held_commit_store(registry: object) -> HeldCommitStore | None:
    """The registry as a store that takes a commit under a write grant in one
    call, or ``None`` when it declares no such call. One that declares none and
    compares the coordinator epoch is refused: such a commit is several calls,
    and none of them could compare."""
    if _takes(registry, "commit_held"):
        return registry
    if _compares_epoch(registry):
        raise StoreStepUnavailable(
            f"the registry in use ({type(registry).__name__}) declares that its commits compare the "
            "coordinator epoch, and does not take commit_held in one call"
        )
    return None


def epoch_argument(registry: object, claim: EpochClaim | None) -> dict[str, EpochClaim]:
    """The keyword a commit call on ``registry`` carries for ``claim``: none on
    a registry that does not compare the coordinator epoch. A commit made in
    this process brings no claim, and none is required of it."""
    return {"epoch_claim": claim or EpochClaim()} if _compares_epoch(registry) else {}


# The form a Postgres store gives its number out in, and accepts it in.
_EPOCH_NUMBER = re.compile(r"[1-9][0-9]{0,18}", re.ASCII)


def epoch_refusal(claim: EpochClaim, store_epoch: str) -> str | None:
    """Why a store at ``store_epoch`` refuses ``claim``, or ``None``: what the
    Postgres commit functions decide, in the same order. A number that is named
    is compared whether or not one is required."""
    if claim.token is None:
        return None if claim.required is False else EPOCH_REQUIRED_REASON
    if not _EPOCH_NUMBER.fullmatch(claim.token) or int(claim.token) > int(store_epoch):
        return CAS_UNISSUABLE_REASON
    return EPOCH_STALE_REASON if int(claim.token) < int(store_epoch) else None


def refuse_outlived_epoch(registry: object, claim: EpochClaim | None) -> None:
    """Raise what the store's commit would over the coordinator epoch alone, as
    the store has it now. Nothing on a registry that does not compare it, or
    for a claim that names none and needs none. An advance can still come
    between this and the commit."""
    if claim is None or (claim.token is None and claim.required is False) or not _compares_epoch(registry):
        return
    read = getattr(registry, "current_epoch", None)
    if read is None:
        raise StoreStepUnavailable(
            f"the registry in use ({type(registry).__name__}) declares that its commits compare the "
            "coordinator epoch, and does not offer current_epoch"
        )
    store_epoch = read()
    reason = epoch_refusal(claim, store_epoch)
    if reason == CAS_UNISSUABLE_REASON:
        raise CasUnissuable(None, "epoch_token")
    if reason is not None:
        raise EpochRefused(reason, named_epoch=claim.token, store_epoch=store_epoch)


def _compares_epoch(registry: object) -> bool:
    try:
        return bool(getattr(registry, "compares_coordinator_epoch", False))
    except Exception as exc:
        raise StoreStepUnavailable(
            f"cannot tell whether the commits of the registry in use ({type(registry).__name__}) "
            "compare the coordinator epoch: reading it failed"
        ) from exc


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
