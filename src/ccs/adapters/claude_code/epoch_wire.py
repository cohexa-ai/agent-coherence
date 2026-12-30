# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The coordinator epoch on the hook and commit routes.

The coordinator epoch is a number a Postgres store keeps for each tenant, and
raises only when it is told to; on SQLite and in memory it is a label that never
changes. A client that commits on what it read can say under which number it
read:

- a pre-read or a pre-edit that sends ``want_coordinator_epoch: true`` is
  answered with ``coordinator_epoch``, the number its answer rests on. A denied
  read is answered with it only where the bytes read are the recorded content of
  the version it names. An answer to any other request is what it always was;
- a commit sends that number back as ``epoch_token``.

A coordinator whose state is in Postgres compares the token in the step that
commits, and refuses an old one. It also refuses a commit that names none, when
it serves another address than loopback. On SQLite and in memory the token is
carried and not compared.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, NamedTuple, TypeGuard
from uuid import UUID

from ccs.core.types import Artifact, EpochClaim

WANT_EPOCH_FIELD = "want_coordinator_epoch"
"""The opt-in of a pre-read or a pre-edit."""

EPOCH_ANSWER_KEY = "coordinator_epoch"

EPOCH_TOKEN_FIELD = "epoch_token"  # noqa: S105 - the name of a field, not a secret
EPOCH_TOKEN_MAX_CHARS = 64


class ReadRow(NamedTuple):
    """The row a read is classified against, with the number of its moment when
    the request asked for one."""

    artifact: Artifact
    owner_generation: int
    epoch: str | None = None


def wants_epoch(body: Mapping[str, Any]) -> bool:
    """Whether the request asks for the number."""
    return body.get(WANT_EPOCH_FIELD) is True


def current_epoch(registry: Any) -> str:
    """The number as the store has it now. A registry that offers no such read
    keeps one label for its whole life, and that is the number."""
    read = getattr(registry, "current_epoch", None)
    return registry.coordinator_epoch if read is None else read()


def read_row(registry: Any, artifact_id: UUID, *, with_epoch: bool) -> ReadRow | None:
    """The row, with the number when asked for. Both come from one read of the
    store where it offers one. Elsewhere the number is read first: one read
    after the row could be newer than the version it is answered beside."""
    if not with_epoch:
        found = registry.get_artifact_and_generation(artifact_id)
        return None if found is None else ReadRow(*found)
    read_whole = getattr(registry, "get_artifact_generation_and_epoch", None)
    if read_whole is not None:
        found = read_whole(artifact_id)
        return None if found is None else ReadRow(*found)
    epoch = current_epoch(registry)
    found = registry.get_artifact_and_generation(artifact_id)
    return None if found is None else ReadRow(*found, epoch)


def epoch_answer(epoch: str | None) -> dict[str, str]:
    """The key an answer gains for ``epoch``, or nothing."""
    return {} if epoch is None else {EPOCH_ANSWER_KEY: epoch}


def is_epoch_token(value: object) -> TypeGuard[str]:
    """Whether a commit can name ``value``. A client asks this of an answer, so
    that it never sends what a coordinator refuses."""
    return isinstance(value, str) and 1 <= len(value) <= EPOCH_TOKEN_MAX_CHARS


def read_epoch_claim(body: Mapping[str, Any], *, required: bool) -> EpochClaim | str:
    """What a commit names, or the 400 text. The number itself is not judged
    here. ``required`` is the coordinator's rule, never the request's."""
    if EPOCH_TOKEN_FIELD not in body:
        return EpochClaim(None, required)
    token = body[EPOCH_TOKEN_FIELD]
    if is_epoch_token(token):
        return EpochClaim(token, required)
    return f"{EPOCH_TOKEN_FIELD} must be a string of 1 to {EPOCH_TOKEN_MAX_CHARS} characters"
