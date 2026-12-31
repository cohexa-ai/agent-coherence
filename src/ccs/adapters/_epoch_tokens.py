# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Which coordinator epoch a volume's commits name.

The number belongs to one path and to what the caller holds of it, never to the
volume. A volume that kept its latest number would send it with a commit built
on a read from before the store advanced. So an entry changes in two ways only:
by the caller's own read of the path, one that finds no file included, and by
this volume's own win on it. An acquire, a refusal and the answer to a read the
volume sends for itself change none.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from typing import NamedTuple

from ccs.adapters.claude_code.epoch_wire import EPOCH_ANSWER_KEY, EPOCH_TOKEN_FIELD, is_epoch_token

_CANONICAL_NUMBER = re.compile(r"0|[1-9][0-9]*", re.ASCII)


class _Entry(NamedTuple):
    #: The version the caller holds, or ``None`` when no answer named it.
    version: int | None
    #: The number it was answered with, or ``None`` when it came without one.
    epoch: str | None


class EpochTokens:
    """What a volume keeps per path, keyed as its other per-path records are."""

    def __init__(self) -> None:
        self._entries: dict[str, _Entry] = {}

    def note_read(self, key: str, version: int, epoch: str | None) -> None:
        """The caller was given the bytes of a read, and they are the content of
        ``version``. A read answered without a number is kept as such, so that
        no later number is sent for those bytes."""
        self._entries[key] = _Entry(version, epoch)

    def note_win(self, key: str, version: int | None, sent: str | None) -> None:
        """A commit of this volume landed. The caller now holds ``version``
        (``None`` when the answer names none), on the number the commit named,
        and not on one that is newer."""
        self._entries[key] = _Entry(version, sent)

    def forget(self, key: str) -> None:
        """The caller read the path and the volume can say nothing of it: the
        read found no file, or was refused and handed over bytes that are not
        known to be the content of the version it named."""
        self._entries.pop(key, None)

    def for_version(self, key: str, version: int) -> str | None:
        """The number for a commit that names ``version``. An entry for another
        version says nothing about this one."""
        entry = self._entries.get(key)
        return entry.epoch if entry is not None and entry.version == version else None

    def for_write(self, key: str, acquired: str | None) -> str | None:
        """The number for a commit under a write grant, which names no version.
        ``acquired`` is what the acquire of that grant was answered with. It
        counts only for a path with no entry, and is not kept: a caller that
        read the path before may be writing from that read."""
        entry = self._entries.get(key)
        return acquired if entry is None else entry.epoch


def lowest_epoch(epochs: Iterable[str | None]) -> str | None:
    """The number for a commit that rests on several views. The oldest view
    decides, so it is the lowest, compared as numbers. ``None`` when a view has
    none, or when one is a label that is not a number: labels have no lowest."""
    named = list(epochs)
    if not all(epoch is not None and _CANONICAL_NUMBER.fullmatch(epoch) for epoch in named):
        return None
    return min(named, key=int)


def answered_epoch(answer: object) -> str | None:
    """The number an answer carries, or ``None``. One that no commit could send
    back counts as none."""
    epoch = answer.get(EPOCH_ANSWER_KEY) if isinstance(answer, dict) else None
    return epoch if is_epoch_token(epoch) else None


def epoch_field(token: str | None) -> dict[str, str]:
    """The key a commit's request gains for ``token``, or nothing."""
    return {} if token is None else {EPOCH_TOKEN_FIELD: token}
