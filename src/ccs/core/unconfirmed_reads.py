# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What a reader remembers of a read whose bytes were not the content of the
version it reported.

A version alone cannot say which read it came from, so an effect basis member
that names one and no registration is judged by what its reader remembers. The
volume and the coordinator each keep one of these, so the rule is one rule.
"""

from __future__ import annotations

from collections.abc import Hashable
from secrets import randbits
from uuid import UUID


def unconfirmed_registration() -> str:
    """A registration that names no row, for a read the coordinator did not
    confirm. Every row's registration is a version-4 UUID and this one, all
    zeros in its first half, is not, so any coordinator finds a member that
    carries it stale. Each is new, since a basis may name one only once."""
    return str(UUID(int=randbits(61) + 1))


class UnconfirmedReads:
    """The version each input was read at with bytes that were not its content.

    A later read that is confirmed does not clear a mark by itself: the caller
    may still hold the first read's bytes, and both reads name the same version.
    It clears once a begin was refused for the mark, since the caller was then
    told to read again. A mark at another version says nothing, so a commit of
    the input needs no clearing.
    """

    def __init__(self) -> None:
        self._marks: dict[Hashable, tuple[int, bool]] = {}

    def note(self, source: Hashable, version: int, *, differs: bool, confirmed: bool) -> None:
        if differs:
            self._marks[source] = (version, False)
        elif confirmed and self._marks.get(source) == (version, True):
            del self._marks[source]

    def names(self, source: Hashable, version: int) -> bool:
        return self._marks.get(source, (None, False))[0] == version

    def refused(self, source: Hashable, version: int) -> None:
        if self.names(source, version):
            self._marks[source] = (version, True)
