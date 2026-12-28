# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""String types for the artifact identity tests.

A label or a key may be a ``str`` subclass, and its id and name must come from
its string value whatever the subclass overrides.
"""

from __future__ import annotations

from enum import Enum

__all__ = ["OverridingStr", "StrMember"]


class StrMember(str, Enum):
    """``(str, Enum)`` members, which ``format()`` renders as ``StrMember.X``."""

    X = "x"
    K = "k"
    A_COLON_B = "a:b"


class OverridingStr(str):
    """A string whose every overridden method answers something else."""

    def __format__(self, spec: str) -> str:
        return "formatted"

    def __str__(self) -> str:
        return "converted"

    def __contains__(self, item: object) -> bool:
        return not str.__contains__(self, item)

    def __add__(self, other: str) -> str:
        return "added"

    def __radd__(self, other: str) -> str:
        return "added"

    def encode(self, *args: str, **kwargs: str) -> bytes:
        return b"encoded"

    def split(self, *args: object, **kwargs: object) -> list[str]:
        return ["split"]
