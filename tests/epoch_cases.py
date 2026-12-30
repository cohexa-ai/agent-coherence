# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What a commit can name as its coordinator epoch, and what is to be said of it.

The number is judged twice: by the store in the step that commits, and by the
coordinator before a restore claims its checkpoint. Both are held to this table,
so that neither admits what the other refuses.
"""

from __future__ import annotations

from uuid import UUID


def never_given_out(store_number: int) -> list[str]:
    """What the store cannot have given out: numbers above its own, text that
    is no plain decimal, and a label of another kind made of digits only."""
    now = str(store_number)
    above = [str(store_number + 1), "9" * 19]
    written_otherwise = ["0", "-" + now, "+" + now, "0" + now, " " + now, now + " ", now + "\n", now + ".0", "1e3", "0x5"]
    no_decimal = ["", "abc", "9" * 20, "1" * 32, UUID(int=0xABC).hex, "\u0661\u0662", "5\x00", "\ud800"]
    return above + written_otherwise + no_decimal
