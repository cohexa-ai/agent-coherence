# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A valid workspace pin, as a first Postgres start writes one. Every test
that pins a workspace builds its pin here, so a change to the pin's fields
lands in one place."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

from ccs.adapters.claude_code.backend_pin import BackendPin, host_stamp, mint_tenant
from ccs.core.disk_spelling import native_spelling

#: The store id a stand-in Postgres binding reports unless a test says
#: otherwise, and so the store a pin made here records.
PINNED_STORE = "0123456789abcdef" * 2


def pin_for(workspace: Path, **fields: object) -> BackendPin:
    """The pin a first Postgres start at ``workspace`` on this host, bound to
    :data:`PINNED_STORE`, writes; then ``fields`` over it."""
    pin = BackendPin("postgres", mint_tenant(), native_spelling(workspace), host_stamp(), PINNED_STORE)
    return replace(pin, **fields)
