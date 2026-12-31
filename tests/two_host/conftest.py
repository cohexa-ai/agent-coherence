# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What the files that need two machines share. Each file is a run of its own."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from tests.two_host._hosts import Agent, Hidden
from tests.two_host._run import Run, both_hosts, store_of


@pytest.fixture(scope="module")
def run() -> Iterator[Run]:
    with both_hosts() as both:
        yield both


@pytest.fixture(scope="module")
def server(run: Run) -> Iterator[tuple[Agent, Hidden]]:
    with store_of(run) as store:
        yield store
