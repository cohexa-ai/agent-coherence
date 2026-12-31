# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Exit 0 while the workspace's coordinator answers, and start nothing.

``agent-coherence-status`` exits 0 without a coordinator too, and
``agent-coherence-coordinator`` can start one, so neither is a health check."""

import sys
from pathlib import Path

from ccs.adapters.claude_code.lifecycle import LifecycleConfig, running_coordinator_port

port = running_coordinator_port(Path(sys.argv[1], ".coherence", "server.pid"), LifecycleConfig())
sys.exit(0 if port is not None else 1)
