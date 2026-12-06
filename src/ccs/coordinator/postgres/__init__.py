# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The Postgres binding's coordinator-side pieces: the provisioning script and
the registry that runs on it. Importing them loads no database driver; the
registry imports psycopg when it is constructed. A coordinator builds the
registry when its environment selects Postgres
(:mod:`ccs.coordinator.backend_selection`); the bind refuses a store or a login
the registry was not written for, and ``close`` is terminal."""
