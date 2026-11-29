# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The Postgres binding's coordinator-side pieces: the provisioning script and
the registry that runs on it. Importing them loads no database driver; the
registry imports psycopg when it is constructed. Nothing in the library
selects the registry yet, and it is not a supported backend."""
