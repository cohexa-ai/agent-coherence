# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The conflict-counter family of the provisioning script: how many times
each agent's commit of each artifact was refused, for each reason. The commit
functions write it, in the transaction that refused; this family renders only
the table."""

from __future__ import annotations

from ccs.coordinator.postgres._vocab import _format_tables

_COUNTER_TABLES_DDL = """\
-- How many times each agent's commit of each artifact was refused, for each
-- refusal reason, counted by commit_cas, commit_all and commit_held in the
-- transaction that refused. No foreign key: a removal leaves an artifact's
-- counts, and nothing else deletes them. The calling role may read the table:
-- it holds no secret, and every read names its tenant. Nothing in the script
-- prunes it.
CREATE TABLE {sch}.conflict_counters (
    tenant_id   text NOT NULL,
    artifact_id text NOT NULL,
    agent       text NOT NULL,
    reason      text NOT NULL,
    count       bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, artifact_id, agent, reason),
    CHECK (tenant_id <> '{sentinel_tenant}')
);"""


def render_counter_tables(sch: str) -> str:
    return _format_tables(_COUNTER_TABLES_DDL, sch)
