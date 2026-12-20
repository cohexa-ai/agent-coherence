# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The notice family of the provisioning script: the preemption notices
queued for each agent, at most one per artifact and gone with the artifact,
the index that removal reads, and the functions that record, pop and evict
them, every write of one agent's notices under that agent's lock."""

from __future__ import annotations

from ccs.coordinator.postgres._vocab import _format_functions, _format_tables

_NOTICE_TABLES_DDL = """\
-- The preemption notices queued for each agent: at most one per artifact,
-- naming who preempted the agent there and when, in the caller's clock (the
-- host's wall clock), never the server's. The foreign key refuses a notice
-- for an artifact the tenant does not have, and takes an artifact's notices
-- when its row goes: a notice inserted while a removal of the artifact is in
-- flight waits on the row the removal deletes, and fails once it commits. The
-- calling role may read this table: it holds no secret, and every read names
-- its tenant.
CREATE TABLE {sch}.pending_notices (
    tenant_id    text NOT NULL,
    agent        text NOT NULL,
    artifact_id  text NOT NULL,
    preempter    text NOT NULL,
    preempted_at double precision NOT NULL,
    PRIMARY KEY (tenant_id, agent, artifact_id),
    FOREIGN KEY (tenant_id, artifact_id) REFERENCES {sch}.artifacts ON DELETE CASCADE,
    CHECK (tenant_id <> '{sentinel_tenant}')
);

-- An artifact's removal deletes its notices through the foreign key, while it
-- holds the artifact's row. The primary key puts the agent before the
-- artifact, so without this index that delete reads every notice the tenant
-- has queued.
CREATE INDEX pending_notices_by_artifact ON {sch}.pending_notices (tenant_id, artifact_id);"""

_NOTICE_FUNCTIONS_DDL = """\
-- Queue a notice that p_preempter preempted p_agent on the artifact at
-- p_preempted_at, under the agent's notice lock. A queued notice is replaced
-- only by a strictly newer one, so a late or same-instant preemption leaves
-- the notice of the more recent one. An artifact the tenant does not have is
-- refused as missing. The foreign key decides that, after waiting out a
-- removal of the artifact in flight, which a read before the insert could
-- not see; its violation is raised as the missing-artifact code, in an
-- exception block, which Postgres runs as a subtransaction. A missing
-- argument is refused before anything is written.
CREATE FUNCTION {sch}.record_preemption_notice(
    p_tenant_id text,
    p_agent text,
    p_artifact_id text,
    p_preempter text,
    p_preempted_at double precision
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    IF p_agent IS NULL OR p_artifact_id IS NULL OR p_preempter IS NULL OR p_preempted_at IS NULL THEN
        RAISE EXCEPTION 'ccs: no agent, artifact, preempter or time for a notice'
            USING ERRCODE = '{null_comparand}';
    END IF;
    {lock_agent_notices}
    BEGIN
        INSERT INTO pending_notices AS n (tenant_id, agent, artifact_id, preempter, preempted_at)
            VALUES (p_tenant_id, p_agent, p_artifact_id, p_preempter, p_preempted_at)
            ON CONFLICT (tenant_id, agent, artifact_id) DO UPDATE
                SET preempter = excluded.preempter, preempted_at = excluded.preempted_at
                WHERE excluded.preempted_at > n.preempted_at;
    EXCEPTION WHEN foreign_key_violation THEN
        RAISE EXCEPTION 'ccs: artifact % is not in the registry', p_artifact_id
            USING ERRCODE = '{missing_artifact}';
    END;
END;
$ccs$;

-- Pop one notice: return the preempter and time of the agent's notice on the
-- artifact and delete it, under the agent's notice lock, so one caller gets
-- it. No row when there is none.
CREATE FUNCTION {sch}.pop_preemption_notice(
    p_tenant_id text,
    p_agent text,
    p_artifact_id text
)
RETURNS TABLE (notice_preempter text, notice_at double precision)
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    IF p_agent IS NULL OR p_artifact_id IS NULL THEN
        RAISE EXCEPTION 'ccs: no agent or artifact to pop a notice for'
            USING ERRCODE = '{null_comparand}';
    END IF;
    {lock_agent_notices}
    RETURN QUERY
        DELETE FROM pending_notices n
            WHERE n.tenant_id = p_tenant_id AND n.agent = p_agent AND n.artifact_id = p_artifact_id
            RETURNING n.preempter, n.preempted_at;
END;
$ccs$;

-- Pop an agent's notices: return every notice queued for it, newest first
-- and, at one time, highest artifact id first in binary order, and delete the
-- first p_consume_limit of them, or all of them when it is NULL. The agent's
-- notice lock comes first, so two pops of one agent run one after the other
-- and never both return a notice as one of the first they consume. One
-- statement reads and deletes, so the notices deleted are the first ones
-- returned.
CREATE FUNCTION {sch}.pop_pending_notices(
    p_tenant_id text,
    p_agent text,
    p_consume_limit bigint
)
RETURNS TABLE (notice_artifact text, notice_preempter text, notice_at double precision)
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    IF p_agent IS NULL THEN
        RAISE EXCEPTION 'ccs: no agent to pop notices for'
            USING ERRCODE = '{null_comparand}';
    END IF;
    {lock_agent_notices}
    RETURN QUERY
        WITH queued AS (
            SELECT n.artifact_id, n.preempter, n.preempted_at,
                   row_number() OVER (ORDER BY n.preempted_at DESC, n.artifact_id COLLATE "C" DESC) AS place
                FROM pending_notices n
                WHERE n.tenant_id = p_tenant_id AND n.agent = p_agent
        ), consumed AS (
            DELETE FROM pending_notices n USING queued q
                WHERE n.tenant_id = p_tenant_id AND n.agent = p_agent AND n.artifact_id = q.artifact_id
                  AND (p_consume_limit IS NULL OR q.place <= p_consume_limit)
        )
        SELECT q.artifact_id, q.preempter, q.preempted_at FROM queued q ORDER BY q.place;
END;
$ccs$;

-- Delete every notice in the tenant, of any agent, older than p_cutoff, the
-- caller's clock less the age, and return how many went. It returns no
-- notice, so it takes no agent's lock: a notice it deletes under a pop was
-- either read by that pop or gone before the pop read. A missing cutoff is
-- refused before anything is deleted.
CREATE FUNCTION {sch}.evict_stale_notices(
    p_tenant_id text,
    p_cutoff double precision
)
RETURNS integer
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_count integer;
BEGIN
    IF p_cutoff IS NULL THEN
        RAISE EXCEPTION 'ccs: no cutoff to evict notices before'
            USING ERRCODE = '{null_comparand}';
    END IF;
    DELETE FROM pending_notices n WHERE n.tenant_id = p_tenant_id AND n.preempted_at < p_cutoff;
    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END;
$ccs$;"""


def render_notice_tables(sch: str) -> str:
    return _format_tables(_NOTICE_TABLES_DDL, sch)


def render_notice_functions(sch: str) -> str:
    """The record, the two pops and the eviction."""
    return _format_functions(_NOTICE_FUNCTIONS_DDL, sch)
