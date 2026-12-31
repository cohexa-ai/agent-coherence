# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The liveness and agent-record family of the provisioning script: each
agent's heartbeat, a reclamation record written on one agent's row, and the
forget that removes the records of an agent that has ended, its queued
notices included."""

from __future__ import annotations

from ccs.coordinator.postgres._vocab import SENTINEL_TENANT_ID, _format_functions, _format_tables

_AGENT_TABLES_DDL = """\
-- Heartbeats: when each agent last sent one, in whole seconds of the store's
-- clock, never a caller's. No foreign key: an agent is not an artifact, so a
-- removal leaves its heartbeat; a forget of the agent removes it. The calling
-- role may read this table: it holds no secret, and every read names its
-- tenant.
CREATE TABLE {sch}.heartbeats (
    tenant_id text NOT NULL,
    agent     text NOT NULL,
    last_tick bigint NOT NULL,
    PRIMARY KEY (tenant_id, agent),
    CHECK (tenant_id <> '{sentinel_tenant}')
);"""

_AGENT_FUNCTIONS_DDL = """\
-- Stamp an agent's heartbeat with the store's clock, which is what a sweep
-- compares it with. The caller's tick is ignored. The clock is read once the
-- agent's row is held, so a heartbeat that waited behind another is never
-- stamped earlier than it, and a stamp left ahead of the clock is replaced. A
-- missing agent or tick is refused before anything is written.
CREATE FUNCTION {sch}.record_heartbeat(
    p_tenant_id text,
    p_agent text,
    p_tick bigint
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    IF p_agent IS NULL OR p_tick IS NULL THEN
        RAISE EXCEPTION 'ccs: no agent or tick for a heartbeat'
            USING ERRCODE = '{null_comparand}';
    END IF;
    INSERT INTO heartbeats (tenant_id, agent, last_tick) VALUES (p_tenant_id, p_agent, {store_clock})
        ON CONFLICT (tenant_id, agent) DO UPDATE SET last_tick = {store_clock};
END;
$ccs$;

-- Record a reclamation's trigger on one agent's row, stamped with the store's
-- clock after the artifact's anchor. The caller's tick is ignored. An
-- artifact with no anchor, or an agent with no row on it, changes nothing and
-- raises nothing.
CREATE FUNCTION {sch}.record_last_reclamation(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text,
    p_trigger text,
    p_tick bigint
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    IF p_artifact_id IS NULL OR p_agent IS NULL THEN
        RAISE EXCEPTION 'ccs: no artifact or agent for a reclamation record'
            USING ERRCODE = '{null_comparand}';
    END IF;
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    UPDATE agent_states s SET last_reclaim_trigger = p_trigger, last_reclaim_tick = {store_clock}
        WHERE s.tenant_id = p_tenant_id AND s.artifact_id = p_artifact_id AND s.agent = p_agent;
END;
$ccs$;

-- Forget an agent that has ended, and return how many of its rows went. The
-- artifacts it has rows on are read once, and their anchors are then taken in
-- the order every batch shares, so a grant on any of them either committed
-- before the anchor was taken or waits for this call. The write-holder check
-- follows, in a statement of its own that sees what such a grant committed,
-- over every row of the agent: a MODIFIED or EXCLUSIVE row anywhere refuses
-- the call, which then changes nothing. Otherwise the rows on the anchored
-- artifacts go, except two kinds, which stay, INVALID: one that records a
-- sweep reclaim, and, on an artifact at version 1 with no content recorded,
-- the last one whose read generation is still the owner generation, which
-- record_first_content refuses on.
-- The agent's heartbeat goes, and every notice queued for it, under
-- its notice lock, taken after the anchors as every holder of that lock
-- allows: none waits for an anchor while it holds it. A row on an artifact
-- whose anchor this call did not take, granted after the agent's rows were
-- read, is never touched here: the call leaves a mark, stamped with the
-- store's clock, by which the sweep ends a SHARED one. The later stamp wins.
-- The reserved tenant, which no sweep moves, gets no mark.
CREATE FUNCTION {sch}.forget_agent(
    p_tenant_id text,
    p_agent text
)
RETURNS bigint
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_ids text[];
    v_id text;
    v_anchored text[] := '{{}}';
    v_held text;
    v_removed bigint;
BEGIN
    IF p_agent IS NULL THEN
        RAISE EXCEPTION 'ccs: no agent to forget'
            USING ERRCODE = '{null_comparand}';
    END IF;
    SELECT coalesce(array_agg(s.artifact_id ORDER BY s.artifact_id COLLATE "C"), '{{}}') INTO v_ids
        FROM agent_states s WHERE s.tenant_id = p_tenant_id AND s.agent = p_agent;
    FOREACH v_id IN ARRAY v_ids LOOP
        UPDATE anchor SET forced_writes = forced_writes + 1
            WHERE tenant_id = p_tenant_id AND artifact_id = v_id;
        IF FOUND THEN
            v_anchored := v_anchored || v_id;
        END IF;
    END LOOP;
    SELECT s.artifact_id INTO v_held
        FROM agent_states s
        WHERE s.tenant_id = p_tenant_id AND s.agent = p_agent AND s.state IN {holder_states}
        ORDER BY s.artifact_id COLLATE "C"
        LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'ccs: agent % holds a write grant on artifact %', p_agent, v_held
            USING ERRCODE = '{forget_refused}';
    END IF;
    DELETE FROM agent_states s
        WHERE s.tenant_id = p_tenant_id AND s.agent = p_agent AND s.artifact_id = ANY(v_anchored)
          AND s.last_reclaim_trigger IS NULL
          AND NOT EXISTS (
              SELECT 1 FROM artifacts a
              WHERE a.tenant_id = s.tenant_id AND a.artifact_id = s.artifact_id
                AND a.version = 1 AND coalesce(a.content_hash, '') = ''
                AND a.owner_generation = s.read_generation
                AND NOT EXISTS (
                    SELECT 1 FROM agent_states o
                    WHERE o.tenant_id = a.tenant_id AND o.artifact_id = a.artifact_id
                      AND o.agent <> s.agent AND o.read_generation = a.owner_generation
                )
          );
    GET DIAGNOSTICS v_removed = ROW_COUNT;
    UPDATE agent_states s SET state = 'INVALID'
        WHERE s.tenant_id = p_tenant_id AND s.agent = p_agent AND s.artifact_id = ANY(v_anchored)
          AND s.state <> 'INVALID';
    DELETE FROM heartbeats h WHERE h.tenant_id = p_tenant_id AND h.agent = p_agent;
    {lock_agent_notices}
    DELETE FROM pending_notices n WHERE n.tenant_id = p_tenant_id AND n.agent = p_agent;
    INSERT INTO forgotten_agents AS f (tenant_id, agent, forgotten_at)
        SELECT p_tenant_id, p_agent, {store_clock} WHERE p_tenant_id <> '{sentinel_tenant}'
        ON CONFLICT (tenant_id, agent) DO UPDATE SET forgotten_at = greatest(f.forgotten_at, excluded.forgotten_at);
    RETURN v_removed;
END;
$ccs$;"""


def render_agent_tables(sch: str) -> str:
    return _format_tables(_AGENT_TABLES_DDL, sch)


def render_agent_functions(sch: str) -> str:
    """The heartbeat, the reclamation record and the forget."""
    return _format_functions(_AGENT_FUNCTIONS_DDL, sch, sentinel_tenant=SENTINEL_TENANT_ID)
