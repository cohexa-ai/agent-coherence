# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The sweep family of the provisioning script: the marks of forgotten agents,
the read that lists the pairs a sweep would act on, and the call that judges
one pair again under its artifact's anchor and moves it.

Both functions judge with the same rendered expression, so a pair is never
listed by one rule and judged by another. It compares the store's own stamps
with the store's clock at the start of the call, never with an instant a
caller sent."""

from __future__ import annotations

from ccs.coordinator.postgres._vocab import (
    _CALL_START_SQL,
    _FORGET_HORIZON_SEC,
    _HOLDER_STATES_SQL,
    NULL_COMPARAND_SQLSTATE,
    _format_functions,
    _format_tables,
    _indented,
    _sweep_trigger_rows,
)
from ccs.coordinator.registry_protocol import FORGOTTEN_TRIGGER, SWEEP_NO_GRANT_TIME

_LIVENESS_TABLES_DDL = """\
-- Forgotten agents: when each agent's records were last forgotten, by the
-- store's clock, so a sweep can end a SHARED grant that landed while the
-- forget ran. No foreign key: an agent is not an artifact. The calling role
-- cannot read this table.
CREATE TABLE IF NOT EXISTS {sch}.forgotten_agents (
    tenant_id    text NOT NULL,
    agent        text NOT NULL,
    forgotten_at bigint NOT NULL,
    PRIMARY KEY (tenant_id, agent),
    CHECK (tenant_id <> '{sentinel_tenant}')
);"""

# The pair's rows, joined for the judgement below.
_JUDGED_ROWS_SQL = """\
FROM agent_states s
LEFT JOIN heartbeats h ON h.tenant_id = s.tenant_id AND h.agent = s.agent
LEFT JOIN forgotten_agents f ON f.tenant_id = s.tenant_id AND f.agent = s.agent"""

# What a sweep would do with one pair, or NULL to leave it. A pair in a
# transient state is judged by that alone. A missing heartbeat is a stale one.
# A write grant with no grant time cannot be judged by its age, so it is
# reported, not reclaimed. A SHARED copy is due only when its agent was
# forgotten, never for its age or for a heartbeat its agent does not send.
_VERDICT_SQL = f"""\
CASE WHEN s.transient_state IS NOT NULL THEN
         CASE WHEN {_CALL_START_SQL} - s.transient_tick >= p_transient_sec THEN 'timeout' END
     WHEN s.state IN {_HOLDER_STATES_SQL} THEN
         CASE WHEN h.last_tick IS NULL OR {_CALL_START_SQL} - h.last_tick >= p_heartbeat_sec
                  THEN 'reclaim_heartbeat'
              WHEN s.granted_at_tick IS NULL THEN '{SWEEP_NO_GRANT_TIME}'
              WHEN {_CALL_START_SQL} - s.granted_at_tick >= p_max_hold_sec THEN 'reclaim_max_hold' END
     WHEN s.state = 'SHARED' AND f.agent IS NOT NULL THEN '{FORGOTTEN_TRIGGER}'
     END"""

# The marks nothing needs any more. A mark outlives its horizon while its agent
# holds a SHARED copy, which the sweep will end; a pair in a transient state,
# which can become one; or a write grant taken by the horizon, or at a time
# nobody recorded, which a peer's read can turn into one.
_DROP_SPENT_MARKS_SQL = f"""\
DELETE FROM forgotten_agents f
    WHERE f.tenant_id = p_tenant_id
      AND {_CALL_START_SQL} - f.forgotten_at >= {_FORGET_HORIZON_SEC}
      AND NOT EXISTS (
          SELECT 1 FROM agent_states s
          WHERE s.tenant_id = f.tenant_id AND s.agent = f.agent
            AND (s.state = 'SHARED' OR s.transient_state IS NOT NULL
                 OR (s.state IN {_HOLDER_STATES_SQL}
                     AND (s.granted_at_tick IS NULL
                          OR s.granted_at_tick <= f.forgotten_at + {_FORGET_HORIZON_SEC})))
      );"""

# NaN sorts above infinity, so the upper bound refuses both.
_CHECK_THRESHOLDS_SQL = f"""\
IF NOT coalesce(p_transient_sec >= 1 AND p_transient_sec < 'Infinity'
                AND p_heartbeat_sec >= 1 AND p_heartbeat_sec < 'Infinity'
                AND p_max_hold_sec >= 1 AND p_max_hold_sec < 'Infinity', false) THEN
    RAISE EXCEPTION 'ccs: a sweep threshold is missing, not finite or below 1 second'
        USING ERRCODE = '{NULL_COMPARAND_SQLSTATE}';
END IF;"""

_LIVENESS_FUNCTIONS_DDL = """\
-- The pairs a sweep would act on, in the order every batch shares. A pair is
-- judged again before it is moved, so a listed pair may be left alone. The
-- thresholds are seconds; a missing one, one that is not finite or one below
-- 1 is refused. It first drops each mark of a forgotten agent that is past its
-- horizon and that no row of the agent still needs.
CREATE FUNCTION {sch}.sweep_candidates(
    p_tenant_id text,
    p_transient_sec double precision,
    p_heartbeat_sec double precision,
    p_max_hold_sec double precision
)
RETURNS TABLE (artifact_id text, agent text)
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    {check_thresholds}
    {drop_spent_marks}
    RETURN QUERY
        SELECT s.artifact_id, s.agent
        {judged_rows}
        WHERE s.tenant_id = p_tenant_id
          AND {listed_verdict} IS NOT NULL
        ORDER BY s.artifact_id COLLATE "C", s.agent COLLATE "C";
END;
$ccs$;

-- Judge one pair under its artifact's anchor and move it to INVALID when it
-- is due, the owner generation and the state in one transaction. The pair is
-- read after the wait for the anchor, so a grant, a release or a heartbeat
-- that landed during the wait is seen; it is judged by the clock at the start
-- of the call, so the wait itself never makes a stamp look old. Returns the
-- trigger it moved the pair under, '{no_grant_time}' for a write grant with
-- no grant time, which it leaves as it is, or NULL when it left the pair
-- alone, as it does for an artifact with no anchor. Thresholds as for
-- sweep_candidates.
CREATE FUNCTION {sch}.sweep_pair(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text,
    p_transient_sec double precision,
    p_heartbeat_sec double precision,
    p_max_hold_sec double precision
)
RETURNS text
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_verdict text;
BEGIN
    {check_thresholds}
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RETURN NULL;
    END IF;
    SELECT {judged_verdict}
        INTO v_verdict
        {judged_rows}
        WHERE s.tenant_id = p_tenant_id AND s.artifact_id = p_artifact_id AND s.agent = p_agent;
    -- What each trigger means, from the registry's own trigger sets. A verdict
    -- that is no trigger matches no row, so it moves nothing. The transition
    -- stamps the store's clock itself, so the tick it is sent is a bare 0.
    PERFORM {transition_fn}(p_tenant_id, p_artifact_id, p_agent, 'INVALID', t.trigger, 0,
                            t.bumps_epoch, t.reclaims, t.captures_claim, false, true)
        FROM (VALUES
            {sweep_triggers}
        ) AS t(trigger, bumps_epoch, reclaims, captures_claim)
        WHERE t.trigger = v_verdict;
    IF v_verdict = 'timeout' THEN
        UPDATE agent_states s SET transient_state = NULL, transient_tick = NULL
            WHERE s.tenant_id = p_tenant_id AND s.artifact_id = p_artifact_id AND s.agent = p_agent;
    END IF;
    RETURN v_verdict;
END;
$ccs$;"""


def render_liveness_tables(sch: str) -> str:
    return _format_tables(_LIVENESS_TABLES_DDL, sch)


def render_liveness_functions(sch: str) -> str:
    """The candidate read and the call that judges and moves one pair."""
    return _format_functions(
        _LIVENESS_FUNCTIONS_DDL,
        sch,
        check_thresholds=_indented(_CHECK_THRESHOLDS_SQL, 4),
        drop_spent_marks=_indented(_DROP_SPENT_MARKS_SQL, 4),
        judged_rows=_indented(_JUDGED_ROWS_SQL, 8),
        judged_verdict=_indented(_VERDICT_SQL, 11),
        listed_verdict=_indented(_VERDICT_SQL, 14),
        no_grant_time=SWEEP_NO_GRANT_TIME,
        sweep_triggers=_sweep_trigger_rows(12),
    )
