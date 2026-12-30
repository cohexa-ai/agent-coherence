# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The write-grant family of the provisioning script: the one function that
checks who may take an artifact for writing and gives it to them."""

from __future__ import annotations

from ccs.coordinator.postgres._vocab import _TRIGGER_MEANINGS, _format_functions
from ccs.coordinator.registry_protocol import INVALIDATION_MARKS, WRITE_TRIGGER
from ccs.core.types import TRANSFER_STATUS_COMPLETED, TRANSFER_STATUS_OVERTAKEN

_WRITE_FUNCTIONS_DDL = """\
-- Take the artifact for writing: the checks and the grant in one call, after a
-- forced write of its anchor, so no other write or handoff lands in between.
-- In this order:
--   * the giver of a live handoff is refused, by the session that gave it
--     ({handed_off}: the successor and the version at transfer);
--   * when asked to take a free artifact only, one another agent holds for
--     writing is refused ({other_holder}: that agent);
--   * every other agent's copy goes INVALID and is marked with what it was;
--   * the caller goes EXCLUSIVE, and a handoff that was live is labelled
--     completed when its successor writes, overtaken when anyone else does, at
--     the caller's time, as every handoff's times are.
-- Returns the version, and each agent ended with the state it had. A refusal
-- changes nothing but the anchor's count. A missing artifact is a loud error.
CREATE FUNCTION {sch}.acquire_write(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text,
    p_identity text,
    p_if_unheld boolean,
    p_labelled_at double precision,
    OUT outcome text,
    OUT current_version bigint,
    OUT holder text,
    OUT successor text,
    OUT version_at_transfer bigint,
    OUT ended_agents text[],
    OUT ended_states text[]
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_giver text;
    v_agent text;
    v_state text;
BEGIN
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: no anchor row for artifact %', p_artifact_id
            USING ERRCODE = '{missing_artifact}';
    END IF;
    SELECT a.version, t.giver, t.successor, t.version_at_transfer
        INTO STRICT current_version, v_giver, successor, version_at_transfer
        FROM artifacts a
        LEFT JOIN transfer_records t
          ON t.tenant_id = a.tenant_id AND t.artifact_id = a.artifact_id
         AND t.version_at_transfer = a.version AND t.status NOT IN {ended_statuses}
        WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;
    IF v_giver = p_identity THEN
        outcome := '{handed_off}'; RETURN;
    END IF;
    IF p_if_unheld THEN
        SELECT s.agent INTO holder FROM agent_states s
            WHERE s.tenant_id = p_tenant_id AND s.artifact_id = p_artifact_id
              AND s.agent <> p_agent AND s.state IN {holder_states};
        IF FOUND THEN
            outcome := '{other_holder}'; RETURN;
        END IF;
    END IF;

    ended_agents := '{{}}'; ended_states := '{{}}';
    FOR v_agent, v_state IN
        SELECT s.agent, s.state FROM agent_states s
            WHERE s.tenant_id = p_tenant_id AND s.artifact_id = p_artifact_id
              AND s.agent <> p_agent AND s.state <> 'INVALID'
            ORDER BY s.agent COLLATE "C"
    LOOP
        PERFORM set_agent_transient(p_tenant_id, p_artifact_id, v_agent, {mark_of_state}, 0);
        PERFORM {transition_fn}(p_tenant_id, p_artifact_id, v_agent, 'INVALID', '{write}', 0, {write_means});
        ended_agents := ended_agents || v_agent;
        ended_states := ended_states || v_state;
    END LOOP;
    -- No other agent holds the artifact any more, and none can before this call
    -- ends, so the transition does not refuse the grant.
    SELECT g.outcome, g.holder INTO STRICT outcome, holder
        FROM {transition_fn}(p_tenant_id, p_artifact_id, p_agent, 'EXCLUSIVE', '{write}', 0, {write_means}) g;
    PERFORM clear_agent_transient(p_tenant_id, p_artifact_id, p_agent);
    IF successor = p_identity THEN
        PERFORM set_transfer_status(p_tenant_id, p_artifact_id, '{completed}', NULL, p_labelled_at);
    ELSIF successor IS NOT NULL THEN
        PERFORM set_transfer_status(p_tenant_id, p_artifact_id, '{overtaken}', p_identity, p_labelled_at);
    END IF;
END;
$ccs$;"""


def _mark_of_state() -> str:
    """The mark an ended copy gets, by the state it had, from the map the
    coordinator marks with. No ELSE is needed: only INVALID has no mark, and an
    INVALID copy is not ended."""
    marks = " ".join(f"WHEN '{state.name}' THEN '{mark.name}'" for state, mark in INVALIDATION_MARKS.items())
    return f"CASE v_state {marks} END"


def render_write_functions(sch: str) -> str:
    """The call that takes an artifact for writing."""
    return _format_functions(
        _WRITE_FUNCTIONS_DDL,
        sch,
        mark_of_state=_mark_of_state(),
        write=WRITE_TRIGGER,
        write_means=", ".join(str(WRITE_TRIGGER in means).lower() for means in _TRIGGER_MEANINGS),
        completed=TRANSFER_STATUS_COMPLETED,
        overtaken=TRANSFER_STATUS_OVERTAKEN,
    )
