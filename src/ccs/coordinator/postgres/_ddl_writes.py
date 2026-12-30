# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The write-grant family of the provisioning script: the function that checks
who may take an artifact for writing and gives it to them, and the function
that commits under that grant."""

from __future__ import annotations

from ccs.coordinator.postgres._vocab import (
    _TRIGGER_MEANINGS,
    GRANT_TRANSITION_FUNCTION,
    _epoch_check,
    _format_functions,
)
from ccs.coordinator.registry_protocol import COMMIT_TRIGGER, INVALIDATION_MARKS, WRITE_TRIGGER
from ccs.core.types import TRANSFER_STATUS_COMPLETED, TRANSFER_STATUS_OVERTAKEN

# Ends every other agent's copy, marked with what it was, and lists each agent
# with the state it had. Both functions below end the readers with it.
_END_COPIES_SQL = """\
ended_agents := '{{}}'; ended_states := '{{}}';
    FOR v_agent, v_state IN
        SELECT s.agent, s.state FROM agent_states s
            WHERE s.tenant_id = p_tenant_id AND s.artifact_id = p_artifact_id
              AND s.agent <> p_agent AND s.state <> 'INVALID'
            ORDER BY s.agent COLLATE "C"
    LOOP
        PERFORM set_agent_transient(p_tenant_id, p_artifact_id, v_agent, {mark_of_state}, 0);
        PERFORM {transition_fn}(p_tenant_id, p_artifact_id, v_agent, 'INVALID', '{trigger}', 0, {means});
        ended_agents := ended_agents || v_agent;
        ended_states := ended_states || v_state;
    END LOOP;"""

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

    {end_copies_for_write}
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
$ccs$;

-- Commit under a write grant: the checks, the new version and what it ends in
-- one call, after a forced write of the artifact's anchor, so nothing else on
-- the artifact lands in between. In this order:
--   * the giver of a live handoff is refused, by the session that gave it
--     ({handed_off}: the successor and the version at transfer);
--   * an agent that does not hold the artifact for writing is refused
--     ({not_held}: the state it has, and the last reclaim of its grant);
--   * a claim behind the owner generation is refused ({stale_read_generation});
--   * a version other than the one the caller read is refused
--     ({version_mismatch}: the version there is), the grant untouched;
--   * the coordinator epoch the caller names is checked as commit_cas checks
--     it, the grant untouched ({epoch_required}, {cas_unissuable} or
--     {epoch_stale}: the store's number);
--   * the next version is written, every other agent's copy goes INVALID and is
--     marked with what it was, and the committer goes MODIFIED, its own mark
--     cleared.
-- Returns the version, the claim and owner generation it decided on, and each
-- agent ended with the state it had. A refusal changes nothing but the
-- anchor's count. Only {epoch_stale} and {epoch_required} are counted as
-- conflicts, in the transaction that refused. A missing artifact is a loud
-- error.
CREATE FUNCTION {sch}.commit_held(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text,
    p_identity text,
    p_expected_version bigint,
    p_content_hash text,
    p_size_tokens bigint,
    p_commit_token text,
    p_epoch_token text,
    p_epoch_required boolean,
    OUT outcome text,
    OUT current_version bigint,
    OUT captured_generation bigint,
    OUT owner_gen bigint,
    OUT successor text,
    OUT version_at_transfer bigint,
    OUT held_state text,
    OUT reclaim_trigger text,
    OUT reclaim_tick bigint,
    OUT ended_agents text[],
    OUT ended_states text[],
    OUT store_epoch bigint
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_name text;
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
    SELECT a.name, a.version, a.owner_generation, t.giver, t.successor, t.version_at_transfer,
           s.state, s.read_generation, s.last_reclaim_trigger, s.last_reclaim_tick
        INTO STRICT v_name, current_version, owner_gen, v_giver, successor, version_at_transfer,
             held_state, captured_generation, reclaim_trigger, reclaim_tick
        FROM artifacts a
        LEFT JOIN transfer_records t
          ON t.tenant_id = a.tenant_id AND t.artifact_id = a.artifact_id
         AND t.version_at_transfer = a.version AND t.status NOT IN {ended_statuses}
        LEFT JOIN agent_states s
          ON s.tenant_id = a.tenant_id AND s.artifact_id = a.artifact_id AND s.agent = p_agent
        WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;
    IF v_giver = p_identity THEN
        outcome := '{handed_off}'; RETURN;
    END IF;
    IF held_state IS NULL OR held_state NOT IN {holder_states} THEN
        outcome := '{not_held}'; RETURN;
    END IF;
    IF captured_generation < owner_gen THEN
        outcome := '{stale_read_generation}'; RETURN;
    END IF;
    -- DISTINCT, so a missing expected version is refused too.
    IF current_version IS DISTINCT FROM p_expected_version THEN
        outcome := '{version_mismatch}'; RETURN;
    END IF;
    {epoch_check}
    IF outcome IN ('{epoch_stale}', '{epoch_required}') THEN
        INSERT INTO conflict_counters AS c (tenant_id, artifact_id, agent, reason, count)
            VALUES (p_tenant_id, p_artifact_id, p_agent, outcome, 1)
            ON CONFLICT (tenant_id, artifact_id, agent, reason) DO UPDATE SET count = c.count + 1;
    END IF;
    IF outcome IS NOT NULL THEN
        RETURN;
    END IF;

    -- Every check has passed under the anchor this call holds, so the persist
    -- is asked for no check of its own.
    current_version := current_version + 1;
    PERFORM {persist_fn}(p_tenant_id, p_artifact_id, NULL, v_name, current_version,
                         p_content_hash, p_size_tokens, p_agent, p_commit_token);
    {end_copies_for_commit}
    SELECT g.outcome INTO STRICT outcome
        FROM {transition_fn}(p_tenant_id, p_artifact_id, p_agent, 'MODIFIED', '{commit}', 0, {commit_means}) g;
    PERFORM clear_agent_transient(p_tenant_id, p_artifact_id, p_agent);
END;
$ccs$;"""


def _mark_of_state() -> str:
    """The mark an ended copy gets, by the state it had, from the map the
    coordinator marks with. No ELSE is needed: only INVALID has no mark, and an
    INVALID copy is not ended."""
    marks = " ".join(f"WHEN '{state.name}' THEN '{mark.name}'" for state, mark in INVALIDATION_MARKS.items())
    return f"CASE v_state {marks} END"


def _means(trigger: str) -> str:
    """What ``trigger`` means, as the transition's flag arguments."""
    return ", ".join(str(trigger in means).lower() for means in _TRIGGER_MEANINGS)


def _end_copies(trigger: str) -> str:
    return _END_COPIES_SQL.format(
        mark_of_state=_mark_of_state(),
        transition_fn=GRANT_TRANSITION_FUNCTION,
        trigger=trigger,
        means=_means(trigger),
    )


def render_write_functions(sch: str) -> str:
    """The call that takes an artifact for writing, and the commit under it."""
    return _format_functions(
        _WRITE_FUNCTIONS_DDL,
        sch,
        end_copies_for_write=_end_copies(WRITE_TRIGGER),
        end_copies_for_commit=_end_copies(COMMIT_TRIGGER),
        epoch_check=_epoch_check(sch, 4),
        write=WRITE_TRIGGER,
        write_means=_means(WRITE_TRIGGER),
        commit=COMMIT_TRIGGER,
        commit_means=_means(COMMIT_TRIGGER),
        completed=TRANSFER_STATUS_COMPLETED,
        overtaken=TRANSFER_STATUS_OVERTAKEN,
    )
