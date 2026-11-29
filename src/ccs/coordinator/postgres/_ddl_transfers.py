# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The transfer family of the provisioning script: one transfer record per
artifact and the index its successor lookup reads, and the functions that read
what a transfer decides on, apply its decision under the paths' anchors,
relabel a record and evict old ones."""

from __future__ import annotations

from ccs.coordinator.postgres._vocab import _format_functions, _format_tables

_TRANSFER_TABLES_DDL = """\
-- One transfer record per artifact: the current handoff of that path, gone
-- with its artifact. Liveness is never stored; a reader joins the artifact's
-- version. The cause carries no CHECK: it is add-only, so a row a later build
-- wrote must still read here.
CREATE TABLE {sch}.transfer_records (
    tenant_id            text NOT NULL,
    artifact_id          text NOT NULL,
    giver                text NOT NULL,
    holder               text NOT NULL,
    successor            text NOT NULL,
    version_at_transfer  bigint NOT NULL,
    hold_shape           text NOT NULL,
    cause                text NOT NULL,
    superseded_successor text,
    status               text NOT NULL,
    counterparty         text,
    created_at           double precision NOT NULL,
    updated_at           double precision NOT NULL,
    PRIMARY KEY (tenant_id, artifact_id),
    FOREIGN KEY (tenant_id, artifact_id) REFERENCES {sch}.artifacts ON DELETE CASCADE,
    CHECK (tenant_id <> '{sentinel_tenant}')
);

-- A transfer counts a successor that holds a grant row on any artifact as
-- known; this index serves that lookup.
CREATE INDEX agent_states_by_agent ON {sch}.agent_states (tenant_id, agent);"""

_TRANSFER_FUNCTIONS_DDL = """\
-- What a transfer decides on, one entry per requested path in request order:
-- the artifact's version (NULL when it has no anchor), its transfer record,
-- the presented holder's state, and whether another agent holds the path for
-- writing; and whether the successor is known: it has a principal bound in
-- the tenant, or holds a grant row on any artifact there. The binding decides
-- from this document and the apply below checks it again under the anchors,
-- so a principal bound in between makes the apply decide again.
CREATE FUNCTION {sch}.transfer_paths(
    p_tenant_id text,
    p_artifact_ids text[],
    p_holders text[],
    p_successor text
)
RETURNS jsonb
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
    SELECT jsonb_build_object(
        'known', EXISTS (SELECT 1 FROM caller_principals c WHERE c.tenant_id = p_tenant_id AND c.identity = p_successor)
                 OR EXISTS (SELECT 1 FROM agent_states k WHERE k.tenant_id = p_tenant_id AND k.agent = p_successor),
        'paths', coalesce(jsonb_agg(jsonb_build_object(
            'version', a.version,
            'record', CASE WHEN t.artifact_id IS NULL THEN NULL ELSE to_jsonb(t) - 'tenant_id' END,
            'holder_state', h.state,
            'other_write_holder', EXISTS (
                SELECT 1 FROM agent_states o
                WHERE o.tenant_id = p_tenant_id AND o.artifact_id = w.id AND o.agent <> w.holder
                  AND o.state IN {holder_states}
            )
        ) ORDER BY w.ord), '[]'::jsonb)
    )
    FROM unnest(p_artifact_ids, p_holders) WITH ORDINALITY AS w(id, holder, ord)
    LEFT JOIN anchor n ON n.tenant_id = p_tenant_id AND n.artifact_id = w.id
    LEFT JOIN artifacts a ON n.artifact_id IS NOT NULL AND a.tenant_id = p_tenant_id AND a.artifact_id = w.id
    LEFT JOIN transfer_records t
      ON a.artifact_id IS NOT NULL AND t.tenant_id = p_tenant_id AND t.artifact_id = w.id
    LEFT JOIN agent_states h
      ON a.artifact_id IS NOT NULL AND h.tenant_id = p_tenant_id AND h.artifact_id = w.id AND h.agent = w.holder
$ccs$;

-- Apply a transfer the binding decided, only while the paths are as it saw
-- them. Every path's anchor takes a forced write first, in one shared order,
-- and a path with no anchor is skipped; the paths are then read again in a
-- fresh statement. If that read differs from the one decided on, nothing is
-- written and the fresh read comes back for a new decision. Otherwise every
-- record is upserted and every moved holder goes INVALID through the grant
-- transition, under the handoff trigger. A write or move outside the
-- request's paths is refused.
CREATE FUNCTION {sch}.transfer_grants(
    p_tenant_id text,
    p_artifact_ids text[],
    p_holders text[],
    p_successor text,
    p_seen jsonb,
    p_writes jsonb,
    p_moves text[],
    p_tick bigint,
    p_bumps_epoch boolean,
    OUT outcome text,
    OUT views text
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_id text;
    v_fresh jsonb;
BEGIN
    IF EXISTS (SELECT 1 FROM jsonb_array_elements(p_writes) r WHERE NOT (r->>'artifact_id' = ANY(p_artifact_ids)))
       OR EXISTS (SELECT 1 FROM unnest(p_moves) m(id) WHERE NOT (m.id = ANY(p_artifact_ids))) THEN
        RAISE EXCEPTION 'ccs: a transfer writes a path the request does not name'
            USING ERRCODE = '{outside_request}';
    END IF;
    FOR v_id IN SELECT u.id FROM unnest(p_artifact_ids) u(id) ORDER BY u.id COLLATE "C" LOOP
        UPDATE anchor SET forced_writes = forced_writes + 1
            WHERE tenant_id = p_tenant_id AND artifact_id = v_id;
    END LOOP;
    v_fresh := transfer_paths(p_tenant_id, p_artifact_ids, p_holders, p_successor);
    IF v_fresh IS DISTINCT FROM p_seen THEN
        outcome := '{moved}'; views := v_fresh::text; RETURN;
    END IF;
    INSERT INTO transfer_records AS t (tenant_id, artifact_id, giver, holder, successor, version_at_transfer,
                                       hold_shape, cause, superseded_successor, status, counterparty,
                                       created_at, updated_at)
        SELECT p_tenant_id, r.artifact_id, r.giver, r.holder, r.successor, r.version_at_transfer, r.hold_shape,
               r.cause, r.superseded_successor, r.status, r.counterparty, r.created_at, r.updated_at
        FROM jsonb_populate_recordset(NULL::transfer_records, p_writes) r
        ON CONFLICT (tenant_id, artifact_id) DO UPDATE
            SET giver = excluded.giver, holder = excluded.holder, successor = excluded.successor,
                version_at_transfer = excluded.version_at_transfer, hold_shape = excluded.hold_shape,
                cause = excluded.cause, superseded_successor = excluded.superseded_successor,
                status = excluded.status, counterparty = excluded.counterparty,
                created_at = excluded.created_at, updated_at = excluded.updated_at;
    PERFORM {transition_fn}(p_tenant_id, m.id, p_holders[array_position(p_artifact_ids, m.id)], 'INVALID',
                            '{handoff}', p_tick, p_bumps_epoch, false, false, false, true)
        FROM unnest(p_moves) m(id);
    outcome := '{win}';
END;
$ccs$;

-- Relabel a path's record, after the path's anchor, so a label never changes
-- between a transfer's decision and its write. Returns whether a record was
-- there to relabel.
CREATE FUNCTION {sch}.set_transfer_status(
    p_tenant_id text,
    p_artifact_id text,
    p_status text,
    p_counterparty text,
    p_updated_at double precision
)
RETURNS boolean
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    UPDATE transfer_records t SET status = p_status, counterparty = p_counterparty, updated_at = p_updated_at
        WHERE t.tenant_id = p_tenant_id AND t.artifact_id = p_artifact_id;
    RETURN FOUND;
END;
$ccs$;

-- Delete every record that is not live and is older than the cutoff, aged
-- from the later of its own update and its artifact's. A record is live while
-- its artifact's version equals the version at transfer and its status is not
-- one that ends it. Returns how many went.
CREATE FUNCTION {sch}.evict_transfer_records(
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
    DELETE FROM transfer_records t USING artifacts a
        WHERE t.tenant_id = p_tenant_id AND a.tenant_id = t.tenant_id AND a.artifact_id = t.artifact_id
          AND NOT (a.version = t.version_at_transfer AND t.status NOT IN {ended_statuses})
          AND greatest(t.updated_at, extract(epoch FROM a.updated_at)::double precision) < p_cutoff;
    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END;
$ccs$;"""


def render_transfer_tables(sch: str) -> str:
    return _format_tables(_TRANSFER_TABLES_DDL, sch)


def render_transfer_functions(sch: str) -> str:
    return _format_functions(_TRANSFER_FUNCTIONS_DDL, sch)
