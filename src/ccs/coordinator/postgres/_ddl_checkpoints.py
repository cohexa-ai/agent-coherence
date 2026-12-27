# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The checkpoint family of the provisioning script: a workspace
checkpoint's header and members, and the functions that write the manifest,
its restore labels, its pin refcount and its registration claim."""

from __future__ import annotations

from ccs.coordinator.postgres._vocab import _format_functions, _format_tables

_CHECKPOINT_TABLES_DDL = """\
-- A workspace checkpoint's manifest: one header row and one row per member,
-- written together by create_checkpoint. Members carry a version token and a
-- fingerprint, never bytes. A member's artifact id has no foreign key: a
-- member may name no coordinator artifact, and removing one later must not
-- erase the manifest's history. Members go with their header.
CREATE TABLE {sch}.workspace_checkpoints (
    tenant_id          text NOT NULL,
    checkpoint_id      text NOT NULL,
    name               text NOT NULL,
    owner              text NOT NULL,
    created_at         double precision NOT NULL,
    created_at_tick    bigint NOT NULL,
    window_min         double precision NOT NULL,
    window_max         double precision NOT NULL,
    restore_status     text NOT NULL DEFAULT 'none',
    restore_updated_at double precision,
    pin_refcount       bigint NOT NULL DEFAULT 0,
    receiver           text,
    registered_by      text,
    PRIMARY KEY (tenant_id, checkpoint_id),
    CHECK (tenant_id <> '{sentinel_tenant}'),
    CHECK (pin_refcount >= 0)
);
CREATE INDEX workspace_checkpoints_by_name ON {sch}.workspace_checkpoints (tenant_id, name);

CREATE TABLE {sch}.workspace_checkpoint_members (
    tenant_id           text NOT NULL,
    checkpoint_id       text NOT NULL,
    member_path         text NOT NULL,
    artifact_id         text,
    native_token        text,
    fingerprint         text,
    captured_at         double precision NOT NULL,
    absent              boolean NOT NULL DEFAULT false,
    dirty_during_window boolean NOT NULL DEFAULT false,
    arbitration_tier    text NOT NULL,
    restore_tier        text NOT NULL,
    pin_state           text NOT NULL DEFAULT 'unpinned',
    restore_outcome     text,
    deleted_at_restore  double precision,
    PRIMARY KEY (tenant_id, checkpoint_id, member_path),
    FOREIGN KEY (tenant_id, checkpoint_id) REFERENCES {sch}.workspace_checkpoints ON DELETE CASCADE,
    CHECK (tenant_id <> '{sentinel_tenant}')
);"""

_CHECKPOINT_FUNCTIONS_DDL = """\
-- Write a checkpoint's header and every member, all or none. Both arrive as
-- jsonb and are read through the tables' own row types. A duplicate id or
-- member path refuses the whole manifest.
CREATE FUNCTION {sch}.create_checkpoint(
    p_tenant_id text,
    p_header jsonb,
    p_members jsonb
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    INSERT INTO workspace_checkpoints (tenant_id, checkpoint_id, name, owner, created_at, created_at_tick,
                                       window_min, window_max, restore_status, restore_updated_at,
                                       pin_refcount, receiver)
        SELECT p_tenant_id, h.checkpoint_id, h.name, h.owner, h.created_at, h.created_at_tick,
               h.window_min, h.window_max, h.restore_status, h.restore_updated_at, h.pin_refcount, h.receiver
        FROM jsonb_populate_record(NULL::workspace_checkpoints, p_header) h;
    INSERT INTO workspace_checkpoint_members (tenant_id, checkpoint_id, member_path, artifact_id, native_token,
                                              fingerprint, captured_at, absent, dirty_during_window,
                                              arbitration_tier, restore_tier, pin_state, restore_outcome,
                                              deleted_at_restore)
        SELECT p_tenant_id, p_header->>'checkpoint_id', m.member_path, m.artifact_id, m.native_token,
               m.fingerprint, m.captured_at, m.absent, m.dirty_during_window, m.arbitration_tier,
               m.restore_tier, m.pin_state, m.restore_outcome, m.deleted_at_restore
        FROM jsonb_populate_recordset(NULL::workspace_checkpoint_members, p_members) m;
EXCEPTION WHEN unique_violation THEN
    RAISE EXCEPTION 'ccs: duplicate checkpoint or member path'
        USING ERRCODE = '{duplicate_checkpoint}';
END;
$ccs$;

-- A checkpoint's restore labels, each one statement that reports whether a
-- row matched.
CREATE FUNCTION {sch}.set_checkpoint_restore_status(
    p_tenant_id text,
    p_checkpoint_id text,
    p_status text,
    p_updated_at double precision
)
RETURNS boolean
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    UPDATE workspace_checkpoints c SET restore_status = p_status, restore_updated_at = p_updated_at
        WHERE c.tenant_id = p_tenant_id AND c.checkpoint_id = p_checkpoint_id;
    RETURN FOUND;
END;
$ccs$;

CREATE FUNCTION {sch}.set_checkpoint_member_restore(
    p_tenant_id text,
    p_checkpoint_id text,
    p_member_path text,
    p_restore_outcome text,
    p_deleted_at_restore double precision
)
RETURNS boolean
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    UPDATE workspace_checkpoint_members m
        SET restore_outcome = p_restore_outcome, deleted_at_restore = p_deleted_at_restore
        WHERE m.tenant_id = p_tenant_id AND m.checkpoint_id = p_checkpoint_id AND m.member_path = p_member_path;
    RETURN FOUND;
END;
$ccs$;

-- A member's pin state; a NULL restore tier leaves the tier as it was.
CREATE FUNCTION {sch}.set_checkpoint_member_pin(
    p_tenant_id text,
    p_checkpoint_id text,
    p_member_path text,
    p_pin_state text,
    p_restore_tier text
)
RETURNS boolean
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    UPDATE workspace_checkpoint_members m
        SET pin_state = p_pin_state, restore_tier = coalesce(p_restore_tier, m.restore_tier)
        WHERE m.tenant_id = p_tenant_id AND m.checkpoint_id = p_checkpoint_id AND m.member_path = p_member_path;
    RETURN FOUND;
END;
$ccs$;

-- Add a delta to a checkpoint's pin refcount under its row lock. Returns win
-- with the new count, missing, or negative with the count left unchanged.
CREATE FUNCTION {sch}.adjust_checkpoint_pin_refcount(
    p_tenant_id text,
    p_checkpoint_id text,
    p_delta bigint,
    OUT outcome text,
    OUT current_count bigint
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    SELECT c.pin_refcount INTO current_count FROM workspace_checkpoints c
        WHERE c.tenant_id = p_tenant_id AND c.checkpoint_id = p_checkpoint_id
        FOR UPDATE;
    IF NOT FOUND THEN
        outcome := '{missing}'; RETURN;
    END IF;
    IF current_count + p_delta < 0 THEN
        outcome := '{negative}'; RETURN;
    END IF;
    UPDATE workspace_checkpoints c SET pin_refcount = c.pin_refcount + p_delta
        WHERE c.tenant_id = p_tenant_id AND c.checkpoint_id = p_checkpoint_id
        RETURNING c.pin_refcount INTO current_count;
    outcome := '{win}';
END;
$ccs$;

-- First claim wins: one conditional update sets the holder only where none is
-- set. When it matches nothing, a fresh statement reads the holder that won,
-- or NULL when the checkpoint does not exist.
CREATE FUNCTION {sch}.claim_checkpoint_registration(
    p_tenant_id text,
    p_checkpoint_id text,
    p_controller text,
    OUT holder text,
    OUT newly_claimed boolean
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    UPDATE workspace_checkpoints c SET registered_by = p_controller
        WHERE c.tenant_id = p_tenant_id AND c.checkpoint_id = p_checkpoint_id AND c.registered_by IS NULL
        RETURNING c.registered_by INTO holder;
    newly_claimed := FOUND;
    IF NOT newly_claimed THEN
        SELECT c.registered_by INTO holder FROM workspace_checkpoints c
            WHERE c.tenant_id = p_tenant_id AND c.checkpoint_id = p_checkpoint_id;
    END IF;
END;
$ccs$;"""


def render_checkpoint_tables(sch: str) -> str:
    return _format_tables(_CHECKPOINT_TABLES_DDL, sch)


def render_checkpoint_functions(sch: str) -> str:
    return _format_functions(_CHECKPOINT_FUNCTIONS_DDL, sch)
