# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The lifecycle family of the provisioning script: registering, resolving and
removing an artifact under its name's lock, what a removal leaves behind, the
last owner generation each removed name reached and every removed id, and the
content a read records for an artifact registered without any."""

from __future__ import annotations

from ccs.coordinator.postgres._vocab import _format_functions, _format_tables, _indented


def _name_lock(name_sql: str) -> str:
    """Take the name's transaction-scoped lock, keyed by tenant and name under
    a prefix of this family's own; a key shared with another family's lock
    only adds a wait. Register, resolve and remove each take it before they
    read or write what the name decides: two resolves of one new name then
    make one row, and a register or resolve waits out a removal of the name
    before it reads where the name's generation stands."""
    return f"PERFORM pg_advisory_xact_lock(hashtextextended('artifact name:' || p_tenant_id || ':' || {name_sql}, 0));"


_LIFECYCLE_TABLES_DDL = """\
-- What a removal leaves behind. The last owner generation each removed name
-- reached: the name registered again, under any id, starts one above it, so
-- a generation pair read before the removal never equals one read after.
-- And every removed id, never registered again, so a session pin or a
-- recorded basis that names it keeps naming a vanished artifact. The calling
-- role can read neither table, and nothing here prunes them.
CREATE TABLE {sch}.removed_names (
    tenant_id             text NOT NULL,
    name                  text NOT NULL,
    last_owner_generation bigint NOT NULL,
    PRIMARY KEY (tenant_id, name),
    CHECK (tenant_id <> '{sentinel_tenant}')
);

CREATE TABLE {sch}.retired_artifact_ids (
    tenant_id   text NOT NULL,
    artifact_id text NOT NULL,
    PRIMARY KEY (tenant_id, artifact_id),
    CHECK (tenant_id <> '{sentinel_tenant}')
);"""


def _start_generation(name_sql: str) -> str:
    """Where a name's owner generation starts, as one value: 0 for a name never
    removed in the tenant, one above the last generation it reached otherwise,
    since the fence admits a claim equal to the owner generation. A registration
    reads it under the name's lock in a statement of its own, so a removal that
    committed while the caller waited is seen. While an artifact lives, no
    removal changes its name's entry, so this is still the generation the
    artifact was registered at."""
    return (
        "(SELECT coalesce(max(r.last_owner_generation) + 1, 0)\n"
        f"    FROM removed_names r WHERE r.tenant_id = p_tenant_id AND r.name = {name_sql})"
    )


# The new artifact row, stamped with the server's clock: transfer-record
# eviction ages from it.
_INSERT_ARTIFACT_SQL = """\
INSERT INTO artifacts (tenant_id, artifact_id, name, version, owner_generation, content_hash, size_tokens,
                       updated_at)
    VALUES (p_tenant_id, {artifact}, p_name, {version}, v_generation, p_content_hash, {size_tokens}, now());"""

_LIFECYCLE_FUNCTIONS_DDL = """\
-- Register an artifact at the version given, under an id and a name no live
-- artifact has, at the owner generation its name continues from. The anchor
-- comes first: a live anchor means the id is registered, and one a removal
-- in flight still holds is waited out. Then the name's lock, and only then,
-- in statements of their own, the refusals: an id that was removed, or a name
-- a live artifact has. A refusal writes nothing.
CREATE FUNCTION {sch}.register_artifact(
    p_tenant_id text,
    p_artifact_id text,
    p_name text,
    p_version bigint,
    p_content_hash text,
    p_size_tokens bigint
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_generation bigint;
BEGIN
    IF p_artifact_id IS NULL OR p_name IS NULL OR p_version IS NULL THEN
        RAISE EXCEPTION 'ccs: no id, name or version to register'
            USING ERRCODE = '{null_comparand}';
    END IF;
    INSERT INTO anchor (tenant_id, artifact_id) VALUES (p_tenant_id, p_artifact_id)
        ON CONFLICT (tenant_id, artifact_id) DO NOTHING;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: artifact % is registered already', p_artifact_id
            USING ERRCODE = '{registration_refused}';
    END IF;
    {lock_name}
    IF EXISTS (
        SELECT 1 FROM retired_artifact_ids r WHERE r.tenant_id = p_tenant_id AND r.artifact_id = p_artifact_id
    ) THEN
        RAISE EXCEPTION 'ccs: artifact % was removed and is never registered again', p_artifact_id
            USING ERRCODE = '{registration_refused}';
    END IF;
    IF EXISTS (SELECT 1 FROM artifacts a WHERE a.tenant_id = p_tenant_id AND a.name = p_name) THEN
        RAISE EXCEPTION 'ccs: the name % is registered already', p_name
            USING ERRCODE = '{registration_refused}';
    END IF;
    v_generation := {start_generation};
    {insert_registered}
END;
$ccs$;

-- Remove an artifact. Its anchor goes first: every writer of the artifact
-- takes the anchor before any row, so a writer either finished before this
-- call or finds the artifact missing, a basis commit waiting on the anchor
-- reads the artifact as vanished, and no writer holding the anchor waits on
-- a row this call holds. An id with no anchor is a silent no-op. Then, under
-- the name's lock, the agent rows, the commit tokens and the artifact row go,
-- and the transfer record with it; the name keeps the greater of its
-- recorded generation and the one it reached, and the id is retired. Session
-- pins and checkpoint members that name the artifact stay.
CREATE FUNCTION {sch}.remove_artifact(
    p_tenant_id text,
    p_artifact_id text
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_name text;
    v_generation bigint;
BEGIN
    IF p_artifact_id IS NULL THEN
        RAISE EXCEPTION 'ccs: no id to remove'
            USING ERRCODE = '{null_comparand}';
    END IF;
    DELETE FROM anchor n WHERE n.tenant_id = p_tenant_id AND n.artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    SELECT a.name, a.owner_generation INTO v_name, v_generation
        FROM artifacts a WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;
    {lock_removed_name}
    DELETE FROM agent_states s WHERE s.tenant_id = p_tenant_id AND s.artifact_id = p_artifact_id;
    DELETE FROM commit_tokens t WHERE t.tenant_id = p_tenant_id AND t.artifact_id = p_artifact_id;
    DELETE FROM artifacts a WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;
    INSERT INTO removed_names AS r (tenant_id, name, last_owner_generation)
        SELECT p_tenant_id, v_name, v_generation WHERE v_name IS NOT NULL
        ON CONFLICT (tenant_id, name) DO UPDATE
            SET last_owner_generation = greatest(r.last_owner_generation, excluded.last_owner_generation);
    INSERT INTO retired_artifact_ids (tenant_id, artifact_id) VALUES (p_tenant_id, p_artifact_id)
        ON CONFLICT (tenant_id, artifact_id) DO NOTHING;
END;
$ccs$;

-- Return the id of the live artifact a name has, or register the name under
-- the new id the caller minted, at version 1 and the owner generation the
-- name continues from. The name's lock comes first, so two resolves of one
-- new name make one row, the later returning the earlier's id, and a resolve
-- waits out a removal of the name. An artifact is live when its anchor is,
-- as for every other function, so the reserved sentinel's name is never
-- found.
CREATE FUNCTION {sch}.resolve_or_register(
    p_tenant_id text,
    p_new_artifact_id text,
    p_name text,
    p_content_hash text
)
RETURNS text
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_found text;
    v_generation bigint;
BEGIN
    IF p_new_artifact_id IS NULL OR p_name IS NULL THEN
        RAISE EXCEPTION 'ccs: no id or name to resolve'
            USING ERRCODE = '{null_comparand}';
    END IF;
    {lock_name}
    SELECT a.artifact_id INTO v_found
        FROM artifacts a
        JOIN anchor n ON n.tenant_id = a.tenant_id AND n.artifact_id = a.artifact_id
        WHERE a.tenant_id = p_tenant_id AND a.name = p_name;
    IF FOUND THEN
        RETURN v_found;
    END IF;
    INSERT INTO anchor (tenant_id, artifact_id) VALUES (p_tenant_id, p_new_artifact_id);
    v_generation := {start_generation};
    {insert_resolved}
    RETURN p_new_artifact_id;
END;
$ccs$;

-- Record the content of an artifact that has none, from a read, and return
-- whether this call did. The anchor comes first, as for every writer, so a
-- claim, a commit or a removal in flight is waited out and then seen. An owner
-- generation past the one the artifact was registered at means that a write
-- claim was reclaimed, released or handed off since. A read_generation is set
-- on every agent that holds a claim, and stays when a take-over cut off
-- half-way ends it without moving the owner generation. Either may have left
-- part of an edit on disk. The last writer and the update time stay, since
-- nobody wrote the artifact.
CREATE FUNCTION {sch}.record_first_content(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text,
    p_content_hash text
)
RETURNS boolean
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    IF p_artifact_id IS NULL OR p_agent IS NULL OR p_content_hash IS NULL THEN
        RAISE EXCEPTION 'ccs: no id, reader or hash for a first content'
            USING ERRCODE = '{null_comparand}';
    END IF;
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    UPDATE artifacts a SET content_hash = p_content_hash
        WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id
          AND a.version = 1 AND coalesce(a.content_hash, '') = ''
          AND a.owner_generation = {registered_generation}
          AND EXISTS (
              SELECT 1 FROM agent_states s
              WHERE s.tenant_id = a.tenant_id AND s.artifact_id = a.artifact_id
                AND s.agent = p_agent AND s.state = 'SHARED'
          )
          AND NOT EXISTS (
              SELECT 1 FROM agent_states s
              WHERE s.tenant_id = a.tenant_id AND s.artifact_id = a.artifact_id AND s.read_generation IS NOT NULL
          );
    RETURN FOUND;
END;
$ccs$;"""


def _insert_artifact(artifact: str, version: str, size_tokens: str) -> str:
    """The new artifact row for the caller's id, version and size."""
    sql = _INSERT_ARTIFACT_SQL.format(artifact=artifact, version=version, size_tokens=size_tokens)
    return _indented(sql, 4)


def render_lifecycle_tables(sch: str) -> str:
    return _format_tables(_LIFECYCLE_TABLES_DDL, sch)


def render_lifecycle_functions(sch: str) -> str:
    """Register, remove, resolve and the first content."""
    return _format_functions(
        _LIFECYCLE_FUNCTIONS_DDL,
        sch,
        lock_name=_name_lock("p_name"),
        lock_removed_name=_name_lock("v_name"),
        start_generation=_indented(_start_generation("p_name"), 4),
        registered_generation=_indented(_start_generation("a.name"), 10),
        insert_registered=_insert_artifact("p_artifact_id", "p_version", "p_size_tokens"),
        insert_resolved=_insert_artifact("p_new_artifact_id", "1", "NULL"),
    )
