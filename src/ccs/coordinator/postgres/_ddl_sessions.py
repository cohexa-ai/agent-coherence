# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The session family of the provisioning script: the pinned cuts and owner
rows, keyed by the SHA-256 of a session's token, and the functions that
capture, read, list and release them under the session's lock."""

from __future__ import annotations

from ccs.coordinator.postgres._vocab import _format_functions, _format_tables

# A session key is a SHA-256 digest in lowercase hex; its reap handle is the
# SHA-256 of the key's 32 bytes. Both are rendered into the session tables.
_KEY_IS_DIGEST_SQL = "session_key ~ '^[0-9a-f]{64}$'"


def _handle_of(key_sql: str) -> str:
    """The reap handle of the session key ``key_sql`` evaluates to."""
    return f"encode(sha256(decode({key_sql}, 'hex')), 'hex')"


def _session_lock(handle_sql: str) -> str:
    """Take the session's transaction-scoped lock, keyed by tenant and reap
    handle. A capture and a release both take it before touching the
    session's rows: a capture that committed between a release's two deletes
    would leave pins with no owner row, and the sweep lists sessions only by
    their owner rows."""
    return f"PERFORM pg_advisory_xact_lock(hashtextextended(p_tenant_id || ':' || {handle_sql}, 0));"


_REAP_HANDLE_SQL = f"GENERATED ALWAYS AS ({_handle_of('session_key')}) STORED"

_SESSION_TABLES_DDL = """\
-- A session's pinned cut: one row per artifact it read, written together
-- with the session's owner binding below. Neither table admits the reserved
-- tenant: a capture of nothing finds no missing artifact there, so only these
-- checks keep it from writing an owner row under the sentinel's tenant.
-- A session is keyed by the SHA-256 of its token, which the binding computes,
-- so no token reaches the store; anything but a digest is refused. The key
-- reads a session's rows. The reap handle, the SHA-256 of the key, is all the
-- enumeration lists: it releases a session but reads nothing.
CREATE TABLE {sch}.session_pins (
    tenant_id     text NOT NULL,
    session_key   text NOT NULL,
    artifact_id   text NOT NULL,
    version       bigint NOT NULL,
    reap_handle   text NOT NULL {reap_handle},
    PRIMARY KEY (tenant_id, session_key, artifact_id),
    CHECK (tenant_id <> '{sentinel_tenant}'),
    CHECK ({key_is_digest})
);
CREATE INDEX session_pins_by_handle ON {sch}.session_pins (tenant_id, reap_handle);

CREATE TABLE {sch}.session_meta (
    tenant_id       text NOT NULL,
    session_key     text NOT NULL,
    owner           text NOT NULL,
    created_at_tick bigint NOT NULL,
    reap_handle     text NOT NULL {reap_handle},
    PRIMARY KEY (tenant_id, session_key),
    CHECK (tenant_id <> '{sentinel_tenant}'),
    CHECK ({key_is_digest})
);
CREATE INDEX session_meta_by_handle ON {sch}.session_meta (tenant_id, reap_handle);"""

_SESSION_FUNCTIONS_DDL = """\
-- Pin a session's cut and bind its owner, together or not at all. Every
-- version is read in one statement, so the cut is one consistent snapshot of
-- committed writes, a batch included, and the pins are written from exactly
-- those values. No anchor is taken: nothing here writes an artifact. An
-- artifact exists when its anchor does, as for every other function, so the
-- reserved sentinel key reads as missing. Any missing id returns the lowest
-- one and writes nothing. It takes the session's lock first, the one a release
-- takes, so a release never runs between its writes.
CREATE FUNCTION {sch}.capture_version_vector(
    p_tenant_id text,
    p_session_key text,
    p_artifact_ids text[],
    p_owner text,
    p_created_at_tick bigint,
    OUT missing text,
    OUT cut_ids text[],
    OUT cut_versions bigint[]
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    {lock_session_by_key}
    SELECT array_agg(w.id ORDER BY w.id COLLATE "C"),
           array_agg(a.version ORDER BY w.id COLLATE "C"),
           min(w.id COLLATE "C") FILTER (WHERE a.version IS NULL)
        INTO cut_ids, cut_versions, missing
        FROM (SELECT DISTINCT unnest(p_artifact_ids) AS id) w
        LEFT JOIN anchor n ON n.tenant_id = p_tenant_id AND n.artifact_id = w.id
        LEFT JOIN artifacts a
          ON n.artifact_id IS NOT NULL AND a.tenant_id = p_tenant_id AND a.artifact_id = w.id;
    IF missing IS NOT NULL THEN
        cut_ids := NULL;
        cut_versions := NULL;
        RETURN;
    END IF;
    INSERT INTO session_pins AS p (tenant_id, session_key, artifact_id, version)
        SELECT p_tenant_id, p_session_key, c.id, c.version
        FROM unnest(cut_ids, cut_versions) AS c(id, version)
        ORDER BY c.id COLLATE "C"
        ON CONFLICT (tenant_id, session_key, artifact_id) DO UPDATE SET version = excluded.version;
    IF p_owner IS NOT NULL THEN
        INSERT INTO session_meta AS m (tenant_id, session_key, owner, created_at_tick)
            VALUES (p_tenant_id, p_session_key, p_owner, coalesce(p_created_at_tick, 0))
            ON CONFLICT (tenant_id, session_key) DO UPDATE
                SET owner = excluded.owner, created_at_tick = excluded.created_at_tick;
    END IF;
END;
$ccs$;

-- Read one session's pins or its owner. The role cannot read the session
-- tables, so it learns a session's rows only by naming its key; nothing here
-- lists keys.
CREATE FUNCTION {sch}.session_cut(
    p_tenant_id text,
    p_session_key text
)
RETURNS TABLE (artifact_id text, version bigint)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
    SELECT p.artifact_id, p.version FROM session_pins p
        WHERE p.tenant_id = p_tenant_id AND p.session_key = p_session_key
$ccs$;

CREATE FUNCTION {sch}.session_owner(
    p_tenant_id text,
    p_session_key text
)
RETURNS TABLE (owner text, created_at_tick bigint)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
    SELECT m.owner, m.created_at_tick FROM session_meta m
        WHERE m.tenant_id = p_tenant_id AND m.session_key = p_session_key
$ccs$;

-- The sweep's view of a tenant's sessions: each owner row's reap handle,
-- owner and creation tick, and how many there are. A handle releases a
-- session; it reads nothing.
CREATE FUNCTION {sch}.session_handles(
    p_tenant_id text
)
RETURNS TABLE (reap_handle text, owner text, created_at_tick bigint)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
    SELECT m.reap_handle, m.owner, m.created_at_tick FROM session_meta m
        WHERE m.tenant_id = p_tenant_id
        ORDER BY m.reap_handle COLLATE "C"
$ccs$;

CREATE FUNCTION {sch}.session_total(
    p_tenant_id text
)
RETURNS bigint
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
    SELECT count(*) FROM session_meta m WHERE m.tenant_id = p_tenant_id
$ccs$;

-- Drop a session's pins and its owner row together, by its reap handle. A
-- handle that names nothing changes nothing. Under the session's lock, a
-- capture in flight lands first and its rows go too.
CREATE FUNCTION {sch}.release_session(
    p_tenant_id text,
    p_reap_handle text
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    {lock_session_by_handle}
    DELETE FROM session_pins p WHERE p.tenant_id = p_tenant_id AND p.reap_handle = p_reap_handle;
    DELETE FROM session_meta m WHERE m.tenant_id = p_tenant_id AND m.reap_handle = p_reap_handle;
END;
$ccs$;"""


def render_session_tables(sch: str) -> str:
    return _format_tables(_SESSION_TABLES_DDL, sch, reap_handle=_REAP_HANDLE_SQL, key_is_digest=_KEY_IS_DIGEST_SQL)


def render_session_functions(sch: str) -> str:
    return _format_functions(
        _SESSION_FUNCTIONS_DDL,
        sch,
        lock_session_by_key=_session_lock(_handle_of("p_session_key")),
        lock_session_by_handle=_session_lock("p_reap_handle"),
    )
