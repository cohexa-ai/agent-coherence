-- The coordinator's Postgres binding schema. Apply this script as one batch
-- with no parameters: a single execute, or
-- psql -v ON_ERROR_STOP=1 --single-transaction -f <file>. Never split it.
-- A connection with autocommit off must commit afterwards. Preconditions: the
-- schema does not exist, the role exists, the provisioning user holds CREATE
-- on the database, and no default privileges or event triggers grant on the
-- schema, tables or functions it creates.

CREATE SCHEMA ccs_spike;

-- tenant_id leads every key and every function's parameters. It is the
-- tenant the caller names; nothing here checks it against the caller.
-- version and owner_generation sit on one row, so the arbitration function
-- reads both in one single-row SELECT that cannot return a torn pair.
-- commit_token travels in the same atomic step as the version it names. An
-- artifact's name is unique within its tenant.
CREATE TABLE ccs_spike.artifacts (
    tenant_id        text NOT NULL,
    artifact_id      text NOT NULL,
    name             text NOT NULL,
    version          bigint NOT NULL,
    owner_generation bigint NOT NULL DEFAULT 0,
    content_hash     text,
    commit_token     text,
    size_tokens      bigint,
    last_writer_id   text,
    updated_at       timestamptz,
    PRIMARY KEY (tenant_id, artifact_id),
    UNIQUE (tenant_id, name)
);

-- state holds one of the four stable state names, so a short code such as
-- 'M' fails loudly instead of slipping past the index below; transient_state,
-- when set, one of the six transient names. A grant into MODIFIED or
-- EXCLUSIVE records its tick; a sweep reclaim records its cause beside it.
CREATE TABLE ccs_spike.agent_states (
    tenant_id             text NOT NULL,
    artifact_id           text NOT NULL,
    agent                 text NOT NULL,
    state                 text NOT NULL,
    read_generation       bigint,
    transient_state       text,
    transient_tick        bigint,
    granted_at_tick       bigint,
    last_reclaim_trigger  text,
    last_reclaim_tick     bigint,
    last_observed_version bigint,
    PRIMARY KEY (tenant_id, artifact_id, agent),
    CHECK (state IN ('MODIFIED', 'EXCLUSIVE', 'SHARED', 'INVALID')),
    CHECK (transient_state IN ('ISG', 'IED', 'EIA', 'SIA', 'MWB', 'MSA'))
);

-- At most one MODIFIED or EXCLUSIVE holder per tenant and artifact. Both
-- functions turn a violation into other_holder; any other write that would
-- add a second holder fails.
CREATE UNIQUE INDEX agent_states_one_me_holder ON ccs_spike.agent_states (tenant_id, artifact_id)
    WHERE state IN ('MODIFIED', 'EXCLUSIVE');

-- The forced-write target: every arbitration call and every grant transition
-- updates this artifact's anchor row first, so they all serialize on one row
-- lock whichever agent_states rows they touch. The reserved sentinel tenant
-- may hold no anchor row, so neither function can ever reach its rows.
CREATE TABLE ccs_spike.anchor (
    tenant_id     text NOT NULL,
    artifact_id   text NOT NULL,
    forced_writes bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, artifact_id),
    CHECK (tenant_id <> '__ccs_store__')
);

-- A session's pinned cut: one row per artifact it read, written together
-- with the session's owner binding below.
CREATE TABLE ccs_spike.session_pins (
    tenant_id     text NOT NULL,
    session_token text NOT NULL,
    artifact_id   text NOT NULL,
    version       bigint NOT NULL,
    PRIMARY KEY (tenant_id, session_token, artifact_id)
);

CREATE TABLE ccs_spike.session_meta (
    tenant_id       text NOT NULL,
    session_token   text NOT NULL,
    owner           text NOT NULL,
    created_at_tick bigint NOT NULL,
    PRIMARY KEY (tenant_id, session_token)
);
-- The arbitration function: one SECURITY DEFINER plpgsql function owns all
-- three legs and is called as one SELECT. It runs inside the calling
-- statement's transaction; on an autocommit connection the whole decision is
-- one transaction.
CREATE FUNCTION ccs_spike.commit_cas(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text,
    p_expected_version bigint,
    p_content_hash text,
    p_commit_token text,
    p_size_tokens bigint DEFAULT NULL,
    OUT outcome text,
    OUT current_version bigint,
    OUT captured_generation bigint,
    OUT owner_gen bigint,
    OUT invalidated text[],
    OUT artifact_name text,
    OUT artifact_size_tokens bigint
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
DECLARE
    v_version bigint;
BEGIN
    -- A comparison with NULL is never true, so a missing expected version
    -- would pass both version checks below; refuse it before any write.
    IF p_expected_version IS NULL THEN
        RAISE EXCEPTION 'ccs: no expected version for artifact %', p_artifact_id
            USING ERRCODE = 'CC002';
    END IF;

    -- Lock chain first: a forced write on this artifact's anchor row
    -- serializes this call against every concurrent grant transition,
    -- including inserts of new agent_states rows that no lock on existing
    -- rows can see. A denied call still commits this write by design: the
    -- no-mutation guarantee covers artifacts and agent_states only.
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: no anchor row for artifact %', p_artifact_id
            USING ERRCODE = 'CC001';
    END IF;

    -- The decision snapshot: the version, the owner generation and the
    -- committer's recorded claim from one read under the anchor, so every
    -- refusal reports the pair that decided it. STRICT: a missing artifact
    -- is a loud error, never a typed outcome.
    SELECT a.version, a.owner_generation, s.read_generation
        INTO STRICT v_version, owner_gen, captured_generation
        FROM artifacts a
        LEFT JOIN agent_states s
          ON s.tenant_id = a.tenant_id AND s.artifact_id = a.artifact_id AND s.agent = p_agent
        WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;
    current_version := v_version;

    -- Version leg. An expected version ahead of the stored one is corruption
    -- and outranks everything, another holder included; one behind is the
    -- ordinary conflict.
    IF p_expected_version > v_version THEN
        outcome := 'corruption'; RETURN;
    END IF;
    IF p_expected_version < v_version THEN
        outcome := 'version_mismatch'; RETURN;
    END IF;

    -- Grant leg. This statement takes a fresh snapshot: if the anchor update
    -- above waited out a peer's grant transition, the rows read here are the
    -- peer's committed rows, which a single-statement construction cannot see.
    PERFORM 1 FROM agent_states s
        WHERE s.tenant_id = p_tenant_id
          AND s.artifact_id = p_artifact_id
          AND s.agent <> p_agent
          AND s.state IN ('MODIFIED', 'EXCLUSIVE')
        FOR UPDATE;
    IF FOUND THEN
        outcome := 'other_holder'; current_version := v_version; RETURN;
    END IF;

    -- Fence leg. An absent read_generation (no row, or NULL) is admitted and
    -- the version decides; only a present read_generation behind the
    -- artifact's owner generation is refused. Reached only with the version
    -- unmoved.
    IF captured_generation IS NOT NULL AND captured_generation < owner_gen THEN
        outcome := 'stale_read_generation'; RETURN;
    END IF;

    -- Win, in the same transaction as the decision. The version moves, every
    -- other agent holding a copy is invalidated (dropping its grant tick if it
    -- held the artifact for writing), and the committer ends SHARED, having
    -- observed the new version, with its claim and grant tick untouched. No
    -- write here adds a MODIFIED or EXCLUSIVE holder, so none can meet the
    -- one-writer index.
    UPDATE artifacts a
        SET version = a.version + 1,
            content_hash = p_content_hash,
            commit_token = p_commit_token,
            size_tokens = coalesce(p_size_tokens, a.size_tokens),
            last_writer_id = p_agent,
            updated_at = now()
        WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id
        RETURNING a.name, a.size_tokens INTO artifact_name, artifact_size_tokens;
    WITH moved AS (
        UPDATE agent_states s
            SET state = 'INVALID',
                granted_at_tick = CASE WHEN s.state IN ('MODIFIED', 'EXCLUSIVE') THEN NULL ELSE s.granted_at_tick END
            WHERE s.tenant_id = p_tenant_id AND s.artifact_id = p_artifact_id
              AND s.agent <> p_agent AND s.state <> 'INVALID'
            RETURNING s.agent
    )
    SELECT coalesce(array_agg(m.agent ORDER BY m.agent), '{}') INTO invalidated FROM moved m;
    INSERT INTO agent_states AS s (tenant_id, artifact_id, agent, state, last_observed_version)
        VALUES (p_tenant_id, p_artifact_id, p_agent, 'SHARED', v_version + 1)
        ON CONFLICT (tenant_id, artifact_id, agent) DO UPDATE
            SET state = 'SHARED', last_observed_version = excluded.last_observed_version;
    outcome := 'win'; current_version := v_version + 1;
END;
$ccs$;

-- The only sanctioned way to change a grant: the anchor forced write and the
-- agent_states upsert in one transaction, in the same lock order as the
-- arbitration function (anchor first). A grant written outside this chain is
-- invisible to an arbitration call running at the same time. Returns win, or
-- other_holder when another agent holds the artifact for writing; it never
-- demotes that holder.
CREATE FUNCTION ccs_spike.grant_transition(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text,
    p_state text,
    p_read_generation bigint
)
RETURNS text
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
DECLARE
    v_constraint text;
BEGIN
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: no anchor row for artifact %', p_artifact_id
            USING ERRCODE = 'CC001';
    END IF;
    -- Only a MODIFIED or EXCLUSIVE state can violate the one-writer index, so
    -- only those pay for the block, which Postgres runs as a subtransaction.
    IF p_state IN ('MODIFIED', 'EXCLUSIVE') THEN
        BEGIN
            INSERT INTO agent_states (tenant_id, artifact_id, agent, state, read_generation)
                VALUES (p_tenant_id, p_artifact_id, p_agent, p_state, p_read_generation)
                ON CONFLICT (tenant_id, artifact_id, agent) DO UPDATE
                    SET state = excluded.state, read_generation = excluded.read_generation;
        EXCEPTION WHEN unique_violation THEN
            GET STACKED DIAGNOSTICS v_constraint = CONSTRAINT_NAME;
            IF v_constraint IS DISTINCT FROM 'agent_states_one_me_holder' THEN
                RAISE;
            END IF;
            RETURN 'other_holder';
        END;
    ELSE
        INSERT INTO agent_states (tenant_id, artifact_id, agent, state, read_generation)
            VALUES (p_tenant_id, p_artifact_id, p_agent, p_state, p_read_generation)
            ON CONFLICT (tenant_id, artifact_id, agent) DO UPDATE
                SET state = excluded.state, read_generation = excluded.read_generation;
    END IF;
    RETURN 'win';
END;
$ccs$;

-- The version of this script, so a binding can refuse a store it was not
-- written for.
CREATE FUNCTION ccs_spike.schema_version()
RETURNS integer
LANGUAGE sql
IMMUTABLE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$ SELECT 1 $ccs$;

-- Revoke and grant in the same transaction as the CREATE, so PUBLIC never
-- has an EXECUTE window.
REVOKE ALL ON FUNCTION ccs_spike.commit_cas(text, text, text, bigint, text, text, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.grant_transition(text, text, text, text, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.schema_version() FROM PUBLIC;

-- The store-incarnation sentinel: one id, minted by the server, on an
-- artifacts row and an agent_states row at a reserved key. A wiped or
-- re-provisioned store carries a different id. The key has no anchor row, so
-- no function can change these rows.
INSERT INTO ccs_spike.artifacts (tenant_id, artifact_id, name, version, owner_generation, content_hash, commit_token)
    VALUES ('__ccs_store__', '__ccs_store_incarnation__', '__ccs_store_incarnation__', 0, 0, NULL, pg_catalog.gen_random_uuid()::text);
INSERT INTO ccs_spike.agent_states (tenant_id, artifact_id, agent, state, read_generation)
    SELECT tenant_id, artifact_id, commit_token, 'INVALID', NULL
    FROM ccs_spike.artifacts
    WHERE tenant_id = '__ccs_store__' AND artifact_id = '__ccs_store_incarnation__';

GRANT EXECUTE ON FUNCTION ccs_spike.commit_cas(text, text, text, bigint, text, text, bigint) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.grant_transition(text, text, text, text, bigint) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.schema_version() TO CURRENT_USER;
GRANT SELECT ON ccs_spike.artifacts, ccs_spike.agent_states, ccs_spike.session_pins, ccs_spike.session_meta TO CURRENT_USER;
GRANT USAGE ON SCHEMA ccs_spike TO CURRENT_USER;
