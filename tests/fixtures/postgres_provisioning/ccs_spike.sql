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

-- At most one MODIFIED or EXCLUSIVE holder per tenant and artifact. The grant
-- transition turns a violation into other_holder; a commit never adds a
-- holder, and any other write that would add a second one fails.
CREATE UNIQUE INDEX agent_states_one_me_holder ON ccs_spike.agent_states (tenant_id, artifact_id)
    WHERE state IN ('MODIFIED', 'EXCLUSIVE');

-- The forced-write target: every arbitration call and every grant transition
-- updates this artifact's anchor row first, so they all serialize on one row
-- lock whichever agent_states rows they touch. The reserved sentinel tenant
-- may hold no anchor row, so no function can ever reach its rows.
CREATE TABLE ccs_spike.anchor (
    tenant_id     text NOT NULL,
    artifact_id   text NOT NULL,
    forced_writes bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, artifact_id),
    CHECK (tenant_id <> '__ccs_store__')
);

-- A session's pinned cut: one row per artifact it read, written together
-- with the session's owner binding below. Neither table admits the reserved
-- tenant: a capture of nothing finds no missing artifact there, so only these
-- checks keep it from writing an owner row under the sentinel's tenant.
-- A session is keyed by the SHA-256 of its token, which the binding computes,
-- so no token reaches the store; anything but a digest is refused. The key
-- reads a session's rows. The reap handle, the SHA-256 of the key, is all the
-- enumeration lists: it releases a session but reads nothing.
CREATE TABLE ccs_spike.session_pins (
    tenant_id     text NOT NULL,
    session_key   text NOT NULL,
    artifact_id   text NOT NULL,
    version       bigint NOT NULL,
    reap_handle   text NOT NULL GENERATED ALWAYS AS (encode(sha256(decode(session_key, 'hex')), 'hex')) STORED,
    PRIMARY KEY (tenant_id, session_key, artifact_id),
    CHECK (tenant_id <> '__ccs_store__'),
    CHECK (session_key ~ '^[0-9a-f]{64}$')
);
CREATE INDEX session_pins_by_handle ON ccs_spike.session_pins (tenant_id, reap_handle);

CREATE TABLE ccs_spike.session_meta (
    tenant_id       text NOT NULL,
    session_key     text NOT NULL,
    owner           text NOT NULL,
    created_at_tick bigint NOT NULL,
    reap_handle     text NOT NULL GENERATED ALWAYS AS (encode(sha256(decode(session_key, 'hex')), 'hex')) STORED,
    PRIMARY KEY (tenant_id, session_key),
    CHECK (tenant_id <> '__ccs_store__'),
    CHECK (session_key ~ '^[0-9a-f]{64}$')
);
CREATE INDEX session_meta_by_handle ON ccs_spike.session_meta (tenant_id, reap_handle);

-- Every commit token a write landed with, and the version it wrote, recorded
-- in the same call that moved the artifact. The artifact row keeps only the
-- latest token, so a caller that never heard its commit's answer finds out
-- here whether it landed, even after later commits replaced that token. A
-- token used again on the same artifact keeps the latest version it wrote.
-- Nothing here prunes these rows.
CREATE TABLE ccs_spike.commit_tokens (
    tenant_id    text NOT NULL,
    artifact_id  text NOT NULL,
    commit_token text NOT NULL,
    won_version  bigint NOT NULL,
    PRIMARY KEY (tenant_id, artifact_id, commit_token),
    CHECK (tenant_id <> '__ccs_store__')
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
    INSERT INTO commit_tokens AS t (tenant_id, artifact_id, commit_token, won_version)
        SELECT p_tenant_id, p_artifact_id, p_commit_token, v_version + 1 WHERE p_commit_token IS NOT NULL
        ON CONFLICT (tenant_id, artifact_id, commit_token) DO UPDATE SET won_version = excluded.won_version;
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

-- Commit one artifact only while a recorded basis still holds. The target's
-- and every basis member's anchor are locked FOR UPDATE in one statement, in
-- the order of the stored ids, so no writer of any of them can land until
-- this call ends, and two basis commits never wait on each other in a cycle.
-- Exclusive locks keep a busy basis artifact's own writer from starving.
-- The basis is then compared in one read: an id whose anchor is gone has
-- vanished, whatever row remains, so the reserved sentinel key reads as
-- vanished. Any moved or vanished id is returned with its current version, or
-- NULL, and nothing is written; otherwise the call is exactly commit_cas.
CREATE FUNCTION ccs_spike.commit_cas_if_basis(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text,
    p_expected_version bigint,
    p_content_hash text,
    p_commit_token text,
    p_size_tokens bigint,
    p_basis_ids text[],
    p_basis_versions bigint[],
    OUT outcome text,
    OUT current_version bigint,
    OUT captured_generation bigint,
    OUT owner_gen bigint,
    OUT invalidated text[],
    OUT artifact_name text,
    OUT artifact_size_tokens bigint,
    OUT moved_ids text[],
    OUT moved_versions bigint[]
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    IF p_expected_version IS NULL OR p_basis_versions IS NULL
       OR array_position(p_basis_versions, NULL) IS NOT NULL
       OR cardinality(p_basis_versions) IS DISTINCT FROM cardinality(p_basis_ids) THEN
        RAISE EXCEPTION 'ccs: no expected version for artifact % or a member of its basis', p_artifact_id
            USING ERRCODE = 'CC002';
    END IF;
    PERFORM 1 FROM (
        SELECT n.artifact_id FROM anchor n
        WHERE n.tenant_id = p_tenant_id AND n.artifact_id = ANY(p_basis_ids || p_artifact_id)
        ORDER BY n.artifact_id COLLATE "C"
        FOR UPDATE
    ) locked;
    SELECT array_agg(b.id ORDER BY b.id COLLATE "C"), array_agg(a.version ORDER BY b.id COLLATE "C")
        INTO moved_ids, moved_versions
        FROM unnest(p_basis_ids, p_basis_versions) AS b(id, expected)
        LEFT JOIN anchor n ON n.tenant_id = p_tenant_id AND n.artifact_id = b.id
        LEFT JOIN artifacts a
          ON n.artifact_id IS NOT NULL AND a.tenant_id = p_tenant_id AND a.artifact_id = b.id
        WHERE a.version IS DISTINCT FROM b.expected;
    IF moved_ids IS NOT NULL THEN
        outcome := 'basis_moved'; RETURN;
    END IF;
    SELECT c.outcome, c.current_version, c.captured_generation, c.owner_gen, c.invalidated,
           c.artifact_name, c.artifact_size_tokens
        INTO outcome, current_version, captured_generation, owner_gen, invalidated,
             artifact_name, artifact_size_tokens
        FROM ccs_spike.commit_cas(
            p_tenant_id, p_artifact_id, p_agent, p_expected_version, p_content_hash, p_commit_token, p_size_tokens
        ) c;
END;
$ccs$;

-- Commit several artifacts at once, all or none. Every member's anchor is
-- taken first, in one order every batch shares, so two batches over the same
-- artifacts never deadlock; a missing member is a loud error before anything
-- is decided. Each member is then decided from its own read, in the same order
-- of legs as commit_cas: corruption on any member ends the call at once, and
-- any refused member refuses the batch, returning every refused member with
-- its pair and writing nothing. Otherwise every member takes a won commit's
-- writes. No member write adds a writer, so the call opens no subtransaction.
CREATE FUNCTION ccs_spike.commit_all(
    p_tenant_id text,
    p_agent text,
    p_artifact_ids text[],
    p_expected_versions bigint[],
    p_content_hashes text[],
    p_size_tokens bigint[],
    p_commit_tokens text[]
)
RETURNS TABLE (
    member text,
    outcome text,
    current_version bigint,
    captured_generation bigint,
    owner_gen bigint,
    invalidated text[],
    artifact_name text,
    artifact_size_tokens bigint
)
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
DECLARE
    v_order int[];
    v_i int;
    v_versions bigint[];
    v_version bigint;
    v_refused boolean := false;
BEGIN
    -- A comparison with NULL is never true, so a member without an expected
    -- version would pass both version checks; refuse the batch first.
    IF p_expected_versions IS NULL OR array_position(p_expected_versions, NULL) IS NOT NULL
       OR cardinality(p_expected_versions) IS DISTINCT FROM cardinality(p_artifact_ids) THEN
        RAISE EXCEPTION 'ccs: no expected version for a member of the batch'
            USING ERRCODE = 'CC002';
    END IF;
    -- A member named twice would be decided twice at one version and then
    -- moved twice; refuse the batch first.
    IF cardinality(p_artifact_ids) <> (SELECT count(*) FROM (SELECT DISTINCT unnest(p_artifact_ids)) d) THEN
        RAISE EXCEPTION 'ccs: an artifact is named twice in the batch'
            USING ERRCODE = 'CC003';
    END IF;
    SELECT array_agg(i ORDER BY p_artifact_ids[i] COLLATE "C") INTO v_order
        FROM generate_subscripts(p_artifact_ids, 1) AS i;
    FOREACH v_i IN ARRAY v_order LOOP
        UPDATE anchor SET forced_writes = forced_writes + 1
            WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_ids[v_i];
        IF NOT FOUND THEN
            RAISE EXCEPTION 'ccs: no anchor row for artifact %', p_artifact_ids[v_i]
                USING ERRCODE = 'CC001';
        END IF;
    END LOOP;

    FOREACH v_i IN ARRAY v_order LOOP
        member := p_artifact_ids[v_i];
        SELECT a.version, a.owner_generation, s.read_generation
            INTO STRICT current_version, owner_gen, captured_generation
            FROM artifacts a
            LEFT JOIN agent_states s
              ON s.tenant_id = a.tenant_id AND s.artifact_id = a.artifact_id AND s.agent = p_agent
            WHERE a.tenant_id = p_tenant_id AND a.artifact_id = member;
        outcome := NULL;
        IF p_expected_versions[v_i] > current_version THEN
            outcome := 'corruption';
            RETURN NEXT;
            RETURN;
        ELSIF p_expected_versions[v_i] < current_version THEN
            outcome := 'version_mismatch';
        ELSIF EXISTS (
            SELECT 1 FROM agent_states h
            WHERE h.tenant_id = p_tenant_id AND h.artifact_id = member
              AND h.agent <> p_agent AND h.state IN ('MODIFIED', 'EXCLUSIVE')
        ) THEN
            outcome := 'other_holder';
        ELSIF captured_generation IS NOT NULL AND captured_generation < owner_gen THEN
            outcome := 'stale_read_generation';
        END IF;
        IF outcome IS NOT NULL THEN
            v_refused := true;
            RETURN NEXT;
        END IF;
        v_versions[v_i] := current_version;
    END LOOP;
    IF v_refused THEN
        RETURN;
    END IF;

    FOREACH v_i IN ARRAY v_order LOOP
        member := p_artifact_ids[v_i];
        v_version := v_versions[v_i];
        UPDATE artifacts a
            SET version = a.version + 1,
                content_hash = p_content_hashes[v_i],
                commit_token = p_commit_tokens[v_i],
                size_tokens = coalesce(p_size_tokens[v_i], a.size_tokens),
                last_writer_id = p_agent,
                updated_at = now()
            WHERE a.tenant_id = p_tenant_id AND a.artifact_id = member
            RETURNING a.name, a.size_tokens INTO artifact_name, artifact_size_tokens;
        INSERT INTO commit_tokens AS t (tenant_id, artifact_id, commit_token, won_version)
            SELECT p_tenant_id, member, p_commit_tokens[v_i], v_version + 1 WHERE p_commit_tokens[v_i] IS NOT NULL
            ON CONFLICT (tenant_id, artifact_id, commit_token) DO UPDATE SET won_version = excluded.won_version;
        WITH moved AS (
            UPDATE agent_states s
                SET state = 'INVALID',
                    granted_at_tick = CASE WHEN s.state IN ('MODIFIED', 'EXCLUSIVE') THEN NULL ELSE s.granted_at_tick END
                WHERE s.tenant_id = p_tenant_id AND s.artifact_id = member
                  AND s.agent <> p_agent AND s.state <> 'INVALID'
                RETURNING s.agent
        )
        SELECT coalesce(array_agg(m.agent ORDER BY m.agent), '{}') INTO invalidated FROM moved m;
        INSERT INTO agent_states AS s (tenant_id, artifact_id, agent, state, last_observed_version)
            VALUES (p_tenant_id, member, p_agent, 'SHARED', v_version + 1)
            ON CONFLICT (tenant_id, artifact_id, agent) DO UPDATE
                SET state = 'SHARED', last_observed_version = excluded.last_observed_version;
        outcome := 'win';
        current_version := v_version + 1;
        captured_generation := NULL;
        owner_gen := NULL;
        RETURN NEXT;
    END LOOP;
END;
$ccs$;

-- The only sanctioned way to change an agent's stable state: the anchor
-- forced write, then every rule a transition carries, decided from the row
-- read under that lock. The caller passes what its trigger means (whether
-- leaving MODIFIED or EXCLUSIVE moves the owner generation, records a sweep
-- reclaim, captures a read claim, or is a commit's own promotion) and the
-- function applies it to the state it finds:
--   * leaving MODIFIED or EXCLUSIVE moves the owner generation when the
--     trigger says so, and a sweep reclaim to INVALID records its cause;
--   * taking MODIFIED or EXCLUSIVE, or a read claim from outside them,
--     captures the owner generation as the agent's claim; nothing else
--     touches the claim;
--   * taking MODIFIED or EXCLUSIVE records the grant tick and clears the
--     reclaim cause; leaving them drops the tick;
--   * any state but INVALID, when observed, records the version seen.
-- Returns win, other_holder (another agent holds the artifact for writing;
-- it is never demoted) or not_held (a commit's promotion of an agent that no
-- longer holds the artifact for writing), with the claim and owner generation
-- it decided on.
CREATE FUNCTION ccs_spike.set_agent_state(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text,
    p_state text,
    p_trigger text DEFAULT 'unknown',
    p_tick bigint DEFAULT 0,
    p_bumps_epoch boolean DEFAULT false,
    p_reclaims boolean DEFAULT false,
    p_captures_claim boolean DEFAULT false,
    p_promotes_commit boolean DEFAULT false,
    p_observed boolean DEFAULT true,
    OUT outcome text,
    OUT holder text,
    OUT captured_generation bigint,
    OUT owner_gen bigint
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
DECLARE
    v_version bigint;
    v_prior text;
    v_prior_granted bigint;
    v_prior_trigger text;
    v_prior_tick bigint;
    v_prior_observed bigint;
    v_prev_me boolean;
    v_new_me boolean;
    v_granted bigint;
    v_reclaim_trigger text;
    v_reclaim_tick bigint;
    v_observed bigint;
    v_constraint text;
BEGIN
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: no anchor row for artifact %', p_artifact_id
            USING ERRCODE = 'CC001';
    END IF;

    SELECT a.version, a.owner_generation, s.state, s.read_generation, s.granted_at_tick,
           s.last_reclaim_trigger, s.last_reclaim_tick, s.last_observed_version
        INTO STRICT v_version, owner_gen, v_prior, captured_generation, v_prior_granted,
             v_prior_trigger, v_prior_tick, v_prior_observed
        FROM artifacts a
        LEFT JOIN agent_states s
          ON s.tenant_id = a.tenant_id AND s.artifact_id = a.artifact_id AND s.agent = p_agent
        WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;
    v_prev_me := coalesce(v_prior IN ('MODIFIED', 'EXCLUSIVE'), false);
    v_new_me := p_state IN ('MODIFIED', 'EXCLUSIVE');

    -- A commit promotes its committer only while the committer still holds
    -- the artifact for writing: a peer that revoked or downgraded the grant in
    -- between, or a caller that never held it, is refused.
    IF p_promotes_commit AND v_new_me AND NOT v_prev_me THEN
        outcome := 'not_held'; RETURN;
    END IF;

    IF v_prev_me AND NOT v_new_me AND p_bumps_epoch THEN
        UPDATE artifacts a SET owner_generation = a.owner_generation + 1
            WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id
            RETURNING a.owner_generation INTO owner_gen;
    END IF;
    IF (v_new_me AND NOT v_prev_me) OR (p_captures_claim AND p_state <> 'INVALID' AND NOT v_prev_me) THEN
        captured_generation := owner_gen;
    END IF;
    v_granted := CASE WHEN v_new_me AND NOT v_prev_me THEN p_tick
                      WHEN v_prev_me AND NOT v_new_me THEN NULL
                      ELSE v_prior_granted END;
    v_reclaim_trigger := CASE WHEN v_new_me AND NOT v_prev_me THEN NULL
                              WHEN v_prev_me AND p_state = 'INVALID' AND p_reclaims THEN p_trigger
                              ELSE v_prior_trigger END;
    v_reclaim_tick := CASE WHEN v_new_me AND NOT v_prev_me THEN NULL
                           WHEN v_prev_me AND p_state = 'INVALID' AND p_reclaims THEN p_tick
                           ELSE v_prior_tick END;
    v_observed := CASE WHEN p_state <> 'INVALID' AND p_observed THEN v_version ELSE v_prior_observed END;

    -- Only a MODIFIED or EXCLUSIVE state can violate the one-writer index, so
    -- only those pay for the block, which Postgres runs as a subtransaction.
    -- Such a transition never moved the owner generation above.
    IF v_new_me THEN
        BEGIN
            INSERT INTO agent_states AS s (tenant_id, artifact_id, agent, state, read_generation, granted_at_tick,
                                           last_reclaim_trigger, last_reclaim_tick, last_observed_version)
                VALUES (p_tenant_id, p_artifact_id, p_agent, p_state, captured_generation, v_granted,
                        v_reclaim_trigger, v_reclaim_tick, v_observed)
                ON CONFLICT (tenant_id, artifact_id, agent) DO UPDATE
                    SET state = excluded.state,
                        read_generation = excluded.read_generation,
                        granted_at_tick = excluded.granted_at_tick,
                        last_reclaim_trigger = excluded.last_reclaim_trigger,
                        last_reclaim_tick = excluded.last_reclaim_tick,
                        last_observed_version = excluded.last_observed_version;
        EXCEPTION WHEN unique_violation THEN
            GET STACKED DIAGNOSTICS v_constraint = CONSTRAINT_NAME;
            IF v_constraint IS DISTINCT FROM 'agent_states_one_me_holder' THEN
                RAISE;
            END IF;
            SELECT h.agent INTO holder FROM agent_states h WHERE h.tenant_id = p_tenant_id AND h.artifact_id = p_artifact_id AND h.agent <> p_agent AND h.state IN ('MODIFIED', 'EXCLUSIVE');
            outcome := 'other_holder'; RETURN;
        END;
    ELSE
        INSERT INTO agent_states AS s (tenant_id, artifact_id, agent, state, read_generation, granted_at_tick,
                                       last_reclaim_trigger, last_reclaim_tick, last_observed_version)
            VALUES (p_tenant_id, p_artifact_id, p_agent, p_state, captured_generation, v_granted,
                    v_reclaim_trigger, v_reclaim_tick, v_observed)
            ON CONFLICT (tenant_id, artifact_id, agent) DO UPDATE
                SET state = excluded.state,
                    read_generation = excluded.read_generation,
                    granted_at_tick = excluded.granted_at_tick,
                    last_reclaim_trigger = excluded.last_reclaim_trigger,
                    last_reclaim_tick = excluded.last_reclaim_tick,
                    last_observed_version = excluded.last_observed_version;
    END IF;
    outcome := 'win';
END;
$ccs$;

-- The pessimistic persist: write the artifact as given, after the fence and
-- the holder check a concurrent writer on another host could otherwise slip
-- past. With a fence agent, a present claim behind the owner generation is
-- refused first (stale_read_generation), then an agent whose grant another
-- writer revoked (not_held: its row is INVALID); an agent with no row is
-- admitted, as the fence admits an absent claim. Without one, the write is
-- unconditional. A missing artifact is a loud error either way.
CREATE FUNCTION ccs_spike.set_artifact_and_content(
    p_tenant_id text,
    p_artifact_id text,
    p_fence_agent text,
    p_name text,
    p_version bigint,
    p_content_hash text,
    p_size_tokens bigint,
    p_last_writer text,
    p_commit_token text,
    OUT outcome text,
    OUT captured_generation bigint,
    OUT owner_gen bigint
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
DECLARE
    v_state text;
BEGIN
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: no anchor row for artifact %', p_artifact_id
            USING ERRCODE = 'CC001';
    END IF;
    SELECT a.owner_generation, s.state, s.read_generation
        INTO STRICT owner_gen, v_state, captured_generation
        FROM artifacts a
        LEFT JOIN agent_states s
          ON s.tenant_id = a.tenant_id AND s.artifact_id = a.artifact_id AND s.agent = p_fence_agent
        WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;
    IF p_fence_agent IS NOT NULL THEN
        IF captured_generation IS NOT NULL AND captured_generation < owner_gen THEN
            outcome := 'stale_read_generation'; RETURN;
        END IF;
        IF v_state = 'INVALID' THEN
            outcome := 'not_held'; RETURN;
        END IF;
    END IF;
    UPDATE artifacts a
        SET name = p_name,
            version = p_version,
            content_hash = p_content_hash,
            size_tokens = p_size_tokens,
            last_writer_id = p_last_writer,
            commit_token = p_commit_token,
            updated_at = now()
        WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;
    INSERT INTO commit_tokens AS t (tenant_id, artifact_id, commit_token, won_version)
        SELECT p_tenant_id, p_artifact_id, p_commit_token, p_version WHERE p_commit_token IS NOT NULL
        ON CONFLICT (tenant_id, artifact_id, commit_token) DO UPDATE SET won_version = excluded.won_version;
    outcome := 'win';
END;
$ccs$;

-- Pin a session's cut and bind its owner, together or not at all. Every
-- version is read in one statement, so the cut is one consistent snapshot of
-- committed writes, a batch included, and the pins are written from exactly
-- those values. No anchor is taken: nothing here writes an artifact. An
-- artifact exists when its anchor does, as for every other function, so the
-- reserved sentinel key reads as missing. Any missing id returns the lowest
-- one and writes nothing.
CREATE FUNCTION ccs_spike.capture_version_vector(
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
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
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
CREATE FUNCTION ccs_spike.session_cut(
    p_tenant_id text,
    p_session_key text
)
RETURNS TABLE (artifact_id text, version bigint)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
    SELECT p.artifact_id, p.version FROM session_pins p
        WHERE p.tenant_id = p_tenant_id AND p.session_key = p_session_key
$ccs$;

CREATE FUNCTION ccs_spike.session_owner(
    p_tenant_id text,
    p_session_key text
)
RETURNS TABLE (owner text, created_at_tick bigint)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
    SELECT m.owner, m.created_at_tick FROM session_meta m
        WHERE m.tenant_id = p_tenant_id AND m.session_key = p_session_key
$ccs$;

-- The sweep's view of a tenant's sessions: each owner row's reap handle,
-- owner and creation tick, and how many there are. A handle releases a
-- session; it reads nothing.
CREATE FUNCTION ccs_spike.session_handles(
    p_tenant_id text
)
RETURNS TABLE (reap_handle text, owner text, created_at_tick bigint)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
    SELECT m.reap_handle, m.owner, m.created_at_tick FROM session_meta m
        WHERE m.tenant_id = p_tenant_id
        ORDER BY m.reap_handle COLLATE "C"
$ccs$;

CREATE FUNCTION ccs_spike.session_total(
    p_tenant_id text
)
RETURNS bigint
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
    SELECT count(*) FROM session_meta m WHERE m.tenant_id = p_tenant_id
$ccs$;

-- Drop a session's pins and its owner row together, by its reap handle. A
-- handle that names nothing changes nothing.
CREATE FUNCTION ccs_spike.release_session(
    p_tenant_id text,
    p_reap_handle text
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    DELETE FROM session_pins p WHERE p.tenant_id = p_tenant_id AND p.reap_handle = p_reap_handle;
    DELETE FROM session_meta m WHERE m.tenant_id = p_tenant_id AND m.reap_handle = p_reap_handle;
END;
$ccs$;

-- Mark or clear an agent's in-flight transient state, in the same lock chain.
-- Marking creates an INVALID row when the agent has none; a missing artifact
-- is a loud error. Clearing a missing artifact or row changes nothing.
CREATE FUNCTION ccs_spike.set_agent_transient(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text,
    p_transient text,
    p_tick bigint
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: no anchor row for artifact %', p_artifact_id
            USING ERRCODE = 'CC001';
    END IF;
    INSERT INTO agent_states AS s (tenant_id, artifact_id, agent, state, transient_state, transient_tick)
        VALUES (p_tenant_id, p_artifact_id, p_agent, 'INVALID', p_transient, p_tick)
        ON CONFLICT (tenant_id, artifact_id, agent) DO UPDATE
            SET transient_state = excluded.transient_state, transient_tick = excluded.transient_tick;
END;
$ccs$;

CREATE FUNCTION ccs_spike.clear_agent_transient(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    UPDATE agent_states s SET transient_state = NULL, transient_tick = NULL
        WHERE s.tenant_id = p_tenant_id AND s.artifact_id = p_artifact_id AND s.agent = p_agent;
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
REVOKE ALL ON FUNCTION ccs_spike.commit_cas_if_basis(text, text, text, bigint, text, text, bigint, text[], bigint[]) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.commit_all(text, text, text[], bigint[], text[], bigint[], text[]) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.set_agent_state(text, text, text, text, text, bigint, boolean, boolean, boolean, boolean, boolean) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.set_artifact_and_content(text, text, text, text, bigint, text, bigint, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.capture_version_vector(text, text, text[], text, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.session_cut(text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.session_owner(text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.session_handles(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.session_total(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.release_session(text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.set_agent_transient(text, text, text, text, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.clear_agent_transient(text, text, text) FROM PUBLIC;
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
GRANT EXECUTE ON FUNCTION ccs_spike.commit_cas_if_basis(text, text, text, bigint, text, text, bigint, text[], bigint[]) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.commit_all(text, text, text[], bigint[], text[], bigint[], text[]) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.set_agent_state(text, text, text, text, text, bigint, boolean, boolean, boolean, boolean, boolean) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.set_artifact_and_content(text, text, text, text, bigint, text, bigint, text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.capture_version_vector(text, text, text[], text, bigint) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.session_cut(text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.session_owner(text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.session_handles(text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.session_total(text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.release_session(text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.set_agent_transient(text, text, text, text, bigint) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.clear_agent_transient(text, text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.schema_version() TO CURRENT_USER;
GRANT SELECT ON ccs_spike.artifacts, ccs_spike.agent_states, ccs_spike.commit_tokens TO CURRENT_USER;
GRANT USAGE ON SCHEMA ccs_spike TO CURRENT_USER;
