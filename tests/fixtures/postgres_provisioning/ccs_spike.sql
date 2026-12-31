-- The coordinator's Postgres binding schema. Apply this script as one batch
-- with no parameters: a single execute, or
-- psql -v ON_ERROR_STOP=1 --single-transaction -f <file>. Never split it.
-- A connection with autocommit off must commit afterwards. Preconditions: the
-- schema does not exist, the role exists, the provisioning user holds CREATE
-- on the database, and no default privileges or event triggers grant on the
-- schema, tables or functions it creates.

-- Until this transaction ends, a name written without a schema below is found
-- in pg_catalog only, whatever else is on the path.
SET LOCAL search_path = pg_catalog, pg_temp;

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
-- EXCLUSIVE records its time; a sweep reclaim records its cause and time
-- beside it; a transient records when it was marked. Each of these is in whole
-- seconds of the store's clock, never a caller's.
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
-- won_version is 0 for a token that cancel_commit cancelled: no write landed
-- with it, and none can. Every reader of this table has to tell the two apart.
-- Nothing here prunes these rows; a removal of the artifact takes them with it.
-- Whatever prunes them one day has to keep a token for as long as its commit
-- may be asked about, and a cancelled one for as long as its commit may still
-- reach the server.
CREATE TABLE ccs_spike.commit_tokens (
    tenant_id    text NOT NULL,
    artifact_id  text NOT NULL,
    commit_token text NOT NULL,
    won_version  bigint NOT NULL,
    PRIMARY KEY (tenant_id, artifact_id, commit_token),
    CHECK (tenant_id <> '__ccs_store__')
);

-- A workspace checkpoint's manifest: one header row and one row per member,
-- written together by create_checkpoint. Members carry a version token and a
-- fingerprint, never bytes. A member's artifact id has no foreign key: a
-- member may name no coordinator artifact, and removing one later must not
-- erase the manifest's history. Members go with their header.
CREATE TABLE ccs_spike.workspace_checkpoints (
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
    CHECK (tenant_id <> '__ccs_store__'),
    CHECK (pin_refcount >= 0)
);
CREATE INDEX workspace_checkpoints_by_name ON ccs_spike.workspace_checkpoints (tenant_id, name);

CREATE TABLE ccs_spike.workspace_checkpoint_members (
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
    FOREIGN KEY (tenant_id, checkpoint_id) REFERENCES ccs_spike.workspace_checkpoints ON DELETE CASCADE,
    CHECK (tenant_id <> '__ccs_store__')
);

-- One transfer record per artifact: the current handoff of that path, gone
-- with its artifact. Liveness is never stored; a reader joins the artifact's
-- version. The cause carries no CHECK: it is add-only, so a row a later build
-- wrote must still read here.
CREATE TABLE ccs_spike.transfer_records (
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
    FOREIGN KEY (tenant_id, artifact_id) REFERENCES ccs_spike.artifacts ON DELETE CASCADE,
    CHECK (tenant_id <> '__ccs_store__')
);

-- A transfer counts a successor that holds a grant row on any artifact as
-- known; this index serves that lookup.
CREATE INDEX agent_states_by_agent ON ccs_spike.agent_states (tenant_id, agent);

-- What a removal leaves behind. The last owner generation each removed name
-- reached: the name registered again, under any id, starts one above it, so
-- a generation pair read before the removal never equals one read after.
-- And every removed id, never registered again, so a session pin or a
-- recorded basis that names it keeps naming a vanished artifact. The calling
-- role can read neither table, and nothing here prunes them.
CREATE TABLE ccs_spike.removed_names (
    tenant_id             text NOT NULL,
    name                  text NOT NULL,
    last_owner_generation bigint NOT NULL,
    PRIMARY KEY (tenant_id, name),
    CHECK (tenant_id <> '__ccs_store__')
);

CREATE TABLE ccs_spike.retired_artifact_ids (
    tenant_id   text NOT NULL,
    artifact_id text NOT NULL,
    PRIMARY KEY (tenant_id, artifact_id),
    CHECK (tenant_id <> '__ccs_store__')
);

-- Caller principals: the first principal and mint nonce claimed for each
-- identity in a tenant, never rebound and never deleted. No foreign key: an
-- identity is not an artifact, so a removal leaves its principal. The calling
-- role cannot read this table; a principal comes back only from the functions
-- below, by naming its identity, and nothing here lists identities.
CREATE TABLE ccs_spike.caller_principals (
    tenant_id  text NOT NULL,
    identity   text NOT NULL,
    principal  text NOT NULL,
    mint_nonce text NOT NULL,
    PRIMARY KEY (tenant_id, identity),
    CHECK (tenant_id <> '__ccs_store__')
);

-- Effect records: the intent to run an effect named by a caller's key, then
-- the outcome reconciled for it. A key with no row was never begun; a row is
-- never deleted, and once settled it never changes. Only digests are kept,
-- never a payload or evidence body. The basis is the canonical text every
-- registry stores, never jsonb, so its bytes and digest match theirs. No
-- foreign key: a record outlives the artifacts its basis names. The calling
-- role cannot read this table; a record comes back only from the functions
-- below, by naming its key, and nothing here lists keys.
CREATE TABLE IF NOT EXISTS ccs_spike.effect_records (
    tenant_id       text NOT NULL,
    key             text NOT NULL,
    key_sha256      text NOT NULL,
    payload_digest  text NOT NULL,
    state           text NOT NULL,
    owner           text NOT NULL,
    basis           text NOT NULL,
    basis_digest    text NOT NULL,
    begun_at        double precision NOT NULL,
    settled_at      double precision,
    settled_by      text,
    evidence_digest text,
    PRIMARY KEY (tenant_id, key),
    CHECK (tenant_id <> '__ccs_store__'),
    CHECK (key_sha256 ~ '^[0-9a-f]{64}$'),
    CHECK (payload_digest ~ '^[0-9a-f]{64}$'),
    CHECK (basis_digest ~ '^[0-9a-f]{64}$'),
    CHECK (evidence_digest ~ '^[0-9a-f]{64}$'),
    CHECK (owner ~ '^[0-9a-f]{32}$'),
    CHECK (settled_by ~ '^[0-9a-f]{32}$'),
    CHECK (state IN ('confirmed', 'rejected', 'unknown')),
    CHECK (begun_at NOT IN ('NaN', 'Infinity', '-Infinity')),
    CHECK (settled_at NOT IN ('NaN', 'Infinity', '-Infinity')),
    CHECK (state <> 'unknown' OR num_nulls(settled_at, settled_by, evidence_digest) = 3),
    CHECK (state = 'unknown' OR num_nulls(settled_at, settled_by, evidence_digest) = 0)
);

-- Heartbeats: when each agent last sent one, in whole seconds of the store's
-- clock, never a caller's. No foreign key: an agent is not an artifact, so a
-- removal leaves its heartbeat; a forget of the agent removes it. The calling
-- role may read this table: it holds no secret, and every read names its
-- tenant.
CREATE TABLE ccs_spike.heartbeats (
    tenant_id text NOT NULL,
    agent     text NOT NULL,
    last_tick bigint NOT NULL,
    PRIMARY KEY (tenant_id, agent),
    CHECK (tenant_id <> '__ccs_store__')
);

-- Forgotten agents: when each agent's records were last forgotten, by the
-- store's clock, so a sweep can end a SHARED grant that landed while the
-- forget ran. No foreign key: an agent is not an artifact. The calling role
-- cannot read this table.
CREATE TABLE IF NOT EXISTS ccs_spike.forgotten_agents (
    tenant_id    text NOT NULL,
    agent        text NOT NULL,
    forgotten_at bigint NOT NULL,
    PRIMARY KEY (tenant_id, agent),
    CHECK (tenant_id <> '__ccs_store__')
);

-- The preemption notices queued for each agent: at most one per artifact,
-- naming who preempted the agent there and when, in the caller's clock (the
-- host's wall clock), never the server's. The foreign key refuses a notice
-- for an artifact the tenant does not have, and takes an artifact's notices
-- when its row goes: a notice inserted while a removal of the artifact is in
-- flight waits on the row the removal deletes, and fails once it commits. The
-- calling role may read this table: it holds no secret, and every read names
-- its tenant.
CREATE TABLE ccs_spike.pending_notices (
    tenant_id    text NOT NULL,
    agent        text NOT NULL,
    artifact_id  text NOT NULL,
    preempter    text NOT NULL,
    preempted_at double precision NOT NULL,
    PRIMARY KEY (tenant_id, agent, artifact_id),
    FOREIGN KEY (tenant_id, artifact_id) REFERENCES ccs_spike.artifacts ON DELETE CASCADE,
    CHECK (tenant_id <> '__ccs_store__')
);

-- An artifact's removal deletes its notices through the foreign key, while it
-- holds the artifact's row. The primary key puts the agent before the
-- artifact, so without this index that delete reads every notice the tenant
-- has queued.
CREATE INDEX pending_notices_by_artifact ON ccs_spike.pending_notices (tenant_id, artifact_id);

-- The detector's count of each outcome per artifact, and the artifact's
-- edge: the disk hash and outcome it last counted there, which suppress a
-- repeat until the edge is cleared. One row per artifact, so every
-- coordinator on a tenant shares one edge per artifact. No foreign key: an
-- artifact id the tenant does not hold is counted too, and a removal leaves
-- the row.
CREATE TABLE ccs_spike.foreign_write_counters (
    tenant_id            text NOT NULL,
    artifact_id          text NOT NULL,
    foreign_count        bigint NOT NULL DEFAULT 0,
    mediated_count       bigint NOT NULL DEFAULT 0,
    lag_suppressed_count bigint NOT NULL DEFAULT 0,
    last_counted_hash    text NOT NULL,
    last_counted_outcome text NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, artifact_id),
    CHECK (tenant_id <> '__ccs_store__')
);

-- One row per detector run: the interval it observed, in the caller's clock
-- (the host's wall clock), never the server's, how many ticks it saw and the
-- most artifacts one of them covered. Each registry mints its own run id, so
-- each coordinator writes its own runs, and a read lists every
-- coordinator's runs on the tenant.
CREATE TABLE ccs_spike.foreign_write_observations (
    tenant_id       text NOT NULL,
    run_id          text NOT NULL,
    first_tick_unix double precision NOT NULL,
    last_tick_unix  double precision NOT NULL,
    tick_count      bigint NOT NULL DEFAULT 0,
    covered_count   bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, run_id),
    CHECK (tenant_id <> '__ccs_store__')
);

-- One row per detector run that found nothing it could ever watch: why, and
-- when, in the caller's clock. The calling role may read the three detection
-- tables: they hold no secret, and every read names its tenant.
CREATE TABLE ccs_spike.foreign_write_uncoverable (
    tenant_id        text NOT NULL,
    run_id           text NOT NULL,
    reason           text NOT NULL,
    observed_at_unix double precision NOT NULL,
    PRIMARY KEY (tenant_id, run_id),
    CHECK (tenant_id <> '__ccs_store__')
);

-- How many times each agent's commit of each artifact was refused, for each
-- refusal reason, counted by commit_cas, commit_all and commit_held in the
-- transaction that refused. No foreign key: a removal leaves an artifact's
-- counts, and nothing else deletes them. The calling role may read the table:
-- it holds no secret, and every read names its tenant. Nothing in the script
-- prunes it.
CREATE TABLE ccs_spike.conflict_counters (
    tenant_id   text NOT NULL,
    artifact_id text NOT NULL,
    agent       text NOT NULL,
    reason      text NOT NULL,
    count       bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, artifact_id, agent, reason),
    CHECK (tenant_id <> '__ccs_store__')
);

-- The coordinator epoch: one number per tenant, which only rises. A
-- coordinator's first bind to a tenant writes the row, and advance_epoch alone
-- moves it. No foreign key: the number is the tenant's, not an artifact's. The
-- calling role cannot read this table.
CREATE TABLE IF NOT EXISTS ccs_spike.coordinator_epochs (
    tenant_id text NOT NULL,
    epoch     bigint NOT NULL,
    PRIMARY KEY (tenant_id),
    CHECK (tenant_id <> '__ccs_store__'),
    CHECK (epoch > 0)
);

-- Coordinator epoch advances: for each one the number it set, the reason its
-- caller gave, the login that called and the store's clock. A row is never
-- changed and never removed. The calling role cannot read this table.
CREATE TABLE IF NOT EXISTS ccs_spike.epoch_advances (
    tenant_id   text NOT NULL,
    epoch       bigint NOT NULL,
    reason      text NOT NULL,
    advanced_by text NOT NULL,
    advanced_at bigint NOT NULL,
    PRIMARY KEY (tenant_id, epoch),
    CHECK (tenant_id <> '__ccs_store__'),
    CHECK (reason ~ '[^[:space:]]' AND char_length(reason) <= 500)
);
-- The commit decision: one SECURITY DEFINER plpgsql function owns all four
-- legs. It runs inside the calling statement's transaction; on an autocommit
-- connection the whole decision is one transaction. No role but the owner
-- may call it, so every commit reaches it through commit_cas below.
CREATE FUNCTION ccs_spike.decide_commit_cas(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text,
    p_expected_version bigint,
    p_content_hash text,
    p_commit_token text,
    p_size_tokens bigint,
    p_epoch_token text,
    p_epoch_required boolean,
    OUT outcome text,
    OUT current_version bigint,
    OUT captured_generation bigint,
    OUT owner_gen bigint,
    OUT invalidated text[],
    OUT artifact_name text,
    OUT artifact_size_tokens bigint,
    OUT store_epoch bigint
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

    -- Epoch leg, last: only a commit that passed every other check asks for
    -- the tenant's number.
    IF p_epoch_token IS NOT NULL OR p_epoch_required IS NOT FALSE THEN
        PERFORM pg_advisory_xact_lock_shared(hashtextextended('ccs_spike:epoch:' || p_tenant_id, 0));
        SELECT e.epoch INTO store_epoch FROM coordinator_epochs e WHERE e.tenant_id = p_tenant_id;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'ccs: the tenant has no coordinator epoch'
                USING ERRCODE = 'CC010';
        END IF;
        IF p_epoch_token IS NULL THEN
            outcome := 'epoch_required';
        ELSIF (CASE WHEN p_epoch_token ~ '^[1-9][0-9]{0,18}$'
                    THEN p_epoch_token::numeric > store_epoch ELSE true END) THEN
            outcome := 'cas_unissuable';
        ELSIF p_epoch_token::numeric < store_epoch THEN
            outcome := 'epoch_stale';
        END IF;
    END IF;
    IF outcome IS NOT NULL THEN
        RETURN;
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
        ON CONFLICT (tenant_id, artifact_id, commit_token) DO UPDATE SET won_version = excluded.won_version
            WHERE t.won_version <> 0;
    IF NOT FOUND AND p_commit_token IS NOT NULL THEN
        RAISE EXCEPTION 'ccs: the commit was cancelled'
            USING ERRCODE = 'CC011';
    END IF;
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

-- The public commit, called as one SELECT: the decision's answer, unchanged,
-- and when the decision refused, one more count of that refusal under the
-- artifact, the committer and the reason, in the same transaction, so a
-- refusal and its count land together or not at all. A win, corruption and a
-- number the store never gave out are not counted.
CREATE FUNCTION ccs_spike.commit_cas(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text,
    p_expected_version bigint,
    p_content_hash text,
    p_commit_token text,
    p_size_tokens bigint,
    p_epoch_token text,
    p_epoch_required boolean,
    OUT outcome text,
    OUT current_version bigint,
    OUT captured_generation bigint,
    OUT owner_gen bigint,
    OUT invalidated text[],
    OUT artifact_name text,
    OUT artifact_size_tokens bigint,
    OUT store_epoch bigint
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    SELECT d.outcome, d.current_version, d.captured_generation, d.owner_gen, d.invalidated,
           d.artifact_name, d.artifact_size_tokens, d.store_epoch
        INTO outcome, current_version, captured_generation, owner_gen, invalidated,
             artifact_name, artifact_size_tokens, store_epoch
        FROM ccs_spike.decide_commit_cas(
            p_tenant_id, p_artifact_id, p_agent, p_expected_version, p_content_hash, p_commit_token, p_size_tokens,
            p_epoch_token, p_epoch_required
        ) d;
    IF outcome IN ('version_mismatch', 'other_holder', 'stale_read_generation',
                   'epoch_stale', 'epoch_required') THEN
        INSERT INTO conflict_counters AS c (tenant_id, artifact_id, agent, reason, count)
            VALUES (p_tenant_id, p_artifact_id, p_agent, outcome, 1)
            ON CONFLICT (tenant_id, artifact_id, agent, reason) DO UPDATE SET count = c.count + 1;
    END IF;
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
-- NULL, and nothing is written or counted; otherwise the call is exactly
-- commit_cas, which counts a refusal.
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
    p_epoch_token text,
    p_epoch_required boolean,
    OUT outcome text,
    OUT current_version bigint,
    OUT captured_generation bigint,
    OUT owner_gen bigint,
    OUT invalidated text[],
    OUT artifact_name text,
    OUT artifact_size_tokens bigint,
    OUT moved_ids text[],
    OUT moved_versions bigint[],
    OUT store_epoch bigint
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
           c.artifact_name, c.artifact_size_tokens, c.store_epoch
        INTO outcome, current_version, captured_generation, owner_gen, invalidated,
             artifact_name, artifact_size_tokens, store_epoch
        FROM ccs_spike.commit_cas(
            p_tenant_id, p_artifact_id, p_agent, p_expected_version, p_content_hash, p_commit_token, p_size_tokens,
            p_epoch_token, p_epoch_required
        ) c;
END;
$ccs$;

-- Commit several artifacts at once, all or none. Every member's anchor is
-- taken first, in one order every batch shares, so two batches over the same
-- artifacts never deadlock; a missing member is a loud error before anything
-- is decided. Each member is then decided from its own read, in the same order
-- of legs as commit_cas: corruption on any member ends the call at once,
-- counting nothing, and any refused member refuses the batch, returning every
-- refused member with its pair and writing nothing but one more count of each
-- member's refusal, as commit_cas counts one. A member that must be new is
-- refused as a version mismatch once the artifact has recorded content or a
-- second version: a first read records content without moving the version. When
-- no member is refused, the one number the batch names is checked, and a refusal
-- of it is every member's. Otherwise every member takes a won commit's writes.
-- No member write adds a writer, so the call opens no subtransaction.
CREATE FUNCTION ccs_spike.commit_all(
    p_tenant_id text,
    p_agent text,
    p_artifact_ids text[],
    p_expected_versions bigint[],
    p_content_hashes text[],
    p_size_tokens bigint[],
    p_commit_tokens text[],
    p_must_be_new boolean[],
    p_epoch_token text,
    p_epoch_required boolean
)
RETURNS TABLE (
    member text,
    outcome text,
    current_version bigint,
    captured_generation bigint,
    owner_gen bigint,
    invalidated text[],
    artifact_name text,
    artifact_size_tokens bigint,
    store_epoch bigint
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
    v_captured bigint[];
    v_owners bigint[];
    v_version bigint;
    v_content_hash text;
    v_refused boolean := false;
    v_refused_ids text[] := '{}';
    v_refused_reasons text[] := '{}';
BEGIN
    -- A comparison with NULL is never true, so a member without an expected
    -- version, or without a word on whether it must be new, would pass its
    -- check; refuse the batch first.
    IF p_expected_versions IS NULL OR array_position(p_expected_versions, NULL) IS NOT NULL
       OR cardinality(p_expected_versions) IS DISTINCT FROM cardinality(p_artifact_ids)
       OR p_must_be_new IS NULL OR array_position(p_must_be_new, NULL) IS NOT NULL
       OR cardinality(p_must_be_new) IS DISTINCT FROM cardinality(p_artifact_ids) THEN
        RAISE EXCEPTION 'ccs: no expected version, or no word on whether it must be new, for a member of the batch'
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
        SELECT a.version, a.owner_generation, a.content_hash, s.read_generation
            INTO STRICT current_version, owner_gen, v_content_hash, captured_generation
            FROM artifacts a
            LEFT JOIN agent_states s
              ON s.tenant_id = a.tenant_id AND s.artifact_id = a.artifact_id AND s.agent = p_agent
            WHERE a.tenant_id = p_tenant_id AND a.artifact_id = member;
        outcome := NULL;
        IF p_expected_versions[v_i] > current_version THEN
            outcome := 'corruption';
            RETURN NEXT;
            RETURN;
        ELSIF p_expected_versions[v_i] < current_version
              OR (p_must_be_new[v_i] AND (current_version > 1 OR coalesce(v_content_hash, '') <> '')) THEN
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
            v_refused_ids := v_refused_ids || member;
            v_refused_reasons := v_refused_reasons || outcome;
            RETURN NEXT;
        END IF;
        v_versions[v_i] := current_version;
        v_captured[v_i] := captured_generation;
        v_owners[v_i] := owner_gen;
    END LOOP;
    -- The epoch last, once for the batch. A number the store never gave out is
    -- returned for every member and, like corruption, counted for none.
    IF NOT v_refused THEN
        IF p_epoch_token IS NOT NULL OR p_epoch_required IS NOT FALSE THEN
            PERFORM pg_advisory_xact_lock_shared(hashtextextended('ccs_spike:epoch:' || p_tenant_id, 0));
            SELECT e.epoch INTO store_epoch FROM coordinator_epochs e WHERE e.tenant_id = p_tenant_id;
            IF NOT FOUND THEN
                RAISE EXCEPTION 'ccs: the tenant has no coordinator epoch'
                    USING ERRCODE = 'CC010';
            END IF;
            IF p_epoch_token IS NULL THEN
                outcome := 'epoch_required';
            ELSIF (CASE WHEN p_epoch_token ~ '^[1-9][0-9]{0,18}$'
                        THEN p_epoch_token::numeric > store_epoch ELSE true END) THEN
                outcome := 'cas_unissuable';
            ELSIF p_epoch_token::numeric < store_epoch THEN
                outcome := 'epoch_stale';
            END IF;
        END IF;
        IF outcome IS NOT NULL THEN
            v_refused := true;
            FOREACH v_i IN ARRAY v_order LOOP
                member := p_artifact_ids[v_i];
                current_version := v_versions[v_i];
                captured_generation := v_captured[v_i];
                owner_gen := v_owners[v_i];
                IF outcome <> 'cas_unissuable' THEN
                    v_refused_ids := v_refused_ids || member;
                    v_refused_reasons := v_refused_reasons || outcome;
                END IF;
                RETURN NEXT;
            END LOOP;
        END IF;
    END IF;
    -- Count the refused members only here, once no later member can still
    -- turn the batch into corruption, which counts nothing.
    IF v_refused THEN
        INSERT INTO conflict_counters AS c (tenant_id, artifact_id, agent, reason, count)
            SELECT p_tenant_id, r.refused_id, p_agent, r.refused_reason, 1
            FROM unnest(v_refused_ids, v_refused_reasons) AS r(refused_id, refused_reason)
            ON CONFLICT (tenant_id, artifact_id, agent, reason) DO UPDATE SET count = c.count + 1;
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
            ON CONFLICT (tenant_id, artifact_id, commit_token) DO UPDATE SET won_version = excluded.won_version
                WHERE t.won_version <> 0;
        IF NOT FOUND AND p_commit_tokens[v_i] IS NOT NULL THEN
            RAISE EXCEPTION 'ccs: the commit was cancelled'
                USING ERRCODE = 'CC011';
        END IF;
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
--   * taking MODIFIED or EXCLUSIVE records the grant's time and clears the
--     reclaim cause; leaving them drops the time;
--   * any state but INVALID, when observed, records the version seen.
-- Both times are the store's clock, read once the anchor is held, so a call
-- that waited is stamped when it went on. The caller's tick is ignored.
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
    v_now bigint;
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
    v_now := floor(extract(epoch FROM clock_timestamp()))::bigint;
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
    v_granted := CASE WHEN v_new_me AND NOT v_prev_me THEN v_now
                      WHEN v_prev_me AND NOT v_new_me THEN NULL
                      ELSE v_prior_granted END;
    v_reclaim_trigger := CASE WHEN v_new_me AND NOT v_prev_me THEN NULL
                              WHEN v_prev_me AND p_state = 'INVALID' AND p_reclaims THEN p_trigger
                              ELSE v_prior_trigger END;
    v_reclaim_tick := CASE WHEN v_new_me AND NOT v_prev_me THEN NULL
                           WHEN v_prev_me AND p_state = 'INVALID' AND p_reclaims THEN v_now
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
-- unconditional. A missing artifact is a loud error either way. It takes no
-- coordinator epoch and compares none: commit_held calls it after its own
-- checks, and a direct call is not compared.
CREATE FUNCTION ccs_spike.persist_artifact(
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
        ON CONFLICT (tenant_id, artifact_id, commit_token) DO UPDATE SET won_version = excluded.won_version
            WHERE t.won_version <> 0;
    IF NOT FOUND AND p_commit_token IS NOT NULL THEN
        RAISE EXCEPTION 'ccs: the commit was cancelled'
            USING ERRCODE = 'CC011';
    END IF;
    outcome := 'win';
END;
$ccs$;

-- Cancel a commit whose answer was lost: say the version its token won
-- (recorded), or make sure that it never lands (cancelled). Its caller cannot
-- read that off the store. The commit may still wait for a lock, or not have
-- been read by the server at all, and neither shows, so a token that is not
-- there proves nothing. This writes the token itself, as cancelled, unless it is
-- there: a commit that comes to write it afterwards is refused and changes
-- nothing. One that wrote it and is still open is waited for. Asking again gives
-- the same answer. The anchor row is locked against a removal, so that no row is
-- left behind for a removed artifact, of which nothing can be said (missing).
-- That waits too for a commit under a basis that names the artifact and for an
-- effect begin on it, which lock the anchor for themselves, and for no other
-- commit. It commits with synchronous_commit on, whatever the session asks for: a
-- cancel lost in a crash would let the commit land after all, and a win it reports
-- is on disk by then.
CREATE FUNCTION ccs_spike.cancel_commit(
    p_tenant_id text,
    p_artifact_id text,
    p_commit_token text,
    OUT outcome text,
    OUT won_version bigint
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    PERFORM set_config('synchronous_commit', 'on', true);
    IF p_commit_token IS NULL THEN
        RAISE EXCEPTION 'ccs: no commit token to cancel'
            USING ERRCODE = 'CC002';
    END IF;
    PERFORM 1 FROM anchor n
        WHERE n.tenant_id = p_tenant_id AND n.artifact_id = p_artifact_id
        FOR KEY SHARE;
    IF NOT FOUND THEN
        outcome := 'missing'; RETURN;
    END IF;
    INSERT INTO commit_tokens AS t (tenant_id, artifact_id, commit_token, won_version)
        VALUES (p_tenant_id, p_artifact_id, p_commit_token, 0)
        ON CONFLICT (tenant_id, artifact_id, commit_token) DO UPDATE SET won_version = t.won_version
        RETURNING nullif(t.won_version, 0) INTO won_version;
    outcome := CASE WHEN won_version IS NULL THEN 'cancelled' ELSE 'recorded' END;
END;
$ccs$;

-- Pin a session's cut and bind its owner, together or not at all. Every
-- version is read in one statement, so the cut is one consistent snapshot of
-- committed writes, a batch included, and the pins are written from exactly
-- those values. No anchor is taken: nothing here writes an artifact. An
-- artifact exists when its anchor does, as for every other function, so the
-- reserved sentinel key reads as missing. Any missing id returns the lowest
-- one and writes nothing. It takes the session's lock first, the one a release
-- takes, so a release never runs between its writes.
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
    PERFORM pg_advisory_xact_lock(hashtextextended(p_tenant_id || ':' || encode(sha256(decode(p_session_key, 'hex')), 'hex'), 0));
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
-- handle that names nothing changes nothing. Under the session's lock, a
-- capture in flight lands first and its rows go too.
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
    PERFORM pg_advisory_xact_lock(hashtextextended(p_tenant_id || ':' || p_reap_handle, 0));
    DELETE FROM session_pins p WHERE p.tenant_id = p_tenant_id AND p.reap_handle = p_reap_handle;
    DELETE FROM session_meta m WHERE m.tenant_id = p_tenant_id AND m.reap_handle = p_reap_handle;
END;
$ccs$;

-- Mark or clear an agent's in-flight transient state, in the same lock chain.
-- A mark is stamped with the store's clock once the anchor is held, whatever
-- tick the caller sent. Marking creates an INVALID row when the agent has
-- none; a missing artifact is a loud error. Clearing a missing artifact or row
-- changes nothing.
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
        VALUES (p_tenant_id, p_artifact_id, p_agent, 'INVALID', p_transient, floor(extract(epoch FROM clock_timestamp()))::bigint)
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

-- Write a checkpoint's header and every member, all or none. Both arrive as
-- jsonb and are read through the tables' own row types. A duplicate id or
-- member path refuses the whole manifest.
CREATE FUNCTION ccs_spike.create_checkpoint(
    p_tenant_id text,
    p_header jsonb,
    p_members jsonb
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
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
        USING ERRCODE = 'CC004';
END;
$ccs$;

-- A checkpoint's restore labels, each one statement that reports whether a
-- row matched.
CREATE FUNCTION ccs_spike.set_checkpoint_restore_status(
    p_tenant_id text,
    p_checkpoint_id text,
    p_status text,
    p_updated_at double precision
)
RETURNS boolean
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    UPDATE workspace_checkpoints c SET restore_status = p_status, restore_updated_at = p_updated_at
        WHERE c.tenant_id = p_tenant_id AND c.checkpoint_id = p_checkpoint_id;
    RETURN FOUND;
END;
$ccs$;

CREATE FUNCTION ccs_spike.set_checkpoint_member_restore(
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
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    UPDATE workspace_checkpoint_members m
        SET restore_outcome = p_restore_outcome, deleted_at_restore = p_deleted_at_restore
        WHERE m.tenant_id = p_tenant_id AND m.checkpoint_id = p_checkpoint_id AND m.member_path = p_member_path;
    RETURN FOUND;
END;
$ccs$;

-- A member's pin state; a NULL restore tier leaves the tier as it was.
CREATE FUNCTION ccs_spike.set_checkpoint_member_pin(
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
SET search_path = ccs_spike, pg_temp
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
CREATE FUNCTION ccs_spike.adjust_checkpoint_pin_refcount(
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
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    SELECT c.pin_refcount INTO current_count FROM workspace_checkpoints c
        WHERE c.tenant_id = p_tenant_id AND c.checkpoint_id = p_checkpoint_id
        FOR UPDATE;
    IF NOT FOUND THEN
        outcome := 'missing'; RETURN;
    END IF;
    IF current_count + p_delta < 0 THEN
        outcome := 'negative'; RETURN;
    END IF;
    UPDATE workspace_checkpoints c SET pin_refcount = c.pin_refcount + p_delta
        WHERE c.tenant_id = p_tenant_id AND c.checkpoint_id = p_checkpoint_id
        RETURNING c.pin_refcount INTO current_count;
    outcome := 'win';
END;
$ccs$;

-- First claim wins: one conditional update sets the holder only where none is
-- set. When it matches nothing, a fresh statement reads the holder that won,
-- or NULL when the checkpoint does not exist.
CREATE FUNCTION ccs_spike.claim_checkpoint_registration(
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
SET search_path = ccs_spike, pg_temp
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
$ccs$;

-- What a transfer decides on, one entry per requested path in request order:
-- the artifact's version (NULL when it has no anchor), its transfer record,
-- the presented holder's state, and whether another agent holds the path for
-- writing; and whether the successor is known: it has a principal bound in
-- the tenant, or holds a grant row on any artifact there. The binding decides
-- from this document and the apply below checks it again under the anchors,
-- so a principal bound in between makes the apply decide again.
CREATE FUNCTION ccs_spike.transfer_paths(
    p_tenant_id text,
    p_artifact_ids text[],
    p_holders text[],
    p_successor text
)
RETURNS jsonb
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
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
                  AND o.state IN ('MODIFIED', 'EXCLUSIVE')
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
CREATE FUNCTION ccs_spike.transfer_grants(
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
SET search_path = ccs_spike, pg_temp
AS $ccs$
DECLARE
    v_id text;
    v_fresh jsonb;
BEGIN
    IF EXISTS (SELECT 1 FROM jsonb_array_elements(p_writes) r WHERE NOT (r->>'artifact_id' = ANY(p_artifact_ids)))
       OR EXISTS (SELECT 1 FROM unnest(p_moves) m(id) WHERE NOT (m.id = ANY(p_artifact_ids))) THEN
        RAISE EXCEPTION 'ccs: a transfer writes a path the request does not name'
            USING ERRCODE = 'CC005';
    END IF;
    FOR v_id IN SELECT u.id FROM unnest(p_artifact_ids) u(id) ORDER BY u.id COLLATE "C" LOOP
        UPDATE anchor SET forced_writes = forced_writes + 1
            WHERE tenant_id = p_tenant_id AND artifact_id = v_id;
    END LOOP;
    v_fresh := transfer_paths(p_tenant_id, p_artifact_ids, p_holders, p_successor);
    IF v_fresh IS DISTINCT FROM p_seen THEN
        outcome := 'moved'; views := v_fresh::text; RETURN;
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
    PERFORM set_agent_state(p_tenant_id, m.id, p_holders[array_position(p_artifact_ids, m.id)], 'INVALID',
                            'handoff', p_tick, p_bumps_epoch, false, false, false, true)
        FROM unnest(p_moves) m(id);
    outcome := 'win';
END;
$ccs$;

-- Relabel a path's record, after the path's anchor, so a label never changes
-- between a transfer's decision and its write. Returns whether a record was
-- there to relabel.
CREATE FUNCTION ccs_spike.set_transfer_status(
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
SET search_path = ccs_spike, pg_temp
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
CREATE FUNCTION ccs_spike.evict_transfer_records(
    p_tenant_id text,
    p_cutoff double precision
)
RETURNS integer
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
DECLARE
    v_count integer;
BEGIN
    DELETE FROM transfer_records t USING artifacts a
        WHERE t.tenant_id = p_tenant_id AND a.tenant_id = t.tenant_id AND a.artifact_id = t.artifact_id
          AND NOT (a.version = t.version_at_transfer AND t.status NOT IN ('declined', 'withdrawn'))
          AND greatest(t.updated_at, extract(epoch FROM a.updated_at)::double precision) < p_cutoff;
    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END;
$ccs$;

-- Register an artifact at the version given, under an id and a name no live
-- artifact has, at the owner generation its name continues from. The anchor
-- comes first: a live anchor means the id is registered, and one a removal
-- in flight still holds is waited out. Then the name's lock, and only then,
-- in statements of their own, the refusals: an id that was removed, or a name
-- a live artifact has. A refusal writes nothing.
CREATE FUNCTION ccs_spike.register_artifact(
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
SET search_path = ccs_spike, pg_temp
AS $ccs$
DECLARE
    v_generation bigint;
BEGIN
    IF p_artifact_id IS NULL OR p_name IS NULL OR p_version IS NULL THEN
        RAISE EXCEPTION 'ccs: no id, name or version to register'
            USING ERRCODE = 'CC002';
    END IF;
    INSERT INTO anchor (tenant_id, artifact_id) VALUES (p_tenant_id, p_artifact_id)
        ON CONFLICT (tenant_id, artifact_id) DO NOTHING;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: artifact % is registered already', p_artifact_id
            USING ERRCODE = 'CC006';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('artifact name:' || p_tenant_id || ':' || p_name, 0));
    IF EXISTS (
        SELECT 1 FROM retired_artifact_ids r WHERE r.tenant_id = p_tenant_id AND r.artifact_id = p_artifact_id
    ) THEN
        RAISE EXCEPTION 'ccs: artifact % was removed and is never registered again', p_artifact_id
            USING ERRCODE = 'CC006';
    END IF;
    IF EXISTS (SELECT 1 FROM artifacts a WHERE a.tenant_id = p_tenant_id AND a.name = p_name) THEN
        RAISE EXCEPTION 'ccs: the name % is registered already', p_name
            USING ERRCODE = 'CC006';
    END IF;
    v_generation := (SELECT coalesce(max(r.last_owner_generation) + 1, 0)
        FROM removed_names r WHERE r.tenant_id = p_tenant_id AND r.name = p_name);
    INSERT INTO artifacts (tenant_id, artifact_id, name, version, owner_generation, content_hash, size_tokens,
                           updated_at)
        VALUES (p_tenant_id, p_artifact_id, p_name, p_version, v_generation, p_content_hash, p_size_tokens, now());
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
CREATE FUNCTION ccs_spike.remove_artifact(
    p_tenant_id text,
    p_artifact_id text
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
DECLARE
    v_name text;
    v_generation bigint;
BEGIN
    IF p_artifact_id IS NULL THEN
        RAISE EXCEPTION 'ccs: no id to remove'
            USING ERRCODE = 'CC002';
    END IF;
    DELETE FROM anchor n WHERE n.tenant_id = p_tenant_id AND n.artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    SELECT a.name, a.owner_generation INTO v_name, v_generation
        FROM artifacts a WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;
    PERFORM pg_advisory_xact_lock(hashtextextended('artifact name:' || p_tenant_id || ':' || v_name, 0));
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
CREATE FUNCTION ccs_spike.resolve_or_register(
    p_tenant_id text,
    p_new_artifact_id text,
    p_name text,
    p_content_hash text
)
RETURNS text
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
DECLARE
    v_found text;
    v_generation bigint;
BEGIN
    IF p_new_artifact_id IS NULL OR p_name IS NULL THEN
        RAISE EXCEPTION 'ccs: no id or name to resolve'
            USING ERRCODE = 'CC002';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('artifact name:' || p_tenant_id || ':' || p_name, 0));
    SELECT a.artifact_id INTO v_found
        FROM artifacts a
        JOIN anchor n ON n.tenant_id = a.tenant_id AND n.artifact_id = a.artifact_id
        WHERE a.tenant_id = p_tenant_id AND a.name = p_name;
    IF FOUND THEN
        RETURN v_found;
    END IF;
    INSERT INTO anchor (tenant_id, artifact_id) VALUES (p_tenant_id, p_new_artifact_id);
    v_generation := (SELECT coalesce(max(r.last_owner_generation) + 1, 0)
        FROM removed_names r WHERE r.tenant_id = p_tenant_id AND r.name = p_name);
    INSERT INTO artifacts (tenant_id, artifact_id, name, version, owner_generation, content_hash, size_tokens,
                           updated_at)
        VALUES (p_tenant_id, p_new_artifact_id, p_name, 1, v_generation, p_content_hash, NULL, now());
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
CREATE FUNCTION ccs_spike.record_first_content(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text,
    p_content_hash text
)
RETURNS boolean
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    IF p_artifact_id IS NULL OR p_agent IS NULL OR p_content_hash IS NULL THEN
        RAISE EXCEPTION 'ccs: no id, reader or hash for a first content'
            USING ERRCODE = 'CC002';
    END IF;
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    UPDATE artifacts a SET content_hash = p_content_hash
        WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id
          AND a.version = 1 AND coalesce(a.content_hash, '') = ''
          AND a.owner_generation = (SELECT coalesce(max(r.last_owner_generation) + 1, 0)
              FROM removed_names r WHERE r.tenant_id = p_tenant_id AND r.name = a.name)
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
$ccs$;

-- Bind a principal and its mint nonce to an identity on its first claim,
-- and return the pair bound to it, this claim's or an earlier one's. The
-- insert and the read are two statements: a claim that meets a concurrent
-- first claim's row waits for that claim to commit, and the read, a fresh
-- statement after the wait, sees the winner's pair. A single statement would
-- read from before the wait and find nothing. A missing identity, principal
-- or nonce is refused before anything is written.
CREATE FUNCTION ccs_spike.bind_caller_principal(
    p_tenant_id text,
    p_identity text,
    p_principal text,
    p_mint_nonce text,
    OUT bound_principal text,
    OUT bound_nonce text
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    IF p_identity IS NULL OR p_principal IS NULL OR p_mint_nonce IS NULL THEN
        RAISE EXCEPTION 'ccs: no identity, principal or mint nonce to bind'
            USING ERRCODE = 'CC002';
    END IF;
    INSERT INTO caller_principals (tenant_id, identity, principal, mint_nonce)
        VALUES (p_tenant_id, p_identity, p_principal, p_mint_nonce)
        ON CONFLICT (tenant_id, identity) DO NOTHING;
    SELECT c.principal, c.mint_nonce INTO bound_principal, bound_nonce
        FROM caller_principals c WHERE c.tenant_id = p_tenant_id AND c.identity = p_identity;
END;
$ccs$;

-- The principal bound to one identity, or NULL when none is.
CREATE FUNCTION ccs_spike.get_caller_principal(
    p_tenant_id text,
    p_identity text
)
RETURNS text
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
    SELECT c.principal FROM caller_principals c WHERE c.tenant_id = p_tenant_id AND c.identity = p_identity
$ccs$;

-- The record for one key, or no row for a key never begun.
CREATE OR REPLACE FUNCTION ccs_spike.effect_read(
    p_tenant_id text,
    p_key text
)
RETURNS TABLE (key text, payload_digest text, state text, owner text, basis text,
               begun_at double precision, settled_at double precision, settled_by text,
               evidence_digest text)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
    SELECT e.key, e.payload_digest, e.state, e.owner, e.basis, e.begun_at, e.settled_at, e.settled_by,
           e.evidence_digest
        FROM effect_records e WHERE e.tenant_id = p_tenant_id AND e.key = p_key
$ccs$;

-- What a begin decides its basis on: every row whose id or name is asked,
-- with its version and owner generation, in id order. The binding decides
-- from this document and the begin below reads it again under the rows'
-- anchors, so any change in between makes the binding decide again.
CREATE OR REPLACE FUNCTION ccs_spike.effect_basis_view(
    p_tenant_id text,
    p_artifact_ids text[],
    p_names text[]
)
RETURNS jsonb
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
    SELECT coalesce(jsonb_agg(jsonb_build_object(
        'artifact_id', a.artifact_id,
        'name', a.name,
        'version', a.version,
        'owner_generation', a.owner_generation
    ) ORDER BY a.artifact_id COLLATE "C"), '[]'::jsonb)
    FROM artifacts a
    WHERE a.tenant_id = p_tenant_id AND (a.artifact_id = ANY(p_artifact_ids) OR a.name = ANY(p_names))
$ccs$;

-- Admit a begin the binding decided to admit, or say why not. The anchors of
-- the rows the decision read are locked first, in one shared order, so no
-- commit to a basis input lands between the compare below and the insert.
-- The key is then read in a fresh statement: a key recorded meanwhile answers
-- recorded before any compare, since a recorded key answers by its record.
-- The basis rows are read again and any difference from what was decided on
-- answers moved, writing nothing. Otherwise the commit is pinned durable and
-- the record inserted; of two racing begins on one key the second waits for
-- the first's row and inserts nothing, answering recorded. An admission
-- reports whether its own commit is written durably. A decision record of
-- this begin, when one is kept, is appended here in this same transaction.
-- A missing or malformed input, the store's reserved tenant included, is
-- refused before anything is written, so no constraint error repeats a value.
CREATE OR REPLACE FUNCTION ccs_spike.effect_begin_apply(
    p_tenant_id text,
    p_key text,
    p_key_sha256 text,
    p_payload_digest text,
    p_owner text,
    p_basis text,
    p_basis_digest text,
    p_begun_at double precision,
    p_artifact_ids text[],
    p_names text[],
    p_seen jsonb,
    OUT outcome text,
    OUT durable boolean
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    IF p_tenant_id IS NULL OR p_tenant_id = '__ccs_store__'
       OR p_key IS NULL OR p_key_sha256 IS NULL OR p_payload_digest IS NULL OR p_owner IS NULL
       OR p_basis IS NULL OR p_basis_digest IS NULL OR p_begun_at IS NULL OR p_artifact_ids IS NULL
       OR p_names IS NULL OR p_seen IS NULL
       OR p_key_sha256 !~ '^[0-9a-f]{64}$' OR p_payload_digest !~ '^[0-9a-f]{64}$' OR p_basis_digest !~ '^[0-9a-f]{64}$'
       OR p_owner !~ '^[0-9a-f]{32}$' OR p_begun_at IN ('NaN', 'Infinity', '-Infinity') THEN
        RAISE EXCEPTION 'ccs: an effect begin input is missing or malformed'
            USING ERRCODE = 'CC008';
    END IF;
    PERFORM 1 FROM (
        SELECT n.artifact_id FROM anchor n
        WHERE n.tenant_id = p_tenant_id
          AND n.artifact_id IN (SELECT s->>'artifact_id' FROM jsonb_array_elements(p_seen) s)
        ORDER BY n.artifact_id COLLATE "C"
        FOR UPDATE
    ) locked;
    IF EXISTS (SELECT 1 FROM effect_records e WHERE e.tenant_id = p_tenant_id AND e.key = p_key) THEN
        outcome := 'recorded'; RETURN;
    END IF;
    IF effect_basis_view(p_tenant_id, p_artifact_ids, p_names) IS DISTINCT FROM p_seen THEN
        outcome := 'moved'; RETURN;
    END IF;
    PERFORM set_config('synchronous_commit', 'on', true);
    INSERT INTO effect_records (tenant_id, key, key_sha256, payload_digest, state, owner, basis, basis_digest,
                                begun_at)
        VALUES (p_tenant_id, p_key, p_key_sha256, p_payload_digest, 'unknown', p_owner, p_basis,
                p_basis_digest, p_begun_at)
        ON CONFLICT (tenant_id, key) DO NOTHING;
    IF NOT FOUND THEN
        outcome := 'recorded'; RETURN;
    END IF;
    outcome := 'admitted';
    durable := current_setting('synchronous_commit') <> 'off' AND current_setting('fsync') = 'on';
END;
$ccs$;

-- Settle a record the binding decided may be settled, fenced on it still
-- being unknown, with the commit pinned durable. Returns whether this call
-- settled it; false says another settle came first, and nothing changed. A
-- missing or malformed input, the store's reserved tenant included, or a state
-- a settle may not record, is refused before anything is written.
CREATE OR REPLACE FUNCTION ccs_spike.effect_settle_apply(
    p_tenant_id text,
    p_key text,
    p_state text,
    p_settled_at double precision,
    p_settled_by text,
    p_evidence_digest text
)
RETURNS boolean
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    IF p_tenant_id IS NULL OR p_tenant_id = '__ccs_store__'
       OR p_key IS NULL OR p_state IS NULL OR p_settled_at IS NULL OR p_settled_by IS NULL
       OR p_evidence_digest IS NULL
       OR p_state NOT IN ('confirmed', 'rejected') OR p_settled_by !~ '^[0-9a-f]{32}$'
       OR p_evidence_digest !~ '^[0-9a-f]{64}$' OR p_settled_at IN ('NaN', 'Infinity', '-Infinity') THEN
        RAISE EXCEPTION 'ccs: an effect settle input is missing or malformed'
            USING ERRCODE = 'CC008';
    END IF;
    PERFORM set_config('synchronous_commit', 'on', true);
    UPDATE effect_records e
        SET state = p_state, settled_at = p_settled_at, settled_by = p_settled_by,
            evidence_digest = p_evidence_digest
        WHERE e.tenant_id = p_tenant_id AND e.key = p_key AND e.state = 'unknown';
    RETURN FOUND;
END;
$ccs$;

-- Stamp an agent's heartbeat with the store's clock, which is what a sweep
-- compares it with. The caller's tick is ignored. The clock is read once the
-- agent's row is held, so a heartbeat that waited behind another is never
-- stamped earlier than it, and a stamp left ahead of the clock is replaced. A
-- missing agent or tick is refused before anything is written.
CREATE FUNCTION ccs_spike.record_heartbeat(
    p_tenant_id text,
    p_agent text,
    p_tick bigint
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    IF p_agent IS NULL OR p_tick IS NULL THEN
        RAISE EXCEPTION 'ccs: no agent or tick for a heartbeat'
            USING ERRCODE = 'CC002';
    END IF;
    INSERT INTO heartbeats (tenant_id, agent, last_tick) VALUES (p_tenant_id, p_agent, floor(extract(epoch FROM clock_timestamp()))::bigint)
        ON CONFLICT (tenant_id, agent) DO UPDATE SET last_tick = floor(extract(epoch FROM clock_timestamp()))::bigint;
END;
$ccs$;

-- Record a reclamation's trigger on one agent's row, stamped with the store's
-- clock after the artifact's anchor. The caller's tick is ignored. An
-- artifact with no anchor, or an agent with no row on it, changes nothing and
-- raises nothing.
CREATE FUNCTION ccs_spike.record_last_reclamation(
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
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    IF p_artifact_id IS NULL OR p_agent IS NULL THEN
        RAISE EXCEPTION 'ccs: no artifact or agent for a reclamation record'
            USING ERRCODE = 'CC002';
    END IF;
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    UPDATE agent_states s SET last_reclaim_trigger = p_trigger, last_reclaim_tick = floor(extract(epoch FROM clock_timestamp()))::bigint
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
CREATE FUNCTION ccs_spike.forget_agent(
    p_tenant_id text,
    p_agent text
)
RETURNS bigint
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
DECLARE
    v_ids text[];
    v_id text;
    v_anchored text[] := '{}';
    v_held text;
    v_removed bigint;
BEGIN
    IF p_agent IS NULL THEN
        RAISE EXCEPTION 'ccs: no agent to forget'
            USING ERRCODE = 'CC002';
    END IF;
    SELECT coalesce(array_agg(s.artifact_id ORDER BY s.artifact_id COLLATE "C"), '{}') INTO v_ids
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
        WHERE s.tenant_id = p_tenant_id AND s.agent = p_agent AND s.state IN ('MODIFIED', 'EXCLUSIVE')
        ORDER BY s.artifact_id COLLATE "C"
        LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'ccs: agent % holds a write grant on artifact %', p_agent, v_held
            USING ERRCODE = 'CC007';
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
    PERFORM pg_advisory_xact_lock(hashtextextended('preemption notice:' || p_tenant_id || ':' || p_agent, 0));
    DELETE FROM pending_notices n WHERE n.tenant_id = p_tenant_id AND n.agent = p_agent;
    INSERT INTO forgotten_agents AS f (tenant_id, agent, forgotten_at)
        SELECT p_tenant_id, p_agent, floor(extract(epoch FROM clock_timestamp()))::bigint WHERE p_tenant_id <> '__ccs_store__'
        ON CONFLICT (tenant_id, agent) DO UPDATE SET forgotten_at = greatest(f.forgotten_at, excluded.forgotten_at);
    RETURN v_removed;
END;
$ccs$;

-- The pairs a sweep would act on, in the order every batch shares. A pair is
-- judged again before it is moved, so a listed pair may be left alone. The
-- thresholds are seconds; a missing one, one that is not finite or one below
-- 1 is refused. It first drops each mark of a forgotten agent that is past its
-- horizon and that no row of the agent still needs.
CREATE FUNCTION ccs_spike.sweep_candidates(
    p_tenant_id text,
    p_transient_sec double precision,
    p_heartbeat_sec double precision,
    p_max_hold_sec double precision
)
RETURNS TABLE (artifact_id text, agent text)
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    IF NOT coalesce(p_transient_sec >= 1 AND p_transient_sec < 'Infinity'
                    AND p_heartbeat_sec >= 1 AND p_heartbeat_sec < 'Infinity'
                    AND p_max_hold_sec >= 1 AND p_max_hold_sec < 'Infinity', false) THEN
        RAISE EXCEPTION 'ccs: a sweep threshold is missing, not finite or below 1 second'
            USING ERRCODE = 'CC002';
    END IF;
    DELETE FROM forgotten_agents f
        WHERE f.tenant_id = p_tenant_id
          AND floor(extract(epoch FROM now()))::bigint - f.forgotten_at >= 300
          AND NOT EXISTS (
              SELECT 1 FROM agent_states s
              WHERE s.tenant_id = f.tenant_id AND s.agent = f.agent
                AND (s.state = 'SHARED' OR s.transient_state IS NOT NULL
                     OR (s.state IN ('MODIFIED', 'EXCLUSIVE')
                         AND (s.granted_at_tick IS NULL
                              OR s.granted_at_tick <= f.forgotten_at + 300)))
          );
    RETURN QUERY
        SELECT s.artifact_id, s.agent
        FROM agent_states s
        LEFT JOIN heartbeats h ON h.tenant_id = s.tenant_id AND h.agent = s.agent
        LEFT JOIN forgotten_agents f ON f.tenant_id = s.tenant_id AND f.agent = s.agent
        WHERE s.tenant_id = p_tenant_id
          AND CASE WHEN s.transient_state IS NOT NULL THEN
                       CASE WHEN floor(extract(epoch FROM now()))::bigint - s.transient_tick >= p_transient_sec THEN 'timeout' END
                   WHEN s.state IN ('MODIFIED', 'EXCLUSIVE') THEN
                       CASE WHEN h.last_tick IS NULL OR floor(extract(epoch FROM now()))::bigint - h.last_tick >= p_heartbeat_sec
                                THEN 'reclaim_heartbeat'
                            WHEN s.granted_at_tick IS NULL THEN 'no_grant_time'
                            WHEN floor(extract(epoch FROM now()))::bigint - s.granted_at_tick >= p_max_hold_sec THEN 'reclaim_max_hold' END
                   WHEN s.state = 'SHARED' AND f.agent IS NOT NULL THEN 'forgotten'
                   END IS NOT NULL
        ORDER BY s.artifact_id COLLATE "C", s.agent COLLATE "C";
END;
$ccs$;

-- Judge one pair under its artifact's anchor and move it to INVALID when it
-- is due, the owner generation and the state in one transaction. The pair is
-- read after the wait for the anchor, so a grant, a release or a heartbeat
-- that landed during the wait is seen; it is judged by the clock at the start
-- of the call, so the wait itself never makes a stamp look old. Returns the
-- trigger it moved the pair under, 'no_grant_time' for a write grant with
-- no grant time, which it leaves as it is, or NULL when it left the pair
-- alone, as it does for an artifact with no anchor. Thresholds as for
-- sweep_candidates.
CREATE FUNCTION ccs_spike.sweep_pair(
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
SET search_path = ccs_spike, pg_temp
AS $ccs$
DECLARE
    v_verdict text;
BEGIN
    IF NOT coalesce(p_transient_sec >= 1 AND p_transient_sec < 'Infinity'
                    AND p_heartbeat_sec >= 1 AND p_heartbeat_sec < 'Infinity'
                    AND p_max_hold_sec >= 1 AND p_max_hold_sec < 'Infinity', false) THEN
        RAISE EXCEPTION 'ccs: a sweep threshold is missing, not finite or below 1 second'
            USING ERRCODE = 'CC002';
    END IF;
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RETURN NULL;
    END IF;
    SELECT CASE WHEN s.transient_state IS NOT NULL THEN
                    CASE WHEN floor(extract(epoch FROM now()))::bigint - s.transient_tick >= p_transient_sec THEN 'timeout' END
                WHEN s.state IN ('MODIFIED', 'EXCLUSIVE') THEN
                    CASE WHEN h.last_tick IS NULL OR floor(extract(epoch FROM now()))::bigint - h.last_tick >= p_heartbeat_sec
                             THEN 'reclaim_heartbeat'
                         WHEN s.granted_at_tick IS NULL THEN 'no_grant_time'
                         WHEN floor(extract(epoch FROM now()))::bigint - s.granted_at_tick >= p_max_hold_sec THEN 'reclaim_max_hold' END
                WHEN s.state = 'SHARED' AND f.agent IS NOT NULL THEN 'forgotten'
                END
        INTO v_verdict
        FROM agent_states s
        LEFT JOIN heartbeats h ON h.tenant_id = s.tenant_id AND h.agent = s.agent
        LEFT JOIN forgotten_agents f ON f.tenant_id = s.tenant_id AND f.agent = s.agent
        WHERE s.tenant_id = p_tenant_id AND s.artifact_id = p_artifact_id AND s.agent = p_agent;
    -- What each trigger means, from the registry's own trigger sets. A verdict
    -- that is no trigger matches no row, so it moves nothing. The transition
    -- stamps the store's clock itself, so the tick it is sent is a bare 0.
    PERFORM set_agent_state(p_tenant_id, p_artifact_id, p_agent, 'INVALID', t.trigger, 0,
                            t.bumps_epoch, t.reclaims, t.captures_claim, false, true)
        FROM (VALUES
            ('forgotten', false, false, false),
            ('reclaim_heartbeat', true, true, false),
            ('reclaim_max_hold', true, true, false),
            ('timeout', true, false, false)
        ) AS t(trigger, bumps_epoch, reclaims, captures_claim)
        WHERE t.trigger = v_verdict;
    IF v_verdict = 'timeout' THEN
        UPDATE agent_states s SET transient_state = NULL, transient_tick = NULL
            WHERE s.tenant_id = p_tenant_id AND s.artifact_id = p_artifact_id AND s.agent = p_agent;
    END IF;
    RETURN v_verdict;
END;
$ccs$;

-- Queue a notice that p_preempter preempted p_agent on the artifact at
-- p_preempted_at, under the agent's notice lock. A queued notice is replaced
-- only by a strictly newer one, so a late or same-instant preemption leaves
-- the notice of the more recent one. An artifact the tenant does not have is
-- refused as missing. The foreign key decides that, after waiting out a
-- removal of the artifact in flight, which a read before the insert could
-- not see; its violation is raised as the missing-artifact code, in an
-- exception block, which Postgres runs as a subtransaction. A missing
-- argument is refused before anything is written.
CREATE FUNCTION ccs_spike.record_preemption_notice(
    p_tenant_id text,
    p_agent text,
    p_artifact_id text,
    p_preempter text,
    p_preempted_at double precision
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    IF p_agent IS NULL OR p_artifact_id IS NULL OR p_preempter IS NULL OR p_preempted_at IS NULL THEN
        RAISE EXCEPTION 'ccs: no agent, artifact, preempter or time for a notice'
            USING ERRCODE = 'CC002';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('preemption notice:' || p_tenant_id || ':' || p_agent, 0));
    BEGIN
        INSERT INTO pending_notices AS n (tenant_id, agent, artifact_id, preempter, preempted_at)
            VALUES (p_tenant_id, p_agent, p_artifact_id, p_preempter, p_preempted_at)
            ON CONFLICT (tenant_id, agent, artifact_id) DO UPDATE
                SET preempter = excluded.preempter, preempted_at = excluded.preempted_at
                WHERE excluded.preempted_at > n.preempted_at;
    EXCEPTION WHEN foreign_key_violation THEN
        RAISE EXCEPTION 'ccs: artifact % is not in the registry', p_artifact_id
            USING ERRCODE = 'CC001';
    END;
END;
$ccs$;

-- Pop one notice: return the preempter and time of the agent's notice on the
-- artifact and delete it, under the agent's notice lock, so one caller gets
-- it. No row when there is none.
CREATE FUNCTION ccs_spike.pop_preemption_notice(
    p_tenant_id text,
    p_agent text,
    p_artifact_id text
)
RETURNS TABLE (notice_preempter text, notice_at double precision)
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    IF p_agent IS NULL OR p_artifact_id IS NULL THEN
        RAISE EXCEPTION 'ccs: no agent or artifact to pop a notice for'
            USING ERRCODE = 'CC002';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('preemption notice:' || p_tenant_id || ':' || p_agent, 0));
    RETURN QUERY
        DELETE FROM pending_notices n
            WHERE n.tenant_id = p_tenant_id AND n.agent = p_agent AND n.artifact_id = p_artifact_id
            RETURNING n.preempter, n.preempted_at;
END;
$ccs$;

-- Pop an agent's notices: return every notice queued for it, newest first
-- and, at one time, highest artifact id first in binary order, and delete the
-- first p_consume_limit of them, or all of them when it is NULL. The agent's
-- notice lock comes first, so two pops of one agent run one after the other
-- and never both return a notice as one of the first they consume. One
-- statement reads and deletes, so the notices deleted are the first ones
-- returned.
CREATE FUNCTION ccs_spike.pop_pending_notices(
    p_tenant_id text,
    p_agent text,
    p_consume_limit bigint
)
RETURNS TABLE (notice_artifact text, notice_preempter text, notice_at double precision)
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    IF p_agent IS NULL THEN
        RAISE EXCEPTION 'ccs: no agent to pop notices for'
            USING ERRCODE = 'CC002';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('preemption notice:' || p_tenant_id || ':' || p_agent, 0));
    RETURN QUERY
        WITH queued AS (
            SELECT n.artifact_id, n.preempter, n.preempted_at,
                   row_number() OVER (ORDER BY n.preempted_at DESC, n.artifact_id COLLATE "C" DESC) AS place
                FROM pending_notices n
                WHERE n.tenant_id = p_tenant_id AND n.agent = p_agent
        ), consumed AS (
            DELETE FROM pending_notices n USING queued q
                WHERE n.tenant_id = p_tenant_id AND n.agent = p_agent AND n.artifact_id = q.artifact_id
                  AND (p_consume_limit IS NULL OR q.place <= p_consume_limit)
        )
        SELECT q.artifact_id, q.preempter, q.preempted_at FROM queued q ORDER BY q.place;
END;
$ccs$;

-- Delete every notice in the tenant, of any agent, older than p_cutoff, the
-- caller's clock less the age, and return how many went. It returns no
-- notice, so it takes no agent's lock: a notice it deletes under a pop was
-- either read by that pop or gone before the pop read. A missing cutoff is
-- refused before anything is deleted.
CREATE FUNCTION ccs_spike.evict_stale_notices(
    p_tenant_id text,
    p_cutoff double precision
)
RETURNS integer
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
DECLARE
    v_count integer;
BEGIN
    IF p_cutoff IS NULL THEN
        RAISE EXCEPTION 'ccs: no cutoff to evict notices before'
            USING ERRCODE = 'CC002';
    END IF;
    DELETE FROM pending_notices n WHERE n.tenant_id = p_tenant_id AND n.preempted_at < p_cutoff;
    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END;
$ccs$;

-- Record one tick of the detector's run p_run_id at p_now, the caller's
-- clock: the first tick opens the run's interval, and a later one extends it
-- to p_now and counts one more. The run keeps the most artifacts any of its
-- ticks covered. A missing argument is refused before anything is written.
CREATE FUNCTION ccs_spike.record_detection_tick(
    p_tenant_id text,
    p_run_id text,
    p_now double precision,
    p_covered_count bigint
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    IF p_run_id IS NULL OR p_now IS NULL OR p_covered_count IS NULL THEN
        RAISE EXCEPTION 'ccs: no run, time or covered count for a detection tick'
            USING ERRCODE = 'CC002';
    END IF;
    INSERT INTO foreign_write_observations AS o
            (tenant_id, run_id, first_tick_unix, last_tick_unix, tick_count, covered_count)
        VALUES (p_tenant_id, p_run_id, p_now, p_now, 1, p_covered_count)
        ON CONFLICT (tenant_id, run_id) DO UPDATE SET
            last_tick_unix = excluded.last_tick_unix,
            tick_count = o.tick_count + 1,
            covered_count = greatest(o.covered_count, excluded.covered_count);
END;
$ccs$;

-- Note that the detector's run p_run_id found nothing it could ever watch,
-- for p_reason, at p_observed_at in the caller's clock. A second note on the
-- same run replaces the first. A missing argument is refused before anything
-- is written.
CREATE FUNCTION ccs_spike.record_detection_uncoverable(
    p_tenant_id text,
    p_run_id text,
    p_reason text,
    p_observed_at double precision
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    IF p_run_id IS NULL OR p_reason IS NULL OR p_observed_at IS NULL THEN
        RAISE EXCEPTION 'ccs: no run, reason or time for an uncoverable note'
            USING ERRCODE = 'CC002';
    END IF;
    INSERT INTO foreign_write_uncoverable AS u (tenant_id, run_id, reason, observed_at_unix)
        VALUES (p_tenant_id, p_run_id, p_reason, p_observed_at)
        ON CONFLICT (tenant_id, run_id) DO UPDATE
            SET reason = excluded.reason, observed_at_unix = excluded.observed_at_unix;
END;
$ccs$;

-- Count one newly observed disk content of an artifact under p_outcome, and
-- return whether it was counted. The artifact's edge, the hash and outcome
-- last counted there, suppresses a repeat of the same pair: the repeat
-- changes nothing and returns false, so content that stays on disk is
-- counted once however many ticks see it. A record of the same pair from
-- another coordinator waits on the row and then finds it suppressed. Each
-- counter column takes 1 or 0 from a CASE over the fixed outcome words, so no
-- caller's text names a column, and an outcome outside them counts in none;
-- the binding refuses one before it calls. A missing argument is refused
-- before anything is written.
CREATE FUNCTION ccs_spike.record_foreign_write(
    p_tenant_id text,
    p_artifact_id text,
    p_outcome text,
    p_disk_hash text
)
RETURNS boolean
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    IF p_artifact_id IS NULL OR p_outcome IS NULL OR p_disk_hash IS NULL THEN
        RAISE EXCEPTION 'ccs: no artifact, outcome or disk hash for a foreign-write record'
            USING ERRCODE = 'CC002';
    END IF;
    INSERT INTO foreign_write_counters AS c (
            tenant_id,
            artifact_id,
            foreign_count,
            mediated_count,
            lag_suppressed_count,
            last_counted_hash,
            last_counted_outcome
        )
        VALUES (
            p_tenant_id,
            p_artifact_id,
            CASE p_outcome WHEN 'foreign' THEN 1 ELSE 0 END,
            CASE p_outcome WHEN 'mediated' THEN 1 ELSE 0 END,
            CASE p_outcome WHEN 'lag_suppressed' THEN 1 ELSE 0 END,
            p_disk_hash,
            p_outcome
        )
        ON CONFLICT (tenant_id, artifact_id) DO UPDATE SET
            foreign_count = c.foreign_count + excluded.foreign_count,
            mediated_count = c.mediated_count + excluded.mediated_count,
            lag_suppressed_count = c.lag_suppressed_count + excluded.lag_suppressed_count,
            last_counted_hash = excluded.last_counted_hash,
            last_counted_outcome = excluded.last_counted_outcome
            WHERE c.last_counted_hash <> excluded.last_counted_hash
               OR c.last_counted_outcome <> excluded.last_counted_outcome;
    RETURN FOUND;
END;
$ccs$;

-- Clear the edge of each named artifact, so its next observed content counts
-- again; its counts stay as they are. An artifact with no row is skipped. A
-- missing list is refused before anything is written.
CREATE FUNCTION ccs_spike.clear_detection_edges(
    p_tenant_id text,
    p_artifact_ids text[]
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    IF p_artifact_ids IS NULL THEN
        RAISE EXCEPTION 'ccs: no artifacts to clear the detection edges of'
            USING ERRCODE = 'CC002';
    END IF;
    UPDATE foreign_write_counters c SET last_counted_hash = '', last_counted_outcome = ''
        WHERE c.tenant_id = p_tenant_id AND c.artifact_id = ANY (p_artifact_ids);
END;
$ccs$;

-- The tenant's coordinator epoch, written at the store's clock in whole
-- seconds when the tenant has none, so a store provisioned again starts above
-- the numbers the one before it gave out, once this clock is past the last of
-- them. It is not if it was set back, if it runs behind the clock that gave
-- them out, or if the number had been advanced more often than once a second.
-- Of two first calls one writes, and both return its number. The read comes
-- first: an insert that meets the row would wait for an advance in flight.
CREATE FUNCTION ccs_spike.start_epoch(
    p_tenant_id text
)
RETURNS bigint
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM coordinator_epochs e WHERE e.tenant_id = p_tenant_id) THEN
        INSERT INTO coordinator_epochs (tenant_id, epoch) VALUES (p_tenant_id, floor(extract(epoch FROM clock_timestamp()))::bigint)
            ON CONFLICT (tenant_id) DO NOTHING;
    END IF;
    RETURN current_epoch(p_tenant_id);
END;
$ccs$;

-- The tenant's coordinator epoch, as last committed: a read never waits for an
-- advance in flight. A tenant with no number is refused, since no number
-- would be true of it.
CREATE FUNCTION ccs_spike.current_epoch(
    p_tenant_id text
)
RETURNS bigint
LANGUAGE plpgsql
STABLE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
DECLARE
    v_epoch bigint;
BEGIN
    SELECT e.epoch INTO v_epoch FROM coordinator_epochs e WHERE e.tenant_id = p_tenant_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: the tenant has no coordinator epoch'
            USING ERRCODE = 'CC010';
    END IF;
    RETURN v_epoch;
END;
$ccs$;

-- Advance the tenant's coordinator epoch and record why, in one step. The new
-- number is one above the last or the store's clock, whichever is higher. So it
-- always rises, two advances never return one number, and the first advance of
-- a store restored from a dump is above every number given out since that
-- dump, on the condition start_epoch names. First it takes the tenant's epoch
-- lock alone, to the end of the transaction. So it waits for every commit that
-- has compared the number and is still open, and such a commit that comes after
-- waits and then compares the new one: no commit lands after an advance it did
-- not see. Of two advances the second waits and, once the first has committed,
-- works from its number and reads the clock again. It takes no lock but that
-- and the row, and changes nothing else. It commits with synchronous_commit on,
-- whatever the session asks for. The login is session_user: in here
-- current_user is the owner.
CREATE FUNCTION ccs_spike.advance_epoch(
    p_tenant_id text,
    p_reason text
)
RETURNS bigint
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $ccs$
DECLARE
    v_epoch bigint;
BEGIN
    PERFORM set_config('synchronous_commit', 'on', true);
    PERFORM pg_advisory_xact_lock(hashtextextended('ccs_spike:epoch:' || p_tenant_id, 0));
    UPDATE coordinator_epochs e SET epoch = greatest(e.epoch + 1, floor(extract(epoch FROM clock_timestamp()))::bigint)
        WHERE e.tenant_id = p_tenant_id
        RETURNING e.epoch INTO v_epoch;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: the tenant has no coordinator epoch to advance'
            USING ERRCODE = 'CC010';
    END IF;
    INSERT INTO epoch_advances (tenant_id, epoch, reason, advanced_by, advanced_at)
        VALUES (p_tenant_id, v_epoch, p_reason, session_user, floor(extract(epoch FROM clock_timestamp()))::bigint);
    RETURN v_epoch;
END;
$ccs$;

-- Take the artifact for writing: the checks and the grant in one call, after a
-- forced write of its anchor, so no other write or handoff lands in between.
-- In this order:
--   * the giver of a live handoff is refused, by the session that gave it
--     (handed_off: the successor and the version at transfer);
--   * when asked to take a free artifact only, one another agent holds for
--     writing is refused (other_holder: that agent);
--   * every other agent's copy goes INVALID and is marked with what it was;
--   * the caller goes EXCLUSIVE, and a handoff that was live is labelled
--     completed when its successor writes, overtaken when anyone else does, at
--     the caller's time, as every handoff's times are.
-- Returns the version, and each agent ended with the state it had. A refusal
-- changes nothing but the anchor's count. A missing artifact is a loud error.
CREATE FUNCTION ccs_spike.acquire_write(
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
SET search_path = ccs_spike, pg_temp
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
            USING ERRCODE = 'CC001';
    END IF;
    SELECT a.version, t.giver, t.successor, t.version_at_transfer
        INTO STRICT current_version, v_giver, successor, version_at_transfer
        FROM artifacts a
        LEFT JOIN transfer_records t
          ON t.tenant_id = a.tenant_id AND t.artifact_id = a.artifact_id
         AND t.version_at_transfer = a.version AND t.status NOT IN ('declined', 'withdrawn')
        WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;
    IF v_giver = p_identity THEN
        outcome := 'handed_off'; RETURN;
    END IF;
    IF p_if_unheld THEN
        SELECT s.agent INTO holder FROM agent_states s
            WHERE s.tenant_id = p_tenant_id AND s.artifact_id = p_artifact_id
              AND s.agent <> p_agent AND s.state IN ('MODIFIED', 'EXCLUSIVE');
        IF FOUND THEN
            outcome := 'other_holder'; RETURN;
        END IF;
    END IF;

    ended_agents := '{}'; ended_states := '{}';
    FOR v_agent, v_state IN
        SELECT s.agent, s.state FROM agent_states s
            WHERE s.tenant_id = p_tenant_id AND s.artifact_id = p_artifact_id
              AND s.agent <> p_agent AND s.state <> 'INVALID'
            ORDER BY s.agent COLLATE "C"
    LOOP
        PERFORM set_agent_transient(p_tenant_id, p_artifact_id, v_agent, CASE v_state WHEN 'SHARED' THEN 'SIA' WHEN 'EXCLUSIVE' THEN 'EIA' WHEN 'MODIFIED' THEN 'MSA' END, 0);
        PERFORM set_agent_state(p_tenant_id, p_artifact_id, v_agent, 'INVALID', 'write', 0, false, false, false);
        ended_agents := ended_agents || v_agent;
        ended_states := ended_states || v_state;
    END LOOP;
    -- No other agent holds the artifact any more, and none can before this call
    -- ends, so the transition does not refuse the grant.
    SELECT g.outcome, g.holder INTO STRICT outcome, holder
        FROM set_agent_state(p_tenant_id, p_artifact_id, p_agent, 'EXCLUSIVE', 'write', 0, false, false, false) g;
    PERFORM clear_agent_transient(p_tenant_id, p_artifact_id, p_agent);
    IF successor = p_identity THEN
        PERFORM set_transfer_status(p_tenant_id, p_artifact_id, 'completed', NULL, p_labelled_at);
    ELSIF successor IS NOT NULL THEN
        PERFORM set_transfer_status(p_tenant_id, p_artifact_id, 'overtaken', p_identity, p_labelled_at);
    END IF;
END;
$ccs$;

-- Commit under a write grant: the checks, the new version and what it ends in
-- one call, after a forced write of the artifact's anchor, so nothing else on
-- the artifact lands in between. In this order:
--   * the giver of a live handoff is refused, by the session that gave it
--     (handed_off: the successor and the version at transfer);
--   * an agent that does not hold the artifact for writing is refused
--     (not_held: the state it has, and the last reclaim of its grant);
--   * a claim behind the owner generation is refused (stale_read_generation);
--   * a version other than the one the caller read is refused
--     (version_mismatch: the version there is), the grant untouched;
--   * the coordinator epoch the caller names is checked as commit_cas checks
--     it, the grant untouched (epoch_required, cas_unissuable or
--     epoch_stale: the store's number);
--   * the next version is written, every other agent's copy goes INVALID and is
--     marked with what it was, and the committer goes MODIFIED, its own mark
--     cleared.
-- Returns the version, the claim and owner generation it decided on, and each
-- agent ended with the state it had. A refusal changes nothing but the
-- anchor's count. Only epoch_stale and epoch_required are counted as
-- conflicts, in the transaction that refused. A missing artifact is a loud
-- error.
CREATE FUNCTION ccs_spike.commit_held(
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
SET search_path = ccs_spike, pg_temp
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
            USING ERRCODE = 'CC001';
    END IF;
    SELECT a.name, a.version, a.owner_generation, t.giver, t.successor, t.version_at_transfer,
           s.state, s.read_generation, s.last_reclaim_trigger, s.last_reclaim_tick
        INTO STRICT v_name, current_version, owner_gen, v_giver, successor, version_at_transfer,
             held_state, captured_generation, reclaim_trigger, reclaim_tick
        FROM artifacts a
        LEFT JOIN transfer_records t
          ON t.tenant_id = a.tenant_id AND t.artifact_id = a.artifact_id
         AND t.version_at_transfer = a.version AND t.status NOT IN ('declined', 'withdrawn')
        LEFT JOIN agent_states s
          ON s.tenant_id = a.tenant_id AND s.artifact_id = a.artifact_id AND s.agent = p_agent
        WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;
    IF v_giver = p_identity THEN
        outcome := 'handed_off'; RETURN;
    END IF;
    IF held_state IS NULL OR held_state NOT IN ('MODIFIED', 'EXCLUSIVE') THEN
        outcome := 'not_held'; RETURN;
    END IF;
    IF captured_generation < owner_gen THEN
        outcome := 'stale_read_generation'; RETURN;
    END IF;
    -- DISTINCT, so a missing expected version is refused too.
    IF current_version IS DISTINCT FROM p_expected_version THEN
        outcome := 'version_mismatch'; RETURN;
    END IF;
    IF p_epoch_token IS NOT NULL OR p_epoch_required IS NOT FALSE THEN
        PERFORM pg_advisory_xact_lock_shared(hashtextextended('ccs_spike:epoch:' || p_tenant_id, 0));
        SELECT e.epoch INTO store_epoch FROM coordinator_epochs e WHERE e.tenant_id = p_tenant_id;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'ccs: the tenant has no coordinator epoch'
                USING ERRCODE = 'CC010';
        END IF;
        IF p_epoch_token IS NULL THEN
            outcome := 'epoch_required';
        ELSIF (CASE WHEN p_epoch_token ~ '^[1-9][0-9]{0,18}$'
                    THEN p_epoch_token::numeric > store_epoch ELSE true END) THEN
            outcome := 'cas_unissuable';
        ELSIF p_epoch_token::numeric < store_epoch THEN
            outcome := 'epoch_stale';
        END IF;
    END IF;
    IF outcome IN ('epoch_stale', 'epoch_required') THEN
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
    PERFORM persist_artifact(p_tenant_id, p_artifact_id, NULL, v_name, current_version,
                         p_content_hash, p_size_tokens, p_agent, p_commit_token);
    ended_agents := '{}'; ended_states := '{}';
    FOR v_agent, v_state IN
        SELECT s.agent, s.state FROM agent_states s
            WHERE s.tenant_id = p_tenant_id AND s.artifact_id = p_artifact_id
              AND s.agent <> p_agent AND s.state <> 'INVALID'
            ORDER BY s.agent COLLATE "C"
    LOOP
        PERFORM set_agent_transient(p_tenant_id, p_artifact_id, v_agent, CASE v_state WHEN 'SHARED' THEN 'SIA' WHEN 'EXCLUSIVE' THEN 'EIA' WHEN 'MODIFIED' THEN 'MSA' END, 0);
        PERFORM set_agent_state(p_tenant_id, p_artifact_id, v_agent, 'INVALID', 'commit', 0, false, false, false);
        ended_agents := ended_agents || v_agent;
        ended_states := ended_states || v_state;
    END LOOP;
    SELECT g.outcome INTO STRICT outcome
        FROM set_agent_state(p_tenant_id, p_artifact_id, p_agent, 'MODIFIED', 'commit', 0, false, false, false) g;
    PERFORM clear_agent_transient(p_tenant_id, p_artifact_id, p_agent);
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
AS $ccs$ SELECT 5 $ccs$;

-- Revoke and grant in the same transaction as the CREATE, so PUBLIC never
-- has an EXECUTE window.
REVOKE ALL ON FUNCTION ccs_spike.decide_commit_cas(text, text, text, bigint, text, text, bigint, text, boolean) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.commit_cas(text, text, text, bigint, text, text, bigint, text, boolean) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.commit_cas_if_basis(text, text, text, bigint, text, text, bigint, text[], bigint[], text, boolean) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.commit_all(text, text, text[], bigint[], text[], bigint[], text[], boolean[], text, boolean) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.set_agent_state(text, text, text, text, text, bigint, boolean, boolean, boolean, boolean, boolean) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.persist_artifact(text, text, text, text, bigint, text, bigint, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.cancel_commit(text, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.capture_version_vector(text, text, text[], text, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.session_cut(text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.session_owner(text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.session_handles(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.session_total(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.release_session(text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.create_checkpoint(text, jsonb, jsonb) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.set_checkpoint_restore_status(text, text, text, double precision) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.set_checkpoint_member_restore(text, text, text, text, double precision) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.set_checkpoint_member_pin(text, text, text, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.adjust_checkpoint_pin_refcount(text, text, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.claim_checkpoint_registration(text, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.transfer_paths(text, text[], text[], text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.transfer_grants(text, text[], text[], text, jsonb, jsonb, text[], bigint, boolean) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.set_transfer_status(text, text, text, text, double precision) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.evict_transfer_records(text, double precision) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.set_agent_transient(text, text, text, text, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.clear_agent_transient(text, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.register_artifact(text, text, text, bigint, text, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.remove_artifact(text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.resolve_or_register(text, text, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.record_first_content(text, text, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.bind_caller_principal(text, text, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.get_caller_principal(text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.record_heartbeat(text, text, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.record_last_reclamation(text, text, text, text, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.forget_agent(text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.sweep_candidates(text, double precision, double precision, double precision) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.sweep_pair(text, text, text, double precision, double precision, double precision) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.record_preemption_notice(text, text, text, text, double precision) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.pop_preemption_notice(text, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.pop_pending_notices(text, text, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.evict_stale_notices(text, double precision) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.record_detection_tick(text, text, double precision, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.record_detection_uncoverable(text, text, text, double precision) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.record_foreign_write(text, text, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.clear_detection_edges(text, text[]) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.effect_read(text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.effect_basis_view(text, text[], text[]) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.effect_begin_apply(text, text, text, text, text, text, text, double precision, text[], text[], jsonb) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.effect_settle_apply(text, text, text, double precision, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.start_epoch(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.current_epoch(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.advance_epoch(text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.acquire_write(text, text, text, text, boolean, double precision) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.commit_held(text, text, text, text, bigint, text, bigint, text, text, boolean) FROM PUBLIC;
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

GRANT EXECUTE ON FUNCTION ccs_spike.commit_cas(text, text, text, bigint, text, text, bigint, text, boolean) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.commit_cas_if_basis(text, text, text, bigint, text, text, bigint, text[], bigint[], text, boolean) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.commit_all(text, text, text[], bigint[], text[], bigint[], text[], boolean[], text, boolean) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.set_agent_state(text, text, text, text, text, bigint, boolean, boolean, boolean, boolean, boolean) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.persist_artifact(text, text, text, text, bigint, text, bigint, text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.cancel_commit(text, text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.capture_version_vector(text, text, text[], text, bigint) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.session_cut(text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.session_owner(text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.session_handles(text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.session_total(text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.release_session(text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.create_checkpoint(text, jsonb, jsonb) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.set_checkpoint_restore_status(text, text, text, double precision) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.set_checkpoint_member_restore(text, text, text, text, double precision) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.set_checkpoint_member_pin(text, text, text, text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.adjust_checkpoint_pin_refcount(text, text, bigint) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.claim_checkpoint_registration(text, text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.transfer_paths(text, text[], text[], text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.transfer_grants(text, text[], text[], text, jsonb, jsonb, text[], bigint, boolean) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.set_transfer_status(text, text, text, text, double precision) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.evict_transfer_records(text, double precision) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.set_agent_transient(text, text, text, text, bigint) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.clear_agent_transient(text, text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.register_artifact(text, text, text, bigint, text, bigint) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.remove_artifact(text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.resolve_or_register(text, text, text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.record_first_content(text, text, text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.bind_caller_principal(text, text, text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.get_caller_principal(text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.record_heartbeat(text, text, bigint) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.record_last_reclamation(text, text, text, text, bigint) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.forget_agent(text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.sweep_candidates(text, double precision, double precision, double precision) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.sweep_pair(text, text, text, double precision, double precision, double precision) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.record_preemption_notice(text, text, text, text, double precision) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.pop_preemption_notice(text, text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.pop_pending_notices(text, text, bigint) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.evict_stale_notices(text, double precision) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.record_detection_tick(text, text, double precision, bigint) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.record_detection_uncoverable(text, text, text, double precision) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.record_foreign_write(text, text, text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.clear_detection_edges(text, text[]) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.effect_read(text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.effect_basis_view(text, text[], text[]) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.effect_begin_apply(text, text, text, text, text, text, text, double precision, text[], text[], jsonb) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.effect_settle_apply(text, text, text, double precision, text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.start_epoch(text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.current_epoch(text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.advance_epoch(text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.acquire_write(text, text, text, text, boolean, double precision) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.commit_held(text, text, text, text, bigint, text, bigint, text, text, boolean) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.schema_version() TO CURRENT_USER;
GRANT SELECT ON ccs_spike.artifacts, ccs_spike.agent_states, ccs_spike.commit_tokens, ccs_spike.workspace_checkpoints, ccs_spike.workspace_checkpoint_members, ccs_spike.transfer_records, ccs_spike.heartbeats, ccs_spike.pending_notices, ccs_spike.foreign_write_counters, ccs_spike.foreign_write_observations, ccs_spike.foreign_write_uncoverable, ccs_spike.conflict_counters TO CURRENT_USER;
GRANT USAGE ON SCHEMA ccs_spike TO CURRENT_USER;
