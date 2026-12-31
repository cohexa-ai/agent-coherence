# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The commit family of the provisioning script.

The core tables every family builds on (artifacts, agent states, the
one-writer index and the anchor rows), the commit-token record, and the
functions that commit, persist and move an agent's state under an artifact's
anchor, with the transient pair that marks a transition in flight, and the one
that cancels a commit whose answer was lost. A commit is
decided by a function only the owner may call, and the commits that call it
count each refusal it returns in the conflict-counter family's table.
"""

from __future__ import annotations

from ccs.coordinator.postgres._vocab import (
    _HOLDER_STATES_SQL,
    _ONE_WRITER_INDEX,
    _OUTCOME_FIELDS,
    _STATES_SQL,
    _TRANSIENT_STATES_SQL,
    CANCELLED_COMMIT_SQLSTATE,
    DECIDE_FUNCTION,
    MISSING_ARTIFACT_SQLSTATE,
    NULL_COMPARAND_SQLSTATE,
    OUTCOME_OTHER_HOLDER,
    _epoch_check,
    _format_functions,
    _format_tables,
    _indented,
    _validate_identifier,
)

_CORE_TABLES_DDL = """\
CREATE SCHEMA {sch};

-- tenant_id leads every key and every function's parameters. It is the
-- tenant the caller names; nothing here checks it against the caller.
-- version and owner_generation sit on one row, so the arbitration function
-- reads both in one single-row SELECT that cannot return a torn pair.
-- commit_token travels in the same atomic step as the version it names. An
-- artifact's name is unique within its tenant.
CREATE TABLE {sch}.artifacts (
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
CREATE TABLE {sch}.agent_states (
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
    CHECK (state IN {states}),
    CHECK (transient_state IN {transient_states})
);

-- At most one MODIFIED or EXCLUSIVE holder per tenant and artifact. The grant
-- transition turns a violation into other_holder; a commit never adds a
-- holder, and any other write that would add a second one fails.
CREATE UNIQUE INDEX {one_writer_index} ON {sch}.agent_states (tenant_id, artifact_id)
    WHERE state IN {holder_states};

-- The forced-write target: every arbitration call and every grant transition
-- updates this artifact's anchor row first, so they all serialize on one row
-- lock whichever agent_states rows they touch. The reserved sentinel tenant
-- may hold no anchor row, so no function can ever reach its rows.
CREATE TABLE {sch}.anchor (
    tenant_id     text NOT NULL,
    artifact_id   text NOT NULL,
    forced_writes bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, artifact_id),
    CHECK (tenant_id <> '{sentinel_tenant}')
);"""

_COMMIT_TOKENS_DDL = """\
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
CREATE TABLE {sch}.commit_tokens (
    tenant_id    text NOT NULL,
    artifact_id  text NOT NULL,
    commit_token text NOT NULL,
    won_version  bigint NOT NULL,
    PRIMARY KEY (tenant_id, artifact_id, commit_token),
    CHECK (tenant_id <> '{sentinel_tenant}')
);"""

_GRANT_LEG_SQL = f"""\
-- Grant leg. This statement takes a fresh snapshot: if the anchor update
    -- above waited out a peer's grant transition, the rows read here are the
    -- peer's committed rows, which a single-statement construction cannot see.
    PERFORM 1 FROM agent_states s
        WHERE s.tenant_id = p_tenant_id
          AND s.artifact_id = p_artifact_id
          AND s.agent <> p_agent
          AND s.state IN {_HOLDER_STATES_SQL}
        FOR UPDATE;
    IF FOUND THEN
        outcome := '{OUTCOME_OTHER_HOLDER}'; current_version := v_version; RETURN;
    END IF;"""


# The one-writer trap, ending a block that writes agent_states. A violation of
# the one-writer index rolls the block back and becomes the deny; any other
# error, another unique violation included, is a fault and stays loud.
_ONE_WRITER_TRAP_SQL = f"""\
EXCEPTION WHEN unique_violation THEN
    GET STACKED DIAGNOSTICS v_constraint = CONSTRAINT_NAME;
    IF v_constraint IS DISTINCT FROM '{_ONE_WRITER_INDEX}' THEN
        RAISE;
    END IF;
    {{deny}}"""


# Records the token a write landed with, in the same call. A cancelled token is
# left as it is, and the error takes the whole call back: of the call and the
# cancel, the primary key makes one wait for the other and see what it did.
_RECORD_TOKEN_SQL = """\
INSERT INTO commit_tokens AS t (tenant_id, artifact_id, commit_token, won_version)
    SELECT p_tenant_id, {artifact}, {commit_token}, {version} WHERE {commit_token} IS NOT NULL
    ON CONFLICT (tenant_id, artifact_id, commit_token) DO UPDATE SET won_version = excluded.won_version
        WHERE t.won_version <> 0;
IF NOT FOUND AND {commit_token} IS NOT NULL THEN
    RAISE EXCEPTION 'ccs: the commit was cancelled'
        USING ERRCODE = '{cancelled_commit}';
END IF;"""


# A won commit's writes, shared by commit_cas and each member of commit_all:
# the version moves, every other agent holding a copy is invalidated (dropping
# its grant tick if it held the artifact for writing), and the committer ends
# SHARED, having observed the new version, with its claim and grant tick
# untouched. Rendered with the names of the caller's variables.
_WIN_WRITES_SQL = """\
UPDATE artifacts a
    SET version = a.version + 1,
        content_hash = {content_hash},
        commit_token = {commit_token},
        size_tokens = coalesce({size_tokens}, a.size_tokens),
        last_writer_id = p_agent,
        updated_at = now()
    WHERE a.tenant_id = p_tenant_id AND a.artifact_id = {artifact}
    RETURNING a.name, a.size_tokens INTO artifact_name, artifact_size_tokens;
{record_token}
WITH moved AS (
    UPDATE agent_states s
        SET state = 'INVALID',
            granted_at_tick = CASE WHEN s.state IN {holder_states} THEN NULL ELSE s.granted_at_tick END
        WHERE s.tenant_id = p_tenant_id AND s.artifact_id = {artifact}
          AND s.agent <> p_agent AND s.state <> 'INVALID'
        RETURNING s.agent
)
SELECT coalesce(array_agg(m.agent ORDER BY m.agent), '{{}}') INTO invalidated FROM moved m;
INSERT INTO agent_states AS s (tenant_id, artifact_id, agent, state, last_observed_version)
    VALUES (p_tenant_id, {artifact}, p_agent, 'SHARED', {version} + 1)
    ON CONFLICT (tenant_id, artifact_id, agent) DO UPDATE
        SET state = 'SHARED', last_observed_version = excluded.last_observed_version;"""


_ARBITRATION_FN_DDL = """\
CREATE FUNCTION {sch}.{fn_name}(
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
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_version bigint;
BEGIN
    -- A comparison with NULL is never true, so a missing expected version
    -- would pass both version checks below; refuse it before any write.
    IF p_expected_version IS NULL THEN
        RAISE EXCEPTION 'ccs: no expected version for artifact %', p_artifact_id
            USING ERRCODE = '{null_comparand}';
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
            USING ERRCODE = '{missing_artifact}';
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
        outcome := '{corruption}'; RETURN;
    END IF;
    IF p_expected_version < v_version THEN
        outcome := '{version_mismatch}'; RETURN;
    END IF;

    {grant_leg}

    -- Fence leg. An absent read_generation (no row, or NULL) is admitted and
    -- the version decides; only a present read_generation behind the
    -- artifact's owner generation is refused. Reached only with the version
    -- unmoved.
    IF captured_generation IS NOT NULL AND captured_generation < owner_gen THEN
        outcome := '{stale_read_generation}'; RETURN;
    END IF;

    -- Epoch leg, last: only a commit that passed every other check asks for
    -- the tenant's number.
    {epoch_check}
    IF outcome IS NOT NULL THEN
        RETURN;
    END IF;

    -- Win, in the same transaction as the decision. The version moves, every
    -- other agent holding a copy is invalidated (dropping its grant tick if it
    -- held the artifact for writing), and the committer ends SHARED, having
    -- observed the new version, with its claim and grant tick untouched. No
    -- write here adds a MODIFIED or EXCLUSIVE holder, so none can meet the
    -- one-writer index.
    {win_writes}
    outcome := '{win}'; current_version := v_version + 1;
END;
$ccs$;"""


# One agent_states write for a stable-state transition, every column computed
# beforehand from the row read under the anchor. Rendered twice: inside the
# one-writer trap for a MODIFIED or EXCLUSIVE target, bare otherwise.
_STATE_UPSERT_SQL = """\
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
            last_observed_version = excluded.last_observed_version;"""


_COMMIT_FUNCTIONS_DDL = """\
-- The commit decision: one SECURITY DEFINER plpgsql function owns all four
-- legs. It runs inside the calling statement's transaction; on an autocommit
-- connection the whole decision is one transaction. No role but the owner
-- may call it, so every commit reaches it through commit_cas below.
{arbitration_fn}

-- The public commit, called as one SELECT: the decision's answer, unchanged,
-- and when the decision refused, one more count of that refusal under the
-- artifact, the committer and the reason, in the same transaction, so a
-- refusal and its count land together or not at all. A win, corruption and a
-- number the store never gave out are not counted.
CREATE FUNCTION {sch}.{arbitration_fn_name}(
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
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    SELECT d.outcome, d.current_version, d.captured_generation, d.owner_gen, d.invalidated,
           d.artifact_name, d.artifact_size_tokens, d.store_epoch
        INTO outcome, current_version, captured_generation, owner_gen, invalidated,
             artifact_name, artifact_size_tokens, store_epoch
        FROM {sch}.{decide_fn}(
            p_tenant_id, p_artifact_id, p_agent, p_expected_version, p_content_hash, p_commit_token, p_size_tokens,
            p_epoch_token, p_epoch_required
        ) d;
    IF outcome IN ('{version_mismatch}', '{other_holder}', '{stale_read_generation}',
                   '{epoch_stale}', '{epoch_required}') THEN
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
CREATE FUNCTION {sch}.commit_cas_if_basis(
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
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    IF p_expected_version IS NULL OR p_basis_versions IS NULL
       OR array_position(p_basis_versions, NULL) IS NOT NULL
       OR cardinality(p_basis_versions) IS DISTINCT FROM cardinality(p_basis_ids) THEN
        RAISE EXCEPTION 'ccs: no expected version for artifact % or a member of its basis', p_artifact_id
            USING ERRCODE = '{null_comparand}';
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
        outcome := '{basis_moved}'; RETURN;
    END IF;
    SELECT c.outcome, c.current_version, c.captured_generation, c.owner_gen, c.invalidated,
           c.artifact_name, c.artifact_size_tokens, c.store_epoch
        INTO outcome, current_version, captured_generation, owner_gen, invalidated,
             artifact_name, artifact_size_tokens, store_epoch
        FROM {sch}.{arbitration_fn_name}(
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
CREATE FUNCTION {sch}.commit_all(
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
SET search_path = {sch}, pg_temp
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
    v_refused_ids text[] := '{{}}';
    v_refused_reasons text[] := '{{}}';
BEGIN
    -- A comparison with NULL is never true, so a member without an expected
    -- version, or without a word on whether it must be new, would pass its
    -- check; refuse the batch first.
    IF p_expected_versions IS NULL OR array_position(p_expected_versions, NULL) IS NOT NULL
       OR cardinality(p_expected_versions) IS DISTINCT FROM cardinality(p_artifact_ids)
       OR p_must_be_new IS NULL OR array_position(p_must_be_new, NULL) IS NOT NULL
       OR cardinality(p_must_be_new) IS DISTINCT FROM cardinality(p_artifact_ids) THEN
        RAISE EXCEPTION 'ccs: no expected version, or no word on whether it must be new, for a member of the batch'
            USING ERRCODE = '{null_comparand}';
    END IF;
    -- A member named twice would be decided twice at one version and then
    -- moved twice; refuse the batch first.
    IF cardinality(p_artifact_ids) <> (SELECT count(*) FROM (SELECT DISTINCT unnest(p_artifact_ids)) d) THEN
        RAISE EXCEPTION 'ccs: an artifact is named twice in the batch'
            USING ERRCODE = '{duplicate_member}';
    END IF;
    SELECT array_agg(i ORDER BY p_artifact_ids[i] COLLATE "C") INTO v_order
        FROM generate_subscripts(p_artifact_ids, 1) AS i;
    FOREACH v_i IN ARRAY v_order LOOP
        UPDATE anchor SET forced_writes = forced_writes + 1
            WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_ids[v_i];
        IF NOT FOUND THEN
            RAISE EXCEPTION 'ccs: no anchor row for artifact %', p_artifact_ids[v_i]
                USING ERRCODE = '{missing_artifact}';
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
            outcome := '{corruption}';
            RETURN NEXT;
            RETURN;
        ELSIF p_expected_versions[v_i] < current_version
              OR (p_must_be_new[v_i] AND (current_version > 1 OR coalesce(v_content_hash, '') <> '')) THEN
            outcome := '{version_mismatch}';
        ELSIF EXISTS (
            SELECT 1 FROM agent_states h
            WHERE h.tenant_id = p_tenant_id AND h.artifact_id = member
              AND h.agent <> p_agent AND h.state IN {holder_states}
        ) THEN
            outcome := '{other_holder}';
        ELSIF captured_generation IS NOT NULL AND captured_generation < owner_gen THEN
            outcome := '{stale_read_generation}';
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
        {batch_epoch_check}
        IF outcome IS NOT NULL THEN
            v_refused := true;
            FOREACH v_i IN ARRAY v_order LOOP
                member := p_artifact_ids[v_i];
                current_version := v_versions[v_i];
                captured_generation := v_captured[v_i];
                owner_gen := v_owners[v_i];
                IF outcome <> '{cas_unissuable}' THEN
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
        {member_win_writes}
        outcome := '{win}';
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
CREATE FUNCTION {sch}.{transition_fn}(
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
SET search_path = {sch}, pg_temp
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
            USING ERRCODE = '{missing_artifact}';
    END IF;

    SELECT a.version, a.owner_generation, s.state, s.read_generation, s.granted_at_tick,
           s.last_reclaim_trigger, s.last_reclaim_tick, s.last_observed_version
        INTO STRICT v_version, owner_gen, v_prior, captured_generation, v_prior_granted,
             v_prior_trigger, v_prior_tick, v_prior_observed
        FROM artifacts a
        LEFT JOIN agent_states s
          ON s.tenant_id = a.tenant_id AND s.artifact_id = a.artifact_id AND s.agent = p_agent
        WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;
    v_now := {store_clock};
    v_prev_me := coalesce(v_prior IN {holder_states}, false);
    v_new_me := p_state IN {holder_states};

    -- A commit promotes its committer only while the committer still holds
    -- the artifact for writing: a peer that revoked or downgraded the grant in
    -- between, or a caller that never held it, is refused.
    IF p_promotes_commit AND v_new_me AND NOT v_prev_me THEN
        outcome := '{not_held}'; RETURN;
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
            {upsert_trapped}
        {transition_trap}
        END;
    ELSE
        {upsert}
    END IF;
    outcome := '{win}';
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
CREATE FUNCTION {sch}.{persist_fn}(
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
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_state text;
BEGIN
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: no anchor row for artifact %', p_artifact_id
            USING ERRCODE = '{missing_artifact}';
    END IF;
    SELECT a.owner_generation, s.state, s.read_generation
        INTO STRICT owner_gen, v_state, captured_generation
        FROM artifacts a
        LEFT JOIN agent_states s
          ON s.tenant_id = a.tenant_id AND s.artifact_id = a.artifact_id AND s.agent = p_fence_agent
        WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;
    IF p_fence_agent IS NOT NULL THEN
        IF captured_generation IS NOT NULL AND captured_generation < owner_gen THEN
            outcome := '{stale_read_generation}'; RETURN;
        END IF;
        IF v_state = 'INVALID' THEN
            outcome := '{not_held}'; RETURN;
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
    {record_token}
    outcome := '{win}';
END;
$ccs$;

-- Cancel a commit whose answer was lost: say the version its token won
-- ({recorded}), or make sure that it never lands ({cancelled}). Its caller cannot
-- read that off the store. The commit may still wait for a lock, or not have
-- been read by the server at all, and neither shows, so a token that is not
-- there proves nothing. This writes the token itself, as cancelled, unless it is
-- there: a commit that comes to write it afterwards is refused and changes
-- nothing. One that wrote it and is still open is waited for. Asking again gives
-- the same answer. The anchor row is locked against a removal, so that no row is
-- left behind for a removed artifact, of which nothing can be said ({missing}).
-- That waits too for a commit under a basis that names the artifact and for an
-- effect begin on it, which lock the anchor for themselves, and for no other
-- commit. It commits with synchronous_commit on, whatever the session asks for: a
-- cancel lost in a crash would let the commit land after all, and a win it reports
-- is on disk by then.
CREATE FUNCTION {sch}.{cancel_fn}(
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
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    PERFORM set_config('synchronous_commit', 'on', true);
    IF p_commit_token IS NULL THEN
        RAISE EXCEPTION 'ccs: no commit token to cancel'
            USING ERRCODE = '{null_comparand}';
    END IF;
    PERFORM 1 FROM anchor n
        WHERE n.tenant_id = p_tenant_id AND n.artifact_id = p_artifact_id
        FOR KEY SHARE;
    IF NOT FOUND THEN
        outcome := '{missing}'; RETURN;
    END IF;
    INSERT INTO commit_tokens AS t (tenant_id, artifact_id, commit_token, won_version)
        VALUES (p_tenant_id, p_artifact_id, p_commit_token, 0)
        ON CONFLICT (tenant_id, artifact_id, commit_token) DO UPDATE SET won_version = t.won_version
        RETURNING nullif(t.won_version, 0) INTO won_version;
    outcome := CASE WHEN won_version IS NULL THEN '{cancelled}' ELSE '{recorded}' END;
END;
$ccs$;"""

_TRANSIENT_FUNCTIONS_DDL = """\
-- Mark or clear an agent's in-flight transient state, in the same lock chain.
-- A mark is stamped with the store's clock once the anchor is held, whatever
-- tick the caller sent. Marking creates an INVALID row when the agent has
-- none; a missing artifact is a loud error. Clearing a missing artifact or row
-- changes nothing.
CREATE FUNCTION {sch}.set_agent_transient(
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
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: no anchor row for artifact %', p_artifact_id
            USING ERRCODE = '{missing_artifact}';
    END IF;
    INSERT INTO agent_states AS s (tenant_id, artifact_id, agent, state, transient_state, transient_tick)
        VALUES (p_tenant_id, p_artifact_id, p_agent, 'INVALID', p_transient, {store_clock})
        ON CONFLICT (tenant_id, artifact_id, agent) DO UPDATE
            SET transient_state = excluded.transient_state, transient_tick = excluded.transient_tick;
END;
$ccs$;

CREATE FUNCTION {sch}.clear_agent_transient(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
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
$ccs$;"""


def _one_writer_trap(deny: str, indent: int) -> str:
    """The trap for a placeholder ``indent`` spaces in, ending in ``deny``."""
    first, *rest = _ONE_WRITER_TRAP_SQL.format(deny=deny).splitlines()
    return "\n".join([first, *(" " * indent + line for line in rest)])


def _record_token(artifact: str, commit_token: str, version: str) -> str:
    """The record of one landed token, given the names of the variables."""
    return _RECORD_TOKEN_SQL.format(
        artifact=artifact, commit_token=commit_token, version=version, cancelled_commit=CANCELLED_COMMIT_SQLSTATE
    )


def _win_writes(artifact: str, values: str, indent: int) -> str:
    """The won commit's writes for one artifact variable, given the content
    hash, commit token, size and deciding version variables, in that order."""
    content_hash, commit_token, size_tokens, version = (name.strip() for name in values.split(","))
    sql = _WIN_WRITES_SQL.format(
        artifact=artifact,
        content_hash=content_hash,
        commit_token=commit_token,
        size_tokens=size_tokens,
        version=version,
        record_token=_record_token(artifact, commit_token, f"{version} + 1"),
        holder_states=_HOLDER_STATES_SQL,
    )
    return _indented(sql, indent)


def _arbitration_fn_ddl(sch: str, fn_name: str, grant_leg: str) -> str:
    """One template for the real commit decision and any variant of it that a
    test builds by replacing the grant leg."""
    _validate_identifier(fn_name)
    return _ARBITRATION_FN_DDL.format(
        sch=sch,
        fn_name=fn_name,
        grant_leg=grant_leg,
        epoch_check=_epoch_check(sch, 4),
        win_writes=_win_writes("p_artifact_id", "p_content_hash, p_commit_token, p_size_tokens, v_version", 4),
        missing_artifact=MISSING_ARTIFACT_SQLSTATE,
        null_comparand=NULL_COMPARAND_SQLSTATE,
        **_OUTCOME_FIELDS,
    )


def _transition_deny() -> str:
    """The trap's deny: name the holder the index met, then refuse."""
    return (
        "SELECT h.agent INTO holder FROM agent_states h WHERE h.tenant_id = p_tenant_id "
        f"AND h.artifact_id = p_artifact_id AND h.agent <> p_agent AND h.state IN {_HOLDER_STATES_SQL};\n"
        f"    outcome := '{OUTCOME_OTHER_HOLDER}'; RETURN;"
    )


def render_core_tables(sch: str) -> str:
    """The schema and the tables every family builds on."""
    return _format_tables(
        _CORE_TABLES_DDL,
        sch,
        states=_STATES_SQL,
        transient_states=_TRANSIENT_STATES_SQL,
        one_writer_index=_ONE_WRITER_INDEX,
        holder_states=_HOLDER_STATES_SQL,
    )


def render_commit_tables(sch: str) -> str:
    return _format_tables(_COMMIT_TOKENS_DDL, sch)


def render_commit_functions(sch: str) -> str:
    """The commit decision, the commits that call it and count its refusals,
    the grant transition, the persist and the cancel."""
    return _format_functions(
        _COMMIT_FUNCTIONS_DDL,
        sch,
        arbitration_fn=_arbitration_fn_ddl(sch, DECIDE_FUNCTION, _GRANT_LEG_SQL),
        transition_trap=_one_writer_trap(_transition_deny(), 8),
        upsert_trapped=_indented(_STATE_UPSERT_SQL, 12),
        upsert=_indented(_STATE_UPSERT_SQL, 8),
        batch_epoch_check=_epoch_check(sch, 8),
        record_token=_indented(_record_token("p_artifact_id", "p_commit_token", "p_version"), 4),
        member_win_writes=_win_writes(
            "member", "p_content_hashes[v_i], p_commit_tokens[v_i], p_size_tokens[v_i], v_version", 8
        ),
    )


def render_transient_functions(sch: str) -> str:
    return _format_functions(_TRANSIENT_FUNCTIONS_DDL, sch)
