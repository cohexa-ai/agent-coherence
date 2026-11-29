CREATE SCHEMA ccs_spike;

-- version + owner_generation are CO-LOCATED on one row (KTD3): the pair-read
-- is a single-row SELECT, untearable by construction — splitting them would
-- manufacture a torn-pair proof obligation the spike does not need.
-- commit_token is present-but-unreconciled (R10): build-phase reconciliation
-- would re-read it after an unknown-outcome driver error; the spike only
-- proves the column travels in the same atomic step.
CREATE TABLE ccs_spike.artifacts (
    id               text PRIMARY KEY,
    version          bigint NOT NULL,
    owner_generation bigint NOT NULL DEFAULT 0,
    content_hash     text,
    commit_token     text
);

CREATE TABLE ccs_spike.agent_states (
    artifact        text NOT NULL,
    agent           text NOT NULL,
    state           text NOT NULL,
    read_generation bigint,
    PRIMARY KEY (artifact, agent)
);

-- The forcing-write target: every arbitration call and every grant transition
-- UPDATEs this artifact's anchor row FIRST, so they all serialize on one row
-- lock regardless of which agent_states rows they touch (KTD3).
CREATE TABLE ccs_spike.anchor (
    artifact      text PRIMARY KEY,
    forced_writes bigint NOT NULL DEFAULT 0
);
-- The construction under test (KTD1): one SECURITY DEFINER VOLATILE plpgsql
-- function owning all three legs, invoked as one SELECT. It runs INSIDE the
-- invoking statement's transaction (plpgsql cannot commit); with an autocommit
-- client the whole ladder is one self-contained transaction.
CREATE FUNCTION ccs_spike.spike_commit_cas(
    p_artifact text,
    p_agent text,
    p_expected_version bigint,
    p_content_hash text,
    p_commit_token text,
    OUT outcome text,
    OUT current_version bigint
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $spike$
DECLARE
    v_version bigint;
    v_owner_generation bigint;
    v_read_generation bigint;
BEGIN
    -- Lock chain first: force a write on this artifact's anchor row. Acquiring
    -- it serializes this call against every concurrent grant transition —
    -- including INSERTs of NEW agent_states rows that row locks on existing
    -- rows cannot see. A DENIED call still commits this bump by design: the
    -- no-mutation guarantee is scoped to artifacts + agent_states.
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE artifact = p_artifact;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'spike: no anchor row for artifact %', p_artifact;
    END IF;

    -- Pair-read: version + owner_generation from ONE single-row read (KTD3).
    -- STRICT: a missing artifact is a loud error, never a typed outcome.
    SELECT a.version, a.owner_generation
        INTO STRICT v_version, v_owner_generation
        FROM artifacts a WHERE a.id = p_artifact;

    -- Leg 1: version-CAS. Corruption (comparand AHEAD of stored) outranks
    -- everything; behind is the ordinary conflict. Checked before the grant
    -- read, so corruption structurally outranks other_holder (KTD8).
    IF p_expected_version > v_version THEN
        outcome := 'corruption'; current_version := v_version; RETURN;
    END IF;
    IF p_expected_version < v_version THEN
        outcome := 'version_mismatch'; current_version := v_version; RETURN;
    END IF;

    -- Leg 2: grant arbitration. This statement takes a FRESH snapshot: if the
    -- anchor UPDATE above waited out a peer's grant-transition commit, the
    -- rows read here are the peer's COMMITTED rows — the mechanism the naive
    -- single-statement construction structurally lacks.
    PERFORM 1 FROM agent_states s
        WHERE s.artifact = p_artifact
          AND s.agent <> p_agent
          AND s.state IN ('MODIFIED', 'EXCLUSIVE')
        FOR UPDATE;
    IF FOUND THEN
        outcome := 'other_holder'; current_version := v_version; RETURN;
    END IF;

    -- Leg 3: read-generation fence. Contract verbatim: an ABSENT
    -- read_generation (no row, or NULL) is ADMITTED — version-CAS arbitrates;
    -- ONLY a PRESENT-and-superseded read_generation is rejected. Reachable
    -- only with the version UNMOVED, which is the shipped precedence pin.
    SELECT s.read_generation INTO v_read_generation
        FROM agent_states s
        WHERE s.artifact = p_artifact AND s.agent = p_agent
        FOR UPDATE;
    IF v_read_generation IS NOT NULL AND v_read_generation < v_owner_generation THEN
        outcome := 'stale_read_generation'; current_version := v_version; RETURN;
    END IF;

    -- WIN: payload, commit token, and the committer's grant land in the SAME
    -- transaction as the decision.
    UPDATE artifacts
        SET version = version + 1,
            content_hash = p_content_hash,
            commit_token = p_commit_token
        WHERE id = p_artifact;
    INSERT INTO agent_states (artifact, agent, state, read_generation)
        VALUES (p_artifact, p_agent, 'MODIFIED', v_owner_generation)
        ON CONFLICT (artifact, agent) DO UPDATE
            SET state = excluded.state, read_generation = excluded.read_generation;
    outcome := 'win'; current_version := v_version + 1;
END;
$spike$;

-- The ONLY sanctioned way any test code changes a grant: the anchor
-- forced-write and the agent_states upsert in ONE transaction, SAME lock
-- order as the arbitration function (anchor first). KTD3's lock-chain
-- discipline applies to scaffolding too — a grant written outside this chain
-- would be invisible to a concurrently-arbitrating call and prove nothing.
CREATE FUNCTION ccs_spike.spike_grant_transition(
    p_artifact text,
    p_agent text,
    p_state text,
    p_read_generation bigint
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = ccs_spike, pg_temp
AS $spike$
BEGIN
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE artifact = p_artifact;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'spike: no anchor row for artifact %', p_artifact;
    END IF;
    INSERT INTO agent_states (artifact, agent, state, read_generation)
        VALUES (p_artifact, p_agent, p_state, p_read_generation)
        ON CONFLICT (artifact, agent) DO UPDATE
            SET state = excluded.state, read_generation = excluded.read_generation;
END;
$spike$;

-- R6 (RD-79 defensive floor): revoke and re-grant in the SAME transaction as
-- creation, throwaway schema or not. PUBLIC gets no EXECUTE window, ever.
REVOKE ALL ON FUNCTION ccs_spike.spike_commit_cas(text, text, bigint, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ccs_spike.spike_grant_transition(text, text, text, bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION ccs_spike.spike_commit_cas(text, text, bigint, text, text) TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION ccs_spike.spike_grant_transition(text, text, text, bigint) TO CURRENT_USER;
