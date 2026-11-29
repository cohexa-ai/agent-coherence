# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The Postgres binding's provisioning schema, emitted as SQL text.

:func:`render_provisioning_sql` returns the schema the binding needs as one
script: the tables, the ``SECURITY DEFINER`` arbitration function, the
grant-transition function, and their privileges. This module only emits text,
as :func:`ccs.adapters.coherent_row.provisioning_sql` does: it imports no
database driver and nothing in the library applies the script.
"""

from __future__ import annotations

import re

from ccs.core.exceptions import (
    OTHER_HOLDER_REASON,
    STALE_READ_GENERATION_REASON,
    VERSION_MISMATCH_REASON,
)

__all__ = [
    "OUTCOME_CORRUPTION",
    "OUTCOME_OTHER_HOLDER",
    "OUTCOME_STALE_READ_GENERATION",
    "OUTCOME_VERSION_MISMATCH",
    "OUTCOME_WIN",
    "render_provisioning_sql",
]


_IDENTIFIER_RE = re.compile(r"^[a-z_][a-z0-9_]*$")


def _validate_identifier(name: str) -> str:
    """Refuse any identifier that could smuggle SQL into the emitted DDL."""
    if not _IDENTIFIER_RE.fullmatch(name):
        raise ValueError(f"unsafe SQL identifier: {name!r}")
    return name


# The arbitration function's typed outcomes. Three alias the shipped reason
# constants, so the words the SQL returns and the words a Python caller maps
# them to are one symbol each.
OUTCOME_WIN = "win"
OUTCOME_VERSION_MISMATCH = VERSION_MISMATCH_REASON
OUTCOME_OTHER_HOLDER = OTHER_HOLDER_REASON
OUTCOME_STALE_READ_GENERATION = STALE_READ_GENERATION_REASON
OUTCOME_CORRUPTION = "corruption"

_OUTCOME_FIELDS = {
    "win": OUTCOME_WIN,
    "version_mismatch": OUTCOME_VERSION_MISMATCH,
    "stale_read_generation": OUTCOME_STALE_READ_GENERATION,
    "corruption": OUTCOME_CORRUPTION,
}

# The M/E holder predicate, one fragment shared by every statement that asks
# whether another agent holds the artifact for writing.
_HOLDER_STATES_SQL = "('MODIFIED', 'EXCLUSIVE')"

_SCHEMA_DDL = """\
CREATE SCHEMA {sch};

-- version + owner_generation are CO-LOCATED on one row (KTD3): the pair-read
-- is a single-row SELECT, untearable by construction — splitting them would
-- manufacture a torn-pair proof obligation the spike does not need.
-- commit_token is present-but-unreconciled (R10): build-phase reconciliation
-- would re-read it after an unknown-outcome driver error; the spike only
-- proves the column travels in the same atomic step.
CREATE TABLE {sch}.artifacts (
    id               text PRIMARY KEY,
    version          bigint NOT NULL,
    owner_generation bigint NOT NULL DEFAULT 0,
    content_hash     text,
    commit_token     text
);

CREATE TABLE {sch}.agent_states (
    artifact        text NOT NULL,
    agent           text NOT NULL,
    state           text NOT NULL,
    read_generation bigint,
    PRIMARY KEY (artifact, agent)
);

-- The forcing-write target: every arbitration call and every grant transition
-- UPDATEs this artifact's anchor row FIRST, so they all serialize on one row
-- lock regardless of which agent_states rows they touch (KTD3).
CREATE TABLE {sch}.anchor (
    artifact      text PRIMARY KEY,
    forced_writes bigint NOT NULL DEFAULT 0
);"""

_GRANT_LEG_SQL = f"""\
-- Leg 2: grant arbitration. This statement takes a FRESH snapshot: if the
    -- anchor UPDATE above waited out a peer's grant-transition commit, the
    -- rows read here are the peer's COMMITTED rows — the mechanism the naive
    -- single-statement construction structurally lacks.
    PERFORM 1 FROM agent_states s
        WHERE s.artifact = p_artifact
          AND s.agent <> p_agent
          AND s.state IN {_HOLDER_STATES_SQL}
        FOR UPDATE;
    IF FOUND THEN
        outcome := '{OUTCOME_OTHER_HOLDER}'; current_version := v_version; RETURN;
    END IF;"""

_ARBITRATION_FN_DDL = """\
CREATE FUNCTION {sch}.{fn_name}(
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
SET search_path = {sch}, pg_temp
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
        outcome := '{corruption}'; current_version := v_version; RETURN;
    END IF;
    IF p_expected_version < v_version THEN
        outcome := '{version_mismatch}'; current_version := v_version; RETURN;
    END IF;

    {grant_leg}

    -- Leg 3: read-generation fence. Contract verbatim: an ABSENT
    -- read_generation (no row, or NULL) is ADMITTED — version-CAS arbitrates;
    -- ONLY a PRESENT-and-superseded read_generation is rejected. Reachable
    -- only with the version UNMOVED, which is the shipped precedence pin.
    SELECT s.read_generation INTO v_read_generation
        FROM agent_states s
        WHERE s.artifact = p_artifact AND s.agent = p_agent
        FOR UPDATE;
    IF v_read_generation IS NOT NULL AND v_read_generation < v_owner_generation THEN
        outcome := '{stale_read_generation}'; current_version := v_version; RETURN;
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
    outcome := '{win}'; current_version := v_version + 1;
END;
$spike$;"""

_FUNCTIONS_DDL = """\
-- The construction under test (KTD1): one SECURITY DEFINER VOLATILE plpgsql
-- function owning all three legs, invoked as one SELECT. It runs INSIDE the
-- invoking statement's transaction (plpgsql cannot commit); with an autocommit
-- client the whole ladder is one self-contained transaction.
{arbitration_fn}

-- The ONLY sanctioned way any test code changes a grant: the anchor
-- forced-write and the agent_states upsert in ONE transaction, SAME lock
-- order as the arbitration function (anchor first). KTD3's lock-chain
-- discipline applies to scaffolding too — a grant written outside this chain
-- would be invisible to a concurrently-arbitrating call and prove nothing.
CREATE FUNCTION {sch}.spike_grant_transition(
    p_artifact text,
    p_agent text,
    p_state text,
    p_read_generation bigint
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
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
REVOKE ALL ON FUNCTION {arbitrate_sig} FROM PUBLIC;
REVOKE ALL ON FUNCTION {transition_sig} FROM PUBLIC;
GRANT EXECUTE ON FUNCTION {arbitrate_sig} TO CURRENT_USER;
GRANT EXECUTE ON FUNCTION {transition_sig} TO CURRENT_USER;"""


def _arbitration_fn_ddl(sch: str, fn_name: str, grant_leg: str) -> str:
    """One template for the real arbitration function and any variant of it
    that a test builds by replacing the grant leg."""
    _validate_identifier(fn_name)
    return _ARBITRATION_FN_DDL.format(sch=sch, fn_name=fn_name, grant_leg=grant_leg, **_OUTCOME_FIELDS)


def render_provisioning_sql(schema: str) -> str:
    """The binding schema for ``schema``, as one SQL script."""
    sch = _validate_identifier(schema)
    functions = _FUNCTIONS_DDL.format(
        sch=sch,
        arbitration_fn=_arbitration_fn_ddl(sch, "spike_commit_cas", _GRANT_LEG_SQL),
        arbitrate_sig=f"{sch}.spike_commit_cas(text, text, bigint, text, text)",
        transition_sig=f"{sch}.spike_grant_transition(text, text, text, bigint)",
    )
    return f"{_SCHEMA_DDL.format(sch=sch)}\n{functions}"
