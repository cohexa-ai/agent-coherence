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
    "ARBITRATION_FUNCTION",
    "GRANT_TRANSITION_FUNCTION",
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

# The two functions a binding calls. Their names and parameter names are final
# once anything binds to them: renaming a function means DROP and CREATE, which
# resets its privileges to PUBLIC.
ARBITRATION_FUNCTION = "commit_cas"
GRANT_TRANSITION_FUNCTION = "grant_transition"

# The partial unique index that admits at most one MODIFIED or EXCLUSIVE holder
# per artifact.
_ONE_WRITER_INDEX = "agent_states_one_me_holder"

# The M/E holder predicate, one fragment shared by every statement that asks
# whether another agent holds the artifact for writing.
_HOLDER_STATES_SQL = "('MODIFIED', 'EXCLUSIVE')"

_SCHEMA_DDL = """\
CREATE SCHEMA {sch};

-- tenant_id leads every key and every function's parameters. It is the
-- tenant the caller names; nothing here checks it against the caller.
-- version and owner_generation sit on one row, so the arbitration function
-- reads both in one single-row SELECT that cannot return a torn pair.
-- commit_token travels in the same atomic step as the version it names.
CREATE TABLE {sch}.artifacts (
    tenant_id        text NOT NULL,
    artifact_id      text NOT NULL,
    version          bigint NOT NULL,
    owner_generation bigint NOT NULL DEFAULT 0,
    content_hash     text,
    commit_token     text,
    PRIMARY KEY (tenant_id, artifact_id)
);

CREATE TABLE {sch}.agent_states (
    tenant_id       text NOT NULL,
    artifact_id     text NOT NULL,
    agent           text NOT NULL,
    state           text NOT NULL,
    read_generation bigint,
    PRIMARY KEY (tenant_id, artifact_id, agent)
);

-- The forced-write target: every arbitration call and every grant transition
-- updates this artifact's anchor row first, so they all serialize on one row
-- lock whichever agent_states rows they touch.
CREATE TABLE {sch}.anchor (
    tenant_id     text NOT NULL,
    artifact_id   text NOT NULL,
    forced_writes bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, artifact_id)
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

_ARBITRATION_FN_DDL = """\
CREATE FUNCTION {sch}.{fn_name}(
    p_tenant_id text,
    p_artifact_id text,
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
AS $ccs$
DECLARE
    v_version bigint;
    v_owner_generation bigint;
    v_read_generation bigint;
BEGIN
    -- Lock chain first: a forced write on this artifact's anchor row
    -- serializes this call against every concurrent grant transition,
    -- including inserts of new agent_states rows that no lock on existing
    -- rows can see. A denied call still commits this write by design: the
    -- no-mutation guarantee covers artifacts and agent_states only.
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: no anchor row for artifact %', p_artifact_id;
    END IF;

    -- Version and owner_generation from one single-row read. STRICT: a
    -- missing artifact is a loud error, never a typed outcome.
    SELECT a.version, a.owner_generation
        INTO STRICT v_version, v_owner_generation
        FROM artifacts a WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;

    -- Version leg. An expected version ahead of the stored one is corruption
    -- and outranks everything, another holder included; one behind is the
    -- ordinary conflict.
    IF p_expected_version > v_version THEN
        outcome := '{corruption}'; current_version := v_version; RETURN;
    END IF;
    IF p_expected_version < v_version THEN
        outcome := '{version_mismatch}'; current_version := v_version; RETURN;
    END IF;

    {grant_leg}

    -- Fence leg. An absent read_generation (no row, or NULL) is admitted and
    -- the version decides; only a present read_generation behind the
    -- artifact's owner_generation is refused. Reached only with the version
    -- unmoved.
    SELECT s.read_generation INTO v_read_generation
        FROM agent_states s
        WHERE s.tenant_id = p_tenant_id AND s.artifact_id = p_artifact_id AND s.agent = p_agent
        FOR UPDATE;
    IF v_read_generation IS NOT NULL AND v_read_generation < v_owner_generation THEN
        outcome := '{stale_read_generation}'; current_version := v_version; RETURN;
    END IF;

    -- Win: the content hash, the commit token and the committer's grant land
    -- in the same transaction as the decision.
    UPDATE artifacts
        SET version = version + 1,
            content_hash = p_content_hash,
            commit_token = p_commit_token
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    INSERT INTO agent_states (tenant_id, artifact_id, agent, state, read_generation)
        VALUES (p_tenant_id, p_artifact_id, p_agent, 'MODIFIED', v_owner_generation)
        ON CONFLICT (tenant_id, artifact_id, agent) DO UPDATE
            SET state = excluded.state, read_generation = excluded.read_generation;
    outcome := '{win}'; current_version := v_version + 1;
END;
$ccs$;"""

_FUNCTIONS_DDL = """\
-- The arbitration function: one SECURITY DEFINER plpgsql function owns all
-- three legs and is called as one SELECT. It runs inside the calling
-- statement's transaction; on an autocommit connection the whole decision is
-- one transaction.
{arbitration_fn}

-- The only sanctioned way to change a grant: the anchor forced write and the
-- agent_states upsert in one transaction, in the same lock order as the
-- arbitration function (anchor first). A grant written outside this chain is
-- invisible to an arbitration call running at the same time.
CREATE FUNCTION {sch}.{transition_fn}(
    p_tenant_id text,
    p_artifact_id text,
    p_agent text,
    p_state text,
    p_read_generation bigint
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
        RAISE EXCEPTION 'ccs: no anchor row for artifact %', p_artifact_id;
    END IF;
    INSERT INTO agent_states (tenant_id, artifact_id, agent, state, read_generation)
        VALUES (p_tenant_id, p_artifact_id, p_agent, p_state, p_read_generation)
        ON CONFLICT (tenant_id, artifact_id, agent) DO UPDATE
            SET state = excluded.state, read_generation = excluded.read_generation;
END;
$ccs$;

-- Revoke and grant in the same transaction as the CREATE, so PUBLIC never
-- has an EXECUTE window.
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
        arbitration_fn=_arbitration_fn_ddl(sch, ARBITRATION_FUNCTION, _GRANT_LEG_SQL),
        transition_fn=GRANT_TRANSITION_FUNCTION,
        arbitrate_sig=f"{sch}.{ARBITRATION_FUNCTION}(text, text, text, bigint, text, text)",
        transition_sig=f"{sch}.{GRANT_TRANSITION_FUNCTION}(text, text, text, text, bigint)",
    )
    return f"{_SCHEMA_DDL.format(sch=sch)}\n{functions}"
