# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""SQL for the Postgres three-leg boundary spike — test tree ONLY, nothing ships.

Research spike (plan ``docs/plans/2026-09-01-1824-test-pg-three-leg-spike-plan.md``,
origin BRD §9): can Postgres at READ COMMITTED host the full three-leg deny —
version-CAS, grant arbitration, read-generation fence — as ONE atomic step a
client invokes as a single statement? The construction under test is a
``SECURITY DEFINER`` plpgsql function plus an actually-WRITTEN per-artifact
anchor row; the deliberately naive single-statement construction is emitted too,
as the negative control that must lose the grant leg.

The load-bearing mechanism: at READ COMMITTED every *statement* inside a
VOLATILE plpgsql function takes a fresh snapshot, so the grant-leg read that
runs after blocking on a peer's anchor-row lock sees the peer's committed
grant — which the naive single statement structurally cannot, because its one
snapshot predates the wait. The anchor-row write forces every grant transition
into the same lock chain (including INSERTs of NEW agent_states rows, which no
row lock on existing rows can see).

The schema and both functions now come from the library:
:func:`ccs.coordinator.postgres.provisioning.render_provisioning_sql` renders
them as one script, and the fixture applies :data:`PROVISIONING_SQL` with one
execute, so the spike is the live regression for exactly the SQL the library
emits until the binding's own tests port it. What stays here is scaffolding:
the teeth-check mutant (built from the library's private template so the two
cannot drift), the naive control, the generation-bump function, and the client
statements. The earlier ``SpikeSql`` dataclass split the DDL into two sections
and refused a joined script, so a caller could not apply the functions outside
one transaction; one script sent as one execute is one transaction in both
autocommit modes, so the split is gone. This module imports no driver, so
collection never requires the ``coherent-row`` extra.
"""

from __future__ import annotations

from ccs.coordinator.postgres._ddl_liveness import render_liveness_functions
from ccs.coordinator.postgres.provisioning import (
    _ARBITRATION_ARG_TYPES,
    _HOLDER_STATES_SQL,
    _PROVISIONING_ROLE,
    ARBITRATION_FUNCTION,
    GRANT_TRANSITION_FUNCTION,
    OUTCOME_CORRUPTION,
    OUTCOME_OTHER_HOLDER,
    OUTCOME_STALE_READ_GENERATION,
    OUTCOME_VERSION_MISMATCH,
    OUTCOME_WIN,
    _arbitration_fn_ddl,
    _validate_identifier,
    render_provisioning_sql,
)

__all__ = [
    "ARBITRATE_SQL",
    "BUMP_OWNER_GENERATION_SQL",
    "DROP_ONE_WRITER_INDEX_SQL",
    "GRANT_TRANSITION_SQL",
    "INSERT_ANCHOR_SQL",
    "INSERT_ARTIFACT_SQL",
    "LOCK_AGENT_STATE_ROW_SQL",
    "LOCK_ARTIFACT_ROW_SQL",
    "MUTANT_ARBITRATE_SQL",
    "MUTANT_FN_NAME",
    "NAIVE_COMMIT_CAS_SQL",
    "OUTCOME_CORRUPTION",
    "OUTCOME_OTHER_HOLDER",
    "OUTCOME_STALE_READ_GENERATION",
    "OUTCOME_VERSION_MISMATCH",
    "OUTCOME_WIN",
    "OUT_OF_ANCHOR_SWEEP_FN",
    "PAIR_READ_SQL",
    "PROVISIONING_SQL",
    "READ_AGENT_STATES_SQL",
    "READ_ANCHOR_SQL",
    "READ_ARTIFACT_SQL",
    "RESET_ROWS_SQL",
    "SPIKE_SCHEMA",
    "SPIKE_TENANT",
    "build_bump_transition_ddl",
    "build_mutant_arbitration_ddl",
    "build_out_of_anchor_sweep_ddl",
    "render_provisioning_sql",
]


SPIKE_SCHEMA = _validate_identifier("ccs_spike")

# The spike runs in one tenant. The literal is validated as an identifier, so
# interpolating it into the call and seed statements cannot inject SQL, and no
# call site's parameter tuple changes.
SPIKE_TENANT = _validate_identifier("spike_tenant")

# The script the fixture applies: the library's rendering, unchanged, granted
# to the provisioning user itself so the bytes match the golden file whatever
# user the DSN names.
PROVISIONING_SQL = render_provisioning_sql(SPIKE_SCHEMA, _PROVISIONING_ROLE)

MUTANT_FN_NAME = "spike_commit_cas_mutant"


def build_mutant_arbitration_ddl(schema: str = SPIKE_SCHEMA) -> str:
    """The SAME arbitration function with the grant leg STRIPPED — the
    Verification Contract's teeth check: the other_holder scenarios must flip
    red under this mutant, or the spike cannot fail and proves nothing. Emitted
    from the same template as the real function so the two can never drift."""
    sch = _validate_identifier(schema)
    mutant_leg = "-- MUTANT: the grant-arbitration leg is deliberately removed."
    sig = f"{sch}.{MUTANT_FN_NAME}({_ARBITRATION_ARG_TYPES})"
    return (
        f"{_arbitration_fn_ddl(sch, MUTANT_FN_NAME, mutant_leg)}\n\n"
        f"REVOKE ALL ON FUNCTION {sig} FROM PUBLIC;\n"
        f"GRANT EXECUTE ON FUNCTION {sig} TO CURRENT_USER;"
    )


OUT_OF_ANCHOR_SWEEP_FN = "sweep_pair_out_of_anchor"

# The production sweep's wait for the anchor, and the comment its transition
# follows: what the mutant below moves.
_SWEEP_ANCHOR_WAIT = """\
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = p_tenant_id AND artifact_id = p_artifact_id;
    IF NOT FOUND THEN
        RETURN NULL;
    END IF;
"""
_SWEEP_TRANSITION = "    -- What each trigger means, from the registry's own trigger sets."
_SWEEP_BUMP = """\
    IF v_verdict LIKE 'reclaim%' THEN
        UPDATE artifacts a SET owner_generation = a.owner_generation + 1
            WHERE a.tenant_id = p_tenant_id AND a.artifact_id = p_artifact_id;
    END IF;
"""


def build_out_of_anchor_sweep_ddl(schema: str) -> str:
    """The production ``sweep_pair`` under another name, judging the pair and
    moving the owner generation before it waits for the anchor instead of
    after: the sweep two sweepers bump twice. Built from the rendered function,
    so the two cannot drift."""
    sch = _validate_identifier(schema)
    rendered = render_liveness_functions(sch)
    real = rendered[rendered.index(f"CREATE FUNCTION {sch}.sweep_pair(") :]
    changes = (
        (f"{sch}.sweep_pair(", f"{sch}.{OUT_OF_ANCHOR_SWEEP_FN}("),
        (_SWEEP_ANCHOR_WAIT, ""),
        (_SWEEP_TRANSITION, f"{_SWEEP_BUMP}{_SWEEP_ANCHOR_WAIT}{_SWEEP_TRANSITION}"),
        ("('reclaim_heartbeat', true, ", "('reclaim_heartbeat', false, "),
        ("('reclaim_max_hold', true, ", "('reclaim_max_hold', false, "),
    )
    for old, new in changes:
        if real.count(old) != 1:
            raise AssertionError(f"the sweep no longer holds exactly one {old!r}")
        real = real.replace(old, new)
    return real


# --- client-side statements (positional %s params, order in the comment) -----

# (artifact, agent, expected_version, content_hash, commit_token)
ARBITRATE_SQL = (
    f"SELECT outcome, current_version "
    f"FROM {SPIKE_SCHEMA}.{ARBITRATION_FUNCTION}('{SPIKE_TENANT}', %s, %s, %s, %s, %s, NULL, NULL, false)"
)

# Same signature against the teeth-check mutant (grant leg removed).
# (artifact, agent, expected_version, content_hash, commit_token)
MUTANT_ARBITRATE_SQL = (
    f"SELECT outcome, current_version "
    f"FROM {SPIKE_SCHEMA}.{MUTANT_FN_NAME}('{SPIKE_TENANT}', %s, %s, %s, %s, %s, NULL, NULL, false)"
)

# (artifact, agent, state). The store applies the transition rules itself: a
# grant into EXCLUSIVE or MODIFIED captures the owner generation as the claim.
GRANT_TRANSITION_SQL = (
    f"SELECT outcome FROM {SPIKE_SCHEMA}.{GRANT_TRANSITION_FUNCTION}('{SPIKE_TENANT}', %s, %s, %s)"
)

# The pair-read accessor: BOTH halves from one single-row statement (KTD3).
# (artifact)
PAIR_READ_SQL = (
    f"SELECT version, owner_generation FROM {SPIKE_SCHEMA}.artifacts WHERE artifact_id = %s"
)

# The negative control (U2, §9.2's predicted loser): version-CAS and the grant
# check assembled into ONE statement whose single snapshot predates any lock
# wait — after blocking, the row re-check sees the peer's committed tuple but
# the NOT EXISTS subquery keeps the stale statement snapshot.
# (content_hash, commit_token, artifact, expected_version, agent)
NAIVE_COMMIT_CAS_SQL = f"""\
UPDATE {SPIKE_SCHEMA}.artifacts a
   SET version = a.version + 1, content_hash = %s, commit_token = %s
 WHERE a.artifact_id = %s
   AND a.version = %s
   AND NOT EXISTS (
       SELECT 1 FROM {SPIKE_SCHEMA}.agent_states s
        WHERE s.tenant_id = a.tenant_id
          AND s.artifact_id = a.artifact_id
          AND s.agent <> %s
          AND s.state IN {_HOLDER_STATES_SQL})"""

# U2's forcing scaffold: take the artifact's row lock WITHOUT bumping the
# version (no trigger mints versions in the spike schema), so a blocked naive
# statement still passes its version qual on the EvalPlanQual re-check.
# (artifact)
LOCK_ARTIFACT_ROW_SQL = (
    f"UPDATE {SPIKE_SCHEMA}.artifacts SET content_hash = content_hash WHERE artifact_id = %s"
)

# --- seeding / inspection scaffolding (single-threaded, pre-barrier — KTD4) --

# (artifact_id, version, owner_generation). The artifact is named for its id.
INSERT_ARTIFACT_SQL = (
    f"INSERT INTO {SPIKE_SCHEMA}.artifacts (tenant_id, artifact_id, name, version, owner_generation) "
    f"SELECT '{SPIKE_TENANT}', s.a, s.a, s.v, s.g FROM (VALUES (%s, %s::bigint, %s::bigint)) AS s(a, v, g)"
)

# (artifact)
INSERT_ANCHOR_SQL = f"INSERT INTO {SPIKE_SCHEMA}.anchor (tenant_id, artifact_id) VALUES ('{SPIKE_TENANT}', %s)"

# Fence-precondition scaffold: supersede outstanding read_generations by
# bumping the artifact's owner_generation, as the shipped sweep/invalidate
# would. Routed through the SAME anchor lock chain as every other conflicting
# transition (see build_bump_transition_ddl below): the shipped contract
# serializes the generation-bumping sweep with the atomic mutations, and the
# scaffold models that discipline so no test can accidentally rely on an
# unserialized bump.
# (artifact)
BUMP_OWNER_GENERATION_SQL = f"SELECT {SPIKE_SCHEMA}.spike_bump_owner_generation(%s)"

# (artifact)
READ_ARTIFACT_SQL = (
    f"SELECT version, owner_generation, content_hash, commit_token "
    f"FROM {SPIKE_SCHEMA}.artifacts WHERE artifact_id = %s"
)

# (artifact)
READ_AGENT_STATES_SQL = (
    f"SELECT agent, state, read_generation FROM {SPIKE_SCHEMA}.agent_states "
    f"WHERE artifact_id = %s ORDER BY agent"
)

# (artifact)
READ_ANCHOR_SQL = f"SELECT forced_writes FROM {SPIKE_SCHEMA}.anchor WHERE artifact_id = %s"

# The teeth check's positive control: with the one-writer index gone, only the
# grant leg stands between a committer and a peer's grant. Run only inside a
# transaction that is rolled back. The index name is written out, not taken
# from the library, so a rename shows up here as a failure.
DROP_ONE_WRITER_INDEX_SQL = f"DROP INDEX {SPIKE_SCHEMA}.agent_states_one_me_holder"

# Per-attempt reset for the cross-process cases: rows only, schema untouched.
# Transfer records and pending notices reference artifacts, so they go in the
# same statement.
RESET_ROWS_SQL = (
    f"TRUNCATE {SPIKE_SCHEMA}.artifacts, {SPIKE_SCHEMA}.agent_states, {SPIKE_SCHEMA}.anchor, "
    f"{SPIKE_SCHEMA}.transfer_records, {SPIKE_SCHEMA}.pending_notices"
)

# Timeout-forcing scaffold: a raw row lock on one agent_states row that stays
# deliberately OUTSIDE the anchor chain, so a victim arbitration call EXECUTES
# its anchor bump and blocks only at the grant leg's FOR UPDATE — giving the
# statement_timeout cancel a real intra-function write to roll back.
# (artifact, agent)
LOCK_AGENT_STATE_ROW_SQL = (
    f"SELECT 1 FROM {SPIKE_SCHEMA}.agent_states WHERE artifact_id = %s AND agent = %s FOR UPDATE"
)


def build_bump_transition_ddl(schema: str = SPIKE_SCHEMA) -> str:
    """The generation-bump scaffold as a function in the anchor lock chain.

    Scaffolding, not the construction under test — but the shipped contract
    requires the generation-bumping sweep serialized under the SAME lock as
    the atomic mutations, so even seeding models the discipline a build must
    honor. Applied by the fixture in the same provisioning transaction as the
    other functions (R6's revoke/grant pairing included).
    """
    sch = _validate_identifier(schema)
    sig = f"{sch}.spike_bump_owner_generation(text)"
    return f"""\
CREATE FUNCTION {sch}.spike_bump_owner_generation(p_artifact text)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $spike$
BEGIN
    UPDATE anchor SET forced_writes = forced_writes + 1
        WHERE tenant_id = '{SPIKE_TENANT}' AND artifact_id = p_artifact;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'spike: no anchor row for artifact %', p_artifact;
    END IF;
    UPDATE artifacts SET owner_generation = owner_generation + 1
        WHERE tenant_id = '{SPIKE_TENANT}' AND artifact_id = p_artifact;
END;
$spike$;

REVOKE ALL ON FUNCTION {sig} FROM PUBLIC;
GRANT EXECUTE ON FUNCTION {sig} TO CURRENT_USER;"""
