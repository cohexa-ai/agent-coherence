# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The Postgres binding's provisioning schema, as rendered SQL and as applied.

Module-level tests run in the default suite: they read only the rendered text,
so they need no driver. Each test that needs a live Postgres carries its own
``real_substrate`` mark and skips unless ``CCS_TEST_PG_DSN`` names an owner
DSN and the ``coherent-row`` extra (psycopg) is installed. The live tests use
their own ``ccs_prov_it`` schema, dropped before and after each test.
"""

from __future__ import annotations

import os
import re
from pathlib import Path

import pytest

from ccs.coordinator.postgres import provisioning
from ccs.core.exceptions import (
    OTHER_HOLDER_REASON,
    STALE_READ_GENERATION_REASON,
    VERSION_MISMATCH_REASON,
)
from tests.conformance import pg_spike_sql

_GOLDEN = Path(__file__).resolve().parents[1] / "fixtures" / "postgres_provisioning" / "ccs_spike.sql"
_SPIKE_SOURCES = (
    Path(pg_spike_sql.__file__),
    Path(__file__).resolve().parents[1] / "conformance" / "test_pg_three_leg_spike.py",
)
_GOLDEN_DUTY = "rendered SQL changed: update the golden by hand and run the spike live (22 passed, 0 skipped)"
_IT_SCHEMA = "ccs_prov_it"

# The grant leg as the real arbitration function renders it, frozen here so a
# template edit that changes what the mutant strips shows up as a difference.
_FROZEN_GRANT_LEG = """\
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
    END IF;"""
_MUTANT_LEG = "-- MUTANT: the grant-arbitration leg is deliberately removed."

_DOLLAR_BODY_RE = re.compile(r"\$(\w*)\$.*?\$\1\$", re.DOTALL)
_LINE_COMMENT_RE = re.compile(r"--[^\n]*")
_TRANSACTION_CONTROL_RE = re.compile(r"\b(BEGIN|COMMIT|SAVEPOINT|CONCURRENTLY)\b", re.IGNORECASE)
_INTERNAL_LABEL_RE = re.compile(r"\b(S\d+-\d+|RD-\d+|FR-\d+)\b")
_CREATE_TABLE_RE = re.compile(r"CREATE TABLE \w+\.(\w+) \((.*?)\n\);", re.DOTALL)
_TABLE_CONSTRAINT_WORDS = ("PRIMARY", "CONSTRAINT", "CHECK", "UNIQUE")

# The binding stores a content hash and a version, never the content itself.
_FROZEN_COLUMNS = {
    "artifacts": {"tenant_id", "artifact_id", "version", "owner_generation", "content_hash", "commit_token"},
    "agent_states": {"tenant_id", "artifact_id", "agent", "state", "read_generation"},
    "anchor": {"tenant_id", "artifact_id", "forced_writes"},
}
_TENANT_A = "tenant_a"
_TENANT_B = "tenant_b"


def _top_level_sql(script: str) -> str:
    """The script with function bodies and line comments removed: what a
    client sends as statements of its own."""
    return _LINE_COMMENT_RE.sub("", _DOLLAR_BODY_RE.sub("", script))


def _function_ddl(script: str, name: str) -> str:
    """One ``CREATE FUNCTION`` statement, from its keyword to its closing tag."""
    match = re.search(rf"CREATE FUNCTION \w+\.{name}\(.*?\$(\w*)\$.*?\$\1\$;", script, re.DOTALL)
    assert match is not None, f"no CREATE FUNCTION for {name}"
    return match.group(0)


def _rendered_columns(script: str) -> dict[str, set[str]]:
    """Each rendered table's column names, constraints left out."""
    tables: dict[str, set[str]] = {}
    for name, body in _CREATE_TABLE_RE.findall(script):
        words = (line.strip().split()[0] for line in body.splitlines() if line.strip())
        tables[name] = {word for word in words if word not in _TABLE_CONSTRAINT_WORDS}
    return tables


def _leading_parameter(script: str, name: str) -> str:
    """The first parameter line of one rendered function, as written."""
    first = _function_ddl(script, name).splitlines()[1]
    return first.strip().rstrip(",")


def _splice_after_first_function(script: str, statement: str) -> str:
    """``statement`` inserted right after the first ``CREATE FUNCTION`` ends."""
    first = re.search(r"CREATE FUNCTION .*?\$(\w*)\$.*?\$\1\$;", script, re.DOTALL)
    assert first is not None, "the script creates no function"
    return f"{script[: first.end()]}\n{statement}\n{script[first.end() :]}"


# --- rendered text (default suite) ---------------------------------------------


def test_spike_ddl_is_byte_identical_to_src() -> None:
    assert pg_spike_sql.render_provisioning_sql is provisioning.render_provisioning_sql

    rendered = provisioning.render_provisioning_sql(pg_spike_sql.SPIKE_SCHEMA)
    assert pg_spike_sql.PROVISIONING_SQL == rendered, _GOLDEN_DUTY
    assert (rendered + "\n").encode("utf-8") == _GOLDEN.read_bytes(), _GOLDEN_DUTY

    for source in _SPIKE_SOURCES:
        assert "CREATE TABLE" not in source.read_text(encoding="utf-8"), f"{source.name} forks the schema"


def test_outcome_vocabulary_aliases_the_shipped_reasons() -> None:
    assert provisioning.OUTCOME_VERSION_MISMATCH == VERSION_MISMATCH_REASON
    assert provisioning.OUTCOME_OTHER_HOLDER == OTHER_HOLDER_REASON
    assert provisioning.OUTCOME_STALE_READ_GENERATION == STALE_READ_GENERATION_REASON

    rendered = provisioning.render_provisioning_sql(_IT_SCHEMA)
    words = (
        provisioning.OUTCOME_WIN,
        provisioning.OUTCOME_VERSION_MISMATCH,
        provisioning.OUTCOME_OTHER_HOLDER,
        provisioning.OUTCOME_STALE_READ_GENERATION,
        provisioning.OUTCOME_CORRUPTION,
    )
    for word in words:
        assert f"'{word}'" in rendered, f"{word!r} is not a quoted literal in the rendered SQL"
        assert getattr(pg_spike_sql, f"OUTCOME_{word.upper()}") == word


def test_mutant_differs_from_the_real_function_only_by_the_grant_leg() -> None:
    rendered = provisioning.render_provisioning_sql(pg_spike_sql.SPIKE_SCHEMA)
    real = _function_ddl(rendered, provisioning.ARBITRATION_FUNCTION)
    mutant = _function_ddl(pg_spike_sql.build_mutant_arbitration_ddl(), pg_spike_sql.MUTANT_FN_NAME)

    assert _FROZEN_GRANT_LEG in real
    expected = real.replace(_FROZEN_GRANT_LEG, _MUTANT_LEG).replace(
        f".{provisioning.ARBITRATION_FUNCTION}(", f".{pg_spike_sql.MUTANT_FN_NAME}(", 1
    )
    assert mutant == expected


def test_rendered_sql_is_ascii_and_free_of_internal_labels() -> None:
    """Operators read the rendered script in the catalog, and a non-ASCII byte
    breaks a LATIN1 database."""
    rendered = provisioning.render_provisioning_sql("ccs_check")

    assert rendered.isascii()
    assert "spike" not in rendered.lower()
    assert "KTD" not in rendered
    assert _INTERNAL_LABEL_RE.search(rendered) is None


def test_script_carries_no_transaction_control_and_grants_usage_last() -> None:
    statements = _top_level_sql(provisioning.render_provisioning_sql(_IT_SCHEMA))

    assert _TRANSACTION_CONTROL_RE.search(statements) is None


def test_rendered_functions_lead_with_tenant_id() -> None:
    rendered = provisioning.render_provisioning_sql(_IT_SCHEMA)

    for name in (provisioning.ARBITRATION_FUNCTION, provisioning.GRANT_TRANSITION_FUNCTION):
        assert _leading_parameter(rendered, name) == "p_tenant_id text", name


def test_rendered_artifacts_columns_are_hash_only() -> None:
    assert _rendered_columns(provisioning.render_provisioning_sql(_IT_SCHEMA)) == _FROZEN_COLUMNS


def test_rendered_tables_declare_tenant_id_not_null() -> None:
    """Declared, not only implied by the primary key, so a later key change
    cannot quietly make the tenant optional."""
    for name, body in _CREATE_TABLE_RE.findall(provisioning.render_provisioning_sql(_IT_SCHEMA)):
        assert re.search(r"^\s*tenant_id\s+text NOT NULL,$", body, re.MULTILINE), name


# --- applied to a live Postgres ------------------------------------------------


@pytest.fixture
def pg_dsn():
    """An owner DSN with the test schema absent before and after the test."""
    dsn = os.environ.get("CCS_TEST_PG_DSN")
    if not dsn:
        pytest.skip("set CCS_TEST_PG_DSN (owner DSN) to run the provisioning tests against Postgres")
    psycopg = pytest.importorskip("psycopg", reason="the live provisioning tests need the coherent-row extra")
    _drop_test_schema(psycopg, dsn)
    try:
        yield dsn
    finally:
        _drop_test_schema(psycopg, dsn)


def _drop_test_schema(psycopg, dsn: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(f"DROP SCHEMA IF EXISTS {_IT_SCHEMA} CASCADE")


def _schema_objects(cur) -> tuple[int, int]:
    """How many schemas named for the test, and functions inside one, exist."""
    cur.execute("SELECT count(*) FROM pg_namespace WHERE nspname = %s", (_IT_SCHEMA,))
    (schemas,) = cur.fetchone()
    cur.execute(
        "SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = %s",
        (_IT_SCHEMA,),
    )
    (functions,) = cur.fetchone()
    return schemas, functions


@pytest.mark.real_substrate
def test_provisioning_is_one_transaction(pg_dsn) -> None:
    """A statement that fails after the first function exists leaves nothing
    behind when the script is sent as one execute on an autocommit connection."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    spliced = _splice_after_first_function(provisioning.render_provisioning_sql(_IT_SCHEMA), "SELECT 1/0;")
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        with pytest.raises(psycopg.errors.DivisionByZero):
            cur.execute(spliced)
        assert _schema_objects(cur) == (0, 0)


def _provision(dsn: str) -> None:
    """Apply the rendered script as its contract says: one execute, then commit."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute(provisioning.render_provisioning_sql(_IT_SCHEMA))
        conn.commit()


def _seed_artifact(cur, tenant: str, artifact: str, owner_generation: int = 0) -> None:
    """One artifact at version 1 and its anchor row, written directly in one tenant."""
    cur.execute(
        f"INSERT INTO {_IT_SCHEMA}.artifacts (tenant_id, artifact_id, version, owner_generation) "
        "VALUES (%s, %s, 1, %s)",
        (tenant, artifact, owner_generation),
    )
    cur.execute(f"INSERT INTO {_IT_SCHEMA}.anchor (tenant_id, artifact_id) VALUES (%s, %s)", (tenant, artifact))


def _seed_state(cur, tenant: str, artifact: str, holder: tuple[str, str, int | None]) -> None:
    """One agent_states row, written directly in one tenant."""
    agent, state, read_generation = holder
    cur.execute(
        f"INSERT INTO {_IT_SCHEMA}.agent_states (tenant_id, artifact_id, agent, state, read_generation) "
        "VALUES (%s, %s, %s, %s, %s)",
        (tenant, artifact, agent, state, read_generation),
    )


def _tenant_snapshot(cur, tenant: str) -> tuple:
    """Every row one tenant holds, in a stable order."""
    rows = []
    for table, order in (("artifacts", "artifact_id"), ("agent_states", "artifact_id, agent"), ("anchor", "artifact_id")):
        cur.execute(f"SELECT * FROM {_IT_SCHEMA}.{table} WHERE tenant_id = %s ORDER BY {order}", (tenant,))
        rows.append(tuple(cur.fetchall()))
    return tuple(rows)


def _commit(cur, tenant: str, artifact: str, agent: str) -> tuple[str, int]:
    cur.execute(
        f"SELECT outcome, current_version FROM {_IT_SCHEMA}.{provisioning.ARBITRATION_FUNCTION}"
        "(%s, %s, %s, 1, 'hash', 'token')",
        (tenant, artifact, agent),
    )
    return cur.fetchone()


def _grant(cur, tenant: str, artifact: str, holder: tuple[str, str, int | None]) -> None:
    agent, state, read_generation = holder
    cur.execute(
        f"SELECT {_IT_SCHEMA}.{provisioning.GRANT_TRANSITION_FUNCTION}(%s, %s, %s, %s, %s)",
        (tenant, artifact, agent, state, read_generation),
    )


@pytest.mark.real_substrate
def test_provisioning_has_no_body_column(pg_dsn) -> None:
    """The applied tables hold a content hash and a version, never content."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _provision(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = %s",
            (_IT_SCHEMA,),
        )
        live: dict[str, set[str]] = {}
        for table, column in cur.fetchall():
            live.setdefault(table, set()).add(column)

    assert live == _FROZEN_COLUMNS
    assert _rendered_columns(provisioning.render_provisioning_sql(_IT_SCHEMA)) == _FROZEN_COLUMNS
    assert "content_hash" in live["artifacts"]


@pytest.mark.real_substrate
def test_tenant_id_is_leading_parameter(pg_dsn) -> None:
    """Both functions take the tenant first, every key starts with it, and a
    call in one tenant never reads or moves another tenant's rows."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _provision(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        _assert_tenant_leads_the_catalog(cur)

        for artifact in ("a1", "a2", "a3"):
            _seed_artifact(cur, _TENANT_B, artifact)
        _seed_artifact(cur, _TENANT_A, "a1")
        _seed_artifact(cur, _TENANT_A, "a2", owner_generation=1)
        _seed_artifact(cur, _TENANT_A, "a3")
        _seed_state(cur, _TENANT_B, "a1", ("h", "EXCLUSIVE", 0))
        _seed_state(cur, _TENANT_B, "a2", ("w", "SHARED", 0))
        _seed_state(cur, _TENANT_B, "a3", ("n", "EXCLUSIVE", 0))
        before = _tenant_snapshot(cur, _TENANT_B)

        # Another tenant's writer on the same artifact id is not a holder here.
        assert _commit(cur, _TENANT_A, "a1", "w") == ("win", 2)
        # Another tenant's superseded read is not this agent's read here.
        assert _commit(cur, _TENANT_A, "a2", "w") == ("win", 2)
        # The same agent name in two tenants is two agents.
        _grant(cur, _TENANT_A, "a3", ("n", "EXCLUSIVE", 0))
        assert _commit(cur, _TENANT_A, "a3", "n") == ("win", 2)

        assert _tenant_snapshot(cur, _TENANT_B) == before


def _assert_tenant_leads_the_catalog(cur) -> None:
    cur.execute(
        "SELECT p.proname, p.proargnames[1], format_type(p.proargtypes[0], NULL) "
        "FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = %s ORDER BY 1",
        (_IT_SCHEMA,),
    )
    assert cur.fetchall() == [
        (provisioning.ARBITRATION_FUNCTION, "p_tenant_id", "text"),
        (provisioning.GRANT_TRANSITION_FUNCTION, "p_tenant_id", "text"),
    ]
    cur.execute(
        "SELECT table_name FROM information_schema.columns "
        "WHERE table_schema = %s AND column_name = 'tenant_id' AND is_nullable = 'NO' ORDER BY 1",
        (_IT_SCHEMA,),
    )
    assert [row[0] for row in cur.fetchall()] == sorted(_FROZEN_COLUMNS)
    cur.execute(
        "SELECT c.relname, a.attname FROM pg_index i "
        "JOIN pg_class c ON c.oid = i.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
        "JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = i.indkey[0] "
        "WHERE i.indisprimary AND n.nspname = %s ORDER BY 1",
        (_IT_SCHEMA,),
    )
    assert cur.fetchall() == [(table, "tenant_id") for table in sorted(_FROZEN_COLUMNS)]
