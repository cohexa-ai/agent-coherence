# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The Postgres binding's provisioning schema, as rendered SQL and as applied.

Module-level tests run in the default suite: they read only the rendered text,
so they need no driver. Each test that needs a live Postgres carries its own
``real_substrate`` mark and skips unless ``CCS_TEST_PG_DSN`` names an owner
DSN and the ``coherent-row`` extra (psycopg) is installed. The live tests use
their own ``ccs_prov_it`` schemas and three cluster-wide ``ccs_prov_it_*``
roles, dropped before and after each test, so run them one at a time
(``-n 0``) against a server no other run is using.
"""

from __future__ import annotations

import itertools
import os
import re
import uuid
from pathlib import Path

import pytest

from ccs.coordinator.postgres import provisioning
from ccs.core.exceptions import (
    OTHER_HOLDER_REASON,
    STALE_READ_GENERATION_REASON,
    VERSION_MISMATCH_REASON,
)
from ccs.core.states import MESIState
from tests.conformance import pg_spike_sql

_GOLDEN = Path(__file__).resolve().parents[1] / "fixtures" / "postgres_provisioning" / "ccs_spike.sql"
_SPIKE_SOURCES = (
    Path(pg_spike_sql.__file__),
    Path(__file__).resolve().parents[1] / "conformance" / "test_pg_three_leg_spike.py",
)
_GOLDEN_DUTY = "rendered SQL changed: update the golden by hand and run the spike live (22 passed, 0 skipped)"
_IT_SCHEMA = "ccs_prov_it"
_IT_ROLE_SCHEMA = "ccs_prov_it_role"
_IT_OWNER = "ccs_prov_it_owner"
_IT_APP = "ccs_prov_it_app"
_IT_OTHER = "ccs_prov_it_other"
_IT_ROLES = (_IT_OWNER, _IT_APP, _IT_OTHER)
_IT_MISSING = "ccs_prov_it_missing"

# Refused as the schema and as the role: PUBLIC under either spelling, a
# system prefix, anything that could end the identifier, uppercase, and the
# two lengths Postgres would reject or silently truncate.
_UNSAFE_NAMES = ("public", "PUBLIC", "pg_x", 'a"b', "a'b", "a;b", "a b", "x\n", "Abc", "", "a" * 64)
# Refused as the role only: each names a special role when it follows TO.
_SPECIAL_ROLE_NAMES = ("none", "current_user", "session_user", "current_role")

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
# The holder states, written out here rather than taken from src, so a change
# to the shared fragment shows up as a difference.
_FROZEN_HOLDER_STATES = "('MODIFIED', 'EXCLUSIVE')"
_ONE_WRITER_INDEX = "agent_states_one_me_holder"
_SENTINEL_KEY = ("__ccs_store__", "__ccs_store_incarnation__")
_SENTINEL_INSERT = f"INSERT INTO {_IT_SCHEMA}.artifacts"
_UUID_LITERAL_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.IGNORECASE)

_DOLLAR_BODY_RE = re.compile(r"\$(\w*)\$.*?\$\1\$", re.DOTALL)
_LINE_COMMENT_RE = re.compile(r"--[^\n]*")
_TRANSACTION_CONTROL_RE = re.compile(
    r"\b(BEGIN|START\s+TRANSACTION|COMMIT|END|ROLLBACK|ABORT|SAVEPOINT|RELEASE|PREPARE\s+TRANSACTION|CONCURRENTLY)\b",
    re.IGNORECASE,
)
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


def _splice_before(script: str, marker: str, statement: str) -> str:
    """``statement`` inserted right before the first ``marker``."""
    at = script.index(marker)
    return f"{script[:at]}{statement}\n{script[at:]}"


def _top_level_statements(script: str) -> list[str]:
    """Each statement outside the function bodies, whitespace collapsed."""
    return [" ".join(part.split()) for part in _top_level_sql(script).split(";") if part.strip()]


def _header(script: str) -> str:
    """The comment lines the script opens with."""
    lines = script.splitlines()
    return "\n".join(line for line in lines[: next(i for i, line in enumerate(lines) if not line.startswith("--"))])


def _signatures(schema: str) -> tuple[str, str]:
    """Both functions' signatures, as the script's privilege statements name them."""
    return (
        f"{schema}.commit_cas(text, text, text, bigint, text, text)",
        f"{schema}.grant_transition(text, text, text, text, bigint)",
    )


def _unqualified_references(statements: list[str], schema: str) -> list[str]:
    """Each top-level mention of a table or function not qualified by ``schema``."""
    names = (*_FROZEN_COLUMNS, provisioning.ARBITRATION_FUNCTION, provisioning.GRANT_TRANSITION_FUNCTION)
    pattern = re.compile(rf"(?:(\w+)\.)?\b({'|'.join(names)})\b")
    return [m.group(0) for s in statements for m in pattern.finditer(s) if m.group(1) != schema]


# --- rendered text (default suite) ---------------------------------------------


def test_spike_ddl_is_byte_identical_to_src() -> None:
    assert pg_spike_sql.render_provisioning_sql is provisioning.render_provisioning_sql

    rendered = provisioning.render_provisioning_sql(pg_spike_sql.SPIKE_SCHEMA, provisioning._PROVISIONING_ROLE)
    assert pg_spike_sql.PROVISIONING_SQL == rendered, _GOLDEN_DUTY
    assert (rendered + "\n").encode("utf-8") == _GOLDEN.read_bytes(), _GOLDEN_DUTY

    for source in _SPIKE_SOURCES:
        assert "CREATE TABLE" not in source.read_text(encoding="utf-8"), f"{source.name} forks the schema"


def test_outcome_vocabulary_aliases_the_shipped_reasons() -> None:
    assert provisioning.OUTCOME_VERSION_MISMATCH == VERSION_MISMATCH_REASON
    assert provisioning.OUTCOME_OTHER_HOLDER == OTHER_HOLDER_REASON
    assert provisioning.OUTCOME_STALE_READ_GENERATION == STALE_READ_GENERATION_REASON

    rendered = provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_APP)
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
    rendered = provisioning.render_provisioning_sql(pg_spike_sql.SPIKE_SCHEMA, provisioning._PROVISIONING_ROLE)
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
    rendered = provisioning.render_provisioning_sql("ccs_check", _IT_APP)

    assert rendered.isascii()
    assert "spike" not in rendered.lower()
    assert "KTD" not in rendered
    assert _INTERNAL_LABEL_RE.search(rendered) is None


def test_render_refuses_unsafe_identifiers() -> None:
    for name in (*_UNSAFE_NAMES, None):
        with pytest.raises(ValueError, match="unsafe SQL identifier"):
            provisioning.render_provisioning_sql(name, _IT_APP)
        with pytest.raises(ValueError, match="unsafe SQL identifier"):
            provisioning.render_provisioning_sql(_IT_SCHEMA, name)

    # The schema is not refused these: current_user, session_user and
    # current_role are reserved words, so CREATE SCHEMA fails on them and the
    # whole script rolls back, and none is an ordinary schema name.
    for name in (*_SPECIAL_ROLE_NAMES, "Current_User", " CURRENT_USER", "CURRENT_USER "):
        with pytest.raises(ValueError, match="unsafe SQL identifier"):
            provisioning.render_provisioning_sql(_IT_SCHEMA, name)

    assert provisioning._PROVISIONING_ROLE == "CURRENT_USER"
    assert _top_level_statements(_provisioner_script())[-1] == f"GRANT USAGE ON SCHEMA {_IT_SCHEMA} TO CURRENT_USER"
    longest = provisioning.render_provisioning_sql("s" * 63, "r" * 63)
    assert _top_level_statements(longest)[-1] == f'GRANT USAGE ON SCHEMA {"s" * 63} TO "{"r" * 63}"'


def test_script_carries_no_transaction_control_and_grants_usage_last() -> None:
    script = provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_APP)
    statements = _top_level_statements(script)

    assert _TRANSACTION_CONTROL_RE.search(_top_level_sql(script)) is None

    for signature in _signatures(_IT_SCHEMA):
        revoke = statements.index(f"REVOKE ALL ON FUNCTION {signature} FROM PUBLIC")
        grant = statements.index(f'GRANT EXECUTE ON FUNCTION {signature} TO "{_IT_APP}"')
        assert revoke < grant, signature
    # USAGE alone: CREATE in the schema would let the role shadow a table
    # inside the functions' pinned search_path.
    assert [s for s in statements if " ON SCHEMA " in s] == [f'GRANT USAGE ON SCHEMA {_IT_SCHEMA} TO "{_IT_APP}"']
    assert statements[-1].startswith("GRANT USAGE ON SCHEMA ")

    assert "no parameters" in _header(script)
    assert _unqualified_references(statements, _IT_SCHEMA) == []
    assert sum(f"TABLE {_IT_SCHEMA}." in s for s in statements) == len(_FROZEN_COLUMNS)


def test_rendered_one_writer_index_matches_the_grant_leg_predicate() -> None:
    """The index, the grant leg and grant transition's trap all name the same
    holder states, and the state CHECK admits exactly the core state names."""
    script = provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_APP)
    index = re.search(
        rf"CREATE UNIQUE INDEX {_ONE_WRITER_INDEX} ON {_IT_SCHEMA}\.agent_states \(tenant_id, artifact_id\)"
        r"\s+WHERE state IN (\(.*?\));",
        script,
    )
    grant_leg = re.search(r"AND s\.state IN (\(.*?\))\s+FOR UPDATE;", _function_ddl(script, "commit_cas"))
    trap_gate = re.search(r"IF p_state IN (\(.*?\)) THEN", _function_ddl(script, "grant_transition"))
    assert index and grant_leg and trap_gate
    assert [index.group(1), grant_leg.group(1), trap_gate.group(1)] == [_FROZEN_HOLDER_STATES] * 3

    for name in ("commit_cas", "grant_transition"):
        assert f"IS DISTINCT FROM '{_ONE_WRITER_INDEX}'" in _function_ddl(script, name), name

    check = re.search(r"CHECK \(state IN \((.*?)\)\)", script)
    assert check is not None
    assert check.group(1).split(", ") == [f"'{state.name}'" for state in MESIState]


def test_rendered_sentinel_insert_sits_inside_the_script() -> None:
    """The sentinel rows are written after the REVOKEs and before any GRANT,
    by schema-qualified INSERTs, with an id the server mints once."""
    script = provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_APP)
    statements = _top_level_statements(script)
    inserts = [n for n, s in enumerate(statements) if s.startswith("INSERT INTO ")]
    revokes = [n for n, s in enumerate(statements) if s.startswith("REVOKE ")]
    grants = [n for n, s in enumerate(statements) if s.startswith("GRANT ")]

    assert len(inserts) == 2 and revokes and grants
    assert max(revokes) < min(inserts) and max(inserts) < min(grants)
    assert statements[inserts[0]].startswith(f"INSERT INTO {_IT_SCHEMA}.artifacts ")
    assert statements[inserts[1]].startswith(f"INSERT INTO {_IT_SCHEMA}.agent_states ")
    assert script.count("pg_catalog.gen_random_uuid()") == 1
    assert _UUID_LITERAL_RE.search(script) is None
    assert (provisioning.SENTINEL_TENANT_ID, provisioning.STORE_INCARNATION_ARTIFACT_ID) == _SENTINEL_KEY


def test_rendered_functions_lead_with_tenant_id() -> None:
    rendered = provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_APP)

    for name in (provisioning.ARBITRATION_FUNCTION, provisioning.GRANT_TRANSITION_FUNCTION):
        assert _leading_parameter(rendered, name) == "p_tenant_id text", name


def test_rendered_artifacts_columns_are_hash_only() -> None:
    assert _rendered_columns(provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_APP)) == _FROZEN_COLUMNS


def test_rendered_tables_declare_tenant_id_not_null() -> None:
    """Declared, not only implied by the primary key, so a later key change
    cannot quietly make the tenant optional."""
    for name, body in _CREATE_TABLE_RE.findall(provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_APP)):
        assert re.search(r"^\s*tenant_id\s+text NOT NULL,$", body, re.MULTILINE), name


# --- applied to a live Postgres ------------------------------------------------


@pytest.fixture
def pg_dsn():
    """An owner DSN with the test schemas and roles absent before and after
    the test. The roles are cluster-wide, so they are cleaned by exact name."""
    dsn = os.environ.get("CCS_TEST_PG_DSN")
    if not dsn:
        pytest.skip("set CCS_TEST_PG_DSN (owner DSN) to run the provisioning tests against Postgres")
    psycopg = pytest.importorskip("psycopg", reason="the live provisioning tests need the coherent-row extra")
    _drop_test_objects(psycopg, dsn)
    try:
        yield dsn
    finally:
        _drop_test_objects(psycopg, dsn)


def _drop_test_objects(psycopg, dsn: str) -> None:
    from psycopg import sql  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute("RESET ROLE")
        for schema in (_IT_SCHEMA, _IT_ROLE_SCHEMA):
            cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        cur.execute("SELECT rolname FROM pg_roles WHERE rolname = ANY(%s) ORDER BY 1", (list(_IT_ROLES),))
        present = [row[0] for row in cur.fetchall()]
        if _IT_OWNER in present:
            cur.execute(
                sql.SQL("REVOKE CREATE ON DATABASE {} FROM {}").format(
                    sql.Identifier(conn.info.dbname), sql.Identifier(_IT_OWNER)
                )
            )
        for role in present:
            cur.execute(f"DROP OWNED BY {role}")
        for role in present:
            cur.execute(f"DROP ROLE {role}")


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


def _provisioner_script(schema: str = _IT_SCHEMA) -> str:
    """The script for an owner-only setup: the provisioning user is the grantee."""
    return provisioning.render_provisioning_sql(schema, provisioning._PROVISIONING_ROLE)


@pytest.mark.real_substrate
def test_provisioning_is_one_transaction(pg_dsn) -> None:
    """A statement that fails partway leaves nothing behind when the script is
    sent as one execute on an autocommit connection: a grant to a role that
    does not exist, a failure after the first function, one just before the
    sentinel rows, or one just before the schema grant."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    failing = (
        (provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_MISSING), psycopg.errors.UndefinedObject),
        (_splice_after_first_function(_provisioner_script(), "SELECT 1/0;"), psycopg.errors.DivisionByZero),
        (_splice_before(_provisioner_script(), _SENTINEL_INSERT, "SELECT 1/0;"), psycopg.errors.DivisionByZero),
        (_splice_before(_provisioner_script(), "GRANT USAGE ON SCHEMA", "SELECT 1/0;"), psycopg.errors.DivisionByZero),
    )
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM pg_roles WHERE rolname = %s", (_IT_MISSING,))
        assert cur.fetchone() == (0,)
        for script, error in failing:
            with pytest.raises(error):
                cur.execute(script)
            assert _schema_objects(cur) == (0, 0)


def _provision(dsn: str) -> None:
    """Apply the rendered script as its contract says: one execute, then commit."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(dsn, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute(_provisioner_script())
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


def _grant(cur, tenant: str, artifact: str, holder: tuple[str | None, str | None, int | None]) -> str:
    agent, state, read_generation = holder
    cur.execute(
        f"SELECT {_IT_SCHEMA}.{provisioning.GRANT_TRANSITION_FUNCTION}(%s, %s, %s, %s, %s)",
        (tenant, artifact, agent, state, read_generation),
    )
    (outcome,) = cur.fetchone()
    return outcome


def _mutant_commit(cur, key: tuple[str, str], agent: str) -> tuple[str, int]:
    """A commit through the arbitration function with its grant leg removed."""
    cur.execute(
        f"SELECT outcome, current_version FROM {_IT_SCHEMA}.{pg_spike_sql.MUTANT_FN_NAME}"
        "(%s, %s, %s, 1, 'hash', 'token')",
        (*key, agent),
    )
    return cur.fetchone()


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
    assert _rendered_columns(provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_APP)) == _FROZEN_COLUMNS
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
        # The same agent name in two tenants is two agents: the other tenant's
        # holder holds nothing here, for a grant or a commit.
        assert _grant(cur, _TENANT_A, "a3", ("n", "EXCLUSIVE", 0)) == "win"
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


@pytest.mark.real_substrate
def test_function_hardening_search_path_pinned_and_no_public_execute(pg_dsn) -> None:
    """Both functions run as their owner with a pinned search_path, and only
    the named role can call them. The DSN is a superuser, which bypasses
    privilege checks, so each privilege is proved through PUBLIC's view or a
    non-superuser role, and the role arm provisions as a non-superuser owner."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _provision(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        _assert_functions_hardened(cur, _IT_SCHEMA)
        _assert_public_control_can_execute(cur, _IT_SCHEMA)

        if not _create_test_roles(cur):
            pytest.skip("CCS_TEST_PG_DSN cannot create and SET ROLE; the role arm needs a DSN that can")
        cur.execute(f"SET ROLE {_IT_OWNER}")
        cur.execute(provisioning.render_provisioning_sql(_IT_ROLE_SCHEMA, _IT_APP))
        cur.execute(f"INSERT INTO {_IT_ROLE_SCHEMA}.artifacts (tenant_id, artifact_id, version) VALUES ('t', 'a1', 1)")
        cur.execute(f"INSERT INTO {_IT_ROLE_SCHEMA}.anchor (tenant_id, artifact_id) VALUES ('t', 'a1')")
        cur.execute("RESET ROLE")

        _assert_functions_hardened(cur, _IT_ROLE_SCHEMA)
        _assert_role_grants(cur, _IT_ROLE_SCHEMA)
        _assert_role_boundaries(cur, _IT_ROLE_SCHEMA)


def _assert_functions_hardened(cur, schema: str) -> None:
    """Exactly the two functions, each a definer with a pinned search_path and
    no EXECUTE for PUBLIC."""
    cur.execute(
        "SELECT proname, prosecdef, proconfig, proacl::text[] FROM pg_proc "
        "WHERE pronamespace = %s::regnamespace ORDER BY 1",
        (schema,),
    )
    rows = cur.fetchall()
    assert [row[0] for row in rows] == ["commit_cas", "grant_transition"]
    for name, secdef, config, acl in rows:
        assert secdef is True, f"{name} must be SECURITY DEFINER"
        assert config == [f"search_path={schema}, pg_temp"], f"{name} search_path not pinned: {config}"
        # A NULL proacl is the default, which lets PUBLIC execute.
        assert acl is not None, f"{name} keeps the default ACL"
        assert not any(entry.startswith("=") for entry in acl), f"{name} still grants PUBLIC: {acl}"
    for signature in _signatures(schema):
        cur.execute("SELECT has_function_privilege('public', %s, 'EXECUTE')", (signature,))
        assert cur.fetchone() == (False,), signature


def _assert_public_control_can_execute(cur, schema: str) -> None:
    """The PUBLIC check reads true for a function left with the default ACL,
    so its false above is a real answer."""
    control = f"{schema}.ccs_prov_it_control()"
    cur.execute(f"CREATE FUNCTION {control} RETURNS integer LANGUAGE sql AS 'SELECT 1'")
    cur.execute("SELECT has_function_privilege('public', %s, 'EXECUTE')", (control,))
    assert cur.fetchone() == (True,)


def _create_test_roles(cur) -> bool:
    """The role arm's NOLOGIN roles, with CREATE on the database for the
    owner. False when the DSN may not create roles or switch to them."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra
    from psycopg import sql  # noqa: PLC0415 - the live half needs the extra

    try:
        for role in _IT_ROLES:
            cur.execute(f"CREATE ROLE {role} NOLOGIN")
        cur.execute(
            sql.SQL("GRANT CREATE ON DATABASE {} TO {}").format(
                sql.Identifier(cur.connection.info.dbname), sql.Identifier(_IT_OWNER)
            )
        )
        cur.execute(f"SET ROLE {_IT_OWNER}")
        cur.execute("RESET ROLE")
    except psycopg.errors.InsufficientPrivilege:
        return False
    return True


def _acl_grantees(cur, catalog_query: str, schema: str) -> list[str]:
    cur.execute(catalog_query, (schema,))
    return [row[0] for row in cur.fetchall()]


def _assert_role_grants(cur, schema: str) -> None:
    """The owner and the named role are the only grantees, the role holds no
    table privilege, and it may use the schema but not create in it."""
    expected = sorted((_IT_OWNER, _IT_APP))
    on_functions = (
        "SELECT DISTINCT a.grantee::regrole::text FROM pg_proc p, aclexplode(p.proacl) a "
        "WHERE p.pronamespace = %s::regnamespace ORDER BY 1"
    )
    on_schema = (
        "SELECT DISTINCT a.grantee::regrole::text FROM pg_namespace n, aclexplode(n.nspacl) a "
        "WHERE n.nspname = %s ORDER BY 1"
    )
    assert _acl_grantees(cur, on_functions, schema) == expected
    assert _acl_grantees(cur, on_schema, schema) == expected
    cur.execute(
        "SELECT relname, relacl FROM pg_class WHERE relnamespace = %s::regnamespace AND relkind = 'r' ORDER BY 1",
        (schema,),
    )
    assert cur.fetchall() == [(table, None) for table in sorted(_FROZEN_COLUMNS)]
    cur.execute(
        "SELECT has_schema_privilege(%s, %s, 'USAGE'), has_schema_privilege(%s, %s, 'CREATE')",
        (_IT_APP, schema, _IT_APP, schema),
    )
    assert cur.fetchone() == (True, False)


def _assert_role_boundaries(cur, schema: str) -> None:
    """The named role calls the functions but cannot read a table; a role the
    script did not name cannot call them even with USAGE on the schema."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    cur.execute(f"SET ROLE {_IT_APP}")
    cur.execute(f"SELECT {schema}.grant_transition('t', 'a1', 'w', 'SHARED', 0)")
    cur.execute(f"SELECT * FROM {schema}.commit_cas('t', 'a1', 'w', 1, 'h', 'k')")
    assert cur.fetchone() == ("win", 2)
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        cur.execute(f"SELECT * FROM {schema}.agent_states")
    cur.execute("RESET ROLE")
    cur.execute(f"SELECT agent, state FROM {schema}.agent_states WHERE tenant_id = 't'")
    assert cur.fetchall() == [("w", "MODIFIED")]

    cur.execute(f"GRANT USAGE ON SCHEMA {schema} TO {_IT_OTHER}")
    cur.execute(f"SET ROLE {_IT_OTHER}")
    for call in (
        f"SELECT {schema}.grant_transition('t', 'a1', 'x', 'SHARED', 0)",
        f"SELECT * FROM {schema}.commit_cas('t', 'a1', 'x', 1, 'h', 'k')",
    ):
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            cur.execute(call)
    cur.execute("RESET ROLE")


@pytest.mark.real_substrate
def test_schema_forbids_two_me_holders(pg_dsn) -> None:
    """At most one MODIFIED or EXCLUSIVE holder per tenant and artifact. A
    direct write of a second one fails on the index, both functions turn the
    violation into other_holder without moving anything, other faults stay
    loud, and the holder's own upgrades are not refused."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _provision(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(pg_spike_sql.build_mutant_arbitration_ddl(_IT_SCHEMA))
        _assert_direct_second_holder_refused(cur)
        _assert_grant_transition_refuses_second_holder(cur)
        _assert_mutant_commit_refused_by_the_index(cur)
        _assert_faults_stay_loud(cur)
        _assert_holder_keeps_its_own_upgrades(cur)
    _assert_index_is_what_refuses(pg_dsn)


def _assert_direct_second_holder_refused(cur) -> None:
    """A second holder written straight into the table, as a new row or by
    upgrading a SHARED row, fails on the one-writer index."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    pairs = itertools.product(("EXCLUSIVE", "MODIFIED"), repeat=2)
    for number, (holder, intruder) in enumerate(pairs):
        artifact = f"direct{number}"
        _seed_artifact(cur, _TENANT_A, artifact)
        _seed_state(cur, _TENANT_A, artifact, ("h", holder, 0))
        _seed_state(cur, _TENANT_A, artifact, ("s", "SHARED", 0))
        writes = (
            (f"INSERT INTO {_IT_SCHEMA}.agent_states (tenant_id, artifact_id, agent, state) VALUES (%s, %s, 'i', %s)",
             (_TENANT_A, artifact, intruder)),
            (f"UPDATE {_IT_SCHEMA}.agent_states SET state = %s WHERE tenant_id = %s AND artifact_id = %s AND agent = 's'",
             (intruder, _TENANT_A, artifact)),
        )
        for statement, params in writes:
            with pytest.raises(psycopg.errors.UniqueViolation) as raised:
                cur.execute(statement, params)
            assert raised.value.diag.constraint_name == _ONE_WRITER_INDEX, (holder, intruder, statement)


def _decided_rows(cur, tenant: str) -> tuple:
    """A tenant's artifacts and agent_states rows: what a deny must not move."""
    return _tenant_snapshot(cur, tenant)[:2]


def _assert_grant_transition_refuses_second_holder(cur) -> None:
    """A newcomer, and an existing SHARED agent, asking for MODIFIED or
    EXCLUSIVE while another agent holds the artifact get other_holder."""
    _seed_artifact(cur, _TENANT_B, "granted")
    assert _grant(cur, _TENANT_B, "granted", ("h", "EXCLUSIVE", 0)) == "win"
    assert _grant(cur, _TENANT_B, "granted", ("s", "SHARED", 0)) == "win"
    before = _decided_rows(cur, _TENANT_B)
    for agent, state in itertools.product(("newcomer", "s"), ("EXCLUSIVE", "MODIFIED")):
        assert _grant(cur, _TENANT_B, "granted", (agent, state, 0)) == "other_holder", (agent, state)
    assert _decided_rows(cur, _TENANT_B) == before


def _assert_mutant_commit_refused_by_the_index(cur) -> None:
    """With no grant leg, the index still denies a commit across a holder, and
    the denied commit moves neither the version nor the content hash."""
    _seed_artifact(cur, _TENANT_A, "mutant")
    assert _grant(cur, _TENANT_A, "mutant", ("h", "EXCLUSIVE", 0)) == "win"
    assert _mutant_commit(cur, (_TENANT_A, "mutant"), "w") == ("other_holder", 1)
    cur.execute(
        f"SELECT version, content_hash FROM {_IT_SCHEMA}.artifacts WHERE tenant_id = %s AND artifact_id = 'mutant'",
        (_TENANT_A,),
    )
    assert cur.fetchone() == (1, None)
    cur.execute(
        f"SELECT agent FROM {_IT_SCHEMA}.agent_states WHERE tenant_id = %s AND artifact_id = 'mutant'",
        (_TENANT_A,),
    )
    assert cur.fetchall() == [("h",)]


def _assert_faults_stay_loud(cur) -> None:
    """A missing state, a missing agent inside the guarded block, a short state
    code and a missing expected version all raise rather than becoming a typed
    outcome, and the failed call leaves the tenant's rows as they were. None of
    these reaches the trap's constraint-name check: through these functions only
    the one-writer index raises a unique violation inside the guarded block."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _seed_artifact(cur, _TENANT_A, "faults")
    assert _grant(cur, _TENANT_A, "faults", ("h", "EXCLUSIVE", 0)) == "win"
    with pytest.raises(psycopg.errors.NotNullViolation):
        _grant(cur, _TENANT_A, "faults", ("n", None, 0))
    with pytest.raises(psycopg.errors.NotNullViolation):
        _grant(cur, _TENANT_A, "faults", (None, "EXCLUSIVE", 0))
    with pytest.raises(psycopg.errors.CheckViolation):
        _grant(cur, _TENANT_A, "faults", ("n", "M", 0))

    _seed_artifact(cur, _TENANT_A, "unversioned")
    before = _tenant_snapshot(cur, _TENANT_A)
    with pytest.raises(psycopg.errors.RaiseException, match="no expected version"):
        cur.execute(
            f"SELECT * FROM {_IT_SCHEMA}.{provisioning.ARBITRATION_FUNCTION}(%s, 'unversioned', 'w', NULL, 'h', 'k')",
            (_TENANT_A,),
        )
    assert _tenant_snapshot(cur, _TENANT_A) == before


def _assert_holder_keeps_its_own_upgrades(cur) -> None:
    _seed_artifact(cur, _TENANT_A, "own")
    assert _grant(cur, _TENANT_A, "own", ("h", "EXCLUSIVE", 0)) == "win"
    assert _grant(cur, _TENANT_A, "own", ("h", "MODIFIED", 0)) == "win"
    assert _commit(cur, _TENANT_A, "own", "h") == ("win", 2)


def _assert_index_is_what_refuses(dsn: str) -> None:
    """With the index dropped inside one transaction, a second holder writes
    straight in, the real commit still denies from its grant leg alone, and the
    grant-leg-free commit wins. The rollback restores the index."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(dsn, autocommit=False) as conn:
        try:
            with conn.cursor() as cur:
                _seed_artifact(cur, _TENANT_B, "control")
                _seed_state(cur, _TENANT_B, "control", ("h", "EXCLUSIVE", 0))
                cur.execute(f"DROP INDEX {_IT_SCHEMA}.{_ONE_WRITER_INDEX}")
                _seed_state(cur, _TENANT_B, "control", ("i", "EXCLUSIVE", 0))
                assert _commit(cur, _TENANT_B, "control", "w") == ("other_holder", 1)
                assert _mutant_commit(cur, (_TENANT_B, "control"), "w") == ("win", 2)
        finally:
            conn.rollback()
        with conn.cursor() as cur:
            cur.execute("SELECT indexname FROM pg_indexes WHERE schemaname = %s", (_IT_SCHEMA,))
            assert (_ONE_WRITER_INDEX,) in cur.fetchall()


@pytest.mark.real_substrate
def test_sentinel_rows_present_after_provision(pg_dsn) -> None:
    """Provisioning leaves exactly the two sentinel rows, sharing one id the
    server minted. Neither function can touch them, and provisioning again
    mints a different id."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _provision(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        first = _assert_only_the_sentinel_rows(cur)
        _assert_sentinel_out_of_the_functions_reach(cur)
        cur.execute(f"DROP SCHEMA {_IT_SCHEMA} CASCADE")
    _provision(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        second = _assert_only_the_sentinel_rows(cur)
    assert first != second


def _assert_only_the_sentinel_rows(cur) -> str:
    """The freshly provisioned tables hold the sentinel rows and nothing else.
    Returns the minted id."""
    cur.execute(
        f"SELECT tenant_id, artifact_id, version, owner_generation, content_hash, commit_token "
        f"FROM {_IT_SCHEMA}.artifacts"
    )
    [(tenant, artifact, version, owner_generation, content_hash, token)] = cur.fetchall()
    assert (tenant, artifact, version, owner_generation, content_hash) == (*_SENTINEL_KEY, 0, 0, None)
    assert str(uuid.UUID(token)) == token
    cur.execute(f"SELECT tenant_id, artifact_id, agent, state, read_generation FROM {_IT_SCHEMA}.agent_states")
    assert cur.fetchall() == [(*_SENTINEL_KEY, token, "INVALID", None)]
    cur.execute(f"SELECT count(*) FROM {_IT_SCHEMA}.anchor")
    assert cur.fetchone() == (0,)
    return token


def _assert_sentinel_out_of_the_functions_reach(cur) -> None:
    """No anchor row can exist in the reserved tenant, so both functions raise
    at the sentinel key and cannot change its rows."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    tenant, artifact = _SENTINEL_KEY
    with pytest.raises(psycopg.errors.CheckViolation):
        cur.execute(f"INSERT INTO {_IT_SCHEMA}.anchor (tenant_id, artifact_id) VALUES (%s, %s)", _SENTINEL_KEY)
    before = _tenant_snapshot(cur, tenant)
    with pytest.raises(psycopg.errors.RaiseException, match="no anchor row"):
        _commit(cur, tenant, artifact, "intruder")
    with pytest.raises(psycopg.errors.RaiseException, match="no anchor row"):
        _grant(cur, tenant, artifact, ("intruder", "EXCLUSIVE", 0))
    assert _tenant_snapshot(cur, tenant) == before
