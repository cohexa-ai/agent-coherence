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

import hashlib
import itertools
import json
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
from ccs.core.states import MESIState, TransientState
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
# The effect family is created idempotently, so the version upgrade can run
# the same text: a table only when missing, a function created or replaced.
_CREATE_TABLE_RE = re.compile(r"CREATE TABLE (?:IF NOT EXISTS )?\w+\.(\w+) \((.*?)\n\);", re.DOTALL)
_CREATE_FUNCTION = "CREATE (?:OR REPLACE )?FUNCTION"
_TABLE_CONSTRAINT_WORDS = ("PRIMARY", "CONSTRAINT", "CHECK", "UNIQUE", "FOREIGN")

# The binding stores a content hash and a version, never the content itself.
_FROZEN_COLUMNS = {
    "artifacts": {
        "tenant_id", "artifact_id", "name", "version", "owner_generation", "content_hash", "commit_token",
        "size_tokens", "last_writer_id", "updated_at",
    },
    "agent_states": {
        "tenant_id", "artifact_id", "agent", "state", "read_generation", "transient_state", "transient_tick",
        "granted_at_tick", "last_reclaim_trigger", "last_reclaim_tick", "last_observed_version",
    },
    "anchor": {"tenant_id", "artifact_id", "forced_writes"},
    "session_pins": {"tenant_id", "session_key", "artifact_id", "version", "reap_handle"},
    "session_meta": {"tenant_id", "session_key", "owner", "created_at_tick", "reap_handle"},
    "commit_tokens": {"tenant_id", "artifact_id", "commit_token", "won_version"},
    "workspace_checkpoints": {
        "tenant_id", "checkpoint_id", "name", "owner", "created_at", "created_at_tick", "window_min", "window_max",
        "restore_status", "restore_updated_at", "pin_refcount", "receiver", "registered_by",
    },
    "workspace_checkpoint_members": {
        "tenant_id", "checkpoint_id", "member_path", "artifact_id", "native_token", "fingerprint", "captured_at",
        "absent", "dirty_during_window", "arbitration_tier", "restore_tier", "pin_state", "restore_outcome",
        "deleted_at_restore",
    },
    "transfer_records": {
        "tenant_id", "artifact_id", "giver", "holder", "successor", "version_at_transfer", "hold_shape", "cause",
        "superseded_successor", "status", "counterparty", "created_at", "updated_at",
    },
    "removed_names": {"tenant_id", "name", "last_owner_generation"},
    "retired_artifact_ids": {"tenant_id", "artifact_id"},
    "caller_principals": {"tenant_id", "identity", "principal", "mint_nonce"},
    "heartbeats": {"tenant_id", "agent", "last_tick"},
    "pending_notices": {"tenant_id", "agent", "artifact_id", "preempter", "preempted_at"},
    "foreign_write_counters": {
        "tenant_id", "artifact_id", "foreign_count", "mediated_count", "lag_suppressed_count", "last_counted_hash",
        "last_counted_outcome",
    },
    "foreign_write_observations": {
        "tenant_id", "run_id", "first_tick_unix", "last_tick_unix", "tick_count", "covered_count",
    },
    "foreign_write_uncoverable": {"tenant_id", "run_id", "reason", "observed_at_unix"},
    "conflict_counters": {"tenant_id", "artifact_id", "agent", "reason", "count"},
    "effect_records": {
        "tenant_id", "key", "key_sha256", "payload_digest", "state", "owner", "basis", "basis_digest", "begun_at",
        "settled_at", "settled_by", "evidence_digest",
    },
}
# What the role may read: every table but the anchor, the removed names, the
# retired ids, the caller principals and the effect records, written out here
# rather than taken from src.
_READABLE = (
    "agent_states", "artifacts", "commit_tokens", "conflict_counters", "foreign_write_counters",
    "foreign_write_observations", "foreign_write_uncoverable", "heartbeats", "pending_notices", "transfer_records",
    "workspace_checkpoint_members", "workspace_checkpoints",
)
_PRIVATE_CODES = {"CC001", "CC002", "CC003", "CC004", "CC005", "CC006", "CC007", "CC008"}
_TENANT_A = "tenant_a"
_TENANT_B = "tenant_b"
# A session key as the binding sends it: a SHA-256 digest, never a token.
_KEY = hashlib.sha256(b"s1").hexdigest()
_HANDLE = hashlib.sha256(bytes.fromhex(_KEY)).hexdigest()
# A row for each checkpoint and transfer table, in the reserved tenant: each
# table's own CHECK must refuse it. Every statement takes the tenant and the
# sentinel's artifact id, whether it uses the second or not.
_SENTINEL_REFUSED_ROWS = {
    "workspace_checkpoints": (
        "(tenant_id, checkpoint_id, name, owner, created_at, created_at_tick, window_min, window_max) "
        "SELECT %s, 'c', 'n', %s, 1, 1, 1, 1"
    ),
    "workspace_checkpoint_members": (
        "(tenant_id, checkpoint_id, member_path, captured_at, arbitration_tier, restore_tier) "
        "SELECT %s, 'c', %s, 1, 'a', 'r'"
    ),
    "transfer_records": (
        "(tenant_id, artifact_id, giver, holder, successor, version_at_transfer, hold_shape, cause, status, "
        "created_at, updated_at) SELECT %s, %s, 'g', 'h', 's', 0, 'SHARED', 'handoff', 'pending', 1, 1"
    ),
    "removed_names": "(tenant_id, name, last_owner_generation) SELECT %s, %s, 0",
    "retired_artifact_ids": "(tenant_id, artifact_id) SELECT %s, %s",
    "caller_principals": "(tenant_id, identity, principal, mint_nonce) SELECT %s, %s, 'p', 'n'",
    "heartbeats": "(tenant_id, agent, last_tick) SELECT %s, %s, 0",
    "pending_notices": "(tenant_id, agent, artifact_id, preempter, preempted_at) SELECT %s, 'v', %s, 'p', 1",
    "foreign_write_counters": "(tenant_id, artifact_id, last_counted_hash) SELECT %s, %s, 'h'",
    "foreign_write_observations": "(tenant_id, run_id, first_tick_unix, last_tick_unix) SELECT %s, %s, 1, 1",
    "foreign_write_uncoverable": "(tenant_id, run_id, reason, observed_at_unix) SELECT %s, %s, 'r', 1",
    "conflict_counters": "(tenant_id, artifact_id, agent, reason) SELECT %s, %s, 'a', 'other_holder'",
}
_CHECKPOINT_HEADER = (
    '{"checkpoint_id": "c1", "name": "n", "owner": "w", "created_at": 1.5, "created_at_tick": 1, '
    '"window_min": 1.0, "window_max": 1.0, "restore_status": "none", "pin_refcount": 0}'
)


def _top_level_sql(script: str) -> str:
    """The script with function bodies and line comments removed: what a
    client sends as statements of its own."""
    return _LINE_COMMENT_RE.sub("", _DOLLAR_BODY_RE.sub("", script))


def _function_ddl(script: str, name: str) -> str:
    """One ``CREATE FUNCTION`` statement, from its keyword to its closing tag."""
    match = re.search(rf"{_CREATE_FUNCTION} \w+\.{name}\(.*?\$(\w*)\$.*?\$\1\$;", script, re.DOTALL)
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


def _signatures(schema: str) -> tuple[str, ...]:
    """Every function's signature, as the script's privilege statements name them."""
    return (
        f"{schema}.decide_commit_cas(text, text, text, bigint, text, text, bigint)",
        f"{schema}.commit_cas(text, text, text, bigint, text, text, bigint)",
        f"{schema}.commit_cas_if_basis(text, text, text, bigint, text, text, bigint, text[], bigint[])",
        f"{schema}.commit_all(text, text, text[], bigint[], text[], bigint[], text[])",
        f"{schema}.set_agent_state(text, text, text, text, text, bigint, boolean, boolean, boolean, boolean, boolean)",
        f"{schema}.set_artifact_and_content(text, text, text, text, bigint, text, bigint, text, text)",
        f"{schema}.capture_version_vector(text, text, text[], text, bigint)",
        f"{schema}.session_cut(text, text)",
        f"{schema}.session_owner(text, text)",
        f"{schema}.session_handles(text)",
        f"{schema}.session_total(text)",
        f"{schema}.release_session(text, text)",
        f"{schema}.create_checkpoint(text, jsonb, jsonb)",
        f"{schema}.set_checkpoint_restore_status(text, text, text, double precision)",
        f"{schema}.set_checkpoint_member_restore(text, text, text, text, double precision)",
        f"{schema}.set_checkpoint_member_pin(text, text, text, text, text)",
        f"{schema}.adjust_checkpoint_pin_refcount(text, text, bigint)",
        f"{schema}.claim_checkpoint_registration(text, text, text)",
        f"{schema}.transfer_paths(text, text[], text[], text)",
        f"{schema}.transfer_grants(text, text[], text[], text, jsonb, jsonb, text[], bigint, boolean)",
        f"{schema}.set_transfer_status(text, text, text, text, double precision)",
        f"{schema}.evict_transfer_records(text, double precision)",
        f"{schema}.set_agent_transient(text, text, text, text, bigint)",
        f"{schema}.clear_agent_transient(text, text, text)",
        f"{schema}.register_artifact(text, text, text, bigint, text, bigint)",
        f"{schema}.remove_artifact(text, text)",
        f"{schema}.resolve_or_register(text, text, text, text)",
        f"{schema}.bind_caller_principal(text, text, text, text)",
        f"{schema}.get_caller_principal(text, text)",
        f"{schema}.record_heartbeat(text, text, bigint)",
        f"{schema}.record_last_reclamation(text, text, text, text, bigint)",
        f"{schema}.forget_agent(text, text)",
        f"{schema}.record_preemption_notice(text, text, text, text, double precision)",
        f"{schema}.pop_preemption_notice(text, text, text)",
        f"{schema}.pop_pending_notices(text, text, bigint)",
        f"{schema}.evict_stale_notices(text, double precision)",
        f"{schema}.record_detection_tick(text, text, double precision, bigint)",
        f"{schema}.record_detection_uncoverable(text, text, text, double precision)",
        f"{schema}.record_foreign_write(text, text, text, text)",
        f"{schema}.clear_detection_edges(text, text[])",
        f"{schema}.effect_read(text, text)",
        f"{schema}.effect_basis_view(text, text[], text[])",
        f"{schema}.effect_begin_apply(text, text, text, text, text, text, text, double precision, text[], text[], jsonb)",
        f"{schema}.effect_settle_apply(text, text, text, double precision, text, text)",
        f"{schema}.schema_version()",
    )


def _owner_only(schema: str) -> frozenset[str]:
    """The functions only the schema's owner may call: the commit decision,
    which ``commit_cas`` calls and counts the refusals of."""
    return frozenset({f"{schema}.decide_commit_cas(text, text, text, bigint, text, text, bigint)"})


_EFFECT_FUNCTIONS = ("effect_read", "effect_basis_view", "effect_begin_apply", "effect_settle_apply")


def _unqualified_references(statements: list[str], schema: str) -> list[str]:
    """Each top-level mention of a table or function not qualified by ``schema``."""
    names = (
        *_FROZEN_COLUMNS,
        provisioning.ARBITRATION_FUNCTION,
        provisioning.GRANT_TRANSITION_FUNCTION,
        "decide_commit_cas",
        "commit_cas_if_basis",
        "commit_all",
        "set_artifact_and_content",
        "capture_version_vector",
        "session_cut",
        "session_owner",
        "session_handles",
        "session_total",
        "release_session",
        "create_checkpoint",
        "set_checkpoint_restore_status",
        "set_checkpoint_member_restore",
        "set_checkpoint_member_pin",
        "adjust_checkpoint_pin_refcount",
        "claim_checkpoint_registration",
        "transfer_paths",
        "transfer_grants",
        "set_transfer_status",
        "evict_transfer_records",
        "set_agent_transient",
        "clear_agent_transient",
        "register_artifact",
        "remove_artifact",
        "resolve_or_register",
        "bind_caller_principal",
        "get_caller_principal",
        "record_heartbeat",
        "record_last_reclamation",
        "forget_agent",
        "record_preemption_notice",
        "pop_preemption_notice",
        "pop_pending_notices",
        "evict_stale_notices",
        "record_detection_tick",
        "record_detection_uncoverable",
        "record_foreign_write",
        "clear_detection_edges",
        *_EFFECT_FUNCTIONS,
        provisioning.SCHEMA_VERSION_FUNCTION,
    )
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
    real = _function_ddl(rendered, provisioning.DECIDE_FUNCTION)
    mutant = _function_ddl(pg_spike_sql.build_mutant_arbitration_ddl(), pg_spike_sql.MUTANT_FN_NAME)

    assert provisioning.DECIDE_FUNCTION == "decide_commit_cas"
    assert _FROZEN_GRANT_LEG in real
    expected = real.replace(_FROZEN_GRANT_LEG, _MUTANT_LEG).replace(
        f".{provisioning.DECIDE_FUNCTION}(", f".{pg_spike_sql.MUTANT_FN_NAME}(", 1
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
        grant = f'GRANT EXECUTE ON FUNCTION {signature} TO "{_IT_APP}"'
        if signature in _owner_only(_IT_SCHEMA):
            assert grant not in statements, signature
        else:
            assert revoke < statements.index(grant), signature
    assert len([s for s in statements if " ON FUNCTION " in s]) == 2 * len(_signatures(_IT_SCHEMA)) - len(
        _owner_only(_IT_SCHEMA)
    )
    # USAGE alone: CREATE in the schema would let the role shadow a table
    # inside the functions' pinned search_path.
    assert [s for s in statements if " ON SCHEMA " in s] == [f'GRANT USAGE ON SCHEMA {_IT_SCHEMA} TO "{_IT_APP}"']
    assert statements[-1].startswith("GRANT USAGE ON SCHEMA ")
    # Read only, and only the tables a binding reads: no write privilege, and
    # nothing on the anchor.
    table_grants = [s for s in statements if s.startswith("GRANT ") and " ON FUNCTION " not in s and " ON SCHEMA " not in s]
    readable = ", ".join(
        f"{_IT_SCHEMA}.{table}"
        for table in (
            "artifacts", "agent_states", "commit_tokens", "workspace_checkpoints", "workspace_checkpoint_members",
            "transfer_records", "heartbeats", "pending_notices", "foreign_write_counters",
            "foreign_write_observations", "foreign_write_uncoverable", "conflict_counters",
        )
    )
    assert table_grants == [f'GRANT SELECT ON {readable} TO "{_IT_APP}"']

    assert "no parameters" in _header(script)
    assert _unqualified_references(statements, _IT_SCHEMA) == []
    created = re.compile(rf"TABLE (?:IF NOT EXISTS )?{_IT_SCHEMA}\.")
    assert sum(created.search(s) is not None for s in statements) == len(_FROZEN_COLUMNS)


def test_rendered_one_writer_index_matches_the_grant_leg_predicate() -> None:
    """The index, the grant leg and grant transition's trap all name the same
    holder states, and the state CHECK admits exactly the core state names."""
    script = provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_APP)
    index = re.search(
        rf"CREATE UNIQUE INDEX {_ONE_WRITER_INDEX} ON {_IT_SCHEMA}\.agent_states \(tenant_id, artifact_id\)"
        r"\s+WHERE state IN (\(.*?\));",
        script,
    )
    grant_leg = re.search(r"AND s\.state IN (\(.*?\))\s+FOR UPDATE;", _function_ddl(script, "decide_commit_cas"))
    trap_gate = re.search(r"v_new_me := p_state IN (\(.*?\));", _function_ddl(script, "set_agent_state"))
    assert index and grant_leg and trap_gate
    assert [index.group(1), grant_leg.group(1), trap_gate.group(1)] == [_FROZEN_HOLDER_STATES] * 3

    assert f"IS DISTINCT FROM '{_ONE_WRITER_INDEX}'" in _function_ddl(script, "set_agent_state")
    # A commit never writes a MODIFIED or EXCLUSIVE row, so neither its
    # decision nor the call that counts its refusals has a trap or a
    # subtransaction.
    assert "EXCEPTION WHEN" not in _function_ddl(script, "decide_commit_cas")
    assert "EXCEPTION WHEN" not in _function_ddl(script, "commit_cas")

    check = re.search(r"CHECK \(state IN \((.*?)\)\)", script)
    assert check is not None
    assert check.group(1).split(", ") == [f"'{state.name}'" for state in MESIState]
    transient = re.search(r"CHECK \(transient_state IN \((.*?)\)\)", script)
    assert transient is not None
    assert transient.group(1).split(", ") == [f"'{state.name}'" for state in TransientState]


def test_rendered_refusals_carry_private_codes_and_the_version() -> None:
    """Every RAISE in the rendered functions names a private SQLSTATE that
    Postgres never raises itself, and schema_version() returns the module's
    constant."""
    script = provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_APP)
    raises = re.findall(r"RAISE EXCEPTION '[^']*'[^;]*;", script)
    assert raises, "no RAISE in the rendered functions"
    codes = set()
    for statement in raises:
        found = re.search(r"USING ERRCODE = '(\w+)'", statement)
        assert found is not None, statement
        codes.add(found.group(1))
    assert codes == _PRIVATE_CODES == {
        provisioning.MISSING_ARTIFACT_SQLSTATE,
        provisioning.NULL_COMPARAND_SQLSTATE,
        provisioning.DUPLICATE_MEMBER_SQLSTATE,
        provisioning.DUPLICATE_CHECKPOINT_SQLSTATE,
        provisioning.OUTSIDE_REQUEST_SQLSTATE,
        provisioning.REGISTRATION_REFUSED_SQLSTATE,
        provisioning.FORGET_REFUSED_SQLSTATE,
        provisioning.EFFECT_INPUT_SQLSTATE,
    }
    assert all(code.startswith("CC") for code in codes)
    body = re.search(r"CREATE FUNCTION \w+\.schema_version\(\).*?\$ccs\$ SELECT (\d+) \$ccs\$;", script, re.DOTALL)
    assert body is not None and int(body.group(1)) == provisioning.SCHEMA_VERSION == 2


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

    for name in (
        provisioning.ARBITRATION_FUNCTION,
        provisioning.GRANT_TRANSITION_FUNCTION,
        "decide_commit_cas",
        "commit_cas_if_basis",
        "commit_all",
        "set_artifact_and_content",
        "capture_version_vector",
        "session_cut",
        "session_owner",
        "session_handles",
        "session_total",
        "release_session",
        "create_checkpoint",
        "set_checkpoint_restore_status",
        "set_checkpoint_member_restore",
        "set_checkpoint_member_pin",
        "adjust_checkpoint_pin_refcount",
        "claim_checkpoint_registration",
        "transfer_paths",
        "transfer_grants",
        "set_transfer_status",
        "evict_transfer_records",
        "set_agent_transient",
        "clear_agent_transient",
        "register_artifact",
        "remove_artifact",
        "resolve_or_register",
        "bind_caller_principal",
        "get_caller_principal",
        "record_heartbeat",
        "record_last_reclamation",
        "forget_agent",
        "record_preemption_notice",
        "pop_preemption_notice",
        "pop_pending_notices",
        "evict_stale_notices",
        "record_detection_tick",
        "record_detection_uncoverable",
        "record_foreign_write",
        "clear_detection_edges",
        *_EFFECT_FUNCTIONS,
    ):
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
    """One artifact at version 1, named for its id, and its anchor row, written
    directly in one tenant."""
    cur.execute(
        f"INSERT INTO {_IT_SCHEMA}.artifacts (tenant_id, artifact_id, name, version, owner_generation) "
        "VALUES (%s, %s, %s, 1, %s)",
        (tenant, artifact, artifact, owner_generation),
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
    tables = (
        ("artifacts", "artifact_id"),
        ("agent_states", "artifact_id, agent"),
        ("anchor", "artifact_id"),
        ("session_pins", "session_key, artifact_id"),
        ("session_meta", "session_key"),
        ("commit_tokens", "artifact_id, commit_token"),
        ("removed_names", "name"),
        ("retired_artifact_ids", "artifact_id"),
        ("caller_principals", "identity"),
        ("heartbeats", "agent"),
        ("pending_notices", "agent, artifact_id"),
        ("foreign_write_counters", "artifact_id"),
        ("foreign_write_observations", "run_id"),
        ("foreign_write_uncoverable", "run_id"),
        ("conflict_counters", "artifact_id, agent, reason"),
    )
    for table, order in tables:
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


def _grant(cur, tenant: str, artifact: str, holder: tuple[str | None, str | None]) -> str:
    agent, state = holder
    cur.execute(
        f"SELECT outcome FROM {_IT_SCHEMA}.{provisioning.GRANT_TRANSITION_FUNCTION}(%s, %s, %s, %s)",
        (tenant, artifact, agent, state),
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


def _cascading_foreign_keys(cur) -> list[tuple[str, str, tuple[str, ...]]]:
    """Each foreign key in the test schema that deletes with its parent: its
    table, its name, and its columns in key order."""
    cur.execute(
        "SELECT t.relname::text, c.conname::text, array("
        "  SELECT a.attname::text FROM unnest(c.conkey) WITH ORDINALITY k(num, ord)"
        "  JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.num ORDER BY k.ord) "
        "FROM pg_constraint c JOIN pg_class t ON t.oid = c.conrelid JOIN pg_namespace n ON n.oid = t.relnamespace "
        "WHERE n.nspname = %s AND c.contype = 'f' AND c.confdeltype = 'c' ORDER BY 1, 2",
        (_IT_SCHEMA,),
    )
    return [(table, name, tuple(columns)) for table, name, columns in cur.fetchall()]


def _index_key_columns(cur) -> dict[str, list[tuple[str | None, ...]]]:
    """Each index in the test schema that covers its whole table, by table,
    as its key columns in index order. A partial index is left out, since it
    serves only the rows its predicate names, and so are included columns,
    which no search can use; an expression column reads as None."""
    cur.execute(
        "SELECT t.relname::text, array("
        "  SELECT a.attname::text FROM unnest(i.indkey::int2[]) WITH ORDINALITY k(num, ord)"
        "  LEFT JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.num"
        "  WHERE k.ord <= i.indnkeyatts ORDER BY k.ord) "
        "FROM pg_index i JOIN pg_class t ON t.oid = i.indrelid JOIN pg_namespace n ON n.oid = t.relnamespace "
        "WHERE n.nspname = %s AND i.indpred IS NULL",
        (_IT_SCHEMA,),
    )
    by_table: dict[str, list[tuple[str | None, ...]]] = {}
    for table, columns in cur.fetchall():
        by_table.setdefault(table, []).append(tuple(columns))
    return by_table


@pytest.mark.real_substrate
def test_every_cascading_foreign_key_has_an_index_leading_with_its_columns(pg_dsn) -> None:
    """A parent's delete finds the children its foreign key cascades to
    through an index whose leading columns are the key's, in order, not by
    scanning the child table while it holds the parent's row. Postgres 17
    cannot skip a leading column, so an index that starts with any other
    column does not serve the cascade."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _provision(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        cascades = _cascading_foreign_keys(cur)
        indexes = _index_key_columns(cur)

    # The catalog read must see the store's cascades, or an empty list would pass.
    assert {"pending_notices", "transfer_records", "workspace_checkpoint_members"} <= {row[0] for row in cascades}
    unserved = [
        (table, name, columns)
        for table, name, columns in cascades
        if not any(index[: len(columns)] == columns for index in indexes.get(table, []))
    ]
    assert unserved == []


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
        cur.execute(f"SELECT * FROM {_IT_SCHEMA}.bind_caller_principal(%s, 'n', 'p-b', 'n-b')", (_TENANT_B,))
        cur.execute(f"SELECT {_IT_SCHEMA}.record_heartbeat(%s, 'n', 5)", (_TENANT_B,))
        cur.execute(f"SELECT {_IT_SCHEMA}.record_preemption_notice(%s, 'n', 'a1', 'h', 1)", (_TENANT_B,))
        cur.execute(f"SELECT {_IT_SCHEMA}.record_foreign_write(%s, 'a1', 'foreign', 'h')", (_TENANT_B,))
        cur.execute(f"SELECT {_IT_SCHEMA}.record_detection_tick(%s, 'run', 1, 2)", (_TENANT_B,))
        cur.execute(f"SELECT {_IT_SCHEMA}.record_detection_uncoverable(%s, 'run', 'r', 1)", (_TENANT_B,))
        assert _commit(cur, _TENANT_B, "a1", "w") == ("other_holder", 1)
        before = _tenant_snapshot(cur, _TENANT_B)

        # Another tenant's writer on the same artifact id is not a holder here,
        # and a refusal here is counted here only.
        assert _commit(cur, _TENANT_A, "a1", "w") == ("win", 2)
        assert _commit(cur, _TENANT_A, "a1", "w") == ("version_mismatch", 2)
        # Another tenant's superseded read is not this agent's read here.
        assert _commit(cur, _TENANT_A, "a2", "w") == ("win", 2)
        # The same agent name in two tenants is two agents: the other tenant's
        # holder holds nothing here, for a grant or a commit.
        assert _grant(cur, _TENANT_A, "a3", ("n", "EXCLUSIVE")) == "win"
        assert _commit(cur, _TENANT_A, "a3", "n") == ("win", 2)
        # So is the same identity's principal: binding it here binds this
        # tenant's own pair.
        cur.execute(f"SELECT * FROM {_IT_SCHEMA}.bind_caller_principal(%s, 'n', 'p-a', 'n-a')", (_TENANT_A,))
        assert cur.fetchone() == ("p-a", "n-a")
        # And its liveness records: a heartbeat and a reclamation record land
        # here, and the other tenant's write grant refuses no forget here.
        cur.execute(f"SELECT {_IT_SCHEMA}.record_heartbeat(%s, 'n', 9)", (_TENANT_A,))
        cur.execute(
            f"SELECT {_IT_SCHEMA}.record_last_reclamation(%s, 'a2', 'w', 'reclaim_heartbeat', 9)", (_TENANT_A,)
        )
        cur.execute(f"SELECT {_IT_SCHEMA}.forget_agent(%s, 'n')", (_TENANT_A,))
        assert cur.fetchone() == (1,)
        # And its notices: the other tenant's notice for the same agent and
        # artifact is neither popped nor evicted here.
        cur.execute(f"SELECT {_IT_SCHEMA}.record_preemption_notice(%s, 'n', 'a1', 'w', 2)", (_TENANT_A,))
        cur.execute(f"SELECT * FROM {_IT_SCHEMA}.pop_preemption_notice(%s, 'n', 'a1')", (_TENANT_A,))
        assert cur.fetchall() == [("w", 2.0)]
        cur.execute(f"SELECT * FROM {_IT_SCHEMA}.pop_pending_notices(%s, 'n', NULL)", (_TENANT_A,))
        assert cur.fetchall() == []
        cur.execute(f"SELECT {_IT_SCHEMA}.evict_stale_notices(%s, 10)", (_TENANT_A,))
        assert cur.fetchone() == (0,)
        # And its detection records: the other tenant's edge on the same
        # artifact and content suppresses nothing here, and the same run id
        # here is another run.
        cur.execute(f"SELECT {_IT_SCHEMA}.record_foreign_write(%s, 'a1', 'foreign', 'h')", (_TENANT_A,))
        assert cur.fetchone() == (True,)
        cur.execute(f"SELECT {_IT_SCHEMA}.clear_detection_edges(%s, ARRAY['a1'])", (_TENANT_A,))
        cur.execute(f"SELECT {_IT_SCHEMA}.record_detection_tick(%s, 'run', 3, 1)", (_TENANT_A,))
        cur.execute(f"SELECT {_IT_SCHEMA}.record_detection_uncoverable(%s, 'run', 'mine', 3)", (_TENANT_A,))

        assert _tenant_snapshot(cur, _TENANT_B) == before


def _assert_tenant_leads_the_catalog(cur) -> None:
    cur.execute(
        "SELECT p.proname, p.proargnames[1], format_type(p.proargtypes[0], NULL) "
        "FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
        "WHERE n.nspname = %s AND p.pronargs > 0 ORDER BY 1",
        (_IT_SCHEMA,),
    )
    assert cur.fetchall() == [
        (name, "p_tenant_id", "text")
        for name in (
            "adjust_checkpoint_pin_refcount", "bind_caller_principal", "capture_version_vector",
            "claim_checkpoint_registration", "clear_agent_transient", "clear_detection_edges", "commit_all",
            "commit_cas", "commit_cas_if_basis", "create_checkpoint", "decide_commit_cas", "effect_basis_view", "effect_begin_apply",
            "effect_read", "effect_settle_apply", "evict_stale_notices",
            "evict_transfer_records",
            "forget_agent", "get_caller_principal", "pop_pending_notices", "pop_preemption_notice",
            "record_detection_tick", "record_detection_uncoverable", "record_foreign_write", "record_heartbeat",
            "record_last_reclamation", "record_preemption_notice", "register_artifact",
            "release_session", "remove_artifact", "resolve_or_register", "session_cut", "session_handles", "session_owner", "session_total", "set_agent_state",
            "set_agent_transient", "set_artifact_and_content", "set_checkpoint_member_pin",
            "set_checkpoint_member_restore", "set_checkpoint_restore_status", "set_transfer_status",
            "transfer_grants", "transfer_paths",
        )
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
        cur.execute(
            f"INSERT INTO {_IT_ROLE_SCHEMA}.artifacts (tenant_id, artifact_id, name, version) VALUES ('t', 'a1', 'a1', 1)"
        )
        cur.execute(f"INSERT INTO {_IT_ROLE_SCHEMA}.anchor (tenant_id, artifact_id) VALUES ('t', 'a1')")
        cur.execute("RESET ROLE")

        _assert_functions_hardened(cur, _IT_ROLE_SCHEMA)
        _assert_role_grants(cur, _IT_ROLE_SCHEMA)
        _assert_role_boundaries(cur, _IT_ROLE_SCHEMA)


def _assert_functions_hardened(cur, schema: str) -> None:
    """Exactly the rendered functions, each a definer with a pinned search_path
    and no EXECUTE for PUBLIC."""
    cur.execute(
        "SELECT proname, prosecdef, proconfig, proacl::text[] FROM pg_proc "
        "WHERE pronamespace = %s::regnamespace ORDER BY 1",
        (schema,),
    )
    rows = cur.fetchall()
    assert [row[0] for row in rows] == [
        "adjust_checkpoint_pin_refcount", "bind_caller_principal", "capture_version_vector",
        "claim_checkpoint_registration", "clear_agent_transient", "clear_detection_edges", "commit_all", "commit_cas",
        "commit_cas_if_basis", "create_checkpoint", "decide_commit_cas", "effect_basis_view", "effect_begin_apply",
            "effect_read", "effect_settle_apply", "evict_stale_notices",
        "evict_transfer_records", "forget_agent",
        "get_caller_principal", "pop_pending_notices", "pop_preemption_notice", "record_detection_tick",
        "record_detection_uncoverable", "record_foreign_write", "record_heartbeat", "record_last_reclamation",
        "record_preemption_notice", "register_artifact", "release_session", "remove_artifact", "resolve_or_register", "schema_version", "session_cut", "session_handles", "session_owner", "session_total",
        "set_agent_state", "set_agent_transient", "set_artifact_and_content", "set_checkpoint_member_pin",
        "set_checkpoint_member_restore", "set_checkpoint_restore_status", "set_transfer_status",
        "transfer_grants", "transfer_paths",
    ]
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
    """The owner and the named role are the only grantees, the role may read
    every table but the anchor and write none, and it may use the schema but
    not create in it."""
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
    # The role may call every function but the commit decision, which only
    # the owner, through commit_cas, may call.
    for signature in _signatures(schema):
        cur.execute("SELECT has_function_privilege(%s, %s, 'EXECUTE')", (_IT_APP, signature))
        assert cur.fetchone() == (signature not in _owner_only(schema),), signature
    for signature in _owner_only(schema):
        cur.execute(
            "SELECT a.grantee::regrole::text FROM pg_proc p, aclexplode(p.proacl) a WHERE p.oid = %s::regprocedure",
            (signature,),
        )
        assert [row[0] for row in cur.fetchall()] == [_IT_OWNER], signature
    for table in sorted(_FROZEN_COLUMNS):
        qualified = f"{schema}.{table}"
        cur.execute(
            "SELECT has_table_privilege(%s, %s, 'SELECT'), has_table_privilege(%s, %s, 'INSERT, UPDATE, DELETE')",
            (_IT_APP, qualified, _IT_APP, qualified),
        )
        assert cur.fetchone() == (table in _READABLE, False), table
    cur.execute("SELECT relacl FROM pg_class WHERE oid = %s::regclass", (f"{schema}.anchor",))
    assert cur.fetchone() == (None,)
    cur.execute(
        "SELECT has_schema_privilege(%s, %s, 'USAGE'), has_schema_privilege(%s, %s, 'CREATE')",
        (_IT_APP, schema, _IT_APP, schema),
    )
    assert cur.fetchone() == (True, False)


def _assert_role_boundaries(cur, schema: str) -> None:
    """The named role calls the functions and reads the tables but cannot
    write a row; a role the script did not name cannot call them even with
    USAGE on the schema."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    cur.execute(f"SET ROLE {_IT_APP}")
    cur.execute(f"SELECT {schema}.schema_version()")
    assert cur.fetchone() == (provisioning.SCHEMA_VERSION,)
    cur.execute(f"SELECT {schema}.set_agent_state('t', 'a1', 'w', 'SHARED')")
    cur.execute(f"SELECT outcome, current_version FROM {schema}.commit_cas('t', 'a1', 'w', 1, 'h', 'k')")
    assert cur.fetchone() == ("win", 2)
    cur.execute(f"SELECT version FROM {schema}.artifacts WHERE tenant_id = 't' AND artifact_id = 'a1'")
    assert cur.fetchone() == (2,)
    # A refused commit is counted by the function that refused it, and the
    # count is read from its table.
    cur.execute(f"SELECT outcome FROM {schema}.commit_cas('t', 'a1', 'w', 1, 'h', 'k')")
    assert cur.fetchone() == ("version_mismatch",)
    cur.execute(f"SELECT artifact_id, agent, reason, count FROM {schema}.conflict_counters WHERE tenant_id = 't'")
    assert cur.fetchall() == [("a1", "w", "version_mismatch", 1)]
    # A session's rows come back only by naming its key; the enumeration
    # names it by a handle, which releases it but reads nothing.
    cur.execute(f"SELECT * FROM {schema}.capture_version_vector('t', %s, ARRAY['a1'], 'w', 0)", (_KEY,))
    cur.execute(f"SELECT * FROM {schema}.session_cut('t', %s)", (_KEY,))
    assert cur.fetchall() == [("a1", 2)]
    cur.execute(f"SELECT * FROM {schema}.session_owner('t', %s)", (_KEY,))
    assert cur.fetchall() == [("w", 0)]
    cur.execute(f"SELECT * FROM {schema}.session_handles('t')")
    assert cur.fetchall() == [(_HANDLE, "w", 0)]
    cur.execute(f"SELECT {schema}.session_total('t')")
    assert cur.fetchone() == (1,)
    cur.execute(f"SELECT {schema}.release_session('t', %s)", (_HANDLE,))
    cur.execute(f"SELECT {schema}.session_total('t')")
    assert cur.fetchone() == (0,)
    # A checkpoint is written by its functions and read from its table.
    cur.execute(f"SELECT {schema}.create_checkpoint('t', %s, '[]')", (_CHECKPOINT_HEADER,))
    cur.execute(f"SELECT * FROM {schema}.claim_checkpoint_registration('t', 'c1', 'w')")
    assert cur.fetchone() == ("w", True)
    cur.execute(f"SELECT checkpoint_id, registered_by FROM {schema}.workspace_checkpoints WHERE tenant_id = 't'")
    assert cur.fetchall() == [("c1", "w")]
    # An artifact is registered, resolved and removed by its functions; the
    # removed names and the retired ids stay unreadable.
    cur.execute(f"SELECT {schema}.register_artifact('t', 'a2', 'a2.md', 1, 'h', NULL)")
    cur.execute(f"SELECT {schema}.resolve_or_register('t', 'a3', 'a2.md', 'h')")
    assert cur.fetchone() == ("a2",)
    cur.execute(f"SELECT {schema}.remove_artifact('t', 'a2')")
    cur.execute(f"SELECT artifact_id FROM {schema}.artifacts WHERE tenant_id = 't'")
    assert cur.fetchall() == [("a1",)]
    # A principal is bound and read back only through its functions, by
    # naming its identity; the table itself stays unreadable.
    cur.execute(f"SELECT * FROM {schema}.bind_caller_principal('t', 'i1', 'p1', 'n1')")
    assert cur.fetchone() == ("p1", "n1")
    cur.execute(f"SELECT * FROM {schema}.bind_caller_principal('t', 'i1', 'p2', 'n2')")
    assert cur.fetchone() == ("p1", "n1")
    cur.execute(f"SELECT {schema}.get_caller_principal('t', 'i1')")
    assert cur.fetchone() == ("p1",)
    # A heartbeat and a reclamation record are written by their functions and
    # read from their tables; a forget removes an agent's rows.
    cur.execute(f"SELECT {schema}.record_heartbeat('t', 'w', 7)")
    cur.execute(f"SELECT agent, last_tick FROM {schema}.heartbeats WHERE tenant_id = 't'")
    assert cur.fetchall() == [("w", 7)]
    cur.execute(f"SELECT {schema}.record_last_reclamation('t', 'a1', 'w', 'reclaim_heartbeat', 8)")
    cur.execute(f"SELECT last_reclaim_trigger, last_reclaim_tick FROM {schema}.agent_states WHERE agent = 'w'")
    assert cur.fetchall() == [("reclaim_heartbeat", 8)]
    cur.execute(f"SELECT {schema}.set_agent_state('t', 'a1', 'r', 'SHARED')")
    cur.execute(f"SELECT {schema}.forget_agent('t', 'r')")
    assert cur.fetchone() == (1,)
    # A notice is written, popped and evicted by its functions and read from
    # its table.
    cur.execute(f"SELECT {schema}.record_preemption_notice('t', 'v', 'a1', 'w', 5)")
    cur.execute(f"SELECT agent, artifact_id, preempter, preempted_at FROM {schema}.pending_notices WHERE tenant_id = 't'")
    assert cur.fetchall() == [("v", "a1", "w", 5.0)]
    cur.execute(f"SELECT * FROM {schema}.pop_pending_notices('t', 'v', 0)")
    assert cur.fetchall() == [("a1", "w", 5.0)]
    cur.execute(f"SELECT * FROM {schema}.pop_preemption_notice('t', 'v', 'a1')")
    assert cur.fetchall() == [("w", 5.0)]
    cur.execute(f"SELECT {schema}.evict_stale_notices('t', 10)")
    assert cur.fetchone() == (0,)
    # Detection records are written by their functions and read from their
    # tables.
    cur.execute(f"SELECT {schema}.record_foreign_write('t', 'a1', 'mediated', 'h')")
    assert cur.fetchone() == (True,)
    cur.execute(f"SELECT {schema}.clear_detection_edges('t', ARRAY['a1'])")
    cur.execute(
        f"SELECT artifact_id, mediated_count, last_counted_hash FROM {schema}.foreign_write_counters "
        "WHERE tenant_id = 't'"
    )
    assert cur.fetchall() == [("a1", 1, "")]
    cur.execute(f"SELECT {schema}.record_detection_tick('t', 'run', 4, 2)")
    cur.execute(f"SELECT run_id, tick_count, covered_count FROM {schema}.foreign_write_observations")
    assert cur.fetchall() == [("run", 1, 2)]
    cur.execute(f"SELECT {schema}.record_detection_uncoverable('t', 'run', 'r', 4)")
    cur.execute(f"SELECT run_id, reason FROM {schema}.foreign_write_uncoverable")
    assert cur.fetchall() == [("run", "r")]
    for write in (
        f"UPDATE {schema}.artifacts SET version = 9 WHERE tenant_id = 't'",
        f"UPDATE {schema}.agent_states SET state = 'INVALID' WHERE tenant_id = 't'",
        f"DELETE FROM {schema}.session_meta",
        f"INSERT INTO {schema}.commit_tokens VALUES ('t', 'a1', 'forged', 9)",
        f"UPDATE {schema}.workspace_checkpoints SET pin_refcount = 9",
        f"DELETE FROM {schema}.workspace_checkpoint_members",
        f"DELETE FROM {schema}.transfer_records",
        f"INSERT INTO {schema}.anchor (tenant_id, artifact_id) VALUES ('t', 'a2')",
        f"SELECT * FROM {schema}.anchor",
        f"SELECT session_key FROM {schema}.session_pins",
        f"SELECT session_key FROM {schema}.session_meta",
        f"INSERT INTO {schema}.removed_names VALUES ('t', 'a1', 9)",
        f"DELETE FROM {schema}.retired_artifact_ids",
        f"SELECT * FROM {schema}.removed_names",
        f"SELECT * FROM {schema}.retired_artifact_ids",
        f"SELECT * FROM {schema}.caller_principals",
        f"SELECT identity FROM {schema}.caller_principals WHERE tenant_id = 't'",
        f"INSERT INTO {schema}.caller_principals VALUES ('t', 'i2', 'p', 'n')",
        f"UPDATE {schema}.caller_principals SET principal = 'forged'",
        f"INSERT INTO {schema}.heartbeats VALUES ('t', 'x', 1)",
        f"UPDATE {schema}.heartbeats SET last_tick = 0",
        f"DELETE FROM {schema}.heartbeats",
        f"INSERT INTO {schema}.pending_notices VALUES ('t', 'v', 'a1', 'w', 1)",
        f"UPDATE {schema}.pending_notices SET preempter = 'forged'",
        f"DELETE FROM {schema}.pending_notices",
        f"INSERT INTO {schema}.foreign_write_counters (tenant_id, artifact_id, last_counted_hash) VALUES ('t', 'x', 'h')",
        f"UPDATE {schema}.foreign_write_counters SET foreign_count = 9",
        f"DELETE FROM {schema}.foreign_write_observations",
        f"UPDATE {schema}.foreign_write_uncoverable SET reason = 'forged'",
        f"INSERT INTO {schema}.conflict_counters VALUES ('t', 'a1', 'w', 'other_holder', 1)",
        f"UPDATE {schema}.conflict_counters SET count = 0",
        f"DELETE FROM {schema}.conflict_counters",
        f"SELECT * FROM {schema}.decide_commit_cas('t', 'a1', 'w', 2, 'h', 'k')",
    ):
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            cur.execute(write)
    cur.execute("RESET ROLE")
    cur.execute(f"SELECT agent, state FROM {schema}.agent_states WHERE tenant_id = 't'")
    assert cur.fetchall() == [("w", "SHARED")]

    cur.execute(f"GRANT USAGE ON SCHEMA {schema} TO {_IT_OTHER}")
    cur.execute(f"SET ROLE {_IT_OTHER}")
    for call in (
        f"SELECT {schema}.set_agent_state('t', 'a1', 'x', 'SHARED')",
        f"SELECT {schema}.set_agent_transient('t', 'a1', 'x', 'ISG', 0)",
        f"SELECT {schema}.set_artifact_and_content('t', 'a1', NULL, 'a1', 9, 'h', NULL, NULL, 'k')",
        f"SELECT * FROM {schema}.commit_all('t', 'x', ARRAY['a1'], ARRAY[1]::bigint[], ARRAY['h'], "
        "ARRAY[NULL]::bigint[], ARRAY['k'])",
        f"SELECT * FROM {schema}.commit_cas_if_basis('t', 'a1', 'x', 1, 'h', 'k', NULL, ARRAY['a1'], "
        "ARRAY[1]::bigint[])",
        f"SELECT {schema}.clear_agent_transient('t', 'a1', 'x')",
        f"SELECT * FROM {schema}.capture_version_vector('t', 's', ARRAY['a1'], 'x', 0)",
        f"SELECT * FROM {schema}.session_cut('t', 's1')",
        f"SELECT * FROM {schema}.session_owner('t', 's1')",
        f"SELECT * FROM {schema}.session_handles('t')",
        f"SELECT {schema}.session_total('t')",
        f"SELECT {schema}.release_session('t', 'h')",
        f"SELECT {schema}.create_checkpoint('t', '{{}}', '[]')",
        f"SELECT * FROM {schema}.claim_checkpoint_registration('t', 'c', 'x')",
        f"SELECT {schema}.transfer_paths('t', ARRAY['a1'], ARRAY['x'], 'y')",
        f"SELECT {schema}.set_transfer_status('t', 'a1', 'declined', NULL, 1)",
        f"SELECT {schema}.evict_transfer_records('t', 1)",
        f"SELECT * FROM {schema}.commit_cas('t', 'a1', 'x', 1, 'h', 'k')",
        f"SELECT * FROM {schema}.decide_commit_cas('t', 'a1', 'x', 1, 'h', 'k')",
        f"SELECT {schema}.register_artifact('t', 'x', 'x', 1, 'h', NULL)",
        f"SELECT {schema}.remove_artifact('t', 'a1')",
        f"SELECT {schema}.resolve_or_register('t', 'x', 'x', 'h')",
        f"SELECT * FROM {schema}.bind_caller_principal('t', 'i1', 'p', 'n')",
        f"SELECT {schema}.get_caller_principal('t', 'i1')",
        f"SELECT {schema}.record_heartbeat('t', 'x', 1)",
        f"SELECT {schema}.record_last_reclamation('t', 'a1', 'x', 'reclaim_heartbeat', 1)",
        f"SELECT {schema}.forget_agent('t', 'x')",
        f"SELECT {schema}.record_preemption_notice('t', 'x', 'a1', 'y', 1)",
        f"SELECT * FROM {schema}.pop_preemption_notice('t', 'x', 'a1')",
        f"SELECT * FROM {schema}.pop_pending_notices('t', 'x', NULL)",
        f"SELECT {schema}.evict_stale_notices('t', 1)",
        f"SELECT {schema}.record_foreign_write('t', 'a1', 'foreign', 'x')",
        f"SELECT {schema}.clear_detection_edges('t', ARRAY['a1'])",
        f"SELECT {schema}.record_detection_tick('t', 'x', 1, 0)",
        f"SELECT {schema}.record_detection_uncoverable('t', 'x', 'r', 1)",
        f"SELECT {schema}.schema_version()",
    ):
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            cur.execute(call)
    cur.execute("RESET ROLE")


@pytest.mark.real_substrate
def test_schema_forbids_two_me_holders(pg_dsn) -> None:
    """At most one MODIFIED or EXCLUSIVE holder per tenant and artifact. A
    direct write of a second one fails on the index, the grant transition turns
    the violation into other_holder without moving anything, a commit across a
    holder is refused by its grant leg alone, other faults stay loud, and the
    holder's own upgrades are not refused."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _provision(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(pg_spike_sql.build_mutant_arbitration_ddl(_IT_SCHEMA))
        _assert_direct_second_holder_refused(cur)
        _assert_grant_transition_refuses_second_holder(cur)
        _assert_grant_leg_alone_refuses_a_commit_across_a_holder(cur)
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
    assert _grant(cur, _TENANT_B, "granted", ("h", "EXCLUSIVE")) == "win"
    assert _grant(cur, _TENANT_B, "granted", ("s", "SHARED")) == "win"
    before = _decided_rows(cur, _TENANT_B)
    for agent, state in itertools.product(("newcomer", "s"), ("EXCLUSIVE", "MODIFIED")):
        assert _grant(cur, _TENANT_B, "granted", (agent, state)) == "other_holder", (agent, state)
    assert _decided_rows(cur, _TENANT_B) == before


def _assert_grant_leg_alone_refuses_a_commit_across_a_holder(cur) -> None:
    """A commit across a holder is refused, and moves neither the version nor
    the content hash. The same function without its grant leg wins and
    invalidates the holder: a winning commit adds no writer, so the index
    cannot stop it, and the grant leg is the only guard."""
    _seed_artifact(cur, _TENANT_A, "mutant")
    assert _grant(cur, _TENANT_A, "mutant", ("h", "EXCLUSIVE")) == "win"
    before = _decided_rows(cur, _TENANT_A)
    assert _commit(cur, _TENANT_A, "mutant", "w") == ("other_holder", 1)
    assert _decided_rows(cur, _TENANT_A) == before
    assert _mutant_commit(cur, (_TENANT_A, "mutant"), "w") == ("win", 2)
    cur.execute(
        f"SELECT agent, state FROM {_IT_SCHEMA}.agent_states WHERE tenant_id = %s AND artifact_id = 'mutant' "
        "ORDER BY agent",
        (_TENANT_A,),
    )
    assert cur.fetchall() == [("h", "INVALID"), ("w", "SHARED")]


def _assert_faults_stay_loud(cur) -> None:
    """A missing state, a missing agent inside the guarded block, a short state
    code and a missing expected version all raise rather than becoming a typed
    outcome, and the failed call leaves the tenant's rows as they were. None of
    these reaches the trap's constraint-name check: through these functions only
    the one-writer index raises a unique violation inside the guarded block."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _seed_artifact(cur, _TENANT_A, "faults")
    assert _grant(cur, _TENANT_A, "faults", ("h", "EXCLUSIVE")) == "win"
    with pytest.raises(psycopg.errors.NotNullViolation):
        _grant(cur, _TENANT_A, "faults", ("n", None))
    with pytest.raises(psycopg.errors.NotNullViolation):
        _grant(cur, _TENANT_A, "faults", (None, "EXCLUSIVE"))
    with pytest.raises(psycopg.errors.CheckViolation):
        _grant(cur, _TENANT_A, "faults", ("n", "M"))

    _seed_artifact(cur, _TENANT_A, "unversioned")
    before = _tenant_snapshot(cur, _TENANT_A)
    with pytest.raises(psycopg.DatabaseError) as raised:
        cur.execute(
            f"SELECT * FROM {_IT_SCHEMA}.{provisioning.ARBITRATION_FUNCTION}(%s, 'unversioned', 'w', NULL, 'h', 'k')",
            (_TENANT_A,),
        )
    assert raised.value.sqlstate == provisioning.NULL_COMPARAND_SQLSTATE
    assert _tenant_snapshot(cur, _TENANT_A) == before


def _assert_holder_keeps_its_own_upgrades(cur) -> None:
    _seed_artifact(cur, _TENANT_A, "own")
    assert _grant(cur, _TENANT_A, "own", ("h", "EXCLUSIVE")) == "win"
    assert _grant(cur, _TENANT_A, "own", ("h", "MODIFIED")) == "win"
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
        f"SELECT tenant_id, artifact_id, name, version, owner_generation, content_hash, commit_token "
        f"FROM {_IT_SCHEMA}.artifacts"
    )
    [(tenant, artifact, name, version, owner_generation, content_hash, token)] = cur.fetchall()
    assert (tenant, artifact, name, version, owner_generation, content_hash) == (
        *_SENTINEL_KEY,
        _SENTINEL_KEY[1],
        0,
        0,
        None,
    )
    assert str(uuid.UUID(token)) == token
    cur.execute(f"SELECT tenant_id, artifact_id, agent, state, read_generation FROM {_IT_SCHEMA}.agent_states")
    assert cur.fetchall() == [(*_SENTINEL_KEY, token, "INVALID", None)]
    for table in (
        "anchor", "session_pins", "session_meta", "commit_tokens", "removed_names", "retired_artifact_ids",
        "caller_principals", "heartbeats", "pending_notices", "foreign_write_counters", "foreign_write_observations",
        "foreign_write_uncoverable", "conflict_counters",
    ):
        cur.execute(f"SELECT count(*) FROM {_IT_SCHEMA}.{table}")
        assert cur.fetchone() == (0,), table
    return token


def _assert_sentinel_out_of_the_functions_reach(cur) -> None:
    """No anchor row can exist in the reserved tenant, so every function raises
    at the sentinel key and cannot change its rows."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    tenant, artifact = _SENTINEL_KEY
    with pytest.raises(psycopg.errors.CheckViolation):
        cur.execute(f"INSERT INTO {_IT_SCHEMA}.anchor (tenant_id, artifact_id) VALUES (%s, %s)", _SENTINEL_KEY)
    before = _tenant_snapshot(cur, tenant)
    calls = (
        lambda: _commit(cur, tenant, artifact, "intruder"),
        lambda: _grant(cur, tenant, artifact, ("intruder", "EXCLUSIVE")),
        lambda: cur.execute(
            f"SELECT {_IT_SCHEMA}.set_agent_transient(%s, %s, 'intruder', 'ISG', 0)", (tenant, artifact)
        ),
        lambda: cur.execute(
            f"SELECT {_IT_SCHEMA}.set_artifact_and_content(%s, %s, NULL, 'x', 9, 'h', NULL, NULL, 'k')",
            (tenant, artifact),
        ),
        lambda: cur.execute(
            f"SELECT * FROM {_IT_SCHEMA}.commit_all(%s, 'intruder', ARRAY[%s], ARRAY[0]::bigint[], ARRAY['h'], "
            "ARRAY[NULL]::bigint[], ARRAY['k'])",
            (tenant, artifact),
        ),
    )
    for call in calls:
        with pytest.raises(psycopg.DatabaseError) as raised:
            call()
        assert raised.value.sqlstate == provisioning.MISSING_ARTIFACT_SQLSTATE
    # Clearing changes nothing where there is no anchor, so it returns quietly.
    cur.execute(f"SELECT {_IT_SCHEMA}.clear_agent_transient(%s, %s, 'intruder')", (tenant, artifact))
    # A basis commit decides a missing anchor is a vanished id, at the sentinel's
    # own version too, and writes nothing; with no basis it is commit_cas.
    cur.execute(
        f"SELECT outcome, moved_ids, moved_versions FROM {_IT_SCHEMA}.commit_cas_if_basis("
        "%s, %s, 'intruder', 0, 'h', 'k', NULL, ARRAY[%s], ARRAY[0]::bigint[])",
        (tenant, artifact, artifact),
    )
    assert cur.fetchone() == ("basis_moved", [artifact], [None])
    with pytest.raises(psycopg.DatabaseError) as raised:
        cur.execute(
            f"SELECT * FROM {_IT_SCHEMA}.commit_cas_if_basis(%s, %s, 'intruder', 0, 'h', 'k', NULL, "
            "ARRAY[]::text[], ARRAY[]::bigint[])",
            (tenant, artifact),
        )
    assert raised.value.sqlstate == provisioning.MISSING_ARTIFACT_SQLSTATE
    # A capture finds the sentinel missing and pins nothing; a capture of
    # nothing would bind an owner there, and the session tables refuse it.
    cur.execute(
        f"SELECT missing, cut_ids FROM {_IT_SCHEMA}.capture_version_vector(%s, %s, ARRAY[%s], 'intruder', 1)",
        (tenant, _KEY, artifact),
    )
    assert cur.fetchone() == (artifact, None)
    with pytest.raises(psycopg.errors.CheckViolation):
        cur.execute(
            f"SELECT * FROM {_IT_SCHEMA}.capture_version_vector(%s, %s, ARRAY[]::text[], 'intruder', 1)",
            (tenant, _KEY),
        )
    for table in ("session_pins", "session_meta", "commit_tokens"):
        with pytest.raises(psycopg.errors.CheckViolation):
            cur.execute(f"INSERT INTO {_IT_SCHEMA}.{table} SELECT %s, %s, 'x', 1", (tenant, _KEY))
    for table, columns_and_values in _SENTINEL_REFUSED_ROWS.items():
        with pytest.raises(psycopg.errors.CheckViolation):
            cur.execute(f"INSERT INTO {_IT_SCHEMA}.{table} {columns_and_values}", (tenant, artifact))
    # Registration cannot reach it either: its anchor is refused there, and a
    # resolve finds no live row under the sentinel's name; a remove finds no
    # anchor and returns quietly.
    for call in (
        f"SELECT {_IT_SCHEMA}.register_artifact(%s, %s, 'x', 1, 'h', NULL)",
        f"SELECT {_IT_SCHEMA}.resolve_or_register(%s, 'minted', %s, 'h')",
    ):
        with pytest.raises(psycopg.errors.CheckViolation):
            cur.execute(call, (tenant, artifact))
    cur.execute(f"SELECT {_IT_SCHEMA}.remove_artifact(%s, %s)", (tenant, artifact))
    # Nor can a principal be bound there, and none is read back.
    with pytest.raises(psycopg.errors.CheckViolation):
        cur.execute(f"SELECT * FROM {_IT_SCHEMA}.bind_caller_principal(%s, %s, 'p', 'n')", (tenant, artifact))
    cur.execute(f"SELECT {_IT_SCHEMA}.get_caller_principal(%s, %s)", (tenant, artifact))
    assert cur.fetchone() == (None,)
    # No heartbeat can be kept there. A reclamation record finds no anchor and
    # returns quietly, and a forget of the sentinel's own agent takes no
    # anchor, so it touches none of its rows.
    with pytest.raises(psycopg.errors.CheckViolation):
        cur.execute(f"SELECT {_IT_SCHEMA}.record_heartbeat(%s, 'intruder', 1)", (tenant,))
    cur.execute(f"SELECT agent FROM {_IT_SCHEMA}.agent_states WHERE tenant_id = %s", (tenant,))
    (sentinel_agent,) = cur.fetchone()
    cur.execute(
        f"SELECT {_IT_SCHEMA}.record_last_reclamation(%s, %s, %s, 'reclaim_heartbeat', 1)",
        (tenant, artifact, sentinel_agent),
    )
    cur.execute(f"SELECT {_IT_SCHEMA}.forget_agent(%s, %s)", (tenant, sentinel_agent))
    assert cur.fetchone() == (0,)
    # No notice can be queued there, though the sentinel's artifacts row
    # exists, and there is none to pop or evict.
    with pytest.raises(psycopg.errors.CheckViolation):
        cur.execute(
            f"SELECT {_IT_SCHEMA}.record_preemption_notice(%s, %s, %s, 'intruder', 1)",
            (tenant, sentinel_agent, artifact),
        )
    cur.execute(f"SELECT * FROM {_IT_SCHEMA}.pop_preemption_notice(%s, %s, %s)", (tenant, sentinel_agent, artifact))
    assert cur.fetchall() == []
    cur.execute(f"SELECT * FROM {_IT_SCHEMA}.pop_pending_notices(%s, %s, NULL)", (tenant, sentinel_agent))
    assert cur.fetchall() == []
    cur.execute(f"SELECT {_IT_SCHEMA}.evict_stale_notices(%s, 1e18)", (tenant,))
    assert cur.fetchone() == (0,)
    # No detection record can be kept there, and clearing finds no edge.
    for call in (
        f"SELECT {_IT_SCHEMA}.record_foreign_write(%s, %s, 'foreign', 'h')",
        f"SELECT {_IT_SCHEMA}.record_detection_tick(%s, %s, 1, 0)",
        f"SELECT {_IT_SCHEMA}.record_detection_uncoverable(%s, %s, 'r', 1)",
    ):
        with pytest.raises(psycopg.errors.CheckViolation):
            cur.execute(call, (tenant, artifact))
    cur.execute(f"SELECT {_IT_SCHEMA}.clear_detection_edges(%s, ARRAY[%s])", (tenant, artifact))
    assert _tenant_snapshot(cur, tenant) == before


@pytest.mark.real_substrate
def test_names_and_transients_are_constrained(pg_dsn) -> None:
    """An artifact name is unique within a tenant but not across tenants, and
    a transient state outside the six names is refused."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _provision(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        _seed_artifact(cur, _TENANT_A, "named")
        _seed_artifact(cur, _TENANT_B, "named")
        with pytest.raises(psycopg.errors.UniqueViolation):
            cur.execute(
                f"INSERT INTO {_IT_SCHEMA}.artifacts (tenant_id, artifact_id, name, version) "
                "VALUES (%s, 'other', 'named', 1)",
                (_TENANT_A,),
            )

        insert_transient = (
            f"INSERT INTO {_IT_SCHEMA}.agent_states (tenant_id, artifact_id, agent, state, transient_state) "
            "VALUES (%s, 'named', %s, 'INVALID', %s)"
        )
        for number, transient in enumerate(TransientState):
            cur.execute(insert_transient, (_TENANT_A, f"agent{number}", transient.name))
        for bad in ("XYZ", "isg", "MODIFIED"):
            with pytest.raises(psycopg.errors.CheckViolation):
                cur.execute(insert_transient, (_TENANT_A, f"bad-{bad}", bad))


# --- effect records (live) -----------------------------------------------------

_EFFECT_KEY = "order-17"
_EFFECT_OWNER = "0" * 31 + "1"
_EFFECT_SETTLER = "0" * 31 + "2"
_EFFECT_DIGEST = hashlib.sha256(b"payload").hexdigest()


def _effect_begin(cur, key: str | None = _EFFECT_KEY, seen: str | None = "[]", **overrides: object) -> tuple:
    """One direct call of the begin's apply in tenant A, an empty basis by
    default; ``overrides`` replaces any argument by its parameter name."""
    args = {
        "tenant": _TENANT_A,
        "key": key,
        "key_sha256": hashlib.sha256((key or "").encode("utf-8")).hexdigest(),
        "payload_digest": _EFFECT_DIGEST,
        "owner": _EFFECT_OWNER,
        "basis": "[]",
        "basis_digest": hashlib.sha256(b"[]").hexdigest(),
        "begun_at": 1.5,
        "artifact_ids": [],
        "names": [],
        "seen": seen,
    }
    args.update(overrides)
    cur.execute(
        f"SELECT outcome, durable FROM {_IT_SCHEMA}.effect_begin_apply"
        "(%s, %s, %s, %s, %s, %s, %s, %s, %s::text[], %s::text[], %s::jsonb)",
        tuple(args.values()),
    )
    return cur.fetchone()


def _effect_settle(
    cur, state: str = "confirmed", evidence: str | None = _EFFECT_DIGEST, tenant: str | None = _TENANT_A
) -> bool:
    cur.execute(
        f"SELECT {_IT_SCHEMA}.effect_settle_apply(%s, %s, %s, 2.5, %s, %s)",
        (tenant, _EFFECT_KEY, state, _EFFECT_SETTLER, evidence),
    )
    return cur.fetchone()[0]


def _effect_rows(cur) -> list[tuple]:
    cur.execute(f"SELECT key, state, settled_by FROM {_IT_SCHEMA}.effect_records ORDER BY key")
    return cur.fetchall()


def _refused_code(cur, call) -> str | None:
    """The SQLSTATE ``call`` raised, or None when it returned."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    try:
        call(cur)
    except psycopg.Error as exc:
        return exc.sqlstate
    return None


@pytest.mark.real_substrate
def test_effect_begin_apply_admits_once_and_answers_recorded_or_moved(pg_dsn) -> None:
    """An admission reports its commit durable; the same key again answers
    recorded; a view that no longer matches the rows answers moved and writes
    nothing, and the matching view admits. A recorded key answers recorded
    even with a view that no longer matches: the key is read first."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _provision(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        assert _effect_begin(cur) == ("admitted", True)
        assert _effect_begin(cur) == ("recorded", None)
        assert _effect_begin(cur, payload_digest=hashlib.sha256(b"other").hexdigest()) == ("recorded", None)

        _seed_artifact(cur, _TENANT_A, "a1")
        lookup = {"artifact_ids": ["a1"], "names": ["a1"]}
        assert _effect_begin(cur, key="k2", **lookup) == ("moved", None)
        cur.execute(f"SELECT {_IT_SCHEMA}.effect_basis_view(%s, %s::text[], %s::text[])::text", (_TENANT_A, ["a1"], ["a1"]))
        (view,) = cur.fetchone()
        assert json.loads(view) == [{"artifact_id": "a1", "name": "a1", "version": 1, "owner_generation": 0}]
        assert _effect_begin(cur, key="k2", seen=view, **lookup) == ("admitted", True)
        assert _effect_begin(cur, key="k2", **lookup) == ("recorded", None)
        assert [row[0] for row in _effect_rows(cur)] == ["k2", _EFFECT_KEY]

        cur.execute(f"SELECT * FROM {_IT_SCHEMA}.effect_read(%s, %s)", (_TENANT_B, _EFFECT_KEY))
        assert cur.fetchall() == []
        cur.execute(f"SELECT state, owner, begun_at, settled_at FROM {_IT_SCHEMA}.effect_read(%s, %s)", (_TENANT_A, _EFFECT_KEY))
        assert cur.fetchall() == [("unknown", _EFFECT_OWNER, 1.5, None)]


@pytest.mark.real_substrate
def test_effect_functions_refuse_malformed_input_and_write_nothing(pg_dsn) -> None:
    """A direct call with a missing or malformed input is refused with the
    private code before anything is written, and a settle may record only a
    settled state, once."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _provision(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        malformed = (
            {"key": None},
            {"key_sha256": None},
            {"owner": None},
            {"owner": _EFFECT_OWNER.upper().replace("0", "A")},
            {"payload_digest": _EFFECT_DIGEST.upper()},
            {"payload_digest": _EFFECT_DIGEST[:63]},
            {"basis_digest": "x" * 64},
            {"begun_at": float("nan")},
            {"begun_at": float("inf")},
            {"basis": None},
            {"seen": None},
            {"tenant": None},
            {"tenant": provisioning.SENTINEL_TENANT_ID},
        )
        for overrides in malformed:
            assert _refused_code(cur, lambda c, o=overrides: _effect_begin(c, **o)) == "CC008", overrides
        assert _effect_rows(cur) == []

        assert _effect_begin(cur) == ("admitted", True)
        for state, evidence in (("confirmed", None), ("unknown", _EFFECT_DIGEST), ("bogus", _EFFECT_DIGEST)):
            assert _refused_code(cur, lambda c, s=state, e=evidence: _effect_settle(c, s, e)) == "CC008", state
        for tenant in (None, provisioning.SENTINEL_TENANT_ID):
            assert _refused_code(cur, lambda c, t=tenant: _effect_settle(c, tenant=t)) == "CC008", tenant
        assert _effect_rows(cur) == [(_EFFECT_KEY, "unknown", None)]

        assert _effect_settle(cur, "rejected") is True
        assert _effect_settle(cur, "confirmed") is False
        assert _effect_rows(cur) == [(_EFFECT_KEY, "rejected", _EFFECT_SETTLER)]


@pytest.mark.real_substrate
def test_effect_records_checks_refuse_rows_written_around_the_functions(pg_dsn) -> None:
    """The table's own CHECKs hold a row written directly: settled fields
    present exactly when settled, digests lowercase hex, a known state and a
    finite start."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _provision(pg_dsn)
    digest = _EFFECT_DIGEST
    good = {
        "tenant_id": _TENANT_A, "key": "k", "key_sha256": digest, "payload_digest": digest, "state": "unknown",
        "owner": _EFFECT_OWNER, "basis": "[]", "basis_digest": digest, "begun_at": 1.0, "settled_at": None,
        "settled_by": None, "evidence_digest": None,
    }
    settled = {"settled_at": 2.0, "settled_by": _EFFECT_SETTLER, "evidence_digest": digest}
    bad_rows = (
        {"state": "confirmed", **settled, "settled_by": None},
        {"state": "rejected"},
        {"state": "unknown", **settled},
        {"state": "not_attempted"},
        {"key_sha256": digest.upper()},
        {"evidence_digest": "x", "state": "confirmed", "settled_at": 2.0, "settled_by": _EFFECT_SETTLER},
        {"begun_at": float("inf")},
        {"tenant_id": provisioning.SENTINEL_TENANT_ID},
    )
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        insert = f"INSERT INTO {_IT_SCHEMA}.effect_records ({', '.join(good)}) VALUES ({', '.join(['%s'] * len(good))})"
        for changes in bad_rows:
            row = {**good, **changes}
            with pytest.raises(psycopg.errors.CheckViolation):
                cur.execute(insert, tuple(row.values()))
        cur.execute(insert, tuple(good.values()))
        cur.execute(insert, tuple({**good, "key": "k2", "state": "confirmed", **settled}.values()))
        assert [row[:2] for row in _effect_rows(cur)] == [("k", "unknown"), ("k2", "confirmed")]


# --- the upgrade from version 1 --------------------------------------------------

# The version-1 script exactly as the previous release rendered it, for the
# ``ccs_spike`` schema and the provisioning user.
_V1_GOLDEN = _GOLDEN.with_name("ccs_spike_v1.sql")
_PINNED_PATH = "SET LOCAL search_path = pg_catalog, pg_temp"


def _version_1_script(schema: str) -> str:
    """The version-1 script for ``schema``, granted to the provisioning user."""
    return re.sub(r"\bccs_spike\b", schema, _V1_GOLDEN.read_text(encoding="utf-8"))


def _upgrade_script(schema: str = _IT_SCHEMA, role: str = provisioning._PROVISIONING_ROLE) -> str:
    return provisioning.render_upgrade_sql(schema, role)


def _effect_family_lines(schema: str, role: str) -> list[str]:
    """The REVOKE and GRANT lines version 2 adds for the effect functions."""
    grantee = "CURRENT_USER" if role == provisioning._PROVISIONING_ROLE else f'"{role}"'
    signatures = [sig for sig in _signatures(schema) if ".effect_" in sig]
    assert len(signatures) == 4
    return [f"REVOKE ALL ON FUNCTION {sig} FROM PUBLIC;" for sig in signatures] + [
        f"GRANT EXECUTE ON FUNCTION {sig} TO {grantee};" for sig in signatures
    ]


def test_the_upgrade_adds_exactly_what_version_2_adds_to_version_1() -> None:
    """Version 2's script is version 1's with the effect family added, the
    version moved and its search_path set, nothing else; the upgrade carries
    all three."""
    from ccs.coordinator.postgres import _ddl_effects  # noqa: PLC0415

    role = provisioning._PROVISIONING_ROLE
    tables, functions = _ddl_effects.render_effect_tables("ccs_spike"), _ddl_effects.render_effect_functions("ccs_spike")
    lines = _effect_family_lines("ccs_spike", role)
    version_2 = provisioning.render_provisioning_sql("ccs_spike", role)
    pinned = provisioning._SEARCH_PATH_DDL
    version_1 = version_2
    for part in (pinned, tables, functions):
        assert version_1.count(f"{part}\n\n") == 1, part[:80]
        version_1 = version_1.replace(f"{part}\n\n", "")
    for line in lines:
        assert version_1.count(f"{line}\n") == 1, line
        version_1 = version_1.replace(f"{line}\n", "")
    version_1 = version_1.replace("AS $ccs$ SELECT 2 $ccs$;", "AS $ccs$ SELECT 1 $ccs$;")

    assert f"{version_1}\n" == _V1_GOLDEN.read_text(encoding="utf-8")
    upgrade = _upgrade_script("ccs_spike", role)
    for part in (pinned, tables, functions, *lines, "AS $ccs$ SELECT 2 $ccs$;"):
        assert part in upgrade, part[:80]


def test_the_upgrade_locks_first_stamps_last_and_leaves_the_transaction_to_its_caller() -> None:
    script = _upgrade_script(_IT_SCHEMA, _IT_APP)
    statements = _top_level_statements(script)

    assert statements[0].startswith("SELECT pg_catalog.pg_advisory_xact_lock(")
    assert statements[1:3] == [_PINNED_PATH, "DO"]
    assert statements[-1].startswith(f"CREATE OR REPLACE FUNCTION {_IT_SCHEMA}.schema_version() RETURNS integer")
    assert re.search(r"\$ccs\$ SELECT (\d+) \$ccs\$;\Z", script).group(1) == str(provisioning.SCHEMA_VERSION)
    assert not _TRANSACTION_CONTROL_RE.search(_top_level_sql(script))
    assert not _INTERNAL_LABEL_RE.search(script)
    assert script.count(f"'{provisioning.UPGRADE_REFUSED_SQLSTATE}'") == 4
    assert provisioning.UPGRADE_REFUSED_SQLSTATE not in _PRIVATE_CODES
    # One lock per schema: the same key for the same schema, another for another.
    assert statements[0] == _top_level_statements(_upgrade_script(_IT_SCHEMA))[0]
    assert statements[0] != _top_level_statements(_upgrade_script(_IT_ROLE_SCHEMA))[0]


def test_provisioning_pins_where_names_resolve_before_it_creates_anything() -> None:
    assert _top_level_statements(provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_APP))[0] == _PINNED_PATH


@pytest.mark.parametrize("name", [*_UNSAFE_NAMES, *_SPECIAL_ROLE_NAMES])
def test_the_upgrade_refuses_an_unsafe_schema_or_role(name: str) -> None:
    with pytest.raises(ValueError):
        provisioning.render_upgrade_sql(_IT_SCHEMA, name)
    if name not in _SPECIAL_ROLE_NAMES:
        with pytest.raises(ValueError):
            provisioning.render_upgrade_sql(name, _IT_APP)


def _catalog(cur, schema: str, *, with_ids: bool = True) -> tuple:
    """Every function, relation, column and constraint in ``schema``, with
    owners and privileges; without ids, the schema's name is normalized so two
    schemas compare."""
    queries = (
        "SELECT p.oid::int, p.oid::regprocedure::text, pg_get_functiondef(p.oid), p.proowner::regrole::text, "
        "p.proacl::text FROM pg_proc p WHERE p.pronamespace = %s::regnamespace",
        "SELECT c.oid::int, c.relname, c.relkind::text, c.relowner::regrole::text, c.relacl::text "
        "FROM pg_class c WHERE c.relnamespace = %s::regnamespace",
        "SELECT c.oid::int, c.relname, a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull "
        "FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid "
        "WHERE c.relnamespace = %s::regnamespace AND a.attnum > 0 AND NOT a.attisdropped",
        "SELECT oid::int, conrelid::regclass::text, conname, pg_get_constraintdef(oid) "
        "FROM pg_constraint WHERE connamespace = %s::regnamespace",
        "SELECT oid::int, nspname, nspowner::regrole::text, nspacl::text FROM pg_namespace WHERE nspname = %s",
    )
    snapshot = []
    for query in queries:
        cur.execute(query, (schema,))
        rows = cur.fetchall()
        if not with_ids:
            rows = [tuple(re.sub(rf"\b{schema}\b", "<schema>", v) if isinstance(v, str) else v for v in row[1:])
                    for row in rows]
        snapshot.append(tuple(sorted(rows, key=repr)))
    return tuple(snapshot)


def _schema_rows(cur, schema: str) -> dict[str, list[tuple]]:
    """Every row of every table in ``schema``, sorted."""
    cur.execute("SELECT tablename FROM pg_tables WHERE schemaname = %s ORDER BY 1", (schema,))
    tables = [row[0] for row in cur.fetchall()]
    rows = {}
    for table in tables:
        cur.execute(f"SELECT * FROM {schema}.{table}")
        rows[table] = sorted(cur.fetchall(), key=repr)
    return rows


def _seed_every_version_1_table(cur) -> None:
    """At least one row in every table of a version-1 store, through its
    functions where one writes the table, directly otherwise."""
    for artifact in ("a1", "a2"):
        _seed_artifact(cur, _TENANT_A, artifact)
    _seed_state(cur, _TENANT_A, "a1", ("r", "SHARED", 0))
    assert _commit(cur, _TENANT_A, "a1", "w") == ("win", 2)
    assert _grant(cur, _TENANT_A, "a2", ("h", "EXCLUSIVE")) == "win"
    assert _commit(cur, _TENANT_A, "a2", "w")[0] == "other_holder"
    cur.execute(f"SELECT {_IT_SCHEMA}.capture_version_vector(%s, %s, ARRAY['a1'], 'w', 1)", (_TENANT_A, _KEY))
    for table, columns_and_values in _SENTINEL_REFUSED_ROWS.items():
        cur.execute(f"INSERT INTO {_IT_SCHEMA}.{table} {columns_and_values}", (_TENANT_A, "a1"))


def _apply(dsn: str, script: str) -> None:
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(script)


def _refusal(cur, script: str) -> str:
    """The SQLSTATE ``script`` is refused with; it must be refused."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with pytest.raises(psycopg.Error) as refused:
        cur.execute(script)
    return refused.value.sqlstate


@pytest.mark.real_substrate
def test_the_upgrade_keeps_every_row_and_matches_a_fresh_store(pg_dsn) -> None:
    """A version-1 store with rows in every table upgrades to version 2 with
    every row kept, the new table empty and unreadable, and the same catalog
    as a store provisioned fresh at version 2."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _apply(pg_dsn, _version_1_script(_IT_SCHEMA))
    _apply(pg_dsn, _provisioner_script(_IT_ROLE_SCHEMA))
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        _seed_every_version_1_table(cur)
        before = _schema_rows(cur, _IT_SCHEMA)
        assert [table for table, rows in before.items() if not rows] == []

        cur.execute(_upgrade_script())

        cur.execute(f"SELECT {_IT_SCHEMA}.schema_version()")
        assert cur.fetchone() == (provisioning.SCHEMA_VERSION,)
        assert _schema_rows(cur, _IT_SCHEMA) == {**before, "effect_records": []}
        assert _catalog(cur, _IT_SCHEMA, with_ids=False) == _catalog(cur, _IT_ROLE_SCHEMA, with_ids=False)


@pytest.mark.real_substrate
def test_effect_ddl_rerun_is_noop(pg_dsn) -> None:
    """The upgrade run again on the store it upgraded, or on a store
    provisioned at version 2, changes no object, privilege or row: the same
    ids, definitions and grants, and the records already written."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _apply(pg_dsn, _version_1_script(_IT_SCHEMA))
    _apply(pg_dsn, _provisioner_script(_IT_ROLE_SCHEMA))
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(_upgrade_script())
        for schema in (_IT_SCHEMA, _IT_ROLE_SCHEMA):
            _seed_artifact_in(cur, schema)
            cur.execute(
                f"SELECT * FROM {schema}.effect_begin_apply(%s, 'k', %s, %s, %s, '[]', %s, 1, ARRAY['a1'], "
                "ARRAY[]::text[], %s::jsonb)",
                (_TENANT_A, "a" * 64, "b" * 64, "c" * 32, "d" * 64, _basis_view(cur, schema)),
            )
            assert cur.fetchone()[0] == provisioning.OUTCOME_ADMITTED
            before = (_catalog(cur, schema), _schema_rows(cur, schema))

            cur.execute(_upgrade_script(schema))

            assert (_catalog(cur, schema), _schema_rows(cur, schema)) == before


def _seed_artifact_in(cur, schema: str) -> None:
    cur.execute(
        f"INSERT INTO {schema}.artifacts (tenant_id, artifact_id, name, version, owner_generation) "
        "VALUES (%s, 'a1', 'a1', 1, 0)",
        (_TENANT_A,),
    )
    cur.execute(f"INSERT INTO {schema}.anchor (tenant_id, artifact_id) VALUES (%s, 'a1')", (_TENANT_A,))


def _basis_view(cur, schema: str) -> str:
    cur.execute(f"SELECT {schema}.effect_basis_view(%s, ARRAY['a1'], ARRAY[]::text[])::text", (_TENANT_A,))
    return cur.fetchone()[0]


@pytest.mark.real_substrate
def test_a_failure_anywhere_in_the_upgrade_leaves_the_store_at_version_1(pg_dsn) -> None:
    """A statement that fails after the new table, among the new functions,
    after the grants or just before the stamp leaves the store exactly as
    version 1 had it; the whole script then upgrades it."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _apply(pg_dsn, _version_1_script(_IT_SCHEMA))
    upgrade = _upgrade_script()
    markers = (
        "-- The record for one key",
        f"CREATE OR REPLACE FUNCTION {_IT_SCHEMA}.effect_settle_apply",
        "-- Refuse unless the new table carries no grant",
        f"CREATE OR REPLACE FUNCTION {_IT_SCHEMA}.schema_version",
    )
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        _seed_every_version_1_table(cur)
        before = (_catalog(cur, _IT_SCHEMA), _schema_rows(cur, _IT_SCHEMA))
        for marker in markers:
            with pytest.raises(psycopg.errors.DivisionByZero):
                cur.execute(_splice_before(upgrade, marker, "SELECT 1/0;"))
            assert (_catalog(cur, _IT_SCHEMA), _schema_rows(cur, _IT_SCHEMA)) == before, marker

        cur.execute(upgrade)
        cur.execute(f"SELECT {_IT_SCHEMA}.schema_version()")
        assert cur.fetchone() == (provisioning.SCHEMA_VERSION,)


@pytest.mark.real_substrate
def test_two_concurrent_upgrades_both_end_at_version_2(pg_dsn) -> None:
    """The second upgrade waits on the first's advisory lock, then finds the
    store at version 2 and changes nothing; neither fails. A second upgrade
    never seen waiting on that lock cannot tell, which fails."""
    import threading  # noqa: PLC0415

    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _apply(pg_dsn, _version_1_script(_IT_SCHEMA))
    upgrade = _upgrade_script()
    outcome: dict[str, object] = {}
    with psycopg.connect(pg_dsn, autocommit=False) as first, psycopg.connect(pg_dsn, autocommit=True) as second:
        first.execute(upgrade)

        def run_second() -> None:
            try:
                second.execute(upgrade)
                outcome["second"] = "upgraded"
            except psycopg.Error as exc:  # reported below, never swallowed
                outcome["second"] = exc

        runner = threading.Thread(target=run_second, daemon=True)
        runner.start()
        waited = _await_advisory_wait(pg_dsn, second.info.backend_pid)
        first.commit()
        runner.join(timeout=30)
        assert not runner.is_alive(), "the second upgrade never finished"
    assert outcome == {"second": "upgraded"}
    assert waited, "cannot tell: the second upgrade was never seen waiting on the advisory lock"
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(f"SELECT {_IT_SCHEMA}.schema_version()")
        assert cur.fetchone() == (provisioning.SCHEMA_VERSION,)
        cur.execute(
            "SELECT count(*) FROM pg_proc WHERE pronamespace = %s::regnamespace AND proname LIKE 'effect%%'",
            (_IT_SCHEMA,),
        )
        assert cur.fetchone() == (4,)


def _await_advisory_wait(dsn: str, pid: int, timeout_s: float = 10.0) -> bool:
    """Whether backend ``pid`` is seen waiting on an advisory lock in time."""
    import time  # noqa: PLC0415

    import psycopg  # noqa: PLC0415 - the live half needs the extra

    deadline = time.monotonic() + timeout_s
    with psycopg.connect(dsn, autocommit=True) as conn:
        while time.monotonic() < deadline:
            row = conn.execute(
                "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = %s AND locktype = 'advisory' AND NOT granted)",
                (pid,),
            ).fetchone()
            if row[0]:
                return True
            time.sleep(0.02)
    return False


@pytest.mark.real_substrate
def test_the_upgrade_refuses_a_version_it_does_not_move_and_a_stray_effect_table(pg_dsn) -> None:
    """A store stamped 3, or one at version 1 that already has a table named
    effect_records, is refused before anything changes."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _apply(pg_dsn, _version_1_script(_IT_SCHEMA))
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(f"CREATE TABLE {_IT_SCHEMA}.effect_records (x integer)")
        before = (_catalog(cur, _IT_SCHEMA), _schema_rows(cur, _IT_SCHEMA))
        assert _refusal(cur, _upgrade_script()) == provisioning.UPGRADE_REFUSED_SQLSTATE
        assert (_catalog(cur, _IT_SCHEMA), _schema_rows(cur, _IT_SCHEMA)) == before

        cur.execute(f"DROP TABLE {_IT_SCHEMA}.effect_records")
        cur.execute(
            f"CREATE OR REPLACE FUNCTION {_IT_SCHEMA}.schema_version() RETURNS integer LANGUAGE sql AS 'SELECT 3'"
        )
        before = (_catalog(cur, _IT_SCHEMA), _schema_rows(cur, _IT_SCHEMA))
        assert _refusal(cur, _upgrade_script()) == provisioning.UPGRADE_REFUSED_SQLSTATE
        assert (_catalog(cur, _IT_SCHEMA), _schema_rows(cur, _IT_SCHEMA)) == before


@pytest.mark.real_substrate
def test_the_upgrade_runs_as_the_schema_owner_and_refuses_any_other_role(pg_dsn) -> None:
    """Under SET ROLE to the non-superuser owner, the new objects belong to
    that owner and the new functions grant EXECUTE to it and the role alone,
    with the new table unreadable. A role that does not own the schema, a
    superuser included, is refused before any change."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        if not _create_test_roles(cur):
            pytest.fail("cannot tell: the DSN may not create the test roles")
        cur.execute(f"SET ROLE {_IT_OWNER}")
        cur.execute(_version_1_script(_IT_ROLE_SCHEMA))
        upgrade = _upgrade_script(_IT_ROLE_SCHEMA, _IT_APP)
        before = (_catalog(cur, _IT_ROLE_SCHEMA), _schema_rows(cur, _IT_ROLE_SCHEMA))
        for intruder in (_IT_OTHER, None):
            cur.execute(f"SET ROLE {_IT_OTHER}" if intruder else "RESET ROLE")
            assert _refusal(cur, upgrade) == provisioning.UPGRADE_REFUSED_SQLSTATE, intruder
            cur.execute("RESET ROLE")
            assert (_catalog(cur, _IT_ROLE_SCHEMA), _schema_rows(cur, _IT_ROLE_SCHEMA)) == before

        cur.execute(f"SET ROLE {_IT_OWNER}")
        cur.execute(upgrade)
        cur.execute("RESET ROLE")
        effect = [sig for sig in _signatures(_IT_ROLE_SCHEMA) if ".effect_" in sig]
        for signature in effect:
            cur.execute(
                "SELECT p.proowner::regrole::text, ARRAY(SELECT DISTINCT a.grantee::regrole::text "
                "FROM aclexplode(p.proacl) a ORDER BY 1) FROM pg_proc p WHERE p.oid = %s::regprocedure",
                (signature,),
            )
            assert cur.fetchone() == (_IT_OWNER, sorted((_IT_OWNER, _IT_APP))), signature
        cur.execute(
            "SELECT relowner::regrole::text, relacl, has_table_privilege(%s, oid, 'SELECT') "
            "FROM pg_class WHERE oid = %s::regclass",
            (_IT_APP, f"{_IT_ROLE_SCHEMA}.effect_records"),
        )
        assert cur.fetchone() == (_IT_OWNER, None, False)


# The name a table's CHECK uses without a schema, also defined in the test
# schema with the argument types the CHECK passes. It raises when it runs.
_SAME_NAME = f"""
CREATE SCHEMA {_IT_SCHEMA};
GRANT USAGE ON SCHEMA {_IT_SCHEMA} TO PUBLIC;
CREATE FUNCTION {_IT_SCHEMA}.num_nulls(double precision, text, text) RETURNS integer LANGUAGE plpgsql IMMUTABLE
    AS $$ BEGIN RAISE EXCEPTION 'test schema: num_nulls ran'; END $$;
"""


def _references_to_the_test_schema(cur) -> list[tuple]:
    """The constraints that were created calling a function of the test schema."""
    cur.execute(
        "SELECT d.classid::regclass::text, p.proname::text FROM pg_depend d JOIN pg_proc p "
        "ON d.refclassid = 'pg_proc'::regclass AND p.oid = d.refobjid "
        "WHERE p.pronamespace = %s::regnamespace AND d.classid = 'pg_constraint'::regclass",
        (_IT_SCHEMA,),
    )
    return cur.fetchall()


@pytest.mark.real_substrate
@pytest.mark.parametrize("start", [None, 1], ids=["provisioning", "from-version-1"])
def test_the_scripts_names_resolve_in_pg_catalog_whatever_the_sessions_path(pg_dsn, start: int | None) -> None:
    """A name a script leaves without a schema is the built-in, also when the
    session's path reaches another object of that name, and the session keeps
    its path."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(_SAME_NAME)
        assert _create_test_roles(cur), "cannot tell: the DSN may not create the test roles"
        cur.execute(f"SET ROLE {_IT_OWNER}")
        script = provisioning.render_provisioning_sql(_IT_ROLE_SCHEMA, _IT_APP)
        if start is not None:
            cur.execute(_version_1_script(_IT_ROLE_SCHEMA))
            script = _upgrade_script(_IT_ROLE_SCHEMA, _IT_APP)
        cur.execute(f'SET search_path = "$user", {_IT_SCHEMA}, public')
        with pytest.raises(psycopg.errors.RaiseException, match="test schema: num_nulls ran"):
            cur.execute("SELECT num_nulls(1::double precision, 'a'::text, 'b'::text)")

        cur.execute(script)

        cur.execute(f"SELECT {_IT_ROLE_SCHEMA}.schema_version()")
        assert cur.fetchone() == (provisioning.SCHEMA_VERSION,)
        assert _references_to_the_test_schema(cur) == []
        cur.execute("SHOW search_path")
        assert cur.fetchone() == (f'"$user", {_IT_SCHEMA}, public',)


@pytest.mark.real_substrate
@pytest.mark.parametrize(
    "default_privilege",
    [
        f"GRANT SELECT ON TABLES TO {_IT_OTHER}",
        f"GRANT SELECT ON TABLES TO {_IT_APP}",
        f"GRANT EXECUTE ON FUNCTIONS TO {_IT_OTHER}",
    ],
    ids=["select-on-tables", "select-to-the-role", "execute-on-functions"],
)
def test_the_upgrade_refuses_a_default_privilege_that_widens_the_new_objects(pg_dsn, default_privilege) -> None:
    """A default privilege the owner added after provisioning would grant the
    new table to any role, the coordinator role included, or the new
    functions to a third role; the upgrade refuses and leaves the store at
    version 1."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        if not _create_test_roles(cur):
            pytest.fail("cannot tell: the DSN may not create the test roles")
        cur.execute(f"SET ROLE {_IT_OWNER}")
        cur.execute(_version_1_script(_IT_ROLE_SCHEMA))
        cur.execute(f"ALTER DEFAULT PRIVILEGES IN SCHEMA {_IT_ROLE_SCHEMA} {default_privilege}")
        before = (_catalog(cur, _IT_ROLE_SCHEMA), _schema_rows(cur, _IT_ROLE_SCHEMA))

        assert _refusal(cur, _upgrade_script(_IT_ROLE_SCHEMA, _IT_APP)) == provisioning.UPGRADE_REFUSED_SQLSTATE

        assert (_catalog(cur, _IT_ROLE_SCHEMA), _schema_rows(cur, _IT_ROLE_SCHEMA)) == before
