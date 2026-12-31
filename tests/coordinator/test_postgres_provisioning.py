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
import importlib
import itertools
import json
import os
import re
import uuid
from pathlib import Path

import pytest

from ccs.coordinator.postgres import _upgrade_steps, provisioning
from ccs.core.exceptions import (
    CAS_UNISSUABLE_REASON,
    EPOCH_REQUIRED_REASON,
    EPOCH_STALE_REASON,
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
    "forgotten_agents": {"tenant_id", "agent", "forgotten_at"},
    "coordinator_epochs": {"tenant_id", "epoch"},
    "epoch_advances": {"tenant_id", "epoch", "reason", "advanced_by", "advanced_at"},
}
# What the role may read: every table but the anchor, the removed names, the
# retired ids, the caller principals, the effect records, the marks of
# forgotten agents and the coordinator epoch's two, written out here rather
# than taken from src.
_READABLE = (
    "agent_states", "artifacts", "commit_tokens", "conflict_counters", "foreign_write_counters",
    "foreign_write_observations", "foreign_write_uncoverable", "heartbeats", "pending_notices", "transfer_records",
    "workspace_checkpoint_members", "workspace_checkpoints",
)
_PRIVATE_CODES = {"CC001", "CC002", "CC003", "CC004", "CC005", "CC006", "CC007", "CC008", "CC010", "CC011"}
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
    "forgotten_agents": "(tenant_id, agent, forgotten_at) SELECT %s, %s, 0",
    "coordinator_epochs": "(tenant_id, epoch) SELECT %s, length(%s)",
    "epoch_advances": "(tenant_id, epoch, reason, advanced_by, advanced_at) SELECT %s, 1, 'r', %s, 1",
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
        f"{schema}.decide_commit_cas(text, text, text, bigint, text, text, bigint, text, boolean)",
        f"{schema}.commit_cas(text, text, text, bigint, text, text, bigint, text, boolean)",
        f"{schema}.commit_cas_if_basis(text, text, text, bigint, text, text, bigint, text[], bigint[], text, boolean)",
        f"{schema}.commit_all(text, text, text[], bigint[], text[], bigint[], text[], boolean[], text, boolean)",
        f"{schema}.set_agent_state(text, text, text, text, text, bigint, boolean, boolean, boolean, boolean, boolean)",
        f"{schema}.persist_artifact(text, text, text, text, bigint, text, bigint, text, text)",
        f"{schema}.cancel_commit(text, text, text)",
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
        f"{schema}.record_first_content(text, text, text, text)",
        f"{schema}.bind_caller_principal(text, text, text, text)",
        f"{schema}.get_caller_principal(text, text)",
        f"{schema}.record_heartbeat(text, text, bigint)",
        f"{schema}.record_last_reclamation(text, text, text, text, bigint)",
        f"{schema}.forget_agent(text, text)",
        f"{schema}.sweep_candidates(text, double precision, double precision, double precision)",
        f"{schema}.sweep_pair(text, text, text, double precision, double precision, double precision)",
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
        f"{schema}.start_epoch(text)",
        f"{schema}.current_epoch(text)",
        f"{schema}.advance_epoch(text, text)",
        f"{schema}.acquire_write(text, text, text, text, boolean, double precision)",
        f"{schema}.commit_held(text, text, text, text, bigint, text, bigint, text, text, boolean)",
        f"{schema}.schema_version()",
    )


def _owner_only(schema: str) -> frozenset[str]:
    """The functions only the schema's owner may call: the commit decision,
    which ``commit_cas`` calls and counts the refusals of."""
    return frozenset({f"{schema}.decide_commit_cas(text, text, text, bigint, text, text, bigint, text, boolean)"})


def _signature_of(function: str, schema: str) -> str:
    """The signature of the one function named ``function``."""
    (signature,) = (sig for sig in _signatures(schema) if sig.startswith(f"{schema}.{function}("))
    return signature


_EFFECT_FUNCTIONS = ("effect_read", "effect_basis_view", "effect_begin_apply", "effect_settle_apply")
_EPOCH_FUNCTIONS = ("start_epoch", "current_epoch", "advance_epoch")


def _unqualified_references(statements: list[str], schema: str) -> list[str]:
    """Each top-level mention of a table or function not qualified by ``schema``."""
    names = (
        *_FROZEN_COLUMNS,
        provisioning.ARBITRATION_FUNCTION,
        provisioning.GRANT_TRANSITION_FUNCTION,
        "decide_commit_cas",
        "commit_cas_if_basis",
        "commit_all",
        "persist_artifact",
        "cancel_commit",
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
        "record_first_content",
        "bind_caller_principal",
        "get_caller_principal",
        "record_heartbeat",
        "record_last_reclamation",
        "forget_agent",
        "sweep_candidates",
        "sweep_pair",
        "record_preemption_notice",
        "pop_preemption_notice",
        "pop_pending_notices",
        "evict_stale_notices",
        "record_detection_tick",
        "record_detection_uncoverable",
        "record_foreign_write",
        "clear_detection_edges",
        *_EFFECT_FUNCTIONS,
        *_EPOCH_FUNCTIONS,
        "acquire_write",
        "commit_held",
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

    assert provisioning.OUTCOME_EPOCH_STALE == EPOCH_STALE_REASON
    assert provisioning.OUTCOME_EPOCH_REQUIRED == EPOCH_REQUIRED_REASON
    assert provisioning.OUTCOME_CAS_UNISSUABLE == CAS_UNISSUABLE_REASON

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


def test_the_out_of_anchor_sweep_differs_from_the_real_one_only_in_its_order() -> None:
    """The mutant holds every line of the production sweep, with the wait for
    the anchor moved below the judgement, and adds only its own bump."""
    rendered = provisioning.render_provisioning_sql(pg_spike_sql.SPIKE_SCHEMA, provisioning._PROVISIONING_ROLE)
    real = _function_ddl(rendered, "sweep_pair")
    mutant = _function_ddl(
        pg_spike_sql.build_out_of_anchor_sweep_ddl(pg_spike_sql.SPIKE_SCHEMA), pg_spike_sql.OUT_OF_ANCHOR_SWEEP_FN
    )
    bump = pg_spike_sql._SWEEP_BUMP
    wait = pg_spike_sql._SWEEP_ANCHOR_WAIT

    assert mutant.index("INTO v_verdict") < mutant.index(bump) < mutant.index(wait)
    assert real.index(wait) < real.index("INTO v_verdict")
    restored = (
        mutant.replace(bump, "").replace(f".{pg_spike_sql.OUT_OF_ANCHOR_SWEEP_FN}(", ".sweep_pair(")
        .replace("('reclaim_heartbeat', false, ", "('reclaim_heartbeat', true, ")
        .replace("('reclaim_max_hold', false, ", "('reclaim_max_hold', true, ")
    )
    assert sorted(restored.splitlines()) == sorted(real.splitlines())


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
        provisioning.MISSING_EPOCH_SQLSTATE,
        provisioning.CANCELLED_COMMIT_SQLSTATE,
    }
    assert all(code.startswith("CC") for code in codes)
    body = re.search(r"CREATE FUNCTION \w+\.schema_version\(\).*?\$ccs\$ SELECT (\d+) \$ccs\$;", script, re.DOTALL)
    assert body is not None and int(body.group(1)) == provisioning.SCHEMA_VERSION == 5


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
        "persist_artifact",
        "cancel_commit",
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
        "record_first_content",
        "bind_caller_principal",
        "get_caller_principal",
        "record_heartbeat",
        "record_last_reclamation",
        "forget_agent",
        "sweep_candidates",
        "sweep_pair",
        "record_preemption_notice",
        "pop_preemption_notice",
        "pop_pending_notices",
        "evict_stale_notices",
        "record_detection_tick",
        "record_detection_uncoverable",
        "record_foreign_write",
        "clear_detection_edges",
        *_EFFECT_FUNCTIONS,
        *_EPOCH_FUNCTIONS,
    ):
        assert _leading_parameter(rendered, name) == "p_tenant_id text", name


def test_rendered_artifacts_columns_are_hash_only() -> None:
    assert _rendered_columns(provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_APP)) == _FROZEN_COLUMNS


def test_rendered_tables_declare_tenant_id_not_null() -> None:
    """Declared, not only implied by the primary key, so a later key change
    cannot quietly make the tenant optional."""
    for name, body in _CREATE_TABLE_RE.findall(provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_APP)):
        assert re.search(r"^\s*tenant_id\s+text NOT NULL,$", body, re.MULTILINE), name


# --- the upgrade from an earlier version, as rendered text ----------------------

# Provisioning scripts kept byte for byte, each for the ``ccs_spike`` schema and
# the provisioning user. v0.17.0 and v0.17.1 render the first version 2 script;
# the one after it also sets the search_path. The upgrade serves a store that
# any of them made.
_V1_GOLDEN = _GOLDEN.with_name("ccs_spike_v1.sql")
_V2_FIRST_GOLDEN = _GOLDEN.with_name("ccs_spike_v2_first.sql")
_V2_GOLDEN = _GOLDEN.with_name("ccs_spike_v2.sql")
_V3_GOLDEN = _GOLDEN.with_name("ccs_spike_v3.sql")
_V4_GOLDEN = _GOLDEN.with_name("ccs_spike_v4.sql")
_KEPT_SHA256 = {
    _V2_FIRST_GOLDEN: "7336dde3edf9de717eccc1221a5adc1d9c3c0fbb0b15969a38f34a4323565848",
    _V2_GOLDEN: "ebd50ef02e058f7d6d4d9a9fa97ac8c615558f5b3dd7ed1b387a336b60d490a2",
    _V3_GOLDEN: "35b29303ba10eeb4974bca02d99634974e4b08a391fd3a494c3bc2227574708c",
    _V4_GOLDEN: "4df783414a255ad4853b9387fecb8e09011ebd8b468af7cd89c9ffbe8f97c4a2",
}
_PINNED_PATH = "SET LOCAL search_path = pg_catalog, pg_temp"
_KEPT_SCRIPTS = {
    1: _V1_GOLDEN, 2: _V2_GOLDEN, 3: _V3_GOLDEN, 4: _V4_GOLDEN, provisioning.SCHEMA_VERSION: _GOLDEN,
}
# The versions a release carries, each with the script its newest release renders.
_RELEASED_SCRIPTS = {2: _V2_GOLDEN}
# The earlier versions an upgrade starts from.
_STARTS = tuple(version for version in sorted(_KEPT_SCRIPTS) if version < provisioning.SCHEMA_VERSION)
_from_each_start = pytest.mark.parametrize("start", _STARTS, ids=lambda version: f"from-version-{version}")


def _kept_script(version: int, schema: str, role: str = provisioning._PROVISIONING_ROLE) -> str:
    """The script kept for ``version``, for ``schema`` and granted to ``role``."""
    return _script_kept_at(_KEPT_SCRIPTS[version], schema, role)


def _script_kept_at(golden: Path, schema: str, role: str = provisioning._PROVISIONING_ROLE) -> str:
    script = re.sub(r"\bccs_spike\b", schema, golden.read_text(encoding="utf-8"))
    return script.replace(provisioning._PROVISIONING_ROLE, _grantee(role))


def _grantee(role: str) -> str:
    return role if role == provisioning._PROVISIONING_ROLE else f'"{role}"'


def _upgrade_script(schema: str = _IT_SCHEMA, role: str = provisioning._PROVISIONING_ROLE) -> str:
    return provisioning.render_upgrade_sql(schema, role)


def _with_an_extra_step(monkeypatch, step: _upgrade_steps.UpgradeStep) -> None:
    monkeypatch.setattr(provisioning, "UPGRADE_STEPS", (*_upgrade_steps.UPGRADE_STEPS, step))


def test_the_kept_scripts_never_change() -> None:
    """Version 1's is held by the test that derives it from version 2's."""
    assert {golden: hashlib.sha256(golden.read_bytes()).hexdigest() for golden in _KEPT_SHA256} == _KEPT_SHA256


def test_the_two_version_2_scripts_differ_only_by_the_search_path_setting() -> None:
    """The setting ends with the script's transaction, so a store made by
    either script holds the same objects under the same version."""
    later, setting = _V2_GOLDEN.read_text(encoding="utf-8"), f"{_PINNED_PATH};\n\n"
    before, _, after = later.partition(setting)
    before, _, comment = before.rpartition("\n\n")
    assert all(line.startswith("-- ") for line in comment.splitlines())
    assert f"{before}\n\n{after}" == _V2_FIRST_GOLDEN.read_text(encoding="utf-8")


def test_a_released_version_still_renders_the_script_it_was_released_with() -> None:
    """A change to the rendered script under a version a release carries would
    leave that release's stores without it, still reporting the version: it
    takes the next version instead."""
    assert provisioning.SCHEMA_VERSION >= max(_RELEASED_SCRIPTS)
    released = _RELEASED_SCRIPTS.get(provisioning.SCHEMA_VERSION)
    if released is not None:
        rendered = provisioning.render_provisioning_sql("ccs_spike", provisioning._PROVISIONING_ROLE)
        assert f"{rendered}\n" == released.read_text(encoding="utf-8")


def test_a_kept_script_granted_to_a_role_reads_as_the_module_renders_it() -> None:
    """The role the live tests put in a kept script lands where the module
    puts it, so a store they make is granted as a real one is."""
    kept = _kept_script(provisioning.SCHEMA_VERSION, _IT_SCHEMA, _IT_APP)
    assert kept == f"{provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_APP)}\n"


def _version_2_effect_family() -> tuple[str, str, list[str]]:
    """The effect records' table, functions and privilege lines as version 2's
    kept script holds them."""
    script = _V2_FIRST_GOLDEN.read_text(encoding="utf-8")
    table = script[script.index("-- Effect records: ") : script.index("\n);", script.index("effect_records (")) + 3]
    last = _function_ddl(script, "effect_settle_apply")
    functions = script[script.index("-- The record for one key") : script.index(last) + len(last)]
    lines = [line for line in script.splitlines() if re.match(r"(REVOKE|GRANT) .* ON FUNCTION ccs_spike\.effect_", line)]
    assert len(lines) == 2 * len(_EFFECT_FUNCTIONS)
    return table, functions, lines


def test_the_upgrade_adds_exactly_what_version_2_adds_to_version_1() -> None:
    """The first version 2 script is version 1's with the effect family added
    and the version moved, nothing else, and the step to version 2 adds that family's
    table word for word."""
    table, functions, lines = _version_2_effect_family()
    version_1 = _V2_FIRST_GOLDEN.read_text(encoding="utf-8").replace(f"{table}\n\n", "").replace(f"{functions}\n\n", "")
    for line in lines:
        assert version_1.count(f"{line}\n") == 1, line
        version_1 = version_1.replace(f"{line}\n", "")
    version_1 = version_1.replace("AS $ccs$ SELECT 2 $ccs$;", "AS $ccs$ SELECT 1 $ccs$;")
    assert version_1 == _V1_GOLDEN.read_text(encoding="utf-8")

    (step,) = (step for step in _upgrade_steps.UPGRADE_STEPS if step.version == 2)
    assert (step.render("ccs_spike"), step.tables, step.dropped) == (table, ("effect_records",), ())


@pytest.mark.parametrize(
    ("version", "comment", "tables"),
    [
        (3, "-- Forgotten agents: ", ("forgotten_agents",)),
        (4, "-- The coordinator epoch: ", ("coordinator_epochs", "epoch_advances")),
    ],
    ids=["version-3", "version-4"],
)
def test_a_step_adds_the_tables_a_fresh_store_gets(version: int, comment: str, tables: tuple[str, ...]) -> None:
    fresh = _GOLDEN.read_text(encoding="utf-8")
    ddl = fresh[fresh.index(comment) : fresh.index("\n);", fresh.index(f"{tables[-1]} (")) + 3]
    (step,) = (step for step in _upgrade_steps.UPGRADE_STEPS if step.version == version)
    assert (step.render("ccs_spike"), step.tables, step.dropped) == (ddl, tables, ())


@pytest.mark.parametrize(
    ("family", "constant", "column"),
    [
        ("_ddl_effects", "_EFFECT_TABLES_DDL", "    evidence_digest text,\n"),
        ("_ddl_liveness", "_LIVENESS_TABLES_DDL", "    forgotten_at bigint NOT NULL,\n"),
        ("_ddl_epoch", "_EPOCH_TABLES_DDL", "    epoch     bigint NOT NULL,\n"),
    ],
    ids=["effect-records", "forgotten-agents", "coordinator-epoch"],
)
def test_a_step_keeps_the_table_it_shipped_when_the_tables_renderer_changes(
    monkeypatch, family: str, constant: str, column: str
) -> None:
    """A column a later version adds to a table is that version's step to
    make. A step that rendered today's table would create it early."""
    module = importlib.import_module(f"ccs.coordinator.postgres.{family}")
    upgrade = _upgrade_script("ccs_spike")
    assert getattr(module, constant).count(column) == 1
    monkeypatch.setattr(module, constant, getattr(module, constant).replace(column, f"{column}    added_later text,\n"))

    assert "added_later" in provisioning.render_provisioning_sql("ccs_spike", _IT_APP)
    assert _upgrade_script("ccs_spike") == upgrade


def test_the_upgrade_recreates_every_function_and_its_privileges_but_the_version() -> None:
    """Every function but ``schema_version`` comes back as provisioning writes
    it, created or replaced in place, with its own REVOKE and GRANT, so no
    changed body and no missing function is left behind."""
    script, fresh = _upgrade_script(_IT_SCHEMA, _IT_APP), provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_APP)
    statements = _top_level_statements(script)
    created = re.findall(rf"^{_CREATE_FUNCTION} {_IT_SCHEMA}\.(\w+)\(", script, re.MULTILINE)
    *recreated, version = _signatures(_IT_SCHEMA)

    assert sorted(created) == sorted(sig.split(".")[1].split("(")[0] for sig in (*recreated, version))
    assert created[-1] == provisioning.SCHEMA_VERSION_FUNCTION
    assert not re.search(r"^CREATE FUNCTION", script, re.MULTILINE)
    for signature in recreated:
        name = signature.split(".")[1].split("(")[0]
        body = _function_ddl(script, name).replace("CREATE OR REPLACE FUNCTION", "CREATE FUNCTION", 1)
        assert body == _function_ddl(fresh, name).replace("CREATE OR REPLACE FUNCTION", "CREATE FUNCTION", 1), name
        assert statements.count(f"REVOKE ALL ON FUNCTION {signature} FROM PUBLIC") == 1, name
        granted = statements.count(f'GRANT EXECUTE ON FUNCTION {signature} TO "{_IT_APP}"')
        assert granted == (signature not in _owner_only(_IT_SCHEMA)), name
    assert not [s for s in statements if " ON FUNCTION " in s and version in s]
    assert _unqualified_references(statements, _IT_SCHEMA) == []


def test_the_upgrade_locks_first_stamps_last_and_leaves_the_transaction_to_its_caller() -> None:
    script = _upgrade_script(_IT_SCHEMA, _IT_APP)
    statements = _top_level_statements(script)

    assert statements[0].startswith("SELECT pg_catalog.pg_advisory_xact_lock(")
    assert statements[1] == _PINNED_PATH
    assert [n for n, s in enumerate(statements) if s == "DO"] == [2, len(statements) - 2]
    assert statements[-1].startswith(f"CREATE OR REPLACE FUNCTION {_IT_SCHEMA}.schema_version() RETURNS integer")
    assert re.search(r"\$ccs\$ SELECT (\d+) \$ccs\$;\Z", script).group(1) == str(provisioning.SCHEMA_VERSION)
    assert not _TRANSACTION_CONTROL_RE.search(_top_level_sql(script))
    assert not _INTERNAL_LABEL_RE.search(script)
    assert script.isascii()
    # Six refusals in the guard before any change, one in the check at the
    # end, and none in between.
    guard, check = (body.group(0) for body in re.finditer(r"^DO \$ccs\$.*?^\$ccs\$;", script, re.DOTALL | re.MULTILINE))
    refusal = f"'{provisioning.UPGRADE_REFUSED_SQLSTATE}'"
    assert (guard.count(refusal), check.count(refusal), script.count(refusal)) == (6, 1, 7)
    assert provisioning.UPGRADE_REFUSED_SQLSTATE not in _PRIVATE_CODES
    # One lock per schema: the same key for the same schema, another for another.
    assert statements[0] == _top_level_statements(_upgrade_script(_IT_SCHEMA))[0]
    assert statements[0] != _top_level_statements(_upgrade_script(_IT_ROLE_SCHEMA))[0]


def test_provisioning_pins_where_names_resolve_before_it_creates_anything() -> None:
    assert _top_level_statements(provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_APP))[0] == _PINNED_PATH


def test_the_upgrade_locks_the_key_the_released_upgrade_locks() -> None:
    """An upgrade script a v0.17 release rendered can run beside this one, and
    the two queue only while they lock the same key."""
    assert _top_level_statements(_upgrade_script("ccs"))[0] == (
        "SELECT pg_catalog.pg_advisory_xact_lock(6308308147403705284)"
    )


def test_the_upgrade_tells_its_reader_to_drain_every_workspace_first() -> None:
    header = " ".join(_header(_upgrade_script()).replace("\n--", " ").split())
    assert "agent-coherence-coordinator --prepare-for-migration" in header
    assert "no parameters" in header


@pytest.mark.parametrize("name", [*_UNSAFE_NAMES, *_SPECIAL_ROLE_NAMES])
def test_the_upgrade_refuses_an_unsafe_schema_or_role(name: str) -> None:
    with pytest.raises(ValueError):
        provisioning.render_upgrade_sql(_IT_SCHEMA, name)
    if name not in _SPECIAL_ROLE_NAMES:
        with pytest.raises(ValueError):
            provisioning.render_upgrade_sql(name, _IT_APP)


def _function_headers(script: str) -> dict[str, str]:
    """Each function's parameters, with their modes, names and defaults, and
    its result: what Postgres refuses to change while replacing it."""
    found = re.findall(rf"^{_CREATE_FUNCTION} \w+\.(\w+)(\(.*?)\nLANGUAGE ", script, re.DOTALL | re.MULTILINE)
    return {name: " ".join(header.split()) for name, header in found}


def _dropped_as(script: str) -> dict[str, str]:
    """Each function as a step names it to drop it, from its REVOKE line."""
    return dict(
        (name, signature)
        for signature, name in re.findall(r"^REVOKE ALL ON FUNCTION \w+\.((\w+)\(.*\)) FROM PUBLIC;", script, re.MULTILINE)
    )


def _changes_no_step_makes(previous: str, current: str, steps) -> list[str]:
    """What ``current`` has that upgrading ``previous`` through ``steps`` and
    re-creating the functions would not reach: a new table no step creates,
    and a function gone, or under another header, that no step drops."""
    before, after, dropped_as = _function_headers(previous), _function_headers(current), _dropped_as(previous)
    assert before.keys() == dropped_as.keys(), "a function in the script was not read"
    tables = _rendered_columns(current).keys() - _rendered_columns(previous).keys()
    moved = {dropped_as[name] for name in before if before[name] != after.get(name)}
    created = {table for step in steps for table in step.tables}
    dropped = {signature for step in steps for signature in step.dropped}
    return sorted((tables - created) | (moved - dropped))


def _version_movers(script: str) -> set[str]:
    """The functions of ``script`` that write a version over another, by
    themselves or through one that does."""
    bodies = {name: _function_ddl(script, name) for name in _dropped_as(script)}
    writes = re.compile(r"UPDATE artifacts a\s+SET(?:(?!\bWHERE\b)[^;])*\bversion = ")
    movers = {name for name, body in bodies.items() if writes.search(body)}
    while callers := {
        name for name, body in bodies.items() if name not in movers and re.search(rf"\b({'|'.join(movers)})\(", body)
    }:
        movers |= callers
    return movers


@_from_each_start
def test_no_function_of_an_earlier_version_that_moves_a_version_keeps_its_call(start: int) -> None:
    """A coordinator left running through the upgrade still sends its own
    calls. Those that would move a version without comparing the coordinator
    epoch no longer exist, so its commits fail instead of landing."""
    previous = _KEPT_SCRIPTS[start].read_text(encoding="utf-8")
    called = {_dropped_as(previous)[name] for name in _version_movers(previous)}
    (step,) = (step for step in _upgrade_steps.UPGRADE_STEPS if step.version == 5)

    assert {"commit_cas", "commit_all", "set_artifact_and_content"} < _version_movers(previous)
    assert called <= set(step.dropped)
    assert not called & set(_dropped_as(_GOLDEN.read_text(encoding="utf-8")).values())
    assert (step.tables, step.ddl) == ((), "")


def test_no_step_drops_the_function_whose_grants_name_the_role() -> None:
    dropped = {signature.partition("(")[0] for step in _upgrade_steps.UPGRADE_STEPS for signature in step.dropped}
    assert "set_artifact_and_content" in dropped and provisioning.GRANT_WITNESS_FUNCTION not in dropped


def test_the_guide_names_this_releases_version_and_the_two_functions_an_upgrade_needs() -> None:
    root = Path(__file__).resolve().parents[2]
    guide = " ".join((root / "docs" / "guide.md").read_text(encoding="utf-8").split())
    changelog = " ".join((root / "CHANGELOG.md").read_text(encoding="utf-8").split())
    version, witness = provisioning.SCHEMA_VERSION, provisioning.GRANT_WITNESS_FUNCTION

    assert f"at an earlier schema version than this release's ({version}) is refused" in guide
    assert f"the Postgres store's schema version ({version} in this release)" in guide
    assert f"on a store already at version {version} too" in guide
    assert f"It needs two functions to start, `schema_version` and `{witness}`" in guide
    assert f"a store that lacks one, other than `schema_version` or `{witness}`" in changelog


_EPOCH_KEY = f"hashtextextended('{_IT_SCHEMA}:epoch:' || p_tenant_id, 0)"


@pytest.mark.parametrize("name", ["decide_commit_cas", "commit_all", "commit_held"])
def test_a_commit_reads_the_epoch_in_a_statement_after_its_lock_and_its_anchors(name: str) -> None:
    """In one statement the read would not see an advance the lock waited for,
    and a lock taken before the last anchor could close a cycle."""
    body = _function_ddl(provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_APP), name)
    lock = f"PERFORM pg_advisory_xact_lock_shared({_EPOCH_KEY});"
    read = "SELECT e.epoch INTO store_epoch FROM coordinator_epochs e "

    assert (body.count("pg_advisory"), body.count(lock), body.count("coordinator_epochs")) == (1, 1, 1)
    assert body.rindex("UPDATE anchor ") < body.index(lock) < body.index(read)
    assert "\nVOLATILE\n" in body


def test_only_the_commits_and_the_advance_take_the_epoch_lock() -> None:
    """The advance takes it alone and before it writes, so it waits for every
    commit that has read the number."""
    script = provisioning.render_provisioning_sql(_IT_SCHEMA, _IT_APP)
    takers = {name for name in _dropped_as(script) if _EPOCH_KEY in _function_ddl(script, name)}
    assert takers == {"decide_commit_cas", "commit_all", "commit_held", "advance_epoch"}
    advance = _function_ddl(script, "advance_epoch")
    assert advance.index(f"PERFORM pg_advisory_xact_lock({_EPOCH_KEY});") < advance.index("UPDATE coordinator_epochs ")


def test_the_steps_make_every_change_since_each_kept_version() -> None:
    current = provisioning.render_provisioning_sql("ccs_spike", provisioning._PROVISIONING_ROLE)
    for version in _KEPT_SCRIPTS:
        steps = [step for step in _upgrade_steps.UPGRADE_STEPS if step.version > version]
        previous = _KEPT_SCRIPTS[version].read_text(encoding="utf-8")
        assert _changes_no_step_makes(previous, current, steps) == [], version
    assert [step.version for step in _upgrade_steps.UPGRADE_STEPS] == list(range(2, provisioning.SCHEMA_VERSION + 1))


@pytest.mark.parametrize(
    ("old", "new", "change"),
    [
        ("CREATE TABLE ccs_spike.heartbeats (", "CREATE TABLE ccs_spike.renamed (", "renamed"),
        ("CREATE FUNCTION ccs_spike.forget_agent(", "CREATE FUNCTION ccs_spike.renamed(", "forget_agent(text, text)"),
        ("p_agent text,\n    p_tick bigint\n)", "p_agent text,\n    p_when bigint\n)", "record_heartbeat(text, text, bigint)"),
        ("p_agent text\n)\nRETURNS bigint", "p_agent text\n)\nRETURNS integer", "forget_agent(text, text)"),
        ("p_agent text,\n    p_tick bigint\n)", "p_agent text,\n    p_tick bigint DEFAULT 0\n)", "record_heartbeat(text, text, bigint)"),
    ],
    ids=["a-new-table", "a-function-gone", "a-parameter-renamed", "another-result", "another-default"],
)
def test_a_change_no_step_makes_is_reported_until_a_step_makes_it(old: str, new: str, change: str) -> None:
    previous = _V2_GOLDEN.read_text(encoding="utf-8")
    at = previous.index(old, previous.index("CREATE FUNCTION ccs_spike.record_heartbeat(") if "p_agent" in old else 0)
    current = previous[:at] + previous[at:].replace(old, new, 1)
    assert _changes_no_step_makes(previous, current, ()) == [change]

    makes_it = {"tables": (change,)} if "(" not in change else {"dropped": (change,)}
    step = _upgrade_steps.UpgradeStep(version=99, **makes_it)
    assert _changes_no_step_makes(previous, current, (step,)) == []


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
        ("coordinator_epochs", "epoch"),
        ("epoch_advances", "epoch"),
    )
    for table, order in tables:
        cur.execute(f"SELECT * FROM {_IT_SCHEMA}.{table} WHERE tenant_id = %s ORDER BY {order}", (tenant,))
        rows.append(tuple(cur.fetchall()))
    return tuple(rows)


# A commit's last arguments: no size, no coordinator epoch named, none needed.
# Before version 5 a commit took only the first.
_NO_EPOCH = "NULL, NULL, false"
_BEFORE_VERSION_5 = "NULL"


def _commit(cur, tenant: str, artifact: str, agent: str, last: str = _NO_EPOCH) -> tuple[str, int]:
    cur.execute(
        f"SELECT outcome, current_version FROM {_IT_SCHEMA}.{provisioning.ARBITRATION_FUNCTION}"
        f"(%s, %s, %s, 1, 'hash', 'token', {last})",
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
        f"(%s, %s, %s, 1, 'hash', 'token', {_NO_EPOCH})",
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
        cur.execute(f"SELECT {_IT_SCHEMA}.start_epoch(%s), {_IT_SCHEMA}.advance_epoch(%s, 'b')", (_TENANT_B, _TENANT_B))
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
        # And its coordinator epoch: another tenant's number is no number
        # here, and an advance here moves this tenant's alone.
        with pytest.raises(psycopg.Error) as refused:
            cur.execute(f"SELECT {_IT_SCHEMA}.current_epoch(%s)", (_TENANT_A,))
        assert refused.value.sqlstate == provisioning.MISSING_EPOCH_SQLSTATE
        cur.execute(f"SELECT {_IT_SCHEMA}.start_epoch(%s), {_IT_SCHEMA}.advance_epoch(%s, 'a')", (_TENANT_A, _TENANT_A))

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
            "acquire_write", "adjust_checkpoint_pin_refcount", "advance_epoch", "bind_caller_principal",
            "cancel_commit", "capture_version_vector",
            "claim_checkpoint_registration", "clear_agent_transient", "clear_detection_edges", "commit_all",
            "commit_cas", "commit_cas_if_basis", "commit_held", "create_checkpoint", "current_epoch", "decide_commit_cas", "effect_basis_view", "effect_begin_apply",
            "effect_read", "effect_settle_apply", "evict_stale_notices",
            "evict_transfer_records",
            "forget_agent", "get_caller_principal", "persist_artifact", "pop_pending_notices", "pop_preemption_notice",
            "record_detection_tick", "record_detection_uncoverable", "record_first_content", "record_foreign_write",
            "record_heartbeat",
            "record_last_reclamation", "record_preemption_notice", "register_artifact",
            "release_session", "remove_artifact", "resolve_or_register", "session_cut", "session_handles", "session_owner", "session_total", "set_agent_state",
            "set_agent_transient", "set_checkpoint_member_pin",
            "set_checkpoint_member_restore", "set_checkpoint_restore_status", "set_transfer_status", "start_epoch",
            "sweep_candidates", "sweep_pair", "transfer_grants", "transfer_paths",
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
        _seed_role_artifact(cur)
        cur.execute("RESET ROLE")

        _assert_functions_hardened(cur, _IT_ROLE_SCHEMA)
        _assert_role_grants(cur, _IT_ROLE_SCHEMA)
        _assert_role_boundaries(cur, _IT_ROLE_SCHEMA)


def _seed_role_artifact(cur) -> None:
    """The artifact the role checks work on, written by the schema's owner."""
    cur.execute(
        f"INSERT INTO {_IT_ROLE_SCHEMA}.artifacts (tenant_id, artifact_id, name, version) VALUES ('t', 'a1', 'a1', 1)"
    )
    cur.execute(f"INSERT INTO {_IT_ROLE_SCHEMA}.anchor (tenant_id, artifact_id) VALUES ('t', 'a1')")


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
        "acquire_write", "adjust_checkpoint_pin_refcount", "advance_epoch", "bind_caller_principal",
        "cancel_commit", "capture_version_vector",
        "claim_checkpoint_registration", "clear_agent_transient", "clear_detection_edges", "commit_all", "commit_cas",
        "commit_cas_if_basis", "commit_held", "create_checkpoint", "current_epoch", "decide_commit_cas", "effect_basis_view", "effect_begin_apply",
            "effect_read", "effect_settle_apply", "evict_stale_notices",
        "evict_transfer_records", "forget_agent",
        "get_caller_principal", "persist_artifact", "pop_pending_notices", "pop_preemption_notice", "record_detection_tick",
        "record_detection_uncoverable", "record_first_content", "record_foreign_write", "record_heartbeat",
        "record_last_reclamation",
        "record_preemption_notice", "register_artifact", "release_session", "remove_artifact", "resolve_or_register", "schema_version", "session_cut", "session_handles", "session_owner", "session_total",
        "set_agent_state", "set_agent_transient", "set_checkpoint_member_pin",
        "set_checkpoint_member_restore", "set_checkpoint_restore_status", "set_transfer_status", "start_epoch",
        "sweep_candidates", "sweep_pair", "transfer_grants", "transfer_paths",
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


def _store_seconds(cur) -> int:
    """The store's clock in the whole seconds its stamps are kept in."""
    cur.execute("SELECT floor(extract(epoch FROM clock_timestamp()))::bigint")
    return cur.fetchone()[0]


def _assert_role_boundaries(cur, schema: str) -> None:
    """The named role calls the functions and reads the tables but cannot
    write a row; a role the script did not name cannot call them even with
    USAGE on the schema."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    cur.execute(f"SET ROLE {_IT_APP}")
    cur.execute(f"SELECT {schema}.schema_version()")
    assert cur.fetchone() == (provisioning.SCHEMA_VERSION,)
    cur.execute(f"SELECT {schema}.set_agent_state('t', 'a1', 'w', 'SHARED')")
    cur.execute(f"SELECT outcome, current_version FROM {schema}.commit_cas('t', 'a1', 'w', 1, 'h', 'k', {_NO_EPOCH})")
    assert cur.fetchone() == ("win", 2)
    cur.execute(f"SELECT version FROM {schema}.artifacts WHERE tenant_id = 't' AND artifact_id = 'a1'")
    assert cur.fetchone() == (2,)
    # A refused commit is counted by the function that refused it, and the
    # count is read from its table.
    cur.execute(f"SELECT outcome FROM {schema}.commit_cas('t', 'a1', 'w', 1, 'h', 'k', {_NO_EPOCH})")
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
    # A first content is recorded by its function, for a reader's own grant.
    cur.execute(f"SELECT {schema}.resolve_or_register('t', 'a4', 'a4.md', '')")
    cur.execute(f"SELECT {schema}.set_agent_state('t', 'a4', 'r', 'SHARED')")
    cur.execute(f"SELECT {schema}.record_first_content('t', 'a4', 'r', 'h-read')")
    assert cur.fetchone() == (True,)
    cur.execute(f"SELECT content_hash FROM {schema}.artifacts WHERE tenant_id = 't' AND artifact_id = 'a4'")
    assert cur.fetchone() == ("h-read",)
    cur.execute(f"SELECT {schema}.remove_artifact('t', 'a4')")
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
    # read from their tables; a forget removes an agent's rows and marks it.
    before = _store_seconds(cur)
    cur.execute(f"SELECT {schema}.record_heartbeat('t', 'w', 7)")
    cur.execute(f"SELECT {schema}.record_last_reclamation('t', 'a1', 'w', 'reclaim_heartbeat', 8)")
    after = _store_seconds(cur)
    cur.execute(f"SELECT agent, last_tick FROM {schema}.heartbeats WHERE tenant_id = 't'")
    ((agent, beat),) = cur.fetchall()
    cur.execute(f"SELECT last_reclaim_trigger, last_reclaim_tick FROM {schema}.agent_states WHERE agent = 'w'")
    ((trigger, reclaimed),) = cur.fetchall()
    assert (agent, trigger) == ("w", "reclaim_heartbeat") and before <= beat <= reclaimed <= after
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
    # The coordinator epoch is started, read and advanced by its functions;
    # its two tables stay unreadable.
    cur.execute(f"SELECT {schema}.start_epoch('t')")
    ((started,),) = cur.fetchall()
    cur.execute(f"SELECT {schema}.advance_epoch('t', 'a drill')")
    ((advanced,),) = cur.fetchall()
    cur.execute(f"SELECT {schema}.current_epoch('t')")
    assert cur.fetchone() == (advanced,) and advanced > started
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
        f"SELECT * FROM {schema}.decide_commit_cas('t', 'a1', 'w', 2, 'h', 'k', {_NO_EPOCH})",
        f"SELECT epoch FROM {schema}.coordinator_epochs",
        f"UPDATE {schema}.coordinator_epochs SET epoch = 1",
        f"DELETE FROM {schema}.coordinator_epochs",
        f"SELECT * FROM {schema}.epoch_advances",
        f"DELETE FROM {schema}.epoch_advances",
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
        f"SELECT {schema}.persist_artifact('t', 'a1', NULL, 'a1', 9, 'h', NULL, NULL, 'k')",
        f"SELECT * FROM {schema}.commit_all('t', 'x', ARRAY['a1'], ARRAY[1]::bigint[], ARRAY['h'], "
        "ARRAY[NULL]::bigint[], ARRAY['k'], ARRAY[false], NULL, false)",
        f"SELECT * FROM {schema}.commit_cas_if_basis('t', 'a1', 'x', 1, 'h', 'k', NULL, ARRAY['a1'], "
        "ARRAY[1]::bigint[], NULL, false)",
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
        f"SELECT * FROM {schema}.commit_cas('t', 'a1', 'x', 1, 'h', 'k', {_NO_EPOCH})",
        f"SELECT * FROM {schema}.decide_commit_cas('t', 'a1', 'x', 1, 'h', 'k', {_NO_EPOCH})",
        f"SELECT {schema}.register_artifact('t', 'x', 'x', 1, 'h', NULL)",
        f"SELECT {schema}.remove_artifact('t', 'a1')",
        f"SELECT {schema}.resolve_or_register('t', 'x', 'x', 'h')",
        f"SELECT {schema}.record_first_content('t', 'a1', 'w', 'h')",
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
        f"SELECT {schema}.start_epoch('t')",
        f"SELECT {schema}.current_epoch('t')",
        f"SELECT {schema}.advance_epoch('t', 'r')",
        f"SELECT * FROM {schema}.acquire_write('t', 'a1', 'x', 'x', false, 1)",
        f"SELECT * FROM {schema}.commit_held('t', 'a1', 'x', 'x', 1, 'h', NULL, NULL, NULL, false)",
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
            f"SELECT * FROM {_IT_SCHEMA}.{provisioning.ARBITRATION_FUNCTION}"
            f"(%s, 'unversioned', 'w', NULL, 'h', 'k', {_NO_EPOCH})",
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
        "foreign_write_uncoverable", "conflict_counters", "effect_records", "forgotten_agents",
        "coordinator_epochs", "epoch_advances",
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
            f"SELECT {_IT_SCHEMA}.persist_artifact(%s, %s, NULL, 'x', 9, 'h', NULL, NULL, 'k')",
            (tenant, artifact),
        ),
        lambda: cur.execute(
            f"SELECT * FROM {_IT_SCHEMA}.commit_all(%s, 'intruder', ARRAY[%s], ARRAY[0]::bigint[], ARRAY['h'], "
            "ARRAY[NULL]::bigint[], ARRAY['k'], ARRAY[false], NULL, false)",
            (tenant, artifact),
        ),
    )
    for call in calls:
        with pytest.raises(psycopg.DatabaseError) as raised:
            call()
        assert raised.value.sqlstate == provisioning.MISSING_ARTIFACT_SQLSTATE
    # Clearing changes nothing where there is no anchor, so it returns quietly.
    cur.execute(f"SELECT {_IT_SCHEMA}.clear_agent_transient(%s, %s, 'intruder')", (tenant, artifact))
    # A cancel finds no artifact there and writes no token.
    cur.execute(f"SELECT outcome, won_version FROM {_IT_SCHEMA}.cancel_commit(%s, %s, 'k')", (tenant, artifact))
    assert cur.fetchone() == ("missing", None)
    # A basis commit decides a missing anchor is a vanished id, at the sentinel's
    # own version too, and writes nothing; with no basis it is commit_cas.
    cur.execute(
        f"SELECT outcome, moved_ids, moved_versions FROM {_IT_SCHEMA}.commit_cas_if_basis("
        "%s, %s, 'intruder', 0, 'h', 'k', NULL, ARRAY[%s], ARRAY[0]::bigint[], NULL, false)",
        (tenant, artifact, artifact),
    )
    assert cur.fetchone() == ("basis_moved", [artifact], [None])
    with pytest.raises(psycopg.DatabaseError) as raised:
        cur.execute(
            f"SELECT * FROM {_IT_SCHEMA}.commit_cas_if_basis(%s, %s, 'intruder', 0, 'h', 'k', NULL, "
            "ARRAY[]::text[], ARRAY[]::bigint[], NULL, false)",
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
    cur.execute(f"SELECT count(*) FROM {_IT_SCHEMA}.forgotten_agents")
    assert cur.fetchone() == (0,)
    # A sweep lists nothing there and, with no anchor to take, moves nothing.
    cur.execute(f"SELECT * FROM {_IT_SCHEMA}.sweep_candidates(%s, 1, 1, 1)", (tenant,))
    assert cur.fetchall() == []
    cur.execute(f"SELECT {_IT_SCHEMA}.sweep_pair(%s, %s, %s, 1, 1, 1)", (tenant, artifact, sentinel_agent))
    assert cur.fetchone() == (None,)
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


# --- the upgrade on a live store -----------------------------------------------


def _catalog(cur, schema: str, *, with_ids: bool = True) -> tuple:
    """Every function, relation, column in its order with its default,
    constraint and index in ``schema``, with owners and privileges; without
    ids, the schema's name is normalized so two schemas compare."""
    queries = (
        "SELECT p.oid::int, p.oid::regprocedure::text, pg_get_functiondef(p.oid), p.proowner::regrole::text, "
        "p.proacl::text FROM pg_proc p WHERE p.pronamespace = %s::regnamespace",
        "SELECT c.oid::int, c.relname, c.relkind::text, c.relowner::regrole::text, c.relacl::text "
        "FROM pg_class c WHERE c.relnamespace = %s::regnamespace",
        "SELECT c.oid::int, c.relname, row_number() OVER (PARTITION BY c.oid ORDER BY a.attnum), a.attname, "
        "format_type(a.atttypid, a.atttypmod), a.attnotnull, pg_get_expr(d.adbin, d.adrelid) "
        "FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid "
        "LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum "
        "WHERE c.relnamespace = %s::regnamespace AND a.attnum > 0 AND NOT a.attisdropped",
        "SELECT oid::int, conrelid::regclass::text, conname, pg_get_constraintdef(oid) "
        "FROM pg_constraint WHERE connamespace = %s::regnamespace",
        "SELECT i.indexrelid::int, pg_get_indexdef(i.indexrelid) FROM pg_index i "
        "JOIN pg_class c ON c.oid = i.indrelid WHERE c.relnamespace = %s::regnamespace",
        "SELECT oid::int, nspname, nspowner::regrole::text, nspacl::text FROM pg_namespace WHERE nspname = %s",
    )
    snapshot = []
    for query in queries:
        cur.execute(query, (schema,))
        rows = cur.fetchall()
        assert rows, "the catalog query read nothing"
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


def _store_state(cur, schema: str) -> tuple:
    return _catalog(cur, schema), _schema_rows(cur, schema)


def _schema_version(cur, schema: str) -> int:
    cur.execute(f"SELECT {schema}.schema_version()")
    return cur.fetchone()[0]


def _incarnation(cur, schema: str) -> list[tuple]:
    """The store's id as both sentinel rows carry it."""
    cur.execute(
        f"SELECT a.commit_token, s.agent FROM {schema}.artifacts a "
        f"JOIN {schema}.agent_states s USING (tenant_id, artifact_id) WHERE (tenant_id, artifact_id) = (%s, %s)",
        _SENTINEL_KEY,
    )
    return cur.fetchall()


def _seed_every_table(cur) -> None:
    """At least one row in every table of a store at any kept version, through
    its functions where one writes the table, directly otherwise."""
    version = _schema_version(cur, _IT_SCHEMA)
    later = {table for step in _upgrade_steps.UPGRADE_STEPS if step.version > version for table in step.tables}
    for artifact in ("a1", "a2"):
        _seed_artifact(cur, _TENANT_A, artifact)
    _seed_state(cur, _TENANT_A, "a1", ("r", "SHARED", 0))
    last = _BEFORE_VERSION_5 if version < 5 else _NO_EPOCH
    assert _commit(cur, _TENANT_A, "a1", "w", last) == ("win", 2)
    assert _grant(cur, _TENANT_A, "a2", ("h", "EXCLUSIVE")) == "win"
    assert _commit(cur, _TENANT_A, "a2", "w", last)[0] == "other_holder"
    cur.execute(f"SELECT {_IT_SCHEMA}.capture_version_vector(%s, %s, ARRAY['a1'], 'w', 1)", (_TENANT_A, _KEY))
    for table, columns_and_values in _SENTINEL_REFUSED_ROWS.items():
        if table not in later:
            cur.execute(f"INSERT INTO {_IT_SCHEMA}.{table} {columns_and_values}", (_TENANT_A, "a1"))
    if "effect_records" not in later:
        _seed_effect_records(cur)


def _seed_effect_records(cur) -> None:
    """One record still open and one settled, each begun by the store's own
    function."""
    for key in (_EFFECT_KEY, "still-open"):
        assert _effect_begin(cur, key) == ("admitted", True)
    assert _effect_settle(cur) is True
    assert {(key, state) for key, state, _ in _effect_rows(cur)} == {(_EFFECT_KEY, "confirmed"), ("still-open", "unknown")}


def _apply(dsn: str, script: str) -> None:
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(script)


def _assert_upgrade_refused(cur, script: str, message: str) -> None:
    """``script`` is refused with the upgrade's own code and ``message``, and
    the role schema's catalog and rows stay as they were."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(cur.connection.info.dsn, password=cur.connection.info.password, autocommit=True) as watcher:
        with watcher.cursor() as reader:
            before = _store_state(reader, _IT_ROLE_SCHEMA)
            with pytest.raises(psycopg.Error) as refused:
                cur.execute(script)
            assert refused.value.sqlstate == provisioning.UPGRADE_REFUSED_SQLSTATE, refused.value
            assert message in refused.value.diag.message_primary
            assert _store_state(reader, _IT_ROLE_SCHEMA) == before


def _own_role_store(cur, version: int) -> None:
    """A store at ``version`` in the role schema, provisioned by the
    non-superuser owner for the app role, with the session left as the owner."""
    if not _create_test_roles(cur):
        pytest.fail("cannot tell: the DSN may not create the test roles")
    cur.execute(f"SET ROLE {_IT_OWNER}")
    cur.execute(_kept_script(version, _IT_ROLE_SCHEMA, _IT_APP))


@pytest.mark.real_substrate
@pytest.mark.parametrize(
    ("start", "golden"),
    [*((version, _KEPT_SCRIPTS[version]) for version in _STARTS), (2, _V2_FIRST_GOLDEN)],
    ids=[*(f"from-version-{version}" for version in _STARTS), "from-the-first-version-2"],
)
def test_the_upgrade_keeps_every_row_and_matches_a_fresh_store(pg_dsn, start: int, golden: Path) -> None:
    """A store with rows in every table moves to the current version with
    every row and its id kept, the tables later versions add empty, and the
    same catalog as a store provisioned fresh."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _apply(pg_dsn, _script_kept_at(golden, _IT_SCHEMA))
    _apply(pg_dsn, _provisioner_script(_IT_ROLE_SCHEMA))
    added = {table: [] for step in _upgrade_steps.UPGRADE_STEPS if step.version > start for table in step.tables}
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        _seed_every_table(cur)
        before, incarnation = _schema_rows(cur, _IT_SCHEMA), _incarnation(cur, _IT_SCHEMA)
        assert [table for table, rows in before.items() if not rows] == []
        assert len(incarnation) == 1 and len(set(incarnation[0])) == 1

        cur.execute(_upgrade_script())

        assert _schema_version(cur, _IT_SCHEMA) == provisioning.SCHEMA_VERSION
        assert _schema_rows(cur, _IT_SCHEMA) == {**before, **added}
        assert _incarnation(cur, _IT_SCHEMA) == incarnation
        assert _catalog(cur, _IT_SCHEMA, with_ids=False) == _catalog(cur, _IT_ROLE_SCHEMA, with_ids=False)


@pytest.mark.real_substrate
def test_the_upgrade_changes_nothing_on_a_store_at_the_current_version(pg_dsn) -> None:
    """The upgrade run again on a store it upgraded, or on one provisioned at
    the current version, changes no object, privilege or row: the same ids,
    definitions and grants, and the records already written."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _apply(pg_dsn, _kept_script(min(_STARTS), _IT_SCHEMA))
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
            before = _store_state(cur, schema)

            cur.execute(_upgrade_script(schema))

            assert _store_state(cur, schema) == before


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
def test_the_upgrade_restores_a_changed_body_and_a_missing_function(pg_dsn) -> None:
    """A store at the current version whose function bodies drifted, or that
    lost a function, matches a fresh store again after the upgrade."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _apply(pg_dsn, _provisioner_script(_IT_SCHEMA))
    _apply(pg_dsn, _provisioner_script(_IT_ROLE_SCHEMA))
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        fresh = _catalog(cur, _IT_ROLE_SCHEMA, with_ids=False)
        cur.execute(f"DROP FUNCTION {_IT_SCHEMA}.forget_agent(text, text)")
        cur.execute(
            f"CREATE OR REPLACE FUNCTION {_IT_SCHEMA}.session_total(p_tenant_id text) RETURNS bigint "
            "LANGUAGE sql AS 'SELECT 7::bigint'"
        )
        assert _catalog(cur, _IT_SCHEMA, with_ids=False) != fresh

        cur.execute(_upgrade_script())

        assert _catalog(cur, _IT_SCHEMA, with_ids=False) == fresh


def _failure_points() -> tuple[str, ...]:
    """Text just before which a failure is planted: each step's table, the
    last function dropped, the first and the last re-created, the check and
    the stamp."""
    return (
        "-- Effect records: ",
        "-- Forgotten agents: ",
        "-- The coordinator epoch: ",
        "-- Coordinator epoch advances: ",
        f"DROP FUNCTION IF EXISTS {_IT_SCHEMA}.set_artifact_and_content(",
        f"CREATE OR REPLACE FUNCTION {_IT_SCHEMA}.decide_commit_cas(",
        f"CREATE OR REPLACE FUNCTION {_IT_SCHEMA}.advance_epoch(",
        f"REVOKE ALL ON FUNCTION {_IT_SCHEMA}.effect_settle_apply(",
        "-- Refuse when anything this script created",
        f"CREATE OR REPLACE FUNCTION {_IT_SCHEMA}.schema_version(",
    )


@pytest.mark.real_substrate
@_from_each_start
def test_a_failure_anywhere_in_the_upgrade_leaves_the_store_as_it_was(pg_dsn, start: int) -> None:
    """A statement that fails before any new table, among the functions,
    among the grants, before the check or just before the stamp leaves the
    store exactly as its version had it; the whole script then upgrades it."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _apply(pg_dsn, _kept_script(start, _IT_SCHEMA))
    upgrade = _upgrade_script()
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        _seed_every_table(cur)
        before = _store_state(cur, _IT_SCHEMA)
        for marker in _failure_points():
            with pytest.raises(psycopg.errors.DivisionByZero):
                cur.execute(_splice_before(upgrade, marker, "SELECT 1/0;"))
            assert _store_state(cur, _IT_SCHEMA) == before, marker

        cur.execute(upgrade)
        assert _schema_version(cur, _IT_SCHEMA) == provisioning.SCHEMA_VERSION


@pytest.mark.real_substrate
@_from_each_start
def test_two_concurrent_upgrades_both_end_at_the_current_version(pg_dsn, start: int) -> None:
    """The second upgrade waits on the first's advisory lock, then finds the
    store at the current version and changes nothing; neither fails. A second
    upgrade never seen waiting on that lock cannot tell, which fails."""
    import threading  # noqa: PLC0415

    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _apply(pg_dsn, _kept_script(start, _IT_SCHEMA))
    _apply(pg_dsn, _provisioner_script(_IT_ROLE_SCHEMA))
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
        assert _schema_version(cur, _IT_SCHEMA) == provisioning.SCHEMA_VERSION
        assert _catalog(cur, _IT_SCHEMA, with_ids=False) == _catalog(cur, _IT_ROLE_SCHEMA, with_ids=False)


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


def _stamp(value: str) -> str:
    return f"CREATE OR REPLACE FUNCTION {_IT_ROLE_SCHEMA}.schema_version() RETURNS integer LANGUAGE sql AS 'SELECT {value}'"


# What the owner does to a version-1 store granted to the app role, the role
# the upgrade then names, and the refusal it must get. A case that needs
# another version starts from the one named in _REFUSED_FROM.
_REFUSED_FROM = {
    "the-next-versions-table": 2, "a-missing-table-at-version-2": 2, "version-4s-table-at-version-3": 3,
    "a-missing-table-at-version-3": 3, "a-missing-table-at-version-4": 4,
}
_REFUSED_UPGRADES = {
    "no-version": (_stamp("NULL::integer"), _IT_APP, "is at version <NULL>, which this upgrade does not move"),
    "version-0": (_stamp("0"), _IT_APP, "is at version 0, which this upgrade does not move"),
    "a-later-version": (_stamp("99"), _IT_APP, "is at version 99, which this upgrade does not move"),
    "a-later-versions-table": (
        f"CREATE TABLE {_IT_ROLE_SCHEMA}.effect_records (x integer)", _IT_APP,
        "is at version 1 but already has a table named effect_records",
    ),
    "the-next-versions-table": (
        f"CREATE TABLE {_IT_ROLE_SCHEMA}.forgotten_agents (x integer)", _IT_APP,
        "is at version 2 but already has a table named forgotten_agents",
    ),
    "version-4s-table-at-version-3": (
        f"CREATE TABLE {_IT_ROLE_SCHEMA}.epoch_advances (x integer)", _IT_APP,
        "is at version 3 but already has a table named epoch_advances",
    ),
    "a-missing-table-at-version-3": (
        f"DROP TABLE {_IT_ROLE_SCHEMA}.forgotten_agents", _IT_APP,
        "is at version 3 but has no table named forgotten_agents",
    ),
    "a-missing-table-at-version-4": (
        f"DROP TABLE {_IT_ROLE_SCHEMA}.epoch_advances", _IT_APP,
        "is at version 4 but has no table named epoch_advances",
    ),
    "a-missing-table": (
        f"DROP TABLE {_IT_ROLE_SCHEMA}.conflict_counters", _IT_APP,
        "is at version 1 but has no table named conflict_counters",
    ),
    "a-missing-table-at-version-2": (
        f"DROP TABLE {_IT_ROLE_SCHEMA}.effect_records", _IT_APP,
        "is at version 2 but has no table named effect_records",
    ),
    "a-role-with-no-grant": ("SELECT 1", _IT_OTHER, f"role {_IT_OTHER} holds no EXECUTE of its own on register_artifact"),
    "a-role-that-does-not-exist": ("SELECT 1", _IT_MISSING, f"role {_IT_MISSING} holds no EXECUTE of its own"),
    "the-owner-in-place-of-the-role": (
        "SELECT 1", provisioning._PROVISIONING_ROLE,
        f"register_artifact of schema {_IT_ROLE_SCHEMA} is granted to {_IT_APP}:",
    ),
    "the-owner-in-place-of-two-roles": (
        f"GRANT EXECUTE ON FUNCTION {_signature_of('register_artifact', _IT_ROLE_SCHEMA)} TO {_IT_OTHER}",
        provisioning._PROVISIONING_ROLE,
        f"register_artifact of schema {_IT_ROLE_SCHEMA} is granted to {_IT_APP}, {_IT_OTHER}:",
    ),
}


@pytest.mark.real_substrate
@pytest.mark.parametrize("case", _REFUSED_UPGRADES)
def test_the_upgrade_refuses_a_store_or_role_it_was_not_rendered_for(pg_dsn, case: str) -> None:
    """A store at no version this script moves, one holding a later version's
    table or lacking one of its own, or a role the store's functions are not
    granted to is refused before anything changes. A store that lacks a table
    would bind and fail on its first use, and the wrong role would leave the
    coordinator's without the functions the upgrade adds."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    change, role, message = _REFUSED_UPGRADES[case]
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        _own_role_store(cur, _REFUSED_FROM.get(case, 1))
        cur.execute(change)
        _assert_upgrade_refused(cur, _upgrade_script(_IT_ROLE_SCHEMA, role), message)


@pytest.mark.real_substrate
def test_a_second_role_commits_again_once_the_upgrade_has_run_for_it(pg_dsn) -> None:
    """The functions a step drops lose the grants of every role but the one the
    script ran for. The other role is refused until the script runs for it,
    which the store at the current version still allows."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    commit = f"SELECT outcome FROM {_IT_ROLE_SCHEMA}.commit_cas('t', 'a1', 'w', 1, 'h', 'k', {_NO_EPOCH})"
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        _own_role_store(cur, 2)
        _seed_role_artifact(cur)
        cur.execute(f"GRANT USAGE ON SCHEMA {_IT_ROLE_SCHEMA} TO {_IT_OTHER}")
        cur.execute(f"GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA {_IT_ROLE_SCHEMA} TO {_IT_OTHER}")
        cur.execute(_upgrade_script(_IT_ROLE_SCHEMA, _IT_APP))
        cur.execute(f"SET ROLE {_IT_OTHER}")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            cur.execute(commit)

        cur.execute(f"SET ROLE {_IT_OWNER}")
        cur.execute(_upgrade_script(_IT_ROLE_SCHEMA, _IT_OTHER))
        for role, answer in ((_IT_OTHER, "win"), (_IT_APP, "version_mismatch")):
            cur.execute(f"SET ROLE {role}")
            cur.execute(commit)
            assert cur.fetchone() == (answer,), role


# The calls by which a coordinator of an earlier version moves a version, as its
# binding sends them. v0.18.0 sends all but the last.
_COMMITS_BEFORE_VERSION_5 = {
    "commit_cas": ("commit_cas(%s, %s, 'w', 1, 'h', 'k', NULL)", 1),
    "commit_cas_if_basis": ("commit_cas_if_basis(%s, %s, 'w', 1, 'h', 'k', NULL, %s, ARRAY[1]::bigint[])", 2),
    "commit_all": ("commit_all(%s, 'w', %s, ARRAY[1]::bigint[], ARRAY['h'], ARRAY[NULL]::bigint[], ARRAY['k'])", 0),
    "set_artifact_and_content": ("set_artifact_and_content(%s, %s, NULL, 'x', 2, 'h', NULL, 'w', 'k')", 1),
    "commit_held": ("commit_held(%s, %s, 'h', 'h', 1, 'h', NULL, 'k')", 1),
}


@pytest.mark.real_substrate
@pytest.mark.parametrize("start", [2, 4], ids=lambda version: f"from-version-{version}")
def test_a_commit_as_an_earlier_version_sends_it_lands_nothing_after_the_upgrade(pg_dsn, start: int) -> None:
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    _apply(pg_dsn, _kept_script(start, _IT_SCHEMA))
    sent = {name: call for name, call in _COMMITS_BEFORE_VERSION_5.items() if name != "commit_held" or start >= 4}
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        _seed_artifact(cur, _TENANT_A, "a1")
        _seed_state(cur, _TENANT_A, "a1", ("h", "EXCLUSIVE", 0))

        def answer(call: str, listed: int) -> str:
            params = {0: (["a1"],), 1: ("a1",), 2: ("a1", ["a1"])}[listed]
            cur.execute(f"SELECT outcome FROM {_IT_SCHEMA}.{call}", (_TENANT_A, *params))
            return cur.fetchone()[0]

        for name, (call, listed) in sent.items():
            with conn.transaction(force_rollback=True):
                if name != "commit_held":
                    cur.execute(f"DELETE FROM {_IT_SCHEMA}.agent_states WHERE tenant_id = %s", (_TENANT_A,))
                assert answer(call, listed) == "win", name

        cur.execute(_upgrade_script())
        before = _schema_rows(cur, _IT_SCHEMA)
        for name, (call, listed) in sent.items():
            with pytest.raises(psycopg.errors.UndefinedFunction):
                answer(call, listed)
        assert _schema_rows(cur, _IT_SCHEMA) == before


@pytest.mark.real_substrate
@_from_each_start
def test_the_upgrade_runs_for_the_owner_when_no_other_role_is_granted(pg_dsn, start: int) -> None:
    """A store whose owner is also the coordinator's role grants its functions
    to nobody else, and moves by the script rendered for the owner."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        if not _create_test_roles(cur):
            pytest.fail("cannot tell: the DSN may not create the test roles")
        cur.execute(f"SET ROLE {_IT_OWNER}")
        cur.execute(_kept_script(start, _IT_ROLE_SCHEMA))
        cur.execute(_upgrade_script(_IT_ROLE_SCHEMA))
        assert _schema_version(cur, _IT_ROLE_SCHEMA) == provisioning.SCHEMA_VERSION


@pytest.mark.real_substrate
def test_the_upgrade_refuses_a_role_that_only_reaches_the_grant_another_way(pg_dsn) -> None:
    """A superuser may call any function and a member inherits its role's
    grants, but neither is the role the store's functions are granted to."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute("SELECT rolname FROM pg_roles WHERE rolname = session_user AND rolsuper")
        superuser = cur.fetchone()
        if superuser is None:
            pytest.fail("cannot tell: the DSN's user is not a superuser")
        _own_role_store(cur, 1)
        cur.execute("RESET ROLE")
        cur.execute(f"GRANT {_IT_APP} TO {_IT_OTHER}")
        granted = _signature_of("register_artifact", _IT_ROLE_SCHEMA)
        for role in (superuser[0], _IT_OTHER):
            cur.execute("SELECT has_function_privilege(%s, %s, 'EXECUTE')", (role, granted))
            assert cur.fetchone() == (True,), role
            cur.execute(f"SET ROLE {_IT_OWNER}")
            _assert_upgrade_refused(cur, _upgrade_script(_IT_ROLE_SCHEMA, role), f"role {role} holds no EXECUTE of its own")
            cur.execute("RESET ROLE")


@pytest.mark.real_substrate
@_from_each_start
def test_the_upgrade_runs_as_the_schema_owner_and_refuses_any_other_role(pg_dsn, start: int) -> None:
    """Under SET ROLE to the non-superuser owner, the new objects belong to
    that owner and every function grants EXECUTE as provisioning grants it,
    with the new tables unreadable and every other refusal as on a store
    provisioned fresh. A role that does not own the schema, a superuser
    included, is refused before any change."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        _own_role_store(cur, start)
        upgrade = _upgrade_script(_IT_ROLE_SCHEMA, _IT_APP)
        for intruder in (f"SET ROLE {_IT_OTHER}", "RESET ROLE"):
            cur.execute("RESET ROLE")
            cur.execute(intruder)
            _assert_upgrade_refused(cur, upgrade, f"only the owner of schema {_IT_ROLE_SCHEMA} may upgrade it")

        cur.execute(f"SET ROLE {_IT_OWNER}")
        cur.execute(upgrade)
        cur.execute("RESET ROLE")
        for signature in _signatures(_IT_ROLE_SCHEMA):
            cur.execute(
                "SELECT p.proowner::regrole::text, ARRAY(SELECT DISTINCT a.grantee::regrole::text "
                "FROM aclexplode(p.proacl) a ORDER BY 1) FROM pg_proc p WHERE p.oid = %s::regprocedure",
                (signature,),
            )
            granted = [_IT_OWNER] if signature in _owner_only(_IT_ROLE_SCHEMA) else sorted((_IT_OWNER, _IT_APP))
            assert cur.fetchone() == (_IT_OWNER, granted), signature
        for table in ("effect_records", "forgotten_agents", "coordinator_epochs", "epoch_advances"):
            cur.execute(
                "SELECT relowner::regrole::text, relacl, has_table_privilege(%s, oid, 'SELECT') "
                "FROM pg_class WHERE oid = %s::regclass",
                (_IT_APP, f"{_IT_ROLE_SCHEMA}.{table}"),
            )
            assert cur.fetchone() == (_IT_OWNER, None, False), table
        cur.execute(f"SET ROLE {_IT_OWNER}")
        _seed_role_artifact(cur)
        cur.execute("RESET ROLE")
        _assert_role_boundaries(cur, _IT_ROLE_SCHEMA)


# Names the scripts use without a schema, each also defined in the test schema
# with the argument types a call passes. Each raises when it runs.
_SAME_NAMES = f"""
CREATE SCHEMA {_IT_SCHEMA};
GRANT USAGE ON SCHEMA {_IT_SCHEMA} TO PUBLIC;
CREATE FUNCTION {_IT_SCHEMA}.next_name(text[], name) RETURNS text[] LANGUAGE plpgsql
    AS $$ BEGIN RAISE EXCEPTION 'test schema: array_agg ran'; END $$;
CREATE AGGREGATE {_IT_SCHEMA}.array_agg(name) (SFUNC = {_IT_SCHEMA}.next_name, STYPE = text[], INITCOND = '{{}}');
CREATE FUNCTION {_IT_SCHEMA}.cardinality(text[]) RETURNS integer LANGUAGE plpgsql
    AS $$ BEGIN RAISE EXCEPTION 'test schema: cardinality ran'; END $$;
CREATE FUNCTION {_IT_SCHEMA}.joined(text, oid) RETURNS text LANGUAGE plpgsql
    AS $$ BEGIN RAISE EXCEPTION 'test schema: || ran'; END $$;
CREATE OPERATOR {_IT_SCHEMA}.|| (LEFTARG = text, RIGHTARG = oid, FUNCTION = {_IT_SCHEMA}.joined);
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
@pytest.mark.parametrize("start", [None, *_STARTS], ids=lambda start: f"from-version-{start}" if start else "provisioning")
def test_the_scripts_names_resolve_in_pg_catalog_whatever_the_sessions_path(pg_dsn, start: int | None) -> None:
    """A name a script leaves without a schema is the built-in, also when the
    session's path reaches another object of that name, and the session keeps
    its path."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(_SAME_NAMES)
        if start is None:
            script = provisioning.render_provisioning_sql(_IT_ROLE_SCHEMA, _IT_APP)
            assert _create_test_roles(cur), "cannot tell: the DSN may not create the test roles"
            cur.execute(f"SET ROLE {_IT_OWNER}")
        else:
            script = _upgrade_script(_IT_ROLE_SCHEMA, _IT_APP)
            _own_role_store(cur, start)
        cur.execute(f'SET search_path = "$user", {_IT_SCHEMA}, public')
        with pytest.raises(psycopg.errors.RaiseException, match="test schema: array_agg ran"):
            cur.execute("SELECT array_agg(rolname) FROM pg_roles")

        cur.execute(script)

        assert _schema_version(cur, _IT_ROLE_SCHEMA) == provisioning.SCHEMA_VERSION
        assert _references_to_the_test_schema(cur) == []
        cur.execute("SHOW search_path")
        assert cur.fetchone() == (f'"$user", {_IT_SCHEMA}, public',)


@pytest.mark.real_substrate
def test_the_upgrade_leaves_a_grant_on_an_older_object_alone(pg_dsn) -> None:
    """A SELECT the owner gave a monitoring role on a table the store already
    had neither stops the upgrade nor is taken away by it."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        _own_role_store(cur, 1)
        cur.execute(f"GRANT SELECT ON {_IT_ROLE_SCHEMA}.artifacts TO {_IT_OTHER}")
        cur.execute(_upgrade_script(_IT_ROLE_SCHEMA, _IT_APP))
        cur.execute(f"SELECT has_table_privilege(%s, '{_IT_ROLE_SCHEMA}.artifacts', 'SELECT')", (_IT_OTHER,))
        assert cur.fetchone() == (True,)
        assert _schema_version(cur, _IT_ROLE_SCHEMA) == provisioning.SCHEMA_VERSION


# The table and the function first by name among those an upgrade creates in a
# store at each earlier version, which are the ones its refusal names. From
# version 4 it creates no table.
_CREATED = {
    1: ("coordinator_epochs", "acquire_write"),
    2: ("coordinator_epochs", "acquire_write"),
    3: ("coordinator_epochs", "acquire_write"),
    4: (None, "cancel_commit"),
}
_WIDENED = {
    "select-on-tables": ("SELECT ON TABLES", _IT_OTHER),
    "select-to-the-role": ("SELECT ON TABLES", _IT_APP),
    "execute-on-functions": ("EXECUTE ON FUNCTIONS", _IT_OTHER),
}


@pytest.mark.real_substrate
@pytest.mark.parametrize(
    ("start", "privilege", "grantee"),
    [
        pytest.param(start, *widened, id=f"{case}-from-version-{start}")
        for start, (table, _) in _CREATED.items()
        for case, widened in _WIDENED.items()
        if table is not None or widened[0] != "SELECT ON TABLES"
    ],
)
def test_the_upgrade_refuses_a_default_privilege_that_widens_the_new_objects(
    pg_dsn, start: int, privilege: str, grantee: str
) -> None:
    """A default privilege the owner added after provisioning would grant a
    new table to any role, the coordinator role included, or a new function
    to a third role; the upgrade refuses and leaves the store as it was."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    table, function = _CREATED[start]
    message = {
        "SELECT ON TABLES": f"{table} of schema {_IT_ROLE_SCHEMA} grants SELECT to {grantee}",
        "EXECUTE ON FUNCTIONS": f"{function} of schema {_IT_ROLE_SCHEMA} grants EXECUTE to {grantee}",
    }[privilege]
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        _own_role_store(cur, start)
        cur.execute(f"ALTER DEFAULT PRIVILEGES IN SCHEMA {_IT_ROLE_SCHEMA} GRANT {privilege} TO {grantee}")
        _assert_upgrade_refused(cur, _upgrade_script(_IT_ROLE_SCHEMA, _IT_APP), message)


@pytest.mark.real_substrate
@pytest.mark.parametrize("lost", ["before-the-upgrade", "to-a-step-of-the-upgrade"])
def test_the_upgrade_refuses_a_default_privilege_on_a_function_it_creates_again(pg_dsn, monkeypatch, lost: str) -> None:
    """A function the store had lost, or one a step drops because its header
    changed, is a new object when the upgrade creates it again, so a default
    privilege reaches it too. Without that privilege it comes back granted as
    provisioning grants it."""
    import psycopg  # noqa: PLC0415 - the live half needs the extra

    dropped = "forget_agent(text, text)"
    with psycopg.connect(pg_dsn, autocommit=True) as conn, conn.cursor() as cur:
        _own_role_store(cur, provisioning.SCHEMA_VERSION)
        if lost == "before-the-upgrade":
            cur.execute(f"DROP FUNCTION {_IT_ROLE_SCHEMA}.{dropped}")
        else:
            _with_an_extra_step(monkeypatch, _upgrade_steps.UpgradeStep(version=99, dropped=(dropped,)))
        privilege = f"EXECUTE ON FUNCTIONS TO {_IT_OTHER}"
        cur.execute(f"ALTER DEFAULT PRIVILEGES IN SCHEMA {_IT_ROLE_SCHEMA} GRANT {privilege}")
        upgrade = _upgrade_script(_IT_ROLE_SCHEMA, _IT_APP)
        _assert_upgrade_refused(cur, upgrade, f"forget_agent of schema {_IT_ROLE_SCHEMA} grants EXECUTE to {_IT_OTHER}")

        revoked = privilege.replace(" TO ", " FROM ")
        cur.execute(f"ALTER DEFAULT PRIVILEGES IN SCHEMA {_IT_ROLE_SCHEMA} REVOKE {revoked}")
        cur.execute(upgrade)
        cur.execute(
            "SELECT ARRAY(SELECT a.grantee::regrole::text FROM aclexplode(p.proacl) a ORDER BY 1) FROM pg_proc p "
            "WHERE p.oid = %s::regprocedure",
            (f"{_IT_ROLE_SCHEMA}.{dropped}",),
        )
        assert cur.fetchone() == (sorted((_IT_OWNER, _IT_APP)),)
