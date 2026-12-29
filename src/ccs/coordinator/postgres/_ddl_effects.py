# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The effect-record family of the provisioning script: one row per effect key
in a tenant, in a table the calling role cannot read, and the functions that
read a record, read the rows a basis names, admit a begin and settle a record.

Every statement here is idempotent: the table is created only when missing and
each function is created or replaced in place, which keeps its owner and its
grants. An upgrade creates or replaces these same functions, but an older store
gets the table from the step to version 2, as that version shipped it
(:mod:`._upgrade_steps`), so a change to the table needs a step of its own."""

from __future__ import annotations

from ccs.coordinator.postgres._vocab import SENTINEL_TENANT_ID, _format_functions, _format_tables, _sql_quoted
from ccs.core.types import EFFECT_SETTLED_STATES, EFFECT_STATE_UNKNOWN

_DIGEST_RE = "^[0-9a-f]{64}$"
_IDENTITY_RE = "^[0-9a-f]{32}$"
_NOT_FINITE = "('NaN', 'Infinity', '-Infinity')"

_EFFECT_TABLES_DDL = """\
-- Effect records: the intent to run an effect named by a caller's key, then
-- the outcome reconciled for it. A key with no row was never begun; a row is
-- never deleted, and once settled it never changes. Only digests are kept,
-- never a payload or evidence body. The basis is the canonical text every
-- registry stores, never jsonb, so its bytes and digest match theirs. No
-- foreign key: a record outlives the artifacts its basis names. The calling
-- role cannot read this table; a record comes back only from the functions
-- below, by naming its key, and nothing here lists keys.
CREATE TABLE IF NOT EXISTS {sch}.effect_records (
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
    CHECK (tenant_id <> '{sentinel_tenant}'),
    CHECK (key_sha256 ~ '{digest_re}'),
    CHECK (payload_digest ~ '{digest_re}'),
    CHECK (basis_digest ~ '{digest_re}'),
    CHECK (evidence_digest ~ '{digest_re}'),
    CHECK (owner ~ '{identity_re}'),
    CHECK (settled_by ~ '{identity_re}'),
    CHECK (state IN {stored_states}),
    CHECK (begun_at NOT IN {not_finite}),
    CHECK (settled_at NOT IN {not_finite}),
    CHECK (state <> '{unknown}' OR num_nulls(settled_at, settled_by, evidence_digest) = 3),
    CHECK (state = '{unknown}' OR num_nulls(settled_at, settled_by, evidence_digest) = 0)
);"""

_EFFECT_FUNCTIONS_DDL = """\
-- The record for one key, or no row for a key never begun.
CREATE OR REPLACE FUNCTION {sch}.effect_read(
    p_tenant_id text,
    p_key text
)
RETURNS TABLE (key text, payload_digest text, state text, owner text, basis text,
               begun_at double precision, settled_at double precision, settled_by text,
               evidence_digest text)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
    SELECT e.key, e.payload_digest, e.state, e.owner, e.basis, e.begun_at, e.settled_at, e.settled_by,
           e.evidence_digest
        FROM effect_records e WHERE e.tenant_id = p_tenant_id AND e.key = p_key
$ccs$;

-- What a begin decides its basis on: every row whose id or name is asked,
-- with its version and owner generation, in id order. The binding decides
-- from this document and the begin below reads it again under the rows'
-- anchors, so any change in between makes the binding decide again.
CREATE OR REPLACE FUNCTION {sch}.effect_basis_view(
    p_tenant_id text,
    p_artifact_ids text[],
    p_names text[]
)
RETURNS jsonb
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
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
CREATE OR REPLACE FUNCTION {sch}.effect_begin_apply(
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
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    IF p_tenant_id IS NULL OR p_tenant_id = '{sentinel_tenant}'
       OR p_key IS NULL OR p_key_sha256 IS NULL OR p_payload_digest IS NULL OR p_owner IS NULL
       OR p_basis IS NULL OR p_basis_digest IS NULL OR p_begun_at IS NULL OR p_artifact_ids IS NULL
       OR p_names IS NULL OR p_seen IS NULL
       OR p_key_sha256 !~ '{digest_re}' OR p_payload_digest !~ '{digest_re}' OR p_basis_digest !~ '{digest_re}'
       OR p_owner !~ '{identity_re}' OR p_begun_at IN {not_finite} THEN
        RAISE EXCEPTION 'ccs: an effect begin input is missing or malformed'
            USING ERRCODE = '{effect_input_invalid}';
    END IF;
    PERFORM 1 FROM (
        SELECT n.artifact_id FROM anchor n
        WHERE n.tenant_id = p_tenant_id
          AND n.artifact_id IN (SELECT s->>'artifact_id' FROM jsonb_array_elements(p_seen) s)
        ORDER BY n.artifact_id COLLATE "C"
        FOR UPDATE
    ) locked;
    IF EXISTS (SELECT 1 FROM effect_records e WHERE e.tenant_id = p_tenant_id AND e.key = p_key) THEN
        outcome := '{recorded}'; RETURN;
    END IF;
    IF effect_basis_view(p_tenant_id, p_artifact_ids, p_names) IS DISTINCT FROM p_seen THEN
        outcome := '{moved}'; RETURN;
    END IF;
    PERFORM set_config('synchronous_commit', 'on', true);
    INSERT INTO effect_records (tenant_id, key, key_sha256, payload_digest, state, owner, basis, basis_digest,
                                begun_at)
        VALUES (p_tenant_id, p_key, p_key_sha256, p_payload_digest, '{unknown}', p_owner, p_basis,
                p_basis_digest, p_begun_at)
        ON CONFLICT (tenant_id, key) DO NOTHING;
    IF NOT FOUND THEN
        outcome := '{recorded}'; RETURN;
    END IF;
    outcome := '{admitted}';
    durable := current_setting('synchronous_commit') <> 'off' AND current_setting('fsync') = 'on';
END;
$ccs$;

-- Settle a record the binding decided may be settled, fenced on it still
-- being unknown, with the commit pinned durable. Returns whether this call
-- settled it; false says another settle came first, and nothing changed. A
-- missing or malformed input, the store's reserved tenant included, or a state
-- a settle may not record, is refused before anything is written.
CREATE OR REPLACE FUNCTION {sch}.effect_settle_apply(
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
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    IF p_tenant_id IS NULL OR p_tenant_id = '{sentinel_tenant}'
       OR p_key IS NULL OR p_state IS NULL OR p_settled_at IS NULL OR p_settled_by IS NULL
       OR p_evidence_digest IS NULL
       OR p_state NOT IN {settled_states} OR p_settled_by !~ '{identity_re}'
       OR p_evidence_digest !~ '{digest_re}' OR p_settled_at IN {not_finite} THEN
        RAISE EXCEPTION 'ccs: an effect settle input is missing or malformed'
            USING ERRCODE = '{effect_input_invalid}';
    END IF;
    PERFORM set_config('synchronous_commit', 'on', true);
    UPDATE effect_records e
        SET state = p_state, settled_at = p_settled_at, settled_by = p_settled_by,
            evidence_digest = p_evidence_digest
        WHERE e.tenant_id = p_tenant_id AND e.key = p_key AND e.state = '{unknown}';
    RETURN FOUND;
END;
$ccs$;"""

_EFFECT_FRAGMENTS = {
    "digest_re": _DIGEST_RE,
    "identity_re": _IDENTITY_RE,
    "not_finite": _NOT_FINITE,
    "unknown": EFFECT_STATE_UNKNOWN,
    "stored_states": _sql_quoted(sorted({EFFECT_STATE_UNKNOWN, *EFFECT_SETTLED_STATES})),
    "settled_states": _sql_quoted(sorted(EFFECT_SETTLED_STATES)),
}


def render_effect_tables(sch: str) -> str:
    """The effect-record table, created only when missing."""
    return _format_tables(_EFFECT_TABLES_DDL, sch, **_EFFECT_FRAGMENTS)


def render_effect_functions(sch: str) -> str:
    """The effect-record functions, each created or replaced in place."""
    return _format_functions(_EFFECT_FUNCTIONS_DDL, sch, sentinel_tenant=SENTINEL_TENANT_ID, **_EFFECT_FRAGMENTS)
