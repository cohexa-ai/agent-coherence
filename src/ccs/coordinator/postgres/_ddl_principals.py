# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The caller-principal family of the provisioning script: the first principal
and mint nonce claimed for each identity in a tenant, in a table the calling
role cannot read, and the two functions that bind one and read one back by
naming its identity."""

from __future__ import annotations

from ccs.coordinator.postgres._vocab import _format_functions, _format_tables

_PRINCIPAL_TABLES_DDL = """\
-- Caller principals: the first principal and mint nonce claimed for each
-- identity in a tenant, never rebound and never deleted. No foreign key: an
-- identity is not an artifact, so a removal leaves its principal. The calling
-- role cannot read this table; a principal comes back only from the functions
-- below, by naming its identity, and nothing here lists identities.
CREATE TABLE {sch}.caller_principals (
    tenant_id  text NOT NULL,
    identity   text NOT NULL,
    principal  text NOT NULL,
    mint_nonce text NOT NULL,
    PRIMARY KEY (tenant_id, identity),
    CHECK (tenant_id <> '{sentinel_tenant}')
);"""

_PRINCIPAL_FUNCTIONS_DDL = """\
-- Bind a principal and its mint nonce to an identity on its first claim,
-- and return the pair bound to it, this claim's or an earlier one's. The
-- insert and the read are two statements: a claim that meets a concurrent
-- first claim's row waits for that claim to commit, and the read, a fresh
-- statement after the wait, sees the winner's pair. A single statement would
-- read from before the wait and find nothing. A missing identity, principal
-- or nonce is refused before anything is written.
CREATE FUNCTION {sch}.bind_caller_principal(
    p_tenant_id text,
    p_identity text,
    p_principal text,
    p_mint_nonce text,
    OUT bound_principal text,
    OUT bound_nonce text
)
RETURNS record
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    IF p_identity IS NULL OR p_principal IS NULL OR p_mint_nonce IS NULL THEN
        RAISE EXCEPTION 'ccs: no identity, principal or mint nonce to bind'
            USING ERRCODE = '{null_comparand}';
    END IF;
    INSERT INTO caller_principals (tenant_id, identity, principal, mint_nonce)
        VALUES (p_tenant_id, p_identity, p_principal, p_mint_nonce)
        ON CONFLICT (tenant_id, identity) DO NOTHING;
    SELECT c.principal, c.mint_nonce INTO bound_principal, bound_nonce
        FROM caller_principals c WHERE c.tenant_id = p_tenant_id AND c.identity = p_identity;
END;
$ccs$;

-- The principal bound to one identity, or NULL when none is.
CREATE FUNCTION {sch}.get_caller_principal(
    p_tenant_id text,
    p_identity text
)
RETURNS text
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
    SELECT c.principal FROM caller_principals c WHERE c.tenant_id = p_tenant_id AND c.identity = p_identity
$ccs$;"""


def render_principal_tables(sch: str) -> str:
    return _format_tables(_PRINCIPAL_TABLES_DDL, sch)


def render_principal_functions(sch: str) -> str:
    return _format_functions(_PRINCIPAL_FUNCTIONS_DDL, sch)
