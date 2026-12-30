# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The coordinator-epoch family of the provisioning script: one number per
tenant, which only rises, the record of each advance, and the three functions
that start, read and advance it.

It is not an artifact's owner generation, which other families call an epoch
too: this number is the tenant's. A commit that names it, or needs it, compares
it (:func:`._vocab._epoch_check`), no artifact call moves it, and an advance
moves nothing else."""

from __future__ import annotations

from ccs.coordinator.postgres._vocab import (
    _EPOCH_LOCK_KEY_SQL,
    EPOCH_REASON_MAX_CHARS,
    _format_functions,
    _format_tables,
)

_EPOCH_TABLES_DDL = """\
-- The coordinator epoch: one number per tenant, which only rises. A
-- coordinator's first bind to a tenant writes the row, and advance_epoch alone
-- moves it. No foreign key: the number is the tenant's, not an artifact's. The
-- calling role cannot read this table.
CREATE TABLE IF NOT EXISTS {sch}.coordinator_epochs (
    tenant_id text NOT NULL,
    epoch     bigint NOT NULL,
    PRIMARY KEY (tenant_id),
    CHECK (tenant_id <> '{sentinel_tenant}'),
    CHECK (epoch > 0)
);

-- Coordinator epoch advances: for each one the number it set, the reason its
-- caller gave, the login that called and the store's clock. A row is never
-- changed and never removed. The calling role cannot read this table.
CREATE TABLE IF NOT EXISTS {sch}.epoch_advances (
    tenant_id   text NOT NULL,
    epoch       bigint NOT NULL,
    reason      text NOT NULL,
    advanced_by text NOT NULL,
    advanced_at bigint NOT NULL,
    PRIMARY KEY (tenant_id, epoch),
    CHECK (tenant_id <> '{sentinel_tenant}'),
    CHECK (reason ~ '[^[:space:]]' AND char_length(reason) <= {reason_max_chars})
);"""

_EPOCH_FUNCTIONS_DDL = """\
-- The tenant's coordinator epoch, written at the store's clock in whole
-- seconds when the tenant has none, so a store provisioned again starts above
-- the numbers the one before it gave out, once this clock is past the last of
-- them. It is not if it was set back, if it runs behind the clock that gave
-- them out, or if the number had been advanced more often than once a second.
-- Of two first calls one writes, and both return its number. The read comes
-- first: an insert that meets the row would wait for an advance in flight.
CREATE FUNCTION {sch}.start_epoch(
    p_tenant_id text
)
RETURNS bigint
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM coordinator_epochs e WHERE e.tenant_id = p_tenant_id) THEN
        INSERT INTO coordinator_epochs (tenant_id, epoch) VALUES (p_tenant_id, {store_clock})
            ON CONFLICT (tenant_id) DO NOTHING;
    END IF;
    RETURN current_epoch(p_tenant_id);
END;
$ccs$;

-- The tenant's coordinator epoch, as last committed: a read never waits for an
-- advance in flight. A tenant with no number is refused, since no number
-- would be true of it.
CREATE FUNCTION {sch}.current_epoch(
    p_tenant_id text
)
RETURNS bigint
LANGUAGE plpgsql
STABLE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_epoch bigint;
BEGIN
    SELECT e.epoch INTO v_epoch FROM coordinator_epochs e WHERE e.tenant_id = p_tenant_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: the tenant has no coordinator epoch'
            USING ERRCODE = '{missing_epoch}';
    END IF;
    RETURN v_epoch;
END;
$ccs$;

-- Advance the tenant's coordinator epoch and record why, in one step. The new
-- number is one above the last or the store's clock, whichever is higher. So it
-- always rises, two advances never return one number, and the first advance of
-- a store restored from a dump is above every number given out since that
-- dump, on the condition start_epoch names. First it takes the tenant's epoch
-- lock alone, to the end of the transaction. So it waits for every commit that
-- has compared the number and is still open, and such a commit that comes after
-- waits and then compares the new one: no commit lands after an advance it did
-- not see. Of two advances the second waits and, once the first has committed,
-- works from its number and reads the clock again. It takes no lock but that
-- and the row, and changes nothing else. It commits with synchronous_commit on,
-- whatever the session asks for. The login is session_user: in here
-- current_user is the owner.
CREATE FUNCTION {sch}.advance_epoch(
    p_tenant_id text,
    p_reason text
)
RETURNS bigint
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
DECLARE
    v_epoch bigint;
BEGIN
    PERFORM set_config('synchronous_commit', 'on', true);
    PERFORM pg_advisory_xact_lock({epoch_lock_key});
    UPDATE coordinator_epochs e SET epoch = greatest(e.epoch + 1, {store_clock})
        WHERE e.tenant_id = p_tenant_id
        RETURNING e.epoch INTO v_epoch;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'ccs: the tenant has no coordinator epoch to advance'
            USING ERRCODE = '{missing_epoch}';
    END IF;
    INSERT INTO epoch_advances (tenant_id, epoch, reason, advanced_by, advanced_at)
        VALUES (p_tenant_id, v_epoch, p_reason, session_user, {store_clock});
    RETURN v_epoch;
END;
$ccs$;"""


def render_epoch_tables(sch: str) -> str:
    """The number each tenant has, and the record of every advance."""
    return _format_tables(_EPOCH_TABLES_DDL, sch, reason_max_chars=EPOCH_REASON_MAX_CHARS)


def render_epoch_functions(sch: str) -> str:
    """The calls that start, read and advance a tenant's number."""
    return _format_functions(_EPOCH_FUNCTIONS_DDL, sch, epoch_lock_key=_EPOCH_LOCK_KEY_SQL.format(sch=sch))
