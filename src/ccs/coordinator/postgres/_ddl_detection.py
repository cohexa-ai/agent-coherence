# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The foreign-write detection family of the provisioning script: the
detector's counts and edge per artifact, the interval each of its runs
observed, its notes of runs with nothing to watch, and the functions that
record and clear them. No table refers to an artifact, so a removal leaves
them all."""

from __future__ import annotations

from ccs.coordinator.postgres._vocab import FOREIGN_WRITE_COLUMNS, _format_functions, _format_tables, _indented

_DETECTION_TABLES_DDL = """\
-- The detector's count of each outcome per artifact, and the artifact's
-- edge: the disk hash and outcome it last counted there, which suppress a
-- repeat until the edge is cleared. One row per artifact, so every
-- coordinator on a tenant shares one edge per artifact. No foreign key: an
-- artifact id the tenant does not hold is counted too, and a removal leaves
-- the row.
CREATE TABLE {sch}.foreign_write_counters (
    tenant_id            text NOT NULL,
    artifact_id          text NOT NULL,
    foreign_count        bigint NOT NULL DEFAULT 0,
    mediated_count       bigint NOT NULL DEFAULT 0,
    lag_suppressed_count bigint NOT NULL DEFAULT 0,
    last_counted_hash    text NOT NULL,
    last_counted_outcome text NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, artifact_id),
    CHECK (tenant_id <> '{sentinel_tenant}')
);

-- One row per detector run: the interval it observed, in the caller's clock
-- (the host's wall clock), never the server's, how many ticks it saw and the
-- most artifacts one of them covered. Each registry mints its own run id, so
-- each coordinator writes its own runs, and a read lists every
-- coordinator's runs on the tenant.
CREATE TABLE {sch}.foreign_write_observations (
    tenant_id       text NOT NULL,
    run_id          text NOT NULL,
    first_tick_unix double precision NOT NULL,
    last_tick_unix  double precision NOT NULL,
    tick_count      bigint NOT NULL DEFAULT 0,
    covered_count   bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, run_id),
    CHECK (tenant_id <> '{sentinel_tenant}')
);

-- One row per detector run that found nothing it could ever watch: why, and
-- when, in the caller's clock. The calling role may read the three detection
-- tables: they hold no secret, and every read names its tenant.
CREATE TABLE {sch}.foreign_write_uncoverable (
    tenant_id        text NOT NULL,
    run_id           text NOT NULL,
    reason           text NOT NULL,
    observed_at_unix double precision NOT NULL,
    PRIMARY KEY (tenant_id, run_id),
    CHECK (tenant_id <> '{sentinel_tenant}')
);"""

_DETECTION_FUNCTIONS_DDL = """\
-- Record one tick of the detector's run p_run_id at p_now, the caller's
-- clock: the first tick opens the run's interval, and a later one extends it
-- to p_now and counts one more. The run keeps the most artifacts any of its
-- ticks covered. A missing argument is refused before anything is written.
CREATE FUNCTION {sch}.record_detection_tick(
    p_tenant_id text,
    p_run_id text,
    p_now double precision,
    p_covered_count bigint
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    IF p_run_id IS NULL OR p_now IS NULL OR p_covered_count IS NULL THEN
        RAISE EXCEPTION 'ccs: no run, time or covered count for a detection tick'
            USING ERRCODE = '{null_comparand}';
    END IF;
    INSERT INTO foreign_write_observations AS o
            (tenant_id, run_id, first_tick_unix, last_tick_unix, tick_count, covered_count)
        VALUES (p_tenant_id, p_run_id, p_now, p_now, 1, p_covered_count)
        ON CONFLICT (tenant_id, run_id) DO UPDATE SET
            last_tick_unix = excluded.last_tick_unix,
            tick_count = o.tick_count + 1,
            covered_count = greatest(o.covered_count, excluded.covered_count);
END;
$ccs$;

-- Note that the detector's run p_run_id found nothing it could ever watch,
-- for p_reason, at p_observed_at in the caller's clock. A second note on the
-- same run replaces the first. A missing argument is refused before anything
-- is written.
CREATE FUNCTION {sch}.record_detection_uncoverable(
    p_tenant_id text,
    p_run_id text,
    p_reason text,
    p_observed_at double precision
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    IF p_run_id IS NULL OR p_reason IS NULL OR p_observed_at IS NULL THEN
        RAISE EXCEPTION 'ccs: no run, reason or time for an uncoverable note'
            USING ERRCODE = '{null_comparand}';
    END IF;
    INSERT INTO foreign_write_uncoverable AS u (tenant_id, run_id, reason, observed_at_unix)
        VALUES (p_tenant_id, p_run_id, p_reason, p_observed_at)
        ON CONFLICT (tenant_id, run_id) DO UPDATE
            SET reason = excluded.reason, observed_at_unix = excluded.observed_at_unix;
END;
$ccs$;

-- Count one newly observed disk content of an artifact under p_outcome, and
-- return whether it was counted. The artifact's edge, the hash and outcome
-- last counted there, suppresses a repeat of the same pair: the repeat
-- changes nothing and returns false, so content that stays on disk is
-- counted once however many ticks see it. A record of the same pair from
-- another coordinator waits on the row and then finds it suppressed. Each
-- counter column takes 1 or 0 from a CASE over the fixed outcome words, so no
-- caller's text names a column, and an outcome outside them counts in none;
-- the binding refuses one before it calls. A missing argument is refused
-- before anything is written.
CREATE FUNCTION {sch}.record_foreign_write(
    p_tenant_id text,
    p_artifact_id text,
    p_outcome text,
    p_disk_hash text
)
RETURNS boolean
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    IF p_artifact_id IS NULL OR p_outcome IS NULL OR p_disk_hash IS NULL THEN
        RAISE EXCEPTION 'ccs: no artifact, outcome or disk hash for a foreign-write record'
            USING ERRCODE = '{null_comparand}';
    END IF;
    INSERT INTO foreign_write_counters AS c (
            tenant_id,
            artifact_id,
            {counter_columns},
            last_counted_hash,
            last_counted_outcome
        )
        VALUES (
            p_tenant_id,
            p_artifact_id,
            {counter_increments},
            p_disk_hash,
            p_outcome
        )
        ON CONFLICT (tenant_id, artifact_id) DO UPDATE SET
            {counter_sums},
            last_counted_hash = excluded.last_counted_hash,
            last_counted_outcome = excluded.last_counted_outcome
            WHERE c.last_counted_hash <> excluded.last_counted_hash
               OR c.last_counted_outcome <> excluded.last_counted_outcome;
    RETURN FOUND;
END;
$ccs$;

-- Clear the edge of each named artifact, so its next observed content counts
-- again; its counts stay as they are. An artifact with no row is skipped. A
-- missing list is refused before anything is written.
CREATE FUNCTION {sch}.clear_detection_edges(
    p_tenant_id text,
    p_artifact_ids text[]
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY DEFINER
SET search_path = {sch}, pg_temp
AS $ccs$
BEGIN
    IF p_artifact_ids IS NULL THEN
        RAISE EXCEPTION 'ccs: no artifacts to clear the detection edges of'
            USING ERRCODE = '{null_comparand}';
    END IF;
    UPDATE foreign_write_counters c SET last_counted_hash = '', last_counted_outcome = ''
        WHERE c.tenant_id = p_tenant_id AND c.artifact_id = ANY (p_artifact_ids);
END;
$ccs$;"""


def _counter_fragments() -> dict[str, str]:
    """The record function's counter columns, the 1-or-0 CASE each takes from
    the outcome, and each column's sum on a repeat, all named through
    :data:`FOREIGN_WRITE_COLUMNS` in one order."""
    pairs = FOREIGN_WRITE_COLUMNS.items()
    increments = ",\n".join(f"CASE p_outcome WHEN '{outcome}' THEN 1 ELSE 0 END" for outcome, _ in pairs)
    sums = ",\n".join(f"{column} = c.{column} + excluded.{column}" for _, column in pairs)
    return {
        "counter_columns": _indented(",\n".join(column for _, column in pairs), 12),
        "counter_increments": _indented(increments, 12),
        "counter_sums": _indented(sums, 12),
    }


def render_detection_tables(sch: str) -> str:
    return _format_tables(_DETECTION_TABLES_DDL, sch)


def render_detection_functions(sch: str) -> str:
    """The tick, the uncoverable note, the foreign-write record and the edge clear."""
    return _format_functions(_DETECTION_FUNCTIONS_DDL, sch, **_counter_fragments())
