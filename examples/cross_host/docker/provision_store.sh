#!/usr/bin/env bash
# Sourced once by the Postgres image, on an empty data directory, and stopped by it
# at the first failure: the roles, then the schema as its owner, whole and in one
# transaction.
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" <<'SQL'
CREATE ROLE ccs_owner NOLOGIN;
GRANT CREATE ON DATABASE coherence TO ccs_owner;
CREATE ROLE ccs_app LOGIN;
SQL
psql -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
  --single-transaction -c 'SET ROLE ccs_owner' -f /provision.sql
