# The demo's two images: the coordinator and its client, and the store.
FROM python:3.11-slim AS demo

RUN pip install --no-cache-dir "pyyaml>=6.0" "psycopg[binary]>=3.1"

COPY src /app/src
COPY examples /app/examples

ENV PYTHONPATH=/app/src
# Cross-host mode is opt-in; the demo containers set it here.
ENV CCS_REMOTE_COORDINATOR=1
WORKDIR /app

RUN python -c 'from ccs.coordinator.postgres.provisioning import render_provisioning_sql; print(render_provisioning_sql("ccs", "ccs_app"))' > /provision.sql

# A Postgres that provisions the coordinator's schema when it first starts.
FROM postgres:17 AS store

COPY --from=demo /provision.sql /provision.sql
COPY examples/cross_host/docker/provision_store.sh /docker-entrypoint-initdb.d/
