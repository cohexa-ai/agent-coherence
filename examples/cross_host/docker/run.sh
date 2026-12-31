#!/usr/bin/env bash
# Genuine cross-container demo (both scenarios): a coordinator and a client in two
# containers (separate network namespaces) on a private-range bridge, and the
# coordinator's store in a third. Exits with the client's code (0 = stale write
# denied then recovered).
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
# Clean slate: drop the volumes an interrupted prior run left, so the client never
# reads a stale server.pid / port from a dead coordinator.
docker compose down -v >/dev/null 2>&1 || true
docker compose up --build --abort-on-container-exit --exit-code-from client
code=$?
docker compose down -v >/dev/null 2>&1 || true
exit "$code"
