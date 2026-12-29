#!/usr/bin/env bash
# Mint this run's certificates, hand the CA certificate to the client through
# the shared volume, then serve in place of this shell. The server's key stays
# in this container.
set -euo pipefail
address=$1

bash /app/examples/cross_host/mint_certs.sh /tls "$address"
install -m 0644 /tls/ca.pem /ca/ca.pem
# The worker, not the usual command: that one detaches it and exits, and this
# container with it.
exec python -m ccs.cli.coherence_coordinator --_daemonized \
  --root /coord --bind-host "$address" --tls-cert /tls/server.pem --tls-key /tls/server.key
