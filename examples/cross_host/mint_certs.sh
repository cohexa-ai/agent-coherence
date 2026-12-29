#!/usr/bin/env bash
# Mint a throwaway CA and a server certificate for one coordinator.
#
#   bash mint_certs.sh <directory> <ip-address> [<ip-address> ...]
#
# Writes ca.pem (give it to every client), server.pem and server.key (the
# coordinator's). The CA's own key is not kept, so a run makes a new CA too.
# For a demo: the certificates last 30 days, and nothing renews them.
set -euo pipefail
# openssl may create a key file with the caller's umask.
umask 077

if [ "$#" -lt 2 ]; then
  echo "usage: bash mint_certs.sh <directory> <ip-address> [<ip-address> ...]" >&2
  exit 2
fi
out=$1
shift
names=""
for address in "$@"; do
  # A client that connects to an address accepts only that address as a name.
  case "$address" in
    *[!0-9A-Fa-f.:]* | "") echo "mint_certs.sh: not an IP address: $address" >&2; exit 2 ;;
  esac
  names="${names:+$names,}IP:$address"
done

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
# One file per certificate, each with its own subject: LibreSSL ignores -subj
# beside a config that names one, and a certificate whose issuer is its own
# subject is self-signed.
write_config() {
  printf '%s\n' "[req]" "distinguished_name = name" "prompt = no" \
    "[name]" "CN = $2" "[extensions]" \
    "subjectKeyIdentifier = hash" "authorityKeyIdentifier = keyid:always" "${@:3}" > "$work/$1.cnf"
}
write_config ca "agent-coherence demo CA" \
  "basicConstraints = critical,CA:TRUE" "keyUsage = critical,keyCertSign,cRLSign"
write_config server "agent-coherence demo coordinator" \
  "basicConstraints = critical,CA:FALSE" "keyUsage = critical,digitalSignature,keyEncipherment" \
  "extendedKeyUsage = serverAuth" "subjectAltName = $names"

quietly() {
  "$@" 2> "$work/log" || { cat "$work/log" >&2; exit 1; }
}
quietly openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 30 \
  -config "$work/ca.cnf" -extensions extensions -keyout "$work/ca.key" -out "$work/ca.pem"
quietly openssl req -new -newkey rsa:2048 -nodes -sha256 \
  -config "$work/server.cnf" -keyout "$work/server.key" -out "$work/server.csr"
quietly openssl x509 -req -sha256 -days 30 -in "$work/server.csr" \
  -CA "$work/ca.pem" -CAkey "$work/ca.key" -set_serial "0x$(openssl rand -hex 8)" \
  -extfile "$work/server.cnf" -extensions extensions -out "$work/server.pem"

mkdir -p "$out"
install -m 0644 "$work/ca.pem" "$work/server.pem" "$out"
install -m 0600 "$work/server.key" "$out"
