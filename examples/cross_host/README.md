# Remote coordinator demo — stale-write deny + effect ordering

Two clients coordinate **one** centralized coordinator over the network.

- **Scenario 1 — stale-write deny.** A stale write sent over the network is denied
  by the one coordinator's version-CAS, and the loser recovers via re-read + retry — no
  silent lost update.
- **Scenario 2 — effect ordering.** An effect gated on `config@vN` fires when the
  config is unchanged and is held when the config advanced under the agent —
  never fired on stale input.

**Honest scope (demo-grade).** Each limitation is named explicitly:

- **Single centralized coordinator.** A single point of failure, single-region —
  not distributed, replicated, or highly available.
- **Coordinator-version-only, not unmediated shared-filesystem coherence.** The
  shared artifact is **tracked** on the coordinator (so it is versioned) but
  **not strict** — the deny is the optimistic version-CAS; no strict
  read-enforcement is needed. The artifact is coordinated *through* the protocol,
  not by intercepting raw filesystem writes — catching a writer that **bypasses**
  the coordinator (e.g. a FUSE layer or kernel watcher) is out of scope
  (cooperative trust, not kernel enforcement).
- **Not cross-host fencing, partition tolerance, or durability/HA.** Durability
  is that of the one Postgres that keeps the coordinator's state; partition behavior
  is undefined.
- **One shared bearer secret, sent over https.** The coordinator proves itself
  with a certificate; a client proves itself with the secret alone, so everyone
  who holds it can act as any agent. Certificates are replaced by a restart.
  Single-user cooperative trust; no multi-tenant isolation.
- **Reduces, doesn't eliminate.** The gate only sees writes that go *through* the
  coordinator. An un-coordinated open, a write to a path the coordinator doesn't
  track, a value cached in another process, or a filesystem-level edit by a tool
  not party to the protocol — all invisible. It is best-effort point-in-time, not
  a lock; across hosts, network latency widens the window between version-check
  and effect.

All remote behavior is gated by `CCS_REMOTE_COORDINATOR`; the default
loopback path is unchanged.

## 1. Local smoke (any platform — proves the mechanism, not a host boundary)

```
python examples/cross_host/main.py
```

Spawns a loopback coordinator and runs both clients in one process. Exit `0` iff
Scenario 1's stale write was denied **and** recovery succeeded **and** Scenario
2's effect was held on a stale config. This proves the version-CAS deny +
recovery + effect gate; it does **not** cross a real host boundary.

### Negative control — the honest contract (`--baseline`)

```
python examples/cross_host/main.py --baseline
```

Runs the **negative control first** — the silent lost update and the stale effect
fire — *then* the with-coordination pass. Exit `0` iff **broken-must-lose AND
fixed-must-prevent**. The deny is *measured against its absence*, not asserted.
The baseline reproduces the classic un-coordinated, convention-only lost update —
a concrete failure this library prevents in the with-coordination pass.

## 2. Over a private network (Linux netns or two VMs)

The genuine non-loopback bind (and `verify_host`'s validated-bind branch) runs
**only** here. Beyond loopback the coordinator serves https with a certificate and
key you give it, and a client sends its bearer over nothing else. Host 1 below has
the private-range address 10.0.0.1.

**Host 1 — the store.** A coordinator beyond loopback keeps its state in Postgres, and
refuses to start on the default SQLite store. Install the driver
(`pip install "agent-coherence[coherent-row]"`) and
[provision a store](../../docs/guide.md#provisioning-the-store). The coordinator's root
has to be on a disk that folds no file names, so host 1 is a Linux machine.

**Host 1 — the certificates.** Mint a throwaway CA and a certificate that names the
address, in a directory outside the checkout, since one of the files is a private
key. Certificates from a CA of your own work the same way:

```
bash examples/cross_host/mint_certs.sh ~/coordinator-tls 10.0.0.1
```

**Host 1 — the coordinator**, bound to that address, with a directory of its own as
its root. Note the port it prints and the secret file,
`~/coordinator/.coherence/hook.secret`. It stops after 15 idle minutes; start it
again here, and give the client the new port:

```
mkdir -p ~/coordinator
export CCS_REMOTE_COORDINATOR=1
export CCS_REGISTRY_URL='postgresql://ccs_app@/coherence' CCS_REGISTRY_SCHEMA=ccs
export CCS_REMOTE_CA_FILE=~/coordinator-tls/ca.pem
agent-coherence-coordinator --root ~/coordinator --bind-host 10.0.0.1 \
  --tls-cert ~/coordinator-tls/server.pem --tls-key ~/coordinator-tls/server.key
```

**Host 2 — the demo client.** Copy two files to it over a confidential channel such
as `scp`: the secret file and `ca.pem`. The server's key stays on host 1.

```
export CCS_REMOTE_COORDINATOR=1
export CCS_REMOTE_HOST=10.0.0.1
export CCS_REMOTE_PORT=<port from host 1>
export CCS_REMOTE_SECRET_FILE=/path/to/hook.secret   # a regular file, one line of printable ASCII; never inline
export CCS_REMOTE_TLS=1                              # https, always verified
export CCS_REMOTE_CA_FILE=/path/to/ca.pem            # a regular file; no symlink or pipe; not group/world-writable
python examples/cross_host/main.py
```

The client connects (never spawning a local coordinator), tracks the two keys, runs
both clients (A and B), and exits `0` on a denied-then-recovered stale write. Without
`CCS_REMOTE_TLS=1` it refuses to send its bearer to a non-loopback host.

A certificate that does not verify means the bearer is never sent. The endpoint here
is an IP address, so the certificate must carry that address as a subject alternative
name (`IP:10.0.0.1`), not only a DNS name, and on Python 3.13+ it must be RFC
5280-strict; the script does both. The CA file holds the CA certificate only, never
the server's own.

To stop it, on host 1 (this command and the start are clients too, so both need the
CA file):

```
export CCS_REMOTE_CA_FILE=~/coordinator-tls/ca.pem
agent-coherence-coordinator --root ~/coordinator --bind-host 10.0.0.1 --prepare-for-migration
```

### Docker (recommended — genuine cross-container, one command, verified)

Two containers on a private-range bridge — **separate network namespaces, real
RFC-1918 IPs** — with one centralized coordinator, whose Postgres runs in a third
container that has no network. This is a real non-loopback
topology (separate network namespaces, one coordinator) and runs anywhere Docker does:

```
bash examples/cross_host/docker/run.sh
# or: docker compose -f examples/cross_host/docker/docker-compose.yml \
#       up --build --abort-on-container-exit --exit-code-from client
```

The coordinator binds to `172.28.0.2` (RFC-1918, validated) and serves; the client
connects from a *separate container* with `Host: 172.28.0.2` — exercising the
validated-bind allowlist branch for real, never spawning a local coordinator. The
coordinator's container mints its certificates at each start and keeps the key; the
CA certificate, the bearer secret and the port travel via shared volumes. The store
provisions itself on its first start, and the coordinator reaches it through a Unix
socket in a volume of their own. Exit `0` on
a denied-then-recovered run (Scenario 1 deny + recover, Scenario 2 fire/hold).

### Linux netns variant

The same two roles also run in two `ip netns` joined by a `veth` pair (requires
`CAP_NET_ADMIN`). The Docker path above is the maintained one-command runner that
proves the same boundary with less host-specific setup; the raw-netns wrapper is
left as a Linux-host exercise.

## Security boundary

Before recording or sharing a remote run, the demo upholds these properties:
the relaxed Host-allowlist still rejects (403) any non-bind host; `bind_host` is
validated to a private range (wildcard, loopback aliases, link-local, CGNAT, and
public addresses are all rejected); the bearer secret is provisioned via a
confidential channel (never an inline env var — it would leak in `ps` /
`docker inspect`); and beyond loopback it travels only over verified https.

**The coordinator** refuses to start on a non-loopback address without a certificate
and key or on a SQLite store, and serves nothing but https there. It refuses a key that others can read,
and a self-signed certificate. It can also stay on loopback behind
[a TLS front on the same machine](../../docs/guide.md#a-tls-front-on-the-same-machine),
which then holds the certificate.

**The client** refuses to send its bearer to a non-loopback host over plain HTTP, and
over https it sends it only once the certificate verifies. No setting turns either
check off.

This remote mode is experimental, demo-grade and default-off.
