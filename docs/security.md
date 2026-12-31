# Security & supply chain

This document covers what end users need to know to install, configure, and run
`agent-coherence` safely: the outbound-traffic posture, which callers the local
coordinator can tell apart, what a coordinator start refuses in a repository
you clone, the kill switches that disable telemetry-shaped
behavior, the local files the package writes, how to install with hash pinning,
and how to verify the cryptographic provenance of a published wheel.

## Outbound network destinations

The core `agent-coherence` package and its `[diagnose]` extra make **zero
outbound network requests** in v0 — no telemetry, no submission code, no phoning
home. Exactly three capabilities make deliberate, opt-in, **user-configured**
outbound connections, and nothing else does: remote coordinator mode, the
bring-your-own-substrate bindings, and a coordinator that keeps its state in
Postgres (all three below). Each connects only to an endpoint you configure —
never the internet at large, never an agent-coherence-controlled host.

If you find outbound traffic from this package that is none of those three
opt-in paths, please [open a security advisory](https://github.com/Cohexa-ai/agent-coherence/security/advisories)
— it would be a bug.

**Remote coordinator mode (experimental, default OFF).** Setting `CCS_REMOTE_COORDINATOR=1` and pointing
a `CoherentVolume` at a remote coordinator (`CCS_REMOTE_HOST` / `CCS_REMOTE_PORT` /
`CCS_REMOTE_SECRET_FILE`) makes the client open connections to that
**user-configured, private-range coordinator endpoint** — never the internet, and
no telemetry. This host-leaving traffic is opt-in, it carries the bearer over
verified https only, and the coordinator binds beyond loopback only to an
RFC-1918 address and only with a TLS certificate and key (see the remote
coordinator demo, `examples/cross_host/`). With the flag unset the zero-outbound
posture above is unchanged. The bearer file `CCS_REMOTE_SECRET_FILE` names must be a regular file
(a symlink, FIFO or pipe, socket, device or directory is refused at once) holding
one line of printable ASCII text; otherwise no bearer is sent, and a warning
gives the reason without the file's content. The same text rule holds for a
secret passed in code to `resolve_remote_endpoint`, for `.coherence/hook.secret`,
and for any endpoint's bearer when a request is made: any other bearer raises
`CoordinatorUnavailable` before anything is sent, and the error never holds it.

**BYO substrate bindings (default OFF).** The optional `[coherent-row]` (Postgres)
and `[coherent-object]` (S3) extras connect to the substrate you declare in a
Coherence Manifest — your own database or object store, never the internet at
large and never an agent-coherence-controlled host. Every connection target is
egress-controlled at manifest-load time, before any driver is built: the SSRF deny
runs on the **resolved** address (cloud-metadata, link-local, and CGNAT ranges are
hard-denied; RFC-1918/4193 private ranges require `CCS_SUBSTRATE_ALLOW_PRIVATE=1`),
TLS is required unless you acknowledge a plaintext link with
`CCS_SUBSTRATE_INSECURE=1`, an inline secret in a DSN or endpoint URL is refused
(supply a credential *reference*, never a literal), and a target this loader
cannot classify — a Postgres `service=` entry whose host lives in an unreadable
`pg_service.conf` — is refused outright. Two residuals to know: libpq and botocore
re-resolve DNS at connect time, so a bare hostname carries a narrow connect-time
rebind window; and the `PGHOST` / `PGHOSTADDR` / `PGSERVICE` environment variables
are invisible to a DSN-text parser — pin `host`/`hostaddr` in the manifest if you
rely on egress control. The coordinator itself still receives metadata only (a
content hash, never your bytes); the bytes live in your substrate, which is the
whole point.

**Coordinator state in Postgres (experimental, default OFF).** A coordinator started with
`CCS_REGISTRY_URL` set and not empty keeps its state in a Postgres store you
provision, and connects to the server that URL names — your own database, never
an agent-coherence-controlled host. It needs the `[coherent-row]` extra. The
coordinator runs inside the process that starts it: the detached worker
`agent-coherence-coordinator` launches, or a `CoherentVolume`, the MCP server or
a `SubstrateCoordinatorSession` that starts one. That process opens the
connection. `agent-coherence-coordinator --advance-epoch` connects to the same
store from its own process, by the same settings and the same transport rules, and
the store keeps the reason it is given, the login and the time. With
`CCS_REGISTRY_URL` unset or empty, the coordinator loads no
database driver and opens no such connection. A store reached over the
network, rather than through a Unix socket, `localhost` or a loopback
address, is refused unless libpq verifies its certificate (`sslmode`
`verify-full` or `verify-ca`), or `CCS_REGISTRY_INSECURE` says the link is
secured another way. [Keeping coordinator state in Postgres](guide.md#keeping-coordinator-state-in-postgres)
lists what the URL may carry and how to verify the server.
It is experimental: run one coordinator per workspace and per tenant, on a
workspace disk that folds no file names; the one Postgres primary is a single
point of failure that nothing here replicates or fails over.

**The bearer crosses the network only over verified https.** A request to a
non-loopback host over plain HTTP is refused before anything is sent
(`InsecureTransportRefused`), however the endpoint was built, and a coordinator
refuses to start on a non-loopback address without a certificate and key. Neither
check has an off switch. `CCS_REMOTE_INSECURE`, `CCS_SERVE_INSECURE` and
`CCS_TLS_TERMINATED`, which used to allow plain HTTP there, admit nothing: each
side's refusal names its own when they are still set, and beside https each gives
one warning per process.
A loopback endpoint speaks plain HTTP and needs no certificate.

**What the client verifies.** `CCS_REMOTE_TLS=1` selects https. The client verifies
the server's certificate and its name, and if that fails, **the bearer is never
sent**. An unverified https mode does not exist in its configuration. It also
**refuses to follow redirects**: any redirect response is rejected rather than
followed with the bearer attached. The certificate is checked against the system
trust store, or against `CCS_REMOTE_CA_FILE` alone when that is set:

- The CA file may hold only certificate-authority certificates, and the certificate
  the server presents must not be one of them; otherwise the client refuses before
  it sends the bearer. This rule covers the CA file, not the system trust store.
- It must be a regular file holding at least one certificate: a symlink, FIFO or
  pipe (including process substitution), socket, device or directory is refused at
  once, as is an empty file. A group- or world-writable one is refused, since
  whoever can rewrite it decides whom the client trusts.
- It is read again on every request, so a replacement takes effect on the next one.
  Write the new file beside it and rename it over the old, so that no request
  reads half of one.
- Without it, the client loads the system trust store once per process, on its
  first https request. Until the process restarts, a certificate removed from that
  store stays trusted, and if the store was missing at that moment, every https
  request fails verification.

**What the coordinator serves.** With `--tls-cert` and `--tls-key` a coordinator on
a private-range `--bind-host` serves https only, TLS 1.2 or later. It asks clients
for no certificate. The key file must be a regular file that group and others
cannot touch, without a passphrase; the certificate file must be a regular file that
group and others cannot write; a symlink is refused for either. An error names the
file or the setting, never what it holds. The files are read at a start only, so a
renewed certificate, or one you no longer trust, needs a restart. Such a coordinator
also keeps its state in Postgres; on SQLite it does not start.

**What the certificate needs (read this before you provision one).** Coordinator
endpoints are private-range addresses such as `10.0.0.5`, and that shapes the
certificate that the coordinator, or a TLS front ahead of it, must present:

- **It must carry an IP subject alternative name** matching the address clients
  connect to, for example `subjectAltName = IP:10.0.0.5`. A DNS name does not match
  an address, so verification **fails closed** against a DNS-only certificate. This
  is the most common cause of a connection that refuses to establish.
- **On Python 3.13 and newer the chain must be RFC 5280-strict**, or verification
  rejects it. The server's certificate needs an authority key identifier; the CA's
  needs a subject key identifier, `basicConstraints` marked critical, and a
  `keyUsage` that includes `keyCertSign`. Older Python accepts certificates that
  are refused there. On every version, a server's certificate that carries an
  extended key usage must include `serverAuth` in it.
- **It must be signed by a CA.** A self-signed certificate is refused by the
  coordinator that would serve it. Use a private certificate authority, give
  clients its root in `CCS_REMOTE_CA_FILE`, and let the server send its
  intermediates.

**A TLS front must run on the coordinator's own machine,** with the coordinator on
loopback behind it: the hop between them is plain HTTP. The front must send a
loopback `Host` header and follow the port in `.coherence/server.pid`, which changes
at each start. It keeps forwarding to that port after the coordinator has stopped,
so this setup suits only a machine whose other users you trust.

**Who can do what.** The secret is the whole of a client's authority: everyone who
holds it can act as any agent. One coordinator serves one team whose members trust
each other; there is no isolation between tenants. Run a coordinator with
`--bind-host` on a machine whose OS users you all trust, and give local clients the
remote settings. If the secret ever crossed an unencrypted link, replace it with
`agent-coherence-coordinator --rotate-secret`; until then the old one stays valid.

**No coordinator request goes through an HTTP proxy.** The client ignores
`http_proxy`, `https_proxy` and the system proxy settings for every coordinator
endpoint, loopback or remote. On a machine with a proxy configured, honouring it
would send loopback requests, bearer token included, to the proxy. A remote
coordinator must therefore be reachable directly, for example over a tunnel or a
VPN; one reachable only through a forward proxy fails with
`CoordinatorUnavailable`. A TLS front is unaffected, because you point the client
*at* it as the endpoint.

The remote coordinator mode as a whole remains experimental and default-off.

### MCP server network posture

The `stale-write-guard-fs` MCP server (installed via the `[mcp]` extra —
`pip install "agent-coherence[mcp]"`) speaks the Model Context Protocol over
**stdio only**. It opens no listening sockets and makes no outbound network
calls: a host such as Claude Desktop or Cursor spawns it as a subprocess and
talks to it over stdin/stdout, and the server coordinates writes through an
in-process `CoherentVolume` on the local filesystem. There is nothing to firewall
and no endpoint to configure on this path. The one exception is a coordinator
that keeps its state in Postgres: when the server's environment sets
`CCS_REGISTRY_URL` and its volume starts the coordinator, the coordinator runs
in the server's process and connects to that store (above). See the MCP
sections of the guide, [in short](guide.md#mcp-server-stale-write-guard-fs) and
[in full](guide.md#stale-write-guard-fs-mcp-server), for setup and the thirteen `swg_*`
tools.

## Who the coordinator can tell apart

The local coordinator authenticates the **workspace**, not the individual caller.
Every request carries the one bearer secret in `.coherence/hook.secret` (mode
`0600`, readable only by your OS user), and every process in the workspace uses
the same secret. The session a request acts as is a `session_id` field in the
request body, which the coordinator checks for shape and nothing else.

What follows from that:

- Any process that can read the secret has full authority over the workspace.
  This is the intended trust model — every process running as your OS user is
  trusted alike, the same boundary as your shell history or SSH agent socket.
- A session whose client has claimed a [caller principal](guide.md#caller-principal)
  is refused, on the routes that release grants, commit, record who wrote, answer
  the effect fence, record workspace ownership, or hand a session's claims to a
  successor or accept, decline or withdraw a
  [handoff](guide.md#targeted-grant-handoff) in its name (`/handoff/transfer`,
  `/handoff/accept`, `/handoff/decline`, `/handoff/withdraw`), when a request
  names it without that principal or with another. That stops one writer's mistake — a copied
  request, a stale session id, a wrong id in a retry — from ending another
  writer's work or writing under its name. A session that never claimed one
  behaves as before: any holder of the secret can act as it.
- The principal separates writers that follow the protocol, and nothing more.
  Every principal is stored in `.coherence/state.db`, which any process running
  as your OS user can read, or, when the coordinator keeps its state in
  Postgres, in the Postgres store instead
  ([details](guide.md#keeping-coordinator-state-in-postgres)).
  `CoherentVolume`, the MCP server and the substrate
  session present only the principal issued for their own session, so a request
  from them naming another session is refused. The Claude Code hook client finds
  its principal by the session id in each hook event, so on that surface a wrong
  session id can find a matching principal; there the principal exposes a client
  that never claimed or presents the wrong principal, but does not tell sessions
  apart.
- The read hooks, `/hooks/pre-read`, `/hooks/pre-bash` and `/hooks/pre-grep`,
  admit a request that names a session without its principal, even a session
  that claimed one, and refuse one that presents another principal. A
  pre-read drains the named session's pending notices into its own answer, and
  in warn mode a stale pre-read re-grants the session a read of the file and
  uses up its stale warning. In strict mode, from 0.16.1, a
  Claude Code read of a stale copy is denied once and the next read whose
  bytes are the recorded content is admitted (see
  [After a strict-mode stale deny](guide.md#after-a-strict-mode-stale-deny)).
  So a caller that names a bound session without its principal can heal that
  session's stale copy with at most two pre-reads: the first, of any bytes,
  starts the recovery unless the deny of that session's own stale Read or
  Edit already did, and the second carries the hash of the recorded bytes, or
  any bytes when the coordinator recorded no content for the file. A
  strict-mode write route then admits that session's next edit, whatever copy
  it was built from. A denied Bash or Grep command already
  re-grants a stale copy
  ([#242](https://github.com/Cohexa-ai/agent-coherence/issues/242)), so the
  read hooks keep admitting a request without a principal. Under the trust
  model above this grants nothing the secret does not.
- The [handoff commands](guide.md#handoff-commands) (`agent-coherence-transfer`,
  `-accept`, `-decline`, `-withdraw`) act as the Claude Code session they name,
  through `--session` or the `CLAUDE_CODE_SESSION_ID` variable Claude Code sets
  in its shells. They present that session's stored principal through the hook
  client's own helper, so they have exactly the hook client's trust: they
  separate writers that follow the protocol, and a command given another
  session's id acts as that session. When the named session has no stored
  principal, the command creates that session's mint nonce and claims and
  stores its principal, as the session's first hook event would. A wrong
  session id typed to a command therefore binds a principal and leaves both
  files for an identity no session uses. Under the trust model that is
  harmless; remove the two files by hand, as
  [Caller-principal files](#caller-principal-files-claude-code-hook-client)
  describes. The commands cannot act for a `CoherentVolume` or MCP session,
  which keeps its principal in its own process and has none stored on disk:
  the command's claim is refused because the session is bound under another
  nonce, the command exits `2`, and the attempt leaves a mint-nonce file
  behind, as a wrong session id does. A subagent's shell names
  its parent session, so a command run there acts as the parent.
- `CoherentVolume` and the MCP server hand on and settle
  [handoffs](guide.md#from-a-coherentvolume) only as their own session: they
  present their own principal on every request, and the MCP handoff tools
  take no session argument. So when a volume or MCP session is a handoff's
  giver, or completes or overtakes one with its write, the record names the
  session whose principal the coordinator checked.
- `last_writer_id`, and the sessions listed by `/status`, record which session a
  caller *said* it was — verified against its principal when it has one. A
  handoff's transfer record holds ids of the same kind: its giver is the session
  the transfer request named, checked against that session's principal when it
  has one; its successor is whoever the giver named; and a completion or an
  overtake is attributed to the session the writing request named, which the
  snapshot-session routes do not check when no principal is presented. The
  record is kept in `.coherence/state.db`, or in the Postgres store when the
  coordinator keeps its state there, and holds agent ids, versions, statuses
  and timestamps — no file content and no session id. Treat all of
  these as a record of cooperating writers, useful for debugging and display,
  not as proof of who wrote.
- The snapshot-session routes (`/session/read`, `/session/commit`,
  `/session/commit_all`, `/session/heartbeat`) also require the token that
  `/session/begin` returns, and attribute a commit to the session that token was
  issued for. That stops one snapshot session committing through another's
  token; it does not verify the `session_id` named at `/session/begin`.
- The [effect-outcome record](guide.md#the-record-over-http)'s routes
  (`/hooks/effect-begin`, `/hooks/effect-settle` and `/hooks/effect-record`)
  refuse a request that names a session without that session's principal,
  whether or not the session has claimed one (`caller_principal_absent`), and
  one that presents another session's. A record's owner and settler are the
  session-level identity that principal verifies. While
  `.coherence/effect-reconciler.json` names a reconciler, only a request
  presenting the reconciler session's principal settles a key. The
  `agent-coherence-effect-settle` and `-record` commands act as the session
  their required `--session` names, never the one `CLAUDE_CODE_SESSION_ID`
  names, and claim and store that session's principal as the handoff
  commands do. This too separates writers that follow the protocol and
  nothing more: any process running as your OS user can read the
  reconciler's principal files, and can remove or rewrite the reconciler
  file, which a coordinator reads again at its next start, including the
  restart after an idle stop. `/status` carries `effect_reconciler_named`,
  never the identity, so a reconciler can check before each pass that one is
  still named (see [Naming a reconciler](guide.md#naming-a-reconciler)).

**A process on the coordinator's port.** A client finds the coordinator
through the port in `.coherence/server.pid` and sends the secret with every
request, and the coordinator proves nothing back. Once a coordinator exits, its
port is free and any local process can bind it. So before each request this
package's local clients (the hook client, `CoherentVolume`, the MCP server, a
substrate session and the console scripts) check that the pid file still names
the coordinator they resolved, and that this coordinator still holds the
workspace lock, the `flock` a start takes on `server.pid`. A Node coordinator
that runs without the lock is judged by its pid instead, also once it has
removed `server.pid` at its stop. Where the check can see, a dead coordinator's
port receives nothing, and a coordinator started later on the same port is
treated as one on a new port. A pid file that is gone or cannot be read does
not stop a request (for a Node coordinator, only while its pid still runs), so
an attached client keeps working; a pid file that has become a link, or
anything but a pid file, stops it.

The check is not proof of the secret, and it cannot see everything:

- A coordinator that dies between the check and the send can still lose that
  one request to a new listener.
- A start that has taken the workspace lock but not yet emptied a dead
  coordinator's lines makes those lines read as running, so a request in that
  moment can go to the dead coordinator's port.
- A coordinator restarted in the same process that gets the same port back
  reads as the one the client resolved.
- Where the lock cannot be probed (no `fcntl`, or a file system whose `flock`
  fails), the request goes.
- A Node coordinator's pid, once any other process carries it, reads as that
  coordinator.

A remote coordinator over verified TLS does not have this gap, because a
listener without the certificate never receives the request. A client in remote mode
whose endpoint is a loopback address over plain HTTP, such as the near end of a
tunnel, does, and this check does not apply to it.

What the coordinator does not publish: `/status` shows session names — which
embed the raw session id — and the policy's pattern lists (the tracked, user-added,
ignored and strict globs, which are the operator's directory layout) only in the
operator view (`?detail=full` plus the `Coherence-Local-Operator: true` header). A
`CoherentVolume` reads that view once, at attach, to check that the coordinator
enforces the globs it declared. The header is an opt-in that keeps the view out
of output fetched and pasted by accident, not a second factor: its value is a
well-known string, and the bearer secret is the only gate on both
coordinators. The Claude Code plugin's Node coordinator serves the operator
view from plugin releases after 0.6.0, behind the same header and `403`
without it, as its default view plus the four pattern lists and nothing else:
its session names stay `null`, its root stays `.`, it carries no process id,
and a pattern it rejected shows only in a count. Which paths each session lost
to the coordinator's grant sweep, and why (`sessions[].reclaimed`), is likewise in the
operator view only; the other views carry just the reclaim counts
(`sweep_reclaims_total`, `sweep_reclaims_by_trigger`). The inputs to a
reclaim are in the operator view only too: each tracked artifact's
`owner_generation`, the write grants each session holds and when each began
(`sessions[].grants`), each session's last heartbeat
(`sessions[].last_heartbeat_unix_ts`), the sweep's two thresholds
(`grant_heartbeat_timeout_sec`, `grant_max_hold_sec`) and, when the coordinator
keeps its state in Postgres, the store's clock (`store_clock_unix_ts`), which a
degraded answer leaves out. The default `minimal`
view reports `agent_name` as `null`, the workspace root as `.` (both
`coordinator_root` and `policy_summary.coordinator_root`) and the pattern
counts without the patterns. It still lists each tracked path relative to the
root, each session's agent id with the states it holds, and the Python
coordinator's process id (`coordinator_pid`), which the operator view carries
too. The `metrics` view carries no paths, no process id and no sessions.
When the Python coordinator's registry is busy, its default and operator views
answer with their usual keys, `"degraded": true` and `null`
path and session lists (see [When the registry is busy](guide.md#when-the-registry-is-busy)),
so a degraded answer discloses nothing its view does not. A tracked artifact that
has a handoff record
carries a `handoff` key in the default and operator views, naming the giver,
the successor and any session that overtook the handoff by session-level agent
id — the agent id derived from the session id alone, so for a `CoherentVolume`
the volume's session rather than the per-attempt id that holds its grants — and
never by session name or session id; the `metrics` view carries no record. Hook
responses identify another session by its agent id, a one-way hash of the
session id, and the handoff commands print the session-level agent id they act
as, never the session id. The MCP server's `swg_status` returns
`session_agent_id`, the session's own session-level agent id, to that session:
it is a one-way hash of the `session_id` the same tool already returns, and
the id a `handoff` key names that session by, so it discloses nothing new. The
MCP tools that carry a `handoff` key (`swg_read`, `swg_status`,
`swg_write_cas`) relay the coordinator's, so the ids in that key are
session-level too. Write holders are named by per-attempt agent id instead:
`swg_status` names the holder of each tracked path held for writing
(`holder_agent_id`), and a `swg_write` refused `other_holder` names the agent
that holds the path. With the hook client's
[refusal of held strict files](guide.md#refusing-a-held-strict-file-in-claude-code-sessions)
on, a Claude Code edit denied because another agent holds the path names that
agent by the first eight characters of the agent id the refusal carries, never
by session id. The default view of `/status` already lists each
session's agent id with the states it holds, so these reveal nothing a
`/status` reader cannot already see. The `agent-coherence-status` command asks
for the default view unless it is run with `--detail full`, because it often runs inside an agent's
shell tool, where its output lands in the transcript; with `--detail full` its
output carries session names and the absolute workspace root, so leave the flag
off before pasting the output into a bug report, and point dashboards at
`--detail metrics`. The Python console scripts (`agent-coherence-status`,
`-track`, `-untrack` and the handoff commands) print every string from a
coordinator answer with control and other non-printable characters escaped,
so an answer cannot drive the terminal they print to. All of this is
disclosure hygiene
rather than a boundary: under the model above, knowing a session id grants
nothing the secret does not already grant.

**The hook's hold refusal is a workspace file.** `.coherence/hook_on_held`
turns on the hook client's
[refusal of held strict files](guide.md#refusing-a-held-strict-file-in-claude-code-sessions),
and it is off by default. The coordinator never reads it. Like
`.coherence/strict_mode.yaml`, it is a regular file that any process running as
your OS user can write, a model's shell command included, so a model can turn
the refusal off, or drop the path from `strict_mode.yaml`, and the next edit
goes through as an ordinary one. The deny names neither file. The refusal
separates agents that follow the protocol; it does not stop one set on getting
around it. The client reads the setting without following a link: a
`.coherence` that is a link, or a setting file that is a link or not a regular
file, reads as off.

**Rotating the workspace key.** Rotate the key in `.coherence/hook.secret`
when it may have leaked, or when a person or program that could read it
should lose access. A coordinator reads the key once, when it starts, so a
rotation is made while no coordinator serves the workspace:

1. Stop the coordinator. A Python coordinator stops with
   `agent-coherence-coordinator --prepare-for-migration`. The Claude Code
   plugin's Node coordinator writes a `backend=node` line in
   `.coherence/server.pid` and answers `--prepare-for-migration` with `404`:
   check that `ps -p <pid> -o command=` shows its `coordinator.js`, then
   `kill <pid>`. A program that runs a coordinator in its own process stops it
   with `stop_coordinator`, or by being closed.
2. Run `agent-coherence-coordinator --rotate-secret`, or call `rotate_secret`
   (see [Rotating the workspace key](guide.md#rotating-the-workspace-key)). It
   writes a new random key at mode `0600` and empties `server.pid`. While a
   coordinator still serves, it refuses, keeps the old key, and names the
   step that stops that coordinator, with its pid where `server.pid` gives
   one; it never stops or signals one itself.
3. Start a coordinator again: the next Claude Code session starts one, or run
   `agent-coherence-coordinator`, or start the
   [service](guide.md#running-the-coordinator-as-a-service) if the workspace has
   one. It reads the new key and answers the old one
   with `401`.

The Claude Code hooks read the key on every call and the console scripts on
every run, so they send the new key at once. A `CoherentVolume`, the MCP
server and a substrate session read the key when they attach and keep it:
reopen them after the restart. A rotation changes only `hook.secret` and
`server.pid`, and removes the temporary key files an earlier rotation left;
caller principals, mint nonces and the store stay as they were.
A backup or copy of `.coherence`, and a hard link to `hook.secret` made before
the rotation, keep the retired key: restoring such a backup brings it back, so
rotate again after the restore.

The rotation holds the workspace lock while it checks and writes, so no
coordinator that takes the lock can start in between. On each side of the
rename it checks that `server.pid` is still the file it locked, and still
empty as the rotation left it. If that file was replaced or removed, a
coordinator could have locked the new one and read the old key. If something
wrote to it, a coordinator that runs without the lock has published in it
and may have read the old key. Either way the rotation refuses before the
rename. After the rename it raises `SecretRotationUnconfirmed` instead of
reporting success, also when it cannot read `server.pid`: the new key
is in place, but a coordinator that started meanwhile may still accept the old
key, so stop every coordinator for the workspace, then start one. Off macOS
the plugin's Node coordinator takes the lock through `perl`, or through
`flock(1)` when `perl` is missing or fails without an answer. It runs without
the lock when the helper answers that the file system cannot lock the file,
or when neither helper answers, because both are missing or fail. A BusyBox
`flock(1)` reports a file system that cannot lock as a lock another process
holds, and the coordinator then exits instead. Where it runs without the
lock, the rotation sees it only through `server.pid`. Lines it publishes
there after the rotation checked that no coordinator serves are caught: the
rotation reads `server.pid` again before emptying it and refuses if it
changed, and it leaves an already empty file alone, so the checks around the
rename still see a later write. Two cases are not caught. Lines that land
between that read and the emptying of lines a stopped coordinator left are
erased. One that read the old key and publishes only after the check that
follows the rename can keep serving the old key. The sign is a `backend=node` line in `server.pid` after the restart whose process
started before the rotation (`ps -p <pid> -o lstart=`): stop it as in step 1,
and start again.

A coordinator whose `server.pid` was removed while it ran no longer holds
the workspace lock. With a SQLite store the rotation still sees it through
the store's writer lock and refuses. A coordinator that keeps its state in
Postgres takes no such lock, so the rotation cannot see it and goes ahead
while that coordinator still accepts the old key until it stops. Do not remove
`server.pid` while a coordinator runs.

## A repository you clone

The model above trusts every process running as your OS user. A repository you
clone, or an archive you unpack, is a different adversary: whoever wrote it
runs no code, but chooses every path in the tree, and a clone checks out
entries under `.coherence/` like any others. Any of them can be a symbolic
link to a file or directory outside the workspace, or to a FIFO.

Before a start writes anything, joins a coordinator or probes a port, both
coordinators refuse a workspace whose `.coherence` is a symbolic link or not a
directory, or that holds a link, FIFO, socket or device directly inside it
(see [`.coherence` must be a real directory](guide.md#coherence-must-be-a-real-directory);
the plugin's Node coordinator does so in plugin releases after 0.6.0). So a
committed link cannot make a start:

- write outside the workspace: truncate or create the file a link names, or
  tighten the directory a linked `.coherence` names to `0700`;
- take the bytes of the file a linked `hook.secret` names as the workspace's
  secret;
- join the coordinator a linked `server.pid` names;
- hang on a FIFO a link names.

The check only looks: it opens no file and follows no link. A directory
mounted at `.coherence` is a real directory, and is not refused. The commands
and hooks that only talk to a running coordinator refuse a `.coherence` that
is a link before they read `hook.secret` or connect, and read `hook.secret` and
`server.pid` without following a link, so they never send the bytes of a file a
link names as the secret, nor send it to the port a linked `server.pid` names.

What it does not cover:

- A repository that commits **regular** files under `.coherence`. That is out
  of scope. The Python coordinator reads a committed policy file only up to
  64 KiB and bounds the text it builds from one; the Claude Code plugin's Node
  coordinator does the same in plugin releases after 0.8.0. What the file says
  still decides the policy, so a repository you do not trust can still change what
  is tracked, ignored or strict.
- A link made after a start, while the coordinator runs. Making one takes a
  process running as your OS user, which the model above already trusts. The
  coordinator still opens its policy files and `audit.log` without following a
  link.
- A link at the workspace root or above it, or inside a subdirectory of
  `.coherence`.

## Other spellings of one file

A session whose copy of a strict file is stale is denied a Read, Edit or Write
of it. Through 0.15.0 the coordinator matched strict patterns, and keyed
grants, by the path exactly as a request sent it, so that session could reach
the file under another spelling and be admitted: `PLAN.MD` for a strict
`plan.md` on a macOS disk that folds case, a composed or a decomposed accent,
or `.//plan.md` on any disk
([#506](https://github.com/Cohexa-ai/agent-coherence/issues/506)). A
coordinator newer than 0.15.0 tidies `./` and `//` in every route that takes a
file name, and keys the name by the fold the workspace disk applies, before
strict mode and the records see it (`src/ccs/adapters/claude_code/door.py`).
So every spelling the disk opens as that file is denied alike, and a
refuse-mode `CoherentVolume`, which needs such a coordinator, is refused a
file another agent holds under any of its spellings. On a disk that folds
nothing, only `./` and `//` are tidied. The Claude Code
plugin's Node coordinator does the same in plugin releases after 0.6.0.

The coordinator learns the disk's fold once per start
(`src/ccs/adapters/claude_code/fs_profile.py`):

- it probes only while it holds the store's single-writer lock, and creates
  nothing outside `.coherence`;
- it compares `.COHERENCE` with `.coherence` by `lstat`, so a committed
  `.COHERENCE` link to `.coherence` reads as a link, not as case folding;
- it creates each probe file with `O_CREAT | O_EXCL` and mode `0600` in a
  fresh `0700` directory under `.coherence` named `fold-probe-<pid>-<random>`,
  and compares two spellings by the device and inode `lstat` reports, never
  following a link;
- from a `fold-probe-` directory a crashed start left, it removes the regular
  files directly inside, then the directory once it is empty; it leaves
  anything else under that prefix in place, a link included, without
  following it.

A planted entry under the probe prefix, a `.coherence` on another device than
the workspace, or a probe step that fails at worst makes the start
cannot-tell, and the coordinator logs why:
a disk the start probe cannot classify folds nothing, as before this change.
A start that keeps its state in Postgres is refused instead, on such a disk
and on any disk that folds names
([the disk rule](guide.md#the-disk-rule)).
`/status` names the result as `fold_profile`, beside `fold_table_unicode`, in
every view, the `metrics` view included: it says how the workspace disk folds
names, and nothing about any file.

Names that are not files stay exact. A request that marks its name a key
(`"name_kind": "key"`), as the substrate session does for `CoherentRow` and
`CoherentObject` keys, is never
tidied, folded or merged, so a row or object key is never taken for a workspace
file. A client that marks a real file as a key gains nothing the model above
does not already grant: any process running as your OS user can skip the
coordinator.

A `CoherentVolume` built with `on_held="refuse"` promises a holder its managed
files, and so does the `stale-write-guard-fs` server started with
`SWG_ON_HELD=refuse`, whose volume is built that way. A write through a link
whose name is under the volume's `managed` globs
to a file outside them would take that file from its holder under a name that
promised the refusal, so the volume
raises `LinkOutOfManaged` and sends nothing
(`src/ccs/adapters/coherent_volume.py`), which the server's `swg_write` answers
as `link_out_of_managed`. It decides this from the links as they
stand when `write()` is called. On the Claude Code plugin's Node coordinator,
which issues no caller principals, a refuse-mode volume's requests carry none,
so the refusal there separates callers only by the session ids they send: a
caller that sends the holder's own session id is admitted as the holder (see
[A volume on the Node coordinator](guide.md#a-volume-on-the-node-coordinator)).

Not covered:

- A hook Read, Edit or Write through a link inside the workspace that points
  outside it, or through a link that does not resolve. The hook client stays
  out of such a call, as for any path outside the workspace, so no grant,
  warning or strict-mode deny applies to it; a repository can commit such a
  link. The coordinator logs each tracked or strict pattern that passes
  through a link when it loads or reloads its policy.
- A Bash command's file arguments, which are matched as typed: through a
  link, a Bash read reaches the link's own path, not the file it names.
- A hard link, which is a second name with a record of its own.
- A link put in place while a refuse-mode `write()` runs, after its check.
  Making one takes a process running as your OS user, which the model above
  already trusts.
- A disk the coordinator cannot classify, or a coordinator running without
  its lock: there another spelling of a strict file is still a different file,
  except for `./` and `//`.

## Coordinator state through a `CoherentVolume`

The workspace's `.coherence` directory holds the coordinator's own files: its
store, its port file, the hook secret, the caller principals and the policy
files. A `.coherence` below the workspace root holds another coordinator's.
A `CoherentVolume` reads the port file and the hook secret to reach the
coordinator, and writes the policy files before it starts one. For a path a
caller names, it never reads, hashes, writes or replaces a file in one, never
makes a directory there, and never names that path to the coordinator,
whatever path it is given (`src/ccs/adapters/coherent_volume.py`,
`src/ccs/adapters/claude_code/workspace_files.py`):

- every method that takes a path resolves it through its links, then raises
  `WorkspacePathRefused` (`kind` `coordinator_state`) when any component of
  the resolved name is `.coherence`, at any depth and in any letter case,
  once the trailing dots and spaces and the Unicode default-ignorable
  characters some disks drop when they compare names are left out, before
  it sends anything. A basis member that names `.coherence` is refused the
  same way;
- every read, hash, staging write and replace then opens the resolved name
  from the workspace root one directory at a time, each relative to the one
  before and with `O_NOFOLLOW`. The resolve followed every link the path
  spelled, so a link met on the way, one put there since or one that loops,
  is refused (`kind` `link_on_path`). A directory that is the state
  directory, compared by device and inode with `.coherence` as it stands, is
  refused (`kind` `coordinator_state`) under any name. Nothing is read or
  written through either; like a disk error, such a refusal can come after
  the operation sent a request;
- a regular file a read, hash or read-before-write opens is then compared,
  by device and inode, with each entry directly inside the root's
  `.coherence`, listed after the open without following an entry's link. A
  match is another name, made by a hard link, for a state file, and is
  refused (`kind` `state_file_link`) before a byte of it is read; so is the
  file when `.coherence` cannot be opened or listed, since a state file
  could not be ruled out. The comparison is skipped only for a file shown to
  have had a single name, the one the walk opened: the name, looked at just
  before the open, and the opened file are the same file, and each counts
  one link. An ordinary hard-linked file is read and written as before;
- a write stages its bytes in a new file beside the target, created with
  `O_CREAT | O_EXCL | O_NOFOLLOW` under a fresh random name, and walks the
  path again before it renames that file onto the target;
- a read opens the file with `O_NONBLOCK` and reads only a regular file, so
  it never blocks on a FIFO or device.

The `stale-write-guard-fs` server checks each tool's path against the same
rule first, and the volume applies it again to the path it resolves itself.
The server also compares a regular file with more than one name, once its
links are followed, with the entries in `.coherence` the same way, so
`swg_release` and `swg_transfer`, which open no file, refuse a second name
for a state file too.
Every path tool answers the volume's refusal as `invalid_path` with
`recover: fix_path`, as it answers its own, except `swg_effect_begin`, which
answers a basis member the volume refuses as `effect_input_invalid` with
`input: basis`. The refusal's text is fixed for each kind and names neither
the path nor the workspace root.

Links your own path spells keep working: a link to a file or a directory
inside the workspace is followed once, by the resolve, and a write through a
link that does not resolve yet makes the missing directories at its target.
The walk needs `O_NOFOLLOW`, `O_DIRECTORY` and directory descriptors, which
macOS and Linux have; elsewhere the volume raises `NotImplementedError`
rather than open a file by its path. Opening each directory reads it, so the
volume needs read permission on the workspace root and on every directory on
a file's path; a directory that may be searched but not listed answers
`EACCES`.

Two state files leave no bytes on another name when they are replaced or
removed: a store closed cleanly empties its write-ahead log before SQLite
removes it, and the caller-principal writer empties the file it replaces once
the new one has the state directory's name. It empties only a file shown to be
a principal it stored: the process's own file, closed to group and others,
holding a principal value or the start of one, and named by no other entry of
the state directory. Any other file that took the principal's name keeps its
bytes, a mint nonce or the hook secret among them, and so does every file
when the state directory cannot be listed.

Not covered:

- Another name for a state file whose own name in `.coherence` was since
  replaced by a rename: the old file has only its workspace name, so nothing
  ties it to the state directory, and it holds the old bytes. The
  coordinator replaces the policy files this way when a path is tracked or
  untracked and when a volume merges its globs at start, and the backend pin
  and the start-refusal file too. The store's write-ahead log, after a stop
  that was not clean or a close while another connection was reading the
  store, can be such a file; such a close first waits out the store's busy
  timeout for that reader.
- State outside the workspace root, and the files of a `.coherence` below
  it: a path that names one is refused by its name, but the hard-link
  comparison covers only the entries directly inside the root's own
  `.coherence`.
- A filesystem that reports one link for a file that has more.
- `install()`'s open() shim hands a path with a `.coherence` component to the
  real `open`, as it does an unmanaged path, and opens another name for a
  state file like any other file, so a write mode writes through it; it
  refuses nothing there itself.
- A process running as your OS user that opens `.coherence` itself, which the
  model above already trusts.

## Env-var kill switches

Set any of these to a truthy value (`1`, `true`, `yes`) to disable
telemetry-shaped output completely (no consent prompt, no calibration write,
no payload generation even in `--dry-run`):

- `DO_NOT_TRACK=1` (cross-tool consensus per consoledonottrack.com)
- `DISABLE_TELEMETRY=1`
- `CCS_DIAGNOSE_NO_TELEMETRY=1`

The CLI flags `--no-telemetry` and `--no-network` provide the same suppression
at the invocation level.

### Rendering defaults

Two environment variables override the report CTA defaults baked into the
HTML report. They are read at import time of `ccs.diagnose.render`:

- `CCS_DIAGNOSE_BOOK_A_CALL_URL` — replaces the default cal.com link. Must
  start with `http://` or `https://`; `javascript:`, `data:`, `vbscript:` are
  rejected by `RenderOptions.__post_init__`.
- `CCS_DIAGNOSE_CONTACT_EMAIL` — replaces the default reply-to address. Must
  match a plain `local@host` form; URL schemes embedded in the value are
  rejected.

Both env vars are validated by the same allowlist that gates caller-supplied
`RenderOptions(book_a_call_url=...)` / `contact_email=...` arguments — so an
attacker who can set the env cannot smuggle an XSS sink past the renderer.

## Local config and data files

`ccs-diagnose` writes to two well-known locations under XDG paths:

| File | Path | Mode | Created when |
|---|---|---|---|
| Consent state | `$XDG_CONFIG_HOME/ccs-diagnose/consent.json` | `0600` | First TTY run with consent prompt |
| Calibration corpus | `$XDG_DATA_HOME/ccs-diagnose/calibration.jsonl` | `0600` | First `--calibration-record` invocation |

Both directories are created with mode `0700`. Both fall back to `~/.config/...`
and `~/.local/share/...` when the XDG vars are unset. Reset the consent token any
time with `ccs-diagnose --reset-token`.

`CCSStore.record_to(path)` (the v0.8.2+ replay capture API) writes to a
caller-supplied directory. Files are mode `0o600`; the directory is created
with `mkdir(parents=True, exist_ok=True)` so the caller controls the path
and the surrounding-directory permissions.

| File | Path | Mode | Created when |
|---|---|---|---|
| Capture manifest | `<path>/manifest.json` | `0600` | `CCSStore.record_to.__enter__` (atomic write via tempfile + `os.replace`) |
| MESI state log | `<path>/state_log.jsonl` | `0600` | First emitted event when `state_log` stream is enabled (default) |
| Content audit log | `<path>/content_audit_log.jsonl` | `0600` | First emitted event when `content_audit_log` stream is enabled (default). Pass `streams={"state_log"}` to opt out — useful for PII-constrained partners. |

The capture path **refuses to start** when `<path>/manifest.json` already
exists (`SessionDirectoryNotEmptyError`) to prevent silent multi-instance
trace interleave. No content is read by `agent-coherence-replay` from any
location other than the explicit `session_dir` argument.

### Caller-principal files (Claude Code hook client)

The Claude Code hook client runs one process per hook event, so it keeps each
session's [caller principal](guide.md#caller-principal) on disk beside
`hook.secret`, keyed by the session's agent id — the one-way hash of the session
id that `/status` shows, never the raw session id. The
[handoff commands](guide.md#handoff-commands) and the effect reconciler's
`agent-coherence-effect-settle` and `-record` (see
[Naming a reconciler](guide.md#naming-a-reconciler)) read and write the same
two files for the session they act as. `CoherentVolume`, the MCP server and the
substrate session hold theirs in memory and write neither file.

| File | Path | Mode | Created when |
|---|---|---|---|
| Mint nonce | `<workspace>/.coherence/caller-principal-<agent-id>.nonce` | `0600` | The session's first hook event with no stored principal, or the first handoff command (`agent-coherence-transfer`, `-accept`, `-decline`, `-withdraw`) or effect command (`agent-coherence-effect-settle`, `-record`) naming a session with none, unless `server.pid` names the plugin's Node backend — *before* the claim is sent, so an older Python coordinator that then answers `404` leaves the file behind too. Created exclusively (`O_CREAT` with `O_EXCL`) and never rewritten; two hook processes racing on a new session share the winner's nonce |
| Caller principal | `<workspace>/.coherence/caller-principal-<agent-id>.principal` | `0600` | When the claim binds. Written to a private temporary file (`O_CREAT` with `O_EXCL`, `0600`) and renamed over the stored file, and replaced the same way when a refused request is recovered by claiming again |

The nonce is what lets the session re-obtain its principal after a lost claim
answer or a reset `state.db`; the principal is what every hook of the session
presents. Treat both like `hook.secret`: any process running as your OS user can
read them, and one that holds them together with `hook.secret` can act as that
session on every route. The client never deletes them. Remove them only when no
hook of that session can still run: a session whose nonce file is gone claims
again under a new nonce, which the coordinator refuses
(`caller_principal_claimed`), and from then on the routes that require a
principal refuse that session. The files a handoff command leaves for a
mistyped session id, or for a `CoherentVolume` or MCP session it could not act
for, belong to no hook session, so you can remove them at any time.

### Store-check copy

[Checking a store](guide.md#checking-a-store-before-a-coordinator-starts)
with `agent-coherence-coordinator --check-store` or `check_store(root)` writes
a copy of the workspace store outside `.coherence/`, in the system temporary
directory.

| File | Path | Mode | Created when |
|---|---|---|---|
| Store copy | `<temp>/ccs-store-check-<random>/state.db`, with a copy of `state.db-wal` or `state.db-journal` when the store's is not empty, and the files SQLite makes beside the copy while the check opens it. `<temp>` is the system temporary directory: `$TMPDIR` when it is set, usually `/tmp` otherwise | directory `0700`, files `0600` | Each check that finds a store to copy. Removed when the check returns |

The copy holds everything `state.db` holds: the caller principal and mint
nonce of each session that claimed one, any
[effect-outcome records](#effect-outcome-records) with their evidence digests
and settler ids, and, with [retention](#durable-version-retention-opt-in) on,
version bodies. Treat it like `state.db`. A check that ends without returning, because it was killed
(`kill`, which sends `SIGTERM`, or `SIGKILL`, for example from a host's
timeout), leaves the directory behind; one stopped with Ctrl-C does not. When
you purge a store's content, also remove any `ccs-store-check-*` directory left
in the temporary directory. To keep the copy on the same volume or encrypted
disk as the workspace, run the check with `TMPDIR` pointing there.

### Single-writer lock files

A store has one read-write registry at a time
([One writer per store](guide.md#durability)): each read-write open of a
SQLite store locks a file beside it, so a second writer is refused.

| File | Path | Mode | Created when |
|---|---|---|---|
| Writer lock | `<store>.writer-lock` beside the resolved store path: `<workspace>/.coherence/state.db.writer-lock` for a coordinator, `<workspace>/.coherence/workspace.db.writer-lock` for `agent-coherence-workspace`, and beside any store an embedder opens | `0600` | The first read-write open of that store. Kept after close; it is empty and holds no data |

The open refuses, creating neither the lock nor the store, when the lock
file's path is a symbolic link (`ELOOP`, never followed), a directory, a FIFO
or anything else that is not a regular file, or a file this user cannot open.
A lock file that already exists is made `0600` when it is opened. Deleting the
file while a writer holds it lets a second writer lock a new file of the same
name, so leave it in place. `--check-store` probes the lock with a shared lock it
drops at once, and creates nothing.

### Service mark

| File | Path | Mode | Created when |
|---|---|---|---|
| Service mark | `<workspace>/.coherence/service` | `0600` | Each start of `agent-coherence-coordinator --serve` ([a coordinator run as a service](guide.md#running-the-coordinator-as-a-service)). Three lines of fixed text; only its presence is read |

While it is there, no Python client and no `agent-coherence-coordinator` without
`--serve` starts a coordinator in the workspace. A start refuses a symbolic link at that
name, as at any name in `.coherence`; one put there after that check is replaced and
not followed. The mark stays when the service stops; delete it to let clients start
coordinators again. It is a convention among well-behaved clients,
not a separation: a process of the same OS user can delete it.

### Workspace key

| File | Path | Mode | Holds |
|---|---|---|---|
| Workspace key | `<workspace>/.coherence/hook.secret` | `0600` | 64 lowercase hex characters and a newline: the bearer every request to the workspace's coordinator carries |

The first coordinator start writes it, and later starts reuse it. A Python
coordinator's first start creates the file, flushes the key to disk while the
file holds all of it and syncs `.coherence`, as a rotation does. A power loss
between creating the file and that flush can still leave it empty, and a start
then refuses it until it is removed.
[`rotate_secret`](guide.md#rotating-the-workspace-key) replaces it: it writes
the new key to a private temporary file in `.coherence` at mode `0600`,
whatever the umask, syncs it, renames it over `hook.secret` and syncs the
directory, so a reader finds the old key or the whole new one. A failure
before the rename keeps the old key and tries to remove any temporary file
it wrote (an interrupt just as the file is created can leave it), and the
next rotation that passes its checks removes the temporary key files earlier
ones left.
Once the rename returns the new key is in place: a failed directory sync
after it is logged as a warning, since a power loss could then bring the old
key back, and rotating again once the volume is healthy settles it. A failed
close of `server.pid` after the rename is logged as a warning too. A rotation
refuses, keeping the old key, while a coordinator serves the workspace or when
it cannot tell whether one does, when `server.pid` was replaced or written
while it wrote, when `.coherence` is a link or not a directory or holds a link, FIFO,
socket or device, when the workspace has no `.coherence`, and on a platform
without `flock`. A refusal can still change `.coherence`. Taking the
workspace lock creates an empty `server.pid` if there was none. When the
rotation refuses because `server.pid` was replaced, written or unreadable
while it wrote, it has already emptied the file it locked and removed the temporary key files an
earlier rotation left. No message, log line or exception carries a key.

### Workspace backend pin

The first Postgres start that passes every check pins the workspace to
Postgres ([The workspace pin](guide.md#the-workspace-pin)).

| File | Path | Mode | Holds |
|---|---|---|---|
| Backend pin | `<workspace>/.coherence/registry-backend.json` | `0600` | The pin's format, `postgres`, the workspace's tenant, the workspace root as the disk spells it, a host stamp (the SHA-256 of the machine id and the hostname, never either one) and the bound store's id. Never the URL, the user or the password |

A start publishes it through a private temporary file without replacing an
existing pin, syncing the file and its directory, so a first start that finds
a pin already there is refused `store_refused` and the pin is left unchanged.
On the hard-link publish path a reader finds no pin or the whole pin. On a
file system that refuses hard links the pin is created exclusively at its
final name and then written, so a reader could briefly see an empty file
while it is written; the reader retries that window briefly before refusing
it (`pin_unreadable`). It is never rewritten, and nothing in the library
removes it. A start reads it without following a link, and refuses one that
is a link, not a regular file, or not exactly a pin it would write
(`pin_unreadable`). The store's id is the one every coordinator reads from
the store at bind; it names the store and grants nothing.

### Effect-outcome records

Registry schema 11 adds an `effect_records` table to every SQLite store. A
record is written when a caller begins or settles a key: in process through
`CoordinatorService`, or through the Python coordinator's
`/hooks/effect-begin` and `/hooks/effect-settle` routes, which
`CoherentVolume`, the MCP server's `swg_effect_begin` and `swg_effect_settle`
tools and the `agent-coherence-effect-settle` command call (see
[Effect-outcome record](guide.md#effect-outcome-record)). The MCP tools
hash the payload and evidence text they are given in their own process and
send only the digests; they never store, send or log the text.

| File | Path | Mode | Holds |
|---|---|---|---|
| Effect records | the SQLite store the registry opens, such as `<workspace>/.coherence/state.db` (`effect_records` table) | `0600` | Per key: the key and its SHA-256, the payload's SHA-256 digest (never the payload), the owner id, the basis (each input's path and version, with its registration and owner generation when given), the state, the begin and settle times, the id of the identity that settled the key, and the evidence digest it passed (never the evidence) |
| Effect reconciler | `<workspace>/.coherence/effect-reconciler.json` | as you write it | `{"format": 1, "reconciler": "<identity>"}`: the session-level identity of the one session that settles every key. Never the session id or a principal. You write it; no command of this package writes or removes it. A start reads it without following a link, and refuses one that is a link, larger than 256 bytes or not exactly that form |

The library's Postgres binding keeps the same fields per tenant in an
`effect_records` table in its schema. A coordinator that
[keeps its state in Postgres](guide.md#keeping-coordinator-state-in-postgres)
writes and reads them there through the same routes, and a
`CoordinatorService` you build in your own process on the binding does the
same directly. The coordinator's role cannot read that table: a
record comes back only from a function that takes its key, and no function
lists keys. Any role holding
EXECUTE on those functions reads the record of every key it names, in any
tenant.

What this means for sensitive content:

- **No raw evidence and no secret.** A settle passes only `evidence_digest`,
  the SHA-256 the settler computed over its own proof of the outcome; the
  store keeps that digest and the settler's id, never the proof. No caller
  principal's mint nonce or other secret is stored with a record, so a refusal
  carries the stored record whole.
- **Keys, owner and settler ids and basis paths are stored as given.** A key
  or a basis path that names a person or holds a secret puts it in the store,
  so choose keys that do neither. The key's SHA-256, stored beside it, names
  the key without hiding it.
- **Who may settle.** A coordinator that names a reconciler, in
  `.coherence/effect-reconciler.json` or in process with
  `CoordinatorService(..., effect_reconciler=...)`, lets only that identity
  settle, for every key; every other settle, the owner's included, is refused
  `effect_reconciler_only`. With none named, only the identity that began a
  key may settle it. Either way the identities are UUIDs compared in constant
  time, and a settle is only as trustworthy as the way the caller's identity
  was established: over HTTP, the caller principal and the same-user limit
  [above](#who-the-coordinator-can-tell-apart).
- **No retention and no purge.** This release keeps every record for as long
  as the store exists: there is no retention bound, no expiry and no way to
  delete one record. To remove records, remove the store together with its
  `-wal` and `-shm` sidecars, and any [store-check copy](#store-check-copy) a
  killed check left behind.
- **Deleting or restoring the store forgets keys.** Deleting `state.db`, or
  putting back an older copy of it, loses every record begun since, and a
  later begin of a forgotten key is admitted, so its effect can fire again.
  Before restoring a copy, reconcile every effect begun after the copy was
  taken.

### Durable version retention (opt-in)

`SqliteArtifactRegistry` can durably retain a bounded history of committed
artifact versions (enabled with `retain_versions=True` plus a `RetentionPolicy`;
**off by default**). This is the one place the coordinator's durable store holds
artifact **content bytes** rather than only `content_hash` — a deliberate,
bounded reversal of the prior hash-only posture, scoped to retained versions and
to in-process embedders (the Claude Code hook/HTTP coordinator topology is
unchanged and stays hash-only).

| File | Path | Mode | Holds |
|---|---|---|---|
| Version store | `<workspace>/.coherence/state.db` (`artifact_versions` table) | `0600` | Retained version bodies (str/bytes), bounded by the configured `max_versions` / `max_age_seconds` |

What this means for sensitive content:

- **Content on disk.** With retention on, version bodies are written to
  `state.db`. The file and its `-wal` / `-shm` sidecars are created `0600`
  *before* the first write — there is no umask window — and `.coherence` is
  `0700`. Migrating an older database re-applies `0600` and warns once. Bodies
  can contain whatever your artifacts contain (credentials, PII), so treat the
  file as sensitive: never commit it to git, and copy it only with mode
  preserved (`install -m 0600` / `cp -p`) — a copy is as sensitive as the
  content.
- **Capture at registration.** A version body is captured when an artifact is
  first registered, not only on write, so a merely-observed artifact's initial
  body can land on disk.
- **Deletion, not unreachability.** Collecting a version (policy GC) or an epoch
  reset (delete-and-recreate of `state.db`) *deletes* the rows, but SQLite may
  keep freed-page residue in the file and its WAL until a checkpoint / `VACUUM`.
  To purge rotated content fully, remove `state.db` together with its `-wal` and
  `-shm` sidecars, and any [store-check copy](#store-check-copy) a killed check
  left behind. Disabling retention does **not** purge existing rows — they
  stay readable; purge is a re-open under a tighter policy or an epoch reset.
- **What a retained version is.** The store records the content the coordinator
  *committed* at that version — not necessarily the bytes a client later
  persisted elsewhere.

The read side (`CoordinatorService.read_at_version`, `agent-coherence-replay
resolve`) opens the store **read-only** and returns retained bytes only on
explicit request. It never changes `state.db` or `-wal`, but SQLite creates a
missing `-wal` or `-shm` beside the store with the store file's mode and
rewrites `-shm`; to keep an original byte-identical, resolve a copy of
`state.db` and `-wal` (never `-shm`). The replay CLI is metadata-only by
default and emits bodies only via `--include-content` / `--output-file`, so
terminals, CI logs, and shell history don't capture content inadvertently. No
HTTP route serves version content.

### Workspace checkpoints ride this retention window (file members)

A workspace checkpoint's **file members** depend on exactly the retention
described above — a **declared, bounded window** (the `artifact_versions` store
under its configured `max_versions` / `max_age_seconds` bounds), never an
indefinite hold:

- **The window is a bound, not a pin.** Retention keeps a bounded history and
  offers no per-version hold a checkpoint could place, so the file version a
  checkpoint points at can still age out (or be collected by the policy) before
  you restore. That is why a file member is labeled `restorable-unpinned` —
  never `restorable`: the label means "history exists now and may expire."
- **Checkpoint pins on file members verify; they do not extend.** Pinning a
  checkpoint only checks that the captured file version is currently retained
  and still matches its captured fingerprint. Verification cannot lengthen the
  retention window or exempt the version from the configured bounds.
- **Expiry is reported, never papered over.** If the retained version is gone by
  restore time, the restore reports that member's target as lost rather than
  restoring different content. With retention off (the default) — or the version
  already unreachable when the checkpoint is pinned — the member is labeled
  `forward_only`: described in the checkpoint, but not restorable.

S3 members are different: their checkpoint pin is a legal hold placed in
**your** bucket on the captured version — the substrate's own retention, subject
to your bucket's configuration and costs, never the coordinator's.

**Where the CLI keeps checkpoint state.** `agent-coherence-workspace` owns its
own durable store, deliberately separate from the Claude Code hook coordinator's
`state.db`:

| File | Path | Mode | Holds |
|---|---|---|---|
| Workspace checkpoint store | `<workspace>/.coherence/workspace.db` | `0600` | Checkpoint manifests (member paths, restore pointers, fingerprints, tier/pin/outcome state) **and** retained file-member version bodies |

Treat it exactly like `state.db` above: it is created `0600` inside a `0700`
`.coherence/` directory carrying a `*` gitignore, its `-wal` / `-shm` sidecars
are as sensitive as the file itself, and it holds the **content** of every file
member the CLI has observed — the CLI runs retention on, because without
retained bytes a file restore could only ever report `target_lost`. Those bodies
can contain whatever your files contain (credentials, PII), and they persist for
as long as the store's retention window keeps them: the CLI sets no count/age
bound, so in practice they accumulate until you remove the database together with
its sidecars. That is a content-at-rest and disk-growth fact, **not** a stronger
restore guarantee — the tier stays `restorable-unpinned` regardless, because
retention offers no per-version hold to back a stronger claim. Never commit the
file; copy it only with mode preserved.

### Member-path containment for workspace checkpoints

A checkpoint member names a path that the CLI later **reads at capture and
writes at restore**, so the path is re-validated on every filesystem access —
not once at argument-parse time — because restore replays paths persisted by an
earlier invocation. A member is refused when it is not a plain file living
wholly inside the workspace root:

| Refused | Why |
|---|---|
| A path escaping the workspace root, or containing `..` | Capture and restore stay inside the root, always |
| Any symlink component, including the leaf | A symlink swapped in after validation would redirect the write; reads and writes use `O_NOFOLLOW` so a late swap is rejected atomically at open |
| A regular file with more than one link | A hard link means an outside co-owner: capturing it reads foreign bytes, and restoring it writes through the shared inode outside the root |
| A non-regular file (FIFO, socket, block/char device) | Opening one can block indefinitely; the open is non-blocking and the check is re-taken on the file descriptor |
| A path with a `.coherence` component, at any depth and in any letter case, as given or as resolved | A coordinator's own state, the workspace's or a nested one's, is never a workspace member |

Refusals are typed and land differently by leg, deliberately: at **capture** a
refusal aborts with exit `2` and nothing persists; inside a **restore** leg the
same refusal is absorbed as that member's `target_lost` so the rest of the
restore still concludes and reports honestly, rather than leaving the checkpoint
stuck mid-restore. One residual is documented rather than claimed away: an
intermediate *directory* component swapped between validation and open is not
fully closed (closing it needs a directory-descriptor walk), which the
single-host, single-uid trust model accepts.

### S3 credential posture for workspace checkpoints

**Bindings carry credentials; the CLI never does.** S3 members of a workspace
checkpoint are captured and restored through a `CoherentObject` binding you
construct in Python — the binding resolves credentials the way the BYO-substrate
posture above requires (references, never literals). The
`agent-coherence-workspace` CLI holds no credential path at all: `restore` on a
checkpoint with pending S3 members refuses cleanly and points you at the Python
API, rather than growing a second credential surface; `status` and `list` still
render those members from the durable manifest.

**No credentials in manifests or the registry.** A checkpoint's per-member
record stores the member path, an opaque restore pointer (the S3 versionId, or
a file member's version number), a fixed-width content fingerprint, and
tier/pin/outcome state — nothing credential-shaped, and never your bytes for S3
members. Copying or inspecting the registry database cannot leak a substrate
credential, because none is ever written.

**Least-privilege IAM for workspace versioning.** The base binding's emitted
writer policy (`s3:GetObject` + `s3:PutObject` on the exact key/prefix, with
explicit delete denies) covers plain coherence use. Workspace checkpoint and
restore exercise a wider, still-narrow surface — these are exactly the
operations the binding issues, no others:

| Capability | S3 calls made | IAM actions needed |
|---|---|---|
| Capture + live comparand reads | `GetObject` (current version) | `s3:GetObject` |
| Version-pinned reads (restore source, pin verification) | `GetObject` with a `VersionId` | `s3:GetObjectVersion` |
| Restore writes | conditional `PutObject` (`If-Match`, or `If-None-Match` where the object is absent) | `s3:PutObject` |
| Checkpoint pins | `PutObjectLegalHold` / `GetObjectLegalHold` | `s3:PutObjectLegalHold`, `s3:GetObjectLegalHold` |
| Delete legs (restoring an ABSENT fact) | `DeleteObject` (unconditional-latest) | `s3:DeleteObject` |

Scope every action to the same exact key/prefix ARN as the base policy. Two
deliberate narrownesses: the binding never issues a version-targeted delete —
on a versioned bucket its delete mints a delete marker and history survives —
so `s3:DeleteObjectVersion` (true history destruction) is not needed and should
stay denied; and it never lists bucket versions, so no list permission is
needed. Only the principal that runs restores needs `s3:DeleteObject`, and only
the delete leg uses it. An Allow cannot override an explicit Deny, so give that
principal the emitted writer policy, add the table's actions to its `Allow`, and
remove only `s3:DeleteObject` from the `CoherenceDenyDestructive` statement's
`Action` list: `s3:DeleteObjectVersion`, `s3:PutBucketPolicy` and
`s3:DeleteBucketPolicy` stay denied. The bucket policy below does not cover
deletes, so keep that principal's credentials to the job that runs restores.
Every other writer keeps the full deny.

**The conditional-write bucket policy.** `conditional_write_bucket_policy(...)`
emits an owner-managed AWS S3 bucket policy that, on the covered keys, refuses a
whole-object write sending neither `If-Match` nor `If-None-Match`, and any
browser-form (POST) upload. The binding's own writes always send one of the two
headers. The policy checks that a header is present, not its value, and it does
not cover deletes, replication, or principals allowed to change the bucket
policy. The writer policy denies `s3:PutBucketPolicy` and
`s3:DeleteBucketPolicy`, so the writer can neither replace nor remove it; the
account root, and any principal granted bucket-policy permissions, still can.
The shape follows AWS's documented condition keys and is checked against a model
of AWS's condition rules, not a live bucket. What it refuses, what it leaves
uncovered, how to merge it into an existing policy and how to check it are in
the [BYO-substrate walkthrough](usage/byo-substrate.md#provision-the-bucket-down-to-what-the-binding-needs).

**Bucket versioning is an expectation, not an assumption.** A `restorable` S3
member requires a versioned bucket. Against an unversioned bucket the capture
does not guess: the missing version pointer is a typed refusal at capture time,
and the member is recorded `forward_only` — described in the manifest, not
restorable, stated before you ever depend on it. Checkpoint pins additionally
require Object Lock to be enabled on the bucket (an at-creation setting);
without it the pin attempt durably downgrades the member to
`restorable-unpinned` with `pin_state="pin_unavailable"` — loudly, never as a
quiet claim.

## Hash-pinned install for security-sensitive users

For reproducible installs with full dependency-graph pinning:

    pip install --require-hashes -r requirements-diagnose.txt

The `requirements-diagnose.txt` file in the repo root is generated from
`uv.lock` with `uv export --format requirements-txt --frozen --extra diagnose
--no-emit-project --no-dev`, and the test suite fails any change that leaves
the two disagreeing. It pins every transitive dependency by SHA-256 hash.

`uv.lock` in the repo is the developer lockfile. Downstream installers should
prefer `requirements-diagnose.txt` for reproducible installs.

## Verifying release attestations (PEP 740)

Each wheel published to PyPI ships with a Sigstore-backed PEP 740 attestation
tied to the GitHub Actions workflow that built it. The attesting repository is
**version-scoped** — the project moved from `hipvlady/agent-coherence` to
`Cohexa-ai/agent-coherence`, and each already-published wheel immutably attests
the repository it was built under:

- **Wheels v0.11.0 and earlier** attest repository `hipvlady/agent-coherence`
  (built before the org migration; same maintainer, and the old URL redirects to
  the new org). Verify these with `--repo hipvlady/agent-coherence`.
- **Wheels v0.12.0 and later** attest repository `Cohexa-ai/agent-coherence`
  (published from the Cohexa-ai Trusted Publisher). Verify these with
  `--repo Cohexa-ai/agent-coherence`.

To verify before installing, pass the repository that matches the version you
are installing:

    pip install pypi-attestations
    # v0.12.0 and later  →  --repo Cohexa-ai/agent-coherence
    # v0.11.0 and earlier →  --repo hipvlady/agent-coherence
    pypi-attestations verify --provenance \
        --repo <REPO-FOR-THIS-VERSION> \
        --workflow release.yml \
        agent_coherence-X.Y.Z-py3-none-any.whl

The PyPI page also displays the verified provenance in the release sidebar.
You can also inspect the raw signed attestation directly:

    curl -s \
      https://pypi.org/integrity/agent-coherence/X.Y.Z/agent_coherence-X.Y.Z-py3-none-any.whl/provenance \
      | python3 -m json.tool

The `publisher` block in each attestation bundle should report
`{kind: GitHub, repository: <REPO-FOR-THIS-VERSION>, workflow: release.yml, environment: pypi}`,
where `<REPO-FOR-THIS-VERSION>` is `hipvlady/agent-coherence` for wheels v0.11.0
and earlier and `Cohexa-ai/agent-coherence` for wheels v0.12.0 and later. A
publisher that reports neither expected value — or reports the wrong one for the
version being installed — is the signature of a Trusted Publisher
misconfiguration or a tampered release: do not install if the values diverge from
the version-scoped expectation above.

> **Note on `gh attestation verify`.** That command queries GitHub's SLSA
> build-provenance attestation store, which the current release workflow does
> not populate. It will return HTTP 404 against this package's wheels. The
> PEP 740 attestation lives on PyPI; use `pypi-attestations verify` or the
> raw `curl` inspection above. A future release-workflow enhancement could
> add an `actions/attest-build-provenance` step to also publish SLSA
> attestations to GitHub, at which point `gh attestation verify` would work.

## CycloneDX SBOM

Each GitHub Release attaches a CycloneDX 1.6 SBOM (`sbom.cyclonedx.json`)
that lists what installing the release's wheel installs: `agent-coherence` and
every dependency of `pip install agent-coherence`, with no extras. The release
workflow builds the wheel, installs it into a new virtual environment that has
nothing else in it (no pip, no build tools, no SBOM tool), and runs
`cyclonedx-py environment --spec-version 1.6 --output-reproducible` against
that environment's interpreter. Diff the SBOMs of two releases to see how the
install closure changed. Optional extras such as `[diagnose]` are not in it;
for a reproducible `[diagnose]` install, use the hash-pinned
`requirements-diagnose.txt` above.

The SBOM tool is pinned. It runs from an environment of its own, installed
with `pip install --require-hashes` from `.github/requirements/sbom.txt`,
which fixes `cyclonedx-bom` 9.0.2, `cyclonedx-python-lib` 11.14.0 and every
package they need, so the SBOM's format and the fields it fills do not change
with whatever version of the tool is newest on release day. The SBOM leaves
out the timestamp and serial number, so generating it again for the same
wheel gives the same bytes. The `agent-coherence` entry carries its licence
(`Apache-2.0`) and the SHA-256 of the released wheel. It has no package URL
(purl), because the wheel is installed from a file; each dependency has one.

Releases up to and including 0.16.1 attached an SBOM generated from the
release job's own environment with an unpinned SBOM tool, which also listed
the build and SBOM tools and the `[diagnose]` extra's dependencies.

## License files

The wheel carries the Apache-2.0 licence as
`agent_coherence-X.Y.Z.dist-info/licenses/LICENSE`, and its metadata declares
`License-Expression: Apache-2.0`. The Unicode License that covers the case
folding table ships beside the table, at `ccs/core/fold_data/LICENSE-UNICODE`.
Wheels up to and including 0.16.1 declared the licence in their metadata but
did not carry the `LICENSE` file.

## Release lines

A release line is a public branch named `release/X.Y.x`, cut at release
`vX.Y.0`, that takes fixes for that release. None has been cut yet; when one
is, `SECURITY.md` lists the maintained lines. What holds for every line:

- **Every release from a line is a public release.** It is tagged on the
  public branch and built, attested and published to PyPI by the same release
  workflow as any other release, so a fix on a line is public when it ships.
  Before it builds anything, that workflow refuses a tag whose commit is on
  neither `main` nor the tag's own `release/X.Y.x` line, as GitHub reports
  it; when GitHub cannot answer, the release stops and says it could not
  tell.
- **Fixes arrive by pull request.** Pull requests into `release/**` run the
  same CI as pull requests into `dev`. Before every release, the pre-release
  readiness check reads the rules GitHub applies to each `release/X.Y.x`
  branch and fails unless they require a pull request and the
  `Architecture Checks` status check, the CI job that runs the stored-format
  check below. Branches with other names, such as the `release/vX.Y.Z`
  branches earlier releases were prepared on, are not lines and are not
  checked. Only branch rulesets count: classic branch protection is not
  visible to the check, so a line protected only that way fails, and the
  check says to use a ruleset. The check cannot see who may bypass a
  ruleset. While no line exists the check passes and says so; when it
  cannot read the branch list or a line's rules, it fails and says it could
  not tell.
- **No store migration.** A line keeps the stored formats of `vX.Y.0`: the
  SQLite store's `user_version`, the Postgres schema's `schema_version()`,
  and the schema objects the SQL in each store's source code creates, drops
  or changes: tables and their columns, indexes, triggers, views, types,
  sequences, and functions with their parameters and result, plus any
  statement that drops or renames one of them, or drops, renames or alters
  a column. CI fails a pull request into the line that changes any of them.
  The release workflow holds every patch release to the same rule against
  `vX.Y.0`, wherever it was tagged, so a store change ships in a minor
  release. A patch release is any release above `vX.Y.0` on its line:
  `vX.Y.Z` with Z of 1 or more, and also a fourth release number or a
  post release on `vX.Y.0` itself, such as `v0.17.0.1` or
  `v0.17.0.post1`. Only `vX.Y.0` and its pre-releases have nothing to
  compare. Under this rule 0.9.1, 0.9.2, 0.9.3 and 0.14.1, which changed
  the SQLite store's schema, would each have shipped as a minor release.
  The comparison reads the source, not a store, and goes by name: a
  definition changed under the same name, such as a column's type, a
  constraint, an index's columns, a view's query or a function's body, is
  not compared, and where the source fills a name in when it runs, such as
  a function name kept in a constant, the placeholder is compared rather
  than the name.
- **The newest line stays Latest.** A release from an older line goes to PyPI
  with its attestation, and its GitHub release carries its SBOM, like any
  other release. But that GitHub release is not marked Latest, and the
  release is not published to the MCP Registry, which keeps the newest
  line's version. Only a final release at or above every final `vX.Y.Z` tag
  of the repository is marked Latest, decided just before the GitHub release
  is created. The tags include a newer line that is tagged but not yet
  released, so an older-line fix tagged at the same time still stays off
  Latest. When the tags cannot be read, the new release is not marked, and
  the release run shows a warning.

## Supply-chain threat model

The deepeval incident (April 2026, GitHub deepeval#2497) is the canonical
recent example of a malicious release published under a trusted name. The
controls in place to mitigate similar attacks:

| Threat | Control |
|---|---|
| Stolen/leaked maintainer PyPI token | PyPI Trusted Publishers via OIDC — no static token exists to steal |
| Hijacked maintainer GitHub account | A release runs the `release.yml` of the tagged commit, which need not be on `main`, so the one approving review that the `protect-main` ruleset requires for changes to `main` does not cover the workflow a tag runs, and the release-time checks run inside that same file. The gate before PyPI is a maintainer's approval in the `pypi` environment, which deploys only from `v*` tags; that maintainer may approve a run they started. A ruleset stops `refs/tags/v*` tags being moved or deleted, with no one on its bypass list, admins included, but does not stop a new `v*` tag being pushed. A repository admin, so also a hijacked admin account, can bypass `protect-main` and the `pypi` approval, and can change or turn off the rulesets and the environment |
| Typosquat package install | Reserved typo variants (`agent-coherance`, `agentcoherence`, `agent_coherence`, `ccs-diagnose`, `ccsdiagnose`) under the same publisher |
| Dependency-confusion attack via `--extra-index-url` | Canonical install command documented (below); no private mirror references |
| Unverified release tampering | PEP 740 attestations + SBOM (see sections above) |
| A compromised package among the release workflow's own tools | The release tag check's one dependency, `packaging`, is installed as a wheel only with `pip install --require-hashes` from `.github/requirements/release-tag.txt`, and the SBOM tool from `.github/requirements/sbom.txt`. The release workflow restores no pip cache, so a cached wheel from another run cannot stand in for a pinned one. The job that creates the GitHub release holds `contents: write` and runs only actions pinned by commit; the pre-release and Latest marks it applies are decided in a job that can only read the repository. The build job still installs `pip`, `build` and `twine` at whatever version PyPI serves |
| Malicious local package shadows `langgraph` | `_detect_stack()` reads `importlib.metadata.version("langgraph")`; a shadowing package could spoof version. Low risk for the calibration-only v0 surface (no live submission), hardening note for v1 |
| Runtime exfiltration | No import-time side effects (audit-hook test); `--no-network` / kill switches; consent-gated calibration write to local file only |

## Canonical install command

    pip install --index-url https://pypi.org/simple/ "agent-coherence[diagnose]"

Avoid `--extra-index-url` to a private mirror — that's the dependency-confusion
attack vector. If you must use a private mirror, ensure `agent-coherence` is
served only from the official PyPI index.

## Reporting security issues

Open a private security advisory at
`https://github.com/Cohexa-ai/agent-coherence/security/advisories/new` rather
than a public issue. We aim to respond within 72 hours.
