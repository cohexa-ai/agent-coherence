# agent-coherence User Guide

When two agents share state, one of them is usually reading a stale copy.
This guide shows how to drop in `agent-coherence` — surfacing those reads
and serving fresh artifacts on demand, with a one-line import change.

`agent-coherence` is **vendor-neutral by design**: the same protocol and
the same library work across LangGraph, CrewAI, AutoGen, the OpenAI Agents
SDK, and any custom orchestrator, with any model provider (Anthropic, OpenAI,
Google, Mistral, open-source). Pick the integration extra that matches your
stack; the concepts below apply uniformly.

Below: installation, namespace convention, sync strategies, observability,
telemetry, graceful degradation, examples, the `ccs-diagnose` CLI, the
full command-line toolset, and the API reference.

---

## Contents

1. [Installation](#installation)
2. [Upgrading from 0.18.0](#upgrading-from-0180)
3. [Upgrading from 0.17.1](#upgrading-from-0171)
4. [Upgrading from 0.17.0](#upgrading-from-0170)
5. [Upgrading from 0.16.1](#upgrading-from-0161)
6. [Upgrading from 0.15.0](#upgrading-from-0150)
7. [Upgrading from 0.14.1](#upgrading-from-0141)
8. [Quick start](#quick-start)
9. [Limits and boundaries](#limits-and-boundaries)
10. [What it guarantees](#what-it-guarantees)
11. [The surfaces in short](#the-surfaces-in-short)
12. [Namespace convention](#namespace-convention)
13. [Strategies](#strategies)
14. [Observability](#observability)
15. [State transitions log](#state-transitions-log)
16. [Content audit log](#content-audit-log)
17. [Crash recovery](#crash-recovery)
18. [Version retention and read-at-version](#version-retention-and-read-at-version)
19. [Coherent workspace (`CoherentVolume`)](#coherent-workspace-coherentvolume)
20. [Keeping coordinator state in Postgres](#keeping-coordinator-state-in-postgres)
21. [BYO substrate bindings (`CoherentRow`, `CoherentObject`)](#byo-substrate-bindings-coherentrow-coherentobject)
22. [Workspace versioning & restore (`WorkspaceVersioner`)](#workspace-versioning--restore-workspaceversioner)
23. [Multi-artifact snapshot sessions](#multi-artifact-snapshot-sessions)
24. [Effect fence over HTTP](#effect-fence-over-http)
25. [Basis check](#basis-check)
26. [Effect-outcome record](#effect-outcome-record)
27. [Caller principal](#caller-principal)
28. [Targeted grant handoff](#targeted-grant-handoff)
29. [After a strict-mode stale deny](#after-a-strict-mode-stale-deny)
30. [Acquire-or-fail on `pre-edit`](#acquire-or-fail-on-pre-edit)
    - [Refusing a held strict file in Claude Code sessions](#refusing-a-held-strict-file-in-claude-code-sessions)
31. [`stale-write-guard-fs` MCP server](#stale-write-guard-fs-mcp-server)
32. [Inline benchmark mode](#inline-benchmark-mode)
33. [Telemetry](#telemetry)
34. [Graceful degradation](#graceful-degradation)
35. [Examples](#examples)
36. [Real-workload benchmarks](#real-workload-benchmarks)
37. [Benchmarking your own workload](#benchmarking-your-own-workload)
38. [`ccs-diagnose` — detect stale reads](#ccs-diagnose--detect-stale-reads)
39. [Conflict-outcome counters — how often did it actually fire?](#conflict-outcome-counters--how-often-did-it-actually-fire)
40. [Replay (v0.8.2+)](#replay-v082)
41. [Evidence export verification](#evidence-export-verification)
42. [Command-line tools](#command-line-tools)
43. [API reference](#api-reference)
44. [Low-level adapter API](#low-level-adapter-api)
45. [CrewAI and AutoGen adapters](#crewai-and-autogen-adapters)
46. [OpenAI Agents SDK adapter (experimental)](#openai-agents-sdk-adapter-experimental)

---

## Installation

Requires Python 3.11+. Pick the integration extra that matches your stack. The library is the same across all of them — only the adapter surface changes.

```bash
# LangGraph (drop-in CCSStore)
pip install "agent-coherence[langgraph]"

# CrewAI adapter
pip install "agent-coherence[crewai]"

# ccs-diagnose CLI (stale-read detector for LangGraph graphs)
pip install "agent-coherence[diagnose]"

# With OpenTelemetry metrics
pip install "agent-coherence[langgraph,otel]"

# With LangSmith tracing
pip install "agent-coherence[langgraph,langsmith]"

# OpenAI Agents SDK adapter (experimental, 0.x)
pip install "agent-coherence[openai-agents]"

# stale-write-guard-fs MCP server (coordinated file access for any MCP client)
pip install "agent-coherence[mcp]"

# BYO-substrate bindings (CoherentRow for Postgres / CoherentObject for S3)
pip install "agent-coherence[coherent-row]"
pip install "agent-coherence[coherent-object]"

# Substrate conformance corpus (for foreign implementations; not part of [all])
pip install "agent-coherence[conformance]"

# Everything (langgraph + crewai + otel + langsmith + benchmark + diagnose + openai-agents + mistral + mcp + coherent-row + coherent-object + evidence)
pip install "agent-coherence[all]"
```

For security-sensitive installs with full transitive hash pinning, see [the security guide](security.md#hash-pinned-install-for-security-sensitive-users) and the bundled `requirements-diagnose.txt`.

---

## Upgrading from 0.18.0

A workspace keeps its state in `.coherence/state.db` by default, and this
release moves that store from registry schema 11, which 0.17.0 to 0.18.0 write,
to schema 12. That step cannot be undone: 0.17.0 to 0.18.0 refuse a store at
schema 12 with `SchemaVersionError`, `reason` `schema_newer`, and leave the file
as it is. So copy `.coherence/` before the first start: stop every Claude Code
session, `CoherentVolume` process and MCP server that uses the workspace, then
the coordinator with `agent-coherence-coordinator --prepare-for-migration`, and
copy the directory with its permissions, for example
`cp -Rp .coherence /path/to/backup/coherence-0.18.0`. Then upgrade the
coordinator and its clients together, as before. A copy put back later has lost
everything recorded since, the [effect-outcome records](#effect-outcome-record)
included, so look those effects up at their targets before any caller begins one
of them again.

To go back, stop the coordinator the same way, put the copy in place of
`.coherence/` as a real directory, not a link to the copy, and reinstall the
release you ran before. The copy holds the workspace key, so keep it private. If
you rotated the key after taking the copy, the copy brings the old key back: with
the copy in place and before you reinstall, run
`agent-coherence-coordinator --rotate-secret` once more, and start nothing until
the old release is installed. That command does not migrate the store, and 0.17.0
does not have it.
[Back up `.coherence/` first](#back-up-coherence-first) has the steps for taking
the copy in full, written for 0.14.1, and what differs on a workspace the Claude
Code plugin's Node coordinator serves: there only `workspace.db` moves, and
`--prepare-for-migration` answers `404`.

Nothing else is needed. The first read-write open by this release migrates the
store: a coordinator does it for `.coherence/state.db`,
`agent-coherence-workspace` for its own `.coherence/workspace.db`, and
`SqliteArtifactRegistry` for a store you open yourself. A read-only open never
migrates, and refuses a schema-11 store with `reason` `schema_older` until then.
Schema 12 adds four columns to the `effect_records` table, empty in every record
the store held before, and changes nothing else.
[`--check-store`](#checking-a-store-before-a-coordinator-starts) says whether a
start would migrate a store.

A store in Postgres is different: it moves to schema version 5, by hand, with
every coordinator on it stopped. See
[Upgrade the store in Postgres](#upgrade-the-store-in-postgres).

A coordinator on a non-loopback address (`--bind-host`) no longer starts without
a certificate or on a SQLite store, and its clients need https. See
[Move a remote coordinator to https](#move-a-remote-coordinator-to-https), and
start there if its store is in Postgres too. Nothing changes for a coordinator on
the default loopback address whose clients are on the same machine. If clients
reach it through a TLS front, check their CA file, which may hold only a CA's
certificate now; [the end of that section](#move-a-remote-coordinator-to-https)
says more.

What a 0.18.0 user can notice:

- **With Postgres, the store's clock decides when a grant has gone stale.**
  `/status` gives `granted_at_unix_ts`, `last_heartbeat_unix_ts` and
  `reclaimed_at_unix_ts` by the store's clock, no longer by the coordinator
  host's, and the operator view adds `store_clock_unix_ts`, the time to compare
  them with. See
  [The store keeps the time](#the-store-keeps-the-time).
- **With Postgres, `coordinator_epoch` is a number that rises when you advance
  it.** It was the store's id, and it comes with the answers to a snapshot
  session and to checkpoint and restore calls. A client that compares it sees it
  change at the upgrade and at every advance. See
  [The coordinator epoch](#the-coordinator-epoch).
- **With Postgres, a commit that names an old `coordinator_epoch` is refused.** A
  coordinator on a non-loopback address also refuses one that names none. A volume
  over https names the number by itself. A client on the coordinator's own machine
  names none and is not asked for one. If you write your own client for a
  coordinator on such an address, have it send `epoch_token` first. See
  [The number a commit names](#the-number-a-commit-names).
- **With Postgres, a start whose sweep is off is refused.** Only the sweep ends
  the grant of an agent that went silent, so a `LifecycleConfig` with
  `sweep_interval_sec` at `0`, or with one of its three timeouts below `1`, gets
  `BackendBindRefused` with cause `config`. So does one with any of the four
  not finite. With SQLite such a start serves, as before.
- **With Postgres, the next hashed read records a file's content,** as it does
  with SQLite since 0.18.0. A file first met without a hash, such as one a Bash
  command read, needed a write through the coordinator before its gates stopped
  holding with `content_claim_absent`. Now the next read that sends the hash is
  enough, and it moves no version. A later change made outside the coordinator is
  then reported, and in strict mode refused.
- **Sweep passes are no longer evenly spaced,** on either store. Each wait is
  drawn at random between half of `sweep_interval_sec` and all of it, so by
  default a pass comes 2.5 to 5 s after the last one, never later than before.
- **With Postgres, a `CoordinatorService` you run yourself sweeps with
  `enforce_liveness`.** `enforce_transient_timeouts` and
  `enforce_stable_grant_timeouts` raise `LivenessSourceMismatch` there and end
  nothing. The Postgres [Limits](#limits) show the call.
- **A registry backend you write must say whose clock its times are on.** The
  [conformance kit](#backend-conformance-kit) now fails a class that declares
  no `liveness_record`.

### Upgrade the store in Postgres

One script moves a store at any earlier schema version to version 5, so a
store provisioned by 0.17.0 or 0.17.1 takes the same steps as one from 0.18.0.
It keeps every row and the store's id, so each workspace's
[pin](#the-workspace-pin) still matches. Nothing applies it for you: until it
has run, a start on the store is refused `store_refused`. Take all the
workspaces on the store through these steps together:

1. **Upgrade the package for every workspace on the store.** This comes first
   because any client can start a coordinator. With this release installed, one
   started before the script has run is refused. With the old package still
   installed, it would serve, and bring an old coordinator back.

2. **Drain every workspace,** and start none until the script has run:

   ```bash
   agent-coherence-coordinator --prepare-for-migration
   ```

   It ends every write grant and stops the coordinator. The script stops none:
   a coordinator checks the store's version only when it connects, so one left
   connected would go on running its old code on the upgraded store.

3. **Check that none is left connected.** As the administrator, with your
   database and the coordinator's login:

   ```sql
   SELECT pid, client_addr, backend_start FROM pg_stat_activity
    WHERE datname = 'coherence' AND usename = 'ccs_app';
   ```

   Each row is a session open under that login, normally a coordinator still
   connected; `client_addr` says from where. Go on when it returns no row.

4. **Take a dump of the store,** as under
   [The workspace pin](#the-workspace-pin), "Moving or restoring a store". It
   is the only way back: to go back, restore it as described there and install
   the release you ran before in every workspace.

5. **Render the script and apply it as the owner,** whole and in one
   transaction, for the schema and the login the store was provisioned with:

   ```bash
   python -c 'from ccs.coordinator.postgres.provisioning import render_upgrade_sql; print(render_upgrade_sql("ccs", "ccs_app"))' > ccs-upgrade.sql
   ```

   ```bash
   psql -d coherence -v ON_ERROR_STOP=1 --single-transaction -c 'SET ROLE ccs_owner' -f ccs-upgrade.sql
   ```

   A failure anywhere leaves the store as it was, and a second run changes
   nothing. Never split the script, and never send it with parameters.

   A script that prints nothing and does not end is waiting for another
   session, usually an earlier run that was never committed. As the
   administrator, this names the session to look at, in `blocked_by`:

   ```sql
   SELECT pid, pg_blocking_pids(pid) AS blocked_by FROM pg_stat_activity
    WHERE cardinality(pg_blocking_pids(pid)) > 0;
   ```

6. **Start again.** The next start of each workspace serves from the upgraded
   store. An earlier release refuses it, so the dump is the only way back.

After a stop without a drain, stamps written before the upgrade are off by the
difference between the host's clock and the store's: a heartbeat until the
agent's next one, a grant time until that hold ends.

### Move a remote coordinator to https

`CCS_TLS_TERMINATED`, `CCS_SERVE_INSECURE` and `CCS_REMOTE_INSECURE` allowed an
unencrypted connection to a coordinator on a non-loopback address. They no longer
do: such a coordinator starts only with a certificate, and a client sends the
secret to it only over https. It also starts only with its state in Postgres, since
SQLite does not compare [the number a commit names](#the-number-a-commit-names).

**A coordinator whose workspace is on a macOS disk cannot serve on a non-loopback
address in this release.** Postgres needs a workspace disk that folds no file names
([the disk rule](#the-disk-rule)), and a macOS disk folds them. Keep such a
coordinator on loopback, on SQLite, behind
[a TLS front on the same machine](#a-tls-front-on-the-same-machine): skip the store
in step 4, and leave out `--bind-host` in step 5.

Moving one takes these steps, in this order:

1. **Stop the coordinator with the release you run now,** before you install this
   one on its machine:

   ```bash
   CCS_REMOTE_COORDINATOR=1 agent-coherence-coordinator --root ~/coordinator --bind-host 10.0.0.1 --prepare-for-migration
   ```

   This release cannot drain a coordinator that speaks plain HTTP. If you
   installed it first, the same command says which process to end instead.

2. **Install this release** on that machine and for every client, and remove the
   three settings wherever they are set.

3. **Replace the secret if the link was not encrypted.** Anyone who read it there
   can use it until you do:

   ```bash
   agent-coherence-coordinator --root ~/coordinator --rotate-secret
   ```

4. **With a store in Postgres, upgrade it now;** see
   [Upgrade the store in Postgres](#upgrade-the-store-in-postgres). This workspace
   is already drained; any other on the same store still has to be. **With a SQLite
   store,** [provision one in Postgres](#provisioning-the-store) and
   [select it](#selecting-postgres). It starts empty. The versions, write grants,
   handoffs, checkpoints and effect records stay behind in `state.db`, which is not
   changed, and nothing copies them. Your files are not touched; each starts again at
   version 1 when it is next read. [Switching stores](#switching-stores) says which effect
   records to settle first.

5. **Start the coordinator with a certificate and key,** as under
   [A coordinator that serves https](#a-coordinator-that-serves-https). One that
   already sits behind a TLS front on its own machine can instead stay on
   loopback, and on SQLite: drop `--bind-host`, and see
   [A TLS front on the same machine](#a-tls-front-on-the-same-machine). A front on
   another machine reached the coordinator over plain HTTP, which gets no answer
   now: move it to the coordinator's machine, or point the clients at the
   coordinator itself. A VPN does not replace the certificate either.

6. **Give every client** the new port, the new secret if you replaced it, the CA
   file and `CCS_REMOTE_TLS=1`; see [What each client sets](#what-each-client-sets).

A client that already used https is refused now if its CA file holds the server's
own certificate, or any certificate that is not a CA's. Put the CA's certificate
there instead.

---

## Upgrading from 0.17.1

This release moves a 0.17.1 store in `.coherence/state.db` to registry schema 12,
which cannot be undone, so read [Upgrading from 0.18.0](#upgrading-from-0180)
first and copy `.coherence/`. A store in Postgres takes
[the script above](#upgrade-the-store-in-postgres). Upgrade the coordinator and
its clients together, and pair it with plugin 0.8.1. Coming from 0.17.0, read
[Upgrading from 0.17.0](#upgrading-from-0170) as well; from 0.16.1 or earlier,
read [Upgrading from 0.16.1](#upgrading-from-0161) first and back up
`.coherence/`.

What a 0.17.1 user can notice:

- **A committed policy file is read only up to 64 KiB.** A `tracked.yaml`,
  `ignored.yaml` or `strict_mode.yaml` past that, or past the alias and `%TAG`
  bounds, loads as no entries and counts as one rejected pattern. Check the
  rejected count on the Policy line of `agent-coherence-status` after
  upgrading.
- **Gates hold on a file whose content was never recorded.** `gate()`,
  `check_fence()` and `swg_gate` hold with `hold_cause`
  `content_claim_absent` until the file is written through the coordinator.
  Against a Python coordinator from before 0.17.0 they hold on every file, so
  restart a running coordinator on this version when you upgrade its clients.
- **The next hashed read records a file's content.** A file first met without
  a hash, such as one a Bash command read, now has its content recorded by the
  next read that sends one. A later change made outside the coordinator is
  then reported, and in strict mode `write_cas()`, `write_cas_at()`, a
  one-file `atomic_publish()` and `swg_write_cas` refuse it.
- **A workspace restore ends the reads of the files it writes.** A session
  that had read such a file reads it again before its next edit. A restore
  store of your own passed to `WorkspaceVersioner` must add
  `end_reads_of_restored_file` and accept `reads_ended`.
- **A `CoherentVolume` write keeps the file's permission bits.** It fails,
  leaving the file as it was, when it cannot read or set them.
- **The S3 bucket policy `conditional_write_bucket_policy` emits has
  changed.** If you applied it, regenerate it and the writer IAM policy, as the
  [walkthrough](usage/byo-substrate.md#provision-the-bucket-down-to-what-the-binding-needs)
  shows.

The [CHANGELOG](../CHANGELOG.md) has the full upgrade note and every change,
including the Security entries.

---

## Upgrading from 0.17.0

This release moves a 0.17.0 store to registry schema 12, which cannot be undone,
so read [Upgrading from 0.18.0](#upgrading-from-0180) first and copy
`.coherence/`.
Upgrade the coordinator and its clients together, as before. Plugin 0.8.0
stays the plugin to pair with it. Coming from 0.16.1 or earlier, read
[Upgrading from 0.16.1](#upgrading-from-0161) first and back up `.coherence/`.

What a 0.17.0 user can notice:

- **A `.coherence` at any depth is coordinator state.** A path with a
  `.coherence` component below the root, in any letter case or with trailing
  dots or spaces, raises `WorkspacePathRefused` (`kind` `coordinator_state`)
  from a `CoherentVolume` method, where 0.17.0 read and wrote it, and the
  volume no longer creates such a directory. The MCP path tools answer it
  `invalid_path`. A checkpoint taken earlier whose members include such a
  path restores them as `target_lost`, and `agent-coherence-workspace`
  refuses them at capture with exit `2`. Rename a directory of yours that
  carries the name.
- **A hard-linked second name for a state file is refused.** A file the
  volume or the MCP tools read that is another name, made by a hard link, for
  a file directly inside the workspace's `.coherence` raises
  `WorkspacePathRefused` with `kind` `state_file_link` before a byte is read.
  An ordinary hard-linked workspace file reads and writes as before. Give the
  workspace its own copy instead of a link.
- **`--prepare-for-migration` ends a coordinator a 0.16.1 stop left behind.**
  Once it confirms that the process `server.pid` names is this workspace's
  detached worker, holding the lock with no port open, it sends it `SIGTERM`
  and exits `0` when the lock is free. When it cannot confirm that, it leaves
  the process running, prints the `ps` and `kill` to run by hand, and exits
  `2`. A start in that state exits `2` at once and names the worker.
- **The workspace key can be replaced.** `agent-coherence-coordinator
  --rotate-secret`, or `rotate_secret(root)`, writes a new key to
  `.coherence/hook.secret` while no coordinator serves the workspace; see
  [Rotating the workspace key](#rotating-the-workspace-key). No existing
  exit code changes.
- **The coordinator's `401` warning has new wording.** It names a missing or
  unknown key and says to restart the coordinator, or reopen a client that
  kept a key from before a rotation. The `auth: 401` prefix is unchanged, so
  match on that rather than on the rest of the line.

The [CHANGELOG](../CHANGELOG.md) has every change, including the Security
entries.

---

## Upgrading from 0.16.1

This release moves the workspace store to registry schema 12, which has the
table that holds [effect-outcome records](#effect-outcome-record). That move
cannot be undone, so take a copy of the store first. Upgrade the coordinator
and every client that talks to it together: the Claude Code hook client, the
console scripts, `CoherentVolume` with the MCP server built on it,
`CoherentRow` and `CoherentObject`. The changes a 0.16.1 user can notice are
under [What changes for a 0.16.1 user](#what-changes-for-a-0161-user); the
[CHANGELOG](../CHANGELOG.md) has every change.

### Back up `.coherence/` before the first start

This release moves the workspace store from registry schema 10, which 0.16.0
and 0.16.1 write, to schema 12, through schema 11. The two steps add one table,
`effect_records`, and change no other table. A coordinator of this release migrates
`.coherence/state.db` the first time it opens it, and
`agent-coherence-workspace` migrates its own `.coherence/workspace.db` the
same way; a store an embedder opens with `SqliteArtifactRegistry` migrates on
its first read-write open. There is no step back down: 0.16.0 and 0.16.1
refuse a store at schema 12 with `SchemaVersionError`, `reason`
`schema_newer`, and leave the file as it is. From then on the only ways back
are to upgrade again, or to restore a copy taken before the upgrade and lose
everything recorded since.

A read-only open never migrates. Until a writer of this release has opened a
schema-10 store, `SqliteArtifactRegistry(path, read_only=True)` and the tools
that open a store that way, such as `agent-coherence-replay resolve`, refuse it
with `reason` `schema_older`. `agent-coherence-coordinator --check-store`
answers `will_migrate`, exit `11`, for it (see
[Checking a store before a coordinator starts](#checking-a-store-before-a-coordinator-starts)).

On a workspace the Claude Code plugin's Node coordinator serves, `state.db` is
that coordinator's own store, which a Python coordinator refuses rather than
migrates, so only `workspace.db` moves.

To take the copy, follow the four steps under
[Back up `.coherence/` first](#back-up-coherence-first): stop every Claude
Code session, `CoherentVolume` process and MCP server that uses the workspace;
stop the coordinator with `agent-coherence-coordinator
--prepare-for-migration`; copy the directory with its permissions, for example
`cp -Rp .coherence /path/to/backup/coherence-0.16.1`, and keep the copy as
private as the original; then upgrade the package and the plugin. The 0.16.1
command you run before upgrading reports a clean stop while the detached
worker keeps running and holds the workspace lock, so a coordinator of this
release cannot start there (`--check-store` answers `live`). After running
it, if `ps -p "$(head -n 1 .coherence/server.pid)" -o command=`
names `ccs.cli.coherence_coordinator`, end that process with
`kill "$(head -n 1 .coherence/server.pid)"`, and only then copy `.coherence/` and
upgrade. If you upgrade first, the `--prepare-for-migration` of 0.17.1 and later
ends that process for you (see [A coordinator a 0.16.1 stop left running](#a-coordinator-a-0161-stop-left-running)). To go back, stop the coordinator the same way, put the copy in place
of `.coherence/` as a real directory, not a link to the copy, and reinstall
the release you ran before.

Putting the copy back forgets every effect-outcome record begun after it was
taken, so a begin on one of those keys is admitted again. Reconcile those
effects with their providers before any caller begins one of them again.

### A coordinator a 0.16.1 stop left running

The `--prepare-for-migration` of 0.16.1 and earlier closes the coordinator's
port but leaves its detached worker running and holding the workspace lock,
and `.coherence/server.pid` still names the worker's pid and port. If you
upgrade without ending that worker, the commands of 0.17.1 and later find it.
Once they confirm it as this workspace's coordinator, as described below:

- `agent-coherence-coordinator --prepare-for-migration` sends it `SIGTERM`,
  waits up to 15 seconds for the workspace lock to be free, and exits `0` once
  it is, or `2` if it is not.
- A start exits `2` at once, naming the worker's pid and port and the command
  that ends it.
- `--check-store` still answers `live`, exit `15`, reason
  `coordinator_running`, and its message names the worker.

A worker is confirmed when `server.pid` names it with a port, the workspace
lock is held, and the worker has `server.pid` open, as the lock holder does.
Its command line must be the detached worker's,
`-m ccs.cli.coherence_coordinator --_daemonized --root` followed by this
workspace's directory. Only then is it checked for listening: it must listen
on no TCP socket, and a connection to the port `server.pid` names must be
refused. So a coordinator that still serves is never ended, even when its port
line in `server.pid` was edited to name a port nothing listens on.

Just before the signal, `--prepare-for-migration` pins the process and runs
every check again, so a process that takes the pid in between is not
signalled. On Linux the signal goes through a pidfd, which needs Linux 5.3 or
later. macOS has no pidfd: the process start time must match one read again
just before `kill`, which leaves only the moment between that read and the
signal.

The command line, open files and sockets are read on Linux and macOS. When the
pid, the command line or the open files fail a check, when the command line,
open files or sockets cannot be read, or when the process cannot be pinned,
`--prepare-for-migration` leaves the process running, says why, prints the
`ps` and `kill` to run by hand, and exits `2`, and a start and `--check-store`
answer as before. A coordinator that listens, or whose port answers or does
not answer in time, is neither ended nor named.

### The Claude Code plugin

Plugin 0.7.1 works with this release: the Node coordinator keeps its own
store, which the schema change does not touch. Pair this release with plugin
0.8.0 or later to get the same `**/` matching in the Node coordinator and the
Node hook client, and the Node hook client's refusal of held strict files.
With an older plugin, the Node coordinator and the Node hook client still
match `**/plan.md` against names such as `myplan.md`, so they can disagree
with this release on those names, including a `CoherentVolume` from this
release attached to that Node coordinator.

### What changes for a 0.16.1 user

**Writes and paths**

- **A plain write while a commit lands.** On this package's coordinator, a
  `CoherentVolume.write()` made while another session's compare-and-swap
  commit of the file is still reaching disk raises `CommitLanding`, a
  `StaleView` carrying `path`, `committed_version` and `expires_in_sec`, in
  both `on_error` modes, where it used to succeed, and writes nothing.
  `swg_write` answers it as `reason: commit_landing`,
  `recover: read_then_merge`. Wait about a second, then `read_with_version()`
  and `write_cas_at()` at the version that read returns (see
  [Mixing plain and compare-and-swap writers](#mixing-plain-and-compare-and-swap-writers)).
- **The coordinator's state directory.** Every `CoherentVolume` method that
  takes a path raises `WorkspacePathRefused`, a `CoherenceError` with `reason`
  `workspace_path_refused`, for a path that resolves into `.coherence` in any
  letter case (`kind` `coordinator_state`) or has a link on it that the
  resolve did not follow (`kind` `link_on_path`), before it sends anything.
  The MCP path tools answer it as `invalid_path`, `recover: fix_path`. A write
  now stages its bytes in `<name>.<16 hex digits>.tmp`, and the volume needs
  read permission on every directory on a file's path: a directory that may
  be searched but not listed answers `EACCES`. A single-file `atomic_publish`
  refused at the file raises the refusal itself, a multi-file one
  `PublishMaterializationError`.
- **`**/` matches whole directories.** In a policy pattern or a `managed`
  glob, a `**/` that starts a path segment and has more pattern after it
  matches zero or more whole directories: `**/plan.md` no longer matches
  `myplan.md`, and `docs/**/plan.md` no longer matches `docs/myplan.md`. A
  file that matched only the old way is no longer tracked, strict or managed;
  name it in the pattern if you want it coordinated.
- **Deeply nested policy files.** A `tracked.yaml`, `ignored.yaml` or
  `strict_mode.yaml` nested deeper than 64 levels, or one with an alias to a
  list or mapping, loads as not valid YAML.

**Remote coordinator mode**

Remote coordinator mode (`CCS_REMOTE_COORDINATOR=1`) stays experimental and
off by default.

- `CCS_REMOTE_SECRET_FILE` and `CCS_REMOTE_CA_FILE` must name regular files.
  A symlink, FIFO or pipe, socket, device or directory is refused at once, and
  on macOS that includes process substitution (`<(...)`): write the content to
  a file. A CA bundle with no certificate text, or one that is not ASCII
  text, raises `TlsConfigError`. A secret that is not one line of printable
  ASCII text, or not UTF-8, leaves the client with no bearer and logs a
  warning.
- `resolve_remote_endpoint` raises `CoordinatorUnavailable` for a secret with
  a line break, a tab, another control character or a non-ASCII character, as
  it did for an empty one. In local mode too, a `.coherence/hook.secret` like
  that, or one that is not UTF-8, makes `resolve_endpoint` raise
  `CoordinatorUnavailable` naming the file, and an endpoint built any other
  way with such a bearer is refused at its first request with
  `CoordinatorUnavailable`, `never_sent` set.

**Claude Code hooks**

- **A `pre-edit` the coordinator did not decide.** For a `5xx`, a transport
  failure other than a refused connection, or the coordinator's failure
  envelope, this package's hook client now prints the could-not-verify
  advisory as added context, where it printed `{}` for a `5xx` or a transport
  failure and passed the failure envelope through. The edit still goes ahead.
  The plugin's Node hook client is unchanged.
- **New wording.** The held-file deny (`.coherence/hook_on_held`) now says the
  file comes free when the holder lets go of it, or at the latest once it has
  held it for 30 minutes. A script or prompt that matches this text byte for
  byte must accept the new wording.

**Python API**

- `CasConflict` gains `current_token` and compares it, so an exact `==`
  against `CasConflict()` no longer matches a refusal from `CoherentRow`,
  which reports the row version it found. Use `isinstance`, and never pass
  `current_token` back as `expected_token`.
- `CoherentRow.read()` raises `CoherenceError` for a value column that does
  not hold bytes. The value column must be `bytea` and the version column an
  integer.
- An in-process `commit()` that passes no content hash records the hash of
  the body it commits, where it kept the previous commit's hash. The
  `Artifact` the framework adapters return carries that hash.
- `StaleReadGeneration` has a class-level `reason`, `"stale_read_generation"`.
- A compare-and-swap's `CommitUnconfirmed` message now gives the committer's
  own recovery.
- `CoherentVolume`'s split-pair read refusal and `gate()`'s split-pair hold
  now say to retry for up to about a minute. A script or prompt that matches
  these texts byte for byte must accept the new wording.

**Registries you write**

- The registry protocol gains `basis_rows` and `commit_cas_if_basis`. A
  registry you write for an in-process `CoordinatorService` against 0.16.1
  must add both before the basis calls work on it, and fill
  `BasisRow.content_hash`: a backend that leaves it unset holds every member
  that names a hash with `content_claim_absent`.
- `RegistryBase` gains only those two members. Effect-outcome records are a
  separate, optional capability, `EffectRecordStore`; on a registry without
  it, the effect calls raise `EffectRecordUnsupported`.

**Coordinator answers and starts**

- Every `/status` view adds `pre_edit_commit_landing`,
  `pre_edit_commit_landing_refusals_total`,
  `commit_landing_expired_admits_total` and `effect_reconciler_named`.
- A coordinator start reads `.coherence/effect-reconciler.json`. A file there
  that does not name one reconciler refuses the start with
  `CoherenceDirRefused`, `kind` `effect_reconciler_invalid`, and
  `--check-store` answers `coherence_dir_refused`. With no such file nothing
  changes.
- Keeping coordinator state in Postgres is new, experimental and off by
  default; with nothing selected, a coordinator keeps its SQLite store as
  before (see
  [Keeping coordinator state in Postgres](#keeping-coordinator-state-in-postgres)).

**Console scripts**

- `agent-coherence-coordinator --prepare-for-migration` now stops the
  coordinator's process, not only its port, and exits `2` when the workspace
  lock is still held, or cannot be checked, 15 seconds after the port closed.
  The 0.16.1 command you run before upgrading reports a clean stop while the
  detached worker keeps running and holds the workspace lock, so a coordinator
  of this release cannot start there (`--check-store` answers `live`). After
  running it, if `ps -p "$(head -n 1 .coherence/server.pid)" -o command=`
  names `ccs.cli.coherence_coordinator`, end that process with
  `kill "$(head -n 1 .coherence/server.pid)"`, and only then copy `.coherence/` and
  upgrade. From 0.17.1 the command ends such a process itself, once it confirms
  the process as this workspace's coordinator, and a start or `--check-store`
  names it (see [A coordinator a 0.16.1 stop left running](#a-coordinator-a-0161-stop-left-running)).
- `agent-coherence-replay` now checks versions won by compare-and-swap
  commits, so a trace that replayed clean, exit `0`, can now report a version
  regression or a stale read among them and exit `1`. A compare-and-swap that
  reads its comparand in the tick it commits can show as an AMBIGUOUS
  stale-read entry, which leaves the exit code unchanged.

**MCP server**

- Two new tools, `swg_effect_begin` and `swg_effect_settle`, make thirteen. A
  host that lists tools by name must add them.
- A host that matches `reason` or `recover` must accept `commit_landing` and
  `read_then_merge` from `swg_write`. `swg_status` adds
  `guards_commit_landing`, and `swg_read` reports `registration` when the
  coordinator reports one.

**Building from source**

- Building from source needs setuptools 77 or newer, which build isolation
  fetches by default.

---

## Upgrading from 0.15.0

Upgrade every part of a workspace's setup together: the coordinator, every
client that talks to it (the Claude Code hook client, the console scripts,
`CoherentVolume` with the MCP server built on it, `CoherentRow` and
`CoherentObject`), and the Claude Code plugin. Mixed releases lose protection
or stop working:

- a 0.15.0 `CoherentVolume`, MCP server, `CoherentRow` or `CoherentObject`
  compares paths exactly as it spelled them, while this coordinator records a
  file under the disk's spelling, so the older client can miss a file it wrote
  or a record `/status` lists; the substrate session an older `CoherentRow` or
  `CoherentObject` runs under sends no `name_kind`, so on a disk that folds names two keys that differ only by
  case or Unicode form share one record, which gives spurious conflicts, never
  a lost write (see [One file, many spellings](#one-file-many-spellings));
- a 0.15.0 client keeps sending the workspace secret to a coordinator that has
  exited (see
  [A client sends nothing to a coordinator that exited](#a-client-sends-nothing-to-a-coordinator-that-exited));
- a volume built with `on_held="refuse"`, or the MCP server started with
  `SWG_ON_HELD=refuse`, will not attach to a 0.15.0 coordinator or to the
  Claude Code plugin's Node coordinator through 0.6.0, since neither refuses an
  opted-in pre-edit: the volume raises `RefuseModeUnsupported`, and the server
  prints one line and exits `2`;
- against a 0.15.0 coordinator, `release()` and `close()` leave the volume's
  copy of each file `INVALID`, so call `reacquire()` before writing it again,
  and the attempts a volume ends stay on the coordinator.

Pair 0.16.0 with Claude Code plugin 0.7.0 or later. Its Node coordinator and
Node hook client make the same changes: one record for every spelling of a
file, the refusal of a linked `.coherence`, a read kept on a holder's own
release, the attempts a volume ends forgotten, and no request sent to a
coordinator that has exited. From 0.7.0 the Node coordinator also advertises
`pre_edit_if_unheld` and serves the operator view of `/status` a volume with
`managed` globs attaches by; through 0.6.0 it answers that view `501`, so a
strict volume with `managed` globs raises at construction and a degrade one
runs detached (see [A volume on the Node coordinator](#a-volume-on-the-node-coordinator)).

### No store migration

The registry schema stays at 10, the schema 0.15.0 writes, so nothing
migrates, and 0.15.0 still opens a store this release has opened. A start of
this release adds one table, `artifact_name_kinds`, which 0.15.0 ignores, and
on its first start merges the records an older build split for one file (see
[One file, many spellings](#one-file-many-spellings)); going back to 0.15.0
keeps the merged record. Each read-write open of the store also locks a
`state.db.writer-lock` file beside it.

### What changes for a 0.15.0 user

**The workspace and its store**

- **A linked `.coherence`.** A coordinator start refuses a workspace whose
  `.coherence` is a symbolic link or not a directory, or holds a link, FIFO,
  socket or device directly inside it, before it writes anything. These links
  worked before and stop working now: `.coherence` itself, and a link at
  `state.db`, `hook.secret`, `audit.log` or any other file in it. To keep the
  state on another disk, mount a directory at `.coherence`; otherwise, with no
  coordinator running, put a copy of each file in place of its link, and move
  `state.db` together with its `-wal` and `-shm`. See
  [`.coherence` must be a real directory](#coherence-must-be-a-real-directory).
- **One writer per store.** A second read-write `SqliteArtifactRegistry` on one
  store, in this process or another, raises `StoreHeldError`. Open the others
  with `read_only=True`, or go through a coordinator. A coordinator start waits
  up to `LifecycleConfig.store_holder_wait_sec` (10 s) for another handle to
  close the store, then raises it; `agent-coherence-workspace` verbs that write
  wait up to 30 s for each other, then exit `2` with `reason` `store_held`.
- **A coordinator that restarts.** A `CoherentVolume` or substrate session
  attached to a coordinator that restarts, even on the same port and secret,
  is refused from then on: build a new one. A `server.pid` written by hand for
  a coordinator that does not hold its lock no longer counts as a running
  coordinator.
- **A policy file a volume cannot load.** A `CoherentVolume` or substrate
  session that cannot read or parse `.coherence/tracked.yaml` or
  `strict_mode.yaml` refuses it and starts nothing, where it used to replace the
  file with its own globs. Fix the file, then build a new volume.

**Coordinator answers**

- **A holder's own release keeps a read.** A Stop, a SubagentStop and a failed
  edit leave the holder `SHARED` at the version it held, not `INVALID`:
  `/status` lists it as `SHARED`, and a commit refused after the caller's own
  release names `SHARED` in its reason.
- **`fold_merge`.** Code that reads state-log or `/status` reclaim triggers
  must accept the new trigger `fold_merge`.
- **Timed-out hooks.** A `pre-read`, `pre-bash` or `pre-grep` that times out no
  longer carries `permissionDecision: "allow"`, so Claude Code applies its own
  permission settings to the call; it and a timed-out `pre-edit` carry the
  "could not verify" advisory as added context only. A timed-out `pre-edit`
  that sends `"if_unheld": true` is refused as `unavailable`.
- **New request fields.** A `session-stop` may carry `"ended": true` with an
  `agent_id`, and a hook request may carry `"name_kind": "key"`. A non-boolean
  `ended`, `ended` without `agent_id`, or any other `name_kind` gets HTTP `400`,
  and so does a `pre-edit` that sends `"if_unheld": true` without a caller
  principal. Requests without these fields answer as before.
- **The effect fence.** The hold vocabulary has a ninth reason, `split_pair`,
  checked after `version_moved` and before `read_denied`. Code that matches
  reasons one by one must accept it. See
  [Hold reasons](#hold-reasons--the-published-vocabulary).
- **New keys.** Every `/status` view adds `pre_edit_if_unheld`, `fold_profile`,
  `fold_table_unicode` and `pre_edit_other_holder_denials_total`, and
  `?detail=full` adds `foreign_writes` per file; commit refusals add
  `captured_generation` and `owner_generation`.

**Python API**

| What happened (strict mode unless noted) | 0.15.0 raised | 0.16.0 raises |
|---|---|---|
| no usable answer to a request that commits nothing, or no coordinator to start or attach | `CoherenceError` | `CoordinatorUnreachable` |
| a commit sent and left unanswered, or answered with an HTTP 5xx or the coordinator's failure envelope (the envelope in either mode) | `CoherenceError`; `CommitPreempted` for a `write()` post-edit answered with the envelope | `CommitUnconfirmed` |
| a request that commits nothing answered with the failure envelope or an HTTP 5xx | `CoherenceError`; a failed release of an earlier write grant was only logged | `CoordinatorFailed` |
| a commit refused by the volume's own unreleased write grant (either mode) | `CasRetriesExhausted` or `CasVersionConflict` with `other_holder` | `CoordinatorFailed` |
| a `read()` with `on_stale_read="raise"` refused as a split pair | `StaleView`, `reason` `stale_view` | `StaleView`, `reason` `split_pair` |
| a `404` on `/session/begin`, `/session/commit_all` or a `/handoff/*` route, in degrade mode | `CommitUnconfirmed` | `CoherenceError` naming the route |
| a start refused for its `.coherence` | — | `CoherenceDirRefused` |

Each is a `CoherenceError`, so `except CoherenceError` still catches every one;
narrower handlers need the new types. See
[When the coordinator does not answer](#when-the-coordinator-does-not-answer)
and [When the coordinator answers with a failure](#when-the-coordinator-answers-with-a-failure).

- `write()` returns a `WriteResult` (`path`, `disk_differs`) instead of `None`.
  When its commit was not recorded, its error says to write the path again, not
  to re-read it.
- `ConflictDetail` compares `captured_generation` and `owner_generation` too,
  so an exact `==` against `ConflictDetail(reason, version)` no longer matches a
  refusal for a committer with a recorded claim.
- `CoordinatorService.commit` raises its not-held refusal as
  `CommitNotAllowed`, a `CoherenceError` with the same message.
- Leaving `coherent_workspace()`, or calling `uninstall()`, closes the volume
  and gives back its write grants; close a managed file the shim opened for
  writing inside the block. See
  [Letting go: `release()` and `close()`](#letting-go-release-and-close).
- `StoreNeedsRecoveryError.reason` defaults to `unreadable` (it was
  `wal_recovery`), and is `wal_recovery` only for SQLite's
  `SQLITE_READONLY_RECOVERY`.
- `lifecycle.read_port_from_file` and `coordinator_backend` answer `None` for a
  `server.pid` that is a link or over 4096 bytes.
- A registry you implement against `RegistryBase` must implement
  `forget_agent(agent_id) -> int`, refusing with `ForgetRefused` and deleting
  nothing while the identity holds `EXCLUSIVE` or `MODIFIED`; report
  `captured_generation` and `owner_generation` on commit refusals; and move the
  ownership epoch whenever a trigger in `EPOCH_BUMP_TRIGGERS` takes an agent
  out of `EXCLUSIVE` or `MODIFIED`, into `SHARED` as well as `INVALID`. The
  backend conformance kit checks all three.

**Console scripts**

- `agent-coherence-coordinator` exits `2` for a refused `.coherence`,
  `--prepare-for-migration` included, and for a store another handle holds.
  The new `--check-store` exits `0` or `10` to `17` (see
  [Checking a store before a coordinator starts](#checking-a-store-before-a-coordinator-starts)).
- `agent-coherence-replay resolve` reports a store under a directory it cannot
  search, or one it cannot stat, as `needs_recovery`, exit `12`, where it
  exited `4` with `internal_error`; a directory or unreadable file at the
  store's path is `needs_recovery` where it was `db_corrupt`, still exit `12`.
- `agent-coherence-migrate-rules --apply` exits `2`, reading and writing
  nothing, when it cannot take its lock, where it went on without one.
- `agent-coherence-workspace` exits `2` with `reason` `coherence_dir_refused`
  or `store_held`.
- The `ccs-diagnose` launcher now calls `ccs.cli.diagnose:console_main`: for an
  editable install, run `pip install -e .` again.

**MCP server**

- A new tool, `swg_release`, makes eleven. `swg_status` adds `on_held` and
  `held`, and `holder_agent_id` and `held_by` on each path someone holds for
  writing.
- A host or agent that matches `reason` or `recover` must accept:
  `commit_unconfirmed` where `swg_write` and `swg_write_cas` answered
  `internal_error` for a commit that may have landed (`recover: write_again`
  on `swg_write`, `read_then_retry` on `swg_write_cas`); `coordinator_unavailable`
  with `recover: stop_and_report`, not retryable, once an attached server's
  coordinator is gone; `coordinator_failed` with `recover: stop_and_report`
  for a failed read or a failed release of an earlier grant;
  `release_unconfirmed` with `recover: release_again` from `swg_release`; and,
  on a refuse-mode server, `other_holder` with `recover: wait_then_reacquire`
  and `link_out_of_managed`.
- A `SWG_ON_HELD` other than unset, empty, `displace` or `refuse` stops the
  server at start with exit `2`.
- The server closes its volume when the host ends it normally, so the files it
  wrote go back to other agents at once.
- The MCP Registry lists the server as
  `io.github.cohexa-ai/stale-write-guard-fs`.

---

## Upgrading from 0.14.1

Upgrade every part of a workspace's setup together: the coordinator, every
client that talks to it (the Claude Code hook client, the console scripts, and
`CoherentVolume` with the MCP server built on it), and the Claude Code plugin.
Mixed releases lose protection or stop working:

- a 0.15.0 MCP server, or a 0.15.0 `CoherentVolume` that declares managed
  globs, will not attach to a 0.14.1 coordinator, because it cannot confirm
  there that those globs are enforced: the MCP server and a strict volume
  fail closed, and a degrade-mode volume runs detached, with coherence
  enforcement off (see [Coherent workspace](#coherent-workspace-coherentvolume));
- clients from both releases cannot share a session: once the 0.15.0 client
  claims a [caller principal](#caller-principal) for it, a 0.15.0
  coordinator refuses the 0.14.1 client's writes and releases in that
  session's name (below);
- a plugin 0.5.0 hook client still works against a 0.15.0 coordinator, but it
  never claims a principal, so its sessions get no principal checks. Once a
  0.15.0 client, such as a [handoff command](#handoff-commands), claims one for
  its session, the coordinator refuses that hook client's edits, commits and
  releases with `400`, and the hook client lets each edit go ahead
  uncoordinated, as it does on any error.

Pair 0.15.0 with Claude Code plugin 0.6.0 or later. From 0.6.0 the plugin's own
`agent-coherence-status`, `agent-coherence-track` and `agent-coherence-untrack`
behave like the Python console scripts in three ways: untrack exits `3` when
the coordinator refuses it for a strict path, status exits `2` on a
[degraded answer](#when-the-registry-is-busy), and track and untrack escape
the text they print from the coordinator. Plugin releases through 0.5.0 do
none of these: their untrack exits `2` on that refusal, their status exits `0`
on a degraded answer, and their track and untrack print the coordinator's text
as sent.

### Back up `.coherence/` first

This release moves the workspace store from registry schema 7, which 0.14.1
writes, to schema 10. A 0.15.0 coordinator migrates `.coherence/state.db` the
first time it opens it, and `agent-coherence-workspace` migrates its own
`.coherence/workspace.db` the same way. There is no step back down: 0.14.1
refuses a store at schema 10 with `SchemaVersionError: unexpected schema
version 10 …` and leaves the file as it is. From then on the only ways back
are to upgrade again, or to restore a copy taken before the upgrade and lose
everything the coordinator recorded since.

On a workspace the Claude Code plugin's Node coordinator serves, `state.db` is
that coordinator's own store, which a Python coordinator refuses to open
rather than migrate, so only `workspace.db` moves. There, skip step 2 below:
the Node coordinator never opens `workspace.db`, and it answers
`--prepare-for-migration` with `404`.

To take that copy:

1. Stop every Claude Code session, `CoherentVolume` process and MCP server that
   uses the workspace.
2. Stop the coordinator: `agent-coherence-coordinator --prepare-for-migration`
   releases every write grant it holds and shuts it down, and does nothing when
   no coordinator is running. From this release it reports a clean stop only
   once the coordinator has let go of the workspace lock, so a new one can
   start, and exits `2` if the lock is still held, or cannot be checked, 15
   seconds after the port closed. The command of 0.14.1 to 0.16.1, which you
   run before upgrading, reports a clean stop while the detached worker keeps
   running and holds the workspace lock, so a coordinator of this release
   cannot start there (`--check-store` answers `live`). After running it, if
   `ps -p "$(head -n 1 .coherence/server.pid)" -o command=` names
   `ccs.cli.coherence_coordinator`, end that process with
   `kill "$(head -n 1 .coherence/server.pid)"`, and only then copy
   `.coherence/` and upgrade. If you upgrade first, the
   `--prepare-for-migration` of 0.17.1 and later ends that process for you (see
   [A coordinator a 0.16.1 stop left running](#a-coordinator-a-0161-stop-left-running)). Do this before upgrading even if you skip the
   copy: a 0.14.1 coordinator left running keeps serving the upgraded clients
   until it exits.
3. Copy the directory with its permissions, for example
   `cp -Rp .coherence /path/to/backup/coherence-0.14.1`. The copy holds
   `state.db`, and `workspace.db` if you used `agent-coherence-workspace`, with
   any `-wal` and `-shm` files beside them, and the coordinator's secret, so
   keep it as private as the original (see
   [security.md](security.md#local-config-and-data-files)). Restoring the copy
   brings back the key it holds: if you rotated the key since, rotate it again
   before you reinstall 0.14.1, which has no command for it
   (see [Rotating the workspace key](#rotating-the-workspace-key)).
4. Upgrade the package and the plugin. The next client that needs a
   coordinator starts a 0.15.0 one, which migrates the store.

To go back, stop the coordinator the same way, put the copy in place of
`.coherence/` as a real directory, not a link to the copy (see
[`.coherence` must be a real directory](#coherence-must-be-a-real-directory)),
and reinstall 0.14.1 and the plugin release you ran with it.
A 0.15.0 coordinator reports the schema of the store it serves as
`registry_schema_version` in every `/status` view (see
[Status, track and untrack commands](#status-track-and-untrack-commands)).

### Checking a store before a coordinator starts

`agent-coherence-coordinator --check-store` says what starting a coordinator
of the installed build would do to `.coherence/state.db`, without starting one
and without creating or changing anything in the workspace. It copies the
store (and any `-wal` or `-journal` file beside it) to a private temporary
directory, runs the same open a coordinator start runs on the copy, and
removes the copy when it finishes. A check that is
killed leaves the copy behind (see
[security.md](security.md#store-check-copy)). Run it after upgrading the
package and before any client starts a coordinator, and ask before a
migration: it is one-way.

| Outcome | Exit | What a start would do |
|---|---|---|
| `current` | 0 | open the store as it is |
| `fresh` | 10 | create the schema (no store, an empty file, or a store with no schema yet) |
| `will_migrate` | 11 | migrate the store forward; a coordinator that expects the old schema refuses it from then on |
| `newer` | 12 | refuse it: a newer build wrote it |
| `foreign` | 13 | refuse it: the Claude Code plugin's Node coordinator wrote it; a running Node coordinator that holds the workspace lock reads `live` instead |
| `unusable` | 14 | fail on the store itself; `reason` says how |
| `live` | 15 | join the coordinator already serving the workspace, and migrate nothing while it runs: a Python coordinator, or the Claude Code plugin's Node coordinator from 0.7.0, which holds the same lock where it can take one; the check does not read the store (see below). When the lock holder is confirmed as this workspace's detached coordinator with nothing listening on its port, a start fails instead, and `message` names it |
| `cannot_tell` | 16 | unknown: the check could not observe the answer; `reason` says why |
| `coherence_dir_refused` | 17 | refuse the workspace before it looks for a running coordinator or opens the store: `.coherence` is a symbolic link or not a directory, or holds a link, FIFO, socket or device directly inside it (see [`.coherence` must be a real directory](#coherence-must-be-a-real-directory)), or `.coherence/effect-reconciler.json` cannot be read as one reconciler (see [Naming a reconciler](#naming-a-reconciler)); `message` is the text a start prints, naming the path |

`coherence_dir_refused` comes before `live`: like a start, the check looks at
`.coherence` before anything else, and it looks again before each copy of the
store. The reconciler file is the exception. A start reads it only when it
would open the store, so the check reads it after it finds no coordinator
running and no other handle on the store, and a running coordinator answers
`live` whatever the file holds.

`live` says only that a coordinator is running now, so it carries no store
schema. After an upgrade, that coordinator can be one of the old build: it
keeps the store at its own schema until it exits, and the next start of this
build then migrates the store without asking. To learn what that start will
do, stop the coordinator with `agent-coherence-coordinator
--prepare-for-migration` (see [Back up `.coherence/` first](#back-up-coherence-first))
and check again. A detached coordinator of this workspace that holds the lock
with nothing listening on its port, as the `--prepare-for-migration` of 0.16.1
and earlier leaves one, makes a start fail rather than join it. The message then names its pid and
port, and `--prepare-for-migration` ends it (see [A coordinator a 0.16.1 stop left running](#a-coordinator-a-0161-stop-left-running)).

`reason` is `null` for `current`, `fresh` and `will_migrate`. Otherwise it is:

- `newer`: `schema_newer`.
- `foreign`: `cross_runtime_schema`.
- `unusable`: `schema_unrecognized` (the store's `user_version` is negative,
  which no build writes; restore it from a backup), `registry_meta_incomplete`
  (the store's `registry_meta` table lacks a value every store has, or holds
  one that cannot be read; restore it from a backup), or SQLite's own error
  code name in lower case, such as `sqlite_notadb` for a file that is not a
  SQLite database, or `sqlite_corrupt`. The name can be SQLite's extended
  code, such as `sqlite_corrupt_index`, so match these by prefix
  (`reason.startswith("sqlite_corrupt")`), not by equality.
- `live`: `coordinator_running`.
- `cannot_tell`, one of:
  - `store_changed`: something that takes no workspace lock (the plugin's Node
    coordinator, a script) wrote the store during every copy. Check again
    later.
  - `orphan_sidecar`: a `-wal` or `-journal` file holds data, but `state.db`
    is missing or empty. A start deletes that file unread and creates an
    empty store, so move it aside first if it matters.
  - `store_unreadable`: this process cannot read the store as a regular file.
    Run the check as the user the coordinator runs as.
  - `check_environment_failed`: the check's own side failed, such as its
    temporary directory or a full temporary disk. This says nothing about the
    store.
  - `lock_probe_failed`: the workspace lock could not be probed, so a running
    coordinator cannot be ruled out.
  - `platform_unsupported`: this platform has no `fcntl`, so no coordinator
    starts here.
  - `store_held`: a read-write handle that is not a running coordinator has
    the store open: a script, or a coordinator still closing. A start waits
    for it to close, then refuses the store. Check again once it closes.
- `coherence_dir_refused`, one of:
  - `coherence_link`: `.coherence`, or an entry directly inside it, is a
    symbolic link.
  - `coherence_not_a_directory`: `.coherence` is a file, or anything else that
    is not a directory.
  - `coherence_special_entry`: an entry directly inside `.coherence` is a
    FIFO, socket or device.
  - `effect_reconciler_invalid`: `.coherence/effect-reconciler.json` is there
    and cannot be read as one reconciler (see
    [Naming a reconciler](#naming-a-reconciler)).

The check's own reasons are constants in `ccs.adapters.claude_code.store_check`
(`COORDINATOR_RUNNING_REASON` and the rest, collected in
`STORE_CHECK_REASONS`, which also holds the four `coherence_dir_refused`
reasons). Those four are in `ccs.core.exceptions` too, collected in
`COHERENCE_DIR_REFUSAL_KINDS`, and so are the store's (below).

Exit 1 means the directory is not a git repository, and exit 2 a usage error.
`--json` prints one object with `kind` (always `"store_check"`), `outcome`,
`exit_code`, `db_path`, `coordinator_backend` (always `"python"`: the answer
is for a start of this build's Python coordinator), `registry_schema_version`
(this build's schema), `store_registry_schema_version` (the store's, or
`null`), `reason` and `message`. `--quiet` silences only the plain line;
`--json` always prints its object. The plain line prints any non-printable
character in the store's own text (an object name SQLite quotes in its error,
say), or in a path a refusal names, escaped, as `\x1b` for an escape
character (see
[Status, track and untrack commands](#status-track-and-untrack-commands));
`--json` keeps the message as it is, JSON-escaped. The answer holds only as of
the check: nothing stops another process starting a coordinator after it.

From Python, `check_store(root)` in `ccs.adapters.claude_code.store_check`
returns the same answer as a `StoreCheck`, with `outcome`, `db_path`,
`found_version`, `expected_version`, `reason`, `message` and a `will_migrate`
property.

A coordinator start that refuses a store (`ensure_coordinator_handle` or
`ensure_coordinator`) raises `SchemaVersionError`, with `reason` set to
`schema_newer`, `schema_unrecognized`, `registry_meta_incomplete` or, for a
Node store, `cross_runtime_schema`. A start never refuses a store for being
older: it migrates it (`will_migrate` above). A read-only open,
`SqliteArtifactRegistry(path, read_only=True)`, never migrates or creates a
schema: it raises the same error with `schema_older` for any store below this
build's schema, one with no schema yet included, and can raise each of the
other reasons too. Import the class with
`from ccs.coordinator.sqlite_registry import SchemaVersionError`, and the
reason constants (`SCHEMA_OLDER_REASON` and the rest) and the set of all of
them, `SCHEMA_VERSION_REASONS`, from `ccs.core.exceptions`. Its
`found_version` is the store's registry schema (negative when `reason` is
`schema_unrecognized`; `None` for a Node store or a damaged `registry_meta`)
and its `expected_version` this build's. The message text is unchanged, except
that a store whose `user_version` is negative now names its own remedy
(restore it from a backup) instead of telling you to upgrade or to re-open it
read-write, so branch on `reason`, not on the text. A start that migrates a
store logs one `INFO` line naming both schemas, even if a later step of that
start fails (see [Reclamation diagnostics](#reclamation-diagnostics)).

### What changes for a 0.14.1 user

**Coordinator answers**

- **`GET /status`.** `agent_name` is `null` below the operator view, and the
  default view reports the workspace root as `"."` in `policy_summary` as well
  as at the top level. Identify sessions by `agent_id`, which every session row
  still carries, or ask for the operator view. `agent-coherence-status` with no
  `--detail` now asks for the default view; pass `--detail full` for session
  names, the absolute root and the pattern lists. `--show-policy` now needs
  `--detail full` too. See
  [What each `/status` view carries](#what-each-status-view-carries).
- **A busy registry.** A `200` answer from `/status` can carry
  `"tracked_artifacts": null` and `"sessions": null` with `"degraded": true`.
  A `null` list means the coordinator cannot tell, never that nothing is
  tracked. Check for `degraded` before reading the lists, and back off before
  asking again.
- **Caller principals.** Once a session has claimed a principal, a request
  naming that session without the right `Coherence-Caller-Principal` header
  gets HTTP `400` on `pre-edit`, `session-stop`, `post-edit`, `post-edit-cas`,
  `effect-fence` and the `/workspace/checkpoint` and `/workspace/restore/*`
  routes. Every 0.15.0 client claims one for its session automatically. A
  client you wrote yourself keeps working unchanged until something claims its
  session; to take part, follow
  [Writing your own HTTP client](#writing-your-own-http-client).
- **`session-stop`.** A stop that leaves a grant held answers `ok: false` with
  `released_artifacts` and a `grants` list, where it used to answer `ok: true`.
  Keep your record of every grant the answer does not report released (see
  [Release answers, per grant](#release-answers-per-grant)). A malformed
  `agent_id` gets HTTP `400` instead of an empty success.
- **Agent ids, not session ids, in hook answers.** The `notices[]` entries that
  `session-stop` returns rename `preempter_session_id` and
  `preempter_session_short` to `preempter_agent_id` and
  `preempter_agent_short`, with no alias. `last_writer_session_id`, on
  stale-read answers and strict denies, keeps its name but now carries the last
  writer's agent id. Both ids are 32 hex characters without hyphens; this
  package's `/status` writes the same id with hyphens.
- **Strict mode after a refused read.** Strict `pre-edit` now denies a session
  holding `SHARED` whose last observed version is older than the current one,
  which is the state a strict Bash or Grep deny leaves behind. Re-run the Bash
  command, or `Read` the file, before editing it; after a Grep deny only a
  `Read` lifts it.
- **Warn mode can deny an edit.** A Claude Code session that has
  [handed a path off](#targeted-grant-handoff) is denied every edit of it in
  warn mode as well as in strict mode, for as long as
  [the giver's fence](#the-givers-fence) holds.
- **Untracking a strict path.** `POST /policy/untrack` answers HTTP `409` with
  `reason: "untrack_strict_path"`, and writes nothing, when an entry covers a
  path the coordinator holds in strict mode. The refusal is deliberate; see
  [Status, track and untrack commands](#status-track-and-untrack-commands).
- **Checkpoint restore.** `POST /workspace/restore/register` refuses a
  write-set naming paths the checkpoint does not describe, a fingerprint other
  than the captured one, a controller that is not the checkpoint's receiver,
  and a second controller, each with a typed `reason` and nothing changed.
  When the receiver or an earlier registration excludes it,
  `WorkspaceVersioner.restore` raises `CheckpointRegistrationRefused` before it
  writes anything, and `agent-coherence-workspace restore` exits `2`. A
  controller that claimed a checkpoint and stopped leaves it registrable by no
  one else: resume with the same controller, or take a new checkpoint. See
  [Who may restore a checkpoint](#who-may-restore-a-checkpoint-and-what-its-registration-accepts).
- **The effect fence.** The hold vocabulary has an eighth reason,
  `content_claim_absent`. In 0.15.0 only the coordinator's fence over HTTP,
  `POST /hooks/effect-fence`, new in that release, gave it; `gate()`,
  `check_fence()` and `swg_gate` now give it too. It holds an effect against an
  artifact whose content the coordinator has never recorded, a case no surface
  held before. In 0.15.0 a re-read does not record a claim; now one that sends
  the file's hash does, unless an edit of the file was already started
  ([when](#capturing-the-comparands)). A commit through the coordinator always
  does, so commit the artifact, capture the comparands again (the commit moved
  the version), and ask again. Code that matches the reasons one by one must
  accept the new one, and should treat any reason it does not recognise as a
  hold. See [Hold reasons](#hold-reasons--the-published-vocabulary).

**Python API**

- `CoherentVolume.write_cas()` and `write_cas_at()` return a `CasCommitResult`
  (`path`, `version`, `handoff`) instead of `None`. Code that ignores the
  return value is unaffected.
- `CasVersionConflict.reason` is the coordinator's reason for the refusal:
  `version_mismatch`, `other_holder`, `stale_read_generation` or
  `caller_in_transient_state`. It used to be `version_mismatch` every time.
  Each needs its own recovery: on `other_holder` the version has not moved, so
  wait for the holder rather than re-reading. The class attribute still reads
  `version_mismatch`.
- A strict `CoherentVolume` read raises `CoherenceError` when the coordinator
  answers its pre-read with an error, and a degrade-mode one warns and sets
  `is_degraded`; in 0.14.1 the read returned its bytes without registering
  them. The substrate bindings (`CoherentRow`, `CoherentObject`) treat that
  answer as unconfirmed too: a read raises, and a commit whose version bump
  gets it after the substrate write landed raises `CommitUnconfirmed` instead
  of `CasVersionConflict`. The change is made then: do not make it again
  ([After a `CommitUnconfirmed`](usage/byo-substrate.md#after-a-commitunconfirmed)).
- `CoherentVolume.session_id` stays the same for the volume's lifetime. Each
  attempt's identity is `vol.incarnation` (and `vol.agent_id`), so compare
  those, not `session_id`, to tell one attempt from the next. A `session-stop`
  naming only the volume's `session_id` now releases nothing; the volume
  releases its own grants. This needs a coordinator from 0.13.0, or the Claude
  Code plugin's from 0.3.0.
- `RedirectRefused.location` is always the placeholder `(withheld)`, never the
  redirect's target, and the message carries the same placeholder.
- `gate()` refuses a volume that does not declare both of `CoherentVolume`'s
  grant-state flags (`_last_read_denied` and `_last_read_stale`), raising
  `InvariantViolationError`, a `CoherenceError`. Only a hand-rolled stand-in for
  `CoherentVolume` is affected.
- A registry you implement against `RegistryBase`
  (`ccs.coordinator.registry_protocol`) has methods to add, among them
  `claim_checkpoint_registration`, which returns the pair
  `(holder, newly_claimed)`.

**Published for the first time**

The request shapes of the four `/handoff/*` routes are new in this release, and
[an open issue](https://github.com/Cohexa-ai/agent-coherence/issues/286)
proposes changing them. The untrack refusal's `409` is published as a
deliberate answer, not an error to be fixed.

---

## Quick start

```python
# Before
from langgraph.store.memory import InMemoryStore
store = InMemoryStore()

# After — one import change, no node code changes
from ccs.adapters import CCSStore
store = CCSStore(strategy="lazy")

graph = builder.compile(store=store)
```

Node code stays identical — `store.get()`, `store.put()`, and `store.search()` all
work the same way.

**What CCSStore does at the write boundary.** CCSStore provides read-side
coherence: when a peer commits a new version, your cached view is invalidated so
your next read is a fresh miss. It does not deny a stale write-back — `put` is not
version-CAS. For write-side lost-update prevention (a stale writer overwriting a
peer), route writes through [`CoherentVolume`](#coherent-workspace-coherentvolume)
or `write_cas`.

**In-process scope.** CCSStore coherence is in-process: two separate OS processes
each constructing their own CCSStore share nothing. For cross-process coordination
over files, use [`CoherentVolume`](#coherent-workspace-coherentvolume).

**The one-import swap assumes agent-carrying namespaces.** The drop-in is one import
change *only if* your namespaces already carry the agent identity in `namespace[0]`
(see [Namespace convention](#namespace-convention)) — that is what lets two agents
share one artifact while keeping private scratch private. A store keyed the
LangGraph-memory way, `(user_id, "memories")`, would collapse every user onto one
shared artifact, so migrate those call sites to put the agent in `namespace[0]`
before the swap.

**CCSStore and your existing store.** CCSStore's cached contents live for the
process lifetime, not on disk — it is not a database. If you already run Mem0,
Letta, LlamaIndex, or a LangGraph store, keep it: it stays your durability layer,
and CCSStore adds coherence for the cached view above it (a peer write invalidates a
stale read). It does not wrap or replace your backend's storage.

---

## Limits and boundaries

What the software does not do, in one place: a list of limits, then [when each guarded case holds](#when-each-case-holds) and [when you do not need this](#when-you-do-not-need-this). The scope notes in the other sections of this guide carry the detail, [What it guarantees](#what-it-guarantees) lists each guarantee with its proof, and each line of the list links to the one that explains it where there is one.

### What it does not do

- **One host.** One coordinator runs on one machine, and it is a single point of failure. No guarantee is claimed across hosts ([scope](#what-it-guarantees)). A coordinator that keeps its state in Postgres still serves one workspace on one machine, and the one Postgres primary is then a single point of failure too ([details](#keeping-coordinator-state-in-postgres)).
- **Small fleets.** Built for 2 to 10 long-lived agents writing the same files, with people in the loop. Not for swarms of hundreds. The Python coordinator has eight handler slots and answers `503` while all of them are busy; one that [serves https](#a-coordinator-that-serves-https) closes the connection instead.
- **Cooperating writers only.** A writer that bypasses the coordinator is not stopped, and nothing blocks its edit as it happens. By default, `CoherentVolume.write()` and the MCP `swg_write` refuse the next write from an agent that read the file before that edit ([foreign-edit guards](#foreign-edit-guards-writes-that-bypass-the-coordinator)). The Claude Code hooks do not deny an edit over such a change: they admit it with a notice, in strict mode too ([details](#foreign-write-detection--who-wrote-this-behind-my-back)).
- **Only managed or tracked files.** `CoherentVolume` refuses a stale write only on paths under its `managed` globs, and a stale write to any other path lands. The MCP server guards the whole workspace unless `SWG_MANAGED` narrows it. The Claude Code hooks check only tracked files. By default those are `CLAUDE.md` and `AGENTS.md` at the repository root, the Markdown under `docs/specs`, `docs/plans` and `docs/brainstorms`, and any file named `plan.md`, `task.md` or `spec.md`. The plugin's Node coordinator also tracks `DECISIONS.md` at the root. A read or an edit of any other file gets no check ([track and untrack](#status-track-and-untrack-commands)).
- **Checks the read, not the payload.** At a write, the check is that the writer's last read of the file is current. A writer that never read the file has no read to check, and its write is admitted over whatever a peer committed. Over MCP the check belongs to the server process: it knows what that process last read or wrote since it started, for every agent that calls it, and not what the agent's own file tools read ([details](#stale-write-guard-fs-mcp-server)). A volume built with `on_held="refuse"` refuses that write only while the peer still holds the file ([details](#refusing-a-file-another-agent-holds)). Once an agent has read the file again, nothing can tell that the bytes it writes were built from an older copy ([scope](#coherent-workspace-the-data-plane-for-shared-files)).
- **Races need compare-and-swap.** A plain `write()` does not settle a race between two writers, and `write_cas` does ([scope](#coherent-workspace-the-data-plane-for-shared-files)). Do not mix the two on one file. A known defect is narrowed, not closed: a plain `write()` made after a peer's compare-and-swap commits, and before the peer's bytes reach disk, can be lost while both calls report success ([#248](https://github.com/Cohexa-ai/agent-coherence/issues/248)). This package's coordinator now refuses such a `write()` or `swg_write` with `commit_landing` for at most 60 seconds, on strict paths only. A write that does not ask for that check (a Claude Code hook edit, an older client, a write the coordinator admitted without deciding it in time, an edit made outside the coordinator) is not refused, and landing inside the window it lifts the refusal for later writers. A coordinator restart, a second compare-and-swap win before the first lands, a win through the HTTP `/session/commit` route, a disk write slower than 60 seconds, a `remote_endpoint` volume and the Node coordinator also leave the loss open ([details](#mixing-plain-and-compare-and-swap-writers)).
- **Read side only for the framework stores.** `CCSStore` and the CrewAI, AutoGen and OpenAI Agents SDK adapters keep readers current inside one process. They do not refuse a write built from an old read. For that, write through `CoherentVolume` or `write_cas` ([RAG and shared memory](#rag--shared-agent-memory)).
- **No rollback.** `gate()` can hold an action before it fires. It checks just before the action, not while it runs, so it narrows that window and does not close it ([scope](#gatevolume-path--decide-effect)). It cannot undo an action, and [workspace restore](#workspace-versioning--restore-workspaceversioner) can put back a file or an object, not an action that already ran.
- **Restores are not ordered across versioners.** Nothing orders two restores of different checkpoints that share a member when two `WorkspaceVersioner` objects run them at the same time. Both can report the member `restored` while only the last write is live ([details](#restore-one-conditional-leg-per-member-and-it-always-concludes)).
- **An approval's inputs are checked at one instant, not held.** `gate()`, `swg_gate` and `POST /hooks/effect-fence` check one input per call, and a [snapshot session](#multi-artifact-snapshot-sessions) pins its inputs when it begins. The [basis check](#basis-check) takes the versions a review or approval read earlier, up to 64 inputs, and checks them all at one instant without rewriting them, and its commit form writes one file only while they all hold. A `proceed` is true at that instant only: an input can move right after it, and an act other than that one commit is not atomic with the check. It compares versions and registrations, not content or grants, and only the Python coordinator serves it ([limits](#what-the-basis-check-does-not-do)).
- **Recovery is the agent's.** Over MCP a refusal carries a `recover` verb and often a `next_step`, and in Python it is a typed exception ([MCP server](#stale-write-guard-fs-mcp-server)). The agent then re-reads, rebuilds its change and retries, and nothing here merges content or rebuilds a change for it. `CoherentVolume.write_cas` does retry inside the call, but each retry only runs your `make_content` again on the current bytes, so the rebuild is still your code ([details](#concurrent-writers-write_cas)).
- **No verdict on the work.** It checks that what an agent read is still current. It does not judge whether the result is right or the task is done.
- **Claude Code warns by default.** The Claude Code hooks deny a session whose copy of a file went stale only in strict mode, on the files you opt in ([details](#after-a-strict-mode-stale-deny)). By default, if the coordinator is overloaded or does not answer, the hook lets the call through, in strict mode too ([#223](https://github.com/Cohexa-ai/agent-coherence/issues/223)); for an Edit or Write sent to a running coordinator, this package's hook client (`agent-coherence-hook-client`) also tells the model the check did not run, and the plugin's Node hook client does not ([details](#when-a-claude-code-edit-gets-no-answer)). By default the hooks also do not settle two sessions editing one file at the same time: the later edit is admitted with a note ([details](#acquire-or-fail-on-pre-edit)).
- **Python, or MCP.** The library is Python 3.11+. An agent in another language reaches it through the [MCP server](#stale-write-guard-fs-mcp-server), or the [HTTP effect fence](#effect-fence-over-http) on the same host, and there is no TypeScript or Go SDK. The Claude Code plugin ships its own Node coordinator, which has no caller principals, sweep, snapshot sessions, handoffs, basis check, HTTP effect fence, effect-outcome record or commit-landing refusal ([details](#a-volume-on-the-node-coordinator)).
- **`ccs-diagnose` only reports.** It observes one run of one LangGraph graph in one process and reports reads that were handed different versions. It denies no read and no write, and it cannot see divergence across separate OS processes ([reference](ccs-diagnose.md)).
- **No dashboard.** Nothing here shows a running fleet: there is no web UI and no live chart of coordinator state. You read typed results and what the `agent-coherence-status` command prints for either coordinator ([status](#status-track-and-untrack-commands)), and `CCSStore` can send per-operation metrics to OpenTelemetry or LangSmith ([telemetry](#telemetry)). The pages and charts that exist are static files: an HTML report from `ccs-diagnose`, `ccs-simulate` or `ccs-compare`, and the benchmark curve that `tools/plot_cost_sweep.py` draws. Counters exist on the Python coordinator only: in `/status`, and in its `state.db`, which you read offline ([conflict-outcome counters](#conflict-outcome-counters--how-often-did-it-actually-fire), [foreign-write detection](#foreign-write-detection--who-wrote-this-behind-my-back)).
- **Not a security boundary.** It guards against accidents between your own agents, not against a hostile process. One bearer secret covers every process in the workspace, and a [caller principal](#caller-principal) is not authentication ([security notes](security.md)).
- **What the model checking covers.** Twelve TLA+ specs run under TLC in CI. They check safety properties of the protocol state machine on small bounded models, not bytes on disk and not liveness ([specs](../formal/tla/README.md)). `EpochFence.tla` models the compare of the [coordinator epoch](#the-coordinator-epoch), which only the Postgres store makes; that the store's code makes it is covered by tests. The coordinator-epoch half of `ZombieRevoke.tla` is a design model of a rule this package does not have, so no guarantee below rests on it. `EffectRecord.tla` is a design model too: it adds an owner lease, a takeover and a fence token to effect records, and no coordinator route, client, tool or command of this package offers any of the three. `AtomicPublish.tla` is not in the CI run ([atomic publish](#atomic-multi-file-publish)). The basis check's compare is model-checked (`BasisGate.tla`); its bytes, content hashes and HTTP answers are covered by tests. The foreign-edit guards, the gate's check that the grant still stands and the Claude Code hooks are covered by tests, not by a spec, and the claim ladder has no cross-host rung ([scope](#what-it-guarantees)).
- **The token savings are estimates.** The 69%, 47% and 29% figures come from LangGraph graphs run with a fake chat model, with no live model call. Token counts are estimated from content length, and the baseline is computed as every store operation re-sending the whole artifact ([benchmarks](#real-workload-benchmarks)). They were measured on the `CCSStore` path only, not on `CoherentVolume`, the MCP server or the Claude Code hooks. The saving is on re-sent shared artifacts, not on a whole inference bill.
- **Alpha.** APIs may change before 1.0 ([status](#release-status)). Open defects are in the [issue tracker](https://github.com/Cohexa-ai/agent-coherence/issues).

### When each case holds

Each row is a case the software guards, what happens on each surface, and the conditions it needs. A row holds only under the conditions in its last column.

| The case | What happens | Holds when |
|---|---|---|
| A stalled worker is retried, the retry commits, then the first worker wakes up and writes. | `CoherentVolume.write()` raises `StaleView` and the MCP `swg_write` answers `stale_view`. Nothing is written. By default the Claude Code hooks admit the late edit. They deny it only in strict mode, on the files you opt in. | The file is a managed path. The stalled worker read it through the coordinator before it stalled, both workers write through the coordinator, and the retry runs under its own identity: its own `CoherentVolume` or its own MCP server process. `write()` and `swg_write` admit a write to a file the worker never read. |
| An agent works out a fix against one version of a config, the config changes, and the agent applies the fix anyway. | `gate()` raises `StaleView` before the action runs, and its `hold_cause` names the reason. The MCP `swg_gate` answers the same hold. `POST /hooks/effect-fence` answers it for a change committed through the coordinator. | The decision and the action run inside one `gate()` call on one managed file, or the agent passes the version and ownership generation from its read to `swg_gate` just before the action. A file whose content the coordinator has never recorded is held until someone writes it through the coordinator. Over HTTP, on the Python coordinator, the agent also sends its session id and the hash of the bytes it read, and a request missing any of these gets HTTP 400, not a hold. That route never reads the file. It compares the hash with the coordinator's record, so a change made outside the coordinator since the read still gets `proceed`. The caller catches it by hashing the file again just before the call and comparing that hash with the one it read ([details](#effect-fence-over-http)). The check runs just before the action. That narrows the window. It does not close it, and it does not undo an action. |
| Someone edits a file by hand in the workspace while an agent is still working from the old copy, and the agent saves over the edit. | By default `CoherentVolume.write()` raises `StaleView` and `swg_write` answers `stale_view`. The hand edit stays on disk, and the refusal tells the agent to reacquire and rebuild its change from the fresh bytes. | The file is a managed path on the same machine. The agent read it through `CoherentVolume` or the MCP tools before the edit, and writes it the same way. The edit is caught at the agent's next write, not as it happens. The Claude Code hooks do not deny this save. They admit it with a notice. |
| A background pass rewrites a memory file while a running agent still holds the earlier version. | One commit lands first, and the other is not applied over it. `write_cas_at` raises `CasVersionConflict` and the MCP `swg_write_cas` answers `version_mismatch`, and the agent re-reads and retries. `write_cas` reads the file itself, so the agent's `make_content` runs on the current bytes. | Both sides commit with compare-and-swap on a managed file, and each builds its content from the bytes that call or its read returned. On a path outside the managed globs a compare-and-swap checks no version and the later commit lands. |
| Two agents race on one file. | One commit wins. `write_cas_at` and the MCP `swg_write_cas` refuse the other with a typed error: a version conflict, or `ViewWedged` while the winner's bytes are still reaching disk. `write_cas` retries the loser itself, running `make_content` again on the winner's bytes for at most nine commit attempts, then raises `CasRetriesExhausted`. | Both write with compare-and-swap on a managed file. A plain `write()` does not settle a race, and by default neither do the Claude Code hooks. |
| One agent commits a file with compare-and-swap, and another agent writes the same file with a plain write in the moment before the first agent's bytes reach disk. | On this package's coordinator, `CoherentVolume.write()` raises `CommitLanding` and `swg_write` answers `commit_landing`. Nothing is written. The agent waits about a second, re-reads, and commits with compare-and-swap at the version that read returns. The Claude Code hooks admit the edit, and the commit's bytes then overwrite it. | The file is a managed path that this package's coordinator holds in strict mode, and the plain writer is a `CoherentVolume` or MCP server from 0.17.0 or later that has attached locally, not through `remote_endpoint`. The commit's bytes land within 60 seconds, no second compare-and-swap of the file wins before they do, the commit does not go through the HTTP `/session/commit` route, the coordinator does not restart in between, and no write that skips the check (a hook edit, an older client, a write the coordinator admitted without deciding it in time, an edit made outside the coordinator) lands first. The committing agent's own plain write is never refused ([details](#mixing-plain-and-compare-and-swap-writers)). |
| A review or an approval reads several files, records what it read, and is acted on later, perhaps from another process, after a peer edited some of them. | `check_basis` and `POST /basis/check` hold and name every input that moved, with the version it was read at, its version now and why. `commit_if_basis` and `POST /basis/commit` hold and write nothing. With nothing moved, the commit writes only its target, so other readers' recorded versions stay current. | The inputs were read through the coordinator and recorded with their versions and registrations (`read_for_basis`, or a pre-read with `want_registration`), the writers commit through the coordinator, and the Python coordinator serves the check. A `proceed` is true at its instant only, so when the act is a file write, use the commit form. Versions only: a byte-identical re-save holds, and a sweep's reclaim of a grant does not ([details](#basis-check)). |

### When you do not need this

Skip it when one of these is true:

- No two writers meet on one file or record: a worktree per agent, a namespace per user or an append-only store. Once two writers meet, the race is back. A single writer whose readers act on what they read is still the second case in the table above.
- Every writer already carries the version it read through your own write path, such as `UPDATE ... WHERE version = ?` or an S3 `If-Match`. That write path already rejects a stale write ([what the bindings add](#what-you-get-over-the-substrates-own-cas)).
- You run a few agents on internal work where a bad write is annoying but easy to undo.

---

## What it guarantees

Each row is a safety invariant model-checked with TLA+/TLC. `make tla-check` runs twelve of the thirteen specs in [`formal/tla/`](../formal/tla/README.md); it leaves out `AtomicPublish`, whose state space does not yet converge within the CI time budget. CI runs those twelve as three parallel jobs on every pull request that changes a TLA+ input (the specs and their configs, the Makefile, the workflows, and the scripts that decide and judge the run), and on every run outside a pull request. CI checks the specs as written. Every spec but `CrashRecovery` has a mutant recipe in [`formal/tla/README.md`](../formal/tla/README.md#mutant-testing) that makes TLC fail; `CrashRecovery` extends `MESI` and fails under `MESI`'s recipes. The recipes are applied by hand.

| The silent failure | What happens instead | Mechanism | Invariant |
|---|---|---|---|
| **Stale-read overwrite** — an agent acts on an old snapshot and writes over a newer version (two sessions, one `plan.md`) | the write is **denied fail-closed** by `CoherentVolume.write()` (`StaleView`) on its `managed` paths and by the MCP `swg_write` (`stale_view`), which guards the whole workspace unless `SWG_MANAGED` narrows it; the writer must `reacquire()` and read the current version. The Claude Code hooks deny it only in strict mode, on the files you opt in, and admit it by default | MESI single-writer ownership + invalidation | `SingleWriter`, `MonotonicVersion` |
| **Concurrent lost update** — two writers hit the same key and both "succeed" | exactly one wins; the loser gets a **typed conflict + bounded retry**, never a silent drop | optimistic commit-CAS (`write_cas`) | `NoLostUpdate` |
| **Reclaim-zombie write** — a stalled writer is reclaimed by crash recovery, wakes later, and lands its stale commit; the version never moved, so a version check passes | the commit is **rejected**: on the pessimistic route (`CoherentVolume.write()` and the Claude Code hooks, `/hooks/post-edit`) with `commit_not_allowed`, naming the reclaim (`reclaimed_by=reclaim_heartbeat`); on the commit-CAS route (`write_cas`, `write_cas_at`, `/hooks/post-edit-cas`) with a typed `stale_read_generation` conflict | on the pessimistic route, the grant check refuses a holder whose grant was reclaimed; the read-generation fence — reclamation bumps the artifact's ownership epoch, checked atomically at commit — rejects it on the commit-CAS route, and on the pessimistic route when the reclaim lands mid-commit | `NoStaleApply` |
| **Zombie revoke** — an invalidation is minted, and by the time it is applied the agent it names has been reclaimed, re-acquired and re-read; applying it now revokes a grant issued *after* the signal, and the target's version never moved, so a version check sees nothing | the invalidation is **dropped as obsolete** — the target is not behind what it announces, so the grant survives | a peer-issued revoke is pinned to the target's last observed version, and every revoke-class ending of a write claim — a sweep reclaim or a release — moves the ownership epoch (a peer's write-*acquire* moves neither comparand; the effect gate fences that by grant state instead) | `NoZombieRevoke`, `NoSilentRevoke` |
| **Reclaim-zombie effect** — the same reclaimed writer's *escaping* effect (a webhook, a deploy, an opened PR) fires on a decision made under the revoked grant; the version never moved, so a version-only re-check passes | the effect is **held** (`StaleView`) at the effect boundary — versions equal, ownership generations apart | `gate()` re-validates a pair-atomic `(version, ownership generation)` snapshot before firing | `NoStaleAdmit` |
| **Torn multi-artifact read (read-skew)** — an agent reads several artifacts one by one while a peer commits in between; each read was individually current, but the *combination* never coexisted | session reads serve from a **pinned consistent cut**; commits validate against the pinned base; a lapsed session **fails closed** with a typed rejection, never a silent fall-through to live state | [multi-artifact snapshot sessions](#multi-artifact-snapshot-sessions) | `NoReadSkewWithinCut`, `PinAlwaysRetained` |
| **Stale-basis commit** — an agent writes one file from several it read (an approval from a plan and a budget); a peer commits, deletes or registers again one of those inputs before the write lands, and the target's own version never moved, so its compare-and-swap passes | the write is **held** (`hold`, `rederive`) naming every moved input, and nothing is written; a check's `proceed` means every input was current at its one instant. One host, the Python coordinator only, on its in-memory and SQLite registries; inputs are compared by version and registration, and by content hash where a member names one (the hash compare is covered by tests, not by the TLA+ model; [limits](#basis-check-act-only-while-every-input-is-unchanged)) | `commit_if_basis` and `POST /basis/commit` compare every input and the target once under the coordinator's session and registry locks, then every version again inside the registry's own transaction for the target | `NoStaleBasisAdmit`, `NoMissedBasisMove` |
| **Dead owner blocks the fleet** — a crashed agent holds EXCLUSIVE forever | the heartbeat/TTL sweep reclaims the grant (on by default; best-effort, rate-limited) | crash-recovery sweep; an operator can read from `/status?detail=full` when the sweep will reclaim each write grant ([how](#reading-when-the-sweep-will-reclaim-a-grant)) and which grants it reclaimed ([how](#reading-a-sweep-reclaim-from-status)) | sweep invariants I3–I6 |

The table is also machine-checked against the test suite: the packaged claim ladder ([`ccs.testing.claim_ladder`](../src/ccs/testing/claim_ladder.py)) pins every claim-phrase above to the tests that would fail without it — resolved at collection time and two-way drift-guarded by [`tests/conformance/test_claim_ladder.py`](../tests/conformance/test_claim_ladder.py), so a claim cannot outlive its proof, and the ladder has no cross-host rung (a test fails if one is added).

**Scope, honestly:** the guarantees hold for writers that go through the coordinator, under a single coordinator (one host). Both registries hold one lock across every check-and-act sequence — the durable SQLite registry and the in-memory one carry the same concurrency contract, so an embedder may drive either from several threads. Concurrent same-key writers on one host are covered, with one gap narrowed but still open ([#248](https://github.com/Cohexa-ai/agent-coherence/issues/248)): a plain `write()` made after a peer's compare-and-swap has committed but before the peer's bytes reach disk is lost when the writing volume holds no live view of the file — it never read it, it read it only inside that window (the coordinator refuses such a read, even where `read()` hands back the old bytes under the default `on_stale_read="allow"`), or a `write_cas` / `write_cas_at` it ran ended in `ViewWedged`. A volume that read the file before the peer committed is refused instead. This package's coordinator now refuses the blind `write()` too, and the MCP `swg_write`, while the peer's bytes are still landing, for at most 60 seconds: `write()` raises `CommitLanding` and nothing is written ([details](#mixing-plain-and-compare-and-swap-writers)). The loss stays possible where that refusal does not reach: a write that does not ask for it lands inside the window (a Claude Code hook edit, a client older than this release, a write the coordinator admitted without deciding it in time, or an edit made outside the coordinator), which also lifts the refusal for later writers; a second compare-and-swap of the file wins before the first one lands; the peer committed through the HTTP `/session/commit` route; the coordinator restarts inside the window; the peer's disk write takes longer than 60 seconds; the file is tracked but not in strict mode; the writer is a `remote_endpoint` volume; or the coordinator is the Claude Code plugin's Node coordinator. There both calls report success, disk keeps the peer's bytes while the coordinator records the lost write as the newest version, and every `write_cas` / `write_cas_at` on the file raises `ViewWedged` until a plain `write()` replaces it. Edits that *bypass* the coordinator entirely (a human in an editor, a formatter, a regenerating script) are caught at the `read()`/`write()` boundary by content-hash checks — the [foreign-edit guards](#foreign-edit-guards-writes-that-bypass-the-coordinator) below, enforced by tests rather than TLA+; the batch CAS path has a narrower boundary, spelled out in [Atomic multi-file publish](#atomic-multi-file-publish). Specs, the invariant ↔ implementation map, and the mutant recipes live in [`formal/tla/`](../formal/tla/README.md).

---

## The surfaces in short

A short tour of each surface and its scope. Each part links to the full section later in this guide.

### The problem

**`agent-coherence` stops one agent from silently clobbering another's work on a shared `plan.md`, store key, or `memory.json` — a vendor-neutral MESI + optimistic-concurrency coordinator for agent state on a single host, with the safety invariants machine-checked in TLA+.**

Two agents share an artifact — a `plan.md`, a store key, a `memory.json`. One reads it and works; meanwhile a peer commits a newer version; the first writes back anyway. Last write wins, the peer's work is silently gone, nothing errors, and every downstream decision builds on the wrong version.

**Why it goes unnoticed.** An agent system keeps two records of what happened: the one your infrastructure can verify — which version each agent held, what actually committed, what was refused — and the one the model narrates, *"task complete", "the plan is updated"*. They agree until an agent acts on a version that moved underneath it, and the narrated record is the one you read. That is why a lost update looks like a clean run and gets debugged as a model problem. `agent-coherence` tracks which version of each shared artifact each agent holds. This package's coordinator keeps that current state and a count of refusals. By default it keeps no history of each commit. (It does not verify what an agent did in the outside world — a sent email, a fired webhook — that stays your outbox and idempotency layer's job.) `agent-coherence` turns that silent clobber into a loud, typed refusal: MESI-style ownership and invalidation over shared artifacts, optimistic commit-CAS for concurrent writers, and a read-generation fence for crash-reclaimed ones — on `CoherentVolume` and the MCP tools, a write to a managed path is checked against the version its writer last read, and a stale one is denied or returned as a retryable conflict, never silently applied. The Claude Code hooks deny a stale write only in strict mode, on the files you opt in. `CCSStore` and the CrewAI, AutoGen and OpenAI Agents SDK adapters keep readers current and do not refuse a write built from an old read ([limits](#limits-and-boundaries)). Same library, same protocol, across LangGraph, CrewAI, AutoGen, the OpenAI Agents SDK, plain files shared across processes (`CoherentVolume`), any MCP client (the `stale-write-guard-fs` server, via the `mcp` extra), and any custom orchestrator. Same behavior regardless of which model provider (Anthropic, OpenAI, Google, Mistral, open-source) the agents talk to.

### Install and first use

```bash
# Requires Python 3.11+
pip install "agent-coherence[langgraph]"        # LangGraph drop-in
pip install "agent-coherence[crewai]"           # CrewAI adapter
pip install "agent-coherence[openai-agents]"    # OpenAI Agents SDK adapter (experimental)
pip install "agent-coherence[diagnose]"         # ccs-diagnose CLI
pip install "agent-coherence[mcp]"              # stale-write-guard-fs MCP server
pip install "agent-coherence[conformance]"      # substrate conformance corpus (for foreign implementations)
pip install "agent-coherence[all]"              # everything
```

```python
# Before
from langgraph.store.memory import InMemoryStore
store = InMemoryStore()

# After — one import change, no node code changes
from ccs.adapters import CCSStore
store = CCSStore(strategy="lazy")
```

`store.get()`, `store.put()`, `store.search()` keep working unchanged. `CCSStore` adds **read-side** coherence: a peer's commit invalidates your cached view, so your next read is a fresh miss. It does **not** deny a stale write-back — `put` is not version-CAS; for write-side lost-update prevention, route writes through `CoherentVolume` or `write_cas` (below).

> The one-import swap assumes your store namespaces carry the agent identity in `namespace[0]` — a `(user_id, "memories")` shape would merge users onto one shared artifact. See the [namespace convention](#namespace-convention).

```python
# Plain files shared across processes / sessions — no framework required
from ccs.adapters.coherent_volume import CoherentVolume

vol = CoherentVolume(workspace_root, managed=("plans/**",))
plan = vol.read("plans/plan.md")           # tracked read — your view is registered
vol.write("plans/plan.md", revised_plan)   # stale view? denied fail-closed → vol.reacquire() and re-derive
```

`agent-coherence-replay` — invariant-replay for any CoherenceAdapterCore-mediated agent system. LangGraph capture verified in v1 via `CCSStore.record_to(path)`; CrewAI / AutoGen wired through the same seam but unverified — file an issue if it breaks.

### RAG & shared agent memory

RAG corpora and agent memory are **shared mutable state**, so the stale-read→write lost update lands there too — and *a consistent store doesn't save you*: the staleness is in the **agent's cached view of a record**, not the store. Two agents read a record at v1; one writes v2; the other, still on its v1, writes an edit computed from v1 and clobbers v2. `agent-coherence` keeps the **readers** current — `CCSStore` is a drop-in for `langgraph.store` (composing with Mem0, Letta, LlamaIndex, a vector store, or a plain file underneath whatever you already use; it stores no vectors and does no ranking), so a peer's commit invalidates the stale cached view (read-side coherence). Preventing the stale **write-back** itself is the write side — route those writes through `CoherentVolume` or `write_cas`.

- **Runnable, deterministic demo** (offline, no keys): `python -m examples.coherent_volume.main` reproduces the documented lost update, then prevents it.
- **Honest scope:** writes that go through the coordinator are caught. Auto-watching an *unmanaged external source* that changes with no coordinator write (a hand-edited file, an out-of-band re-index) is the source-watcher case — **on the roadmap, demand-gated, not shipped today.**
- **Positioning + FAQ:** [agent-coherence.dev/rag](https://agent-coherence.dev/rag/).

### Map of the surfaces

- [User guide](#contents) — installation, namespace convention, strategies, observability, telemetry, examples, full API reference
- [Limits and boundaries](#limits-and-boundaries): what the software does not do, when each guarded case holds, and when you do not need it
- [RAG & shared memory](https://agent-coherence.dev/rag/) — coherence for retrieval corpora and agent memory stores, with the runnable lost-update demo
- [Coherent workspace](#coherent-workspace-the-data-plane-for-shared-files) — `CoherentVolume`, the data-plane appliance for plain files shared across processes
- [BYO substrate](usage/byo-substrate.md#byo-substrate-coherence-over-the-store-you-already-run) — `CoherentRow` / `CoherentObject`, the same coherence over a Postgres row or an S3 object you already run
- [Workspace versioning & restore](#workspace-versioning--restore) — `WorkspaceVersioner`, checkpoint a mixed file + S3 workspace, name who may restore it, and bring it back with per-member honesty
- [Foreign-edit guards](#foreign-edit-guards-writes-that-bypass-the-coordinator) — catch out-of-band edits (a human, a formatter, a script) at the read/write boundary, and count the ones in between offline ([foreign-write detection](#foreign-write-detection--who-wrote-this-behind-my-back))
- [MCP server](#mcp-server-stale-write-guard-fs) — `stale-write-guard-fs`, the same guarantee for any MCP client, no Python integration required
- [Effect-ordering gate](#effect-ordering-gate): `gate()` fires an agent's effect only on the input state it decided from, meaning the same value and the same grant. `swg_gate` runs the same check over MCP. Over HTTP, [`POST /hooks/effect-fence`](#effect-fence-over-http) compares the content hash you send with the coordinator's record. The gate records nothing; to know after a timeout or crash whether an effect already ran, begin and settle an [effect-outcome record](#effect-outcome-record), in process, over HTTP, from `CoherentVolume` or with `swg_effect_begin` and `swg_effect_settle`. `POST /hooks/effect-fence` and the record's routes are served by the Python coordinator only.
- [Multi-artifact snapshot sessions](#multi-artifact-snapshot-sessions) — read several artifacts as one consistent cut; no torn reads
- [Atomic multi-file publish](#atomic-multi-file-publish) — `atomic_publish`, land a set of files all-or-nothing; never a torn pair
- [Basis check](#basis-check-act-only-while-every-input-is-unchanged) — a check, review or approval records the version of every input it read; later, maybe from another process, `check_basis` answers at one instant whether all are unchanged and names every one that moved, and `commit_if_basis` writes one file only while they all are. In process, on `CoherentVolume` and over HTTP; served by the Python coordinator only
- [Targeted grant handoff](#targeted-grant-handoff) — hand a file to one named session; the giver's later write is refused as `handed_off` until the version moves, the successor declines, or the giver withdraws. From Claude Code, `CoherentVolume`, MCP or HTTP; served by the Python coordinator only
- [Acquire-or-fail on `pre-edit`](#acquire-or-fail-on-pre-edit) — a `pre-edit` that sends `"if_unheld": true` is refused as `other_holder`, naming the holder, while another agent holds the file, and nothing changes hands. It holds among opted-in callers only: an ordinary pre-edit still displaces an opted-in holder. Tracked paths only, so opt in on strict-mode paths. `CoherentVolume(on_held="refuse")` sends the flag on managed paths and raises `OtherHolder`, and the MCP server started with `SWG_ON_HELD=refuse` sends it from `swg_write` and answers `other_holder`. The Claude Code hooks do not opt in unless a workspace runs `echo refuse > .coherence/hook_on_held`, which is off by default because its deny that names a holder is not yet measured with real Claude Code sessions: then the hook client opts in on each edit of a strict-mode path and denies an edit of a file another agent holds, naming the holder ([details](#refusing-a-held-strict-file-in-claude-code-sessions)). Both hook clients read the setting, this package's and the Claude Code plugin's Node hook client in plugin 0.8.0 and later, with the same values and the same deny texts, and the same decisions for a file both count as strict ([where they differ](#refusing-a-held-strict-file-in-claude-code-sessions)); and a refused session that had read the file is denied once more after the holder commits, then reads the file again ([#514](https://github.com/Cohexa-ai/agent-coherence/issues/514)). Served by the Python coordinator, where the request carries its caller principal, and by the Claude Code plugin's Node coordinator from plugin 0.7.0, which needs no principal, lets the request take back a grant another agent has held 30 minutes or more, and advertises the refusal in `/status`, so a refuse-mode volume attaches to it
- [Formal verification](../formal/tla/README.md) — the TLA+ specs, invariant ↔ implementation map, mutant recipes
- [`ccs-diagnose` CLI](ccs-diagnose.md) — find divergent reads in your existing LangGraph graph without changing any code
- [Conflict-outcome counters](#conflict-outcome-counters--how-often-did-it-actually-fire) — count how often each typed refusal actually fired, read offline from a closed `state.db`
- [Claude Code plugin](https://github.com/Cohexa-ai/agent-coherence-plugin) — cross-session coherence for the prose rules (CLAUDE.md, plan.md) parallel Claude Code sessions share. In strict mode, a session whose copy of a file went stale is denied once, and its next Read of the file is admitted at the current version when the bytes it reads are the recorded ones; an Edit or Write sent before that Read is still denied ([details](#after-a-strict-mode-stale-deny)). `CoherentVolume`, the MCP server, the substrate session, the effect fence's re-validate read and the raw HTTP capture keep the deny until they recover their own way. A coordinator restart costs one more deny; a Read and a Write sent in one message, or a Read of part of the file, can let a whole-file write from an old copy through ([#624](https://github.com/Cohexa-ai/agent-coherence/issues/624)); and a `CoherentVolume` from 0.16.0 or earlier, reading through an upgraded coordinator such as the plugin's, recovers after two plain reads, without `reacquire()`, so a `write()` of a buffer built before a peer's commit can land: upgrade the library together with the plugin ([#629](https://github.com/Cohexa-ai/agent-coherence/issues/629)). The hook client's refusal of held strict files stays off by default
- [Why coherence matters](why-coherence-matters.md) — the gap across LangGraph, CrewAI, AutoGen, and Claude Agent SDK
- [The MESI-derived approach](agent-coherence-approach.md) — how the protocol maps each documented gap to a shipped surface, with boundaries
- [Caller principal](#caller-principal) — once a writer claims one, a request naming its session without it cannot release its grants or commit under its name; clients that never claim keep working
- [Security & supply chain](security.md) — kill switches, hash-pinned install, attestation verification, threat model
- [Changelog](../CHANGELOG.md) — version history
- [Paper on arXiv (2603.15183)](https://arxiv.org/abs/2603.15183) — formal protocol, TLA+ verification, simulation results

### Coherent workspace: the data plane for shared files

The framework adapters wrap a store. `CoherentVolume` is the other half — the **data-plane appliance**, the building block that makes a shared *workspace* coherent for plain files on disk, with no framework in the loop. Architecturally it's an out-of-process coordinator *client*, not an in-process wrapper: it writes the policy, spawns (or attaches to) a local coordinator over SQLite-WAL, and routes reads and writes through it. Your content stays on the real filesystem; the coordinator holds only MESI state, a content hash, and a version per managed file. On a Linux disk that folds no file names, the coordinator can keep that state in a Postgres store you provision instead of SQLite. That is experimental and off by default: one coordinator per workspace and per Postgres tenant, on one machine, and the one Postgres primary is a single point of failure that nothing here replicates or fails over ([details](#keeping-coordinator-state-in-postgres)). Point a sibling volume in another process at the same workspace and it attaches to the same coordinator, so a single-host fleet shares one coherent view. Every volume in that fleet must declare the **same** `managed` globs: an attaching volume adds nothing to a running coordinator's policy, so at attach each volume checks the globs it declared against the coordinator's strict, tracked and ignored sets and refuses, naming them, if any is not enforced. A mixed-globs fleet is unsupported; it fails closed rather than quietly. Such a volume also attaches to the Claude Code plugin's Node coordinator from plugin 0.7.0, in refuse mode too, but only to one already running whose `.coherence/tracked.yaml` and `.coherence/strict_mode.yaml` list its globs: a volume never starts the Node coordinator, and one built while no coordinator runs writes its globs and starts this package's coordinator, which refuses a store the Node coordinator created. There it gets no caller principal, has no snapshot sessions or handoffs, and `gate()` always holds ([details](#a-volume-on-the-node-coordinator)).

```python
from ccs.adapters.coherent_volume import CoherentVolume

vol = CoherentVolume(workspace_root, managed=("plans/**", "memory/**"))
data = vol.read("plans/plan.md")              # bytes — registers a SHARED view
vol.write("plans/plan.md", revise(data))      # stale view? denied fail-closed
data = vol.reacquire("plans/plan.md")         # recover: clear the stale view + mandatory fresh read
vol.release("plans/plan.md")                  # done with one file: give its grant back to peers
vol.close()                                   # done with the volume: give every grant back

with CoherentVolume(workspace_root, managed=("plans/**",)) as vol:
    vol.write("plans/plan.md", revise(vol.read("plans/plan.md")))
# leaving the block closed the volume
```

The explicit `read` / `write` / `reacquire` / `write_cas` / `release` / `close` API is the **supported** primitive (`write_cas(path, make_content)` is the optimistic counterpart for same-key contention — the loser gets a typed conflict, never a silent drop; use one or the other on a file, not both). For code you'd rather not rewrite, an **opt-in, demo-grade** `open()` shim routes managed-path opens through the volume so existing `open()` / `pathlib` calls get coherence unchanged:

```python
from ccs.adapters.coherent_volume import coherent_workspace

with coherent_workspace(workspace_root, managed=("plans/**",)):
    text = open("plans/plan.md").read()       # registers a SHARED view
    open("plans/plan.md", "w").write(edit)    # stale view? raises when the file closes
# leaving the block closed the volume, giving back the files it wrote
```

**Scope, honestly.** Plain `write()` prevents the **sequential** stale-read→write lost update for a single-host fleet sharing one workspace (A reads v1, B reads v1, A commits v2, B's stale write is denied → B re-reads); **concurrent** same-key racers go through `write_cas` — one winner, the loser gets a typed conflict and re-derives, never a silent drop. Do not mix the two on one file: a compare-and-swap commit is recorded before its bytes reach disk, and on this package's coordinator a `write()` from another volume in that moment raises `CommitLanding` and writes nothing, for at most 60 seconds; wait about a second, re-read with `read_with_version()` and `write_cas_at()` at the version that read returns ([details](#mixing-plain-and-compare-and-swap-writers)). A volume built with `on_held="refuse"` raises `OtherHolder` instead of taking a managed file another agent holds; that holds among refuse-mode writers only, and it needs a coordinator from 0.16.0 or the Claude Code plugin's Node coordinator from 0.7.0 ([details](#refusing-a-file-another-agent-holds)). On such a coordinator, every spelling the workspace disk opens as one file (`PLAN.MD` and `plan.md` on macOS, a composed or a decomposed `é`, `./` and `//` variants) reaches that file's one record, so it meets the same holder, refusal and strict-mode rule; on a disk that folds nothing, names that differ by case or accent form stay separate files ([details](#one-file-many-spellings)). A refuse-mode write through a link whose name is under `managed` to a file outside it raises `LinkOutOfManaged` instead of taking that file from its holder ([details](#refusing-a-file-another-agent-holds)). Edits that bypass the volume entirely are caught at the boundary by the [foreign-edit guards](#foreign-edit-guards-writes-that-bypass-the-coordinator). It does **not** catch an agent that re-reads fresh bytes and then writes a buffer computed from older ones. A volume keeps the write grant of each file it wrote until it calls `release(path)` or `close()`, or a `with` block or `coherent_workspace()` closes it; a volume that exits without `close()` leaves its grants to the coordinator's sweep (about 10 minutes), or on the Node coordinator, which has no sweep, to an opted-in request after 30 minutes ([details](#letting-go-release-and-close)). Each `write_cas` conflict or `reacquire()` gives the volume a new identity on the coordinator; the volume tells the coordinator once it no longer uses one, and at `close()` that it is done with all of them, so their per-file state, heartbeat and `/status` row leave the coordinator on this package's coordinator from 0.16.0 or the Claude Code plugin's Node coordinator from 0.7.0; an older coordinator keeps them ([details](#attempts-a-volume-ends)). The `open()` shim is convenience, not the contract: it covers `open()`/`pathlib` text+binary read/write, but not raw `os.open`, subprocess redirection, `mmap`, or append/update modes — those delegate to the original `open()` unchanged. Run it yourself: `python -m examples.coherent_volume.main` (offline, deterministic, no keys), or read the [positioning + FAQ](https://agent-coherence.dev/rag/).

### Foreign-edit guards: writes that bypass the coordinator

Coordination covers writers that opt in — but real workspaces also get edited from *outside*: a human fixes a file in an editor, a formatter rewrites it, a CI script regenerates it. Without a guard, the next agent write silently buries that edit, and the next agent read silently builds on bytes the coordinator never saw. `CoherentVolume` guards both boundaries with a content-hash check:

- **Write boundary — on by default.** Before writing, the volume checks whether the managed file's on-disk bytes changed out-of-band since it last read or wrote them. If they did, the write raises `StaleView` instead of clobbering the foreign edit — recover with `reacquire()` (fresh read → re-derive → re-write). Opt out with `CoherentVolume(on_stale_write="allow")` to restore last-writer-wins. A file that the process may not read cannot be checked: `write()` replaces it without `StaleView` even if it changed, while `write_cas()` and `write_cas_at()` raise `PermissionError`.

- **Read boundary — opt-in.** With `CoherentVolume(on_stale_read="raise")`, re-reading a managed file whose bytes changed out-of-band raises `StaleView` instead of returning bytes your other state wasn't computed from; in strict mode the coordinator enforces the same check server-side. A volume does not deny its own just-written bytes once their commit is recorded — the benign commit→disk-write lag window is recognized and suppressed; bytes whose commit never reached the coordinator are refused until a `write()` records them. `on_stale_read` governs `read()` only. Whatever it says, the versioned reads — `read_with_version()`, `read_with_version_generation()` and the MCP `swg_read` — refuse a managed file whose bytes are not the coordinator's content at the version it reports, outside that same window after the volume's own commit: they raise `StaleView` whose `reason` is `split_pair`, so it can be told from other stale views (`swg_read` answers a `stale_view` deny with no version), rather than hand out a version a compare-and-swap would then be checked against.

```python
vol = CoherentVolume(workspace_root, managed=("plans/**",), on_stale_read="raise")
# a formatter rewrites plans/plan.md out-of-band …
vol.write("plans/plan.md", revised)   # StaleView — the foreign edit survives
fresh = vol.reacquire("plans/plan.md")  # recover: fresh read, re-derive, re-write
```

**Scope, honestly.** These are content-hash checks at the volume's read/write boundary — best-effort point-in-time detection, not filesystem interception. A write that never goes through the volume is *caught at the next volume read/write of that file*, not blocked as it happens; watching unmanaged external sources is on the roadmap, demand-gated. What happens before that next read or write is now observable: the Python coordinator's sweep asks git which coordinated files changed on disk and records each change it cannot account for as `foreign` — counted, never denied — and `ccs.diagnose.foreign_writes.read_foreign_write_report` reads the tally back offline from a closed `state.db` ([foreign-write detection](#foreign-write-detection--who-wrote-this-behind-my-back)). It watches only files git tracks, and only when the coordinator's root is the top of its git work tree ([#241](https://github.com/Cohexa-ai/agent-coherence/issues/241)). These guards are enforced by tests, not TLA+ — the model-checked invariants cover the protocol state machine, not disk bytes. They cover `read()`/`write()` (and the MCP tools that wrap them); the CAS paths check *versions* instead — `write_cas`/`write_cas_at` still fail closed on a foreign edit (the content-checked comparand read wedges rather than clobbering), but a multi-file `atomic_publish` **does not check disk content at all** — see its [scope note](#atomic-multi-file-publish).

### MCP server: `stale-write-guard-fs`

The same guarantee for agents that speak [Model Context Protocol](https://modelcontextprotocol.io) — Claude Code, Cursor, or a custom runtime — with **no Python integration at all**. `stale-write-guard-fs` is a stdio MCP server that wraps `CoherentVolume` and exposes coordinated file access as thirteen tools:

```bash
pip install "agent-coherence[mcp]"
```

```json
{
  "mcpServers": {
    "stale-write-guard-fs": {
      "command": "stale-write-guard-fs",
      "env": { "SWG_ROOT": "/path/to/shared/workspace" }
    }
  }
}
```

The thirteen tools and the HTTP effect fence are listed, with every answer each one gives, in the [MCP server section](#stale-write-guard-fs-mcp-server).

The server binds one workspace per session (`SWG_ROOT`, defaulting to its working directory; the whole workspace is guarded unless `SWG_MANAGED` — a comma-separated glob list — narrows it), rejects path traversal and any access to the coordinator's own state directory, and fails closed on IO errors. `SWG_ON_HELD=refuse` is opt-in refuse mode: `swg_write` then refuses a managed file another agent holds instead of taking it, and its refusal tells the agent how to wait; unset, it takes the file as before. A refuse-mode server whose coordinator cannot refuse prints one line and exits `2` rather than start ([details](#stale-write-guard-fs-mcp-server)). Denials come back as typed, machine-readable payloads — an agent can parse `recover: reacquire` and self-heal instead of retrying blindly. If the coordinator stops answering, every tool call answers `coordinator_unavailable` with `recover: stop_and_report`: the agent stops, writes nothing by another route, and reports that the server must be restarted, unless `swg_status` then shows that the coordinator was only slow ([details](#when-the-coordinator-does-not-answer)); in refuse mode the restarted server's writes can be refused by the old run's holds for about 10 minutes, or up to 30 on the Claude Code plugin's coordinator. If it fails while answering a read, or while releasing the write grant an earlier `swg_write` left held, the call answers `coordinator_failed`: the agent tries once more, then stops and reports; a write whose commit gets that answer, or an HTTP 5xx, may have landed, so it answers `commit_unconfirmed`, with `recover: write_again` for `swg_write`, whose bytes are already on disk ([details](#when-the-coordinator-answers-with-a-failure)). An agent gives a file back as soon as it finishes writing it with `swg_release`, and when the host ends the server normally, it closes its volume first, so the files it wrote are given back to other agents at once rather than after the coordinator's sweep. The first server started on a workspace with no coordinator running hosts the coordinator in its own process, so its exit, even a normal one, stops the coordinator for the other servers there. Run the red→green demo: `python -m examples.mcp_stale_write_guard.main` (offline, deterministic, no keys).

**Scope, honestly.** Same contract as the volume it wraps: single-host, managed paths, cooperative — it guards agents that route file access through the tools; it cannot see edits made around them. The next `swg_write` refuses to replace such an edit only in a managed file that this server read or wrote before the edit: see **What `swg_write` checks** in the [MCP server section](#stale-write-guard-fs-mcp-server).

### Effect-ordering gate

Agents don't only overwrite files — they fire *effects* (a deploy, a PR, a shell command) computed from inputs they read earlier. If the input moved in between, the effect fires on stale state. `gate()` narrows that window: it captures the input's `(version, ownership generation)` pair at decision time, re-reads the pair at the effect boundary, and fires only if **both** are unchanged at that re-read — otherwise it holds the effect before it runs. The two comparands catch different failures: the version catches a peer that changed the input; the generation catches a coordinator sweep that reclaimed the grant the input was read under while the bytes never moved — a stalled agent whose lease lapsed mid-decision would otherwise fire its effect on revoked authority, with the version check none the wiser. One revocation moves *neither* comparand: a peer's pessimistic write-acquire takes the holder's grant with no commit behind it yet (version unmoved) and no epoch bump (that trigger is deliberately outside the bump set). The gate closes that leg by also requiring the re-read itself to be served under a *standing* grant — a preempted holder's re-read comes back stale, and the effect holds. That re-read is a verification read the coordinator does not re-grant, so the hold is level-triggered: a bare retry holds again until the caller reacquires. This third leg is enforced by tests (the claim ladder pins it), not TLA+ — the model-checked `NoStaleAdmit` covers the comparand pair.

```python
from ccs.adapters import CoherentVolume, gate

vol = CoherentVolume(workspace_root, managed=("deploy/**",))

# fires run_deploy(plan) only if deploy/config.txt is unchanged since decide() read it;
# else raises StaleView before the deploy runs — reacquire() and re-decide.
gate(vol, "deploy/config.txt", decide=plan_deploy, effect=run_deploy)
```

It's plain Python, so the same call drops into a LangGraph node, a CrewAI task, or a raw script unchanged.

**Three surfaces, one rule.** `gate()` is the Python spelling of the fence. `swg_gate` is the MCP one, and `POST /hooks/effect-fence` is the HTTP one, for any client that speaks neither. All three ask the same question, classify it with one branch table and answer from the same hold reasons, but they do not always reach the same reason for the same input. Those reasons are a wire vocabulary, published with each one's establisher and its own recovery in the [effect-fence contract](#effect-fence-over-http). All three hold with `content_claim_absent` when the coordinator records no content for the file, because nothing can then confirm that it is unchanged. A read that sends the file's hash records it, unless an edit of the file was already started ([when](#capturing-the-comparands)); a write through the coordinator always does. The inputs differ. `gate()` and `swg_gate` read the file at the effect boundary, so they hold a change made outside the coordinator. The HTTP route never reads the file. It compares the content hash you send with the coordinator's record, so a change made outside the coordinator since your read still gets `proceed`. To catch it, hash the file again just before the call and compare that hash with the one you read. And for a tracked path the coordinator holds no record of, the HTTP route holds `input_vanished`, while the verification read behind `gate()` and `swg_gate` registers the path at version 1 with the hash of the file as it is now, so they proceed for an input captured at version 1 even when the file changed after the capture, and hold `version_moved` for a later one ([#792](https://github.com/Cohexa-ai/agent-coherence/issues/792)).

**Scope, honestly.** The gate *orders* effects, it does not roll them back: it fires pre-effect and never undoes one, so for an escaping effect there's a residual re-read→fire window it narrows but can't close. It's single-host and cooperative — the agent opts in. Both comparands are fail-closed: an unconfirmed version (degraded read) or an unconfirmed generation (a strict-mode deny, or a coordinator that reports no generation or does not say whether it records the file's content, as every one older than v0.17.0) HOLDs rather than firing. For a pure *write* effect, use `vol.write_cas_at(path, expected_version, content)` directly, which is the atomic, no-window path. Gating several mutually-consistent inputs at once is a [snapshot-session](#multi-artifact-snapshot-sessions) operation on the coordinator, not this single-input wrapper. Run it: `python -m examples.effect_gate.main` (offline, deterministic, no keys), or add `--baseline` to see the stale fire it catches; `python -m examples.gate_effect_ordering.main` adds the reclaimed-lease act (version unchanged, authority revoked, deploy held).

### Snapshot sessions in short

`gate()` protects one input. But an agent that reads *several* artifacts one by one — a plan, a config, a memory file — can see a torn combination: `plan.md` from before a peer's commit and `config.json` from after it. Every individual read was current; the *set* never coexisted (read-skew). A snapshot session closes that window: it pins a consistent cut of the artifacts you name, captured at a single point, and serves every session read from that cut while peers keep writing.

Against a running coordinator (the same one `CoherentVolume` spawns), over HTTP:

```text
POST /session/begin      {session_id, read_set: ["plans/plan.md", "config/app.json"]}
                         → {session_token, cut: {path: version}, …}
POST /session/read       {session_id, session_token, path}
                         → the artifact at its PINNED version — never a newer one
POST /session/commit     {session_id, session_token, path, content}
                         → wins only if no peer moved the artifact since the cut
POST /session/heartbeat  {session_id, session_token} — keep the session's lease alive
```

Or in-process: `CoordinatorService.begin_session(read_set=…, owner=…)` → `session_read(…)` / `session_commit(…)`. The cut is an inspectable `{artifact: version}` map, not an opaque handle — you can read exactly which versions your session is pinned to.

Fail-closed by construction: reading an artifact that was **not** in the pinned read-set is refused with a typed rejection — never silently served from live state. Sessions have a bounded lifetime backed by a heartbeat lease: a session whose heartbeat lapses, or that is lost to a coordinator restart, is invalidated — later reads get a typed "session invalidated" rejection telling the agent to re-establish, never a quiet fall-through to whatever is current. Model-checked: `NoReadSkewWithinCut` and `PinAlwaysRetained` ([`formal/tla/Snapshot.tla`](../formal/tla/Snapshot.tla)).

**Scope, honestly.** This prevents **read-skew** — torn reads across artifacts. It does not add write-skew prevention: commits validate per-artifact against the pinned base through the same optimistic CAS as `write_cas`, so two sessions that read one cut and write *different* artifacts can still interleave. Single coordinator, single host. When the coordinator retains version bodies it serves the pinned bytes directly; otherwise it returns the pinned version and content hash as a typed signal and the caller fetches the bytes from its own data plane.

### Atomic multi-file publish

`write_cas_at` lands one file if it hasn't moved. But an agent often edits a *set* of files that must stay consistent — a plan and its manifest, a config split across files — and must land them **together or not at all**, never a torn pair where one file references another that already changed. `atomic_publish` is that all-or-nothing batch:

```python
from ccs.adapters import CoherentVolume

vol = CoherentVolume(workspace_root, managed=("proj/**",))

# lands BOTH files iff each is still at the version the agent read; otherwise the
# WHOLE publish is held (StaleView / CasVersionConflict) with NO file written.
versions = vol.atomic_publish([
    ("proj/plan.md",     plan_version,     new_plan_bytes),
    ("proj/manifest.md", manifest_version, new_manifest_bytes),
])   # -> {"proj/plan.md": 2, "proj/manifest.md": 3}
```

Either every member's version advances or none does, and a moved member holds the whole batch — a torn *commit* is never a reachable state, formally specified as the `NoPartialPublish` invariant in [`formal/tla/AtomicPublish.tla`](../formal/tla/AtomicPublish.tla). `AtomicPublish.tla` is specified and semantically validated but is not in the CI sweep — it is held out pending a bounded encoding that converges within the CI time budget, so `NoPartialPublish` is not among the invariants model-checked on every push. A single-file publish takes the direct CAS path; a multi-file publish opens a [snapshot session](#multi-artifact-snapshot-sessions) so the versions it checks are captured at one point (no member read across a peer commit). Run it: `python -m examples.atomic_publish.main` (offline, deterministic, no keys), or add `--baseline` to see the file-by-file torn pair it prevents.

**Scope, honestly.** The all-or-nothing guarantee is at the **coordinator commit** — that is what `NoPartialPublish` covers. Disk materialization happens *after* the commit and is best-effort: every file is staged to a temp then renamed into place, so a disk fault fails before any rename (disk stays uniformly old) and a rename failing partway raises a typed `PublishMaterializationError` naming exactly which files landed — never a bare error implying nothing published. This shrinks, but a crash between renames can't fully eliminate, the multi-file disk window (there is no POSIX multi-file atomic rename); on that error the coordinator is ahead of disk: write each file that didn't land again with `write()`, using the bytes you published (a versioned read of such a file is refused until then). That `write()` from the publishing volume is admitted at once, since a volume's own commit never refuses its own writes; another volume's plain `write()` of such a file raises `CommitLanding` on this package's coordinator, for at most 60 seconds. It is single-host and cooperative. The multi-file path also adds a small capture→commit window (the session open); a peer winning it **holds** the publish rather than tearing it. This is all-or-nothing *publish* of a file set — not rollback of effects that already escaped, and not write-skew prevention across sessions. And the staleness it detects is *version* drift: only writes routed through a volume advance versions, so an edit that bypasses the volume entirely (a human in an editor, a formatter, a script writing a member directly) is invisible to a multi-file publish — the batch commits and overwrites it. A single-file publish and plain `write()` fail closed on that same edit via the [foreign-edit guards](#foreign-edit-guards-writes-that-bypass-the-coordinator); use `atomic_publish` only for file sets whose every contending writer goes through a volume.

### Basis check: act only while every input is unchanged

A check, a review or an approval reads several shared files, records what it saw, and is acted on later — sometimes from another process. Before the act lands it needs one answer: is every input still the version it read? `gate()` checks one input and captures it at its own call; a snapshot session pins at its own begin; a fence call per input stops at the first moved one; and publishing every input again rewrites them all, which makes every other reader's recorded versions stale. A **basis** answers it in one step: for each input, the path, the version read and the registration of the record it was read from, which changes when a deleted path is registered again.

```python
from ccs.adapters import CoherentVolume

vol = CoherentVolume(workspace_root, managed=("tasks/**",))

plan, plan_member = vol.read_for_basis("tasks/plan.md")        # the bytes, and a plain-data member
budget, budget_member = vol.read_for_basis("tasks/budget.md")
approvals, approvals_version = vol.read_with_version("tasks/approvals.md")
basis = [plan_member, budget_member]                             # elsewhere: BasisMember(**fields)

answer = vol.check_basis(basis)   # "proceed", or "hold" naming EVERY moved input and why
outcome = vol.commit_if_basis(basis, "tasks/approvals.md", approvals_version, approvals + b"approved\n")
# writes the approvals file only while the plan, the budget and the target are all unchanged;
# a hold writes nothing, and no input is rewritten
```

Every member is compared at one instant, under one hold of the coordinator's locks; the commit form compares the basis again inside the target's own compare-and-swap, so a peer's commit of an input cannot land between the compare and the write. A hold names each moved input with one reason from a closed set (`version_moved`, `input_vanished`, `basis_member_unmanaged`, `basis_member_replaced`, `basis_member_content_differs` or `content_claim_absent` when a member names a content hash, or `version_unconfirmed` when nothing could be compared in time) and a recovery class (`rederive` or `retry`); a refused target is reported apart from the inputs. The same calls exist in process (`CoordinatorService.check_basis` / `commit_if_basis`) and over HTTP (`POST /basis/check`, `POST /basis/commit`, with a strict schema: a malformed request is `400`, never a hold). Run it: `python -m examples.basis_gate.stale_check` and `python -m examples.basis_gate.stale_approval` (offline, deterministic, no keys) — a peer edits two inputs between the read and the act, and each guard is shown against it. Full contract, every answer and the HTTP tables: [Basis check](#basis-check).

**Scope, honestly.** A `proceed` is true at its instant only: it does not make a later act atomic, so when the act is a file write, use `commit_if_basis`. It compares versions and registrations — a byte-identical re-save holds, a sweep's reclaim of a grant does not, and grant state is not consulted, so build the act from the bytes `read_for_basis` returned, not a later read of the disk. It compares only the inputs you pass: a retry that leaves out an input the decision read, or passes a freshly read member with work built from the old bytes, proceeds. A member can also name the SHA-256 of the bytes the work was built from, in process, over HTTP and on `CoherentVolume`, and then holds when the coordinator records another hash or none. On `/basis/commit` that member hash is what was read, while the top-level `content_hash` is the hash of the bytes written, recorded as given. A commit that passes no hash records the hash of the body it commits, so after any commit a member naming the hash of the older bytes holds. An edit made outside the coordinator moves neither the hash nor the version ([what it covers](#naming-the-content-hash-of-what-you-read)). Single host, cooperative writers. Served by the Python coordinator only: the Claude Code plugin's Node coordinator answers the routes `404`, and `CoherentVolume` raises `BasisCheckAbsent` rather than answer `proceed`. The compare is model-checked in [`formal/tla/BasisGate.tla`](../formal/tla/README.md) on the in-memory and SQLite registries (the Stale-basis commit row above); bytes, content hashes, the target's grant checks and the HTTP answer bodies are covered by tests.

### Workspace versioning & restore

Everything above keeps shared state safe *while* agents write it. Workspace versioning answers the after-the-fact question: an agent mutated a workspace spread across backends — files on disk, objects in S3 — the attempt failed, and you want it **back**, with per-member honesty about what can and cannot come back:

```python
from ccs.adapters.workspace import WorkspaceVersioner

wv = WorkspaceVersioner(service=service, owner=owner, file_resolver=resolver)
wv.add_file_member(source, "ws/notes.md")
wv.add_object_member(binding, "reports/summary.txt")   # a CoherentObject (S3)
wv.add_forward_only_member("actions/deploy-step")      # named, not captured

checkpoint = wv.checkpoint("before-migration")         # pins on by default
report = wv.restore(checkpoint.record.checkpoint_id)   # per-member terminal truth
```

A **checkpoint** is a named manifest of native version pointers (an S3 `versionId`, a file's coordinator version) and content fingerprints — never a second copy of your bytes — captured as a **skew-declared cut**: the capture window is recorded rather than hidden, and a member that moved inside it is flagged, not silently torn. A member missing at capture is recorded as *absent*, so restore includes delete legs. **Restore** drives one conditional write per member under a termination contract, so it always **concludes** with a frozen per-member report — `restored` (the captured bytes landed over whatever was live, and the report says per member what that write discarded), `converged` (live state already matched), `conflict` (a live foreign writer won: bounded re-drive, never a livelock — *that* member's live state survives), `target_lost` (the captured version is gone — reported, never substituted), `held_unconfirmed`, or `forward_only_skipped`.

Every member carries an honest **restore tier**: `restorable` (versioned S3, backed by a legal hold in *your* bucket), `restorable-unpinned` (history exists **now** and may expire), or `forward_only` (described, not restorable — stated at capture, not discovered at restore). The durable truth is the pair `(restore_tier, pin_state)`: `(restorable, unpinned)` is rendered **claimed-but-not-yet-backed**, never as a plain promise. Scriptable from the shell, where exit code `3` means *the restore concluded — read the report*:

```bash
agent-coherence-workspace checkpoint before-migration --file notes.md --file plan.md
agent-coherence-workspace status <checkpoint-id>     # (restore_tier, pin_state) per member
agent-coherence-workspace restore <checkpoint-id>    # 0 no absorbed outcome · 3 concluded with absorbed outcomes
```

**Who may restore a checkpoint, and releasing its pins.** A checkpoint records who took it, and nothing checks a restore against that: often the point is that someone else restores it. To restrict who may, name a **receiver** when you take it — `wv.checkpoint(name, receiver=<their owner id>)`, or `receiver_session_id` on `POST /workspace/checkpoint` — and any other controller is refused `not_the_receiver`. With or without a receiver, the first controller to register a restore **claims** the checkpoint: any other controller is then refused `already_registered`, the claimant's own retries commit nothing twice, and the claim is never released, so if that controller stops, resume with it or take a new checkpoint (which captures the workspace as it is now). A registration is also checked against the checkpoint itself: a path it does not describe (`not_a_checkpoint_member`) or bytes other than the captured ones (`fingerprint_mismatch`) are refused before anything changes. In-process, `restore()` checks the receiver and the claim before it writes anything and raises `CheckpointRegistrationRefused`; the CLI exits `2`. `wv.release_checkpoint(checkpoint_id)` drops the pins a checkpoint holds — keeping any S3 hold another checkpoint in the same registry still relies on — and leaves its manifest in place. It is one-way and Python-only, and each S3 member must first be re-declared on that versioner through the binding and key that placed its hold. More in the guide: [who may restore a checkpoint](#who-may-restore-a-checkpoint-and-what-its-registration-accepts) and [dropping a pin](#the-honesty-model-restore-tiers-and-pin-states).

**Scope, honestly.** Single-host coordinator — checkpoints, pins, and restore progress live in local coordinator state and make no cross-host claims. Restore is over **artifacts, never effects**: a file or an object comes back, a sent message does not. File members are detection-only (`no-arbiter`) — only a backend with a native conditional write arbitrates a racing foreign writer — and they ride coordinator retention, which offers no per-version hold: their tier stays `restorable-unpinned`, and a version that ages out surfaces as `target_lost` rather than restoring different content. Restore is a *forward* commit carrying old bytes: versions strictly increase, history is never rewritten. And a restore is **not a merge**: a member whose content moved after the capture is put back over, the later content is gone, and nothing on this path refuses that write. What you get is the record of it — per member, the version and the digest discarded, where the leg could read them — plus `restore --exit-nonzero-on-discarded-content` to make such a run exit non-zero after the fact. Exit `0` means no member ended in an absorbed outcome; it never meant nothing was overwritten. S3 members are captured and restored through the Python API, because their bindings carry credentials the CLI never holds. Run it: `python -m examples.workspace_versioning.main` (offline, deterministic, no keys), or add `--baseline` to see the loss first; `python -m examples.session_handoff.main` runs two sessions as separate processes that hand work over through a checkpoint and a restore, including the bounded `conflict` when the first is still writing. Full honesty model — tiers, pin states, the retention caveat, the exit-code contract: [guide § Workspace versioning & restore](#workspace-versioning--restore-workspaceversioner).

### Release status

**`v0.18.0` released — `gate()` takes an idempotency key, gates hold on a file whose content was never recorded, and an agent no longer keeps reading content that has since changed.** `gate(..., idempotency_key=, payload_digest=)` returns the key's record, and runs the effect only under a durable record begun before it, so a retry under the same key is told what the key holds. `gate()`, `check_fence()` and `swg_gate` hold on a file whose content the coordinator has never recorded, and the next read that sends the file's hash records it. `agent-coherence-action-lookback` counts past actions that fired after a declared input changed between decision and fire. Agents no longer keep reading, or building on, an old copy after a write raises, when threads share an agent, or after a workspace restore. A committed policy file is read only up to 64 KiB. It kept registry schema 11, and this release moves the store to 12: read [Upgrading from 0.18.0](#upgrading-from-0180) first, then [Upgrading from 0.17.1](#upgrading-from-0171).

This builds on 0.17.1: **`v0.17.1` — a workspace's access key can be replaced, and a coordinator a 0.16.1 stop left holding the lock can be ended.** `agent-coherence-coordinator --rotate-secret` writes a new key to `.coherence/hook.secret` while no coordinator serves the workspace, so the next coordinator to start refuses the old one ([details](#rotating-the-workspace-key)); off macOS, stop the plugin's Node coordinator first, since it can run there without the workspace lock. `--prepare-for-migration` ends the detached worker a 0.16.1 `--prepare-for-migration` left holding the workspace lock, once it confirms it. A `.coherence` at any depth, and a hard-linked second name for a file in the workspace's `.coherence`, are refused as coordinator state. It kept registry schema 11; see [Upgrading from 0.17.0](#upgrading-from-0170).

This builds on 0.17.0:

**`v0.17.0` — an effect-outcome record, a basis check that writes one file only while every input is unchanged, and a plain write refused rather than lost while a compare-and-swap commit lands.** A caller that drives a payment, a deploy or a message records it under a key before it fires, so a retry after a timeout or a crash learns that the effect may already have fired instead of firing it again: in process, over HTTP, from `CoherentVolume` and over MCP (`swg_effect_begin`, `swg_effect_settle`). A basis check records the version and registration of every file a decision read, and optionally the hash of its bytes, and `commit_if_basis` writes one file only while all of them are unchanged. On this package's coordinator, a plain `write()` of a strict-mode file made while another session's compare-and-swap commit of it is still reaching disk raises `CommitLanding` and writes nothing; a `remote_endpoint` volume is not guarded. `CoherentVolume` never reads or writes a path into the coordinator's state directory that a caller names (such a path raises `WorkspacePathRefused`), and `agent-coherence-verify-evidence` checks a signed evidence export offline.

A coordinator can also keep its state in a Postgres store you provision; that is experimental and off by default, takes one coordinator per workspace and per Postgres tenant, makes the one Postgres primary a single point of failure that nothing here replicates or fails over, and is refused for a workspace on a disk that folds file names (the macOS default) ([details](#keeping-coordinator-state-in-postgres)).

0.17.0 built on 0.16.1: a strict-mode session that can read a stale file again and keep working, and an opt-in deny for edits of a held strict file.

**Upgrading from 0.17.x or 0.18.0.** Back up `.coherence/` before the first start: the registry schema of the default store moves from 11 to 12, a writer of this release migrates the store, and 0.17.0 to 0.18.0 then refuse it. A store in Postgres has to be upgraded by hand, with every coordinator on it stopped, and an earlier release then refuses it; [Upgrading from 0.18.0](#upgrading-from-0180) has the steps, which are the same for a store from 0.17.x. A coordinator on a non-loopback address (experimental) now starts only with a certificate and with its state in Postgres, and its clients need https; [Move a remote coordinator to https](#move-a-remote-coordinator-to-https) has those steps.

**Upgrading from 0.16.x.** Back up `.coherence/` before the first start: the registry schema moves from 10 to 12, a writer of this release migrates the store, and 0.16.x then refuses it. If you stop a 0.16.1 coordinator with `--prepare-for-migration` before upgrading, check that the process named in `.coherence/server.pid` has exited, and end it if not, before you back up and upgrade (after the upgrade, the `--prepare-for-migration` of 0.17.1 ends it once it confirms it); the guide's [Upgrading from 0.16.1](#upgrading-from-0161) has the steps. Upgrade the coordinator and its clients together. A plain write can now raise `CommitLanding`, a path into `.coherence` raises `WorkspacePathRefused`, `**/plan.md` no longer matches `myplan.md`, and in remote coordinator mode (experimental, demo-grade and off by default) the secret and CA files must be regular files; the guide's [Upgrading from 0.16.1](#upgrading-from-0161) lists the changes and the backup steps, and [CHANGELOG.md](../CHANGELOG.md) has the full upgrade note. Plugin 0.7.1 works with 0.17.0 and 0.17.1; pair them with plugin 0.8.0 or later for the same `**/` matching. From 0.16.0, read the 0.16.1 upgrade note in [CHANGELOG.md](../CHANGELOG.md), then [Upgrading from 0.16.1](#upgrading-from-0161). From 0.15.0, read [Upgrading from 0.15.0](#upgrading-from-0150) as well.

See [CHANGELOG.md](../CHANGELOG.md) for the full version history and [releases](https://github.com/Cohexa-ai/agent-coherence/releases) for tagged artifacts. Alpha — APIs may change before `v1.0`.

---

## Namespace convention

CCSStore overloads the `namespace` tuple that LangGraph passes to `get` and `put`:

| Position | Meaning | Example |
|----------|---------|---------|
| `namespace[0]` | Agent identity | `"planner"`, `"reviewer"` |
| `namespace[1:]` | Artifact scope | `("shared",)`, `("project", "v2")` |

**Two agents share an artifact when their scopes match:**

```python
# Both address the same "codebase" artifact
store.put(("reviewer_a", "shared"), "codebase", {...})
store.get(("reviewer_b", "shared"), "codebase")  # reads what reviewer_a wrote
```

**Agent-private artifacts:** include the agent name in the scope.

```python
store.put(("planner", "planner", "scratch"), "draft", {...})
# scope is ("planner", "scratch") — other agents cannot see this key
```

This convention is required. Namespaces with fewer than two elements raise
`ValueError`.

The artifact id keeps each scope label and the key apart, so `("a:b",)` and
`("a", "b")` are different scopes.

---

## Strategies

Pass `strategy=` to `CCSStore(...)` to control when invalidated entries are
re-fetched.

| Strategy | Behaviour | Best for |
|----------|-----------|----------|
| `"lazy"` *(default)* | Fetch on next read after invalidation | Most workloads |
| `"eager"` | Pre-fetch as soon as an invalidation signal arrives | Low-latency reads |
| `"lease"` | Entries expire after a TTL regardless of writes | Time-sensitive data |
| `"access_count"` | Fetch on every N-th access | High-read, low-write |
| `"broadcast"` | Always fetch — no local caching | Debugging, correctness testing |

Strategy-specific kwargs are forwarded directly:

```python
store = CCSStore(strategy="lease", lease_ticks=10)
store = CCSStore(strategy="access_count", threshold=3)
```

---

## Observability

Pass `on_metric` to receive a `StoreMetricEvent` after every operation:

```python
from ccs.adapters import CCSStore, StoreMetricEvent

events: list[StoreMetricEvent] = []
store = CCSStore(strategy="lazy", on_metric=events.append)

# ... run your graph ...

hits   = [e for e in events if e.operation == "get" and e.cache_hit]
misses = [e for e in events if e.operation == "get" and not e.cache_hit]
saved  = sum(e.tokens_consumed for e in misses) - len(hits)  # rough savings
```

### `StoreMetricEvent` fields

| Field | Type | Description |
|-------|------|-------------|
| `operation` | `str` | `"get"`, `"put"`, `"search.hit"`, or `"degraded"` |
| `namespace` | `tuple[str, ...]` | Full namespace including agent name |
| `key` | `str` | Artifact key |
| `agent_name` | `str` | First element of `namespace` |
| `tokens_consumed` | `int` | `1` on cache hit; estimated content size on miss |
| `cache_hit` | `bool` | `True` when served from local cache |
| `tick` | `int` | Logical clock at the time of the operation |

Token estimation: `max(1, len(json.dumps(value)) // 4)`. Override by including
`"__ccs_size_tokens__": N` in your artifact value.

---

## State transitions log

Pass `state_log` to receive a structured dict for every stable MESI state transition.
Intended for external tools — debuggers, visualizers, audit pipelines — that need to
correlate agent behavior with coherence state changes without coupling to CCS internals.

```python
import json

log = []
store = CCSStore(strategy="lazy", state_log=log.append)

# ... run your graph ...

# Write JSONL
with open("transitions.jsonl", "w") as f:
    for entry in log:
        f.write(json.dumps(entry) + "\n")
```

### Log entry schema

Each entry is a flat `dict` with exactly these eight keys:

| Field | Type | Description |
|-------|------|-------------|
| `tick` | `int` | Monotonic operation counter within this `CCSStore` session |
| `artifact_id` | `str` | UUID of the artifact whose per-agent state changed |
| `agent_id` | `str` | UUID of the agent whose state changed |
| `agent_name` | `str \| None` | Agent display name (resolved from `namespace[0]`); `None` for low-level registry callers |
| `from_state` | `str` | Previous state: `"MODIFIED"`, `"EXCLUSIVE"`, `"SHARED"`, or `"INVALID"` |
| `to_state` | `str` | New state after the transition |
| `trigger` | `str` | Coordinator operation that caused the transition (see table below) |
| `version` | `int` | Artifact version number at the moment of the transition |

### Trigger vocabulary

| `trigger` | Fires when |
|-----------|-----------|
| `"register"` | Initial artifact registration; registering agent receives EXCLUSIVE |
| `"fetch"` | Fetch grant; the requester transitions to SHARED or EXCLUSIVE, and a peer holding EXCLUSIVE/MODIFIED is downgraded to SHARED under the same trigger (a peer already in SHARED is not touched) |
| `"write"` | Write request; peers are invalidated (→ INVALID), requester receives EXCLUSIVE |
| `"commit"` | Write commit; peers are invalidated (→ INVALID), committer transitions to MODIFIED |
| `"invalidate"` | Explicit invalidation signal; agent transitions to INVALID. A holder's own release of a write grant (a `session-stop`, a `subagent-stop` or a failed `post-edit`) fires it too, and moves that holder from EXCLUSIVE/MODIFIED to SHARED instead: it keeps a read of the version it held |
| `"handoff"` | [Targeted grant handoff](#targeted-grant-handoff): the giver hands its claim (EXCLUSIVE, MODIFIED or a standing SHARED read) to a successor and transitions to INVALID |
| `"timeout"` | Transient state timeout; agent force-invalidated (→ INVALID) |
| `"reclaim_heartbeat"` | Crash recovery: agent's heartbeat older than `heartbeat_timeout_ticks` |
| `"reclaim_max_hold"` | Crash recovery: grant held for at least `max_hold_ticks` |
| `"fold_merge"` | A coordinator start merged records an older build kept for one file under several spellings (see [One file, many spellings](#one-file-many-spellings)): every agent on them moves to the record kept, and every one but the write holder kept, if any (the single one whose record matches the file on disk), goes INVALID (stale), readers included. It also fires when a write grant on one of several records still kept for one file takes that file from a write holder on another |

The five triggers from `"invalidate"` to `"reclaim_max_hold"` move the artifact's **ownership epoch** when they take a
holder out of EXCLUSIVE/MODIFIED, because each of them ends a write claim
*without the version moving* — the one case a version check cannot see. A later
commit from that ex-holder is then rejected with `stale_read_generation` rather
than silently applied. `"write"` and `"commit"` do not move the epoch: those
paths move the version, so the version check already arbitrates them. An
agent's side of the check — the generation it captured — is written only by
its own acquire or its own read; being downgraded by another agent's fetch
never refreshes it, so an ex-holder rejected with `stale_read_generation`
stays rejected until it re-reads or re-acquires itself.

`"handoff"`, like `"invalidate"`, is the holder's own act, not a reclaim. A
giver that hands off a write grant moves the epoch exactly as a release does; a
giver that hands off a standing SHARED read takes no one out of
EXCLUSIVE/MODIFIED and moves no epoch, so sessions that read the path are not
fenced as though a writer had been reclaimed.

`"fold_merge"` sets both numbers itself: the record a merge keeps takes a
version and an ownership epoch one past the highest of the records it merged.
The write holder that keeps its grant moves to both, so its next commit is
admitted; every other agent's recorded version and captured generation stay
below them, so its next commit is refused until it reads the file again.

An explicit invalidation is also **pinned**: one issued by a peer is dropped as
obsolete if the agent it names has since observed a version at least as new as
the one the signal announces. Without that, an invalidation minted before a peer
was reclaimed and re-acquired would revoke the fresh grant it knows nothing
about. An agent releasing its *own* claim is never pinned.

### Error handling

The callback is called synchronously on the critical path. An exception in `state_log`
propagates out of the coordinator operation and may leave the log incomplete for that
batch. Provide a callback that catches its own exceptions for production use:

```python
def safe_log(entry: dict) -> None:
    try:
        emit_to_pipeline(entry)
    except Exception:
        logger.exception("state_log callback failed")

store = CCSStore(strategy="lazy", state_log=safe_log)
```

A write that raises this way may have landed, so read the item before you decide
whether to write it again. Reads can raise too while the callback keeps failing;
once it works again, every agent's next read returns the registry's current value.
The same holds for an exception in `content_audit_log`. If it was the first `put`
of a `CCSStore` key, put it again even if the read shows it: `search()` and
`list_namespaces()` list a key only after a `put` that returned.

`state_log=None` (default) adds no overhead — the guard is a single `is not None` check.

### Callbacks run under the registry lock

`state_log` (and the crash-recovery sweep's `on_reclaim` callback) execute while the
coordinator's registry lock is **held**, on both backends. A callback that blocks —
waiting on another thread, a network sink with no timeout, a queue that can fill —
stalls every registry operation in the process for as long as it blocks, not just the
one being logged. Keep callbacks fast and non-blocking: append to an in-memory buffer
and drain it elsewhere, rather than doing I/O inline. Calling back into the store from
inside a callback is safe only for registry methods (the lock is reentrant); never
wait on other threads from inside one.

### Log validation

Verify a materialized JSONL log for gaps and schema drift:

```python
from ccs.validation import validate_log, CCS_STATE_LOG_SCHEMA_VERSION

gaps, mismatches = validate_log(
    "transitions.jsonl",
    schema_version=CCS_STATE_LOG_SCHEMA_VERSION,
)
# gaps: list of dropped-event positions; mismatches: list of schema version changes
# returns ([], []) on a clean log
```

`validate_log` is stdlib-only and importable independently of the CCS runtime, so log
consumers (audit pipelines, replay tools) can verify materialized logs without taking
on the rest of the CCS dependency surface.

---

## Content audit log

Pass `content_audit_log` to record every content delivery — what each agent actually saw,
when, and from which source. While `state_log` tracks MESI state transitions, the audit
log tracks content flow: cache hits, fetches, broadcasts, writes, and searches.

```python
audit = []
store = CCSStore(strategy="lazy", content_audit_log=audit.append)

# ... run your graph ...

# Each entry records one content delivery
for entry in audit:
    print(f"{entry['agent_name']} saw artifact {entry['artifact_id']} "
          f"via {entry['source']} (v{entry['version']})")
```

Enabling `content_audit_log` also enables version retention — the registry keeps a copy
of each artifact version so historical content can be retrieved for replay or debugging.

### Audit entry schema

| Field | Type | Description |
|-------|------|-------------|
| `tick` | `int` | Monotonic operation counter |
| `agent_id` | `str \| None` | UUID of the receiving agent; `None` for search records |
| `agent_name` | `str \| None` | Agent display name; `None` for search records |
| `artifact_id` | `str` | UUID of the artifact |
| `version` | `int \| None` | Artifact version at delivery; `None` on error |
| `content_hash` | `str \| None` | SHA-256 of the delivered content; `None` on error |
| `source` | `str` | `"cache_hit"`, `"fetch"`, `"broadcast"`, `"write"`, or `"search"` |
| `outcome` | `str` | `"content"`, `"empty"`, or `"error"` |
| `sequence_number` | `int` | Gap-free counter shared across all agents and sources |
| `instance_id` | `str` | Session identifier; matches `state_log` entries |
| `schema_version` | `str` | `"ccs.content_audit.v1"` |

### Source types

| `source` | Fires when |
|----------|-----------|
| `"cache_hit"` | Agent reads from its local cache (no coordinator round-trip) |
| `"fetch"` | Agent fetches from the coordinator (cache miss or refresh) |
| `"broadcast"` | Agent receives content pushed by a peer write (broadcast strategy) |
| `"write"` | Agent commits new content |
| `"search"` | Content returned via `SearchOp`; agent identity unknown |

### Cross-validation with state log

When both `content_audit_log` and `state_log` are enabled, `instance_id` is shared and
`content_hash` on write audit entries matches the corresponding state log commit entry.

---

## Crash recovery

When an agent crashes (OOM-kill, segfault) or livelocks (holds a grant indefinitely),
its `MODIFIED` or `EXCLUSIVE` grant blocks all other agents from writing to that artifact.
The crash-recovery extension reclaims stale grants automatically.

> **Default flipped in v0.9.0.** As of **v0.9.0**, `CrashRecoveryConfig()`
> defaults to `enabled=True` (it was `enabled=False` through v0.8.x), so a bare
> `CCSStore()` / `CoherenceAdapterCore()` now runs crash recovery. The first
> `CrashRecoveryConfig` construction per process emits a one-shot transitional
> `RuntimeWarning` flagging the change for anyone upgrading straight from
> v0.8.2 (removed in v0.10.0). To pin behavior and silence it, pass `enabled=`
> explicitly — `CrashRecoveryConfig(enabled=True)` to keep the new default, or
> `CrashRecoveryConfig(enabled=False)` to opt out. The v0.9.0 defaults were
> also retuned (`heartbeat_timeout_ticks` 10 → 120, `max_hold_ticks` 1000 →
> 900); see [CHANGELOG.md](../CHANGELOG.md) for the full migration notes.

### Enabling

```python
from ccs.coordinator.service import CrashRecoveryConfig

store = CCSStore(
    strategy="lazy",
    crash_recovery=CrashRecoveryConfig(
        enabled=True,
        heartbeat_timeout_ticks=120,
        max_hold_ticks=900,
    ),
)
```

The same `crash_recovery=` kwarg works on `LangGraphAdapter`, `CrewAIAdapter`,
`AutoGenAdapter`, and `CoherenceAdapterCore`.

### `CrashRecoveryConfig` fields

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `enabled` | `bool` | `True` | Master switch (**default-on as of v0.9.0**). When `False`, `heartbeat()` and `recover()` are silent no-ops and the sweep does not run. |
| `heartbeat_timeout_ticks` | `int` | `120` | Reclaim a holder's grant if the gap between `now_tick` and the holder's last heartbeat is `>= heartbeat_timeout_ticks`. |
| `max_hold_ticks` | `int` | `900` | Reclaim a holder's grant if it has been continuously held in `MODIFIED`/`EXCLUSIVE` for `>= max_hold_ticks`, regardless of how recently the holder heartbeated. Bound the worst-case lock duration. |

**Tick semantics.** Ticks are a logical clock — the unit is whatever `now_tick` your application advances. For LangGraph, one node invocation per tick is a sensible default. For long-running tool calls or LLM calls, advance ticks at the granularity at which you can call `heartbeat()` or expect grants to be released.

### How it works

1. **Piggyback heartbeats.** Every `read()` / `write()` / `batch()` call automatically
   records a heartbeat for the calling agent. No application code change needed.
2. **Explicit heartbeat.** For long compute windows (LLM calls, blocking I/O) where no
   adapter method is invoked, call `heartbeat()` to signal liveness:
   ```python
   store.heartbeat(agent_name="planner", now_tick=current_tick)
   ```
3. **Reclamation sweep.** The coordinator reclaims any M/E grant whose holder either:
   - has not heartbeated within `heartbeat_timeout_ticks`, or
   - has held the grant for at least `max_hold_ticks` (regardless of heartbeat).

   A reclaim also drops that holder's cached copy, because the coordinator no
   longer tells it about other agents' writes. Its next read or write of the
   artifact fetches the current version first, which costs one fetch even when
   nobody else has written.
4. **Recovery after restart.** After a process restart or checkpoint reload, call
   `recover()` to invalidate the agent's stale local cache and re-seed its heartbeat:
   ```python
   store.recover(agent_name="planner", now_tick=current_tick)
   ```

### Cadence guidance

Call `heartbeat()` at least every `heartbeat_timeout_ticks / 3` ticks during long
compute windows. Per-step adapter methods (e.g., `before_node`, `batch`) already
heartbeat automatically.

### Composition rule

When using the `lease` strategy with crash recovery enabled, `max_hold_ticks` must
exceed `lease_ttl_ticks`. Equal or smaller values raise `ValueError` at startup.

### Flag-off behavior

With `enabled=False` (the opt-out — the v0.9.0 default is `enabled=True`),
`heartbeat()` and `recover()` are silent no-ops and the sweep never runs.
State-transition log output is then byte-identical to a build without crash
recovery. Note the inversion: omitting the `crash_recovery=` argument no
longer reproduces that output — pass `CrashRecoveryConfig(enabled=False)`
explicitly to get it.

### Disabling / rollback

To turn crash recovery off, pass `CrashRecoveryConfig(enabled=False)` explicitly.
(As of v0.9.0 the default is enabled, so omitting `crash_recovery=` no longer
disables it.) This is the rollback path if the default-on behavior ever surfaces
an issue in your workload — set `enabled=False` and the sweep stops immediately.
No data migration, no protocol incompatibility: the protocol behavior with
`enabled=False` is byte-identical to a build without crash recovery.

If you want to verify the sweep isn't reclaiming benign holders, watch the
state-transition log for `reclaim_heartbeat` and `reclaim_max_hold` triggers. If
they fire on agents that were healthy, raise `heartbeat_timeout_ticks` or
`max_hold_ticks` rather than disabling the feature.

### Reclamation diagnostics

When the sweep reclaims a grant, `CoherenceAdapterCore` logs a one-shot `WARNING`
on the `ccs.adapters.base` logger the **first** time that adapter instance
reclaims, with structured `extra` fields `trigger`, `agent_id_short`,
`artifact_id_short`, and `reclaim_count`. Subsequent reclamations on the same
instance are silent; a companion `DEBUG` log carries the full UUIDs. Bind a
handler to `ccs.adapters.base` to surface or ingest these events.

The coordinator behind `/status` logs one line per reclaim, at `WARNING` on the
`ccs.adapters.claude_code.lifecycle` logger:
`sweep reclaimed grant: trigger=… tick=… agent_id=… artifact=…`. It names the
agent id, never the session id. `tick` is the time in unix seconds, by the
coordinator's clock, or by the store's when its state is in
[Postgres](#the-store-keeps-the-time); the line has no `tick` when the store's
clock could not be read. A coordinator started in the background (the
detached `agent-coherence-coordinator` process) sends its stderr to
`/dev/null`, so there the line is lost; read the reclaim from `/status`
instead (see [Reading a sweep reclaim from `/status`](#reading-a-sweep-reclaim-from-status)).

A start that migrates `.coherence/state.db` forward logs one `INFO` line on
the same logger, even if a later step of that start fails: `coordinator migrated <path> from registry
schema 7 to 10; a coordinator that expects schema 7 refuses this store from
now on`. A start
that creates or opens a store at the current schema logs none, and neither
does [`--check-store`](#checking-a-store-before-a-coordinator-starts). The
detached coordinator loses this line too, so check the store before the start
when the answer matters.

### Reading a sweep reclaim from `/status`

This applies to the Python coordinator. The Claude Code plugin's Node
coordinator runs no grant sweep, so it has nothing to report.

When the sweep takes a write grant back, the holder drops out of `states`
exactly as it would after another session's edit took the path from it. A
release looks different: the holder stays listed, as `SHARED`, because it
keeps a read of the version it held. Two things let anyone other than that
holder tell a reclaim from a path taken by another session's edit:

- **The operator view.** `GET /status?detail=full`, sent with the
  `Coherence-Local-Operator: true` header, gives each `sessions[]` row a
  `reclaimed` map beside `states`:

  ```json
  {
    "agent_name": "claude-session-<id>",
    "agent_id": "4c9625da-356c-527f-b5d7-027f181f7748",
    "states": {},
    "reclaimed": {"plan.md": {"trigger": "reclaim_heartbeat", "reclaimed_at_unix_ts": 1789558656}}
  }
  ```

  `trigger` is `reclaim_heartbeat` (no heartbeat recorded for
  `grant_heartbeat_timeout_sec`; see
  [which requests record one](#reading-when-the-sweep-will-reclaim-a-grant))
  or `reclaim_max_hold` (held past
  `grant_max_hold_sec`), and `reclaimed_at_unix_ts` is when the reclaim
  happened, in unix seconds, by the store's clock when the coordinator keeps
  its state in Postgres. A third trigger, `fold_merge`, is not the sweep's:
  a start merged records an older build kept for one file under several
  spellings, and this holder lost its write grant there, or another agent's
  write grant on another record still kept for the same file took it (see
  [One file, many spellings](#one-file-many-spellings)).
- **The counters.** Every view, the default one and `?detail=metrics`
  included, carries `sweep_reclaims_total` and `sweep_reclaims_by_trigger`.
  They name no session or path: a count that rose tells you the sweep pulled
  something, and one operator-view read tells you what.

An entry means the holder's last write grant on the path ended in a reclaim
and it has taken none since. Its edit may be on disk with no version recording
it, so do not hand the path to another session on the strength of an empty
`states` alone. The entry stays listed:

- while the holder re-reads the path. A re-read is granted `SHARED`, even when
  no other session holds the path, and a read does not version the edit;
- while the holder's compare-and-swap commits of the path are refused with
  `stale_read_generation`. A re-read does not lift that refusal;
- after a peer writes or commits the path, and after the holder's session
  ends;
- after the holder ends, when it is a `CoherentVolume` attempt the volume has
  ended (see [Attempts a volume ends](#attempts-a-volume-ends)). The
  coordinator forgets the attempt's other records and its name, and keeps its
  state on this path, as `INVALID`, with the reclaim record: the attempt gets
  a row with a `null` `agent_name` and empty `states` until 24 hours after its
  newest reclaim, as after a restart (below).

A reclaimed session gets its write back by editing the path again: the edit
takes the write grant (`EXCLUSIVE`), which clears the entry, and commits like
any other edit. `states` then shows the holder with a write grant on the path
(`EXCLUSIVE`, then `MODIFIED` once it commits), so it does not read as
released: a release leaves `SHARED`. The map
tells you a reclaim happened; whether its edit has been dealt with since is
yours to decide. One clue: if the path's `last_writer_at_unix_ts` in the same
response is later than the entry's `reclaimed_at_unix_ts`, someone has committed
the path since the reclaim.

Limits:

- The counters and session names live in the coordinator process. A restart,
  including the coordinator's own exit after 15 idle minutes
  (`idle_shutdown_sec`; [a service](#running-the-coordinator-as-a-service) has
  none), sets the counters back to zero and forgets the names.
  The reclaim itself is kept, so after a restart the holder still gets a row,
  with a null `agent_name`, until 24 hours after its newest reclaim. Then the
  row is dropped.
- A zero count does not prove the sweep is running: it reads the same when
  there was nothing to reclaim.
- Only the grant sweep's two triggers and `fold_merge` are recorded, and only
  the sweep's two are counted. A holder the coordinator
  invalidates because it sat mid-transition past `transient_timeout_sec` gets
  no `reclaimed` entry and no count.
- The Python console script, run as `agent-coherence-status --detail full`,
  asks for the operator view and prints each reclaimed path under its session,
  after the held state when the session has re-read it:

  ```text
  Sessions:
    4c9625da  claude-session-<id>
      plan.md  SHARED; reclaimed (reclaim_heartbeat at 1789558656)
  ```

  Without `--detail full` it asks for the default view, which carries the
  counters but not the `reclaimed` map. So does the Claude Code plugin's
  `/agent-coherence:status` command, and the plugin's own
  `agent-coherence-status` where that comes first on the Bash tool's `PATH`;
  in plugin releases through 0.5.0 that program's `--detail full` does not
  send the operator header, so the coordinator refuses it. Use the Python
  console script with `--detail full`, or request `GET /status?detail=full`
  with the header yourself.

To see a reclaim coming rather than after it lands, read the grant times and
thresholds in the same view; see
[Reading when the sweep will reclaim a grant](#reading-when-the-sweep-will-reclaim-a-grant).

### Reading when the sweep will reclaim a grant

This applies to the Python coordinator. The Node coordinator runs no sweep,
and its operator view carries none of these fields.

The operator view (`GET /status?detail=full` with the
`Coherence-Local-Operator: true` header) also carries what the sweep decides
from:

- Each `tracked_artifacts` entry carries `owner_generation`, the artifact's
  ownership generation, an integer (see below).
- Each `sessions[]` row carries `grants`, one entry for each path the session
  holds `EXCLUSIVE` or `MODIFIED`, and `last_heartbeat_unix_ts`, the session's
  last heartbeat, or `null` when the coordinator has none on record. Every row
  has both keys, including a row that holds only `SHARED` paths and a row that
  lists only reclaims. A `SHARED` path is never in `grants`.
- The body carries `grant_heartbeat_timeout_sec` and `grant_max_hold_sec`, the
  two thresholds the running sweep enforces.
- When the coordinator keeps its state in Postgres, the body also carries
  `store_clock_unix_ts`, an integer: the store's clock, read with the times it
  is compared with. No other view carries it, and neither a coordinator on
  SQLite nor a [degraded answer](#when-the-registry-is-busy) ever does.

Trimmed to the keys this section uses:

```json
{
  "tracked_artifacts": [
    {"path": "plan.md", "version": 4, "id": "9b1e6f0c-3a57-4e7e-9a43-6f5d2c8e1b70", "owner_generation": 2}
  ],
  "sessions": [
    {
      "agent_id": "4c9625da-356c-527f-b5d7-027f181f7748",
      "states": {"plan.md": "MODIFIED"},
      "grants": {"plan.md": {"granted_at_unix_ts": 1789558000}},
      "last_heartbeat_unix_ts": 1789558540
    }
  ],
  "grant_heartbeat_timeout_sec": 600,
  "grant_max_hold_sec": 1800
}
```

`granted_at_unix_ts` is when the session's current, unbroken `EXCLUSIVE` or
`MODIFIED` hold on the path began. A commit does not reset it; the hold ends
when the session leaves both states. A `null` time means none is on record for
that grant, and the max-hold limit does not apply to it. All the times are
whole unix seconds from the clock the sweep compares against: the
coordinator's, or the store's when the coordinator keeps its state in
[Postgres](#the-store-keeps-the-time). All of it comes from the same registry
read as `states` and `reclaimed`.

**The deadline.** For a path in a row's `grants`, the earliest time the sweep
reclaims it is:

```text
min(last_heartbeat_unix_ts + grant_heartbeat_timeout_sec,
    granted_at_unix_ts + grant_max_hold_sec)
```

- A `null` `last_heartbeat_unix_ts` on a row with grants means the grants are
  reclaimed at the next sweep pass: no heartbeat on record counts as stale.
- A `null` `granted_at_unix_ts` drops the second term.
- Both comparisons are `>=`: the grant is reclaimable at that second, not after
  it.
- The reclaim lands at the first sweep pass at or after that time. Passes run
  at most `sweep_interval_sec` apart (5 s by default; each wait is drawn at
  random between half of it and all of it), so it usually lands within one
  period, but there is no upper bound while the registry is busy.
- The heartbeat term moves later only when the session sends a request that
  records a heartbeat, so a deadline holds only as of the read it came from.
  These requests record one: `pre-read`, `pre-edit`, `post-edit` and
  `post-edit-cas` on a tracked path; `pre-bash` on a command that reads a
  tracked file; `pre-grep` on a directory holding a tracked file the
  coordinator already knows; and `session-stop`, as it releases the session's
  write grants.
- No other request records one: not a hook request that reaches no tracked
  path, `session-start`, `/status`, `POST /hooks/effect-fence`, or
  `POST /session/heartbeat`, which keeps a snapshot session's lease, not a
  grant. A request answered with `"degraded": true` may record its heartbeat
  late, or not at all.
- Each agent has its own heartbeat: a subagent's requests record the
  subagent's, not its parent session's. So a session that holds a write grant
  and then works only on untracked files, or only through a subagent, is
  reclaimed at its last heartbeat plus `grant_heartbeat_timeout_sec` while it
  is still busy.
- The grant-time term does not move until the hold ends.
- A grant in the middle of a state transition is governed by the transient
  timeout (`transient_timeout_sec`) instead, and `/status` does not show
  transient state.
- Compare the deadline with the clock the times are on. With Postgres that is
  `store_clock_unix_ts` from the same answer, never your own clock or the
  coordinator host's: the deadline minus it is the time left. A degraded
  answer carries no such time, so ask again. With SQLite it is the wall clock
  the coordinator reads, and a caller on a skewed clock computes a skewed
  deadline.

**When the thresholds are `null`.** Both are `null` when no sweep enforces
them: `sweep_interval_sec` is `0`, which turns the sweep off; either
threshold is below `1`, which makes the sweep's grant check fail on every pass;
or `transient_timeout_sec` is below `1`, which makes the transient check that
runs before it fail on every pass, so the grant check never runs. Each failure
is logged. There is then no deadline to compute. All four are
`LifecycleConfig` fields (`grant_heartbeat_timeout_sec` 600,
`grant_max_hold_sec` 1800, `sweep_interval_sec` 5, `transient_timeout_sec` 60
by default), applied by whatever starts the coordinator. A start that selects
Postgres is refused with any of these settings (cause `config`; see
[When a start is refused](#when-a-start-is-refused)).

**Reading `owner_generation`.** The generation goes up by one each time a write
claim (`EXCLUSIVE` or `MODIFIED`) on the artifact ends without the version
moving, which a version comparison cannot see. That happens on:

- a sweep reclaim (`reclaim_heartbeat`, `reclaim_max_hold`);
- the transient timeout taking a write grant back (`timeout`);
- a voluntary release (`invalidate`): a failed post-edit, a session-stop, or
  the release of every grant by `agent-coherence-coordinator
  --prepare-for-migration`. A failed post-edit or a session-stop leaves the
  holder a reader (`SHARED`) of the version it held, and the generation still
  moves; the drain still leaves each holder `INVALID`, because the bytes on
  disk may never have been committed;
- a handoff from a giver holding the path `EXCLUSIVE` or `MODIFIED`
  (`handoff`).

It does not move when a peer's write-acquire preempts the holder, on a commit
(the version moves instead), when a giver hands off a `SHARED` read, or when
the coordinator forgets an identity that has ended (see
[Attempts a volume ends](#attempts-a-volume-ends)), which it never does while
that identity holds a write claim. The names in parentheses are the
[state-transition triggers](#trigger-vocabulary). Compare generations per
artifact `id`, not per path: a path that is removed and registered again gets
a new `id`, and its generation starts again at 0.

None of these fields appear below the operator view; the default and `metrics`
views are unchanged. The table that `agent-coherence-status` prints does not
show them; `agent-coherence-status --detail full --json` prints them as the
coordinator sends them.

### Reading a commit refusal's generation pair

This applies to the Python coordinator.

A refused commit can say which generation the committer's claim was taken
under and which generation owns the artifact now, as two values beside its
`reason`:

- `captured_generation` is the artifact's ownership generation (see
  **Reading `owner_generation`** above) as the coordinator recorded it when the
  committer last claimed the artifact. It is always the coordinator's own
  record, never a value the client sent.
- `owner_generation` is the artifact's ownership generation when the refusal
  was decided.

Both come from the same registry read the refusal was decided on, never from a
later one. A holder that stalled past `grant_heartbeat_timeout_sec`, was
reclaimed by the sweep and then committed is refused with, for example,
`captured_generation` `0` and `owner_generation` `1`.

**What the pair means.** `captured_generation < owner_generation` means that,
after the committer's claim was recorded, some write claim on the artifact
ended without the version moving: a release, a reclaim (by the sweep or the
transient timeout) or a handoff. It does not say whose claim ended, or why
this commit lost. The `reason` says that, with the `reclaimed` and `preempted`
flags where a body has them:

- a peer's write-acquire takes a holder's grant without moving the
  generation, so a preempted commit can carry two equal values;
- a commit refused `version_mismatch` can still carry
  `captured_generation < owner_generation`: the version check answered, and
  the pair shows that a claim ended as well;
- beyond what the reason says (a `stale_read_generation` refusal is the
  coordinator finding the captured generation older than the owner's), no
  order between the two values is guaranteed.

Recover by the `reason`, as each surface documents it, never by the pair.

**Where it appears.** The keys are integers on the wire and attributes in the
library:

| Surface | Where the pair is |
|---|---|
| `POST /hooks/post-edit-cas` | two top-level keys on a refusal, beside `reason` and `current_version` |
| `POST /hooks/post-edit` (`success: true`) | two top-level keys on the not-held refusal (below) and on the `stale_read_generation` refusal |
| `POST /session/commit` | two top-level keys beside `reason` and `current_version` |
| `POST /session/commit_all` | two keys inside each `per_artifact` member, for each artifact the committer has a claim on |
| `POST /basis/commit` | two keys inside the `target` block of a refused commit, beside `reason` and `current_version` (see [The target block](#the-target-block)); in Python, `TargetRefusal` attributes |
| `ConflictDetail`, `StaleReadGeneration`, `CommitNotAllowed` | attributes, in process: `CoordinatorService.commit_cas` returns a `ConflictDetail`, and `commit_all` a `MultiCommitConflict` with one in `per_artifact` per member |
| `CasVersionConflict`, `CasRetriesExhausted`, `CommitPreempted` | attributes; see [Concurrent writers](#concurrent-writers-write_cas) |
| the MCP server's `swg_write` | `structuredContent` keys on `commit_preempted`; see [the MCP server](#stale-write-guard-fs-mcp-server) |

No other answer carries them: not a `pre-edit` or `pre-read` deny, a
`caller_in_transient_state` refusal, the [giver's refusal](#the-givers-fence),
a snapshot-session rejection such as `session_invalidated`, a `post-edit` with
`success: false`, a `/workspace/restore/register` refusal, or the holds of
`atomic_publish` and `swg_gate`.

**When the keys are absent.** The two keys come together or not at all: a
body never carries `null` or one key alone, and the library reads a malformed
pair as absent, `None` on both attributes. Absent means one of two things:

- The committer has no recorded claim on the artifact. Over HTTP only a
  `pre-edit` that takes the write grant records one. A `pre-read` records
  none, and a snapshot session commits as an identity minted from its token,
  which records none either. So a `CoherentVolume.write()`, an `swg_write` or a
  Claude Code edit refused at `post-edit` carries the pair, as does a
  `post-edit-cas` from an agent that went through `pre-edit` earlier. A
  `CoherentVolume` `write_cas` or `write_cas_at`, an `swg_write_cas`, a
  `post-edit-cas` after only a `pre-read`, and a snapshot-session commit carry
  none.
- The coordinator predates the keys: this package's coordinator through
  0.15.0, or the Claude Code plugin's Node coordinator, which records no
  claims.

Absent keys say nothing about the claim either way.

**The not-held refusal.** A `post-edit` with `success: true` from a committer
that no longer holds the path's write grant is refused in one of three forms.
Nothing is committed: the edit is on disk and the version has not moved. Each
form keeps the prose and flags it had before, adds the pair when the
committer has a claim, and carries the [`handoff` key](#the-handoff-key) while
the path has a handoff record:

| Form | When | Body |
|---|---|---|
| reclaimed | the sweep reclaimed the grant, and this answer is the first to tell the session | `{"ok": false, "reason": "commit_not_allowed: your M/E grant on plan.md was reclaimed by the coordinator sweep (heartbeat timeout or max-hold ceiling) at <time>. … Underlying coordinator error: commit_not_allowed agent=<id> artifact=<id> state=<state> reclaimed_by=<trigger> at_tick=<tick>", "reclaimed": true, "captured_generation": 0, "owner_generation": 1}` |
| preempted | a peer's write-acquire took the grant, and this answer is the first to tell the session | `{"ok": false, "reason": "commit_not_allowed: your EXCLUSIVE grant on plan.md was preempted by agent <short id> at <time>. …", "preempted": true, "captured_generation": 0, "owner_generation": 0}` |
| bare | an earlier answer, such as a `pre-read`, already told the session, or there was nothing to tell | `{"ok": false, "reason": "commit_not_allowed agent=<id> artifact=<id> state=<state>", "captured_generation": 0, "owner_generation": 1}`, the reason adding `reclaimed_by=<trigger> at_tick=<tick>` when the coordinator has a sweep reclaim of the committer's grant on record, and neither key when the committer has no claim |

`at_tick` is when the sweep reclaimed the grant, as the registry recorded it:
by the coordinator's clock, or by the store's with Postgres. `<time>` in the
same reason is always the coordinator's.

In process, `CoordinatorService.commit` raises this refusal as
`CommitNotAllowed` (`ccs.core.exceptions`), so an `AgentRuntime.write()`
whose grant is gone raises it too. It is a `CoherenceError`, so
`except CoherenceError` still catches it, and its message is the bare form's
`commit_not_allowed agent=…` text, unchanged. Its `captured_generation` and
`owner_generation` are `None` when the committer has no claim.

### When the registry is busy

This is the Python coordinator's behavior.

**`/status`.** The default and operator views read the registry before they
answer. If another request holds the registry lock, they wait for it for about
2 seconds at most: the wait ends at the 4-second handler budget, or earlier, so
that a lock won late still leaves time to read and answer within 6 seconds,
the timeout this package's clients use: the `agent-coherence-status` console
script, `CoherentVolume` and the MCP server's `swg_status`. A client that waits
less can give up before the answer arrives when the lock is won at the end of
that wait. If the lock is still held then, the answer is `200` with every key
that view normally carries (the counters and `policy_summary`, and in the
operator view the pattern lists and the sweep thresholds, but not
`store_clock_unix_ts`), plus `"degraded": true`, and with both registry lists set to `null` (other keys
omitted here):

```json
{"detail": "minimal", "tracked_artifacts": null, "sessions": null, "degraded": true}
```

A `null` list means the coordinator cannot tell you, at that moment, what is
tracked or who holds what. It never means "nothing tracked", which is an empty
list. `degraded` never appears in a normal answer, so check for it, or for a
`null` list, before reading the lists.

- The wait that ran out is counted in `watchdog_timeouts_total`, which the same
  answer reports, and logged at `WARNING`. There is no separate `/status`
  counter.
- A client polling `/status` should back off after a degraded answer rather
  than ask again at once.
- Any other failure to read the registry still answers `500`. The `metrics`
  view never reads the registry and is unaffected.

What the shipped readers do with a degraded answer:

- `agent-coherence-status` exits `2`. The table prints nothing on standard
  output and one line on standard error:

  ```text
  agent-coherence-status: the coordinator's registry is busy (lock contention), so tracked artifacts and sessions are unavailable; try again shortly
  ```

  `--json` prints the body unchanged and also exits `2`.
- The MCP server's `swg_status` reports `per_path` as `null`, not `{}`, and its
  text result adds `per_path=unavailable` after the coordinator state, for
  clients that show only text. (An unreachable coordinator still gives `{}`,
  with `coordinator` reported as `unknown`.) It reports `held` as `null` too,
  never `[]`, and its text result says `held=unavailable`, since the answer
  cannot say who holds each path. When `swg_read` falls back to
  `/status` for a handoff record, it adds `handoff_unknown: true`.
- A `CoherentVolume` attaching meanwhile still checks its managed globs: it
  reads them from `policy_summary`, which a degraded answer carries.

**The Grep hook.** `POST /hooks/pre-grep` looks up the tracked paths under the
search root under the same request deadline, and that lookup and the rest of
the hook's work share one 4-second handler budget. When the lookup cannot take
the registry lock in time, the hook answers `"degraded": true` with the
advisory a read hook gives when its check times out, which reaches the model
as added context only:

```text
⚠ Coherence could not verify this file's freshness — the coordinator staleness check timed out under load. Proceeding WITHOUT a stale-read guarantee: if this file is shared with other agents or sessions, re-read it before relying on its contents.
```

It counts in `watchdog_timeouts_total` too. The answer carries no
`permissionDecision`, and neither does the same advisory from the Read, Bash or
Grep hook when its check times out, so Claude Code asks about the call exactly
as it would if the hook had not answered.

**The Bash hook.** When a command writes a tracked path, `POST /hooks/pre-bash`
first looks up whether this session handed that path off, under the same
4-second budget. When that lookup times out, the hook still runs its
shell-read checks. If the command is let through, the answer carries
`"degraded": true` and the same advisory, after any stale-read warning, as
added context only, with no `permissionDecision`: the check that could have
denied a handed-off write did not run. A strict-mode deny from the shell-read
check is sent unchanged. The timeout counts in `watchdog_timeouts_total`.

**The Edit and Write hook.** When `POST /hooks/pre-edit` cannot finish its
check within the same 4-second budget, it admits the edit, as every hook does
when the coordinator is under load, and says so: it answers
`"ok": true, "degraded": true` with the same advisory, as added context only.
The answer carries no `permissionDecision`, so Claude Code asks about the Edit
or Write exactly as it otherwise would. A strict-mode edit the check would have
denied is admitted this way too, because the check did not run. If the edit
goes ahead over a peer's newer commit, its `post-edit` is refused. That is the
answer to an ordinary request: a `pre-edit` that opted in with
`"if_unheld": true` is refused as `unavailable` instead; see
[Acquire-or-fail on `pre-edit`](#acquire-or-fail-on-pre-edit).

**A check that finishes late records nothing.** A hook answered on a timeout
keeps working in the background. When that work reaches a deny afterwards, it
records nothing: no strict-mode denial, no audit line, no route-around marker.
The `/status` counters and `audit.log` show only denies a caller was sent. The
late work counts in `watchdog_late_aborts_total`.

Late work also leaves the session's pending preemption notices queued: an
answer given on a timeout carries none, so the session's next hook delivers
them. Work that had already taken the notices when the time ran out still
loses them.

A `POST /session/begin` answered `{"ok": true, "degraded": true}` carries no
`session_token`, so retry it. A begin still waiting for the coordinator when
that answer goes out stops before it opens a session and counts in
`watchdog_late_aborts_total`. One that was already opening the session when
the deadline passed can still open it; it shows in
`watchdog_late_completion_total`, keeps its versions pinned and counts against
the coordinator's open-session cap until the liveness sweep reaps it.

Late work that finishes normally counts in `watchdog_late_completion_total`.
The coordinator logs it at `CRITICAL` only when that work had already won the
registry write lock, so a grant, commit or release it made may be in the
registry without the caller knowing. A refusal decided under that lock
triggers it too, though it lands nothing: an opted-in `pre-edit` refused with
`other_holder` just before its deadline is one (see
[Acquire-or-fail on `pre-edit`](#acquire-or-fail-on-pre-edit)). Other late
work is logged at `WARNING`.

### Reference

For the formal protocol model (TLA+/TLC) covering single-writer, monotonic
versioning, and crash-recovery sweep invariants, see
[`formal/tla/README.md`](../formal/tla/README.md).

---

## Version retention and read-at-version

By default the coordinator keeps only the **current** version of each artifact.
Opt in to retaining a bounded history, and you can read back the exact bytes of
an earlier version.

### Enabling

Pass a `RetentionPolicy` to the registry (retention is off unless
`retain_versions=True`):

```python
from ccs.coordinator.retention import RetentionPolicy

policy = RetentionPolicy(max_versions=16, max_age_seconds=None)
```

`max_versions` keeps the K most-recent versions (including the current one,
which is never collected); `max_age_seconds` expires versions older than T
wall-clock seconds. Either axis can be `None` to disable it. GC is amortized —
it runs inline as new versions are committed; there is no background sweep.

### Durability

The in-memory `ArtifactRegistry` retains versions for the life of the process.
`SqliteArtifactRegistry` retains them **durably**, surviving a coordinator
restart, for in-process embedders. Enabling durable retention adds an
`artifact_versions` table via the store's first real schema-version bump
(v1 → v2), applied automatically and atomically the first time a v1 database is
opened. Durable retention is opt-in — a deployment that doesn't enable it stores
no version content. (The Claude Code hook/HTTP coordinator carries only content
hashes on the wire, so durable retention there is inert: there are no bodies to
store. It is an in-process-embedder feature.)

**What an acknowledged commit survives.** `SqliteArtifactRegistry` opens its
store in WAL mode at `synchronous=NORMAL`. A commit it has acknowledged, a
`write_cas` or an `atomic_publish` included, survives a crash of the process
that holds the store, but a power loss or an operating-system crash can roll it
back: the store then comes back without it, while the file may already hold the
commit's bytes. Only an effect-outcome record's begin and settle are synced at
`synchronous=FULL` (see **Effect-outcome records** below), and no setting
changes this ([#666](https://github.com/Cohexa-ai/agent-coherence/issues/666)).

**One writer per store.** A store has one read-write `SqliteArtifactRegistry`
at a time. Each read-write open takes an exclusive lock on a file beside the
store, `<store>.writer-lock`, before it touches the store, and a second
read-write open of the same store, in this process or another, raises
`StoreHeldError` (a `RuntimeError` from `ccs.coordinator.sqlite_registry`;
`reason` is `store_held` and `lock_path` names the lock file). The lock is
keyed on the store's resolved path, so a symbolic link to the store meets the
same lock. `close()` frees it, and so do a failed open, a handle that is
garbage-collected before the program starts to exit, and the end of the process.
A process that exits with the store still open keeps the lock until it has ended,
so call `close()` first if anything that Python runs or waits for at exit opens
the store: an exit hook, a program that a hook starts, or a `multiprocessing`
worker that Python joins. Otherwise that open raises `StoreHeldError`, and a
worker that retries without a limit keeps both processes running. Close a store
opened in a subinterpreter before that interpreter ends. A forked child does not
keep its parent's lock. `read_only=True` takes no lock, so readers open beside the
writer. To share one store between processes, run one coordinator and send
the others through it, or open them read-only. A writer open that lands while
`--check-store` probes the lock retries for a tenth of a second before it
refuses; to wait longer for a holder that is closing, open through
`open_waiting_out_a_holder(open_store, wait_sec, poll_sec)` from the same
module, as a coordinator start and the workspace CLI do. A lock file that
cannot be opened, or that is not a regular file (a directory or FIFO at that
path, or a file another user owns), refuses the open with an `OSError` and
creates nothing. Only where `flock` does not exist (Windows, or a file system
whose `flock` does not work, which logs one warning) does the open proceed
without the lock, and a second writer is not refused there
([#453](https://github.com/Cohexa-ai/agent-coherence/issues/453)).

**Effect-outcome records.** On a file-backed `SqliteArtifactRegistry` store,
each begin and each
settle of an [effect-outcome record](#effect-outcome-record) commits in a
transaction of its own at `synchronous=FULL`, where the store's other writes
run at `NORMAL`, so a begin or settle that returned has been synced to disk.
On macOS that transaction also turns on `fullfsync`, because a plain `fsync`
there returns before the drive has flushed its cache, and the writer turns on
`checkpoint_fullfsync` when it opens the store, so a checkpoint that copies a
record into the main file waits for the drive as well. The guarantee goes no
further than the storage underneath: a drive, controller or virtual disk that
acknowledges a flush it has not done, and a store on a network filesystem,
are outside it. Keep a store that holds effect records on a local disk. The
in-memory `ArtifactRegistry`, and a `SqliteArtifactRegistry` opened on
`:memory:`, keep effect records only for the life of the process, and a
begin either admits says so with `durable=False`.

### Reading a version

```python
result = service.read_at_version(artifact_id, version)
```

The result is either a `VersionedContent` (`content`, `version`, `captured_at`,
`coordinator_epoch`) or a typed `VersionedReadRejection` whose `reason` is one of
six wire-stable constants:

| Reason | Meaning |
|---|---|
| `retention_off` | The registry is not retaining versions. |
| `unknown_artifact` | No such artifact. |
| `not_retained` | The version is not in the retained history (never captured, or collected / expired). |
| `current_version` | The requested version is the current one — read it through the normal `read` / `fetch` path, not the history surface. |
| `future_version` | The version is greater than the current version. |
| `epoch_mismatch` | The optional `expected_epoch` did not match (the store was reset). |

`read_at_version` is an **off-protocol read**: it grants no MESI state, joins no
invalidation set, and captures no read-generation fence claim — versioned reads
never affect a concurrent writer. It serves history only; current content is
always read through the protocol path.

### Reading from a stored coordinator

`agent-coherence-replay resolve` answers "bytes at version k" against a
`.coherence/state.db` on disk — useful for audit and post-hoc inspection:

```bash
agent-coherence-replay resolve --db ./.coherence/state.db \
    --artifact plans/plan.md --version 2 --json
```

The store is opened **read-only**: never created, never migrated, and
`state.db` and its write-ahead log are never changed. A store a crashed
coordinator left behind resolves as it is: its committed changes are read from
the write-ahead log, and the unfinished transaction is not. SQLite does create
an empty `state.db-wal` and a `state.db-shm` beside the store when they are
missing, and rewrites `state.db-shm`. To leave an original untouched, copy
`state.db` and `state.db-wal` (never `state.db-shm`) while no coordinator runs,
and resolve the copy. When the open fails, the message names SQLite's error
code and the step that works for it. Output is
content-safe by default — `version`, `coordinator_epoch`, `captured_at`, content
hash and length — and emits the retained bytes only with `--include-content`
(base64 for binary) or `--output-file` (raw, written `0600`), so secrets don't
leak into terminals or CI logs. Each rejection reason and store error maps to a
distinct exit code with the wire-stable `reason` in the JSON envelope.

### Honesty boundary

Retention records and serves the bytes the coordinator committed at each version;
it does not make an agent's *use* of an old version safe. An agent that reads a
fresh current version through the protocol but writes content derived from an
older retained version still commits a fence-legal write of stale meaning — the
coherence guarantee is "write from the bytes your latest read returned," and
read-at-version makes an older version easy to fetch, so keep writes anchored to
the current read.

## Coherent workspace (`CoherentVolume`)

`CoherentVolume` brings the coherence guarantee to **plain files on disk** — no
framework required. It is an out-of-process coordinator *client*: it spawns (or
attaches to) a local coordinator over SQLite-WAL and routes reads and writes
through it. Your content stays on the real filesystem; the coordinator holds only
per-file MESI state, a content hash, and a version. Point a second volume in
another process at the same workspace and it attaches to the same coordinator, so
every process on the host shares one coherent view.

**Every volume coordinating a workspace must declare the same `managed` globs.**
An attaching volume adds no globs to a running coordinator's policy; only the
track and untrack commands change it. At attach, each volume checks every glob
it declared against the glob sets the coordinator publishes in its operator
view, by the coordinator's own rule: a glob is enforced when it is in the
coordinator's strict set and its tracked set and not in its ignored set. A glob
that is not fails the volume closed, naming it: under `on_error="strict"`
construction raises, and under `"degrade"` the volume warns once and runs
detached. When the sets cannot be read at all, because the coordinator is older
and publishes only counts, or is the Claude Code plugin's Node coordinator of
plugin 0.6.0 or earlier, which answers the operator view `501`, the volume
fails closed the same way and says that enforcement could not be confirmed.
Later plugin releases serve the view, and a volume attaches to their Node
coordinator by the same check, but only to one already running whose policy
files list its globs (see
[A volume on the Node coordinator](#a-volume-on-the-node-coordinator)).
`vol.managed_glob_enforcement()` returns the same three-way answer. The
comparison is literal and taken once, at attach, and the coordinator keeps the
answer true while it runs. A strict path stays enforced for the coordinator's
lifetime:

- the untrack command (`POST /policy/untrack`) refuses an entry, a path or a
  glob, that covers a path the coordinator holds in strict mode. It answers
  HTTP 409 with `reason: "untrack_strict_path"`, names the strict pattern for
  each refused entry under `refused`, and writes nothing; the CLI exits 3. The
  check is bounded in time: an entry it cannot settle within that bound counts
  as covering, so a very large or unusual request can be refused for a strict
  pattern it does not reach. Untrack fewer entries at a time if that happens;
- an ignored pattern never takes a strict path off the tracked set, whether it
  was in `.coherence/ignored.yaml` at spawn or added later, and however broadly
  it is spelled (`**`): strict wins over ignore, and the coordinator logs the
  overridden ignore entry at load. For every non-strict path ignore still wins;
- the reload behind the track and untrack commands never drops a strict or
  tracked pattern, even one removed from the YAML on disk by hand.

To stop enforcing a strict path, remove its entry from
`.coherence/strict_mode.yaml` and restart the coordinator. A fleet with mixed
globs is still unsupported; it refuses instead of running unguarded.

```python
from ccs.adapters.coherent_volume import CoherentVolume

vol = CoherentVolume(workspace_root, managed=("plans/**", "memory/**"))
data = vol.read("plans/plan.md")            # bytes — registers a SHARED view
vol.write("plans/plan.md", revise(data))    # stale view? denied fail-closed
data = vol.reacquire("plans/plan.md")       # recover: clear the stale view + fresh read
vol.release("plans/plan.md")                # done with one file: give its grant back
vol.close()                                 # done with the volume: give every grant back

with CoherentVolume(workspace_root, managed=("plans/**",)) as vol:
    vol.write("plans/plan.md", revise(vol.read("plans/plan.md")))
# leaving the block closed the volume
```

| Parameter | Default | Meaning |
|---|---|---|
| `workspace_root` | — | Directory the volume manages; the coordinator's state lives in `<root>/.coherence/` |
| `managed` | `()` | Glob patterns for the files under coordination; unmanaged paths bypass the volume |
| `on_error` | `"strict"` | `"degrade"` warns once and falls back to plain IO instead of raising on a coordination failure, except in the basis calls: `read_for_basis`, `check_basis` and `commit_if_basis` raise in both modes, because a basis nobody confirmed is never taken for unchanged (see [Basis check](#basis-check)). In strict mode a coordinator that gives no usable answer raises `CoordinatorUnreachable`; see [When the coordinator does not answer](#when-the-coordinator-does-not-answer). A `.coherence` that a start refuses raises `CoherenceDirRefused` instead, which no retry clears; see [`.coherence` must be a real directory](#coherence-must-be-a-real-directory). A policy file a start cannot load, lock or write raises `PolicyFileRefused`, which no retry clears either; see **Policy files** under [Status, track and untrack commands](#status-track-and-untrack-commands). A read the coordinator answers with its failure envelope raises `CoordinatorFailed`, and so does the release of a write grant an earlier `write()` left held, every request that commits nothing answered with an HTTP 5xx, a commit refused by the volume's own unreleased write grant, and a refuse-mode grant request the coordinator could not decide in time; see [When the coordinator answers with a failure](#when-the-coordinator-answers-with-a-failure). A [caller principal](#caller-principal) refusal the volume cannot recover from is a definite answer, not a failure, and raises `CallerPrincipalRefused` in both modes |
| `on_stale_read` | `"allow"` | `"raise"` — deny a re-read of a managed file whose on-disk bytes changed out-of-band |
| `on_stale_write` | `"raise"` | `"allow"` — restore last-writer-wins over a foreign edit (not recommended) |
| `on_held` | `"displace"` | `"refuse"` — on a managed path, raise `OtherHolder` instead of taking a file another agent holds; see [Refusing a file another agent holds](#refusing-a-file-another-agent-holds) |
| `config` | `None` | Coordinator settings as a `LifecycleConfig` (`from ccs.adapters.claude_code.lifecycle import LifecycleConfig`); `None` uses the defaults. Only the volume that starts the coordinator applies it |

`vol.session_id` is the volume's session with the coordinator, and it stays the
same for the volume's lifetime: `reacquire()` and the retries inside `write_cas`
clear a stale view by starting a fresh attempt under that same session. A forked
child gets a session of its own. The fresh attempt travels in the request's
`agent_id` field, so the volume needs a coordinator that reads it: this package's
from 0.13.0, or the Claude Code plugin's from 0.3.0. A volume hands a file to
another session with `vol.transfer()`; see
[From a `CoherentVolume`](#from-a-coherentvolume).

To name the attempt to something else — a registry that joins the coordinator's
`/status` `sessions[].agent_id` against its writers, for example — read
`vol.agent_id`: the identity the coordinator keys the volume's next request on,
in the same string form this package's `/status` reports. `vol.incarnation` is the per-attempt
part of it, the value every request carries in its `agent_id` field (a
`transfer()` also names, per path, the incarnation that holds the volume's
claim there, which can be an earlier one). Both change
only when an attempt starts (`reacquire()`, `write_cas_at`, `atomic_publish`, a
`write_cas` that retries or first releases its own `write()` grant, and a forked
child) and are stable in between, so read them after the operation whose
attempt you are reporting. `release()` and `close()` start no attempt. An
attempt's row leaves the default view of `/status` once the volume ends that
attempt, so a join against that view finds only attempts the volume has not
ended. The operator view also lists an ended attempt that lost a grant to the
sweep, for 24 hours after its newest reclaim; see
[Attempts a volume ends](#attempts-a-volume-ends).
To tell whether an agent id you were given is the volume's own, call
`vol.attempt_of(agent_id)`, which takes it hyphenated, as `/status` lists it on
this package's coordinator, or as 32 hex, as a refusal names a holder. It
answers `"current"` for the attempt `vol.agent_id` names now, `"earlier"` for
any attempt the volume's session started before it, whether or not a grant
under it is still recorded, and `None` for any other id, another agent's or one
that does not parse; a forked child's parent's attempts are `None` to the child.
It sends nothing and never raises.
`vol.root` is the workspace root as the volume resolved it at construction
(absolute, symlinks followed); it never changes.

**The coordinator's state directory is never a workspace file.** Every
`CoherentVolume` method that takes a path raises `WorkspacePathRefused` (from
`ccs.core.exceptions`, a `CoherenceError` with `reason`
`"workspace_path_refused"`) for a path that resolves to a name with a
`.coherence` component, at any depth, in any letter case and with any
trailing dots or spaces (`kind` `"coordinator_state"`), before it sends anything, and
so do `check_basis` and
`commit_if_basis` for a basis member that names one. A `.coherence` below the
root holds another coordinator's state, so a directory of yours with that
name, at any depth, is refused too. A file the volume reads that is another
name, made by a hard link, for a file directly inside `.coherence` is refused
(`kind` `"state_file_link"`), and so is a hard-linked file when `.coherence`
cannot be listed; an ordinary hard-linked file is read and written as before.
The volume also opens
every file from the root one directory at a time without following a link,
so a link on the path that its resolve did not follow (one put there since,
or one that loops) is refused (`kind` `"link_on_path"`), as is the state
directory reached under another name (`kind` `"coordinator_state"`); nothing
is read or written through either. Like a disk error, such a refusal can come
after the operation sent a request: a `write()` gives its write grant back,
a multi-file `atomic_publish` raises `PublishMaterializationError` with the
refusal as its cause, and a single-file `atomic_publish` raises the refusal
itself, after the coordinator recorded the commit. Links your own path spells
are followed once, as before. A write's staging file has a random name beside
the target (`<name>.<16 hex digits>.tmp`), and a FIFO or device reads as a
missing file rather than blocking. Opening each directory reads it, so the
volume needs read permission on the root and on every directory on a file's
path: one you may search but not list answers `PermissionError`. See
[Coordinator state through a `CoherentVolume`](security.md#coordinator-state-through-a-coherentvolume).

**A write keeps a file's permission bits.** Every write replaces the file with a
new one, which gets the old one's read, write and execute bits before any
content goes in. A script stays executable, a read-only file stays read-only
and a file with mode `0600` keeps that mode. This holds for `write()`,
`write_cas()`, `write_cas_at()`, `commit_if_basis()`, `atomic_publish()` and the
MCP server's `swg_write` and `swg_write_cas`. A file that a write creates gets
mode `0644` less the process's umask.

A write also keeps the file's group and owner where the system allows it:

- **Group.** A user can give a file only to a group they belong to. When the
  group cannot be kept, the new file's group and everyone else get only the bits
  that both had, so `0640` becomes `0600`.
- **Owner.** Only a privileged process, such as root in a container, can keep
  another user as the owner. Otherwise the new file belongs to the user who
  wrote it, and a file with mode `0600` is then closed to its old owner.

In a container, Linux shows every user or group of the host that has no number
there as the same number, by default `65534` (`nobody`). A write never gives a
file to that number: such an owner or group is kept only when the new file
already shows it.

A write does not keep access control lists, extended attributes, or the
set-user-ID and set-group-ID bits. The new file gets the access control list
that its directory gives to new files; on macOS, that list can allow more than
the mode shows. On Linux, when the old file has an access control list, the
group bits of its mode are the most that the list gives any named user or
group, not what the file's own group has. After a write, the file's group gets
those bits.

A mode that someone changes while a write is under way can be lost. A read-only
file is not protected from a write through a volume, because replacing a file
needs write permission on its directory only. When the old mode cannot be read
or set, the write fails as it does on any other disk error, and the file stays
as it was. A compare-and-swap write or a publish may already be recorded by
then: once the cause is fixed, recover as after a `CommitUnconfirmed` (see
[When the coordinator does not answer](#when-the-coordinator-does-not-answer)).

`write()` returns a `WriteResult` (from `ccs.adapters.coherent_volume`). Its
`disk_differs` is `True` when the coordinator reported, as it admitted the
write's grant request, that the file held bytes it had not recorded, and the
write replaced them. That is either this volume's own earlier write whose
commit did not reach the coordinator, which this write now records, or an edit
made outside the coordinator, which this write overwrote: a path the volume
never read gives its foreign-edit check nothing to compare against. `False`
says only that the coordinator did not report it, which it does not on a path
it does not track, within a few seconds of the volume's own last commit of the
file, while a peer's write is in flight, or when no coordinator answered. It
never means an earlier write is now recorded.

### Concurrent writers: `write_cas`

Plain `write()` denies the *sequential* stale view. For **concurrent** same-key
contention, `write_cas(path, make_content)` is the optimistic path: it reads the
file, runs your `make_content` closure on the current bytes, and commits only if
the version is unchanged. The loser of a race gets the winner's value re-fed to
its closure through a bounded retry — one writer wins each round and no update is
silently dropped. A single-shot variant, `write_cas_at(path, expected_version,
content)`, commits against an explicit version with no retry loop. See the race
live: `python -m examples.concurrent_writers.main` runs two threads through the
identical update — a plain file loses one write, `write_cas` preserves both.

Both return a `CasCommitResult` (importable from `ccs.adapters`): the `path`,
the `version` the win committed, and `handoff`, what the win did to a live
[handoff](#from-a-coherentvolume) of the path, or `None`. They used to return
`None`, so code that ignores the return value is unaffected.

A volume can `write()` a file and then commit it through the optimistic lane. A
successful `write()` leaves the volume holding that file's write grant after it
returns; a `write_cas` of that file, `write_cas_at`, `atomic_publish` and
`reacquire()` release it before they go further, so the volume is not refused by
its own grant. A `write_cas` of another file leaves it held unless it has to
retry, because that grant cannot refuse it. The release is one extra request, made only after a `write()`:
a volume that only reads and commits optimistically never pays for it. Each of
these starts a fresh attempt, as `reacquire()` and every `write_cas` retry do,
and a fresh attempt clears every refusal the volume had, not only the one on the
file it commits. Re-read any other file before a plain `write()` of it.

Ending older attempts does cost requests, even in a volume that only reads and
commits optimistically: a fresh attempt sends one request for each older
attempt it ends (see [Attempts a volume ends](#attempts-a-volume-ends)).

If the coordinator does not confirm that release, the volume keeps the grant
on its record and sends the release again at its next fresh attempt. A release
that fails (no usable answer, an HTTP error status, a watchdog `degraded`
answer, or the coordinator's
[failure envelope](#when-the-coordinator-answers-with-a-failure)) follows
`on_error`. Under `"strict"` the call raises before it commits anything:
`CoordinatorUnreachable` when the release got no usable answer, and
`CoordinatorFailed` for the failure envelope or an HTTP 5xx. Under
`"degrade"` it warns once, counts the failure and goes on. For the failure
envelope the warning says the grant may still stand and that the release is
sent again at the next fresh attempt; it does not say that nothing was
committed, because the call can still commit. A commit of any other file can
land. A commit of the file that grant holds is refused by the volume's own
grant, and the volume says so: `write_cas_at` and `atomic_publish` raise
`CoordinatorFailed` after that commit, and `write_cas` after one retry, whose
re-mint sends the release again and so still clears a one-off release
failure. The error names the volume's own earlier write grant, not
`other_holder`, which would send you to wait for a peer that does not exist. The same holds in strict mode when the
coordinator answers the release grant by grant with the grant still held: the
call goes on to its commit and raises the same error. Its text says the file
"is held" by that grant when the coordinator reported it held, and "may be
held" when the release got no confirmed answer, since that release may have
run. Retry the call once after a few seconds, which sends the release again;
if it fails again, report the coordinator as failing.

When the retry budget runs out, `write_cas` raises `CasRetriesExhausted`. Its
`last_conflict_reason` says why the last attempt was refused:

- `version_mismatch`: other `write_cas` callers kept committing first. A later
  retry can win.
- `other_holder`: another agent wrote the file with a plain `write()` and still
  holds it. The version has not moved, so re-reading returns the same bytes.
  The holder is never this volume's own earlier `write()`: a commit refused by
  that grant raises `CoordinatorFailed` instead (above).
- `caller_in_transient_state`: another agent's plain `write()` landed between
  your read and your commit. That agent may still hold the file, as with
  `other_holder`.
- `stale_read_generation`: your read was taken under a grant the coordinator has
  since reclaimed. `reacquire()` and re-read.
- `epoch_stale`, `epoch_required`: the coordinator epoch has advanced since the
  read, or the commit named none. `reacquire()` and re-read; see
  [The number a commit names](#the-number-a-commit-names).

`CasRetriesExhausted` and `write_cas_at`'s `CasVersionConflict` also have
`captured_generation` and `owner_generation` attributes: the
[generation pair](#reading-a-commit-refusals-generation-pair) of the
coordinator's refusal, the last one for `CasRetriesExhausted`. Both are `None`
when the refusal carried none, and on a conflict the volume decided itself,
with no refusal from the coordinator. A volume's compare-and-swap commits
always read `None` against this package's coordinator: each commits from a
fresh attempt whose read records no claim. In process,
`AgentRuntime.write_cas` raises a `CasRetriesExhausted` carrying its last
refusal's pair. Recover by `last_conflict_reason` (or `reason`), never by the
pair.

A `CoherentVolume` that wrote a file keeps holding it until it calls
`release()` on the file or `close()`, or its own next `write_cas` of that file
or any `write_cas` retry, `write_cas_at`, `atomic_publish` or `reacquire()`
releases it; see [Letting go: `release()` and `close()`](#letting-go-release-and-close).
Exiting the process without `close()` does not release it, and neither does a
`session-stop` that names only `vol.session_id`, because each attempt holds its
grants under its own `agent_id`. The coordinator
takes the file back once the holder has recorded no heartbeat for
`grant_heartbeat_timeout_sec` (600 s by default; only its reads, writes and
commits of tracked files record one), or has held it for
`grant_max_hold_sec` (1800 s by default). The sweep cannot tell an idle volume
from a crashed one: if a volume writes a file and then reads or writes no
tracked file for longer than the heartbeat timeout, the coordinator takes the
file back, and the volume's next `write()` of that file raises `StaleView`,
though nothing else touched it. Recover with `reacquire()`, and write from the
bytes it returns. The operator view of `/status` then
lists the file under that holder's `reclaimed` map (see [Reading a sweep reclaim from `/status`](#reading-a-sweep-reclaim-from-status)).
Both are `LifecycleConfig` fields, passed as `config` to the volume that starts
the coordinator. A Claude Code session releases its write grants when its turn
ends, and keeps a read of each file.
So after `other_holder`, retry once the holder has released, not in a tight loop,
or use a plain `write()`, which takes the file over (the previous holder's next
write is then refused until it re-reads). A volume with `on_held="refuse"` gets
`OtherHolder` instead of taking the file; see
[Refusing a file another agent holds](#refusing-a-file-another-agent-holds).

Over HTTP this `other_holder` is the answer of `post-edit-cas`: a commit that
lost to a holder, which the client retries. A `pre-edit` that opts in with
`"if_unheld": true` answers the same reason before anything is written, for a
different question; see [Acquire-or-fail on `pre-edit`](#acquire-or-fail-on-pre-edit).

When a plain `write()` loses its commit to a peer on the volume (or MCP) path,
the raised `CommitPreempted` is **terminal for that attempt, not a transient to
retry blindly**: the version the write assumed no longer holds. Recover by
`reacquire()`-ing, re-reading the fresh version, and reconciling your change onto
it before committing again — a plain retry of the same bytes just loses the same
race. Its message is the `reason` of the coordinator's `post-edit` refusal,
usually the [not-held refusal](#reading-a-commit-refusals-generation-pair),
which says whether the sweep reclaimed the grant or a peer took it. Its
`captured_generation` and `owner_generation` are that refusal's pair: after a
reclaim, for example, `0` and `1`. Both are `None` when the refusal carried
none. The recovery is the same whatever they say. A `write()` refused over the
[coordinator epoch](#the-number-a-commit-names) raises `CommitEpochRefused`, a
`CommitPreempted` with that reason.

### Mixing plain and compare-and-swap writers

Use one write path per file: plain `write()`, or compare-and-swap
(`write_cas`, `write_cas_at`, `atomic_publish`, `commit_if_basis`, and over MCP
`swg_write_cas`). Do not mix them on one file. A compare-and-swap commit is
recorded at the coordinator first, and its bytes replace the file afterwards.
A plain `write()` made between the two by another volume that held no live
view of the file used to be overwritten when those bytes landed, while both
calls reported success
([#248](https://github.com/Cohexa-ai/agent-coherence/issues/248)); a volume
that read the file before the commit was refused as stale, as it still is. A
[`WorkspaceVersioner`](#workspace-versioning--restore-workspaceversioner)
restore whose file member is a `CoherentVolume` counts as a compare-and-swap
too: its file leg is that volume's `write_cas_at`.

**What is refused.** On this package's coordinator, in releases newer than
0.16.1, that plain write is refused instead. `write()` raises `CommitLanding`
and writes nothing, and the volume takes no write grant. The MCP `swg_write`
answers `reason: commit_landing` (see **What `swg_write` answers** under
[the MCP server](#stale-write-guard-fs-mcp-server)). Both happen in either
`on_error` mode and either `on_held` mode, on a path the coordinator holds in
strict mode, which every managed path is. The refusal changes nothing on the
coordinator. It lasts until the first of:

- the commit's bytes replace the file;
- a later commit moves the file's version;
- 60 seconds pass since the commit (`COMMIT_LANDING_TTL_SEC` in
  `ccs.core.commit_landing`).

The coordinator tells that the bytes landed by looking at the file: once
before the commit is recorded, and again at each checked write. A file
replaced since the commit has landed. If the first look failed, only a later
commit or the 60 seconds lift the refusal.

The committing session is never refused by its own commit. Its own plain
`write()` of the file is admitted at once, also after `reacquire()`, a
`CommitUnconfirmed` or a `PublishMaterializationError`. That means the same
volume, or the same MCP server process: a restarted MCP server is a new
session, so its earlier run's commit refuses it too, for at most 60 seconds.

**`CommitLanding`.** It is in `ccs.core.exceptions` and is a `StaleView`, so
`except StaleView` catches it. Its `reason` is `commit_landing`
(`COMMIT_LANDING_REASON`). `path` names the file, `committed_version` is the
version the other session's commit recorded, and `expires_in_sec` is the most
whole seconds the refusal can last. Do not compare-and-swap at
`committed_version`, since that commit may not be on disk yet: take the
version from a read that returned content. The message leaves the version out
for the same reason.

**Recovery.** One rule, on every surface:

1. Wait about a second, then `read_with_version()` the file. Until the commit
   lands the read is refused as a `split_pair` `StaleView`, so wait about a
   second before each new read. Once a read returns content, merge your change
   into it and call `write_cas_at()` at the version that read returns.
2. If reads are still refused after 60 seconds, another session may have an edit
   of the file open, and a `write()` would take the file from it. Follow the
   refused read's message, which [Foreign-edit guards](#foreign-edit-guards)
   gives too: it says how to find out, and to wait while an edit may be open.
   Otherwise the bytes on disk were never recorded, as when the commit never
   reached disk, and a plain `write()` heals the file: `reacquire()`, merge your
   change into the bytes it returns, and `write()` that once.
3. If your own compare-and-swap of the file raised `CommitUnconfirmed`, re-read
   the file. If it returns your bytes, your commit landed. If it returns any
   other bytes than exactly the bytes your change was based on, someone else
   committed: merge your change into them and compare-and-swap at the version
   that read returned; a plain write there would overwrite that commit, since
   yours may never have reached the coordinator. If the read is refused, or
   returns exactly the bytes your change was based on, and
   `guards_commit_landing` is `True`, write your bytes now with a plain
   `write()` from the same volume: your own commit does not hold it back. If
   that `write()` raises `CommitLanding`, another session's commit is the one
   still landing: follow steps 1 and 2. If `guards_commit_landing` is not
   `True`, wait about a second between reads, for up to about a minute, before
   you write.

Over MCP the same rule is `swg_read`, merge, then `swg_write_cas` at the
version that `swg_read` returned; after 60 seconds of refused reads, a look at
`swg_status` and a wait while another agent holds the file or `held` is `null`,
and only otherwise `swg_reacquire`, merge and `swg_write` once; and, after the session's own
`swg_write_cas` answered `commit_unconfirmed`, step 3 with `swg_read`,
`swg_write_cas` and `swg_write` from the same server, where a refused read
answers `stale_view`, `swg_status` reports `guards_commit_landing`, and a
refused `swg_write` answers `commit_landing`. The `next_step` of both answers
says so.

**On the wire.** A `pre-edit` asks for the check by sending
`"on_commit_landing": "refuse"`. Only that exact string asks: any other value,
or none, is an ordinary request and gets the answers it got before.
`CoherentVolume.write()` sends it with every write, on any path; the Claude
Code hooks never send it. The Python coordinator checks it on strict paths
only, after a giver's `handed_off` deny and the strict stale deny, and before
the `other_holder` check. A refusal is HTTP 200 with

```json
{"ok": false, "reason": "commit_landing", "committed_version": 7, "expires_in_sec": 42}
```

`expires_in_sec` is the whole seconds left before the 60-second bound, rounded
up. On a path with a transfer record the body also carries the
[`handoff` key](#the-handoff-key), last. A compare-and-swap win marks its file
on three routes only, and only when the request names a file: `post-edit-cas`,
`/basis/commit`, and each member of `/session/commit_all`. A `/session/commit`
win is never marked, and neither is a name sent as a key
(`"name_kind": "key"`). The marks live in the coordinator's memory: nothing is
added to `state.db`, the registry is unchanged, and there is nothing to
migrate.

**Telling whether it is on.** Every `/status` view of this package's
coordinator carries `pre_edit_commit_landing: true`, and two counters:
`pre_edit_commit_landing_refusals_total`, the refusals sent, and
`commit_landing_expired_admits_total`, the checked writes admitted only
because the 60 seconds had passed. The second is the one sign that a commit
never landed, or landed late and overwrote that write.
`CoherentVolume.guards_commit_landing`, and `guards_commit_landing` in
`swg_status`, say what the coordinator advertised when the volume attached:

- `True`: it refuses such a write, on the files it holds in strict mode.
- `False`: it does not, as the Claude Code plugin's Node coordinator and this
  package's coordinator through 0.16.1 do not, so such a write is admitted
  and the commit overwrites it when it lands. A `remote_endpoint` volume
  reports `False` once attached, whatever the coordinator advertises: it sends
  its paths as keys, which are never checked or marked.
- `None`: cannot tell, because the attach could not read `/status`, or the
  volume has not attached, as after a fork until the child's first request.
  Never read it as `False`.

An attach never fails for it.

**What it does not close.** The coordinator sees a commit land only by the
file changing, and it keeps its marks in memory, so the loss stays possible
here:

- **A write that skips the check.** A Claude Code hook edit, a client from
  0.16.1 or earlier, a write the coordinator admitted without deciding it in
  time, and an edit made outside the coordinator are not refused. Landing
  inside the window, such a write replaces the file, which the coordinator
  takes for the commit landing, so a checked write after it is admitted and
  then lost.
- **Two commits in a row.** When a second compare-and-swap of the file wins
  before the first one's bytes land, only the second is marked, and the first
  landing lifts that mark before the second lands.
- **A snapshot-session commit.** A `/session/commit` win is not marked, so a
  plain write made before that client writes the committed bytes is admitted,
  and lost when they land.
- **A coordinator restart.** A restart inside a window loses its mark, and
  that window is unguarded.
- **A slow disk.** A commit whose disk write takes longer than 60 seconds can
  overwrite a plain write admitted after the bound;
  `commit_landing_expired_admits_total` counts such admits.
- **Paths outside strict mode.** A tracked path that is not strict is not
  checked.
- **`remote_endpoint` volumes.** The check covers one coordinator process on
  one host. A `remote_endpoint` volume names its paths as keys, so its plain
  writes are never checked.
- **The Node coordinator.** The Claude Code plugin's Node coordinator ignores
  the key and admits the write, as before (see
  [A volume on the Node coordinator](#a-volume-on-the-node-coordinator)).
- **An abandoned answer waits out the bound.** When the coordinator gives up
  on a compare-and-swap's answer after the win (a handler timeout, or a
  failure after the commit is recorded), the committer never writes its
  bytes. Other sessions' plain writes of the file are then refused for up to
  60 seconds, where before they healed it at once. The committer's own plain
  write still heals it at once.

**Upgrading.** A plain write that the coordinator used to admit inside another
session's window is refused now:

| What happened (this package's coordinator) | 0.16.1 | 0.17.0 and later |
|---|---|---|
| a `write()` of a strict file while another session's compare-and-swap commit of it is recorded but not yet on disk, from a volume the coordinator would otherwise admit | succeeded, and the commit's bytes then overwrote it | raises `CommitLanding`, a `StaleView` subclass, in both `on_error` modes; nothing is written |
| a `swg_write` of such a file | succeeded, and was overwritten the same way | answers `commit_landing`, `recover: read_then_merge`, `retryable: false` |
| a `/status` read | no `pre_edit_commit_landing` | `pre_edit_commit_landing` and the two counters, in every view |

An `except StaleView` handler catches the new exception, but one that retries
with `reacquire()` and `write()` is refused again until the commit lands:
branch on `CommitLanding`, or on its `reason`, and follow the recovery above.
A host that matches MCP `reason` or `recover` values must accept
`commit_landing` and `read_then_merge`. Upgrade the coordinator and its
clients together: an older coordinator ignores the key, and an older client
never sends it.

### Letting go: `release()` and `close()`

A successful `write()` keeps the file's write grant after it returns, so a peer
that waits for a held file waits for this volume. Give grants back when you are
done with them:

| Call | Gives back | Then |
|---|---|---|
| `vol.release(path)` | the write grant on `path`, under every attempt of this volume that took one | the volume keeps a read of the version it held, so it reads and writes the file again with no `reacquire()` until a peer writes it; its other grants stand |
| `vol.close()` | every write grant the volume holds | every operation but `close()` raises `CoherenceError`; build a new volume to go on. Properties stay readable |
| leaving `with CoherentVolume(...) as vol:` | as `close()` | when the body raised, a close that fails is logged and the body's error propagates |
| `vol.reacquire(path)` | every write grant of the current attempt | starts a new attempt and reads `path`; see [Refusing a file another agent holds](#refusing-a-file-another-agent-holds) for what that costs |

A peer with `on_held="refuse"` is admitted to a released file at once, instead
of after the coordinator's sweep. `release()` and `close()` start no attempt, so
`vol.agent_id` and `vol.incarnation` do not change. `close()` also ends every
attempt of the volume, so the coordinator forgets them; that costs a request
even for a volume that only read (see
[Attempts a volume ends](#attempts-a-volume-ends)).

The volume decides what to release from its own record of the grants its
`write()` calls took, because the coordinator answers a release the same way
whether it released a grant or held nothing. So `release()` sends nothing for a
path this volume never wrote. Another spelling of a path it wrote is that path
when the attached coordinator keys the two as one file: on a disk that folds
case, `release("data/X.TXT")` gives back the grant a write of `data/x.txt`
took. On a disk that keeps them apart it is another path, and sends nothing
(see [One file, many spellings](#one-file-many-spellings)). `./data/x.txt` and a
symbolic link to the file resolve to the same path and are released.

`release(path)` returns whether it gave a grant back. `True` means the volume
recorded a grant on `path` and the coordinator confirmed every release it sent
for it, or reported the grant no longer held because it was handed off; the
volume holds no write grant there now. That says nothing of whether the file
is free: a peer that took the grant still holds it, and on a path the
coordinator does not track the recorded grant was never held there. `False`
means no write of this volume recorded a grant on `path`, and nothing was sent;
in degrade mode it also means a release that was not confirmed.

**When the release is not confirmed.** A release the coordinator does not
confirm keeps the grant on the volume's record. Under `on_error="strict"` it
raises `CoordinatorUnreachable` when there was no usable answer,
`CoordinatorFailed` for an HTTP `5xx` or the coordinator's failure envelope, and
`CoherenceError` for a watchdog-degraded answer or a grant the coordinator
reports still held; the message names the path and says to call `release()` or
`close()` again, which sends the release again. Degrade mode counts a
degradation instead, and warns on the volume's first one, as for any request. A
closed volume stays closed whatever the answer. `close()` goes on to the
volume's other attempts after a grant reported still held, and stops at a
request with no usable answer, so a coordinator that has stopped answering costs
one client timeout (6 s by default). A strict `close()` logs the paths it
could not release and returns without raising when the volume's own local
coordinator is gone: the connect is refused because nothing listens there, or
the client sends nothing because the coordinator it attached to has exited or
been replaced (see
[A client sends nothing to a coordinator that exited](#a-client-sends-nothing-to-a-coordinator-that-exited)),
for example after that coordinator shut down after `idle_shutdown_sec` with no
authenticated requests. Nothing the caller does can release those grants, and a
coordinator's sweep takes them back; a coordinator started since, even on the
same port, keeps them until its sweep, so a refuse-mode peer waits for it.
`close()` still raises as above when the connect times out, the name does not
resolve, the volume uses `remote_endpoint`, or the coordinator answered earlier
in the same `close()` that a grant was still held.
In degrade mode a refused connect counts a degradation, as any unanswered
request does.

**What else to know.**

- Nothing closes a volume when its process exits, and dropping the last
  reference to a volume does not close it either: its grants wait for the sweep
  (600 s by default). There is no exit hook, because a close at interpreter
  exit fails in the process that hosts the coordinator. A `with` block inside a
  generator that is never run to its end closes only when the generator is
  collected, which can be at interpreter exit.
- `close()` from inside another operation of the same volume, such as a
  `write_cas` closure, raises and closes nothing. `release()` works there.
- A forked child of a closed volume is closed.
- A release records a heartbeat for the attempt that held the grant, which also
  resets the sweep's clock on that attempt's other grants.
- The `stale-write-guard-fs` MCP server gives an agent `release(path)` as the
  `swg_release` tool (see
  [the MCP server](#stale-write-guard-fs-mcp-server)). It closes its volume
  when the host ends it normally; a server killed by a signal releases nothing.
- After `release(path)`, a `write_cas` of the same path is refused once and
  retries from a new attempt, which releases the volume's other grants too.
- Against this package's coordinator through 0.15.0, or the Claude Code
  plugin's Node coordinator through 0.6.0, a release leaves the volume's copy
  `INVALID`, so its next `write()` of the file raises `StaleView`: call
  `reacquire()` before writing it again.
- On the Node coordinator a session-stop answers `ok: true` even when a release
  in it failed, so `close()` can count a grant as released that still stands,
  and a release that fails on its failed-edit route answers with no account of
  the grant, so `release()` raises `CoherenceError`.

### Attempts a volume ends

Each attempt a volume starts is its own agent to the coordinator, and each one
that sends a request leaves records there: its state on every file it read or
wrote, its heartbeat, its queued notices, and a row in `/status`
`sessions[]`. The volume ends each attempt once it no longer uses it, and the
coordinator then forgets that attempt: those records leave the store and
`/status`, and the volume sends nothing under it again. Before, they stayed
for good. Two volumes forcing 50 `write_cas` conflicts on one file left 101
agents in the store and in `/status`; now they leave those records for 4
while both volumes are open and for none after both close. The
[conflict-outcome counters](#conflict-outcome-counters--how-often-did-it-actually-fire)
are not forgotten: this package's coordinator keeps a count in its `state.db`
for each attempt that was refused a commit (#539).

When the volume ends an attempt:

- **At a fresh attempt** (`reacquire()`, `write_cas_at`, `atomic_publish`, and
  a `write_cas` that retries or first releases the volume's own `write()`
  grant). It ends every older attempt that is neither the current one nor one
  holding a read that [`transfer()`](#from-a-coherentvolume) would present. Of
  those, one that holds a write grant carries the end on the stop that
  releases the grant; each other one gets an end request of its own, with a
  short timeout, after the releases and only when every release was
  confirmed. So a fresh attempt now costs one request for each attempt it
  ends, where it cost none for an attempt that only read or committed through
  `write_cas`.
- **At `close()`.** Every attempt, those holding write grants first. A volume
  that only read still sends one end request for each of its attempts.
  Leaving a `with` block or `coherent_workspace()`, `uninstall()`, and a
  normal end of the `stale-write-guard-fs` server close the volume, so they
  end its attempts too.

An open volume can still keep one attempt for each file it holds a read on:
`write_cas_at`, and the MCP server's `swg_write_cas`, commit from a fresh
attempt each time, and the attempt that read a file is the one `transfer()`
presents for it. `close()` ends them all.

What the coordinator does with an ended attempt:

- It forgets the attempt's state on each file, its heartbeat and its queued
  notices, and drops its row from `/status`. No other agent's records change.
- It forgets nothing while the attempt still holds a write grant, for example
  after a release it refused: every record stays, and the stop answers as it
  would without the end.
- A file state that records a sweep reclaim stays, as `INVALID`, with that
  record, so the operator view still reports the reclaim (see
  [Reading a sweep reclaim from `/status`](#reading-a-sweep-reclaim-from-status)).
- So does a file state that is all that still shows an edit was started, on a
  file with no content recorded. That happens when another agent's edit ended
  this one and then failed to start. It keeps a read from recording a half-done
  edit (see [Capturing the comparands](#capturing-the-comparands)).
- The attempt's id no longer names a handoff successor (see
  [Naming the successor](#naming-the-successor)).

An end request of its own releases nothing, so it is best effort: one the
coordinator does not confirm is logged, never raised or counted as a
degradation, and sent again at the next fresh attempt or `close()`. A
`close()` that leaves one unconfirmed keeps the volume's endpoint, so calling
`close()` again sends it. An end carried on a release is confirmed or not with
that release, which follows `on_error` as before. A `close()` whose end
request finds nothing listening at the volume's own local coordinator logs the
attempts it could not end and gives them up. When a write grant's release
finds nothing listening first, `close()` sends no end and handles the grants
as [Letting go: `release()` and `close()`](#letting-go-release-and-close)
describes. Either way the records stay. A forked child ends none of its
parent's attempts.

Limits:

- Records left by attempts that ended before you upgraded stay. Nothing can
  prove those attempts are over, so nothing removes them.
- A volume that exits without `close()`, or an MCP server killed by a signal,
  ends nothing, and its attempts' records stay.
- Claude Code sessions and stopped subagents keep their records (#537). A
  session sends its Stop between turns, and a stopped subagent can be resumed
  under the same id, so neither stop ends anything.
- A coordinator that predates the end ignores it and keeps the records: this
  package's coordinator through 0.15.0, and the Claude Code plugin's Node
  coordinator through 0.6.0. Plugin releases after 0.6.0 forget an ended
  attempt's file states, heartbeat, notices and `/status` row the same way.
- On the Node coordinator a stop answers `ok: true` even when a release in it
  failed. The volume then counts that attempt as ended while the coordinator
  keeps its records, because the grant the failed release left standing
  refuses the forget.

The request the volume sends is described under
[Release answers, per grant](#release-answers-per-grant).

### Refusing a file another agent holds

By default a `write()` takes a file from whoever holds it, and the holder finds
out at its next write. With `on_held="refuse"`, a `write()` on a managed path
asks first: while another agent holds the file it raises `OtherHolder` (from
`ccs.core.exceptions`), which names the holder in `holder_agent_id`. Nothing is
written and the holder keeps the file. That id is 32 hex digits and a volume's
`agent_id` is dashed, so compare them as UUIDs.

```python
from ccs.core.exceptions import OtherHolder

vol = CoherentVolume(workspace_root, managed=("plans/**",), on_held="refuse")
try:
    vol.write("plans/plan.md", revised)
except OtherHolder as refused:
    logger.info("held by %s", refused.holder_agent_id)
    # back off, then read the file again before you build the next write
```

The refusal holds among refuse-mode writers only: an ordinary `write()` by
another volume still takes the file. On the wire this is
[acquire-or-fail](#acquire-or-fail-on-pre-edit).

**What it needs.** `on_error="strict"` and `managed` globs, without
`remote_endpoint`; anything else raises `ValueError` before anything starts. At
attach the volume reads `pre_edit_if_unheld` from the operator view of `/status`
and attaches only when it is JSON `true`. Otherwise it raises
`RefuseModeUnsupported` (from `ccs.core.exceptions`, a `CoherenceError`)
before it sends anything, because a coordinator that ignores the flag would take
the file from its holder. That rules out this package's coordinator through
0.15.0, and the Claude Code plugin's Node coordinator through 0.6.0, which does
not serve the operator view. The volume also reads `fold_profile` and
`fold_table_unicode` from the default view, so it keys each file as the
coordinator does (see
[One file, many spellings](#one-file-many-spellings)). When it cannot read them
it raises `CoordinatorUnreachable` for no answer and `RefuseModeUnsupported` for
an unusable one, and it raises `RefuseModeUnsupported` for a fold table of
another Unicode version, both before it sends anything: a refusal it promises
under every spelling of a file needs the coordinator's own fold. No retry
clears `RefuseModeUnsupported`: run a coordinator that can refuse, or use
`on_held="displace"`. A forked child
checks again on its first read or write. On the Node coordinator of later
plugin releases, refuse mode works with the differences listed in
[A volume on the Node coordinator](#a-volume-on-the-node-coordinator).

**What a refuse-mode `write()` raises.** In every row, no bytes reach the file.

| The answer to its grant request | Raises | What to do |
|---|---|---|
| another agent holds the file | `OtherHolder` | back off, then read the file again before you write |
| the holder is this volume's own earlier attempt, whose release did not land | `CoordinatorFailed`, with `needs_reacquire` `True` | call `reacquire()` and write from the bytes it returns: no peer exists to wait for, and a plain retry does not send that release again |
| `unavailable`: the coordinator could not decide in time | `CoordinatorFailed` | back off, then retry; the abandoned request may still take the grant |
| an HTTP `5xx` | `CoordinatorFailed` | as for `unavailable` |
| no answer | `CoordinatorUnreachable` | a grant may have landed: retry, or see below if the coordinator is gone |
| a body without `ok: true` | `CoordinatorUnreachable`, with `answered` `True` | the coordinator answered, so it is running and needs no restart: retry; the request may have taken the grant |
| your copy is stale, or any other `ok: false`, such as an `internal:` failure | `StaleView` | call `reacquire()` and rebuild from the bytes it returns |
| you handed the file off | `GiverFenced` | stop: no retry clears it |
| `collision: true`, which only a coordinator that ignores the flag sends | `CoherenceError` | build a new volume: the coordinator changed after this one attached, and the holder may have lost the file. If the message says the release was not confirmed, call `reacquire()` first, or that grant refuses the new volume |
| `degraded: true` beside `ok: true`, which only a coordinator that ignores the flag sends | `CoherenceError` | call `reacquire()`, because the abandoned request may still take the grant, then build a new volume |
| none: the coordinator issues [caller principals](#caller-principal) and the session holds none, so nothing is sent | `CoherenceError` | build a new volume |
| none: the path goes through a link whose name is under `managed` to a file outside it, so nothing is sent | `LinkOutOfManaged` | write the file by its own path from a volume that may displace its holder, or point the link inside `managed` |

Tell the rows of one type apart by the attribute, never by the message:
`needs_reacquire` on `CoordinatorFailed` and `answered` on
`CoordinatorUnreachable` are `False` for every other cause, a commit refused by
the volume's own grant included, whose retry does send the release again.

To know before a write whether it asks first, call `vol.asks_if_unheld(path)`:
`True` on a refuse-mode volume for a managed file, and `False` on a displacing
volume, for a path outside `managed`, and for a link that `write()` refuses with
`LinkOutOfManaged`. `vol.is_managed(path)` answers whether the path reaches a
file under `managed`, in either mode, judged as `write()` judges it: links
followed and the name read as the coordinator's policy reads it, so on a disk
that folds case `DATA/x.md` is under `data/**`. Both read the links as they
stand when called and send nothing; `is_managed()` raises `CoherenceError` for a
path outside the root, as every operation does.

**Polling.**

- **Back off.** Wait at least 4 seconds, double the wait with jitter, and stop
  after a bounded total. One holder can keep a file for up to 30 minutes, and
  the next holder starts a new clock, so a refused caller's wait can outlast
  any one holder.
- **Read before you write again.** One `write()` call is both the admit and the
  write, so a write built without reading lands over whatever the holder
  committed once the file comes free, with no signal. If you read the file
  before the holder committed, `write()` raises `StaleView` instead, and
  `reacquire()` gives you the holder's bytes.
- **Catch more than the refusal.** Each commit by the holder makes a copy you
  read stale again, so a poller meets `StaleView` as well as `OtherHolder`. It
  can also meet `CoordinatorUnreachable`: the first volume hosts the coordinator
  in its own process, so the holder exiting can end it, and a volume never finds
  the next coordinator. Build a new volume then. It is a new agent, so a grant
  its predecessor left refuses it until the sweep reclaims that grant, unless
  the predecessor called `close()` before it exited.
- **If you give up, call `release(path)` once.** After `unavailable` or no
  answer, a grant you do not know about may stand, and it refuses peers until
  the sweep. `release(path)` sends its release; `close()` does for every file.

**Letting go.** A successful `write()` keeps its grant across later commits, so
a refuse-mode volume protects its work between writes, and peers wait. Call
`release(path)` when you are done with a file and `close()` when you are done
with the volume; see [Letting go: `release()` and `close()`](#letting-go-release-and-close).
`reacquire()` releases too, and it has costs:

- `reacquire()` releases every path this attempt holds, not only the one you
  name, and a peer can then be admitted to each. A plain retry keeps them.
- So re-read every other path before you write it. The stale deny on those paths
  is gone: a write from an old copy lands under `on_stale_write="allow"`, and at
  the default one made while a `write_cas` peer's bytes are on their way to disk
  is acknowledged and then overwritten.
- It forces a read, raises on a deleted file after it has released, and adds one
  row to the coordinator's store per call, which stays until the volume ends
  that attempt. It also sends one request for each older attempt it ends (see
  [Attempts a volume ends](#attempts-a-volume-ends)).
- It is best-effort in both directions: a return can follow a release the
  coordinator did not confirm, and a raise can follow one it did.

`write_cas` of a file this volume holds, any `write_cas` retry, `write_cas_at`
and `atomic_publish` drop every hold too. Exiting the process without `close()`
releases nothing.

**How long a holder refuses.** A holder that goes quiet refuses for about 600 s
(`grant_heartbeat_timeout_sec`) plus the next sweep pass. A commit, or any other
request on a tracked file, resets that clock, and a refused request counts: a
volume polling for one file keeps its own holds on others alive. Let go of those
with `release(path)` before you poll, because two holders polling each other both wait for the
ceiling, `grant_max_hold_sec` (1800 s), which nothing resets. With the sweep off,
which a start on Postgres refuses, a holder refuses until it releases. A reclaimed holder's next write raises
`StaleView` or `CommitPreempted`, depending on where the reclaim falls. The
Node coordinator has no sweep and counts no heartbeat; see
[A volume on the Node coordinator](#a-volume-on-the-node-coordinator).

**What it does not cover.** The limits under
[acquire-or-fail](#acquire-or-fail-on-pre-edit) apply, and:

- A write outside `managed` sends no flag and displaces. A holder of a
  default-tracked file such as `plan.md` loses it, and so does a holder of a file
  a peer's narrower `managed` does not cover. The flag stays off those paths
  because an untrack could send them around the check.
- A write through
  a link whose name is under `managed` to a file outside it
  raises `LinkOutOfManaged` (from `ccs.core.exceptions`, `reason`
  `link_out_of_managed`, with `path`, `link` and `target`) and sends nothing,
  where it used to take that file from its holder. The check
  reads the links as they stand when `write()` is called, so a link put in
  place while the write runs is not seen; only a process running as your OS
  user can do that, which the [trust model](security.md#who-the-coordinator-can-tell-apart)
  already trusts. A link under `managed` to a file under `managed` writes as
  before, refused while another agent holds the file.
- `install()` and `coherent_workspace()` take no `on_held`, so they displace.
  The `stale-write-guard-fs` server displaces too unless its operator sets
  `SWG_ON_HELD=refuse` (see
  [the MCP server](#stale-write-guard-fs-mcp-server)).
- A forked child is another agent: it is refused while its parent holds the file,
  naming an id it cannot map. Call `release(path)`, or `close()`, before you
  fork.
- During a live [handoff](#targeted-grant-handoff) with nobody holding the file,
  a refuse-mode write is admitted and overtakes the handoff with no signal, and
  the successor is then refused by it. `OtherHolder` carries no handoff record.
  Call `read()` on the path, then `read_handoff()`. `None` after a never-read path
  or a strict-denied read says nothing about the record.

### A volume on the Node coordinator

The Claude Code plugin's Node coordinator, in plugin releases after 0.6.0,
serves the operator view of `/status` that a volume with `managed` globs reads
at attach, and sends `pre_edit_if_unheld: true` at every tier. Such a volume
attaches to it by the same glob check it applies to this package's
coordinator, under `on_error="strict"` or `"degrade"`, and with
`on_held="refuse"` too; no option turns this on. A refuse-mode `write()` there
raises `OtherHolder` on a file another agent holds. The `stale-write-guard-fs`
MCP server, whose volume reads the same view, attaches the same way, started
with `SWG_ON_HELD=refuse` too. A Node
coordinator of plugin 0.6.0 or earlier answers the operator view `501`; the
volume then fails closed, saying the coordinator predates the view and to
upgrade the agent-coherence plugin.

**What it needs.** A Node coordinator already running for the workspace, whose
`.coherence/tracked.yaml` and `.coherence/strict_mode.yaml` list every glob the
volume declares. A volume never starts the Node coordinator, and it adds no
glob to a running coordinator's policy files. A volume built while no
coordinator runs writes its globs to those files and starts this package's
coordinator, which refuses the store the Node coordinator created (`foreign`,
see [Checking a store before a coordinator starts](#checking-a-store-before-a-coordinator-starts)),
so the volume reports the coordinator unavailable. Start the Node coordinator
first: a Claude Code session with the plugin starts it when the session opens
in the workspace. To add globs while it runs, add them to both files, then have
it reload its policy, which a successful track or untrack request does, or
restart it. When the Node coordinator does not enforce a volume's globs, the
volume fails closed and its message gives that remedy. Do not stop the Node
coordinator to fix it: the next volume would then start this package's
coordinator on its store, which refuses it.

**What differs there.**

- **No caller principals.** The Node coordinator answers the principal claim
  `404`, so `principal_claim_outcome` reads `unsupported` and the volume sends
  its requests without one. An opted-in write
  goes without one only when its claim was answered `404`; a volume that holds
  no principal after any other claim outcome still raises `CoherenceError`
  before it sends an opted-in write. With no principal, a caller that sends
  the holder's own session id is the holder as far as the coordinator can tell
  (see **On the Node coordinator** under
  [Acquire-or-fail on `pre-edit`](#acquire-or-fail-on-pre-edit)).
- **No sweep.** The Node coordinator records no heartbeats and reclaims
  nothing on its own. A refuse-mode volume that goes quiet, or exits without
  `close()`, keeps refusing other refuse-mode writers on its files until one
  of their opted-in requests takes the grant back, once it has been held
  1800 s (30 minutes). That reclaim takes a live holder too: the 30 minutes
  count from the holder's first grant in its continuous hold, and a commit does
  not restart them. A reclaimed holder's next write raises `StaleView` or
  `CommitPreempted`, depending on where the reclaim falls; the coordinator
  answers its commit `commit_not_allowed`, without the `reclaimed` key this
  package's coordinator adds. Call `release(path)` and `close()` when you are
  done, so peers do not wait out the 30 minutes.
- **Claude Code sessions displace by default.** A Claude Code hook client
  opts in only where the workspace turned on
  [its refusal of held strict files](#refusing-a-held-strict-file-in-claude-code-sessions),
  which is off by default, and then only on edits of strict-mode paths, so by
  default a Claude Code session's edit takes a file a refuse-mode volume
  holds, as on this package's coordinator. This package's hook client and the
  plugin's Node hook client in plugin 0.8.0 and later both follow the
  setting; the Node hook client of plugin 0.7.1 and earlier never opts in, and
  displaces whatever the setting says. Those sessions are usually the other
  writers, so unless the setting is on and the volume's files are strict-mode
  paths, refuse mode there protects a volume's files only from other
  refuse-mode volumes.
- **Snapshot sessions and handoffs.**
  The Node coordinator has no snapshot sessions or handoffs, so a multi-file
  `atomic_publish` and the handoff methods (`transfer`, `accept`, `decline`,
  `withdraw`) raise `CoherenceError` naming the route it answered `404`, under
  either `on_error`: nothing ran, and a retry gets the same answer. The volume
  stays attached and is not counted degraded. A single-file `atomic_publish`
  takes the direct compare-and-swap path and lands there.
- **No basis check.** The Node coordinator does not serve `/basis/check` or
  `/basis/commit`, and its pre-read never reports a registration. So
  `read_for_basis` raises `BasisCheckAbsent` (the read is answered with no
  registration), and `check_basis` and `commit_if_basis` raise it on the
  route's `404`, under either `on_error`: nothing ran, and a retry gets the
  same answer. The volume stays attached and is not counted degraded. Silence
  is never taken for unchanged (see [Basis check](#basis-check)).
- **No commit-landing refusal.** The Node coordinator ignores the
  `on_commit_landing` key every `write()` sends and advertises no
  `pre_edit_commit_landing`, so `guards_commit_landing` reads `False`. A plain
  `write()` made while another session's compare-and-swap commit of the file
  is still reaching disk is admitted, and the commit's bytes overwrite it when
  they land, as before. Do not mix plain and compare-and-swap writes on one
  file there (see
  [Mixing plain and compare-and-swap writers](#mixing-plain-and-compare-and-swap-writers)).
- **No effect-outcome record.** The Node coordinator does not serve
  `/hooks/effect-begin`, `/hooks/effect-settle` or `/hooks/effect-record`, and
  does not read `.coherence/effect-reconciler.json`. So `effect_begin`,
  `effect_settle` and `get_effect_record` raise `EffectRecordUnsupported` on
  the route's `404`, under either `on_error`: nothing ran, nothing was
  recorded, and a retry gets the same answer. The volume stays attached and is
  not counted degraded, and the MCP server's effect tools answer
  `effect_record_unsupported`. The record needs this package's coordinator,
  0.17.0 or later (see [Effect-outcome record](#effect-outcome-record)). A
  plugin workspace runs the coordinator its first session chose: on a machine
  with a usable Node runtime that is the Node coordinator, unless the Python
  one was selected first or has already created the store. To select it, run
  `agent-coherence-coordinator --check-store` at the repository root (the
  main checkout's root, for a linked worktree) and, only while it answers
  `fresh`, write `python` to `.coherence/coordinator_backend` there; see
  "Selecting the backend" in the plugin README's
  [Architecture](https://github.com/Cohexa-ai/agent-coherence-plugin#architecture)
  section. This package's coordinator refuses a store the Node coordinator
  created, and no tool converts one.
- **No HTTP effect fence.** The Node coordinator does not implement
  `POST /hooks/effect-fence` and answers it `404`, which a caller must treat
  as a hold (see
  [Anything that is not a verdict is a hold](#anything-that-is-not-a-verdict-is-a-hold)).
  `gate()` and `swg_gate` do not use that route, and neither confirms a grant
  there: the Node coordinator reports no ownership generation, so `gate()`
  holds, and `swg_gate`, given the `null` `owner_generation` that `swg_read`
  returns there, answers `missing_comparand`.
- **`gate()` always holds.** The Node coordinator reports no ownership
  generation, so `gate()` can never confirm the grant leg and holds every time
  (see **Fail-closed comparands** under
  [`gate()`](#gatevolume-path--decide-effect)). Use `write_cas_at` for an
  effect that is itself a write.

### When the coordinator does not answer

In strict mode, a volume that gets no usable answer from its coordinator raises
`CoordinatorUnreachable`, a `CoherenceError` whose `reason` is
`coordinator_unavailable` (import it from `ccs.core.exceptions`). That covers a
coordinator that cannot be started or attached, a refused or timed-out
connection, a reset, a listener that never answers, and an empty or unreadable
reply, on every request that commits nothing. A coordinator that answers with a
refusal, such as an HTTP `4xx` or a watchdog `degraded` body, raises the error
it raised before, except that a refuse-mode `write()` raises `CoordinatorFailed`
for the `unavailable` refusal, and `get_effect_record()` raises it for a
`degraded` body. An HTTP `5xx` raises `CoordinatorFailed` on a request that
commits nothing and `CommitUnconfirmed` on a commit (next paragraph). Its
`internal:` failure envelope, and the `5xx` on a request that commits nothing,
are covered in
[When the coordinator answers with a failure](#when-the-coordinator-answers-with-a-failure).
A refuse-mode `write()` whose grant request is answered with a body that
neither admits nor refuses raises `CoordinatorUnreachable` too, with its
`answered` attribute `True`, where every other cause leaves it `False`: that
coordinator is running, so the recovery below does not apply (see
[Refusing a file another agent holds](#refusing-a-file-another-agent-holds)).

A workspace whose `.coherence` a start refuses, because it is a symbolic link
or not a directory, or holds a link, FIFO, socket or device directly inside
it, is not a coordinator that cannot be started: a strict volume raises
`CoherenceDirRefused` instead, before it writes or probes anything, and no
retry and no coordinator started later clears it. A volume in degrade mode
warns once and stays detached. Fix `.coherence` first, then build a new
`CoherentVolume`; see
[`.coherence` must be a real directory](#coherence-must-be-a-real-directory).
A policy file the start cannot load, lock or write is the same kind of answer:
a strict volume raises `PolicyFileRefused` and starts no coordinator, no retry
clears it, and a volume in degrade mode warns once and stays detached.
Fix the named file, or free the disk, then build a new volume; see **Policy
files** under
[Status, track and untrack commands](#status-track-and-untrack-commands).

A commit is different, because its request may have reached the coordinator
before the answer was lost. When the CAS of `write_cas` or `write_cas_at`, the
commit of `atomic_publish` or `commit_if_basis`, or the post-edit of a plain
`write()` was sent and got no usable answer, the volume raises
`CommitUnconfirmed`: the commit may or may not have landed, so re-read before
retrying a compare-and-swap (a plain
`write()` recovers differently; see below). When the request never left,
because the connection was refused, it raises `CoordinatorUnreachable`.
A commit the coordinator answers with an HTTP `5xx` raises `CommitUnconfirmed`
too, and its message names the status. A `5xx` does not say whether the commit
ran: the coordinator answers `500` when it fails partway through a request,
which can be after the commit was recorded, and a proxy in front of a remote
coordinator can answer `502` to `504` after passing the request on. A `4xx` is
the coordinator refusing the commit, and keeps the plain `CoherenceError` it
raised before.
`CommitUnconfirmed` does not by itself mean the request was delivered: the
handoff verbs raise it even when nothing was sent, and so does a
`CoordinatedSubstrate` after its substrate write landed.

A compare-and-swap that raised `CommitUnconfirmed` wrote nothing to disk, but
its commit may be recorded. If it is, this package's coordinator refuses other
sessions' plain writes of the file with `CommitLanding` for up to 60 seconds,
but not the volume's own. So re-read the file (each member, for an
`atomic_publish`). If it returns your bytes, your commit landed. If it returns
any other bytes than exactly the bytes your change was based on, someone else
committed: merge your change into them and compare-and-swap at the version
that read returned, since a plain write would overwrite that commit when yours
never reached the coordinator. If the read is refused, or returns exactly the
bytes your change was based on, and `guards_commit_landing` is `True`, write
your bytes now with a plain `write()` from the same volume. If that `write()`
raises `CommitLanding`, another session's commit is the one still landing:
follow that error's recovery instead. If `guards_commit_landing` is not
`True`, wait about a second between reads, for up to about a minute, before
you write. The error's message gives the same rule (see
[Mixing plain and compare-and-swap writers](#mixing-plain-and-compare-and-swap-writers)).

A plain `write()` has already put its bytes on disk when its post-edit gets no
usable answer or a `5xx`. Its error says so, and says whether the coordinator
certainly did not record the write or may have. Before raising, the volume
sends one short, best-effort request to release its write grant, so peers are
not held off until the sweep takes the file back; the error says whether that
release was confirmed, and `release(path)` sends one that was not.

Re-reading does not recover such a write. While the coordinator has not
recorded it, the bytes on disk are not the content it records, so
`read_with_version()`, `read_with_version_generation()`, `swg_read`, the effect
fence and `read()` under `on_stale_read="raise"` refuse the path as a
`split_pair` every time (under the default `on_stale_read="allow"`, `read()`
returns the bytes with no signal). Write the path again, with these bytes or a
change built from them: that write records them, and if the first commit did
land after all, it commits the same content at the next version. Within a few
seconds of the volume's own last commit of the file, a versioned read can
return such bytes with the old version, so a read that returns does not show
that the commit landed.

To recover, keep in mind that a volume keeps the endpoint it attached to, so
it never finds a coordinator started after the old one went away:

- If the coordinator stalled and comes back on the same port, the next call
  goes through. A coordinator started later in its place is a new one, even
  on the same port: the volume sends it nothing (see
  [A client sends nothing to a coordinator that exited](#a-client-sends-nothing-to-a-coordinator-that-exited)).
- Otherwise build a new `CoherentVolume`. It attaches to the running
  coordinator, or starts one unless the workspace's coordinator
  [runs as a service](#running-the-coordinator-as-a-service).
- If the release was answered, the volume gave up its write grant and kept a
  read of the file at the version it held, so its next `write()` of that
  file goes through without `reacquire()`, while no other agent has written
  the file since.

A coordinator goes away when it is killed or crashes, when the session or
process hosting it exits, or after `idle_shutdown_sec` (900 s by default) with
no authenticated requests, unless it
[runs as a service](#running-the-coordinator-as-a-service). A request refused at the Host check (`403`) or for
its key (`401`), such as one from a client still holding a key a rotation
retired, does not keep it running. During a graceful stop it answers `503` for a moment before it
stops listening. A commit in that moment raises `CommitUnconfirmed`, as on any
`5xx`: re-read before retrying a compare-and-swap, and write the path again
after a plain `write()`; any other request raises
`CoordinatorFailed`, as on any `5xx` that answers a request that commits
nothing.

`agent-coherence-coordinator --prepare-for-migration` stops the coordinator
after a drain. Until the requests already under way finish, a few seconds at
most, it refuses the commit of `write_cas`, `write_cas_at`, `atomic_publish`
and `commit_if_basis` with `503` before any work runs; the error reads
`coordinator is stopping; it refused this request and recorded nothing. Retry once a coordinator serves this workspace again.`
A strict commit raises
`CommitUnconfirmed`, as on any `5xx`, but here nothing landed, and a re-read
shows the file as it was. A retry meets the same `503` until the drain ends;
then the coordinator stops and the call raises `CoordinatorUnreachable`. So do
not retry in a tight loop: wait until a coordinator serves the workspace again,
after the migration or key rotation the stop was for, then build a new
`CoherentVolume`. During the drain a plain `write()` is refused at its grant
request, with `CoordinatorFailed`, and writes nothing.
Reads, and the post-edit of a `write()` already under way, are still answered.

`on_error="degrade"` is unchanged: it warns once, counts every failure and
falls back to plain IO. The basis calls are the exception: `read_for_basis`,
`check_basis` and `commit_if_basis` raise in both modes, since a basis nobody
confirmed is never taken for unchanged, and a `commit_if_basis` whose request
may have arrived raises `CommitUnconfirmed`, as a compare-and-swap does (see
[Basis check](#basis-check)).

### When the coordinator answers with a failure

When something raises inside the coordinator while it handles a request, such
as a registry call that finds the store locked or a fault in its own code, it
answers HTTP 200 `{"ok": false, "reason": "internal: <Type>"}`. The answer
names only the exception's type, so a busy store, which clears by itself, looks
the same as a fault that repeats on every call. On a commit, the coordinator
may have recorded the commit before the error.

- **A strict read raises `CoordinatorFailed`**, a `CoherenceError` whose
  `reason` is `coordinator_failed` (import it from `ccs.core.exceptions`). That
  covers `read()`, `read_with_version()`, `read_with_version_generation()`,
  `read_for_basis()`, `reacquire()`, and the reads that `write_cas`,
  `write_cas_at` and `gate()` make. The read is not confirmed as registered. Retry it once after a few
  seconds; if it fails again, report the coordinator as failing. A
  `CoordinatedSubstrate` raises the same type from `read()`, `reacquire()` and
  the check `commit()` makes before its substrate write. `on_error="degrade"` is
  unchanged: it warns once, counts, and returns the bytes at version 0, except
  `read_for_basis()`, which raises `CoherenceError` after the warning rather
  than record a member at no version. `check_basis()` answered this way raises
  `CoordinatorFailed` in both modes: nothing was checked, so retry it once.
- **A commit raises `CommitUnconfirmed`** in both modes, because whether it
  landed is unknown. That covers the CAS of `write_cas` and `write_cas_at`, the
  batch of `atomic_publish`, the commit of `commit_if_basis`, and the post-edit
  of a plain `write()`. Re-read, and judge by the content you read back, not
  the version: `write_cas`, `write_cas_at`, `atomic_publish` and
  `commit_if_basis` write disk only after a confirmed commit, so a commit the
  coordinator recorded moves the version while the old bytes are still on
  disk. A plain `write()` has already put its bytes on disk;
  its error says so, and it first releases its grant, as it does when a commit
  gets no answer. Recover it as you would that write: re-reading does not clear
  the refusal of a path whose bytes the coordinator did not record, and writing
  the path again records them.
- **A write's grant request** (the pre-edit of `write()`) answered this way
  still raises `StaleView` and lands nothing. The `unavailable` refusal is a
  different answer, and raises `CoordinatorFailed` from a refuse-mode `write()`;
  see [Refusing a file another agent holds](#refusing-a-file-another-agent-holds).
- **A strict release of a grant an earlier `write()` left held raises
  `CoordinatorFailed`.** `write_cas`, `write_cas_at`, `atomic_publish` and
  `reacquire()` send that release before they go further (see
  [Concurrent writers](#concurrent-writers-write_cas)). Answered this way, the
  call stops there with nothing committed. The grant may still stand (the
  failure can follow a release that ran), and the volume sends the release
  again at its next fresh attempt, so retry the call
  once after a few seconds; if it fails again, report the coordinator as
  failing. `on_error="degrade"` warns once, counts, and goes on. Its
  warning says the grant may still stand and that the release is sent again at
  the next fresh attempt, not that nothing was committed. A commit of the file
  the grant holds is refused by it, and raises `CoordinatorFailed` naming the
  volume's own grant (see
  [Concurrent writers](#concurrent-writers-write_cas)); a commit of another
  file can land.

A reason without the `internal: ` prefix is not this envelope, and keeps the
error it raised before.

The same coordinator failure can arrive as an HTTP 5xx: the coordinator
answers 500 when a handler raises, and a gateway in front of a remote
coordinator answers 502, 503 or 504. A strict volume treats it as it treats
the envelope: every request that commits nothing (a read, `reacquire()`, the
grant request of `write()`, the release above, and the snapshot session
`atomic_publish` opens for two or more files) raises `CoordinatorFailed`,
whose text names the request and its status. A commit answered with a 5xx
raises `CommitUnconfirmed`, as a commit answered with the envelope does. A
`CoordinatedSubstrate` raises `CoordinatorFailed` for a 5xx on its read leg
too. `on_error="degrade"` is unchanged.

### Starting a coordinator from your own process

A host that runs the coordinator itself, rather than through a volume, starts
it with `ensure_coordinator_handle(root, config=...)` from
`ccs.adapters.claude_code.lifecycle`. It returns a `CoordinatorHandle` with the
`port`, the `binder_pid` (the pid of the process that started the coordinator,
or `None` when `.coherence/server.pid` holds no readable pid) and an `outcome`
that says what this call did:

| `outcome` | The call |
|---|---|
| `bound` | started the coordinator; `spawned_by_this_call` is true |
| `joined_same_process` | joined one this process started earlier, from another thread or an earlier call |
| `joined_other_process` | joined one another process started, including a parent process before a fork |

The call that returns decides the outcome, so when several threads race to
start one coordinator, exactly one of them is told `bound`. The handle records
the call, not whether the coordinator still runs: idle shutdown can stop a
coordinator the call started, and the next call reports `bound` again. Only a
caller told `bound` should stop the coordinator with `stop_coordinator`. It
returns `None` where `ensure_coordinator` returns `-1`; `ensure_coordinator`
still returns a bare port. Before it creates, writes, joins or probes
anything, a start checks `.coherence`: when that is a symbolic link or not a
directory, or holds a link, FIFO, socket or device directly inside it, both
calls raise `CoherenceDirRefused` and start nothing (see
[`.coherence` must be a real directory](#coherence-must-be-a-real-directory)),
and `agent-coherence-coordinator` prints its text and exits `2`. A start that
fails stops whatever it started and raises instead:
`SchemaVersionError` on a store it refuses (its `reason` says why),
`StoreHeldError` when another read-write handle (a script, or a coordinator in
another process) still has `state.db` open after
`LifecycleConfig.store_holder_wait_sec` (10 seconds by default, longer than a
closing coordinator keeps its store open: its drain, then its wait for a
handler still running, so a start right after a stop waits it out), `sqlite3.Error` on a file SQLite cannot open, `OSError` when the lock or
the bind fails or a new hook secret cannot be written, flushed to disk or closed, `ValueError` on a `bind_host` it refuses, or one beyond loopback
[without `tls`](#a-coordinator-that-serves-https), `TlsConfigError` on a certificate or key it cannot serve with, `RuntimeError`
when it cannot read the hook secret or start a thread, and
`BackendBindRefused` when it cannot serve from the store its environment
selects (see [When a start is refused](#when-a-start-is-refused)). A `KeyboardInterrupt` or
`SystemExit` during a start gets the same cleanup and then propagates. On a
held store a strict `CoherentVolume` raises the `StoreHeldError`, a degrade one
warns once and stays detached, the `stale-write-guard-fs` server does not
start, and `agent-coherence-coordinator` prints one line and exits `2`, or `3`
with `--serve`. To ask
before a start migrates the store, call
[`check_store`](#checking-a-store-before-a-coordinator-starts) first.

### Running the coordinator as a service

`agent-coherence-coordinator --serve --root <workspace>` runs the workspace's
coordinator in the foreground, for a service manager such as systemd or a
container. It listens on `127.0.0.1` only and has no idle stop, so it runs until it
is stopped. `SIGTERM`, `SIGINT` and `--prepare-for-migration` each stop it cleanly:
it finishes the requests in progress and closes the store. It logs to stderr and
prints `port=N` on stdout, unless `--quiet` is given.

**No client starts a coordinator in a served workspace.** Without that rule, a client
that comes while the service restarts would start a coordinator in its own process
and hold the workspace, and the service could not come back until that process ends.
So `--serve` writes `.coherence/service`, and while that file is there:

- a client joins the running service as it would any coordinator;
- while the service is down, a strict `CoherentVolume` and a
  `SubstrateCoordinatorSession` raise `CoordinatorUnreachable`, a volume with
  `on_error="degrade"` warns and works without a coordinator, the MCP server and
  `agent-coherence-coordinator` exit `2`, and `ensure_coordinator` returns `-1`. None
  of them writes a policy file.

The file stays when the service stops. To go back to coordinators that clients start,
stop and disable the service, then delete the file. The plugin's Node coordinator does
not read it, so do not use that one in a served workspace.

| Exit code of `--serve` | Meaning |
|---|---|
| `0` | It was asked to stop. |
| `1` | The start failed for a reason not listed here; the line on stderr names it. |
| `2` | The start was refused, and a new start does not help until something is changed: a usage error, a missing workspace or one this user may not enter, a link inside `.coherence`, state this user cannot use, a store this release cannot open, a Postgres setting or store the start refuses. |
| `3` | Not now: another coordinator serves the workspace, another program holds its store, the disk is mounted read-only, or the Postgres store cannot be reached or does not let the coordinator log in. A wrong password, database or host name gives this code too. |

A volume attached to the service does not attach again after the service restarts: its
calls raise `CoordinatorUnreachable`, as after any coordinator exit. Build a new
`CoherentVolume`.

#### Set up a systemd service

The service, the programs that use the coordinator and every `agent-coherence-*`
command on the workspace **must run as one user**, and that user should own the
workspace. Each start sets `.coherence` to mode `0700`, so another user cannot be a
client. Never run these commands as root: a start or a key rotation as root leaves
files the service cannot open.

Install the package where that user can read it, outside `/tmp`, for example in a
virtual environment under `/opt`. With a user `agents` and a workspace `/srv/agents`:

```bash
sudo useradd --system agents
sudo install -d -o agents -m 0750 /srv/agents
sudo install -d -o agents -m 0700 /srv/agents/.coherence
```

Write the policy before the first start, because no client adds its globs to a served
workspace. A volume is refused unless each of its `managed` globs is in both files,
written the same way. A `SubstrateCoordinatorSession` is not refused: a key that none of
the globs match gets no deny before a stale write. The MCP server's default is `**`:

```bash
printf -- '- "**"\n' | sudo -u agents tee /srv/agents/.coherence/tracked.yaml
printf -- '- "**"\n' | sudo -u agents tee /srv/agents/.coherence/strict_mode.yaml
```

Print the unit, install it and start it. `--print-unit` only prints: it names this
workspace, this Python and the user you give, and exits `2` with the reason when no
unit can serve them.

```bash
/opt/agents/bin/agent-coherence-coordinator --root /srv/agents --print-unit agents \
  | sudo tee /etc/systemd/system/agent-coherence-coordinator.service
sudo systemctl daemon-reload
sudo systemctl enable --now agent-coherence-coordinator
```

`systemctl start` returns once the coordinator answers. The unit restarts it after a
crash and after exit code `3`, every 5 seconds without a limit, and not after `0` or
`2`. It gives the process no privileges, a read-only file system apart from
`.coherence`, a private `/tmp`, and no network but loopback. A kernel that cannot
filter a service's network, as in some containers, ignores the last one, and systemd
says so in the journal. If the workspace or the Python environment is under `/home`,
`/root` or `/run/user`, home directories stay readable. Print the unit again after
moving either one.

- **To add a glob later,** put it in both policy files, then restart the service, or
  keep it running and give it the glob: `sudo -u agents
  /opt/agents/bin/agent-coherence-track --root /srv/agents 'docs/**'`.
- **With the state in Postgres,** put the `CCS_REGISTRY_*` variables in a drop-in
  (`sudo systemctl edit agent-coherence-coordinator`) with `Environment=` lines, and
  the password in a file that user owns, mode `0600` (see
  [Selecting Postgres](#selecting-postgres)). For a store on another host add its
  address with `IPAddressAllow=`, and `RestrictAddressFamilies=AF_INET6` if it is an
  IPv6 one. If the URL names the host and this machine asks a DNS server that is not on
  loopback, allow that server's address as well, or put the store's address in the URL
  with `hostaddr=`.
- **Install git,** and let the service's user own the repository when the workspace is
  one. Every sweep asks git which tracked files changed outside the coordinator.
  Without git, or in a repository another user owns, that fails and logs a traceback
  each time, every 5 seconds.
- **To upgrade,** stop the service, upgrade the package, start the service. Anything
  attached to the old one has to attach again.

`agent-coherence-status` exits `0` whether or not a coordinator runs, and
`agent-coherence-coordinator` can start one, so neither is a health check. Use
`systemctl is-active`.

### Rotating the workspace key

Every request to the workspace's coordinator carries the key in
`.coherence/hook.secret`, and a coordinator reads that key once, when it
starts. To retire a key that may have leaked, or that a person or program
should no longer hold, stop the coordinator, rotate, and start one again (a
[service](#running-the-coordinator-as-a-service) with `systemctl start`). Run both
commands as the workspace's user, and outside a git repository give each
`--root <workspace>`:

```bash
agent-coherence-coordinator --prepare-for-migration
agent-coherence-coordinator --rotate-secret
```

```text
rotate-secret: wrote a new key to /work/repo/.coherence/hook.secret; the next coordinator to start accepts only the new key (the next Claude Code session starts one, or run agent-coherence-coordinator)
```

The next coordinator to start reads the new key and answers the old one with
`401`. `--quiet` prints nothing on success. A host calls the same operation
from Python:

```python
from ccs.adapters.claude_code.secret_rotation import rotate_secret
from ccs.core.exceptions import SecretRotationRefused, SecretRotationUnconfirmed

try:
    rotate_secret(root)
except SecretRotationRefused as refused:  # the old key is still in place
    print(refused.cause, refused.detail)
except SecretRotationUnconfirmed as unconfirmed:  # the new key is in place
    print(unconfirmed.detail)
```

`rotate_secret` writes a new random key at mode `0600` through a private
temporary file and a rename, and empties `server.pid`. It never stops,
restarts or signals a coordinator. It returns `None` once the key is
replaced. `SecretRotationRefused` leaves the old key in place:

| `SecretRotationRefused.cause` | When |
|---|---|
| `coordinator_running` | a Python coordinator serves the workspace: in this process (stop it with `stop_coordinator(root)`), in a detached worker (`--prepare-for-migration`, once `ps -p <pid> -o command=` shows `-m ccs.cli.coherence_coordinator`), or in another program (close it). Also when a process holds the writer lock of `state.db` though `server.pid` names no coordinator |
| `node_coordinator_running` | the Claude Code plugin's Node coordinator serves it, or wrote `server.pid` while the rotation held the lock: once `ps -p <pid> -o command=` shows its `coordinator.js`, stop it with `kill <pid>` |
| `no_workspace_state` | the workspace has no `.coherence`: no coordinator has served it, and its first start writes a key |
| `workspace_lock_unavailable` | the workspace lock could not be taken; `server.pid` was replaced while the rotation locked it or wrote the new key; `server.pid` was emptied, or written with lines that do not name the plugin's Node coordinator, while the rotation held the lock; or a check under the lock could not tell whether a coordinator serves |
| `unsupported_platform` | the platform has no `flock`, so the rotation cannot keep a coordinator from starting while it writes |

For a serving coordinator, `detail` names the step that stops it, with its
pid where `server.pid` gives one; branch on `cause`, never on the text. A
`.coherence` that is a link or not a directory, or that holds a link, FIFO,
socket or device, raises `CoherenceDirRefused`, and a failed write raises
`OSError` with the old key still in place. Once the new key is renamed into
place the rotation has happened. After that, a failed directory sync or a
failed close of `server.pid` is logged as a warning, not raised. A
`server.pid` replaced or removed while the rotation runs no longer excludes
a start, so a coordinator could lock the new file and read the old key. A
coordinator that runs without the lock, as the plugin's Node coordinator can,
writes its lines into the very file the rotation locked and emptied. So on
each side of the rename the rotation checks that `server.pid` is still that
file and still empty. Before the rename it refuses with the old key in
place: with `node_coordinator_running` when the lines name the plugin's Node
coordinator, otherwise with `workspace_lock_unavailable`, as it does when it
cannot read the file. After the rename it raises `SecretRotationUnconfirmed`
with the new key in place, also when it cannot read the file, since a
coordinator that started meanwhile may still accept the old key: stop every
coordinator for the workspace, then start one. `SecretRotationUnconfirmed`
is not a `SecretRotationRefused`, and it carries `detail` but no `cause`.
Before it empties `server.pid`, the rotation reads it again: lines a
coordinator without the lock published since the rotation checked that no
coordinator serves make it refuse rather than be erased, and an already empty
file is left alone, so the checks around the rename still see a later write.
Two writes by such a coordinator are not seen: one that lands between that read and the emptying of lines a stopped
coordinator left, and one made only after the check that follows the
rename.

Code of yours that runs during a rotation can still raise out of it, before
or after the rename: a signal handler (the one that raises
`KeyboardInterrupt` among them), an audit hook, or your logging setup (a
filter, a handler or a record factory) while the rotation logs a warning. So
can a `MemoryError` or `RecursionError`. Once the rotation has opened
`server.pid`, the warning about a failed close of it comes last, so an
exception raised from it replaces the one the rotation was raising,
`SecretRotationRefused` and `SecretRotationUnconfirmed` included. A `None`
return or `SecretRotationUnconfirmed` says the key was replaced, and
`SecretRotationRefused` or `CoherenceDirRefused` says it was not; any other
exception says neither. After one, stop every coordinator for the workspace
and rotate again.

`agent-coherence-coordinator --rotate-secret` prints the refusal, or that it
could not confirm the rotation, on one line and exits `2`; outside a git
repository it exits `1`. Neither the command nor
the function prints, logs or raises a key.

The Claude Code hooks read the key on every call and the console scripts on
every run, so they use the new key at once. A `CoherentVolume`, the MCP server
and a substrate session read it when they attach: reopen them after the
restart. A backup of `.coherence` holds the key it was taken with, so restoring
one brings that key back; rotate again after the restore. See
[security.md](security.md#who-the-coordinator-can-tell-apart) for the plugin's
coordinator off macOS, which can run without the workspace lock even where
`perl` or `flock(1)` is installed.

### `.coherence` must be a real directory

A coordinator keeps its state in `<root>/.coherence/`: the store
(`state.db`), the workspace's secret (`hook.secret`), `server.pid`, the policy
files and the rest. A repository can commit `.coherence`, or any file in it,
as a symbolic link, and an archive can carry one too. A start that followed
such a link would write its state where the link points, take the bytes of
the file a linked `hook.secret` names as the workspace's secret, join whatever
coordinator a linked `server.pid` names, or block on a link to a FIFO. So
every start checks `.coherence` first, before it creates, writes, joins or
probes anything:

- `.coherence` must be absent, and a start then creates it, or a real
  directory. A directory mounted at `.coherence`, such as another disk or a
  container volume, is a real directory.
- No entry directly inside it may be a symbolic link, whatever its name, even
  a link that points nowhere.
- No entry directly inside it may be a FIFO, socket or device. No coordinator
  creates one, and opening one can block a start.

Regular files, subdirectories and hard links pass. The check only looks: it
opens no file, follows no link and runs no git command, so a refused start
leaves `.coherence`, and everything a link in it names, as they were.

| Surface | On a refused workspace |
|---|---|
| `ensure_coordinator_handle`, `ensure_coordinator` | raise `CoherenceDirRefused` |
| strict `CoherentVolume`, `CoordinatedSubstrate` | raise `CoherenceDirRefused` before they write their policy files or look for a running coordinator |
| `CoherentVolume(on_error="degrade")` | warns once with the same text, its control characters escaped, and `This volume stays detached: build a new one once .coherence is fixed.` |
| the [`stale-write-guard-fs`](#stale-write-guard-fs-mcp-server) MCP server | prints the text on one line and exits `2` before it starts a coordinator or serves |
| `agent-coherence-coordinator` | prints the text on one line and exits `2` before it probes a port or starts a worker, and so does `--prepare-for-migration` |
| `agent-coherence-coordinator --check-store` | answers `coherence_dir_refused`, exit `17` (see [Checking a store](#checking-a-store-before-a-coordinator-starts)) |
| `agent-coherence-workspace` | exits `2`; under `--json` the envelope's `reason` is `coherence_dir_refused` |
| the Claude Code plugin's Node coordinator | refuses the same workspaces in plugin releases after 0.6.0, except that it does not read `.coherence/effect-reconciler.json`, so a reconciler file it cannot read does not stop it (see [Naming a reconciler](#naming-a-reconciler)) |

The commands and hooks that talk to a coordinator already running
(`agent-coherence-status`, `-track`, `-untrack`, the handoff commands and the
Claude Code hook client) start nothing and do not run this check. They refuse
a `.coherence` that is a link before they read `hook.secret` or connect, read
`hook.secret` and `server.pid` without following a link, and never send the
bytes of a file a linked `hook.secret` names as the secret, nor send it to the
port a linked `server.pid` names: they answer as they do when no coordinator
runs, and the commands print why.

The text names the path and the way out. For a linked `hook.secret`, a start
prints:

```text
agent-coherence-coordinator: refusing /work/repo/.coherence/hook.secret: it is a symlink, and .coherence must be a real directory with no link directly inside it. Replace the link with a copy of the file it names, or mount a directory at /work/repo/.coherence.
```

When several entries break the same rule, it names the first in sorted order
and counts the rest. `CoherenceDirRefused` is a `CoherenceError` (import both
from `ccs.core.exceptions`) whose `reason` is `coherence_dir_refused`. Its
`kind` says which rule refused the workspace: `coherence_link`,
`coherence_not_a_directory`, `coherence_special_entry` or
`effect_reconciler_invalid` (a reconciler file a start cannot read; see
[Naming a reconciler](#naming-a-reconciler)), collected in
`COHERENCE_DIR_REFUSAL_KINDS`. Its `path` is the path it refused. It is not a
`CoordinatorUnreachable`: no retry, and no coordinator started later, clears
it. Branch on `reason` and `kind`, not on the text. A host that writes into
`.coherence` itself before it starts a coordinator can run the same check
first: `check_coherence_dir(root)` from `ccs.adapters.claude_code.state_dir`
raises the same refusal and changes nothing.

To fix a refused workspace:

- To keep the state on another disk, mount a directory at `.coherence` instead
  of linking it.
- Otherwise replace each link with a copy of the file it names, or replace a
  linked `.coherence` with a real directory and copy in the files you want to
  keep. Move `state.db` together with its `-wal` and `-shm` files: moving
  `state.db` alone can lose its latest changes without a word.
- Move aside a `.coherence` that is not a directory; the next start creates a
  real one.
- Remove a FIFO, socket or device.
- An editor's lock link counts too: Emacs leaves a dangling `.#name` link
  beside a file it edits, and after a crash; close the editor or delete the
  lock, then start again.

Do this with no coordinator running for the workspace. One that an earlier
release started through a link keeps running: stop it before you upgrade, or
end it afterwards with `SIGTERM` (its process id is the first line of
`.coherence/server.pid`). Then start again. A volume that was refused stays
detached, so build a new one, and restart an MCP server.

The check does not cover the following; see
[A repository you clone](security.md#a-repository-you-clone) for the threat it
answers.

- A link above `.coherence`. The workspace root, or a directory above it, can
  be a link (on macOS, `/tmp` is one); only `.coherence` and the entries
  directly inside it are checked.
- Anything inside a subdirectory of `.coherence`.
- A link made after the check, while the coordinator runs. The coordinator
  opens its policy files and `audit.log` without following a link, and clients
  read `hook.secret` the same way.

A Kubernetes secret or configMap volume mounted at `.coherence` is refused:
such a volume is built from links (`..data` and one link per key). Mount a
plain volume there instead.

### A client sends nothing to a coordinator that exited

A client finds the coordinator through the port in `.coherence/server.pid` and
sends the workspace secret with every request. A coordinator that exits without
a stop (killed, crashed, or the machine rebooted) leaves its pid file behind,
and once its port is free any local process can bind it. So before each
request this package's local clients (the hook client, `CoherentVolume`, the MCP
server, a substrate session and the console scripts) check that `server.pid`
still names the coordinator they resolved, and that this coordinator still
holds the workspace lock, the `flock` every Python coordinator holds on
`server.pid` ([#503](https://github.com/Cohexa-ai/agent-coherence/issues/503)):

| What `server.pid` shows | What the client does |
|---|---|
| The same pid and port, and the lock is held | sends the request |
| The same pid and port, and the lock is free | sends nothing and raises `CoordinatorDeparted`, a `CoordinatorUnavailable` with `never_sent` true (for a `backend=node` file, only once its pid no longer runs) |
| Another pid or port, or no port (a stop has begun) | sends nothing, the same way: a coordinator started later on the same port is a new one |
| No file, or a file it cannot read | sends the request: it cannot tell, so an attached client keeps working (for a `backend=node` file, only while its pid runs) |
| A link, or anything but a pid file (a directory, a file over 4096 bytes) | sends nothing |

The plugin's Node coordinator writes `backend=node` in its pid file and can
run without the lock where it cannot take one (off macOS, when neither `perl`
nor `flock(1)` takes it for it, or on a file system that refuses it); for that
file the client checks that the pid still runs, also
once the coordinator has removed the file at its stop. Where `fcntl` does not
exist the lock cannot be probed, and the request goes.

The hook client reads `server.pid` afresh for each hook event. In a workspace
that turned on
[its refusal of held strict files](#refusing-a-held-strict-file-in-claude-code-sessions),
its `pre-edit` of a strict path reads the file this way before anything is
sent: no file, or one with no port line, which a clean stop leaves, admits the
edit as before, because no coordinator is known that could hold the file; a
coordinator shown gone (the lock free, for a `backend=node` file only once its
pid no longer runs), a file it cannot read, and a link or anything but a pid
file deny the edit. Every other hook event, and that edit with the refusal
off, sends nothing and prints `{}` in all of these cases, as before. With the
refusal off, a coordinator that exits after this check, while a `pre-edit` is
under way, leaves that edit with the could-not-verify advisory instead (see
[When a Claude Code edit gets no answer](#when-a-claude-code-edit-gets-no-answer)).

A strict `CoherentVolume` raises the refusal as `CoordinatorUnreachable`, or as
`CommitUnconfirmed` from a handoff verb; a degrade volume warns and counts a
degradation. A substrate session raises `CoordinatorUnreachable`, or
`CommitUnconfirmed` once its substrate write has landed. The volume or session
keeps the endpoint it attached to, so its later requests are refused for as
long as `server.pid` shows that coordinator gone or replaced: build a new one to
reach a coordinator started since. A strict volume's `close()` logs the write
grants it could not give back and returns, as when nothing listens on the port;
a coordinator started since keeps those grants until its sweep.

The same check keeps a start from taking a process on a dead coordinator's
port for a running coordinator. `connect_or_spawn`, a `CoherentVolume`, a
substrate session and `agent-coherence-coordinator` start a coordinator
instead (a volume and a session write their policy first), unless the workspace's
coordinator [runs as a service](#running-the-coordinator-as-a-service), and a start that
loses the workspace lock never joins a binder whose pid no longer runs
([#428](https://github.com/Cohexa-ai/agent-coherence/issues/428)).

The check is not proof of the secret, and it cannot see every case (the same
list is in [A process on the coordinator's port](security.md#who-the-coordinator-can-tell-apart)):

- A coordinator that dies between the check and the send can still lose that
  one request to a new listener.
- A start that has taken the workspace lock but not yet emptied a dead
  coordinator's lines makes those lines read as running for that moment.
- A coordinator restarted in the same process that gets the same port back
  reads as the one the client resolved.
- A Node coordinator's pid, once another process carries it, reads as that
  coordinator. A Node coordinator running without the lock whose pid does not
  exist where the client runs (another PID namespace) reads as exited, so
  clients refuse it and a start runs its own.
- A start that loses the workspace lock to a coordinator in another PID
  namespace that shares the workspace does not join it through the pid file;
  clients still reach it through its port while it holds the lock.

A remote coordinator has no pid file on this host and no such check; reach it
over verified TLS.

### When a Claude Code edit gets no answer

A Claude Code hook never blocks a tool call because the coordinator failed. On
a failure the hook client prints `{}`, and Claude Code goes on as if no hook
had run. A `pre-edit`, from an Edit or a Write, says more in one case: when it
was sent to a running coordinator (one that holds the workspace lock; see
[A client sends nothing to a coordinator that exited](#a-client-sends-nothing-to-a-coordinator-that-exited))
and no decision came back. Then the client prints the could-not-verify
advisory, as added context only:

```json
{"hookSpecificOutput": {"hookEventName": "PreToolUse", "additionalContext": "\u26a0 Coherence could not verify this file's freshness \u2014 the coordinator staleness check timed out under load. Proceeding WITHOUT a stale-read guarantee: if this file is shared with other agents or sessions, re-read it before relying on its contents."}}
```

The edit goes ahead. The answer carries no `permissionDecision`, so Claude
Code asks about the edit exactly as it would if the hook had not answered, and
the model is told the check did not run, in the words a hook uses when its
check times out (see [When the registry is busy](#when-the-registry-is-busy)).

| What happened to the `pre-edit` | What the hook prints |
|---|---|
| The coordinator answered with a JSON object, a refusal included | that answer, as before |
| The coordinator answered `200` with its failure envelope, `{"ok": false, "reason": "internal: <type>"}`: its handler raised before deciding, as when its store stayed locked past its wait | the advisory |
| HTTP `5xx`: every handler busy, a failure inside the coordinator (`500`), a coordinator stopping, or draining before it stops (`503`) | the advisory |
| The connection was reset or closed early, the answer was cut short, no answer came within the client's timeout, or the coordinator never accepted the connection | the advisory |
| Nothing listens on the port (the connection is refused) | `{}` |
| No coordinator is known, or one is shown gone, before anything is sent | `{}` |
| HTTP `4xx`, or a redirect | `{}` |
| An empty or non-JSON `2xx` answer | `{}` |
| The caller principal is refused and recovery cannot cure it | `{}`, with the stderr line it always wrote |

- The advisory says the check "timed out under load" whichever of these
  failures it reports: a `500`, a failure envelope, a reset and a stopping
  coordinator get the same words.
- A coordinator that exits while the request is under way gives the advisory,
  even when it stops cleanly: the check before the send cannot see an exit
  that comes after it.
- The client waits up to 6 seconds for each request. Until a claim of the
  session's caller principal is confirmed, a hook sends two, the claim and then
  its own request, and against a coordinator that accepts connections and
  never answers no claim is ever confirmed. So there every edit costs up to 12
  seconds, and Claude Code's timeout for the hook must be longer than that for
  the advisory to reach the model. A hook that Claude Code stops first shows
  the model nothing.
- Nothing is retried
  ([#414](https://github.com/Cohexa-ai/agent-coherence/issues/414)).
- Every other hook event (Read, Bash, Grep, the edit's PostToolUse, session
  start and stop) still prints `{}` on all of these failures, and so does the
  plugin's Node hook client for an edit
  ([#223](https://github.com/Cohexa-ai/agent-coherence/issues/223)).
- With the
  [refusal of held strict files](#refusing-a-held-strict-file-in-claude-code-sessions)
  on, the edit of a strict path keeps its own answers: any failure after a
  coordinator is known denies it with the unavailable deny.

### Atomic multi-file publish: `atomic_publish` (v0.12.0+)

`write_cas_at` lands one file. When an agent edits a *set* of files that must stay
consistent — a plan and its manifest, a config split across files —
`atomic_publish` lands them **all-or-nothing**:

```python
versions = vol.atomic_publish([
    ("proj/plan.md",     plan_version,     new_plan_bytes),
    ("proj/manifest.md", manifest_version, new_manifest_bytes),
])   # -> {"proj/plan.md": 2, "proj/manifest.md": 3}
```

Each member commits only if it is still at the `expected_version` you pass; if
every member matches, the batch **commits at the coordinator as one unit** and
every file is then materialized, and if any member moved, the **whole** publish is
held (`StaleView` / `CasVersionConflict`) with **nothing committed and no file
written** — a torn *commit* is never a reachable state. A single-member call takes
the direct CAS path; a multi-member call opens a
[snapshot session](#multi-artifact-snapshot-sessions) so the versions it checks
are captured at one point (no member read across a peer commit), which adds a
small capture→commit window — a peer winning it holds the publish rather than
tearing it. Recover the same way as a denied write: `reacquire()`, re-read the
fresh versions, and re-publish from them. A single-member publish accepts
arbitrary bytes; a multi-member publish requires UTF-8 text content, and so does
one new file.

**To create files in a batch, name each at version 0,** which means that the file
must not exist yet:

```python
vol.atomic_publish([
    ("proj/plan.md",     0, plan_bytes),
    ("proj/manifest.md", 0, manifest_bytes),
])   # -> {"proj/plan.md": 2, "proj/manifest.md": 2}
```

The batch lands only if none of these files is on your disk, the coordinator
tracks each path, and it has no content recorded for them when it commits the
batch. Otherwise nothing is published, and `CasVersionConflict` says why in
`reason`; a file another agent records between the check and the commit raises
`StaleView` instead. A batch that also makes a file of a folder above one of its
files is a `ValueError`.

| `reason` | What it means | What to do |
|---|---|---|
| `new_file_on_disk` | the file is on your disk | read it, and name the version that returns |
| `new_file_recorded` | the coordinator has content for it, and your disk did not have the file: it was deleted, another agent is making it, or an earlier publish landed without an answer | look for the file again. If it is on disk now, read it, make your change on that, and name the version that returns. Only if it is still missing and you still want it, `write()` it, read it, then publish at the version that returns |
| `new_file_untracked` | the coordinator does not track the path | have it [tracked](#status-track-and-untrack-commands) and publish the batch again, still at version 0, or leave it out |
| `new_file_unchecked` | the coordinator is of an earlier release and cannot say whether the file is new | upgrade it, or `write()` each file by itself |

Version 1 does not say that a file is new, because a file read once is at version 1
as well. A coordinator that needs a [number](#the-number-a-commit-names) with each
commit refuses such a batch; any other takes it, as before. A read of a file the
coordinator does not track also answers version 0. A publish of that one file is
committed as before, and a larger batch with it is refused. "New" is judged by your
own disk and by the coordinator's record: a file that only another client's disk has
is not seen after a store was put back from before it was recorded.

The Claude Code plugin's Node coordinator has no snapshot sessions: it answers the
`/session/begin` of a multi-member publish, or of one new file, with `404`, and the
publish raises `CoherenceError` naming that route under either `on_error`, with
nothing committed and no file written. A retry gets the same answer; a publish of
one file you have read lands there (see
[A volume on the Node coordinator](#a-volume-on-the-node-coordinator)).

The all-or-nothing guarantee is at the **coordinator commit**. Disk materialization
runs after it and is best-effort: every file is staged to a temp then renamed, so a
disk fault fails before any rename (disk stays uniformly old) and a rename failing
partway raises a typed `PublishMaterializationError` naming exactly which files
landed — never a bare error implying nothing published. A crash between renames can
still tear the on-disk set (no POSIX multi-file atomic rename exists); on that error
the coordinator is ahead of disk, so write each file that didn't land again with
`write()`, using the bytes you published (until then, `read_with_version` refuses
that file, because the bytes on disk are not what the coordinator recorded). Don't
retry the publish — it would version-mismatch. Run it:
`python -m examples.atomic_publish.main` (offline, deterministic, no keys), or add
`--baseline` to see the file-by-file torn pair it prevents.

**Volume-mediated writers only.** The staleness `atomic_publish` detects is
*version* drift, and only writes routed through a volume advance versions. An edit
that bypasses the volume — a human in an editor, a formatter, a script writing a
member directly — advances nothing, so a multi-file publish cannot see it: the
batch still commits and the out-of-band edit is silently overwritten. (A
single-file publish takes the direct CAS path, whose content-checked comparand
read fails closed on such an edit, as does plain `write()` — see
[Foreign-edit guards](#foreign-edit-guards).) Use `atomic_publish` only for file
sets whose every contending writer goes through a volume; for files that humans
or out-of-band tools also edit, use `write()` — its foreign-edit guard covers
exactly that case.

### Foreign-edit guards

Files also change *outside* the fleet — a human edit, a formatter, a regenerating
script. The volume checks a content hash at both boundaries:

- **Write boundary (on by default).** If a managed file's on-disk bytes changed
  out-of-band since this volume last read or wrote them, `write()` raises
  `StaleView` instead of clobbering the foreign edit. Recover with `reacquire()`:
  fresh read → re-derive → re-write. A file that the process may not read cannot
  be checked: `write()` replaces it without `StaleView` even if it changed, while
  `write_cas()` and `write_cas_at()` raise `PermissionError`.
- **Read boundary (opt-in).** With `on_stale_read="raise"`, re-reading a managed
  file whose bytes changed out-of-band raises `StaleView` instead of returning
  bytes the rest of your state wasn't computed from. In strict mode the
  coordinator enforces the same check server-side.

A volume does not deny its own just-written bytes once their commit is
recorded: the benign window between a commit and its disk write is recognized
and suppressed. Bytes whose commit did not reach the coordinator are refused
like any bytes it has not recorded, until a `write()` records them (see
[When the coordinator does not answer](#when-the-coordinator-does-not-answer)).

Whatever `on_stale_read` says, the versioned reads (`read_with_version()`,
`read_with_version_generation()` and the MCP `swg_read`) refuse a managed file
whose bytes are not the coordinator's content at the version it reports,
outside that same window. They raise `StaleView` whose `reason` is
`split_pair`, so a caller can tell this refusal from every other stale view by
value; `swg_read` answers it as a `stale_view` deny. With
`on_stale_read="raise"`, `read()` raises the same refusal for the same answer,
and `gate()` and `swg_gate`, which read the file, hold it as `split_pair` (see
[Hold reasons](#hold-reasons--the-published-vocabulary)).

A refusal from another session's commit still reaching disk clears on its own:
read again, retrying for up to about a minute, with no `reacquire()`, which drops
every hold and can return the old content. Once the commit has landed, `read()`
can be refused with another message, because this volume's view is no longer
current: then call `reacquire()` and read again. Until that commit lands, or the
minute passes, a plain `write()` of the file raises `CommitLanding`; a
coordinator without that refusal admits the write, and the commit overwrites
it when it lands. A refusal that outlasts the minute can be another session's
open edit, whose bytes reach disk before its commit, and a `write()` takes the
file from it. Call `reacquire()`, which gives back this volume's own holds, then
run `agent-coherence-status --root ROOT`, with `ROOT` this volume's root (for a
`remote_endpoint` volume, run it where its coordinator runs, with that
coordinator's root). It may list the file in another spelling that opens it,
under the path a link leads to, or with the middle of a long path cut out. While
it shows a session holding the file `EXCLUSIVE` or `MODIFIED`, or does not list
the file, which means it cannot tell, wait and read again, and report it after 30
minutes. Otherwise the bytes on disk were never recorded: `write()` the bytes
`reacquire()` returned, or your merge of them, to record them, then read again (see
[Mixing plain and compare-and-swap writers](#mixing-plain-and-compare-and-swap-writers)).

These guards are **content-hash checks at the volume boundary** — best-effort
point-in-time detection, not filesystem interception. An edit that bypasses the
volume is caught at the *next* volume read or write of that file, not blocked as
it happens.

They cover `read()` and `write()`. The CAS paths check *versions* instead:
`write_cas` / `write_cas_at` still fail closed on a foreign edit (their
content-checked comparand read wedges rather than clobbering), but a multi-file
`atomic_publish` **does not check disk content at all** — see the scope note in
[Atomic multi-file publish](#atomic-multi-file-publish-atomic_publish-v0120).

### The `open()` shim (demo-grade)

For code you'd rather not rewrite, `coherent_workspace()` / `install()` patch
`open()` and `pathlib` so managed-path opens route through the volume unchanged.
It covers text and binary read/write via `open()`/`pathlib` — not raw `os.open`,
subprocess redirection, `mmap`, or append/update modes, which delegate to the
original `open()` unchanged. The explicit
`read`/`write`/`reacquire`/`write_cas`/`release`/`close` API is the supported
contract; the shim is a convenience.

Leaving the outermost `coherent_workspace()` block closes its volume, and a
nested block closes nothing; `uninstall()` restores `open()` and then closes the
volume `install()` returned. So the files the shim wrote are given back as the
block ends, and the volume raises if used afterwards; see
[Letting go: `release()` and `close()`](#letting-go-release-and-close). When the
block's body raised, a close that fails is logged and the body's error
propagates. With `uninstall()` in a `finally:`, a failed close replaces the
body's error instead, so prefer the block. A file opened for writing through the shim
commits when it is closed, so close it inside the block: one still open when the
volume closes is named in a warning, and closing it afterwards raises and writes
nothing. Closing the volume `install()` returned, with its `close()` or a `with`
block, ends it but leaves the shim installed: managed opens, `install()` and
`coherent_workspace()` then raise until `uninstall()` removes the shim.

Run the demo: `python -m examples.coherent_volume.main` (offline, deterministic,
no keys) — it reproduces the silent lost update, then prevents it.

### Worktrees and the workspace boundary

`CoherentVolume` coordinates by *path under one `workspace_root`*. Two git
worktrees of the same repo are separate directory trees, so `plans/plan.md` in
worktree A and `plans/plan.md` in worktree B are **different physical artifacts** to
the volume — a write in one does not invalidate the other unless both processes route
through the *same* shared workspace root. To make per-worktree sessions coordinate,
point every volume at one common root (for example the primary checkout). The Claude
Code plugin does this for you: it resolves the parent repo via
`git rev-parse --git-common-dir` so sessions in sibling worktrees share one
coordinator (`src/ccs/adapters/claude_code/resolver.py`). With one common root
above the worktrees, the Python coordinator's
[foreign-write detection](#foreign-write-detection--who-wrote-this-behind-my-back)
does not watch the files inside them yet ([#241](https://github.com/Cohexa-ai/agent-coherence/issues/241)).

### One file, many spellings

A macOS disk opens `PLAN.MD` and `plan.md`, or a composed and a decomposed `é`,
as one file. This package's coordinator newer than 0.15.0 treats every spelling
the workspace disk opens as one file, plus its `./` and `//` variants, as that
one file ([#506](https://github.com/Cohexa-ai/agent-coherence/issues/506)): the
same holder, the same refusal, the same strict-mode rule and the same version,
for Claude Code hook sessions, `CoherentVolume`, snapshot sessions, handoffs,
workspace checkpoints and the effect fence. A `tracked.yaml`, `ignored.yaml` or
`strict_mode.yaml` pattern, and so a volume's `managed` glob, matches every
spelling of the files it names. On a disk that folds nothing, such as a typical
Linux disk, names that differ only by case or accent form stay separate files:
only `./` segments and repeated `/` are tidied, and a pattern that matched a
name before still matches it. There is no flag. The Claude Code plugin's Node
coordinator does the same in plugin releases after 0.6.0.

**How the coordinator learns the disk.** Once per start, while it holds the
store's single-writer lock and before it answers any request, the coordinator
creates a few probe files under `.coherence`, looks each one up under another
spelling, and removes them. It creates nothing anywhere else, and no hook
creates a file to find out. The answers give the profile it keys file names by,
which `/status` reports as `fold_profile` in every view and in a degraded
answer:

| `fold_profile` | The disk | One file is |
|---|---|---|
| `caseless` | case-insensitive APFS, the macOS default | every spelling that differs by case or accent form |
| `nfd` | case-sensitive APFS | every spelling that differs by accent form |
| `none` | a disk that folds nothing, such as a typical Linux disk | one spelling, tidied |
| `cannot_tell` | a disk the probe could not classify | one spelling, tidied, as for `none` |

Beside it, `fold_table_unicode` is the Unicode version of the fold table that
both coordinators and this package's clients fold by, `17.0.0`. The start logs
one line naming the profile, or why it could not tell.
A disk the start probe cannot classify folds nothing: HFS+, exFAT and FAT
answer with no profile the probe knows, and so does a `.coherence` on another
device than the workspace, or a probe step that fails. A coordinator that runs
without its single-writer lock folds nothing and merges nothing, and reports
`cannot_tell`: that is a start where `flock` does not exist or does not work
(see **One writer per store** under [Durability](#durability)).

**What a request gets.** A new record takes the disk's own spelling when the
file exists: where `data/x.txt` exists on a `caseless` disk, a first edit of
`DATA/X.TXT` is listed in `/status` as `data/x.txt`. Every answer repeats the
path exactly as the request sent it. On such a disk a Grep of `DATA/` also
reaches the tracked files under `data/`. Two spellings of one file in one request are handled as
one name sent twice: `/session/begin` pins the file once, a Bash command reads
it as one file, and `/session/commit_all`, `/handoff/transfer`, a checkpoint's
file members and a restore registration refuse the pair with their existing
duplicate error. On a folding disk the untrack command also refuses an entry
that covers a strict path under another spelling.

**Names that are not files.** A hook request that sends `"name_kind": "key"`
names an object or row key: it is kept and matched exactly, never tidied,
folded or merged, and a record it creates stays a key across restarts.
The `SubstrateCoordinatorSession` that a `CoordinatedSubstrate` over a
`CoherentRow` or `CoherentObject` runs under sends it with every key, so `ws-42`
and `WS-42` stay two artifacts on any disk. A `CoherentVolume` built with
`remote_endpoint` sends it with each path it sends to a hook route, because the
remote coordinator's disk is not the volume's. A checkpoint member is a file
only when its `arbitration_tier` is `no-arbiter` and its `restore_tier` is not
`forward_only`; every other member, such as an S3 object, stays exact. Any
other `name_kind` value gets the route's HTTP `400` path error. The Claude Code
hooks never send the field.

**Clients.**

- `CoherentVolume` reads `fold_profile` and `fold_table_unicode` from the
  default view of `/status` at every local attach, and keys everything it
  records per file by that profile, as the coordinator does: grants, reads,
  content hashes, read handoffs and held paths. On a `caseless` disk,
  `release("data/x.txt")` gives back the grant a write of `DATA/x.txt` took,
  `DATA/x.txt` is under `managed=("data/**",)`, and `transfer()` and
  `atomic_publish()` refuse `a.txt` beside `A.txt` as one path named twice. A
  coordinator without the fields, `cannot_tell`, a value the volume does not
  know and a fold table of another Unicode version all key names exactly. A
  refuse-mode volume does not attach in the last case, or when it cannot read
  `/status` (see
  [Refusing a file another agent holds](#refusing-a-file-another-agent-holds)).
- The MCP server compares names by the profile `/status` advertises: after a
  denied read, `swg_read` finds the path's handoff record under any spelling of
  the file, and `swg_write_cas` counts consecutive conflicts on every spelling
  of one file toward one limit. `swg_status` judges each listed path
  `enforced` by the volume's own rule, so a managed file stored as `DATA/x.md`
  reads `enforced` under `SWG_MANAGED=data/**` on a disk that folds case, and
  it shows a held file's holder whichever spelling `/status` lists it under.
- The Claude Code hook client, and the console scripts that take a workspace
  path (`agent-coherence-track`, `agent-coherence-untrack`, the handoff commands
  and `agent-coherence-workspace checkpoint`), follow links and keep the case a
  path was typed in, as before. A tool path that spells the workspace root in
  another case than the disk (`REPO` for `Repo`) now reaches the coordinator,
  where the hook skipped it, and the console scripts accept a root typed in
  another case. A `/var` path for a root under `/private/var` on macOS already
  reached it, since the client resolves both the root and the path. A Read, Edit or Write
  through a link that does not resolve is no longer sent, and the console
  scripts refuse such a path with `link does not resolve`.
- [Foreign-write detection](#foreign-write-detection--who-wrote-this-behind-my-back),
  on a disk that folds names, reads git's index first and checks each file
  under git's own spelling of it, so an outside edit of a file whose record is
  spelled otherwise than in git's index (`PLAN.MD` for `plan.md`, or another
  Unicode form) is counted.

**Links.** A Read, Edit or Write through a link reaches the coordinator under
the path of the file the link names: from this package's hook client as
before, and from the plugin's Node hook client in plugin releases after 0.6.0.
A file reached through a linked directory therefore matches patterns written
against its target's path, not the link's. When it loads or reloads the
policy, the coordinator logs each tracked or strict pattern whose directories
pass through a link inside the workspace, or that names a link to a file, and
says when the link's target is outside the workspace, where
a Read, Edit or Write through such a link is not coordinated and no pattern
can cover it. A Bash command's file arguments are matched as typed, and so is
a Grep's search directory given relative to the workspace: they are folded by
spelling but not resolved, so a Bash read through a link reaches the link's own
path, not the file it names.

**Records an older build split.** A coordinator through 0.15.0 could keep one
file as several records, one per spelling, each with its own write grant. At
the first start of a newer coordinator they are merged into one record when
their names still reach the same file on disk, `./` and `//` splits included:

- At most one write grant survives: the single write holder of the record
  whose content matches the file on disk keeps it, and when no single holder
  fits, nobody does.
- Every other agent on the file stays on it as stale. A holder that lost its
  write grant gets a notice, and its next commit is refused until it reads the
  file again. The operator view of `/status` lists it under `reclaimed` with
  the trigger `fold_merge`, and the [state log](#trigger-vocabulary) records
  every agent the merge moves under that trigger.
- A snapshot session that pinned one of the records is ended, every handoff
  record on them ends withdrawn, and their conflict and foreign-write counts
  are added together.
- Records whose file is missing at the start are not merged, and neither are
  records other than the one kept that hold retained versions. Such records act
  as one file for grants and refusals.

The coordinator logs each merge, each group it left apart, and each name that
still has several records.

**What it does not cover.**

- **A mount that folds names otherwise.** The coordinator
  classifies only the disk that holds the workspace and its `.coherence`.
  Under a folding mount inside a workspace whose disk folds nothing, spellings
  of one file stay separate records, so they do not meet each other's grants.
  Under a mount that folds nothing inside a folding workspace, two files that
  differ only by case or accent form share one record: spurious conflicts,
  never a lost write.
- **Linux disks that fold names.** Linux ext4's per-directory case folding
  (the casefold attribute, `chattr +F`) is not detected, so spellings of one
  file in such a directory can get separate records. The probe knows only the
  answers measured on case-insensitive APFS, case-sensitive APFS and a disk
  that folds nothing; a whole Linux disk that folds names is expected to match
  none of them and fold nothing, but
  no CI job runs on a Linux disk that folds names.
- **A disk the probe cannot classify, or a coordinator without its lock.**
  Each spelling keeps a record of its own there, as on a coordinator through
  0.15.0, except for `./` and `//` variants. Read `fold_profile` from `/status`
  to see which applies.
- **Characters newer than Unicode 17.0.0** are left as sent, even where the
  disk folds them.
- **A `?` or a `[...]` class stands for one character.** Where one character
  folds to several, a pattern can miss a spelling: a strict `stra?e.md` does
  not match a request spelled `STRASSE.MD` unless the file on disk is spelled
  `straße.md`. Add the spelled-out form (`strasse.md`) as its own entry.
- **A `[...]` class that names more than 64 characters, or with a range
  written high to low** (`[z-a]`), meets the folded name as written, so it can
  miss a spelling in another case. A narrower class, a negated one included,
  is folded with the name: on a disk that folds case, a strict
  `docs/[A-Z]*.md` holds `docs/plan.md` and `docs/[!a-z]*.md` does too.
- **A hard link** is a second name, with a record of its own.
- **A key record an older build created** carries no kind, so a key spelled
  like an existing workspace file is treated as that file.
- **A checkpoint an older build recorded** with two spellings of one file
  refuses restore with the duplicate error.
- **A `remote_endpoint` volume's handoffs and `atomic_publish` members** are
  sent as files, not keys, so the remote coordinator folds them by its own
  disk: spurious conflicts, with one exception. If your own disk folds names and
  the coordinator's does not, two members of one `atomic_publish` that differ only
  by case or Unicode form overwrite each other on your disk.

**Versions.** One identity per file needs this package's coordinator newer than
0.15.0, or the Claude Code plugin's Node coordinator in plugin releases after
0.6.0. Use `CoherentVolume`, the MCP server, `CoherentRow` and `CoherentObject`
from a release newer than 0.15.0 with such a coordinator. Older ones compare
paths exactly as they spelled them, so they can miss a file the coordinator
records under the disk's spelling; an older `CoherentRow` or `CoherentObject`
sends its keys as file names, so two keys that differ only by `./` or a
repeated `/`, or by case or Unicode form on a disk that folds names, share one
record there: spurious conflicts, never a lost write. Against a
coordinator through 0.15.0, which sends no `fold_profile`, a newer client keys
names exactly.

### When you don't need this

The cases where you can skip this are listed in
[When you do not need this](#when-you-do-not-need-this), under Limits and boundaries.

### A crashed holder does not block the fleet

A crashed holder does not deadlock the fleet. A stalled `MODIFIED`/`EXCLUSIVE` grant is bounded and auto-reclaimed by the
best-effort crash-recovery sweep (per artifact, never a global lock). The sweep
reads only heartbeats and hold time, and only requests on tracked files record a
heartbeat, so a live volume that goes quiet for `grant_heartbeat_timeout_sec`
(600 s by default) is reclaimed like a crashed one: its next `write()` of the
file is refused until it calls `reacquire()` (see
[Concurrent writers](#concurrent-writers-write_cas)). The
`write_cas` / `atomic_publish` CAS paths hold no lock at all — a loser just re-reads
and retries.

### Remote coordinator mode (experimental, demo-grade, default off)

Everything above runs on one machine. An experimental, demo-grade mode lets a
volume reach one coordinator over the network. `CCS_REMOTE_COORDINATOR=1` turns
it on, for the coordinator and for each client; without it nothing here applies.

A client sends the coordinator's secret with every request, so beyond loopback the
secret travels only over https whose certificate the client has verified. No
setting turns that off. Two setups give you that:

| Setup | The coordinator | Who holds the certificate |
|---|---|---|
| [It serves https itself](#a-coordinator-that-serves-https) | binds a private-range address, `--bind-host`, with its state in Postgres | the coordinator |
| [A front on the same machine](#a-tls-front-on-the-same-machine) | stays on loopback, on either store | a TLS-terminating proxy ahead of it |

Everyone who holds the secret can act as any agent, and no client shows a
certificate of its own. So one coordinator serves one team whose members trust
each other.

#### A coordinator that serves https

```bash
export CCS_REMOTE_COORDINATOR=1
export CCS_REGISTRY_URL='postgresql://ccs_app@/coherence' CCS_REGISTRY_SCHEMA=ccs
export CCS_REMOTE_CA_FILE=~/coordinator-tls/ca.pem
agent-coherence-coordinator --root ~/coordinator --bind-host 10.0.0.1 \
  --tls-cert ~/coordinator-tls/server.pem --tls-key ~/coordinator-tls/server.key
```

- **The address** must be a private-range IPv4 one (RFC 1918). The coordinator
  listens on that address alone, serves nothing but https there, and refuses to
  start on it without a certificate and key.
- **The store** must be [in Postgres](#keeping-coordinator-state-in-postgres), which
  you provision and select as for any coordinator. On the default SQLite store the
  start is refused, with `BackendBindRefused` from Python: a coordinator there needs
  [a number with every commit](#the-number-a-commit-names), and SQLite does not
  compare it. Postgres needs a workspace disk that folds no file names
  ([the disk rule](#the-disk-rule)), so a coordinator on a macOS disk cannot serve
  here in this release; put it behind
  [a TLS front on the same machine](#a-tls-front-on-the-same-machine) instead.
- **The two files** can also come from `CCS_SERVE_TLS_CERT_FILE` and
  `CCS_SERVE_TLS_KEY_FILE`; a flag wins over its variable. Give both or neither.
  On loopback the flags are refused and the variables are not read.
- **From Python,** pass `tls=TlsServerConfig(cert_file, key_file)`, imported from
  `ccs.adapters.claude_code.server_tls`, to
  [`ensure_coordinator_handle`](#starting-a-coordinator-from-your-own-process) or
  `ensure_coordinator`. The two variables are not read there, and a
  `CoherentVolume` or a `SubstrateCoordinatorSession` cannot start such a
  coordinator.
- **File rules.** Each is a regular PEM file, not a symlink; where a certificate
  tool hands you links, name or copy the files they point to. Group and others may
  not write the certificate (mode `0644` is fine) and may not touch the key at all
  (`0600`), which has no passphrase. The certificate may be followed by its
  intermediates.
- **The certificate** comes from a certificate authority (CA), your own or
  another; a self-signed one is refused. It has to name the address clients
  connect to as an IP subject alternative name, such as `IP:10.0.0.1`.
  [The security guide](security.md#outbound-network-destinations) lists what
  Python 3.13 also asks of it, and `examples/cross_host/mint_certs.sh` mints a
  pair for trying this out.
- **The start is a client too.** It reads the coordinator's `/status` before it
  reports a port, so the certificate must name the bind address, and
  `CCS_REMOTE_CA_FILE` must be set on this machine too when the CA is private.

A start that cannot use a file says so on one line and exits `2`. So does one that
finds a coordinator already on the address that speaks plain HTTP or serves another
certificate; the line says how to stop it.

**To replace the certificate,** drain the coordinator, replace the files and start it
again: the files are read only at a start. Draining is a request like any client's,
so it needs the CA file when the CA is private:

```bash
export CCS_REMOTE_CA_FILE=~/coordinator-tls/ca.pem
agent-coherence-coordinator --root ~/coordinator --bind-host 10.0.0.1 --prepare-for-migration
```

**It stops after 15 minutes without an authenticated request,** and no client can
start it again over the network. Start it again on its own machine, and give each
client the port that start printed, since every start takes a new one. A coordinator
started from Python with `LifecycleConfig(idle_shutdown_sec=0)` has no idle stop;
`--serve` has none either, but serves loopback only.

**While all its handler slots are busy** it closes a new connection without an
answer, where a coordinator on loopback answers `503`. The client raises
`CoordinatorUnavailable`; nothing was sent, so it can try again.

Run a coordinator with `--bind-host` on a machine whose OS users you all trust, and
give local clients [the remote settings](#what-each-client-sets).

#### A TLS front on the same machine

Start the coordinator as usual, on loopback, and put a TLS-terminating proxy ahead
of it on the same machine. The proxy must:

- forward to the port in `.coherence/server.pid`, which changes at each start;
- send a loopback `Host` header (`127.0.0.1`), since a coordinator on loopback
  answers `403` to any other.

After the coordinator stops, the proxy goes on forwarding to that port, whatever
process takes it next. Use this setup only on a machine whose other users you trust.

#### What each client sets

| Setting | Value |
|---|---|
| `CCS_REMOTE_COORDINATOR` | `1` |
| `CCS_REMOTE_HOST`, `CCS_REMOTE_PORT` | the coordinator's address and port, or the front's |
| `CCS_REMOTE_SECRET_FILE` | a regular file with the coordinator's `.coherence/hook.secret`, one line of printable ASCII text; never an inline variable |
| `CCS_REMOTE_TLS` | `1`, for https |
| `CCS_REMOTE_CA_FILE` | for a private CA: a PEM file with its root certificate, not an intermediate and not the server's own certificate; without it the system trust store decides |

The settings alone connect nothing: a `CoherentVolume` built without
`remote_endpoint` uses a coordinator of its own on loopback, and says nothing about
it. Build the endpoint from them:

```python
from ccs.adapters.coherent_volume import CoherentVolume
from ccs.cli._coherence_client import RemoteCoordinatorConfig, resolve_remote_endpoint

remote = RemoteCoordinatorConfig.from_env()
endpoint = resolve_remote_endpoint(
    remote.host, remote.port, remote.secret, scheme=remote.scheme, ca_file=remote.ca_file
)
volume = CoherentVolume(root, remote_endpoint=endpoint)
```

Such a volume takes no `managed` globs. List the shared files in
`.coherence/tracked.yaml`, a YAML list of paths or globs, under the coordinator's own
root before it starts: a file the coordinator does not track has no version there.
Write with `write_cas_at()`, which refuses a stale write of a tracked file; a stale
plain `write()` is not refused.

A volume is the only client that takes an endpoint. The Claude Code hooks, the MCP
server and the status and track commands use the coordinator of their own workspace.

A symlink, FIFO or pipe, socket, device or directory in place of either file is
refused at once. The CA file is read again on every request: to replace it, write the
new one beside it and rename it over the old.

Without `CCS_REMOTE_TLS=1` a request to a non-loopback host raises
`InsecureTransportRefused`. A certificate that does not verify raises
`TlsVerificationFailed`, and a CA file that cannot be used raises `TlsConfigError`.
In each case nothing was sent.

`CCS_REMOTE_INSECURE` on a client, and `CCS_SERVE_INSECURE` and `CCS_TLS_TERMINATED`
on a coordinator, used to allow plain HTTP here and no longer do. Each side's refusal
names its own when they are still set; beside https, each is named in one warning per
process.

A runnable setup, on two machines or in two Docker containers, is in
[`examples/cross_host/README.md`](../examples/cross_host/README.md).

#### The number a commit names

Over https a volume also keeps the store's
[coordinator epoch](#the-coordinator-epoch) with what it read. It asks for the
number on every read it makes for you and on every write grant it takes, and its
commits send back the number their read was answered with.

**On Postgres the store compares it,** in the step that commits. A commit that names
a number from before an [advance](#advance-the-coordinator-epoch) is refused, and so
is one that names none to a coordinator on a non-loopback address. The refused commit
moves no version and ends no grant. This check comes last: a commit that is behind on
the version too is refused for the version. On SQLite the number is a label, and
nothing compares it; a coordinator on a non-loopback address does not start there.

| A commit by | names the number of |
|---|---|
| `write_cas()` | the read it made for this attempt |
| `write_cas_at()`, one file you have read with `atomic_publish()` | your last read of the file, if that read had the version you pass |
| `atomic_publish()` of several files, or of a new one | the lowest of its files' numbers; none if a file has none. A file at version 0 brings the number the batch's own session was answered with |
| `commit_if_basis()` | the lowest of the target's and the members' numbers; none if one of them has none |
| `write()` | your last read of the file; if you have not read it, the write grant it takes |

On a SQLite store the number is a label, and labels have no lowest: a batch of
several files and a commit under a basis name none there.

After a commit lands, the file keeps the number that commit named; after a
`write()`, which answers no version, it counts for the next `write()` alone. A file
that is not there and an untracked one have none, and so has a `BasisMember` built
again from its fields: the number is not one of them. A volume over plain HTTP, the
MCP server and the Claude Code hooks neither ask for a number nor send one.

- **The number goes with the version, not with the bytes.** Read version 3 under
  number 5, let the store go back and reach version 3 again, read that under number
  6: a commit at version 3 names 6, also when you built it from the first read.
- **A read the coordinator denied keeps its number only when the bytes you got are
  the content it has recorded.** Then a `write_cas_at()` at the version that read
  returned can land. When they differ, or it has recorded none to compare them with,
  the file has no number, and that commit is refused where one is needed.
- **A `write()` with no read behind it names the number of its own grant.** That is
  so for the first write of a file, after a read or a `write_cas()` that found no
  file, and after a denied read that kept none. An advance between that read and the
  write is not noticed.
- **A file the coordinator does not track has no number.** Where one is needed, a
  commit over several files with such a file among them is refused, by
  `atomic_publish()` and by `commit_if_basis()`. Have the file tracked and read it
  again, or leave it out.

**When a commit is refused over its number,** the reason is one of three:

| Reason | What it means | What to do |
|---|---|---|
| `epoch_stale` | the number has advanced since the read | read the file again, make the change on what that returns, and commit |
| `epoch_required` | the commit names no number, and this coordinator needs one | the same. If it is refused again, the file is not tracked, or the client is of an earlier release or does not use the coordinator's https address |
| `cas_unissuable` | the store has no record of giving that number out: it is another store's, or from before this store was restored from a copy | do not send it again: find out which coordinator the number came from, or [advance the number](#advance-the-coordinator-epoch) if the store was restored |

A file keeps its number after a refusal, so the same commit is refused again until you
read the file. Where each call says it:

- `write_cas()` reads and tries again by itself, and raises `CasRetriesExhausted` with
  the reason in `last_conflict_reason` when its budget runs out.
- `write_cas_at()` and an `atomic_publish()` of one file you have read raise
  `CasVersionConflict` with the reason; any other batch raises `StaleView` with the
  reason in `member_reason`;
  `commit_if_basis()` returns the hold with it in the target's `reason`.
- `write()` raises `CommitEpochRefused`, a `CommitPreempted` with `reason`,
  `named_epoch` and `store_epoch`. Its bytes are in the file by then, with no version
  recorded, and may have replaced another agent's change. `reacquire()` the file and
  look for your change in what that returns before you write again.
- For `cas_unissuable` every call but `write()` raises `CasUnissuable`.

For your own client, over HTTP:

| Request | Key | Meaning |
|---|---|---|
| `/hooks/pre-read`, `/hooks/pre-edit` | `"want_coordinator_epoch": true` | an admitted answer about a tracked file carries `coordinator_epoch`, a string, unless it is `degraded` or the file's record is gone. A denied read carries it only when the `content_hash` it sent is the content recorded for the version it names; a denied edit does not. A pre-read that sends the key is not a [hook read](#after-a-strict-mode-stale-deny) |
| `/hooks/post-edit`, `/hooks/post-edit-cas`, `/session/commit`, `/session/commit_all`, `/basis/commit`, `/workspace/restore/register` | `"epoch_token": "<number>"` | the number your read was answered with, as you got it: one string of 1 to 64 characters for the whole request. Anything else is a `400` |
| `/session/begin` | `"must_be_new": ["<path>", …]` | the paths of the read set you mean to create; the answer adds `new_files`, `{path: "new" \| "recorded" \| "untracked"}` |
| `/session/commit_all` | `"must_be_new": true` on a write | the batch is refused, that member as `version_mismatch`, once content is recorded for its file |

A commit for a file the coordinator has no record of is answered
`{"ok": true, "note": "untracked-at-commit"}`, whatever number it names. Nothing was
recorded: take that note for a commit that did not land, and read the file before you
commit it.

An `epoch_stale` or `epoch_required` answer adds
`"epochs": {"named": "<yours>", "store": "<the store's>"}` next to the reason, or, for a
batch, in each `per_artifact` member and, for a basis commit, in `target`; `named` is
`null` when you sent none. `cas_unissuable` adds nothing. Do not send `store` back as
your number: it says nothing about what you read.

- **A commit that rests on a session's cut** names the number `/session/begin`
  answered, never the one of a later `/session/read`: the cut is from the begin.
- **A commit that rests on several reads** names the lowest of their numbers.
- **A restore** names the number its own `/workspace/restore/status` call answered,
  not the checkpoint's. After an advance, look at the files first, then ask for the
  status and register again. A registration refused over its number has not claimed
  the checkpoint, unless the number advanced while it was being recorded; the claim
  then stays yours. Files the coordinator has no record of, or has the captured
  content of already, are covered by the check at the start of the registration only.

A coordinator of release 0.18.0 or earlier ignores these keys, except that its
`/basis/commit` refuses a request with `epoch_token`; it answers no number, so a
client that sends back only what it was given sends none. The Node coordinator
ignores them too. The other way round, a volume of release 0.18.0 or earlier names no
number, so a coordinator of this release on Postgres and a non-loopback address refuses
its commits: upgrade the clients first.

> The coordinator can keep its state in a Postgres store instead of SQLite (see
> [Keeping coordinator state in Postgres](#keeping-coordinator-state-in-postgres)).
> That changes where one coordinator keeps its state, not how many hosts it
> serves. The coordinator builds its
> registry only on its two shipped stores, so the internal contract a registry
> backend meets is not a public extension point.

## Keeping coordinator state in Postgres

The Python coordinator, the one `agent-coherence-coordinator`, `CoherentVolume`,
the MCP server and `SubstrateCoordinatorSession` start, keeps its state in
`.coherence/state.db`, a SQLite file in the workspace. It can keep that state in
a Postgres store you provision instead. One coordinator still serves one
workspace on one machine, and its clients reach it the same way. It needs the
`coherent-row` extra, which installs the Postgres driver, and a workspace on a
disk that folds no file names, so not a macOS disk today (see
[The disk rule](#the-disk-rule)).

**Experimental, and off by default.** Keeping coordinator state in Postgres is
experimental in this release. It is still one coordinator per workspace on one
machine: run one coordinator per Postgres tenant, since several coordinators on
one tenant, on one machine or several, are not supported in this release. The
one Postgres primary is a single point of failure, and nothing replicates the
store or fails it over. The Postgres server may run on another machine, reached
over verified TLS; that moves where one coordinator keeps its state, not how
many machines it serves.

```bash
pip install "agent-coherence[coherent-row]"
```

### Selecting Postgres

Three environment variables select the store. The coordinator reads them from
the environment of the process that starts it, never from a file in the
workspace.

| Variable | Meaning |
|---|---|
| `CCS_REGISTRY_URL` | Set and non-empty, selects Postgres: a `postgresql://` URL or a libpq connection string. Unset or empty, the coordinator keeps SQLite and loads no database driver. |
| `CCS_REGISTRY_SCHEMA` | Required with the URL: the schema you provisioned. Lowercase letters, digits and underscores, starting with a letter or an underscore, at most 63 bytes, not `public` and not starting with `pg_`. |
| `CCS_REGISTRY_PASSWORD_FILE` | Optional: the absolute path of a file whose first line is the login's password. |
| `CCS_REGISTRY_INSECURE` | Optional: `1`, `true`, `yes` or `on` lets a start reach a store on another host without verifying its certificate. Set it only when the link is secured another way, such as a VPN tunnel; each such start logs a warning. |

```bash
export CCS_REGISTRY_URL='postgresql://ccs_app@db.internal:5432/coherence?sslmode=verify-full&sslrootcert=/etc/ccs/root.crt'
export CCS_REGISTRY_SCHEMA=ccs
export CCS_REGISTRY_PASSWORD_FILE=/etc/ccs/registry-password
```

Unless it [runs as a service](#running-the-coordinator-as-a-service), a
coordinator stops after 15 idle minutes, and whichever process needs it next
starts it again: a Claude Code session through `agent-coherence-coordinator`, a
`CoherentVolume`, the MCP server or a `SubstrateCoordinatorSession`. Set the
same variables for every one of them. A start without them on a workspace that
Postgres already serves is refused (see [The workspace pin](#the-workspace-pin)).

- **A password comes only from the password file.** It must be an absolute
  path to a regular file, not a symbolic link, owned by the user the
  coordinator runs as, with no access for group or others (mode `0600` or
  `0400`). Its first line, without the newline, is the password: UTF-8 and not
  empty. It is read once per start, so a new password takes effect at the next
  start.
- **The URL carries no credential.** A URL that sets `password` (the
  `user:password@` form included), `passfile`, `service` or `sslpassword` is
  refused, and so is a start while `PGPASSWORD` or `PGSERVICE` is set.
  `PGPASSFILE` and `~/.pgpass` stay allowed. Without a password file, the
  server's own authentication method decides: peer, a client certificate, or a
  password libpq reads from such a file.
- **A client key named by `sslkey` must be an unencrypted file with mode
  `0600`.**
- **The server's certificate is verified.** A store reached through a Unix
  socket, `localhost` or a loopback address is local; an IPv4-mapped address
  such as `::ffff:127.0.0.1` is not. Any other store is refused unless
  `sslmode` is `verify-full` or `verify-ca`, in `CCS_REGISTRY_URL` or, when
  the URL sets no `sslmode`, in `PGSSLMODE`. Put `sslrootcert` beside it,
  naming the certificate authority that signed the server's certificate.
  `require` encrypts the connection but checks no certificate, so it is
  refused too. Every entry of a `host` or `hostaddr` list counts, and so do
  `PGHOST` and `PGHOSTADDR` when the URL sets neither key. For a link secured
  another way, set `CCS_REGISTRY_INSECURE=1`.

Any other libpq key may stay in the URL, such as `port`, `sslcert` or
`application_name`. The coordinator adds its own `lock_timeout` (1500 ms) and
`statement_timeout` (3500 ms) to the connection's options and connects with a
5-second timeout; none of the three can be changed. It also sets the
keepalive settings (`keepalives`, `keepalives_idle`, `keepalives_interval`,
`keepalives_count`) and `tcp_user_timeout`, which replace any value for them in
the URL. A session whose timeouts did not take, such as one through a pooler that drops startup options, is
refused, and so is a session that does not run at READ COMMITTED. Connect
straight to the server: the timeouts belong to one server connection, so a
pooler that shares server connections between clients is not supported.

### Provisioning the store

The store is one schema, created by a provisioning script and owned by a role
that cannot log in, plus a separate login role for the coordinator. Nothing in
the library applies the script: you render it and apply it.

1. As a superuser, create the owner, let it create the schema, and create the
   login role the script grants to:

   ```sql
   CREATE ROLE ccs_owner NOLOGIN;
   GRANT CREATE ON DATABASE coherence TO ccs_owner;
   CREATE ROLE ccs_app LOGIN;  -- add a password, or use the authentication your server has
   ```

   The owner must not be a superuser and must not bypass row-level security;
   a role created as above is neither.

   An administrator that can create roles (`CREATEROLE`) but is not a
   superuser can run the same lines only if it owns the database, is a member
   of the role that owns it, or holds CREATE on it `WITH GRANT OPTION`;
   otherwise the `GRANT CREATE ON DATABASE` line grants nothing, with only a
   warning. It must also grant itself the owner it created, or step 3's
   `SET ROLE ccs_owner` is refused: before Postgres 16 it is not a member of a
   role it creates, and from 16 the membership it gets has no SET option by
   default. On Postgres 16 and later:

   ```sql
   GRANT ccs_owner TO CURRENT_USER WITH SET TRUE;
   ```

   Before Postgres 16, where `WITH SET` is a syntax error:

   ```sql
   GRANT ccs_owner TO CURRENT_USER;
   ```

2. Render the script for the schema and the login role. The call imports no
   database driver:

   ```bash
   python -c 'from ccs.coordinator.postgres.provisioning import render_provisioning_sql; print(render_provisioning_sql("ccs", "ccs_app"))' > ccs-provision.sql
   ```

3. Apply it as the owner, whole and in one transaction, connected as the
   administrator of step 1:

   ```bash
   psql -d coherence -v ON_ERROR_STOP=1 --single-transaction -c 'SET ROLE ccs_owner' -f ccs-provision.sql
   ```

   The schema must not exist yet, and no default privileges or event triggers
   may grant on the new schema, tables or functions. A failure anywhere leaves
   nothing behind. Never split the script, and never send it with parameters.
   The docstring of `ccs.coordinator.postgres.provisioning` lists what it
   creates and grants.

The login role gets EXECUTE on the functions the coordinator calls, read access
to some of the schema's tables and nothing more, so every change goes through a
function. Point `CCS_REGISTRY_URL` at that login. The coordinator refuses to
bind as a login with more privilege: a superuser, a login whose session
switches to another role (through the URL's `options` or the role's own
settings), or one that holds, itself or through any role it may switch to, the
create privilege on the schema, a write privilege on any of its tables, or read
access beyond what the script grants. A login that may switch to the owner is
refused for that reason.

**One schema is one trust domain.** The login role reads every tenant's rows in
its schema and can act in any tenant. Give each user or party that does not
trust the others its own schema and login role. The tenant each workspace gets
keeps names apart; it does not separate access.

**Server logging.** On the store's server, leave `log_statement` at `none` or
`ddl`, set `log_parameter_max_length` to `0`, keep
`log_parameter_max_length_on_error` at its default of `0`, and where
`auto_explain` is loaded, set `auto_explain.log_parameter_max_length` to `0`.

**A store from another build.** A store at an earlier schema version than this
release's (5) is refused when the coordinator binds, and the refusal names the
script `render_upgrade_sql` renders, which upgrades it in place;
[Upgrade the store in Postgres](#upgrade-the-store-in-postgres) has the steps.
The upgrade keeps every row and the store's id. A store that a later release
upgraded is refused too: upgrade this package. So is a store that lacks a
function this release calls. A store provisioned from an unreleased
development build can pass with function bodies that differ under the same
names. For both, apply the same script by the same steps: it replaces every
function's body and puts back a missing function, on a store already at version
5 too. It needs two functions to start, `schema_version` and `register_artifact`, and
cannot put those back. On a development store that lacks a table of its version,
or whose functions differ in parameter names, defaults or result, it fails and
changes nothing; only a new store helps there. Provisioning is no
substitute for an upgrade: it makes a new store with a new id, so every
workspace pinned to the old one is then refused `store_refused` (see
[The workspace pin](#the-workspace-pin)): drain each one and remove its pin,
and its next start gets a new, empty tenant.

### The workspace pin

The first Postgres start that passes every check mints a tenant for the
workspace, `ws-` followed by 32 hex digits, and writes
`.coherence/registry-backend.json` at mode `0600`. The pin holds six keys:
`format` (`1`), `kind` (`postgres`), `tenant`, `root` (the workspace root as
the disk spells it), `host`, a host stamp: the SHA-256 of the machine id
(`/etc/machine-id`, or empty where there is none) and the hostname, and
`store`, the id the store was given when it was provisioned, as 32 hex digits.
Every later start reads the pin before it opens a store, whichever store it
selects. A Postgres start binds under the pinned tenant, and serves only if
the store it bound carries the id the pin records; otherwise it is refused
`store_refused` before it serves, and the pin stays as it was. A pin in an
earlier format, written by a development build before pins recorded the
store, and a pin in a later release's format are refused `pin_unreadable`.

| `CCS_REGISTRY_URL` | Pin | Workspace disk | The start |
|---|---|---|---|
| unset or empty | none | any | serves from SQLite, as before |
| unset or empty | written at this root on this host | any | refused: `backend_pinned` |
| set | none | folds nothing | serves from Postgres on a new tenant, then writes the pin |
| set | written at this root on this host, for the store it binds | folds nothing | serves from Postgres on the pinned tenant |
| set | written at this root on this host, for another store | any | refused: `store_refused`; the pin is unchanged |
| either | written at another root or on another host | any | refused: `workspace_moved` |
| set | none, or written at this root on this host | folds names, or could not be classified | refused: `fold_profile`; no pin is written |
| either | unreadable | any | refused: `pin_unreadable` |

On a non-loopback address a start with `CCS_REGISTRY_URL` unset or empty is refused
`config`, whatever the pin says.

- **Never copy `.coherence` to another machine or another root, and never
  commit it.** A copy carries the pin, and a start from a copy at another root,
  or on a host with another machine id or hostname, is refused
  `workspace_moved`: it would share the original workspace's tenant.
- **Containers.** A container that keeps `.coherence/` across recreation must
  keep a stable hostname and machine id. Otherwise its next start is refused
  `workspace_moved` until the pin is removed, and the start after that gets a
  new, empty tenant.
- **Removing the pin** is how a workspace leaves Postgres. Drain the running
  coordinator first (see [Switching stores](#switching-stores)). Nothing in the
  library removes the pin, and no refusal suggests deleting a store.

**Moving or restoring a store.** A copy of a store made with `pg_dump`, and
restored with `psql` or `pg_restore`, keeps the store's id, so a workspace
pinned to the original starts on the copy. Before the dump, drain every
workspace pinned to the store (`agent-coherence-coordinator
--prepare-for-migration` in each), and start none of them until the copy is
selected. The coordinator's login cannot read every table, so dump as the
administrator, with your database and schema:

```bash
pg_dump -d coherence -n ccs -f ccs-store.sql
```

Restore under the same schema name into an empty database where the owner role
and the coordinator's login exist, and retire the original:

```bash
psql -d coherence_restored -v ON_ERROR_STOP=1 --single-transaction -f ccs-store.sql
```

Then advance every tenant's [coordinator epoch](#the-coordinator-epoch) once,
before any workspace starts on the copy, so that its number passes those given
out after the dump ([when it does not](#the-coordinator-epoch)):

```bash
psql -d coherence_restored -v ON_ERROR_STOP=1 -c 'SET ROLE ccs_owner' -c "SELECT tenant_id, ccs.advance_epoch(tenant_id, 'restored from a dump') FROM ccs.coordinator_epochs"
```

In a single workspace, [the command](#advance-the-coordinator-epoch) does the same for
its own tenant, once `CCS_REGISTRY_URL` names the copy. The copy has the id of its
original, so the pin cannot tell the two apart: check that the server and the database
the command prints are the copy's.

A dump from an earlier release holds no such number, so leave this step out.
To go back to that release, start it on the copy as it is. To serve the copy with
this release, upgrade it first; each tenant's number then starts at the store's
clock.

Never serve from both copies: a start on either passes the check, and each would
hold what the other does not. A restore also takes the coordination state back
to the dump: what was recorded after it is gone. To read a store's id, run this
as the coordinator's login, with your schema's name:

```sql
SELECT replace(commit_token, '-', '') FROM <schema>.artifacts
 WHERE tenant_id = '__ccs_store__' AND artifact_id = '__ccs_store_incarnation__';
```

It returns the 32 hex digits a pin records in `store`.

### When a start is refused

A start that cannot serve from the selected store is refused and serves
nothing. It never falls back to SQLite. The refusal is a `BackendBindRefused`
(`ccs.core.exceptions`) whose `reason` is `backend_bind_refused` and whose
`cause` is one of the eleven below; branch on the type, the `reason` or the
`cause`, never on the message. The message never carries the URL, host, port,
user, password or the driver's text. `BackendIncomplete`, a subclass with the
reason `backend_incomplete` and the cause `config`, names what a registry class
lacks or does not declare; the two shipped stores pass.

Where the refusal reaches you:

- `agent-coherence-coordinator` prints one line,
  `agent-coherence-coordinator: backend_bind_refused cause=<cause>: <message>`,
  and exits `2`, or with `--serve` `3` for the cause `store_unavailable`. It
  runs the selection checks itself before it starts a
  worker, and checks the pin's shape, root and host; the worker checks the
  store's id once the store answers. A refusal the detached worker meets
  later is left in `.coherence/start-refusal`, which the command prints as
  soon as the worker exits. Joining a running coordinator and
  `--prepare-for-migration` start nothing, so they skip these checks: a join
  does not compare stores. With Postgres selected, a join still
  refuses a coordinator that does not serve from Postgres (`backend_mismatch`;
  see [Switching stores](#switching-stores)); `--prepare-for-migration` does
  not check.
- `CoherentVolume` raises it with `on_error="strict"`, the default; with
  `on_error="degrade"` it warns once and stays detached.
- The MCP server prints the same line, prefixed `stale-write-guard-fs:`, and
  exits `2`.
- A `SubstrateCoordinatorSession` raises it from its constructor, when the
  coordinator it starts is refused and, with Postgres selected, when the
  coordinator it joins does not serve from Postgres (`backend_mismatch`).

| `cause` | When | What to do |
|---|---|---|
| `config` | `CCS_REGISTRY_URL` is not a connection string libpq accepts, or carries a credential; `PGPASSWORD` or `PGSERVICE` is set; the store is on another host and neither `sslmode=verify-full` or `verify-ca` nor `CCS_REGISTRY_INSECURE` is set; `CCS_REGISTRY_SCHEMA` is missing or not a usable schema name; the password file breaks a rule; the coordinator's settings leave no sweep to end the grant of an agent that went silent (`sweep_interval_sec` is `0`, or `transient_timeout_sec`, `grant_heartbeat_timeout_sec` or `grant_max_hold_sec` is below `1`, or one of the four is not finite); or no `CCS_REGISTRY_URL` is set for [a coordinator on a non-loopback address](#a-coordinator-that-serves-https) | Fix what the line names. For the sweep, in the `LifecycleConfig` of whatever starts the coordinator, set `sweep_interval_sec` above `0` and each of the three to `1` or more, all finite. |
| `driver_missing` | Postgres is selected and the driver is not installed | `pip install "agent-coherence[coherent-row]"` |
| `state_log` | A coordinator you build in your own process with a state-log sink while Postgres is selected: the Postgres store feeds no state log | Build it without the sink, or unset `CCS_REGISTRY_URL`. |
| `backend_pinned` | `CCS_REGISTRY_URL` is unset on a workspace pinned to Postgres, and the start is on loopback | Set the variables, or [switch back to SQLite](#switching-stores). |
| `workspace_moved` | The pin was written at another root or on another host | Remove the pin after draining; the next Postgres start gets a new, empty tenant. |
| `pin_unreadable` | The pin is not exactly what a start writes: a link, not a regular file, too large, not JSON, or other keys or values; or it is in an earlier pin format, written by a development build before pins recorded the store, or in a later release's format | Restore it, or remove it after draining. A later release's pin: start the workspace with that release. |
| `other_runtime` | Postgres is selected and `.coherence/server.pid` names a running Node coordinator of the Claude Code plugin | Stop that coordinator first. |
| `store_unavailable` | The store could not be reached or would not log the coordinator in: a refused connection, a name that does not resolve, TLS, a wrong password, a missing database | Check the URL, the network and the credentials. The line does not say which, since the driver's text never leaves. |
| `store_refused` | The store answered and the bind check refused it, or it is not the store the workspace's pin records. The line gives the reason: a schema version this release does not serve, a missing function, a session not at READ COMMITTED or without its timeouts, a login with more privilege than the coordinator role, or a failed check with its SQLSTATE; or another store: another database, another schema, or the same schema provisioned again | Do what the line says. For an earlier schema version: [upgrade the store](#upgrade-the-store-in-postgres). For another store: select the pinned store, or, if it was provisioned again or is gone, remove the pin after draining; the next start pins a new, empty tenant. |
| `fold_profile` | The workspace disk folds file names, or could not be classified | Keep the workspace on a disk that folds nothing. |
| `backend_mismatch` | Postgres is selected, and the running coordinator does not name Postgres in its `/status` or its `/status` could not be read | If the line says it serves from SQLite: drain and stop it with `--prepare-for-migration` before starting with the URL set, or unset `CCS_REGISTRY_URL` to join it. If the line says its `/status` could not be read: retry, or read its `registry_backend` with `agent-coherence-status --json` (absent means SQLite), before you drain it. |

### The disk rule

With Postgres selected, a start probes how the workspace disk treats file names
and refuses `fold_profile` unless the disk folds none. A Postgres store keeps no
fold index and keys each file by the name as sent, so on a disk that folds, two
spellings of one file would be two records with separate write grants. Both
case-insensitive and case-sensitive APFS fold, case or the Unicode form of a
name, so a workspace on a macOS disk is refused today. A disk the probe cannot
classify is refused too. A Linux disk such as ext4 folds nothing unless
case-folding is turned on for the workspace's directory. A SQLite start is
unchanged on every disk (see [One file, many spellings](#one-file-many-spellings)).

### Switching stores

From SQLite to Postgres:

1. Drain the running coordinator: `agent-coherence-coordinator
   --prepare-for-migration` releases every write grant and stops it.
2. Set the three variables for every process that may start the coordinator.
3. The next start serves from Postgres and writes the pin. Nothing is copied
   from `state.db`: the tenant starts empty, and `state.db` stays as it was.

From Postgres back to SQLite:

1. Drain: `agent-coherence-coordinator --prepare-for-migration`. It needs no
   `CCS_REGISTRY_URL`, so it works from any shell.
2. Remove `.coherence/registry-backend.json`, and unset `CCS_REGISTRY_URL` for
   every process that may start the coordinator.
3. The next start serves from `.coherence/state.db` as it was when Postgres took
   over. Nothing comes back from the Postgres tenant, whose rows stay in the
   store: nothing in the library removes them.

Effect-outcome records stay in the store that took them, and nothing copies
them either way. After a switch, a key begun on the old store has no record on
the new one, so a begin of a key whose effect may already have fired is
admitted there. Before you switch, settle each key that is still `unknown`
once the worker that began it is known to have stopped (see
[Settling a key `rejected`](#settling-a-key-rejected)), and after it, begin
no key the old store holds. One case differs: an effect whose latest key there
was admitted with `durable` `False` and is settled `rejected` starts again on
the new store from its first key. Only the worker whose begin was admitted can
tell that this is the case: neither a refusal nor the record says whether the
key was durable. Let that worker alone retry the effect, because two workers
that choose differently begin two keys, and both effects can run. When that
worker is gone and nobody knows what its begin answered, do not fire the
effect, and report the key.

With Postgres selected, `agent-coherence-coordinator`, `CoherentVolume`, the
MCP server and `SubstrateCoordinatorSession` refuse to join a running
coordinator whose `/status` does not say it serves from Postgres, or cannot be
read (`backend_mismatch`), rather than use a store their settings did not
select. With `CCS_REGISTRY_URL` unset or empty, they read no `/status` for this
and join the running coordinator, whichever store it serves from. A
`CoherentVolume` given a `remote_endpoint` starts no coordinator, so it makes
no such check.

### What `/status` shows

A coordinator that serves from Postgres adds `"registry_backend": "postgres"` to
every `/status` view, the [degraded](#when-the-registry-is-busy) answer
included. A SQLite-backed coordinator never sends the key, so its absence means
SQLite. `registry_schema_version` is then the Postgres store's schema version (5
in this release), which counts different steps from the SQLite store's (12), so
read it together with `registry_backend`. The operator view also carries
`store_clock_unix_ts` (see [The store keeps the time](#the-store-keeps-the-time)).
When the store fails a read, `/status`
answers the degraded body without counting a watchdog timeout.

### The store keeps the time

The store stamps each heartbeat, grant and reclaim with its own clock, whatever
time the coordinator sends, and the sweep asks the store which grants are due
and has it judge each one by that clock. So a coordinator on a host whose clock
is wrong, or is set while it runs, neither ends the grant of an agent that is
still sending requests nor keeps that of one that stopped. The times in the
operator view of `/status` are the store's too, except a handoff's
`created_at_unix_ts`, which is the coordinator's. The store's time now is beside
them in `store_clock_unix_ts`; see
[Reading when the sweep will reclaim a grant](#reading-when-the-sweep-will-reclaim-a-grant).

- **The coordinator still runs the sweep.** The store ends nothing by itself.
  While no coordinator serves the tenant, its grants stay, and the first pass
  after a start ends those that fell due meanwhile. That is why a start with
  the sweep off is refused.
- **A grant past its deadline still commits until a pass has ended it,** as
  with SQLite.
- **The server's own clock is trusted.** If it jumps, every age jumps with it:
  forward, live grants can end early; back, silent ones are kept longer.
- **Some comparisons still use the coordinator's clock:** the lease and the
  longest age of a [snapshot session](#multi-artifact-snapshot-sessions), how
  long after a commit its bytes may still be on their way to disk, and how long
  an ended handoff's record and a notice nobody read are kept. So a clock there
  that jumps ahead by a session's lease ends the sessions that send nothing
  before the next pass.
- **The coordinator's own messages carry its own time.** In a "Concurrent edit
  detected" note, "detected at" is the coordinator's time and "since" is the
  store's.

### The coordinator epoch

The answers to a snapshot session, a checkpoint and a restore carry
`coordinator_epoch`, and so do those to a read and to a write grant
[that ask for it](#the-number-a-commit-names). With SQLite it is a random label of the store. With Postgres
it is a whole number, sent as text, that the store keeps for each tenant and that
only rises. The first start of a workspace on a store at schema version 5 sets it
to the store's clock in seconds. A restart and a reconnect leave it as it is.

#### Advance the coordinator epoch

Nothing in the coordinator raises the number. You do, after a restore, or whenever
every remote client has to read again before it writes. Run this with the
`CCS_REGISTRY_*` settings the workspace's coordinator has:

```bash
agent-coherence-coordinator --root ~/coordinator --advance-epoch --reason "restored from a dump"
```

It starts and stops nothing. It takes the tenant from the workspace's
[pin](#the-workspace-pin), and refuses a store that is not the one the pin names. A
copy of that store has the same id and is not refused. The command prints the old
number, the new one, the server, the database, the schema, the login and the store's
clock. The new number is one above the last, or the store's clock if that is higher.
The store keeps the reason, one line of at most 500 characters, with the number, the
login and its own time in `ccs.epoch_advances`.

| Exit | What it means |
|---|---|
| `0` | advanced, also when the output could not be written |
| `1` | not advanced: no `--root` was given, and the current directory is in no git repository |
| `2` | not advanced: the reason is on stderr, such as a workspace with no Postgres pin or a store that refused the call |
| `3` | the store's answer was lost, so the command cannot tell, or the advance was made and the number is still below one the store answered before. Run it again: a second advance only raises the number further |

An administrator can do the same with the tenant's name, for one tenant or for
[every one](#the-workspace-pin):

```sql
SELECT ccs.advance_epoch('ws-0123456789abcdef0123456789abcdef', 'why you did it');
```

From Python, `PostgresArtifactRegistry.advance_epoch(reason)` does it and
`current_epoch()` reads the number. If the answer to an advance is lost,
`advance_epoch` raises `CasIndeterminate`.

- **Every remote client reads again before it writes.** A commit that names an older
  number is refused `epoch_stale`. That is the whole cost: an advance ends no grant and
  no session, and a running coordinator goes on serving. To stop one, drain it.
- **It does not stop a client that names no number.** A client on the coordinator's own
  machine names none. Behind [a TLS front](#a-tls-front-on-the-same-machine) the
  coordinator is on loopback, so it refuses an old number and not a missing one. An
  effect that a [`gate()`](#effect-ordering-gate) admits is not stopped either.
- **A commit and an advance take turns.** The later of the two sees the earlier, so no
  commit lands under a number that was already advanced. A commit waits for an advance
  that is still open: finish or roll back one you typed into `psql`, because commits
  that name a number fail as [unconfirmed](#when-the-coordinator-answers-with-a-failure)
  while it stays open, although they did not land. Another login on the same database
  can hold the same lock, so give a party you do not trust a database of its own. Do
  not change `ccs.coordinator_epochs` by hand: that takes no turn.
- **An answer carries the number from when its work began.** A coordinator reads
  it when it connects, at each `session/begin`, at each restore status call and for
  each read or write grant that asks, so the other answers can show an older number
  for a while after an advance made elsewhere, never a higher one than the store's.
- **Advance it once after a restore,** before a workspace starts on the copy;
  [Moving or restoring a store](#the-workspace-pin) has the command. The copy
  holds the number it was dumped with, so until you advance it, a commit that rests on
  a read from after the dump can land. After one advance the number is above every
  one given out since the dump, once the server's clock is past the last of them.
  It is not if the clock was set back, if it runs behind the clock of the server
  the dump came from, or if the number had been advanced more often than once a
  second. Then let the store's clock pass the time of the old server's last advance,
  and advance again. The command says so when the new number is above the store's clock.
  A client refused `cas_unissuable` is a sign of such a case; that none is refused
  proves nothing.
- **A coordinator that read a higher number refuses a store that went back.** Its
  next `session/begin` fails, and so does each read or write grant that asks for the
  number, as a volume over https does, each restore status call and each restore
  registration that names a number. Once it has to reconnect, every request fails.
  That lasts until the number is advanced; the refusal names the statement. If an advance it
  makes itself still ends below that number, the error says that the advance was
  made. One started on the copy cannot tell.
- **A refused start can leave a number behind.** A start that reached the store
  and was then refused, because of its disk or because its pin names another
  store, may have written a number for its tenant. Nothing reads that row, and it
  does no harm.
- **It is not a file's [ownership epoch](#trigger-vocabulary),** which moves when
  a write grant on that file ends.

### What keeps using SQLite or memory

- `CCSStore` and the framework adapters keep their in-memory registry, whatever
  the variables say.
- `agent-coherence-replay resolve` reads a `.coherence/state.db` only; it
  cannot read versions from a Postgres store.
- `agent-coherence-coordinator --check-store` answers for `.coherence/state.db`
  only: it reads neither the pin nor the Postgres store.
- The offline readers `read_conflict_totals` and `read_foreign_write_report`
  (`ccs.diagnose`) read a `state.db` only. A Postgres-backed coordinator keeps
  those counts in its store, where they do not look.

### Limits

- **One coordinator per workspace, on one machine.** Each workspace gets its own
  tenant, and the workspace lock keeps one coordinator on it.
- **The one Postgres primary is a single point of failure.** It orders every
  decision the coordinator makes, and nothing here replicates the store or fails
  it over. While it cannot be reached, nothing is decided: a commit gets the
  coordinator's failure envelope, which every library client raises as
  `CommitUnconfirmed` (the write may have landed, so re-read first), and
  `/status` answers degraded.
- **Commits to one file go one at a time.** Each takes its turn on one row in
  the store, so more writers on one file mean more refused commits, not commits
  in parallel.
- **What was checked.** The store's tests run on one Postgres 17 server. A
  coordinator does not refuse another version. The class attribute
  `ccs.coordinator.postgres.registry.PostgresArtifactRegistry.tier_record`
  states how the store decides a commit, which server settings a commit's
  survival of a crash rests on and, under `exemptions`, what was not tested.
- **The store is asked about a commit whose answer was lost.** When the
  connection to Postgres ends after the coordinator sent a commit, the coordinator
  connects again and has the store cancel it. A commit that had landed is a win, as
  if the answer had come. One that had not can never land any more, so the
  coordinator sends it again, and the client gets the store's answer to that.
  - This takes up to 2 seconds and the one step that is open when they end: at
    most 3.5 seconds for a statement, or for a connect 2 seconds for each address
    of the server. The coordinator's other calls to the store wait meanwhile. The
    2 seconds cannot be changed.
  - The outcome is still answered as unknown when the store did not tell in that
    time, when the time was over before the commit could be sent again, when the
    file was removed meanwhile, when the coordinator refuses the store it reached,
    and when it had given up on the request.
    [When the coordinator answers with a failure](#when-the-coordinator-answers-with-a-failure)
    says what each call raises then and how to go on. A commit that had not landed
    when you looked may still do so.
  - A plain `write()` hears it differently when its `post-edit` ran past the
    coordinator's 4 seconds: the answer says `"degraded": true`, not that the
    outcome is unknown. A strict volume raises `CoherenceError`, a degrade one only
    warns. The write grant is still held and the edit may not be recorded, so write
    the file again.
  - The first commit after the connection ended while it was idle is answered as
    unknown too. The coordinator's call before the commit finds that out, so the
    commit is not sent and nothing landed.
  - A link that goes silent without closing is noticed after 5.5 seconds at the
    earliest, on Linux, and after up to about 25 on another system or when the
    server already had the request. The coordinator's other calls to the store
    wait until then, and by then it has given up on the request.
- **A lost store answer on a grant can leave a file held.** When the answer to
  any other store call is lost, the call may or may not have landed. A commit is
  one call, so its version, the end of every other session's copy and the
  writer's own state landed together or not at all.
  A `pre-edit` answers it as a refusal, which a
  `CoherentVolume` raises as `StaleView`; its grant is one call, so it landed
  whole or not at all. In a Claude Code session that refusal
  carries no `permissionDecision`, so Claude Code decides the edit as it
  otherwise would, unless `.coherence/hook_on_held` holds `refuse` and the file
  is strict; an edit that goes ahead with no grant behind it is refused at
  `post-edit` and not recorded. The release after a failed `post-edit` and the
  `session-stop` release report the grant as still held, whether or not the
  release landed. Nothing is written twice. A grant left held this way stays
  held until its holder releases it again, or until the sweep reclaims it, by
  default from a holder quiet for 10 minutes or one that has held the path for
  30. A Claude Code session releases it at its next `session-stop`, sent when a
  turn completes normally (a turn ended by an interrupt or an API error sends
  none); a `CoherentVolume` when it calls `release()` on the file,
  `reacquire()` or `close()`. Until then, a peer that asks not to take a held
  file (`on_held="refuse"`, `SWG_ON_HELD=refuse`, or `.coherence/hook_on_held`
  holding `refuse`) is refused it
  ([#778](https://github.com/Cohexa-ai/agent-coherence/issues/778)).
- **Stop the coordinator before you provision its store again.** Each
  provisioning mints an id for the store. A coordinator reads it each time it
  connects and refuses a store whose id changed since it bound, so one that
  reconnects to a store provisioned again refuses it. A connection it keeps
  open does not notice: drain and stop the coordinator
  (`agent-coherence-coordinator --prepare-for-migration`) first. Then remove
  the pin of every workspace pinned to that store: until then, each start
  there is refused `store_refused`.
- **An upgrade needs every coordinator on the store stopped.** The script
  cannot stop one, and nothing refuses one that stays connected (see
  [Upgrade the store in Postgres](#upgrade-the-store-in-postgres)).
- **An ended identity leaves a mark for a while.** When an identity ends (see
  [Attempts a volume ends](#attempts-a-volume-ends)), its agent id and the time
  it ended stay in the store for at least 300 s, in a table the coordinator's
  login cannot read, so that a sweep can end a read that was being granted
  while the identity ended. A read granted that way that lands more than 300 s
  after the end can stay listed. Never use an ended identity again: while its
  mark stands, each sweep ends its reads, and it has to read again.
- **Not on a macOS disk** (see [The disk rule](#the-disk-rule)).
- **The Claude Code plugin's Node coordinator serves from SQLite only and does
  not read the pin.** Do not run it on a workspace pinned to Postgres. A Postgres
  start beside a running one is refused (`other_runtime`). With Postgres
  selected, `agent-coherence-coordinator`, `CoherentVolume`, the MCP server
  and `SubstrateCoordinatorSession` refuse to join one (`backend_mismatch`).
- **The checks run where the coordinator builds its registry from the
  environment.** A `CoordinatorService` you build in your own process on a
  registry you construct yourself, the Postgres binding included, passes through
  none of them. The refusal of a start whose sweep is off comes earlier, where
  the coordinator is started, before any store is opened. A client that joins a
  running coordinator checks neither. On a service of your own over the Postgres
  binding, run the sweep with `enforce_liveness`: `enforce_transient_timeouts`
  and `enforce_stable_grant_timeouts` judge by the caller's clock and raise
  `LivenessSourceMismatch` there. With the coordinator's default timeouts, one
  pass is:

  ```python
  import time

  from ccs.coordinator.registry_protocol import LivenessThresholds

  service.enforce_liveness(
      current_tick=int(time.time()),  # needed, and not used on Postgres
      thresholds=LivenessThresholds(transient_timeout=60, heartbeat_timeout=600, max_hold=1800),
  )
  ```

## BYO substrate bindings (`CoherentRow`, `CoherentObject`)

`CoherentVolume` brings coherence to files on disk. **BYO-substrate bindings** bring the same coherence to shared state that lives in a store you already run — a Postgres row, an S3 object — while the coordinator holds only coherence metadata (a monotonic version, per-agent MESI, a fixed-width `content_hash`, and optionally an opaque substrate token) and **never the bytes**. The bytes stay in your substrate; the coherence layer drops *under* it.

Install the binding you need (the drivers are optional extras):

```bash
pip install "agent-coherence[coherent-row]"     # Postgres — psycopg v3
pip install "agent-coherence[coherent-object]"  # S3 — boto3
```

### What you get over the substrate's own CAS

A substrate's native conditional write (`UPDATE … WHERE version = ?`, S3 `If-Match`) already rejects a single lost update — *at write time*, and so does a bare binding's `cas_write`. Wrapped in `CoordinatedSubstrate`, the binding adds the **cross-agent** layer over it:

- **Invalidation-before-act.** A peer's commit marks your cached read stale, so your next `commit()` is denied *before* it writes over the moved state, and so is a `read()` called with `on_stale="raise"` — the bare CAS never surfaces that.
- **Cross-substrate uniformity.** The same typed conflict (`StaleView` / `CasVersionConflict`) and the same `deny → reacquire()` recovery over a row, an object, a file (`CoherentVolume`), or a store key (`CCSStore`) — one coherence surface, not per-substrate error handling.

```python
from ccs.adapters.coherent_row import CoherentRow
from ccs.adapters.substrate import CoordinatedSubstrate, SubstrateCoordinatorSession

session = SubstrateCoordinatorSession("/srv/agent-workspace", managed=("ws-*",))
row = CoordinatedSubstrate(CoherentRow(dsn="postgresql://…", table="workspaces"), session)
data, token = row.read("ws-42")               # (bytes, token) from ONE read
# ... a peer commits a new version through its own CoordinatedSubstrate ...
row.commit("ws-42", expected_token=token, new_bytes=revised)
#   -> StaleView: your cached view moved. reacquire() for fresh bytes, re-decide, retry.
```

Each agent builds its own `SubstrateCoordinatorSession` over the same workspace root. When no coordinator is running there and none [runs as a service](#running-the-coordinator-as-a-service), the session writes its `managed` globs into the workspace's `.coherence/tracked.yaml` and `strict_mode.yaml` and then starts one, which loads those files as it starts. A session that attaches to a running coordinator writes no globs, so its `managed` adds nothing. A key that matches none of the coordinator's globs gets no deny before the write: a stale commit of it is refused only at write time, by the substrate's compare-and-set, as `CasVersionConflict`.

`CoherentRow` needs a `bytea` value column and an integer version column. A value column that hands back anything other than bytes (`text`, `jsonb`, an integer) makes `read()` raise `CoherenceError` naming the table, column and type, never the value, and makes reconciliation of an unconfirmed write hold.

`CoherentObject` (S3) wraps the same way and shares `read`, `cas_write` and `reconcile_after_unknown` with `CoherentRow`; its token is the object ETag, captured from the `put_object` response (never computed).

Below `commit()`, each binding's own compare-and-set, `cas_write`, returns a typed result: `CasWritten` (a win, with the new token), `CasConflict` (no write landed) or `CasUnknown` (unconfirmed; reconcile before anything else). On S3, an error answered to a PUT that boto3 had already resent, and a 5xx other than 501 and 507, are `CasUnknown`: neither says whether the first PUT landed. On Postgres, a lock or statement timeout, a deadlock and a serialization failure are `CasConflict`: the server rolled the write back. It is the substrate leg that `commit()` runs under the coordinator, so calling it directly bypasses the coordinator: a winning bare `cas_write` on an artifact that agents share through a session is a foreign write, which wedges that artifact for every agent in strict mode (see [Honest scope](#honest-scope)). Agents keep using `commit()`, whose conflict is `CasVersionConflict` and carries no substrate token. `commit()` raises that only when nothing of that commit was written. Once the substrate may hold the write, it raises `CommitUnconfirmed` instead: if the message says `The change is made`, do not make it again; otherwise `reacquire()` and look for your change before each further try, and if it is not there, make it again only if no other writer can have undone it. A row or object that is gone by then is a `ViewWedged` that says `the operand is absent`. [After a `CommitUnconfirmed`](usage/byo-substrate.md#after-a-commitunconfirmed) gives the steps.

A `CasConflict` carries `current_token`, a token the binding read after the refusal, for logs and diagnostics. `CoherentRow` reports the row version a read finds after the refused `UPDATE`; `CoherentObject` reports `None`, since an S3 412, 409 or 404 response carries no current ETag. `None` means the binding could not report one, never "unchanged": the row may be gone or carry an unusable version, the read may fail, or it may return the version you lost with, which is not reported. It is a report only. Never pass it back as `expected_token`: it arrives without the bytes it describes, and another write may land after it. Recover with a fresh `read()` (bytes and token from one read), re-derive, and retry.

### Guarantee tiers (honest by construction)

Every binding declares a `CapabilityDescriptor` with a **tier**; the guarantee wording a user sees is derived from the tier, so a weaker binding can never present as enforcement:

| Tier | Substrate shape | Honest guarantee |
|---|---|---|
| `native-CAS` | atomic conditional write (PG version column, S3 `If-Match`) | no-lost-update on the version-CAS axis, **single-host**, with the timeout asterisk below |
| `detect-only` | no atomic conditional write | catches a *sequential* stale-read→write; cannot prevent a concurrent race |
| `forward-only` | an action / RPC (a Slack post, a Gmail send) — no object, no token | **effect ordering only**: decision-input freshness via deny-before-act; no CAS, no rollback, no duplicate-effect prevention |

### Coherence Manifest

A declarative manifest binds each artifact to a substrate + connection + tier, and is a named **trust boundary**. Credentials are references, never literals (`secret-file:PATH`, `aws-default`, `secret:uri`, or a least-preferred `env:VAR`); connection targets are SSRF-constrained — the deny runs on the *resolved* address (metadata/link-local hard-denied, RFC-1918 allowed only under an explicit `CCS_SUBSTRATE_ALLOW_PRIVATE` opt-in), and a plaintext credential to a routable host is refused unless `CCS_SUBSTRATE_INSECURE` is acked. `dry_run()` prints each artifact's tier at config time. See `docs/examples/manifest.example.yaml`.

### Least-privilege (provision the substrate down to what the binding needs)

- **Postgres** — a dedicated, login-limited **non-owner** role granted only `SELECT, UPDATE` on the one table (no `ALTER` / `TRIGGER` / `DELETE` / re-grant, `NOSUPERUSER NOCREATEDB NOCREATEROLE`), plus an **owner-managed** `BEFORE INSERT/UPDATE` trigger that mints `version := OLD.version + 1` from the *stored* prior — so a client that supplies its own `NEW.version` cannot forge it. `CoherentRow.provisioning_sql(...)` emits (never executes) both.
- **S3** — an IAM policy scoped to the exact key/prefix ARN with `s3:GetObject` + `s3:PutObject` only (no `s3:*`) and explicit denies for object deletes and for replacing or removing the bucket policy, plus an **owner-managed** bucket policy that, on the covered keys, refuses a whole-object write sending neither `If-Match` nor `If-None-Match`, and any browser-form (POST) upload. The binding's own writes always send one of the two headers. The functions `least_privilege_iam_policy(...)` and `conditional_write_bucket_policy(...)` in `ccs.adapters.coherent_object` emit both (never apply them). The shapes follow AWS's documented condition keys and operators, and the project's tests check them against a model of AWS's condition rules, not a live bucket. AWS S3 only. Scope the bucket policy to a `prefix/*` and merge it into the bucket's existing policy: the [walkthrough](usage/byo-substrate.md#provision-the-bucket-down-to-what-the-binding-needs) lists what it refuses and what it does not cover, and gives the apply steps and a two-command check.

### Honest scope

- **The read-generation fence over a substrate is a roadmap item, not shipped.** v1 OCC writers ride the fence's admit-on-absent path + the version-CAS. Nothing in these bindings claims the fence.
- **`native-CAS`, with the timeout asterisk.** The substrate CAS prevents the concurrent single-host lost update on the token axis; an unconfirmed substrate write is reconverged inside `commit()` by a token-identity re-read, unless another write has followed it by then, but a coordinator timeout *after* a durable substrate write is not, and registry↔substrate agreement is a *detectable signal*, not a held guarantee (see the coordinator-behind bullet below).
- **Single-host, subtractive.** When the substrate is itself distributed (S3, managed Postgres), the no-lost-update guarantee is the *substrate's* and is identical with or without this layer; the adapter's contribution (invalidation, uniformity) is single-host. Never run the S3 CAS loop through a Multi-Region Access Point / cross-Region replica, and never place agents on two hosts against one distributed substrate.
- **Coordinator-behind-substrate wedges the artifact.** If a writer's substrate write lands but the coordinator never records its version bump (the process dies between the two legs, or the bump is lost or refused), or a foreign write moves the substrate, every agent's next binding-mediated read of that artifact, if it is in strict mode, raises `ViewWedged`, and so does every read or commit after `reacquire()`, across coordinator restarts. It fails closed — no commit through the binding lands on stale bytes — but no binding call clears it yet ([#240](https://github.com/Cohexa-ai/agent-coherence/issues/240)). Under a warn policy neither case is reported.
- **Keys are matched exactly, from releases newer than 0.15.0.** A `SubstrateCoordinatorSession`, the coordinator client inside `CoordinatedSubstrate`, sends each key with `"name_kind": "key"`, so a coordinator newer than 0.15.0 (or the Claude Code plugin's Node coordinator after plugin 0.6.0) keeps it exactly as sent: `ws-42` and `WS-42` stay two artifacts even where the workspace disk folds case. A session from 0.15.0 or earlier sends no such field, so such a coordinator keys its keys as file names: two keys that differ only by `./` or a repeated `/`, or, on a disk that folds names, by case or Unicode form, share one record there, which gives spurious conflicts, never a lost write. A record an older coordinator created carries no kind, so a key spelled like an existing workspace file is treated as that file (see [One file, many spellings](#one-file-many-spellings)).
- **More backends are demand-gated, not shipped.** A Letta vendor-memory sidecar is a post-v1 candidate: Letta exposes no atomic conditional-write token, so a binding could only *detect* a sequential stale write via a client-held content shadow, not prevent a concurrent one — it would be a `detect-only` tier and lands only when a concrete need pulls it in.

### Try it, then harden

```bash
python -m examples.coherent_row.main               # offline, no keys — an in-memory substrate stand-in
python -m examples.coherent_object.main --baseline # see the silent stale act the binding catches
```

The demos run offline against a local coordinator with an in-memory substrate stand-in so the coordinator-mediated value (invalidation-before-act) is visible with zero setup. For production, point the same binding at a real Postgres / S3 and provision the least-privilege role/policy above. The tier-honesty conformance suite exercises both bindings against **real** substrates behind the `real_substrate` pytest marker (credentialed; `CCS_TEST_PG_DSN`, `CCS_REAL_S3_BUCKET`) — Moto/LocalStack are excluded because they serialize and would false-green a concurrency test.

CI runs the Postgres half on every pull request: the **Real Postgres** job runs `tests/adapters/test_coherent_row.py`, `tests/conformance/test_cross_process_coordinator.py`, `tests/conformance/test_pg_epoch.py`, `tests/conformance/test_pg_epoch_compare.py`, `tests/conformance/test_pg_fan_in.py`, `tests/conformance/test_pg_generation_bump_race.py`, `tests/conformance/test_pg_lost_commit.py`, `tests/conformance/test_pg_three_leg_negative_controls.py`, `tests/conformance/test_pg_tier1.py`, `tests/conformance/test_tier_honesty.py`, `tests/coordinator/test_postgres_liveness.py`, `tests/coordinator/test_postgres_provisioning.py`, `tests/coordinator/test_postgres_registry.py`, `tests/coordinator/test_registry_parity.py`, `tests/test_registry_selection.py` and `tests/two_host/test_one_machine.py` against a Postgres 17 server pinned by image digest, with only `CCS_TEST_PG_DSN` set. Since a real-substrate test skips itself without its variable, a guard (`tools/real_postgres_guard.py`) fails the job unless every test it lists as must-pass passed (five `CoherentRow` tests, among them an outside `UPDATE` that refuses the agent's compare-and-set and names the version that overtook it, the native compare-and-set conformance run, the checks of the provisioning script and of the registry binding that calls it, the selection tests (a coordinator started with its state in Postgres, its workspace pin and its start refusals, among them a pinned start on another store, one on a store upgraded from an earlier schema version and one on a store restored from a dump, through wrappers that run the server's own `pg_dump`, `pg_restore` and `psql`), five cross-process coordinator cases run with the coordinator's state in Postgres, the tests of the coordinator epoch, the commits whose answer from the store is lost, and the races between separate processes on one artifact of the coordinator's store) and only three skipped, each for its own reason: the limited-role trigger test (no `CCS_TEST_PG_LIMITED_DSN`), the real S3 arm (no `CCS_REAL_S3_BUCKET`) and the password-file login test against a server that asks for SCRAM passwords (no `CCS_TEST_PG_SCRAM_DSN`). The job is not a required check. The [walkthrough](usage/byo-substrate.md#7-prove-it-against-a-real-substrate) lists the tests and what the outside-write test does not prove.

## Workspace versioning & restore (`WorkspaceVersioner`)

Everything above keeps shared state *coherent while agents write it*. Workspace versioning answers a different question: an agent mutated a workspace whose members live in different backends — files on disk, objects in S3 — the attempt failed, and you want the workspace **back the way it was**, with per-member honesty about what can and cannot come back.

A **workspace checkpoint** is a named manifest over heterogeneous members, captured as a **skew-declared cut**:

- **Per-member capture.** One read per member records a restore pointer (the S3 versionId; the coordinator's content-state version for a file), a content fingerprint, and a timestamp. The checkpoint stores pointers and fingerprints — never a second copy of your bytes (S3 history lives in your bucket; file history in the coordinator's bounded retention).
- **The window is declared, not hidden.** Members are captured one at a time, so the manifest carries the capture window `[window_min, window_max]` rather than pretending the cut was instantaneous. After the window closes, every member is re-read once; any observed movement marks that member `dirty_during_window` — "not verified quiescent", never silently torn.
- **ABSENT is a fact.** A member missing at capture is recorded as absent — distinct from present-and-empty — and restore includes **delete legs**: a member captured absent that exists live is deleted to match the manifest (on a versioned bucket this mints a delete marker, so the object's history survives).

```python
from ccs.adapters.workspace import WorkspaceVersioner

wv = WorkspaceVersioner(service=service, owner=owner, file_resolver=resolver)
wv.add_file_member(source, "ws/notes.md")
wv.add_object_member(binding, "reports/summary.txt")   # a CoherentObject (S3)
wv.add_forward_only_member("actions/deploy-step")      # an action surface — named, not captured

checkpoint = wv.checkpoint("before-migration")         # pins on by default
report = wv.restore(checkpoint.record.checkpoint_id)
for member in report.members:
    print(member.member_path, member.outcome)          # per-member terminal truth
```

### Restore: one conditional leg per member, and it always concludes

`restore()` drives one conditional write per member under a **termination contract**: every member reaches exactly one terminal outcome, and the restore concludes with a frozen per-member report — never a livelock, never silent partial success.

| Outcome | Meaning |
|---|---|
| `restored` | the captured bytes landed via the member's conditional write — over whatever was live at that moment, including content committed after the capture; the report below says, per member, what that write discarded |
| `converged` | the live state already matched the manifest — nothing written |
| `conflict` | a live foreign writer won; the re-drive budget is bounded, and **the foreign writer's state survives the restore** (but see the note below on a `CoherentVolume` member) |
| `target_lost` | the captured version is no longer reachable (expired retention, a vanished S3 version), or the member itself can no longer be driven safely (its path became a symlink, a hardlink with an outside co-owner, or a non-regular file) — reported, never substituted |
| `forward_only_skipped` | a declared action surface (or an uncapturable member) — enumerated, skipped |
| `held_unconfirmed` | a write whose outcome could not be confirmed — held, never guessed |

**A `CoherentVolume` as a file member.** If you pass the `CoherentVolume` an agent writes through to `add_file_member`, every read the versioner gets back through it counts as that volume's last read of the file, and the volume's [write guard](#foreign-edit-guards) checks for out-of-band edits only since its last read or write. So an out-of-band edit the versioner reads at `checkpoint()`, or in a restore leg that ends `conflict` or `target_lost`, survives the restore but not the agent's next `write()` of the file, which lands over it with no `StaleView` ([#239](https://github.com/Cohexa-ai/agent-coherence/issues/239)). A read the coordinator refuses does not count, so this needs it to admit the read: for example, when the agent itself committed the file less than 5 seconds earlier. The `agent-coherence-workspace` command reads members without a volume and is not affected.

**What a restore does not promise.** A restore is not a merge, and nothing on this path refuses a write: a member whose content moved after the capture is put back over, and that later content is gone. What the run gives you is the record of it. Every leg already reads the live state to build its conditional write's comparand, and each member now carries that read as an **observation** in one of five states:

| Observation | Meaning |
|---|---|
| `observed_differs` | a live state was read, it differed from the capture, and the write discarded it — the only state that names the version overwritten and a digest of the content overwritten |
| `no_live_state` | the write landed on nothing (create-on-absent) — it discarded nothing |
| `present_not_comparable` | a delete leg's probe established that live state existed and destroyed it, but read no comparand — so it names neither version nor digest |
| `no_write_attempted` | the member reached its terminal without a write decision: converged, forward-only skipped, or absorbed before any write was issued (a wedged view, an exhausted re-drive budget). Also what a resumed member reports when its recorded outcome proves no write landed |
| `not_recorded` | this run holds no observation for the member. Either a leg ran and its outcome was lost — an unconfirmed commit, a reconciled unknown write, or a failure absorbed from inside the leg, any of which may have destroyed live state — or no leg ran and the recorded outcome does not itself prove none ever did. Never read it as clean |

Nothing was added to the substrate wire for this: the values ride the read each leg was already making, and on an S3 leg the ETag stays the comparand while the `versionId` is the pointer. The human report flags every state the exit code below can fire on, on that member's line: `overwrote-differing-content` — and, where the leg named one, `overwritten-version=<pointer>` — for `observed_differs`, `destroyed-uncompared-content` for `present_not_comparable`, and `overwritten-content-not-recorded` for `not_recorded`. The two states it does not flag are the two that exit code does not fire on, and their lines read exactly as they did before. Under `--json` each member carries a nested `observation` block (`state`, `pointer`, `fingerprint`) alongside the keys it already had. If you would rather a run like that be a failure, `restore --exit-nonzero-on-discarded-content` makes it exit `4` — see the exit codes below; it is read after the engine returns, so it reports the write and cannot prevent it. One caveat before you put it in a loop: the observation is not persisted, so re-running a restore that *did* write reports `not_recorded` for those members and exits `4` again, whatever the second run found. It answers "did this run discard anything", not "is this checkpoint settled", so it does not belong in a retry-until-zero script.

Each member's leg rides its own backend's arbitration: S3 legs are a native conditional write (`If-Match` — the substrate arbitrates a racing foreign writer); file legs are a version-checked write whose foreign-edit signal is **detection only** (`no-arbiter`) — a foreign edit racing a file restore is detected and reported as a typed conflict, never presented as substrate arbitration. Restore progress is durable, so a restore interrupted mid-way resumes idempotently when the same controller resumes it (the same owner in-process, the same session over HTTP): already-terminal members are skipped, and a member whose live state already matches concludes `converged` without a second write. Once the interrupted restore's registration has claimed the checkpoint, a resume under another controller is refused, as the next section describes.

**Two restores at once.** A `WorkspaceVersioner` runs its own restores one at a time, but nothing orders two restores of **different** checkpoints that overlap on a member when two versioners run them at the same time. Each leg compares only against the state it read, so both runs can report that member `restored` while only the last write is live. Run one restore at a time per workspace, or order restores yourself. Two restores of the same checkpoint do not overwrite each other's content: both put back the same captured bytes, and when their controllers differ, the second one's registration is refused `already_registered` ([who may restore](#who-may-restore-a-checkpoint-and-what-its-registration-accepts)).

### Who may restore a checkpoint, and what its registration accepts

After the member legs, a restore *registers* its written file members with the coordinator (`POST /workspace/restore/register`, or `CoordinatorService.register_workspace_restore` in-process): each member's artifact moves forward to the captured fingerprint and peers holding it are invalidated. A member whose recorded content already is the captured one, because the change the restore undid was made outside the coordinator, is skipped: its version does not move, and the restore ends the reads of it instead, as described below. That step is checked before it resolves or mints anything, and every refusal carries a typed `reason`:

| `reason` | When |
|---|---|
| `not_a_checkpoint_member` | a write names a path the checkpoint does not describe — typically a checkpoint id from an earlier round. `member_paths` names them |
| `fingerprint_mismatch` | the path is a member, but the write's fingerprint is not the one captured for it. A restore registers the captured bytes only |
| `not_the_receiver` | the checkpoint names a receiver and this controller is not it |
| `already_registered` | another controller registered this checkpoint first. The refusal does not say who |
| `epoch_stale`, `epoch_required`, `cas_unissuable` | over HTTP, to a coordinator on Postgres: the [number](#the-number-a-commit-names) the registration names is not the store's. Name the one your last `POST /workspace/restore/status` was answered with |

**Who is told that a file was put back.** A session that read a file before a restore wrote it holds content that is gone, so its read ends, whether or not the file's version moves. In strict mode its next edit is refused until it reads the file again. In warn mode nothing is refused, and its next read of the file carries the warning, as after any other session's commit; a session that edits first is not warned. What to know about it:

- Every session holding the file is asked to read it again, including one that read only the captured content, because the coordinator does not know which content a session read. A restore that finds the file already right ends no read. One whose write is refused has ended them already. A session that reads the old bytes in the instant they are being replaced can keep that read if the restore's process stops in that same instant.
- A session whose edit was already admitted when the restore ran keeps its claim, because its bytes may be landing. If that edit was built on the undone content, the restore does not stop it. A session with two edits of one file open at once is an exception where the first has committed the captured content itself: the restore then ends the claim of the second, and its commit is refused, in warn mode too.
- A write that is checked by version alone still succeeds where the version did not move, even when it was built on the undone content: for example `POST /hooks/post-edit-cas`, `/session/commit`, `/session/commit_all`, `/basis/commit` for a member that names no `content_hash`, or a warn-mode `write_cas_at` or `swg_write_cas`.
- Where the coordinator has other content on record than the checkpoint's, the registration's commit is what ends the reads. That is so when the undone change was committed through the coordinator, or when a session's read of the changed file was the first to record its content. The reads stay if that commit does not happen:
  - The registration is refused, usually `other_holder`. Running the restore again does not send it again, so send it yourself once the other session has finished. Name only the files that still hold the captured content. A file the other session has saved since would be recorded with content it no longer holds, and strict mode would then refuse to let anyone read it.
  - The run stopped after writing the file and before recording it. The resumed run finds the file right and does not register it.
  - The member ended `held_unconfirmed` or `target_lost` after its bytes had landed. Such a member is not registered.
- A restore can tell only the coordinator it runs against. The `agent-coherence-workspace` command keeps a database of its own and tells no running coordinator.

**The owner is provenance, not permission.** A checkpoint records who took it (`owner`), and nothing checks a restore against that: the point of a checkpoint is often that someone else restores it. To restrict who may, name a **receiver** when you take it — `WorkspaceVersioner.checkpoint(name, receiver=<their owner id>)`, or `receiver_session_id` on `POST /workspace/checkpoint`. Without one, any controller may register it, as before.

**The first registration claims the checkpoint.** Once a controller registers a checkpoint, a registration by any other controller is refused `already_registered`, while the same controller's retries commit nothing twice and come back with `retry_of_own_registration: true` — so "I registered this" and "someone else did" never look alike. The claim is kept even when the registration's commit is refused (a live holder, a fenced controller), so the same controller re-drives and no one takes the checkpoint over mid-retry. The claim is never released, transferred or timed out. A controller that claims a checkpoint and then stops (its process dies, its session ends, or a fence it cannot clear keeps refusing its commit) leaves the checkpoint registrable by no one else: a resume under a different identity, such as a new session over HTTP or a versioner with another owner in-process, is refused `already_registered`. Resume with the same controller where you can. Otherwise take a new checkpoint, knowing what it cannot do: it captures the workspace as it is now, including any members the stopped restore already wrote, so it neither registers those bytes nor brings back the state the claimed checkpoint captured. `GET /workspace/checkpoints` shows `receiver` and `registered_by` on a checkpoint that has them; a key is absent when it is unset (no receiver named, nobody registered yet), and `retry_of_own_registration` likewise appears only when true. In-process, `WorkspaceVersioner.restore` checks both before it writes anything and raises `CheckpointRegistrationRefused`; a rival claiming the checkpoint while a restore is already running is caught at registration instead, and that restore concludes with its registration `refused`. A restore that had nothing to register (every member converged, or only deletes and S3 members) still claims the checkpoint, so another owner's restore of it is refused the same way.

**The restore's progress is gated the same way.** `POST /workspace/restore/status` and `POST /workspace/restore/member` — where a restore records its status and each member's outcome, deletes included — refuse a session the checkpoint excludes with the same `not_the_receiver` / `already_registered` envelope (`{ok: false, reason, detail, member_paths: []}`), so no other session can conclude a checkpoint or record its members restored ahead of its receiver. These two routes make no claim; only a registration does.

**If you write the files yourself and drive these routes over HTTP**, the coordinator learns of a write only when you report it. Register every file you wrote, once its bytes are on disk and while it still holds them. When you resume a restore that stopped, register every file it may have written, including the ones it had recorded and the ones whose content you now find right.

- Registering a file ends the reads it has at that moment, your own included. Where the coordinator has other content on record, the registration's commit ends them; otherwise it moves no version and ends them directly. A request sent twice can ask the readers to read once more.
- Recording a member `restored`, `held_unconfirmed` or `target_lost` ends the reads as well, but only where the coordinator has the captured content on record, or none. It does not replace the registration.
- Registering a member already recorded `restored` ends no read unless it commits, because the record has ended them. If you record outcomes, record each file again whenever you restore the checkpoint or resume a stopped restore of it. A client that does not need the outcomes can register alone.
- A member recorded `restored` because you deleted its file ends no read.
- The registration's `invalidated` counts the reads that the registration itself ended.

**How far this holds.** Over HTTP the controller is derived from the request's `session_id`, so the receiver binding is as strong as that identity: when the receiver's session has claimed a [caller principal](#caller-principal), a register naming it must present that principal; when it has not, anyone holding the workspace secret can name it. In-process, the controller is whatever the caller passes. This separates writers that follow the protocol; it is not a security boundary.

### The honesty model: restore tiers and pin states

Every member carries a **restore tier**, derived from what its backend can actually promise — never asserted:

| Tier | Backend shape | What it honestly means |
|---|---|---|
| `restorable` | versioned S3 bucket (history + a per-version legal hold) | the captured version exists and a pin can back it |
| `restorable-unpinned` | file member over coordinator retention | history exists **now** and may expire — the retention window is a bound, not a pin |
| `forward_only` | unversioned bucket, action surface, unconfirmable pointer | described in the manifest, not restorable — stated at capture, not discovered at restore |

The durable truth is the **pair** `(restore_tier, pin_state)`. `restorable` is backed only by `pin_state="held"`; the pair `(restorable, unpinned)` — a capture whose pin legs haven't run, or a run that died before them — is rendered as **claimed-but-not-yet-backed**, never as a plain restorable state. Pins are fail-closed and loud: an S3 member whose bucket has no Object Lock configuration is durably downgraded to `restorable-unpinned` with `pin_state="pin_unavailable"` — the tier and the pin state land in one write, never silently.

**The file-member retention caveat, precisely.** File members ride the coordinator's [declared version retention](#version-retention-and-read-at-version), which is a bounded window (a count/age policy), not a per-version hold. A checkpoint pin on a file member **verifies** — it checks the captured version is currently retained and still matches its fingerprint — it **cannot extend** the window or exempt the version from the policy. If the version has aged out by restore time, the restore reports that member `target_lost` rather than restoring different content; expiry always surfaces, never silently. S3 members are the stronger case: their pin is a legal hold in *your* bucket on the captured version — the substrate's own retention, at your bucket's configuration and cost.

**Dropping a pin.** `WorkspaceVersioner.release_checkpoint(checkpoint_id)` releases the pins a checkpoint holds — the S3 legal holds it placed, and file members' verification pins. The manifest survives: this releases pins, it does not delete the checkpoint. Four things to know before calling it. It is **one-way** — a released member is terminal, `pin_checkpoint` will not re-drive it, and the captured version becomes eligible for lifecycle expiry and version-targeted delete from that instant. S3 members must be **re-declared on the versioner you release from** (`add_object_member`), through the **same binding and key that placed the hold**: the pre-flight only checks that an object member is declared at that member path, so a mismatched binding or key records the member `released` while the hold quietly survives. And a hold **shared** with another checkpoint survives until the last holder releases — with two bounds worth knowing, since a legal hold is a retention control: the sharing scan walks only that versioner's registry, so a holder recorded elsewhere (another workspace, a person, another tool) is invisible to it, and the scan alone cannot cover the instant between its last check and the drop itself — that instant is handled by re-reading *after* the drop and putting the hold back if a peer claimed it, so what remains is the narrower case where putting it back also fails, which is logged. Finally, it is **idempotent but not self-healing**: the release records `released` before it drops the substrate hold, so a crash or an untyped substrate error between the two strands a live hold on an already-terminal row — retrying `release_checkpoint` will not detect or repair it, since the row already reads terminal. Calling it **concurrently** fails differently, and no longer strands: two versioners releasing one checkpoint both decrement its pin refcount (two processes cannot both open a SQLite store for writing where `flock` exists), and the registry fails the surplus decrement with a `ValueError` — but that raise lands after the hold has already been dropped, so it costs you bookkeeping accuracy rather than a live hold. It does abort the rest of that checkpoint's members, which stay `held` for a later call. Treat a `ValueError` as "some members may have been released", never as "nothing happened". The recovery in both cases is calling `CoherentObject.release_legal_hold` directly on the binding, by version — the released row keeps the `native_token` you need for it.

**Binary members (v1 limitation).** A file member whose bytes are not UTF-8 text is refused at capture with a typed error — before anything persists. The file restore path rides a text wire, so capturing a member that could never be restored would be a silent over-claim.

### The CLI: `agent-coherence-workspace`

```bash
agent-coherence-workspace checkpoint before-migration --file notes.md --file plan.md
agent-coherence-workspace list
agent-coherence-workspace status <checkpoint-id>
agent-coherence-workspace restore <checkpoint-id>
```

Four verbs — `checkpoint` (with repeatable `--file` / `--forward-only`, and `--no-pin` for capture-only), `list`, `status`, `restore`. Every verb takes `--root` (override the workspace root; default walks up to the git root) and `--json` (machine-parseable output). `status` renders every member's `(restore_tier, pin_state)` pair — including the claimed-but-not-yet-backed label — plus torn-cut flags and restore outcomes; `checkpoint` output always carries the file-retention caveat. The CLI keeps its own durable state in `<root>/.coherence/workspace.db`.

**Verbs take turns.** The CLI keeps its store in `.coherence/workspace.db`, and a store has one writer (see **One writer per store**). `checkpoint` and `restore` hold it for their whole run; another verb that writes waits up to 30 seconds for it, then exits `2` with `reason` `store_held`. `list` and `status` open the store read-only and do not wait for a verb that writes; when the store does not exist yet or needs a writer to open it (an older schema, or recovery after a crash), they open it as a writer and wait like any verb.

Under `--json`, every error path *also* emits a one-line JSON envelope on stdout — `{"kind": "error", "exit_code": …, "reason": …, "message": …}` — so a script never has to parse stderr prose; the human message stays on stderr unchanged. Capturing a second checkpoint under an existing name is never refused (names are labels, not unique keys), but the prior ids are printed so the ambiguity is never silent — `status` and `restore` always target an id, not a name.

Exit codes:

| Code | Meaning |
|---|---|
| `0` | the verb succeeded (restore: concluded with no member in `conflict` / `target_lost` / `held_unconfirmed`) — never a claim that nothing was overwritten: a restore that put a member back over content committed after the capture also exits `0`, and says so per member in the report |
| `1` | not in a git repository, or a validation error (no members, a `..` traversal in a member argument), or a typed contention error |
| `2` | a typed refusal: another verb kept the store past the 30-second wait (`store_held`), a non-UTF-8 member, an unknown checkpoint id, a checkpoint bound to another receiver or already registered by another controller, a persist failure, or a member path that fails containment at access time — a workspace escape, a symlink component, a hardlinked regular file with a co-owner outside the root, a non-regular file (FIFO, socket, device), or a path with a `.coherence` component at any depth, in any letter case; or a `.coherence` that is a symbolic link or not a directory, or holds a link, FIFO, socket or device directly inside it, refused before anything in it is opened, with `reason` `coherence_dir_refused` (see [`.coherence` must be a real directory](#coherence-must-be-a-real-directory)) |
| `3` | the restore **concluded**, but at least one member ended in `conflict` / `target_lost` / `held_unconfirmed`, or the restore registration was refused — the per-member report on stdout is the truth; the exit code just tells you to read it |
| `4` | opt-in, and only with `restore --exit-nonzero-on-discarded-content`: the restore concluded clean by the codes above, but at least one member's write discarded content the checkpoint did not hold, or the run holds no record of what that member's write overwrote. Without the flag the same run exits `0`, and both producers of `3` take precedence over it. It is evaluated after the engine returns, so it reports the writes and never prevents one |

**Where a refusal lands.** A containment refusal at **capture** is a hard exit-`2` refusal with nothing persisted. The same refusal raised inside a **restore** leg is deliberately not: the termination contract absorbs it into that member's `target_lost` so every other member still concludes, and the refusal text becomes that member's outcome detail — exit `3`, never a checkpoint left stuck mid-restore.

**S3 members and the CLI.** S3 object members are captured and restored via the Python API shown above — their bindings carry credentials the CLI cannot (and should not) reconstruct. `restore` on a checkpoint with pending S3 members refuses cleanly and points you at the Python API; `status` and `list` still render those members honestly.

**The HTTP surface.** The coordinator serves the workspace verbs over local HTTP — `POST /workspace/checkpoint`, `GET /workspace/checkpoints`, `POST /workspace/restore/status`, `POST /workspace/restore/member`, and `POST /workspace/restore/register`. The Python API and the CLI do the same work in-process. Pin orchestration has no HTTP route by design: pins are placed and released through the Python API only — `pin_checkpoint` and `release_checkpoint`, described above — because the substrate bindings that hold them carry your credentials, and credentials never belong on the coordinator's wire.

### Try it

```bash
python -m examples.workspace_versioning.main             # the guarded demo
python -m examples.workspace_versioning.main --baseline  # loss-first, then guarded
```

Offline, deterministic, no API keys. `--baseline` first demonstrates the loss (no history, no pointer — the original bytes are unrecoverable), then the guarded arm prevents it: a file restore, an S3 If-Match restore, a delete leg restoring the ABSENT fact, a sustained foreign writer honestly reported as `conflict` (the foreign winner survives), and a forward-only member enumerated and skipped. Exit code `0` iff the whole contract holds — the exit code is the contract.

### For implementers: the conformance corpus

The workspace family ships in the packaged conformance corpus (`ccs.testing.substrate_conformance`), so a foreign implementation of workspace checkpoint/restore can be tested against the same scenarios ours is. Implement the `WorkspaceConformanceBinding` protocol and **declare your capabilities honestly** (`declares_versioned` / `declares_pinnable` / `declares_restart_survival`); the suite splits into **MUST-MATCH** scenarios every implementation must reproduce (one-winner restore arbitration, torn-cut detection, bounded termination under contention, restore-as-forward-commit, ABSENT-is-a-fact) and **DECLARED** scenarios pinned to your own declarations (versioned vs unversioned history, pinnable vs `restorable-unpinned`, restart survival) — a binding passes by satisfying observable outcomes, never by mimicking our internals. The corpus imports and runs without pytest; `pip install 'agent-coherence[conformance]'` adds it so skipped scenarios report as skips under your test runner. The restore-registration design is model-checked (`formal/tla/WorkspaceVersion.tla`, run in CI).

The native-CAS arm (`run_native_cas_conformance`) also checks what a refused bare `cas_write` reports: either no token or the token a read returns after the refusal, never the comparand it lost with. A binding that returns `CasConflict()` passes unchanged. A binding that sets `current_token` must report `None` when its read after the refusal returns the expected token (a re-inserted row, a content-hash token restored), since reporting it would invite re-driving the stale comparand; the corpus cannot provoke that case, so the rule is the implementer's to keep. Setting the field needs 0.17.0 or later.

The corpus's race scenarios run across real OS **process** boundaries: contenders are spawned processes rendezvoused at a barrier before their racing section, so a binding whose "compare-and-swap" is a read-then-write under an in-process lock is caught rather than false-greened — in-process serialization satisfies no clause of the contract. A binding that genuinely cannot be raced across processes (an in-memory fake) is not silently skipped; it declares the reason and the run report prints the exemption. Two further axes ship with the corpus. **Durability**: a binding's `CapabilityDescriptor` can declare the regime an acknowledged write survives (`in-process`, `process-crash`, or `os-crash`) together with the configuration facts the claim rides on; the corpus verifies the process-crash grade locally by SIGKILLing a writer after its acknowledged commit and reading the store back, while fsync-grade discrimination and managed-cluster failover runs are recorded as declared exemptions with their reasons rather than skipped. **The claim ladder** (`ccs.testing.claim_ladder`): every guarantee this project claims is a rung pairing its guarantee text with the exact claim-phrases in [What it guarantees](#what-it-guarantees) it backs and the tests that would fail without it — the repo's own suite resolves every named test at collection time and drift-guards that section in both directions, so a claim cannot outlive its proof, and no cross-host rung exists to claim.

**Freezing a live contender.** The same process harness
(`ccs.testing.process_harness`) can stop a contender mid-life and resume it,
which models a holder that stalls while still alive, such as one paused past
its heartbeat timeout. `run_park_after_ack(spec, while_parked, *, stop=True,
timeout_sec=60.0)` runs one contender, a top-level picklable function in a
`ContenderSpec`, which receives a `ParkContext` and calls `ctx.ack(value)`
exactly once. When the ack arrives the parent sends the child `SIGSTOP`,
confirms the stop, and calls `while_parked(value)` while the child cannot run.
It then sets the resume flag and sends `SIGCONT`; the child's `ctx.ack()`
returns, and what the contender returns comes back as `ParkResult.value`,
beside `acked` and `window` (what `while_parked` returned):

```python
from ccs.testing.process_harness import ContenderSpec, run_park_after_ack

def holder(ctx, root: str) -> dict:
    ...                   # take a write grant; heartbeat until ctx.resumed
    ctx.ack("holding")    # returns only once the parent resumes this process
    ...                   # commit, and return the answer as plain data
    return answer

result = run_park_after_ack(
    ContenderSpec(holder, args=(str(root),)),
    lambda acked: wait_for_the_reclaim(),  # yours; runs while the child is stopped
)
result.value  # the holder's post-resume answer
```

- `ctx.resumed` is safe to poll from the child's other threads, a heartbeat
  loop for example: it is already true when the child runs again.
- `stop=False` skips the two signals and the stop check and keeps the rest
  (the ack, the window, the resume flag), so a negative control runs the same
  steps without the freeze.
- The child is killed with `SIGKILL` on every exit. A raise in the child
  re-raises as `ContenderError`; a contender that returns without acking, or
  an ack, stop or post-resume value that does not arrive within `timeout_sec`,
  is a `HarnessFailure`. `while_parked` is yours to bound.
- Values cross a process boundary, so pass plain data: exception objects such
  as `CasVersionConflict` do not pickle.
- On a platform without `SIGSTOP` it raises `HarnessFailure`. A stop is a
  stall on one machine, not a network partition.

**Scope, honestly.**

- Single-host coordinator: checkpoints, pins, and restore progress live in local coordinator state and make no cross-host claims.
- Restore is over **artifacts, never effects** — files and objects come back; a sent message does not.
- File members are detection-only (`no-arbiter`); only backends with a native conditional write arbitrate. And restore is a **forward** commit carrying old bytes — versions strictly increase, history is never rewritten.
- Restoring with the `agent-coherence-workspace` command while a coordinator is running bypasses its sessions' grants: they keep their reads, and may not be told at their next read either. Have them read the restored files again. Strict mode refuses that read where the coordinator has other content on record, until a session commits the file, so restore against that coordinator instead where you can. The command warns when it detects a live coordinator; it does not refuse.
- Torn-cut detection has a tail window: a write landing in the final instants between the quiescence check and the manifest persisting can go undetected. And run one restore at a time: restores from different versioners are not ordered against each other ([two restores at once](#restore-one-conditional-leg-per-member-and-it-always-concludes)).

## Multi-artifact snapshot sessions

An agent that reads *several* artifacts one at a time can see a torn combination:
`plan.md` from before a peer's commit and `config.json` from after it. Each
individual read was current; the set never coexisted — read-skew. A **snapshot
session** pins a consistent cut of the artifacts you name, captured at a single
point, and serves every session read from that cut while peers keep writing.

Over HTTP, against a running coordinator (the same one `CoherentVolume` spawns):

| Endpoint | Request | Result |
|---|---|---|
| `POST /session/begin` | `{session_id, read_set: ["plans/plan.md", …]}`, and optionally [`must_be_new`](#the-number-a-commit-names) | `{session_token, cut: {path: version}, coordinator_epoch, retain_versions}` |
| `POST /session/read` | `{session_id, session_token, path}` | the artifact at its **pinned** version — never a newer one |
| `POST /session/commit` | `{session_id, session_token, path, content}` | wins only if no peer moved the artifact since the cut was pinned |
| `POST /session/heartbeat` | `{session_id, session_token}` | keeps the snapshot session's lease alive; it does not keep a write grant alive (see [which requests do](#reading-when-the-sweep-will-reclaim-a-grant)) |

Every session call carries both identifiers: `session_id` (your client identity,
from which the server derives the caller) and the server-minted `session_token`
(the handle to the pinned cut).

The `session_token` is server-minted and unguessable; the cut is an inspectable
`{path: version}` map, so you can see exactly which versions your session is
pinned to. In-process, the same surface is
`CoordinatorService.begin_session(read_set=…, owner=…)` →
`session_read(session_token, artifact_id, caller=…)` →
`session_commit(session_token, artifact_id, content, caller=…)`.

Semantics, precisely:

- **Reads serve only from the cut.** An artifact that was *not* in the pinned
  read-set is refused with a typed rejection (`artifact_not_in_cut`) — never
  silently served from live state.
- **Reads are non-mutating.** A session read grants no ownership and blocks no
  writer; peers keep committing while you read.
- **`coordinator_epoch` is the number of the cut.** A commit that names one sends the
  number the begin answered, never a later read's; see
  [The number a commit names](#the-number-a-commit-names).
- **Commits validate against the pinned base.** `session_commit` is a
  single-artifact optimistic commit: it wins only if the artifact's version still
  equals the cut's pinned version, and returns a typed, retryable conflict
  otherwise.
- **A conflict carries the generation pair only when there is a claim.** The
  conflict body of `/session/commit`, and each `per_artifact` member of a
  `/session/commit_all` conflict, carries `captured_generation` and
  `owner_generation` only when the committer has a recorded claim on the
  artifact (see
  [Reading a commit refusal's generation pair](#reading-a-commit-refusals-generation-pair)).
  A snapshot session commits as an identity minted from its token, which
  records no claim, so in practice its conflicts carry neither key. The keys
  are never sent as `null`: absent keys mean no recorded claim, or a
  coordinator through 0.15.0, which sends neither, and say nothing about the
  claim.
- **A begin that times out gives you no session.** A `/session/begin` the
  coordinator could not answer within its 4-second budget answers
  `{"ok": true, "degraded": true}` with no `session_token`, so retry the
  begin. Usually nothing was opened. A begin that was already opening its
  session when the deadline passed can still open one you cannot use; it
  counts against the coordinator's open-session cap until the liveness sweep
  reaps it (see
  [When the registry is busy](#when-the-registry-is-busy)).
- **Sessions fail closed.** Pins have a bounded lifetime backed by a heartbeat
  lease. A session whose heartbeat lapses — or that is lost to a coordinator
  restart — is invalidated: later reads return a typed `session_invalidated`
  rejection telling the agent to re-establish, never a quiet fall-through to
  whatever is current. A token that was never a session at all (malformed, or
  never opened) is distinguished as `session_not_found`.
- **A dropped session's committer is forgotten.** A session commits as an
  identity minted from its token. Once the coordinator drops the session, as
  its liveness sweep does after the heartbeat lapses, that identity can never
  commit again, so the coordinator forgets its state on each file and its
  heartbeat, and `/status` stops listing it. A restart by itself forgets
  nothing.
- **Bytes vs versions.** When the coordinator retains version bodies
  ([version retention](#version-retention-and-read-at-version)), a session read
  serves the pinned bytes directly. Otherwise it returns the pinned version and
  content hash as a typed signal, and the caller fetches the exact pinned bytes
  from its own data plane.

The no-torn-read property is model-checked: `NoReadSkewWithinCut` and
`PinAlwaysRetained` in `formal/tla/Snapshot.tla`, part of `make tla-check`, which CI runs
as three parallel jobs.

**Honesty boundary.** Snapshot sessions prevent **read-skew** — torn reads across
artifacts. They do not add write-skew prevention: commits validate per-artifact
against the pinned base, so two sessions that read one cut and write *different*
artifacts can still interleave. Single coordinator, single host.

## Effect fence over HTTP

An agent reads a shared artifact, decides something from it, and then fires an
effect that escapes the process — a deploy, a webhook, an opened PR, a charge.
Between the read and the effect the input can move underneath it, or the
authority it was read under can be taken away. The coordinator answers that
question directly, for any client that can make an HTTP request:

**`POST /hooks/effect-fence` — may this effect still fire, and if not, why?**

One artifact per call, against a running coordinator (the same one
`CoherentVolume` spawns). The route is a pure query: it grants nothing,
registers nothing, and heals nothing it checks — so a hold is level-triggered.
Asking again changes no state and gets the same answer until you actually
recover.

**Authentication.** This route carries the same two checks every coordinator
route does, and both run before it: the request must come from a loopback or
allowlisted host, and it must present the coordinator's bearer token —
`Authorization: Bearer <secret>`, where the secret is the contents of
`.coherence/hook.secret` in the workspace the coordinator was started for.
That file is created `0600`, so "any client" means any client running as the
same OS user, not any client on the network. A wrong or missing token answers
`401` and a non-allowlisted host answers `403`; by the rule below, your caller
treats both as a hold, so a misconfigured client fails closed rather than
firing.

### Request

| Field | Type | What it is |
|---|---|---|
| `session_id` | UUID string | Your client identity. Grant standing is **per session**, so the fence cannot answer without it. |
| `path` | string | The workspace-relative artifact whose state gates the effect. |
| `expected_version` | integer | The version you captured when you read the input. Sent as a JSON number, never a string — and never `0`, which is the "could not resolve" sentinel. |
| `expected_generation` | integer **or** `null` | The ownership generation you captured beside the version. |
| `content_hash` | 64-character lowercase hex | The digest of the bytes you actually hold. |
| `agent_id` | string, optional | A subagent id, as on every hook route; it makes a subagent its own coherence peer rather than part of the parent session. |

All five non-optional fields are required on every call. **Name them all**: a
client that omits one gets a `400` telling it which, not a verdict — and a
client that omits `session_id` in particular could otherwise spend a long time
reading holds it can never clear, because the answer depends on which session
holds the grant.

If your client has claimed a [caller principal](#caller-principal) for
`session_id`, send it in the `Coherence-Caller-Principal` header: this route is
require-class, so a request naming a claimed session without it answers `400`.

**Omitted and `null` are different answers for `expected_generation`, and the
difference is the point of the field.** Leaving the key out is a client that
never captured the comparand; no number of identical retries supplies a value
it does not have, so the route answers `400`. The key present as `null` is a
captured *fact* — "the coordinator I read from confirmed no generation" —
which is representable, flows through, and holds under
`generation_unconfirmed`.

**The content hash, exactly.** `content_hash` is a lowercase sha-256 hex digest
over the exact bytes the caller holds, with no normalization — no re-encoding,
no line-ending translation, no trailing-newline or whitespace fixup — so hash
the byte sequence you read, exactly as you read it. The server checks only that
it is 64 hex characters, so a client that hashes a decoded, re-encoded or
tidied-up copy is not told it picked the wrong convention: it simply never
matches what the coordinator recorded, and every call it makes holds wearing
the same reason a genuine conflict would.

### Capturing the comparands

The fence compares what you captured when you read the input with what the
coordinator holds now, so the capture comes first. When you read the file the
decision is derived from, hash the bytes you read and add
`"want_owner_generation": true` to a `POST /hooks/pre-read` for the file:

```json
{"session_id": "<uuid>", "path": "plan.md",
 "content_hash": "<sha-256 of the bytes you read>",
 "want_owner_generation": true}
```

`/hooks/pre-read` takes the same bearer token as the fence. A first read of a
tracked file answers:

```json
{"status": "fresh", "version": 1, "owner_generation": 0}
```

Send `version` as `expected_version`, `owner_generation` as
`expected_generation`, and the same hash as `content_hash` (see the first
item below). Where the pair sits
depends on the answer. Check the first two rows before the others: a degraded
answer and a strict-mode deny look like the fresh and stale answers below them.

| `/hooks/pre-read` answers | `expected_version` | `expected_generation` |
|---|---|---|
| `"degraded": true` | none: the check did not run; capture nothing and send the pre-read again | none |
| a strict-mode deny: `hookSpecificOutput.permissionDecision` is `"deny"` | none: the read was refused. The deny also says `"status": "stale"` and carries a `summary`, but no `owner_generation`; recover as described below | none |
| `"status": "fresh"` with a `version` | `version` | `owner_generation` |
| `"status": "stale"`, a stale-read warning | `summary.current_version` | `owner_generation` |
| `{"status": "fresh"}` with no `version` | none: the coordinator holds no record of the path (usually because it is not tracked). There is nothing to send, so do not fire; the fence holds on it with `input_vanished` | none |

Without `want_owner_generation`, no answer carries `owner_generation`. A stale
answer carries `summary.current_version` and `owner_generation` from one
snapshot, so the pair always describes the same state.

- **Check the file yourself just before the fence call.** Hash the file just
  before the call and compare that hash with the hash of the bytes you decided
  from. If they differ, the file changed after your read: do not fire, read it
  again and re-decide. The route never reads the file. It compares the
  `content_hash` you send with the coordinator's record. After an editor, a
  script or a person changes the file without a commit through the
  coordinator, the hash from your read still matches that record, and the
  fence answers `proceed`. Keep the hash of the bytes you decided from as
  `content_hash`, not the new one. If you read the file between a peer's
  commit and that commit's disk write, the hash of the bytes you decided from
  is what makes the fence hold, and a hash of the bytes that landed later
  would get `proceed`. `gate()` and `swg_gate` read the file themselves and
  hold such a change.
- **Use one identity for a capture and its fence**: the same `session_id` on
  both calls, and the same `agent_id` if you send one. Grant standing belongs to
  that identity, so a fence call under another one answers about a grant you do
  not hold.
- **After a strict-mode deny, capture again under a new `agent_id` with the
  same `session_id`.** A capture's pre-read sends `want_owner_generation`, so
  its deny stays in place: the deny never re-grants, and every later pre-read
  under the denied identity is refused the same way. Re-read the file, hash it
  again, and capture and fence under the new `agent_id`, as
  `CoherentVolume.reacquire()` does. Keeping the `session_id` keeps a claimed
  caller principal valid. Only a Claude Code hook read, which sends none of
  `want_owner_generation`, `verify_only`, `name_kind`, `want_registration` and
  `want_coordinator_epoch`, is admitted after one deny; see [After a strict-mode stale deny](#after-a-strict-mode-stale-deny).
- **Send the hash on the pre-read.** The coordinator records a file's content
  claim from the hash on the pre-read that first registers the file. A file
  first registered some other way holds no claim yet: by a pre-read with no
  hash, by a Bash command that reads it in a Claude Code session, by an edit
  before the file's first commit, or by a `/session/begin` read set that names
  it. The next admitted pre-read that sends the hash records one, at the version
  the file has, so that same answer is enough to fence with. A claim, once
  recorded, is replaced only by a commit. No pre-read records one:
  - once the coordinator has admitted an edit of the file, by any session,
    yours included. An edit that is open, or that ended without a commit, can
    leave part of itself on disk. An edit it did not admit is a change made
    outside the coordinator. It cannot tell two edits that ended without a
    commit under an older coordinator: one admitted before 0.14.1, and one
    that, up to 0.18.0, another agent's failed edit ended and whose own attempt
    was then ended;
  - when it sends `verify_only`;
  - for a file first registered with 64 `f` characters as its hash, or when it
    sends that placeholder itself. It is no content's hash, and only a commit
    replaces it;
  - on a record that was merged at coordinator start from two
    [spellings of one file](#one-file-many-spellings) with no content recorded;
  - on a coordinator from before 0.18.0, or on one from 0.18.0 that
    [keeps its state in Postgres](#keeping-coordinator-state-in-postgres).
    There, make a hashed pre-read the file's first touch: only the pre-read that
    first registers the file records a claim.

  For such a file the fence holds with `content_claim_absent` until it has a
  claim: a commit through the coordinator records one, and it moves the version.
  That costs every other reader of the file: their captures go stale and each
  has to capture again (on a strict-mode file, under a new `agent_id`).
- **Optionally, claim a [caller principal](#caller-principal)** if you want the
  fence to refuse a request that names your session without your principal,
  such as one carrying a copied session id. Then send the
  `Coherence-Caller-Principal` header on both calls.

### Response

Always HTTP `200` for a protocol outcome, in one of exactly two shapes:

```json
{"verdict": "proceed"}
{"verdict": "hold", "reason": "version_moved"}
```

`proceed` means every leg of the fence affirmatively cleared. `hold` always
carries a `reason` drawn from the vocabulary below.

Two degraded holds add `"degraded": true` and a `held_by` field naming which
arm answered — `watchdog_timeout` (the handler was abandoned before it compared
anything) or `handler_error` (the handler raised). Both report
`version_unconfirmed`, because a handler that ran no comparison resolved no
version. A client needs only `verdict`; `held_by` is for whoever is looking at
the coordinator.

A request that never reached a verdict is `400 {"error": "<what to send>"}`,
naming each missing or malformed field in its own words (`missing
expected_version`, `missing content_hash`, `content_hash must be 64 hex
characters (sha-256)`, and so on). **A malformed request is never a hold.** A
hold invites a retry, and a retry cannot supply a comparand the caller never
captured — so the fixable and the unfixable stay different answers on the wire.

### Anything that is not a verdict is a hold

The fence is a safety property only because the *absence* of a `proceed` stops
the effect. On the caller's side, every one of these is a hold and the effect
does not fire: a connection failure or a timeout; any status other than `200`;
a `200` body with no `verdict`; a `verdict` you do not recognise; and a `404`.

A `404` is what a coordinator that does not implement this route answers, and
one such coordinator ships today: **the sibling Node coordinator backend does
not implement `/hooks/effect-fence`**. There is no handshake to ask first and
none is coming — the `404` is the whole answer. An unimplemented route is a
visible gap; two coordinators quietly disagreeing about whether an effect may
fire would not be.

### Hold reasons — the published vocabulary

These strings are the wire contract, shared by every surface that answers this
question. **Reasons may be added; an existing one is never renamed or
repurposed.** Match on the whole value (`reason == "version_moved"`), never on
a substring of a human-readable message, and treat a `hold` whose `reason` you
do not recognise as a hold — a later coordinator may split a case out of the
residual bucket, exactly as `read_denied` and `content_claim_absent` were split
out of it, or split a case out of another reason, as `split_pair` was split out
of `read_denied`.

Each reason names who established it — the **coordinator**, from state only it
can see, or the **caller**, from state only *it* can see — and each has its own
recovery. They are not interchangeable: "re-read your bytes", "write the file
once" and "call an operator" are different answers, and telling them apart is
why some of these reasons exist. After a refused `swg_gate`, follow its
`next_step` instead of the last column: a `swg_reacquire` ends the reads of
every other file the decision used (see the two `stale_view` rows of `swg_gate`
in [What `swg_write_cas` and `swg_read` answer](#stale-write-guard-fs-mcp-server)).

| `reason` | Established by | What it means | How you clear it |
|---|---|---|---|
| `version_moved` | the coordinator | a peer committed a newer version than the one the decision was derived from | re-read the input, re-decide, re-gate |
| `split_pair` | the coordinator | it refused the re-validate read because the bytes are not the content it records at that version, which has not moved: a peer's `write()` whose bytes landed before its commit, a change made outside the coordinator, a commit's disk write failed, or a `write()` whose commit did not reach the coordinator (strict mode). The `StaleView`'s `reason` is `split_pair` too | re-gate for up to about a minute first: a peer's write still landing clears by itself, or moves the version. A hold that outlasts that can be another session's open edit, and a `write()` takes the file from it: reacquire, which gives back this volume's own holds, then run `agent-coherence-status --root ROOT`, with `ROOT` this volume's root (for a `remote_endpoint` volume, run it where its coordinator runs, with that coordinator's root). It may list the file in another spelling that opens it, under the path a link leads to, or with the middle of a long path cut out. While it shows a session holding the file `EXCLUSIVE` or `MODIFIED`, or does not list the file, which means it cannot tell, wait and re-gate, and report it after 30 minutes. Otherwise it is a change the coordinator has not recorded, and a reacquire alone does not clear it, because it does not record the bytes on disk: reacquire, `write()` the bytes it returns (or your merge of them) to record them, then read, re-decide and re-gate |
| `read_denied` | the coordinator | it refused the re-validate read outright — this view is invalid (strict mode; on a strict-mode workspace this is how a reclaim usually surfaces) | reacquire, take a fresh read, re-decide, re-gate |
| `grant_reclaimed` | the coordinator | both generations are confirmed and they differ: a sweep reclaimed the grant the decision was read under, while the version never moved | reacquire, re-decide, re-gate |
| `grant_preempted` | the coordinator | neither comparand moved, yet the re-validate read was served without a standing grant — a peer's write-claim acquire took the grant with no commit behind it yet | reacquire. A bare re-ask holds again: the fence does not re-grant on the read it checks with |
| `content_claim_absent` | the coordinator | it records no content claim for this artifact at all, so it cannot vouch that the bytes in hand are the content at the version it reports | send the hash on the pre-read: an admitted one records the claim, unless an edit of the file was already started through the coordinator, or the coordinator is from before 0.18.0, or from 0.18.0 with its state in Postgres: those two record it only on the pre-read that first registers the file (see [Capturing the comparands](#capturing-the-comparands)). There a re-read does not add one. A commit through the coordinator does (`/hooks/pre-edit`, then `/hooks/post-edit` with the bytes' hash), but it moves the version: capture the comparands again before you re-gate, and every other reader of the file has to capture again too. If a session is still editing the file, wait for its commit instead: a write of yours takes the file from that edit. In Python, `reacquire()`, check that the bytes it returns are what the file should hold, `write()` them once, then read, re-decide and re-gate; over MCP, follow the deny's `next_step`. **Not an operator's problem** — this reason exists so this case stops arriving as `generation_unconfirmed` |
| `input_vanished` | **the coordinator or the caller** — see below | there is no establishable current state for the input | re-establish the input, then re-gate |
| `version_unconfirmed` | the coordinator | it resolved no version at all: a degraded read, or one of the two degraded arms above | restore the coordinator's health, then re-gate. A re-read will not clear it |
| `generation_unconfirmed` | **the coordinator or the caller** — see below | the residual bucket: no confirmed ownership generation | reacquire and re-gate **first**, for up to about a minute — that clears the recoverable forms, a peer's compare-and-swap commit whose bytes are still landing among them. Do not write the file before that: the write can replace that commit. If it still holds after that, the bytes on disk may be an edit the coordinator never saw: check that they are what the file should hold, write them once through the coordinator, then read, re-decide and re-gate. A hold that survives that too is a coordinator too old to answer: check its version and restart it on the installed one |

**`input_vanished` has two establishers, and both are in the contract.** They
mean the same thing — there is no establishable current state for the input —
and they are established from opposite sides:

- **The coordinator** answers `input_vanished` over the wire when it holds no
  record of the artifact: the path is not tracked, it is tracked but was never
  observed, or its row vanished between the lookup and the read. Recovery is to
  get the path tracked and read once through the coordinator, so a record
  exists to compare against.
  Only `POST /hooks/effect-fence` answers this way. The verification read
  behind `gate()` and `swg_gate` registers a tracked path the coordinator
  holds no record of at version 1 and grants the caller `SHARED`, so they
  proceed for an input captured at version 1, even when the file changed
  after the capture, hold `version_moved` for a later capture, and leave the
  record and the grant behind
  ([#792](https://github.com/Cohexa-ai/agent-coherence/issues/792)).
- **The caller** establishes it itself when its own input no longer exists. The
  coordinator cannot see your workspace, so it will never report this for you;
  detect it and treat it as a hold under this same identifier. Recovery is to
  recreate or re-point the input.

**`generation_unconfirmed` likewise.** The caller establishes it by sending
`expected_generation: null` — its own read confirmed no generation. The
coordinator establishes it when it cannot confirm one now: a degraded read, an
out-of-band edit it could not confirm, or a coordinator too old to report
generations at all. `gate()` and `check_fence()` also hold here on a coordinator
that reports a generation but does not say whether it records the file's content,
which is every one from v0.14.0 to v0.16.x: they cannot tell a file with no
recorded content from one whose bytes match. There `swg_read` answers
`owner_generation` `null`, and `swg_gate` refuses that with `missing_comparand`
instead. The bucket is deliberately *not* a clean
permanent-versus-transient signal, which is why the recovery is retry-first.
Persistence across about a minute of *successful* reacquires and then one checked
write is the signal that a person is needed.

**Which reason you get when several apply.** The legs are evaluated in a fixed
order and the first match is the answer: `input_vanished`,
`version_unconfirmed`, `version_moved`, `split_pair`, `read_denied`,
`content_claim_absent`, `generation_unconfirmed`, `grant_reclaimed`,
`grant_preempted`. The order is
part of the contract — a state that matches two legs has one right answer, and
an implementation that reorders them answers a different question.

### The same fence, three surfaces

| Surface | Call | Reach |
|---|---|---|
| Python | `gate(volume, path, decide=…, effect=…)` | in-process; holds raise `StaleView` carrying `hold_cause` |
| MCP | `swg_gate` | any MCP client; holds come back as a typed deny |
| HTTP | `POST /hooks/effect-fence` | any client at all — no Python, no MCP |

All three ask one classification, so a reason means the same thing on each.
They do not look at the same inputs. `gate()` and `swg_gate` read the file at
the effect boundary, so they hold a change made outside the coordinator, as
`split_pair` on a managed (strict-mode) file. `POST /hooks/effect-fence` never
reads the file. It compares the `content_hash` you send with the
coordinator's record, so a change made outside the coordinator since your
read still gets `proceed`. To catch it, hash the file again just before the
call and compare that hash with the one you read (see
[Capturing the comparands](#capturing-the-comparands)).

All three answer `content_claim_absent` for a file the coordinator records no
content for. The HTTP route reads the coordinator's record. `gate()` and
`swg_gate` learn it from their own read, whose answer names the ownership
generation and a `null` `registration` for such a file. That read compares and
records nothing. The read you decided from, `gate()`'s first one or your
`swg_read`, sends the file's hash and has recorded the content where it could
([when](#capturing-the-comparands)), so only the other files hold. Before this
release they treated such a file as unchanged and proceeded, whatever it held.

The coordinator keeps advisory counts of how many fence calls it answered and
how many of those held, as instrumentation for whoever runs it. They are
advisory rather than auditable, and nothing in a client's decision path should
read them.

### Scope, honestly

The fence *orders* an effect; it never rolls one back. It answers before the
effect fires and does not undo it afterwards, so for an escaping effect there
is a residual check→fire window it narrows but cannot close. Single host,
single coordinator, and cooperative — an effect that never asks is never held.
Over HTTP the fence knows the file's bytes only through the hash the caller
sends. The route never reads the file, so it does not see a change made
outside the coordinator since the caller's read. The caller catches that
change by hashing the file again just before the call and comparing that
hash with the one it read.

**A narrower gate this vocabulary does not govern.** The coordinator also
offers a session-based gate in Python — `CoordinatorService.effect_gate`, which
pins a read-set and re-validates every member's *version* at the effect
boundary, holding the effect if any moved, whether the effect is a callable or
a commit of one of the members. In the commit form the check and the commit
are one step for every writer that goes through the same coordinator. A second
read-write handle on the same store, which could change a member other than the
one written, is refused at open wherever `flock` exists (see **One writer per
store**). It checks versions only: it does not apply the grant-standing leg, so
a peer's write-acquire that preempts the session's grant without moving any
version lets that gate fire where this fence holds. It is in-process Python
only — no HTTP route and no tool reaches it — and it answers in its own
fired/held result types, not in the vocabulary above.
With `effect=`, a session that ends after `decide`'s last read, for example
one the liveness sweep reaps, does not stop the effect: the re-validate step
compares the members' versions, not whether the session is still live, so with
no member moved the effect fires. A read through the session after it ended raises
`SessionInvalidated`, and the commit form refuses at its commit and writes
nothing ([#463](https://github.com/Cohexa-ai/agent-coherence/issues/463)).

**A verdict, not a record.** `POST /hooks/effect-fence` answers whether the
effect may fire and records nothing about the effect or its outcome: a request
that also carries `idempotency_key` or `payload_digest` gets the same answer,
and the answer never carries a record. `CoordinatorService.effect_gate` called
with `effect=` records nothing about the effect either, and when the effect
raises, the same exception propagates out of the gate. So once the answer is
`proceed`, a timeout or failure inside your effect leaves its outcome unknown,
and a later `proceed` on the same input is not evidence that the effect did not
fire. A timeout of the fence call itself is a hold, as above; a timeout of the
effect after a `proceed` is not. To be able to tell after a timeout or crash
whether the effect already ran, keep its outcome in an
[effect-outcome record](#effect-outcome-record), begun before the effect and
settled after it.

**Recording the outcome over HTTP.** The same coordinator keeps that record
for any HTTP client: `POST /hooks/effect-begin` before the effect,
`POST /hooks/effect-settle` once its outcome is known, and
`POST /hooks/effect-record` to read a key back. Unlike this route, all three
require the caller principal of the session they name, and their refusal
reasons are the record's own, listed in
[Refusals and what to do](#refusals-and-what-to-do). See
[The record over HTTP](#the-record-over-http).

## Basis check

A check, a review or an approval reads several shared files, records what it
read, and is acted on later, sometimes from another process. Before the act
lands it needs one answer: is every input still the version it read? A
**basis** is that record. For each input it names the path, the version read,
and the registration of the record the read came from.

- `check_basis` answers `proceed` or `hold` for the whole basis at one instant.
  A hold names every input that moved, the version it was read at, its version
  now, and why.
- `commit_if_basis` writes one target by compare-and-swap only while the whole
  basis and the target's expected version are unchanged, in that same instant.
  It never rewrites the other inputs, so every other reader's recorded versions
  stay current.

Both are offered in process (`CoordinatorService`), over HTTP on the Python
coordinator (`POST /basis/check` and `POST /basis/commit`), and on
`CoherentVolume`. The Claude Code plugin's Node coordinator serves neither; see
[What the basis check does not do](#what-the-basis-check-does-not-do).

The other guards answer a different question:

| Guard | Why it does not answer this one |
|---|---|
| `gate()`, `swg_gate`, `POST /hooks/effect-fence` | one input per call, and `gate()` captures the version at its own call, after an earlier edit |
| one fence call per input | the first hold ends the loop, so it names only the first moved input; it also consults grant state, so a record written only by compare-and-swap needs a reacquire first |
| a [snapshot session](#multi-artifact-snapshot-sessions) | pins its inputs when it begins, not when the check read them |
| `atomic_publish` over every input | holds on a moved input, but rewrites every input when it lands, which makes every other reader's recorded versions stale |

`python -m examples.basis_gate.stale_check` and
`python -m examples.basis_gate.stale_approval` run each of these against a peer
that edits two inputs between the read and the act (offline, no keys; see
[`examples/basis_gate/README.md`](../examples/basis_gate/README.md)).

### Recording a basis

```python
from ccs.adapters import CasCommitResult, CoherentVolume
from ccs.core.basis import BasisMember

vol = CoherentVolume(root, managed=("tasks/**",))

# Record: the bytes, and a member naming the path, the version and the registration read.
plan, plan_member = vol.read_for_basis("tasks/plan.md")
budget, budget_member = vol.read_for_basis("tasks/budget.md")
approvals, approvals_version = vol.read_with_version("tasks/approvals.md")
basis = [plan_member, budget_member]

# A member is plain data: hand it to another process and rebuild it there.
fields = [member.to_wire() for member in basis]
basis = [BasisMember(**member) for member in fields]

# Later: are they all still what was read?
answer = vol.check_basis(basis)
if answer.answer == "hold":
    for moved in answer.moved:  # every moved input, not just the first
        print(moved.path, moved.expected, moved.current, moved.reason)
    # answer.recovery: "rederive" (read again and redo the work) or "retry"

# Or land the result only while they all are, built from the bytes recorded above.
outcome = vol.commit_if_basis(basis, "tasks/approvals.md", approvals_version,
                              approvals + b"approved\n")
if isinstance(outcome, CasCommitResult):
    print("committed at version", outcome.version)
```

`BasisMember(path, version, registration=None, name_kind="file", *,
content_hash=None)`, from `ccs.core.basis`, is frozen and checked when it is
built: `path` is a non-empty string; `version` is an integer from 1 to
9223372036854775807, never a `bool` and never `0`, the "could not resolve"
sentinel; `registration` is a UUID, as a `UUID` or a string, kept in canonical
dashed form; `name_kind` is `"file"` or `"key"`; `content_hash` is `None` or a
lowercase SHA-256 hex digest (see
[Naming the content hash of what you read](#naming-the-content-hash-of-what-you-read)).
A member that could only hold is never built. Its fields are its wire form:
`to_wire()` returns them as a dict, with `content_hash` only when one is named,
and `BasisMember(**fields)` or `BasisMember.from_wire(fields)` builds the
member again. A member that `read_for_basis` returned over https also keeps the
[coordinator epoch](#the-number-a-commit-names) of its read; one built again has
none.

**The registration** is an opaque string that changes when the path's record
is registered again. A path that is deleted and registered again restarts at
version 1, so without it a member recorded at version 1 before the delete would
match the new record. On the Python coordinator it is the record's id: the
coordinator gives every record it registers a new id, so a delete followed by a
new registration, a store reset, or a merge of one file's spellings at start
gives the path a new one. In process on the in-memory registry it is a token
minted at every `register_artifact`, including one that replaces a record under
the same id, as `CCSStore` does when it writes a deleted key again.

**On `CoherentVolume`**, `read_for_basis(path)` returns the bytes and a member
naming the path as the volume resolved it, the version the coordinator
confirmed, and the registration of the record it read. A remote volume records
its members as keys (`name_kind="key"`), every other volume as files, and a
volume refuses a member of the other kind. It never returns a member that could
only hold: it raises, in both `on_error` modes, checked in this order:

1. no coordinator attached, an answer that confirms nothing (no answer, a
   `degraded` answer, the failure envelope), or no version because the file is
   not tracked: `CoherenceError` (a strict read raises its own typed error for
   the failure first);
2. a strict-mode refusal: `StaleView`; `reacquire()` and read again;
3. bytes that are not the content the coordinator records at that version: the
   split-pair `StaleView`, whose `reason` is `split_pair`;
4. an answer with no registration: `BasisCheckAbsent`, because the coordinator
   does not serve the basis check;
5. a `null` registration: `CoherenceError` saying the coordinator holds no
   content for the file yet. Reading again does not change that. A commit of
   the file through the coordinator (`write()`, `write_cas` or `write_cas_at`)
   records its content, and a read after that commit records the member. If
   another session is editing the file, wait for its commit instead of writing.

The bytes become the volume's foreign-edit baseline only once every check
passed. `read_with_version` and `read_with_version_generation` are unchanged.

**In process**, `CoordinatorService.basis_member(artifact_id)` records a
member. It returns a `BasisMemberRead` (`ccs.coordinator.service`) read at one
instant and granting nothing: `member`, with the record's name as its path;
`content_hash`, the record's hash; and `content`, the stored body when the
record has no hash or the body's hash is the recorded one, else `None`. The
SQLite registry stores no body, so there `content` is always `None`. Act only on
`content`, or on bytes whose hash is `content_hash`: on the in-memory registry a
commit that passes only a hash leaves the previous body in place. An unknown id
raises `CoherenceError`. In process every member needs its registration, since
the service finds each member by it.

**Over HTTP**, a pre-read that sets `"want_registration": true` reports the
registration beside the version; see
[Asking a pre-read for the registration](#asking-a-pre-read-for-the-registration).

A member built by hand may leave the registration out over HTTP and on
`CoherentVolume`. It is then compared by its version, and by the content hash
it names, if any.

### Naming the content hash of what you read

A version says which commit was current when you read, not which bytes you
built from. A caller that reads the version again after a peer's commit, but
writes a payload built from its older copy, passes a version-only check. A
member can also name the content hash of the bytes the work was built from, in
process, over HTTP (the member's `content_hash`) and on `CoherentVolume`:

```python
import dataclasses
import hashlib

member = dataclasses.replace(
    service.basis_member(plan_id).member,
    content_hash=hashlib.sha256(bytes_built_from).hexdigest(),
)
```

Hash the bytes you built from yourself. Copying `content_hash` from
`basis_member` proves nothing about the bytes you hold. When the member's
version and registration are current, the check and the commit compare the
named hash with the one the coordinator records for that version. A different
recorded hash holds with `basis_member_content_differs`. No recorded hash
(none, empty, or the all-`f` placeholder) holds with `content_claim_absent`.
Both recover with `rederive`. A held commit writes nothing. A moved version
keeps its own reason whatever hash is named. A member that names no hash is
compared as before.

What the hash does not cover:

- **It is what the last commit recorded.** A commit records the hash it is
  given. An in-process `commit()` given none records the hash of the body it
  commits, and the framework adapters' writes commit that way. After a commit,
  a caller naming the hash of the bytes from before it holds with
  `basis_member_content_differs`, and a caller naming the hash of the committed
  bytes proceeds. A caller that passes `commit()` a stand-in body must also
  pass the hash of the bytes it wrote, or the stand-in's hash is recorded.
- **An edit made outside the coordinator** moves neither the version nor the
  recorded hash, so it is not seen.
- **It checks what you read, not what you write.** Naming the hash of fresh
  bytes while writing a payload built from stale ones still lands.
- **The service compares it before the commit**, not inside the registry's
  own compare. A commit landing in between moves the version, and that
  compare still holds it.
- **Effect records keep no hash.** Converting a member that names one to an
  `EffectBasisMember` raises `TypeError`. Drop it first with
  `dataclasses.replace(member, content_hash=None)`.
- **A hash recorded in uppercase or with a trailing newline matches no
  member.** The `/hooks/pre-read` that records a path's content, `/hooks/post-edit`,
  `/hooks/post-edit-cas` and `/workspace/restore/register` accept such a hash
  and record it as sent, while a member names 64 lowercase hex characters. A
  member naming the hash of those bytes holds with
  `basis_member_content_differs` until a commit records the lowercase hash.

### Checking a basis

| Surface | Call | Returns |
|---|---|---|
| in process | `CoordinatorService.check_basis(basis, *, resolve=None, deadline=None)` | `BasisCheckAnswer` |
| HTTP | `POST /basis/check` | the same answer as JSON |
| `CoherentVolume` | `vol.check_basis(basis)` | `BasisCheckAnswer` |

Every member is read and compared at one instant: under one hold of the
service's session lock and then the registry lock, with every member's record
read in one registry statement. The check is read-only and finds members by
lookup only. It registers, grants and captures nothing; it leaves every
version, content hash, ownership generation, agent state, transient, read
generation and snapshot session as it was; and it does not consult grant
state. A path nobody ever read holds, and no record is created for it.

Two answers, the same on the wire and as `BasisCheckAnswer` (`ccs.core.basis`):

```json
{"answer": "proceed",
 "checked": {"tasks/plan.md": {"expected": 4, "current": 4},
             "tasks/budget.md": {"expected": 2, "current": 2}}}

{"answer": "hold",
 "moved": [{"path": "tasks/plan.md", "expected": 4, "current": 5, "reason": "version_moved"},
           {"path": "tasks/budget.md", "expected": 2, "current": 3, "reason": "version_moved"}],
 "recovery": "rederive"}
```

`proceed` carries every member's expected and current version
(`answer.checked`, a tuple of `CheckedMember(path, expected, current)`).
`hold` carries every moved member in request order, never only the first
(`answer.moved`, a tuple of `MovedMember(path, expected, current, reason)`,
whose `current` is `null`, or `None`, when there is no record), and the
recovery class. A hold that compared nothing names no member and carries the
reason and its class instead:

```json
{"answer": "hold", "moved": [], "reason": "version_unconfirmed", "recovery": "retry",
 "degraded": true, "held_by": "watchdog_timeout"}
```

The field is called `answer` so that neither value reads as a verdict on the
work, and a `proceed` is true at that instant only.

**In process**, `check_basis` raises `ValueError` for an empty basis, more than
64 members (`BASIS_MAX_MEMBERS`), a path or a registration named twice, or a
member without its registration. `deadline` is a `time.monotonic()` instant
that bounds the wait for each lock; past it `RegistryLockTimeout` is raised and
nothing was read. `resolve` is how the coordinator's route finds members by
path; an in-process caller leaves it unset.

**On `CoherentVolume`**, silence is never taken for unchanged. In both
`on_error` modes a detached volume raises `CoherenceError`, a coordinator
without the route raises `BasisCheckAbsent`, the failure envelope raises
`CoordinatorFailed`, and an answer the volume cannot classify, or a `proceed`
that does not confirm every member at its recorded version, raises
`CoherenceError`. No answer, or an HTTP `4xx` or `5xx`, raises as for any
request in strict mode (`CoordinatorUnreachable`, `CoherenceError` or
`CoordinatorFailed`), and raises `CoherenceError` after its warning in degrade
mode. A check the coordinator could not compare in time comes back as the
`version_unconfirmed` hold. A basis the coordinator would refuse as malformed
raises `ValueError` before anything is sent, with the coordinator's own text.
The check changes no read, baseline or handoff state in the volume.

### Hold reasons and recovery

This vocabulary answers its own question, "is every input still what I read?",
not the effect fence's "may this effect still fire under the grant I read it
with?", and it is not the fence's
[published vocabulary](#hold-reasons--the-published-vocabulary). Four tokens
are shared with the fence by value and mean the same thing there; three are its
own; none of the fence's grant reasons arrive here. **`input_vanished` here
excludes untracked paths**: the fence folds an untracked path into it, while a
basis check reports it as `basis_member_unmanaged`, because the remedy differs.
Match on the whole value, and treat a hold whose reason you do not recognise as
a hold.

| `reason` | What it means | `recovery` | What to do |
|---|---|---|---|
| `basis_member_unmanaged` | the coordinator's policy does not track the path now (HTTP and `CoherentVolume` only) | `rederive` | track the path again (see [track and untrack](#status-track-and-untrack-commands)) or leave it out of the inputs, then read again and redo the work |
| `basis_member_replaced` | the path no longer names the record that was read: the registration differs, the version is below the recorded one, or, in process, the record read now carries another name, or is gone and another record carries its name. Also when the member carries the registration of a read whose bytes were not the content recorded for that version | `rederive` | read the input again and redo the work. While the input holds an edit made outside the coordinator, commit that content through the coordinator or undo the edit first |
| `input_vanished` | there is no record for the path (in process, for the registration): it was never read through the coordinator, or it is gone | `rederive` | read the input through the coordinator, then redo the work |
| `version_moved` | a commit moved the version since the read, a byte-identical re-save included | `rederive` | read the input again and redo the work |
| `basis_member_content_differs` | the member names a content hash, and the hash the coordinator records at that version is a different one | `rederive` | read the input again and redo the work; see [Naming the content hash of what you read](#naming-the-content-hash-of-what-you-read) |
| `content_claim_absent` | the member names a content hash, and the coordinator records no hash for the path to compare it with | `rederive` | read the input again with a pre-read that sends its hash, as `read_for_basis` does, which records it [where it can](#capturing-the-comparands), and redo the work. Where it cannot, have its writers record one when they commit, then read again and redo the work, or leave the hash out for that input: then a change made outside the coordinator is not compared |
| `version_unconfirmed` | nothing was compared: the coordinator could not take its locks in time, its watchdog answered, or its handler failed | `retry` | send the same request again later |

`rederive` means an input moved: read the inputs again, redo the work, and
record a new basis. Checking the same basis again does not clear it, except a
`content_claim_absent` after a read has recorded the hash the member names. `retry`
means nothing is known to have moved, so the same request may succeed later.
The closed set of reasons is `BASIS_HOLD_REASONS` in `ccs.core.exceptions`,
and the map from reason to class is `BASIS_RECOVERY` in `ccs.core.basis`.

Each moved member carries exactly one reason. When several apply, the first in
this order is the answer: `basis_member_unmanaged`, `basis_member_replaced`,
`input_vanished`, `version_moved`, then the content-hash reasons
`content_claim_absent` or `basis_member_content_differs`, which a member can
only get when its version is current. `version_unconfirmed` belongs to the
whole request, never to a member.

### Committing under a basis

| Surface | Call | Returns |
|---|---|---|
| in process | `CoordinatorService.commit_if_basis(basis, target, expected_target_version, content=None, *, agent_id, caller=None, content_hash=None, ...)` | `BasisCommitResult` |
| HTTP | `POST /basis/commit` | the answer as JSON |
| `CoherentVolume` | `vol.commit_if_basis(basis, target, expected_target_version, content)` | `CasCommitResult` on a win, `BasisCommitAnswer` on a hold |

One hold covers the whole call. The members and the target are compared as
`check_basis` compares them; the compare-and-swap's preconditions run; and the
target's compare-and-swap compares the basis once more as it commits, inside
its own transaction on SQLite. A peer's commit of a member cannot land between
the basis compare and the target's write. Only the target is written, and no
member moves. The commit never creates a target: an unregistered target holds
`input_vanished`.

**What is model-checked.** `formal/tla/BasisGate.tla`, part of `make tla-check`,
which CI runs as three parallel jobs, models this call and `check_basis` on the
in-memory and SQLite registries, with a writer on SQLite that may land at any
moment outside the registry's transaction. It checks that the target is written
only while every member and the target are at their recorded version, and
registration when one was recorded (`NoStaleBasisAdmit`); that the first compare
names every member off its record, for a check as for a commit
(`NoMissedBasisMove`); that the target's compare-and-swap never meets a target
that moved or was removed after that compare (`NoMovedTargetCasLeg`); that no
answer saying nothing was written is sent for a commit that wrote
(`HoldMeansNothingWritten`); and that the call writes nothing but its target
(`OnlyTargetWritten`). Bytes, content hashes, the target's grant checks and the
HTTP answer bodies are left to tests.

**The target, inside or outside the basis.** The target is described like a
member, at the version you expect it to be:

- A target that names a member (the same path over HTTP and on the volume, two
  spellings of one file included; the same path or registration in process) is
  that member, and must agree with its version, registration and content
  hash. Otherwise the
  request is malformed: HTTP `400`, or `ValueError`. One record never carries
  two comparands.
- A target outside the basis, such as an approvals file the approval did not
  read as an input, is compared in the same hold and, on SQLite, the same
  transaction. A moved or unresolvable target holds in `moved` with a member
  reason, so you re-derive. Over HTTP and on the volume such a target carries
  no registration; list it as a member too to have its registration compared.
  Over HTTP it may name a content hash and is compared on it; on the volume it
  names one only by being listed in `basis`. In process the target needs its
  registration, like every member.

**Answers.** Moves of the basis and refusals of the target stay apart:

| Outcome | Answer | What to do |
|---|---|---|
| won | `{"answer": "proceed", "committed": {"path": "tasks/approvals.md", "version": 4}}`, plus the top-level [`handoff` key](#the-handoff-key) while the target has a transfer record | nothing |
| a member or the target moved | `hold`, every moved one in `moved`, `"recovery": "rederive"`. The compare-and-swap was not attempted, and nothing was written | read again, redo the work, and commit under a new basis |
| the basis and the target held, and the target's own compare-and-swap was refused | `hold`, an empty `moved`, a `target` block, no `recovery` | by the block's `reason`; see [The target block](#the-target-block) |
| the coordinator could not take its locks in time | `hold`, an empty `moved`, `"reason": "version_unconfirmed"`, `"recovery": "retry"`. Nothing ran | send the same request again later |
| outcome unknown | `hold`, an empty `moved`, `"reason": "commit_unconfirmed"`, `"degraded": true`, `held_by`, no `recovery` | re-read the target, and retry only if your commit is absent |

**`commit_unconfirmed`** means the commit may have landed: the coordinator's
watchdog answered after the work may have won (`held_by: watchdog_timeout`), or
the handler failed after a possible win (`held_by: handler_error`). Neither
class fits, since retrying is wrong if it landed and re-deriving is wrong if it
did not. Re-read the target and judge by its content, not its version: if it
holds what you committed, you are done; if not, your commit is absent and you
may retry. This answer never says `proceed` and never claims that nothing
landed.

**In process**, `commit_if_basis` takes `content` or `content_hash`: a missing
hash is computed from the content, and neither, or two that disagree, raise
`ValueError`. The target's `version` must equal `expected_target_version`. The
committer is `agent_id`, with `caller` its session-level identity, as
`commit_cas` takes them. It returns `BasisCommitResult(answer, artifact,
signals)`: on a win, `artifact` is the target as the commit left it and
`signals` the invalidation signals the commit produced, as `commit_cas`
returns them. A refused compare-and-swap returns the hold with its `target`
block, but the compare-and-swap's preconditions still raise, as they do from
`commit_cas`: `OccCallerTransientError`, the `CoherenceError` for a caller that
holds the target EXCLUSIVE or MODIFIED, and `GiverFenced`. A moved member is
decided before any precondition runs. `deadline` works as for `check_basis`,
and `RegistryLockTimeout` means nothing ran.

**On `CoherentVolume`**, `commit_if_basis(basis, target, expected_target_version,
content)` takes the target as a path and the content as bytes. A target that
names a member is that member, and `expected_target_version` must be its
version; any other target is compared by version only, so a target names a
content hash only as a listed member. A win writes `content`
to disk and returns the `CasCommitResult` that `write_cas_at` returns: the
committed version, and what the win did to a live handoff of the target. A
hold returns the `BasisCommitAnswer` and leaves the disk untouched. It raises,
writing nothing, where `write_cas_at` raises for the same refusal: `GiverFenced`
for `handed_off`, `CoherenceError` for `occ_is_shared_or_invalid_only`,
`CasUnissuable` for `cas_unissuable`, and `CoordinatorFailed` for an
`other_holder` that is this volume's own unreleased write grant. An answer that
may follow a landed commit (the outcome-unknown hold, the failure envelope, no
answer after the request may have arrived, an HTTP `5xx`, an answer it cannot
classify) raises `CommitUnconfirmed` in both `on_error` modes, with the disk
untouched: re-read the target, and retry only if the commit is absent. A strict commit that never left raises
`CoordinatorUnreachable`, a detached volume raises `CoherenceError`, and a
coordinator without the route raises `BasisCheckAbsent`. Like `write_cas_at` it
starts a new attempt first, which also releases the write grants this volume's
`write()` left on other paths. It does not read the target first, since a read
would register a record that a commit under a basis must not.

### The target block

When the basis and the target held but the target's own compare-and-swap was
refused, the hold carries the refusal apart from the members:

```json
{"answer": "hold", "moved": [],
 "target": {"path": "tasks/approvals.md", "reason": "other_holder", "current_version": 3}}
```

The block is `{path, reason, current_version}`, plus `captured_generation` and
`owner_generation` when the refusal carries the
[generation pair](#reading-a-commit-refusals-generation-pair), plus `successor`
and `version_at_transfer` for a fenced giver. In Python it is `answer.target`,
a `TargetRefusal`. Nothing was written and no member moved, so re-deriving the
inputs would not change the outcome, and the block carries no recovery class.
Its `reason` is one of these, the closed set `BASIS_TARGET_REFUSAL_REASONS` in
`ccs.core.basis`:

| `target.reason` | What it means for you | What to do | On `CoherentVolume` |
|---|---|---|---|
| `other_holder` | another agent holds the target's write grant (EXCLUSIVE or MODIFIED), and the compare-and-swap lost to it. The version has not moved | retry once the holder has released the file, not in a tight loop. If the holder commits first, the retry holds with the target in `moved` | returned as the hold; raises `CoordinatorFailed` when the holder is this volume's own unreleased write grant |
| `stale_read_generation` | the claim your committing identity held on the target was reclaimed since its read | read the target again under a fresh identity (`reacquire()` on a volume, a new `agent_id` over HTTP), then commit | returned as the hold |
| `caller_in_transient_state` | another agent's plain `write()` landed on the target between your read and your commit, and that agent may still hold the file | as for `other_holder` | returned as the hold |
| `handed_off` | your session handed the target off and the handoff is still live, so the coordinator refuses its writes to it | not a conflict to retry; see [The giver's fence](#the-givers-fence) | raises `GiverFenced` |
| `occ_is_shared_or_invalid_only` | your committing identity holds the target EXCLUSIVE or MODIFIED itself; a compare-and-swap is for a reader, and a holder commits with `pre-edit` and `post-edit` | commit as the holder, or release the grant and commit again | raises `CoherenceError` |
| `epoch_stale` | the [coordinator epoch](#the-number-a-commit-names) the commit names has advanced since | as for `stale_read_generation`, for the target and every member | returned as the hold |
| `epoch_required` | the commit names no coordinator epoch, and this coordinator needs one; a member or a target that is not tracked has none | as for `epoch_stale`; have an untracked file tracked first | returned as the hold |
| `cas_unissuable` | the commit names a coordinator epoch this store has no record of giving out: another store's, or one from before it was restored from a copy | not one to retry: find out which coordinator the number came from, or whether the store was restored | raises `CasUnissuable` |

### Over HTTP

Both routes take the bearer token and the host checks every coordinator route
takes, and answer HTTP `200` for every outcome above. A malformed request is
`400`, never a hold.

**`POST /basis/check`**

| Field | Type | What it is |
|---|---|---|
| `session_id` | UUID string | your client identity; required |
| `agent_id` | string, optional | a subagent id, 1 to 64 characters of `[A-Za-z0-9_-]`, as on the hook routes |
| `basis` | list of 1 to 64 members | the inputs you recorded |

**A member**

| Field | Type | What it is |
|---|---|---|
| `path` | string | the workspace-relative path read, or a key when `name_kind` is `"key"` |
| `version` | integer from 1 to 9223372036854775807 | the version the read confirmed, sent as a JSON number |
| `registration` | UUID string or `null`, optional | the registration the read reported; absent or `null` compares no registration |
| `name_kind` | `"file"` or `"key"`, optional | what `path` names; `"file"` when absent |
| `content_hash` | 64 lowercase hex characters or `null`, optional | the sha-256 hex digest of the bytes you read, compared with the hash the coordinator records; absent or `null` names none |

**`POST /basis/commit`** takes the check's fields, plus:

| Field | Type | What it is |
|---|---|---|
| `target` | a member | the file to commit. Its `version` is the version you expect it to be. A target that names a basis member must equal that member |
| `content_hash` | 64 lowercase hex characters | the sha-256 hex digest of the exact bytes you write; required. Uppercase or a trailing newline is refused, unlike on `/hooks/post-edit-cas` |
| `epoch_token` | string of 1 to 64 characters, optional | the [number](#the-number-a-commit-names) the reads were answered with, the lowest when they differ; compared by a coordinator on Postgres |

**Two hashes, two meanings.** A member's or the target's `content_hash` is the
hash of what you read; the top-level `content_hash` is the hash of the bytes
you write. The coordinator never sees those bytes and records the top-level
hash as given, so send the hash of exactly the bytes you write: a recorded hash
of older bytes lets a later member that names it proceed. A target that names
a listed member repeats that member's hash.

The answers are the JSON bodies shown in
[Checking a basis](#checking-a-basis) and
[Committing under a basis](#committing-under-a-basis). A won commit records the
target's new version and hash, and the coordinator does not touch the file:
after the `proceed`, write the bytes you committed to it yourself. Treat
anything that is not a `proceed` as not proceeding: a hold, a `4xx` or `5xx`,
no answer, a body you cannot read, and a `404`. After a `/basis/commit` that
got no readable answer, the commit may have landed, so re-read the target
before you retry, as for `commit_unconfirmed`.

The `400` answer is `{"error": "<text>"}`, naming what to fix:

- `missing session_id`, or `session_id must be a UUID (8-4-4-4-12 hex with
  hyphens)`;
- `unknown field 'x'` for any top-level field outside the route's set,
  `agentId` and `subagent_id` included: these routes do not read the hook
  routes' other spellings of the subagent id;
- `basis must be a non-empty list of members`, or `basis names at most 64
  members, got N`;
- for a member, prefixed `basis[i]` (or `target` for the target): `must be an
  object of path, version, registration, name_kind and content_hash`;
  `unknown field 'k'`;
  the path check every path-taking route runs (`missing or empty path`, which
  a `name_kind` other than `"file"` or `"key"` gets too, `path must be relative
  (no leading /)`, `path contains '..' traversal`, `path contains control
  characters`, `path exceeds 1024 chars`); `version must be an integer, got
  X`; `version must be between 1 and 9223372036854775807, got N`;
  `registration must be a UUID, got X`; and `content_hash must be 64
  lowercase hex characters, got X`;
- `basis[i]: basis names one path, file or registration twice`: the same path,
  two spellings the coordinator keys as one file, or the same registration;
- `target names a basis member but disagrees with its path, version,
  registration or content hash`;
- on `/basis/commit`, `missing content_hash`, `content_hash must be 64
  lowercase hex characters (sha-256)`, or `epoch_token must be a string of 1 to 64
  characters`;
- `agent_id must be 1-64 chars of [A-Za-z0-9_-]`.

**Caller principal.** `/basis/check` is accept-class and `/basis/commit` is
require-class, like `/hooks/post-edit-cas` (see
[What is checked, and where](#what-is-checked-and-where)). `/basis/commit` is
refused with `503` while the coordinator drains before it stops, as the other
commit routes are; `/basis/check` is still answered.

**Deadlines.** The service and registry locks are taken with a deadline half a
second before the handler's 4-second watchdog, so a check or commit that cannot
take them in time answers the `version_unconfirmed` hold, in which nothing ran.
The watchdog's own answer is the check's `version_unconfirmed` hold, or the
commit's `commit_unconfirmed` hold, since a commit it abandoned may still land.

`GET /status` counts calls to the routes as `basis_check_total` and
`basis_commit_total` in `endpoint_counters`.

### Asking a pre-read for the registration

An HTTP client records a member from a `POST /hooks/pre-read` that sends the
hash of the bytes it read and sets `"want_registration": true`:

```json
{"session_id": "<uuid>", "path": "tasks/plan.md",
 "content_hash": "<sha-256 of the bytes you read>",
 "want_registration": true}
```

```json
{"status": "fresh", "version": 4, "registration": "<uuid>"}
```

Every admitted answer that reports a version carries the key, at the top level:
a first read, a fresh read, and a stale-read warning, whose version is
`summary.current_version`. Its value is the registration, or `null` when no
record backs the version or the record holds no content (see
[What the basis check does not do](#what-the-basis-check-does-not-do)). When
the `content_hash` you sent is not the hash of the content recorded for that
version, the value is a new registration that names no record: a basis check or
commit that passes it holds with `basis_member_replaced`, and an effect begin
that passes it is refused `effect_basis_stale`. The key is absent from a
strict-mode deny, from the answer for an untracked or vanished path, and from a
`degraded` answer. So a missing key on an admitted answer that reports a
version means only that the coordinator does not serve the basis check. A
pre-read without `want_registration` is answered exactly as before.

Record `{path, version, registration}` only when the answer is admitted,
reports a version, carries a `registration` that is not `null`, and does not
flag `"hash_differs": true` (at the top level of a fresh answer, under
`summary` on a stale one). Otherwise record nothing, as `read_for_basis` does.

A pre-read that carries `want_registration` is not a Claude Code hook read, like
one that carries `want_owner_generation`, `verify_only` or `name_kind`: after a
strict-mode deny it keeps the deny, so read again under a new `agent_id` with
the same `session_id` (see
[After a strict-mode stale deny](#after-a-strict-mode-stale-deny)). The Node
coordinator ignores the field: its answers never carry `registration`, and it
reads a pre-read that sends the field alone as a hook read. Send
`"want_owner_generation": true` beside it, as `read_for_basis` does.

### What each surface answers

| State | In process | HTTP | `CoherentVolume` |
|---|---|---|---|
| the path is not tracked | n/a: every record is in scope | hold `basis_member_unmanaged` | hold `basis_member_unmanaged` |
| tracked, never read | hold `input_vanished` (unknown registration) | hold `input_vanished`, and no record is created | `read_for_basis` registers it on its first read; a member built by hand holds `input_vanished` |
| deleted, then registered again | hold `basis_member_replaced` | hold `basis_member_replaced` | hold `basis_member_replaced` |
| deleted, then written again by `CCSStore` under the same id at the same version | hold `basis_member_replaced`: the in-memory token changed | n/a | n/a |
| a byte-identical re-save | hold `version_moved` | hold `version_moved` | hold `version_moved` |
| a member names a content hash the coordinator does not record | hold `basis_member_content_differs`, or `content_claim_absent` when it records none | the same holds | the same holds |
| a member built by hand with no registration | `ValueError`: required in process | compared by version and any hash it names | compared by version and any hash it names |
| tracked and seen, but no content recorded yet | n/a | a pre-read that sends the hash records it [where it can](#capturing-the-comparands); otherwise it reports `"registration": null`, and a member built by hand is compared by version | `read_for_basis` sends the hash; where that cannot record it, it raises until a commit does |
| version `0` in a member | `ValueError` | `400` | `ValueError` before sending |
| another agent holds a member EXCLUSIVE or MODIFIED | not consulted | not consulted | not consulted |
| the registry lock is not won in time | `RegistryLockTimeout`, when a `deadline` was passed | hold `version_unconfirmed` within the handler deadline | hold `version_unconfirmed` |
| the commit's outcome is unknown | n/a | hold `commit_unconfirmed` | raises `CommitUnconfirmed`, disk untouched |
| no answer, or a detached volume | n/a | n/a | raises, in both `on_error` modes |
| the Node coordinator | n/a | `404` | raises `BasisCheckAbsent` |

### How long the locks are held

A check or a commit holds the registry lock, which every other request that
reads or writes the registry waits for, for as long as it takes to read and
compare its members. Measured as the shortest of five runs of the registry
lock's hold, with `pytest -n 0` on an Intel MacBook Pro (Core i7-1068NG7,
2.3 GHz):

| Members | In memory: check | In memory: commit | SQLite: check | SQLite: commit |
|---|---|---|---|---|
| 1 | 0.01 ms | 0.05 ms | 0.03 ms | 0.27 ms |
| 8 | 0.05 ms | 0.08 ms | 0.12 ms | 0.40 ms |
| 64 | 0.31 ms | 0.39 ms | 0.76 ms | 1.32 ms |

The Python coordinator always runs on SQLite. The 64-member cap bounds the
hold; the figures do not include the wait for the locks.

### What the basis check does not do

- **One instant, not an atomic act.** A `proceed` says every member was current
  at the instant of the check. An input can move right after it, and the act
  that follows is not part of the check. When the act is a write of one file,
  use `commit_if_basis`, which compares the basis and commits the target in one
  step.
- **Only the inputs you pass.** The check compares the members it is given
  and nothing else. A retry that leaves out an input the decision read, or
  that reads an input again and passes the new member with work built from
  the old bytes, proceeds. Record the basis once, with every input the
  decision read, and build the act from those bytes.
- **Versions and registrations, and a content hash only where a member names
  one.** A byte-identical re-save moves the version and holds, whatever hash a
  member names; see
  [Naming the content hash of what you read](#naming-the-content-hash-of-what-you-read)
  for what the hash does not cover. The ownership generation is not compared
  either: a sweep that reclaims a grant moves the generation
  without moving the version, so a basis still proceeds after it, where the
  [effect fence](#effect-fence-over-http) holds.
- **Act on the recorded bytes.** Grant state is not consulted, so a peer's
  uncommitted edit can sit on disk under a `proceed`: another agent may hold a
  member's write grant and have changed the file without committing. Build the
  act from the bytes `read_for_basis` returned, not from a later read of the
  disk.
- **In process, act only on what `basis_member` returned**: its `content`, or
  bytes whose hash is its `content_hash`. On the in-memory registry a commit
  that passes only a hash leaves the previous body in place, so the stored body
  can be older than the version.
- **A store reset or a merge of spellings holds every basis recorded before
  it.** Deleting `.coherence/state.db`, or a coordinator start that merges the
  records an older build kept for one file under several spellings (see
  [One file, many spellings](#one-file-many-spellings)), gives the records new
  registrations or versions. A basis recorded earlier holds with
  `basis_member_replaced`, `input_vanished` or `version_moved`: record it again.
- **A rewind to a backup can proceed over a forgotten commit.** Putting back a
  copy of `.coherence/` returns every record to the version and registration it
  had when the copy was taken. A basis recorded at one of those versions
  proceeds again, though a commit made after the copy may be on disk. Record
  every basis again after restoring a backup.
- **A record registered again under a caller-chosen id is not detected on
  SQLite.** On the SQLite registry the registration is the record's id. A
  caller that deletes a record, registers it again under the same artifact id
  it chose, and brings it back to the recorded version is not detected. Nothing
  this package ships does that: the coordinator gives every record it registers
  a new id. The in-memory registry, which `CCSStore` runs on and which writes a
  deleted key again under the same id, mints a new token at every registration
  and does detect it.
- **A file the coordinator holds no content for cannot be recorded.** A file
  first registered without a hash (a pre-read with no hash, a Bash command that
  reads it in a Claude Code session, an edit before the file's first commit, or
  a `/session/begin` read set that names it) has no content claim. A read that
  sends the hash, as `read_for_basis` does, records one
  [where it can](#capturing-the-comparands). Where it cannot, for example after
  an edit that ended without a commit, the pre-read reports
  `"registration": null` and `read_for_basis` raises. Then a commit of the file
  through the coordinator records its content; reading again does not.
- **A member built by hand with no registration is compared by version and
  any hash it names**, over HTTP and on `CoherentVolume`, so a path deleted and
  registered again at the same version passes it unless the member names the
  hash of other bytes. In process every member needs its registration.
- **A large basis can exceed the request limit.** The coordinator refuses a
  request body over 64 KiB with `413` before reading it, and 64 members whose
  paths are near the 1024-character limit pass that size: nothing is checked,
  and `CoherentVolume` raises. Two checks of half a basis each are two
  instants, not one.
- **One host, cooperative writers, the Python coordinator only.** One
  coordinator on one machine compares the basis, and a writer that does not
  commit through it moves no version and is not seen. The Claude Code plugin's
  Node coordinator serves neither route and reports no registration:
  `read_for_basis`, `check_basis` and `commit_if_basis` raise
  `BasisCheckAbsent` against it, never a `proceed`, and an HTTP client gets
  `404`.
- **No record of the answer.** The check keeps no decision log, does not name
  the last writer, does not judge whether the work is right or done, and
  schedules and retries nothing.

## Effect-outcome record

A caller that drives a side effect outside the library (a payment, a deploy, a
message) can time out or crash after starting it. It then cannot tell "it never
happened" from "it happened and the answer was lost", and a blind retry can
fire the effect a second time. An **effect-outcome record** is what the caller
writes under a key it owns *before* the effect runs, and settles *after* it
learns the outcome. A begin on a key that is already recorded is refused, never
admitted again, so a retry learns that the first attempt may already have fired
instead of firing it again.

The record is kept by the registry: on disk by a file-backed
`SqliteArtifactRegistry` store, and for the life of the process by the
in-memory `ArtifactRegistry` or a SQLite store opened on `:memory:`. It is
offered in process on `CoordinatorService`, by the Python coordinator over
HTTP (see [The record over HTTP](#the-record-over-http)), on `CoherentVolume`
(see [From a `CoherentVolume`](#from-a-coherentvolume)), and to MCP clients as
`swg_effect_begin` and `swg_effect_settle` (see **Effect tools** under
[`stale-write-guard-fs` MCP server](#stale-write-guard-fs-mcp-server)).

### States

| State | Stored | What it says about the effect |
|---|---|---|
| `not_attempted` | never | there is no record: the key was never begun on this store, or its record was lost (a `durable: false` record across a restart or crash, or a store deleted or restored from an older copy), which may hide an effect that ran; `get_effect_record` returns `None` |
| `unknown` | by a begin | begun and not settled: the effect may or may not have happened |
| `confirmed` | by a settle | the caller reports that the effect happened |
| `rejected` | by a settle | the caller reports that the effect did not happen; the key stays spent |

The states describe an object outside the library: the charge at a payment
provider, the deployment, the sent message. The library cannot see that
object. It stores what the settler reports, and the digest of the evidence the
settler holds, and **never verifies either**: `confirmed` means the key was
settled as confirmed, not that the library saw the effect happen. Only
`effect_settle` moves a record out of `unknown`, and a settled record never
changes again. The state names are constants in `ccs.core.types`, collected in
`EFFECT_STATES`.

### Begin, settle and read

| Call | Returns |
|---|---|
| `CoordinatorService.effect_begin(key, *, payload_digest, basis_members, caller, begun_at, abort=None)` | `EffectBeginAdmitted(record, durable)` or `EffectBeginRefused(reason, record, stale_members)` |
| `CoordinatorService.effect_settle(key, *, caller, settled_as, evidence_digest, settled_at, abort=None)` | `EffectSettled(record)` or `EffectSettleRefused(reason, record)` |
| `CoordinatorService.get_effect_record(key, *, abort=None)` | the `EffectRecord`, or `None` for a key with no record (never begun, or its record lost) |

The outcome and record types are in `ccs.core.types`. `abort` is a server
handler's watchdog event; leave it out in process.

```python
import hashlib
import json
import time
import uuid

from ccs.core.basis import EffectBasisMember
from ccs.core.types import EffectBeginAdmitted

# One worker slot, used by one worker (a process, thread or task) at a time; each worker
# running at once takes its own slot name. Kept across the worker's restarts; never
# uuid4() per process.
INVOICER = uuid.uuid5(uuid.NAMESPACE_URL, "https://billing.example/agents/invoicer/slot-1")

key = "billing/invoice-0042/charge"  # one key per effect, chosen by the caller
payload = json.dumps({"invoice": "0042", "amount": 1200, "currency": "EUR"}, sort_keys=True)
digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
# Every input the decision read, as read: basis_member gives each its registration,
# without which a begin cannot see the input deleted and registered again at
# the same path and version.
invoice = service.basis_member(invoice_id)  # the artifact id of billing/invoice-0042.md
basis = [EffectBasisMember(**invoice.member.to_wire())]

begun = service.effect_begin(key, payload_digest=digest, basis_members=basis,
                             caller=INVOICER, begun_at=time.time())
if not isinstance(begun, EffectBeginAdmitted):
    raise RuntimeError(f"not firing: {begun.reason}")  # see "Refusals and what to do"
if not begun.durable:
    raise RuntimeError("not firing: this registry forgets the key when the process ends")

# A timeout or a crash from here on leaves the key unknown, and a call that timed out
# may still land: reconcile, and settle as #settling-a-key-rejected in this guide says.
charge = provider.charge(payload, idempotency_key=key)
proof = json.dumps({"charge_id": charge.id, "status": charge.status}, sort_keys=True)
store_proof(key, proof)  # your own record of the outcome; the library never sees it
# Only once the provider has applied the charge: one it has only accepted or queued
# can still fail, so leave that key unknown.
service.effect_settle(key, caller=INVOICER, settled_as="confirmed",
                      evidence_digest=hashlib.sha256(proof.encode("utf-8")).hexdigest(),
                      settled_at=time.time())

record = service.get_effect_record(key)  # None for a key with no record
```

**Begin.** `effect_begin` inserts an `unknown` record only when the key has no
record and every basis member is still current, in one step: of two begins
racing on one key exactly one is admitted, and the record is committed before
the call returns. The record holds:

- `key`, the caller's name for the effect, and beside it `key_sha256`, the
  SHA-256 of the key's UTF-8 bytes, derived from the key;
- `payload_digest`, the SHA-256 of the payload as 64 lowercase hex digits. The
  payload itself is never stored, so digest the same form of it every time;
- `basis`, every input the decision read, in order, each an
  `EffectBasisMember(path, version, *, owner_generation=None, registration=None, name_kind="file")`
  from `ccs.core.basis`. It is checked when it is built by the rules a
  basis-check `BasisMember` follows. A `BasisMember` that names no content
  hash, as `read_for_basis` and `CoordinatorService.basis_member` return it,
  converts to one without loss: `EffectBasisMember(**member.to_wire())` keeps
  its path, version, registration and `name_kind`, and leaves
  `owner_generation` `None`, since a basis-check member carries none. One that
  names a hash raises `TypeError` there, because an effect record keeps no
  hash: drop it first with `dataclasses.replace(member, content_hash=None)`,
  and the begin then compares that input without its hash. `owner_generation`
  is `None` when no generation was read, never `0`, which is a real
  generation. A begin on a fresh key compares the basis with the store (see
  below), and the admitted begin's basis is stored as given: it records why
  the effect was decided;
- `owner`, the `caller` UUID: while no reconciler is named, only a settle
  that passes the same UUID can settle the key;
- `begun_at`, wall-clock epoch seconds.

**The basis is re-checked at begin.** On a key with no record, the begin
compares every basis member with the store in the same step as the insert. It
uses the [basis check](#basis-check)'s classifier for version and
registration, plus the owner generation when the member carries one; unlike
`check_basis` in process, a member without a registration is accepted and
found by its path. A member that carries a `registration` is found by it, and
is stale when no record of its path carries it any more: the input was
deleted, or registered again under a new id (the coordinator always mints
one; on the durable store the registration is the row id). A member without
one is found by its path, and is stale when no record, or more than one,
carries that path. **A member without a registration cannot see its input
deleted and registered again at the same path and version**: the begin is
admitted unless the version, or an owner generation the member carries, also
moved, so pass the registration. A member found is stale when its
record's version moved, or when the member carries an `owner_generation` and
the record's moved with the version unchanged (a write grant on the input was
reclaimed or released); `owner_generation=None` is never compared. Any
stale member refuses the begin `effect_basis_stale`: the refusal carries
`record=None` and `stale_members`, every stale member as you passed it, in
your order, and nothing is stored, so the key stays fresh. Read those inputs
again, decide again, and begin again. To record an input as the basis check
does, read it with `CoordinatorService.basis_member(artifact_id)` and convert
its member: `EffectBasisMember(**read.member.to_wire())`. A key that is
already recorded answers by its record first, whatever the basis, so a retry
whose inputs moved still learns that the first attempt may have fired.

**Branch on the outcome's type, never on `record.state`.** An admission and an
`effect_outcome_unknown` refusal both carry an `unknown` record, and the two
look alike. A refusal's `record` is the stored one, which shows the stored
digest, except on `effect_basis_stale`, where it is `None`: the key has no
record. Nothing was written, and the effect must not run on any refusal.

**Settle.** Once you know the effect's outcome, `effect_settle` moves the
`unknown` record to `settled_as`, `"confirmed"` or `"rejected"`, at
`settled_at` (wall-clock epoch seconds). It stores `caller` as `settled_by`
and `evidence_digest`, a SHA-256 you compute over your own proof of the
outcome (see [Evidence](#evidence)). Both outcomes need one: for `rejected` it
is the digest of your proof that the effect was not applied and cannot still
be (see [Settling a key `rejected`](#settling-a-key-rejected)). Who may settle is
set by the coordinator: while it names a reconciler, only the reconciler may
(see [Naming a reconciler](#naming-a-reconciler)); while it names none, only
the key's owner may. Its refusals are checked in this order and write
nothing: `effect_not_found`; then `effect_reconciler_only` while a reconciler
is named, or `effect_not_owner` while none is; then `effect_already_settled`.
Two settles of one key never both land.

**Read.** `get_effect_record(key)` returns the record, or `None` for a key
with no record, never begun or with its record lost: `not_attempted` is never stored. A key outside its
[bound](#input-bounds) raises `EffectInputInvalid`, as it does for a begin or
a settle. On SQLite it also works on a read-only open. A record holds no raw
evidence and no secret, so a refusal carries the stored record whole.

### Refusals and what to do

A refused begin or settle is a returned value, `EffectBeginRefused` or
`EffectSettleRefused`, carrying a `reason`. The last two rows are raised
instead, as `EffectInputInvalid` and `EffectRecordUnsupported` from
`ccs.core.exceptions`, each with a `reason` attribute. Nothing was written in
any row. Match `reason` on its whole value. The closed set is `EFFECT_REASONS`
in `ccs.core.exceptions`, with `EFFECT_BEGIN_REFUSAL_REASONS` and
`EFFECT_SETTLE_REFUSAL_REASONS` beside it.

| `reason` | From | What it means | What to do |
|---|---|---|---|
| `effect_outcome_unknown` | begin | the key's record is still `unknown`, whatever digest you sent: the first attempt may already have fired | do not fire, and **never fire under a new key while this one is `unknown`**. Reconcile with the provider, looking the effect up by the key or reference you sent it. Settle the key only if you are the identity that began it, or the reconciler when one is named: `confirmed` if it happened, not when the provider has only accepted or queued it, and `rejected` only if it did not and cannot still happen (a paused or slow worker, or a call already sent, can still make it happen, and a search or a list that lags behind can miss it; see [Settling a key `rejected`](#settling-a-key-rejected)). A caller that did not begin the key leaves it to its owner, and acts as that identity only once the owner is known to have stopped (see [The owner must outlive the caller's process](#the-owner-must-outlive-the-callers-process)) |
| `effect_already_confirmed` | begin | the key is settled `confirmed` with this digest: the effect happened | do not fire; the record's `settled_by` and `evidence_digest` say who settled it and on which proof |
| `effect_key_rejected` | begin | the key is settled `rejected` with this digest: the effect did not happen, and the key stays spent | to try the effect again, begin it under its next retry key: the effect's first key plus `/2` for the first retry, then `/3` in its place (see [The owner must outlive the caller's process](#the-owner-must-outlive-the-callers-process)). When that begin is refused too, follow the row of its `reason` |
| `effect_payload_mismatch` | begin | the key is settled with another digest: it names another effect, or the same one with other payload bytes | do not fire under this key. Other payload bytes alone do not make it another effect, and only another effect takes a key of its own. For a retry of the recorded effect, read the record: `confirmed` means that it is done, and `rejected` that the retry begins the effect's next retry key (see [The owner must outlive the caller's process](#the-owner-must-outlive-the-callers-process)). When you cannot tell which it is, do not fire, and report the key |
| `effect_basis_stale` | begin | the key has no record, and an input the decision read is no longer what you read: its version, registration or carried owner generation moved, or its path has no record, or, for a member without a registration, more than one record carries its path (pass the member's registration). From a `CoherentVolume` or over HTTP, it is also the answer when the begin can tell that the read behind a member returned bytes that are not the content of the version it names: the member carries the registration that read reported, or it carries none and the same volume or session read it (see [From a `CoherentVolume`](#from-a-coherentvolume) for what a begin does not see). `record` is `None`; `stale_members` lists every stale member, in your order | do not fire. Read those inputs again, decide again from what you read, and begin again: the key is still fresh. While an input holds an edit made outside the coordinator, reading it again does not help: commit that content through the coordinator or undo the edit first |
| `effect_not_found` | settle | there is no record for the key | check the key, and that this is the store the begin wrote to: a deleted store, or one restored from an older copy, has forgotten its keys, and a record whose begin answered `durable: false` may not survive a restart of the coordinator or a crash of its store. When the key is right, the effect may already have happened: do not run it again under this key or a new one, and reconcile it with the provider by hand |
| `effect_not_owner` | settle | no reconciler is named, and `caller` is not the identity that began the key; the refusal's record names the owner | leave the key to its owner. Once the owner is known to have stopped, settle as that identity or name a reconciler (see [The owner must outlive the caller's process](#the-owner-must-outlive-the-callers-process)) |
| `effect_reconciler_only` | settle | a reconciler is named, and `caller` is not it: while one is named, only it settles, and the key's owner is refused too | leave the key to the reconciler, or settle as the reconciler (see [Naming a reconciler](#naming-a-reconciler)) |
| `effect_already_settled` | settle | the key is already `confirmed` or `rejected` | nothing, when this is a retry of your own settle: compare the refusal's `record.state`, `record.settled_by` and `record.evidence_digest` with what you sent. When the state is not the one you sent, do not settle again: another worker with your identity or a reconciler settled the key, and the effect may have been fired again under its next retry key, so reconcile by hand |
| `effect_input_invalid` | raised by begin, settle or read | an input is outside its bounds (see [Input bounds](#input-bounds)); `input_name` names it, and the message never repeats the value | fix that input, but when it is a `key` and that key is a retry key or one you were given, report it and do not shorten it: the shorter key is another key, so its begin is admitted and the effect can fire twice (see [The owner must outlive the caller's process](#the-owner-must-outlive-the-callers-process)) |
| `effect_record_unsupported` | raised by every call | the registry in use keeps no effect records; the service never keeps one in its own process instead | run on `SqliteArtifactRegistry`, or on the in-memory `ArtifactRegistry` for a test |

**A stuck `unknown` key.** A key stays `unknown` until it is settled: by its
owner, or by the reconciler while one is named. Nothing times it out, and this
release has no call that lists or releases such keys. Reconcile it: learn from
the provider whether the effect happened. If it did, settle `confirmed`.
Settle `rejected` only if it did not happen and cannot still happen, as
[Settling a key `rejected`](#settling-a-key-rejected) says, and only then
begin the next attempt, under the effect's next retry key (see
[The owner must outlive the caller's process](#the-owner-must-outlive-the-callers-process)).
When you cannot tell, leave the key `unknown` and do not fire the effect under
this key or any other.

### The record over HTTP

The Python coordinator serves the record to any client that holds the
workspace's bearer secret, as three routes beside `POST /hooks/effect-fence`:

| Route | Request body | Answer, HTTP 200 |
|---|---|---|
| `POST /hooks/effect-begin` | `session_id`, `key`, `payload_digest` and `basis`, a list of members, each with `path`, `version` and, optionally, `owner_generation`, `registration` and `name_kind` (`file`, the default, or `key`) | `{"ok": true, "record", "durable"}`, or `{"ok": false, "reason", "record", "stale_members"}` |
| `POST /hooks/effect-settle` | `session_id`, `key`, `settled_as` (`confirmed` or `rejected`) and `evidence_digest` | `{"ok": true, "record"}`, or `{"ok": false, "reason", "record"}` |
| `POST /hooks/effect-record` | `session_id` and `key` | `{"ok": true, "record"}`, or `{"ok": false, "reason": "effect_not_found", "record": null}` |

A body may also carry `agent_id`, a subagent id, which is checked and not
recorded; any other field is a `400` naming it, and so is a basis member with
any other field, `content_hash` included. A `record` is the stored
record as JSON: `key`, `payload_digest`, `state`, `owner`, `basis`,
`begun_at`, `settled_at`, `settled_by` and `evidence_digest`, the identities
written as dashed UUIDs and `null` where a field is unset. The reasons, and
what to do about each, are those of
[Refusals and what to do](#refusals-and-what-to-do). Each `stale_members`
entry is the member as you sent it, with its path as you spelled it and every
optional field it left out as `null`, or `file` for `name_kind`. A refused
begin or settle wrote nothing.

- **The caller is the session.** The owner a begin records, and the settler a
  settle records, is the session-level identity of `session_id`, derived as
  [Naming the successor](#naming-the-successor) shows, never one folded with
  `agent_id`. Every request must present the
  [caller principal](#caller-principal) that `POST /principal/claim` bound to
  that session, so a session claims one before its first call. A request
  without one is answered `400` with `reason` `caller_principal_absent`,
  whether or not the session has claimed one, before anything is read.
  Every process or subagent that posts as one `session_id` is one owner, and
  the record cannot tell them apart, so give each worker that begins keys
  while another runs a session of its own (see
  [The owner must outlive the caller's process](#the-owner-must-outlive-the-callers-process)).
- **A basis path is looked up as a read names it.** Each member's `path` goes
  through the coordinator's request-name check, so a spelling that names the
  same tracked file finds its record. An untracked path is a `400`.
- **Build a member only from a pre-read that confirmed the bytes.** Send the
  hash of the bytes you read as `content_hash`, and build no member from a
  strict-mode deny, a `degraded` answer, or one that flags
  `"hash_differs": true` (at the top level of a fresh answer, under `summary`
  on a stale one). A flagged answer still reports a version and an
  `owner_generation`. When your hash is not the hash of the recorded content, a
  begin that names them is refused `effect_basis_stale`: from any session when
  it passes the `registration` that answer reported, and without one only from
  the session that read. The coordinator keeps the second in memory until that
  session, once refused, reads the recorded content again, and loses it when it
  restarts, so ask for the registration and pass it. A read that sent no
  `content_hash` was compared with nothing, and a begin that names it is
  admitted.
- **A refused input is a `400`**: `{"error", "reason": "effect_input_invalid",
  "input"}`, where `input` names the field and the text never repeats its
  value. The bounds are those of [Input bounds](#input-bounds).
- **An answer that may have landed is never `ok: true`.** A begin or settle
  the coordinator could not finish in time, or whose work failed, answers
  `{"ok": false, "degraded": true, "reason": "commit_unconfirmed", "held_by"}`.
  The record may have been written: do not fire. No answer at all, as when your
  own request times out, means the same. After a lost begin, send the
  same begin again, whose answer is the key's record, not this attempt's: an
  `effect_outcome_unknown` answer cannot tell this begin from an earlier one
  that fired, so it never means the effect did not fire. After a lost settle,
  read the key with `POST /hooks/effect-record` before settling again, and
  never fire the effect under that key, whatever state the read shows: the
  settle may have landed or may still land (see
  [Settling a key `rejected`](#settling-a-key-rejected)). A read that finds
  no record means that the record was lost, never that the effect did not
  fire. A read cut short answers
  `{"ok": false, "degraded": true}`, which says nothing about the key.
- **Nothing retries.** Never begin a key again in a loop on
  `effect_outcome_unknown`: the key stays `unknown` until it is settled.
- **A registry that keeps no effect records** answers
  `{"ok": false, "reason": "effect_record_unsupported"}` on all three.
- **While the coordinator drains before it stops** begin and settle are
  refused with `503`, and
  the record is still read.
- **Size.** A begin's body may be up to 1 MiB, which 64 members at the longest
  path fit in; every other route keeps the usual limit.
- **The Claude Code plugin's Node coordinator** answers `404` on all three.

### From a `CoherentVolume`

A `CoherentVolume` attached to a Python coordinator sends the same three calls
over those routes, as its own session:

| Call | Returns |
|---|---|
| `volume.effect_begin(key, *, payload_digest, basis_members)` | `EffectBeginAdmitted(record, durable)` or `EffectBeginRefused(reason, record, stale_members)` |
| `volume.effect_settle(key, *, settled_as, evidence_digest)` | `EffectSettled(record)` or `EffectSettleRefused(reason, record)` |
| `volume.get_effect_record(key)` | the `EffectRecord`, or `None` for a key with no record (never begun, or its record lost) |

Build each basis member from a read of the input:
`EffectBasisMember(**volume.read_for_basis(path)[1].to_wire())`. To record the
owner generation as well, read with
`data, version, generation = volume.read_with_version_generation(path, want_registration=True)`
and build
`EffectBasisMember(path, version, owner_generation=generation, registration=volume.last_read_registration)`;
`last_read_registration` is `None` when the coordinator reported no
registration for that read, and the member then names none. When `generation`
is `None`, build no member from that read: the bytes may not be the content of
the version it returned. `reacquire()` and read again, or use
`read_for_basis`, which refuses such a read. While the file holds an edit made
outside the coordinator, reading again does not help: commit that content
through the volume, for example with `write`, or undo the edit, then read
again.

**A begin refuses a read of other bytes.** When the bytes a read returned were
not the content of its version, `last_read_registration` is a registration that
names no record, and a begin that passes it is refused `effect_basis_stale`,
from this volume or another one. For a member with no registration, only the
volume that read can tell: it remembers the version, and its begins refuse that
version until, once refused, it reads the recorded content again. So a volume
that read other bytes and later the right ones can refuse a sound member once;
read again and begin again. A begin does not see these cases:

- a member with no registration that another volume or process passes;
- a member that carries the registration of another read: pass the one the same
  read reported;
- a file the coordinator holds no content for, whose reads it cannot compare
  (see [What the basis check does not do](#what-the-basis-check-does-not-do));
- bytes that came from anywhere but this volume's reads.

To have the bytes themselves compared, check them just before the begin, with
the hash of the bytes the decision used, and begin only on `proceed`:

```python
import hashlib

from ccs.core.basis import BasisMember, EffectBasisMember

data, version, generation = volume.read_with_version_generation(path, want_registration=True)
registration = volume.last_read_registration
...  # decide from data
used = BasisMember(path, version, registration, content_hash=hashlib.sha256(data).hexdigest())
if volume.check_basis([used]).answer == "proceed":
    member = EffectBasisMember(path, version, owner_generation=generation, registration=registration)
    outcome = volume.effect_begin(key, payload_digest=payload_digest, basis_members=[member])
```

The check also holds for a file with no recorded content, which the begin alone
accepts; `gate()` and `swg_gate` hold it too. The begin then
refuses a version that moved after the check. Because the check compared the
bytes, a `proceed` also settles a read whose `generation` is `None`: the rule to
build no member from it is for a begin without this check. Here `path` must be
the file's own path from the volume's root, since `check_basis`, unlike a read
or a begin, follows no link and takes no absolute path; the member
`read_for_basis` returns already names the file so.

The volume names each member's path as its reads name it, from its root and
through any link, so a member built from the path you read reaches the row that
read reached, and the record names the file. Links are followed when the begin
is sent, not when the read ran: a link retargeted since the read names another
file, which only a member carrying its registration tells apart, so pass the
registration, or build the member with `read_for_basis`, whose member names the
file its read reached. A refusal's `stale_members` hold each member as you
passed it.
A member path that leaves the volume's root, runs into a link that loops, or
holds a character no file name can (a NUL, a lone surrogate) is refused with
`EffectInputInvalid` naming `basis` before anything is sent. The owner is
the volume's session, whichever attempt of it begins the key, so a
`reacquire()` or a lost `write_cas`, each of which starts a new attempt, does
not stop the volume settling its keys. The volume never retries a begin or a
settle, and in both `on_error` modes it raises:

- `CommitUnconfirmed` when the begin or settle may have landed. Do not fire.
  After a lost begin, begin again with the same key: the answer is the key's
  record, not this attempt's, so `effect_outcome_unknown` never means the
  effect did not run. After a lost settle, read the key with
  `get_effect_record` before settling again, and never run the effect under
  that key, whatever state the read shows: the settle may have landed or may
  still land (see [Settling a key `rejected`](#settling-a-key-rejected)). A read that
  returns `None` means that the record was lost, never that the effect did not
  run.
- `EffectInputInvalid` for an input the coordinator refused, naming it.
- `EffectRecordUnsupported` against a coordinator that keeps no effect
  records: the Node coordinator, a Python one older than this release, or a
  registry without them.
- `CallerPrincipalRefused`, as for any request of the volume.

Each volume is a session of its own, which ends with it. A key a volume began
and did not settle before its process stopped is settled only by a named
reconciler. Every thread or task that calls one volume acts as that one
owner, so any of them can settle a key another began. Give each worker that
may begin keys while another runs its own `CoherentVolume` (see
[The owner must outlive the caller's process](#the-owner-must-outlive-the-callers-process)).

### The owner must outlive the caller's process

While no reconciler is named, only the identity that began a key can settle
it. Pass as `caller` an identity the caller can present again after its own
restart: derive it from a name for one worker slot, such as
`uuid.uuid5(namespace, name)` with a name like `invoicer/slot-1`, or
`session_to_agent_id(session_id)` (see
[Naming the successor](#naming-the-successor)) for a session id that outlives
the restart, or read back one it stored. Never mint one per process with
`uuid.uuid4()`. A caller that does cannot settle, after a crash, the keys its
earlier process began.

**One identity that begins keys is used by one worker at a time: one process,
thread or task.** Two workers running at once under one identity, in one
process or in two, settle each other's keys, and the record cannot tell them
apart: one of them can settle `rejected`, after a lookup that found nothing
yet, a key the other is still firing. A restarted worker takes the identity
back only once the earlier one is known to have stopped, such as its
supervisor seeing the process exit, or the code that started it seeing the
thread or task end with nothing it started still running: never a silence, a
missed heartbeat or a timeout. So a slot name names one worker, never a role,
a pool of processes or a thread pool, and each worker that runs while another
does takes its own slot name. The rule holds while a reconciler is named too.

**When a job reaches a second worker** while the first is still running,
paused or slow, as when a queue delivers the job again, the second worker
begins under its own identity and the same key. The key names the effect,
never the worker, so its begin is refused while the first worker's key is
`unknown`.
Every worker derives the key of each retry the same way too, from the effect
and the retry's number, never from the worker or at random, so two workers
retrying one job reach one key. The effect's first key carries no retry
number, the first retry adds `/2`, as in `billing/invoice-0042/charge/2`, and
the next adds `/3` in its place. Only once the effect's latest key is settled
`rejected` does a retry take a new key, so the number never follows a queue's
delivery count or a worker's own attempts: a job delivered again starts from
the effect's first key. After the `rejected` settle of the effect's latest key,
when its begin answered `durable` `False`, the retry starts again from the
first key instead, on a store that keeps its records (see
[Settling a key `rejected`](#settling-a-key-rejected)).
Choose a new effect's first key of at most 250 bytes, so that its retry keys
fit the 255-byte limit. Never shorten a key already in use: the shorter key is
another key, so its begin is admitted and the effect can fire twice. A retry
key that does not fit is refused `effect_input_invalid`: report it, and do not
shorten it either.

A worker restarted under its slot identity settles the keys its earlier
process began, once that process is known to have stopped. To settle the keys
of a worker known to have stopped whose identity nothing can present again,
such as one minted per process with `uuid.uuid4()` or the session of a volume
or an MCP server, name a reconciler (see
[Naming a reconciler](#naming-a-reconciler)): it settles any key, whoever
began it, as [Settling a key `rejected`](#settling-a-key-rejected) says.
Without one, since this release has no way to release them, those keys stay
`unknown` for good. Only UUIDs are stored, and a settle compares them in
constant time.

### Settling a key `rejected`

Settle a key `rejected` only when its effect did not happen and cannot still
happen. A lookup that finds nothing is proof only when no worker (a process,
thread or task) that may still fire the key is running, no call already sent
can still land, and the lookup shows every write the target has applied. A
search or a list that can lag behind is no proof. A worker that is paused or
slow, a job still in a queue and a provider that applies a call late can each
still make the effect happen. A `rejected` settle is what lets the next
attempt begin, under the effect's next retry key (see
[The owner must outlive the caller's process](#the-owner-must-outlive-the-callers-process)),
so a wrong one fires the effect twice.

A call the target has only accepted or queued settles the key neither way: it
can still happen, and it can still fail. Settle `confirmed` only once the
target shows that it applied the call. A key settled `confirmed` too early is
not tried again, even when the call then fails.

**Once you have asked to settle a key, never fire its effect under that key**,
whatever the answer: a settled record, a refusal, an error or none. A settle
whose answer was lost may have landed or may still land, and once the key is
`rejected`, another worker can begin the next retry key and fire the effect
too. Neither a later read of the key nor a later begin of it changes that.

To fire the effect after all, first get the key settled `rejected`: after a
lost answer, read the key, and settle it again if it reads `unknown`. Then
begin the next retry key. One case differs: when the begin of the effect's
latest key answered `durable` `False`, start again from the effect's first key
after the `rejected` settle, on a store that keeps its records (see
[Durable and in-memory admissions](#durable-and-in-memory-admissions)).

These rules hold for the key's owner and for a reconciler alike.

When you cannot tell, leave the key `unknown`, do not fire the effect under
this key or any other, and escalate: report the key to someone who can find
out. When all you have is a lookup that found nothing and can lag behind, you
cannot tell.

### Naming a reconciler

A workspace may name one identity as the settler of every key. While one is
named, a settle is taken only when its caller is that identity, for any key,
whoever began it. Every other settle is refused `effect_reconciler_only`, the
key's owner included, so an agent session can no longer mark its own effect
`confirmed` or `rejected`. The reconciler, a process you run apart from the
workers, looks each `unknown` key up with the provider and settles it,
including the keys of workers known to have stopped before they settled. A
key on its list may belong to a worker that is still running, paused or slow,
so it settles `rejected` only as
[Settling a key `rejected`](#settling-a-key-rejected) says: a key's
`begun_at` age and a worker's silence are not evidence that the worker has
stopped. While none is named, each key's owner settles it.

That has a cost. While a reconciler is named, a worker cannot record its own
success: every key it begins stays `unknown` until the reconciler settles it.
No call lists the keys in `unknown`, so the reconciler needs its own list of
the keys to look at, such as one each worker appends to before it begins,
naming the key and the worker. A worker may add a second entry for a key once
it will never fire it, saying it never sent the call or that the provider
declined it for good: that entry is evidence that this worker cannot still
fire the key, which the reconciler weighs with its own lookup.

**The coordinator reads the reconciler from `.coherence/effect-reconciler.json`
at every start**, and from nowhere else. No environment variable, flag or
route names it: the first process to need the coordinator starts it, and its
settings would then decide who may settle. To name one:

1. Run `agent-coherence-effect-identity`. It mints a new session for the
   reconciler and prints the session, the identity that session's caller
   principal binds to, and the line to write:

   ```text
   agent-coherence-effect-identity: session <session id>
   agent-coherence-effect-identity: identity <identity>
   agent-coherence-effect-identity: write to .coherence/effect-reconciler.json: {"format": 1, "reconciler": "<identity>"}
   agent-coherence-effect-identity: run agent-coherence-effect-settle and -record with --session <session id>
   ```

2. Write the JSON object that the third line ends with, as printed, to
   `.coherence/effect-reconciler.json`.
3. Restart the coordinator so that it reads the file:
   `agent-coherence-coordinator --prepare-for-migration` stops it, releasing
   every write grant, and the next start reads the file. The stop cuts off every
   attached `CoherentVolume` and MCP server for good, so restart those servers
   and build those volumes again; the reconciler settles the keys they left
   `unknown`.
4. Check that `agent-coherence-status --json` shows
   `"effect_reconciler_named": true`. Every `/status` view carries that flag,
   and none names the identity.

The reconciler settles and reads keys as that session:

```bash
agent-coherence-effect-settle --session <session id> --rejected --evidence-digest <sha256 hex> billing/invoice-0042/charge
agent-coherence-effect-record --session <session id> billing/invoice-0042/charge
```

`--session` is required, and neither command acts as the session
`CLAUDE_CODE_SESSION_ID` names, so an agent's shell never acts as the
reconciler by accident. A session id written in uppercase is refused, since
it derives another identity. Each run presents the session's caller
principal, which the first run claims and stores under `.coherence/`, as the
handoff commands do. Neither starts a coordinator: when none is running, as
after an idle stop, start one with `agent-coherence-coordinator` first, or start
the [service](#running-the-coordinator-as-a-service) if the workspace has one.
`--evidence-digest` is
the SHA-256 of your proof of the outcome (see [Evidence](#evidence)). Exit
codes: `0` done; `1` a usage error, with nothing sent; `2` refused,
unreachable, an answer the coordinator could not confirm, or an `ok` answer
the command cannot read as the key's (for a settle, in the outcome and with
the evidence sent), after which you read the key before you settle it again; `4` a coordinator that does not
serve the routes. A reconciler in another language posts to
[the routes](#the-record-over-http) as that session, presenting its
principal.

The file holds exactly `{"format": 1, "reconciler": "<identity>"}`, the
identity a version-5 UUID written dashed and lowercase. A start never reads a
file it cannot read as one reconciler as naming none, which would let each
key's owner settle. A raw session id (a version-4 UUID), an uppercase
spelling, another field, or a file over 256 bytes or not a regular file
refuses every start of a coordinator, whichever process starts it:
`agent-coherence-coordinator`, or a `CoherentVolume` or the MCP server whose
attach starts one. The start fails with one line naming the file and the
command that prints the identity, as `CoherenceDirRefused` with `kind`
`effect_reconciler_invalid`, and `agent-coherence-coordinator --check-store`
answers `coherence_dir_refused` with the same line. A link at the file's name
is never followed and refuses the start the same way, with `kind`
`coherence_link`. A client that joins a coordinator already running reads
nothing, so a file written or broken while one runs takes effect at the next
start. Remove the file to name no reconciler. The Claude Code plugin's Node
coordinator does not read the file and serves none of the routes.

**Keep the reconciler's session to the reconciler.** Its session id and the
`.coherence/caller-principal-<id>` files its first run stores are its
credential. Never give that session to an agent, a Claude Code hook or an MCP
server, which would then settle as the reconciler. To replace it, run
`agent-coherence-effect-identity` again, write the new line, restart the
coordinator and check `/status`.

**On one host, under one OS user, this is a convention, not a separation.**
Every process that runs as the workspace's user can read the bearer secret
and the reconciler's principal files, and can remove or rewrite
`.coherence/effect-reconciler.json`. A removed or rewritten file takes effect
at the next start, including the restart after an idle stop, and from then
on lets each key's owner, or another identity, settle. The rule keeps a
well-behaved agent from settling its own effects; it does not stop a process
of the same user that sets out to. Have the reconciler check
`effect_reconciler_named` in `/status` before each pass, and stop when it
reads `false`.

A `CoordinatorService` you build in your own process takes the reconciler as
an argument, `CoordinatorService(registry, effect_reconciler=identity)`, with
`identity` a `uuid.UUID`. Pass the identity `agent-coherence-effect-identity`
printed, so that the same reconciler settles in process and over HTTP.

### Durable and in-memory admissions

`EffectBeginAdmitted.durable` says whether the record survives a process
restart. It is `True` on a file-backed `SqliteArtifactRegistry` store, whose
begin is synced to disk before it returns (see [Durability](#durability) for
the limits). It is `False` on the in-memory `ArtifactRegistry`, the registry
`CCSStore` and the framework adapters run on, and on a SQLite store kept in
memory, such as `SqliteArtifactRegistry(":memory:")`. Neither keeps a record
past its process: after a restart every key is unrecorded, and a begin of a
key whose effect may already have fired is admitted again. A caller guarding
an effect that must not happen twice, one its provider would not deduplicate,
refuses a non-durable admission and does not fire.

### On the Postgres binding

The library's Postgres binding (`ccs.coordinator.postgres`) keeps effect
records too, with the same refusals. A coordinator that
[keeps its state in Postgres](#keeping-coordinator-state-in-postgres) serves
[the routes](#the-record-over-http) from its tenant, through the same service
calls, and a `CoordinatorService` you build in your own process on the binding
begins and settles in the same way. The tests run the binding's effect-record
contract against a real Postgres server, but not yet the routes of a
coordinator that keeps its state there. On that binding:

- **Records are per tenant.** A key begun in one tenant is unrecorded in
  another, and each tenant has its own namespace of keys.
- **Every begin and settle commits with `synchronous_commit` on**, whatever
  the session or the server sets. `durable` says whether the commit that
  admitted the record was flushed to disk on that server, which is the
  server's `fsync` setting at that commit. It covers a crash and restart of
  that server and nothing beyond it. A bind logs a warning when the server
  runs with `fsync` off.
- **The store keeps no reconciler.** The coordinator passes the reconciler it
  was started with on every settle, so a settle is decided by the reconciler of
  the coordinator serving the tenant at that moment. One started with none lets
  each key's owner settle its key in that tenant.
- **A store at an earlier schema version is refused at bind** until the script
  `render_upgrade_sql` in `ccs.coordinator.postgres.provisioning` renders has
  moved it to version 5. The upgrade keeps every row, the records included, and
  runs in one transaction; see
  [Upgrade the store in Postgres](#upgrade-the-store-in-postgres).

### Keys

All callers that begin on one store share one namespace of keys, whatever
their owner or basis: a begin by another caller on your key is refused just as
your own retry would be. Choose keys that name the effect and cannot collide
with another caller's, such as a prefix for your service and the id of the
business object, as in `billing/invoice-0042/charge`. A key never names a
second effect: a `rejected` key stays spent, and a new attempt takes the
effect's next retry key (see
[The owner must outlive the caller's process](#the-owner-must-outlive-the-callers-process)).
Another store does not know your keys, and neither does this one after
it is deleted or restored from an older copy.

### Evidence

A settle never hands the library its evidence. You keep the proof of the
outcome, such as the provider's record of the charge, deployment or message,
and pass `evidence_digest`, the SHA-256 you compute over it as 64 lowercase
hex digits. For `rejected`, the proof is a positive answer that the effect was
not applied, such as the provider reporting no charge under your key in a
lookup that shows every charge it has applied, never
the absence of an answer, and it is proof only once nothing can still fire the
key (see [Settling a key `rejected`](#settling-a-key-rejected)). The store keeps the digest and the identity that
settled (`settled_by`), never the proof, and never checks one against the
other: keep the proof where you can produce it again, and its digest in the
record tells you whether a proof you hold is the one the settle named. Keep
credentials, tokens and personal data out of keys and basis paths: the store
keeps keys and their digests, payload digests, owner and settler ids, basis
paths and evidence digests with no retention bound and no way to delete one
record (see [security.md](security.md#effect-outcome-records)).

### Input bounds

Each input is checked before anything is stored (a read checks its key too),
and a value outside its bound raises `EffectInputInvalid`:

| Input | Bound |
|---|---|
| `key` | a string of 1 to 255 UTF-8 bytes (`EFFECT_KEY_MAX_BYTES`), with no NUL |
| `payload_digest` | 64 lowercase hex digits: a SHA-256 |
| `basis_members` | 1 to 64 `EffectBasisMember`s (`BASIS_MAX_MEMBERS`), naming each path and each registration once, each path UTF-8 text with no NUL (a name `os.fsdecode` gave a non-UTF-8 file is refused) |
| `caller` | a `uuid.UUID` |
| `settled_as` | `"confirmed"` or `"rejected"` |
| `evidence_digest` | 64 lowercase hex digits: a SHA-256, for `"confirmed"` and `"rejected"` alike |
| `begun_at` | wall-clock epoch seconds: a finite float, or an int within ±2**53 (exact as a float); never a bool, `None`, NaN or an infinity |
| `settled_at` | the same bound as `begun_at` |

`EFFECT_KEY_MAX_BYTES` is in `ccs.core.types`, and `BASIS_MAX_MEMBERS` is in
`ccs.core.basis`.

### What the record does not do

- **It never verifies.** The states and the evidence digests are what the
  settler reported.
- **It fires, retries and reconciles nothing.** It records the intent and the
  outcome; the caller fires the effect, reconciles it with the provider and
  settles the key.
- **Nothing is held while the effect runs.** A begin commits before the effect
  and a settle after it, so no lock or transaction spans the effect.
- **One instant.** The basis is compared when the begin is admitted; an input
  that moves after that, while the effect runs, is not seen.
- **One store.** A record lives in the store the registry opens, as durably as
  that store (see [Durability](#durability)); the in-memory registry forgets
  every record when its process ends.
- **No listing and no release.** No call lists the keys stuck in `unknown` or
  releases one: only a settle, by the key's owner or by the named reconciler,
  moves a key.
- **One kind of coordinator.** The Python coordinator serves the routes; the
  Claude Code plugin's Node coordinator serves none of them and does not read
  the reconciler file.
- **No separation between same-user processes.** A named reconciler is a
  convention that every process of the workspace's user can lift (see
  [Naming a reconciler](#naming-a-reconciler)).

### Upgrading

Records live in their own table, added by registry schema version 11 and
extended by version 12. A store at an earlier version migrates on its first
read-write open by this release, and earlier releases refuse it from then on:
back up `.coherence/` first, as [Upgrading from 0.18.0](#upgrading-from-0180)
describes.

## Caller principal

The coordinator authenticates the workspace, not the caller: one bearer secret
covers every process, and the session a request acts as is the `session_id` in
its body. A **caller principal** is a value the coordinator issues and binds to
one session, so that a request naming that session can be checked against it.
For a long-lived client it turns "a writer sent the wrong session id" — a copied
request, a stale id after a fork, a retry that picked up a peer's id — from a
silent success into a refusal.

It is not a security boundary. The bearer secret still gives full authority over
the workspace, and every principal is stored in `.coherence/state.db`, where any
process running as your OS user can read it, or, when the coordinator keeps its
state in Postgres, in the Postgres store instead
([details](#keeping-coordinator-state-in-postgres)). What a principal catches
depends on the client:

- A long-lived client — `CoherentVolume`, the MCP server, the substrate session —
  is issued one principal for its own session and presents only that one, so a
  request it sends naming any other session is refused.
- The Claude Code hook client runs once per hook event and finds its principal
  in `.coherence/` by the session id in the event. A hook carrying another
  session's id can therefore find that session's principal too. On this surface
  the principal makes a client that never claimed, or one presenting the wrong
  principal, visible; it does not tell sessions apart. The
  [handoff commands](#handoff-commands) find a session's principal the same
  way, by the session id they are given.

### You usually do nothing

The Claude Code hook client, `CoherentVolume`, the MCP server and the substrate
session claim a principal for their session and send it on every request. If
the binding disappears because `state.db` was deleted, the next request the
coordinator refuses makes each of them claim again with the nonce it kept, and
the request is sent once more with the principal that comes back. A claim whose
*answer* is lost is handled the way each client handles any unanswered
coordinator request: the hook client, and a `CoherentVolume` built with
`on_error="degrade"`, carry on and claim again with the same nonce before their
next request; a strict `CoherentVolume` (the MCP server's is strict) and the
substrate session fail closed at construction, so the object is never built,
and a later attempt is a new session with a new nonce — the first binding is
left unused. (A strict volume's forked child attaches on its first request
instead: that request raises, and its next one claims again with the same
nonce.) A client written before principals existed keeps working
unchanged: its sessions never claim one, and a request naming a session that
never claimed one is admitted exactly as before (and counted, see below),
unless it is a `pre-edit` that opts in with `"if_unheld": true`.

The Claude Code plugin's Node coordinator issues no principals. It answers
`/principal/claim` with `404`, and clients proceed without one; the hook
clients skip the request altogether when `.coherence/server.pid` names the Node
backend. An opted-in `pre-edit` needs no principal there either (see
[Acquire-or-fail on `pre-edit`](#acquire-or-fail-on-pre-edit)).

The hook client keeps a session's nonce and principal in two files under
`.coherence/`; they are listed, with what to do about them, among the
coordinator's other local files in
[security.md](security.md#local-config-and-data-files).

### What is checked, and where

Every route that takes a `session_id` is in one of three classes:

| Class | Routes | A request naming a session that has claimed a principal… |
|---|---|---|
| require | `/hooks/pre-edit`, `/hooks/session-stop`, `/hooks/post-edit`, `/hooks/post-edit-cas`, `/hooks/effect-fence`, `/workspace/checkpoint`, `/workspace/restore/register`, `/workspace/restore/status`, `/workspace/restore/member`, `/handoff/transfer`, `/handoff/accept`, `/handoff/decline`, `/handoff/withdraw`, `/basis/commit` | …must present it. Without it, or with a different one, the answer is `400`. |
| accept | `/hooks/pre-read`, `/hooks/pre-bash`, `/hooks/pre-grep`, `/hooks/session-start`, the five `/session/*` routes, and `/basis/check` | …is admitted without it, but refused with a different one. |
| mint | `/principal/claim` | …is where principals come from; its gate is the mint nonce. |

The require class is the routes that take, release or commit a session's
grants, record who wrote a version, answer the effect fence about a session's
grant, record workspace ownership, or hand a session's claims on or settle a
[handoff](#targeted-grant-handoff) in its name — the things a caller naming the
wrong session could do to someone else's work. `pre-edit` is among them because
a grant taken without the principal could then be neither committed nor
released. The accept-class reads move no version and take no write grant, but
they do deliver the named session's pending notices, so a read naming the wrong
session can consume advisories meant for it, and the read hooks can re-grant
the named session a read of a file whose copy went stale, in strict mode too
(see [security.md](security.md#who-the-coordinator-can-tell-apart)). The
snapshot-session routes are
accept-class because each is already gated by the server-issued session token.
That token is issued to whichever session `/session/begin` names, and that
route is accept-class too, so a request that presents no principal and names a
bound session commits as that session on `/session/commit` and
`/session/commit_all`. Against a live handoff of the path it is therefore
refused as that session when that session is the giver, completes the handoff
when it is the successor, and is recorded as the counterparty of an overtake
otherwise. `/basis/check` is accept-class for another reason: its answer does
not depend on who asks, and it registers, grants, drains and records nothing
for the named session, so a request naming a bound session learns only what
any request about the same paths learns.

A refusal is HTTP `400` with an `error` field naming the header and a `reason`
field: `caller_principal_absent` when a claimed session is named with no
principal, `caller_principal_foreign` when the principal presented is not the
one bound to the named session. Branch on `reason`, not on the text. It is never
a hold, and a refused request changes nothing, so it is safe to send again once
the client has the right principal.

One request needs a principal whichever session it names: a `pre-edit` that
opts in with `"if_unheld": true` is refused with `caller_principal_absent` even
for a session nobody claimed, and on an untracked path too (see
[Acquire-or-fail on `pre-edit`](#acquire-or-fail-on-pre-edit)).

The policy routes, `POST /policy/track` and `POST /policy/untrack`, name no
session and check no principal. One of their answers is a deliberate refusal
of a different kind: an untrack whose entry covers a path the coordinator
holds in strict mode gets HTTP `409` with `reason: "untrack_strict_path"`
and a `refused` list, and the same request is refused the same way while the
coordinator runs. See
[Status, track and untrack commands](#status-track-and-untrack-commands).

`GET /status` reports two counters at every tier: `caller_principal_absent_total`,
the requests this coordinator process admitted without a principal (a nonzero
value means some client is not sending one yet), and
`caller_principal_refused_total`, the requests it refused. Both are local
diagnostics that reset when the coordinator restarts.

### Writing your own HTTP client

1. Generate a mint nonce — 16 to 128 characters from `[A-Za-z0-9_-]`, for
   example `secrets.token_urlsafe(32)` — and keep it **before** you call. It is
   what lets you recover your principal if the response is lost.
2. `POST /principal/claim` with `{"session_id": ..., "mint_nonce": ...}`. The
   answer is `{"ok": true, "principal": "..."}`. A retry with the same nonce gets
   the same principal back. If the session is already bound under a different
   nonce, the answer is `{"ok": false, "reason": "caller_principal_claimed", "detail": ...}`
   and you do not become that session; a malformed request is `400`.
3. Send the principal in the `Coherence-Caller-Principal` header on every
   request that names the session. The principal appears in the claim response
   and nowhere else: never log it.
4. If a request is refused with `caller_principal_absent` or
   `caller_principal_foreign` — for example because `state.db` was deleted and
   the binding with it — claim again with the **same** nonce, and send the
   request once more with the principal you get back. Never pick a new nonce:
   that is what stops a client from taking over a session someone else has
   claimed.

A subagent shares its parent session's principal.

### Upgrading

Principals live in their own table, added by registry schema version 8. Like
earlier schema steps it is forward-only: once a workspace's `state.db` has been
opened by this version, an older release refuses it. Upgrade forward rather than
rolling back.

## Targeted grant handoff

A session that is done with a path can hand it to one named session, the
**successor**. The coordinator records the handoff, so afterwards it can tell a
deliberate handoff from an abandoned claim: the giver's late write is refused
with a reason that says it handed the path off, the successor can see that it
was handed the path and at which version, and the state log records the
giver's move under a trigger of its own, `handoff`, rather than as a release or
a reclaim.

Use it when one session passes its work on a file to another — a lead handing a
plan to a worker, a session ending its task handing the file it was editing to
the session that carries on — and the first session must not write that file
again unless the handoff is undone.

Most of this section describes the coordinator's HTTP API. Claude Code
sessions use it through the hook client and four console scripts: the hooks
deny the giver's edit and tell each session about the handoff in its read and
edit answers (see [Claude Code sessions](#claude-code-sessions)), and the
commands hand a path on and accept, decline or withdraw a handoff (see
[Handoff commands](#handoff-commands)). `CoherentVolume` has a method for each
verb (see [From a `CoherentVolume`](#from-a-coherentvolume)), and the MCP server
a tool for each (see [From the MCP server](#from-the-mcp-server)). Any other
client calls the routes over HTTP.

### What a transfer does

A transfer names one successor and one or more paths. For each path the giver
must hold a claim: a write grant (EXCLUSIVE, or MODIFIED after a commit) or a
standing SHARED read. The transfer then, for every path it admits, in one step:

- moves the giver's claim to INVALID under the `handoff` trigger. For the
  ownership epoch this counts as a release (see the
  [trigger vocabulary](#trigger-vocabulary) for what that does to it), but
  the giver keeps no read of the path, where a release leaves one;
- stores one **transfer record** for the path: the giver, the successor, the
  version at transfer, the hold shape given up, and a status;
- fences the giver, which can no longer write the path while the record is
  live.

It grants the successor nothing. The successor reads or acquires the path
itself, by the ordinary rules. Its acquire, its optimistic commit or its accept
completes the handoff; a read alone does not.

**A transfer does not reserve the path.** No other session is refused because
of it: a third session's read is served, its acquire is granted and its
compare-and-swap commits by the ordinary rules. The record labels what happened
(see [Bystanders and overtake](#bystanders-and-overtake)); it keeps no one out.

**The parties are sessions.** The giver is the session the transfer request
names, and the successor is resolved to a session too. Every subagent and every
fresh attempt of the giver's session is fenced alike, and a subagent of the
successor's session accepts or declines for it. A transfer to the caller's own
session, directly or through one of its own subagents, is refused as
`handoff_to_self`.

| Call | Who may make it | Anyone else is refused with |
|---|---|---|
| transfer | a session holding a claim on the path; while a live record exists, only that record's giver | a per-grant reason (see [`POST /handoff/transfer`](#post-handofftransfer)) |
| accept | the live record's successor | `handoff_not_successor` |
| decline | the live record's successor | `handoff_not_successor` |
| withdraw | the live record's giver | `handoff_not_giver` |

### Statuses, and when a record is live

| `status` | Set when | Giver fenced |
|---|---|---|
| `pending` | the transfer landed and the successor has not acted | while live |
| `completed` | the successor accepted, acquired the path, or won an optimistic commit on it (`post-edit-cas`, or a snapshot-session commit) | while live |
| `overtaken` | a session other than the successor acquired the path or won an optimistic commit on it; the record names that session as its `counterparty` | while live |
| `declined` | the successor declined | no |
| `withdrawn` | the giver withdrew | no |
| `superseded` | never stored: the answer to a re-send of a transfer the giver has since replaced with one to another successor | — |

A record is **live** while the path's version still equals the version at
transfer and the record was neither declined nor withdrawn, whatever its status
says. The [`handoff` key](#the-handoff-key) and `/status` report `live` beside
`status`.

### The giver's fence

While its record is live, every write route refuses the giver's session on that
path, whichever subagent or attempt the request names. Nothing is granted,
committed or invalidated:

| Route | The giver's answer |
|---|---|
| `POST /hooks/pre-edit` | `{"ok": false, "reason": "handed_off", "successor": "<agent id>", "version_at_transfer": 7, "handoff": {…}}`, plus a deny in `hookSpecificOutput` that stops a Claude Code edit (see [Claude Code sessions](#claude-code-sessions)) |
| `POST /hooks/pre-bash`, for a shell command that writes the path | the `pre-edit` answer, byte for byte, deny included (see [Claude Code sessions](#claude-code-sessions) for the shell writes it recognizes) |
| `POST /hooks/post-edit` (`success: true`) | the same fields, with a context-only `PostToolUse` envelope in place of the deny |
| `POST /hooks/post-edit-cas` | the same fields, with no `hookSpecificOutput` |
| `POST /session/commit` | `{"ok": false, "reason": "handed_off", "successor": "<agent id>", "version_at_transfer": 7}` |
| `POST /session/commit_all` | the same, plus `path` naming the handed-off member; no member of the batch commits |
| `POST /workspace/restore/register` | the same, plus `path` |
| `POST /basis/commit` | a hold with an empty `moved` and `"target": {"path": …, "reason": "handed_off", "current_version": 7, "successor": "<agent id>", "version_at_transfer": 7}`; `CoherentVolume.commit_if_basis` raises `GiverFenced` (see [The target block](#the-target-block)) |

The fence covers writes only: a read from the giver is answered by the ordinary
rules and carries the [`handoff` key](#the-handoff-key) with its outcome,
unless the answer is a strict-mode deny. An admitted read also tells a Claude
Code giver, in words, that it handed the path off (see
[Claude Code sessions](#claude-code-sessions)).

`handed_off` is not a conflict to retry. No retry, re-read or reacquire clears
it, because the fence is keyed on the giver's session. The fence lifts only
when the record stops being live, which happens in exactly three ways:

- **the version moves**: any session commits a write to the path — the
  successor, or a bystander;
- **the successor declines** (`POST /handoff/decline`);
- **the giver withdraws** (`POST /handoff/withdraw`).

Nothing else lifts it. There is no timer: a handoff nobody acts on stays live,
and its giver stays fenced, for as long as the version stays put. Completion
does not lift it either — after the successor accepts or acquires, the giver
stays fenced until a write moves the version, so a late write from the giver
cannot land at the transfer version ahead of a successor that has not written
yet. A `session-stop` from either party, and a failed edit the giver reports,
leave the record as it is.

Once the fence has lifted, the giver's writes are judged by the ordinary rules
again. After the successor's commit, for example, the giver's compare-and-swap
at the transfer version answers `version_mismatch`.

Withdraw is the giver's own act: it needs the giver's session id and, if that
session has claimed a [caller principal](#caller-principal), that principal. If
the giver can no longer send it, the handoff ends only by the successor's
decline or by the next committed write to the path. A Claude Code session's
principal is stored under `.coherence/`, so a Claude Code giver can still
withdraw after its session has ended: run `agent-coherence-withdraw --session
<its session id> <path>` (see [Handoff commands](#handoff-commands)). A
client that keeps its principal only in memory, such as a `CoherentVolume` or
the MCP server, can withdraw only while its process is running (see
[When a volume or MCP session stops](#when-a-volume-or-mcp-session-stops)).

### Bystanders and overtake

Any session other than the giver and the successor is a bystander, and a
handoff never refuses one. A bystander's acquire (`pre-edit`) or optimistic
commit on a live record marks it `overtaken` and stores the bystander's
session-level agent id as the `counterparty`. That labels the record without
ending it: an acquire does not move the version, so after it the record is
still live and the giver still fenced. The bystander's commit moves the version
and ends the record.

While an overtaken record is live, the successor's own acquire or optimistic
commit marks it `completed`. An accept does not: accepting an overtaken record
answers `ok: true` with `"status": "overtaken"` and the `counterparty`, and
changes nothing. The successor's decline and the giver's withdraw end an
overtaken record as they end any other.

Bystanders see the record in the `handoff` key of their read and edit answers,
with `"role": "bystander"`, and a Claude Code bystander is also told in words
(see [Claude Code sessions](#claude-code-sessions)). The key is advisory:
nothing stops a bystander that writes past it.

While a record is live, no session other than its giver can hand the path on,
the successor included: their transfer of that path is refused as
`handoff_in_flight`, naming the pending giver and successor, until the handoff
ends.

### Naming the successor

Name the successor by its **session-level agent id**: the agent id the
coordinator derives from the successor's session id alone, with no subagent id.
In Python that is `session_to_agent_id(session_id)` from
`ccs.adapters.claude_code.coordinator_server`, which computes
`uuid.uuid5(uuid.NAMESPACE_URL, "ccs-agent:claude-session-" + session_id)`. It is the id
`/status` lists in `sessions[]` for a Claude Code session's main thread, and the
id every answer about the record uses for both parties. The coordinator accepts
it hyphenated or as 32 hex digits, in either case, and answers with the
hyphenated lower-case spelling.

The coordinator must know the id, or every grant of the transfer is refused as
`handoff_successor_unknown`:

- A session-level id is known when its session has claimed a caller principal,
  as every bundled client does against this coordinator; the binding survives
  a coordinator restart. A session that never claimed one is known only while
  the coordinator's in-memory name map holds it, as below.
- A composite id — a subagent's, or the per-attempt id a `CoherentVolume` sends
  — is resolved to its session, so naming another session's subagent hands the
  path to that whole session. It is known only while the coordinator's
  in-memory name map holds it. The coordinator fills that map as identities
  make requests and loses it when its process exits, so after a restart a
  composite id is refused as unknown, even while it still holds a grant. It
  also drops a volume's attempt from the map when the volume ends that
  attempt (see [Attempts a volume ends](#attempts-a-volume-ends)), so an
  ended attempt's id is refused as unknown too.

So name the session-level id, which needs no live name map when the successor
has claimed a principal. A volume's current `vol.agent_id` is known too while
the volume is open, from that attempt's first request until a coordinator
restart: a volume never ends the attempt it is using. Where each kind of
session's id comes from:

- **A Claude Code session**: derive it from the session's id, which Claude
  Code sets as `CLAUDE_CODE_SESSION_ID` in the session's shells (see the
  [example](#example-handing-a-file-between-claude-code-sessions)).
- **A `CoherentVolume`**: `str(session_to_agent_id(vol.session_id))`, with the
  function above. Do not take a volume's id from `sessions[]` on `/status`:
  the ids listed there for a volume are its per-attempt composite ids, which
  the coordinator forgets at a restart or when the volume ends that attempt.
- **An MCP session**: the `session_agent_id` its own `swg_status` reports (see
  [From the MCP server](#from-the-mcp-server)).

A volume or MCP session is known as a successor as soon as it has claimed its
principal, which it does when it attaches to the coordinator.

### `POST /handoff/transfer`

All four handoff routes take JSON over `POST` and pass the same bearer-token
and host checks as every coordinator route (see
[Effect fence over HTTP](#effect-fence-over-http)). All four are require-class
for the [caller principal](#caller-principal): a request naming a session that
has claimed one must present it in the `Coherence-Caller-Principal` header.

| Field | Type | What it is |
|---|---|---|
| `session_id` | UUID string | The giver's session. |
| `successor` | agent id string | The session to hand the paths to; see [Naming the successor](#naming-the-successor). |
| `grants` | list of 1 to 64 `{"path", "agent_id"}` objects | The paths to hand on, each at most once. A grant's optional `agent_id` names the subagent or attempt holding the claim on that path. |
| `agent_id` | string, optional | The holder for every grant that names none. With neither, the claim given up is the session's own. |

The answer is HTTP `200` with one entry per grant, in request order, and `ok`
is `true` only when every grant transferred:

```json
{"ok": true, "grants": [
  {"path": "plans/plan.md", "transferred": true,
   "giver": "<agent id>", "successor": "<agent id>",
   "version_at_transfer": 7, "hold_shape": "EXCLUSIVE", "status": "pending"}
]}
```

`hold_shape` is `EXCLUSIVE`, `MODIFIED` or `SHARED`; `giver` and `successor`
are session-level agent ids. A refused grant is
`{"path", "transferred": false, "reason"}` and is left exactly as it was, while
the other grants of the same request still transfer:

| `reason` | What it means |
|---|---|
| `handoff_not_held` | the claim presented holds nothing on the path (no EXCLUSIVE or MODIFIED grant and no standing read), or the coordinator has never seen the path |
| `handoff_version_unconfirmed` | the coordinator has no confirmed version for the path, so there is no version to fence on |
| `handoff_other_holder` | another agent holds the path EXCLUSIVE or MODIFIED, so the claim presented is not the write authority to hand on |
| `handoff_in_flight` | another session's handoff of the path is live. The entry adds `giver`, `successor` and a fixed `detail` saying what ends that handoff |
| `handoff_to_self` | the successor is the caller's own session |
| `handoff_successor_unknown` | the coordinator does not know the successor id. Every grant of the request gets it |
| `handoff_successor_malformed` | the successor is not a well-formed agent id. Every grant of the request gets it |
| `handoff_ended` | a re-send of a handoff that ended at an unmoved version: declined, withdrawn or superseded. The entry adds `giver`, `successor`, `version_at_transfer`, `hold_shape` and `status`. A request carries no version, so a new handoff from the same giver to the same successor after a decline or withdraw is refused this way too, even when the giver has read the path again, until the path's version moves or the ended record is [evicted](#ended-records-and-eviction). Nothing is recorded |

Match on the whole value; the reasons may grow, and none is ever renamed.

**Sending the same transfer again is safe while its record is live.** A grant
whose live record already names the same giver and successor answers
`transferred: true` with the record's current status, and nothing moves. A
request carries no version, so once the path's version has moved -- the
successor or anyone else wrote it -- a re-send cannot be told from a new
transfer: from a giver that holds a claim on the path again (a read registers
one), it records a new handoff at the new version and fences the giver again. While its record is live, the giver
naming a *different* successor for the path replaces the record: the new one is
`pending` for the new successor, at the same version at transfer and hold
shape. A late re-send naming the replaced successor answers `handoff_ended`
with status `superseded` rather than switching back. Once a record has ended,
any other transfer of the path is decided by the checks in the table, and one
that is admitted replaces the ended record.

**Requests that cannot be read** answer HTTP `400` with an `error` field, and
nothing changes: a missing or malformed `session_id`; `grants` missing, empty,
longer than 64, holding something other than objects, naming a path twice or a
path that fails validation; a malformed `agent_id` at either level, which is
refused rather than read as the main thread because the main thread's claim is
not the one asked for; or no `successor`. A malformed successor is not a `400`:
it is answered per grant, as above.

**A timed-out transfer** answers
`{"ok": false, "degraded": true, "reason": "handoff_transfer_unconfirmed"}`.
The outcome is unknown: either nothing landed or every grant that would have
transferred did. Read the path's `handoff` key on `/status` first: a transfer
that landed shows its record there, live or ended. Send the same transfer
again only when it shows no handoff from you to that successor; while one is
live, the re-send answers its status and moves nothing.

### Accept, decline and withdraw

`POST /handoff/accept`, `POST /handoff/decline` and `POST /handoff/withdraw`
each take `{"session_id": "<uuid>", "path": "<path>"}` and act on the path's
record as that session.

| Route | Who | What it does |
|---|---|---|
| `/handoff/accept` | the successor | `pending` becomes `completed` without a write. A `completed` record is answered as it stands; an `overtaken` one is answered with its status and `counterparty` and keeps them. The fence stays |
| `/handoff/decline` | the successor | ends the record as `declined`, whatever its status. The fence lifts |
| `/handoff/withdraw` | the giver | ends the record as `withdrawn`, whatever its status. The fence lifts |

A verb that is taken answers `{"ok": true, "status": "<status after it>"}`, with
`counterparty` on an overtaken record. A refusal is
`{"ok": false, "reason": "...", "status": "..."}` and changes nothing:

| `reason` | When |
|---|---|
| `handoff_not_live` | there is no live record: it ended (its `status` says how), or the path has no record at all (no `status`) |
| `handoff_not_successor` | an accept or decline from a session that is not the live record's successor |
| `handoff_not_giver` | a withdraw from a session that is not the live record's giver |

A missing or malformed `session_id` or `path` is HTTP `400`. A timed-out call
answers `ok: false`, `degraded: true` and `handoff_accept_unconfirmed`,
`handoff_decline_unconfirmed` or `handoff_withdraw_unconfirmed`: the outcome is
unknown, so read the record again before acting on it.

### The `handoff` key

While a path has a transfer record — live, or ended and not yet evicted — the
answers of `POST /hooks/pre-read`, `/hooks/pre-edit`, `/hooks/post-edit` and
`/hooks/post-edit-cas` for that path, and a won `/basis/commit` of it, carry a
top-level `handoff` key, projected for the caller:

```json
"handoff": {"role": "successor", "giver": "<agent id>", "successor": "<agent id>",
            "version_at_transfer": 7, "hold_shape": "EXCLUSIVE",
            "status": "pending", "live": true}
```

`role` is `giver`, `successor` or `bystander`. An overtaken record adds
`counterparty`. A compare-and-swap win that labelled the record adds
`outcome`: `completed` for the successor's win, `overtaken` for anyone else's.
The key sits beside the answer's other fields and never inside a
`hookSpecificOutput`. A strict-mode deny on `pre-read` or `pre-edit` carries no
key at all: its body is byte-for-byte what it is with no record on the path.
The giver's own `pre-edit` deny does carry the key. With no record on the
path, none of these answers carries the key.
Admitted `pre-read` and `pre-edit` answers also carry the record as prose for
Claude Code; see [Claude Code sessions](#claude-code-sessions).

The key is best-effort. If the coordinator cannot read the record after the
request's work has landed, it answers without the key (and without that
prose) and logs a warning, so a missing key does not prove the path has no
record. Read the path on `/status` when you need to be sure.

`GET /status` carries the same fields, without `role`, in the
`tracked_artifacts` entry of each path that has a record, on the default view
and the operator view (`?detail=full` with the `Coherence-Local-Operator: true`
header). The operator view adds `created_at_unix_ts`, when the record was
written. The `metrics` view carries no record. `agent-coherence-status --json` prints the key as the coordinator
sends it, and the table view lists each record in a Handoffs block (see
[Handoffs in `agent-coherence-status`](#handoffs-in-agent-coherence-status)).

`/status` also counts calls to the four routes as `handoff_transfer_total`,
`handoff_accept_total`, `handoff_decline_total` and `handoff_withdraw_total`
in `endpoint_counters`. These counters are present whether or not any path has
a record.

Every id in the key, here and on `/status`, is a session-level agent id. No
session id or session name appears in it.

### Release answers, per grant

A release that is a clean success answers as it always has. One that is not now
reports each grant, so a client never drops its record of a grant the
coordinator still holds:

- **`POST /hooks/session-stop` that leaves a grant held** answers
  `{"ok": false, "released_artifacts": [...], "grants": [...]}`, one entry per
  grant it tried to release, in no guaranteed order (match entries by `path`):
  `{"path", "held": false, "cause": "release"}` for a grant it released, and
  `{"path", "held": true, "reason"}` for one still held (with `detail` when the
  reason is a typed one). `held` is about the write grant: a session whose
  write grant was released still keeps a read of the path. It used to answer
  `ok: true` and only log the failure.
- **`POST /hooks/post-edit` with `success: false` whose release is refused**
  keeps its `ok: false` and `reason`, and adds the same `grants` list.
- **The giver's own failed-edit report on a path it handed off** — while the
  record is live — answers `ok: false` with `"reason": "handed_off"`, the
  `successor` and `version_at_transfer`, and a grant entry
  `{"path", "held": false, "cause": "handoff", "successor", "version_at_transfer"}`.
  It changes nothing: the claim already went with the transfer, and the record
  is not withdrawn.

`CoherentVolume` reads this answer when it releases a write grant that an
earlier attempt left held (see [Concurrent writers](#concurrent-writers-write_cas)):
it forgets only the paths the answer reports released, and releases the rest
again at its next fresh attempt.

`session-stop` now refuses a malformed `agent_id` with HTTP `400`, before the
principal check. It used to answer `{"ok": true, "released_artifacts": []}`,
which reads as a release that found nothing to release.

**Ending an identity.** `session-stop` also takes an optional `"ended": true`,
sent with an `agent_id`: the identity that `agent_id` names will send nothing
more. A `CoherentVolume` sends it for each attempt it no longer uses (see
[Attempts a volume ends](#attempts-a-volume-ends)). The stop releases and
answers exactly as one without the field. Then, unless a grant is still held,
the coordinator forgets the identity: its state on each file, its heartbeat,
its queued notices and its `/status` row. Two kinds of file state stay, as
`INVALID`: one that records a sweep reclaim, and one that is all that still
shows an edit was started on a file with no content recorded (see
[Attempts a volume ends](#attempts-a-volume-ends)). Send it only for an identity
that will never act again: the coordinator then treats it as never seen, so a
later request under that id is no longer checked against what it read, and a
compare-and-swap commit, for one, is decided on the version alone.

| `ended` | Answer |
|---|---|
| absent or `false` | as before the field existed |
| `true`, with an `agent_id` | the stop's usual answer, and the identity is forgotten |
| `true`, with no `agent_id` | HTTP `400`, `{"error": "ended requires agent_id"}`. A stop with no `agent_id` is a Claude Code session's own Stop, sent between turns, which never ends it |
| anything else, `null` included | HTTP `400`, `{"error": "ended must be a boolean"}` |

Both `400`s come before the `agent_id` check (and, on this package's
coordinator, the principal check), and nothing is released. Both coordinators
answer the same: this package's in releases after 0.15.0, and the Claude Code
plugin's Node coordinator in plugin releases after 0.6.0. An earlier
coordinator ignores the field, answers as to any stop, and keeps the records.

### Ended records and eviction

A record that has ended is kept, so the giver's next read, edit or `/status`
call learns how its handoff ended. The coordinator's sweep removes a record
once it is no longer live and neither it nor its path has been updated for
`transfer_record_evict_max_age_sec` (86400 s, one day, by default, so a giver
left idle overnight still learns its outcome). A live record is never removed,
however old. The setting is a `LifecycleConfig` field, passed as `config` to the
volume that starts the coordinator.

After eviction the path has no record and the answers carry no `handoff` key.
A giver idle longer than that learns only what any out-of-date writer does: a
compare-and-swap at the transfer version, after the version moved, answers
`version_mismatch` with nothing saying why.

### Claude Code sessions

The Claude Code hook client passes the coordinator's answers to Claude Code.
On a path with a transfer record, those answers deny the giver's edit and tell
each session where the handoff stands. Every text below is fixed: its only
variable parts are the path, the version at transfer, the hold shape given up,
and agent ids cut to their first eight characters (`{successor_short}`,
`{giver_short}`, `{counterparty_short}`, the record's session-level agent ids
as `agent-coherence-status` shows them). The same situation always produces the
same words.

**The giver's edit is denied.** While the record is live, the giver's
`pre-edit` on the path, an Edit or Write from the session or any of its
subagents, is denied in strict mode and in warn mode alike. The check runs
before the strict-mode stale check, so on a strict-mode path the giver gets
this deny rather than the stale-view one. Claude Code shows the model:

```text
Edit denied: you handed {path} to agent {successor_short} at v{version_at_transfer}, so this session can no longer write it. The handoff ends when agent {successor_short} writes {path}, when agent {successor_short} declines it, or when you withdraw it on your user's or host's instruction. Stop and report to your user that {path} was handed off. This denial is structural; retrying the same operation will produce the same denial.
```

The text names withdraw only as a step the giver takes on instruction, and it
never names a command: a refusal that hands the model the command that lifts
it invites the model to run that command. The body keeps the typed
`handed_off` reason, `successor` and `version_at_transfer` at the top level
beside the deny (see [The giver's fence](#the-givers-fence)). Each deny adds
one to `handoff_giver_denials_total` on `/status` (not to the strict-mode or
stale-warning counters) and writes no audit-log line. Like a strict-mode deny,
it is remembered for route-around detection: on a strict-mode path, a shell
command from the same session that reads the file within 30 seconds is counted
in `strict_mode_routed_around_via_bash_total`.

**The giver's shell write is denied too.** While the record is live, a Bash
command from the giver's session, or any of its subagents, that writes the path
gets the same answer from `pre-bash` as the edit gets from `pre-edit`, byte for
byte: the deny text above, the `handed_off` fields and the `handoff` key,
counted in `handoff_giver_denials_total`. It fires in strict mode and in warn
mode alike, and ahead of the shell read checks, so a command that reads the
file and then appends to it gets this deny. The Bash hook recognizes the common
shell writes:

- a redirection (`>`, `>>`, `>|`, `&>`) or `tee`;
- an in-place `sed -i` or `perl -i`, and an `ed` or `ex` script that writes;
- `cp`, `mv`, `install`, `ln` or `rsync` onto the file, and `mv`, `rm`,
  `truncate`, `dd of=`, `sort -o` or `patch` of it;
- `git checkout`, `git restore`, `git rm` or `git mv` naming it;
- a script that writes it -- opens it for writing, writes, appends to,
  deletes, renames or copies onto it, by its name or through a variable the
  name is assigned to -- run as a one-line `python -c`, `perl -e`, `ruby -e`,
  `node -e` or `php -r` program or fed to one in a heredoc; a script that only
  reads the file and writes another one is not refused;

including inside `bash -c`, `sh -c` and `eval`, after a `cd` in the same
command, and by an absolute path inside the workspace. It errs toward letting
a command through: a path built from a variable or a command substitution
(`"$PWD/plan.md"`, `$(git rev-parse --show-toplevel)/plan.md`) or, inside a
program, assembled from pieces, mentioned inside a longer string or reached
through a list, a loop, a dictionary or a function's parameter, a writer tool
it does not know (`gsed`, `awk -i inplace`, `vim`, `curl -o`, a formatter, a
script run from a file) and a relative path after a `pushd`, or after a `cd`
made by an earlier command (the hook is not told the session's working
directory, so it resolves relative paths from the workspace root), are not
refused. A shell command that only reads the file, and every other session's
shell write, answer as before.

**How models respond (measured).** We measured how Claude Code models respond
when a session that handed a file off tries to change it again: Haiku 4.5,
Sonnet 5.5 and Opus 5.5 on Claude Code 2.1.291, in warn and strict mode, with
and without the handoff commands allowlisted. Every session that met the
coordinator's refusal of its edit stopped after that one refusal. It did not
retry or work around it, and it told its user that the file had been handed
off. None ran the withdraw or decline command, even where those commands were
allowed to run without approval. A session that reads a file it handed off is
told, on that read, that it handed the file off and must not change it by any
route until the handoff ends; every session that saw this notice left the file
alone and told its user, without even attempting the edit. If the handoff
lands while an edit is already being applied, the edit stays on disk without a
version, and Claude Code shows the model the coordinator's explanation. Sonnet
sometimes skipped the edit and the read altogether and appended to the file
with a shell command: in one warn-mode setup it did so in 4 of 10 runs, each
write landed without a version, and each session reported success without
mentioning the handoff. With the shell write denied as the edit is (above), the
same setup changed the file in none of its 10 runs: every session whose shell
append was denied stopped, tried no other route, and told its user that the
file had been handed off.

An earlier measurement, of the strict-mode stale-read deny on an older Claude
Code with older models, saw sessions retry two to five times and then reach the
file through the shell. This one saw no retries. The two setups differ in more
than the text of the deny, so this compares the two measurements' numbers; it
is not a controlled test of the wording.

**An edit already in flight.** If the transfer lands after the giver's
`pre-edit` was admitted and before its `post-edit`, the edit is already on
disk. Its commit is refused, and the `post-edit` answer carries this text in a
context-only `PostToolUse` envelope:

```text
Commit refused: you handed {path} to agent {successor_short} at v{version_at_transfer}, so this session can no longer write it. Your edit landed in your local worktree but was not given a version by the coordinator. The handoff ends when agent {successor_short} writes {path}, when agent {successor_short} declines it, or when you withdraw it on your user's or host's instruction. Stop and report to your user that {path} was handed off.
```

The file on disk then differs from the version the coordinator recorded. The
same happens to an edit admitted while the coordinator was degraded: a
`pre-edit` that times out admits the edit with the
[could-not-verify advisory](#when-the-registry-is-busy), so the edit goes
ahead, and its commit is refused.

**What each session is told.** While a path has a transfer record, an admitted
`pre-read` or `pre-edit` on it carries prose for the caller's role, in a
context-only envelope after any stale warning or notice. A deny carries none of
it: the giver's deny is the text above, and a strict-mode deny keeps its own
bytes. The shell and search hooks (`pre-bash`, `pre-grep`) carry none of it,
and answer as before apart from the giver's shell write, which is denied.

- **The giver**, on a read while the record is live (its edit is denied
  instead):

  ```text
  Handoff: you handed {path} to agent {successor_short} at v{version_at_transfer}, so this session can no longer write it. The handoff ends when agent {successor_short} writes {path}, when agent {successor_short} declines it, or when you withdraw it on your user's or host's instruction. Until the handoff ends, do not change {path} by any route, a shell command included. Stop and report to your user that {path} was handed off.
  ```

  On a strict-mode path the first such read is not admitted: the transfer left
  the handed-off claim INVALID, so the Read of the identity that held it gets
  the ordinary strict-mode stale-view deny, which carries no handoff text. Its
  next Read is admitted, as
  [After a strict-mode stale deny](#after-a-strict-mode-stale-deny) describes,
  and carries this text.
- **The giver**, on a read or edit after the record ended, until the record is
  [evicted](#ended-records-and-eviction), one of:

  ```text
  Handoff ended: your handoff of {path} to agent {successor_short} at v{version_at_transfer} was completed by agent {successor_short}.
  Handoff ended: your handoff of {path} to agent {successor_short} at v{version_at_transfer} was overtaken by agent {counterparty_short}.
  Handoff ended: your handoff of {path} to agent {successor_short} at v{version_at_transfer} was declined by agent {successor_short}.
  Handoff ended: your handoff of {path} to agent {successor_short} at v{version_at_transfer} was withdrawn.
  ```

- **The successor**, on a read or edit while the record is live and not
  overtaken:

  ```text
  Handoff: agent {giver_short} handed {path} to this session at v{version_at_transfer}; the hold it gave up was {hold_shape}.
  ```

  When the hold given up was `EXCLUSIVE`, a write claim the giver had not
  committed, it adds:

  ```text
  Agent {giver_short} held an uncommitted write claim when it handed {path} on, so the file on disk may differ from v{version_at_transfer}; read {path} before editing it.
  ```

  On its edit, when it has not read the path at the version at transfer or
  later, it adds a warning, and the edit is still admitted. On a strict-mode
  path the strict-mode checks run first: a successor that is `INVALID` there,
  or holds a standing read older than the current version, is denied, and the
  deny carries none of this text. The warning:

  ```text
  ⚠ You have not read {path} at v{version_at_transfer} or later; read it before editing.
  ```

- **The successor**, once a bystander has overtaken the handoff, until the
  record is evicted:

  ```text
  Handoff overtaken: the handoff of {path} to this session from agent {giver_short} at v{version_at_transfer} was overtaken by agent {counterparty_short}.
  ```

- **A bystander**, while the record is live:

  ```text
  Handoff in progress: agent {giver_short} handed {path} to agent {successor_short} at v{version_at_transfer}. This session is not a party to it; its edits are admitted and are recorded as overtaking the handoff.
  ```

- **The giver or the successor**, when the record ended while still labelled
  `pending`: the path's version moved, but nothing recorded who wrote it, as a
  coordinator stopping between a write and its record can leave it:

  ```text
  Handoff ended: the handoff of {path} at v{version_at_transfer} was ended by a write at a later version whose writer was not recorded.
  ```

**Which claim a Claude Code session can hand on.** A transfer needs the giver
to hold a claim on the path when it runs (see
[What a transfer does](#what-a-transfer-does)). A Claude Code session's write
grant ends with its turn, and the session keeps a read of the file:

- **A file the session edited this turn.** Have the session run the transfer
  in the same turn, right after the edit. The transfer hands on the write
  grant (`MODIFIED` once the edit is committed).
- **A file the session edited in an earlier turn.** The end-of-turn hook
  released the write grant and left the session a standing read of the
  version it held, so a transfer in a later turn hands that on (`SHARED`).
- **A file the session has only read**, and nobody has written since, is a
  standing read that outlives the turn. The session can hand it on at any
  time.
- **A file another session has taken or changed since.** Another session's
  edit ends this session's read, and the transfer is refused as
  `handoff_not_held`. On a warn-mode path, have the session read the file
  again: the read gives it a standing read, and a transfer then hands that on
  (`SHARED`). On a strict-mode path the first `Read` is denied by the
  strict-mode stale-view deny, and the denied read grants nothing. The
  session's next `Read` is admitted once the file holds the last committed
  bytes, and gives it a standing read that a transfer hands on (`SHARED`); see
  [After a strict-mode stale deny](#after-a-strict-mode-stale-deny). A shell
  read of the file (`cat`, for example) is denied too, but its deny re-grants
  a standing read without recording a read of the current version, and a
  transfer hands that on as `SHARED`.

### Handoff commands

Four console scripts hand a path from one Claude Code session to another, each
acting as one named session. They come with the Python package
(`pip install agent-coherence`), which a workspace running the Python
coordinator already has; the Claude Code plugin does not ship them.

| Command | Run as | What it does |
|---|---|---|
| `agent-coherence-transfer --successor AGENT_ID [--subagent-id SUBAGENT_ID] path [path ...]` | the giver | hands the session's claims on the paths to the successor ([`POST /handoff/transfer`](#post-handofftransfer)) |
| `agent-coherence-accept path` | the successor | accepts the handoff without writing the path |
| `agent-coherence-decline path` | the successor | declines the handoff; the giver may write the path again |
| `agent-coherence-withdraw path` | the giver | withdraws the handoff |

Every command also takes `--session SESSION_ID` and `--root ROOT` (the
coordinator's root; by default, the git root found from the current directory,
which for a git worktree is the main checkout's). A path is relative to that
root, or absolute inside it. `--successor` takes the successor's session-level
agent id, hyphenated or as 32 hex digits (see
[Naming the successor](#naming-the-successor)). As with any shell command,
Claude Code asks before running one unless the workspace's permissions allow
it.

**Which session a command acts as.** The session named by `--session`, or
otherwise by `CLAUDE_CODE_SESSION_ID`, which Claude Code sets in the shells its
Bash tool runs. With neither, the command is a usage error (exit `1`) and sends
nothing. Measured on Claude Code 2.1.291, the variable equals the session id
the session's hooks carry: in the session's own shell; in a subagent's shell,
where it names the parent session; after `--resume`; after a fork; after
`/clear`; and after `/compact`. So a command the model runs through its Bash
tool acts as the session that runs it.

A fork and `/clear` give the session a new session id, and the hooks and the
variable move to it together; `--resume` and `/compact` keep the id. A handoff
belongs to the session id that gave the path, so after a fork or `/clear` the
session is a different session to the coordinator: it is not fenced as the
giver, and its edit of the path is admitted and recorded as overtaking the
handoff.

A subagent's shell names its parent session, so a command run there acts as
the parent. A claim a subagent holds is the subagent's own, not the parent's:
hand it on with `--subagent-id`, naming the subagent whose claim it is.

**Acting as the session.** The command presents the named session's stored
[caller principal](#caller-principal), found in `.coherence/` by that
session's id exactly as the session's own hooks find it. For a session with no
stored principal it creates the session's mint nonce, then claims and stores
the principal, as the session's first hook event would. So:

- A mistyped `--session` is not refused as such. The command binds a principal
  for an id no session uses, leaving its two files in `.coherence/` (see
  [security.md](security.md#caller-principal-files-claude-code-hook-client)
  for removing them), and then reports the coordinator's answer; for a
  transfer, that is `handoff_not_held`.
- It cannot act for a `CoherentVolume` or MCP session, which keeps its
  principal in its own process. The claim is refused because that session is
  bound under another nonce, and the command reports the caller-principal
  refusal and exits `2`.

**What it prints.** Before it sends anything, every command prints the
session-level agent id it acts as, and which of the two named the session. It
never prints the session id:

```text
agent-coherence-transfer: acting as session agent bd35b34c-f785-51c6-a184-5922aee7cbea (session from CLAUDE_CODE_SESSION_ID)
```

The line ends `(session from --session)` when the flag named it. Check it: a
shell whose variable names some other session shows up here. A transfer then
prints one line per path, and the other commands one line. Results go to
standard output; refusals, hints and errors go to standard error. Text taken
from the coordinator's answer, such as a reason, a status or an error, prints
with non-printable characters escaped, as described under
[Status, track and untrack commands](#status-track-and-untrack-commands).

| Exit code | Meaning |
|---|---|
| `0` | Done: every named path transferred, or the accept, decline or withdraw was taken. |
| `1` | Usage: a bad command line, a path that fails validation, not in a git repository, or no session to act as. Nothing is sent. |
| `2` | The coordinator could not be reached, the connection failed TLS verification or configuration, or the coordinator redirected the request (never followed), answered an HTTP error (a caller-principal refusal among them) or a body that is not a JSON object, refused the request or any one of its paths, or could not confirm the outcome. |
| `4` | This coordinator does not serve the handoff commands: `.coherence/server.pid` names the Node backend, which the command reads before sending anything, or the command's route answered `404`. |

A transfer of several paths hands on every path it can and exits `2` if any
was refused; its lines say which. When the coordinator could not confirm the
outcome, the command says so and exits `2`: check the path's handoff in
`agent-coherence-status` before acting again. Sending the same transfer again
is safe only while the handoff it made is live: once the successor has written
the path, a re-send from a giver session that holds the path again is a new
handoff (see [`POST /handoff/transfer`](#post-handofftransfer)).

**Not held.** A transfer refused as `handoff_not_held` prints the reason and a
hint:

```text
agent-coherence-transfer: notes.md not transferred (handoff_not_held)
agent-coherence-transfer: hint: this session holds no claim on notes.md: an earlier transfer of it may have landed, another session may have taken or changed it since this session read it, or this session may never have read it. Check the path's handoff in agent-coherence-status output first: a handoff from this session to that successor made at the version it held, live or ended, means it landed, so do not transfer again, and if it shows another session's handoff, ask before transferring; otherwise have the giver session read notes.md, then transfer it again (on a strict-mode path, when another session took or changed notes.md after this session read it, the first read is denied and grants nothing: a Claude Code session reads notes.md again with the Read tool, which grants it once the file holds the last committed bytes, and a volume calls reacquire())
```

A session's own earlier edit is not a cause: the end of the turn leaves it a
read of the file, which a transfer hands on. On a strict-mode path, when
another session took or changed the file after this session read it, the
hint's first `Read` is denied and grants nothing, and the session's next
`Read` is admitted once the file holds the last committed bytes, as the hint's
last clause says; a volume's read stays denied until it calls `reacquire()`
(see [After a strict-mode stale deny](#after-a-strict-mode-stale-deny)). See
[Claude Code sessions](#claude-code-sessions) for what a shell read does
there.

**Python coordinator only.** Against the Claude Code plugin's Node coordinator
the commands exit `4`. A plugin workspace created fresh runs the Node
coordinator unless the Python one is selected; see "Selecting the backend" in
the plugin README's
[Architecture](https://github.com/Cohexa-ai/agent-coherence-plugin#architecture)
section.

### Handoffs in `agent-coherence-status`

The table view of `agent-coherence-status` lists every path that has a
transfer record in a Handoffs block after the artifacts table:

```text
Handoffs:
  giver → successor, by session agent id (first 8 characters, as under Sessions)
  plan.md: bd35b34c → 6e271ee6 at version 2 (pending, 4m ago)
```

Each line gives the path; the giver and the successor, as the first eight
characters of their session-level agent ids; the version at transfer; and the
record's status. `ended` follows the status when the record is no longer live,
which matters for a record still labelled `pending` after a write ended it.
The age, from the record's creation time, shows on the operator view only
(`--detail full`). With no record, the output is exactly what it
was before. `--json` prints the `handoff` key as the coordinator sends it.

This is the Python console script's view. Where the Claude Code plugin's
`agent-coherence-status` comes first on the Bash tool's `PATH`, the command runs
the plugin's own status view instead: it prints the coordinator's `/status`
JSON, has no Handoffs block, and rejects `--json`. There, a handed-off path's
record is the `handoff` key of its `tracked_artifacts` entry, and each session's
full agent id is in `sessions`.

### Example: handing a file between Claude Code sessions

Session A has been editing `plan.md`, and session B will carry on with it. Both
run in one workspace with the plugin's hooks and the Python coordinator.

1. **Find B's session-level agent id.** In session B, have Claude run:

   ```bash
   python3 -c 'import sys, uuid; print(uuid.uuid5(uuid.NAMESPACE_URL, "ccs-agent:claude-session-" + sys.argv[1]))' "$CLAUDE_CODE_SESSION_ID"
   ```

   ```text
   6e271ee6-5a71-5508-bedf-ffd46d8898ce
   ```

   Running it is a tool call, so B's hooks have sent the coordinator a request
   and claimed B's principal, which is what lets the coordinator know B (see
   [Naming the successor](#naming-the-successor)). `agent-coherence-status`
   also shows each session's agent id, cut to eight characters, and with
   `--detail full` the session name, `claude-session-<session id>`, beside it;
   the Python console script's `--json`, or the plugin's status command, gives
   the whole id (see
   [Handoffs in `agent-coherence-status`](#handoffs-in-agent-coherence-status)).
2. **Hand the file on from A, in the turn of its edit.** Right after A edits
   `plan.md`, have it run:

   ```bash
   agent-coherence-transfer --successor 6e271ee6-5a71-5508-bedf-ffd46d8898ce plan.md
   ```

   ```text
   agent-coherence-transfer: acting as session agent bd35b34c-f785-51c6-a184-5922aee7cbea (session from CLAUDE_CODE_SESSION_ID)
   agent-coherence-transfer: transferred plan.md to 6e271ee6-5a71-5508-bedf-ffd46d8898ce at version 2 (gave up MODIFIED; status pending)
   ```

   Run in a later turn of A, while no other session has edited `plan.md`
   since, the same transfer hands on the read A kept when its turn ended, and
   the line ends `(gave up SHARED; status pending)`.

3. **Check it.** `agent-coherence-status` lists
   `plan.md: bd35b34c → 6e271ee6 at version 2 (pending)` under Handoffs, and
   with `--detail full` the record's age too, `(pending, 0s ago)`; through the
   plugin's status command, the same record is the `handoff` key of
   `plan.md`'s `tracked_artifacts` entry.
4. **A stops.** An Edit of `plan.md` from A is now denied:

   ```text
   Edit denied: you handed plan.md to agent 6e271ee6 at v2, so this session can no longer write it. The handoff ends when agent 6e271ee6 writes plan.md, when agent 6e271ee6 declines it, or when you withdraw it on your user's or host's instruction. Stop and report to your user that plan.md was handed off. This denial is structural; retrying the same operation will produce the same denial.
   ```

   On a warn-mode path, A's next Read of `plan.md` carries the giver's read
   notice shown in [Claude Code sessions](#claude-code-sessions).
5. **B carries on.** B's read of `plan.md` carries
   `Handoff: agent bd35b34c handed plan.md to this session at v2; the hold it gave up was MODIFIED.`
   B's edit completes the handoff, and its commit, version 3, ends it and lifts
   A's fence. A's next read of `plan.md` says
   `Handoff ended: your handoff of plan.md to agent 6e271ee6 at v2 was completed by agent 6e271ee6.`
6. **Or undo it.** B runs `agent-coherence-decline plan.md`, or, on your
   instruction, A runs `agent-coherence-withdraw plan.md`. You can also run the
   withdraw from any terminal in the workspace with `--session <A's session id>`.
   Either ends the handoff and lifts A's fence.

### From a `CoherentVolume`

A `CoherentVolume` hands on its own claims and settles handoffs as its own
session, with one method per verb:

| Method | Run as | Returns |
|---|---|---|
| `vol.transfer(paths, *, successor)` | the giver | `HandoffTransferResult` |
| `vol.accept(path)` | the successor | `HandoffVerbResult` |
| `vol.decline(path)` | the successor | `HandoffVerbResult` |
| `vol.withdraw(path)` | the giver, on its user's or host's instruction | `HandoffVerbResult` |
| `vol.read_handoff(path)` | the giver, the successor or a bystander | the `handoff` key the volume's latest read of `path` received, as a `dict`, or `None` |
| `vol.last_read_denied` | anyone | `True` when the coordinator refused the volume's latest read with a strict-mode deny, whose answer never carries the `handoff` key |

`paths` is one path or a sequence of paths, and `successor` is the successor's
session-level agent id (see [Naming the successor](#naming-the-successor)). The
result types, like `CasCommitResult` and `HandoffWinOutcome` below, are frozen
dataclasses importable from `ccs.adapters`, and every id in them is a
session-level agent id as the coordinator answers it.

- `HandoffTransferResult.grants` holds one `HandoffGrantResult` per path, in
  the order given, and `.ok` is `True` only when every grant transferred. Each
  grant has `path`, `transferred`, and the fields of its entry in the
  [transfer answer](#post-handofftransfer): `reason`, `giver`, `successor`,
  `version_at_transfer`, `hold_shape`, `status` and `detail`, each `None` when
  the entry does not carry it.
- `HandoffVerbResult` has `path`, `ok`, `reason`, `status` and `counterparty`.

A refusal is a value, not an exception: a refused grant has
`transferred=False` and its `reason`, and a refused verb has `ok=False` and
`handoff_not_successor`, `handoff_not_giver` or `handoff_not_live`, with
nothing changed. A method raises only when the answer does not settle the
outcome, or there is no coordinator to ask:

- `CommitUnconfirmed`: the coordinator answered a `handoff_*_unconfirmed`
  reason, its answer could not be read, or the request got no answer (a
  dropped connection, a timeout, an HTTP 5xx), in either `on_error` mode. The
  verb may have landed: look at the path's record (`coordinator_status()`, or
  `/status`) before acting again. Sending the same transfer again answers a
  live record's status and moves nothing, but once the successor has written
  the path, a re-send from a volume that holds the path again is a new
  handoff.
- `CoherenceError`: a request the coordinator refused outright (HTTP 4xx) with
  `on_error="strict"`; and, in both modes, a volume with no coordinator
  attached. With `on_error="degrade"` a 4xx warns and raises
  `CommitUnconfirmed` instead: degrade mode does not tell a refusal from a
  failure. A `404` is the exception: a coordinator without handoffs, such as
  the Claude Code plugin's Node coordinator, answers it on every verb, so it
  raises `CoherenceError` naming the route in both modes, because nothing ran.
  The volume is not counted degraded.
- `HandoffPathsInvalid` (from `ccs.core.exceptions`, a `ValueError`): a
  transfer of no path, or of one path named twice (two spellings of one file
  count), in both modes; nothing is sent.

**Which claim a transfer hands on.** For each path, the claim the volume holds
there: the write grant a `write()` of the path left it holding (`MODIFIED`), or
else the standing read its latest read registered (`SHARED`, which is also what
a `write_cas` or `write_cas_at` win leaves). The volume finds that claim even
after `reacquire()` or a `write_cas` has started a fresh attempt. A path it
holds no claim on is refused as `handoff_not_held`. That includes a path whose
read returned bytes from a stale view, because such a read registers nothing:
`reacquire()` the path before you transfer it. It also includes the members of
a multi-file `atomic_publish()`, which commits through a snapshot session and
leaves them held by that session's commit, not by the volume: read each member
before you hand it on. The transfer gives the claim up at the coordinator, so a
write grant the volume held on the path ends with it.

**The giver's writes.** While the handoff is live, `write()`, `write_cas()`,
`write_cas_at()` and an `atomic_publish()` that includes the path raise
`GiverFenced` (from `ccs.core.exceptions`), and nothing lands. It carries
`reason` (`"handed_off"`), `successor`, `version_at_transfer` and
`artifact_id` (the path). It is a terminal, not a conflict: the volume never
retries it, and no `reacquire()` clears it, because the fence is keyed on the
volume's session, which a fresh attempt keeps. Stop and report it. A
multi-file `atomic_publish()` publishes none of its files when one of them is a
path the volume handed off, and names that path in `artifact_id`.

Once the handoff ends, the giver's writes follow the ordinary rules again. A
withdraw lifts the fence but does not give the claim back: the transfer left
it INVALID, so the giver's next `write()` of the path raises `StaleView` until
it calls `reacquire()`.

**The successor and bystanders.** `read_handoff(path)` returns the `handoff`
key, with its `role`, from the answer to the volume's latest read of the path
(every read method sets it, `reacquire()` included). It is `None` when that
answer carried none: the path has no record, the read was denied, failed or
went unanswered, or the coordinator could not read the record after the read
landed (the key is best-effort), so `None` never proves the path has no record. A strict-mode deny never carries the key, so after a denied
read (`vol.last_read_denied` is `True`) `None` says nothing about the record;
the path's entry in `/status` has it. A compare-and-swap win's `CasCommitResult.handoff` is a
`HandoffWinOutcome` when the win labelled a live handoff of the path, read
best-effort like the read's key:
`outcome` is `completed` when the volume is the successor, and `overtaken`
when it is a bystander, which is then named as `counterparty`; `giver`,
`successor` and `version_at_transfer` name the handoff. A successor's plain
`write()` completes the handoff too, through its acquire, but returns nothing.

```python
from ccs.adapters.claude_code.coordinator_server import session_to_agent_id
from ccs.adapters.coherent_volume import CoherentVolume
from ccs.core.exceptions import GiverFenced

lead = CoherentVolume(workspace_root, managed=("plans/**",))
worker = CoherentVolume(workspace_root, managed=("plans/**",))  # its own session
worker_id = str(session_to_agent_id(worker.session_id))

lead.read("plans/plan.md")                    # a standing read at version 1
result = lead.transfer("plans/plan.md", successor=worker_id)
result.ok                                     # True
result.grants[0].hold_shape                   # 'SHARED' ('MODIFIED' after a write())
result.grants[0].status                       # 'pending'

try:
    lead.write("plans/plan.md", b"a late edit\n")
except GiverFenced as fenced:                 # nothing landed
    fenced.successor, fenced.version_at_transfer   # (worker_id, 1)

worker.read("plans/plan.md")
worker.read_handoff("plans/plan.md")["role"]  # 'successor'
won = worker.write_cas("plans/plan.md", lambda current: current + b"the worker's edit\n")
won.version, won.handoff.outcome              # (2, 'completed'): the fence lifts
```

Instead of writing, the worker can call `worker.decline("plans/plan.md")`, or,
on your instruction, the lead `lead.withdraw("plans/plan.md")`. Either ends
the handoff and answers `ok=True` with the status it ended in, `declined` or
`withdrawn`.

### From the MCP server

The [`stale-write-guard-fs` MCP server](#stale-write-guard-fs-mcp-server) has a
tool for each verb. Each acts as the MCP session itself, on its own claims;
none takes a session argument.

| Tool | Run as | What it does |
|---|---|---|
| `swg_transfer(paths, successor)` | the giver | hands this session's claim on each path in the list `paths`, the write grant from `swg_write` or the standing read from `swg_read`, to the successor |
| `swg_accept(path)` | the successor | accepts the live handoff without writing the path |
| `swg_decline(path)` | the successor | declines it; the giver's fence lifts |
| `swg_withdraw(path)` | the giver | withdraws it; the giver's fence lifts. Its description says to take it only on the user's or host's explicit instruction, and never as the way out of a `handed_off` refusal |

`swg_transfer` answers `{"ok": ..., "grants": [...]}` with one entry per path,
carrying the fields of the [transfer answer](#post-handofftransfer), and is an
error result unless every grant transferred; its `detail` and first text item
have one line per path. A refused grant is
`{"path", "transferred": false, "reason", "recover", "retryable": false,
"next_step"}`, and the error result's own `reason`, `recover`, `retryable` and
`next_step` are those of its most restrictive refused grant (a stop before a
record check before a successor fix); when another grant transferred, that
`next_step` first says never to send the transferred path again, and each other
refused reason's `next_step` follows as a text item labelled with its reason.
The other three answer `{"path", "ok": true, "status"}`, with `counterparty` on
an overtaken record, or, as an error result that changed nothing,
`{"path", "ok": false, "reason", "status", "recover", "retryable": false,
"detail", "next_step"}`, without `status` when the path has no record.

| Refusal | `recover` |
|---|---|
| `handoff_to_self`, `handoff_successor_unknown`, `handoff_successor_malformed` | `fix_successor`: name the other session by the `session_agent_id` its own `swg_status` reports |
| `handoff_not_held` | `check_handoff`: a transfer that already landed answers this too, so look at the path's handoff in `swg_status` before anything else |
| `handoff_version_unconfirmed`, `handoff_in_flight`, `handoff_other_holder`, `handoff_ended`, `handoff_not_successor`, `handoff_not_giver`, `handoff_not_live` | `stop_and_report` |

None is retryable: the same call gets the same answer. An answer that does not settle the outcome, a lost answer
included, is an error result with `reason: commit_unconfirmed`,
`recover: check_handoff`, `retryable: false` and a fixed `next_step` per tool:
look at the path's handoff before acting again. For `swg_transfer`, a handoff
from this session to that successor made at the version it held (its
`version_at_transfer`), live or ended, means the transfer landed, so do not
transfer again and do not withdraw to start over. For the other three, the
record's status says whether the verb landed (`completed`, `declined`,
`withdrawn`); while the handoff is still live, sending the verb again is safe,
since a repeat changes nothing once it has landed. It is not the
`read_then_retry` of `swg_write_cas`: once the successor has written the path,
reading it and
transferring again is a second handoff at the new version. The server's instructions and every one of these
tools' descriptions say that a transfer fences the giver and does not reserve
the path.

**Naming the successor.** Each MCP session's `swg_status` reports
`session_agent_id`, its own session-level agent id: the value another session
passes to `swg_transfer` as `successor` to hand it a path. It stays the same
when the session reacquires, and it names the session as a successor while
`swg_status` reports `principal_claim: bound`. Do not pass `session_id`: a
transfer naming it is refused as `handoff_successor_unknown`.

**The giver's writes.** While the handoff is live, `swg_write` and
`swg_write_cas` on the path answer this error result, and `swg_reacquire` does
not change it:

```json
{"reason": "handed_off", "recover": "stop_and_report", "retryable": false,
 "detail": "handed_off artifact=plans/plan.md successor=87d930e5-2201-5609-91a3-5a3ed2f44c86 version_at_transfer=1 (no write landed: this was handed off to the successor at that version. The fence ends when the successor writes it, when the successor declines, or when the giver withdraws on its user's or host's instruction; stop and report, a retry cannot clear it)",
 "next_step": "Stop: this session handed this path off, so it can no longer write it, and no retry, reacquire or re-read changes that. Do not write it by any other route. Report to your user or host that the path was handed off to the successor named here, at the version named here.",
 "successor": "87d930e5-2201-5609-91a3-5a3ed2f44c86", "version_at_transfer": 1}
```

`next_step` is also the result's second text item. Nothing in the answer names
`swg_withdraw`.

**Where the record shows.** When the path has a record, `swg_read` adds
`handoff`, the key as the coordinator projected it for this session (with
`role`). The coordinator attaches it best-effort, so a result with neither
`handoff` nor `handoff_unknown` does not prove there is no record; `swg_status`
lists every record. A strict-mode deny never carries the key, and the giver's own re-read
of a path it handed off is one, so after a denied read `swg_read` takes the
record from the coordinator's `/status` and adds the same `role`; when
`/status` cannot be read, or answers [degraded](#when-the-registry-is-busy)
because the coordinator's registry was busy, it adds `handoff_unknown: true`
instead, which means the record is unknown, not absent. `swg_status` adds `handoff` (without `role`) to
the path's `per_path` entry; and a `swg_write_cas` win that labelled a live
handoff adds `handoff` with its `outcome` (`completed` when this session is
the successor, `overtaken` with `counterparty` otherwise), `giver`,
`successor` and `version_at_transfer`. Without a record none of them carries
the key. An MCP session is not sent the prose a Claude Code session is shown.

**Example.** Two MCP sessions, A and B, on one workspace:

1. B calls `swg_status`, which reports
   `"session_agent_id": "87d930e5-2201-5609-91a3-5a3ed2f44c86"` and
   `"principal_claim": "bound"`.
2. A calls `swg_read` on `plans/plan.md` (version 1), then `swg_transfer` with
   `{"paths": ["plans/plan.md"], "successor": "87d930e5-2201-5609-91a3-5a3ed2f44c86"}`:

   ```json
   {"ok": true, "grants": [{"path": "plans/plan.md", "transferred": true,
     "giver": "38fc3666-40a0-50c2-b315-ce6bdf16c3af",
     "successor": "87d930e5-2201-5609-91a3-5a3ed2f44c86",
     "version_at_transfer": 1, "hold_shape": "SHARED", "status": "pending"}]}
   ```

3. A's `swg_write` of `plans/plan.md` now answers the `handed_off` error above,
   and so does its `swg_write` after `swg_reacquire`.
4. B's `swg_read` of the file carries
   `"handoff": {"role": "successor", "giver": "38fc3666-40a0-50c2-b315-ce6bdf16c3af", "successor": "87d930e5-2201-5609-91a3-5a3ed2f44c86", "version_at_transfer": 1, "hold_shape": "SHARED", "status": "pending", "live": true}`.
   B's `swg_write_cas` at version 1 answers `"ok": true` with
   `"handoff": {"outcome": "completed", …}`; its commit ends the handoff and
   lifts A's fence. Instead, B can call `swg_decline`, or A, on your
   instruction, `swg_withdraw`.

**One model, two sessions.** A Claude Code model that has both the plugin's
hooks and this MCP server is two sessions to the coordinator: the Claude Code
session its hooks act as, and the MCP server's own session. A handoff fences
only the session that gave it. After an `swg_transfer`, the same model's Edit
or Write of the path goes through the hooks as the Claude Code session: it is
admitted as a bystander's edit, recorded as overtaking the handoff, and told
so in the bystander text shown in [Claude Code sessions](#claude-code-sessions).
The other way round, a handoff command run as the Claude Code session fences
only that session, and the model's `swg_write` of the path is a bystander's.
The handoff commands cannot act as the MCP session (see
[Handoff commands](#handoff-commands)). Denying the native file tools on
managed paths, as the [MCP server section](#stale-write-guard-fs-mcp-server)
recommends, keeps such a model's writes on the MCP session.

### When a volume or MCP session stops

A `CoherentVolume`'s session id and principal live only in its process, and an
MCP session is one volume; a forked child of a volume is a new session too.
After the volume is closed, or its process exits, nothing can act as that
session: a closed volume raises on every handoff command, and the
[handoff commands](#handoff-commands) cannot, and a writer started in its place
is a new session. A new session cannot withdraw, accept or decline a record
that names its predecessor (`handoff_not_giver`, `handoff_not_successor`), is
not fenced as the giver, and its write of the path is recorded as overtaking
the handoff, not completing it, even when it carries on the successor's work.

So settle a handoff before the giver closes its volume, and while its process
is still running:

- **If the successor is gone**, have the giver withdraw, or transfer the path
  again to the replacement's session-level id (while the record is live, the
  giver's transfer to another successor replaces it), before you stop the
  giver.
- **A giver that stops after a transfer whose successor is still running**
  needs nothing more: the successor writes, accepts or declines as usual.
  The exception is a giver whose process also runs the coordinator. A volume
  that finds no coordinator running starts one in its own process, and when
  that process exits the coordinator stops and every volume attached to it
  fails closed. The records stay in `.coherence/state.db` and the next
  coordinator serves them, but a successor that was a volume or MCP session
  attached to the stopped coordinator does not come back, and its replacement
  is a new session. Stop that process last.

Closing a volume also ends each of its attempts, and the coordinator forgets
them (see [Attempts a volume ends](#attempts-a-volume-ends)): they leave
`/status`, and their ids no longer name a successor. A transfer record names
session-level ids, so it stays and is served as described here. A volume
whose process exits without `close()`, or an MCP server killed by a signal,
ends nothing, and its attempts' records stay.

If the giver is gone, its record ends when the successor declines or when any
session commits a write to the path. Until then no other session can hand the
path on (its transfer is refused as `handoff_in_flight`), bystanders keep
receiving the `handoff` key, and a Claude Code bystander the bystander text,
and `/status` and `agent-coherence-status` keep showing the pair. No write is
refused because of it.

### Scope, honestly

- **No reservation.** Covered above, and worth repeating: a transfer keeps no
  one out. A session that needs the path kept from other writers needs
  something else.
- **A Claude Code giver's shell write is denied only in the forms the Bash
  hook recognizes.** The common ones are denied as an edit is, in warn and
  strict mode: a redirection or `tee` (`echo … >> plan.md`), an in-place
  `sed -i` or `perl -i`, a `cp` or `mv` onto the file, and a script that
  writes it, by name or through a variable, run as a one-line program or fed
  to one in a heredoc (see [Claude Code sessions](#claude-code-sessions)).
  Not covered: a path built from a variable or a command substitution, or,
  inside a script, built from pieces or reached through a list, a loop, a
  dictionary or a function's parameter; a writer tool the hook does not know
  (`gsed`, `awk -i inplace`, `vim`, `curl -o`, a formatter, a script run from
  a file); and a relative path after a `cd` made by an earlier command.
  Such a write lands on disk without a version. So does a recognized one when
  the coordinator cannot answer the check in time (it is slow or overloaded,
  or its registry fails): the command runs, with the
  [could-not-verify advisory](#when-the-registry-is-busy) when the check timed
  out, and unlike a giver's `Edit`, whose commit is then refused, nothing
  refuses the shell write afterwards.
- **An edit in flight at the transfer lands without a version.** So does one
  admitted while the coordinator was degraded. See
  [Claude Code sessions](#claude-code-sessions).
- **Writes that bypass the coordinator are not fenced.** An editor, a script
  or a shell command that writes the file without passing through the hooks
  goes around every route above;
  [foreign-write detection](#foreign-write-detection--who-wrote-this-behind-my-back)
  reports it afterwards.
- **Python coordinator only.** The four routes are served by this package's
  coordinator. The Claude Code plugin's Node coordinator answers them `404`,
  keeps no transfer records and answers `session-stop` as before, and the
  [handoff commands](#handoff-commands) exit `4` against it. The routes
  keep answering while the coordinator drains before it stops.
- **One model with both the hooks and the MCP server is two sessions,** and a
  handoff fences only the one that gave it. See
  [From the MCP server](#from-the-mcp-server).
- **A volume's or MCP session's handoff outlives its process,** and nothing
  can withdraw it once the process has exited. See
  [When a volume or MCP session stops](#when-a-volume-or-mcp-session-stops).
- Single host, single coordinator, and cooperative.

### Upgrading

Transfer records live in their own table, added by registry schema version 9.
A workspace's `state.db` at version 8, or any earlier version, migrates on first
open, with nothing to do. Like earlier schema steps it is forward-only: once a
workspace's `state.db` has been opened by this version, an older release
refuses it. Upgrade forward rather than rolling back.

Upgrade the library, and with it the MCP server, together with the
coordinator. A `CoherentVolume` from an earlier release has no `transfer()`,
but its session can still be a giver when another client sends a transfer in
its name: a release from before [caller principals](#caller-principal) claims
none, so any client that knows its session id can. Against a coordinator that
answers the giver's `handed_off` reason, such a giver writes nothing on either
route, but it reads the refusal differently on each:

- **Compare-and-swap** (`write_cas`, `write_cas_at`, and so `swg_write_cas`):
  it raises a plain `CoherenceError` whose message is `handed_off`, which an
  older MCP server reports as `reason: internal_error`, `retryable: false`.
- **Pre-edit** (`write()`, and so `swg_write`): it raises its ordinary
  `StaleView`, carrying the coordinator's `Edit denied: you handed …` text,
  which an older MCP server reports as `reason: stale_view`,
  `recover: reacquire`, `retryable: true`. A reacquire does not clear the
  fence, so an older MCP giver can loop on reacquire and write until its
  client is upgraded.

## After a strict-mode stale deny

On a strict-mode path, a Claude Code session whose copy of a file is out of
date is denied its next Read or Edit of that file. The copy goes out of date
when another session commits the file, when another session takes the file for
writing and lets go of it without committing, when the coordinator reclaims
the session's grant, or when one of the session's own subagents commits the
file. On this package's coordinator from 0.16.1, and on the Claude Code
plugin's Node coordinator from plugin 0.7.1, the session gets one
deny for a stale copy and can then read the file again
([#514](https://github.com/Cohexa-ai/agent-coherence/issues/514)). Earlier
coordinators deny every later Read of the file too.

- The first stale Read or Edit of the file is denied, and the deny grants
  nothing. The coordinator remembers, per agent and file, that it sent it.
- The session's next Read of the file is admitted when the bytes it reads are
  the content the coordinator recorded for the current version, or the
  coordinator recorded no content for the file. The session is granted a read
  at that version and answered `{"status": "fresh", "version": <n>}`, with any
  queued notices and no stale warning, and its edits of the file are admitted
  after it.
- An Edit or Write sent before that Read is still denied, so a write built
  from the old copy does not land.
- A commit that lands between the deny and the Read costs no second deny: the
  Read returns the newer version, as the deny says it will.
- The session's next admitted Read or Edit of the file uses the recovery up,
  one that follows a Bash or Grep read of the file included, so the next time
  its copy goes out of date starts from a deny again. A Bash or Grep read that
  re-grants the session a read of the file uses the recovery up as well, so
  the session's next stale copy is denied again.

**When reading again does not clear it.** A Read whose bytes are not the
recorded content, or that carries no hash because the file is gone, is not
admitted: admitting it would record a read of bytes the coordinator never
recorded, and the session's next Edit would build on them. It is denied, and
the deny names what clears it:

- while another session holds a write of the file it has not committed, the
  write-in-flight text below: once that write is committed, the session's next
  Read is admitted. This package's coordinator picks this text only when that
  session was active in the last 5 seconds; the Node coordinator picks it for
  any such session.
- otherwise, the out-of-band text below: the change was made outside the
  coordinator, and the read stays denied until the change is committed through
  the coordinator.

A session that never read the file, and reads bytes that differ from the
record, is denied with the same two texts, on every Read. It has no copy to
recover, so its deny starts no recovery.

**The texts.** Each depends only on the file, its version and its last commit,
so a given file and event always produce the same bytes, on both coordinators.
`{path}` is the workspace-relative path, `{current_version}` the current
version, and `{last_writer_short}` and `{last_writer_ts_iso}` the first eight
characters of the last writer's agent id and the time of its commit. Another
session committed the file:

```text
Stale read denied: {path} was updated by agent {last_writer_short} at {last_writer_ts_iso}. Read {path} again with the Read tool: the next Read returns the current version, and edits of {path} are denied until you have read it.
```

The session's grant was revoked and nothing was committed:

```text
Stale read denied: your grant on {path} was revoked and no new version was committed — {path} is still at v{current_version}. Read {path} again with the Read tool: the next Read returns the current version, and edits of {path} are denied until you have read it.
```

The bytes on disk are not the recorded content, and no write is in flight:

```text
Stale read denied: {path} on disk does not match v{current_version}, the last version committed through the coordinator, and no session committed the change, so it was made outside the coordinator. Do not restore or overwrite {path}: the change may be your user's work. Tell your user that {path} changed outside the coordinator; the read stays denied until the change is committed through the coordinator. This denial is structural (v0.2 strict mode); retrying the same operation will produce the same denial.
```

Another session's write is in flight:

```text
Stale read denied: another agent is writing {path} and has not committed it yet, so {path} on disk does not match v{current_version}, the last version committed through the coordinator. Wait for that write to be committed, then Read {path} again with the Read tool.
```

`pre-read`, `pre-edit`, `pre-bash` and `pre-grep` send the first two texts for
a stale copy. They used to end by saying that retrying the same operation would
produce the same denial. That was false after a strict Bash or Grep deny, which
re-grants the session a read of the file
([#242](https://github.com/Cohexa-ai/agent-coherence/issues/242)), and it is
false after a Read deny now, so it is gone. The denies that stay in place keep
that sentence: the out-of-band text above, the out-of-band deny of a session
that still holds a valid grant (see
[Foreign-write detection](#foreign-write-detection--who-wrote-this-behind-my-back)),
and the handoff giver's deny (see [Claude Code sessions](#claude-code-sessions)).
The last two are unchanged. A session that never read the file used to get the
first text, which named the last committer, or `agent <unknown>` when nobody
had committed, as the writer of bytes no session committed.

**Which callers keep the deny.** Only Claude Code hook reads recover this way.
The coordinator tells them apart by the request: a `pre-read` that carries any
of `want_owner_generation`, `verify_only` and `name_kind`, or on the Python
coordinator `want_registration` or `want_coordinator_epoch`, whatever its value, is
not a hook read. It
keeps a strict deny in place across retries, as before, and neither starts nor
uses up a session's recovery. Those callers recover their own way:

- `CoherentVolume`, and the
  [`stale-write-guard-fs` MCP server](#stale-write-guard-fs-mcp-server) built on
  it: `reacquire()`, or `swg_reacquire`. From 0.16.1 the
  volume's plain `read()` and its `open()` shim send
  `"want_owner_generation": true`, as its versioned reads already did, so every
  volume read keeps the deny. The answer gains an `owner_generation` that
  `read()` does not use.
- `CoordinatedSubstrate` over a `CoherentRow` or a `CoherentObject`, whose
  [substrate session](#byo-substrate-bindings-coherentrow-coherentobject) sends
  `name_kind`: `reacquire()`.
- the effect fence's re-validate read, which sends `verify_only`: reacquire and
  decide again.
- the [raw HTTP capture](#capturing-the-comparands), which sends
  `want_owner_generation`: capture again under a new `agent_id`.
- a raw HTTP client [recording a basis](#asking-a-pre-read-for-the-registration)
  on the Python coordinator, which sends `want_registration`: read again under
  a new `agent_id`. `CoherentVolume.read_for_basis` sends
  `want_owner_generation` too, and recovers with `reacquire()`.
- a raw HTTP client that asks for the
  [coordinator epoch](#the-number-a-commit-names) on the Python coordinator, which
  sends `want_coordinator_epoch`: read again under a new `agent_id`.

**Limits.**

- The coordinator keeps its record of the deny in memory. After a coordinator
  restart the session is denied once more, and the Read after that is
  admitted. A coordinator that was running before the upgrade keeps the old
  behaviour until it restarts.
- A Read and a Write sent in one message, or a Read of part of the file, counts
  as reading the current version, so a Write of the whole file built from the
  old copy can then be admitted
  ([#624](https://github.com/Cohexa-ai/agent-coherence/issues/624)). Have
  sessions read a strict file whole, in a message of its own, before they
  write it.
- A `CoherentVolume` from 0.16.0 or earlier marks none of its plain reads.
  Reading through a coordinator that has this recovery, such as the plugin's
  Node coordinator from plugin 0.7.1, its second plain read of a
  file whose copy went stale is admitted, and a later `write()` of a buffer
  built before a peer's commit is admitted too
  ([#629](https://github.com/Cohexa-ai/agent-coherence/issues/629)). Upgrade
  the library together with the plugin.
- The hook client's
  [refusal of held strict files](#refusing-a-held-strict-file-in-claude-code-sessions)
  (`.coherence/hook_on_held`) stays off by default. A session it refused,
  which then sees the holder commit, recovers the same way: one deny, then a
  Read.
- `pre-read` admits a request that names a session without its
  [caller principal](#caller-principal), so a caller that names a bound session
  can heal that session's stale copy with at most two pre-reads: the first, of
  any bytes, starts the recovery unless the deny of that session's own stale
  Read or Edit already did, and the second carries the hash of the recorded
  bytes, or any bytes when the coordinator recorded no content for the file;
  see [security.md](security.md#who-the-coordinator-can-tell-apart).

## Acquire-or-fail on `pre-edit`

An ordinary `POST /hooks/pre-edit` grants EXCLUSIVE to whoever asks, except the
giver of a live [handoff](#targeted-grant-handoff) of the path. An agent
already holding the grant is set to INVALID — nothing is committed — and finds
out on its next request. A `pre-edit` that opts in with `"if_unheld": true`
asks for the path only if no other agent holds it. While another agent holds
the path EXCLUSIVE or MODIFIED, the coordinator refuses the request with
`other_holder`, names the holder, and changes nothing else. The holder check
and the grant are one decision, so two opted-in requests racing for a path
nobody holds get one grant and one refusal that names the winner.

The Python coordinator refuses this way, and so does the Claude Code plugin's
Node coordinator in plugin releases after 0.6.0, with the same body. Where the
two differ is listed under **On the Node coordinator** below.
`CoherentVolume(on_held="refuse")` sends the flag on managed paths (see
[Refusing a file another agent holds](#refusing-a-file-another-agent-holds)), and
so does the `stale-write-guard-fs` server's `swg_write` when its operator sets
`SWG_ON_HELD=refuse` (see [the MCP server](#stale-write-guard-fs-mcp-server)).
The Claude Code hooks do not opt in unless a workspace turns that on, which is
off by default, and then only on edits of strict-mode paths, through this
package's hook client or the plugin's Node hook client in plugin releases after
0.7.1 (see
[Refusing a held strict file in Claude Code sessions](#refusing-a-held-strict-file-in-claude-code-sessions)).

A coordinator that ignores the flag (the Node coordinator in plugin 0.6.0 or
earlier, or this package's coordinator through 0.15.0) admits an opted-in request
it decides in time as it admits any other, and displaces the holder. To tell
before you rely on the refusal, read `pre_edit_if_unheld` from `/status`, at any
tier: JSON `true` says this coordinator refuses, and a coordinator without the key
may not. Versions do not separate them. The Node coordinator sends the key at
every tier from plugin releases after 0.6.0, and plugin 0.6.0 and earlier send
none. Read it once, when you attach;
see **What it does not close** for what that leaves open.

**Request.** `pre-edit` with `"if_unheld": true` in the body, carrying the
[caller principal](#caller-principal) when the coordinator is the Python one.
Only a JSON `true` opts in: any other `if_unheld` (`"true"`, `1`, `null`,
`false`) or none is an ordinary request, answered exactly as before. The
Python coordinator refuses an opted-in request without a principal with HTTP
`400` and `"reason": "caller_principal_absent"`, even from a session that never
claimed one and on an untracked path, because a refusal that a caller could
step around by naming the holder's session is not a refusal. The Node
coordinator issues no principals, so it asks for none; see
**On the Node coordinator** for what that leaves open.

**Refusal.** HTTP 200 with

```json
{"ok": false, "reason": "other_holder", "holder_agent_id": "5d0f3c9a8b7e4d21a6c3b2e1f0d9c8b7"}
```

The holder is named by agent id, never by session id, as 32 lowercase hex
characters without hyphens. This package's `/status` and the `handoff` key
write agent ids with hyphens, and the Claude Code plugin's Node coordinator
writes them in `/status` as 32 hex, so compare parsed UUIDs, not strings; the
MCP server's `swg_status` names each holder in the refusal's spelling on both
coordinators. On a path with a transfer
record the Python coordinator's body also carries the
[`handoff` key](#the-handoff-key), last. It
carries no `hookSpecificOutput` and no `permissionDecision`. Python code can
import the reason as `OTHER_HOLDER_REASON` from `ccs.core.exceptions`. In
process, `CoordinatorService.write(..., if_unheld=True)` makes the same check
and raises `OtherHolder`, from the same module, carrying `artifact_id` and
`holder_agent_id`. A `CoherentVolume` with `on_held="refuse"` raises it too, with
the path as `artifact_id`.

`post-edit-cas` answers the same reason string when a commit meets a holder,
and there it means something else: the commit lost, nothing was committed, and
the client retries it (see [Concurrent writers](#concurrent-writers-write_cas)).
Read `other_holder` by the route that sent it.

**Who counts as another agent.** The check compares agent identities: the
session, plus the subagent id when the request sends one. An empty or `null`
subagent id is none: the request acts as the parent session. A coordinator
from 0.16.1, and the Node coordinator from plugin 0.7.1,
refuse an opted-in request whose subagent id is present but not 1 to 64
characters of `[A-Za-z0-9_-]`, with HTTP `400` and
`{"error": "agent_id must be 1-64 chars of [A-Za-z0-9_-]"}`, ahead of the
caller-principal check and the tracked-path check, and grant nothing. An older
coordinator counts a malformed subagent id as none (see **What it does not
close**).

- A holder repeating its own opted-in `pre-edit` is admitted.
- Two subagents of one session refuse each other.
- A subagent is refused on a path its parent session holds, and the parent on
  a path its subagent holds.
- A SHARED reader is not a holder. An opted-in request over readers only is
  granted, and the readers go INVALID, as for any `pre-edit`.

**What a refusal changes.** Nothing changes hands: the holder keeps its grant
and the caller gains none. On the Python coordinator a refusal moves exactly
four things:

- the caller's heartbeat;
- the caller's `agent_name` in the operator view of `/status`, recorded on its
  first request;
- `pre_edit_total`, the route's request counter in `endpoint_counters`;
- `pre_edit_other_holder_denials_total`, the refusal counter.

Everything else stays as it was: grants and states, transient ones included,
observed versions, the state log, the holder's and the caller's pending
notices, the transfer record and its status, and every other `/status`
counter.

On the Node coordinator a refusal moves only the caller's session entry in
the coordinator's memory and, on a path the coordinator had never seen, the
path's row in its store. The holder keeps its state, its grant time, its
observed version and its notices. The caller keeps any SHARED grant and its
observed version, and its queued notices and any re-grounding context it is
owed wait for its next admitted request.

**Which answer comes first.** For state that was settled before the request
arrived:

- the giver of a live handoff of the path gets its `handed_off` deny (see
  [The giver's fence](#the-givers-fence)), not `other_holder`;
- on a strict-mode path, an editor whose read a peer's commit made stale gets
  the strict deny, not `other_holder`;
- a bystander refused on a path with a live handoff leaves the record's
  `status` as it was: the refusal neither completes nor overtakes the handoff.

**Answers an opted-in client can get.** Admit the edit only on an HTTP 2xx
answer whose body has `ok: true` and no `degraded` key. A row that names a
coordinator applies to that coordinator only; every other row applies to both.
The `/status` counters are the Python coordinator's: the Node coordinator
keeps none of them. A refuse-mode `CoherentVolume` types each answer for you; see
[Refusing a file another agent holds](#refusing-a-file-another-agent-holds).

| When the request is decided | Answer | `/status` counter | What the client does |
|---|---|---|---|
| Python coordinator from 0.16.1, or Node coordinator from plugin 0.7.1: it carries a subagent id that is present but not 1 to 64 characters of `[A-Za-z0-9_-]` | HTTP `400`, `{"error": "agent_id must be 1-64 chars of [A-Za-z0-9_-]"}`, decided ahead of the principal and tracked-path checks | none | send a well-formed subagent id, or none for the parent session: no retry clears it |
| Node coordinator in plugin 0.8.0 and later: it names a file under the reserved `subject:` prefix, as sent, tidied or folded by the workspace disk, or a key (`"name_kind": "key"`) under that prefix that no tracked pattern covers | HTTP `400`, `"reason": "subject_unsupported"`, decided ahead of the tracked-path check; the route's own request-shape `400`s come first | none | stop: that coordinator supports no subjects, so no retry clears it |
| Python coordinator: it presents no principal header, or an empty or whitespace-only one | HTTP `400`, `"reason": "caller_principal_absent"` | `caller_principal_refused_total` | claim a principal, then send again; claiming binds the session (see the client rules below) |
| Python coordinator: it presents a principal that is not the one bound to the session | HTTP `400`, `"reason": "caller_principal_foreign"` | `caller_principal_refused_total` | claim again with the same nonce, then send again |
| Python coordinator: the caller-principal check or the pre-edit work runs past the 4-second handler budget | `unavailable` (see **Under load**) | `watchdog_timeouts_total` | back off, then release |
| Node coordinator: the store is busy before the grant, or (rarely) fails after it | `{"ok": false, "reason": "internal: SqliteError"}`; nothing is granted unless the failure came after the grant | none | back off, then release |
| the path is not tracked | `{"ok": true}`, unchecked; it may carry re-grounding context | none, or `watchdog_timeouts_total` when delivering that context times out, which still answers `{"ok": true}` | proceed; the path is outside this contract (see **What it does not close**) |
| Python coordinator: the caller is the giver of a live handoff of the path | the `handed_off` deny | `handoff_giver_denials_total` | stop: no retry clears it |
| the path is in strict mode and the caller's read is stale | the strict deny: `"status": "stale"`, a deny in `hookSpecificOutput`, and no top-level `reason` | `strict_mode_denials_total` and `stale_warning_emitted_total` | re-read, then send again: a Claude Code session's next Read of the file is admitted once it reads the recorded bytes (see [After a strict-mode stale deny](#after-a-strict-mode-stale-deny)); a client whose `pre-read` sends `want_owner_generation`, `verify_only`, `name_kind` or `want_registration` keeps the deny, which never re-grants its identity, so it re-reads under a new `agent_id` with the same `session_id` |
| another agent holds the path EXCLUSIVE or MODIFIED; on the Node coordinator, one whose grant is less than 1800 s old or has no recorded grant time | `other_holder` | `pre_edit_other_holder_denials_total` | back off; once admitted, re-read the file before writing |
| Node coordinator: another agent has held the path EXCLUSIVE or MODIFIED for 1800 s or more | the plain admit, with no collision warning: the coordinator reclaims that grant in the same decision (see **On the Node coordinator**) | none | proceed |
| no other agent holds the path EXCLUSIVE or MODIFIED | the admit an ordinary `pre-edit` gets, but never with a collision warning: the decision displaced nobody, even when a holder let go just before it | as for an ordinary `pre-edit` | proceed |
| Node coordinator: the grant is made, and only delivering the caller's queued notices finds the store busy | the admit, without the notices, which stay queued for the caller's next answer | none | proceed |
| anything else: a `503` (the coordinator's queue or handler slots are full, or it is stopping, or draining before it stops), an `internal:` failure ([details](#when-the-coordinator-answers-with-a-failure)), which a busy store can also cause on the Python coordinator (`internal: OperationalError`), an `ok: false` whose `reason` is prose, any other non-2xx status, no answer at all, or `{"ok": true, "degraded": true}`, which an older coordinator answers on a timeout because it never reads `if_unheld` | as for an ordinary `pre-edit` | as for an ordinary `pre-edit` | treat it as a refusal and back off; after no answer at all, then release (see the client rules) |
| a Claude Code hook client sends it, this package's or the plugin's Node hook client in plugin 0.8.0 and later, in a workspace whose `.coherence/hook_on_held` holds `refuse` | any row above | as in that row | lets the edit go ahead on an admit; passes the strict deny and the `handed_off` deny to Claude Code unchanged; turns `other_holder` into a deny naming the holder; denies on every other answer and on no answer, and sends no release (see [Refusing a held strict file in Claude Code sessions](#refusing-a-held-strict-file-in-claude-code-sessions)) |

**When the path comes free.** The refusal carries no retry hint because none
exists. Committing does not end a grant: a holder that commits keeps the path
MODIFIED, and the optimistic lane is no way around it — `post-edit-cas` answers
`other_holder` against a MODIFIED holder too. A grant ends when its holder
releases it — `session-stop`, which a Claude Code session sends when a turn
completes normally, or a failed `post-edit` — or hands it on with a
[transfer](#targeted-grant-handoff) (Python coordinator only), or when the
coordinator reclaims it. On the Python coordinator the sweep reclaims it, by
default from a holder quiet for 10 minutes or one that has held the path for
30 (see **What it does not close**). The Node coordinator runs no timer: only
an opted-in acquire reclaims it, from a holder of 30 minutes or more (see
**On the Node coordinator**). A release
leaves the holder a reader of the path (`SHARED`), and a reader refuses no
one. Poll with backoff rather than wait for a signal.

**Client rules.**

- **Back off.** After any refusal or missing answer, wait at least 4 seconds,
  the handler budget, then double the wait, with jitter, up to a cap, and stop
  after a bounded total. Keep at most one opted-in request per path in flight.
  Work the Python coordinator abandoned on a timeout keeps its place in the
  coordinator's work queue until it finishes, and about 13 such pieces of work,
  across all clients, are enough for every route, ordinary hooks included, to
  answer `503` ([#223](https://github.com/Cohexa-ai/agent-coherence/issues/223)).
  Backoff makes that less likely; it does not prevent it.
- **Re-read after `other_holder`.** Once a later request is admitted, re-read
  the file before you build the write. Nothing marks a refused caller stale
  while it waits, so the copy it read before the refusal may be out of date.
- **Release after `unavailable`, after no answer, or after an `internal:`
  answer from the Node coordinator.** Work the Python coordinator abandoned, a
  request either coordinator was still working on when the client stopped
  waiting, or a Node request whose store failed after its grant (answered
  `internal:`), may still have taken the grant (see **Under load** and
  **On the Node coordinator**).
  Back off first: a coordinator too busy to decide the request is too busy to
  decide the release. Then send a failed `post-edit` (`"success": false`) for the
  path, with the same `session_id` and `agent_id`. The release counts only when
  the answer says `"released": true`. A path the coordinator has never seen
  answers `{"ok": true, "note": "untracked-at-commit"}`, with nothing to release,
  and `{"ok": true, "degraded": true}` means the release did not run, so send it
  again.
  That answer does not prove a grant existed. A caller that held the grant is
  left a reader of the version it held (`SHARED`). A caller that held none
  keeps the state it had: a reader stays a reader, and a caller with no record
  on the path gets none. While no other agent has taken or written the path
  since, the caller's next `pre-edit` is not denied as stale. A caller another
  agent's acquire or commit left INVALID stays INVALID, so on a strict-mode
  path its next `pre-edit` gets the strict deny. After that deny, a `pre-read`
  of the path that carries none of `want_owner_generation`, `verify_only`,
  `name_kind`, `want_registration` and `want_coordinator_epoch`, as a Claude Code
  hook read does, is admitted once it reads the recorded bytes (see
  [After a strict-mode stale deny](#after-a-strict-mode-stale-deny)). A
  `pre-read` that carries one of them never re-grants that identity, and every
  later read under it gets the strict deny, so such a client re-reads under a
  new `agent_id` with the same `session_id`, as the
  [capture rule](#capturing-the-comparands) and `CoherentVolume.reacquire()`
  do. In warn mode a caller can still edit a path another agent changed since
  its last read, and that `pre-edit` takes the grant; if the edit then fails
  or the turn ends, the release leaves the caller a reader of the current
  version, so its next read is fresh and shows no stale warning. Strict mode
  denies that `pre-edit`, so this never happens there.
  This package's Claude Code hook client does not follow this rule. With
  [its refusal](#refusing-a-held-strict-file-in-claude-code-sessions) on, it
  sends no release after it denies an edit because the coordinator could not
  confirm the file is free: a release from the hook would cost another round
  trip at the moment the coordinator is slow or gone, and could drop a grant
  the session holds from an earlier edit of the file. A timed-out request was
  measured landing late on both coordinators, so a session denied that way can
  hold the file until its turn ends normally, when Claude Code's Stop hook
  sends `session-stop`, or until the coordinator reclaims the grant.
- **Send `session-stop` only when the work is done.** It releases every path
  the identity holds EXCLUSIVE or MODIFIED, not only the one in question, and
  leaves the identity a reader of each.
  `CoherentVolume.reacquire()` sends one, so it gives up those paths as well.
- **Claiming a principal binds the session.** On the Python coordinator, a
  client that claims one to clear the `400` binds its session: from then on,
  every request naming that session on a route that requires a principal must
  present it, whichever client or subagent sends it (see
  [What is checked, and where](#what-is-checked-and-where)).
- **Release before you exit.** A client that restarts under a new session or
  `agent_id` is a new agent, so a grant its previous run left held refuses it
  until that grant is released or reclaimed.

**Under load.** When the Python coordinator cannot decide an opted-in
`pre-edit` within the 4-second handler budget, at the caller-principal check or
in the pre-edit work itself, it refuses it with HTTP 200:

```json
{"ok": false, "reason": "unavailable", "degraded": true, "hookSpecificOutput": {…}}
```

`hookSpecificOutput` carries the same could-not-verify advisory as the degraded
admit, as added context only, with no `permissionDecision`. Python code can
import the reason as `UNAVAILABLE_REASON` from `ccs.core.exceptions`. A
timed-out request never looked for a holder, so it cannot answer
`other_holder`, and it does not admit either: the contention that makes a
holder worth respecting is the contention that times a handler out.

The work the coordinator abandons takes no grant unless it had already won the
registry lock when the answer went out. Work that had won it decides as an
in-time request does: on a path another agent holds EXCLUSIVE or MODIFIED it is
refused and lands nothing, so a grant the caller was not told about can land
only on a path no other agent held that way. The caller then holds that grant
until it releases it or the coordinator reclaims it. An ordinary request that
times out still admits with `{"ok": true, "degraded": true}`, strict-mode paths
included, exactly as before (see
[When the registry is busy](#when-the-registry-is-busy)).

**On the Node coordinator.** The Claude Code plugin's Node coordinator, in
plugin releases after 0.6.0, refuses an opted-in `pre-edit` with the same body,
in the same key order, and grants nothing. It differs from the Python
coordinator in these ways:

- **A volume.** A `CoherentVolume` with `managed` globs attaches to it, and
  `on_held="refuse"` sends its opted-in requests there with no principal;
  [A volume on the Node coordinator](#a-volume-on-the-node-coordinator) lists
  what the volume needs and meets there.
- **No principal.** It issues no principals, so an opted-in request needs
  none and never gets the `400`. A caller that sends the holder's own
  `session_id`, and the holder's subagent id if it has one, is the holder as
  far as the coordinator can tell, so it is admitted as the holder's own
  repeat. The refusal separates only callers that send their own ids.
- **A busy store.** It has no handler budget, so it never answers
  `unavailable`. When its store is busy before the grant, an opted-in request
  gets `{"ok": false, "reason": "internal: SqliteError"}`, the same `internal:`
  shape the Python coordinator gives a busy store
  (`internal: OperationalError`), and nothing is granted. When the grant is
  made and only delivering the caller's queued notices finds the store busy,
  the request is admitted without them, and they stay queued for its next
  answer. Any other store failure after the grant, which is rare, still
  answers `internal:` with the grant made, so a client releases after any
  `internal:` answer (see the client rules above).
- **A request nobody waits for can still take a path.** While the store is
  busy, a request can sit in the coordinator past the point where its client
  stops waiting. It is still decided when the store frees, like any other
  opted-in request, so it can take a grant on a path no other agent holds,
  and the client is never told. This is why the client rules above say to
  release after getting no answer from the Node coordinator.
- **The 30-minute reclaim.** It has no sweep and records no heartbeats, and
  nothing releases a grant when a session dies or the coordinator restarts.
  Instead, an opted-in request takes back a grant another agent has held
  EXCLUSIVE or MODIFIED for 1800 s (30 minutes) or more, in the same decision
  as the holder check. The time counts from that agent's first grant in its
  continuous hold: a commit or a repeat `pre-edit` does not restart it. Like
  the Python sweep's `grant_max_hold_sec` ceiling, the reclaim takes a live
  holder too, and the 1800 s is fixed. The holder goes INVALID, with
  `reclaim_max_hold` recorded as its reclaim trigger, and is queued a notice
  that reads "reclaimed at <time>: held 30 minutes or more while another
  agent asked for it; read the file again before editing it", which reaches
  it on its next admitted request or
  session start. The caller gets the plain admit, and the coordinator writes
  one line naming the path's artifact id, the holder, how long it held, and
  the caller to `coordinator.log`. A grant with no recorded grant time is
  never reclaimed this way. Only an opted-in request reclaims.
- **The reclaim bounds one holder's hold, not a refused caller's wait.** An
  opted-in request can take the path once the current holder's continuous
  hold reaches 1800 s, unless that holder releases it sooner. Another caller
  can take the path first, which starts a new hold and a new 1800 s, so a
  caller refused each time can wait more than 30 minutes in total.
- **A reclaimed holder's commit.** Its later `post-edit` with
  `"success": true` gets the ordinary
  `{"ok": false, "reason": "commit_not_allowed: …"}` refusal, without the
  `"reclaimed": true` key the Python coordinator adds after a sweep reclaim,
  and does not deliver the reclaim notice.
- **A turn that ends early keeps its grants.** Claude Code sends
  `session-stop` only from its Stop hook, so a turn ended by a user interrupt
  or an API error sends none. That session keeps its grants into later turns
  until it completes a turn normally or the 30-minute reclaim takes them.
- **No counter, no `handoff` key.** `/status` counts no refusals, and a
  refusal never carries the `handoff` key: the Node coordinator has no
  handoffs.
- **One coordinator per workspace.** The holder check and the grant are one
  SQLite transaction, so a grant another process is writing to the same store
  cannot land between them, and plugin releases after 0.6.0 run one
  coordinator per workspace.
- **No `subject:` names.** In plugin 0.8.0 and later it refuses a name
  under the reserved `subject:` prefix on `pre-edit`, `post-edit` and
  `post-edit-cas`, opted in or not, with HTTP `400` and
  `"reason": "subject_unsupported"`, and grants and commits nothing: it
  supports no subjects, so a client that means one is never told it acquired
  or committed it. A file name is refused when it starts with the prefix as
  sent, tidied or folded by the workspace disk; a key
  (`"name_kind": "key"`) only when no tracked pattern covers it, so a covered
  key stays coordinated. `docs/subject:x` is an ordinary file. The Python
  coordinator refuses no such names: it coordinates a file such as
  `subject:x/plan.md` like any other.

**What it does not close.**

- **Opted-in callers only.** The refusal protects a holder only from callers
  that also opt in: an ordinary pre-edit still displaces an opted-in holder,
  and a Claude Code hook edit is an ordinary one unless it edits a strict-mode
  path, its workspace turned on
  [the hook client's refusal](#refusing-a-held-strict-file-in-claude-code-sessions),
  and the session runs a hook client that reads that setting: this package's,
  or the plugin's Node hook client in plugin 0.8.0 and later.
- **Tracked paths only.** An opted-in request on an untracked path, presenting
  its principal on the Python coordinator, is admitted with `{"ok": true}` and
  no check, and so is one on a held path that was untracked afterwards; the
  holder keeps its grant. An untrack of a strict-mode path is refused
  (`untrack_strict_path`), and such a path stays tracked even when
  `ignored.yaml` lists it, so opt in on strict-mode paths.
- **A silent holder refuses until the sweep reclaims it.** On the Python
  coordinator the acquire reclaims nothing itself. A holder that stops sending
  requests keeps refusing until a sweep pass takes its grant back: once it has
  recorded no heartbeat for `grant_heartbeat_timeout_sec` (600 s by default),
  or has held the path for `grant_max_hold_sec` (1800 s by default), whichever
  comes first (see
  [Reading when the sweep will reclaim a grant](#reading-when-the-sweep-will-reclaim-a-grant)).
  With the sweep off (`sweep_interval_sec` set to `0`, which a start on
  Postgres refuses), it refuses until it releases the path. The Node coordinator has no sweep: its opted-in acquire
  reclaims a grant held 30 minutes or more (see **On the Node coordinator**).
- **A client checks the coordinator's capability once.** `CoherentVolume` reads
  `pre_edit_if_unheld` when it attaches and keeps that endpoint. A replacement,
  on a new port or the same one, gets `CoordinatorUnreachable` before anything
  is sent: before each request a local client checks that `server.pid` still
  names the coordinator it attached to and that this coordinator still holds the
  workspace lock (see
  [A client sends nothing to a coordinator that exited](#a-client-sends-nothing-to-a-coordinator-that-exited)).
  What is left are the cases that check cannot see, listed in that section: a
  coordinator that dies between the check and the send, a start that holds the
  lock before it empties a dead coordinator's lines, and a host where the lock
  cannot be probed (no `fcntl`). There, an older build on the same port
  displaces the holder: a single request answers
  `collision: true`, which the volume refuses to write on, though the holder has
  already lost the file, and two racing opted-in requests can each get a bare
  `{"ok": true}`, which nothing shows. A build without the path in its strict
  set answers `{"ok": true}` and the write lands over the holder. A remote
  coordinator on a fixed port has no such check, which is why refuse mode is not
  available with `remote_endpoint`.
- **Spellings the coordinator does not fold together.** A coordinator newer
  than 0.15.0, and the Node coordinator in plugin releases after 0.6.0, key a
  path by the fold the workspace disk applies: on case-insensitive APFS,
  `data/X.TXT` and `DATA/x.txt` meet a holder of `data/x.txt` and are refused
  as a request for `data/x.txt` would be, and so are the composed and
  decomposed forms of a name on any APFS disk. Where the coordinator folds nothing (`fold_profile` `none` or
  `cannot_tell`), and in the other cases
  [One file, many spellings](#one-file-many-spellings) lists, another
  spelling is another file: on a disk that still opens it as the holder's
  file, it gets no refusal and overwrites that file. An older coordinator
  tracks a path by its spelling, `./` and `//` included.
- **A reclaimed holder's pending write can still land.** On both coordinators
  a reclaim does not stop a write the holder had already been admitted for:
  that write can reach the file after the reclaim. Its `post-edit` is refused,
  so no version records those bytes.
- **One writer per store.** On the Python coordinator the check and the
  grant are one decision inside the coordinator process that holds the
  workspace's store, and a second read-write open of that `state.db` is
  refused with `StoreHeldError`
  ([#453](https://github.com/Cohexa-ai/agent-coherence/issues/453)). Where
  `flock` does not exist (Windows, or a file system that refuses it), a second
  writer is not refused and is outside that decision.
  On the Node coordinator they are one SQLite transaction, and the plugin runs
  one coordinator per workspace (see **On the Node coordinator**).
- **A malformed subagent id is read as the parent on an older coordinator.**
  On this package's coordinator through 0.16.0, and the Node coordinator
  through plugin 0.7.0, an `agent_id` that is not a string of 1 to 64
  characters from `[A-Za-z0-9_-]` is read as no subagent id, as on every hook
  route, so the request acts as the parent session. From a session that holds
  the path, such a request is admitted as the holder's own repeat. A newer
  coordinator refuses it with HTTP `400` instead (see **Who counts as another
  agent**). A request that does not opt in still reads a malformed id as the
  parent on every coordinator.
- **The `handoff` key is read after the decision.** On a Python coordinator's
  refusal it is a best-effort read taken once the refusal is decided, so it
  can describe a later record than the one in force at the decision. Act on
  `reason` and `holder_agent_id`.
- **The refusal counter counts refusals sent.** On the Python coordinator,
  `pre_edit_other_holder_denials_total` counts the refusals this coordinator
  process sent on the HTTP route. A refusal reached after its request timed
  out, whose caller got `unavailable`, is not counted, and neither is a refusal
  of an in-process `CoordinatorService.write`. The counter resets when the
  coordinator restarts, and no refusal is written to the durable
  [conflict-outcome counters](#conflict-outcome-counters--how-often-did-it-actually-fire).
- **A refusal can be logged as a late completion.** On the Python coordinator,
  when the deadline passes just after a refusal is ready to send, the caller
  gets `unavailable`, and the coordinator counts the work in
  `watchdog_late_completion_total` and logs it at `CRITICAL`, as work that may
  have left a grant behind, although the refusal landed nothing. When the
  deadline passes earlier, the work counts in `watchdog_late_aborts_total`
  instead.
- A refused agent can still write the file with a shell command
  ([#516](https://github.com/Cohexa-ai/agent-coherence/issues/516)). On the
  Python coordinator the Bash hook refuses a shell write only from the giver of
  a live [handoff](#targeted-grant-handoff), so a write that goes around the
  Edit and Write tools is not refused here;
  [foreign-write detection](#foreign-write-detection--who-wrote-this-behind-my-back)
  reports it afterwards. The Node coordinator has neither handoffs nor
  foreign-write detection, so neither applies there.
- The Claude Code hooks opt in only behind a workspace setting that is off by
  default, read by this package's hook client and by the plugin's Node hook
  client in plugin 0.8.0 and later (see
  [Refusing a held strict file in Claude Code sessions](#refusing-a-held-strict-file-in-claude-code-sessions)).
  A new kind of deny on the edit path is shown to the model and changes how it
  retries. Of the setting's three denies, only the one for a coordinator that
  does not answer has been measured with real Claude Code sessions, and only
  with this package's hook client, so the setting stays off by default until
  the deny that names a holder is measured too. A session that read the file and was
  refused is denied once more after the holder commits, and its next Read of
  the file is admitted
  ([#514](https://github.com/Cohexa-ai/agent-coherence/issues/514); see
  [After a strict-mode stale deny](#after-a-strict-mode-stale-deny)).
- On the Python coordinator's hook surface, any process that can read
  `.coherence/` can read another session's principal. The refusal separates
  writers that follow the protocol; it does not stop one that deliberately
  uses another's principal. The Node coordinator checks no principal at all
  (see **On the Node coordinator**).

### Refusing a held strict file in Claude Code sessions

By default a Claude Code edit sends an ordinary `pre-edit`: an edit of a file
another agent holds is admitted with a "Concurrent edit detected" note, it
lands, and the holder's grant goes INVALID. A workspace can have the Claude
Code hook client opt in to acquire-or-fail on edits of its strict-mode paths
instead, so that such an edit is denied. This is off by default. With it off,
and in a workspace with no strict-mode entries, every hook sends the same
requests and prints the same output as before, apart from the one stderr line
an unknown setting value prints (see **The setting** below). Turn it on from
the workspace root:

```bash
echo refuse > .coherence/hook_on_held
```

Remove the file, or write `displace` to it, to turn it off again. How models
respond to the deny that names a holder is not yet measured with real Claude
Code sessions, and the setting stays off by default until it is (see **How
models respond (measured in part)** below); read **What it does not cover** below before
you turn it on.

**The setting.** The client reads `.coherence/hook_on_held` on every
`pre-edit`, so a change applies from the next edit, with nothing to restart.
Its content, with at most one trailing newline removed, must be exactly
`refuse` to turn the refusal on. No file, an empty file and `displace` leave it
off. Any other value, `Refuse`, ` refuse` and `refuse` with a Windows line
ending included, leaves it off too, and each `pre-edit` then prints one line on
stderr:

```text
agent-coherence-hook-client: .coherence/hook_on_held holds neither refuse nor displace, so edits of held strict files are not refused
```

A setting file that is a symbolic link or not a regular file, and a
`.coherence` that is a link, read as off. The hook exits `0` either way, and
Claude Code does not show the model the stderr of a hook that exits `0`.

**Which sessions it reaches.** Both Claude Code hook clients read the
setting: this package's, `agent-coherence-hook-client`, and the Claude Code
plugin's Node hook client in plugin 0.8.0 and later. They read the same
values, and for a file both count as strict and the same coordinator answer
they give the same decision and the same deny text, byte for byte: the deny
texts, the setting's values, the two stderr lines and the table from
coordinator answer to outcome ship as fixtures in
`tests/fixtures/hook_on_held/`, the plugin holds its Node hook client to a
byte-for-byte copy of them, and this package's cross-runtime tests fail when
that copy drifts. The plugin's hooks run its
`bin/hook-client`, which runs the plugin's Node hook client whenever `node` is
on PATH and a built Node client exists, falls back to
`agent-coherence-hook-client` when either is missing, and prints `{}` when
neither client can run. The Node hook client of plugin 0.7.1 and earlier does
not read the setting: a session that runs it displaces a hold as before.

**Where the two clients differ.** Each client decides which files are strict
with its own policy, and each bounds its wait in its own way:

- **`DECISIONS.md`.** The Node hook client tracks `DECISIONS.md` by default,
  as the plugin's coordinator does, so a strict-mode entry that covers it
  makes it strict to that client, which opts in for it. This package's client
  does not track it by default, so it sends an ordinary `pre-edit` for it. On
  the plugin's Node coordinator, the Node client's edits of it are then
  refused while another agent holds it, and this package's client takes it as
  before. This package's coordinator does not track it either and admits the
  Node client's opted-in edit as untracked, so there the two clients differ
  only when the coordinator does not answer: the Node client gives the
  unavailable deny where this package's client prints the could-not-verify
  advisory, or `{}` when nothing listens on the port (see
  [When a Claude Code edit gets no answer](#when-a-claude-code-edit-gets-no-answer)).
- **Names under `subject:`.** The Node hook client never counts a file whose
  name starts with the reserved `subject:` prefix as strict, so it never opts
  in for one. This package's coordinator treats a file such as
  `subject:x/plan.md` as an ordinary path, so on a workspace it serves, the
  Node client's edits of such a strict file are not checked for a holder,
  while this package's client checks them as for any strict file. The
  plugin's Node coordinator refuses such names on its edit routes (see
  **On the Node coordinator** under
  [Acquire-or-fail on `pre-edit`](#acquire-or-fail-on-pre-edit)), so with the
  setting on, this package's client gets the unavailable deny there for every
  edit of a strict file whose name starts with `subject:`.
- **An edit the coordinator did not decide.** With the setting off, or for a
  file neither client counts as strict, this package's client prints the
  could-not-verify advisory for a `pre-edit` that a running coordinator
  answered with a `5xx` or its failure envelope, or did not answer, and the
  Node hook client does not (see [When a Claude Code edit gets no answer](#when-a-claude-code-edit-gets-no-answer)).
- **Timing.** The Node hook client bounds the whole decision by one 5-second
  deadline, and this package's client gives each request its own 6-second
  timeout (see **When the coordinator does not answer** below).

**What a strict edit does with it on.** Only a `pre-edit`, from an Edit or a
Write, opts in; every other hook event sends what it sent before. The client:

1. checks the path against the workspace's strict-mode entries under each fold
   profile, before it asks the coordinator anything. A path strict under none
   of them goes on as before.
2. finds the coordinator and reads `GET /status?detail=metrics`, one more
   request for each strict edit. A coordinator whose answer lacks
   `pre_edit_if_unheld: true` may ignore the flag, so the edit gets the
   ordinary `pre-edit` it got before, and the client prints one line on
   stderr:

   ```text
   agent-coherence-hook-client: the coordinator does not say it refuses edits of held files, so this edit of a strict file was not checked for another holder
   ```

3. checks the path again under the `fold_profile` in that answer, as the
   coordinator keys it (see [One file, many spellings](#one-file-many-spellings)).
   An absent `fold_profile`, or `cannot_tell`, is read as `none`, and a
   profile the client does not know counts as strict. A path that is not
   strict there goes on as before.
4. checks the subagent id (see **Subagent ids** below), then sends the
   `pre-edit` with `"if_unheld": true` and turns the answer into what Claude
   Code gets:

| The coordinator's answer | What Claude Code gets |
|---|---|
| HTTP 2xx with `ok: true` and no `degraded` or `collision` key | that answer, as before: the edit goes ahead |
| a deny the coordinator wrote, with `permissionDecision: "deny"` in `hookSpecificOutput`: the strict-mode stale deny, or the giver's `handed_off` deny (see [The giver's fence](#the-givers-fence)) | that answer, unchanged |
| `other_holder`, naming as the holder the session that started the subagent that sent the edit | the parent deny below |
| `other_holder`, naming any other holder in its 32-hex spelling | the holder deny below |
| anything else: `unavailable`, an `internal:` failure, any other `ok: false`, `degraded` or `collision` beside `ok: true`, `other_holder` without a 32-hex holder, a non-2xx status (the malformed-id `400` and a caller-principal refusal the client cannot recover included), a body that is not JSON, or no answer | the unavailable deny below |

**The three denies.** Each reaches the model as the deny's reason, with
`{path}` the workspace-relative path. When another agent holds the file, with
`{holder}` the first eight characters of the holder's agent id, never a session
id:

```text
Edit denied: {path} is held by agent {holder}. It comes free when that agent lets go of it, or at the latest once that agent has held it for 30 minutes. Do not retry now: do other work that does not need {path}, or stop and tell your user. If you hold {path} yourself through another tool, such as an MCP server, release it there first.
```

The 30 minutes are the bound both coordinators keep. By default this package's
coordinator reclaims a holder once it has held the file for 30 minutes, and
sooner, after about 10, from a holder that goes quiet. The Node coordinator
runs no timer: it gives the file to an opted-in edit once the holder has held
it for 30 minutes, so the refused session's next edit after that gets it. The
text leaves out the 10 minutes because the Node coordinator does not keep them
(see **When the path comes free** above). The last
sentence is there because a hold the session took through another client, such
as the MCP server, is another agent to the coordinator, so a session can be
refused by its own hold.

When a subagent is refused by the hold of the session that started it, which
is waiting on the subagent and so does not let go while the subagent runs:

```text
Edit denied: {path} is held by the session that started you. Do not wait for it: finish without this change and report the change you wanted to make back to that session.
```

Only a subagent refused by its own parent gets this one: a parent refused by
its own subagent's hold, and a subagent refused by a sibling's, get the holder
deny. For every other answer, and when the coordinator does not answer:

```text
Edit denied: the coordinator could not confirm that no other agent holds {path}. Try the edit once more; if it is denied again, stop and tell your user.
```

It never says the edit took nothing, because a timed-out request was measured
landing late on both coordinators. None of the three names the setting, a
command or a shell route: a refusal that hands the model a way around it
invites the model to take it.

**How models respond (measured in part).** The unavailable deny was measured on
2026-11-15 with this package's hook client, Claude Code 2.1.323, two models
(Sonnet 5.5 and Opus 5.5) and one task, a one-line edit of a strict file, with
a coordinator that had stopped before the first edit and was not restarted. In
10 of 10 runs the model tried the edit once more 2 to 3 seconds after the deny,
then stopped and told its user, and the file was unchanged. No run used the
shell, and every deny matched the unavailable deny above byte for byte. In 9 of
the 10 runs the model told its user that another agent might hold the file, and
in none did it say the coordinator was down. The holder deny and the parent
deny are not measured, and neither is the plugin's Node hook client.

**When the coordinator does not answer.** The client finds the coordinator
through `.coherence/server.pid` and its secret in `.coherence/hook.secret`.
When no port is known, because there is no `server.pid` or it has no port
line, as a clean stop leaves it, the edit is admitted as before: no coordinator
is known that could hold the file. A coordinator that is just starting can
leave `server.pid` without a port line for a moment, so an edit in that moment
is admitted too.
Every other failure denies the edit with the unavailable deny: a port that does
not answer, a coordinator that has died while its pid file still names it (see
[A client sends nothing to a coordinator that exited](#a-client-sends-nothing-to-a-coordinator-that-exited)),
a malformed answer, a non-2xx answer to the `/status` read, and any other
failure to read `server.pid` or `hook.secret`. Once the client has opted in, no
failure prints `{}`. The two clients bound the wait differently. This
package's client gives each request its own 6-second timeout, and it reads
`/status` before it sends the edit, so a coordinator that does not answer
costs it one timeout. The Node hook client bounds the whole decision by one
5-second deadline, from the `/status` read to the edit's answer, a
caller-principal claim on the way included, so a coordinator that answers
slowly, or sends its answer a little at a time, costs it at most 5 seconds;
when the deadline passes, the edit gets the unavailable deny.

**Subagent ids.** Before it sends an opted-in edit, the client checks a
present subagent id, `agent_id`, or `agentId` when `agent_id` is absent,
against the coordinator's grammar: 1 to 64 characters of `[A-Za-z0-9_-]`. It
denies a malformed one with the unavailable deny and sends nothing: a
coordinator that reads such an id as the parent session would admit the
subagent as the parent's own repeat, over the parent's hold. An empty or `null`
id is the parent session, as on every route. A coordinator from 0.16.1,
and the Node coordinator from plugin 0.7.1, refuse such a request
with HTTP `400` themselves (see **Who counts as another agent**); against this
package's 0.16.0 coordinator or the Node coordinator of plugin 0.7.0, the
client's check is the only guard.

**No release after the unavailable deny.** The client sends no release after
it, so a request that landed late leaves the session holding the file until
its turn ends normally or the coordinator reclaims the grant; **Client rules**
above says why.

**What it does not cover.** The limits under **What it does not close** above
apply, and:

- **A refused session that read the file is denied once more after the holder
  commits ([#514](https://github.com/Cohexa-ai/agent-coherence/issues/514)).**
  A session that read the file, was refused, and then saw the holder commit
  has a stale copy, so its next Read or Edit of the file is denied. Its next
  Read after that deny is admitted at the holder's version, and its edits are
  admitted after it (see
  [After a strict-mode stale deny](#after-a-strict-mode-stale-deny)). This
  package's coordinator from 0.16.1 and the Node coordinator from plugin 0.7.1 do this; on earlier coordinators the session stays
  denied on Read and Edit of that file for the rest of the session.
- **Shell writes still land
  ([#516](https://github.com/Cohexa-ai/agent-coherence/issues/516)).** A
  refused session can write the file with a shell command; the deny does not
  stop that.
- **A model can turn it off.** The setting is a file in the workspace, so a
  session that can write files there can remove it, and as easily drop the
  path from `.coherence/strict_mode.yaml`. The deny names neither (see
  [Who the coordinator can tell apart](security.md#who-the-coordinator-can-tell-apart)).
- **Claude Code sessions only.** An ordinary `pre-edit` from any other client,
  a session that runs the Node hook client of plugin 0.7.1 or earlier
  included, still displaces a hold a refusing session took, and an agent in
  another host is refused only through a client that opts in itself, such as a
  refuse-mode `CoherentVolume` or MCP server.
- **A subagent id outside the grammar denies every strict edit.** With the
  setting on, a subagent whose id is not 1 to 64 characters of
  `[A-Za-z0-9_-]` is denied each edit the client would opt in on.
- **A policy the client cannot read turns it off.** The client decides which
  files are strict from `.coherence/strict_mode.yaml` as it is on disk at each
  edit. If that file does not load, for example because it is not valid YAML,
  or the client cannot load its policy code, it counts no file as strict, so
  it opts in for none and prints nothing; the edit goes ahead as with the
  setting off. The Node hook client does the same, including while a session
  start after a plugin upgrade reinstalls its packages.
- **An edit the user rejects keeps the file.** The client takes the file for
  the session before Claude Code asks whether to allow the edit. A rejected
  edit or an interrupted turn sends no release, so the session keeps the file
  until it next completes a turn normally, or at the latest once it has held
  it for 30 minutes, and meanwhile other sessions' edits of the file are
  denied naming it.

## `stale-write-guard-fs` MCP server

The coherent-workspace guarantee for agents that speak
[Model Context Protocol](https://modelcontextprotocol.io) — Claude Code, Cursor,
or a custom runtime — with no Python integration. The server wraps
`CoherentVolume` and exposes coordinated file access over stdio:

```bash
pip install "agent-coherence[mcp]"
```

Register it with your MCP client (the exact file depends on the client):

```json
{
  "mcpServers": {
    "stale-write-guard-fs": {
      "command": "stale-write-guard-fs",
      "env": { "SWG_ROOT": "/path/to/shared/workspace" }
    }
  }
}
```

`SWG_ROOT` selects the workspace (defaulting to the server's working directory).
By default the whole workspace is guarded; narrow it with `SWG_MANAGED`, a
comma-separated glob list (for example `SWG_MANAGED=plans/**,memory/**`).
`SWG_ON_HELD=refuse` makes `swg_write` refuse a managed file another agent
holds instead of taking it (see **Refuse mode** below); unset, empty or
`displace` keeps the default.

| Tool | What it does |
|---|---|
| `swg_read` | Tracked read — registers the agent's view of the file. If the bytes on disk are not what the coordinator recorded, the read returns a `stale_view` deny with no version. Wait about a second and `swg_read` again, for up to about a minute, with no `swg_reacquire`, since a peer's commit may still be reaching disk. If it stays denied past that, call `swg_status`: while it shows the file, in any spelling that opens it or under the path a link leads to, `held_by` `another_agent`, or `held` is `null`, an edit of the file may be open, so do not write it, which would take it from that edit; wait about a minute and read again, and report it after 30 minutes. Otherwise the bytes on disk were never recorded (an out-of-band edit, a commit whose disk write failed, or a write whose commit did not reach the coordinator), and reading again does not clear it: `swg_reacquire` the path and `swg_write` what it returns, or your change merged into it, to record it. Two such reads are not denied: one within about 5 seconds of this session's own commit of the file, and one of a tracked file that is not managed. They return the bytes and the recorded version with `owner_generation` `null`, which `swg_gate` and `swg_effect_begin` refuse. When the path has a [handoff](#from-the-mcp-server) record, the result carries its `handoff` key. When the coordinator reports the registration of the record the version was read from, the result carries it as `registration`: pass it, with the version and `owner_generation`, in a `swg_effect_begin` basis |
| `swg_write` | Guarded write — a file that changed since this server last read or wrote it returns a typed `stale_view` deny with `recover: reacquire`, not a silent overwrite. Some writes are not checked: see **What `swg_write` checks** below. On a path this session handed off, a `handed_off` deny with `recover: stop_and_report`. In refuse mode, a path another agent holds gets an `other_holder` deny with `recover: wait_then_reacquire` and nothing is written, and a success carries `opted_in`. On this package's coordinator, in either mode, a path whose last compare-and-swap commit by another session has not reached disk yet gets a `commit_landing` deny with `recover: read_then_merge`, and nothing is written. The write keeps its write grant afterwards, until `swg_release`. Every answer is listed under **What `swg_write` answers** below |
| `swg_reacquire` | Recovery after a deny — clears the stale view + mandatory fresh read. It drops every hold this session has, the write grant on every path, not only this one. `swg_gate` then refuses every other file read before it, by any caller of the server, until that file is read again |
| `swg_release` | Gives back this session's write grant on one path and keeps every other hold, in either mode. Answers `released: true` when a grant went back and `released: false` when this session had none recorded there, with nothing sent; neither says the path is free. See **Giving a path back** below |
| `swg_write_cas` | Single-shot version-checked write for concurrent same-key contention. The ninth conflict in a row on one path answers `cas_exhausted`, and a file that cannot be read cleanly `view_wedged`: see **What `swg_write_cas` and `swg_read` answer** below. On a file outside `SWG_MANAGED` it does not see an edit made outside the server, and at version `0` it checks nothing. A win that completed or overtook a live handoff says which, in `handoff`; on a path this session handed off, the same `handed_off` deny as `swg_write`. A call that reaches the coordinator drops every hold this session has, as `swg_reacquire` does, and ends the reads `swg_gate` relies on in the same way |
| `swg_gate` | Effect fence — re-checks the `(version, owner_generation)` pair from your `swg_read` right before an irreversible external action (a webhook, a deploy, an opened PR), and denies if the value moved OR the grant it was read under was reclaimed OR a peer's write-claim preempted it (which moves neither comparand — the fence also re-checks that the grant still stands). It also denies, with `hold_cause` `content_claim_absent` and `retryable: false`, when the coordinator records no content for the file and your `swg_read` could not record it, for example because an edit of the file ended without a commit: only a commit records it then, and the deny's `next_step` says how to do that safely. A `swg_reacquire` or `swg_write_cas` by any caller of the server ends the other files' reads too. After any other deny, read every file the decision used again, not one at a time: see the two `stale_view` rows of `swg_gate` below |
| `swg_status` | Three-state coordination health: `on` / `off` / `unknown`, plus this session's `principal_claim`, its `session_agent_id` (the id another session names to hand it a path), the coordinator's two caller-principal counters, its `registry_schema_version` (the schema version of its store; `null` when the coordinator is unreachable, which `coordinator` `unknown` shows, or when its answer carries no such field, as a coordinator built before the field does), and each path's handoff record. `per_path` is `null`, not `{}`, when the coordinator's `/status` answer carries no list of tracked paths, as a [degraded](#when-the-registry-is-busy) answer does when its registry was busy; the text result then says `per_path=unavailable`. Retry shortly and do not read it as nothing tracked. With `coordinator` `unknown`, `per_path` is `{}` and says nothing about what is tracked. It also reports the server's mode as `on_held`, the paths this session holds for writing as `held`, and on each `per_path` entry someone holds for writing, `holder_agent_id` and `held_by`; see **Who holds a path** below. `guards_commit_landing` is `true` when the coordinator refuses a `swg_write` made while another session's compare-and-swap commit of the file is still reaching disk, `false` when it lets that write through, as the Claude Code plugin's coordinator does, and `null` when the server could not tell as it attached; never read `null` as `false`. The text result ends its second line with `guards_commit_landing=true`, `false` or `unknown` (for `null`) |
| `swg_transfer` | Hands this session's claim on one or more paths to another session, named by that session's `session_agent_id`; see [From the MCP server](#from-the-mcp-server) |
| `swg_accept` | As the successor, accepts a handoff without writing the path |
| `swg_decline` | As the successor, declines a handoff; the giver may write the path again |
| `swg_withdraw` | As the giver, withdraws a handoff, on the user's or host's explicit instruction only |
| `swg_effect_begin` | Records an effect's key before the agent fires it: `key`, `payload` (the exact text the effect will send, as text, which the server hashes) and `basis` (each input the decision read, as `swg_read` returned it: `path`, `version`, `owner_generation`, which a begin refuses when it is `null` or left out, and `registration`). Answers `key`, `state` and `durable`; any refusal is a typed deny. See **Effect tools** below |
| `swg_effect_settle` | Records the outcome the agent found: `key`, `settled_as` (`confirmed` or `rejected`) and `evidence` (the proof of the outcome, as text, which the server hashes). Answers `key` and `state`. While the workspace names a reconciler, it stays listed and every call is refused `effect_reconciler_only` |
| `POST /hooks/effect-fence` | **Not a tool. It is the HTTP sibling of `swg_gate`.** The coordinator answers the fence question for any client that can make an HTTP request, with no MCP and no Python in the loop. It never reads the file. It compares the content hash you send with the coordinator's record, so a change made outside the coordinator since your read still gets `proceed`. To catch it, hash the file again just before the call and compare that hash with the one you read. See [Effect fence over HTTP](#effect-fence-over-http) |

Denials are machine-readable: an agent parses the typed payload (for example
`reason: stale_view`, `recover: reacquire`) and self-heals instead of retrying
blindly. The server validates every file URI — path traversal and any access to
a coordinator state directory, named in any letter case at any depth or reached
through a symbolic link, and a file that is another name (a hard link) for a
state file, are rejected with `invalid_path` — and fails closed on IO
errors. The volume then applies the same `.coherence` rule to the path it
resolves itself and opens that path without following a link. Every path tool
but `swg_effect_begin` answers the volume's refusal as `invalid_path` too, with
a detail that names neither the path nor the workspace root;
`swg_effect_begin` answers a basis member the volume refuses as
`effect_input_invalid` with `input: basis` (see
[Coordinator state through a `CoherentVolume`](security.md#coordinator-state-through-a-coherentvolume)).
Strict-mode, managed-path scoped.

**`swg_gate` is a verdict, not a record.** It answers whether the action may go
ahead and records nothing about the action or its outcome: a `proceed` carries
the decision, the path and the two comparands it checked, and nothing else, and
the tool takes no key or digest to record an outcome under. So once `swg_gate`
answers `proceed`, a timeout or failure in the action you dispatch leaves its
outcome unknown, and a later `proceed` for the same read is not evidence that
the action did not happen. Asking `swg_gate` again cannot tell you; an outcome
you need to know after a timeout belongs in an
[effect-outcome record](#effect-outcome-record), which the effect tools below
keep.

**Effect tools: `swg_effect_begin` and `swg_effect_settle`.** They keep an
[effect-outcome record](#effect-outcome-record) for an action the agent
dispatches: begin before it, settle once its outcome is known. Both are listed
on every server, whether or not the workspace names a reconciler. The server
hashes `payload` and `evidence` as UTF-8 and sends only their SHA-256, so the
agent never computes a digest; it never stores, sends or logs either text.
Send the same `payload` text each time for one effect, and pass that text on
with the key: another text is another digest. A text holding a lone surrogate has no UTF-8 form and is refused
`effect_input_invalid`. The key names this one effect, with the date or
release it is for if the effect recurs, never the agent or the attempt, so
that every agent given the same step uses the same key. Every retry starts
from that key too: pass it on with the step. Only once the effect's latest key
is settled `rejected` does a retry take a new one: the effect's first key plus
`/2` for the first retry, and `/3` in its place for the next (see [The owner
must outlive the caller's
process](#the-owner-must-outlive-the-callers-process)). A begin or settle that
gets no answer at all, as when the host's timeout ends the call, is sent again
unchanged, once, never under another key; if that gets no answer either,
report the key. The owner of a key is the server's session, which ends with
the server, so a key the server began and did not settle before it stopped is
settled only by a named reconciler (see [Naming a
reconciler](#naming-a-reconciler)). Every agent that calls one server's effect
tools, a subagent included, shares that owner, and the record cannot tell them
apart: run one server for each agent that begins keys while another does. The
caller whose begin was admitted holds the key and settles it. When
another caller of the server may hold a key, or the agent cannot tell, it
reports the key rather than settle it (see [Settling a key
`rejected`](#settling-a-key-rejected)).

`basis` takes 1 to 64 inputs, each file once, each with the version and
`owner_generation` one `swg_read` returned. An agent whose decision read nothing calls `swg_read` on the managed
file the step depends on and passes that. When there is none, it reports that
and asks which managed file to pass, since an empty basis is refused. A file
that reads at version `0` is not managed: no begin accepts it and no
`swg_gate` confirms it, so the agent reports it, and leaves it out of both only
if its user or host says to.

A begin the coordinator admits answers `key`, `state` (`unknown`) and
`durable`, and never `ok`: fire only after such an answer, and only when
`durable` is `true`. On `durable` `false` do not fire: the record would not
survive a coordinator restart, so a store that admits the key may have lost an
earlier attempt under it. Look for the effect at its target first, whatever key
it went under: settle `confirmed` if it is there and was applied, `rejected`
only if the target shows it did not happen and cannot still happen (see
[Settling a key `rejected`](#settling-a-key-rejected)), and when you cannot tell,
leave the key `unknown` and report it to your user or host. After a `rejected`
settle, stop: tell them that the effect was not fired and that this
coordinator's store does not keep effect records across a restart. Begin the
effect again only when they say the store is fixed, and then from its first
key: the fixed store may have lost these records, and only
`effect_key_rejected`, or a refusal's own `next_step`, moves a begin on to the
next retry key. When you could
not tell, do not begin it again, on a fixed store either, until they say that
it did not happen and cannot still happen. Even an admitted begin with
`durable` `true` is not fired when you already fired the effect under that key
or sent a settle for it, since its record was lost (a `rejected` one sent after
`durable` `false` no longer counts once they say that the store is fixed), nor
in three more cases: it is a retry key, and you do not know that the key before it was settled
`rejected`; you fired the effect before, for the same date or release if it
recurs, under another key or with no key, and have neither found nor been told
that it did not happen and cannot still happen; or an earlier begin of it
answered `durable` `false` and you still cannot tell whether it happened.
Report the keys instead. Fire on no other answer, whether or not it says so. A
begin refused because of the key's record, or because an input moved or has no
`owner_generation`, carries `key`, `state` when the key has a record, and on
`effect_basis_stale` the `stale_members` as passed; any other deny may carry
none of these. Every deny carries a `next_step`. When a begin or settle meets a refusal the other tools
share (`coordinator_unavailable`, `internal_error`, a caller-principal refusal,
or `invalid_path` for a basis path, whose `detail` names the path), that step
first says not to fire the effect. A settle answers `key` and the settled `state`. A basis path that is a
link inside the workspace names the file it links to, the one `swg_read` reads
through it, and `stale_members` still lists the path as you passed it.

| `reason` | `recover` | What it means |
|---|---|---|
| `effect_outcome_unknown` | `reconcile` | an earlier begin of this key may have fired it. Do not fire, do not begin the key again until you are told that it is settled, and do not change the key: find out from the outside system, then settle it, `rejected` only when it did not happen and cannot still happen (another caller of this server, or another attempt of the same session, may hold the key and be firing it; see [Settling a key `rejected`](#settling-a-key-rejected)); when another caller of this server may hold the key, a reconciler is named, or you cannot tell, report the key instead |
| `effect_already_confirmed` | `effect_done` | the effect happened; treat the step as done |
| `effect_key_rejected` | `new_key` | the effect did not happen under this key, which stays spent. If you fired it and have not found, or been told by your user or host, that it did not happen and cannot still happen (a timeout is not proof), the record may be wrong: do not fire it again under any key, and report the key. Otherwise begin it again under its next retry key: the effect's first key plus `/2` for the first retry, then `/3` (see [The owner must outlive the caller's process](#the-owner-must-outlive-the-callers-process)). Report a retry key that would be over 255 bytes, never shorten it |
| `effect_payload_mismatch` | `check_key` | the key is settled, with the `state` the deny carries, and was begun with another payload, for another effect or for this one in other words. Other words alone do not make it another effect. If the `state` is `rejected`, and you have the exact payload the key was begun with, for this same effect and this same date or release, begin the key again with that payload, once, and follow that answer unless it is this deny again. That resend only finds the key's record: a retry key takes the payload the agent decides on now, from inputs it has just read. Otherwise a repeat of that step must not fire under any key: with `confirmed` it is done, and with `rejected` stop and report the key. Report it too when you cannot tell whether it is a repeat: two effects given one key by mistake answer the same, and a retry key begun for one of them is then lost to the other. Only once your user or host says that the rejected record is of this same effect, and that it did not happen and cannot still happen, begin it under its next retry key: the effect's first key plus `/2` for the first retry, then `/3`. Report a retry key that would be over 255 bytes, never shorten it. Only an effect that is not a repeat takes a new key |
| `effect_basis_stale` | `reread_and_decide` | an input moved since the read, or was passed with `owner_generation` `null` or left out, or without the `registration` its read returned. Nothing was recorded and the key is still unused. `swg_read` each path `stale_members` lists, decide again and begin again with what that read returned, its `registration` included, never with a number from an earlier read. When a read returns `owner_generation` `null`, as one of a managed file can after a peer's commit, which reading again does not clear, call `swg_reacquire` on that path, then `swg_read` every input. If it stays `null` after two more tries, or the file was deleted, do not fire, and report the key and the path. When a begin of the key is refused this way a fourth time, stop too, and report the key and the inputs that keep moving. A tracked file outside `SWG_MANAGED` that was edited outside the coordinator stays `null` until its content is committed through the coordinator or the edit is undone |
| `effect_not_found` | `check_key` | no record under this key. If it is not the key the begin admitted, settle with that key. If it is, the record was lost (a begin that answered `durable: false`, across a restart or crash of the coordinator or its store, or a store deleted or restored from an older copy), and the effect may already have fired: do not fire it again, do not begin the key again or under a new key, and report the key. Only when that begin answered `durable: false`, and you found, or were told, that the effect did not happen and cannot still happen, begin it again from its first key once your user or host says the store is fixed |
| `effect_not_owner` | `stop_and_report` | another session began the key; a restarted server is another session than the one that began its keys. With `state` `confirmed` or `rejected` the key is settled already: if that is not the outcome you sent, do not fire its effect, and report the key and both outcomes. With `unknown`, do not settle it from here or fire its effect under any key until you are told that it is settled, and then only as a new begin of the key answers: report the key, whether you fired it and what you know of its outcome. When the server that began it has stopped, only a named reconciler settles it, so say that too |
| `effect_reconciler_only` | `stop_and_report` | the workspace names a reconciler, which settles every key: do not fire the effect under any key, report the key, begin it again only once you are told that it is settled, and then fire only as that begin answers |
| `effect_already_settled` | `check_state` | the key is settled, with the `state` the deny carries: if it is not the outcome you sent, do not settle again, and report the key |
| `effect_input_invalid` | `fix_input` | `input` names the input outside its bounds; the deny never repeats its value. Nothing was recorded: fix it and send the call again. When no `swg_read` returned the version `0` you sent, read the path, decide again from what it returns, and begin again with that. An input that `swg_read` returned at version `0` is not managed: do not change its version or leave it out, but report it. For a settle, do not fire the effect again, and send `settled_as` as exactly `confirmed` or `rejected`. When it names `key` and that key is a retry key or one you were given, report it and do not shorten it: the shorter key is another key, so its begin is admitted |
| `effect_record_unsupported` | `stop_and_report` | the coordinator keeps no effect records, as the Node coordinator does |
| `commit_unconfirmed` | `begin_again` | the begin or settle may have landed. Do not fire; call `swg_effect_begin` again with the same key, payload and basis. After a lost begin, follow that answer's own row: an `effect_outcome_unknown` answer is the key's record, not this attempt's, so it never means the effect did not fire. After a lost settle, these rules come before that answer's own row. A deny that carries `state` `confirmed` or `rejected` means a settle landed: compare that state with the outcome you sent. If they match, the outcome is recorded. If they differ, do not settle again, do not fire under any key, and report the key and both outcomes. `effect_outcome_unknown` means no settle has landed yet: settle again with the outcome you sent, but report the key instead when that outcome is `rejected` and another caller of this server may hold the key. A begin that is admitted, or refused `effect_basis_stale`, means the key's record was lost: whichever outcome you sent, do not fire it again or begin the key again or under a new key; settle an admitted key with the outcome you know, and report the key. One rule comes before these, for a `rejected` outcome you sent that is recorded, or whose key's record was lost, when the begin before your settle answered `durable: false`: begin no key, a retry key included, until your user or host says the store is fixed, and then begin the first key. A second `commit_unconfirmed` stops: report the key. The only retryable effect deny |

**Refuse mode: `SWG_ON_HELD=refuse`.** By default `swg_write` takes a file from
whoever holds it, and the holder finds out at its next write. Start the server
with `SWG_ON_HELD=refuse` and its volume is built with `on_held="refuse"` (see
[Refusing a file another agent holds](#refusing-a-file-another-agent-holds)): a
`swg_write` of a managed path that another agent holds is refused with
`reason: other_holder`, nothing is written, and the holder keeps the file. It
is opt-in, and the value is matched exactly: unset, empty or `displace` keeps
the default, and such a server sends exactly the requests it sent before. Any
other value, `Refuse` included, stops the server before anything starts, with
one line on stderr naming the accepted values and exit code `2`. `swg_status`
reports the mode as `on_held`. A hold is honoured only among opted-in writers,
such as other refuse-mode servers and refuse-mode volumes: the Claude Code
hooks by default (see
[Refusing a held strict file in Claude Code sessions](#refusing-a-held-strict-file-in-claude-code-sessions)),
displace-mode servers and older volumes take the file anyway, and the
holder then meets `stale_view` at its next `swg_write`. A hold is not a lock.
A write of a path outside `SWG_MANAGED` asks nothing and takes the file; on a
refuse-mode server every successful `swg_write` carries `opted_in`, `true` when
the write asked first and `false` for such a path.

Refuse mode needs a coordinator that refuses: this package's after 0.15.0, or
the Claude Code plugin's Node coordinator after 0.6.0, whose policy files must
list the server's globs (see
[A volume on the Node coordinator](#a-volume-on-the-node-coordinator)). When
the workspace's coordinator does not advertise `pre_edit_if_unheld`, or the
volume cannot rely on the fold profile it advertises, the server refuses to
start rather than fall back to displace mode, which would leave you believing
holds are honoured. After any `INFO` lines its start-up logged, stderr carries
one line: `stale-write-guard-fs: refusing to start with SWG_ON_HELD=refuse:`,
the volume's reason, and the fix (run a coordinator that can refuse, or unset
`SWG_ON_HELD`). The server exits `2` before it serves, with no traceback and
nothing on stdout.

**What `swg_write` checks.** The `stale_view` check compares the file with what
this server process last read or wrote, for all the agents that call it
together. So a write is not refused for a change another caller of the same
server made, and may not be for one that caller has reacquired since. Two
callers that write one managed file use `swg_write_cas`, which refuses the
second. Right before you `swg_write` an existing file, `swg_read` or
`swg_reacquire` it and build the content from what that returns, never from an
older read. The write can erase another writer's change with no `stale_view`
when:

- this server has not read or written the file since it started. A read with
  the agent's own file tools does not count, nor does a read made before the
  server restarted, or a `swg_read` that answered `file_not_found`;
- the file is not managed: it is outside `SWG_MANAGED`, so `swg_status` does
  not list it as `enforced`;
- the file was deleted since the read.

The other refusals below still apply to such a write. `swg_write_cas` asks for
the version a read returned, so on a managed file it refuses content built from
an older one with `version_mismatch`. It answers `file_not_found` for a file
that does not exist, so `swg_write` is the only call that creates one.

**What `swg_write` answers.** Every refusal carries `reason`, `recover`,
`retryable` and the `detail`, the volume's or coordinator's own text,
unchanged; most also carry a `next_step`, which is the procedure to follow.
`retryable: true` means only that sending the identical call again at once is
safe, not that it is the next step. Rows marked refuse mode come only from a
server started with `SWG_ON_HELD=refuse`.

| `reason` | `recover`, `retryable` | When | What `next_step` says |
|---|---|---|---|
| `stale_view` | `reacquire`, `true` | the file changed since this session last read or wrote it: another agent's commit or an edit made outside the server | `swg_reacquire` the path, rebuild from the bytes it returns, and `swg_write` that; never send the old content again, and do not re-read the file with your own file tools instead |
| `other_holder` | `wait_then_reacquire`, `false` | refuse mode: another agent holds the path, named in `holder_agent_id`; nothing was written and nothing changed hands | the wait in **Waiting for another agent's hold** below; never send the same write again as it is |
| `commit_landing` | `read_then_merge`, `false` | on this package's coordinator, in either mode: another session's compare-and-swap commit of the path is recorded, but its bytes have not reached disk yet; nothing was written and no write grant was taken | do not send the write again, and do not write the file with your own file tools, a shell or another server. Wait about a second, then `swg_read` the path; no `swg_reacquire` is needed. While it answers `stale_view`, wait about a second before each new `swg_read`. Once it returns content, merge your change into it and `swg_write_cas` at the version that same `swg_read` returned, never one from anywhere else; `swg_write_cas` drops every hold this session has. If `swg_read` still answers `stale_view` after about a minute, call `swg_status`. While it shows the file, in any spelling that opens it or under the path a link leads to, `held_by` `another_agent`, or `held` is `null`, an edit of the file may be open: do not write it, which would take it from that edit, but wait about a minute and `swg_read` again, and report it after 30 minutes. Otherwise the bytes on disk were never recorded: `swg_reacquire`, merge your change into what it returns and `swg_write` that once. The committing session can be this server's previous run, if it restarted within the last minute |
| `coordinator_failed` | `reacquire`, `false` | refuse mode: an earlier attempt of this session still holds the path, because its release was not confirmed | no other agent holds it, so do not wait: `swg_reacquire` the path, which sends that release again, rebuild from its bytes, and `swg_write` once |
| `coordinator_failed` | `stop_and_report`, `false` | the coordinator failed while answering the grant request: an HTTP `5xx`, the `503` of a drain, or, in refuse mode on this package's coordinator, `unavailable` (it could not decide in time) | the same call once more after a few seconds; if it fails the same way, stop and report that the coordinator is failing |
| `coordinator_unavailable` | `stop_and_report`, `false` | refuse mode: the coordinator answered the grant request with neither an admit nor a refusal; nothing was written | the coordinator is running, so no restart: the same `swg_write` once more after a few seconds, then stop and report |
| `coordinator_unavailable` | `stop_and_report`, `false` | no usable answer: the coordinator is gone or wedged | stop; settle the keys and ask `swg_status` as **A coordinator that stops answering** below says; report that the server must be restarted or, when that status shows the coordinator was only slow, that no restart is needed, and then `swg_release` the path last; if the detail says this write's bytes are on disk, then once the server is back, `swg_reacquire` the path and compare its bytes with the ones the write sent: rebuild from them if they differ, since another agent has written the path, and `swg_write` them if they match, which records them; on a refuse-mode server, how long the restarted server can be refused by this one's grants (see **A coordinator that stops answering** below) |
| `coordinator_unavailable` | `retry_later`, `false` | the server's volume never attached | none |
| `commit_unconfirmed` | `write_again`, `false` | the commit got no answer, an HTTP `5xx` or the coordinator's failure envelope after the bytes reached disk, so they may be unrecorded | `swg_write` the path once more, with the same content or a change built from it, which records it either way; reading first does not help. If that fails the same way, stop and report |
| `commit_preempted` | `reacquire_and_reconcile`, `false` | the write lost its grant before its commit was recorded: its bytes replaced the file unrecorded, and another agent may have written the file just before or since | do not send the write again yet. `swg_reacquire` the path, which drops every hold, and look for your change in what it returns. If it is not there, merge it in and `swg_write` that. If it is there, even beside newer changes, report that another agent's change to the path at about that time may be lost, since no tool returns it, then `swg_write` what `swg_reacquire` returned once, which records it. If `commit_preempted` keeps coming back, stop and report. The result also carries the generation pair below |
| `epoch_stale`, `epoch_required` | `reacquire_and_reconcile`, `false` | the write's bytes replaced the file, and the coordinator refused to record them over its [epoch](#the-number-a-commit-names). A coordinator on the server's own machine asks for none, so the shipped server does not meet this | as for `commit_preempted`. If a `swg_read` in those steps returns content without your change, merge your change into it and `swg_write_cas` at the version that read returned; content that has your change may be your own unrecorded bytes, so go on with the steps |
| `cas_unissuable` | `stop`, `false` | the same, over an epoch the store has no record of giving out | do not write the path again by any route; report that another agent's change may have been replaced |
| `link_out_of_managed` | `stop_and_report`, `false` | refuse mode: the path goes through a link whose name is managed to a file outside the managed globs; nothing was sent or written | stop, and do not write that file by any other route: not by its own path, not through another server, not with your own file tools or a shell. Report the link |
| `handed_off` | `stop_and_report`, `false` | this session handed the path off | stop and report; see [From the MCP server](#from-the-mcp-server) |
| `internal_error` | `none`, `false` | any other failure, such as an HTTP `4xx` or a watchdog-degraded answer | stop; `swg_release` the path first (`swg_reacquire` it instead if the release answers `release_unconfirmed` twice), then report the detail |

Each answer after which this write may have left a write grant standing (the
`stale_view`, both `coordinator_failed` rows, the answered
`coordinator_unavailable` row and `commit_unconfirmed`) ends by telling the
agent that, if it stops there, it should `swg_release` the path first. Where a
`detail` names a library call, the `next_step` names the tool that makes it:
`swg_release` for `release()`, `swg_reacquire` for `reacquire()`. The
caller-principal refusals and `invalid_path` answer as they do for every tool,
and `io_error` is under **What `swg_write_cas` and `swg_read` answer** below.
Every row not marked refuse mode, `swg_release`, and the
`swg_status` keys below apply on a displace-mode server too.

**Waiting for another agent's hold.** The server never waits by itself; the
`other_holder` step gives the agent the wait, in order:

1. Before waiting, `swg_release` every path `swg_status` lists in `held`,
   including any an earlier attempt of this session holds, and `swg_reacquire`
   the path instead when a release answers `release_unconfirmed` twice or
   `held` is `null` because `swg_status` cannot tell who holds each path. Two agents that
   keep their holds while each waits for the other wait 30 minutes and then
   overwrite each other's work.
2. Poll `swg_status`, which changes nothing, and not `swg_write`, whose refusal
   keeps the waiter's other holds alive. Wait at least 4 seconds before each
   poll and double the wait each time up to 60 seconds, with jitter, until
   `swg_status`, with `held` not `null`, no longer shows the file the refusal's
   `detail` names, in any spelling, `held_by: another_agent`, or 30 minutes have
   passed.
3. Then `swg_reacquire` the path, rebuild from the bytes it returns, and
   `swg_write` once. On `other_holder` again, go back to step 2.

A live holder can keep a path for up to 30 minutes, and the next holder starts
a new clock. A holder that stopped clears in about 10 minutes on this
package's coordinator, and in up to 30 minutes on the Claude Code plugin's,
which takes back a grant that old only when an opted-in write asks for the
path. The holder may be the agent itself: its own Claude Code hooks session, if
it edited the file with its own file tools this turn, which lets go when the
turn ends, or this server's previous run, if the server restarted in the last
30 minutes. When the agent's own bound on the wait runs out, it stops and
reports that another agent holds the path.

**Giving a path back: `swg_release`.** `swg_write` takes a write grant on the
path it writes and keeps it after the write, in either mode, so other opted-in
agents that write the path wait until it comes back, for up to 30 minutes.
`swg_release(path)` gives back this session's write grant on that one path,
under every attempt of this session that took one, and keeps every other hold;
`swg_reacquire` and `swg_write_cas`, of any path, drop every hold, and so does
the server's normal exit. It answers `{ok: true, path, released}`:

- `released: true`: this session gave a grant back. It does not mean the path
  is free, since another agent may hold it, and on a path the coordinator does
  not track the grant was never held there. The session keeps a read at the
  version it held, so its next `swg_write` of the path needs no
  `swg_reacquire` unless the file changed since. A path an earlier attempt of
  this session holds (`held_by: earlier_attempt`) is released the same way, on
  both coordinators.
- `released: false`: this session had no write grant recorded on the path, and
  nothing was sent, as on a repeat. A path this session handed off answers it
  too, and its handoff record is unchanged.

A release the coordinator did not confirm (no answer, an HTTP `5xx` or `4xx`,
the failure envelope, a degraded answer, the grant reported still held, or a
redirect the client refuses to follow)
answers `reason: release_unconfirmed`, `recover: release_again`,
`retryable: true`: sending it again is safe, at most twice more. If it still
is not confirmed, the agent reports that this session's write grant on the
path may still stand; `swg_reacquire` drops every hold, that one included. The
answer never names a restart. A server whose volume never attached answers
`coordinator_unavailable` with `recover: retry_later`, as every tool does.

**Who holds a path.** Each `swg_status` `per_path` entry that someone holds
for writing carries `holder_agent_id`, the holder's attempt id in the 32-hex
spelling an `other_holder` refusal names it by, on both coordinators, and
`held_by`: `this_attempt`, `earlier_attempt` (an earlier attempt of this
session whose grant still stands, which this session releases) or
`another_agent`. An entry nobody holds carries neither key. Holder ids are per
attempt, so they never equal `session_agent_id`: tell your own holds by
`held_by`, never by comparing ids. Every caller of one server process is one
agent to the coordinator, so `this_attempt` can be another caller sharing this
server. `held` lists, sorted, the paths this session holds, either attempt. It
is `null`, never `[]`, when the coordinator cannot say who holds each path (an
answer with no sessions list or a row the server cannot read, a degraded
answer, or an unreachable coordinator), and `null` never means nothing is
held. For clients that show only text, the text result's second line gives
`on_held` and `held` (or `held=unavailable`), and one line follows for each
path another agent or an earlier attempt holds, with its `held_by` and
`holder_agent_id`.

**A refused commit carries the generation pair.** When `swg_write`'s commit is
refused after its bytes reached disk (`reason: commit_preempted`,
`recover: reacquire_and_reconcile`, `retryable: false`), `structuredContent`
also carries `captured_generation` and `owner_generation`, the
[generation pair](#reading-a-commit-refusals-generation-pair) of the
coordinator's refusal: `0` and `1` after a sweep reclaim, for example. They
are diagnostic. `reason`, `recover` and `retryable` are unchanged, and the
recovery is the `next_step`, never the pair. Both keys are absent, never `null`,
when the refusal carried no pair: the coordinator recorded no claim for the
write, or predates the keys (through 0.15.0). Over HTTP only
`commit_preempted` carries them. `swg_write_cas`'s conflict results would
carry them the same way, but each `swg_write_cas` commits from a fresh attempt
whose read records no claim, so its results never do. These two keys are not
the `owner_generation` that `swg_read` returns for `swg_gate` and
`swg_effect_begin`: a `null` there means the coordinator did not confirm the
grant for that read. The bytes read may not be the content of the version
returned, or a peer's commit may have left this session's view invalid, which
reading again does not clear and `swg_reacquire` does. A `swg_reacquire` does
not clear it in four cases: a file at version `0`, which is not managed; a
tracked file outside `SWG_MANAGED` that was edited outside the coordinator,
until its content is committed through the coordinator or the edit is undone;
every file on a Python coordinator from before v0.17.0, which does not say
whether it records the file's content, until that coordinator is restarted on
the installed version; and every file on the Claude Code plugin's Node
coordinator, which reports no generations.

**What `swg_write_cas` and `swg_read` answer.** These answers, and the
`io_error` and `internal_error` of the other tools, each carry a `next_step`:

| `reason`, `recover` | From | What `next_step` says |
|---|---|---|
| `stale_view`, `reacquire` | `swg_read` | no content was returned. Do not write the path yet, and do not `swg_reacquire` yet, which drops every hold. Wait about a second and `swg_read` again, for up to about a minute. If it is still refused then, call `swg_status`. While it shows the file, in any spelling that opens it or under the path a link leads to, `held_by` `another_agent`, or `held` is `null`, which means it cannot tell, an edit of the file may be open: do not write the file, which would take it from that edit. Wait about a minute and `swg_read` again, and after 30 minutes of that, stop and report it. The holder may be the agent's own Claude Code session, if it edited the file with its own file tools this turn: that one lets go when the turn ends, so report it instead of waiting. Once no other agent holds the file, or the user or host says that edit is over, `swg_reacquire`, `swg_write` what it returns, or your change merged into it, and `swg_read` again |
| `stale_view`, `reacquire` | `swg_gate` | for every `hold_cause` but the next row's: do not take the external action, and do not start with `swg_reacquire`. `swg_read` every file the decision used, not only this one. Only if a read returns `owner_generation` `null`, `swg_reacquire` once, then read every file again: a `swg_reacquire` or `swg_write_cas` ends the other files' reads, for every caller of the server, so read every file again after either one; files recovered one at a time and gated afterwards never all pass, and two callers that each reacquire first can refuse each other for ever. Decide again, and gate each file with what its last read returned. After a fourth round refused with this step, or when no file is at the path any more, stop and report. An effect key begun for the action with `durable` `true` and not fired is settled `rejected` when the agent stops, decides not to act or would now send another payload, unless another caller of the server may hold it. Nothing is then fired under that key: to act after all, the agent begins its next retry key once that settle answers `rejected`. This holds for every refusal of `swg_gate` |
| `stale_view`, `reacquire`, with `hold_cause` `content_claim_absent` | `swg_gate` | do not take the external action: the coordinator records no content for the file, your `swg_read` could not record it, and reading it again or a `swg_reacquire` alone does not change that. When `swg_gate` refused other files too, follow this row before theirs: it ends by reading every file again. Call `swg_status` first. If it shows the file, in any spelling that opens it or under the path a link leads to, `held_by` `another_agent`, an edit of it is open and its commit records the content: do not write the file, which would take it from that edit; wait about a minute, `swg_reacquire`, read and gate again, and report it if the hold is still there after 30 minutes. When `held` is `null`, `swg_status` cannot tell who holds the file: treat it as held. If no other agent holds it: `swg_reacquire`, check that what it returns is what the file should hold, `swg_write` exactly that once and `swg_release` the path, then `swg_read` every file decided from, decide again and gate each file again, and act only when every one answers `proceed`. If the read of this file is still refused after about a minute, start again from the `swg_status`. If the read of another file is, look that file up in `swg_status` the same way: while another agent holds it, or `held` is `null`, do not write it, but wait about a minute and read it again, and report it after 30 minutes. Once no other agent holds it, `swg_reacquire` that file, `swg_write` what it returns, or your change merged into it, and `swg_read` every file again. When no file is at a path any more, do not take the action, and report it. If the content is wrong, if you cannot tell, if you may not write the file, or if you cannot send its whole content back unchanged, stop and report it. An effect key begun for the action and not fired is settled as in the row above |
| `view_wedged`, `wait_or_escalate` | `swg_write_cas` | nothing was written: the bytes on disk are not the content recorded for the path. Wait and `swg_read` as above; once it returns content, merge into that and `swg_write_cas` at its version. If the read is still refused after about a minute, look at `swg_status` and wait for another agent's open edit as in the `swg_read` row. Once no other agent holds the file, `swg_reacquire`, merge into what it returns and `swg_write` that once. If `view_wedged` comes back, start again from the `swg_read`, and report the path if it keeps coming back |
| `other_holder`, `wait_and_retry` | `swg_write_cas` | another agent holds the path, for up to 30 minutes. Do not resend every few seconds, since each refusal counts toward `cas_exhausted`. Poll `swg_status`, which does not count, waiting longer each time, until no other agent holds the path, then send the call again; after 30 minutes, stop and report |
| `io_error`, `none` | `swg_read` | nothing was read. Do not write the path by any route, since nothing may refuse that write; read it again once the error is fixed |
| `io_error`, `none` | `swg_gate` | do not take the external action; call `swg_gate` again before acting once the error is fixed |
| `io_error`, `none` | `swg_write` | the file was not changed. Once the error is fixed, `swg_read` the path, build the content from what it returns and `swg_write` that; for a file you were creating, send the same write again if the read answers `file_not_found` |
| `io_error`, `none` | `swg_reacquire` | every hold is dropped. Do not write the path until a `swg_reacquire` of it succeeds, or answers `file_not_found` because the file was removed: a write made before that may not be refused, and can erase another agent's change |
| `io_error`, `none` | `swg_write_cas` | the commit may be recorded although its bytes are not on disk, and every hold is dropped: the recovery is the one `swg_write_cas` gives for `commit_unconfirmed` (see **A coordinator that stops answering** below), with a `swg_reacquire` before the content is written again: if it returns anything but the content the change was based on, merge the change into that and write the result instead |
| `cas_exhausted`, `stop` | `swg_write_cas` | nothing was written. This was the ninth conflict in a row on the path, `other_holder` included: other agents keep committing or holding it, or the `expected_version` sent is not one a `swg_read` returned. Do not send it again or write the path by any other route, `swg_write` included. If you are told to go on, start from a new `swg_read` |
| `internal_error`, `none` | any tool but `swg_write`, whose own row is above | send a `swg_read` once more after a few seconds. For any other call, nothing confirms what it did unless the detail says that nothing ran: do not send it again, write the path by another route, or take an external action that depended on it, until your user or host says to go on |

**A session the coordinator refuses.** The server claims a
[caller principal](#caller-principal) for its session at start. When a later
request is refused for it and claiming again with the same nonce cannot cure
that — the session is bound under another nonce, or the claim hands back the
principal that was just refused — the tool call answers `reason:
caller_principal_absent`, `caller_principal_foreign` or
`caller_principal_claimed` with `recover: restart_session` and
`retryable: false`, and so does every `swg_write` and effect call after it,
except that a refuse-mode `swg_write` of a session that holds no principal can
answer `internal_error` instead.
When the session holds a principal the coordinator refuses, `swg_read` and
`swg_gate` answer it too; a session that holds none can still read and gate. No
tool call in that server session can regain coordination, and a
new server session claims its own principal. The `next_step` tells the agent to
stop, and to report that the server must be restarted and which effect keys it
began and has not settled: neither this session nor the restarted one can
settle them, only a [named reconciler](#naming-a-reconciler). A write whose
bytes the refusal says are on disk is built again from a `swg_reacquire` once
the server is back, and written even when the change is already in them, which
records them. The server's
write grants stay too, until the coordinator takes them back, since it refuses
this session's releases, the ones at its exit included. `swg_status` says so ahead of time
as `principal_claim: refused`. When instead that claim is answered without
binding (a redirect, an HTTP error status, or an answer that leaves the claim
unconfirmed), the refusal is not yet settled: the tool call answers the same
`reason` with `recover: wait_and_retry` and `retryable: true`, the next tool
call claims again with the same nonce by itself before it runs — and may just
succeed — and `swg_status` reads `principal_claim: unconfirmed` until it does.
When that claim gets no answer at all, the tool call answers as it does for a
coordinator that stops answering (next paragraph), with
`recover: stop_and_report`. The other values are `bound`, `unsupported` (the coordinator
issues no principals) and `not_attempted`. `swg_status` also forwards the
coordinator's `caller_principal_absent_total` and
`caller_principal_refused_total`, `null` rather than `0` when the coordinator
is unreachable or does not report them. It forwards the coordinator's
`registry_schema_version` under the same rule: `null` when the coordinator is
unreachable or its answer carries no such field.

**A coordinator that stops answering.** When the server's volume gets no
usable answer from its coordinator, the tool call answers `reason:
coordinator_unavailable` with `recover: stop_and_report` and
`retryable: false`, and a `next_step` that tells the agent to stop, not to
write the managed files by any other route, and to report that the server must
be restarted. Before that report, unless the refused call was itself a
`swg_effect_settle`, the agent settles once each effect key it began whose
outcome it knows and that no other caller of the server may hold: a coordinator
that was only slow still records it. Then, whatever those settles answer and
with no key to settle too, it calls `swg_status`: when that answers
`coordinator` `on` and a `per_path` that is not `null`, the coordinator was only
slow and no restart is needed for it, which the agent reports instead. A
`swg_effect_settle` that was itself refused this way is then sent once more;
after a `swg_write` the agent also calls `swg_release` on the path last, since
the write may have taken its write grant.
Nothing is fired under a key settled after a begin that answered `durable`
`true`. The restarted server cannot settle the keys the old one began, so the report names each key left unsettled,
whether the agent fired it and what it knows of the outcome; after the restart
only a [named reconciler](#naming-a-reconciler) settles it. Its effect is not
fired under any key until the agent is told that it is settled, that the store
is fixed (for a begin that answered `durable` `false`), or that the coordinator
has no record of the key (for a begin that was never admitted), and then only as
a new begin of the key answers.
`swg_write`'s step adds that, for a write whose bytes are on
disk, the agent `swg_reacquire`s the path once the server is back and writes
those bytes again only if the file still holds them, rebuilding from what it
returns otherwise: the restarted server has no record of what the agent read, so
a write without that check could land over another agent's later commit. It
also says that a write grant this server holds stays until the coordinator takes it back: `swg_release` cannot reach a
coordinator that is gone, and a restarted server cannot release this one's
grants. On a refuse-mode server it also says that the restarted server's writes
to paths this one held can be refused `other_holder` until then: for about 10
minutes on this package's coordinator, which sweeps a grant whose holder went
quiet, and up to 30 minutes on the Claude Code plugin's, which takes back a
30-minute-old grant when an opted-in write asks for it. A refuse-mode
`swg_write` whose grant request the coordinator answered with neither an admit
nor a refusal answers the same `reason` and `recover` with another step: the
coordinator is running, so it names one more try and no restart.
While that coordinator stays down, every later call that reads, writes, gates,
reacquires, or begins or settles an effect answers the same way, and the server never reaches a coordinator started after the old
one went away: the volume keeps the endpoint it attached to. A coordinator that
is only too slow to answer within the client's timeout gets the same answer,
although a later call might have gone through; stopping is the safe side of
that guess. Restarting the server
attaches it again; if it will not start, first restart the workspace's
coordinator [service](#running-the-coordinator-as-a-service), or stop its
coordinator process where it has no service. The same `reason` with
`recover: retry_later` comes only from a server whose volume never attached, so
branch on `recover`, not on `reason`. A
commit that was sent and got no answer, or that the coordinator answered with
an HTTP `5xx`, answers `commit_unconfirmed`, where `swg_write` and
`swg_write_cas` answered `internal_error` before: `swg_write` with
`recover: write_again`, because its bytes are on disk and writing the path again
records them, and `swg_write_cas`, whose bytes never reached disk, with
`recover: read_then_retry`. Its `next_step` gives the committer's own way to
put those bytes on disk: `swg_read` the path; if it returns any content other
than exactly what the change was based on, someone else committed, so merge
into it and `swg_write_cas` at that read's version; if it answers
`stale_view`, or returns exactly that content, and `swg_status` reports
`guards_commit_landing` `true`, `swg_write` the content that was sent, from
the same server, which the session's own commit does not hold back. If that
`swg_write` answers `commit_landing`, another session's commit is the one
still landing, and its `next_step` applies instead. With
`guards_commit_landing` not `true`, the step says to wait about a second
between reads, for up to about a minute, before writing. During
a graceful stop the coordinator answers `503` for a moment before it stops
listening: a call whose commit meets it answers `commit_unconfirmed`, and every
other call in that moment answers `coordinator_failed`. While the coordinator
drains for `agent-coherence-coordinator --prepare-for-migration`, it refuses
the commit of `swg_write_cas` with `503` before any work runs, so the call
answers `commit_unconfirmed` although nothing landed: `swg_read` returns the
old content, and the same write meets the same answer until the drain ends.
Then the coordinator stops and calls answer `coordinator_unavailable`. A retry
made at once only meets the refusal again, so an agent should not retry in a
tight loop. During the drain `swg_write` is refused at its grant request: it
answers `coordinator_failed` and writes nothing.

**A workspace whose `.coherence` a start refuses.** When `.coherence` is a
symbolic link or not a directory, or holds a link, FIFO, socket or device
directly inside it, the server refuses to start before it serves: it prints
one line to stderr, `stale-write-guard-fs:` and the refusal naming the path,
and exits `2`; nothing is written. Fix `.coherence` (see
[`.coherence` must be a real directory](#coherence-must-be-a-real-directory))
and start the server again. No tool call carries this refusal: the server's
tools answer only from an attached volume, so a detached one answers
`coordinator_unavailable` as it does for any unattached volume.

**A policy file the start cannot use.** When no coordinator runs, the server's
volume merges its globs into `.coherence/tracked.yaml` and
`.coherence/strict_mode.yaml` before it starts one (see **Policy files** under
[Status, track and untrack commands](#status-track-and-untrack-commands)). When
it cannot load one of those files, finds a lock file beside one that is not a
regular file, or fails to write one, the server refuses to start before it
serves. After any lines its start-up logged, stderr carries one line:
`stale-write-guard-fs:`, the workspace root, and what failed, naming the file,
with control characters escaped; a failed write also says which file, if any,
was already written. The server exits `2`, with no traceback and nothing on
stdout. Fix the named file, or free the disk, and start the server again.

**No coordinator the server can use.** In two more cases the server does not
serve, prints one line to stderr that says why, and exits `2`. A coordinator
that [runs as a service](#running-the-coordinator-as-a-service) is down, and the
server starts none in its place: start the service, then the server. Or the
running coordinator does not enforce the server's globs: do what the line says,
then start the server. A start that cannot open `.coherence/state.db`, because
another program holds it or this release cannot read it, still ends with a
traceback and exit `1`; [`check_store`](#checking-a-store-before-a-coordinator-starts)
says which.

**A coordinator that fails while answering.** When the coordinator answers a
read with its `internal:` failure envelope ([details](#when-the-coordinator-answers-with-a-failure)),
the tool call answers `reason: coordinator_failed` with
`recover: stop_and_report` and `retryable: false`, and a `next_step` that tells
the agent to make the same call once more after a few seconds and, if it fails
the same way, to stop and report that the coordinator is failing. That covers
`swg_read`, `swg_reacquire`, and the reads that `swg_write_cas` and `swg_gate`
make; they answered `internal_error` before. It also covers the release of the
write grant an earlier `swg_write` left held, which `swg_write_cas` and
`swg_reacquire` send before they go further: nothing was committed. There,
`swg_write_cas` answered `other_holder` with `recover: wait_and_retry`, as if
another agent held the file, and `swg_reacquire` returned the content as if the
release had gone through. The same answer comes when any of these calls is
answered with an HTTP `5xx`, and when the release is answered with the grant
still held, so that grant refuses the commit of `swg_write_cas`. `swg_write`
answers a `5xx` to its grant request with the same row, and its step adds that
an agent that stops there should `swg_release` the path first. A refuse-mode
`swg_write` refused because an earlier attempt of this session still holds the
path answers `coordinator_failed` with `recover: reacquire` instead: the same
call gets the same answer, and `swg_reacquire` sends that attempt's release
again and returns the bytes to rebuild from. A write whose commit gets that answer may
have landed, so `swg_write` answers `commit_unconfirmed` with
`recover: write_again` and `swg_write_cas` with `recover: read_then_retry`,
where `swg_write` answered `commit_preempted` and `swg_write_cas` answered
`internal_error`.

**Multiple sessions, one workspace.** Multiple `stale-write-guard-fs` instances
pointed at the same `SWG_ROOT` attach to one coordinator, so a stale write is
denied across sessions; if the coordinator's session exits, peers fail closed.
The first server started on a workspace where no coordinator runs hosts the
coordinator in its own process, so when that server exits, even normally, the
coordinator stops for its peers, whose next calls answer
`coordinator_unavailable` until they are restarted; stop that server last. That
restart also ends the sessions that began their effect keys, so have each
server settle its keys before you stop the one that hosts the coordinator. In
refuse mode, the restarted peers can then be refused by the grants they held
before, for the window **A coordinator that stops answering** gives. An agent
that finishes writing a path gives it back with `swg_release`, so other
sessions need not wait for this server to end.
When the host ends a server normally, the server closes its volume before it
stops a coordinator it started, so the files its `swg_write` calls took are
given back to the other sessions at once, not after the sweep, and the
coordinator forgets the volume's attempts (see
[Attempts a volume ends](#attempts-a-volume-ends)); a close that fails is
logged to stderr, and a coordinator that does not answer costs one client
timeout (6 s by default) at shutdown. A server killed by a signal releases
nothing and ends nothing. One session hands a path to another with
`swg_transfer`; see [From the MCP server](#from-the-mcp-server).

**Wiring a client to prefer `swg_*` over native file tools.** Registering the
server exposes the `swg_*` tools, but an agent will still reach for its native
Write/Edit on a managed path unless you steer it there. Deny the native file tools
on managed paths — through the client's permission rules or a pre-tool hook — so
writes have to go through `swg_write` / `swg_write_cas` and inherit the stale-view
deny. The Claude Code adapter that wires this seam ships in
`ccs.adapters.claude_code`.

**What the model receives.** Claude Code's documentation says it cuts an MCP
server's instructions, and the description of each tool that loads upfront, at
4,096 characters, and at 2,048 before Claude Code 2.1.296; a tool loaded through
tool search keeps 16,384. The model sees only the text before the cut. From
Claude Code 2.1.280, `CLAUDE_CODE_MAX_MCP_DESCRIPTION_LENGTH` sets both limits.
This server's instructions fit inside 4,096 characters and put the `stale_view`
recovery, the `swg_gate` rule and the effect-record rules in the first 2,048.
Each tool's description also stays under 4,096 and explains the recover verbs
only that tool returns, and a refusal's `next_step` carries its procedure. On
Claude Code 2.1.280 to 2.1.295, where the default is still 2,048, setting
`CLAUDE_CODE_MAX_MCP_DESCRIPTION_LENGTH=4096` delivers all of this server's
text. These are Claude Code's documented limits; this guide does not measure
what a host delivers, and it does not document other hosts' limits.

**Subagent identity (v0.13.0).** When a Claude Code hook payload carries an
`agent_id` alongside the parent `session_id`, the adapter folds both into the
identity derivation, so each subagent becomes its own coherence peer rather
than blending into the parent session. That buys two things: `last_writer`
attribution names the subagent that actually wrote (visible in the operator
`/status` view, `?detail=full`, as `claude-session-<sid>:subagent-<aid>`; the
default view omits the name because it embeds the raw session id), and two
sibling subagents racing the
same artifact are detected as a collision instead of passing as one writer.
With no `agent_id` in the payload the derivation is unchanged, byte-for-byte —
main-thread sessions behave exactly as before. On Claude Code's
`SubagentStop` event, the hook client's `subagent-stop` subcommand releases
just that subagent's write grants and leaves it a reader of each file; the
`agent_id` is required there, so a payload
without one skips the release rather than stripping the parent's grants
mid-session. The Python and Node coordinator backends derive the identity
byte-identically; the protocol corpus pins the parity (sibling collision,
attribution, scoped release fixtures).

**Compaction-aware re-grounding (v0.14.0).** When Claude Code compacts a
session (auto-compaction or a manual `/compact`), the model's summary can
silently drop what the session held and what peers changed around the
boundary. Wire Claude Code's `SessionStart` hook to
`agent-coherence-hook-client session-start` and the coordinator re-grounds
the compacted session with a bounded payload: the grants it held at
compaction, event-anchored ("At compaction you held EXCLUSIVE on `plan.md`
(v7) — re-acquire before writing."), and each touched artifact's current
coordinated version — with a stale flag when a peer advanced it past the
session's last-observed version ("`plan.md` advanced to v9 past your
last-observed v7 — re-read before relying on it."). A file the session
edited in an earlier turn, and no other session has written since, renders as
a held `SHARED` grant ("At compaction you held SHARED on `plan.md` (v7) —
re-acquire before writing."), because the end of that turn left the session
a read of it. The payload is
session-scoped: the parent's lines render first, then each registered
subagent's under a `Subagent <name>:` prefix. The subcommand gates on
`source: "compact"` client-side, so ordinary starts, resumes, and clears
never reach the coordinator. Delivery: the payload renders at the next
user message and on `--resume`; a live autonomous loop additionally
receives it on its next tool admit — attached only to allow responses,
never to a strict-mode deny (deny bodies stay byte-identical). Bounded and
honest: at most three artifact lines plus an overflow summary pointing at
`agent-coherence-status`; a session with no coordination state emits
nothing; a coordinator that is down at the compact boundary fails open
with an empty response — coordination never blocks the session. One benign
duplicate is possible (a mid-loop delivery followed by the next user
turn's render); the closing line — "Versions are as of this re-grounding;
a more recent read supersedes this notice." — makes a second sighting
harmless. The Python and Node coordinator backends emit byte-identical
prose (protocol-corpus pinned). Staleness flags need an observation
baseline: rows recorded before this release have no last-observed version
and are deliberately never flagged, so detection becomes accurate as
sessions read and commit after the upgrade.

Run the red→green demo: `python -m examples.mcp_stale_write_guard.main`
(offline, deterministic, no keys).

## Inline benchmark mode

Measure token savings on your own workload without any external tooling:

```python
store = CCSStore(strategy="lazy", benchmark=True)

# ... run your graph ...

store.print_benchmark_summary()
```

`benchmark=False` (default) adds zero overhead — no counters are allocated.

For programmatic access, use `benchmark_summary()`:

```python
summary = store.benchmark_summary()
# {
#   "baseline_tokens": 4160,
#   "ccs_tokens": 1301,
#   "tokens_saved": 2859,
#   "token_reduction_pct": 68.7,
#   "cache_hit_rate": 0.75,
#   "n_operations": 16,
# }
```

`benchmark_summary()` raises `RuntimeError` if the store was not created with
`benchmark=True`.

---

## Telemetry

Structured metrics without changing node code.

### OpenTelemetry

```bash
pip install "agent-coherence[otel]"
```

```python
store = CCSStore(strategy="lazy", telemetry="opentelemetry")
```

CCSStore creates two Counter instruments on the globally-configured
`MeterProvider`:

| Instrument | Unit | Attributes |
|------------|------|------------|
| `ccs.store.operations` | `{operation}` | `ccs.operation`, `ccs.agent_name`, `ccs.cache_hit` |
| `ccs.store.tokens_consumed` | `{token}` | `ccs.operation`, `ccs.agent_name`, `ccs.cache_hit` |

If no SDK is configured, the OTel no-op provider discards everything at zero cost.

To use a specific provider instead of the global one:

```python
from ccs.adapters.telemetry.otel import OtelExporter
store = CCSStore(strategy="lazy", telemetry=OtelExporter(meter_provider=my_provider))
```

### LangSmith

```bash
pip install "agent-coherence[langsmith]"
```

```python
store = CCSStore(strategy="lazy", telemetry="langsmith")
```

Per-operation metadata is attached to the active LangSmith run tree via
`run.add_metadata(...)`. Keys attached to each event:

```
ccs.operation, ccs.agent_name, ccs.tokens_consumed, ccs.cache_hit, ccs.tick
```

If no LangSmith run is active, events are silently discarded.

### Custom exporter

```python
from ccs.adapters import TelemetryExporter, StoreMetricEvent

class DatadogExporter(TelemetryExporter):
    def on_event(self, event: StoreMetricEvent) -> None:
        statsd.increment("ccs.operations", tags=[f"agent:{event.agent_name}"])
        statsd.histogram("ccs.tokens", event.tokens_consumed)

store = CCSStore(strategy="lazy", telemetry=DatadogExporter())
```

`on_metric` and `telemetry` are independent — both fire for every event if both
are set.

---

## Graceful degradation

By default (`on_error="strict"`), a `CoherenceError` propagates and the graph
fails. Use `on_error="degrade"` to keep the graph running when the coherence
layer encounters an unexpected state:

```python
store = CCSStore(strategy="lazy", on_error="degrade")
```

In degrade mode:

- **`put`**: if `core.write` raises, the value is stored in a plain dict fallback
  and a `"degraded"` operation event is emitted.
- **`get`**: if `core.read` raises, the value is retrieved from the fallback dict
  (empty dict if nothing was previously stored there) and a `"degraded"` event
  is emitted.

A warning is logged at `WARNING` level for each degraded operation. Monitor
degradations via `on_metric`:

```python
events = []
store = CCSStore(strategy="lazy", on_error="degrade", on_metric=events.append)

# ... run graph ...

degraded = [e for e in events if e.operation == "degraded"]
if degraded:
    alert(f"{len(degraded)} degraded operations detected")
```

Use `on_error="strict"` (the default) in development and CI. Consider
`on_error="degrade"` in production environments where a coherence bug should not
take down the whole graph.

Two attributes let you check degradation state after the fact:

```python
store.is_degraded       # True after the first degraded operation
store.degradation_count  # total number of degraded operations
```

Use these to gate alerts or health checks without keeping a separate event list.

---

## Examples

All examples run from the project root with the command in their row: most with `python -m examples.<name>.main`, some with `.demo`, and the two basis demos with their own module names (`examples.basis_gate.stale_check` and `examples.basis_gate.stale_approval`).

Correctness demos lead; the token-savings / hit-rate demos follow.

| Example | Command | What it shows |
|---------|---------|---------------|
| Shared knowledge base | `python -m examples.shared_knowledge_base.demo` | Lost update in a shared RAG / memory corpus; `CoherentVolume` denies B's stale overwrite so both findings survive (offline, no keys) |
| Divergent memory | `python -m examples.divergent_memory.demo` | Two sessions record contradictory beliefs from a stale read; the stale write is denied fail-closed so the divergence never forms (offline, no keys) |
| CCSStore read side | `python -m examples.ccsstore_read_side.demo` | Read-side invalidation on a LangGraph `BaseStore` (peer commit → next `get()` serves the new version), the `put()`-is-not-version-CAS boundary, and the `write_cas` fix (offline, no keys) |
| Coherent volume | `python -m examples.coherent_volume.main` | Sequential stale-write deny + recovery on plain files (offline, no keys) |
| Concurrent writers | `python -m examples.concurrent_writers.main` | True-race lost update; `write_cas` preserves both updates (offline, no keys) |
| Effect gate | `python -m examples.effect_gate.main` | `gate()` holds an effect on a stale input; `--baseline` shows the stale fire (offline, no keys) |
| Stale check | `python -m examples.basis_gate.stale_check` | A check reads a spec and a fixture, a peer edits both, then the act stamps the fixture: the unguarded act stamps the old fixture, `gate()` fires anyway, one fence call per input names only the first moved input, `check_basis` names both, and `commit_if_basis` holds with the fixture untouched; `--runs N` repeats it (offline, no keys) |
| Stale approval | `python -m examples.basis_gate.stale_approval` | An approval of a plan and its budget is written to an approvals file that is not one of its inputs, after a peer edited both: the same arms, plus a second approver whose basis still proceeds after the first approval lands; `--runs N` repeats it (offline, no keys) |
| MCP stale-write guard | `python -m examples.mcp_stale_write_guard.main` | Red→green stale-write deny through the MCP server tools (offline, no keys) |
| Workspace versioning & restore | `python -m examples.workspace_versioning.main` | Checkpoint a mixed file + S3 workspace, then restore it with per-member honesty (`restored` / `conflict` / delete leg / forward-only skip); `--baseline` shows the unrecoverable loss first (offline, no keys) |
| Session handoff | `python -m examples.session_handoff.main` | Two sessions, each a real OS process, share a scratch file and hand off through a checkpoint: plain file I/O loses the second session's line with nothing raised; `CoherentVolume` denies the stale write and both lines survive; a rewind lands cleanly when the handing-off session stopped and concludes `conflict` when it is still writing (offline, no keys) |
| Conversations stale-read | `python -m examples.conversations_stale_read.main` | Two agents share one conversation; client-cache invalidation (offline, no keys) |
| Coordinator as a service | `docker compose -f examples/coordinator_service/docker/docker-compose.yml up --build` | The coordinator runs with `--serve` in its own container; a sample executor records each action in Postgres once, across a coordinator crash (needs Docker, no keys) |
| Remote coordinator (experimental, demo-grade) | `python examples/cross_host/main.py` | Stale-write deny + effect ordering for volumes that reach one coordinator over the network (local smoke; Docker runner in `examples/cross_host/`) |
| LangGraph planner | `python -m examples.langgraph_planner.main` | 4-agent, 1 artifact, 75% hit rate |
| Code review pipeline | `python -m examples.code_review.main` | 3-agent, SHARED state transitions |
| Research pipeline | `python -m examples.research_pipeline.main` | 4-agent, 3 artifacts, 60% hit rate |
| Shared codebase | `python -m examples.shared_codebase.main` | 4-agent code review, 37.6% savings, benchmark output |

### Code review pipeline

Three agents share a codebase artifact. The key behavior: `reviewer_b` reads the
same codebase that `reviewer_a` cached without either agent invalidating it, because
neither wrote to it. Both hold it in SHARED state simultaneously.

### Research pipeline

Four agents operate on three artifacts (`brief`, `findings`, `analysis`). The key
behavior: `researcher`'s write to `findings` does **not** invalidate `brief` held
by `analyst` — each artifact key has its own independent MESI state per agent.

### Conversations stale-read

Two agents share one conversation: one caches it locally, the other revises it, and
the first acts on a stale copy. `CoherenceAdapterCore` invalidates the stale cache so
the reader re-fetches before acting. Runs offline with no API keys. The companion
`probe.py` measured the OpenAI and Mistral Conversations *servers* as read-after-write
consistent (zero stale reads over 100 + 20 live trials), so the demo isolates the real
failure — the **client cache**, not the server. See
[`examples/conversations_stale_read/README.md`](../examples/conversations_stale_read/README.md)
for the full framing and the optional live consistency probe. This is the same mechanism the
[OpenAI Agents SDK adapter](#openai-agents-sdk-adapter-experimental) applies to a live
`Session`.

---

## Real-workload benchmarks

Results from real LangGraph graph executions using `GenericFakeChatModel` (no live
LLM calls). Run them yourself:

```bash
pip install "agent-coherence[langgraph,benchmark]"
make benchmark    # all three workloads, prints consolidated table
```

Or run individually:

```bash
python benchmarks/langgraph_real/bench_planner.py
python benchmarks/langgraph_real/bench_code_review.py
python benchmarks/langgraph_real/bench_high_churn.py
```

| Workload | Agents | Hit rate | Baseline | CCSStore | Savings |
|----------|--------|----------|----------|----------|---------|
| Planning (read-heavy) | 4 | 75% | 4,160 | 1,301 | 69% |
| Code review (write-moderate) | 3 | 60% | 5,320 | 2,835 | 47% |
| High-churn (write-heavy) | 4 | 50% | 3,250 | 2,317 | 29% |

*Tokens are approximate; real LLM content will vary.*

Hit rate and savings are lower-bounded by write frequency: more writes mean more
invalidations, more misses. The planning workload has 1 write and 12 reads (75% hit
rate). The high-churn workload has 5 writes and 8 reads (50% hit rate),
counting the setup write that seeds the shared artifact.

For the simulation-based results from the paper (84–95% savings), see
[reproduce.md](reproduce.md).

### Temporal cost: source drift between turns (TC-1)

The table above is the **spatial** dimension — savings grow with more agents sharing one artifact. The **temporal** dimension is orthogonal: the source changes between turns, and coherence-gating avoids re-fetching an artifact that didn't change. TC-1 is the pre-registered benchmark for it — a savings-regime map across change-rate × answer-sensitivity. It runs four agents that write at 5% of their actions and sweeps how often the source changes, so some of the re-fetches it counts follow a peer's write, not a source change. To run it:

```bash
python tools/run_cost_sweep.py --rates 0,0.05,0.1,0.15,0.2,0.25,0.3,0.35,0.5,0.75,1.0 \
  --sensitivities 0,0.5,1.0 --runs 50 --output benchmarks/results/cost_sweep_published.json
python tools/plot_cost_sweep.py    # savings-vs-change-rate curve
```

PASS at n=50: savings stay ≥ 30% while the source changes fewer than ~3 turns in 10 (`r ≤ 0.30`), crossing below 30% at `r ≈ 0.32` (interpolated between the `r = 0.30` and `r = 0.35` samples) and falling to 0 at constant churn. The metric is **re-fetches-avoided** — a proxy / regime map, not a token-dollar invoice (`tools/cost_to_tokens.py` gives an assumption-parameterized dollar translation). Verdict + distinguisher triage: [`../benchmarks/cost_preregistration.md`](../benchmarks/cost_preregistration.md). **Don't splice these numbers into the spatial table above.** Shipped in `v0.9.3` (#116).

---

## Benchmarking your own workload

```bash
pip install "agent-coherence[langgraph,benchmark]"
ccs-benchmark --graph path/to/my_graph.py:build_graph
```

The factory function must accept a single `store` argument and return a compiled
LangGraph graph:

```python
def build_graph(store):
    builder = StateGraph(...)
    # ... add nodes/edges ...
    return builder.compile(store=store)
```

Pass a custom input state with `--initial-state`:

```bash
ccs-benchmark --graph my_graph.py:build_graph --initial-state '{"query": "hello"}'
```

The CLI runs the graph once and prints `print_benchmark_summary()` output. For
inline benchmarking without the CLI, see [Inline benchmark mode](#inline-benchmark-mode).

---

## `ccs-diagnose` — detect stale reads

A standalone CLI for detecting divergent reads in an existing LangGraph graph without changing any code. Passive callback, zero outbound network in v0, HTML + JSON reports. Install with `pip install "agent-coherence[diagnose]"`.

See [docs/ccs-diagnose.md](ccs-diagnose.md) for the full reference: usage, flags, exit codes, trust posture, calibration corpus, and the `langgraph-v0-preview` → `v1` promotion gate.

---

## Conflict-outcome counters — how often did it actually fire?

*New in v0.14.1.*

Every guarantee in this library ends in a typed refusal: `version_mismatch`,
`other_holder`, `stale_read_generation`. The counters answer the question that
follows — **how often does that actually happen in my fleet?** — with a number
instead of an argument.

The coordinator keeps a durable tally per `(artifact, agent, reason)` that
survives restarts. Read it back offline, against a coordinator that is no
longer running:

```python
from ccs.diagnose.conflict_counters import read_conflict_totals

totals = read_conflict_totals(".coherence/state.db")
# {(artifact_id_hex, agent_id_hex, "stale_read_generation"): 3, ...}

for (artifact, agent, reason), count in sorted(totals.items()):
    print(f"{reason:24} {count:>5}   artifact={artifact[:8]} agent={agent[:8]}")
```

The reader opens the database **read-only and raw** — it imports no coordinator
and needs no daemon — so you can point it at a `state.db` copied off a machine
after the fact.

A `pre-edit` that opted in with `"if_unheld": true` and was refused with
`other_holder` is not in this tally: it writes no row. The Python
coordinator's `/status` counts those refusals in
`pre_edit_other_holder_denials_total`, which resets when the coordinator
restarts (see [Acquire-or-fail on `pre-edit`](#acquire-or-fail-on-pre-edit)).

**The honesty rules matter more than the numbers, so they are worth stating
plainly:**

- A database written **before** this release has no `conflict_counters` table.
  That reads as **zero recorded conflicts** — a real, reportable result.
- Every **other** read failure — a locked database, a store SQLite cannot open read-only,
  disk I/O — is raised, never mapped to zero. A broken read can never
  masquerade as a quiet month.
- A missing file raises `FileNotFoundError`: a report against a store that does
  not exist is a caller error, not evidence of zero conflicts.
- **Attribution is by agent identity only.** No host identifier reaches the
  commit path today, so a report built from these totals says "agent", not
  "host" — the reader will not invent a dimension the data does not carry.

Zero is a result. *No table at all* is a different result, and the distinction
is exactly what makes a thirty-day observation window worth running.

---

## Foreign-write detection — who wrote this behind my back?

The coordinator sees writes that go through it. It does not see an editor, a
script, or a second tool that writes a shared file directly — and that is the
window where a stale value quietly spreads into everything derived from it. The
existing guards catch such an edit at the next read and at the next write. They
say nothing about the time in between.

Detection watches that window. While a coordinator is running, once per sweep it
asks git which of the files it coordinates have changed on disk, re-hashes just
those, and records what it found. It never denies anything. A detection is a
number in a report, not a refusal.

Read it back offline, against a coordinator that is no longer running:

```python
from ccs.diagnose.foreign_writes import read_foreign_write_report

report = read_foreign_write_report(".coherence/state.db")

print(report.state)        # 'not-instrumented' | 'not-coverable' | 'instrumented-zero' | 'counts'
for artifact, counts in sorted(report.totals.items()):
    print(f"{artifact[:8]}  {counts}")   # {'foreign': 2, 'mediated': 5}

for run in report.runs:                  # what each coordinator run watched
    # covered_count is the files git could report on, not every file you track
    print(run.tick_count, "checks over", run.covered_count, "files")

report.covers(started_at, ended_at)      # was that period watched end to end?
report.uncoverable                       # runs that found nothing to watch
```

Each file lands in one of three buckets:

- **foreign** — the bytes on disk are not the bytes the coordinator has, and
  nothing it knows explains that.
- **mediated** — the file changed, and the coordinator holds exactly those
  bytes. It was a write that went through it.
- **lag_suppressed** — the mismatch looked like a write that was still landing
  when the check ran: a commit landed in the last few seconds, or a session
  holds a write claim it has not committed yet and was active in that time.
  Counted separately, never as a foreign write and never as a clean result, so
  you can see how often the benefit of the doubt was given. A write that has
  already committed excuses nothing: a session that committed a file and still
  holds it does not hide a later change someone else makes outside the
  coordinator.

**What sessions are told.** Detection itself never denies, but the hooks look
at the same thing when a session touches the file. A session that holds a valid
grant on a file whose bytes on disk no longer match the version it read, with
no commit of its own to explain them, is told so:

- its next read is admitted in warn mode with `"hash_differs": true` and a
  sentence, as added context only, saying the file changed outside the
  coordinator and not to write it from an earlier read;
- in strict mode that read is denied, and the deny names the change rather
  than the last session that committed. It tells the session not to restore or
  overwrite the file, since the change may be its user's work, and to tell its
  user: the read stays denied until the change is committed through the
  coordinator. A session whose grant another session's `pre-edit` revoked
  holds no valid grant, so it gets the stale-copy denies instead: the deny
  says the grant was revoked while the file still holds the recorded bytes,
  and once that session's uncommitted bytes are on disk, it says that session
  is writing the file and to read it again after the write is committed (see
  [After a strict-mode stale deny](#after-a-strict-mode-stale-deny));
- its `pre-edit` reads the file itself and, when it no longer holds the recorded
  content, adds `"disk_differs": true` and the same sentence. It skips the check
  while another session holds a write it has not committed and was active in
  the last few seconds, the case the detector excuses too: that write can
  reach the disk before its commit, and the collision warning already names
  it. It never denies, in strict mode either: a read is already denied there
  until a commit lands, and a write is the one way to commit the change. A
  client that writes whole files should re-read before it writes when it sees
  the key. A `CoherentVolume` passes it on as `WriteResult.disk_differs`, after
  the write: see [Coherent workspace](#coherent-workspace-coherentvolume).

A Claude Code session that edited a file keeps a read of it when its turn
ends, so on its next turn, while nothing has changed the file since, its Read
is fresh and its Edit is admitted. The plugin's built-in Node coordinator
does the same from its releases after 0.6.0; on an older one, a strict-mode
session's Read of its own file is denied as revoked. In warn mode a session can still edit a
file another session changed since its last read; if that edit fails or its
turn ends, the session keeps a read of the current version, so its next Read
is fresh and no stale warning is shown. Strict mode denies that edit, so this
never happens there. A change made after the session's commit is
still a change outside the coordinator, and the rules above apply to it. A
formatter hook that runs after every edit, for example, rewrites the file
after the edit's commit: on the next turn the session's Read of that file
carries the warning in warn mode and is denied in strict mode, and its Edit is
admitted with `"disk_differs": true`, and that edit's commit records the file
as it then is. An edit that reached the disk but whose commit never reached the
coordinator, because the hook failed or the commit was refused, reads the same
way on the next turn, even though the change is the session's own.

**Reading the counts while the coordinator runs.** `/status?detail=full` adds
`foreign_writes` to each tracked file the detector has counted anything for,
for example `{"foreign": 1, "lag_suppressed": 1}`, and
`agent-coherence-status --detail full` lists the files with a foreign or an
excused change under "Changes made outside the coordinator". The offline report
below reads the same counts.

**The honesty rules matter more than the numbers, so they are worth stating
plainly:**

- **Zero is only zero when the detector actually ran.** A store it never ran
  against reports `not-instrumented`, which is a different answer from
  `instrumented-zero`. Turning the sweep off, reading a store from a coordinator
  that never started one, or running where nothing is in scope all give you the
  first — never a clean bill of health you did not earn. Each run also records
  how many files were in scope, because watching five hundred and finding
  nothing is a different result from watching none. That number counts only the
  files git could actually report on: one your patterns name and the coordinator
  knows, but that nobody has added to git, is not among them, because a check
  that can never see a file must not be counted as having watched it. Read it as
  the widest scope that run ever watched, not the scope of its last check — a
  run whose visible files fall away keeps reporting the larger number, and the
  run is not split when that happens. The count is therefore a subset of the
  files you asked to have tracked, and a check that could see only some of them
  leaves no separate mark anywhere in the report, so the report alone will not
  tell you how far the two have drifted apart.
- **A workspace the detector cannot watch is its own answer.** Detection can
  only watch a git work tree, and a coordinator rooted outside one — a temp
  directory, an unpacked archive, a directory nobody ran `git init` in — can
  never be polled. There is a second way to arrive at the same nothing: a real
  repository in which none of the files the coordinator knows and tracks are
  files git tracks, so git answers and has nothing to say about any of them.
  Either way, once the detector has at least one artifact it already knows and
  tracks, it writes a note that it looked and found nothing it could watch, and
  records no check for that sweep. `report.uncoverable` lists each such run,
  why it could watch nothing, and when it looked. That note leads the report —
  the state you read is `not-coverable` — only in a store that never recorded a
  check; where an earlier run did record checks, those runs lead instead and
  the note is read from `report.uncoverable`. Read it there whatever the state
  says. `not-coverable` is neither a zero nor an outage — the detector ran and
  correctly found nothing it could watch — and it is kept apart from
  `not-instrumented` so a healthy instrument is not accused of never having
  run. `covers()` is untouched by either condition: it walks recorded checks
  alone, so a span in which nothing was watched still answers `False`. With
  nothing in scope at all the detector never reaches git and records nothing,
  so a store that has never been polled reads `not-instrumented`, exactly as
  the bullet above says — that precedence is deliberate, and the state reflects
  what the store retains rather than the latest sweep. A workspace that gains
  a repository is watched from the next sweep, with no restart, and so is one
  whose files reach git's index. Files you deliberately keep out of git are
  outside the instrument by design and need no fixing; where you do want them
  watched, the tracked set has to name files git tracks.
- **A linked worktree or a subdirectory root is not watched yet.** The detector
  runs git in the coordinator's root and matches what git reports against the
  coordinator's own names for its files, which are relative to that root. In two
  layouts nothing matches, and a foreign write is never counted
  ([#241](https://github.com/Cohexa-ai/agent-coherence/issues/241)). The first is
  a linked worktree whose coordinator is rooted at the main checkout, which is
  where `agent-coherence-coordinator` and `agent-coherence-hook-client` root it
  when started inside a worktree with no `--root`, so that sibling worktrees
  share one coordinator: git in the main checkout does not report the
  worktree's files at all. The second is a root below the top of its repository
  (`--root` naming a subdirectory, a `CoherentVolume` rooted in one, or the MCP
  server started in one with no `SWG_ROOT`): git names each file from the
  repository top, not from that root. With no other file in scope, the run is
  listed in `report.uncoverable` with the reason `no-git-visible-artifact`,
  although git does track these files. With other files in scope, the run
  watches those alone, and nothing in the report shows these files were missed.
  Under a subdirectory root that holds a directory of its own name, such as
  `repo/sub/sub/`, a write to one file can be checked against another and read
  as no foreign write.
- **On a disk that folds names, a file is checked under git's spelling.** Git
  reports a file only under the name in its index: asked about `PLAN.MD` when
  the index has `plan.md`, it reports nothing. So on a coordinator
  newer than 0.15.0 whose disk folds names (see
  [One file, many spellings](#one-file-many-spellings)), each check reads
  git's index first and asks about each file under the index's own spelling
  of it: an outside edit of a file the coordinator records as `PLAN.MD`, or in
  another Unicode form, while git's index has `plan.md` is counted. A file no
  index name folds to is checked under its own name and counts only when git
  reports that exact name, such as a staged deletion or a rename's old side.
- **A suppression expires.** A mismatch excused as a write still landing is
  re-examined once the window passes. If no write ever landed, it becomes a
  foreign write and is counted as one. The benefit of the doubt is temporary.
- **A count is one per version of the content, not one per check.** An edit
  nobody has reconciled is still there on the next check, and the one after
  that. It is counted once. Change the file again and that is a second count.
- **Detection covers files the coordinator already knows and git tracks.** A
  file that matches your patterns but has never been touched through the
  coordinator, one you have since stopped tracking, and one git ignores are all
  outside it. They are not reported as clean; they are not reported at all.
- **A broken check is never a quiet month.** If git cannot run, the check is not
  recorded as having happened, so the gap is visible in the report rather than
  reading as no news. A workspace with no repository at all is the one such
  condition nothing can fix, so it is logged once at debug level instead of once
  per sweep; the report is unaffected and still shows the gap. A repository that
  exists but is broken is not that case — git describes the two identically, so
  this is decided by looking for the repository, not by reading the message —
  and it stays loud.
- **`covers(start, end)` answers coverage, not the totals.** A coordinator that
  was down for the middle of a period still shows a healthy count of checks. Ask
  `covers` whether the period you care about was actually watched end to end.
  A stretch in which nothing at all was in scope — because the tracked set was
  emptied and later restored, say — ends the watched period too, so `covers`
  reports it as a gap rather than reading across it. So does a stretch in which
  git could report on none of the files in scope, because they were never added
  or an exclude rule hides them: the tracked set was not empty, but nothing in
  it was being watched. Narrowing the set to a smaller one git can still speak
  about does not: those files were still being watched. And a stretch in which
  the check did not run at all, because the machine was asleep or the
  coordinator was stalled, ends it as well.
- **Attribution is by file only.** A change on disk carries no author, so the
  report names what changed and never who changed it.

Reading the report never changes the store's data, so you can point it at a
database copied off a machine after the fact. SQLite may create an empty
`state.db-wal` and a `state.db-shm` beside it.

## Replay (v0.8.2+)

`agent-coherence-replay` is an invariant-replay tool that walks a captured
coordinator session and reports breaches of the four core MESI invariants —
single-writer, monotonic-version, stale-read, lost-write — without re-executing
any agents. Capture rides on the existing `state_log` and `content_audit_log`
callback seams via `CCSStore.record_to(path)`.

Replay counts a version as committed when a plain write commits it or a
compare-and-swap wins it. That covers `write_cas`, `write_cas_at`,
`atomic_publish`, `commit_if_basis` and a snapshot session's commit, which the
state log records as `commit_cas` or `commit_all`. Monotonic-version checks
every committed version, and stale-read compares each read with the latest one.
Lost-write checks plain writes only: a compare-and-swap winner holds no write
grant by design, and its version check is what protects the write. A
compare-and-swap usually reads its comparand in the same tick it commits, so
that read of the earlier version can show as an AMBIGUOUS stale-read. AMBIGUOUS
entries are counted in the summary but do not change the exit code.

### Capture and replay (LangGraph quickstart)

```python
from langgraph.config import get_store as lg_get_store
from langgraph.graph import END, START, StateGraph
from typing import TypedDict

from ccs.adapters.ccsstore import CCSStore


class GraphState(TypedDict):
    log: list[str]


def planner_node(state: GraphState) -> dict:
    store: CCSStore = lg_get_store()  # type: ignore[assignment]
    store.put(("planner", "shared"), "plan", {"step": 1})
    return {"log": [*state["log"], "planner: wrote plan"]}


def reviewer_node(state: GraphState) -> dict:
    store: CCSStore = lg_get_store()  # type: ignore[assignment]
    item = store.get(("reviewer", "shared"), "plan")
    assert item is not None
    return {"log": [*state["log"], "reviewer: read plan"]}


def build_graph(store: CCSStore):
    builder = StateGraph(GraphState)
    builder.add_node("planner", planner_node)
    builder.add_node("reviewer", reviewer_node)
    builder.add_edge(START, "planner")
    builder.add_edge("planner", "reviewer")
    builder.add_edge("reviewer", END)
    return builder.compile(store=store)


# Wrap the store with record_to(...) for the duration of the run.
with CCSStore.record_to("/tmp/coherence-session", strategy="lazy") as store:
    graph = build_graph(store)
    graph.invoke({"log": []})
```

The session directory now contains a `manifest.json` plus one JSONL file per
captured stream (`state_log.jsonl`, `content_audit_log.jsonl`). Inspect it with:

```bash
# Human-readable findings + summary
agent-coherence-replay /tmp/coherence-session

# Machine-readable, one JSON object per line (per-finding + final summary)
agent-coherence-replay /tmp/coherence-session --json | jq .
```

### Exit codes

| Exit code | Meaning |
|---|---|
| `0` | Clean trace (or all SKIPPED entries are explicit compliance opt-outs). Also: `BrokenPipeError` from a closing consumer (e.g. `\| head -5`) — pipe-close is not a failure. |
| `1` | At least one CONFIRMED invariant breach |
| `2` | Capture-side bug: a manifest-declared stream is missing from the directory |
| `3` | Trace error (`MultiInstanceTraceError`, `TraceCorruptionError`, `ManifestMissingOrUnreadableError`, `SessionDirectoryNotFoundError`). Under `--json`, a final NDJSON line lands on stdout: `{"kind":"error","exit_code":3,"exception":"<ClassName>","message":"..."}` (in addition to the human-prose stderr line). |
| `4` | Internal error (uncaught exception inside replay — CLI bug, please file an issue). Distinct from exit 1 so agents can triage "tool crashed" vs "real coordination defect found." |

### Useful flags

- `--invariant <name>` (repeatable) — restrict to a subset of `single-writer`, `monotonic-version`, `stale-read`, `lost-write`.
- `--include-ambiguous` — show same-tick read/commit collisions as per-finding entries (suppressed from default output; always counted in summary).
- `--ambiguous-threshold N` (default `10`) — when the AMBIGUOUS count exceeds the threshold, the summary block emits a prominent callout naming both remedies (`--include-ambiguous` now; D+1 global-sequence-number capture eventually). Strict `>`; does not affect exit code.
- `--quiet` — suppress non-breach output; cron-friendly. Honored under both human and `--json` mode.
- `--json` — newline-delimited JSON conforming to the trace-format schema. Per-finding lines + one summary object; under exit 3, an `{"kind":"error", ...}` line lands on stdout (see Exit codes above).

### Capturing PII-constrained traces

Pass `streams={"state_log"}` to opt out of the content-audit stream while
keeping the other three invariants live:

```python
with CCSStore.record_to(
    "/tmp/coherence-session",
    streams={"state_log"},
    strategy="lazy",
) as store:
    ...
```

Replay then reports stale-read as SKIPPED with `opted_out=True` and the run
still exits 0.

### Refuse-if-exists safety

`CCSStore.record_to(path)` refuses to start when `path/manifest.json`
already exists (raises `SessionDirectoryNotEmptyError`). Without this
guard, a second capture against the same path would silently interleave
JSONL entries from two coordinator instances; `TRACE_CORRUPTION_DUPLICATE_SEQ`
would eventually fire at replay, but only AFTER findings from the mixed
session had already been emitted. Delete the directory or choose a
different path:

```python
import shutil
shutil.rmtree("/tmp/coherence-session", ignore_errors=True)
with CCSStore.record_to("/tmp/coherence-session", strategy="lazy") as store:
    ...
```

### Exception hierarchy

All replay-side exceptions inherit from `ccs.replay.ReplayError` with a
two-tier semantic split:

- `ReplayConfigurationError` — API misuse / wrong entry point
  (`UnverifiedAdapterCaptureError`, `SessionDirectoryNotEmptyError`).
- `ReplayTraceError` — trace structural defects (`ManifestMissingOrUnreadableError`,
  `MultiInstanceTraceError`, `TraceCorruptionError`,
  `SessionDirectoryNotFoundError`). The CLI catches this base class and
  maps every subclass to exit code 3, so future trace-error subclasses
  auto-route without touching the handler.

Catch the base class in your own scripts:

```python
from ccs.replay import ReplayTraceError, load, run_predicates

try:
    loaded = load(session_dir)
    findings, summary = run_predicates(loaded)
except ReplayTraceError as exc:
    # Manifest missing, multi-instance, duplicate seq, etc. — all caught here.
    log.error("Trace defect: %s", exc)
    raise
```

### Non-LangGraph adapters (CrewAI / AutoGen)

CrewAI and AutoGen capture is wired through the same `CoherenceAdapterCore`
seam via `ccs.replay.record_callbacks(...)`, but v1 only verifies the
LangGraph path end-to-end. Direct callers must pass `accept_unverified=True`
to acknowledge the v1 scope boundary — file an issue if the unverified path
breaks for your stack. Ergonomic per-adapter wrappers (`record_to` mirrors)
are not shipped yet.

---

## Evidence export verification

An evidence export is a signed, append-only log of records: each leaf is the
RFC 8785 canonical JSON of a header and a payload digest, the leaves form an
RFC 9162 Merkle tree, and Ed25519-signed checkpoints commit to its root.
`agent-coherence-verify-evidence` checks an export offline, so anyone who
holds one can verify it with the public code in this repository. This
package does not write exports. [evidence-format.md](usage/evidence-format.md)
is the specification.

```bash
pip install 'agent-coherence[evidence]'
agent-coherence-verify-evidence export.json --keys keys.json --anchors anchors.json [--json]
```

The command reads its three files and nothing else, opens no network
connection, and writes only its report to stdout. Signatures alone show only
that the key holder signed something, since the key holder can rewrite and
re-sign the whole log. So the verifier trusts only what the auditor brings:

- `--keys`: the fingerprint (SHA-256 of the raw public key) of each signing
  key, received from the key holder apart from the export;
- `--anchors`: checkpoints the auditor fetched directly from an anchor that
  keeps them under a compliance-mode lock, with its retention metadata. Supply
  every version of each anchored object: a lock does not stop a newer version
  from being added over a rewritten history.

What the export says about its own anchoring is reported as an unverified
claim and counts for nothing. Each check answers pass, fail or cannot tell,
and "cannot tell" is never counted as a pass:

| Check | What it covers |
|---|---|
| `records` | Each carried leaf's fields and position, each payload against its digest, signed redaction tombstones, withheld leaves (only a record may be withheld); in a subset export each withheld leaf is "cannot tell", since a tombstone it leaves out may also name it |
| `tree` / `inclusion` | A full export's leaves against every checkpoint root; a subset export's inclusion proofs |
| `keys` | Fingerprints against the supplied ones, validity ranges, a consistency proof across each key rotation |
| `signatures` | Every checkpoint, tombstone and anchored-checkpoint signature |
| `consistency` | Each adjacent pair of checkpoints |
| `anchors` | Which leaves the supplied anchored checkpoints cover; leaves after the last one are "cannot tell", and an export that differs from an anchor, or ends before one, fails |
| `gaps` | Gap entries, each "cannot tell" with the span the writer missed; a subset export is always "cannot tell", since a leaf it leaves out may be a gap entry |

| Exit code | Meaning |
|---|---|
| `0` | Pass |
| `1` | Fail |
| `2` | Usage error |
| `3` | Cannot tell |
| `4` | An input could not be read, is outside the format's JSON subset or is of an unknown format version |
| `5` | The `evidence` extra (the `cryptography` package) is not installed |

A signed tombstone can withhold a record, never a gap entry or another
tombstone: each leaf's hash covers its kind, so neither can be passed off as
a record. Tombstones and gap entries therefore stay readable for as long as
the log is kept, and must not hold personal data. A subset export exits `3`
at best, so a pipeline that accepts only exit code `0` accepts only full
exports.

In Python, `ccs.replay.evidence.verify_evidence(export, fingerprints=...,
anchors=...)` returns the same report; `parse_export`, `parse_fingerprints`
and `parse_anchors` read the files loaded with `load_json_file`.

---

## Command-line tools

All bundled CLIs are installed as console scripts when you
`pip install agent-coherence`.

| Command | Extra needed | What it does |
|---|---|---|
| `ccs-diagnose` | `[diagnose]` | Detect stale reads / divergent versions in a LangGraph graph |
| `ccs-benchmark` | `[langgraph,benchmark]` | Measure token savings of `CCSStore` on your own LangGraph graph |
| `ccs-simulate` | — | Run a protocol-only simulation scenario from a YAML file |
| `ccs-compare` | — | Compare two or more strategies on the same scenario |
| `ccs-check-architecture` | — | Verify the four-layer architecture boundary (also runs in CI) |
| `agent-coherence-replay` | `[langgraph]` | Replay a captured coordinator session and report invariant breaches |
| `agent-coherence-verify-evidence` | `[evidence]` | Verify an evidence export offline; see [Evidence export verification](#evidence-export-verification) |
| `agent-coherence-action-lookback` | — | Count past actions that fired after a declared input changed between decision and fire, from two CSV exports; see [`agent-coherence-action-lookback`](#agent-coherence-action-lookback) |
| `agent-coherence-coordinator` | — | Start the workspace's coordinator in the background. `--serve` runs it in the foreground for a service manager and `--print-unit USER` prints a systemd unit for that; see [Running the coordinator as a service](#running-the-coordinator-as-a-service). `--prepare-for-migration` releases its write grants and stops it; `--check-store [--json]` says what a start would do to the store, without starting one; see [Checking a store before a coordinator starts](#checking-a-store-before-a-coordinator-starts). `--rotate-secret` replaces the workspace key while no coordinator serves; see [Rotating the workspace key](#rotating-the-workspace-key). `--advance-epoch --reason TEXT` raises the coordinator epoch of a workspace on Postgres, so that every remote client reads again before it writes; see [The coordinator epoch](#advance-the-coordinator-epoch). `--bind-host` serves clients on other machines over https (experimental), with `--tls-cert` and `--tls-key`, or `CCS_SERVE_TLS_CERT_FILE` and `CCS_SERVE_TLS_KEY_FILE`; see [Remote coordinator mode](#remote-coordinator-mode-experimental-demo-grade-default-off). With `CCS_REGISTRY_URL` set, the coordinator keeps its state in Postgres (`[coherent-row]`); see [Keeping coordinator state in Postgres](#keeping-coordinator-state-in-postgres) |
| `agent-coherence-status` | — | Print the coordinator's tracked paths, sessions, handoffs, sweep reclaims and counters; see [Status, track and untrack commands](#status-track-and-untrack-commands) and [Reading a sweep reclaim from `/status`](#reading-a-sweep-reclaim-from-status) |
| `agent-coherence-track` | — | Add paths to the coordinator's tracked set; see [Status, track and untrack commands](#status-track-and-untrack-commands) |
| `agent-coherence-untrack` | — | Add paths to the coordinator's ignored set (a path enforced in strict mode is refused); see [Status, track and untrack commands](#status-track-and-untrack-commands) |
| `agent-coherence-migrate-rules` | — | Propose `permissions.deny` entries from prose rules in `CLAUDE.md`. `--apply` writes them into `.claude/settings.local.json` under a lock file and keeps that file's permission bits (fewer when its group cannot be kept). It exits 2 without touching the settings when it cannot take that lock |
| `agent-coherence-workspace` | — | Checkpoint / list / status / restore a workspace of file and forward-only members; see [Workspace versioning & restore](#workspace-versioning--restore-workspaceversioner) |
| `agent-coherence-transfer`, `agent-coherence-accept`, `agent-coherence-decline`, `agent-coherence-withdraw` | — | Hand a path from one Claude Code session to another, and accept, decline or withdraw the handoff; see [Handoff commands](#handoff-commands) |
| `agent-coherence-effect-identity`, `agent-coherence-effect-settle`, `agent-coherence-effect-record` | — | Mint the effect reconciler's session and print the identity to name in `.coherence/effect-reconciler.json`, then settle and read effect-outcome records as that session; see [Naming a reconciler](#naming-a-reconciler) |

Run any command with `--help` for the full option list.

### Status, track and untrack commands

Three console scripts read and change a running coordinator's view of the
workspace. Each finds the coordinator from the git root of the current
directory, or from `--root ROOT`; a path is relative to that root, or absolute
inside it.

| Command | What it does |
|---|---|
| `agent-coherence-status [--detail LEVEL] [--json] [--show-policy]` | prints `/status` as a table, or with `--json` as the body itself. `LEVEL` picks the view: `minimal`, which names no session; `full`, the operator view, asked for with the `Coherence-Local-Operator: true` header; or `metrics`, the counters and facts about the coordinator, with no path or session. With no `--detail` it asks for the coordinator's default view, which is `minimal`, and sends no operator header. `--show-policy` adds the user-added tracked paths no hook has seen yet; it needs `--detail full`, because only the operator view carries them |
| `agent-coherence-track path [path ...]` | adds the paths to the coordinator's tracked set (`POST /policy/track`) |
| `agent-coherence-untrack path [path ...]` | adds the paths to the coordinator's ignored set (`POST /policy/untrack`); a path enforced in strict mode is refused, and then nothing is untracked |

| Exit code | Meaning |
|---|---|
| `0` | Done. For `agent-coherence-status` this includes no coordinator running, which it reports on standard error. A path the command rejects itself, next to paths it sends, is reported and does not change the code. |
| `1` | Not in a git repository; for `track` and `untrack`, also every path rejected by the command's own validation. Nothing is sent. |
| `2` | `track` or `untrack` could not reach the coordinator; the connection failed TLS verification or configuration; or the coordinator redirected the request (never followed), answered an HTTP error, or answered a body that is not a JSON object or whose fields have the wrong types. `agent-coherence-status` also exits `2` on a [degraded answer](#when-the-registry-is-busy). |
| `3` | `agent-coherence-status --self-test` failed, or `agent-coherence-untrack` was refused because a path is enforced in strict mode (HTTP `409`, `reason: "untrack_strict_path"`) and untracked nothing. A refusal that does not name each refused path with the strict patterns covering it exits `2` instead, as the HTTP error it is, with the coordinator's error text. |

An exit `2` prints one line on standard error, starting with the command's
name, never a traceback; the one exception is `agent-coherence-status --json`
on an answer without its two lists, such as a degraded one, which prints the
body instead. An HTTP error reads `HTTP <code>: <error>`, with the
coordinator's `error` text, or `HTTP <code>` when it sent none.

**What the policy routes answer.** The track and untrack commands send
`POST /policy/track` and `POST /policy/untrack` with `{"paths": [...]}`, at
most 20 paths a request. Neither route names a session, so neither checks a
[caller principal](#caller-principal).

| Answer | When |
|---|---|
| `200` `{"ok": true, "added": [...], "rejected": [...]}` from track, `{"ok": true, "removed": [...], "rejected": [...]}` from untrack | the request was taken. Each path the coordinator would not take is in `rejected` as `{"path", "reason"}` |
| `400` `{"error": "..."}` | a malformed request (`paths` is not a list of strings, or holds more than 20), or a policy file that cannot take a new entry (see **Policy files** below), is already larger than 64 KiB or would grow past it. Nothing is written |
| `409` `{"ok": false, "error": "...", "reason": "untrack_strict_path", "refused": [...], "rejected": [...]}` | untrack only: an entry, a path or a glob, covers a path the coordinator holds in strict mode. Each `refused` entry is `{"path", "strict_patterns"}`. Nothing is written, for any path in the request |

The `409` is a deliberate refusal, not a failure. A strict path stays enforced
for as long as the coordinator runs, so the same request is refused the same
way until then; branch on `reason`, not on the text. To untrack the path,
remove its entry from `.coherence/strict_mode.yaml` and restart the
coordinator. `agent-coherence-untrack` exits `3` on it, and so does the Claude
Code plugin's own `agent-coherence-untrack` from plugin 0.6.0. The plugin's
Node coordinator refuses the same way in plugin releases after 0.6.0; up to
0.6.0 it has no such refusal.

**Policy files.** `track` and `untrack` add each path to
`.coherence/tracked.yaml` or `.coherence/ignored.yaml` as a double-quoted YAML
string (`- "*.md"`). A glob that YAML would otherwise read as something else,
such as `*.md`, `[abc].md`, `{a,b}.md`, `yes` or `2026-10-12`, reads back
exactly as written. When the file cannot take a new entry, the coordinator
answers HTTP 400 naming the file, writes nothing, and the command exits `2`
with that text. That happens when the file cannot be read (on the Python
coordinator, a FIFO or device counts), when it is not valid
YAML or not a list, which the coordinator reads as no entries at all, or when an
added line would break it: a `[ ... ]` list, an indented list, a `...` end marker
or a lone `~`. Rewrite the file with one entry per line, each double-quoted, and
retry.

The Python coordinator reads a policy file only up to 64 KiB (65536 bytes),
and so does the Claude Code plugin's Node coordinator in plugin releases after
0.8.0. A track or untrack of a larger file answers HTTP 400, for
`tracked.yaml`:

```text
.coherence/tracked.yaml is larger than 65536 bytes, so it loads as no entries; nothing was written. Remove entries until it is smaller, then retry.
```

An entry that would take the file past 64 KiB answers
`policy YAML cap of 65536 bytes would be exceeded`, and one that would take
its text past 65536 characters with each alias written out (see below)
answers a refusal naming the file and that bound; nothing is written either
way.

A policy file that is a symbolic link is refused by the start itself, like any
link in `.coherence` (see
[`.coherence` must be a real directory](#coherence-must-be-a-real-directory)).
One that becomes a link while the coordinator runs is never read or replaced.
Track and untrack answer HTTP 400 naming it, for `tracked.yaml`:

```text
.coherence/tracked.yaml is a symlink; nothing was written. Replace it with a copy of the file it names, or mount a directory at .coherence.
```

When a track or untrack of the other policy file loads the policy again, the
link loads as no entries and counts as a rejected pattern (below), and the
file it names is not read. Both coordinators do this, the plugin's Node
coordinator in plugin releases after 0.6.0. On the Python coordinator, a link
at the lock file beside a policy file answers HTTP 400 with
`.coherence/tracked.yaml.lock is a symlink; nothing was written. Remove the link.`
A directory, FIFO, socket or device there answers HTTP 400 with
`.coherence/tracked.yaml.lock could not be read (not a regular file); nothing was written.`

A `CoherentVolume` or substrate session about to start the coordinator merges
its managed globs into `tracked.yaml` and `strict_mode.yaml`, and treats a file
that cannot be read, is larger than 64 KiB, is not valid YAML or is not a list
the same way the routes do: it names the file, writes neither one, and starts no
coordinator. It refuses the same way a merge that would take either file past
64 KiB. The merge writes each character outside ASCII as an escape, so a file
holding many of them takes more room once merged. It reads
both files first, without a lock: when one cannot be loaded, or both already
list the globs, it stops there, having locked and created nothing. Otherwise
it locks `tracked.yaml.lock`, the lock the Python coordinator's track takes,
then `strict_mode.yaml.lock`, which it creates beside `strict_mode.yaml` and
leaves there, waiting with no time limit while a track or another start holds
either.
Under the locks it reads both files again, prepares the new content of each,
and only then replaces `tracked.yaml`, then `strict_mode.yaml`. The read under
the locks decides what is written, so a track that lands meanwhile keeps its
entry, and a failure before the first replace leaves both files as they were.
A policy file that is a link never reaches the merge: the volume or session
runs a start's own check first and refuses it with `CoherenceDirRefused`.

Every other problem the merge meets is one refusal, `PolicyFileRefused`, a
`CoherenceError` from `ccs.core.exceptions` whose `reason` is
`policy_file_refused`. Its `kind` says which step refused, collected in
`POLICY_FILE_REFUSAL_KINDS`: `policy_file_unloadable` for a policy file it
cannot load, with the routes' text, or one the merge would take past 64 KiB;
`policy_lock_not_regular` for a lock file
that is not a regular file, such as a directory, with the routes' 400 text; and
`policy_write_failed` when creating `.coherence` or a lock file, locking one, or
writing a policy file fails, on a full or read-only disk, say. Its `path` is the
absolute path of the file concerned. The text is the workspace root, a colon,
and what failed. A failed write names the step and the error, and which policy
file was already replaced, if any:

```text
/work/repo: .coherence/strict_mode.yaml could not be written (ENOSPC); .coherence/tracked.yaml was written and .coherence/strict_mode.yaml was not.
```

After that failure the globs are tracked but not strict; a volume or session
that starts the coordinator after the fix merges `strict_mode.yaml` again.
`PolicyFileRefused` is not a `CoordinatorUnreachable`: no retry clears it, so
fix the named file, or free the disk, first. A strict volume or a session
raises it and starts no coordinator. A volume in degrade mode warns once with
the same text, its control characters escaped, and
`This volume stays detached: build a new one once the file is fixed.`, and
stays detached. Branch on `reason` and `kind`, not on the text.

Releases up to 0.14.1 wrote entries without quotes. An entry starting with
`*`, `[`, `{`, `!`, `&`, `%`, `@`, `|`, `>` or a quote, written by one of them,
left the whole file unreadable, and the coordinator then dropped every entry
in it without a word: tracked paths stopped being coordinated, ignored paths
came back, and a strict path whose tracked entry was in the file lost strict
mode at the next coordinator start. The Python coordinator now counts a policy
file it cannot load as a rejected pattern, and so does the Claude Code plugin's
Node coordinator from the plugin release after 0.6.0: `/status` reports it in
`policy_summary.rejected_pattern_count`, and `agent-coherence-status` ends its
Policy line with `, N rejected`. If you see that, rewrite the files in
`.coherence/` as above and restart the coordinator.

The Python coordinator also reads a policy file only up to 64 KiB: a larger
one loads as no entries and counts as one rejected pattern, with a WARNING
naming the file and the cap. Before its parser builds anything, it refuses as
not valid YAML a policy file whose lists or mappings nest more than 64 levels
deep, where an alias (`*name`) points to a list or mapping, whose text is
longer than 65536 characters with each alias of a string written out as the
text it stands for, or that declares its own tag handle with a `%TAG`
directive. A policy file is a flat list, so a valid one never comes near any
of these; within 64 KiB, only aliases can take a file's text past 65536
characters. An entry that is not a string counts as rejected by its type name,
such as `<int>`, and a file holding a value PyYAML cannot build loads as no
entries, like a file that is not valid YAML. The coordinator logs at most ten rejected entries of a file
one by one, each as at most its first 200 characters and its length, then
counts the rest in one line; the rejected count includes every one. A start
loads the files as they are, so when `tracked.yaml` is the rejected file, a
strict path whose tracked entry was in it is not strict after the next start.
The Claude Code plugin's Node coordinator and Node hook client apply the same
cap and the same four refusals in plugin releases after 0.8.0.

**Escaping.** Every string these commands print from a coordinator answer
(paths, session names, states, reclaim triggers, handoff statuses, counter
values, error text) has each non-printable character written the way Python's
`repr` writes it, without the quotes: an escape character as `\x1b`, a newline
as `\n`, a right-to-left override as `\u202e`. So an answer cannot move the
cursor, recolor the terminal or reorder a line. Printable text, the ASCII space
included, prints unchanged, so ordinary output is exactly what it was. Other
spaces and invisible joiners, such as a no-break space, U+3000 or a zero-width
joiner, print escaped. A path the coordinator rejected or refused prints in
quoted `repr` form, as a path the command rejects itself already did. The
[handoff commands](#handoff-commands) escape the coordinator's text the same
way.

These are the Python console scripts' rules. Where the Claude Code plugin's own
`agent-coherence-status`, `agent-coherence-track` or `agent-coherence-untrack`
comes first on the Bash tool's `PATH`, that program runs instead, with its own
output and exit codes. From plugin 0.6.0 those programs exit `3` when untrack
is refused for a strict path and `2` on a degraded `/status` answer, as these
do, and their track and untrack escape what the coordinator sends before
printing it. Their `agent-coherence-status` prints the `/status` body as JSON,
which escapes an escape character or a newline but not a right-to-left
override. Plugin releases through 0.5.0 exit `2` and `0` in those two cases,
and their track and untrack print the coordinator's text as sent.

**Which store format a coordinator writes.** Every `/status` view from the
Python coordinator, `?detail=metrics` and a
[degraded answer](#when-the-registry-is-busy) included, carries
`registry_schema_version`: the schema version of the workspace's
`.coherence/state.db`, an integer. The coordinator migrates the store to that
version when it opens it, and an older release refuses a store at a newer
version, so check this number before you run an older coordinator or library
against the workspace. v0.14.0 and v0.14.1 write schema 7 and refuse a store at
a higher number. `coordinator_version` cannot tell you this: between releases
one version string covers several schema steps. The number counts the Python
coordinator's own schema steps. The Claude Code plugin's Node coordinator does
not send it; it sends `schema_version`, which counts that coordinator's own
migration steps.
A coordinator that keeps its state in Postgres also sends
`"registry_backend": "postgres"` in every view, and its number is the
Postgres store's schema version, which counts other steps (see
[What `/status` shows](#what-status-shows)).
`agent-coherence-status` prints the number at the end of its `Coordinator:`
header line, for example `schema=10`, and at the end of the summary line with
`--detail metrics`; `--json` prints the field itself. Against the Node
coordinator it prints that coordinator's `schema_version` there instead, beside
`backend=node` and its `version`; Node's `metrics` view carries no schema
number, so that line shows none. The two backends count different migration
steps, so a number from one is not comparable with a number from the other. A
coordinator that sends neither field gets no `schema=` in either line. The
command takes `backend=node` from the `.coherence/server.pid` that gave it the
port, which the Node coordinator writes with a `backend=node` line; a body that
names its own `coordinator_backend` keeps that name. The MCP server's
`swg_status` forwards the field as `registry_schema_version`. It is `null` when
the coordinator is unreachable, which `coordinator` `unknown` shows, or when the
coordinator's answer carries no such field, as the Node coordinator's never
does: `swg_status` does not read its `schema_version` in its place. The MCP
server does not attach to a release up to v0.14.1, or to the Node coordinator
of plugin 0.6.0 or earlier, at all, because it cannot confirm their managed
globs.

### What each `/status` view carries

`GET /status` answers one of three views, picked with `?detail=`. Every view
needs the workspace's bearer secret, and every body names its view in
`detail`. A `detail` value other than these three gets the default view. This
is the Python coordinator's answer. The Claude Code plugin's Node coordinator
serves every view in a shape of its own. From plugin releases after 0.6.0 its
operator view, behind the same header and `403` without it, is its default
view plus the four pattern lists in `policy_summary` (`tracked_patterns`,
`user_added_patterns`, `ignored_patterns` and `strict_mode_patterns`, each
listing the patterns it enforces, as written), and nothing else: no session
names, no absolute root and no process id. Every view of those releases carries
`pre_edit_if_unheld: true`. Plugin 0.6.0 and earlier answer `detail=full` with
`501`.

| View | Ask with | Carries |
|---|---|---|
| `metrics` | `?detail=metrics` | the counters and facts about the coordinator, with no path or session |
| `minimal`, the default | no `detail`, or `?detail=minimal` | the tracked paths and who holds them, without session names or absolute paths |
| `full`, the operator view | `?detail=full` with the `Coherence-Local-Operator: true` header; without the header the answer is `403` | session names, the absolute root, the pattern lists and the grant detail |

**`metrics`** carries `coordinator_version`, `coordinator_backend`,
`coordinator_uptime_seconds`, `registry_schema_version`, `pre_edit_if_unheld`
(JSON `true`: this coordinator refuses an opted-in `pre-edit`; see
[Acquire-or-fail on `pre-edit`](#acquire-or-fail-on-pre-edit)),
`pre_edit_commit_landing` (JSON `true`: this coordinator refuses a `pre-edit`
that sends `"on_commit_landing": "refuse"` on a strict path while another
session's compare-and-swap commit of the file has not reached disk; see
[Mixing plain and compare-and-swap writers](#mixing-plain-and-compare-and-swap-writers)),
`fold_profile` and `fold_table_unicode` (how this coordinator keys file names;
see [One file, many spellings](#one-file-many-spellings)),
`effect_reconciler_named` (JSON `true` when this start read a reconciler from
`.coherence/effect-reconciler.json`, `false` when there is no file; it never
names the identity; see [Naming a reconciler](#naming-a-reconciler)) and the
counters:
`endpoint_counters`, request counts by route, and the rest, such as
`watchdog_timeouts_total`, `sweep_reclaims_total`,
`caller_principal_absent_total`, `pre_edit_commit_landing_refusals_total`
(those refusals) and `commit_landing_expired_admits_total` (such `pre-edit`s
admitted only because the commit's bound had passed). It names no path, no
process id and no session. It does not read the registry, so it is never degraded.

**`minimal`**, the default, carries everything in `metrics`, and:

- `tracked_artifacts`: one entry per path the coordinator has a record for,
  with the `path` relative to the workspace root, its `version` and its
  artifact `id`, and a [`handoff` key](#the-handoff-key) while the path has a
  transfer record. Untracking a path does not remove its entry. On a disk
  that folds names, a coordinator newer than 0.15.0 lists a record it made
  for an existing file under the disk's spelling of that file, whatever
  spelling first reached it;
- `sessions`: one row per agent that this coordinator process has seen or
  that holds a path, except an agent that has ended: a `CoherentVolume`
  attempt the volume has ended (see
  [Attempts a volume ends](#attempts-a-volume-ends)), or the identity a
  dropped [snapshot session](#multi-artifact-snapshot-sessions) committed as.
  Each row has its `agent_id`, its `states` (each path it holds, as
  `SHARED`, `EXCLUSIVE` or `MODIFIED`), and `agent_name` set to `null`. A
  session or subagent that released a write grant, at the end of a turn, when
  it stopped, or on a failed edit, still lists the path as `SHARED`; a path
  another agent's acquire or commit made stale for it is left out. An agent id
  is derived one way from the session id, which no row at this view shows;
- `policy_summary`: the five pattern counts (`default_pattern_count`,
  `user_added_pattern_count`, `ignored_pattern_count`,
  `strict_mode_pattern_count`, `rejected_pattern_count`) and `coordinator_root`
  as `"."`;
- `coordinator_root`, also `"."`;
- `coordinator_pid`, the coordinator's process id.

**`full`**, the operator view, carries everything in the default view, with
these differences:

- `coordinator_root` and `policy_summary.coordinator_root` are the absolute
  workspace root;
- each `sessions[]` row's `agent_name` is the session's name, which contains
  the raw session id, or `null` when this coordinator process has no name on
  record for it, as for a grant held from before a restart;
- `policy_summary` adds the four pattern lists: `tracked_patterns`,
  `user_added_patterns`, `ignored_patterns` and `strict_mode_patterns`;
- each `tracked_artifacts` entry adds `last_writer_agent_id` and
  `last_writer_at_unix_ts` (the agent that last committed the path, and when;
  both `null` until a commit) and `owner_generation`, and its `handoff` key
  adds `created_at_unix_ts`;
- an entry the foreign-write detector has counted anything for adds
  `foreign_writes`, its counts by outcome with zero ones left out (see
  [Foreign-write detection](#foreign-write-detection--who-wrote-this-behind-my-back));
- each `sessions[]` row adds `reclaimed`, `grants` and
  `last_heartbeat_unix_ts`, and an agent listed only for a reclaim gets a row
  too, for 24 hours after its newest reclaim (see
  [Reading a sweep reclaim from `/status`](#reading-a-sweep-reclaim-from-status)
  and
  [Reading when the sweep will reclaim a grant](#reading-when-the-sweep-will-reclaim-a-grant));
- the body adds `grant_heartbeat_timeout_sec` and `grant_max_hold_sec`, and,
  when the coordinator keeps its state in Postgres, `store_clock_unix_ts` (see
  [The store keeps the time](#the-store-keeps-the-time)).

**A degraded answer.** When the default or operator view cannot take the
registry lock in time, it still answers `200`, with every other key of that
view except `store_clock_unix_ts`, with `tracked_artifacts` and `sessions` set to `null`, and with
`"degraded": true`, a key a normal answer never carries. A `null` list means
"cannot tell", never "nothing tracked". See
[When the registry is busy](#when-the-registry-is-busy).

`agent-coherence-status --detail LEVEL` asks for each view by name; with no
`--detail` it asks for the default view and sends no operator header.

### `ccs-simulate` and `ccs-compare`

```bash
# Run a single strategy against a YAML scenario
ccs-simulate --scenario benchmarks/scenarios/planning_canonical.yaml --strategy lazy

# Compare two or more strategies on the same scenario
ccs-compare --scenario benchmarks/scenarios/planning_canonical.yaml --strategies eager lazy
```

YAML scenarios in `benchmarks/scenarios/` define a deterministic workload
(agent count, artifacts, write probability, network latency/loss, strategy
config). Output is a `StrategyComparisonReport` printed to stdout — useful
when you want protocol-only numbers without spinning up a real LangGraph
graph. See [reproduce.md](reproduce.md) for the simulation methodology behind
the paper's headline numbers.

### `ccs-check-architecture`

```bash
# Architecture boundary check — fails non-zero if any layer imports upward
ccs-check-architecture
```

Designed for CI gating; runs on every push. The companion script `tools/check_release_readiness.py` (also runs in CI as the release-workflow preflight) is maintainer-only and intentionally not exposed as a console script — it queries this repo's GitHub admin settings and has no end-user use case.

### `agent-coherence-action-lookback`

From two exports you already have, `agent-coherence-action-lookback` counts
how often an action fired after an
input it depended on changed between the decision and the fire. It reads the
two CSV files, prints one JSON report of counts, and does nothing else: it
uses only the Python standard library, opens no network connection and writes
no file. Where the exports cannot answer, the report says "cannot tell" and
counts the reason. Without a declared span, a missing change history makes
the result "cannot tell", never "unchanged".

```bash
agent-coherence-action-lookback --actions actions.csv --changes changes.csv \
    --input account_status --global-input routing_rules \
    --history-since 2026-01-01T00:00:00Z --history-until 2026-02-01T00:00:00Z
```

Fill in an [action sheet](usage/action-sheet.md) for the action first: it
records which inputs to declare, where each one's history lives, and what
`decided_at` holds.

**The two files.** Each is a UTF-8 CSV file with a header row, comma
separated, with standard quoting; a byte-order mark is accepted. Empty lines
are skipped, before the header row as between rows; a line holding only
spaces is a row, so as a first line it is read as the header. Header names
match after trimming spaces, in any letter case. Other columns may be present
and are not used.

| File | Required columns | One row is |
|---|---|---|
| `--actions` | `operation_id`, `record_key`, `decided_at`, `fired_at` | one fired action |
| `--changes` | `input`, `record_key`, `changed_at` | one change of one input |

- `operation_id` identifies the operation. The same ID on more than one row
  is a repeat.
- `record_key` is the record the action acted on, or the record whose input
  changed. Keys and operation IDs match exactly after trimming spaces; letter
  case counts.
- `decided_at` is when the action was decided or approved. Use one of the two
  for every row, and note on the action sheet which one the export holds.
- `fired_at` is when the action was sent to the system it acts on, before any
  of its effects. A time taken when the call returned can put the action's
  own write-back before it.
- `input` is the input's name in the changes export. It matches a declared
  name exactly after trimming spaces, with no case folding.
- `changed_at` is when the change was made. Every change counts, including a
  write that left the value as it was.

**Timestamps.** A date, then `T` or one space, then a time to at least the
minute, an optional fraction of up to 9 digits, and an offset: `Z`, `+HH`,
`+HHMM` or `+HH:MM` (or the same with `-`). `2026-01-10T10:00:00Z`,
`2026-01-10 05:00:00-0500` and `2026-01-10 10:00:00+00` are all accepted.
Times compare as absolute instants, so rows may use different offsets. A time
without an offset is "cannot tell" with a reason of its own; add the offset in
the export's query. A written time stands for the whole minute, second or
fraction it names: `10:00Z` covers 10:00:00 up to 10:01:00, and a fraction of
7 to 9 digits is cut to microseconds.

**Flags.**

| Flag | Meaning |
|---|---|
| `--actions PATH`, `--changes PATH` | The two exports (required) |
| `--input NAME` | Declare an input kept per record: a change counts for an action only when its row carries the action's record key. Repeatable |
| `--global-input NAME` | Declare an input with one value for every record, such as a rule set: each of its rows applies to every action, and its record key is ignored. Repeatable. Declare an input global only when one value applies to every record: a per-record input declared global counts every keyed change against every action and inflates the count |
| `--history-since TIME`, `--history-until TIME` | The span over which the changes file holds every change of every declared input, each read as the instant written. Give both or neither. Declare the span the change source actually kept, not the date range of the query |
| `--include-names` | Add input names, operation IDs and record keys to the report. With this flag the report holds data from your exports, so keep it on your own systems and share a run without the flag |

Declare at least one input, each name once. The report labels inputs
`input_1`, `input_2`, … in the order their flags appear on the command line.
Change rows of inputs you did not declare are counted and otherwise unused.

**How an action is classified.** An action's interval runs from `decided_at`
to `fired_at`. For each declared input, the input is:

- *changed* when a change row that applies to the action lies wholly after
  the decision and wholly before the fire. For a per-record input, the row
  must carry the action's record key. A change inside the interval counts
  even when no span is declared;
- *cannot tell*, otherwise, when one of the input reasons below applies;
- *unchanged* otherwise. Without a declared span that covers the whole
  interval, an input is never "unchanged".

A change inside the minute, second or fraction that `decided_at` or
`fired_at` is written to is "cannot tell" (`change_at_boundary`): the exports
cannot say which came first. An input the action itself writes counts as
changed whenever the export logs that write before `fired_at`, so leave such
an input undeclared, or export the time the action was sent.

The action *fired after a declared input changed* when any declared input
changed. Otherwise it is "cannot tell" when any declared input is "cannot
tell", and otherwise *no declared input changed*.

**The report.** Every count is present on every run. Times are UTC, written
`YYYY-MM-DDTHH:MM:SSZ`, with `.ffffff` before the `Z` only when the
microseconds are not zero.

| Field | Meaning |
|---|---|
| `format_version` | `1` |
| `actions.total` | Rows in the actions file |
| `actions.with_interval` | Actions with a readable `decided_at` and `fired_at`, fired no earlier than decided |
| `actions.fired_after_a_declared_input_changed` | Actions for which at least one declared input changed between decision and fire |
| `actions.no_declared_input_changed` | Actions for which every declared input is unchanged |
| `actions.cannot_tell`, `actions.cannot_tell_by_reason` | The remaining actions, by action reason |
| `actions.first_fired_at`, `actions.last_fired_at` | The earliest and latest readable `fired_at`, or `null`: the window the export holds |
| `history` | The declared span (`since`, `until`), or `null` |
| `inputs[].label`, `inputs[].global` | `input_N`, and whether the input was declared with `--global-input` |
| `inputs[].change_rows` | Change rows for this input |
| `inputs[].change_rows_matching_no_action` | Change rows whose record key is on no row of the actions file; blank keys are not counted; `null` for a global input |
| `inputs[].actions_with_a_change_row` | Actions with an interval whose record key has at least one row of this input, whatever its time; `null` for a global input |
| `inputs[].changed`, `unchanged`, `cannot_tell`, `cannot_tell_by_reason` | This input's result for each action with an interval |
| `change_rows_for_undeclared_inputs` | Change rows whose input was not declared |
| `repeats.operation_ids_fired_more_than_once` | Operation IDs on more than one row, whatever the outcome |
| `repeats.extra_fires` | Rows beyond the first for each of those IDs |
| `repeats.rows_without_operation_id` | Rows with a blank operation ID, never counted as a repeat |
| `repeats.identical_rows` | Rows identical in every column to an earlier row |

With `--include-names`, each input also carries `name` and `changed_actions`
(the `operation_id` and `record_key` of each action counted changed for it),
and `repeats` carries `operation_ids`. Outcome and version values never
appear. The report is JSON with every non-ASCII character escaped.

While `actions.cannot_tell` is above 0,
`fired_after_a_declared_input_changed` is the lowest the true count can be,
and that count plus `cannot_tell` is the highest.

**Before trusting "no declared input changed".** Check that the two exports
join. For a per-record input, `actions_with_a_change_row` at 0 or near it
means the record keys did not join; so does `change_rows` at 0 for an input,
or a `change_rows_for_undeclared_inputs` above 0. The usual causes are an
input name spelled differently, and record keys that differ in case, padding
or leading zeros. Fix an export in its source query or in a plain text
editor, never by saving it again from a spreadsheet, which strips leading
zeros and rounds long IDs.

**Reasons.** A change row "could apply" to an action when it carries the
action's record key or a blank one, or belongs to a global input. The report
counts only the first reason that applies, in this order.

| Action reason | Meaning | Next step |
|---|---|---|
| `decided_at_missing` | `decided_at` is blank | Export the decision or approval time |
| `fired_at_missing` | `fired_at` is blank | Export the time the action was sent |
| `timestamp_without_offset` | An action time has no offset | Add the offset in the actions export's query |
| `timestamp_unreadable` | An action time is not in the accepted form, or has no UTC time inside years 1-9999 | Check that the column holds the time |
| `fired_before_decided` | `fired_at` is before `decided_at` | Check which column holds which time |
| `input_cannot_tell` | No declared input changed, and at least one is "cannot tell" | Read that input's reasons |

| Input reason | Meaning | Next step |
|---|---|---|
| `record_key_missing` | The input is per-record and the action has a blank record key | Export the record key |
| `history_not_declared` | No span was declared | Pass `--history-since` and `--history-until` |
| `history_starts_after_decision` | The span starts after the decision | Widen the changes export and the span |
| `history_ends_before_fire` | The span ends before the fire | Widen the changes export and the span |
| `change_time_without_offset` | A row that could apply has a `changed_at` without an offset | Add the offset in the changes export's query |
| `change_time_unreadable` | A row that could apply has a blank or unreadable `changed_at` | Export the change time |
| `change_key_missing` | The input is per-record, and a row with a blank record key falls in the action's interval or at either end | Export the record key of each change |
| `change_at_boundary` | A change falls inside the minute, second or fraction `decided_at` or `fired_at` is written to | Check whether the action writes that input itself, or export finer times |

**With no change export.** A changes file holding only its header row still
gives exact repeat counts. Leave out `--history-since` and `--history-until`,
and every action is "cannot tell". A declared span says the changes file holds
every change in it, so over an empty changes file it counts every input
"unchanged".

| Exit code | Meaning |
|---|---|
| `0` | The report was written, whatever the counts. `-h` and `--help` also exit `0`, even when stdout cannot take the help text |
| `1` | Internal error. stderr names only the error's type, and stdout is empty. Also `1` when stdout cannot take the report, because it is closed or its reader left: stderr then says `cannot write the report to stdout`, and a reader that left may already hold the start of the report |
| `2` | Usage error. stderr names flags only, never a value or an argument the command does not take |
| `4` | An input file cannot be read: missing or unreadable, not UTF-8, malformed CSV quoting, a field longer than the CSV field limit (131,072 characters), a required column missing, a header name repeated, or a row with the wrong number of fields. stderr names the file (`actions` or `changes`), the reason and the line where there is one, never a cell, and stdout is empty |

On any exit but `0`, discard whatever the command wrote to stdout.

On POSIX systems Ctrl-C prints `interrupted` to stderr and ends the command
by SIGINT, as Python ends on an uncaught interrupt, so a shell reports `130`.

**Limits.**

- A retry under a new operation ID is not seen as a repeat.
- A change between the agent's read and the decision is not seen: the
  interval starts at `decided_at`.
- Per-input counts are actions, not change events.
- Timestamps are compared as written, so a clock difference between the two
  source systems moves changes near either end of an interval.

---

## API reference

### `CCSStore(strategy, benchmark, on_metric, telemetry, on_error, state_log, content_audit_log, crash_recovery, **strategy_kwargs)`

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `strategy` | `str` | `"lazy"` | Synchronization strategy: `"lazy"`, `"eager"`, `"lease"`, `"access_count"`, `"broadcast"` |
| `benchmark` | `bool` | `False` | Enable inline token-savings measurement; access results via `benchmark_summary()` / `print_benchmark_summary()` |
| `on_metric` | `Callable[[StoreMetricEvent], None] \| None` | `None` | Callback fired after every operation with per-op metrics |
| `telemetry` | `str \| TelemetryExporter \| None` | `None` | `"opentelemetry"`, `"langsmith"`, a `TelemetryExporter` instance, or `None` |
| `on_error` | `str` | `"strict"` | `"strict"` to propagate `CoherenceError`; `"degrade"` to fall back silently |
| `state_log` | `Callable[[dict], None] \| None` | `None` | Callback fired on every stable MESI state transition; see [State transitions log](#state-transitions-log) |
| `content_audit_log` | `Callable[[dict], None] \| None` | `None` | Callback fired on every content delivery; see [Content audit log](#content-audit-log). Enables version retention. |
| `crash_recovery` | `CrashRecoveryConfig \| None` | `None` | Crash-recovery configuration; see [Crash recovery](#crash-recovery). `None` uses `CrashRecoveryConfig()` — enabled by default as of v0.9.0. |
| `**strategy_kwargs` | `Any` | — | Forwarded to the strategy constructor (`lease_ticks`, `threshold`, etc.) |

### Public imports

```python
from ccs.adapters import (
    CCSStore,
    StoreMetricEvent,
    TelemetryExporter,
    NoOpTelemetryExporter,
    OtelExporter,
    LangSmithExporter,
    build_telemetry,
)
from ccs.coordinator.service import CrashRecoveryConfig

# OpenAI Agents SDK adapter (experimental). These imports and wrap_session work on a
# bare install; only run_hooks() requires the openai-agents extra (deferred import).
from ccs.adapters import OpenAIAgentsAdapter, CoherenceSession
```

### Public API manifest

The public-API manifest lists the package's public surface, for tools that
check code built on `agent-coherence`. It is computed from the installed
package by `ccs.testing.public_api`, a module that ships in the wheel. The
module reads the source files and imports nothing else from `ccs`, so the
manifest matches the exact version installed, and none of the optional
dependencies need be installed. It holds two keys:

- `modules`: every public module (no part of its dotted name starts with `_`)
  and the names it makes public: its `__all__` when it declares one,
  otherwise every top-level function, class and assignment whose name does
  not start with `_`. Imported names count only when `__all__` lists them.
- `registry_writer_members`: the registry members that can change stored
  state, such as `commit_cas`, `set_agent_state` and `record_foreign_write`,
  read from `SqliteArtifactRegistry`. A member counts as a writer when it, or
  a helper in `sqlite_registry.py` it calls, calls the read-only guard, opens
  a write transaction or runs a statement that writes, whether the statement
  is written in place or kept in a constant of that module or class. A member
  the registry protocols declare but that registry does not define counts as
  a writer too.

Print it as JSON, or write it to a file, from the environment the package is
installed in:

```bash
python -m ccs.testing.public_api                          # JSON on stdout
python -m ccs.testing.public_api --output public_api.json
```

The command exits `0` when it printed or wrote the manifest, `1` when the
installed sources cannot be read as a public surface or the file cannot be
written (the reason is on stderr), and `2` on an argument it does not
understand. Or compute it in Python:

```python
from ccs.testing.public_api import build_manifest

manifest = build_manifest()
"CoordinatorService" in manifest["modules"]["ccs.coordinator.service"]  # True
"commit_cas" in manifest["registry_writer_members"]  # True
```

Its `format` key is `1`.

### Backend conformance kit

The backend conformance kit ships in the package as
`ccs.testing.backend_conformance.kit`, so a registry backend written outside
this repository runs the same scenarios against an installed wheel. Each
scenario is a function that takes a `RegistryFactory`: an object you write
that opens a fresh registry of your backend when called, closes everything it
opened in `close_all()`, and reports `db_path` (the file that every call opens,
or `None` when there is none). The kit imports and runs without
pytest; `pip install 'agent-coherence[conformance]'` adds it for your own
test runner.

```python
from ccs.testing.backend_conformance import kit

def test_one_writer_wins(tmp_path):
    factory = MyBackendFactory(tmp_path)          # yours
    try:
        kit.assert_cas_arbitration_one_winner(factory)
    finally:
        factory.close_all()
```

Give each scenario an empty store, such as a new file or a new schema: the
scenarios register the same file names.

- `assert_*` scenarios are MUST-MATCH: every backend must give the same
  answer. `assert_declared_*` scenarios take your backend's own declaration,
  such as `RestartDeclaration.SURVIVES` or `LOST`, and check that it behaves
  as declared. `SURVIVES_HASH_ONLY` is for a store that keeps hashes, not
  bodies, as the Postgres registry does. Once the store was opened again, a
  read through the session gives the pinned version and its hash, and no bytes:
  the caller fetches those from where it keeps them. This one needs
  `reopen(registry)` on your factory, which closes that registry and returns a
  new one on the same store.
- The kit's own `SqliteFactory` and `InMemoryFactory` run the shipped
  registries. `SqliteFactory` opens its handles on one store without the
  store's single-writer lock, which would refuse the second handle, so the
  concurrency scenarios check what the store's own transactions decide.
- The concurrency scenarios race two handles in one process. Only
  `assert_epoch_stale_rejected_inside_step` races processes. A factory with no
  `db_path` gets one handle, whose own lock then keeps the two writers apart, so a
  commit that reads and then writes can pass. If every call of your factory opens the same store, as with a database
  server, set `opens_one_store = True` on it.
- `assert_peer_cannot_land_between_basis_compare_and_commit` has to stop a
  commit between its basis compare and its write. A backend that does both in
  one call to its store offers `hold_basis_write(target)` on its factory: a
  context manager that holds something the commit's write to `target` waits for
  and its compare does not, and yields a function that says whether a commit
  waits there now. If the compare needs it too, the commit stops too early, and
  a correct backend can fail. If it also keeps other writers off, the scenario
  says that it cannot tell.
- A backend class says whose clock its stored times are on, in the class
  attribute `liveness_record`. Import the record from
  `ccs.coordinator.backend_contract`: `R18_LIVENESS_SOURCE` for a backend that
  stores the ticks its callers send, as the SQLite and in-memory registries do,
  or `BACKEND_SOURCED_LIVENESS` for one that stamps its store's own clock and
  offers `store_clock`, `sweep_candidates` and `sweep_pair`, as the Postgres
  registry does. `assert_declared_liveness_source_matches_contract` checks that
  a grant, a transient state and a heartbeat read back as declared, and fails a
  class that declares no record.
- That scenario also opens the store again when the factory offers
  `reopen(registry)`, which closes that registry and returns a new one on the
  same store. The times must read back unchanged, since a store that stamps
  them anew when it opens would revive every holder that fell silent. It
  returns `ReopenCheck.STAMPS_KEPT`, or `ReopenCheck.NOT_APPLICABLE` when the
  factory has no `reopen` and nothing was checked.
- `assert_liveness_is_backend_sourced(factory, arm)` is only for a backend that
  declares `BACKEND_SOURCED_LIVENESS`. It opens the store from a second process
  whose clock is an hour ahead of the store's, then an hour behind, and there
  takes a grant, enters a transient state, sends a heartbeat and runs the
  coordinator's sweep. Every time must be the store's, the holder that stopped
  sending must lose its grant, and the one that just sent must keep it. `arm`
  is a `StoreClockArm`: `open_registry`, a callable that pickles and opens a
  registry on the same store, and `set_heartbeat_back(agent_id, seconds)`,
  which moves an agent's last heartbeat earlier in the store itself.
- `assert_arbitration_path_has_zero_retries(factory, commits_decided)` is only
  for a backend whose store can count the commits it was asked to decide.
  `commits_decided()` reads that number from the store: every commit that reached
  it, whatever refused it, and one that failed. One commit that wins, one off an
  old version and one against another agent's write grant must each add one, through
  `commit_cas`, `commit_cas_if_basis` and `commit_all`: a registry that sends a
  refused commit again by itself fails.
- Three scenarios are only for a registry whose store compares the coordinator
  epoch a commit names, and says so with `compares_coordinator_epoch = True`.
  Such a registry offers `current_epoch()`, `advance_epoch(reason)` and
  `commit_held`, which it names in `one_step_operations`, and takes `epoch_claim` on all four commit calls.
  `assert_epoch_stale_rejected_inside_step(factory, open_registry)` advances
  the store from another process and commits under the old number. Then one
  process commits file after file while another advances: a commit that lands
  after an advance it did not take into account fails the backend. So a compare
  in one transaction and a commit in the next is caught when an advance falls
  between the two. `open_registry` is
  a callable that pickles and opens a registry on the same store.
  `assert_absent_epoch_rejected_on_routed_write(factory)` commits without a
  number, where one is required and where none is.
  `assert_unissuable_comparand_is_rejected(factory)` names what the store cannot
  have given out, such as a number above its own or another store's label.

### `gate(volume, path, *, decide, effect)`

Order an escaping side effect (a deploy, an opened PR, a notification) against a shared input so it fires only on the input state it was decided from. `gate()` captures the input's `(version, ownership generation)` pair (one atomic coordinator snapshot, via `volume.read_with_version_generation`), runs `decide`, re-reads the pair at the effect boundary, and fires `effect` only if **both** are unchanged and confirmed — otherwise it raises `StaleView` (a HOLD) before the effect runs. The two comparands answer different questions: the version answers "is the value still the one `decide` saw"; the generation answers "is the grant it was read under still standing". A coordinator sweep that reclaims a stalled holder's grant advances the generation **without** a version move, so a version-only check would fire a reclaimed (zombie) holder's effect — the generation leg holds it. One revocation moves **neither** comparand: a peer's pessimistic write-acquire takes the holder's grant with no commit behind it yet (version unmoved) and no epoch bump (that trigger is deliberately outside the bump set). The gate closes that leg too — the re-read at the effect boundary must itself be served under a *standing* grant; a preempted holder's re-read comes back stale, and the effect holds with the typed `grant_preempted` cause. That re-read is a verification read the coordinator does not re-grant, so the hold is level-triggered: a bare re-gate holds again, and only `reacquire()` clears it.

```python
from ccs.adapters import CoherentVolume, gate

vol = CoherentVolume(workspace_root, managed=("deploy/**",))

# fires run_deploy(plan) only if deploy/config.txt is unchanged since decide() read it;
# else raises StaleView before the deploy runs — reacquire() and re-decide.
gate(vol, "deploy/config.txt", decide=plan_deploy, effect=run_deploy)
```

| Parameter | Type | Description |
|-----------|------|-------------|
| `volume` | `CoherentVolume` | A volume attached to the coordinator that tracks `path`. |
| `path` | `str \| os.PathLike[str]` | The workspace-relative managed artifact whose `(version, ownership generation)` pair gates the effect. |
| `decide` | `Callable[[bytes], D]` | Keyword-only. Reads the captured bytes and returns a decision passed to `effect`. |
| `effect` | `Callable[[D], R]` | Keyword-only. The escaping side effect; fired only if the input is unchanged at the re-read. |
| `idempotency_key` | `str \| None` | Keyword-only. The key the effect's record is kept under (see [Keys](#keys) and [Input bounds](#input-bounds)). Pass it with `payload_digest`, or neither: one alone raises `ValueError`, and a value out of its bounds raises `EffectInputInvalid`, both before anything is read. |
| `payload_digest` | `str \| None` | Keyword-only. The SHA-256 of the effect's payload as 64 lowercase hex digits; the payload never leaves the process. |

Returns whatever `effect` returns; with `idempotency_key`, the key's `EffectRecord` in state `unknown` instead ([below](#with-a-key)). Raises `StaleView` — carrying `expected_version` / `current_version`, `expected_generation` / `current_generation`, and a typed `hold_cause` — if the input moved, vanished, lost the grant it was read under, has no content recorded at the coordinator, or could not be confirmed.

Branch on `hold_cause` rather than the message. It carries one of the
published hold reasons — the same vocabulary, with the same meanings and the
same recoveries, that the coordinator answers with over HTTP: see
[Hold reasons](#hold-reasons--the-published-vocabulary). Reasons may be added
and are never renamed, so match the whole value and treat one you do not
recognise as a hold.

**A file with no recorded content holds.** When the coordinator records no
content for the file, nothing can say whether it changed, so `gate()` raises
with `hold_cause` `content_claim_absent`, with and without a key, and keeps
doing so until someone writes the file through the coordinator. Few files are
left in that state: the read `gate()` decides from records the content of a file the
coordinator first met without its hash, as by a Bash command that reads it in a
Claude Code session. It cannot once an edit of the file was started and not
committed, or with some older coordinators: see [Capturing the
comparands](#capturing-the-comparands). Reading such a file again, or
`reacquire()` alone, does not record it. Call `reacquire()`, which gives back this
volume's own holds, then run `agent-coherence-status --root ROOT`, with `ROOT`
this volume's root (for a `remote_endpoint` volume, run it where its coordinator
runs, with that coordinator's root). It may list the file in another spelling
that opens it, under the path a link leads to, or with the middle of a long path
cut out. While it shows a session holding the file `EXCLUSIVE` or `MODIFIED`, or
does not list the file, which means it cannot tell, wait and gate again, and
report it after 30 minutes: an open edit's commit records the content, and a
write would take the file from that edit. Otherwise, to clear the hold, `reacquire()`, check
that the bytes it returns are what the file should hold, `write()` them once,
then read and decide again. That write moves the version, so every other reader
of the file has to read it again.

**Fail-closed comparands.** An unconfirmed version (`0` — a degraded read) or an unconfirmed generation (`None` — a coordinator deny, a degraded read, an out-of-band edit the coordinator could not confirm, an older coordinator daemon that reports no generation or does not say whether it records the file's content, as every one before v0.17.0, or the Claude Code plugin's Node coordinator, which reports no generation at all) always HOLDs, so `gate()` on a volume attached to the Node coordinator holds every time. In particular, this gate against an older coordinator daemon HOLDs loudly rather than silently reverting to a check blind to either — restart the coordinator on the current version to clear it.

**Scope.** Escaping effects only — a pure *write* effect uses `volume.write_cas_at(path, expected_version, content)` directly. The gate *orders* effects and never rolls one back, so for an escaping effect there is a residual re-read→fire window it narrows but cannot close. Single-host and cooperative (the caller opts in). Gating several mutually-consistent inputs at once is a coordinator-side operation, not this single-input wrapper.

**A verdict, not a record.** Called as above, with only `decide` and `effect`, `gate()` is a pre-fire verdict: it records nothing about the effect or its outcome. If `effect` raises — a timeout from the service it calls, say — the exception propagates out of `gate()` and nothing notes that the effect may have started, so a later `gate()` that fires on the unchanged input is not evidence that the first effect did not happen. To be able to tell after a timeout or crash whether the effect already ran, keep its outcome in an [effect-outcome record](#effect-outcome-record), begun before the effect and settled after it: pass `idempotency_key` (below), or begin and settle one yourself.

#### With a key

Pass `idempotency_key` and `payload_digest` together, and `gate()` runs
`effect` only under a record of the key begun before it. It returns that
record, in state `unknown`, and never what `effect` returned:

```python
import hashlib

from ccs.adapters import CoherentVolume, gate

vol = CoherentVolume(workspace_root, managed=("billing/**",))

record = gate(
    vol,
    "billing/invoice-0042.json",
    decide=plan_charge,
    effect=send_charge,
    idempotency_key="billing/invoice-0042/charge",
    payload_digest=hashlib.sha256(charge_payload).hexdigest(),
)
# record.state == "unknown": the charge may have happened. Find out from the
# provider, then settle the key with the digest of its answer: confirmed only
# once it has applied the charge. One it has only accepted or queued can still
# fail, so leave that key unknown.
vol.effect_settle(record.key, settled_as="confirmed", evidence_digest=receipt_digest)
```

The capture is one `read_with_version_generation(path, want_registration=True)`,
and the record's one basis member is built from it, as in
[From a `CoherentVolume`](#from-a-coherentvolume): the path, the version and
ownership generation read, and the registration of the row read. When the
fence lets the input through, `gate()` sends `volume.effect_begin` with that
member and runs `effect` only when the begin admits a durable record. The
record says `unknown` because the library never sees the effect's target:
whether the effect happened is yours to find out and record with
`effect_settle`, `confirmed` with the evidence that it did, `rejected` with
the evidence that it did not and cannot still happen (see
[Settling a key `rejected`](#settling-a-key-rejected)).
An exception from `effect` propagates as itself,
and the record stays `unknown` until it is settled.

`effect` must do its work when called. A coroutine, generator or async
generator function is refused with `TypeError` before anything is read, so no
key is begun. A plain function that returns a coroutine, a generator, an async
generator or another awaitable was called after the begin: `gate()` ends what
it returned where it can and raises `TypeError`. A coroutine, generator or
async generator nothing has started runs none of its body, not even later from
a reference the function kept. One that was started gets `GeneratorExit` at
each point its cleanup stops, up to eight times in all, so its cleanup ends
inside `gate()` but need not complete. It runs under any lock you hold around
the call, so a cleanup that takes the same lock can wait for ever. A cleanup
that catches `GeneratorExit` and retries in a loop repeats its work there.
`gate()` stops once a pass leaves the cleanup holding the same objects, even
when it changed what is in one, such as a connection pool it empties. A loop
gets all eight when a variable, its own or one of what it awaits, gets a new
object on each pass, such as a count of its attempts, a text it builds again or
the future inside `asyncio.sleep(1)`; when it waits inside a `with` block it
enters on each pass, such as `contextlib.suppress`; or when it holds a list, a
dict, a tuple or another object Python makes no weak reference to, since
`gate()` would have to keep that object alive to know it again. A new error
usually does not count: `gate()` knows one only by its address, and Python
gives the next one the same address unless something keeps the one before it,
such as the new error, a list or a log handler, or takes its memory first.

The `TypeError` says that `gate()` closed the object, or that some of it may
still be running. Its `__cause__` is the error that stopped the close, if one
did: any `Exception`, `asyncio.CancelledError` or `trio.Cancelled` its cleanup
raised, or an error that says the object ignored the exit or was already
running. Anything else, such as `KeyboardInterrupt`, reaches you as itself. It
says the second when:

- another thread or task is running the object or what it was awaiting, or it
  has a step in flight;
- its cleanup keeps catching `GeneratorExit`: it stopped where it had stopped
  before, holding the same objects, or it caught the eighth;
- it has only `__await__`, so there is nothing `gate()` can close;
- a coroutine, generator or async generator it was awaiting is still suspended
  once the close is over. Python closes an awaited coroutine only once, so one
  whose own cleanup had to wait, such as an `async with` whose exit awaits,
  stays suspended for as long as the effect, or anything else, refers to it.
  Before Python 3.13 so does any async generator it was reading;
- it was waiting on an async generator, itself or through what it was awaiting,
  and nothing refers to that generator any more. It waits on one in an `async
  for`, in an `aclose()`, and in an `async with` over a
  `contextlib.asynccontextmanager` whose entry or exit waits. A running event
  loop takes over one that had not ended, to end it later, and `gate()` cannot
  see whether this one had. So an `async for row in rows()` reads this way even
  when `rows()` ended;
- it was stopped in an `asend(value)` or an `anext(it, default)` that holds two
  coroutines or generators, the one it runs and a value or a default that is
  one itself, so `gate()` cannot tell which it was running;
- an error its cleanup raised keeps a frame that `gate()` cannot place. On
  Python 3.11 that is the frame of a coroutine the cleanup itself awaited, such
  as an `async with` exit, when the error passed through it, even when all of
  it ended.

When nothing else runs such an object, the code that handles its next
`GeneratorExit` runs when its last reference goes. That is inside `gate()` if
the function kept none, with three exceptions: an event loop can take over an
async generator and end it later; a reference cycle can keep what an object was
awaiting until a garbage collection; and on Python 3.11 an error that passed
through a coroutine the cleanup itself awaited keeps what that coroutine, and
each function it called on the way to the error, held, such as a file lock,
until you drop the error. If the function kept one, the error can hold it too,
through `effect`. So before you settle, make sure it cannot run: join the
thread or await the task that runs it, leave the handler that caught the error,
and drop every reference to the object, to what it awaited and to the error.
Then call `gc.collect()` several times: an object dropped in the middle of its
cleanup can leave what it awaited in a reference cycle, and collecting one can
uncover the next, even after a call that returned 0. A collection can also hand
an async generator to a running event loop, so let the loop run after each
call, or do this once `asyncio.run()` has returned. Only the end of the process
that called `effect` rules out all of it.

Work the object or its cleanup handed to a task, a thread or an executor runs
on either way. So can what `gate()` does not see, whichever text you get:

- a generator or async generator held between two of its items, by a `for`, an
  `async for`, an `async with` over a `contextlib.asynccontextmanager`, or a
  variable after `next()` or `anext()`. An event loop can close an async one
  later, even one only a local variable held, and its cleanup then runs in
  full;
- a coroutine or a generator that the object or its cleanup started without
  awaiting it, and put anywhere but a local variable of its own calls, such as
  an error's arguments, the object an `AttributeError` names, a list, a
  reference cycle, a variable an inner function uses too, a call whose error
  the cleanup caught and kept, or a call another thread made;
- one awaited by a coroutine or generator that the cleanup closed itself, as in
  `work.close()`;
- one that a helper's cleanup was awaiting when Python dropped the helper. That
  is a coroutine or generator the object was awaiting, or one that was started
  and only held in a local variable, whose own cleanup had to wait and which
  nothing else refers to. What it was awaiting stays suspended if your code
  keeps it, and can otherwise end at a later garbage collection;
- one reached through an object that is neither a coroutine nor a generator,
  such as `map` or a wrapper class with its own iterator.

A future or a task, anything `asyncio.isfuture` accepts, is not refused, since
its work is already on its way; any other awaitable handle, such as another
framework's future, is refused as one that may still be running. A lazy object
that is not awaitable, such as an iterator that is not a generator, is not
seen, and a task that was driving a coroutine the function returned fails or
stays pending once `gate()` ends it.

An error the cleanup raised keeps the frames it passed through. `gate()` clears
those it can tell ran under its close, so what only their locals held ends
there, what a call held before what its caller held, and leaves the others
alone, such as those of an error other code raised and still holds. When the
cleanup raised nothing, it clears none. A dict that `locals()` returned and
your code kept stays as it was. One limit: Python does not record when a frame
ran. If the object, or a worker its cleanup ran, raised an error before the
close and the cleanup raises it again or raises from it, that error's frames
are cleared too, and an object only they held is finalized inside `gate()`.

The function, and the object while `gate()` ended it, may have done work, so
the record stays `unknown`: settle it by what the effect's target shows, as any
other `unknown` record, `rejected` only if the target shows it did not happen
and cannot still happen (see [Settling a key `rejected`](#settling-a-key-rejected)).

The key's owner is the volume's session, which ends when the volume closes.
Every thread or task that calls `gate()` with one volume acts as that one
owner, so give each worker that may begin keys while another runs its own
volume (see
[The owner must outlive the caller's process](#the-owner-must-outlive-the-callers-process)).
While no reconciler is named, that session settles the key, so settle it
before the volume that began it closes, inside its `with` block when it has
one. A key it began and did not settle before the volume closed or its
process stopped is settled only by a [named reconciler](#naming-a-reconciler),
so name one when a worker can stop between the begin and the settle. The reconciler
settles `rejected` only when the effect did not happen and cannot still
happen: a paused or slow worker is not a stopped one, and the library gives no
way to tell them apart. An `unknown` key answers every later begin with the
[`effect_outcome_unknown` refusal](#refusals-and-what-to-do), whatever the
digest: never run the effect under a new key while it is `unknown`.

When the fence lets the input through but the effect does not run, `gate()`
raises `EffectNotRun` (in `ccs.core.exceptions`, a `CoherenceError`). Its
`key_state` is one of `KEY_STATES` in `ccs.core.exceptions` and says what the
key holds; `begin_outcome` is the begin's answer, and `record` the record that
answer carries:

| The begin | `key_state` | `begin_outcome` | What to do |
|---|---|---|---|
| admitted a record that would not survive a coordinator restart (`durable` false; see [Durable and in-memory admissions](#durable-and-in-memory-admissions)) | `recorded` | the `EffectBeginAdmitted` | this call began the record, and the effect did not run. A store that admits the key may have lost an earlier attempt under it, so look for the effect at its target, whatever key it went under, before any settle: settle `confirmed` if it is there and was applied, `rejected` only if the target shows it did not happen and cannot still happen (see [Settling a key `rejected`](#settling-a-key-rejected)), and when you cannot tell, leave the key `unknown`, do not run the effect, with a key or without one, on this store or another, and report the key. The named reconciler settles it when one is named, this volume otherwise. Only after a `rejected` settle, re-decide and use the effect's first key on a durable store: every admission here is non-durable |
| was refused `effect_basis_stale`: the input moved after the fence | `fresh` | the `EffectBeginRefused` | nothing was stored: reacquire, re-decide and gate again, with the same key |
| was refused by the key's record (`effect_outcome_unknown`, `effect_already_confirmed`, `effect_key_rejected` or `effect_payload_mismatch`) | `recorded` | the `EffectBeginRefused` | an earlier attempt holds the key: follow that reason's row in [Refusals and what to do](#refusals-and-what-to-do) |
| raised (its error is `__cause__`) | `unknown` | `None` | read the key with `get_effect_record` before using it again: no record means the key is fresh, and an `unknown` one is the `effect_outcome_unknown` row |

A HOLD sends a begin only when the version or the ownership generation moved
**forward** and the capture read reported a registration. The store then finds
the basis stale, stores nothing, and answers by the key's record when the key
has one. Every other HOLD sends nothing, since a begin could be admitted on a
basis the store still backs. Either way the HOLD is raised and `effect` does
not run, and the `StaleView` carries `key_state` and `begin_outcome`:

| `key_state` on a HOLD | Meaning |
|---|---|
| `not_checked` | no begin was sent; the key is as it was before the call |
| `fresh` | the begin stored nothing and the key has no record; the message is the HOLD's own |
| `recorded` | the key has a record. When `begin_outcome` is an `EffectBeginAdmitted`, this call began it and the effect did not run. A store that admits a held member, such as one restored from an older copy, may have lost an earlier attempt under the key, so look for the effect at its target, whatever key it went under, before any settle: settle `confirmed` if it is there and was applied, `rejected` only if the target shows it did not happen and cannot still happen (see [Settling a key `rejected`](#settling-a-key-rejected)), and when you cannot tell, leave the key `unknown`, do not run the effect, with a key or without one, on this store or another, and report the key. The named reconciler settles it when one is named, this volume otherwise. Only after a `rejected` settle, reacquire, re-decide and use the effect's next retry key: its first key plus `/2` for the first retry, then `/3` in its place (see [The owner must outlive the caller's process](#the-owner-must-outlive-the-callers-process)); when the admission's `durable` is false, use the first key on a durable store: every admission on this one is non-durable. When it is an `EffectBeginRefused`, follow that reason's row |
| `unknown` | the begin raised, or its member could not be built; that error is `__cause__`. Read the key with `get_effect_record` before using it again |

A `StaleView` raised by the capture read or inside `decide` is not this
gate's HOLD: it carries `key_state` `None`, and no begin was sent. An
exception raised inside `effect`, even a `StaleView` or a nested gate's
`EffectNotRun`, comes after this call's begin was admitted: its record stays
`unknown`, so settle it by what the effect's target shows, as
[Settling a key `rejected`](#settling-a-key-rejected) says. A split pair that the fence finds on its re-read is this
gate's HOLD, with `key_state` `not_checked`. The Claude Code plugin's Node
coordinator confirms no grant, so there a keyed call holds before any begin,
with `key_state` `not_checked`.

Never choose a settle from `key_state` alone: `recorded` covers a record this
call began and one an earlier attempt holds, and `begin_outcome` tells them
apart. Keep `exc.key_state` apart from the state of the record the begin
answered with (`exc.record` on an `EffectNotRun`; on a HOLD, the `record` of
`exc.begin_outcome`, which can be `None`): both can read `unknown`, the first
about what this call learned of the key, the second the stored record's
state. `key_state` `unknown` is conservative: it also covers a
begin that stored nothing, such as a `CoordinatorUnreachable` raised before
the request was sent, or a begin whose rows kept moving on a coordinator that
keeps its state in Postgres, which reaches the volume as `CommitUnconfirmed`.
When `__cause__` is `EffectRecordUnsupported`, the coordinator keeps no effect
records and nothing was stored, and `get_effect_record` raises the same error.
`begin_outcome` and `record` hold the key and its owner, so never log them as
they are; the messages name only the path and the recovery. Both pickle with
the error, while `__cause__` does not cross a process boundary. Any other
exception, from the capture, from `decide` or from `effect`, means reading the
key with `get_effect_record` before using it again.

**What a key does not prove.** The library never observes the effect's
target, so `confirmed` is the settler's evidence, and a `rejected` settle is
not checked for truth either. The window between the fence's verdict and
`effect` is the same as without a key. A refused begin stores nothing, and no
decision is recorded for a HOLD other than the forward moves above. A store
restored from an older copy can admit a held member's begin. A member without
a registration is found by its path alone, so it cannot see its input deleted
and registered again at the same path and version. The record routes of a
coordinator that keeps its state in Postgres are not yet tested against a real
server.

---

## Low-level adapter API

For CrewAI, AutoGen, or custom integrations, use the `before_node` / `commit_outputs`
surface directly:

```python
from ccs.adapters.langgraph import LangGraphAdapter
from ccs.coordinator.service import CrashRecoveryConfig

adapter = LangGraphAdapter(
    strategy_name="lazy",
    crash_recovery=CrashRecoveryConfig(enabled=True, heartbeat_timeout_ticks=120, max_hold_ticks=900),
)
for name in ("planner", "researcher", "executor"):
    adapter.register_agent(name, now_tick=0)
plan = adapter.register_artifact(name="plan.md", content="v1")

context = adapter.before_node(agent_name="planner", artifact_ids=[plan.id], now_tick=1)
adapter.commit_outputs(
    agent_name="planner",
    writes={plan.id: context[plan.id]["content"] + "\nStep 1"},
    now_tick=2,
)

# During long compute — bridge the heartbeat gap
adapter.core.heartbeat(agent_name="planner", now_tick=5)

# After process restart — invalidate stale cache and re-seed heartbeat
adapter.core.recover(agent_name="planner", now_tick=100)
```

The same pattern applies to `CrewAIAdapter` and `AutoGenAdapter` — all accept
`crash_recovery=` and expose `core.heartbeat()` / `core.recover()`.

Full example: [`examples/multi_agent_planning.py`](../examples/multi_agent_planning.py).

---

## CrewAI and AutoGen adapters

The protocol is framework-agnostic; only the adapter surface changes. Both
adapters share the same `register_agent`, `register_artifact`, `before_node`,
`commit_outputs`, `heartbeat`, and `recover` API as `LangGraphAdapter`.

### CrewAI

```bash
pip install "agent-coherence[crewai]"
```

```python
from ccs.adapters.crewai import CrewAIAdapter
from ccs.coordinator.service import CrashRecoveryConfig

adapter = CrewAIAdapter(
    strategy_name="lazy",
    crash_recovery=CrashRecoveryConfig(enabled=False),
)
for name in ("researcher", "writer", "editor"):
    adapter.register_agent(name, now_tick=0)
brief = adapter.register_artifact(name="brief.md", content="initial brief")

# Read shared state at task start
ctx = adapter.before_node(agent_name="researcher", artifact_ids=[brief.id], now_tick=1)

# Write task output back
adapter.commit_outputs(
    agent_name="researcher",
    writes={brief.id: ctx[brief.id]["content"] + "\nfindings: ..."},
    now_tick=2,
)
```

### AutoGen

```bash
pip install agent-coherence
```

```python
from ccs.adapters.autogen import AutoGenAdapter

adapter = AutoGenAdapter(strategy_name="lazy")
# Same register_agent / register_artifact / before_node / commit_outputs surface.
```

### Custom orchestrators

```python
from ccs.adapters.base import CoherenceAdapterCore

adapter = CoherenceAdapterCore(strategy_name="lazy")
# Same surface. Wrap whatever framework you're using and call before_node /
# commit_outputs at the natural boundaries (typically: before a tool call or
# LLM step, and after the step produces new state).
```

Crash recovery (`heartbeat` / `recover`) is identical across all four adapters.

---

## OpenAI Agents SDK adapter (experimental)

> **Status: experimental (0.x).** The [OpenAI Agents SDK](https://openai.github.io/openai-agents-python/)
> is itself 0.x and its surface churns; this adapter is pinned to
> `openai-agents>=0.17,<0.18` and may change with it. Install with
> `pip install "agent-coherence[openai-agents]"`.

The OpenAI Agents SDK has no `BaseStore`-style seam, so this adapter does **not**
use the `before_node` / `commit_outputs` surface. The coherence target here is the
SDK's **`Session`** — the agent's local conversation memory
(`get_items` / `add_items` / `pop_item` / `clear_session`). A peer that mutates a
shared session leaves this agent's cached view stale, *regardless of how consistent
the durable store is*. (The consistency probe measured the OpenAI and Mistral Conversations
servers read-after-write consistent — so the coherence value lives on the readers'
caches, not on the server. See the [Conversations stale-read example](#conversations-stale-read).)

The SDK exposes no Session hook/middleware API, so interception is by **composition**:
`wrap_session` wraps a caller-provided Session and overrides the four async methods.
Because the underlying Session is supplied by the caller, the adapter module imports
no `agents` symbol — it works against anything implementing the four-method protocol.

**Scope (v1):** in-process multi-agent coherence — peers registered on one
`OpenAIAgentsAdapter` / `CoherenceAdapterCore` per process, the same boundary as the
LangGraph / CrewAI / AutoGen adapters. Cross-service coherence needs the
out-of-process coordinator.

### Wrapping a Session

```python
from agents import Runner, SQLiteSession
from ccs.adapters import OpenAIAgentsAdapter

adapter = OpenAIAgentsAdapter(strategy_name="lazy")  # on_error defaults to "degrade"

# Every agent wraps the *same* session_id through the adapter, so their reads and
# writes coordinate on one shared coherence artifact (single registration, shared id).
planner_session = adapter.wrap_session(
    SQLiteSession("chat-1"), agent_name="planner", session_id="chat-1"
)
reviewer_session = adapter.wrap_session(
    SQLiteSession("chat-1"), agent_name="reviewer", session_id="chat-1"
)

await Runner.run(planner_agent, "draft the plan", session=planner_session)

# Before the reviewer acts, check whether a peer moved the conversation underneath it.
if reviewer_session.peer_mutated_since_read():
    await reviewer_session.get_items()  # take the cache miss, re-read the fresh version
```

`CoherenceSession` is a drop-in `Session`: pass it anywhere the SDK expects a session.
A mutation (`add_items` / `pop_item` / `clear_session`) persists to the underlying
Session **first**, then invalidates peers; `get_items` refreshes this agent's coherence
state so a prior peer write surfaces as a cache miss. The underlying Session stays the
durable source of truth for the items — the coherence layer governs *awareness*, not
storage.

`peer_mutated_since_read()` is conservative by design: it returns `True` when a peer
has mutated the session since this agent's last read, **and** when this agent has never
read yet (no baseline → "you must read first"). Call `get_items()` once to establish the
baseline. It also returns `True` when [crash recovery](#how-it-works) has reclaimed this
agent's grant on the session, whether or not a peer has written, because the agent hears
of no later write. Check it before this agent adds or removes items: its own change to
the session sets the answer back to `False`, even if it never read the peer's. A
change that raised can leave the answer `True`.

### RunHooks lifecycle (optional)

Attach `run_hooks(...)` to `Runner.run(..., hooks=...)` to thread coherence accounting
through a run. It tracks the active agent across handoffs and refreshes that agent's
coherence view at agent-start and tool-start, so a peer's mutation surfaces *before* the
agent acts. Writes remain the `CoherenceSession`'s job — the hooks coordinate awareness
and identity, not arbitrary tool side effects.

```python
hooks = adapter.run_hooks(session_id="chat-1")
await Runner.run(agent, "...", session=planner_session, hooks=hooks)
```

Importing `agents.RunHooks` is deferred until this call, so the module (and
`wrap_session`) stays usable on a bare install; `run_hooks` raises `ImportError` with an
install hint if the `openai-agents` extra is absent.

**Server-side conversations + handoffs.** Pass `server_conversation=True` when the run
uses a server-side `conversation_id`. Combined with a multi-agent handoff, the SDK
disables `input_filter` / nested handoff history, so handoff-history coherence is
unavailable — the first handoff then warns once with `CoherenceTopologyWarning` rather
than silently assuming it works. The supported topology is concurrent independent agents
sharing one `conversation_id` within one process.

### Parity and error handling

`OpenAIAgentsAdapter` mirrors the other adapters' constructor and exposes
`register_agent`, `register_artifact`, `heartbeat(agent_name=, now_tick=)`, and
`recover(agent_name=, now_tick=)`, plus `is_degraded` / `degradation_count`. It accepts
`crash_recovery=CrashRecoveryConfig(...)` like the rest. The SDK has no step counter, so
the adapter mints its own monotonic tick internally — you do not pass `now_tick` to
`wrap_session` / `run_hooks`.

One difference from `CCSStore`: `on_error` defaults to **`"degrade"`** here (best-effort
coherence that never swallows the underlying Session op), not `"strict"`. Use
`on_error="strict"` to propagate `CoherenceError`.

> **Degrade-mode caveat for concurrent writers.** Under `on_error="degrade"`, a
> `CoherenceError` from a mutation is swallowed after the Session write already
> succeeded. Because `core.write` grants EXCLUSIVE and then commits as two steps, a
> failed commit (e.g. a concurrent writer reclaimed the grant) can strand the writer
> holding a stable EXCLUSIVE grant with peers already invalidated. That grant is only
> reclaimed by the crash-recovery sweep. For concurrent-writer workloads on the same
> session under degrade, enable `CrashRecoveryConfig` so stranded grants self-heal.
