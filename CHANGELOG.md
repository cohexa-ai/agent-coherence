# Changelog

All notable changes to `agent-coherence` are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions adhere to [SemVer](https://semver.org/spec/v2.0.0.html).

Alpha — APIs may change before `v1.0`.

## [Unreleased]

**Upgrade note for a store in Postgres:** the store moves from schema version 2
to 5. Nothing upgrades it for you, and a start on an older store is refused
(`BackendBindRefused`, cause `store_refused`). Upgrade the package for every
workspace on the store, drain each one with `agent-coherence-coordinator
--prepare-for-migration`, check that no coordinator is still connected, take a
dump, then apply the script `render_upgrade_sql` renders, as the store's owner.
An earlier release refuses the upgraded store, so the dump is the only way
back. The guide's
[Upgrade the store in Postgres](docs/guide.md#upgrade-the-store-in-postgres)
gives each command. The same script takes a store from 0.17.x.

**Upgrade note for a store in SQLite,** which every workspace uses by default:
copy `.coherence/` before the first start. The registry schema moves from 11 to
12, a writer of this release migrates the store on its first open, and 0.17.0 to
0.18.0 then refuse it (`SchemaVersionError`, `reason` `schema_newer`), so the
copy is the only way back. The Claude Code plugin's Node coordinator keeps a
store of its own, which this change does not touch. The guide's
[Upgrading from 0.18.0](docs/guide.md#upgrading-from-0180) has the steps.

**Upgrade note for a coordinator on a non-loopback address:**
`CCS_TLS_TERMINATED`, `CCS_SERVE_INSECURE` and `CCS_REMOTE_INSECURE`, the
settings that allow an unencrypted connection to a coordinator on a non-loopback
address, stop working in this release. Coordinators on the default loopback
address are not affected. In this order: stop the coordinator with the release you
run now (`--bind-host <address> --prepare-for-migration`), since this one cannot
drain a coordinator that speaks plain HTTP; upgrade that machine and every client,
and unset the three settings; run `--rotate-secret` if the link was not encrypted,
since the old secret stays valid until then; upgrade the store if it is in Postgres;
start with `--tls-cert` and `--tls-key`; then give every client the new port, the
secret, the CA file and `CCS_REMOTE_TLS=1`. A coordinator behind a TLS front on its
own machine can stay on loopback instead; a front on another machine has to move
there, or go. A client that already used https needs a CA's certificate in
`CCS_REMOTE_CA_FILE`, not the server's own. Such a coordinator also needs its state
in Postgres now: one that kept it in SQLite starts on a store you provision, which is
empty. The versions, write grants, handoffs, checkpoints and effect records stay behind
in `state.db`, and the files on disk are not touched. Postgres needs a workspace disk
that folds no file names, so a coordinator on a macOS disk cannot serve beyond loopback
in this release. On loopback, behind a TLS front on the same machine too, SQLite serves
as before.
The guide's
[Move a remote coordinator to https](docs/guide.md#move-a-remote-coordinator-to-https)
gives each command.

### Added

- **The coordinator runs as a service.** `agent-coherence-coordinator --serve
  --root <workspace>` keeps it in the foreground on `127.0.0.1`, with no idle stop,
  until `SIGTERM`, `SIGINT` or `--prepare-for-migration` stops it; its exit code says
  whether a new start can help. `--print-unit USER` prints a hardened systemd unit for
  a workspace, and `examples/coordinator_service` has a Compose file with a sample
  executor. A served workspace holds `.coherence/service`, and while that file is
  there no Python client starts a coordinator of its own: with the service down a
  strict `CoherentVolume` raises `CoordinatorUnreachable`, `ensure_coordinator`
  returns `-1`, and `agent-coherence-coordinator` and the `stale-write-guard-fs` server
  exit `2`. No other workspace changes.
  See [Running the coordinator as a service](docs/guide.md#running-the-coordinator-as-a-service).
- **A coordinator beyond loopback serves https itself** (remote coordinator mode,
  experimental and off by default). `agent-coherence-coordinator --bind-host
  <address>` takes `--tls-cert` and `--tls-key`, or `CCS_SERVE_TLS_CERT_FILE` and
  `CCS_SERVE_TLS_KEY_FILE`, and then answers nothing but https there, TLS 1.2 or
  later. A file that cannot be used, such as a key others can read, a symlink or a
  self-signed certificate, is refused on one line with exit `2` before a store is
  opened; from Python, `ensure_coordinator` takes the pair as
  `tls=TlsServerConfig(cert_file, key_file)`, from
  `ccs.adapters.claude_code.server_tls`, and raises `TlsConfigError`. The files are
  read at a start only, so a renewed certificate needs a restart. The
  guide's [A coordinator that serves https](docs/guide.md#a-coordinator-that-serves-https)
  has the setup, and `examples/cross_host/mint_certs.sh` mints a pair to try it.
- **On Postgres, the store's clock decides which grants have gone stale.** The
  store stamps each heartbeat, grant and reclaim with its own clock and judges
  each grant the sweep ends by it, so a coordinator host whose clock is wrong
  neither ends the grant of an agent that is still sending requests nor keeps
  that of one that stopped. The operator view of `/status` carries the store's
  time in a new key, `store_clock_unix_ts`: compare the grant and heartbeat
  times with it, not with your own clock. A SQLite-backed coordinator and a
  degraded answer never send the key. The guide's
  [The store keeps the time](docs/guide.md#the-store-keeps-the-time) section
  has the limits.
- **`render_upgrade_sql` upgrades a Postgres store from any earlier schema
  version in one run**, in one transaction, keeping every row and the store's
  id. It refuses, changing nothing, a caller that does not own the schema, a
  login the store was not provisioned for and a store that lacks a table of its
  version. It replaces every function, so it also repairs a store that lacks
  one, other than `schema_version` or `register_artifact`. A second run changes
  nothing.
- **On Postgres, `coordinator_epoch` is a number that only rises,** one for each
  tenant, kept in the store. It was the store's id. It starts at the store's clock
  in seconds, a restart leaves it as it is, and
  `PostgresArtifactRegistry.advance_epoch(reason)`, or the store function of that
  name, raises it and records the reason, the login and the time. An advance ends
  no grant and no session. After restoring a store from a dump, advance it once.
  The members are the `CoordinatorEpochStore` capability of
  `ccs.coordinator.registry_protocol`, which a backend of your own may offer and need
  not. The guide's [The coordinator epoch](docs/guide.md#the-coordinator-epoch)
  section has the command and the limits.
- **A volume over https names, in each commit, the `coordinator_epoch` its read was
  answered with** (remote coordinator mode, experimental). It sends
  `want_coordinator_epoch` with a read or a write grant, and returns the answer's
  number as `epoch_token`. A read the coordinator denied keeps its number when the
  bytes it gave are the content on record. Requests over plain HTTP are unchanged.
- **On Postgres, a commit that names an old `coordinator_epoch` is refused,** in the
  store's own step, so no commit lands under a number that was already advanced. A
  coordinator on a non-loopback address also refuses a commit that names none, so
  upgrade its clients before it. A client on the coordinator's own machine names none
  and is not stopped by an advance. The reasons are `epoch_stale`, `epoch_required`
  and, for a number the store has no record of giving out, `cas_unissuable`. They
  reach a caller through the errors a lost compare-and-swap raises already, and as
  `EpochRefused`, `CasUnissuable` and, from a volume's `write()`,
  `CommitEpochRefused`, a `CommitPreempted`, all in `ccs.core.exceptions`. Over HTTP
  the answer adds both numbers in `epochs`. SQLite compares nothing. The guide's
  [The number a commit names](docs/guide.md#the-number-a-commit-names) has the calls,
  the HTTP keys and the limits.
- **`agent-coherence-coordinator --advance-epoch --reason TEXT`** advances the
  `coordinator_epoch` of a workspace on Postgres, so that every remote client reads
  again before it writes. It refuses a store that is not the one the workspace is
  pinned to, starts and stops nothing, and exits `0` when it advanced, `2` when it did
  not and `3` when it cannot tell.
- **`CoherentVolume.atomic_publish` creates files together.** Name a file at version 0
  and the batch lands only if the file is not on your disk and the coordinator has no
  content on record for it. A refused batch says which file and why, in the `reason` of
  `CasVersionConflict`. Over HTTP, `/session/begin` takes `must_be_new` and answers
  `new_files`, and a write of `/session/commit_all` takes `must_be_new`.
- **A workspace restore over HTTP names a number too.** `/workspace/restore/status`
  answers the store's `coordinator_epoch`, and `/workspace/restore/register` takes it
  as `epoch_token`: a restore that began before an advance is refused before it claims
  the checkpoint.
- **`CoordinatorService.enforce_liveness` runs one sweep by the clock the
  registry's times are on:** the two passes there were, on a registry that
  keeps its callers' ticks, or the store's own sweep. It takes the three
  timeouts as `thresholds`, a `LivenessThresholds` from
  `ccs.coordinator.registry_protocol`.
- **The conformance kit checks whose clock a backend's times are on.** A
  registry class states it in the class attribute `liveness_record`, and
  `assert_declared_liveness_source_matches_contract` checks the class against
  that record, also after opening the store again when your factory has a
  `reopen(registry)`. **What changes for a backend of your own:** a class with
  no record now fails that scenario. One that stores the ticks its callers send
  adds one line, `liveness_record = R18_LIVENESS_SOURCE`, imported from
  `ccs.coordinator.backend_contract`. A backend whose store keeps the time can
  also run the new `assert_liveness_is_backend_sourced`, which takes grants and
  sweeps from a process whose clock is an hour out.
- **The Postgres registry says what it does and what nobody checked.** The class
  attribute `tier_record` on
  `ccs.coordinator.postgres.registry.PostgresArtifactRegistry` can be read
  without a store. It states the isolation level, the row that puts commits to
  one file in order, the order in which a commit is refused, the timeouts of one
  statement, the server settings that a commit's survival of a crash rests on,
  and one provisional measurement with its setup. Its `exemptions` list what is
  missing or was not tested. The types are in `ccs.coordinator.backend_contract`.
  A backend of your own needs no such record.
- **The conformance kit can race two connections to a database server.** It gave
  a backend with no store file one handle, whose own lock kept two writers apart,
  so a commit that reads and then writes could pass. A factory whose every call
  opens the same store now sets `opens_one_store = True` and gets a second one.
  With `hold_basis_write(target)` it can also run the scenario that stops a
  commit between its basis compare and its write. A backend that keeps hashes and
  no bodies declares `RestartDeclaration.SURVIVES_HASH_ONLY`. All three are
  optional: a factory written for an earlier release runs as before. The guide's
  [Backend conformance kit](docs/guide.md#backend-conformance-kit) section
  describes them.
- **The conformance kit checks a backend that compares the coordinator epoch.** For a
  registry that declares `compares_coordinator_epoch = True`,
  `assert_epoch_stale_rejected_inside_step` commits in one process while another
  advances the number, `assert_absent_epoch_rejected_on_routed_write` commits without
  one, and `assert_unissuable_comparand_is_rejected` names numbers the store never
  gave out. No other registry has to run them.
- **The conformance kit can check that a registry sends a commit once**
  (`assert_arbitration_path_has_zero_retries`), for a backend whose store can count
  the commits it was asked to decide.

### Changed

- **Registry schema version 12 (forward-only).** The `effect_records` table of
  every SQLite store gains four columns that may be empty and are empty in every
  record a store already holds. No coordinator route, MCP tool or command fills
  them, and each record keeps every value it had. The first read-write open by
  this release migrates the store, and `workspace.db` the same way. A read-only
  open refuses an older store with `schema_older` until then, and earlier
  releases refuse the migrated one. The Postgres store's schema is not part of
  this step.
- **Beyond loopback the bearer travels only over verified https.** A coordinator
  refuses to start on a non-loopback `--bind-host` without a certificate and key,
  and a client raises `InsecureTransportRefused` for a request to a non-loopback
  host over plain HTTP, whichever way its endpoint was built. `--tls-cert` and
  `--tls-key` replace `CCS_TLS_TERMINATED` and `CCS_SERVE_INSECURE`;
  `CCS_REMOTE_TLS=1`, with `CCS_REMOTE_CA_FILE` for a private CA, replaces
  `CCS_REMOTE_INSECURE`. Each side's refusal names its own when they are still set;
  beside https, each gives one warning per process.
- **A coordinator beyond loopback needs a store in Postgres.** On the default SQLite
  store its start is refused before a store is opened, with exit `2`, or
  `BackendBindRefused`, cause `config`, from Python: such a coordinator needs a
  `coordinator_epoch` with every commit, and SQLite does not compare it. On loopback
  either store serves.
- **`CCS_REMOTE_CA_FILE` may hold only certificate-authority certificates**, and a
  server that presents one of them is refused before the bearer is sent. A client
  whose file holds the server's own certificate needs the CA's there instead.
- **`agent-coherence-coordinator --bind-host` checks who answers before it reports
  a port.** When the coordinator already on the address speaks plain HTTP or serves
  another certificate, the start exits `2` and says how to stop it. This command's
  own requests to that coordinator use verified https, so it needs
  `CCS_REMOTE_CA_FILE` when the CA is private.
- **A start that selects Postgres is refused when its settings leave no sweep**
  (`BackendBindRefused`, cause `config`): `sweep_interval_sec` is `0`, or
  `transient_timeout_sec`, `grant_heartbeat_timeout_sec` or
  `grant_max_hold_sec` is below `1`, or one of the four is not finite. Only the
  sweep ends the grant of an agent that went silent. Set the interval above `0`
  and each of the three to `1` or more. Such a start still serves on SQLite.
- **On the Postgres registry, `enforce_transient_timeouts` and
  `enforce_stable_grant_timeouts` raise `LivenessSourceMismatch`** (new in
  `ccs.core.exceptions`) and sweep nothing: they judge by the caller's clock.
  A `CoordinatorService` you run yourself on that registry calls
  `enforce_liveness` instead.
- **On Postgres, `granted_at_unix_ts`, `last_heartbeat_unix_ts` and
  `reclaimed_at_unix_ts` in `/status`, and `at_tick` in a refused commit's
  reason, are the store's clock**, where they were the coordinator host's. So is
  `tick` in the sweep's log line, which has none when the store's clock could
  not be read. On SQLite nothing changes.
- **On Postgres, taking a file for writing is one call to the store.** The
  coordinator sent several: reads of the file, its handoff and its holders, two
  for each other agent's copy, and the grant itself. The store now does all of
  it in one transaction, so a call that fails partway no longer leaves the
  readers' copies ended with no writer. The order of the refusals and what each
  one says are unchanged, and on SQLite nothing changes. A registry of your own
  may offer the same as the `WriteAcquireStore` capability of
  `ccs.coordinator.registry_protocol`, by naming `acquire_write` in its class
  attribute `one_step_operations`, and need not. One that names it and does not
  have it, or whose attribute cannot be read, has every request to take a file
  for writing refused with `StoreStepUnavailable` (new in `ccs.core.exceptions`).
- **On Postgres, a commit under a write grant is one call to the store.** This is
  the commit a file edit makes. The coordinator sent several: the new version,
  then two for each reader's copy, then the writer's own state. The store now does
  all of it in one transaction, so a commit that fails partway records nothing,
  and none ends a copy or a write grant taken after its version landed. The order
  of the refusals and what each one says are unchanged. One is new: when the file
  moved to another version after the coordinator read it and the writer still
  holds the grant, the commit is refused with `CasRetryable`, cause
  `commit_version_moved`, and nothing is recorded. The writer's next commit needs
  no new read. On SQLite nothing changes. A registry of your own may offer the
  same as the `HeldCommitStore` capability, by naming `commit_held` in
  `one_step_operations`, and need not.
- **The backend contract names two constructions that look like the one atomic
  step and are not:** one `UPDATE` guarded by the version, and a merge. They are
  in `R9_ATOMIC_BOUNDARY.anti_patterns`. It also says that a Tier 1 backend
  decides a version compare per file and never per workspace, and that
  `abort_guard` orders the callers of one registry only, so what must hold
  against another registry is decided inside the atomic step. It no longer says
  that a closed Postgres registry reconnects: it refuses the call.
- **The guide says that a pooler which shares server connections between
  clients is not supported in front of the Postgres store.** The timeouts belong
  to one server connection. Connect straight to the server.
- **Sweep passes are spaced at random.** Each wait is between half of
  `sweep_interval_sec` and all of it, on SQLite and Postgres, so coordinators
  that started together do not keep reading one store together. A pass is never
  later than before.
- **On Postgres, the coordinator finds out about a commit whose answer from the
  store was lost before it answers the client.** It connects again and has the store
  cancel the commit. One that had landed is a win; one that had not can never land,
  is sent again, and gets the store's answer to that. Each was answered as outcome
  unknown before. The guide's [Limits](docs/guide.md#limits) says when it still is,
  and what waits meanwhile. The store is asked for 2 seconds and the one step that is
  open then; for a registry you build yourself the 2 seconds are
  `PostgresRegistryConfig.lost_commit_timeout_ms`. Called directly, that registry
  raises `CasRetryable` with the cause `commit_cancelled` when a commit was cancelled
  and not sent again: nothing landed. A win found this way may name copies that had
  ended before, so a restore's `invalidated_peers` can be higher than it would be.

### Fixed

- **A process that exits without closing its store keeps the store's writer lock
  until it has ended.** A `SqliteArtifactRegistry` freed the lock in Python's exit
  hooks, while the process's threads could still write, so a second process could
  open the store beside them. Call `close()` before the program ends if anything
  that Python runs or waits for at exit opens the store: an exit hook, a program
  that a hook starts, or a `multiprocessing` worker that Python joins. Otherwise
  that open gets `StoreHeldError`, and a worker that retries without a limit keeps
  both processes running. Also, a child forked while another thread was opening a
  store could keep that store's lock after its parent ended. It no longer does.
- **The `stale-write-guard-fs` server refuses two more starts on one line.** With no
  coordinator to attach to, as while one that runs as a service is down, or with one
  that does not enforce the server's globs, it ended with a traceback and exit `1`. It
  now says why on one line of stderr and exits `2`, as for its other refused starts. A
  start that cannot open `.coherence/state.db` still ends with a traceback.
- **The docs say more exactly who may share an effect identity, what a lookup
  must show before a settle, and that an effect is not fired after it.** The
  guide and `CoordinatorService.effect_begin` said that an identity that begins
  keys is used by one process at a time. Two threads or tasks of one process
  that share it can settle each other's keys too, so they now say one worker at
  a time. A lookup that finds nothing proves a `rejected` settle only when it
  shows every write the target has applied: a search or a list that can lag
  behind does not. A call the target has only accepted or queued is not settled
  `confirmed` yet. Once a worker has asked to settle a key, it never fires the
  effect under that key, whatever the answer or a later read shows. The
  library's texts now spell the retry key as the MCP texts do: the effect's
  first key plus `/2`, then `/3` in its place. They said "a new key", from
  which two workers could make two keys. When the begin of the effect's latest
  key answered `durable` `False`, the retry after its `rejected` settle starts
  again from the effect's first key, on a store that keeps its records. Only the
  worker whose begin was admitted can tell that this is the case, so the guide
  now says that it alone retries the effect. The messages of a keyed `gate()`
  follow the same rules. Those for a key already settled `rejected`, or settled
  with another payload, only said to read the record. What each call accepts and
  records is unchanged.
- **A refused read no longer tells an agent to write over another agent's open
  edit.** An edit that is open has its bytes on disk before its commit, so
  another agent's `swg_read` of the file is refused with `stale_view`. After
  about a minute, the `swg_read` description and the refusal's text told that
  agent to write what `swg_reacquire` returned. Unless the server runs with
  `SWG_ON_HELD=refuse`, that write took the file: the half-done bytes were
  recorded, and the editing agent's own commit was refused. The texts now say to
  find out who holds the file first, with `swg_status`. While another agent
  holds it, or `swg_status` cannot tell, the agent does not write it: it reads
  again each minute, and reports it after 30 minutes. The read returns content
  once the edit is committed. The `view_wedged` step of `swg_write_cas`, the
  `swg_gate` step for a file with no recorded content, and the step of a write
  refused while another commit's bytes are still to reach disk say the same.
  `CoherentVolume`'s `split_pair` read refusal and the `split_pair` hold of
  `gate()` gave the same advice. They now say to look at
  `agent-coherence-status --root ROOT` first, after a `reacquire()` that gives
  back the caller's own holds, and to wait while a session holds the file or the
  file is not listed. The hold of `gate()` for a file with no recorded content
  already asked who holds it, and now gives the same steps. The message of `CommitLanding` sends a caller whose reads are
  still refused after 60 seconds to that text. Refusal reasons, recover verbs,
  `retryable` values and what each call accepts are unchanged.
- **A read no longer records what a cut-off edit left on disk.** When a session
  edits a file another session is editing, the coordinator ends the first edit
  and then grants the second. If it stopped or failed between the two, neither
  edit was open, and the next read that sent the file's hash could record a
  half-done edit as the file's content, so a gate proceeded on it. No read
  records the content then; a commit does. This concerns a file first met without
  a hash, on SQLite in 0.18.0. For such a file the coordinator now keeps the last
  state that shows the edit, as `INVALID`, even when the agent that made it ends.
- **On Postgres, the first read that sends a file's hash records the content of
  a file that has none recorded,** as on SQLite since 0.18.0. A file first met
  without a hash, such as one a Bash command read, held every gate with
  `content_claim_absent` until someone wrote it through the coordinator, and that
  write made every other reader read again. Now the next read that sends the hash
  records it, and the version does not move. As on SQLite, a recorded hash is never
  replaced by a read, and none is recorded once an edit of the file was admitted.
  From that read on, a change made outside the coordinator is reported, and in
  strict mode refused. `PostgresArtifactRegistry.record_first_content` returned
  `False` in every case; it now answers whether it recorded the hash. The upgrade
  above adds the store function behind it.
- **On Postgres, ending an identity no longer leaves a read behind.** A read
  granted to an identity while the coordinator was forgetting it could stay
  listed for good. The store now remembers an ended identity for at least 300
  seconds, and the sweep ends such a read.
- **An agent whose name several threads register at once reads what other agents
  write.** Two of those threads could each set the agent up. It then read through
  one setup while other agents' changes were announced to the other, so it kept
  its first copy. A name is now set up once. This applies to
  `CoherenceAdapterCore` and the LangGraph, CrewAI, AutoGen and OpenAI Agents
  adapters. `CCSStore` runs one call at a time and was not affected.
- **The Docker demo of the remote coordinator builds again.** Its image copies
  `examples/`, which the repository's `.dockerignore` leaves out.

## [0.18.0] - 2026-12-29

**`gate()` takes an idempotency key and returns that key's record; `gate()`, `check_fence()` and `swg_gate` hold on a file whose content the coordinator has never recorded, and the next read that sends the file's hash records it; `agent-coherence-action-lookback` counts past actions that fired after an input changed; and a write that raises, threads that share an agent, or a workspace restore no longer leave an agent reading, or building on, content that has since changed.**

**Upgrade note:** the registry schema is unchanged (11), and so is the Postgres
store's (2), so a 0.17.1 store opens as it is and needs no migration. From
0.16.1 or earlier, follow the 0.17.0 upgrade note below: back up `.coherence/`
before the first start. Upgrade the coordinator and its clients together, and
pair this release with plugin 0.8.1, which reads policy files with the same
bounds. The Python coordinator now reads a committed policy file
(`.coherence/tracked.yaml`, `ignored.yaml` or `strict_mode.yaml`) only up to
64 KiB (65536 bytes). A larger file loads as no entries and counts as one
rejected pattern naming it. So does a file whose text is longer than 65536
characters with each alias (`*name`) written out as the string it stands for,
and one that declares its own tag handle with a `%TAG` directive. Track and
untrack refuse such a file with HTTP 400, and a volume or session start
refuses it, or a merge that would take a policy file past 64 KiB, with
`PolicyFileRefused` (`kind` `policy_file_unloadable`), writing nothing. An
entry that is not a string is now recorded by its type name, such as `<int>`.
After upgrading, check the rejected count on the Policy line of
`agent-coherence-status`: a rejected `tracked.yaml` also takes strict mode off
a strict path whose tracked entry was in it at the next coordinator start.
The S3 bucket policy `conditional_write_bucket_policy` emits has changed. If
you applied it, regenerate it with the same `prefix/*` your writer IAM policy
uses, not the `"*"` default. On the covered keys it refuses every whole-object
write (a put, a multipart completion or a copy) that sends neither `If-Match`
nor `If-None-Match`, among them AWS log deliveries
(CloudTrail, S3 server access logs, load-balancer logs), Terraform state, AWS
Backup restores, DataSync, `aws s3 cp`/`sync` and console uploads, and it
refuses every browser-form upload, so move those writers out of the covered
keys first. Then merge it into the bucket policy as the
[walkthrough](docs/usage/byo-substrate.md#provision-the-bucket-down-to-what-the-binding-needs)
shows, removing the statement with Sid `RequireIfMatchOnOverwrite`, and apply
the writer IAM policy `least_privilege_iam_policy` emits again too: its deny
now also names `s3:DeleteBucketPolicy`. The walkthrough also lists what the
policy does not cover, such as deletes and replication.
`gate()`, `check_fence()` and the MCP `swg_gate` now hold on a file whose
content the coordinator has never recorded, with and without a key, and keep
holding until someone writes the file through the coordinator. The read before
the gate records the content where it can, so expect the hold (`hold_cause`
`content_claim_absent`) on a file whose first edit through the coordinator was
started and never committed, and, on a coordinator that keeps its state in
Postgres, on every file a session first read with a shell command or named in
its read set. One write clears it (if another session is editing the file,
wait for its commit instead), and that write moves the file's version, so
every other session that read the file has to read it again. All three also
hold on every file against a Python coordinator from before 0.17.0, which does
not say whether it records a file's content, so restart a running coordinator
on this version when you upgrade its clients, and read again what you read
before the restart: a read after it can record other content at the version you
hold. As before, they hold on every file against the Node coordinator the
Claude Code plugin runs by default, which reports no ownership generation; no
write and no restart clears that. Against both, `gate()` and `check_fence()`
hold with `generation_unconfirmed`, and `swg_gate` refuses the `null`
`owner_generation` that `swg_read` returns there with `missing_comparand`.
Also check these, where they apply to you (each is under **Fixed**):

- A file first met without a hash, such as one a Bash command read, now has
  its content recorded by the next read that sends one. From then on, a change
  made to it outside the coordinator is reported, and in strict mode
  `write_cas()`, `write_cas_at()`, a one-file `atomic_publish()` and
  `swg_write_cas` refuse it.
- A volume class of your own passed to `gate()` or `check_fence()` must keep
  `_last_read_unrecorded`.
- A restore store of your own passed to `WorkspaceVersioner` must add
  `end_reads_of_restored_file` and accept `reads_ended` on
  `set_workspace_checkpoint_member_restore`. A repeated
  `POST /workspace/restore/register` can answer with `invalidated` above 0.
- A write through `CoherentVolume` keeps the file's permission bits, and fails,
  leaving the file as it was, when it cannot read or set them.
- `agent-coherence-migrate-rules --apply` exits `2`, changing nothing, when its
  lock file's name is a link or when the new settings file cannot be given the
  old one's permission bits.
- After a write raises, the other agents' copies are dropped, so their next
  read fetches. While a `state_log` or `content_audit_log` callback keeps
  raising, that read can raise too, where it used to answer from the old copy.

### Added

- **`gate()` takes `idempotency_key=` and `payload_digest=` and returns the
  key's record, never the effect's value.** With both, the effect runs only
  under a record of the key begun before it with the read it was decided
  from, and only when that record is durable; the call returns the record in
  state `unknown`, for you to settle once you know the effect's outcome. When
  the effect does not run, `EffectNotRun` (new in `ccs.core.exceptions`) or
  the hold's `StaleView` says what the key holds in `key_state`, one of
  `KEY_STATES`, with the begin's answer in `begin_outcome`. A hold sends a
  begin only after a forward move of the version or the ownership generation,
  which stores nothing. With a key, `effect` must do its work when called: a
  coroutine, generator or async generator function is refused before
  anything is read; when a plain function returns one of those objects or
  another awaitable that is not a future or a task, `gate()` raises
  `TypeError`, leaving the key's record `unknown`. It ends a coroutine,
  generator or async generator first, so one nothing started never runs, and
  the cleanup of a started one gets `GeneratorExit` up to eight times. The
  `TypeError` says whether `gate()` closed the object or some of it may still
  be running, as with an awaitable that has only `__await__`, an object
  another thread is running, or a coroutine it was awaiting that the function
  also kept and whose cleanup had to wait. If it may, make sure it cannot run
  before you settle the key. The guide lists what `gate()` does not see.
  When the call begins a record and does not run the effect under it, as when
  the record is not durable, look for the effect at its target, whatever key
  it went under, before settling the key: the store that admitted the key may
  have lost an earlier attempt that fired. Without the keywords, `gate()` still
  returns what `effect` returned and keeps no record. The guide's
  [`gate()`](docs/guide.md#with-a-key) section describes the states and what to
  do in each, and what a key does not prove.
- **`agent-coherence-action-lookback` counts past actions that fired after a
  declared input changed between decision and fire.** It reads two CSV
  exports, fired actions and input
  changes, and prints one JSON report of counts: actions that fired after a
  declared input changed, by input; actions with no declared input changed;
  "cannot tell" by reason wherever a timestamp or the change history cannot
  answer; and repeats on one operation ID. You declare the inputs (`--input`,
  `--global-input`) and the span the changes export covers
  (`--history-since`, `--history-until`); without a span, a missing change
  history makes the result "cannot tell", never "unchanged". The report names
  no operation ID, record key or input name unless you pass `--include-names`.
  The command uses only the standard library, opens no network connection and
  writes no file. It exits `0` when the report was written, whatever the
  counts, `1` on an internal error, `2` on a usage error and `4` when an input
  file cannot be read. The guide's
  [`agent-coherence-action-lookback`](docs/guide.md#agent-coherence-action-lookback)
  section describes the files, flags, report and reasons, and
  [`docs/usage/action-sheet.md`](docs/usage/action-sheet.md) is a sheet to fill
  in for each action before a run.

### Fixed

- **`gate()`, `check_fence()` and `swg_gate` hold on a file whose content the
  coordinator has never recorded.** The coordinator holds no content for a file
  it first met without a hash: a Bash command that reads it in a Claude Code
  session, a pre-read with no hash, an edit begun and never committed, or a
  `/session/begin` read set that names it. All three took its answer for such a
  file as "unchanged", so an effect fired although the file had been edited
  outside the coordinator between the read and the effect. They now hold with
  `hold_cause` `content_claim_absent`, as `POST /hooks/effect-fence` already
  did. **What changes for a caller:** such a file holds, changed or not, when
  the read before the check could not record its content (see the next entry),
  until it is written through the coordinator; reading it again or
  `reacquire()` alone does not clear it then. If another session is editing the
  file, wait: its commit records the content. Otherwise `reacquire()`, check
  that the bytes it returns are what the file should hold, `write()` them once,
  then read and decide again. The deny of `swg_gate` is `retryable: false` for this
  hold and carries that procedure as its `next_step`. A coordinator that
  reports a generation but does not say whether it records the file's content,
  as those before 0.17.0, now holds with `generation_unconfirmed`,
  `read_with_version_generation()` returns no generation there, and `swg_read`
  answers `owner_generation` `null`. A volume class of your own passed to
  `gate()` or `check_fence()` must also keep `_last_read_unrecorded`, or the
  call raises `InvariantViolationError` before the effect. Not changed:
  `effect_begin`, `swg_effect_begin` and `POST /hooks/effect-begin` still
  accept such a file.
- **The first read that sends a file's hash records the content of a file that
  has none recorded.** A file the coordinator first met without a hash (a Bash
  command that reads it in a Claude Code session, a pre-read with no hash, or a
  `/session/begin` read set that names it) kept no recorded content until
  someone wrote it through the coordinator, whatever read it later.
  `POST /hooks/effect-fence` held on it, as every gate would with the entry
  above, and that write made every other reader read again. Now the
  next read that sends the hash records it: a Claude Code Read, a
  `CoherentVolume` read, `swg_read` or a `POST /hooks/pre-read` with
  `content_hash`. The version does not move. A recorded hash is never replaced
  by a read, and none is recorded once the coordinator has admitted an edit of
  the file, because an edit that is open or ended without a commit can leave
  part of itself on disk. This holds for this package's coordinator when it
  keeps its state in SQLite, the default. One that keeps it in Postgres, and the
  Node coordinator the Claude Code plugin runs by default, still record content
  only when the read that first registers the file sends its hash, or at a
  commit. **What changes for a caller:** from that read on, the file is treated
  like one first met by a Read: a change made outside the coordinator is
  reported, and in strict mode refused, where it went unnoticed before:
  - in strict mode `write_cas()`, `write_cas_at()`, a one-file
    `atomic_publish()` and `swg_write_cas` refuse the file while it holds such a
    change, where they replaced it, or in `write_cas()` merged it. To keep the
    change, `reacquire()` and `write()` what it returns, then go on;
  - in either mode a read made after the change can no longer be the basis of
    an `effect_begin` or `swg_effect_begin`: strict mode refuses the read, warn
    mode refuses the begin. A begin on a read made before the change is still
    accepted, because a begin compares versions and never reads the file, so
    ask a gate first;
  - a substrate key first registered by a commit that lost follows the same
    rule: in strict mode, a later change to it made outside the coordinator
    raises `ViewWedged`.
- **A workspace restore now ends the reads of content it replaced when that
  content came from outside the coordinator.** Such a restore puts back the
  content the coordinator has on record, so the file's version did not move and
  no session was told: one that had read the replaced content kept its read, and
  its next edit was admitted, in strict mode too. Each session holding a file
  now loses its read when a restore writes that file. Strict mode refuses its
  next edit until it reads the file again, and warn mode warns at its next read,
  as after a commit. A restore that finds the file already right ends no read.
  **What changes for a caller:**
  - a session that had read only the captured content is asked to read again as
    well;
  - a client that writes the files itself ends their reads each time it
    registers a member that is not recorded `restored`, and each time it records
    one `restored`, `held_unconfirmed` or `target_lost`. A request sent twice
    asks the readers again, so `POST /workspace/restore/register` can answer a
    retry with `invalidated` above 0;
  - a restore store of your own passed to `WorkspaceVersioner` must add
    `end_reads_of_restored_file` and accept `reads_ended` on
    `set_workspace_checkpoint_member_restore`.

  Not stopped: an edit admitted before the restore, and a compare-and-swap write
  that is checked by version alone.
- **A read no longer ends the same session's edit of the file.** When one
  session sent a read and an edit of one file at the same time, the read could
  finish last and turn the edit's write claim into a read grant. The edit then
  ran without its claim and its commit was refused. The read now leaves the
  claim in place.
- **A substrate `commit()` no longer reports a write as complete when the
  coordinator records no content for the key.** After a commit whose bytes were
  already in the substrate, the check that the coordinator recorded them passed
  for a key with no recorded content, so `commit()` returned a converged result
  at a version that did not record the bytes. The check now asks the coordinator
  to compare the bytes' hash with its record. **What changes for a caller:** when
  the coordinator cannot say, because it records no content for the key or does
  not serve `/basis/check` (a Python coordinator before 0.17.0, or the Claude
  Code plugin's Node coordinator), `commit()` raises `CommitUnconfirmed` with
  "The change is made" in its message: the bytes are in the store, so do not
  make the change again.
- **A refused `swg_gate` says how to recover every input together.** Its
  `stale_view` refusal, the server instructions and the tool descriptions told
  an agent to call `swg_reacquire` first. A `swg_reacquire`, or a
  `swg_write_cas` of any file, ends the reads `swg_gate` relies on for every
  other file, for every caller of the server. Two inputs recovered one at a time
  and gated afterwards never both passed, and two callers that each reacquired
  first could refuse each other for ever. The refusal now carries a `next_step`:
  read every input again, reacquire once only if a read returns
  `owner_generation` `null`, then read them all again, decide again and gate
  each file, and stop after a fourth refused round. The hold on a file with no
  recorded content (`content_claim_absent`) keeps its own procedure, which goes
  first when several files were refused, since it ends by reading every input
  again, and now says how to clear a refused read of another file, which it
  used to answer by starting over without end. Both also say to settle
  `rejected` an effect key begun for the action and never fired. The server
  instructions and the begin, settle and gate descriptions now say never to fire
  under a key you settled after `durable` `true`, which could send the effect a
  second time beside an agent on the next retry key.
  `effect_reconciler_only` now says not to fire the effect under any key until
  the key is settled. The
  `missing_comparand` refusal names the cases a `swg_reacquire` does not clear,
  a coordinator from before 0.17.0 among them, and repeats the recovery at most
  twice more before the agent reports. This entry changes no `reason`,
  `recover`, `retryable` or `hold_cause`.
- **The MCP server's restart advice says what a restart does to effect keys.** A
  restarted server is a new session, and only the session that began a key
  settles it, so a restart left every open key to a reconciler, and no refusal
  said so. When the coordinator is gone, `coordinator_unavailable` from every
  tool but `swg_effect_settle` now tells the agent to settle first each key
  whose outcome it knows, which a coordinator that was only slow still records,
  and to name the others in its report. The agent then asks `swg_status`: when
  the coordinator answers there with its tracked paths, it was only slow and no
  restart is needed. A `swg_effect_settle` refused this way is then sent once
  more, and after a `swg_write` the agent releases the path, since the write may
  have taken its write grant. A refused session (`recover:
  restart_session`) now carries a `next_step` with the same report, from every
  tool that can answer it. `effect_not_owner` says what to do when the key is
  already settled, when it is not, and when the server restarted.
- **`effect_payload_mismatch` no longer strands a step whose payload was
  reworded.** It told an agent to stop and report on a key settled `rejected`,
  with no way on. An agent that has the exact payload the key was begun with now
  begins the key once more with it and follows that answer. Otherwise it still
  stops and reports, and the refusal now says when the next retry key may be
  begun: once a person says that the rejected record is of this effect, and that
  it did not happen and cannot still happen.
- **Three refusal details say what they left out.** The detail of an
  `invalid_path` begin names the basis path it refuses. The refusal of a read
  while another session's commit reaches disk, from `CoherentVolume` and
  `swg_read`, says to read again with no `reacquire()`, which drops every hold
  and can return the old content, and says when one is needed. The
  `cas_exhausted` detail no longer names a planned version.
- **`effect_basis_stale` from `swg_effect_begin` names an input passed without
  its `registration`.** After a `swg_read` refused because the file was edited
  outside the coordinator, and one that succeeds once the edit is undone, a
  begin that passes the second read's `version` and `owner_generation` without
  its `registration` is refused. The refusal named only an input that moved or
  that had no `owner_generation`. Its `next_step`, the tool's description and
  the guide now name this cause too, and the `next_step` says to pass the
  `registration` the last read returned. The `next_step` also stops an agent
  whose inputs keep moving after a fourth refused begin of the key.
- **`effect_input_invalid` from `swg_effect_begin` says not to shorten a retry
  key.** Its `next_step` told an agent to fix the input and send the call again.
  For a retry key over 255 bytes, or a key the agent was given, that made
  another key, whose begin is admitted, so the effect could run under two keys.
  It now says to report such a key and not to fire.
- **`swg_effect_begin` refuses an input with no `owner_generation`.** For
  about 5 seconds after a session's own commit, and at any time on a tracked file
  outside `SWG_MANAGED`, `swg_read` can return bytes that are not the content of
  the version it names, with `owner_generation` `null`: after a compare-and-swap
  whose disk write failed, or an edit made outside the coordinator. A begin that
  named that read was admitted, so the record said the effect was decided on
  content the agent never saw. The begin now answers `effect_basis_stale` and
  lists the input in `stale_members`; a key that already has a record still
  answers by its record. **What changes for a caller:** a basis that passes only
  `path` and `version` is refused, and so is the `null` that `swg_read` of a
  managed file can return after a peer's commit, which `swg_gate` already
  refused. The refusal's `next_step` gives the recovery: `swg_reacquire`, then
  `swg_read` every input. That does not clear a tracked file outside
  `SWG_MANAGED` that was edited outside the coordinator: there the `next_step`
  ends in a report, and the begin is refused until that content is committed
  through the coordinator, for example with `swg_write`, or the edit is undone.
- **`CoherentVolume.effect_begin` and `POST /hooks/effect-begin` refuse a read of
  bytes that are not the version it names.** In 0.17.0 and 0.17.1 a basis member
  built from such a read, as the guide's recipe with
  `read_with_version_generation` builds it, was admitted: a file edited outside
  the coordinator, or a compare-and-swap whose disk write failed, could be
  recorded as the reason for an effect that was decided on other content. The
  begin now answers `effect_basis_stale`, stores nothing, and lists the member in
  `stale_members`; a key that already has a record still answers by its record.
  **What changes for a caller:** `last_read_registration`, and the
  `registration` of a pre-read answer, name no record when the bytes read are not
  the recorded content, so a basis check or commit built by hand from that read
  holds with `basis_member_replaced`. A member with no registration is refused by
  the volume, or over HTTP the session, that read the other bytes; after it reads
  the right ones, that can refuse a sound member once, and reading again clears
  it. A member with only a path and a version is still accepted. Not refused: such
  a member passed by another session, a member that carries the registration of
  another read, and a file the coordinator holds no content for. The guide shows
  how to have the bytes themselves compared first, with `check_basis`.
- **A content hash sent or recorded in uppercase, or with a trailing newline, no
  longer makes a read look like a read of other bytes.** The coordinator accepts
  and records such a hash, and compared it as text: `POST /hooks/pre-read`
  answered `"hash_differs": true` for the recorded bytes, a strict-mode read of
  them was denied, and a `CoherentVolume` gave no confirmed version for the file
  until the next commit. Both hashes are now compared by value. The hash is still
  recorded as sent, so a basis check that names the content hash still holds for
  such a version until a commit records the lowercase one.
- **`CoherentVolume.get_effect_record()` raises `CoordinatorFailed` when the
  coordinator cut the read short or failed inside it.** It raised the base
  `CoherenceError`, so only the message said that the same read may be sent
  again. `CoordinatorFailed` is a subclass, so a handler for `CoherenceError`
  still catches it.
- **`swg_effect_begin` no longer tells an agent to fire on a record that
  would not survive a restart.** Its answer for a `durable: false` admission
  said to fire the effect once now. It now says not to fire, to look for the
  effect at its target first, to settle the key or report it, and after a
  `rejected` settle to tell the user or host the effect was not fired. A
  coordinator on the in-memory registry or a SQLite store kept in memory
  answers `durable: false` to every begin. Two refusal next steps no longer
  lead there either. `effect_input_invalid` now says to fire the effect only
  when a begin answers state unknown and `durable=true` and it has not fired
  yet. After a lost begin (`commit_unconfirmed`), the agent fires on an
  admitted begin only when it answers `durable=true`; on `durable=false` it
  looks for the effect at its target first.
- **No policy entry stops the policy loading, whatever its value.** An
  entry that is not a string is recorded by its type name, such as `<int>`,
  and never converted to text. A file holding a value PyYAML's safe
  constructors cannot build loads as no entries and counts as one rejected
  pattern naming it, as a file that is not valid YAML does; track and
  untrack refuse it with HTTP 400, and a start with `PolicyFileRefused`.
- **The key rotation docs no longer claim more than the rotation does.** The
  0.17.1 notes, `docs/security.md` and the `SecretRotationRefused` docstrings
  said a refused rotation changes nothing. A refusal keeps the old key but can
  still change `.coherence`. Taking the workspace lock creates an empty
  `server.pid` if there was none. When the rotation refuses because
  `server.pid` was replaced while it wrote the new key, it has already emptied
  the file it locked and removed the temporary key files an earlier rotation
  left. The rotation itself is unchanged. `agent-coherence-coordinator --help`
  now gives the exit codes of `--rotate-secret`: `0` when the new key is
  written and confirmed; `2` when it refuses, cannot write the key, or wrote
  the new key but could not confirm that no coordinator kept the old one; `1`
  when no `--root` is given and no git repository is found. The docs now also
  say that:
  - a failure before the rename tries to remove any temporary file it wrote,
    and the next rotation that passes its checks removes the ones earlier
    rotations left;
  - `CoherenceDirRefused` also covers a `.coherence` that is not a directory,
    or that holds a FIFO, socket or device, not only a link;
  - off macOS, the plugin's Node coordinator can run without the workspace
    lock even where `perl` or `flock(1)` is installed, when the helper it
    uses cannot lock the file or fails;
  - a refusal names the step that stops a serving coordinator, with its pid
    only where `server.pid` gives one, and its `detail` can carry the
    operating system's error message;
  - code the host runs during a rotation, such as a signal handler, an audit
    hook or the logging setup, can raise out of it before or after the
    rename. An exception raised from the warning about a failed close of
    `server.pid`, which comes last, replaces a `SecretRotationRefused` or a
    `SecretRotationUnconfirmed`. A return or a `SecretRotationUnconfirmed`
    says the key was replaced, and a `SecretRotationRefused` or a
    `CoherenceDirRefused` that it was not; any other exception says neither.
- **`agent-coherence-coordinator --help` no longer sends you to a migration
  runbook that does not exist.** The `--prepare-for-migration` help said to
  run it before switching the coherence backend between Python and Node, and
  named a v0.1.1 runbook. The flag converts no store: it drains and stops a
  running Python coordinator, and a workspace stays on the coordinator that
  created its store, since each refuses a store the other created. The help
  now says what the flag does. The flag itself is unchanged.
- **The guide names the effect features the plugin's Node coordinator does
  not serve.** Its section on a volume on the Node coordinator, its limits
  list and its map of the surfaces now say that the Node coordinator has no
  effect-outcome record and no HTTP effect fence: only this package's
  coordinator serves `POST /hooks/effect-fence`, and the record from 0.17.0.
  The section also says how a plugin workspace selects this package's
  coordinator before its first session, and that neither `gate()` nor
  `swg_gate` can confirm a grant on the Node coordinator.
- **A bearer with a non-ASCII character gets `401`.** The coordinator
  compared the presented key as text with `hmac.compare_digest`, which raises
  on a non-ASCII character, so such a request got no answer: the connection
  closed, `auth_401_total` did not count it and the server printed a
  traceback. Both sides are now compared as UTF-8 bytes, so the request gets
  the usual `401` and is counted. A `hook.secret` edited to hold a non-ASCII
  character no longer breaks every request: a bearer that is not exactly that
  key gets `401`.
- **Refused requests no longer keep an idle coordinator running.** A request
  refused at the Host check (`403`) or for a missing or wrong key (`401`),
  such as one from a client still holding a key a rotation retired, refreshed
  the idle timer, so it kept the coordinator from stopping after
  `idle_shutdown_sec`. Only a request that passes both checks counts as
  activity now, including one answered `404`.
- **The first `hook.secret` is synced to disk.** A first start wrote the key
  without syncing the file or `.coherence`, so a power loss soon after could
  leave the file empty or missing, and every later start refuses an empty one.
  A Python coordinator's first start now flushes the key to disk while the
  file holds all of it (`F_FULLFSYNC` on macOS, falling back to `fsync`;
  `fsync` elsewhere), then syncs `.coherence`, as a rotation does. If that
  flush fails, the file is removed and the `OSError` is raised; if only the
  sync of `.coherence` fails, a warning names it and the key is kept.
- **The drain refusal names no reason.** While `--prepare-for-migration`
  drains a coordinator, it refuses new write initiations with `503` and the
  error `coordinator is stopping; it refused this request and recorded nothing. Retry once a coordinator serves this workspace again.`
  The old text named a backend migration, but the same drain runs before a
  key rotation, and nothing restarts the coordinator by itself afterwards. The
  status and the refused routes are unchanged.
- **The docs say when an effect identity may be shared and when a key may be
  settled `rejected`.** The guide told callers to derive the owner from "a
  name the caller keeps" and to settle a key `rejected` when the provider had
  no record of the effect. A pool of workers could then share one owner, and
  one worker could settle `rejected` a key another was still firing, so the
  next attempt fired the effect a second time. The guide now says an identity
  that begins keys is used by one process at a time, that a second worker
  handed the same job uses its own identity and the same key, and that a key
  is settled `rejected` only when its effect did not happen and cannot still
  happen. That rule has its own
  [subsection](docs/guide.md#settling-a-key-rejected), which the refusal
  rows, the reconciler's section and the MCP section link to. The MCP
  server's instructions and `swg_effect_settle` description, and the
  `agent-coherence-effect-settle` help, say the same. The effect-outcome
  record itself is unchanged.
- **The MCP server's rules reach the model under Claude Code's default cut.**
  The server's instructions ran to 9,763 characters. Claude Code's
  documentation says it cuts server instructions, and the description of each
  tool that loads upfront, at 4,096 characters (2,048 before Claude Code
  2.1.296), and the model sees only the text before the cut. At 4,096 the model
  lost the handoff rules, every recover-verb explanation, and the scope and
  trust limits; at 2,048 it lost the rule that every caller of the server
  shares one owner for its effect keys and the rule on when to settle a key
  `rejected`. The instructions now fit in 4,096 characters and put the
  `stale_view` recovery, the `swg_gate` rule and the effect-record rules in the
  first 2,048. Each verb only one tool returns is explained in that tool's
  description: `swg_gate` says how to recover a call whose
  `expected_generation` is `null` (pass the number if the read had one; if it
  had none, reacquire, read and decide again, and report it if the generation
  is still `null`); `swg_write` says to read again
  while another session's compare-and-swap commit lands; and `swg_effect_begin`
  and `swg_effect_settle` say every caller of the server shares one owner. The
  instructions and the `swg_effect_begin` description say to fire an effect
  only when the begin's record is durable and the agent has not fired it yet;
  for a record that is not durable they say not to fire and to look for the
  effect at its target before settling.
  Tests read the registered server and check both limits. Tool names,
  parameters, results, refusal reasons and recover verbs are unchanged.
- **`agent-coherence-action-lookback` no longer prints a typed value in a
  usage error, and says when stdout cannot take the report.** A usage error
  quoted a stray argument, or the value given to a flag that takes none, and
  either could be an input name, operation ID or record key. Usage errors now
  name flags only: a stray argument reads `unrecognized arguments`, and a value
  given to `--include-names` reads `argument --include-names: invalid value`.
  A closed stdout exited `0` with no report, and a reader that left before
  the report exited `120` with Python's own flush error; both now exit `1`
  with `cannot write the report to stdout`. With stderr closed, a failure no
  longer prints anything to stdout, and a stderr whose reader left no longer
  turns the exit code into `120`. On POSIX systems Ctrl-C prints
  `interrupted` instead of a traceback and still ends the command by SIGINT,
  so a shell reports `130`. Empty lines before the header row are skipped, as
  they already were between rows; a file whose first line was empty was
  refused for a missing required column. No exit code was added, and the
  report is unchanged.
- **`swg_gate` no longer tells an agent to restart a coordinator that works.**
  A call whose `expected_generation` is `null` was refused with a detail that
  said the coordinator does not report generations and should be restarted.
  A peer's commit that makes the agent's view invalid gives a `null` too, and a
  reacquire clears that one. The detail and the tool's description now state one
  recovery: if the read the agent decided from returned a number, pass it; if
  it returned `null`, or its values are lost, reacquire, read every file the
  decision used, decide again and gate each with the new values; if the
  generation is still `null`, do not take the action and report it. Every file
  is read again because a reacquire of one ends the read grant on the others.
  The refusal's `reason`, `recover` and `retryable` are unchanged.
- **The MCP effect tools say how to name a key, and what a lost settle or a
  missing answer means.** Some of the text an agent followed could lead to a
  second firing. It was told to choose the key, and to retry a `rejected` effect
  under "a new key", so two agents given one step could use two keys. The text
  now says that the key names the effect, never the agent or the attempt, that
  every retry starts from that key, and that only once the effect's latest key
  is settled `rejected` does a retry take a new one: the first key plus `/2`,
  then `/3` in its place. A retry key, or a key the agent was given, that is
  over the 255-byte limit is reported and never shortened, since the coordinator
  admits the shorter key as another effect. An agent that fired and then meets
  `effect_key_rejected` stops until it finds, or is told, that the effect did
  not happen and cannot still happen: another caller of the same server may have
  settled the key too early. The steps after `effect_outcome_unknown` and
  `effect_reconciler_only` now say when the agent may begin the key again. The
  next step after `effect_outcome_unknown` did not say that another caller of
  the same server may be firing the key, nor that the server would accept a
  settle from the wrong caller; now it does, and it says to report the key when
  the agent cannot tell. After a settle whose answer was lost, the agent is told
  to compare the recorded state with the outcome it sent, to report the key when
  they differ, and to stop when a second settle is lost. An admitted begin that
  answers `durable: true` says to fire unless the agent already fired the effect
  or sent a settle for its key. A begin or settle that gets no answer at all is
  sent again unchanged, once. The `swg_effect_begin` and `swg_effect_settle`
  descriptions said that no refusal records anything; they now say that
  `commit_unconfirmed` may have. The guide and the
  `agent-coherence-effect-settle` help agree. Tool names, parameters, results,
  refusal reasons and recover verbs are unchanged.
- **More refusals of the MCP tools say what to do next.** `cas_exhausted`,
  `commit_preempted`, `io_error` and, except from `swg_write`, `internal_error`
  answered with a reason and no next step. `cas_exhausted` now says to stop,
  report the path and not write it by another route. `commit_preempted` says
  that the content did replace the file, that another agent's change may be
  lost and has to be reported, and how to record or merge what is on disk. Each
  tool's `io_error` says what that tool had and had not done when the disk
  refused it, and `internal_error` that only a `swg_read` may be sent again.
  Three refusals whose recover verb pointed at the wrong act have a next step
  of their own. A refused `swg_read` says to wait and read again before any
  `swg_reacquire`, which drops every hold and returns the old content while
  another session's commit is reaching disk. `view_wedged` says how to clear
  it. A compare-and-swap that meets another holder says to poll `swg_status`,
  since each resend counts toward `cas_exhausted`. The server's instructions no
  longer explain the recover verbs whose refusals always carry a next step.
  Refusal reasons, recover verbs and `retryable` values are unchanged.
- **The MCP texts say which writes `swg_write` does not check.** The
  `stale_view` check compares a file with what the server last read or wrote,
  for all its callers together. No tool description or server instruction said
  that a write is admitted over another writer's change when the server has not
  read or written the file since it started, when the file is not managed, or
  when it was deleted since the read. Nor did one say that a caller's older
  content is admitted after another caller of the same server wrote or
  reacquired the file. The `swg_write` description and the guide now do. They
  and the instructions say to read or reacquire an existing file right before
  writing it and to build the content from that. `swg_write_cas` says that it
  does not see an outside edit of a file that is not managed, and that
  `retryable: false` on a `version_mismatch` forbids only sending the same call
  again. The check itself is unchanged.
- **The refusals the MCP effect tools share with other tools say not to fire,
  and an admitted begin says when it is not fired.** A begin refused for a
  reason the other tools share, such as `coordinator_unavailable` or
  `internal_error`, had no next step that spoke of the effect. It now has one
  that opens by saying not to fire it, and a settle's by saying not to fire it
  again. A begin that answers `durable: true` names the cases in which the
  effect is not fired: a retry key whose previous key is not known to be
  settled `rejected`, an earlier firing not known to have failed for good, and
  an effect whose outcome could not be told after a `durable: false` answer.
  The `swg_effect_begin` description says so too, since a host may pass its
  model only an answer's structured result. The texts for `durable: false` say
  when the effect may be begun again, and from which key. The
  `swg_effect_settle` description says who settles a key. The
  `swg_effect_begin` description gives the bounds of `basis`, 1 to 64 inputs,
  and says to report an input that `swg_read` returned at version `0`, which no
  begin accepts, rather than change its version or leave it out. A settle
  refused for its own input has its own next step. The `settled_as` parameter lists its two values in the
  tool's schema, and any other value is answered as before. Tool names,
  parameters, result fields, refusal reasons and recover verbs are unchanged.
- **`agent-coherence-action-lookback --help` exits `0` when its reader has
  left, or stdout cannot take the text for another reason.** It exited `120`
  with Python's error on stderr. The guide and the module's docstring now also
  say that a reader that leaves before the report ends may already hold the
  start of it, so a script discards stdout on any exit but `0`.
- **An agent that deletes a `CCSStore` item reads the new value once the item
  is put back.** When another agent put the same namespace and key again, the
  deleting agent's `get()` still answered from its cached copy of the old item:
  always under `lazy`, the default, and until that copy expired under `lease`
  and `access_count`. A delete now drops every agent's cached copy, the
  deleting agent's included, and also the copy of an agent whose write grant
  crash recovery had already reclaimed.
- **An agent whose grant crash recovery reclaimed reads what others write
  afterwards.** The reclaim left the agent's cached copy in use, and no later
  write by another agent invalidated it. The agent kept reading its old value:
  until it wrote the item itself under `lazy`, the default, and until the copy
  expired under `lease` and `access_count`. On a default `CCSStore` it took an
  agent that was the only one with a current copy of an item, such as its writer
  before anyone else read it, and that then stayed silent for at least 120 store
  operations or kept reading its copy for at least 900. A reclaim now drops that
  agent's copy, so its next read fetches. This applies to `CCSStore`,
  `CoherenceAdapterCore` and the LangGraph, CrewAI, AutoGen and OpenAI Agents
  adapters. On the last, `peer_mutated_since_read()` missed those writes; it now
  returns `True` from the reclaim until the agent next reads or changes the
  session, whether or not another agent wrote. `SimulationEngine` runs the same
  sweep and drops the copy too, so a run with crash recovery on no longer counts
  stale reads that a reclaim caused. For its `blind` strategy, a benchmark floor
  that never refetches, it now counts every read of an old version as stale; it
  left out the reads of a copy already marked invalid.
- **A substrate `commit()` no longer answers "no write landed" about a write
  that may have landed.** `CoordinatedSubstrate.commit()` raised
  `CasVersionConflict` in three cases where the store had taken the write, or
  could have: the coordinator refused to record it because a peer's commit came
  first; the write was not confirmed and another write had followed it; and, on
  S3, boto3 had resent a PUT whose answer was lost and S3 refused the second
  copy because the first had landed. A caller that did what that error asks,
  re-read, re-merge and retry, could make its change twice: under a warn policy,
  a line appended just before a peer's went in again after it. The first two
  raise `CommitUnconfirmed` now, and the third is re-read and completes when the
  write is there. `CasVersionConflict` from `commit()` now means that nothing of
  that commit was written.
  - **`CommitUnconfirmed` replaces other errors too:** a record refused for any
    other reason, such as another client holding the write claim, and a store
    that also fails the re-read, were a plain `CoherenceError` or the driver's
    own error. A 5xx answer to an S3 PUT, except 501 and 507, was boto3's
    `ClientError`; the object is re-read now, and the PUT sent once more if the
    object still has the old ETag. If the object is not there, as after a create
    that S3 throttled, `commit()` raises `ViewWedged`, as it did for a lost
    connection. The last error S3 or Postgres gave is the `__cause__` of both.
  - **A Postgres write that was not confirmed, whose row did not change,** as when
    the server had closed an idle connection, was a `CasVersionConflict`. It is
    `CommitUnconfirmed` now, because the write can still arrive. The recovery steps
    say when to make the change again.
  - **The message says which case it is.** "The change is made" means that the
    store had the write: do not make the change again. Without those words,
    `reacquire()` and look for the change before each further try, and make it
    again only if it is not there and no other writer can have undone it on
    purpose. If the bytes cannot show it, as with a counter, stop and report it.
  - **If your code catches only `CasVersionConflict` and `StaleView` around
    `commit()`, handle `CommitUnconfirmed` too.** The
    [recovery steps](docs/usage/byo-substrate.md#after-a-commitunconfirmed) say
    how.
  - **`CoherentRow.cas_write()`** returns `CasConflict` for a lock or statement
    timeout, a deadlock or a serialization failure, where it returned
    `CasUnknown`: the server rolled the write back. An error that is not the
    server's while the COMMIT is in flight, such as a deadline your own signal
    handler raises, is `CasUnknown`, where it was a plain `CoherenceError`.
  - **An interrupted Postgres write is rolled back.** After Ctrl-C the `UPDATE`
    stayed in an open transaction. The next read showed the change and then rolled it
    back, or the next write committed it.
  - **`CoherentObject.cas_write()` and `cas_write_if_changed()`** return
    `CasUnknown` for a 5xx other than 501 and 507, where they raised boto3's
    `ClientError`, and for any error answered to a PUT that boto3 had resent. The
    result's `error` holds boto3's error. Code that backs off on a `ClientError`
    around these calls must check the result instead.
  - **The `ViewWedged` messages say what helps.** The one for a substrate that
    moved without the coordinator said to `reacquire()`, which does not clear that
    and can hide another client's write claim. It now says to `read()` once more
    and then stop and report it.
  - **A key found gone can be created again with the bytes last read.** After
    `read()` or `reacquire()` raised `KeyError`, or `commit()` raised `ViewWedged`
    because the row or object was not there, such a `commit()` returned success and
    stored nothing. It stores them now.
  - **A workspace restore of an S3 object** whose PUT boto3 had resent, and S3 then
    refused with a 412, said that no write was made although the first copy could
    have landed. If the object holds the restored bytes, it now reports the replaced
    content as `not_recorded`.
- **A write through `CoherentVolume` keeps the file's permission bits.** Every
  write replaced the file with a new one of mode `0644` less the umask, so a
  script lost its execute bit. The new file now gets the old one's read, write
  and execute bits before any content goes in, and its group and owner where the
  system allows it. When the group cannot be kept, the new file's group and
  everyone else get only the bits that both had. This applies to `write()`,
  `write_cas()`, `write_cas_at()`, `commit_if_basis()`, `atomic_publish()` and
  the MCP server's `swg_write` and `swg_write_cas`. A file that a write creates
  still gets `0644` less the umask. A write keeps the mode it finds, so a file
  whose mode an earlier write changed needs it set once more. When the old mode
  cannot be read, or the system refuses to set it, the write now fails and the
  file stays as it was. Access control lists, extended attributes and the
  set-user-ID and set-group-ID bits are not kept.
- **After a write raises, every agent reads what the registry holds.** A write
  can raise after it has taken the other agents' grants, or after it has
  landed. A `state_log` or `content_audit_log` callback that raises does it. So
  does, outside `CCSStore`, a crash recovery sweep that another thread runs
  between the grant and the commit. In `CoherenceAdapterCore` and the
  LangGraph, CrewAI and AutoGen adapters, text that cannot be encoded as UTF-8
  does it too. The other agents then kept their old copy. Under `eager` and
  `broadcast` the next successful write corrected it. Under the others it did
  not: they read it until they wrote the item themselves under `lazy`, the
  default, and until the copy expired under `lease` and `access_count`. The
  writing agent could also keep reading its own old copy after its write had
  landed. The copies are now dropped when the write raises, so the next read
  fetches. Errors reach the caller as before. On the OpenAI Agents adapter,
  `peer_mutated_since_read()` missed such a change and the later ones; it now
  returns `True` for each agent whose grant the change had taken. A write also
  no longer raises "dictionary changed size during iteration" after it has
  landed when another thread registers an agent meanwhile.
- **An agent does not go back to an old copy that another thread has just
  dropped.** A write by another agent, or a crash recovery reclaim, could land
  on another thread while the agent was reading or writing the same item. The
  agent then stored its older copy again after the drop. Under `eager` and
  `broadcast` the next write by another agent corrected it. Under the others no
  later write did: the agent read the old value until it wrote the item itself
  under `lazy`, the default, and until the copy expired under `lease` and
  `access_count`. A copy that a fetch or a write brings is now stored before
  another agent's write or a reclaim can land, and a read answered from the copy
  no longer puts back one that was dropped meanwhile. This applies to
  `CoherenceAdapterCore` and the LangGraph, CrewAI, AutoGen and OpenAI Agents
  adapters. On the last, `peer_mutated_since_read()` missed the later changes;
  it now returns `True` for them. `CCSStore` runs one call at a time and was not
  affected.
- **`CoherenceAdapterCore.write_cas()` no longer loses an accepted write.** When
  several threads acted as one agent, or another agent wrote under `eager` or
  `broadcast`, `make_content` could be given the new version of the agent's copy
  while the text was still the old one. What it built on that text was accepted,
  and the other update, also accepted, was gone without an error. The text is
  now stored before its version. `make_content` can still see a text newer than
  its version; that commit is refused and tried again.
- **The provisioning and upgrade scripts for a Postgres store set their
  transaction's `search_path` to `pg_catalog`,** so a name they do not qualify
  is found there whatever the session's own path is.
- **`agent-coherence-migrate-rules --apply` keeps the settings file's permission
  bits.** It replaces `.claude/settings.local.json`. The new file now gets the
  old one's read, write and execute bits before any content goes in, and its
  group and owner where the system allows it. When the group cannot be kept, the
  new file's group and everyone else get only the bits that both had. A settings
  file that the command creates still gets the usual mode. The temporary file it
  writes is always a new one with a random name, so no other file is written to.
  It also exits `2`, changing nothing, when its lock file's name is a link or
  when the new file cannot be given the old one's bits. The command keeps the
  mode it finds, so check the file's mode once after upgrading if you had set it
  yourself. Access control lists and extended attributes are not kept; set them
  again where you use them.

### Security

- **An artifact id now keeps each scope label and the key apart.** `CCSStore`
  derives an item's artifact id from each label of its scope (`namespace[1:]`)
  and from the key. `artifact_uuid`, `DiagnoseCallback(scope=)` and
  `build_key_index(scope=)` now also take the labels as a tuple.
  A pair whose labels and key are all non-empty and without `:` keeps its id,
  apart from the string subclasses described below. Any other pair, such as one
  with the state key `plan:v1`, gets a new id from a versioned form that
  length-prefixes each label and the key; a `CCSStore` item of such a pair also
  gets a new name, which appears in `record_to` manifests and basis member
  paths. A string subclass is now read by its string value, so a `(str, Enum)`
  member passed to `artifact_uuid`, used as a scope of `DiagnoseCallback` or
  `build_key_index`, or used as a key in `CCSStore.batch` gets the id of its
  value, and in `CCSStore` the name of its value. This changes the id of a
  member that formats differently from its value. `DiagnoseCallback` and
  `build_key_index` still read a graph's state key as `str(key)`.
  An id that changed no longer matches one recorded before the upgrade, or
  computed by a process on an earlier release: in a `state_log`, a
  `content_audit_log`, a `record_to` trace or a `ccs-diagnose` report.
  `artifact_uuid` still reads a string scope as `:`-separated labels; pass the
  tuple when a label may contain `:`. It raises `TypeError` for a scope that is
  neither a string nor a tuple and for a key or label that is not a string. So
  does a `PutOp` that stores a value under a non-string key in
  `CCSStore.batch`. A `DiagnoseCallback` raises when it is built with a scope
  that `artifact_uuid` refuses.
- **A committed policy file is read with a size cap, and the text built from
  it is bounded.** The Python coordinator reads `tracked.yaml`, `ignored.yaml`
  and `strict_mode.yaml` only up to 64 KiB, when it loads the policy, when a
  track or untrack writes to one, and when a volume or session start merges
  its globs. Before it builds any entry, it counts the characters a file's
  text holds with each alias of a string written out, and refuses a file past
  65536 characters as not valid YAML; it refuses a `%TAG` directive the same
  way. A rejected entry is recorded and logged as at most its first 200
  characters and its length, with each character that is not printable
  escaped. A file's rejected entries are logged one by one up to ten and then
  counted in one line, and the warnings for ignore entries that strict mode
  overrides and for patterns that go through a link name at most ten each.
  What a committed policy file says still decides the policy. The plugin's
  Node coordinator applies the same bounds in plugin releases after 0.8.0.
- **A key rotation no longer reports success while a coordinator without the
  workspace lock may have kept the old key.** Where the plugin's Node
  coordinator cannot take the workspace lock, it writes its lines into the
  same `server.pid` the rotation locked and emptied, so the check that
  `server.pid` is still the file the rotation locked passed. The rotation now
  also reads `server.pid` through its lock on each side of the rename:
  - Before the rename, lines there make it refuse with the old key in place:
    `node_coordinator_running` when they name the plugin's Node coordinator,
    `workspace_lock_unavailable` otherwise, and when the file cannot be read.
  - After the rename, lines there, or a failed read, raise
    `SecretRotationUnconfirmed`, with the new key in place;
    `agent-coherence-coordinator --rotate-secret` exits `2`.

  Before emptying `server.pid` the rotation also reads it again: lines such
  a coordinator published since the rotation checked that no coordinator
  serves make it refuse rather than be erased, and an already empty file is
  left alone, so the checks around the rename still see a later write. Still
  not seen: lines that land between that read and the emptying of lines a
  stopped coordinator left, and lines published only after the check that
  follows the rename. The `rotate_secret` docstring now names every refusal by
  its cause.
- **The S3 bucket policy the library emits requires a conditional write.**
  `conditional_write_bucket_policy` emits two Deny statements over the covered
  keys that bind every principal. One refuses a whole-object write
  (PutObject, CompleteMultipartUpload, a copy's destination) that sends
  neither `If-Match` nor `If-None-Match`, using `Bool` on
  `s3:ObjectCreationOperation` and `Null` on both header keys; the binding's
  own creates and overwrites still succeed. The other refuses browser-form
  (POST) uploads. `least_privilege_iam_policy` also denies
  `s3:DeleteBucketPolicy`. The shapes follow AWS's documented condition keys
  and are checked against a model of AWS's condition rules, not a live
  bucket, and they are for AWS S3 only. The
  [walkthrough](docs/usage/byo-substrate.md#provision-the-bucket-down-to-what-the-binding-needs)
  lists what the policy does not cover.

## [0.17.1] - 2026-12-22

**A workspace's access key can be replaced with `agent-coherence-coordinator --rotate-secret` while no coordinator serves it; `--prepare-for-migration` ends a coordinator that a 0.16.1 stop left holding the workspace lock; and a `.coherence` at any depth, or another name made by a hard link for a file in the workspace's `.coherence`, is refused as coordinator state.**

**Upgrade note:** the registry schema is unchanged (11), so a 0.17.0 store opens as it is and 0.17.0 still opens a store this release has written. From 0.16.1 or earlier, follow the 0.17.0 upgrade note below: back up `.coherence/` before the first start. Plugin 0.8.0 stays the plugin to pair with this release. A path with a `.coherence` component at any depth, in any
letter case or with trailing dots or spaces, is now coordinator state, and
a hard-linked copy of a state file is refused. A `CoherentVolume` method
raises `WorkspacePathRefused` (`kind` `coordinator_state`) for a directory of
yours named `.coherence` below the root, where it used to read and write it,
and no longer creates such a directory; `is_managed()` raises it for such a
name too, and `install()`'s open() shim now hands such a name to the real
`open`. The MCP path tools answer it `invalid_path`. A file the volume or the MCP tools read that is
another name, made by a hard link, for a file in the workspace's
`.coherence` raises `WorkspacePathRefused` with the new `kind`
`state_file_link`; give the workspace its own copy instead of a link. A
checkpoint taken earlier whose members include a `.coherence` below the root
restores those members as `target_lost`, and `agent-coherence-workspace`
refuses them at capture with exit `2`.

### Added

- **`rotate_secret` and `agent-coherence-coordinator --rotate-secret` replace
  the workspace key.** `rotate_secret(root)`, in
  `ccs.adapters.claude_code.secret_rotation`, writes a new random key to
  `.coherence/hook.secret` while no coordinator serves the workspace, so the
  next coordinator to start answers the old key with `401`. It writes through
  a private temporary file at mode `0600`, whatever the umask, syncs it,
  renames it into place and syncs the directory, under the workspace lock a
  coordinator takes before it reads the key, and empties `server.pid`. It
  never stops or signals a coordinator. While one serves, or when it cannot
  tell whether one does, it raises `SecretRotationRefused` and changes
  nothing; its `cause` is `coordinator_running`, `node_coordinator_running`,
  `no_workspace_state`, `workspace_lock_unavailable` or
  `unsupported_platform`; for a serving coordinator, its `detail` names the
  pid and the step that stops it. When `server.pid` is replaced or removed
  while it writes, it refuses before the rename, and after the rename it
  raises `SecretRotationUnconfirmed`, which is not a refusal: the new key is in
  place, but a coordinator that started meanwhile may still accept the old
  key. With the
  coordinator's state in Postgres, a coordinator whose `server.pid` was
  removed while it ran is not seen. The Claude Code plugin's Node
  coordinator runs without the workspace lock on a host that has neither
  `perl` nor `flock(1)`; there a rotation sees it only through the pid in
  `server.pid`, and one that starts while the rotation runs can keep
  serving the old key while the rotation reports success, so stop every
  coordinator for the workspace first ([details](docs/security.md#who-the-coordinator-can-tell-apart)). A
  temporary key file left by a killed rotation is removed by the next one, and
  a failed directory sync or a failed close of `server.pid` after the rename
  is logged as a warning while the new key stays in place. The command prints
  the key file's path and exits `0`, or prints the refusal or the unconfirmed
  rotation and exits `2`; no exit code changes. No message, log line or exception carries a key. See
  [Rotating the workspace key](docs/guide.md#rotating-the-workspace-key).

### Changed

- **The coordinator's `401` warning names the real cause.** It said the usual
  cause was a missing `hook.secret`, but both hook clients refuse before they
  send when the file is missing. It now says the request carried no key or a
  key the coordinator does not hold, that the coordinator reads
  `hook.secret` only when it starts, and what to do: restart the coordinator
  when the file was replaced while it ran, or reopen a client that kept a key
  from before a rotation. The `auth: 401` prefix, the 60-second dedupe and the
  response body are unchanged.

### Fixed

- **`agent-coherence-coordinator --prepare-for-migration` ends a coordinator
  that a 0.16.1 or earlier `--prepare-for-migration` left running.** Those
  releases close the coordinator's port but leave its detached worker holding
  the workspace lock, and `server.pid` still names its pid and port. On 0.17.0,
  `--prepare-for-migration` then exited `2` with "could not reach coordinator"
  and left the worker running. A start waited 10 seconds and exited `2` with
  "detached worker did not become reachable within 10s", and `--check-store`
  answered `live`, saying a start joins it. Now, once a command confirms the
  worker as this workspace's coordinator (below), `--prepare-for-migration`
  sends it `SIGTERM`, waits up to 15 seconds for the workspace lock to be free,
  and then exits `0`. A start exits `2` at once and names the worker's pid and
  port and the command that ends it. `--check-store` still answers `live` with
  exit `15` and reason `coordinator_running`, and its message names the worker.
  A worker is confirmed when `server.pid` names it with a port, the workspace
  lock is held, the worker has `server.pid` open, as the lock holder does, and
  its command line is the detached worker's for this workspace's directory.
  It must also listen on no TCP socket, and a connection to the port
  `server.pid` names must be refused, so a serving coordinator whose port line
  was edited is never ended. Just before the signal the process is pinned and
  checked again, so a process that takes its pid in between is not signalled:
  on Linux through a pidfd (Linux 5.3 or later); on macOS by its start time,
  read again just before `kill`, which leaves only the moment between that
  read and the signal. The command line, open files and sockets are read on
  Linux and macOS. When the pid, the command line or the open files fail a
  check, when the command line, open files or sockets cannot be read, or when
  the process cannot be pinned, `--prepare-for-migration` leaves the process
  running, says why, prints the `ps` and `kill` to run by hand, and exits `2`,
  and a start and `--check-store` answer as before. A coordinator that
  listens, or whose port answers or does not answer in time, is neither ended
  nor named.
- **A redirect the coordinator client refuses now closes its connection at
  once.** The client refuses any redirect rather than follow it, but it left
  the refused answer open, so its socket stayed open for as long as anything
  kept the `RedirectRefused`. When the refusal sat in a reference cycle, only
  the garbage collector closed it, with a `ResourceWarning` for an unclosed
  socket at whatever later point that ran. The answer is now closed as the
  redirect is refused.

### Security

- **A `.coherence` at any depth is coordinator state.** The state-name rule
  the volume, its basis and effect members, the MCP path check and the
  checkpoint member check share now looks at every path component, not only
  the first, in any letter case, once the trailing dots and spaces and the
  Unicode default-ignorable characters some disks drop when they compare
  names are left out. A `.coherence` below the root holds another
  coordinator's state, and one reached through a link is the root's own.
- **Another name for a state file is refused at the file the volume opens.**
  A regular file a read, hash or read-before-write opens is compared by
  device and inode with the entries directly inside the root's `.coherence`,
  listed after the open, unless the file is shown to have had a single name,
  the one the walk opened. A match is refused (`kind` `state_file_link`)
  before a byte is read, and so is a hard-linked file when `.coherence` cannot
  be opened or listed. The MCP path check makes the same comparison first, so
  `swg_release` and `swg_transfer` refuse it too. An ordinary hard-linked
  workspace file is read and written as before, and the checkpoint CLI still
  refuses every hard-linked member.
- **The store's write-ahead log and a replaced caller principal leave
  nothing on a second name.** A store closed cleanly empties its write-ahead
  log before SQLite removes it, and the caller-principal writer empties the
  file it replaces once the new one has its name, when that file is a
  principal it stored (its own private file holding a principal value, and
  no other state file). A store closed while another connection reads it waits out its busy timeout
  and keeps its log; the other state files the coordinator replaces by a
  rename keep their old bytes on a second name made earlier. See
  [Coordinator state through a `CoherentVolume`](docs/security.md#coordinator-state-through-a-coherentvolume).

## [0.17.0] - 2026-12-20

**A caller can record a side effect under a key before it fires, so a retry after a timeout or a crash learns the effect may already have fired; a basis check commits one file only while every file it was decided from is unchanged, by version, registration and, where a member names one, content hash; on this package's coordinator, a plain write of a strict-mode file is refused rather than lost while another session's compare-and-swap commit of it is still reaching disk; a coordinator can keep its state in a Postgres store you provision, an experimental option for one workspace on one machine; `CoherentVolume` never reads or writes a path into the coordinator's state directory that a caller names; an offline verifier checks signed evidence exports; and the registry schema moves to 11, so back up `.coherence/` first.**

**Upgrade note:** back up `.coherence/` before the first start: the registry schema moves from 10 to 11 (one new table, `effect_records`), a writer of this release migrates `state.db` and `workspace.db` on its first read-write open with no step back, and 0.16.0 and 0.16.1 then refuse the store with `SchemaVersionError`, `reason` `schema_newer`; read-only tools of this release, such as `agent-coherence-replay resolve`, refuse a version-10 store with `schema_older` until a writer of this release has opened it. The guide's [Upgrading from 0.16.1](docs/guide.md#upgrading-from-0161) section gives the steps and lists the changes. The 0.16.1 command you run before upgrading reports a clean stop while the detached worker keeps running and holds the workspace lock, so a coordinator of this release cannot start there (`--check-store` answers `live`). After running it, if `ps -p "$(head -n 1 .coherence/server.pid)" -o command=` names `ccs.cli.coherence_coordinator`, end that process with `kill "$(head -n 1 .coherence/server.pid)"`, and only then copy `.coherence/` and upgrade. Upgrade the coordinator and its clients (`CoherentVolume`, `CoherentRow`, `CoherentObject`, the MCP server, the hook client and the console scripts) together. On this package's coordinator, a `CoherentVolume.write()` of a strict-mode file made while another session's compare-and-swap commit of it is still reaching disk now raises `CommitLanding`, a `StaleView`, in both `on_error` modes, and `swg_write` answers `commit_landing` with `recover: read_then_merge`; a `remote_endpoint` volume is not guarded. Every `CoherentVolume` method that takes a path raises `WorkspacePathRefused`, a `CoherenceError`, for a path into `.coherence`, and the MCP path tools answer it `invalid_path`; a write stages its bytes in `<name>.<16 hex digits>.tmp`, and a directory the volume may search but not list now answers `EACCES`. In remote mode, which stays experimental and off by default, `CCS_REMOTE_SECRET_FILE` and `CCS_REMOTE_CA_FILE` must name regular files, not a pipe (process substitution, `<(...)`, included), a socket, a device or a directory; the secret must be one line of printable ASCII, or the client sends no bearer, and the CA bundle must hold a certificate, or `TlsConfigError` is raised. A bearer that is not one line of printable ASCII, passed to `resolve_remote_endpoint` or read from `.coherence/hook.secret` in local mode too, now raises `CoordinatorUnavailable` before any request. A `**/` that starts a path segment now matches whole directories only, so `**/plan.md` no longer tracks `myplan.md` in policy files or `managed` globs, and a policy file nested deeper than 64 levels, or with an alias to a list or mapping, loads as not valid YAML. The Python hook client's `pre-edit` prints the could-not-verify advisory for a `5xx`, a transport failure or a failure envelope, where it printed `{}` for a `5xx` or a transport failure and passed a failure envelope through; the held-file deny, the split-pair read refusal and the effect gate's split-pair hold have new wording, so a script that matches those texts byte for byte must accept it. `CasConflict` compares its new `current_token`, so match a refusal with `isinstance`; `CoherentRow.read()` raises `CoherenceError` for a value column that does not hold bytes; `agent-coherence-replay` now checks compare-and-swap commits, so a trace that replayed clean can now fail; and `agent-coherence-coordinator --prepare-for-migration` now stops the coordinator's process and exits `2` when the workspace lock stays held after the port closed. A registry you write for an in-process `CoordinatorService` must add `basis_rows` and `commit_cas_if_basis`, and fill `BasisRow.content_hash`, before the basis calls work on it. Every `/status` view adds `pre_edit_commit_landing`, `pre_edit_commit_landing_refusals_total`, `commit_landing_expired_admits_total` and `effect_reconciler_named`, and the MCP server has thirteen tools. Keeping coordinator state in Postgres is experimental and off by default: one coordinator per workspace and per Postgres tenant, the one primary is a single point of failure that nothing here replicates or fails over, and a Postgres start is refused on a disk that folds file names. Building from source needs setuptools 77 or newer. Plugin 0.7.1 works with this release, whose schema change does not touch the Node coordinator's own store; pair it with plugin 0.8.0 or later, whose Node coordinator and Node hook client match `**/` the same way and whose Node hook client follows `.coherence/hook_on_held`. With an older plugin they can disagree with this release on names such as `myplan.md`.

### Added

- **A basis member can name the content hash of the bytes the work was built
  from, in process, over HTTP and on `CoherentVolume`
  ([#795](https://github.com/Cohexa-ai/agent-coherence/issues/795)).**
  `BasisMember` takes a keyword-only `content_hash`, a lowercase SHA-256 hex
  digest checked when the member is built. When the member's version and registration are current,
  `CoordinatorService.check_basis` and `commit_if_basis` hold with the new
  reason `basis_member_content_differs` if the coordinator records another hash,
  and with `content_claim_absent` if it records none; both recover with
  `rederive`, and a held commit writes nothing. A member that names no hash is
  compared as before. A commit that passes no hash records the hash of the
  body it commits. An edit made outside the coordinator moves
  neither the hash nor the version. `POST /basis/check` and `POST /basis/commit`
  take the member's and the target's `content_hash` and hold the same way, and
  `CoherentVolume.check_basis` and `commit_if_basis` send it. On `/basis/commit`
  the top-level `content_hash` is the hash of the bytes written, recorded as
  given; it must be 64 lowercase hex characters, in process too when a basis
  commit is given no body. See
  [Naming the content hash of what you read](docs/guide.md#naming-the-content-hash-of-what-you-read).
- **The effect gate's `effect=` form, the HTTP effect fence and the
  `swg_gate` MCP tool are documented and tested as pre-fire verdicts that
  record nothing about an effect or its outcome.** After a `proceed`, a
  timeout inside the effect leaves its outcome unknown, and a later `proceed`
  is not evidence that the effect did not fire; the guide's sections on the
  fence, the MCP server and `gate()` now say so and point to the
  effect-outcome record for keeping an outcome. Tests pin each surface:
  `CoordinatorService.effect_gate` stores no effect record or other row and
  logs nothing, whether the effect raises, returns or is held, and a timeout
  propagates as the same exception after one call; `POST /hooks/effect-fence`
  answers exactly `{"verdict": "proceed"}` to a request that also carries
  `idempotency_key` and `payload_digest`, and stores no record; `swg_gate`'s
  proceed answer and input schema carry no record field.
- **A basis check: a caller that read several files records the version and
  registration of each, and later learns in one step whether every one is
  unchanged, and commits one file only if they all are
  ([#653](https://github.com/Cohexa-ai/agent-coherence/issues/653),
  [#652](https://github.com/Cohexa-ai/agent-coherence/issues/652)).**
  `CoherentVolume.read_for_basis(path)` returns the bytes and a `BasisMember`
  (`ccs.core.basis`): the path, the confirmed version, and the registration of
  the record read, which changes when a deleted path is registered again, so
  a re-created file that restarts at version 1 is not taken for the one read.
  A member is plain data that another process rebuilds with
  `BasisMember(**fields)`. `check_basis` answers `proceed` with every
  member's expected and current version, or `hold` with every moved member,
  one reason each from a closed set (`version_moved`, `input_vanished`,
  `basis_member_unmanaged`, `basis_member_replaced`, `version_unconfirmed`)
  and a recovery class (`rederive` or `retry`). Every member is compared at
  one instant, under the service's session lock and then the registry lock,
  and the check registers, grants and changes nothing. `commit_if_basis`
  compare-and-swaps one target, inside or outside the basis, only while the
  basis and the target are unchanged, comparing the basis again inside the
  target's own transaction; it never rewrites another input. A target refused
  while the basis held is reported apart from the members, and a commit whose
  outcome is unknown answers `commit_unconfirmed`. Both are offered in process
  (`CoordinatorService.basis_member`, `check_basis`, `commit_if_basis`), on
  `CoherentVolume`, and on the Python coordinator as `POST /basis/check` and
  `POST /basis/commit`, which take a strict schema (a malformed request is
  `400`, never a hold), keep the bearer, caller-principal and counter rules
  of the other routes, answer a hold when the locks cannot be taken in time,
  and refuse a commit with `503` during a migration drain. A
  `/hooks/pre-read` that sets `want_registration: true` reports the
  registration beside the version, and a pre-read carrying the field is not
  taken for a Claude Code hook read. The volume's basis calls raise in both
  `on_error` modes rather than take silence for unchanged, and raise
  `BasisCheckAbsent` against a coordinator that does not serve them, such as
  the Claude Code plugin's Node coordinator. The check compares versions and
  registrations, and a content hash only where a member names one: a
  byte-identical re-save holds, and grant state and the
  ownership generation are not consulted. `examples/basis_gate/` adds
  `stale_check.py` and `stale_approval.py`, and the guide's "Basis check"
  section documents every answer, the HTTP tables, the measured lock-hold
  time and the limits. The registry protocol gains two members,
  `basis_rows` and `commit_cas_if_basis`, which every shipped backend
  implements; a third-party registry written against the earlier protocol
  must add them before the basis calls work on it.
- **`formal/tla/BasisGate.tla` — the commit under a basis is model-checked, in
  the CI sweep
  ([#674](https://github.com/Cohexa-ai/agent-coherence/issues/674)).** A
  standalone spec of `commit_if_basis` and `check_basis` on the in-memory and
  SQLite registries, one host, the Python coordinator only. It checks that the
  target is written only while every member and the target are at their
  recorded version, and registration when one was recorded, whatever lands
  between the first compare and the registry's transaction for the target
  (`NoStaleBasisAdmit`); that the first compare names every member off its
  record (`NoMissedBasisMove`); that the target's compare-and-swap never meets
  a target moved or removed after that compare (`NoMovedTargetCasLeg`); that
  no answer saying nothing was written follows a write
  (`HoldMeansNothingWritten`); and that the call writes nothing but its target
  (`OnlyTargetWritten`). On the SQLite arm a writer may land at any moment
  outside the registry's transaction, more interleavings than the
  single-writer lock allows. Eight mutant recipes give the properties teeth;
  dropping the compare inside the target's transaction fails
  `NoStaleBasisAdmit`. `make tla-check` now runs ten specs, the README's
  guarantee table gains a Stale-basis commit row, and the claim ladder gains a
  `basis-gate-single-host` rung with four new tests: a target moved or
  removed inside the commit transaction holds as a basis move, a member
  registered again inside it reads as vanished, a member registered again
  before a resolved commit holds `basis_member_replaced`, and on SQLite the
  compare and the commit send one `BEGIN IMMEDIATE` and one `COMMIT`.
- **The Claude Code plugin's Node hook client follows the same refusal of
  edits of held strict files, and the shared fixtures carry the two stderr
  lines and are checked against the plugin's copy.** In plugin 0.8.0 and
  later, the Node hook client reads `.coherence/hook_on_held` with the same
  values as this package's hook client and gives the same decisions and deny
  texts, so the setting also reaches sessions that run it, as most plugin
  installs do. It bounds the whole decision by one 5-second deadline, where
  this package's client gives each request its own 6-second timeout, and it
  decides which files are strict with the plugin's policy, so it can also
  refuse for `DECISIONS.md` and never refuses for a file whose name starts
  with `subject:`; the guide's "Refusing a held strict file in Claude Code
  sessions" section lists the differences. `tests/fixtures/hook_on_held/`
  now holds the two stderr lines the hook client prints
  (`stderr_lines.json`), and the cross-runtime tests fail when the plugin's
  copy of the fixture files differs from this package's by a byte, lacks a
  file, or has one this package does not. The setting stays off by default.
- **A refused compare-and-set on a substrate binding reports the token it
  found, where the binding can read it.** `CasConflict` gains
  `current_token`, keyword-only and `None` by default: a token the binding
  read after the refusal, for logs and diagnostics. `CoherentRow.cas_write`
  reads the row once after a refused `UPDATE` and reports its version, so a
  refusal costs one more `SELECT`; `CoherentObject` reports `None`, since an
  S3 412, 409 or 404 response carries no current ETag. `None` means the
  binding could not report one, never "unchanged", and a read that returns the
  expected token is not reported. It is a report value only: never pass it
  back as `expected_token`; recovery is still a fresh read. A commit through
  `CoordinatedSubstrate` still raises `CasVersionConflict` without it.
  `CasConflict` compares the field too, so an exact `==` against
  `CasConflict()` no longer matches a refusal that carries a token; use
  `isinstance`. The native-CAS conformance run now checks that a refused bare
  `cas_write` reports either no token or the token read after the refusal,
  never the comparand; a binding that returns `CasConflict()` passes
  unchanged. A binding that sets the field needs 0.17.0 or later.
- **CI runs the Postgres binding against a real Postgres server.** A new
  **Real Postgres** job, not a required check, starts a Postgres 17 server
  pinned by image digest and runs the `real_substrate` tests in
  `tests/adapters/test_coherent_row.py`,
  `tests/conformance/test_cross_process_coordinator.py`,
  `tests/conformance/test_tier_honesty.py`,
  `tests/coordinator/test_postgres_provisioning.py`,
  `tests/coordinator/test_postgres_registry.py`,
  `tests/coordinator/test_registry_parity.py` and
  `tests/test_registry_selection.py` with only
  `CCS_TEST_PG_DSN` set. These tests skip themselves without their variables,
  so a guard (`tools/real_postgres_guard.py`) reads the run's JUnit report and
  fails the job unless every test it lists as must-pass passed and only three
  skipped, each for its own reason: the limited-role trigger test (no
  `CCS_TEST_PG_LIMITED_DSN`), the real S3 arm (no `CCS_REAL_S3_BUCKET`) and the
  password-file login test against a server that asks for SCRAM passwords (no
  `CCS_TEST_PG_SCRAM_DSN`). The outside-write test now checks by
  value: after a separate session updates the row from version 1 to 2, the
  agent's `cas_write` at 1 returns a `CasConflict` with `current_token` `"2"`,
  and `write()` raises `CasVersionConflict` with expected version 1 and current
  version 2. A default-suite test checks the guard's lists against the tests
  the job collects, so a renamed test, a lost marker or an edited skip reason
  fails before it reaches the job.
- **A provisioning script for the coordinator's Postgres store.**
  `ccs.coordinator.postgres.provisioning.render_provisioning_sql(schema, role)`
  returns one SQL script: the tables, the functions that commit, move
  grants, persist, mark transients, pin and release session cuts, store
  workspace checkpoint manifests, hand grants on with transfer records,
  register and remove artifacts, bind caller principals, record heartbeats
  and reclamations, forget agents, queue preemption notices, record foreign
  writes and count refused commits, a record of every commit token with the
  version it wrote (so a caller whose commit went unanswered can learn
  whether it landed after later commits), an index that admits one writer
  per artifact, and the grants that let `role` call the functions and read
  the artifact, grant, commit-token, checkpoint, transfer-record, heartbeat,
  notice, foreign-write and conflict-count tables. The caller-principal
  table and the records of removed names and ids stay unreadable to `role`.
  A session is stored under the SHA-256 of its token and listed only by the
  SHA-256 of that, so no token reaches the store and the role cannot read a
  session it cannot already name. A capture and a release of one session
  take the same lock, so a release never leaves pins behind the owner row it
  removed. Nothing in the library applies the script, and its schema may
  change without a migration. The module docstring states how to apply it
  and who may call the functions, and the guide's "Keeping coordinator state
  in Postgres" section shows how to render and apply it; the Real Postgres
  job runs its tests.
- **A Postgres registry binding the coordinator can keep its state in
  (experimental).**
  `ccs.coordinator.postgres.registry.PostgresArtifactRegistry` hosts every
  member of the coordinator registry on a store that script provisioned,
  and declares itself complete: the compare-and-set commit and its batch
  and basis forms, grant transitions, the fenced persist, transient marks,
  sessions and the session sweep's count and listing, the workspace
  checkpoint members, the transfer records, artifact registration and
  removal, caller principals, heartbeats, reclamation records, forgetting an
  agent, preemption notices, foreign-write detection, conflict counts, the
  extended reads and the status snapshot. Each change is one call to the
  script's functions. A transfer is decided by the same function the shipped
  registries use and applied in one call that takes each path's anchor and
  writes only if the paths are unchanged since the decision. The store
  serializes what one coordinator's lock serialized for registration,
  removal, principal claims and notices: one name gets one id, a removal
  waits out every writer already holding the artifact, the first principal
  claimed for an identity is honoured, and a notice is delivered at most
  once. The
  store keeps content hashes, not bodies, so the binding refuses
  `retain_versions=True` and its two version reads. A parity suite runs the
  shipped registry tests for these members, and its own tests where none
  ship, against both SQLite and the binding. The coordinator builds it when
  its environment selects Postgres (see the next entries); it needs the
  `coherent-row` extra. Three errors are new in
  `ccs.core.exceptions`: `CasRetryable` (nothing landed, such as after a
  deadlock or a lock timeout; retry), `CasIndeterminate`, a
  `CommitUnconfirmed` raised when the connection is lost during a write, so
  the outcome is unknown and the caller re-reads first, and
  `RetentionNotDeclared`, a `CoherenceError` raised by a registry that keeps
  no bodies when it is asked to keep or read a version's body. One service
  change comes with it: on a registry that declares a shared principal store
  (`is_principal_store_shared`), `CoordinatorService` caches only bound
  principal answers and reads the store again for an identity it last found
  unbound. The SQLite registry
  declares no shared store and the in-memory registry declares nothing, so
  their caching is unchanged. The Real Postgres job runs the binding's tests.
  Experimental and off by default: one coordinator per workspace and per
  tenant; the one Postgres primary is a single point of failure that nothing
  here replicates or fails over.
- **An effect-outcome record: a caller that drives a side effect outside the
  library (a payment, a deploy, a message) records it under a key it owns
  before the effect runs, so a retry after a timeout or a crash learns that the
  effect may already have fired instead of firing it again.**
  `CoordinatorService.effect_begin(key, *, payload_digest, basis_members,
  caller, begun_at)` stores an `unknown` record holding the payload's SHA-256
  digest (never the payload), every input the decision read as 1 to 64
  `EffectBasisMember`s (`ccs.core.basis`), the caller's UUID as the owner and
  the time, and answers `EffectBeginAdmitted`. Of two begins racing on one key,
  exactly one is admitted. A begin on a key already recorded writes nothing
  and answers `EffectBeginRefused` with the stored record and a reason:
  `effect_outcome_unknown` while the record is `unknown`, whatever the digest;
  `effect_already_confirmed` or `effect_key_rejected` for the same digest on a
  settled record; `effect_payload_mismatch` for another digest on one. A
  caller branches on the outcome's type, never on the record's state.
  On a key with no record the begin first re-checks every basis member against
  the store in the same atomic step as the insert, and a member whose version,
  registration or carried owner generation moved, or whose path has no record,
  refuses it `effect_basis_stale` with `record=None` and `stale_members`
  holding every stale member in request order, and nothing is stored. A
  member without a registration is found by its path alone, so it cannot see
  its input deleted and registered again at the same path and version: pass
  the registration, as `CoordinatorService.basis_member` reads it.
  `effect_settle(key, *, caller, settled_as, evidence_digest, settled_at)`
  moves an `unknown` record to `confirmed` or `rejected` and stores the
  settler's identity and `evidence_digest`, the SHA-256 the caller computed
  over its own proof of the outcome; the library never receives the evidence
  itself. Both outcomes need a digest: for `rejected` it is the proof that the
  effect was not applied. A coordinator may name a reconciler,
  `CoordinatorService(registry, effect_reconciler=...)`: while one is named,
  only it may settle any key, so it can settle a key whose worker died, and
  every other settler, the key's owner included, is refused
  `effect_reconciler_only`. With none named, the identity that began the key
  settles it. A settle refuses, in this order, `effect_not_found`, then
  `effect_reconciler_only` or `effect_not_owner`, then
  `effect_already_settled`, which carries the stored state, settler and
  evidence digest. Every record also stores the SHA-256 of its key.
  `get_effect_record(key)` reads a record back, or `None` for a key never
  begun. The states describe the effect, which lives outside the library: the
  store keeps what the settler reports and never verifies it. On
  `SqliteArtifactRegistry` a begin or settle that returned has been synced at
  `synchronous=FULL`, on macOS under `fullfsync` too, and an admission over a
  file-backed store says `durable=True`; the in-memory registry keeps records
  for the life of its process and says `durable=False`, as does a SQLite store
  kept in memory (`:memory:`). An input outside its bounds, the begin and
  settle times included, raises `EffectInputInvalid` before anything is stored
  (a read checks its key the same way), and a registry that keeps no
  effect records raises `EffectRecordUnsupported`; the service never keeps a
  record in its own process instead. The verbs live on a separate, optional
  registry capability, `EffectRecordStore` in
  `ccs.coordinator.registry_protocol`, so `RegistryBase` is unchanged and a
  registry written against it needs nothing new. The record is also served
  over HTTP, from `CoherentVolume` and over MCP (see the next entry). The
  guide's "Effect-outcome record" section
  documents every reason and what a caller does with it, and
  `tests/test_effect_records_docs.py` checks its reason table against
  `EFFECT_REASONS`.
- **The effect-outcome record over HTTP, from `CoherentVolume` and over MCP,
  and a reconciler a workspace names in `.coherence/`.** The Python
  coordinator serves `POST /hooks/effect-begin`, `POST /hooks/effect-settle`
  and `POST /hooks/effect-record` beside the effect fence. Each takes a strict
  schema and requires the caller principal of the session it names, whether
  or not that session has claimed one (`400` with `caller_principal_absent`
  otherwise), and records that session's session-level identity as the owner
  or settler. A begin answers `{"ok": true, "record", "durable"}`, or its
  refusal with `reason`, `record` and `stale_members`; a settle answers
  `{"ok": true, "record"}` or its refusal; a read answers the stored record
  or `effect_not_found`. An input outside its bounds is a `400` with `reason`
  `effect_input_invalid` naming the input, never its value; a begin or settle
  the coordinator could not finish answers `degraded` with `reason`
  `commit_unconfirmed`, and may have landed; a registry without records
  answers `effect_record_unsupported`. A begin's body may be up to 1 MiB, so
  64 basis members at the longest path fit; each basis path is looked up as a
  read names it, and one the coordinator does not track is refused. Begin
  and settle are refused during a migration drain, and the record is still
  read. The Claude Code plugin's Node coordinator answers `404` on all three.
  The record lives in the store of the one coordinator that took it; a
  `remote_endpoint` volume reaches it through remote mode, which stays
  experimental and adds no guarantee across machines.
  `CoherentVolume.effect_begin`, `effect_settle` and `get_effect_record` call
  the routes as the volume's session, retry nothing, and raise
  `CommitUnconfirmed`, `EffectInputInvalid` or `EffectRecordUnsupported`;
  `read_with_version_generation(path, want_registration=True)` and
  `last_read_registration` give a basis member its registration beside the
  owner generation. The MCP server adds `swg_effect_begin(key, payload,
  basis)` and `swg_effect_settle(key, settled_as, evidence)`, which makes
  thirteen tools. They hash the payload and evidence text as UTF-8 and send
  only the SHA-256, never storing, sending or logging the text, and answer
  each refusal as a typed deny with its own `recover` verb; an answer that
  may have landed is `commit_unconfirmed` with `recover: begin_again`.
  `swg_read` reports `registration` when the coordinator reports one. A
  workspace names its reconciler in `.coherence/effect-reconciler.json`,
  `{"format": 1, "reconciler": "<identity>"}`, which every coordinator start
  reads: while one is named, only that identity settles, and
  `swg_effect_settle` stays listed and is refused `effect_reconciler_only`.
  A file a start cannot read as one reconciler refuses the start with
  `CoherenceDirRefused`, `kind` `effect_reconciler_invalid`, the fourth kind
  in `COHERENCE_DIR_REFUSAL_KINDS`, and `agent-coherence-coordinator
  --check-store` answers `coherence_dir_refused` for it. Every `/status` view
  carries `effect_reconciler_named`, never the identity. Three console
  scripts serve the reconciler: `agent-coherence-effect-identity` mints its
  session and prints the identity and the line to write, and
  `agent-coherence-effect-settle` and `agent-coherence-effect-record` settle
  and read a key as the session their required `--session` names, presenting
  its stored principal. Both exit `0` when the key was settled or its record
  read, `1` for a usage error (nothing is sent), `2` for a refusal, an
  unreachable coordinator, a TLS or HTTP failure, an answer the coordinator
  could not confirm, or an `ok` answer that is not the key's record, and `4`
  when the coordinator does not serve the verb. The wire form of a record and
  of each answer is public as `ccs.core.effect_wire`. On one host under one OS user the reconciler rule
  separates writers that follow the protocol, not processes: the guide's
  "Naming a reconciler" section states what any process of that user can do.
  A new protocol corpus pins every route's answers on both coordinators.
- **The backend conformance kit ships in the package, as
  `ccs.testing.backend_conformance.kit`.** It runs the MUST-MATCH and
  declared-behaviour scenarios of the registry contract against a registry
  from an installed wheel, without this repository's test tree and without
  pytest; `pip install 'agent-coherence[conformance]'` adds pytest for your
  own runner. Each scenario takes a factory that builds the registry under
  test. The kit checks a registry against the contract; it does not make one
  usable by the coordinator, which builds only the stores this package ships:
  SQLite, and Postgres when its environment selects it. The kit's `SqliteFactory` now opens its handles on one store
  without the store's single-writer lock itself, so the shipped SQLite arm
  runs from an installed wheel as it does in this repository. See the guide's
  "Backend conformance kit" section.
- **A public-API manifest, computed from the installed package.** The module
  `ccs.testing.public_api` ships in the wheel and computes the manifest from
  the installed package: `python -m ccs.testing.public_api` prints it as
  JSON, and `build_manifest()` returns it. It lists every public module and
  the names it makes public (its `__all__`, or else its own top-level names
  that do not start with `_`), and the registry members that can change
  stored state, read from `SqliteArtifactRegistry`; a write statement counts
  whether it is written in place or kept in a module-level or class-level
  constant, including one built with `+`, `%` or `.format()` and one read
  through `cls` or the class name. It reads the source files and imports
  nothing else from `ccs`, so a tool that checks code built on this package
  gets the public surface of the exact version installed. See the guide's
  "Public API manifest" section.
- **The Postgres binding keeps effect-outcome records, with the same
  refusals as the SQLite registry.** `PostgresArtifactRegistry` implements
  `EffectRecordStore` and decides every begin and settle with the same shared
  rules. Records are per tenant, in an `effect_records` table the coordinator
  role cannot read: a record comes back only from a function that takes its
  key. A begin is admitted by one call that locks the anchors of the rows its
  basis names, then checks again that the key is unrecorded and those rows
  are as decided. A settle writes only while the record is still `unknown`.
  Both commit with `synchronous_commit` on, and `durable` reports the server's
  `fsync` at the admitting commit, which covers a crash and restart of that
  one server and nothing beyond it; a bind logs a warning when `fsync` is off.
  An answer lost after the call was sent raises `CasIndeterminate`. The store
  keeps no reconciler: the coordinator passes its own on every settle. The
  binding's schema moves to version 2, and
  `ccs.coordinator.postgres.provisioning.render_upgrade_sql` renders the
  script that moves a version-1 store to it in one transaction, keeping every
  row; a bind to a version-1 store is refused and the refusal names the
  upgrade. A coordinator that keeps its state in Postgres serves the effect
  routes from its tenant through the same service calls. The Real Postgres
  job runs the shared effect-record contract against the binding, but not
  yet the routes of a Postgres-backed coordinator.
- **A coordinator can keep its state in a Postgres store you provision
  (experimental, off by default).** A
  coordinator reads three environment variables when it starts. With
  `CCS_REGISTRY_URL` set and not empty, it keeps its state in
  `PostgresArtifactRegistry` under the schema `CCS_REGISTRY_SCHEMA` names,
  and reads the login's password once from the file
  `CCS_REGISTRY_PASSWORD_FILE` names: an absolute path to a regular file the
  coordinator's user owns, readable by that user alone, with the password on
  its first line. Unset or empty, it keeps the SQLite store and never imports
  the driver. A `password`, `passfile`, `service` or `sslpassword` in the URL,
  or `PGPASSWORD` or `PGSERVICE` in the environment, refuses the start.
  So does a store on another host, anything but a Unix socket, `localhost`
  or a loopback address, unless `sslmode` is `verify-full` or `verify-ca`
  (in the URL, or `PGSSLMODE`) or `CCS_REGISTRY_INSECURE` acknowledges a
  link secured another way.
  `PostgresRegistryConfig` gains `password`, passed to the driver as its own
  argument, and `require_app_role`, with which the bind refuses a login
  holding more privilege than the provisioning script grants the coordinator
  role; the coordinator always binds with it. The first Postgres start that
  passes every check writes `.coherence/registry-backend.json`, which pins
  the workspace to Postgres under a tenant of its own, stamps the
  workspace root and the host, and records the id of the store it bound,
  in a pin format numbered from 1. A start on SQLite in a pinned workspace,
  a start from a copy at another root or on another host, and a start whose
  pin cannot be read are refused, and so is a pinned start bound to another
  store: another database, another schema, or the same schema provisioned
  again (`store_refused`, before it serves, leaving the pin as it was). A
  store restored from `pg_dump`, or upgraded with `render_upgrade_sql`,
  keeps its id; `PostgresArtifactRegistry.store_incarnation` reports the
  bound store's id. A start that cannot serve from the store it
  selects raises `BackendBindRefused` (`ccs.core.exceptions`) with one of
  eleven causes in `BIND_REFUSAL_CAUSES`, and never falls back to SQLite; a
  backend that lacks a member the coordinator calls, or does not declare
  `complete = True` and `is_principal_store_shared`, raises its subclass
  `BackendIncomplete` before any connection. `agent-coherence-coordinator`
  prints `agent-coherence-coordinator: backend_bind_refused cause=<cause>:
  <detail>` and exits 2, a detached start leaves that refusal in
  `.coherence/start-refusal`, the `stale-write-guard-fs` MCP server prints it
  and exits 2, and `CoherentVolume` raises it in strict mode and in degrade
  mode warns once and stays detached; a `SubstrateCoordinatorSession` raises
  it from its constructor, for a start and for a join it refuses. Postgres
  is refused on a disk that folds file names, including both macOS APFS
  variants, and on one whose folding cannot be told. With Postgres selected,
  `agent-coherence-coordinator`, `CoherentVolume` (and so the MCP server) and
  `SubstrateCoordinatorSession` refuse to join a running coordinator whose
  `/status` does not say it serves from Postgres, or cannot be read
  (`backend_mismatch`); with nothing selected, none of them reads `/status`
  for this. A `remote_endpoint` volume starts no coordinator and makes no
  such check. A Postgres start beside a live Node
  coordinator, which serves SQLite only, is refused. `/status` on a
  Postgres-backed coordinator adds `"registry_backend": "postgres"` and
  reports the Postgres store's schema version in `registry_schema_version`;
  a SQLite coordinator's body carries no `registry_backend` key. A store fault
  on a commit route answers the coordinator's failure envelope, which a
  library client raises as `CommitUnconfirmed`. This store is experimental. A
  coordinator that keeps its state in Postgres still serves one workspace on
  one machine: one coordinator per workspace and per Postgres tenant, and
  several coordinators on one tenant, on one machine or several, are not
  supported in this release. The Postgres server may run on another machine,
  reached over verified TLS; that moves where the one coordinator keeps its
  state, not how many machines it serves. The one Postgres primary is a
  single point of failure, with no replication or failover, and a Postgres
  start on a disk
  that folds file names is refused. `CCSStore`, the
  framework adapters, `agent-coherence-replay resolve`, `--check-store` and the offline diagnose
  readers keep reading SQLite or memory as before. The guide's "Keeping
  coordinator state in Postgres" section covers selecting, provisioning,
  the pin, every refusal cause and switching stores. The Real Postgres job
  runs the selection tests and the five cross-process cases against
  Postgres.
- **An evidence export format and an offline verifier,
  `agent-coherence-verify-evidence`, so anyone who holds a signed log of
  records can check it with public code.** `docs/usage/evidence-format.md`
  specifies version 1: each leaf is the RFC 8785 canonical JSON of a header
  and a payload digest, the leaves form an RFC 9162 Merkle tree, Ed25519
  checkpoints sign its root under a key history with validity ranges and a
  consistency proof across each rotation, signed tombstones withhold a
  record while its position, kind and body digest stay in the tree, gap
  entries name a span the writer missed, and a subset export carries
  inclusion proofs. Only a record may be withheld: a gap entry or a
  tombstone stays readable in every full export, so neither may hold
  personal data; one withheld anyway fails the records check, and a withheld
  gap entry still makes the gaps check answer cannot tell. A subset export
  answers cannot tell about gap entries because a leaf it leaves out may be
  one, and about each withheld record it carries because a tombstone it
  leaves out may also name that record. Every file is JSON restricted to
  ASCII object keys, strings and integers up to 2^53 - 1, so the canonical
  form is exact. The verifier reads the export, the key fingerprints the
  auditor received apart from it (`--keys`) and the checkpoints the auditor
  fetched from a compliance-locked anchor (`--anchors`), opens no network
  connection, and answers pass, fail or cannot tell for each check and for
  the whole: anchoring claims inside the export count for nothing, leaves
  after the last supplied anchored checkpoint are "cannot tell", and an
  export that differs from an anchored checkpoint or ends before one fails.
  Exit codes: `0` pass, `1` fail, `2` usage, `3` cannot tell, `4` unreadable
  input, `5` signature library missing. The same checks are offered in
  Python as `ccs.replay.evidence.verify_evidence`. Signature checks need the
  new `evidence` extra (`cryptography>=42`), which `dev` and `all` include.
  Test vectors in `tests/fixtures/evidence/` are written by a committed
  script that implements the format independently and signs with test-only
  keys. This package does not write exports.

### Changed

- **The remote secret and CA files must be regular files
  ([#536](https://github.com/Cohexa-ai/agent-coherence/issues/536)).**
  This is remote mode (`CCS_REMOTE_COORDINATOR=1`), which stays experimental
  and off by default.
  `CCS_REMOTE_SECRET_FILE` and `CCS_REMOTE_CA_FILE` are refused at once when they
  name a symlink, FIFO or pipe, socket, device or directory. On macOS this now
  includes process substitution (`<(...)`), which yields a pipe; write the content
  to a file instead. A CA bundle with no certificate text (empty or whitespace only)
  raises `TlsConfigError` naming the path. The secret must be one line of printable
  ASCII text once outer whitespace is stripped; any other secret leaves the client
  with no bearer. A refused secret logs a warning with the reason, naming the path
  when something exists at it and never the file's content. The separate warning
  for a group- or world-accessible file is unchanged and still comes first.
- **`BasisRow` carries the recorded `content_hash`
  ([#795](https://github.com/Cohexa-ai/agent-coherence/issues/795)).**
  The shipped registries fill it from `basis_rows`. A third-party backend that leaves it
  unset holds every member that names a hash with `content_claim_absent`.
- **A Claude Code edit the coordinator did not decide now tells the model.**
  A `pre-edit` sent to a running coordinator that answered with a `5xx` (every
  handler busy, a failure inside the coordinator, a stop or a migration drain)
  or failed in transport any way but a refused connection (a reset, a cut-short
  answer, no answer within the client's timeout) printed `{}`, so the edit went
  ahead and the model was never told the check did not run. A `pre-edit` the
  coordinator answered with its own failure envelope, a `200` with `ok: false`
  and a reason starting `internal:` (its handler raised before deciding, as
  when its store stayed locked past its wait), was printed as it came, which
  Claude Code ignores. The hook client now prints the could-not-verify
  advisory in all of these cases, as added context with no
  `permissionDecision`, so the edit still goes ahead. Nothing listening on the
  port, a `4xx` or a redirect, an empty or non-JSON `2xx` answer and a refused caller
  principal still print `{}`, as does every other hook event. Only the Python
  hook client's `pre-edit` output changes; the plugin's Node hook client is
  unchanged ([#223](https://github.com/Cohexa-ai/agent-coherence/issues/223)).
  The advisory's words say the check "timed out under load", and it now
  stands for a reset, a `500`, a failure envelope or a stopping coordinator
  too. Nothing is
  retried ([#414](https://github.com/Cohexa-ai/agent-coherence/issues/414)).
- **The user guide has one "Limits and boundaries" section.** What the
  software does not do was spread across the README and many "Scope,
  honestly" notes in the guide. `docs/guide.md` now has a top-level section
  after Quick start that lists the limits, gives a table of the conditions
  each guarded case needs, and says when you do not need the library. Its
  "When you do not need this" list replaces the guide's older one, which said
  a database that settles concurrent writes is enough. The new list asks that
  every writer carries the version it read. The README links to the section.
- **The docs say what the HTTP effect fence compares.** The README and the
  guide said `POST /hooks/effect-fence` gives the same verdict as `gate()` and
  `swg_gate`. It does not read the file. It compares the `content_hash` the
  caller sends with the coordinator's record, so a change made outside the
  coordinator after the caller's read gets `proceed`. `gate()` and `swg_gate`
  read the file and hold that change. The README's feature list, tool table
  and "Three surfaces, one rule" note, and the guide's limits table, tool
  table, "Foreign-edit guards" and "Effect fence over HTTP" sections, now
  say so. The guide's "Capturing the comparands" tells an HTTP client to hash
  the file again just before the call, compare that hash with the hash of the
  bytes it decided from, and not fire if they differ. The client keeps
  sending the hash of the bytes it decided from as `content_hash`.
- **A plain write made while another session's compare-and-swap commit of
  the file is still reaching disk is refused, not lost
  ([#670](https://github.com/Cohexa-ai/agent-coherence/issues/670), part of
  [#248](https://github.com/Cohexa-ai/agent-coherence/issues/248)).** A
  compare-and-swap commit (`write_cas`, `write_cas_at`, `atomic_publish`,
  `commit_if_basis`, `swg_write_cas`, and a `WorkspaceVersioner` restore's
  file leg through a `CoherentVolume` member) is recorded at the coordinator
  before its bytes replace the file. A plain `write()` made in that gap by
  another volume that held no live view of the file was overwritten when the
  bytes landed, while both calls reported success.
  - **The coordinator.** The Python coordinator marks each such win in memory
    when its request names a file (`post-edit-cas`, `/basis/commit`,
    `/session/commit_all`), and refuses a `pre-edit` that sends
    `"on_commit_landing": "refuse"` on a strict path while the mark is in
    force, with HTTP 200 `{"ok": false, "reason": "commit_landing",
    "committed_version": N, "expires_in_sec": E}`, plus the `handoff` key when
    the path has a transfer record. A refusal changes nothing. The mark lifts
    at the first of: the commit's bytes replace the file, a later commit moves
    the version, or 60 seconds pass (`COMMIT_LANDING_TTL_SEC` in
    `ccs.core.commit_landing`); past that a plain write heals a commit that
    never reached disk. The committing session's own writes are never
    refused. Only the exact string `"refuse"` opts in: any other value, or
    none, is answered as before. Every `/status` view adds
    `pre_edit_commit_landing: true` and the counters
    `pre_edit_commit_landing_refusals_total` and
    `commit_landing_expired_admits_total`. Nothing in `state.db` or the
    registry changes.
  - **`CoherentVolume`.** `write()` sends the key with every write and, where
    it used to succeed, raises the new `CommitLanding`
    (`ccs.core.exceptions`), a `StaleView` subclass carrying `path`,
    `committed_version` and `expires_in_sec`, in both `on_error` modes,
    writing nothing and taking no grant. An `except StaleView` handler catches
    it; recover by waiting about a second, then `read_with_version()` and
    `write_cas_at()` at the version that read returns. `guards_commit_landing`
    reports `True`, `False` (the Node coordinator, an older Python
    coordinator, or a `remote_endpoint` volume) or `None` (cannot tell), read
    at attach; an attach never fails for it. A compare-and-swap's
    `CommitUnconfirmed` messages now give the committer's own recovery: bytes
    a re-read returns other than its own or exactly the ones the change was
    based on are someone else's commit to merge into; when a re-read is
    refused, or returns exactly those bytes, and `guards_commit_landing` is
    `True`, write the bytes with a plain `write()` from the same volume, and
    follow the `CommitLanding` it raises if another session's commit is
    landing; otherwise wait up to about a minute before writing.
    The split-pair read refusal and the effect gate's split-pair hold now say
    to retry for up to about a minute, where they said a few seconds, and the
    read refusal says that a plain `write()` is refused with `CommitLanding`
    until the commit lands or the minute passes. A script that matches those
    texts byte for byte must accept the new wording.
  - **MCP server.** `swg_write` answers the refusal as
    `reason: commit_landing`, `recover: read_then_merge`, `retryable: false`,
    with a `next_step`, where it used to succeed. `swg_write_cas`'s
    `commit_unconfirmed` answer gains a `next_step` with the committer's own
    recovery, `swg_status` adds `guards_commit_landing`, and the `swg_read`,
    `swg_write` and `swg_status` descriptions and the server instructions say
    the same. A host that matches `reason` or `recover` must accept
    `commit_landing` and `read_then_merge`.
  - **Unchanged.** The Claude Code hooks never send the key, the Claude Code
    plugin's Node coordinator ignores it, and a request without it gets the
    answers it got before. The routes this leaves open are under **Known
    limitations**, and the guide's "Mixing plain and compare-and-swap writers"
    section documents the refusal, the recovery and those routes.
- **Registry schema version 11 (forward-only).** Every SQLite store gains one
  table, `effect_records`, for the effect-outcome record (under **Added**); no
  other table changes. The coordinator migrates `.coherence/state.db`, and
  `agent-coherence-workspace` its `.coherence/workspace.db`, on their next
  writer open, from version 10 or any earlier version, and there is no down
  step: 0.16.0 and 0.16.1 refuse a store this release has opened, with
  `SchemaVersionError` and `reason` `schema_newer`, and earlier releases
  refuse it with a `SchemaVersionError` that carries no `reason`. Read-only
  tools, such as
  `agent-coherence-replay resolve`, never migrate, so they refuse a version-10
  store with `schema_older` until a writer of this release opens it. Back up
  `.coherence/` before the first start of this release; the guide's
  "Upgrading from 0.16.1" section gives the steps.
- **The wheel carries the Apache-2.0 `LICENSE` file.** It ships as
  `agent_coherence-X.Y.Z.dist-info/licenses/LICENSE`, and the metadata
  declares `License-Expression: Apache-2.0` with `License-File: LICENSE`
  (PEP 639); earlier wheels named the licence but held out the file. Building
  from source now needs setuptools 77 or newer, which build isolation fetches
  by default.
- **The release SBOM lists what installing the wheel installs.** The release
  workflow now installs the built wheel alone into a new environment, with no
  pip, build tools or SBOM tool in it, and runs `cyclonedx-py` against that
  environment, so `sbom.cyclonedx.json` lists `agent-coherence` and the
  dependencies of `pip install agent-coherence`. Earlier SBOMs were taken from
  the release job's own environment and also listed the build and SBOM tools
  and the `[diagnose]` extra's dependencies.
- **The release SBOM tool is pinned, and the SBOM is CycloneDX 1.6 with
  repeatable output.** The release workflow installs `cyclonedx-bom` 9.0.2
  and `cyclonedx-python-lib` 11.14.0 into an environment of their own with
  `pip install --require-hashes` from `.github/requirements/sbom.txt`, apart
  from the build tools, and runs `cyclonedx-py environment --spec-version 1.6
  --output-reproducible`. Earlier releases installed whatever version was
  newest; older versions of the tool write CycloneDX 1.5 by default, and
  versions of `cyclonedx-python-lib` before 11 leave this package's licence
  out of the SBOM. The SBOM no longer carries a timestamp or serial number,
  so generating it again for the same wheel gives the same bytes.
- **A release below the newest release stays off Latest and off the MCP
  Registry.** The release workflow marks a GitHub release Latest only when it
  is a final release at or above every final `vX.Y.Z` tag of the repository,
  read from GitHub rather than from the checkout, and it decides this after
  the PyPI publish, just before the GitHub release is created, rather than
  when it builds. The decision runs in a job that can only read the
  repository; the job that creates the GitHub release still runs only
  actions pinned by commit. When the tags cannot be read, the release is not
  marked and the run shows a warning. The MCP Registry workflow publishes a release only while it is the
  latest. A fix released on an older `release/X.Y.x` line therefore leaves
  the newer line as Latest and on the registry, even when the two are tagged
  close together.
- **The release tag check runs a pinned `packaging`.** Earlier releases
  installed `packaging` for the tag check at whatever version PyPI served. The
  release workflow now installs `packaging` 26.2 as a wheel only, with `pip
  install --require-hashes` from `.github/requirements/release-tag.txt`, and
  its build job no longer restores the pip cache that CI runs share, so a
  cached wheel cannot stand in for a pinned one there.
- **Support-line branches get CI and keep their stored formats.** Pull
  requests into `release/**` now run CI. For one, CI also checks that the
  line keeps the stored formats of its base release `vX.Y.0`: the SQLite
  store's `user_version`, the Postgres schema's `schema_version()`, and the
  schema objects the SQL in each store's source code creates, drops or
  changes: tables and their columns, indexes, triggers, views, types,
  sequences, functions with their parameters and result, and drops and
  renames (`python tools/check_release_tag.py --support-line
  release/X.Y.x`), since a line takes no store migration. A definition
  changed under the same name, such as a column's type or a function's
  body, is not compared. The pre-release readiness check
  (`tools/check_release_readiness.py`, run before every release) also reads
  the rules GitHub applies to each `release/X.Y.x` branch and fails unless
  they require a pull request and the `Architecture Checks` status check,
  the CI job that runs that comparison. Only branch rulesets count, since
  classic branch protection is not visible to the check; when it cannot
  read the branch list or a line's rules, it fails and says it could not
  tell. While no `release/X.Y.x` branch exists it passes and says so. See
  "Release lines" in `docs/security.md`.
- **The release workflow refuses a tag off `main` and its line, and a patch
  release that changes a stored format.** Before it builds anything, it now
  checks, through GitHub, that the tagged commit is on `main` or on the
  tag's own `release/X.Y.x` line; when GitHub cannot answer, the release
  stops and says it could not tell. It also refuses a patch release, any
  release above `vX.Y.0` on its line (such as `v0.17.1`, `v0.8.4.1`,
  `v0.17.1rc1`, or `v0.17.0.1` and `v0.17.0.post1` on `v0.17.0`
  itself), whose stored formats differ from those of `vX.Y.0`, the
  same comparison CI makes for a line, wherever the patch was tagged. A
  store change therefore ships in a minor release: 0.9.1, 0.9.2 and 0.9.3
  added SQLite columns and a table, 0.9.3 also moved the store from version
  1 to 2, and 0.14.1 added a table, so each would now ship as a minor
  release.
- **The bring-your-own-substrate examples call methods their classes have
  ([#649](https://github.com/Cohexa-ai/agent-coherence/issues/649)).**
  The examples in the README, the guide and `docs/usage/byo-substrate.md`
  called `commit()`, which neither `CoherentRow` nor `CoherentObject` has, and
  their comments pointed to `reacquire()`, which neither has. The README's
  example also passed an `artifact_id` keyword the `CoherentRow` constructor
  does not take, and the S3 example passed a `key_prefix` keyword that does not
  exist. Each example now wraps the binding in `CoordinatedSubstrate` with a
  `SubstrateCoordinatorSession`, as `examples/coherent_row/main.py` does, and
  calls `commit()` and `reacquire()` on the wrapper. The S3 example uses a
  workspace root of its own, because a row and an object with the same id under
  one root share one coordinator record. The docs now say that the deny before
  a stale write comes from the wrapper, for keys that match the `managed` globs
  the coordinator started with, and that the bare binding refuses a stale write
  only when the write runs. They also said an agent's next read is denied. A
  `read()` returns the current bytes unless it is called with
  `on_stale="raise"`, and the next `commit()` is denied until `reacquire()`,
  even after such a read. The guide and `docs/usage/byo-substrate.md` no longer
  say `CoherentObject` has the same surface as `CoherentRow`, and they name the
  two S3 policy helpers as functions of `ccs.adapters.coherent_object`. The
  guide and `docs/security.md` say that the substrate session sends
  `name_kind`, not the binding. A new test parses every Python block in those
  sections. It fails when a block imports a name that does not exist, calls a
  method its class does not have, or passes arguments the method does not take,
  and it checks each `Class.member` the prose names.
- **The docs no longer call the library "the verified record"
  ([#616](https://github.com/Cohexa-ai/agent-coherence/issues/616)).**
  The README and `docs/why-coherence-matters.md` called `agent-coherence` the
  verified record for the state agents share. This package's coordinator keeps
  current state and a count of refusals, and by default no history of each
  commit. The README now says what is tracked and what is kept. It says a stale
  write to a managed path is never silently applied on `CoherentVolume` and the
  MCP tools, that the Claude Code hooks deny one only in strict mode, and that
  `CCSStore` and the other framework adapters do not refuse one. It links the
  guide's "Limits and boundaries" section. `docs/why-coherence-matters.md` now
  calls coherence a check on shared artifact state, not a record or a ledger. A
  new test fails if "verified record" or "ledger" appears again in the README,
  the guide or that page.
- **The README benchmark table matches its result files
  ([#664](https://github.com/Cohexa-ai/agent-coherence/issues/664)).**
  The real-workload table gave Reads:Writes as 8:3 for code review and 8:4 for
  high-churn. The result files under `benchmarks/results/langgraph_real/`
  record 15:4 and 8:5, counting the setup write that seeds the shared artifact,
  and the table and the guide now use those counts. The caption now says the
  graphs call a fake chat model, and that the token counts estimate the
  artifact content store reads and writes move, not tokens a model used. A new
  test checks every row against its result file.
- **TC-1 is described as the sweep it runs
  ([#650](https://github.com/Cohexa-ai/agent-coherence/issues/650)).**
  The README, the guide and `docs/reproduce.md` described TC-1 as one agent
  whose source drifts. The sweep runs four agents that write at 5% of their
  actions and varies how often the source changes, so some of its re-fetches
  follow a peer's write, and the docs now say so. The 30% crossover is now
  given as `r ≈ 0.32`, interpolated between the `r = 0.30` and `r = 0.35`
  samples. The docs and two examples said `r ≈ 0.31`, and the pre-registration
  called it directly observed. The PASS verdict and its thresholds are
  unchanged, and the `0.9.3` entry keeps its wording. `docs/reproduce.md` said
  the seeded sweep reproduces `benchmarks/results/cost_sweep_published.json`
  byte for byte. The code it was committed with still does. Later changes to
  how invalidations are applied move every savings figure by less than 0.1
  percentage points, so current code does not match it byte for byte, and
  `docs/reproduce.md` and the pre-registration now say so. The README points
  to the full-grid command, since `tools/run_cost_sweep.py` with no flags runs
  a smaller grid.
- **Docstrings, comments and doc lines match the code and the measurement they
  describe ([#615](https://github.com/Cohexa-ai/agent-coherence/issues/615)).**
  `TlsConfigError`'s docstring says its `reason` is the human message, not a
  token. The OpenAI Agents adapter's docstring says the crash-recovery sweep
  that reclaims a stranded grant is on by default. The HTTP coordinator's
  module docstring says the lifecycle module constructs the server, and the
  MCP deny table's comment gives the reason a bare retry after
  `other_holder` is safe: the retried compare-and-swap is checked against the
  same expected version. The README's TLA+ paragraph says `make tla-check` runs
  every spec but `AtomicPublish`, that CI checks the
  specs as written, and that the mutant recipes are applied by hand. The guide
  now records how models responded to one of the `.coherence/hook_on_held`
  setting's denies, the one for a coordinator that does not answer, measured
  with this package's hook client. The deny that names a holder and the
  plugin's Node hook client are not measured yet, and the setting stays off by
  default. The 0.16.1 entry, which says no response was measured, is left as
  released.
- **The docs say when two restores can lose a write, and which surfaces get an
  invalidation signal
  ([#667](https://github.com/Cohexa-ai/agent-coherence/issues/667)).**
  The guide's restore section and its Limits list now say that two restores
  of different checkpoints that share a member, run at the same time by two
  `WorkspaceVersioner` objects, can both report the member `restored` while
  only the last write is live. The guide called two restores of the same
  checkpoint the obvious case of this. They are not: both put back the same
  captured bytes, and when their controllers differ the second one's
  registration is refused `already_registered`. The README said every write
  publishes a ~12-token invalidation signal. Only the in-process adapters
  (`CCSStore` and the LangGraph, CrewAI, AutoGen and OpenAI Agents SDK
  adapters) send one, under the default `lazy` strategy; 12 tokens is the cost
  the simulator models for it, and the LangGraph benchmark table counts no
  tokens for signals. `CoherentVolume`, MCP and Claude Code hook peers learn of
  a write at their next request. The README's stale-read row and the matching
  guarantee in `ccs.testing.claim_ladder` now say that `CoherentVolume.write()`
  and the MCP `swg_write` deny the write on managed paths and that the Claude
  Code hooks deny it only in strict mode, and that rung adds a proving test for
  the strict-mode hook deny. The guide's Limits list and its "When each case
  holds" table add a `/session/commit` win to the cases the commit-landing
  refusal does not cover, and the Limits list names what is covered by tests
  rather than a TLA+ spec.

### Fixed

- **An in-process `commit()` that passes no content hash records the hash of
  the body it commits
  ([#824](https://github.com/Cohexa-ai/agent-coherence/issues/824)).** It kept
  the previous commit's hash while the version moved, so the recorded hash
  described bytes the commit had replaced. The framework adapters' writes commit
  this way, and the `Artifact` they return carries the same hash as the
  record. A basis member naming the hash of the bytes from before such a
  commit now holds with `basis_member_content_differs`, and one naming the hash
  of the committed bytes proceeds. A simulated source mutation records the hash
  of its new body.
- **A bearer that is not printable ASCII text on one line is refused before any
  request.** `resolve_remote_endpoint` raises `CoordinatorUnavailable` for a
  secret with a line break, tab, other control character or non-ASCII character,
  as it already did for an empty one. In local mode too, a `.coherence/hook.secret`
  like that, or one that is not UTF-8, makes `resolve_endpoint` raise `CoordinatorUnavailable`
  naming the file. An endpoint built any other way with such a bearer is refused
  when a request is made: `CoordinatorUnavailable` with `never_sent` set, and
  nothing is sent.
- **A FIFO at `CCS_REMOTE_SECRET_FILE` or `CCS_REMOTE_CA_FILE` no longer hangs
  the client ([#536](https://github.com/Cohexa-ai/agent-coherence/issues/536)).**
  A FIFO with no writer at the secret path blocked reading the remote-mode config,
  and so constructing a `CoherentVolume`; at the CA path it blocked every https
  request. A directory at the CA path left one descriptor open per request. Both
  are now refused at once. A secret file that is not UTF-8 now leaves no bearer
  and logs a warning, and a CA bundle that is not ASCII text raises
  `TlsConfigError`.
- **`--prepare-for-migration` stops the coordinator even when releasing grants
  fails partway.** After it answers, the drain releases every write grant
  still held and then stops the coordinator. A store read that raised during
  that walk ended the drain there, so the coordinator kept running. Now the
  failure is logged as one error, the grants not yet reached stay unreleased,
  and the coordinator still stops. This holds for every coordinator, whichever
  store it keeps its state in.
- **`**/plan.md` no longer matches `myplan.md`
  ([#663](https://github.com/Cohexa-ai/agent-coherence/issues/663)).** In a
  policy pattern with `**`, a `**/` that starts a path segment and has more
  pattern after it now matches zero or more whole directories, as the guide
  says. It used to match any run of characters, so the default `**/plan.md`,
  `**/task.md` and `**/spec.md` also tracked names that only end in those, such
  as `myplan.md` or `implementation_plan.md`, at any depth. A user pattern in
  `tracked.yaml`, `ignored.yaml` or `strict_mode.yaml`, and a `CoherentVolume`
  `managed` glob (so the MCP server's `SWG_MANAGED` too), narrows the same way:
  `docs/**/plan.md` no longer matches `docs/myplan.md`, and a volume with
  `managed=("**/plan.md",)` no longer treats `myplan.md` as managed. A `**/`
  that ends a pattern (`docs/**/`) and a `**` inside a segment (`a**/b`) match
  as before. The plugin's Node coordinator and Node hook client match the same
  way from plugin 0.8.0. An older plugin's Node coordinator or Node hook client
  can disagree with this release on such names, including a `CoherentVolume`
  from this release attached to that coordinator.
- **`StaleReadGeneration` carries its `reason` token
  ([#615](https://github.com/Cohexa-ai/agent-coherence/issues/615)).**
  Its docstring said it carries `"stale_read_generation"` so a client matches
  it exactly, but the class had no `reason` attribute. It now has that
  class-level `reason`, as `ViewWedged` and the module's other reason-carrying
  errors do.
- **`CoherentRow` refuses a value column that does not hold bytes
  ([#651](https://github.com/Cohexa-ai/agent-coherence/issues/651)).**
  `read()` and the reconciliation of an unconfirmed write converted the stored
  value with `bytes()`, which turns an integer into that many NUL bytes and a
  list of small integers into bytes. So a table whose value column was not
  `bytea` read back as content. `read()` now raises `CoherenceError` naming the
  table, the column and the Python type, never the value, and reconciliation
  holds instead of deciding on those bytes. `bytes`, `bytearray` and
  `memoryview` values read as before. The guide and the bring-your-own-substrate
  page now state that the value column must be `bytea` and the version column an
  integer.
- **`agent-coherence-replay` now checks compare-and-swap commits
  ([#613](https://github.com/Cohexa-ai/agent-coherence/issues/613)).**
  Replay used to count a version as committed only when a plain write
  committed it. A version won by `write_cas`, `write_cas_at`, `atomic_publish`,
  `commit_if_basis` or a snapshot session's commit is logged as `commit_cas`
  or `commit_all`, and replay skipped those rows. So a version regression or a
  stale read among those commits replayed clean, with exit 0. Monotonic-version
  now checks those versions, and stale-read compares later reads with them.
  Lost-write still applies its owner-state rule to plain writes only, because a
  compare-and-swap winner commits without a write grant by design. A
  compare-and-swap that reads its comparand in the same tick it commits can now
  show that read as an AMBIGUOUS stale-read entry. Such entries are counted in
  the summary and leave the exit code unchanged.
- **A policy file nested more than 64 levels deep is refused before the parser
  reaches Python's recursion limit
  ([#696](https://github.com/Cohexa-ai/agent-coherence/issues/696)).** A policy file is a flat list of
  patterns. The Python coordinator now counts how deep a file's lists and
  mappings nest, using PyYAML's event parser, which does not recurse. It
  refuses a file nested deeper than 64 levels as not valid YAML, before
  PyYAML's recursive parser runs. Before, such a file drove that parser to the
  interpreter's recursion limit. It was still counted as a rejected pattern,
  but a garbage collection that ran at that depth could fail the cleanup code
  it called, and one test failed intermittently on Python 3.11. A file nested
  65 to about 490 levels deep used to load and now loads as not valid YAML,
  both when the coordinator reads it and when a track or untrack writes to it.
  So does a file where an alias (`*name`) points to a list or mapping, since
  that can build a value nested far deeper than the file looks, or a list that
  holds itself. An alias of a string still loads. The plugin's Node coordinator
  does not cap nesting yet.
- **The held-file deny no longer says the file comes free after 10 to 30
  minutes ([#628](https://github.com/Cohexa-ai/agent-coherence/issues/628)).**
  The opt-in deny the hook client gives for an edit of a
  strict-mode file another agent holds (`.coherence/hook_on_held`) said the
  file comes free when that agent lets go of it "or after 10 to 30 minutes".
  The Node coordinator runs no timer: it gives the file to an opted-in edit
  once the holder has held it for 30 minutes, and never frees it after 10. The
  deny now says the file comes free when that agent lets go of it, or at the
  latest once that agent has held it for 30 minutes, which holds on both
  coordinators. A script or prompt that matches this deny byte for byte must
  accept the new wording.
- **`agent-coherence-coordinator --prepare-for-migration` stops the
  coordinator's process, not only its port
  ([#510](https://github.com/Cohexa-ai/agent-coherence/issues/510)).** It printed
  `coordinator shutdown clean` and exited 0 while the detached worker lived on,
  holding the workspace lock and its port line in `server.pid`, so no session
  start, CLI start or `CoherentVolume` could bring a coordinator up until
  someone killed the worker, and with `.coherence/hook_on_held` set to
  `refuse` every strict edit was denied meanwhile. A direct
  `POST /admin/prepare-for-migration` did the same. The route now stops the
  coordinator through the same sequence as an idle stop, which takes the port
  out of `server.pid`, frees the lock and lets the worker exit, and the command
  reports a clean stop only once the lock is free, including when it finds a
  `server.pid` with no port. If the lock is still held, or cannot be checked,
  15 seconds after the port closed, it exits `2`.

### Security

- **A `CoherentVolume` never reads or writes a path into the coordinator's
  state directory that a caller names, and holds to that at the file it
  opens.**
  Every method that takes a path raises the new `WorkspacePathRefused` (a
  `CoherenceError`, `reason` `workspace_path_refused`, `kind`
  `coordinator_state`) for a path that resolves into `.coherence` in any
  letter case, before it sends anything, and so do `check_basis` and
  `commit_if_basis` for a basis member that names one. Every read, hash,
  staging write and replace opens the resolved path from the root one
  directory at a time with `O_NOFOLLOW`, so a link on the path that the
  resolve did not follow is refused (`kind` `link_on_path`), and the state
  directory is refused under any name. A write stages its bytes in a file
  created exclusively under a fresh random name, never through a link, and
  walks the path again before the rename; a read never blocks on a FIFO or
  device. The `stale-write-guard-fs` path tools answer the refusal as
  `invalid_path` with `recover: fix_path` and a text that names neither the
  path nor the root (`swg_effect_begin` answers a refused basis member as
  `effect_input_invalid`), and `install()`'s open() shim hands a `.coherence`
  path to the real `open`. Links your path spells are followed once, as
  before. Upgrading: a write's staging file is `<name>.<16 hex digits>.tmp`;
  the volume needs read permission on every directory on a file's path, so
  a directory that may be searched but not listed now answers `EACCES`; a
  single-file `atomic_publish` refused at the file raises the refusal itself,
  a multi-file one `PublishMaterializationError`; and code that catches
  `CoherenceError` from a volume method now also catches this refusal. See
  [Coordinator state through a `CoherentVolume`](docs/security.md#coordinator-state-through-a-coherentvolume).
- **The `stale-write-guard-fs` MCP server refuses a symbolic link into its
  coordinator's state directory spelled in another letter case.** A path is
  already refused when its first component is `.coherence` in any letter case,
  because a case-insensitive disk such as the macOS default maps every
  spelling to the one directory. The name a symbolic link resolves to is now
  held to the same rule. Before, a link inside the workspace whose target
  spelled the directory in another case was accepted, so on such a disk a read
  or write through it reached the coordinator's own state. Every path tool now
  answers `invalid_path` for it, whether or not the directory exists yet.
- **An empty `CCS_REMOTE_CA_FILE` no longer makes the remote-mode client
  trust the system's certificate authorities
  ([#536](https://github.com/Cohexa-ai/agent-coherence/issues/536)).** The
  client passed the file's content to `ssl.create_default_context` as its only
  CA data. An empty file passed none, so Python loaded the system's default
  trust store, and the client accepted a coordinator certificate signed by
  any authority that store trusts, not only by the private CA the file was
  meant to hold. An empty or whitespace-only bundle now raises
  `TlsConfigError` naming the path, and nothing is sent. Remote mode
  (`CCS_REMOTE_COORDINATOR=1`) stays experimental and off by default.
- **A malformed coordinator bearer no longer reaches exception text
  ([#536](https://github.com/Cohexa-ai/agent-coherence/issues/536),
  [#870](https://github.com/Cohexa-ai/agent-coherence/pull/870)).** A bearer
  holding a line break or another control character, read from
  `CCS_REMOTE_SECRET_FILE` or `.coherence/hook.secret` or passed in code, went
  into the request's `Authorization` header. The `ValueError` Python's HTTP
  client raises for an invalid header value quotes the whole header, bearer
  included, and the client let it propagate, so a caller that logged or
  printed the error exposed the secret. Such a bearer is now refused before
  any request with `CoordinatorUnavailable`, which carries no part of it and
  no exception chain. A secret file whose content breaks the rule leaves the
  client with no bearer and logs the reason, never the content.

### Known limitations

- The commit-landing refusal (under **Changed**) sees a commit land only by
  the file changing. A write inside the window that does not ask for the
  check (a Claude Code hook edit, a client from 0.16.1 or earlier, a write the
  coordinator admitted without deciding it in time, or an edit made outside
  the coordinator) is not refused, and it lifts the refusal, so a checked
  plain write after it is admitted and then lost when the commit lands
  (#248).
- When a second compare-and-swap of a file wins before the first one's bytes
  land, only the second is marked, and the first landing lifts that mark
  before the second lands (#248).
- A `/session/commit` win is not marked, so a plain write made before its
  client writes the committed bytes is admitted and lost when they land
  (#248).
- The marks live in the coordinator's memory: a coordinator restart inside a
  landing window leaves that window unguarded (#248).
- A commit whose disk write takes longer than 60 seconds can overwrite a
  plain write admitted after the bound; `commit_landing_expired_admits_total`
  counts such admits (#248).
- Only strict paths are checked: a plain write of a tracked path that is not
  strict is admitted inside a landing window, and the commit overwrites it
  when it lands (#248).
- The refusal covers one coordinator process on one host. A
  `remote_endpoint` volume sends its paths as keys, so its plain writes are
  never checked, and its `guards_commit_landing` reads `False` (#248).
- The Claude Code hooks never ask for the check, and the Claude Code plugin's
  Node coordinator ignores it, so a plain write inside a landing window is
  still lost there (#248).
- When the coordinator abandons a compare-and-swap's answer after the win (a
  handler timeout, or a failure after the commit is recorded), the committer
  never writes its bytes, and other sessions' plain writes of the file are
  refused for up to 60 seconds, where before they healed it at once. The
  committer's own plain write still heals it at once (#670).
- The SQLite store runs in WAL mode at `synchronous=NORMAL`, so a commit the
  coordinator has acknowledged survives a crash of its process but not a
  power loss or an operating-system crash: the store can come back without it
  while the file already holds its bytes. Only effect-outcome begins and
  settles are synced at `synchronous=FULL` (#666).
- `CoordinatorService.effect_gate` with `effect=` fires the effect when its
  session ended after `decide`'s last read and no member moved, since the
  re-validate step compares versions only. A read through the ended session
  raises `SessionInvalidated`, and the commit form raises at its commit and
  writes nothing (#463).
- With the coordinator's state in Postgres, a store answer lost on a
  `pre-edit`, a post-edit failure release or a session-stop release is
  answered as a refusal or a grant still held, not as an unknown outcome. A
  `CoherentVolume` raises that refusal as `StaleView`; in a Claude Code
  session it carries no `permissionDecision`, so Claude Code decides the edit
  as it otherwise would, unless `.coherence/hook_on_held` holds `refuse` and
  the file is strict. A grant left held this way stays held until its holder
  releases it again (a Claude Code session at its next `session-stop`, a
  `CoherentVolume` at `release()`, `reacquire()` or `close()`), or until the
  sweep reclaims it, by default from a holder quiet for 10 minutes or one
  that has held the path for 30 (#778).
- The verification read behind `gate()` and `swg_gate` registers a tracked
  path the coordinator holds no record of, at version 1 with a `SHARED` grant
  for the caller. The fence then proceeds for an input captured at version 1,
  even when the file changed after the capture, where
  `POST /hooks/effect-fence` holds `input_vanished`, and holds
  `version_moved` for a later capture (#792).
- A basis check compares only the members it is given: a retry that leaves
  out an input the decision read, or passes a freshly read member with work
  built from the old bytes, proceeds.
- When all eight of the Python coordinator's handler slots are busy it
  answers `503`. This package's hook client now tells the model when a
  `pre-edit` was not checked, but the edit still goes ahead; its other hook
  events, and every hook of the Claude Code plugin's Node hook client, still
  turn that answer, a client timeout or a dropped connection into `{}`, so a
  stale warning is lost and, in strict mode, a deny becomes an allow (#223,
  #414).
- A peer that sends a byte before each timeout (#393), or reconnects as each
  connection is dropped (#394), still holds the Python coordinator's handler
  slots, and a `POST /handoff/transfer` of 64 paths holds one for about 0.1 s
  (#280).
- When a Claude Code session's caller principal is refused and claiming again
  cannot fix it, both hook clients answer `{}` and write one line to stderr,
  so the session's later edits run uncoordinated and the model is not told
  (#258).
- In strict mode a Bash or Grep deny says that retrying the same command will
  be denied again, but the identical retry is allowed (#242), and a Read and a
  Write sent in one message, or a Read of part of a file, can let a whole-file
  write built from an old copy through (#624).
- The hook client's refusal of edits of held strict files stays off by default
  (#519), and with it on a shell command can still write a strict file another
  session holds (#516).
- Foreign-write detection misses writes when the coordinator root is not the
  top of the git work tree that holds the file (#241).
- A `stale-write-guard-fs` server that exits without closing its volume leaves
  its write grants standing until the coordinator takes them back (#591); a
  model that runs both the plugin's hooks and a refuse-mode MCP server is two
  sessions to the coordinator (#592); a grant held by an attempt the volume no
  longer records cannot be given back from the MCP server (#596); and a
  `swg_write` refused for its caller principal after its grant was taken says
  nothing about that grant (#599).
- In displace mode a strict `CoherentVolume` reads a pre-edit answer that is
  neither `ok: false` nor degraded as an admit (#590).
- A `CoherentVolume` from 0.16.0 or earlier that reads through a coordinator
  from 0.16.1 or later can have a stale view healed by its second plain read
  (#629).
- Repeated `write_cas` conflicts add a `conflict_counters` row per refused
  attempt, so the table grows without bound (#539), and a warn-mode re-read
  of a file a formatter rewrote after its commit is still warned stale a
  minute later (#527).

## [0.16.1] - 2026-11-15

**A strict-mode Claude Code session whose copy of a file went stale can read the file again after one deny and keep working, and the deny texts say so; a volume or substrate session merges its globs into the policy files under their locks and reports a policy problem as `PolicyFileRefused`; and the Claude Code hook client gains an opt-in deny for edits of a strict file another agent holds, off by default.**

**Upgrade note:** upgrade the coordinator, its clients (`CoherentVolume`, the MCP server, the hook client and the console scripts) and the Claude Code plugin together, and pair this release with plugin 0.7.1 or later: the stale-read recovery changes both coordinators, and a `CoherentVolume` from 0.16.0 or earlier that reads through a coordinator with the recovery can have a stale view healed by its second plain read (#629). A coordinator that was running before the upgrade keeps the old behaviour until it restarts. A script or prompt that matches the strict-mode deny texts byte for byte must accept the new wording. A volume or substrate session now raises `PolicyFileRefused`, a `CoherenceError` and not a `CoordinatorUnreachable`, for a policy file it cannot load, lock or write, and the `stale-write-guard-fs` server exits `2` for one where it exited `1`; an opted-in `pre-edit` with a malformed subagent id answers `400`. The registry schema stays at 10, so nothing migrates. The hook client's held-file deny (`.coherence/hook_on_held`) stays off by default.

### Added

- **The Claude Code hook client can deny an edit of a strict-mode file another
  agent holds, behind a workspace setting that is off by default (#519).** A
  Claude Code edit was an ordinary `pre-edit`: an edit of a file another agent
  held was admitted with a "Concurrent edit detected" note, landed, and left
  the holder's grant INVALID. With `.coherence/hook_on_held` holding `refuse`
  (`echo refuse > .coherence/hook_on_held`), the hook client's `pre-edit` of a
  path that is strict under the coordinator's fold profile reads
  `/status?detail=metrics` and, when the coordinator advertises
  `pre_edit_if_unheld: true`, sends `"if_unheld": true`. A clean admit, and a
  deny the coordinator wrote (the strict-mode stale deny, the handoff giver's
  deny), reach Claude Code as before. An `other_holder` refusal becomes a deny
  that names the holder by the first eight characters of its agent id and says
  the file comes free when that agent lets go of it or after 10 to 30 minutes;
  a subagent refused by the session that started it is told to report the
  change back to that session instead. Every other answer, a coordinator whose
  `server.pid` names a port but that does not answer or has died, a malformed
  answer, any other failure to read the coordinator's state files, and a
  present but malformed subagent id, which is not sent, become one deny saying
  the coordinator could not confirm that no other agent holds the file. Where
  no port is known (no `server.pid`, or one with no port line, as a clean stop
  leaves it) the edit is admitted as before. The client sends no release after
  that deny, so a request that landed late can leave the session holding the
  file until its turn ends normally or the coordinator reclaims it.
  - **Off by default.** The file's content, with at most one trailing newline
    removed, must be exactly `refuse`. No file, an empty file or `displace` is
    off, and every hook then sends and prints what it did before. Any other
    value is off too, and prints one stderr line on each `pre-edit`. With it
    on, a coordinator that does not advertise `pre_edit_if_unheld` gets the
    ordinary request, plus one stderr line, and every other hook event and
    every other path sends and prints what it did before.
  - **Who gets it.** Only this package's hook client,
    `agent-coherence-hook-client`, reads the setting. The Claude Code plugin's
    `bin/hook-client` runs the plugin's Node hook client whenever `node` is on
    PATH and a built Node client exists, and falls back to this client only
    otherwise, so most plugin installs keep today's behaviour with the setting
    on until the Node client follows.
  - **Not yet measured.** A session that read the file, was refused, and then
    saw the holder commit is denied once more, and its next Read of the file
    is admitted (#514; see **Fixed**). A refused session can still write the
    file with a shell command (#516). The setting is a workspace file, so a
    model can turn it off or drop the path from `.coherence/strict_mode.yaml`.
    How models respond to the deny is not yet measured with real Claude Code
    sessions, and the setting stays off by default until it is.
  - The deny texts, the setting's values and the table from coordinator answer
    to outcome ship as fixtures in `tests/fixtures/hook_on_held/`, so another
    hook client can reproduce them byte for byte. The guide's "Refusing a held
    strict file in Claude Code sessions" section has the texts and the details.

### Changed

- **The strict-mode deny texts for a stale copy say that reading the file
  again returns the current version, and `CoherentVolume` marks its plain
  reads (#514).** These go with the recovery under **Fixed**.
  - **The commit and grant-change texts.** The text for a peer's commit and
    the text for a revoked grant keep their first sentence, and the rest now
    reads `Read <path> again with the Read tool: the next Read returns the
    current version, and edits of <path> are denied until you have read it.`,
    where it said to re-read the file via the Read tool and that retrying the
    same operation would produce the same denial. `pre-read`, `pre-edit`,
    `pre-bash` and `pre-grep` send these two texts, so the Bash and Grep
    denies no longer say that a retry gets the same denial, which their
    re-grant had already made false (#242).
  - **Two texts for a Read that reading again does not clear.** A stale Read
    whose bytes are not the recorded content, or that carries no hash because
    the file is gone, gets `Stale read denied: <path> on disk does not match
    v<n>, the last version committed through the coordinator, and no session
    committed the change, so it was made outside the coordinator. ...`, which
    keeps the same-denial sentence, or, while another session holds a write
    of the file it has not committed, `Stale read denied: another agent is
    writing <path> and has not committed it yet, so <path> on disk does not
    match v<n>, the last version committed through the coordinator. Wait for
    that write to be committed, then Read <path> again with the Read tool.`
    This coordinator picks the second only when that session was active in
    the last 5 seconds; the Node coordinator picks it for any such session.
    The guide's "After a strict-mode stale deny" section quotes all four texts
    in full.
  - **The never-read arm.** A session that never read the file, and whose
    bytes differ from the record, gets the same two texts, where it got the
    commit text, which named the last committer, or `agent <unknown>` when
    nobody had committed, as the writer of bytes no session committed.
  - **Unchanged.** The out-of-band text for a reader that still holds a valid
    grant, and the handoff giver's deny, keep their bytes. Each text is the
    same bytes for a given file and event, and the Claude Code plugin's Node
    coordinator sends the same bytes from plugin 0.7.1.
  - **Other texts that sent a session to read again.** The sweep's reclaim
    notice now ends `Read it again with the Read tool before you edit it.`,
    where it said `Re-fetch via pre-read and retry.`, and the
    `agent-coherence-transfer` hint after `handoff_not_held` now says that on
    a strict-mode path the first read is denied and grants nothing, a Claude
    Code session reads the file again with the Read tool, which grants it once
    the file holds the last committed bytes, and a volume calls `reacquire()`.
  - **The volume's marker.** `CoherentVolume.read()` and the `open()` shim
    send `"want_owner_generation": true`, as the volume's versioned reads
    already did. Without it they sent what a Claude Code hook read sends, so
    the recovery would have healed a volume's stale view on its second plain
    read, and a later `write()` of a buffer built before a peer's commit would
    have been admitted. With it every volume read keeps the deny that only
    `reacquire()` clears. The answer gains an `owner_generation` that `read()`
    does not use.
  - **Version skew (#629).** A `CoherentVolume` from 0.16.0 or earlier marks
    none of its plain reads. Reading through a coordinator with the recovery,
    such as the Claude Code plugin's Node coordinator from plugin 0.7.1, its second plain read of a file whose copy went stale is admitted,
    and a later `write()` of a buffer built before a peer's commit is admitted
    too. Upgrade the library together with the plugin.

- **The Python coordinator answers `400` to an opted-in `pre-edit` whose
  subagent id is malformed, where it read the id as the parent (#519).** A
  `pre-edit` that sends `"if_unheld": true` asks whether the caller's own
  agent identity may take the file. When its `agent_id` was present but not 1
  to 64 characters of `[A-Za-z0-9_-]`, such as `"bad id!"`, a number or a
  list, the coordinator read it as the parent session, so a subagent whose
  parent held the path was admitted as the parent's own repeat. Such a request
  now answers HTTP `400` with
  `{"error": "agent_id must be 1-64 chars of [A-Za-z0-9_-]"}`, the wording the
  effect fence and `session-stop` use for this fault, ahead of the
  caller-principal refusal and the untracked-path exit, and grants nothing. An
  empty or `null` `agent_id` still means no subagent id, and a `pre-edit` that
  does not opt in still reads a malformed id as the parent. The Claude Code
  plugin's Node coordinator makes the same change from plugin 0.7.1.

### Fixed

- **A strict-mode Claude Code session whose copy of a file went stale can read
  the file again and keep working (#514).** The session's first stale Read or
  Edit of the file was denied, and so was every Read after it, for the rest of
  the session, whatever made the copy stale: another session's commit,
  another session that took the file and let go of it without committing, a
  grant the coordinator reclaimed, or a commit by one of the session's own
  subagents. The deny told the session to re-read the file with the Read
  tool, which could not clear it; only a Bash read run twice, a new session or
  a new subagent got the file back. The first stale Read or Edit is still
  denied, and the coordinator now remembers that deny, per agent and file, in
  memory. The session's next Read of the file is admitted when the bytes it
  reads are the content the coordinator recorded, or it recorded none: the
  session is granted a read at the current version and answered
  `{"status": "fresh", "version": <n>}`, with any queued notices and no stale
  warning, and its edits of the file are admitted after it. A commit that
  lands between the deny and that Read costs no second deny: the Read gets the
  newer version. An Edit or Write sent before that Read is still denied, so a
  write built from the old copy does not land. A Read of other bytes, or with
  no hash because the file is gone, stays denied with a text that names what
  clears it (see **Changed**). The session's next admitted Read or Edit of the
  file uses the recovery up, one that follows a Bash or Grep read included, so
  the next time the copy goes stale starts from a deny again. A Bash or Grep
  read that re-grants the session a read of the file uses the recovery up as
  well, so the session's next stale copy is denied again. Neither hook
  client changes. The Claude Code plugin's Node coordinator makes the same
  change from plugin 0.7.1. A coordinator that was running before
  the upgrade keeps the old behaviour until it restarts. The guide's "After a
  strict-mode stale deny" section has the details.
  - **Only the Claude Code hooks get it.** A `pre-read` that carries
    `want_owner_generation`, `verify_only` or `name_kind`, whatever its value,
    keeps the deny across retries and neither starts nor uses up the
    recovery: `CoherentVolume` and the MCP server built on it, the substrate
    session, the effect fence's re-validate read and the guide's raw HTTP
    capture. They recover as before, with `reacquire()` or a new `agent_id`.
  - **Limits.** The coordinator keeps its record of the deny in memory, so
    after a coordinator restart the session is denied once more before its
    Read is admitted. A Read and a Write sent in one message, or a Read of
    part of the file, counts as reading the current version, so a Write of
    the whole file built from the old copy can then be admitted (#624). A
    `CoherentVolume` from 0.16.0 or earlier needs an upgrade (see **Changed**,
    #629). The hook client's refusal of held strict files
    (`.coherence/hook_on_held`) stays off by default.
  - **Caller principal.** `/hooks/pre-read` still admits a request that names
    a session without its principal, so a caller that names a bound session
    can now heal that session's stale copy with at most two pre-reads: the
    first, of any bytes, starts the recovery unless the deny of that
    session's own stale Read or Edit already did, and the second carries the
    hash of the recorded bytes, or any bytes when the coordinator recorded no
    content for the file. A denied Bash or Grep command already could (#242).
    `docs/security.md` says so under "Who the coordinator can tell apart".

- **A volume or substrate session merges its globs into the policy files under
  their locks, and reports every policy problem before a start as
  `PolicyFileRefused` (#499, #535).** Before it starts the coordinator, a
  volume or session merges its managed globs into `.coherence/tracked.yaml`
  and `.coherence/strict_mode.yaml`. Each had its own copy of that code, which
  read both files and then replaced each in turn with no lock: a
  `/policy/track` that landed between the read and the replace lost its entry,
  and a failed replace of `strict_mode.yaml` left the globs tracked but not
  strict, with an error that did not say so. An `OSError` from the write
  escaped the constructor of a volume in degrade mode and reached a session
  raw. Both now run one shared writer. When both files already list the globs
  it locks and creates nothing. Otherwise it takes `tracked.yaml.lock`, the
  lock the Python coordinator's track route takes, then a new
  `strict_mode.yaml.lock`, waiting for a track in progress; reads both files
  again under the locks; prepares both before it replaces either; and
  replaces `tracked.yaml` first. A failure
  before the first replace changes neither file. A file that cannot be loaded,
  a lock file that is not a regular file, and a failed write, including
  creating `.coherence` or a lock file, now each raise `PolicyFileRefused`, a
  `CoherenceError` and not a `CoordinatorUnreachable`, with `reason`
  `policy_file_refused`, `kind` `policy_file_unloadable`,
  `policy_lock_not_regular` or `policy_write_failed`, and the file in `path`.
  Its text is `<root>: <what failed>`. A file that cannot be loaded keeps its
  text, and a failed write says which file was already written, as in
  `.coherence/strict_mode.yaml could not be written (ENOSPC);
  .coherence/tracked.yaml was written and .coherence/strict_mode.yaml was
  not.` A start after the fix merges again. A strict volume and a session
  raise it; a volume in degrade mode warns once, with control characters
  escaped, and stays detached. The guide's "Status, track and untrack
  commands" section has the details.

- **The policy routes answer 400, not 500, for a directory or socket at a
  policy lock file (#534).** `/policy/track` and `/policy/untrack` open the
  lock file beside the policy file they write without following a link, and
  answered a link, FIFO or device there with HTTP 400. A directory or a socket
  fails the open itself (`EISDIR`; `EOPNOTSUPP` on macOS, `ENXIO` on Linux)
  before that check, so the route answered 500, although the guide already
  listed a socket. Both now answer the same 400, naming the lock file, as in
  `.coherence/tracked.yaml.lock could not be read (not a regular file);
  nothing was written.`, and write nothing; `agent-coherence-track` and
  `agent-coherence-untrack` exit `2` with that text. The routes' other texts
  are unchanged. The guide's "Status, track and untrack commands" section has
  the details.

- **The `stale-write-guard-fs` server refuses a policy file its start cannot
  load, lock or write on one line, with exit `2` (#499).** The server builds
  its volume before it serves, and such a refusal reached it inside an
  exception group: it printed a traceback of about a hundred lines and exited
  `1`, while its other start refusals print one line and exit `2`. It now
  prints `stale-write-guard-fs: <root>: <what failed>` on one stderr line,
  after any lines its start-up logged, with control characters escaped, and
  exits `2`, with nothing on stdout. The guide's "`stale-write-guard-fs` MCP
  server" section has the details.

## [0.16.0] - 2026-11-13

**`CoherentVolume` and the MCP server can refuse a file another agent holds instead of taking it, and give back a file they have finished writing; every spelling the workspace disk opens as one file reaches that file's one record; a managed volume attaches to the Claude Code plugin's Node coordinator; clients send nothing to a coordinator that has exited; a host can check a store before a start; and a run of fixes types every strict failure by outcome and closes ways a timed-out hook, a linked `.coherence`, a second store writer or a read that raced a commit let a write go unchecked or overwrite newer work.**

**Upgrade note:** upgrade the coordinator, its clients (`CoherentVolume`, `CoherentRow`, `CoherentObject`, the MCP server, the hook client and the console scripts) and the Claude Code plugin together, and pair this release with plugin 0.7.0 or later, whose Node coordinator and hook client make the same changes: one record for every spelling of a file, the refusal of a linked `.coherence`, a read kept on a holder's own release, the attempts a volume ends forgotten, and the `pre_edit_if_unheld` refusal and operator view a volume with `managed` globs attaches by. A coordinator start now refuses a workspace whose `.coherence` is a symbolic link or not a directory, or holds a link, FIFO, socket or device directly inside it: mount a directory at `.coherence`, or replace each link with a copy of its file, moving `state.db` with its `-wal` and `-shm`. A second read-write `SqliteArtifactRegistry` on one store raises `StoreHeldError`, and a `CoherentVolume` or substrate session attached to a coordinator that restarts must be built again. Strict failures are typed by outcome (`CoordinatorUnreachable`, `CoordinatorFailed`, `CommitUnconfirmed`, each a `CoherenceError`), and the MCP server answers them with new `reason` and `recover` values; `write()` returns a `WriteResult`; a holder's own release leaves it `SHARED`; `fold_merge` is a new reclaim trigger and `split_pair` a new hold reason; `agent-coherence-replay resolve` exits `12` where it exited `4` for a store under a directory it cannot search, and `agent-coherence-migrate-rules --apply` exits `2` where it went on without its lock; and a registry backend must add `forget_agent`, report a commit refusal's generation pair and move the ownership epoch on a release to `SHARED`. The registry schema stays at 10, so nothing migrates and 0.15.0 still opens a store this release has opened; records the first start merges for one file stay merged. The breaking changes are listed in the guide's [Upgrading from 0.15.0](docs/guide.md#upgrading-from-0150) section.

### Added

- **The `stale-write-guard-fs` server refuses a write to a file another
  agent holds when it is started with `SWG_ON_HELD=refuse` (#504).**
  The server built its volume in the default displace mode, so `swg_write`
  took a file from whoever held it. With `SWG_ON_HELD=refuse` its volume is
  built with `on_held="refuse"`: a `swg_write` of a managed path another agent
  holds answers `reason: other_holder`, `recover: wait_then_reacquire`,
  `retryable: false`, with the holder in `holder_agent_id`, nothing written and
  the holder untouched, and its `next_step` gives the wait: release your own
  holds, poll `swg_status`, then `swg_reacquire`, rebuild and write once. A
  successful `swg_write` on such a server carries `opted_in`, which is `false`
  for a path outside `SWG_MANAGED`, a path it still takes. The value is matched
  exactly. Unset, empty or `displace` keeps the default, and such a server
  sends exactly the requests it sent before; any other value stops the server
  before anything starts, on one stderr line naming the accepted values, with
  exit `2`. A refuse-mode start against a coordinator that cannot be relied on
  to refuse (it does not advertise `pre_edit_if_unheld`, or the volume cannot
  rely on the fold profile it advertises) never falls back to displace mode:
  after any `INFO` lines its start-up logged, it prints one escaped stderr line
  naming `SWG_ON_HELD` and the fix and exits `2`, with no traceback and nothing
  on stdout. A hold is honoured only among opted-in writers; the Claude Code
  hooks, displace-mode servers and older volumes still take the file. A
  restarted refuse-mode server can be refused by grants its previous run left
  standing, after a kill or a coordinator that went away, for about 10 minutes
  on this package's coordinator and up to 30 minutes on the Claude Code
  plugin's. The guide's "`stale-write-guard-fs` MCP server" section has the
  details.

- **`swg_release(path)` gives back this session's write grant on one path
  (#504).** `swg_write` keeps its write grant after the write, and the server
  had no way to give one back short of `swg_reacquire`, which drops every
  hold, so a refuse-mode peer waited for the grant to be reclaimed.
  `swg_release` gives back the grant on one path, under every attempt of the
  session that took one, and keeps every other hold, in either mode. It
  answers `{ok, path, released}`: `released` is `true` when a grant went back
  and `false` when the session had none recorded there, in which case nothing
  is sent. Neither says the path is free, and the session keeps a read at the
  version it held. A release of a path the session handed off answers
  `released: false` and leaves the handoff record as it was. A release the
  coordinator did not confirm (no answer, an HTTP 5xx or 4xx, the failure
  envelope, a degraded or still-held answer, or a refused redirect) answers
  `reason: release_unconfirmed`, `recover: release_again`, `retryable: true`,
  with a next step that allows two more tries and never names a restart.

- **`swg_status` names each tracked path's write holder, the server's mode
  and the paths the session holds (#504).** A `per_path` entry someone holds
  for writing carries `holder_agent_id`, in the 32-hex spelling an
  `other_holder` refusal names the holder by, on both coordinators (this
  package's `/status` writes it hyphenated, so it is normalised), and
  `held_by`: `this_attempt`, `earlier_attempt` or `another_agent`, because
  holder ids are per attempt and never equal `session_agent_id`. Holders are
  matched to paths by fold key, so another spelling of a held file still shows
  its holder, and an entry nobody holds keeps exactly the shape it had.
  Top-level `on_held` reports the mode, `refuse` or `displace`, and `held` lists
  the paths the session holds, either attempt, sorted. `held` is `null`, never
  `[]`, when the holders cannot be told: no sessions list, a row that cannot be
  read, a degraded answer, or an unreachable coordinator. For clients that show
  only text, the text result adds the mode, `held` or `held=unavailable`, and a
  line for each path another agent or an earlier attempt holds.

- **`CoherentVolume.release(path)` gives back the volume's write grant on one
  file, and `close()` gives back all of them and ends the volume (#505).** A
  successful `write()` keeps the file's write grant after it returns, and
  until now the only way to give it back was `reacquire()`, which drops every
  hold and starts a new attempt, so a refuse-mode peer waited for the
  coordinator's sweep, about 600 s. `release(path)` releases the grant on one
  file under every attempt of the volume that took one, and keeps every other
  hold; the volume keeps a read of the version it held, so it reads and writes
  the file again with no `reacquire()` until a peer writes it, and a refuse-mode
  peer is admitted at once. The volume decides what to release from its own
  record, so `release()` of a path it never wrote sends nothing. Another
  spelling of a path it wrote is that path where the coordinator keys the two
  as one file (a different case or Unicode form on a disk that folds it, #506),
  and another path, which sends nothing, on a disk that keeps them apart.
  `close()` releases every grant; from then on every operation but `close()`
  raises `CoherenceError` and sends nothing, and the new `closed` property says
  so. `with CoherentVolume(...) as vol:` closes on exit, and when the body
  raised, a close that fails is logged so the body's error propagates. A
  release or close the coordinator does not confirm keeps the grant recorded
  and raises in strict mode (`CoordinatorUnreachable` with no usable answer,
  `CoordinatorFailed` for an HTTP 5xx or the failure envelope, `CoherenceError`
  for a degraded answer or a grant reported still held); calling it again sends
  it again, and degrade mode counts a degradation, warning on the first. In
  strict mode, when the volume's own local coordinator refuses the connect
  because nothing listens there, `close()` logs the paths left to the next
  coordinator's sweep instead of raising. It still raises for a connect that
  times out, a remote coordinator, or a refusal after the coordinator reported a
  grant still held earlier in the same `close()`. Nothing closes a volume at
  interpreter exit: a close there fails in the process that hosts the
  coordinator. Against a coordinator through 0.15.0 a release leaves the
  volume's copy `INVALID`, so call `reacquire()` before writing the file again.
  The guide's new "Letting go: `release()` and `close()`" section has the
  details.

- **`CoherentVolume.release()` returns whether it gave a grant back, and the
  volume says what a write of a path would do and whose an attempt is
  (#504).** `release(path)` returns `True` when the volume recorded a grant on
  the path and the coordinator confirmed every release it sent for it, or
  accounted for the grant as handed off; it returns `False` when no write
  recorded a grant there, with nothing sent, and in degrade mode for a release
  that was not confirmed. `True` does not say the file is free. Three reads
  send nothing: `asks_if_unheld(path)` says whether `write()` of the path would
  ask for it only if nobody holds it, `is_managed(path)` whether the path
  reaches a file under `managed`, each judged as `write()` judges the path,
  links and folded spellings included, and `attempt_of(agent_id)` names an id,
  hyphenated or 32 hex, as the volume's `"current"` attempt, an `"earlier"`
  one, or neither (`None`).

- **A refuse-mode volume's refusals are typed by cause (#504).**
  `RefuseModeUnsupported`, a `CoherenceError` in `ccs.core.exceptions`, is what
  a volume built with `on_held="refuse"` raises when it cannot attach because
  the coordinator cannot be relied on to refuse: it does not advertise
  `pre_edit_if_unheld`, or the volume cannot rely on the fold profile it read.
  No retry clears it. `CoordinatorFailed.needs_reacquire` is `True` only when a
  refuse-mode `write()` is refused by the volume's own earlier attempt, whose
  recovery is `reacquire()`, and `CoordinatorUnreachable.answered` is `True`
  only when an opted-in grant request is answered with neither an admit nor a
  refusal, so the coordinator is running. Both are keyword arguments that
  default to `False`, messages are unchanged, and both exceptions still pickle
  whole across a process boundary.

- **A strict surface that gets no usable answer from its coordinator raises
  `CoordinatorUnreachable` (#376).** Until now a strict `CoherentVolume` or a
  `CoordinatedSubstrate` whose coordinator was gone raised a bare
  `CoherenceError`, and the `stale-write-guard-fs` server reported it as
  `internal_error`. `CoordinatorUnreachable` is a `CoherenceError` whose
  `reason` is `coordinator_unavailable`. Both surfaces raise it when the
  coordinator cannot be started or attached, when the connection is refused or
  times out, and when a request that commits nothing gets no usable answer,
  including the caller-principal claim and the strict-glob check at attach. A
  workspace whose `.coherence` a start refuses raises `CoherenceDirRefused`
  instead, which no retry clears (#498, under Changed). A
  coordinator that answers with a refusal raises what it raised before, unless
  the claim sent to recover from a caller-principal refusal gets no answer; its
  failure envelope is typed separately (#259, under Changed), and so is an
  HTTP 5xx answering a strict commit (#398, under Changed). The
  MCP server maps it to `coordinator_unavailable` with `recover:
  stop_and_report`, not retryable, because an attached volume never reaches a
  coordinator started after the old one went away; a server whose volume never
  attached keeps answering `retry_later`. The client's own
  `CoordinatorUnavailable` is unchanged, and so is the Claude Code hook client.
  A cross-process test SIGKILLs a coordinator started with
  `agent-coherence-coordinator` and checks the refusal on both surfaces. The
  guide's "When the coordinator does not answer" section has the details.

- **`tools/run_local_tests.py` runs the test suite locally the way CI does,
  from the main checkout or any git worktree.** It uses the main checkout's
  virtual environment, keeps bytecode caches on, and runs the parallel tests
  and then the `serial` tests without collecting the suite twice. Full runs
  from different worktrees take turns instead of competing for the machine.
  `CONTRIBUTING.md` describes it. This is contributor tooling; the package is
  unchanged.

- **A refused commit now says which generation the committer's claim was taken
  under and which generation owns the artifact now (#361).** Until now a refusal said
  why the commit lost, but not which claim it was decided against. Every
  commit refusal decided against the registry now carries
  `captured_generation`, the ownership generation the coordinator recorded at
  the committer's last claim, and `owner_generation`, the artifact's, both
  read in the same decision as the refusal. They are two integer keys on the
  refusal bodies of `post-edit-cas`, `/session/commit`, each `per_artifact`
  member of `/session/commit_all`, and `post-edit`, both its
  `stale_read_generation` refusal and its refusal of a committer that no
  longer holds the write grant. Both keys are left out, never sent as `null`,
  when the committer has no recorded claim; over HTTP only a `pre-edit`
  records one, so a `CoherentVolume`'s `write_cas`, `swg_write_cas` and
  snapshot-session commits never carry them. `ConflictDetail`,
  `StaleReadGeneration`, `CasVersionConflict`, `CasRetriesExhausted` and
  `CommitPreempted` expose the pair as attributes, `None` when absent, and
  `swg_write`'s `commit_preempted` result carries it in `structuredContent`.
  `CoordinatorService.commit` now raises its not-held refusal as
  `CommitNotAllowed`, a `CoherenceError` with the same message.
  `captured_generation < owner_generation` means some write claim on the
  artifact ended without a version move after the committer's claim was
  recorded; the reason, not the pair, says why the commit lost, and recovery
  still follows the reason. Existing keys, reasons and messages are unchanged,
  and `swg_gate`'s hold keeps its shape. `ConflictDetail` compares the pair
  too, so an exact `==` against `ConflictDetail(reason, version)` no longer
  matches a refusal for a committer with a recorded claim. The backend
  conformance kit now requires a registry backend to report the pair, so a
  backend that passed the kit before must add it.
  `ccs.testing.process_harness` gains
  `run_park_after_ack`, which stops a contender after it acks, runs a step in
  the parent while the contender is frozen, then resumes it and returns what
  it produces. A cross-process test uses it to freeze a live, heartbeating
  lease holder until the sweep reclaims it, then shows both commit routes
  refusing it with the pair. The guide's "Reading a commit refusal's
  generation pair" section has the details.

- **A versioned read refused as a split pair says so by value (#264).**
  `read_with_version()` and `read_with_version_generation()` refuse a file
  whose bytes are not the coordinator's content at the version it reports,
  with a `StaleView` that was identical to every other stale view except for
  its message. Its `reason` is now `split_pair` (`SPLIT_PAIR_REASON` in
  `ccs.core.exceptions`); every other `StaleView` keeps `stale_view`, and
  `swg_read` still answers the refusal as a `stale_view` deny.

- **A host can check, before it starts a coordinator, whether the start will
  migrate `.coherence/state.db` (#345).** A start migrates an older store
  forward, after which a coordinator that expects the old schema refuses it,
  and nothing said so beforehand: reading the store left `-wal` and `-shm`
  files beside it, and older, newer and damaged stores raised the same
  untyped error. `agent-coherence-coordinator --check-store [--json]` and
  `check_store(root)` in `ccs.adapters.claude_code.store_check` now answer
  `current`, `fresh`, `will_migrate`, `newer`, `foreign`, `unusable`, `live`,
  `cannot_tell` or `coherence_dir_refused`, with exit codes 0 and 10–17
  (`coherence_dir_refused`, #511, is described with #498 under Changed). The
  check runs the start's own open on a private copy, so it matches what a
  start would do even when a killed writer left changes in the WAL, and it
  creates or changes nothing in the workspace. `SchemaVersionError` now
  carries `reason`, `found_version` and `expected_version`; a store whose
  `user_version` is negative, which no build writes, is refused as
  unrecognized with advice to restore it from a backup instead of to upgrade;
  and a start that migrates a store logs one `INFO` line naming both schemas.
  The guide's "Checking a store before a coordinator starts" section has the
  details.

- **`ensure_coordinator_handle` tells a host whether its call started the
  coordinator or joined one already running (#348).** It returns a
  `CoordinatorHandle` whose `outcome` is `bound`, `joined_same_process` or
  `joined_other_process`, with `spawned_by_this_call` and the `binder_pid`.
  The only way to tell before was to read a private registry around the
  call, and when two threads raced, both read as having started it.
  `ensure_coordinator` still returns a bare port. The guide's "Starting a
  coordinator from your own process" section has the details.

- **A `pre-edit` that opts in with `"if_unheld": true` is refused as
  `unavailable` when the coordinator cannot decide it in time.** Such a
  request asks not to displace a live holder, and the load that times a
  request out is when a holder matters most. When the caller-principal check
  or the pre-edit work runs past the 4-second handler budget, the coordinator
  now answers HTTP 200 `{"ok": false, "reason": "unavailable", "degraded":
  true}`, with the degraded admit's could-not-verify advisory as added context
  and no `permissionDecision`, instead of admitting. Work it abandons takes no
  grant unless it had already won the registry lock before the answer went
  out, and such work is refused like an in-time request while another agent
  holds the path, so it can land a grant only on a path no other agent held.
  Only a JSON `true` opts in. Every other request, strict-mode paths
  included, keeps its timed-out answer `{"ok": true, "degraded": true}` byte
  for byte. An opted-in request decided in time is refused as `other_holder`
  while another agent holds the path (next entry), and granted otherwise.
  `UNAVAILABLE_REASON` in `ccs.core.exceptions` names the reason. The guide's
  "Acquire-or-fail on `pre-edit`" section has the details, including which
  answers an opted-in client may admit on.

- **A `pre-edit` that opts in with `"if_unheld": true` is refused as
  `other_holder` while another agent holds the path (part of #246).** Until
  now the coordinator granted such a request like any other when it decided it
  in time, and the agent holding the path lost its grant. Now, while another
  agent identity holds the path EXCLUSIVE or MODIFIED, the request gets HTTP
  200 `{"ok": false, "reason": "other_holder", "holder_agent_id": "<agent
  id>"}`, the holder as 32 lowercase hex characters, with the `handoff` key
  last on a path with a transfer record. Nothing changes hands: the holder
  keeps its grant and the caller gains none. The check runs inside the same
  registry hold as the grant, so two opted-in requests racing for a free path
  get one grant and one refusal naming the winner; a cross-process test pins
  it. Subagents of one session count as separate agents, a SHARED reader is
  not a holder, and the giver's `handed_off` deny and the strict-mode deny
  still come first. An opted-in request without a caller principal now gets
  the `caller_principal_absent` 400 even from a session that never claimed
  one, on an untracked path too. `/status` counts refusals in
  `pre_edit_other_holder_denials_total`, and no conflict row is written.
  `OTHER_HOLDER_REASON` and `OtherHolder` are new in `ccs.core.exceptions`,
  `CoordinatorService.write` takes a keyword-only `if_unheld`, and
  `tests/fixtures/wire/pre_edit_other_holder.json` pins the refusal's wire
  shape. Every pre-edit that does not send JSON `true` is unchanged, so an
  ordinary pre-edit, every Claude Code hook edit included, still displaces an
  opted-in holder. The contract covers tracked paths only. The Claude Code
  plugin's Node coordinator ignores the flag through plugin 0.6.0; plugin 0.7.0 and later refuse with the same body,
  need no caller principal, and let an opted-in request take back a grant
  another agent has held 30 minutes or more. The guide's "Acquire-or-fail on
  `pre-edit`" section has the details, including every answer an opted-in
  client can get from each coordinator and what to do on each.

- **`CoherentVolume(on_held="refuse")` raises `OtherHolder` instead of taking a
  file another agent holds (part of #246).** On a managed path, `write()` opts in
  with `if_unheld`. While another agent holds the file it raises `OtherHolder`,
  naming the holder, with nothing written and the holder untouched. The default,
  `on_held="displace"`, changes nothing. Refuse mode needs `on_error="strict"` and
  `managed` globs, and is not available with `remote_endpoint`. A successful
  `write()` keeps its grant across later commits until `release(path)` or
  `close()` gives it back; `reacquire()` releases too, every path the attempt
  holds. The other answers to the
  grant request are typed too, and none writes bytes: `unavailable` raises
  `CoordinatorFailed`, a refusal by this volume's own unreleased grant raises
  `CoordinatorFailed` pointing at `reacquire()` (with `needs_reacquire` set),
  and a body without `ok: true` raises `CoordinatorUnreachable` (with
  `answered` set). The `stale-write-guard-fs` server opts in when it is started
  with `SWG_ON_HELD=refuse` (#504, above). `OtherHolder`'s message now says to
  read the file again before writing, because a write built without reading
  lands over what the holder committed. It covers managed paths only, and the
  Claude Code hooks do not opt in.

- **`/status` advertises the refusal as `pre_edit_if_unheld: true`, at every tier
  and in the degraded answer.** A coordinator that ignores `if_unheld` displaces
  the holder, and versions cannot separate the two, so a client reads this first.
  A refuse-mode volume reads it at attach and raises `RefuseModeUnsupported`, a
  `CoherenceError`, before it sends anything when the key is not JSON `true`.
  It cannot see a different coordinator started later on the same port and
  secret; the guide says what that leaves open.

### Changed

- **`swg_write`'s refusals name a recovery that keeps the other agent's work
  and say what to do about a grant the write may still hold, on every server
  (#504).** Each `detail` stays the volume's or coordinator's text byte for
  byte; the words go in `next_step`, which names the tool for each library
  call a detail names (`swg_release` for `release()`, `swg_reacquire` for
  `reacquire()`). Each row after which the write may have left a grant
  standing tells the agent to `swg_release` the path if it stops there, except
  the row for a coordinator that is gone, which says the grant stands until the
  coordinator takes it back. The caller-principal refusals and `io_error`
  answer as they do for every tool. On every server, displace mode included:
  - `commit_unconfirmed` answers `recover: write_again` on `swg_write`, because
    its bytes are on disk and writing the path again records them while
    re-reading does not; `retryable` stays `false`, and the step names one more
    write, then a report. `swg_write_cas`, whose bytes never reached disk, keeps
    `read_then_retry`.
  - `stale_view` keeps `recover: reacquire` and `retryable: true`, and gains a
    `next_step`: rebuild from `swg_reacquire`'s bytes, never send the old
    content again, and never re-read with your own file tools instead.
  - `coordinator_failed` keeps its one retry, and its step now ends by telling
    the agent to `swg_release` the path if it stops.
  - `coordinator_unavailable` for a coordinator that is gone keeps its stop and
    restart, and adds that, for a write whose bytes are on disk, the agent
    `swg_reacquire`s the path once the server is back and writes those bytes
    again only if the file still holds them, rebuilding from what it returns
    otherwise, and that this server's grants stand until the
    coordinator takes them back; on a refuse-mode server, that the restarted
    server can be refused by them for about 10 minutes on this package's
    coordinator and up to 30 minutes on the Claude Code plugin's.
  - `internal_error` gains a `next_step`: stop, `swg_release` the path (or
    `swg_reacquire` it if the release answers `release_unconfirmed` twice), and
    report.

  On a server started with `SWG_ON_HELD=refuse` (under Added):
  - another agent's hold answers `other_holder` with
    `recover: wait_then_reacquire` and `retryable: false`, because the same
    write sent again lands over the holder's commit once the path comes free;
  - a refusal caused by the session's own earlier attempt, whose release was
    not confirmed, answers `coordinator_failed` with `recover: reacquire`,
    because the same call only fails the same way;
  - a grant request answered with neither an admit nor a refusal answers
    `coordinator_unavailable` with `recover: stop_and_report` and a step that
    names one more try and no restart, since the coordinator is running;
  - a write through a link whose name is managed to a file outside the managed
    globs answers `link_out_of_managed` with `recover: stop_and_report`, and its
    step forbids writing that file by any other route;
  - a success carries `opted_in`.

  The other tools keep their rows. The server's instructions and tool
  descriptions now give the hold lifecycle (`swg_write` takes and keeps a write
  grant; `swg_release` gives back one path; `swg_reacquire`, `swg_write_cas`
  and the server's normal exit drop every hold), the holder's duty to release a
  path it has finished writing, refuse mode and which writers honour a hold,
  what `retryable` means (the identical call is safe to send again; it is not
  the next step) and every `recover` verb a tool answers; `swg_reacquire`'s and
  `swg_write_cas`'s descriptions say they drop every hold. The new
  `swg_release` tool and the `swg_status` keys `on_held`, `held`,
  `holder_agent_id` and `held_by` reach every server too (under Added).

- **A `CoherentVolume` with `managed` globs attaches to the Claude Code
  plugin's Node coordinator, in refuse mode too (#518).** The Node coordinator
  answered the operator view of `/status` with `501`, so such a volume could
  not confirm its globs there: under `on_error="strict"` construction raised,
  and under `"degrade"` the volume ran detached with coherence enforcement off.
  Plugin 0.7.0 and later serve that view behind the same
  `Coherence-Local-Operator: true` header and advertise `pre_edit_if_unheld`,
  so a volume attaches by the same glob check, in strict, degrade and refuse
  mode, with no option to set, and so does the `stale-write-guard-fs` MCP
  server. The volume needs that coordinator already running, with its globs in
  `.coherence/tracked.yaml` and `.coherence/strict_mode.yaml`: a volume never
  starts the Node coordinator, and one built while no coordinator runs writes
  its globs and starts this package's coordinator, which refuses a store the
  Node coordinator created. What differs there:
  - it issues no caller principals and answers the claim `404`, so an opted-in
    write now goes without one when the claim was answered `404`; every other
    volume without a principal still raises `CoherenceError` before it sends
    an opted-in write;
  - it has no snapshot sessions or handoffs, so a multi-file `atomic_publish`
    and the handoff methods raise `CoherenceError` naming the route (see the
    next entry);
  - `gate()` always holds, because it reports no ownership generation;
  - it has no sweep: an opted-in request takes back a grant held 30 minutes
    or more, so a refuse-mode volume that exits without `close()` refuses other
    refuse-mode writers on its files for up to 30 minutes, and a reclaimed
    holder's commit raises `CommitPreempted`;
  - Claude Code sessions never opt in, so they displace a volume's hold, as on
    this package's coordinator.

  The attach messages name the cause on that coordinator: a `501` on the
  operator view says the coordinator predates the view and to upgrade the
  agent-coherence plugin (0.6.0 and earlier); any other refusal says the view
  was refused. When the Node coordinator does not enforce the volume's globs,
  the remedy says to add them to its two policy files and reload its policy or
  restart it, and never to stop it. The refusal for a coordinator that does not
  advertise `pre_edit_if_unheld` is unchanged. A 0.15.0 volume or MCP server
  with `managed` globs attaches to such a Node coordinator too, with nothing
  changed on its side. Upgrade it: 0.15.0 keeps sending the workspace secret to
  a coordinator that has exited (#503), and keys each file by its exact
  spelling while the Node coordinator keys every spelling the disk opens as one
  file to that file (#506). The guide's "A volume on the Node coordinator"
  section has the details.

- **A snapshot-session or handoff route the coordinator does not serve raises
  `CoherenceError` naming the route (#518).** The Node coordinator answers
  `/session/begin`, `/session/commit_all` and the four `/handoff/*` routes with
  `404`. A degrade-mode multi-file `atomic_publish` then raised
  `CommitUnconfirmed`, saying the transport failed and to retry, and a
  degrade-mode handoff method raised `CommitUnconfirmed`, saying whether the
  verb landed was unknown; every retry got the same `404`. Now a `404` on one of these
  routes raises `CoherenceError` naming the route, under either `on_error`: a
  coordinator answers `404` only for a route it does not serve, so nothing ran.
  The volume stays attached and is not counted degraded. A degrade-mode caller
  that caught `CommitUnconfirmed` for this case now gets `CoherenceError`;
  `except CoherenceError` catches both, since `CommitUnconfirmed` is a
  `CoherenceError`. Every other failure on these routes keeps its handling.

- **Every spelling the workspace disk opens as one file reaches that one file,
  for every client (#506).** The coordinator identified a file by the exact path a client sent, but a
  macOS disk opens `PLAN.MD` and `plan.md`, or a composed and a decomposed `é`,
  as one file. One file could then get several records, each with its own write
  grant: an edit of `DATA/X.TXT` did not meet another agent's grant on
  `data/x.txt`, a refuse-mode volume's write of it was not refused, and a stale
  session's edit of `PLAN.MD` was admitted where a strict `plan.md` is denied.
  On every disk, `./data/x.txt`, `data//x.txt` and `data/./x.txt` each got a
  record of their own, and `.//data/x.txt` slipped past strict mode. Now, with
  no flag, for Claude Code hook sessions, `CoherentVolume`, snapshot sessions,
  handoffs, workspace checkpoints and the effect fence:
  - every spelling the workspace disk treats as one file, plus its `./` and
    `//` variants, reaches the same holder, the same refusal and the same
    strict-mode rule, and a `tracked.yaml`, `ignored.yaml` or
    `strict_mode.yaml` pattern, a volume's `managed` glob included, matches
    all of them;
  - on a disk that folds nothing, names that differ only by case or accent
    form stay separate files, as before: only `./` segments and repeated `/`
    are tidied;
  - a new record takes the disk's own spelling when the file exists, and every
    answer repeats the path exactly as the request sent it;
  - two spellings of one file in one request count as one name sent twice:
    `/session/begin` pins the file once and a Bash command reads it once, and
    `/session/commit_all`, `/handoff/transfer`, a checkpoint's file members and
    a restore registration refuse the pair with their existing duplicate
    error;
  - on a disk that folds names, a Grep's search directory reaches the tracked
    files under every spelling the disk treats as that directory, and the
    untrack command refuses an entry that covers a strict path under another
    spelling.

  How the coordinator learns the disk:
  - once per start, while it holds the store's single-writer lock and before
    it answers any request, it creates and removes a few probe files inside
    `.coherence`, and nowhere else; no hook creates a file to find out;
  - `/status` shows the result in every view and in the degraded answer:
    `fold_profile` is `caseless` (case and accent forms fold, as on the macOS
    default, case-insensitive APFS), `nfd` (accent forms only, as on
    case-sensitive APFS), `none` or `cannot_tell`, and `fold_table_unicode` is
    the Unicode version of the fold table, `17.0.0`;
  - a disk it cannot classify (`cannot_tell`: HFS+, exFAT, FAT, a `.coherence`
    on another device than the workspace, a probe step that fails) folds
    nothing, and the coordinator logs why, once;
  - a coordinator that runs without its single-writer lock folds nothing and
    merges nothing.

  Records an older build split for one file:
  - at the first start they are merged into one record when their names still
    reach the same file on disk, `./` and `//` splits included;
  - at most one write grant survives: the single write holder of the record
    whose content matches the file on disk keeps it, and when no single holder
    fits, nobody does;
  - every other agent on the file stays on it as stale: a holder that lost its
    write grant gets a notice, and its next commit is refused
    (`commit_not_allowed`) until it reads the file again. The state log
    records each move under the new trigger `fold_merge`, which the operator
    view of `/status` also shows as a demoted holder's reclaim trigger;
  - a snapshot session that pinned one of the records is ended, every handoff
    record on them ends withdrawn, and their conflict and foreign-write counts
    are added together;
  - records whose file is missing at start, and records holding retained
    versions other than the one kept, are not merged but act as one file; the
    coordinator logs each merge and each group it left apart.

  Names that are not files: a hook request that sends `"name_kind": "key"`
  names an object or row key, which is kept and matched exactly, never tidied,
  folded or merged, and stays a key across restarts. `CoherentRow` and
  `CoherentObject` sessions send it with every key, and a `CoherentVolume`
  built with `remote_endpoint` with each path it sends to a hook route,
  because the remote coordinator's disk is not its own. A checkpoint member is
  a file only when its `arbitration_tier` is `no-arbiter` and its
  `restore_tier` is not `forward_only`; every other member stays exact. Any
  other `name_kind` value is refused with HTTP `400`, as an invalid path is.
  The Claude Code hooks never send the field.

  `CoherentVolume`:
  - at every local attach it reads `fold_profile` and `fold_table_unicode`
    from the default view of `/status`, and keys every per-file record by that
    profile, as the coordinator does: grants, reads, content hashes, read
    handoffs and held paths. On a disk that folds case, `release("data/x.txt")`
    gives back the grant a write of `DATA/x.txt` took, `DATA/x.txt` is under
    `managed=("data/**",)`, and `transfer()` and `atomic_publish()` refuse two
    spellings of one file as a path named twice. A coordinator without the
    fields, `cannot_tell`, a value the volume does not know and a fold table of
    another Unicode version all key names exactly;
  - in refuse mode, an attach that cannot read `/status` raises
    `CoordinatorUnreachable` (no answer) or `RefuseModeUnsupported`, a
    `CoherenceError` (an unusable answer), and one that finds a fold table of
    another Unicode version raises `RefuseModeUnsupported`, each before it
    sends anything;
  - in refuse mode, a `write()` through a link whose name is under `managed` to
    a file outside it raises the new `LinkOutOfManaged` (in
    `ccs.core.exceptions`; `reason` is `"link_out_of_managed"`, and it carries
    `path`, `link` and `target`) before it sends anything, and nothing is
    written. Such a write used to send no flag and take the file from its
    holder under a name that promised the refusal. The volume decides from the
    links as they stand when `write()` is called. A link under `managed` to a
    file under `managed` writes as before.

  Also:
  - the MCP server compares names by the profile `/status` advertises: after a
    denied read, `swg_read` finds the path's handoff record under any spelling
    of the file, and `swg_write_cas` counts consecutive conflicts on every
    spelling of one file toward one limit. `swg_status` judges each listed
    path `enforced` by the volume's own rule, so a managed file stored as
    `DATA/x.md` reads `enforced` under `SWG_MANAGED=data/**` on a disk that
    folds case (#504). Its tools accept `.//data/x` as `data/x`, where they
    refused it;
  - the Claude Code hook client still follows links and keeps the case a path
    was typed in. It now skips a Read, Edit or Write through a link that does
    not resolve (dangling or looping), which it sent before, and reaches the
    coordinator when a tool path spells the workspace root in another case
    than the disk (`REPO` for `Repo`), where it skipped the hook. A `/var`
    path for a root under `/private/var` on macOS already reached it, since
    the client resolves both the root and the path. `agent-coherence-track`,
    `-untrack`, the handoff commands and `agent-coherence-workspace
    checkpoint` accept a root typed in another case, and refuse a path
    through a link that does not resolve with `link does not resolve`;
  - a file reached through a linked directory matches patterns written against
    its target's path, as before with this package's hook client and now with
    the plugin's Node hook client too. When it loads or reloads the policy, the
    coordinator logs each tracked or strict pattern whose directories pass
    through a link inside the workspace, or that names a link to a file, and
    says when the link's target is outside the workspace, where a Read, Edit or
    Write through it is not coordinated;
  - the git foreign-write check, on a disk that folds names, reads git's index
    first and checks each file under git's own spelling of it, so an outside
    edit of a file recorded as `PLAN.MD` while git's index has `plan.md`, or in
    another Unicode form, is counted. A record no index name folds to is
    checked under its own name and counts only when git reports that exact
    name.

  New modules: `ccs.core.path_fold` (the fold, from one table generated from
  the Unicode Character Database 17.0.0 and shared byte for byte with the
  Claude Code plugin), `ccs.core.disk_spelling` (the link and disk-spelling
  resolvers) and `ccs.adapters.claude_code.fs_profile` (the start probe). The
  wheel ships the table as `ccs/core/fold_data/fold_table.json`, with the
  Unicode License v3 notice that covers it beside it. `ccs.mcp.status` gains
  `fold_profile_of`.

  Compatibility: upgrade `CoherentVolume`, the MCP server, `CoherentRow` and
  `CoherentObject` together with the coordinator. Older ones compare paths
  exactly as they spelled them, so against this coordinator, which records a
  file under the disk's spelling, they can miss a file they wrote or a record
  `/status` lists; an older `CoherentRow` or `CoherentObject` sends no
  `name_kind`, so its keys are keyed as file names and two keys that differ
  only by case or Unicode form share one record on a folding disk, which gives
  spurious conflicts, never a lost write. A record an older build created
  carries no kind, so a key spelled like an existing workspace file is treated
  as that file. Code that reads state-log or `/status` reclaim triggers must
  accept `fold_merge`. The Claude Code plugin's Node coordinator and hook
  client make the same change in plugin 0.7.0 and later; use this release
  with one of those, so both coordinators and both hook clients fold names
  alike. What this does not cover, stated in the guide's "One file, many
  spellings" section: a mount inside the workspace that folds names otherwise
  than the workspace's disk, ext4's per-directory case folding, a disk the
  start cannot classify (no CI job runs on a Linux disk that folds names),
  characters newer than Unicode 17.0.0, a `?` or `[...]` class facing a
  character that folds to several, a `[...]` class that names more than 64
  characters or holds a range written high to low, hard links, Bash arguments and Grep
  directories matched as typed, key records an older build created, and a
  checkpoint an older build recorded with two spellings of one file, which
  refuses restore with the duplicate error.

- **A local client sends nothing to a coordinator that has exited (#503).** A
  client finds the coordinator through the port in `.coherence/server.pid` and
  sends the workspace secret with every request. A coordinator that exited
  without a stop left that file behind, so a process that later bound its port
  received the secret with the next request and its answers were believed, and
  a coordinator started later on the same port, possibly an older build that
  displaces a refuse-mode holder, was taken for the one the client had
  attached to. Now, before each request, the hook client, `CoherentVolume`, the
  MCP server, a substrate session and the console scripts check that
  `server.pid` still names the coordinator they resolved and that it still
  holds the workspace lock, the `flock` every Python coordinator holds on that
  file; a Node coordinator running without the lock is checked by its pid,
  also after it removes `server.pid` at its stop. If not, nothing is sent and
  the request fails as for an unreachable coordinator: `CoordinatorDeparted`,
  a `CoordinatorUnavailable` with `never_sent` true, which a strict volume
  raises as `CoordinatorUnreachable` (`CommitUnconfirmed` from a handoff verb)
  and a degrade volume counts as a degradation; a substrate session raises
  `CoordinatorUnreachable`, or `CommitUnconfirmed` once its substrate write has
  landed. A strict volume's `close()` then logs the grants it could not give
  back and returns, as when nothing listens on the port; a coordinator started
  since keeps them until its sweep. A pid file that is gone or cannot be read does
  not stop a request (for a Node coordinator, only while its pid runs); one
  that has become a link or anything but a pid file does. Clients also read `server.pid`
  without following a link. The same check means `connect_or_spawn`, a volume,
  a substrate session and `agent-coherence-coordinator` (also while it waits
  for the worker it started) start a coordinator instead of taking a process
  on a dead coordinator's port for a running one, and a start that loses the
  workspace lock no longer joins the port of a binder whose pid no longer runs
  (#428).

  Compatibility: a `CoherentVolume` or substrate session attached to a
  coordinator that restarts, even on the same port and secret, is refused from
  then on and must be built again. `lifecycle.read_port_from_file` and
  `coordinator_backend` answer `None` for a `server.pid` that is a link or over
  4096 bytes. A `server.pid` written by hand for a coordinator that does not
  hold its lock and has no `backend=node` line no longer counts as a running
  coordinator, so clients refuse it and a start runs its own beside it. A Node
  coordinator running without the lock in another PID namespace reads as
  exited the same way, and a start that loses the lock to a coordinator in
  another PID namespace sharing the workspace no longer joins it through the
  pid file.

  What remains, stated in `docs/security.md`: a coordinator that dies between
  the check and the send can still lose that one request to a new listener, a
  start that holds the lock before it empties a dead coordinator's lines makes
  them read as running for that moment, a coordinator restarted in the same
  process on the same port reads as the one resolved, a Node coordinator's pid
  carried by another process reads as that coordinator, a host where the lock
  cannot be probed sends, and a remote coordinator has no such check. New helpers:
  `lifecycle.running_coordinator_port` and the
  `ccs.adapters.claude_code.coordinator_pin` module.

- **A store has one read-write `SqliteArtifactRegistry` at a time (#453).** A
  second read-write open of the same SQLite store, in this process or another,
  now raises `StoreHeldError`, a `RuntimeError` in
  `ccs.coordinator.sqlite_registry` whose `reason` is `store_held` and whose
  `lock_path` names the lock file. Before, the second open succeeded and its
  writes landed between the first handle's checks and grants, with no error on
  either side: a coordinator's grant set a write grant the second handle had
  just recorded to `INVALID`, or left two holders of one file. A second open in
  the same process could also drop the first handle's SQLite locks, so another
  process committed inside the first handle's transaction and the first
  handle's commit was lost. Each read-write open now takes an exclusive `flock`
  on `<store>.writer-lock` (mode `0600`) before it touches the store, keyed on
  the store's resolved path (`writer_lock_path(db_path)` names it), and frees
  it on `close()`, on a failed or interrupted open, when the handle is
  garbage-collected and when the process exits; a forked child does not keep
  it. A lock file that cannot be opened, or that is not a regular file (a
  directory or FIFO at that path), refuses the open with an `OSError`, and an
  existing one is made `0600`. `read_only=True` takes no lock and still opens
  beside the writer. Only where `flock` does not exist (no `fcntl`, or a file
  system whose `flock` does not work, which logs one warning) does the open
  proceed without the lock, as before. A writer open that meets the store
  check's probe of the lock retries for 0.1 s before it refuses, and
  `open_waiting_out_a_holder(open_store, wait_sec, poll_sec)` waits longer for
  a holder that is closing. Code that opened two read-write handles on one
  store keeps one, and opens the others with `read_only=True` or goes through
  a coordinator. A coordinator start waits up to the new
  `LifecycleConfig.store_holder_wait_sec` (10 s, longer than a closing
  coordinator keeps its store open) for another handle to close the store,
  then raises `StoreHeldError`: a strict `CoherentVolume` raises it,
  a degrade one warns once and stays detached, the `stale-write-guard-fs`
  server does not start, and `agent-coherence-coordinator` prints one line and
  exits `2`, also when its detached worker could not start for that reason.
  `--check-store` answers `cannot_tell` with the new reason `store_held`.
  `agent-coherence-workspace` verbs that write now wait up to 30 s for one
  another and then exit `2` with `reason` `store_held`, and `list` and `status`
  open the store read-only. This also fixes #364: a commit refusal's generation
  pair can no longer be torn by a second writer.

- **Leaving `coherent_workspace()`, calling `uninstall()` and shutting down the
  `stale-write-guard-fs` server now close their volume, giving back its write
  grants (#505).** Before, every file the volume wrote stayed held until the
  coordinator's sweep took it back, about 600 s later, so a refuse-mode peer
  waited that long. Now each grant becomes a read on the way out, peers are
  admitted at once, and the volume raises `CoherenceError` if used again. A
  block whose body returned raises if the coordinator does not confirm the
  release, as `close()` does; a block whose body raised keeps that error and
  logs the failed release. A nested `coherent_workspace()` leaves the outer
  volume open. `uninstall()` restores `open()` before it closes, so a close that
  raises leaves no shim behind; call the volume's `close()` to send it again.
  In `try: ... finally: uninstall()` that close failure replaces the body's
  error, so prefer `coherent_workspace()`, which logs it. A managed file the
  shim opened for writing must be closed inside the block: one still open when
  the volume closes is named in a warning, and closing it afterwards raises and
  writes nothing. While the shim's volume is closed (by its own `close()` or a
  `with` block), managed opens, `install()` and `coherent_workspace()` raise
  until `uninstall()` removes the shim. The server closes its volume only
  when the host ends it normally, before it stops a coordinator it started; a
  close that fails is logged to stderr, and the coordinator is stopped whatever
  the close does.

- **A `CoherentVolume` ends each attempt it no longer uses, and the
  coordinator forgets it: the attempt's state on each file, its heartbeat,
  its queued notices and its `/status` row go (#525).**
  Every attempt a volume starts, as it does at each `write_cas` conflict and
  each `reacquire()`, is its own agent to the coordinator, and each one that
  sent a request kept its state on each file, its heartbeat, its queued
  notices and its `/status` row for good: two volumes forcing 50 `write_cas`
  conflicts on one file left 101 agents. A `session-stop` can now
  carry `"ended": true` with an `agent_id`; after the stop's releases, the
  coordinator forgets that identity, unless it still holds a write grant. A
  file state that records a sweep reclaim stays, as `INVALID`, with its
  record. The volume sends the flag at each fresh attempt for every older
  attempt it no longer references, and at `close()` for every attempt. The
  same 50 conflicts now leave those records for 4 agents while both volumes
  are open and for none after both close. The conflict-outcome counters are
  not forgotten: this package's coordinator keeps a count in its `state.db`
  for each attempt that was refused a commit, and
  `ccs.diagnose.conflict_counters.read_conflict_totals` still lists it
  (#539). An open volume still keeps, for each file it holds a read
  on, the attempt that read it, which `transfer()` presents; `write_cas_at`
  and the MCP server's `swg_write_cas` commit from a fresh attempt each time,
  so that can be one attempt per file. A fresh attempt now sends one request
  for each attempt it ends, where it sent none for an attempt that only read or
  committed through `write_cas`, and `close()` sends one for each attempt of a
  volume that only read. An end that releases nothing is best effort: one the
  coordinator does not confirm is logged and sent again at the next fresh
  attempt or `close()`. An `ended` that is not a boolean answers HTTP `400`
  with "ended must be a boolean", and `true` without an `agent_id` with "ended
  requires agent_id"; a stop without the field answers as before. When the
  coordinator drops a snapshot session, it also forgets the identity the
  session committed as, which can never commit again. Records that attempts
  left before the upgrade stay, since nothing can prove those attempts ended.
  A coordinator through 0.15.0 and the plugin's Node coordinator through
  0.6.0 ignore the field; this package's coordinator from 0.16.0 and the
  plugin's from 0.7.0 forget the identity. Claude Code sessions and
  subagents are unchanged: their stops never carry the field, so a stopped
  session or subagent keeps its records (#537). A registry built on
  `RegistryBase` must implement `forget_agent(agent_id) -> int`, which
  returns how many state rows it removed, refuses with `ForgetRefused` (a
  `ValueError`, from `ccs.core.exceptions`), deleting nothing, while the
  identity holds an `EXCLUSIVE` or `MODIFIED` row, and keeps a row that
  records a sweep reclaim, left `INVALID`. The coordinator logs and passes
  over that refusal alone and treats any other error from `forget_agent` as
  a fault. The backend conformance kit now checks it, so a backend that
  passed the kit before must add it. The guide's "Attempts a volume ends"
  section has the details.

- **`write()` returns a `WriteResult` (#526).** It returned `None`. Its
  `disk_differs` is `True` when the coordinator reported, as it admitted the
  write's grant request, that the file held bytes it had not recorded and the
  write replaced them: this volume's own earlier write whose commit did not
  reach the coordinator, or an edit made outside the coordinator that the write
  overwrote. `False` says only that the coordinator did not report it. Code that
  ignores the return value is unaffected. `WriteResult` is exported from
  `ccs.adapters` and `ccs.adapters.coherent_volume`.

- **A coordinator start refuses a workspace whose `.coherence` is a symbolic
  link or not a directory, or holds a link directly inside it (#498).** A
  repository can commit `.coherence`, or any file in it, as a link. A start
  then wrote its state where the link pointed and tightened a directory a
  linked `.coherence` named to `0700`, took the bytes of the file a linked
  `hook.secret` named as the workspace's secret, joined whatever coordinator a
  linked `server.pid` named, and blocked on a link to a FIFO. Every start now
  checks `.coherence` before it creates, writes, joins or probes anything, and
  refuses with one message that names the path and the way out. It also
  refuses a FIFO, socket or device directly inside `.coherence`, which no
  coordinator creates and whose open can block a start. The check opens no
  file and follows no link, and a directory mounted at `.coherence` is a real
  directory, so it keeps working. `ensure_coordinator_handle` and
  `ensure_coordinator` raise the new `CoherenceDirRefused`, a `CoherenceError`
  in `ccs.core.exceptions` whose `reason` is `coherence_dir_refused`, with a
  `kind` (`coherence_link`, `coherence_not_a_directory` or
  `coherence_special_entry`) and the refused `path`. It is not a
  `CoordinatorUnreachable`: no retry, and no coordinator started later, clears
  it. A strict `CoherentVolume` or `CoordinatedSubstrate` raises it before it
  writes its policy files or looks for a running coordinator, and the
  `stale-write-guard-fs` server prints the text on one stderr line and exits
  `2` before it serves; a volume in degrade mode warns once and stays
  detached. Wherever the library prints the text, it escapes the control
  characters a repository can put in a file name. `agent-coherence-coordinator`
  prints the text and exits `2` before it probes a port or spawns a worker, and
  so does `--prepare-for-migration`. `--check-store` answers the new outcome
  `coherence_dir_refused`, exit `17`, ahead of `live`, with the refusal's
  `kind` as its `reason` (#511), and `agent-coherence-workspace` exits `2`
  with `reason` `coherence_dir_refused`. `check_coherence_dir(root)` in
  `ccs.adapters.claude_code.state_dir` runs the same check for a host that
  writes into `.coherence` itself. The console scripts and the hook client,
  which start nothing, refuse a `.coherence` that is a link before they read
  `hook.secret` or connect, and read `hook.secret` without following a link.
  The coordinator opens its policy files, their lock files and `audit.log` the
  same way: track and untrack answer HTTP `400`, naming the file, for a policy
  file that became a link after the start, or a lock file that became a link,
  FIFO, socket or device, and loading the policy reads such a policy file as no
  entries, counted as rejected. The plugin's
  Node coordinator refuses the same workspaces in plugin 0.7.0 and later.
  The guide's "`.coherence` must be a real directory" section has the details.

  **Upgrade note.** These links worked before and stop working now:
  `.coherence` itself, and a link at `state.db`, `hook.secret`, `audit.log` or
  any other file in it. A linked policy file worked only until the first write
  to it (a track or untrack, or a volume or session merging its globs), which
  replaced the link with a regular file. To keep the state on another disk,
  mount a directory at `.coherence`. Otherwise, with no coordinator running
  for the workspace, put a copy of each file in place of its link. Move
  `state.db` together with its `-wal` and `-shm`: moving `state.db` alone can
  lose its latest changes without a word.

- **A Claude Code session, a subagent or a `CoherentVolume` that lets go of a
  file it edited keeps a read of it, so it can read and edit the file again
  without a new session (#513).** A Stop, a SubagentStop and a failed edit
  (`post-edit` with `success: false`) release the caller's write grant and now
  leave it a reader (`SHARED`) of the version it held. Before, they left it
  `INVALID`: with no other session involved, a strict-mode session's
  next-turn Read of the file was denied on every retry, by a deny that begins
  `Stale read denied: your grant on plan.md was revoked and no new version
  was committed`, its Edit was denied too, and a warn-mode session was warned
  that its grant on its own edit had been revoked. A `CoherentVolume` whose
  `write()` failed can now write the file again without `reacquire()`. In
  strict mode a copy another agent's acquire or commit made stale stays stale
  and is still denied. In warn mode a session can still edit such a file, and
  if that edit fails or its turn ends, the session keeps a read of the current
  version, so its next Read is fresh and shows no stale warning. A release
  still moves the ownership epoch. A registry built on `RegistryBase` must
  move the epoch whenever a trigger in `EPOCH_BUMP_TRIGGERS` takes an agent
  out of EXCLUSIVE or MODIFIED, whatever state it lands in: SHARED on a
  holder's own release as well as INVALID. The conformance kit's
  voluntary-release check now covers both end states, and the trigger is
  named `RELEASE_TRIGGER`. The TLA+ models gain the holder's release to a
  reader as a step of their own, and a new mutant recipe shows
  `NoSilentRevoke` catching a release that keeps a read without moving the
  epoch (`formal/tla/README.md`). Answer shapes and deny texts are unchanged;
  the reason on a refused commit names the caller's state, so a commit
  refused after the caller's own release now says `SHARED` where it said
  `INVALID`. A failed-edit report from a caller that holds no write grant
  changes nothing; it used to demote a reader to `INVALID`. `/status` lists
  the released session as `SHARED`, session-start re-grounding shows the file
  as a held `SHARED` grant, and a transfer in a later turn hands that read on
  where it was refused as `handoff_not_held`, so `agent-coherence-transfer`'s
  not-held hint no longer says a session's write grant ends with its turn.
  The operator drain (`agent-coherence-coordinator --prepare-for-migration`)
  still leaves each holder `INVALID`. A change made after the commit, such as
  a formatter hook that runs after every edit, still reads as a change outside
  the coordinator. A session that an older coordinator already locked out of
  its own file stays locked out after the upgrade, because nothing records
  whether the holder or another agent made its copy stale: start a new
  session. The Claude Code plugin's Node coordinator makes the same change in
  plugin 0.7.0 and later. The guide's "Foreign-write detection" section has
  the details, and its "Targeted grant handoff" section covers the later-turn
  transfer.

- **The protocol corpus pins, on both backends, that a holder's own release
  leaves it a reader (#513).** Session A edits `notes.md` and lets go of it.
  Its next Read is fresh after its stop (strict_mode/28), after its own failed
  edit (strict_mode/30) and, for a subagent, after its SubagentStop
  (strict_mode/31), and in warn mode it carries no warning (warn_mode/40). Its
  Edit after a stop and a read is admitted with the bare `{"ok": true}`
  (strict_mode/29), and a failed-edit report from a session that only read
  the file leaves it a reader (strict_mode/34). A peer's commit or acquire
  after the release still makes A's copy stale: its Read is denied with the
  write wording (strict_mode/32) or the grant-change wording (strict_mode/33).
  In warn mode, a session that edits a file another session committed since
  its read, and whose edit fails, keeps a read of the current version, and
  its next Read is fresh (warn_mode/41). Session-start re-grounding renders a
  file released in an earlier turn as a held `SHARED` grant line
  (session_start/07). The Node rows need the Claude
  Code plugin's matching change, in plugin 0.7.0 and later.

- **New tests pin what each strict surface does when the coordinator takes a request and never
  answers it.** `tests/test_silent_coordinator.py` points a strict `CoherentVolume` and a
  `CoordinatedSubstrate` at a loopback listener that holds the connection open without writing a
  byte, with the client's timeout shrunk to 0.5 s. A request that commits nothing (`read()`,
  `write()`'s pre-edit, the substrate's `read()` and the pre-read its `commit()` sends first)
  raises `CoordinatorUnreachable`. A commit that reached the coordinator raises
  `CommitUnconfirmed`, because it may have landed: `write()`'s post-edit (its bytes are on disk,
  and its release is sent and bounded by its own 1 s timeout), `write_cas()`'s compare-and-swap
  (nothing touches disk), and the substrate's coordinator bump (the substrate write landed first
  and is not re-driven). Each case raises within its timeouts plus 0.5 s and sends each request
  once. Before, every such test of these two surfaces failed fast, on a refused or dropped
  connection or on an error raised through a patched client, so none checked the time bound or
  counted what was sent. The listeners ship as
  `ccs.testing.silent_listener`: one holds every request silent; the other relays the first N
  requests to a real coordinator and then holds the rest. Both count what they received, so a
  test needs no patch of the client. No library behaviour changes.

- **The protocol corpus pins how a policy pattern without `**` matches, on both backends (plugin
  #209).** This coordinator matches a `tracked.yaml`, `ignored.yaml` or `strict_mode.yaml` pattern
  without `**` as `fnmatch` does, where `*` and `?` cross `/` and `[...]` is a character class; the
  Claude Code plugin's Node coordinator, which read every pattern with the `**` grammar, now does
  the same. Five new rows pin it: a path tracked through a `*` (strict_mode/24) or a `?`
  (strict_mode/25) that crosses `/`, and a path strict through a character class (strict_mode/26),
  each denied as a stale pre-edit; `/policy/untrack` refusing `*.json`, `data?a.json`,
  `data/[!a-z].json` and `data[!a-z]x.json` (a negated class matches `/`) against a strict
  `data/*.json`, with `data/[0-9]` absent from `refused` (strict_mode/27); and an `ignored.yaml`
  `docs/*.md` untracking the default-tracked `docs/plans/x.md` (warn_mode/39).

- **The protocol corpus pins the out-of-band change signals on both backends (plugin #205).** The
  Claude Code plugin's Node coordinator now answers an out-of-band change the way this coordinator
  does (#278), so strict_mode/20 and warn_mode/31 run on both backends, and eight new rows pin the
  rest: pre-edit's `disk_differs` in warn and strict mode (warn_mode/34, strict_mode/21), a peer's
  write still in flight skipping the check (warn_mode/35), a committed peer's change reported after
  the collision (warn_mode/36), an EXCLUSIVE holder's out-of-band read denied or noticed
  (strict_mode/22, warn_mode/37), and a MODIFIED holder's own commit lag flagged without a notice
  (warn_mode/38, strict_mode/23).

- **The protocol corpus pins the rejected count on both backends (plugin #192).** A pair of `/status`
  rows, warn_mode/32 (Python) and warn_mode/33 (Node), loads a `tracked.yaml` holding the unquoted
  `- *.md` and expects `rejected_pattern_count: 1`, and the Node row warn_mode/09 now expects
  `strict_mode_pattern_count` too. The Claude Code plugin's Node coordinator counts a policy file
  that loads as no entries from plugin 0.7.0, so the 0.14.x note that it did not is
  superseded; the user guide says so.

- **A strict commit whose request was sent but got no answer raises
  `CommitUnconfirmed` (#376).** The CAS of `write_cas` and `write_cas_at`, the
  commit of `atomic_publish`, and the post-edit of a plain `write()` raised a
  bare `CoherenceError` in strict mode when the coordinator's answer was lost;
  they now raise `CommitUnconfirmed`, because the commit may have landed, and
  `CoordinatorUnreachable` when the request never left. `swg_write` and
  `swg_write_cas` answer `commit_unconfirmed` where they answered
  `internal_error`. A plain `write()` whose post-edit fails this way says its
  bytes are on disk, makes one short best-effort request to release its write
  grant, and never returns normally.

- **A commit the coordinator answers with its failure envelope raises
  `CommitUnconfirmed`, and a strict read raises the new `CoordinatorFailed`
  (#259).** When something raises inside the coordinator, it answers HTTP 200
  `{"ok": false, "reason": "internal: <Type>"}`, and on a commit it may already
  have recorded the commit. The CAS of `write_cas` and `write_cas_at` raised a
  plain `CoherenceError`, which `swg_write_cas` reported as `internal_error`,
  `recover: none`; the post-edit of a plain `write()` raised `CommitPreempted`;
  and `atomic_publish` said the batch was not published. All four raise
  `CommitUnconfirmed` now, in both modes, so `swg_write` answers
  `commit_unconfirmed` with `recover: write_again` (#504) and `swg_write_cas`
  with `recover: read_then_retry`. A plain
  `write()` says its bytes are on disk and first releases its write grant. A
  strict read, on a `CoherentVolume` or a `CoordinatedSubstrate`, raised a
  plain `CoherenceError`; it raises `CoordinatorFailed`, a `CoherenceError`
  whose `reason` is `coordinator_failed`, and `swg_read` answers
  `coordinator_failed` with `recover: stop_and_report`, `retryable: false`,
  and a next step that names one retry, then a report. Degrade-mode reads, the
  pre-edit's `StaleView`, and any reason without the `internal: ` prefix are
  unchanged. The guide's "When the coordinator answers with a failure" section
  has the details.

- **A strict commit the coordinator answers with an HTTP 5xx raises
  `CommitUnconfirmed` (#398).** A 5xx does not say whether the commit ran: the
  coordinator answers `500` when it fails partway through a request, which can
  be after the commit was recorded, and a proxy in front of a remote
  coordinator can answer `502` to `504` after passing the request on. The CAS
  of `write_cas` and `write_cas_at`, the commit of `atomic_publish` and the
  post-edit of a plain `write()` raised a plain `CoherenceError` for one in
  strict mode, which reads as a request that changed nothing. They now raise
  `CommitUnconfirmed`, as when a commit gets no answer, with a message that
  names the status: re-read before retrying. A plain `write()` says its bytes
  are on disk and first makes one short best-effort request to release its
  write grant, which it used to keep until its next fresh attempt released it
  or the coordinator took the file back. Every 5xx counts, including the `503`
  a coordinator answers while it stops or is overloaded, and the one it answers
  while it drains for `agent-coherence-coordinator --prepare-for-migration`.
  The drain refuses the commit of `write_cas`, `write_cas_at` and
  `atomic_publish` before any work runs, so nothing lands and a re-read shows
  the file as it was, but a retry meets the same `503` until the drain ends and
  the coordinator stops: do not retry in a tight loop. `swg_write` and
  `swg_write_cas` answer `commit_unconfirmed` where they answered
  `internal_error`, `swg_write` with `recover: write_again` (#504) and
  `swg_write_cas` with `recover: read_then_retry`. A 4xx or a redirect,
  degrade mode, reads, and the handoff verbs, which already treated a 5xx as an unknown
  outcome, are unchanged. The guide's "When the coordinator does not answer"
  section has the details.

- **`agent-coherence-migrate-rules --apply` refuses when it cannot take its
  lock (#376).** It used to print "proceeding without it" and rewrite
  `.claude/settings.local.json` unprotected whenever opening or locking the
  sidecar lock file failed. An interrupted or would-block attempt is now
  tried again, up to three attempts in all; any other error, or running out
  of attempts, prints the error, the lock path and what to do, and exits 2
  without reading or writing the settings. A platform without `fcntl` still
  proceeds without a lock.

- **The MCP Registry lists the `stale-write-guard-fs` server as
  `io.github.cohexa-ai/stale-write-guard-fs`.** The GitHub organization is now
  `cohexa-ai`, and the registry grants publishing rights to the namespace as
  GitHub reports it, case included, so `io.github.Cohexa-ai/...` can no longer
  be published. The README's `mcp-name:` marker, which the registry matches
  case-sensitively against the server name, changes with it. Versions up to
  0.14.1 stay listed under the old name; 0.15.0 was not listed, because its
  package README carries the old marker. Install commands are unchanged: the
  PyPI package is still `agent-coherence`.

- **The protocol corpus runs its #261 strict-path rows on the Claude Code
  plugin's Node coordinator too.** One row refuses an untrack of a strict path;
  the other keeps a strict path strict under a broader ignore pattern (`**`).
  Both ran on the Python coordinator only, as did three older strict rows that
  now run on both. Plugin 0.7.0 and later carry the fix for
  cohexa-ai/agent-coherence-plugin#177, which lifts the 0.15.0 known
  limitation that the Node coordinator let an untrack or an ignore pattern
  take a path out of strict mode; the guide's section on the policy routes now
  says the Node coordinator refuses too. The package is unchanged.

- **A strict request that commits nothing, answered with an HTTP 5xx, raises
  `CoordinatorFailed` (#433).** The coordinator reports a failure of its own
  either as its failure envelope, which a strict read and the release of an
  earlier write grant already raise `CoordinatorFailed` for (#259, #401), or as
  an HTTP 5xx: `500` when a handler raises, and `502` to `504` from a proxy in
  front of a remote coordinator. A strict `CoherentVolume` read, `reacquire()`,
  the grant request of `write()`, that release, and the snapshot session
  `atomic_publish` opens for two or more files raised a plain `CoherenceError`
  for a 5xx, which the `stale-write-guard-fs` server answered as
  `internal_error` with `recover: none`. They now raise `CoordinatorFailed`,
  answered as `coordinator_failed` with `recover: stop_and_report` and a next
  step that names one retry, with the text they always had: the request and
  its status. A `CoordinatedSubstrate` raises it for a 5xx on its read leg
  too. Commits keep `CommitUnconfirmed` (#398); a 4xx, a redirect, degrade
  mode and the handoff verbs are unchanged. The guide's "When the coordinator
  answers with a failure" section has the details.

- **One split pair gets one answer on every surface: `read()` and the effect
  fence name it `split_pair` (#405).** When the bytes on disk are not the
  content the coordinator records at its version, a strict coordinator refuses
  the read with `hash_differs`. `read_with_version()` and
  `read_with_version_generation()` raise `StaleView` with `reason`
  `split_pair` for that (#264), but `read()` with `on_stale_read="raise"`
  raised one with the class reason `stale_view` and the coordinator's own
  text, and the effect fence (`gate()`, `check_fence()`, `swg_gate` and the
  coordinator's `POST /hooks/effect-fence`) held it as `read_denied`, "view is
  INVALID", and told the caller to reacquire. A reacquire never clears it, so
  an agent that followed the advice looped. `read()` now raises the refusal
  the versioned reads raise, and the fence holds with a new reason,
  `split_pair`, checked after `version_moved` and before `read_denied`, and
  the `StaleView` it raises carries `reason` `split_pair` as well. Its text
  names the steps that clear it: re-gate after a few seconds first, since a
  peer's `write()` puts its bytes on disk before its commit moves the
  version; only a hold that outlasts that is a change outside the
  coordinator, and then `write()` the bytes the reacquire returns, or a merge
  of them, to record them, then read and re-decide.
  `split_pair` is added to the published hold reasons, which may be added to
  but never renamed: code that matches reasons one by one must accept it, and
  should already treat a reason it does not recognise as a hold. `read_denied`
  keeps every refusal whose bytes match the recorded content, such as a
  reclaimed grant. `swg_gate` answers both as a `stale_view` deny, with the
  cause in `hold_cause`. The Node coordinator does not serve the fence route,
  so nothing changes there. The guide's "Hold reasons" table has the details.

### Fixed

- **`ccs-diagnose` writes its report when the graph handles a broken pipe of
  its own (#470).** On POSIX the console entry point keeps Python's default
  SIGPIPE handling for its own output, so a graph whose socket closed was
  killed by the signal before it could catch `BrokenPipeError`: the command
  exited 141 and wrote no report. While it loads, builds and invokes the graph,
  the console entry point now ignores SIGPIPE, so graph code can catch the
  error, and it restores the previous handler when the invocation returns. The
  window is process-wide. Inside it, a write to a closed stdout, as with
  `ccs-diagnose ... | head`, still ends the process quietly with status 141,
  including from a graph worker thread, and writes no false `insufficient`
  report; `subprocess` sees `141` rather than `-13`. An embedded caller of
  `main()` keeps its own signal handling and stdout. Stderr, raw descriptor
  writes, `sys.stdout.buffer`, and graph code that runs after the invocation
  returns are outside the window (#497). The "Broken pipes in console and
  embedded runs" section of `docs/ccs-diagnose.md` has the details.

- **A session displaced by another session's pre-edit gets its preemption
  notice, and one that let go first is no longer named (#450).** Pre-edit
  looked up the file's other write holders before its acquire, outside the
  registry lock, and built the preemption notices and the collision warning
  from that lookup. A session that took the write grant between the lookup and
  the acquire was displaced with no notice, and one that released it in that
  gap was reported as a holder it no longer was. Pre-edit now builds both from
  the acquire's own invalidations: only a session that held the file
  `MODIFIED` or `EXCLUSIVE` when the acquire displaced it gets a notice or is
  named in the warning. A holder that had already let go no longer suppresses
  the warning that the file on disk differs from the content the coordinator
  recorded (#278). `InvalidationSignal` gains two optional fields,
  `victim_agent_id` and `victim_state`: the invalidated session and its state
  just before the invalidation. The coordinator and the simulation engine fill
  them; a signal built by hand defaults both to `None`, and so does
  `victim_state` for a peer that another registry writer adds during a
  `commit_cas` or `commit_all`. The plugin's Node coordinator looks up and
  acquires with nothing in between and is unchanged.

- **Six coherence exceptions survive a pickle round trip (#452).**
  `GiverFenced`, `CallerPrincipalRefused`, `CasRetriesExhausted`,
  `CasVersionConflict`, `PublishMaterializationError` and
  `ConditionalPutRetriesExhausted` take required constructor arguments, and
  the default reduction passed back only the message, so unpickling one, as a
  process pool does to return it to the parent, raised `TypeError`. Each now
  reduces to its constructor fields and comes back with its type, `args`,
  attributes and notes, including the generation pair of `CasRetriesExhausted`
  and `CasVersionConflict` (#361).

- **`agent-coherence-status` names the Node coordinator and its version
  (#518).** Against the Claude Code plugin's Node coordinator it printed
  `backend=python` and an empty version, because that coordinator sends
  `version` and `schema_version` and no `coordinator_*` key. The backend now
  comes from the `.coherence/server.pid` that gave the command its port, which
  the Node coordinator writes with a `backend=node` line, and the header line
  prints Node's own `version` and `schema_version` (the `--detail metrics`
  line its `version`) when the body has no `coordinator_version` or
  `registry_schema_version`. The two backends count different migration steps,
  so their schema numbers are not comparable. Output against this package's
  coordinator, and `--json`, are unchanged.

- **A `write()` whose commit was not recorded says how to record it, instead of
  telling the caller to re-read (#526).** When a strict `write()`'s commit got no
  answer, an HTTP 5xx or the coordinator's failure envelope after its bytes
  reached disk, the error said "Re-read the path before writing it again". When
  the commit did not land, the coordinator still records the old content while
  the new bytes are on disk, so every read that refuses stale bytes refuses the
  path, as a `split_pair`, and reading again never clears that; only a write
  that commits does. The error now says so, and says to write the path again,
  with these bytes or a change built from them, which records them whether or
  not the first commit landed. It also says whether the release of the write's
  grant was confirmed, and names `release(path)` to send one that was not. The
  split-pair refusal names this cause, a write whose commit did not reach the
  coordinator, on every surface that lists the causes: the volume's read
  refusal, the effect fence's hold, the `swg_read` description, and the guide.

- **A warn-mode session that re-reads a file after another session edited it
  is no longer warned stale again a minute later (#523).** Another session's
  pre-edit leaves each reader INVALID with a pending-invalidation marker, which
  the coordinator's transient sweep expires to INVALID after
  `transient_timeout_sec` (60 s by default) if nothing acknowledges it. A
  warn-mode Read, Bash command or Grep search of the file is allowed and grants
  the reader SHARED again, but it kept that marker. About a minute after the
  other session's pre-edit, the sweep made the reader INVALID, and its next
  Read carried the stale warning that its grant was revoked and no new version
  was committed, though nothing had changed since its re-read. The grant now
  clears the marker in the same registry hold, as a fetch and a holder's own
  release already did, when the re-read's `content_hash` is the one the
  coordinator recorded, or the file has no recorded content yet. A re-read of
  other bytes, or one that sent no hash, keeps it; so a file a formatter
  rewrote after its commit is still warned this way (#527). Both "A reads, B
  edits, A re-reads" and, since a holder's own Stop leaves it SHARED, "A edits
  and stops, B edits, A re-reads" reached it. A
  strict Bash command or Grep search is denied once and grants the read so its
  retry goes through; that grant kept the marker too, so a retry made a minute
  later was denied again, and it now clears it. A strict Read is unaffected: it
  denies and grants nothing. The plugin's Node coordinator has no transient
  sweep.

  The marker also refused an optimistic commit: a `post-edit-cas` sent after
  such a re-read was refused `caller_in_transient_state` even when nobody held
  the file. It is now arbitrated by version and holder as any other: it lands
  at the version the re-read saw, is refused `other_holder` while the other
  session still holds the file, and `version_mismatch` at an older version. A
  `CoherentVolume` reads the file before it asks the coordinator, so its
  re-read can carry bytes from before a commit it is granted at; that re-read
  keeps the marker, and its `write_cas` still reads again before it commits.

- **A coordinator start no longer follows a symlinked `.coherence/server.pid`
  (#464).** A repository can commit that file as a link, and the first start in
  a clone truncated the file the link named and wrote its pid and port there, or
  created it if the link dangled. A start now refuses the link before it writes
  anything: `ensure_coordinator_handle` and `ensure_coordinator` raise
  `CoherenceDirRefused`, naming the link, as for any link in `.coherence` (#498,
  under Changed). `agent-coherence-coordinator` prints the same text and exits
  `2` at once, without probing a port or spawning a worker. The plugin's Node
  coordinator refuses one in plugin 0.7.0 and later; up to 0.6.0 it writes
  through the link.

- **A volume or substrate session no longer overwrites a policy file it cannot
  load (#305).** Before spawning the coordinator, both merge their managed globs
  into `.coherence/tracked.yaml` and `.coherence/strict_mode.yaml`. A file that
  could not be read, was not valid YAML or was not a list read as empty and was
  replaced with only those globs, deleting every other entry with no log line. A
  value such as `!!bool x` or bytes that are not UTF-8 raised an unrelated error.
  They now refuse such a file with the text the policy routes use, naming it and
  the workspace, and write neither file and start no coordinator. A strict volume
  or a session raises `CoherenceError`; a volume in degrade mode warns, stays
  detached and says to build a new one once the file is fixed. A link, FIFO or
  device at that path is refused before the merge, by a start's own check (#498,
  under Changed). A FIFO or device put there later counts as a file that cannot
  be read and is not opened for a blocking read, so neither the merge nor a
  Python policy route can hang on it; a link put there later is refused by
  name.

- **A coordinator start that fails after the bind stops what it started
  (#429).** A start that raised after the coordinator bound (a failed pid-file
  write, a serve or background thread that could not start, a socket error in
  the self-probe) left that coordinator serving its port with no owner. If it
  had also been registered, its later shutdown wrote the pid line into
  whatever file had reused the closed lock descriptor. The start now shuts the
  coordinator down, takes the port out of `.coherence/server.pid` and releases
  the lock before it raises, so the next call starts a new one. The caller
  gets the start's own exception even when the cleanup fails too.

- **A coordinator start interrupted by `KeyboardInterrupt` or `SystemExit` no
  longer keeps the workspace's lock (#488).** A host that survived the interrupt,
  such as a notebook, a REPL or a harness embedding a volume, held the lock until
  it exited: every later start in any process returned `None`, and
  `stop_coordinator` could not free it. An interrupted start now gets the same
  cleanup as a failed one, which can wait out the shutdown drain, and the
  interrupt then propagates. A first start stopped while it writes
  `.coherence/hook.secret`, by an interrupt or a full disk, now removes the file:
  left empty, it made every later start refuse it until someone removed it by
  hand.

- **A shutdown no longer drops the registry entry of a coordinator started just
  after it (#424).** `stop_coordinator` and the idle shutdown removed the entry
  by workspace root after releasing the lock, so a start landing in that gap
  lost its entry. Its coordinator kept running, the next call reported a join
  of it, and the caller told `bound` got `False` from `stop_coordinator`. The
  entry now leaves before the lock is released, and only if it is still that
  shutdown's own.

- **A coordinator start that fails after migrating the store still logs the
  migration (#417).** The line was logged once the coordinator was built, so a
  start that raised later in the store open, on the hook secret or at the bind
  moved the store forward with nothing saying so, and the next start found it
  current and logged nothing. The store open now reports the migration as soon
  as the chain commits, through a new optional `on_migrated` callback on
  `SqliteArtifactRegistry` and `CoordinatorHTTPServer`. `check_store`'s dry run
  and read-only opens stay silent. A chain that fails after an earlier step
  committed still logs nothing, and the next start names the schema it found
  (#491).

- **A refused or failed open of the SQLite registry closes its connection
  (#426).** A writer open that raised after connecting, such as on a store from
  a newer build or a file that is not a database, left the connection open
  until garbage collection, and a kept exception held it open indefinitely.
  `CoordinatorHTTPServer` did the same when a step after its store open raised,
  such as a port already in use. Both now close it before raising.

- **Calling `ccs.cli.diagnose.main()` preserves the process's SIGPIPE handler
  (#304).** Embedded calls no longer make later writes to closed pipes or
  sockets terminate the host process, and can run from a worker thread.
  The `ccs-diagnose` command and `python -m ccs.cli.diagnose` still exit
  quietly on SIGPIPE. For an existing editable install, rerun
  `pip install -e .` to regenerate the `ccs-diagnose` launcher.

- **A coordinator start no longer hands callers that race it the port of a
  coordinator that did not stop cleanly.** A coordinator that exits without
  shutting down (killed with `SIGTERM` or `SIGKILL`, a crash, a reboot)
  leaves its pid and port in `.coherence/server.pid`. While the next start
  was still building its coordinator, every call that lost the race to start
  read that old port, and `ensure_coordinator` returned it: a coordinator
  that no longer ran. The start now empties the file first, so calls that
  race it from then on wait for the new port. A file the plugin's Node
  coordinator wrote is left as it is.

- **A file changed outside the coordinator no longer goes unnoticed while a
  session holds it (#278).** A change that reaches the disk without a commit
  -- a script, an editor, a shell write the hooks do not recognise, including
  a handoff giver's -- was hidden in three places.
  - **Detection.** The foreign-write detector treated any write grant as a
    write still landing, and a commit leaves its writer holding the file for
    up to half an hour. So a change made after any commit was counted as
    excused, not foreign, for that long. Now only a write claim not yet
    committed, by a session active in the last few seconds, is excused.
  - **Reads.** A session reading the file with a valid grant was told
    nothing: warn mode answered `"hash_differs": true`, a key the model
    never sees. It now adds a sentence, as added context only, saying the
    file changed outside the coordinator. In strict mode the read is still
    denied, and the deny now names that change instead of the last session
    that committed, and tells the session to tell its user rather than
    restore or overwrite the file. A reader whose grant another session's
    `pre-edit` revoked keeps its old deny. The deny was byte-mirrored by the
    Claude Code plugin's
    Node coordinator; the new wording reaches it with
    cohexa-ai/agent-coherence-plugin#205.
  - **Writes.** `pre-edit` admitted a session about to write the file from
    an earlier read, so the change was replaced and the record looked clean.
    `pre-edit` now reads the file itself. When the file no longer holds the
    recorded content, it answers `"disk_differs": true` and the same
    sentence, unless another session's write is still landing. It still
    admits, in strict mode too.

  `/status?detail=full` now lists each file's detector counts as
  `foreign_writes`. `agent-coherence-status` prints them, along with the two
  hash-mismatch counters that used to reach only `--json`.

- **A `CoherentVolume.write()` after a read that raced a peer's commit is
  refused again (#335).** A pre-read by a session with no grant on a tracked
  path is classified from one snapshot, and the SHARED grant comes after it.
  A peer commit that landed in between invalidated only rows that already
  existed, so the reader's new SHARED row stood at the peer's version while
  the reader held the bytes from before that commit. Its next `write()` was
  admitted at pre-edit, which refuses only INVALID holders. With
  `on_stale_write="allow"`, that write replaced the peer's update and neither
  call raised. With the default, the volume's own content check raised
  `StaleView` and described the peer's commit as a foreign edit. The
  coordinator now checks the version and grants as one step under the
  registry lock that every commit also takes. If the version moved, the
  reader is left INVALID, as if the commit had come right after its read, and
  its next `write()` is refused at pre-edit. The read itself still answers
  with the bytes and version it was classified at. `write_cas`, `write_cas_at`
  and Claude Code hook clients were not affected.

- **A volume whose release of an earlier write grant fails now raises in
  strict mode and warns in degrade mode, as the 0.15.0 notes said (#401).** A
  successful `write()` leaves the volume holding the file's write grant, and
  `write_cas`, `write_cas_at`, `atomic_publish` and `reacquire()` release it
  before they go further. When something raised inside the
  coordinator while it handled that release, it answered with its failure
  envelope, HTTP 200 `{"ok": false, "reason": "internal: <Type>"}`, and the
  volume only logged it and went on, in both modes. The grant still stood, so
  the volume's own grant refused the commit that followed as if another agent
  held the file: `write_cas` spent its retries and raised `CasRetriesExhausted`
  with `other_holder`, `write_cas_at` raised `CasVersionConflict`, a multi-file
  `atomic_publish` was held as a conflict, and `reacquire()` returned as if the
  release had gone through. `swg_write_cas` answered `other_holder` with
  `recover: wait_and_retry`, so on a fault that repeats the agent never
  stopped. A strict volume now raises `CoordinatorFailed` before anything is
  committed, and `swg_write_cas` and `swg_reacquire` answer
  `coordinator_failed` with `recover: stop_and_report`, `retryable: false`, and
  a next step that names one retry, then a report. A degrade volume warns once,
  counts the failure and goes on: its warning says the grant may still stand
  and that the release is sent again at the next fresh attempt, not that
  nothing was committed. A commit of the file that grant holds is still refused
  until a later attempt releases the grant (`other_holder`, or a held
  `atomic_publish`), and a commit of another file can land. Either way the
  volume keeps the grant on
  its record and sends the release again at its next fresh attempt. A release
  the coordinator answers grant by grant, with some still held, is unchanged.
  The guide's "Concurrent writers: `write_cas`" section has the details.

- **A read-only store open, and so `agent-coherence-replay resolve`, now opens
  the file it was given when the path holds a `#`, `?` or `%` (#418).** The
  path went into the SQLite URI unescaped. A `#` or `?` cut it short and
  dropped `mode=ro`, so SQLite opened the shorter path read-write: where
  nothing was there it created an empty file and the open reported a current
  store as schema v0 (`schema_version_mismatch`), and a copy named
  `state.db#before-upgrade` was answered from the live `state.db` beside it,
  its bytes included. A `%41` decoded to another name, and a missing one
  reported a healthy store as `db_corrupt`. The path is now percent-encoded,
  the way the diagnose reports already encode it (#183). A failure of the open
  itself is now typed like a failed read. A path that is a directory or an
  unreadable file is `StoreNeedsRecoveryError` (`reason="unreadable"`):
  `resolve` reports it as `needs_recovery` where it reported `db_corrupt`,
  still exit 12. A store deleted just before the open is
  `MissingDatabaseError`, which `resolve` reports as `db_missing` (exit 11),
  like any store that is not there.

- **A read-only store open now says what a store it cannot read needs, and
  stops calling stores an unclean write-ahead log (#419, #420).** The docs
  said a crashed coordinator's write-ahead log makes the open fail and must be
  checkpointed by a read-write open first. It does not: the open reads the
  log in place, so `resolve` returns the committed versions whose only copy is
  in the log, never the unfinished transaction, and `state.db` and
  `state.db-wal` are not changed. SQLite does create an empty `state.db-wal`
  and a `state.db-shm` when they are missing and rewrites `state.db-shm`, so
  the docs now say so, and say to resolve a copy of `state.db` and
  `state.db-wal` (never `-shm`) to leave an original untouched. Refusals are
  now classified by SQLite's error code instead of its message, which reads
  the same for every read-only case: a hot rollback journal, and a stopped
  store in a directory this user cannot write, are no longer reported as an
  unclean write-ahead log that a read-write open would fix (in a read-only
  directory, it fails too). Each message from the open now names SQLite's
  code and a step that works for it, such as a writable directory or
  resolving a copy. For Python callers, `StoreNeedsRecoveryError.reason` is
  `wal_recovery` only for `SQLITE_READONLY_RECOVERY`; every other
  `SQLITE_READONLY_*` code is `unreadable`, and so is the constructor's
  default (it was `wal_recovery`). An error met while the open loads its
  retention settings is now typed too: a lock is `db_busy`, any other is
  `needs_recovery`, where `resolve` reported `db_corrupt` for both. An empty
  `state.db` with a `state.db-wal` beside it is refused before SQLite opens
  it, since SQLite would discard that log, which may hold every committed
  version. `resolve` still reports a store it cannot read as
  `needs_recovery`, exit 12.

- **A read-only store open under a directory this user cannot search is now a
  store error, not an internal one (#437).** The existence check raised a raw
  `PermissionError`, and `resolve` exited 4 with `internal_error`. The open is
  now `StoreNeedsRecoveryError(reason="unreadable")`, and `resolve` reports
  `needs_recovery`, exit 12, as for a store file this user cannot read; so is
  any other failure to stat the path (an I/O error, for example). A path too
  long for the file system is `MissingDatabaseError`, which `resolve` reports
  as `db_missing` (exit 11), like a path under a file or a symlink loop.

- **A Read, Bash or Grep hook that times out no longer approves the call
  (#337).** When `pre-read`, `pre-bash` or `pre-grep` could not answer within
  the coordinator's 4-second handler budget, its "could not verify" advisory
  came with `permissionDecision: "allow"`, which tells Claude Code to skip its
  own permission prompt for the call. Answered in time, the same call on a
  fresh tracked path carries no decision, and a shell write by the giver of a
  handed-off path is denied; under load both were approved. The same answer
  went out when the caller-principal check or `pre-grep`'s search-root lookup
  timed out. The advisory now travels as added context only, as a timed-out
  `pre-edit`'s does. The call is still admitted, `status` stays `"fresh"` and
  `degraded` stays `true`.

- **A shell write whose handoff check times out now says the check did not
  run (#341).** Before a Bash command that writes a tracked file runs,
  `pre-bash` checks whether the session handed that file off. When the check
  could not finish within the 4-second handler budget, the hook answered as if
  it had found nothing: a command that only wrote, such as
  `echo x >> plan.md`, got a plain `{"status": "fresh"}`, so the giver of a
  live handoff could append to the handed-off file under load with no warning.
  The answer now carries `"degraded": true` and the "could not verify"
  advisory as added context only, after any stale-read warning, and no
  `permissionDecision`: an `allow` the stale-read warning carried is dropped,
  because in time that write would be denied. The command still runs. A
  strict-mode deny from the shell-read check is unchanged.

- **A `/session/begin` that times out no longer opens a session its caller
  cannot use, unless it was already opening one (#340).** When the
  coordinator could not answer within its 4-second handler budget, it
  answered `{"ok": true, "degraded": true}` with no `session_token`, and the
  request kept running in the background. That work then opened the snapshot
  session anyway: the session held its pinned versions and counted against
  the coordinator's open-session cap until the liveness sweep reaped it, and
  the caller could neither use nor close it. A begin still waiting for the
  coordinator when its answer goes out now stops before opening a session and
  counts in `watchdog_late_aborts_total`. One that was already opening the
  session when the deadline passed can still open it; that shows in
  `watchdog_late_completion_total`, and the liveness sweep reaps it.

- **The coordinator's CRITICAL about orphaned grants fires only for late work
  that may have left one (#338).** A hook request answered on its 4-second
  watchdog keeps working in the background. When that work finished, the
  coordinator logged a CRITICAL saying any state it changed, such as an
  EXCLUSIVE grant, was in the registry without the agent's knowledge, and to
  look for orphaned M/E grants. It did this for every request, including a
  `pre-read`, an effect-fence verdict, a checkpoint list or a session-start
  re-grounding read, none of which can leave such a grant. It now logs
  CRITICAL only when the late work had won the registry write lock for a
  change before its deadline, so a grant, commit or release it made may have
  landed; other late work is logged at WARNING. `watchdog_late_completion_total`
  still counts both. The late-completion and late-abort counters are now
  updated under the same lock as `watchdog_timeouts_total`.

- **A hook that times out no longer uses up the session's preemption notices
  (#339).** A preemption notice tells a session that a peer took its write
  grant, and it is delivered once. When `session-stop`, `pre-read`,
  `pre-bash`, `pre-grep`, `pre-edit` or a refused `post-edit` could not answer
  within the 4-second handler budget, the coordinator answered
  `"degraded": true` with no notices. The work kept running, though, and could
  still take the notices off the queue, so the session never saw them and no
  later hook could deliver them. That work now leaves them queued, and the
  session's next hook delivers them. Work that had already taken a notice when
  the time ran out still loses it.

- **The guide now says how an HTTP client captures the effect fence's
  comparands, and how to clear `content_claim_absent` (#224).**
  `POST /hooks/effect-fence` needs an `expected_version` and an
  `expected_generation`, and the only way an HTTP client can get the
  generation is a `POST /hooks/pre-read` with `"want_owner_generation": true`.
  The guide documented neither the flag nor that read, so a client written from
  the guide alone could not reach `proceed`. A new "Capturing the comparands"
  section shows the request, where each kind of pre-read answer carries the
  pair, how to recognize a degraded answer or a strict-mode deny and capture
  again after one, and which first touches leave a file with no content claim.
  The recovery the guide gave for `content_claim_absent`, re-reading the
  artifact, was wrong: a later read never adds a claim that the record lacks.
  A commit through the coordinator does, but it moves the version, so the
  caller and every other reader of the file have to capture again; the guide
  now leads with prevention, a hashed pre-read as the file's first touch.

- **A `pre-read` whose artifact record disappears mid-request admits instead
  of answering an internal error (#224).** `pre-read` finds the artifact by
  name and then reads its version and generation. When the record was removed
  between those two steps, the handler answered
  `{"ok": false, "reason": "internal: AttributeError"}`. It now answers
  `{"status": "fresh"}` with no version, the answer for an untracked path,
  because there is nothing left to check. No shipped route removes an artifact
  record, so only an embedding that deletes one could reach this.

- **A `pre-edit` that times out now says the check did not run, and a check
  that finishes late no longer records a deny nobody was sent (#236).** When
  the coordinator could not answer `pre-edit` within its 4-second handler
  budget, it admitted the edit with a bare `{"ok": true, "degraded": true}`.
  The hook client relayed that as an ordinary admit, so a strict-mode session
  whose view a peer had overtaken could Edit or Write with no warning. The
  answer now carries the same "could not verify" advisory the read hooks give
  on a timeout, as added context only. It has no `permissionDecision`, so
  Claude Code still asks about the Edit or Write as it otherwise would. The
  edit is still admitted: a hook does not block a tool call because the
  coordinator is under load.
  The check itself kept running after the answer. When it then reached a
  strict-mode deny on `pre-edit`, `pre-read`, `pre-bash` or `pre-grep`, or the
  giver's deny on a handed-off path, it recorded that deny anyway: a denial
  counted, an `audit.log` line, the route-around marker, and a CRITICAL log
  about orphaned grants that did not exist. A deny's bookkeeping is now
  recorded only when the deny is the answer sent, and the late work counts in
  `watchdog_late_aborts_total`. A deny whose audit append is slow or fails is
  now still answered as a deny; a slow append used to time the request out
  and admit the call. An append slower than the hook client's own request
  timeout (6 seconds for the Python client) still reaches the client too
  late, and the client admits the call as before.

- **A connection that goes silent no longer holds a coordinator handler slot
  until its owner closes it (#237).** A connection takes one of the
  coordinator's eight handler slots as soon as it is accepted, before it sends
  a byte. A handler had no timeout, so eight connections that opened and sent
  nothing held every slot until their owner closed them. Every request, hooks
  and `/status` included, got `503`, and a hook client lets the call through
  on a `503` (#223), so stale-read warnings and strict-mode denies were lost.
  A handler now drops a connection whose request stops arriving for 2
  seconds, with no answer, where it used to hold its slot until the client
  closed it. It also drops a client that stops reading its answer for 2
  seconds; a client that keeps reading gets the whole answer, however long it
  takes. For those 2 seconds the slots are still full, and a peer that sends a
  byte before every timeout (#393), or reconnects as each connection is
  dropped (#394), still keeps them.

- **A volume whose commit is refused by its own unreleased write grant says
  so, instead of telling the caller to wait for another agent (#434).** After
  a `write()`, a volume holds the file's write grant until its next fresh
  attempt releases it. When that release fails in degrade mode (no answer, an
  HTTP 5xx or the coordinator's failure envelope), or the coordinator answers
  it grant by grant with the grant still held (either mode), the call went on
  and its commit was refused as `other_holder` by the volume's own grant.
  `write_cas` spent all nine commit attempts on it, re-sending the failing
  release each time, and raised `CasRetriesExhausted`; `write_cas_at` and a
  one-file `atomic_publish` raised `CasVersionConflict(other_holder)`, which
  `swg_write_cas` answered with `recover: wait_and_retry`, though no peer
  held the file; a multi-file `atomic_publish` was held as a peer's conflict.
  `write_cas_at` and `atomic_publish` now raise `CoordinatorFailed` after
  that commit, and `write_cas` after one retry, whose re-mint sends the
  release again and so still clears a one-off release failure in the same
  call. The error names the volume's own earlier write grant: the file "is
  held" by it when the
  coordinator reported the grant still held, and "may be held" when the
  release got no confirmed answer, since that release may have run.
  `swg_write_cas` answers `coordinator_failed` with `recover:
  stop_and_report`, and one retry sends the release again. A refusal by a
  grant the volume does not record keeps `other_holder`. The volume tells the
  two apart from its own record and the release's answer; the coordinator's
  refusal is unchanged, on both coordinators. The guide's "Concurrent writers:
  `write_cas`" section has the details.

- **`CoordinatorService.effect_gate` in its commit form now holds when any
  input moved, not only the file it writes (#456).** Given
  `effect_gate(read_set=[plan, brief], commit=(plan, ...))`, a peer that
  committed `brief` after the gate pinned it did not stop the commit: the
  gate checked only `plan`, wrote the plan derived from the old brief, and
  reported both inputs unchanged in `EffectFired.revalidated_cut`. The
  callable form already held. The commit form now re-checks every input and
  returns `EffectHeld` naming the ones that moved, as the callable form does.
  It also runs that check and the commit as one step, so no writer that goes
  through the same coordinator can change an input in between. A writer on a
  second handle to the same store (another process, or a second registry
  opened on the same SQLite file) is outside that step and can still change
  an input other than the one written.

### Security

- **`requirements-diagnose.txt` pins `certifi` 2026.10.19, past the version
  named in an open advisory.** A hash-pinned install of the `diagnose` extra
  (`pip install --require-hashes -r requirements-diagnose.txt`) picks it up;
  nothing else in the file changes.

### Known limitations

- When all eight of the Python coordinator's handler slots are busy it
  answers `503`, and both the Python hook client and the Claude Code plugin's
  hook client turn that answer, a client timeout or a dropped connection into
  `{}`: a stale warning is lost and, in strict mode, a deny becomes an allow
  (#223).
- A connection that sends nothing is now dropped after 2 seconds (#237, under
  Fixed), but a peer that sends a byte before each timeout (#393), or
  reconnects as each connection is dropped (#394), still holds the Python
  coordinator's handler slots.
- A `POST /handoff/transfer` holds a handler slot while it runs, about 0.1 s
  at its limit of 64 paths, and under heavy hook traffic that is enough to
  push other sessions' hook calls into the same `503` (#280).
- When a Claude Code session's caller principal is refused and claiming again
  cannot fix it, both hook clients answer `{}` and write one line to stderr,
  so the session's later edits run uncoordinated and the model is not told;
  start a new session. Python coordinator only (#258).
- In strict mode a Bash or Grep deny says that retrying the same command will
  be denied again, but the identical retry is allowed (#242).
- Foreign-write detection misses writes when the coordinator root is not the
  top of the git work tree that holds the file, as in a `claude --worktree`
  session or under a root below the repository top (#241).
- A `stale-write-guard-fs` server that exits without closing its volume (a
  signal, a crash, a host that kills it) leaves its write grants standing
  until the coordinator takes them back: about 10 minutes on this package's
  coordinator, up to 30 on the Claude Code plugin's. A restarted server cannot
  release them, so in refuse mode its own writes to those paths are refused
  `other_holder` until then (#591).
- A model that runs both the Claude Code plugin's hooks and a refuse-mode MCP
  server is two sessions to the coordinator: after it edits a file with its
  own file tools, its `swg_write` of that file in the same turn is refused
  `other_holder`, naming its own hooks session, which lets go only when the
  turn ends (#592).
- In refuse mode, a write grant held by an earlier attempt that the volume no
  longer records cannot be given back from the MCP server: `swg_release`
  answers `released: false` and `swg_reacquire` leaves it, so writes of the
  path are refused until the coordinator reclaims the grant (#596).
- A `swg_write` refused for its caller principal after its grant was taken,
  or failed on disk, says nothing about the write grant it may still hold
  (#599).
- In displace mode a strict `CoherentVolume` reads a pre-edit answer that is
  neither `ok: false` nor degraded as an admit; a coordinator never sends one,
  but if something between them does and the request never arrived, the bytes
  land unrecorded and the next read of the file is refused as a split pair
  (#590).
- Repeated `write_cas` conflicts add a `conflict_counters` row for each
  refused attempt, so the table grows without bound (#539).
- A warn-mode re-read of a file whose bytes differ from the recorded content,
  such as one a formatter rewrote after its commit, is still warned stale a
  minute later (#527).

## [0.15.0] - 2026-10-14

**Sessions can hand a held path to a named successor, a caller principal keeps protocol-following clients from acting as each other's sessions, and the effect fence answers over HTTP; `/status` reports sweep reclaims, grant ages, each artifact's last writer and the store's schema version; and a run of fixes closes ways a stale read, a refused read or a policy edit let a write overwrite newer work.**

**Upgrade note:** upgrade the coordinator, its clients (`CoherentVolume`, the MCP server, the hook client and the console scripts) and the Claude Code plugin together, and pair this release with plugin 0.6.0 or later. Once a 0.15.0 client has claimed a caller principal for a session, an older client naming that session is refused with HTTP `400` on the routes that can change another writer's work; a plugin 0.5.0 hook client still works but claims no principal, so its sessions get no principal protection. The registry moves to schema 10 on first open, the workspace CLI's `workspace.db` included, and the step is forward-only: 0.14.1 refuses a store this release has opened, and the only way back is to move `state.db` aside, which loses its retained content, fence state, principals, handoff records and checkpoint claims. The breaking changes are listed in the guide's [Upgrading from 0.14.1](docs/guide.md#upgrading-from-0141) section.

### Added

- **Targeted grant handoff: a session can hand a path to a named successor
  (#185).** Until now a session done with a file could only release its claim,
  and the coordinator could not tell a deliberate handoff from an abandoned
  claim. `POST /handoff/transfer` hands one or more paths — each held as a
  write grant or a standing read — to one successor session, and the
  coordinator keeps one transfer record per path: the giver, the successor, the
  version at transfer, the hold shape given up and a status (`pending`,
  `completed`, `overtaken`, `declined` or `withdrawn`; a re-send of a transfer
  the giver has since replaced answers `superseded`). The answer is per grant,
  in request order, and `ok` only when every grant transferred; a refused grant
  is left exactly as it was, and an exact re-send moves nothing. The successor
  accepts or declines with `POST /handoff/accept` or `/handoff/decline`, and
  the giver withdraws with `POST /handoff/withdraw`. The giver's claim moves to
  INVALID under a new state-log trigger, `handoff`, which moves the ownership
  epoch for a write grant as a release does, moves nothing for a standing
  read, and is not a reclaim. A handoff reserves nothing: other sessions keep
  reading, acquiring and committing, and an acquire or optimistic commit by
  anyone but the successor marks the record `overtaken`. Name the successor by
  its session-level agent id; a subagent's or a per-attempt id is accepted only
  while the coordinator process still holds it in its name map, so not after a
  restart. All four routes require the caller principal of a session that has
  claimed one, answer a watchdog timeout with a fail-closed `ok: false` and a
  `handoff_*_unconfirmed` reason, and are served by the Python coordinator
  only: the Claude Code plugin's Node coordinator answers them `404`.
  Claude Code sessions reach them through the handoff commands, a
  `CoherentVolume` through its new handoff methods, and an MCP session through
  four new tools (all below). `/status` counts each route among its endpoint
  counters. The protocol corpus pins the handoff answers (each status, each
  refusal reason a request over HTTP can produce, the giver's answer on the
  Claude Code hook routes, and each role's text) and that the Node coordinator answers
  the four routes `404`. See the guide's
  [Targeted grant handoff](docs/guide.md#targeted-grant-handoff) section.

- **The giver of a live handoff cannot write the path it handed off (#185).**
  While the record is live — the path's version unchanged since the transfer,
  and the handoff neither declined nor withdrawn — `pre-edit`, `post-edit`,
  `post-edit-cas`, `/session/commit`, `/session/commit_all` and
  `/workspace/restore/register` answer the giver's session
  `{"ok": false, "reason": "handed_off"}` with the `successor` and the
  `version_at_transfer`, and grant or commit nothing. The fence is keyed on the
  session, so a subagent or a fresh attempt of the giver is refused alike, and
  no retry, re-read or reacquire clears it. It lifts when any session's commit
  moves the version, when the successor declines, or when the giver withdraws
  — never on a timer, and not on the successor's accept or acquire. A path
  with no record answers exactly as before. For a Claude Code giver, the
  `pre-edit` answer also carries a deny that stops the edit before it lands
  (see the next entry, and the correction under Changed).

- **A Claude Code session that handed a path off is denied its next edit of
  it (#185).** While the handoff is live, the giver's `pre-edit` answer adds a
  deny envelope beside the typed `handed_off` reason, so Claude Code stops the
  Edit or Write before it lands. The deny fires in strict and in warn mode, for
  every subagent of the giver's session, and ahead of strict mode's stale-view
  check. Its text is fixed apart from the path, the successor's short agent id
  and the version at transfer; it names the three ways the handoff ends (the
  successor writes, the successor declines, or the giver withdraws on its
  user's or host's instruction), tells the session to stop and report, and
  names no command that would lift it. Each deny is counted in a new `/status`
  counter, `handoff_giver_denials_total`, not in the strict-mode counters, and
  writes no audit-log line. An edit already in flight when the transfer landed
  has its commit refused, and the `post-edit` answer says, in a context-only
  `PostToolUse` envelope, that the edit is on disk without a version. Measured
  with Haiku 4.5, Sonnet 5.5 and Opus 5.5 on Claude Code 2.1.291, in warn and
  strict mode: every session that met the deny stopped after that one refusal,
  without retrying, and told its user the file had been handed off. The giver's
  shell write to the path gets the same deny from `pre-bash`, byte for byte, in
  warn and strict mode: a redirection or `tee`, an in-place `sed -i` or
  `perl -i`, a `cp` or `mv` onto it, or a one-line program that writes it,
  by name or through a variable, but not one that only reads it and writes
  another file (a Sonnet setup that appended with `echo … >>` in 4 of 10 runs
  changed the file in none with the deny in place). A path built from a
  variable or a command substitution, a writer tool the hook does not know, and
  a write that bypasses the hooks are still not stopped. See the guide's
  [Claude Code sessions](docs/guide.md#claude-code-sessions).

- **Read, edit and status answers show a path's handoff (#185).** While a path
  has a transfer record, the `pre-read`, `pre-edit`, `post-edit` and
  `post-edit-cas` answers carry a top-level `handoff` key projected for the
  caller's `role` (`giver`, `successor` or `bystander`), with the record's
  status, whether it is still live, and the `counterparty` of an overtake; a
  compare-and-swap win that labelled the record adds whether it `completed` or
  `overtaken` it. `GET /status` carries the same fields, without the role, in
  each such `tracked_artifacts` entry on the default and operator tiers, and
  the operator tier adds the record's creation time. Every id in the key is a
  session-level agent id, never a session name or id. With no record no answer
  and no `tracked_artifacts` entry carries the key; a strict-mode deny on
  `pre-read` or `pre-edit` carries no key even with one; and the metrics tier
  never carries a record. The key is best-effort: if the coordinator cannot
  read the record after a request's work has landed, it answers without the
  key and logs a warning, so a missing key does not prove there is no record.
  `GET /status` does gain four `handoff_*_total` route counters in
  `endpoint_counters`, present whether or not any record exists.

- **Claude Code sessions are told about a handoff in their read and edit
  answers (#185).** While a path has a transfer record, admitted `pre-read`
  and `pre-edit` answers carry context-only prose for the caller's role, after
  any stale warning. The giver, while the handoff is live, is told on its reads
  that it handed the path off and must not change it by any route, a shell
  command included, until the handoff ends; afterwards, how the handoff ended.
  The successor is told who handed it the path, at which version and from
  which hold, to read the file before editing it when the giver gave up an
  uncommitted write claim, and, on its edit, to read the version it was handed
  if it has not. A bystander is told a handoff is in progress and that its
  edits overtake it. Every text is fixed apart from paths, versions, hold
  shapes and short agent ids. Denies keep their bytes, and the shell and
  search hooks carry none of this prose.

- **Handoff commands for Claude Code sessions (#185):
  `agent-coherence-transfer`, `agent-coherence-accept`,
  `agent-coherence-decline` and `agent-coherence-withdraw`.** Each acts as one
  Claude Code session, named by `--session` or, by default, by the
  `CLAUDE_CODE_SESSION_ID` variable Claude Code sets in its shells; with
  neither it is a usage error and sends nothing. It presents that session's
  stored caller principal as the session's hooks do, claiming one for a
  session that has none, and prints the session-level agent id it acted as,
  never the session id. `agent-coherence-transfer` takes `--successor` and one
  or more paths, plus `--subagent-id` for a claim a subagent holds; a transfer
  refused as not held adds a hint that a Claude Code session's write grant
  ends with its turn. Exit codes: `0` done; `1` usage; `2` refused,
  unconfirmed, unreachable or another HTTP error; `4` this coordinator does not
  serve the commands, as the Node coordinator does not. See the guide's
  [Handoff commands](docs/guide.md#handoff-commands).

- **`CoherentVolume` hands paths off (#185).** `vol.transfer(paths, *,
  successor)` hands the volume's claim on one path or several to the session
  named by `successor`, its session-level agent id
  (`str(session_to_agent_id(vol.session_id))` for another volume), and
  `vol.accept(path)`, `vol.decline(path)` and `vol.withdraw(path)` settle a
  path's live handoff. They return typed results, `HandoffTransferResult`
  (one `HandoffGrantResult` per path) and `HandoffVerbResult`, exported from
  `ccs.adapters`: a refusal is a value, and only an answer that does not settle
  the outcome raises (`CommitUnconfirmed`, in both `on_error` modes, a lost
  answer or an HTTP 5xx included), as does a request the coordinator refused
  outright under `on_error="strict"` (`CoherenceError`) or a volume with no
  coordinator. A transfer of no path, or of one path twice, is the caller's
  error (`HandoffPathsInvalid`, a `ValueError`) and sends nothing. A transfer hands on
  the claim the volume actually holds on the path, its write grant or its
  standing read, even after a fresh attempt. While the handoff is live, the
  giver's `write()`, `write_cas()`, `write_cas_at()` and an
  `atomic_publish()` that includes the path raise the new `GiverFenced`
  (`ccs.core.exceptions`), naming the successor and the version at transfer;
  it is never retried and no reacquire clears it; a multi-file publish that
  includes the path publishes none of its files. `vol.read_handoff(path)` returns the
  `handoff` key the volume's latest read of the path received, and
  `vol.last_read_denied` says whether that read was a strict-mode deny, which
  never carries the key. See the
  guide's [From a `CoherentVolume`](docs/guide.md#from-a-coherentvolume).

- **Handoff tools in the `stale-write-guard-fs` MCP server (#185):
  `swg_transfer`, `swg_accept`, `swg_decline` and `swg_withdraw`.** They act
  for the MCP session's own claims and take no session argument. A transfer
  answers per grant and is an error result unless every grant transferred.
  A refused handoff answers `recover` and `retryable: false` with a fixed
  `next_step`, like every other error result: `fix_successor` for a successor
  id that names no other session, `check_handoff` for `handoff_not_held` (a
  transfer that already landed answers it too), `stop_and_report` otherwise;
  a partly refused transfer speaks for its most restrictive refused grant. An
  empty or repeated path list answers `invalid_path` / `fix_path`.
  `swg_status` adds `session_agent_id`, the session's own session-level agent
  id, which is what another session passes to `swg_transfer` as the
  successor, and each path's handoff record; `swg_read` adds the read's
  `handoff` key (after a strict-mode deny, which never carries the key, from
  `/status`, or `handoff_unknown: true` when `/status` cannot be read), and a
  `swg_write_cas` win that completed or overtook a live
  handoff says which. An answer that does not settle a handoff tool's
  outcome, a lost one included, answers `reason: commit_unconfirmed` with
  `recover: check_handoff` and a fixed `next_step` sending the model to the
  path's handoff before acting again, not the generic `read_then_retry`. A giver's `swg_write` or `swg_write_cas` of a path it
  handed off answers `reason: handed_off`, `recover: stop_and_report`,
  `retryable: false`, with the `successor`, the `version_at_transfer` and a
  fixed `next_step` telling the model to stop and report; `swg_reacquire`
  does not change it. The tool descriptions and the server instructions say
  that a transfer fences the giver and does not reserve the path, and that
  `swg_withdraw` is taken only on the user's or host's explicit instruction.
  A model that uses both Claude Code's hooks and the MCP server is two
  sessions, and a handoff fences only the one that gave it. See the guide's
  [From the MCP server](docs/guide.md#from-the-mcp-server).

- **`agent-coherence-status` lists handoffs (#185).** The table view adds a
  Handoffs block after the artifacts table: each path with a transfer record,
  its giver and successor by short session-level agent id, the version at
  transfer, the status, `ended` once the record is no longer live, and the
  record's age on the operator view. With no record the output is unchanged,
  and `--json` is unchanged.

- **`transfer_record_evict_max_age_sec`: ended handoff records are evicted
  (#185).** A new `LifecycleConfig` field, 86400 seconds by default. The
  coordinator's sweep removes a transfer record once it is no longer live and
  neither it nor its path has been updated for that long, so a giver left idle
  overnight still learns how its handoff ended. A live record is never
  removed. A giver idle past eviction learns only what any out-of-date writer
  does, such as a `version_mismatch` on its next compare-and-swap.

- **A caller principal: the coordinator can check which session a request is
  from.** The coordinator authenticates the workspace, not the caller — the
  session a request acts as is a body field — so a copied request, a stale
  session id or a wrong id in a retry could release another writer's grants or
  commit under its name. `POST /principal/claim` now binds a principal to a
  session on its first claim; the claimant sends a nonce it kept beforehand, so a
  retry after a lost response gets the same principal back and any other
  claimant is refused. Clients send it in the `Coherence-Caller-Principal`
  header, and the Claude Code hook client, `CoherentVolume`, the MCP server and
  the substrate session do so automatically.

  What it catches depends on the client. `CoherentVolume`, the MCP server and the
  substrate session present only their own session's principal, so a request
  from them naming another session is refused. The hook client finds its
  principal by the session id in each hook event, so a wrong id there is not
  caught; on that surface the principal exposes a client that never claimed or
  presents the wrong one. A client whose binding disappears with a deleted
  `state.db` claims again with the nonce it kept when a request is refused. A
  claim whose answer is lost is an unanswered coordinator request: the hook
  client and a degrade-mode `CoherentVolume` claim again with the same nonce
  before their next request, while a strict `CoherentVolume` and the substrate
  session fail closed at construction, and a later attempt is a new session
  (a strict volume's forked child attaches on its first request instead: that
  request raises, and its next one claims again with the same nonce). A
  coordinator that issues no principals (the plugin's Node coordinator, or an
  older release) answers `404`, and clients proceed without one. The MCP server
  answers a refusal it cannot recover from as a typed deny — `reason:
  caller_principal_absent` / `caller_principal_foreign` /
  `caller_principal_claimed` — on every later tool call with `recover:
  restart_session` when the refusal is settled (the session is bound under
  another nonce, or claiming again handed back the refused principal), and
  with `recover: wait_and_retry`, `retryable: true`, when the recovery claim's
  answer was lost, since the next tool call claims again by itself;
  `swg_status` reports the session's `principal_claim` (`unconfirmed` in that
  second case) beside the coordinator's two caller-principal counters, and
  `CallerPrincipalRefused` carries the distinction as `settled`.

  This is not a security boundary: the bearer secret still grants full
  authority, and every principal is stored in `.coherence/state.db`, which any
  process of the same OS user can read. See the guide's
  [Caller principal](docs/guide.md#caller-principal) section.

- **The acquire-or-fail refusal on `pre-edit` is specified.** The guide now
  records the request, refusal shape, reason channel and timeout answer an
  opt-in "acquire or fail" on `pre-edit` will use, and the gaps it will not
  close. It is **not implemented**; `pre-edit` still grants EXCLUSIVE to
  whoever asks.

- **A sweep reclaim is now visible to someone other than the reclaimed
  session (#195).** A session whose write grant the coordinator sweep pulled
  (stale heartbeat or max-hold ceiling) used to look exactly like one that
  released voluntarily: both vanish from `/status` `states`. The cause was
  recorded in the registry, but only the reclaimed session itself could read
  it, at its next commit or post-edit. Now:
  - `GET /status?detail=full` gives every `sessions[]` row a `reclaimed` map
    beside `states`: `{path: {"trigger": "reclaim_heartbeat" |
    "reclaim_max_hold", "reclaimed_at_unix_ts": <int>}}` for each path whose
    last write grant the sweep reclaimed, with no write grant there since. It
    is history, not current state. A session that re-reads the path is
    granted `SHARED`, even when no other session holds it, and keeps it
    listed beside that state, because a read does not version the edit the
    reclaim left on disk; a peer invalidating that read leaves the original
    trigger and time in place. Until the session edits the path again, its
    compare-and-swap commits stay refused with `stale_read_generation`, even
    after a re-read. Editing the path again takes the write grant, which
    clears the entry, and `states` then shows the path held. A path is never
    both held for writing and listed. A release, a peer preemption or a
    handoff adds no entry. `states` is unchanged (held grants only), so
    existing readers see the same body. Both maps come from one registry read,
    so a single response never shows a reclaimed grant as a clean release.
    `reclaimed_at_unix_ts` is the reclaim's time in unix seconds.
  - The reclaim is kept in the registry across a coordinator restart; session
    names are not. After a restart, a reclaimed session that has not sent a
    request since gets a row with a null name until 24 hours after its newest
    reclaim. A crashed session never takes a write grant again, so without
    that bound it would stay in the table for good. A named session, or one
    that still holds a grant, keeps its row and its `reclaimed` map regardless.
  - The map is in the operator tier only, like the writer attribution above.
    The counter block at every tier, the default view and `?detail=metrics`
    included, adds `sweep_reclaims_total` and `sweep_reclaims_by_trigger`
    (`reclaim_heartbeat`, `reclaim_max_hold`), which name no session or path.
    They are process-local like the other counters and restart at zero
    whenever the coordinator does, including its idle exit, so a zero proves
    neither that nothing was reclaimed nor that the sweep ran.
  - The sweep logs one WARNING line per reclaim (trigger, tick, agent id,
    path), naming the agent id, never the session id. A coordinator the hooks
    start in the background discards its stderr, so there `/status` and the
    counters are the record. A reclaim is counted and logged even when a later
    pair in the same pass raises.
  - `CoordinatorService.enforce_stable_grant_timeouts` now calls `on_reclaim`
    before its single-writer check on the reclaimed artifact, so a check that
    raises no longer skips the callback for a reclaim already written. Only
    code that passes its own `on_reclaim` sees the change: `CoherenceAdapterCore`
    logs and discards a failed sweep as before.
  - `SqliteArtifactRegistry.status_snapshot` takes a keyword-only
    `include_reclamations` opt-in that adds each pair's reclaim slot, read from
    the same rows as the states.
  - `agent-coherence-status` prints each reclaimed path under its session,
    labelled with trigger and time (after the held state when the session has
    re-read the path), plus `sweep_reclaims_total` in its counter block.

  The plugin's Node coordinator runs no grant sweep and answers
  `detail=full` with `501`, so it has nothing to report here.

- **`GET /status?detail=full` now shows when the sweep will reclaim each write
  grant (#187).** The sweep reclaims a write grant from values the registry
  keeps (when the grant began, the holder's last heartbeat) and two thresholds
  set when the coordinator starts, and a reclaim moves the artifact's
  ownership generation. None of that reached any HTTP answer, so a dashboard
  could not warn that a grant was close to being reclaimed, explain afterwards
  why a post-edit failed, or see the generation move without attempting a
  write. The operator tier now carries:
  - on each `tracked_artifacts` entry, `owner_generation`, an integer;
  - on each `sessions[]` row, `grants`,
    `{path: {"granted_at_unix_ts": <int | null>}}` for exactly the paths the
    row holds `EXCLUSIVE` or `MODIFIED` (a null time means none is on record,
    and the max-hold limit does not apply to that grant), and
    `last_heartbeat_unix_ts`, or null when no heartbeat is on record. Every
    row carries both, including rows that hold only `SHARED` paths, reclaim-only
    rows and named rows that hold nothing;
  - on the body, `grant_heartbeat_timeout_sec` and `grant_max_hold_sec`, the
    thresholds the running sweep enforces, or null when none enforces them
    (`sweep_interval_sec` is `0`, either threshold is below `1`, or
    `transient_timeout_sec` is below `1`).

  Times are whole unix seconds, the sweep's own clock, and all of it comes from
  the same registry read as `states` and `reclaimed`. A grant's earliest
  reclaim is `min(last_heartbeat_unix_ts + grant_heartbeat_timeout_sec,
  granted_at_unix_ts + grant_max_hold_sec)`; the guide's
  [Reading when the sweep will reclaim a grant](docs/guide.md#reading-when-the-sweep-will-reclaim-a-grant)
  section gives the caveats and which events move `owner_generation`. None of
  it appears below the operator tier, so the default and metrics bodies are
  unchanged; the `agent-coherence-status` table does not print it, and
  `--json` does. `SqliteArtifactRegistry.status_snapshot` takes a keyword-only
  `include_grant_detail` opt-in that reads the grant times, heartbeats and
  generations in the same lock hold as the states. The plugin's Node
  coordinator answers `detail=full` with `501`, as before.

- **`GET /status?detail=full` now says who last wrote each tracked
  artifact (#199 §2).** Every `tracked_artifacts` entry at the operator tier
  carries `last_writer_agent_id` (the committing agent's UUID, joinable against
  `sessions[].agent_id` and durable across a coordinator restart) and
  `last_writer_at_unix_ts`. Both are null until a commit lands. Before
  this, writer identity was only reachable by tripping a stale read or opening
  `.coherence/state.db`. The fields come from the existing batched
  `status_snapshot` query (now selecting `last_writer_id` and `updated_at`),
  so `/status` stays two SELECTs. The writer is the session the committing
  request named. Unless that session has claimed a caller principal, the
  coordinator checks the name only for its shape, so the field attributes a
  commit without authenticating it; even for a session that has claimed one,
  `/session/commit` and `/session/commit_all` admit a request that presents
  no principal. The default and metrics tiers do not carry the fields:
  writer attribution is workspace-state disclosure, and it stays at the
  operator tier.

- **The effect fence now answers over HTTP: `POST /hooks/effect-fence`.**
  "May this irreversible effect still fire, and if not, why?" was reachable
  from Python (`gate()`) and from MCP (`swg_gate`); a client that speaks
  neither had to assemble the verdict itself out of read responses that were
  never designed to carry one. The coordinator now answers it directly, for one
  artifact per call, from the five things only the caller knows: `session_id`
  (grant standing is per session), `path`, the `expected_version` and
  `expected_generation` it captured at read time, and the `content_hash` of the
  bytes it actually holds — plus the optional `agent_id` every hook route
  takes. The answer is HTTP 200 and one of two shapes: `{"verdict":
  "proceed"}`, or `{"verdict": "hold", "reason": "<one of the published hold
  reasons>"}`. Two degraded holds add `"degraded": true` and a `held_by` of
  `watchdog_timeout` or `handler_error`, both reporting `version_unconfirmed`,
  because a handler that compared nothing resolved no version. A request
  missing a field is HTTP 400 naming that field, never a hold — a hold invites
  a retry, and no retry supplies a comparand the caller never captured. An
  *omitted* `expected_generation` is therefore a 400, while an explicit `null`
  is a captured fact ("my read confirmed no generation") that flows through and
  holds under `generation_unconfirmed`.
  The route is a pure query: it grants, registers and heals nothing, so a hold
  is level-triggered and asking again returns the same answer until you
  recover. It is the Python coordinator only — the sibling Node backend answers
  404 for it, and a client treats anything that is not a recognised verdict,
  404 included, as a hold. The hold reasons are documented as a wire vocabulary
  with each reason's establisher and its own recovery in the user guide
  ("Effect fence over HTTP"), together with the definition of `content_hash`:
  a lowercase sha-256 hex digest over the exact bytes the caller holds, with no
  normalization.

- **A restore now says what it put the captured bytes back over.**
  `WorkspaceVersioner.restore()` lands a checkpoint's captured bytes over
  whatever is live at that moment. Where a member's content had moved after
  the capture, the write discarded that later version — and the run reported
  the member `restored`, exited 0, and said nothing anywhere about what it had
  overwritten. The information was never missing, only dropped: each leg
  already reads the live state to build its conditional write's comparand, and
  then threw the read away.
  That read is now kept. Every member outcome carries an `observation` naming
  what its leg saw. `observed_differs` is the one that matters — a live state
  was read, it differed from the capture, and the write discarded it; it alone
  also names the version overwritten and a digest of the content overwritten.
  The other four are as honest about seeing nothing: `no_live_state` (the
  write landed on nothing), `present_not_comparable` (a delete leg's probe
  established that live state existed and destroyed it, without reading a
  comparand to name it by), `no_write_attempted` (the member reached its
  terminal without a write decision), and `not_recorded` — the run holds no
  observation for that member, which is its own answer and never a clean one.
  The human report flags each member the exit code below can fail a run for —
  `overwrote-differing-content` with `overwritten-version=<pointer>` where the
  leg named one, `destroyed-uncompared-content`, or
  `overwritten-content-not-recorded` — and leaves every other member's line as
  it was; under `--json` each member carries a nested `observation` block
  beside the keys it already had. No second substrate call was added for any of
  it, and no existing key, outcome name or line changed.
  What a restore *does* is deliberately unchanged: nothing refuses, absorbs or
  fences a member on account of this, and a restore is still not a merge. If
  you would rather such a run be a failure,
  `agent-coherence-workspace restore --exit-nonzero-on-discarded-content`
  exits 4 when any member discarded post-capture content or holds no record of
  what it overwrote. Because the observation is not persisted, re-running a
  restore that did write reports no record for those members and exits 4 again
  whatever the second run found, so the flag answers "did this run discard
  anything" rather than "is this checkpoint settled" and does not belong in a
  retry-until-zero loop. It is opt-in — the same run exits 0 without it — the
  two existing producers of exit 3 take precedence over it, and it is read after
  the engine returns, so it reports the write and cannot prevent it.

- **Checkpoint pins can now be released through the Python API.**
  A workspace checkpoint over S3 object members places a legal hold on each
  captured version. Those holds outlive lifecycle expiry, version-targeted
  delete and coordinator teardown, and until now no public CHECKPOINT-LEVEL
  verb dropped them — `CoherentObject.release_legal_hold` could clear one
  version at a time, without the cross-checkpoint check — so a bucket
  accumulated un-expirable versions.
  `WorkspaceVersioner.release_checkpoint(checkpoint_id)` releases the pins one
  checkpoint holds, keeping a hold that another checkpoint in the same
  registry still relies on — that cross-checkpoint scan is what it offers over
  dropping holds by hand. The checkpoint manifest survives; this is not a
  delete. Release is one-way, and S3 members must be re-declared on the
  releasing versioner through the same binding and key that placed the hold.
  Python only, with no HTTP route and no CLI verb, because the substrate
  bindings carry your credentials.
  Two ordering properties are worth knowing if you drive it from more than one
  process. The pin refcount is decremented *after* the substrate hold is
  dropped, so a concurrent release whose surplus decrement fails closed costs
  you bookkeeping accuracy rather than leaving a live hold nothing will clear.
  And the drop converges: it re-reads afterwards and puts the hold back if a
  peer claimed that version in the instant between the last check and the
  drop, rather than leaving the peer holding a claim with nothing behind it.

- **Foreign-write detection — the window between the guards is now observable.**
  The coordinator sees writes routed through it; an editor, a script, or a
  second tool writing a shared file directly is invisible to it until the next
  read or the next write hits a guard. While a coordinator runs, each sweep now
  asks git which coordinated files changed on disk, re-hashes only those, and
  records each one as `foreign`, `mediated`, or `lag_suppressed` — the last being a
  mismatch that looked like a write still landing, counted separately so the
  benefit of the doubt is measurable rather than invisible. It never denies,
  never invalidates, and writes nothing outside its own detection tables.
  `ccs.diagnose.foreign_writes.read_foreign_write_report(db_path)` reads it back
  **offline**, raw read-only sqlite against a closed `state.db`.
  The honesty rules are load-bearing and differ from the conflict counters on
  purpose. **Zero is only zero when the detector actually ran**: a store it never
  ran against reports `not-instrumented`, a distinct third state, because a
  coordinator started with the sweep disabled still creates the tables and an
  empty table would otherwise read as a clean month. **A count is one per version
  of the content, not one per check** — git keeps reporting an unreconciled edit
  on every pass, so a level-triggered counter would turn one edit into thousands.
  **Coverage is files the coordinator already knows and git tracks**; anything
  else is reported as outside the instrument, never as clean, and each run also
  records how many files were in scope so watching none is distinguishable from
  watching many and finding nothing. **A failed check is not recorded as a
  check**, and it ends that run's observed period, so a broken poll shows up as
  a gap rather than being interpolated across. So does a stretch with nothing in
  scope, and so does a stretch in which the check did not run at all — a
  suspended machine, a stalled coordinator — because **a run's period is a claim
  that it was watched end to end**, and every way of not watching has to end it.
  Separately, **a workspace that has no repository to poll says so once**
  rather than printing a traceback every sweep, while a repository that exists
  but is broken keeps its traceback,
  because git describes the two identically and only looking for the repository
  tells them apart. Both still record no check and still leave the gap visible:
  what differs is the log, never the report. **A suppression expires**: a
  mismatch excused as a write still landing is re-examined once the window
  passes, and becomes a foreign write if none ever landed. And `covers()`
  answers whether a given period was watched end to end, which a total number of
  checks cannot: a coordinator down for the middle of a period still shows a
  healthy count. Attribution is by file only — a change on disk carries no author.

- **Session-handoff demo** (`examples/session_handoff`): two sessions on one
  host — each a real OS process — share a scratch file and hand work off through
  a checkpoint. It runs the workaround described in
  [anthropics/claude-code#60082](https://github.com/anthropics/claude-code/issues/60082)
  the way people actually run it and pins what the file does under it: plain file
  I/O loses the second session's line with nothing raised; through
  `CoherentVolume` the stale write is denied and both lines survive; a control arm
  with the guard pointed elsewhere shows the loss return. The handoff act shows
  both honest outcomes of a rewind — clean when the handing-off session has
  stopped writing, a bounded `conflict` (never a clobber) when it is still writing.
  Offline, deterministic, no keys: `python -m examples.session_handoff.main`.

- **The protocol corpus asserts every coordinator route (#193).** Fixtures now
  make each `/session/*` route, the five `/workspace/*` routes,
  `/admin/prepare-for-migration`, `/hooks/post-edit-cas` and `/policy/untrack`
  the request under test, so a client in another language can check the shapes
  a status code does not tell it. Among them: a refused `/session/read` is HTTP
  200, a restore registration whose commit is held is `ok: true` with `status:
  refused`, `/session/heartbeat` carries no `coordinator_epoch`, and the #191
  registration refusals (`not_a_checkpoint_member`, `fingerprint_mismatch`,
  `not_the_receiver`, `already_registered`) and the same controller's
  idempotent retry. Rows for a session that has claimed a caller principal
  pin `/workspace/checkpoint` and `/workspace/restore/register`: without the
  `Coherence-Caller-Principal` header the request is refused 400
  `caller_principal_absent`; with it the request succeeds as for an unbound
  session. The session, workspace and admin rows run on the Python
  coordinator only, which is the only one that serves those routes; the
  post-edit-cas and untrack rows run on both. A new check fails when a route is
  registered that no fixture running on Python asserts (a Node-only 404 row
  does not count). The harness now scrubs `session_token` and
  `coordinator_epoch` by name to `<MINTED>` when the value is a non-empty
  string (a null, empty or non-string value is compared literally, so a
  response that minted nothing fails), so fixtures no longer opt out of them
  one by one, and a `preserve_identity` declaration is checked at every
  occurrence of a repeated key rather than only the last.

- **`CoherentVolume.incarnation`, `.agent_id` and `.root`: read-only accessors
  for the attempt identity and the resolved root.** Since `session_id` became
  stable for the volume's lifetime, the coordinator keys a volume's grants on
  the session folded with a per-attempt incarnation, which was readable only as
  the private `_incarnation`; the resolved root only as `_root`. `incarnation`
  is the value the next request carries in its `agent_id` field; `agent_id` is
  `str(session_to_agent_id(session_id, incarnation))`, the exact string `/status`
  reports in `sessions[].agent_id` for this volume's rows; `root` is the path
  resolved at construction. `incarnation` and `agent_id` change when an attempt
  starts (`reacquire()`, `write_cas_at`, `atomic_publish`, a `write_cas` retry or
  its rotation off its own `write()` grant, a forked child) and are stable in
  between; `root` never changes. The private attributes are unchanged
  ([#262](https://github.com/Cohexa-ai/agent-coherence/issues/262)).

- **`/status` reports the store format, as `registry_schema_version`.** Every
  view of the Python coordinator's `/status` now carries
  `registry_schema_version`, the schema version of the workspace's
  `.coherence/state.db` (currently `10`). That includes `?detail=metrics` and a
  degraded answer. `coordinator_version` could not tell you this: between
  releases one version string covers several schema steps, and an older release
  refuses a store at a newer schema (v0.14.0 and v0.14.1 write schema 7). The
  field names no session or path. It counts the Python coordinator's own schema
  steps, and only the Python coordinator sends it. The Claude Code plugin's
  Node coordinator does not; the `schema_version` that coordinator sends counts
  a different set of steps and is not comparable. The key will stay; its value
  rises with each schema step
  ([#294](https://github.com/Cohexa-ai/agent-coherence/issues/294)).

- **`agent-coherence-status` shows the store format in its header.** The
  table's `Coordinator:` line and the `--detail metrics` summary line now end
  with `schema=N`, the coordinator's `registry_schema_version`, for example
  `backend=python version=0.15.0.dev0 schema=10`. Against a coordinator that
  does not send the field, such as an older release or the Claude Code
  plugin's Node coordinator, both lines are unchanged
  ([#294](https://github.com/Cohexa-ai/agent-coherence/issues/294)).

- **`swg_status` forwards the store format.** The MCP server's `swg_status`
  answer now carries `registry_schema_version`, forwarded from the
  coordinator's `/status` the way the two caller-principal counters are:
  `null`, never a guess, when the coordinator is unreachable (`coordinator`
  reads `unknown`) or its answer carries no such field. The Node coordinator's
  `schema_version` is never read in its place. The text result is unchanged
  ([#294](https://github.com/Cohexa-ai/agent-coherence/issues/294)).

### Changed

- **The `dev` extra adds `pytest-xdist` and `pytest-split`.** CI is moving
  the test suite onto several workers and several jobs. To run it the same way
  locally, run `pytest -n 4 --test-lane parallel`, then
  `pytest --test-lane serial`; the second lane holds the tests marked `serial`,
  which start real processes that race each other. Plain `pytest` is unchanged.

- **A coordinator stops in about 50 ms instead of half a second.** The accept
  loop checked for a stop request every 0.5 s, the standard library's default,
  and every request restarted that wait, so a stop right after a request (an
  idle shutdown, `stop_coordinator`, a migration hand-off) took about half a
  second. The loop now checks every 50 ms.

- **`dev` now reports version `0.15.0.dev0`, not `0.14.1` (#263).**
  `ccs.__version__`, and with it `/status`'s `coordinator_version` and the
  package metadata, still read `0.14.1` on `dev`, although the registry schema
  has moved from 7 to 10 since that release and 0.14.1 refuses a store this
  coordinator has migrated. A client that pins the coordinator by
  `coordinator_version` could not tell a `dev` coordinator from the release it
  was verified against. It now sees a pre-release version that matches no
  release pin. The release sets the final `0.15.0`.

- **`agent-coherence-status` asks for the operator view only when given
  `--detail full`.** With no `--detail` it used to request
  `/status?detail=full` with the `Coherence-Local-Operator: true` header, and
  it sent that header for every tier. The command often runs inside an agent's
  shell tool, where its output lands in the transcript, and the Claude Code
  plugin runs it under the same name when it finds no Node CLI of its own, so
  the plugin's status command printed every session's name (which embeds the
  raw session id) and the absolute workspace root into the transcript on that
  path, while the plugin's Node CLI printed the default view. With no
  `--detail` the command now sends `GET /status` with no opt-in header, as the
  Node CLI does, and the header goes only with `--detail full`. Operators who
  want the session names, the absolute root, the policy's pattern lists, the
  `reclaimed` map, writer attribution or a handoff record's age now pass
  `--detail full`. `--show-policy` lists the user-added patterns, which only
  the operator view carries, so below it every pattern read as observed and the
  list said "none"; it now needs `--detail full` and otherwise exits 2 with a
  usage error that says so. The process id is still reported at the default and
  `full` tiers, and the `metrics` tier still carries none.

- **A Claude Code giver's edit no longer lands (#185).** As the giver's fence
  was first built, its `pre-edit` answer carried the typed `handed_off` reason
  and no deny, so a Claude Code session that had handed a path off could still
  edit it: its Edit or Write landed on disk, and only the grant and the commit
  were refused. `pre-edit` now adds the deny envelope described under Added,
  and the giver's refused `post-edit` commit a context-only `PostToolUse`
  envelope, beside the unchanged top-level fields; `post-edit-cas` and the
  snapshot-session and restore routes answer as before. A strict-mode deny on `pre-read` or
  `pre-edit`, which carried the `handoff` key beside it while the path had a
  record, now carries no key and keeps its bytes.

- **A release that is not a clean success now answers per grant (#185).** A
  `session-stop` that left a grant held answered `ok: true` and only logged
  the failure, so a client dropping its record on that answer forgot a grant
  the coordinator still held. It now answers `ok: false` with
  `released_artifacts` and a `grants` list naming each grant, in no guaranteed
  order (match entries by `path`), as released (`"held": false, "cause": "release"`) or still held
  (`"held": true` with its `reason`). A failed-edit `post-edit` whose release
  is refused adds the same `grants` list to its existing `ok: false` answer. A
  failed-edit report from the giver of a live handoff answers `ok: false` with
  `reason: "handed_off"` and the grant reported handed to the successor, and
  changes nothing: it neither releases nor withdraws. A clean release answers
  exactly as before. The Node coordinator's answers are unchanged.
  `CoherentVolume`, which releases a write grant an earlier attempt left held
  when it starts a fresh one, now forgets only the paths such an answer
  reports released, and releases the rest again at its next fresh attempt.

- **`CoherentVolume.write_cas()` and `write_cas_at()` return a
  `CasCommitResult` (#185).** They returned `None`; they now return the
  `version` the win committed and, as `handoff`, what the win did to a live
  handoff of the path (`completed` or `overtaken`), or `None`. Code that
  ignores the return value is unaffected.

- **Upgrade clients together with the coordinator (#185).** A
  `CoherentVolume` from an earlier release can still be a handoff's giver
  when another client sends the transfer in its name. Against this
  coordinator it writes nothing on either route, but on the compare-and-swap
  route it raises a plain `CoherenceError`, which an older MCP server reports
  as `internal_error`, and on the pre-edit route its ordinary `StaleView`,
  which an older MCP server reports as `stale_view`, retryable, with
  `recover: reacquire`. A reacquire does not clear the fence, so an older MCP
  giver can loop until its client is upgraded.

- **`session-stop` refuses a malformed subagent id with HTTP `400` (#185).** A
  present but malformed `agent_id` answered `{"ok": true, "released_artifacts":
  []}`, which reads as a release that found nothing to release. It is now
  `400 {"error": "agent_id must be 1-64 chars of [A-Za-z0-9_-]"}`, before the
  caller-principal check. The Node coordinator still answers the empty
  success.

- **Registry schema version 9 (forward-only).** Transfer records get their own
  table. As with earlier steps, the migration runs on first open, from version
  8 or any earlier version, and there is no down step: once a workspace's
  `state.db` is at version 9, an older release refuses it.

- **A restore registration is checked against its checkpoint, and the first
  controller to register a checkpoint claims it (#191).** `POST
  /workspace/restore/register` (and `register_workspace_restore` in-process)
  used `checkpoint_id` only to prove the manifest existed: a write-set naming
  paths the checkpoint does not describe, or a member at a fingerprint the
  caller chose, committed forward with peer invalidations, and a second
  controller registering the same checkpoint got a success-shaped
  `empty_write_set`. Now each refusal is typed, lands before anything is
  resolved or minted, and changes nothing: `not_a_checkpoint_member` and
  `fingerprint_mismatch` (with the offending `member_paths`),
  `not_the_receiver`, and `already_registered`, which names no one. A retry by
  the controller that registered stays idempotent and answers
  `retry_of_own_registration: true`. A checkpoint can name a **receiver** — the
  only controller allowed to register it — through
  `WorkspaceVersioner.checkpoint(name, receiver=...)` or `receiver_session_id`
  on `POST /workspace/checkpoint`; without one any controller may, as before.
  The owner stays provenance and is never compared (the `create_checkpoint`
  error that said the restore path owner-validates against it now says so).
  `WorkspaceVersioner.restore` refuses a checkpoint bound to another receiver
  or registered by another owner with `CheckpointRegistrationRefused` before it
  writes anything, and the CLI exits `2` on it; a restore with nothing to
  register still makes one `register_workspace_restore` call with an empty
  write-set, so it claims the checkpoint too. `POST /workspace/restore/status`
  and `POST /workspace/restore/member` (and the matching service methods, given
  a `controller`) refuse an excluded session with the same `not_the_receiver` /
  `already_registered` reasons, so no other session can conclude a checkpoint
  or record its members ahead of its receiver. The registry's
  `claim_checkpoint_registration` returns `(holder, newly_claimed)`, and
  `retry_of_own_registration` is derived from it, so a concurrent retry by the
  same controller is reported as a retry. The claim is never released: a
  controller that claims a checkpoint and stops leaves it registrable by no one
  else, so resume with the same controller or take a new checkpoint (which
  captures the workspace as it is now). `GET /workspace/checkpoints`
  shows `receiver` and `registered_by` when they are set; each of the new keys,
  `retry_of_own_registration` included, is present only when it carries a
  value, so an existing client's answers are unchanged. A client that
  registered a write-set outside the manifest, or a fingerprint other than the
  captured one, now gets `ok: false`. See the guide's
  [Who may restore a checkpoint](docs/guide.md#who-may-restore-a-checkpoint-and-what-its-registration-accepts).

- **Registry schema version 10 (forward-only).** `workspace_checkpoints` gains
  two nullable columns, `receiver` and `registered_by`, for #191. Existing
  checkpoints migrate with neither set — no receiver, not yet registered — so
  the first registration after the upgrade claims them. The migration runs on
  first open, from version 9 (the transfer records) or any earlier version, and
  there is no down step: once a workspace's `state.db` (or the CLI's
  `workspace.db`) is at version 10, an older release refuses it. The v8→v9 step
  now stamps its own literal version.

- **Requests naming a session that has claimed a principal must present it on
  the routes that can change another writer's work.** `pre-edit`,
  `session-stop`, `post-edit`, `post-edit-cas`, `effect-fence` and the four
  `/workspace/checkpoint` and `/workspace/restore/*` routes answer HTTP `400`
  with a `reason` of `caller_principal_absent` or `caller_principal_foreign`
  when the named session is bound and the header is missing or wrong; a refused
  request changes nothing. Every other route refuses a principal that is not the
  one bound to the named session. A request naming a session that never claimed
  one is admitted exactly as before, so clients that predate this keep working.
  `/status` counts admissions without a principal as
  `caller_principal_absent_total` and refusals as
  `caller_principal_refused_total`. A registry error while the principal is
  being checked is answered exactly as a failure inside that route's handler
  is — HTTP `200` with the route's own error shape, never a `500` — so a client
  never reads it as an absent coordinator. On `pre-read`, either
  coordinator-side error now fails a strict `CoherentVolume` read closed and
  degrades a degrade-mode one (a warning, `is_degraded`), as an unanswered
  request does; before, the read went through with its bytes as though it
  were registered, when the gate's error had registered nothing, so a peer's
  later commit invalidated nothing. The substrate session now treats that
  answer as unconfirmed as well: a read raises, a commit raises before it
  touches the substrate, and a commit whose bump, or whose converged hash
  check, is answered that way after its write landed raises
  `CommitUnconfirmed` instead of a definite rejection or a completion. Before, a commit took the
  answer as a clean pre-read at version 0, so its substrate write landed and
  the bump was refused as a `CasVersionConflict` that says no write landed.
  The Node coordinator enforces none of this.

- **Registry schema version 8 (forward-only).** Principals get their own table,
  which the grant sweep, the session-liveness sweep, the session cap and
  session release never touch, so a principal outlives all three. As with
  earlier steps, the migration runs on first open and there is no down step:
  once a workspace's `state.db` is at version 8, an older release refuses it.
  The v6→v7 step now stamps its own literal version, so a database migrating
  from any earlier version lands each step at its correct stamp.

- **A `CoherentVolume`'s `session_id` is now stable for its lifetime.** The
  fresh identity each attempt needs — it is what clears a stale view — is now
  carried as the request's `agent_id` under the same session, instead of
  replacing the session. A forked child still gets a session of its own. Code
  that compared `session_id` before and after `reacquire()` will now see it
  unchanged. This needs a coordinator that reads `agent_id`: this package's from
  0.13.0, or the Claude Code plugin's from 0.3.0. Against an older one every
  attempt lands on the same coordinator entry, so a volume a peer invalidated
  stays refused — nothing is overwritten, but `reacquire()` no longer clears the
  refusal and `write_cas` gives up with `ViewWedged`. A `session-stop` that names
  only the volume's `session_id` now releases nothing: each attempt holds its
  write grants under its own `agent_id`, and the volume releases them itself.

- **`/status` no longer publishes a raw session identifier below the operator
  tier.** Each session row already carried `agent_id` — a uuid5 of the session
  id, non-reversible by construction — beside `agent_name`, which rendered the
  raw identifier verbatim. `agent_name` is now `null` below the full-detail
  tier, where an operator still sees it. `agent_id` and the per-artifact
  states are unchanged at every tier, so anything reading those is
  unaffected. The `--detail` help text no longer claims the process id is
  redacted at the minimal tier; it is emitted at every tier, deliberately.

- **A coordinator redirect is refused without naming where it pointed.** No
  client follows a 3xx answer from the coordinator, and the error used to quote
  the redirect's `Location`. A redirector that echoes what it was sent could put
  a caller principal or claim nonce into that text, so `RedirectRefused` now
  names only the status: its message reads `redirect (302) to '(withheld)'` and
  its `location` is always `(withheld)`, on every request.

- **A hook response names a peer by agent id, and a denial no longer reports a
  write that did not happen.** Two corrections on the same surface. The
  preemption notice, and the last-writer field on every stale response and
  strict deny, carried a peer's raw session id — reversed back out of the
  agent id by a helper that now no longer exists. They carry the agent id
  itself. The last-writer field keeps its name, but the `notices[]` entries
  that `POST /hooks/session-stop` returns rename their keys rather than alias
  them: `preempter_session_id` and `preempter_session_short` are now
  `preempter_agent_id` and `preempter_agent_short`, so a consumer that reads
  the old keys finds them absent. Separately, a denial issued when a peer
  merely took the grant
  claimed the artifact "was updated by" that peer, naming a timestamp for a
  write that never occurred; losing a grant and losing a race to a commit are
  now distinct messages. The grant-change text states only what the summary
  supports, and says nothing about worktree content: the flag such a claim
  would rest on is false on three different states — no hash sent, no hash
  recorded, or two hashes compared and equal — and only the third is a match.

- **BEHAVIOR CHANGE — `gate()` now refuses a volume that cannot report the
  grant state of its last read.** The fence reads two flags a volume sets on
  every read: whether the coordinator refused it, and whether it was served
  without a standing grant. Those were read through a defaulting accessor, so
  a volume that did not set them was treated as reporting "nothing was wrong".
  That did not degrade the fence, it removed a leg — the one that catches a
  peer taking a write claim, which moves neither the version nor the ownership
  generation and is invisible to the pair. Such a volume is now refused, and a
  half-equipped one reporting only one flag is refused too. The refusal raises
  inside the coherence error hierarchy rather than as an `AttributeError`, so
  a caller that already catches a hold keeps catching it instead of crashing;
  it is deliberately not a stale-view error, because re-reading cannot supply
  a flag a volume never declares. `CoherentVolume` declares both, so no
  shipped caller is affected — only a hand-rolled stand-in would be.

- **The coordinator's fence now HOLDS an effect against an artifact whose
  content it has never recorded.** No surface that exists today starts
  behaving differently: this case was never held anywhere, and the in-process
  `gate()` and the MCP `swg_gate` still cannot see it. What is new is that a
  caller fencing through the HTTP route gets a hold where every other surface
  proceeds. A coordinator can hold a
  version for an artifact whose content it has never recorded: a first
  observation that carried no caller hash, or a row seeded with a placeholder
  digest. Until now that state did not hold anything. The generation demotion
  that catches a decision derived from superseded bytes compares two recorded
  hashes and needs a real one on both sides, so where there was no claim it
  never fired, the comparands re-validated clean, and the effect fired against
  a value nothing backs. The coordinator's fence now refuses that case under
  its own reason, **`content_claim_absent`** — the eighth member of the
  published hold vocabulary.
  Its recovery is deliberately not the one it used to share: re-read the
  artifact through a coordinated read, which records a claim, and re-ask. It is
  not an operator's problem, and splitting it out is what stops it arriving as
  `generation_unconfirmed` — whose surviving advice *is* "check the daemon and
  restart it".
  Who sees the change: anything that fences an effect through the coordinator,
  including a hand-rolled check built on `/hooks/pre-read` responses, which
  cannot tell "the claim matches" from "there is no claim" and therefore
  proceeds today. The in-process `gate()` and the MCP `swg_gate` are
  *unchanged* — they read a hash comparison rather than the coordinator's
  record, so they cannot see this leg at all; that limit is now stated in the
  guide instead of being implied. Expect holds where a no-claim artifact
  previously let an effect through. That is the fix, not a regression.

### Fixed

- **`CoherentVolume.write_cas` no longer loses a concurrent update on a path's
  first read (#322).** The Python coordinator answers the first `pre-read` of a
  path in four separate registry steps: look the path up, register it, grant
  the reader SHARED, and read the version it reports. Other requests run
  between those steps. If a peer registered the path, read it and won a
  `post-edit-cas` in between, the reader was answered `fresh` at the peer's
  new version, paired with bytes it had read before that commit, and no
  content-hash check ran. `write_cas` uses that version as its comparand, so
  it derived its update from the old bytes, won the CAS, and overwrote the
  peer's update with no exception raised. Several writers making their first
  read of the same path at once, under load, could hit this. The coordinator
  now grants SHARED before it reads the version, and answers `fresh` only
  while the registry still records the hash the reader sent. Otherwise the
  read is classified as a read of an already-tracked path: under strict mode
  it is denied, and `write_cas` re-reads and retries from the current bytes.
  A peer commit that lands after the grant invalidates the reader. The Claude
  Code plugin's Node coordinator answers a first read without interleaving
  other requests and reports no version on it, so it was not affected.

- **Tracking or untracking a glob such as `*.md` no longer empties the policy
  file (#284).** `POST /policy/track` and `/policy/untrack` (the track and
  untrack commands) wrote each entry as a plain YAML line. An entry the path
  check admits but YAML reads as something else stopped the whole file
  parsing: an alias (`*.md`, `**`), a flow collection (`[abc].md`,
  `{a,b}.md`), or a tag, directive, block-scalar or quote indicator. The
  coordinator then loaded the file as no entries, while the request answered
  `ok` with the entry `added`. Other entries loaded as a different string
  (`a #b` as `a`, `&x data/**` as `data/**`), as a non-string (`yes`, `010`,
  `2026-10-12`), or as two entries (a path holding a NEL or line separator).
  Without strict mode, the live policy dropped every user-added tracked entry
  at once, and an untrack dropped every ignore. With strict mode, the loss came
  at the next coordinator start: a strict path whose tracked entry was in the
  file left strict mode and took the untracked fast path, where a stale CAS
  overwrote a newer version with nothing raised, while `/status` still counted
  the strict pattern (#261). Each repeat appended the entry again and answered
  `added` again, until the 64 KiB cap refused every track and untrack.
  Entries are now written as double-quoted YAML strings, which load back
  exactly as sent. The routes answer 400, naming the file and writing nothing,
  when the file does not load as a list, or when an appended line would stop
  it loading as its entries plus the new one (a `[ ... ]` list, an indented
  list, a `...` end marker, a lone `~`), and when the file cannot be read,
  which used to answer 500. The file is replaced through a temp file, so a
  failed write leaves it whole; a policy file kept as a symlink becomes a
  regular file. This matches the Claude Code
  plugin's Node coordinator, and the protocol corpus pins the refusal text and
  the idempotent repeat on both backends. Every release from 0.8.0a1 through
  0.14.1 wrote entries this way; a file one of them broke is now refused with
  a rewrite hint instead of appended to. See the guide's
  [Status, track and untrack commands](docs/guide.md#status-track-and-untrack-commands)
  section.

- **The Python coordinator reports a policy file that loads as no entries
  (#284).** A `.coherence/tracked.yaml`, `ignored.yaml` or `strict_mode.yaml`
  that is not valid YAML, not a list or not readable used to be visible only
  as a log warning, which a detached coordinator discards, so `/status` read
  as a healthy workspace with no user patterns. Each such file now counts in
  `policy_summary.rejected_pattern_count`, named by its `.coherence/` path, and
  `agent-coherence-status` adds `, N rejected` to its Policy line when there
  are any. The Claude Code plugin's Node coordinator does not count such a
  file yet. Policy files are decoded the same way whatever the locale. A file
  whose bytes are not UTF-8, or that holds an impossible date such as
  `2026-13-45`, a core tag on a value it cannot take such as `!!bool x`, or
  very deep nesting, counts as a file that does not load. Such a file used to
  raise out of the policy load, so the coordinator could not start.

- **The release workflow refuses a development version and publishes
  pre-releases as pre-releases (#295).** A `v*` tag naming a development
  version (`.devN`, which `dev` now reports) used to pass the release
  workflow's tag check. Once approved, it would have gone to PyPI and become a
  normal GitHub release, and the MCP Registry entry would have moved to it.
  The check now fails such a tag before anything is built. An alpha, beta or
  release candidate (`aN`, `bN`, `rcN`) still goes to PyPI, where pip installs
  it only with `--pre` or an exact pin. Its GitHub release is now marked as a
  pre-release, and the MCP Registry is left on the last final release. The
  registry workflow now publishes the tag that started the release run, not
  whichever release GitHub lists as latest. It acts only on a release run
  started by a tag push in this repository, so a run from a fork cannot choose
  the tag. It also reads the tag's name, so a release left marked final by an
  older commit's workflow or by hand still stays off the registry: a
  development version fails the job, and any name but a plain final version is
  skipped.

- **Opening a store the Node coordinator created no longer points you at a
  switch that does not exist.** The `CrossRuntimeSchemaError` raised for a
  Node-ledger `state.db` said to "switch the store to this backend" with
  `agent-coherence-coordinator --prepare-for-migration`, "the supported
  backend-switch path, which preserves the live coordination state". That
  command converts nothing. Run against a live Node coordinator it gets HTTP
  404 and exits 2, because the Node coordinator does not serve
  `/admin/prepare-for-migration`. Run with none running, it exits 0 without
  touching the store, and this coordinator refuses the store exactly as
  before. The message now says no tool converts a store between backends,
  that `--prepare-for-migration` only drains and stops a running Python
  coordinator, and that `coherence.coordinator_backend = "node"` keeps the
  runtime that owns the store. It still never advises deleting the file. The
  Node coordinator's matching message for a Python-created store is
  corrected in the plugin (Cohexa-ai/agent-coherence-plugin#188).

- **`/status` below the operator tier no longer publishes the absolute
  workspace root.** The default view reported `coordinator_root` as `.`, but
  its `policy_summary` carried a `coordinator_root` of its own holding the
  absolute path, so `/status` and `?detail=minimal` still put `$HOME` and the
  directory layout on the wire. `policy_summary.coordinator_root` is now `.`
  as well below the operator tier, and `?detail=full` still reports the
  absolute path in both places. Nothing reads the nested key from the default
  view. The protocol corpus now pins `policy_summary` at the default tier on
  both backends instead of ignoring it, which showed the Claude Code plugin's
  Node coordinator publishing the same absolute root; the plugin fixes it in
  its own release.

- **A grant the coordinator reclaims can no longer look like an ordinary
  release.** The sweep took the grant away in one write and recorded why in a
  second. If that second write failed (another process holding the database
  past its busy timeout, any SQLite error, or the process dying between the
  two), the holder was left without its grant and without the record: `GET
  /status?detail=full` showed no `reclaimed` entry, the holder's late commit
  error carried no `reclaimed_by`, the reclaim went uncounted and unlogged,
  and the next sweep, finding nothing left to reclaim, never repaired it. The
  reclaim is now recorded in the same write that takes the grant away, so the
  two land together or not at all.

- **`GET /status` and the Grep hook no longer wait as long as the registry is
  busy (#238).** Both read the registry on the request thread, outside the
  handler's 4-second watchdog. While another request held the registry lock,
  `/status` waited as long as the lock was held, and a Grep hook could run past
  its client's timeout and hand the model an empty answer. A `CoherentVolume`
  attaching in that window could not read the operator view and failed closed
  with its globs unconfirmed. Now:
  - `/status`, in the default and operator views, waits for the registry lock
    until the 4-second handler budget runs out or until only 4 seconds are
    left of the 6-second timeout this package's clients use
    (`agent-coherence-status`, `CoherentVolume`, MCP `swg_status`),
    whichever comes first: about 2 seconds. A client that waits less can give
    up on a lock won at the end of that wait before its answer arrives. Past
    that it answers `200` with every key that view normally carries,
    `policy_summary` and, in the operator view, the sweep thresholds included,
    with `tracked_artifacts` and `sessions` set to `null` and
    `"degraded": true` added. `degraded` never appears in a normal answer.
    The timeout is counted in `watchdog_timeouts_total`, which the same answer
    reports, and logged at WARNING; nothing is left running behind it. Any
    other failure to read the registry still answers `500`, and the metrics
    view, which never reads the registry, is unchanged.
  - `POST /hooks/pre-grep` bounds its registry lookup by the same request
    deadline, shared with the rest of the hook's work, and when the lookup
    times out answers the "could not verify this file's freshness" advisory a
    timed-out read hook already gives.
  - `agent-coherence-status` exits `2` on a degraded answer. The table prints
    one line on standard error naming registry contention, and `--json`
    prints the body unchanged. MCP `swg_status` reports `per_path` as `null`
    rather than `{}` and says `per_path=unavailable` in its text result,
    `swg_read`'s handoff fallback reports `handoff_unknown`, and a volume
    attaching meanwhile still checks its globs, from the `policy_summary` the
    degraded answer carries.
  - `abort_guard` on both registries takes a keyword-only `deadline` that
    bounds the wait for the registry lock; past it the guard raises the new
    `RegistryLockTimeout` (in `ccs.core.exceptions`) having run nothing.
    Without a deadline it waits as before.

  **Wire change:** a `200` `/status` answer can now carry
  `tracked_artifacts: null` and `sessions: null`. A null list means "cannot
  tell", never "nothing tracked": check for `degraded` or a null list before
  reading the lists, and back off before polling again. MCP `swg_status`'s
  `per_path` is `null` on such an answer. See the guide's
  [When the registry is busy](docs/guide.md#when-the-registry-is-busy).

- **The status, track, untrack and handoff commands no longer print raw
  control characters or exit `1` with a traceback (#245).** These Python
  console scripts printed strings from the coordinator's answers as sent, so
  an answer carrying an escape sequence or a bidi control could drive or
  reorder the terminal, and one carrying a lone surrogate crashed the print.
  An error body that was not a JSON object, a refused redirect or a TLS
  failure could end in a traceback and exit `1`, which these commands document
  as "not in a git repository". Now:
  - every coordinator-provided string they print (paths, session names,
    states, reasons, counter values, error text) has each non-printable
    character written as Python's `repr` writes it, without the quotes:
    `\x1b`, `\n`, `\u202e`. Printable text, the ASCII space included, prints
    unchanged, so ordinary output is byte-identical; other spaces and joiners
    (a no-break space, U+3000, a zero-width joiner) print escaped. A path the
    coordinator rejected or refused prints in quoted `repr` form, as the
    commands' own rejections already did.
  - each command exits `2` with one line on standard error, never `1` with a
    traceback, on an error body that is not a JSON object, a refused redirect,
    a TLS verification or configuration failure, a `200` body that is not a
    JSON object, or an answer whose fields have the wrong types. An HTTP error
    reads `HTTP <code>: <error>`, or `HTTP <code>` when the body carries no
    `error` text.
  - a `2xx` answer with no body now counts as one that is not JSON. Neither
    coordinator sends one. Track and untrack exit `2` with one line instead of
    printing nothing and exiting `0`, and the handoff commands report a
    failure instead of a refusal the coordinator never sent. The rest of the
    library reads it the same way, as an unanswered request: a strict
    `CoherentVolume` raises before it writes, a degrade-mode one warns, the
    substrate session's read raises, and MCP `swg_status` reports the
    coordinator as `unknown`. The hook client still answers `{}`.
  - exit `1` still means not in a git repository (for track and untrack, also
    every path rejected by local validation; for the handoff commands, a
    usage error), and untrack's `3` is still the strict-mode refusal. A
    refusal that does not name each refused path with its strict patterns
    exits `2` instead, as the HTTP error it is, with the coordinator's error
    text.

  The Claude Code plugin's own `agent-coherence-status`, `-track` and
  `-untrack`, which run instead where they come first on the Bash tool's
  `PATH`, are separate programs and are not changed here. See the guide's
  [Status, track and untrack commands](docs/guide.md#status-track-and-untrack-commands).

- **Strict mode no longer lets a session write a file it was just refused a
  read of.** A strict-mode deny of a Bash or Grep read re-grants the session's
  SHARED read so that the retry the deny invites can run, and records no
  observation, because the denied command never ran. The strict `pre-edit`
  check looked only for an INVALID session, so that re-granted read also
  admitted the session's next edit: a whole-file write from the copy it read
  before a peer's commit then overwrote the commit, with nothing denied after
  the shell read (#275). `pre-edit` on a strict path now also denies a SHARED
  holder whose last observed version is older than the artifact's current one,
  and the deny names that version; re-running the Bash command, or a `Read`,
  records the current version and lifts it (after a Grep deny only a `Read`
  does, because a Grep lists files rather than showing them). As everywhere
  else, a read counts whole: a `head` or a line-limited `Read` is credited as
  reading the current version. A session with no recorded observation is
  still admitted like a first-time editor. Both coordinator backends; pinned by
  strict-mode corpus fixtures 17, 18 and 19.

- **A `CoherentVolume` whose managed globs the coordinator does not enforce now
  fails closed instead of running unguarded.** An attaching volume adds no
  globs to a running coordinator's policy, so a volume that attached later with
  different globs was not enforced; its attach check read only how *many* strict patterns the
  coordinator had, which the spawner's globs satisfied, and its own paths were
  untracked. Every hook then answered them as if enforced: `read_with_version`
  reported version 0, `write_cas` accepted any `expected_version`, and a stale
  write landed with nothing raised and `is_degraded` still False (#190). The
  coordinator now publishes its pattern lists (`tracked_patterns`,
  `user_added_patterns`, `ignored_patterns`, `strict_mode_patterns`) in the
  operator view of `/status`, next to the counts it already reports at every
  tier, and at attach the volume checks each glob it declared by the
  coordinator's own rule: enforced when it is in the strict set and the tracked
  set and not in the ignored set. A glob the coordinator does not enforce fails
  the volume closed, naming it; a coordinator that publishes no sets, an older
  one or the Node coordinator, fails it closed as "cannot be confirmed" rather
  than being read as enforced. `CoherentVolume.managed_glob_enforcement()`
  returns that three-way answer. The comparison is literal and taken once, at
  attach; the coordinator keeps the answer true for its lifetime (#261, below).
  Volumes declaring the coordinator's own globs are unaffected.

- **A strict path stays enforced for the coordinator's lifetime (#261).** After
  a `CoherentVolume` attached confirmed, `POST /policy/untrack` of a managed
  path or glob reloaded the policy and put the path on the untracked fast path:
  a read reported version 0, `post-edit-cas` accepted any `expected_version`,
  and a peer's `write_cas_at(expected_version=0)` overwrote a newer write with
  nothing raised. An `ignored.yaml` that covered a strict glob under a broader
  pattern (`**`) did the same from spawn. Now:
  - `POST /policy/untrack` (and `agent-coherence-untrack`) refuses an entry that
    covers a path the live policy holds in strict mode: HTTP 409
    `{"ok": false, "reason": "untrack_strict_path", "refused": [{"path",
    "strict_patterns"}], "rejected": [...], "error": <text>}`, and the whole
    request writes nothing. Overlap is decided on the glob languages, so a
    literal path, the strict glob itself, and a broader or differently spelled
    glob are all caught; where the decision is approximate (a character class
    too wide to enumerate cheaply, or a glob whose overlap search runs out of
    its fixed step budget, decided per strict pattern) it errs toward refusing.
    One request's entries share one step budget, so a request of many costly
    entries is refused rather than held past the CLI's timeout. The CLI exits
    3 on it. **Changed behaviour of a shipped verb:** to untrack a strict path,
    remove its entry from `.coherence/strict_mode.yaml` and restart the
    coordinator.
  - Strict wins over ignore in `TrackedArtifactPolicy.is_tracked`: an ignored
    pattern no longer untracks a path that is tracked and matches a strict
    pattern (previously ignore won, and a strict path in `ignored.yaml` was
    neither tracked nor strict). The spawn-time load logs each overridden
    ignore entry; hot reloads do not recompute it. Non-strict paths are unchanged: ignore still wins there.
  - The hot reload behind `/policy/track` and `/policy/untrack`
    (`TrackedArtifactPolicy.reloaded()`) keeps every strict and user-added
    pattern the live policy carries while strict patterns are live, so a
    hand-edited YAML followed by a track cannot end enforcement mid-run.
    Without strict patterns the reload reads the files verbatim, as before.
  - The Node coordinator's `/policy/untrack` and policy evaluator are not
    changed here; the new corpus fixtures
    (`strict_mode/15-policy-untrack-of-a-strict-path-is-refused` and
    `strict_mode/16-pre-edit-strict-path-under-an-ignore-pattern-stays-strict`)
    are scoped to the Python coordinator and are the parity targets for the
    plugin follow-up.

- **A `**` pattern with many `*` runs no longer stalls every hook.** The
  matcher compiled each `**` pattern to a regex that backtracks into every
  `*` run, so a failing match cost up to the path's length to the power of
  its runs. An accepted entry such as `'**' * 12 + 'Z'` in `ignored.yaml` or
  `tracked.yaml` made every `is_tracked` call, on every hook, take seconds. A
  `**` pattern with more than two runs is now matched by stepping through its
  pattern one path character at a time: linear in the path, with the same
  results.

- **A Bash or Grep command denied in strict mode no longer counts as a read.**
  When `pre-bash` or `pre-grep` finds a stale tracked file, it re-grants the
  session SHARED. It does this in strict mode too: the deny fires once, and a
  retry goes through. That grant also recorded the file's current version as
  the one the session had last seen, even though a denied command never runs.
  After a compaction, the re-grounding stale flag then stayed silent for a file
  the session had never read at its current version. The same false baseline
  would have made the grant-change denial described above tell a session that
  nothing had been written since "the version you last saw", a version it had
  been refused. The observation is now recorded only when the
  command runs. That holds for every file the command named, including
  warn-only ones in a denied command, and for a first-seen file registered by
  a denied command. The grant itself is unchanged. An allowed command still
  records the read, because it does read the current bytes. So does the retry
  the deny invites: a session that already holds the grant and reads the file
  again, through a retried Bash command or a Read, now has the current version
  recorded as seen. Without that, a strict session that recovered this way
  kept its baseline from before the deny, or none at all on a first touch, so
  a later grant handover was reported as a write it had already read and a
  first-touch file lost its post-compaction stale flag. A Grep is not credited
  for a file the session already holds: it names every tracked file under its
  root, not what it showed, so the baseline stays behind until a Read. The
  Node coordinator changes identically, and the protocol corpus pins both
  directions on both backends.

- **A volume is no longer refused by the write grant its own `write()` left
  behind.** A successful `write()` leaves the volume holding the file's write
  grant after it returns, and every fresh attempt — `write_cas_at`,
  `atomic_publish`, `reacquire()` and each retry inside `write_cas` — starts as
  a new coordinator identity, so the grant the same volume had just taken
  counted as someone else's. A `write()` followed by `write_cas_at` at the new
  version was refused as `other_holder` with the two versions equal
  (`expected=2 current=2`); so was a CAS at the unchanged version after a
  `write()` that took the grant but never committed (`expected=1 current=1`);
  a `write_cas` after a `write()` and a `reacquire()` exhausted its retries;
  and a multi-file `atomic_publish` over a member the volume had just written
  was held as a conflict. Every retry started another fresh identity and met
  the same refusal. The first fresh attempt after a `write()` now releases
  that grant before it goes further, with one release request — reads and
  optimistic commits never trigger one, so they cost no extra round trip. A
  release that does not go through is kept and retried at the next attempt,
  never dropped: under `on_error="strict"` the call that needed it raises, and
  under `"degrade"` it warns and the commit is refused as `other_holder` until
  a later attempt releases it. A forked child releases nothing — the grants it
  inherited belong to the parent, which still holds them. A `write()` followed
  directly by `write_cas` on the same file used to be refused outright
  (`commit_cas_not_allowed`), because the loop's first attempt ran under the
  identity still holding the grant; it now starts from a fresh one in that case
  only. A `write_cas` of any other file makes no extra request on its first
  attempt and keeps the refusals a peer's commit left on the volume's other
  files; a retry starts a fresh attempt like `reacquire()`, which releases the
  grant and clears those refusals. This is the secondary report in #196; its main request, an acquire that can fail instead
  of displacing the holder, is not addressed here.

- **A `CoherentVolume` you drop is now garbage-collected, and a constructor that
  raises leaves nothing behind.** Each volume registered its own fork handler
  with `os.register_at_fork`, which cannot unregister and holds a strong
  reference to the handler it is given. So every volume a process ever built
  stayed alive until the process exited, and its handler ran in every forked
  child, re-minting the identity of a volume nothing used any more. The
  registration also came before the volume attached to its coordinator, so a
  construction that raised (strict mode against a coordinator the volume did
  not spawn, for example) still pinned the half-built instance. One
  process-wide handler now walks a weak set of live volumes, and a volume
  joins that set only after its constructor succeeds. What a forked child does
  to a live volume is unchanged: it re-mints the identity, drops the inherited
  coordinator endpoint, clears the per-path baselines, and re-attaches on the
  next read or write, never inside the fork handler. A volume whose reset
  fails in the child no longer stops the others: every live volume is reset,
  and the child still reports what failed: one failure exactly as before,
  several as one entry that names each of them. A forked child also no longer
  hangs, or refuses every operation as concurrent use, when another thread of
  the parent held one of a volume's locks or had an operation in flight at the
  moment of the fork: the child replaces those locks and drops that
  operation's claim instead of waiting on a thread that no longer exists. The
  coordinator lifecycle's spawn-or-join exhaustion counter gets the same
  treatment, since a re-attach in the child can reach its lock. Regression
  tests pin all of this. Two check that a dropped volume and a failed
  construction are collected. One keeps a failed construction alive across a
  real fork and checks that the child leaves it untouched: collection alone
  would not catch a weak registration made before attach and never withdrawn.
  One forks with two live volumes and checks the child resets both. Two check
  that a failing reset does not stop the next and that a clean pass raises
  nothing. Two fork while a second thread holds a lock: each of a volume's
  locks or its single-operation guard, in turn, checking the child can still
  use the volume; and the exhaustion counter's lock, checking the child can
  still count.

- **`CasRetriesExhausted` now says which refusal used up the retry budget.**
  Its message always read "every commit_cas attempt lost the race", even when
  no race happened: every attempt was refused `other_holder` because another
  agent had written the file with a plain `write()` and still held it, at an
  unchanged version. The exception now carries `last_conflict_reason`, the
  reason for the last refusal (keyword-only, `None` by default;
  `ConditionalPutRetriesExhausted` inherits it as `None`), and both
  `CoherentVolume.write_cas` and `AgentRuntime.write_cas` set it. The message
  names that reason and what it means for a retry; without a reason it reads
  exactly as before. The retry loop is unchanged: `other_holder` retries still
  do not wait. A `CoherentVolume` keeps a file it wrote until the coordinator
  takes it back (after 600 s without a coordinator call, or 1800 s of holding,
  by default) or its own next `write_cas` of that file or any `write_cas`
  retry, `write_cas_at`, `atomic_publish` or `reacquire()` releases it, while
  the whole retry budget takes tens of milliseconds, so a wait that fits in one
  call would only make the failure slower. The wire reason `cas_exhausted` and
  the MCP deny mapping are unchanged. The guide now lists the four reasons,
  what releases a held file, and the volume's `config` parameter that sets
  those timeouts.

- **A forked `CoherentVolume` whose first re-attach fails now retries it
  instead of running unenforced.** After `os.fork` the child drops the
  parent's coordinator connection and re-attaches on its next `read` or write.
  When that attempt failed — the coordinator mid-restart, its `server.pid` or
  `hook.secret` briefly missing — `on_error="strict"` raised from that one
  operation and never tried again. Every later `read`, `write` and
  `write_cas` then skipped the coordinator: the child's writes were neither
  recorded nor versioned there, peers holding the old bytes were never
  invalidated, and `is_degraded` stayed `False`. The adapter-local
  foreign-edit check (`on_stale_write="raise"`) still ran and `write_cas_at` /
  `atomic_publish` still refused without a coordinator, but an ordinary write
  landed with no error. A strict child now retries the re-attach on every
  such operation, failing closed, until it attaches.
  A second path had the same effect: a re-attach that reached a coordinator
  *not* enforcing strict mode for the managed paths raised once but kept its
  connection, so later operations ran through that coordinator unenforced.
  A failed strict re-attach now always leaves the child detached, whatever
  it raised and wherever, so the next `read` or write retries.

  `on_error="degrade"` keeps its one attempt, then best-effort, the same as a
  failed attach at construction. One change there: a re-attach refused
  for not enforcing strict mode now drops the connection before it warns,
  not after.

- **A forked `CoherentVolume` in `on_error="degrade"` now reports itself
  degraded when its re-attach fails unexpectedly.** The child makes one
  re-attach attempt. When it failed with anything other than an unreachable
  or non-enforcing coordinator — for example an `OSError` writing the
  strict-mode policy files, an error while spawning the coordinator, or an
  interrupt — the operation raised that error, but no
  `CoherenceDegradedWarning` was emitted and `is_degraded` stayed `False`.
  A failure before the child connected left every later operation
  unattached, with coherence enforcement off. An interrupt during the
  strict-mode check, after it connected, left it connected to a coordinator
  it never confirmed enforces strict mode for the managed paths. Both now
  warn once and count toward `degradation_count` before the error
  propagates, as the handled failures do, and the interrupt case also drops
  the connection, so either way the child runs best-effort from then on. It
  still makes only one attempt. When `CoherenceDegradedWarning` is turned
  into an error, an unexpected error or interrupt still propagates as
  itself, and each failure is counted once. `on_error="strict"` is
  unchanged.

- **A degraded `CoherentVolume` now logs the degradation even when
  `CoherenceDegradedWarning` is turned into an error.** On its first
  degradation, `on_error="degrade"` emits the warning and logs a
  "CoherentVolume degraded" line at `WARNING`. The warning came first, so with
  warnings escalated to errors (`python -W error`, pytest's
  `filterwarnings = error`, or `warnings.simplefilter("error", ...)`) it
  raised before the line was logged. A forked child whose re-attach failed
  with an unexpected error or an interrupt raises that error in place of the
  warning, so there the degradation was counted in `degradation_count` but
  neither warned nor logged. The line is now logged first, so every first
  degradation reaches the logs whatever the warnings filter does. The warning
  itself is unchanged.

- **A forked `CoherentVolume`'s `read_with_version` and
  `read_with_version_generation` now re-attach first, like `read`.** They were
  the only operations that skipped the post-fork re-attach: in a child that had
  not re-attached yet they returned version `0` (and generation `None`)
  without asking the coordinator and without raising, even under
  `on_error="strict"`. The child's view was never registered, so a peer's
  later write did not invalidate it, and a caller such as the effect gate or
  the workspace versioner got an unconfirmed comparand instead of an error.
  They now return the coordinator's version, which a following `write_cas_at`
  can use directly, without a `reacquire()` first. While the re-attach fails,
  a strict child's versioned read raises `CoherenceError` like every other
  operation. Code that relied on getting `(bytes, 0)` back from a forked child
  should expect that error instead.

- **With `CoherenceDegradedWarning` turned into an error, a degraded OpenAI
  Agents adapter now still logs, and a degraded `CCSStore` now still records
  the degradation.** When warnings are escalated to errors (`python -W error`,
  pytest's `filterwarnings = error`, or `warnings.simplefilter("error", ...)`),
  the first degradation's warning raises. `OpenAIAgentsAdapter` warned before
  logging its "OpenAI Agents adapter degraded" line, so the line was never
  logged; it is now logged first. `CCSStore` warned partway through a degraded
  get or put, before counting it, emitting its `"degraded"` metric, or, for a
  put, adding its namespace to `list_namespaces`. So a store that had fallen
  back reported `is_degraded` as `False` and `degradation_count` as 0, and
  because its warn-once latch never closed, every later failure raised again
  instead of serving the fallback. It now warns last, after all of that: the
  first failure raises the escalated warning with the degradation fully
  recorded, and later ones fall back without warning, as they do when the
  warning is not escalated. A degraded put still writes its value to the
  fallback before the warning raises. `on_error="strict"`, the warning and log
  text, and which frame the warning is attributed to are unchanged.

- **A read inside a peer's commit→disk window no longer hands out a comparand
  that loses that peer's update.** A peer's `write_cas_at` confirms its CAS at
  the coordinator and only then writes its bytes to disk. A read landing between
  the two sees the old bytes while the coordinator already reports the new
  version; strict mode denies that read with `hash_differs`, but
  `read_with_version()` and `read_with_version_generation()` returned the pair
  anyway, and so did `swg_read`. A caller that derived from those bytes and
  passed that version to `write_cas_at` / `swg_write_cas` won the CAS once the
  peer's disk write landed (the CAS compares versions, and by then the version
  matched), overwriting the peer's update. Those reads now raise `StaleView`
  (`swg_read`: `reason=stale_view`, `recover=reacquire`, no `version` returned)
  when the coordinator both denied the read and reported that the bytes are not
  its content at that version; re-reading once the peer's write has landed
  returns a sound pair. A denied read whose bytes do match — the sticky-INVALID
  read after a peer's commit — is returned as before, and the effect fence's
  verification read (`observe=False`) still reports rather than raises.

  A refused read returns no bytes, so it also leaves the foreign-edit baseline
  where it was: a `write()` / `swg_write` built from an earlier read is still
  denied after an out-of-band edit, instead of landing over it. A file's first
  read still records what it found, even when refused, so a write that follows
  it is still checked. `write_cas_at` / `swg_write_cas` discards the bytes its
  own read returns, so a CAS that loses no longer counts the peer's bytes as
  seen: after reading a file and then losing a CAS on it with
  `CasVersionConflict`, a `write()` / `swg_write` of the older content is
  denied instead of overwriting the peer's commit, including while that commit
  is still reaching disk. That protection does not survive a CAS that ends in
  `ViewWedged` instead (`view_wedged` from `swg_write_cas`), which happens when
  its read lands while a peer's commit is still reaching disk, or a
  multi-member `atomic_publish` that raises `CasVersionConflict`: a `write()` /
  `swg_write` made before the peer's bytes land is then admitted, the
  coordinator records it as the newest version, and the peer's bytes overwrite
  it on disk (#248). On a file the volume never read, the CAS's own read still
  records what it found, even when the CAS loses or the read fails, so an edit
  made outside the coordinator afterwards is still caught. A refusal
  caused by a peer's commit still reaching disk clears on its own, so retry
  `reacquire()` and the read for a few seconds first. When the refusal outlasts
  that (an out-of-band edit, or a commit whose disk write failed), the
  coordinator has never recorded the bytes on disk and re-reading will not clear
  it: `write()` the bytes `reacquire()` returned, or a merge of them, to record
  them. A write made sooner can be overwritten by the peer's commit when it
  lands. The deny text and the `swg_read` description now say so. After an
  `atomic_publish` raises `PublishMaterializationError`, a versioned read of
  each `not_landed` file is refused the same way, and its disk still holds
  the old bytes: `write()` the bytes you published for it, not the bytes
  `reacquire()` returns. Re-reading each file at its current version, the
  recovery 0.14.1 documented for that error, now gets this refusal.
  `WorkspaceVersioner` handles the refusal from a `CoherentVolume` file member:
  a checkpoint records that member as an unconfirmed pointer (`forward_only`,
  flagged `dirty_during_window`) instead of raising, and a restore leg re-drives
  and then concludes `conflict` without writing, so the restore still finishes.

  **Behaviour change:** `read_with_version()` and
  `read_with_version_generation()` can now raise `StaleView` where 0.14.1
  returned the pair, and `swg_read` can answer `stale_view`, whatever
  `on_stale_read` says. That option governs only `read()`, which under the
  default `"allow"` still returns the bytes in the same window. `gate()`
  meets the refusal at its capture read, so it now raises `StaleView` before
  `decide` runs, with `hold_cause` and the version and generation fields
  `None`; 0.14.1 ran `decide` and then held with `read_denied` or
  `generation_unconfirmed`. A `FileMemberSource` that wraps a
  `CoherentVolume` must let `StaleView` through: the versioner records the
  member as above only for that exception, and any other exception from the
  read propagates out of `checkpoint()`.

- **A refused `read()` no longer lets the next `write()` overwrite an
  out-of-band edit.** With `on_stale_read="raise"`, a read of a file someone
  edited outside the volume raises `StaleView` and returns no bytes. It still
  recorded the edited bytes as seen, so the edit-detection check before a
  write passed: a write built from the bytes read before the edit went
  through and overwrote it. The same happened when a read failed closed on a
  coordinator timeout under `on_error="strict"`. A refused `read()` no longer
  replaces what the volume last recorded as seen, so that write raises
  `StaleView` and the edit stays on disk. A refused first read of a file still
  records what it found, so a write that follows it is still checked: if a
  peer's commit reaches disk in between, the write raises `StaleView` instead
  of overwriting it. `reacquire()` always returns the bytes it reads, so a
  write rebuilt from them still succeeds.

- **Coordinator requests no longer go through an HTTP proxy.** The coordinator
  client, which the console scripts, the hook client and `CoherentVolume` all
  use, honoured `http_proxy` and `https_proxy` (and, on macOS and Windows, the
  system proxy settings when those are unset). With `no_proxy` unset that
  included loopback. On a machine with a proxy configured, which is common on
  corporate networks, every request went to the proxy instead of the
  coordinator, carrying the coordinator's bearer token in plaintext in its
  `Authorization` header, and the coordinator received nothing. The client now
  ignores proxy settings for every coordinator endpoint. Loopback never needs a
  proxy. A remote endpoint is the one host you configured and secured the link
  to: `CCS_REMOTE_INSECURE` acknowledges that link and `CCS_REMOTE_TLS` verifies
  that host, and neither covers a proxy in between. Over verified https a proxy
  could not read the token, since the tunnel is TLS end to end, but the
  connection still went through a host you never configured for it. A remote
  coordinator that was reachable only through a proxy is now connected to
  directly, so such a setup needs a direct route (a tunnel or VPN). If a proxy
  was configured on a machine that ran an earlier version, treat that
  workspace's bearer as exposed and replace it: stop the coordinator (it exits
  on `SIGTERM`; its process id is the first line of `.coherence/server.pid`),
  delete `.coherence/hook.secret` so the next start mints a new one, and restart
  any long-running process that uses `CoherentVolume`, which keeps the bearer it
  read when it attached. Hook calls and the console scripts read the file on
  every call. For a remote coordinator, do this on its host, then replace the
  copy that `CCS_REMOTE_SECRET_FILE` points to on every client.

- **Coordinator requests no longer reload the system CA store on every call.**
  The client built a fresh `urllib` opener for every request, and the stdlib's
  `build_opener()` always adds a default HTTPS handler. On Python 3.12 and
  later, that handler's constructor creates an SSL context and loads every
  certificate in the system trust store, even for plain `http://` to loopback:
  13 ms or more of CPU per request, twice per `CoherentVolume.write_cas`, and at
  least once for every CLI or hook call. Plain-http requests now share one
  opener, built on first use with no HTTPS handler and safe to use from many
  threads. Measured over loopback on Python 3.13, a request's median latency
  drops from about 16–22 ms to under 1 ms, and the first request of a fresh
  process from about 33 ms to about 10 ms. Python 3.11 creates that context
  lazily, so it gains less (about 1.2 ms to 0.6–0.7 ms).
  `https://` without `CCS_REMOTE_CA_FILE` paid the same kind of cost on every
  Python version: it built its verified context, and so reloaded the system
  trust store, for each request. That context is now built once per process
  and shared. Measured against a 192-certificate system store on Python 3.11
  and 3.13, a request's median drops from about 20–22 ms to about 3.5 ms.
  Certificate verification is unchanged, every 3xx is still refused (308
  included), and with `CCS_REMOTE_CA_FILE` set the context is still built on
  every request, so that bundle is still checked and re-read each time. The
  system trust store (including `SSL_CERT_FILE`) is now read once, when the
  shared opener is built, instead of on every request, so a certificate removed
  from it stays trusted until the process restarts.

- **The `<unknown>` holder placeholder is no longer truncated in the coordinator's
  own preemption prose.** `short_session_id` landed in `hook_payloads` and was
  routed through the three renderers there, but `coordinator_server.py` never
  called it — that file imports `hook_payloads as _payloads` and had zero
  references to the helper, so its own two preemption renderers
  (`_handle_post_edit`'s `commit_not_allowed` reason and `_build_preemption_text`)
  kept slicing unconditionally and shipped `session <unknown at …` into
  `additionalContext`. The condition is the same post-restart state the original
  fix described: pending notices persist in SQLite while the agent-name map is an
  in-process dict, so `_agent_id_to_session` returns `None` and the sentinel
  reaches the renderer. Both now route through the helper. Prose for a real
  session id is byte-identical — only the sentinel path changes. A third
  `preempter_session[:8]` in that file is deliberately left alone: its value comes
  from `... or ""`, so its ternary already emits the full sentinel.

- **`write_cas` now waits, rather than spins, while a peer's committed write
  reaches disk.** The OCC comparand read fails closed when the coordinator
  records a version whose bytes are not on disk yet — the transient window
  between a peer's confirmed CAS and its `_atomic_write` landing. Consecutive
  denied reads were bounded by count (`MAX_CAS_REACQUIRES`) with no delay
  between them, which made that bound a proxy for CPU scheduling rather than
  for a wedged view: measured, nine undelayed re-reads burn through in **37 ms**
  of wall clock, all of it emergent from local HTTP round-trip latency and
  chosen by nobody. Any peer descheduled inside that window for longer than
  37 ms raised `ViewWedged` even though the view would have cleared moments
  later. On a loaded CI runner that is unremarkable, and it reddened the
  two-writer `examples/concurrent_writers` demo intermittently — on the same
  commit that passed on a less contended job.

  The count bound is unchanged; a capped-exponential wait now separates the
  denied re-reads (`DENIED_READ_BACKOFF_BASE_SEC` 2 ms, doubling to
  `DENIED_READ_BACKOFF_CAP_SEC` 50 ms). The waiting matters more than the extra
  time it buys: an undelayed loser **competes for CPU with the very peer whose
  disk write unblocks it**, so sleeping removes the cause rather than merely
  outlasting it — with a 50 ms stall injected into the winner, the patched loop
  converges in five polls where the undelayed one burned all nine and still
  wedged. Tolerance for one streak moves from ~40 ms to ~280 ms; a genuinely
  never-clearing view (a foreign edit, a wedged coordinator) still fails closed
  with `ViewWedged`, and the fail-closed guarantee is untouched — no write lands,
  so no update was ever at risk. A clean read resets the streak, so a single call
  that alternates streaks with lost races stays bounded but by ~1.9 s in
  aggregate rather than by one schedule.

  This distinction is the general one: the sibling commit budget counts
  *contention losses*, where an iteration count is exactly the right unit, while
  a poll of a transient that clears on **another** writer's progress has to be
  denominated in time. A new guard,
  `test_write_cas_waits_between_denied_comparand_reads`, records the waits the
  loop actually requests and pins the **sequence** against the schedule, plus a
  non-degeneracy check on the two constants. Pinning only an elapsed floor was
  not enough and is the interesting part: the floor is computed from the same
  constants it guards, so zeroing the base makes the assertion `>= 0` and the
  whole fix could be reverted with the test still green. The sequence form fails
  on all of it — a removed wait, a zeroed or inverted constant, a schedule
  flattened to the cap, and an off-by-one in the exponent.

- **`GET /status` no longer reports an empty workspace while a grant is still
  being enforced.** `sessions` was built by walking the adapter's in-memory
  name map and looking each agent up in the registry snapshot. That map is
  seeded empty on every process start and written only by `register_session`
  on hook traffic, so a coordinator restart erased every holder from the
  payload while the durable `agent_states` row kept arbitrating: a peer's
  `pre-edit` still came back `collision: true` against a holder `/status` said
  did not exist, and `agent-coherence-status` rendered the affirmative
  `No active sessions.` The sweep did not bound it either — it reclaims only
  MODIFIED and EXCLUSIVE, so a SHARED row survived indefinitely. The holder set
  now comes from the registry and the name is a label applied afterwards. A
  holder the adapter cannot name is listed on its raw agent id with
  `agent_name: null` — the agent id is a one-way uuid5 of the session id, so
  the name is honestly absent rather than guessed — and the CLI says so instead
  of printing `None`. `StatusResponse` was documenting `last_writer` and
  `session_id` keys the handler has never emitted; it now matches the wire.

- **Preemption notices past the render cap are no longer destroyed.** One
  `pre-read` on one path deleted *every* pending notice for the session while
  rendering three of them, and the overflow line sent the caller to
  `/agent-coherence status` / `GET /status`, neither of which has ever carried
  notice data at any disclosure tier. Seven pending notices became three
  rendered and four unrecoverable, so an agent reconciling after losing grants
  learned who took three of its artifacts and got a bare count for the rest.
  The drain is now bounded to what the response actually renders
  (`pop_pending_notices(consume_limit=...)`); the rest stay queued and surface
  on the session's next tracked-file operation, and the overflow line says that
  instead. `POST /hooks/session-stop` still drains everything — it returns the
  full structured array, so its drain was always matched by its render — and its
  overflow line names that array rather than repeating the deferral promise,
  which would be false twice over on a path that consumed the rows and has no
  next operation to surface them on.

- **`CasVersionConflict` no longer relabels every CAS refusal as
  `version_mismatch`.** The coordinator distinguishes four refusals —
  `version_mismatch`, `other_holder`, `stale_read_generation` and
  `caller_in_transient_state` — and the client folded all four into one verdict
  and discarded the reason, while the exception pinned `version_mismatch` as a
  class attribute. Each needs different recovery, and the mislabel was
  actively harmful for `other_holder`: the version has *not* moved, so the
  message's own advice ("re-read at current and re-merge") produces a
  byte-identical CAS that fails identically until the holder releases, and the
  caller spins. The wire reason now travels onto the instance and into the
  message, the MCP deny mapper routes a recover verb per reason
  (`wait_and_retry` / `reacquire_and_reread` / `reacquire`), and a HELD batch
  publish carries the first conflicting member's reason as
  `StaleView.member_reason`. The class default and the `version_mismatch`
  message are unchanged, so existing consumers and the byte-stability retry
  contract are untouched.

- **The `<unknown>` holder placeholder is no longer truncated to `<unknown`.**
  `emit_strict_deny` already preserved a `<...>` sentinel verbatim; the two
  warn-mode renderers sliced it to eight characters unconditionally, so a
  post-restart collision reached the model as "another session (`<unknown`) has
  been editing …". The guard is now one shared helper
  (`hook_payloads.short_session_id`) used by all three renderers.

- **The HTML report templates now ship in the distribution.** `ccs-compare`
  and `ccs-diagnose` read their templates off the filesystem beside the
  module (`Path(__file__).with_name("templates")`), but `pyproject.toml`
  declared no `package-data`, so neither `comparison_report.html` nor
  `diagnose_report.html` was written into the wheel or the sdist. A source
  checkout always has the files, which is why the test suite never saw it;
  anyone installing from PyPI hit a bare `FileNotFoundError` the moment a
  report rendered. Both templates are now declared and verified present in
  both artifacts.

  The declaration has to name the subdirectory (`"ccs.output" =
  ["templates/*.html"]`) — setuptools globs each pattern against the owning
  package's directory with `glob(recursive=True)`, so a bare `"*"` stops at
  the path separator and never reaches inside `templates/`. A new guard,
  `tests/test_packaging_data_files.py`, enumerates every non-`.py` file
  under `src/ccs/` and fails if any of them is left undeclared, so the next
  asset added anywhere in the tree fails in CI rather than in a user's
  install. It replays setuptools' own `find_data_files` algorithm from
  `pyproject.toml` — no wheel build, no setuptools import — and a companion
  test pins that replay against the real build backend, which is why
  `setuptools` joins the `dev` extra: neither a fresh venv nor CI's
  interpreter ships it, so without that the pin would skip everywhere.
- **The offline foreign-write report no longer accuses a healthy detector of
  never having run when the workspace is not a git repository.**
  Detection can only watch a git work tree, and a coordinator rooted outside
  one — every shipped example spawns over `tempfile.mkdtemp()` — can never be
  polled. Until now that store read `not-instrumented`, the same answer as a sweep
  that was switched off or an instrument that failed every tick. Once the
  detector has at least one artifact it already knows and tracks to poll, it
  now reads `not-coverable`, a fourth state that ranks below a real observation
  and above nothing at all, and `report.uncoverable` lists each run that found
  no work tree. The note is a fact of its own, never an observation row, so
  `covers()` still answers `False` for a span nothing watched. It is recorded
  once per time the condition arrives, and again if the workspace becomes a
  repository and later stops being one. (#207)

- **The coverage number in an offline foreign-write report now counts only the
  files git could report on.** Every recorded check claims a number of files in
  scope, and the poll behind it runs with `--untracked-files=no`: a file the
  coordinator knows and the tracked patterns name, but that nobody ever added
  to git — or that an exclude rule, `--skip-worktree` or `--assume-unchanged`
  hides — is reported clean on every tick for the life of the workspace.
  Counting it as watched manufactured exactly the quiet month this instrument
  exists to refuse. The claimed count, the observation loop and the clean-edge
  release now run over that one narrowed population rather than three
  overlapping ones. The number is therefore a subset of the files the
  coordinator knows and the patterns track, and a check narrowed to only some
  of them carries no separate signal anywhere in the report — the count can no
  longer be reconciled against the tracked patterns the way it could before.

  A workspace whose files are *all* invisible to git would otherwise trade a
  wrong number for a worse silence: nothing is recorded, and a store with no
  observation rows reads `not-instrumented`, the same answer a sweep that was
  switched off gives. Such a pass now records an uncoverable note of its own,
  under the reason `no-git-visible-artifact` beside the existing
  `no-git-work-tree`, latched separately because a workspace like that
  completes its poll every tick and would otherwise write one note per sweep.
  The note lifts `report.state` to `not-coverable` only for a store holding no
  observation rows at all; where a run row already exists those runs outrank
  it, and the signal is read from `report.uncoverable` instead. `covers()`
  answers `False` across such a stretch either way. The reason is an opaque
  token the reader reports rather than interprets, so it needs no migration and
  no reader change. Files deliberately kept out of git are outside the
  instrument by design and need no fixing; where coverage is wanted, the
  tracked set has to name files git tracks.

- **A new workspace's `.coherence/` directory is created at mode `0700`.**
  A `CoherentVolume` or `SubstrateCoordinatorSession` with managed globs
  that starts the coordinator writes its strict-mode policy into
  `.coherence/` first, and it created the directory with the default mode
  (`0755` under a `022` umask). Starting the coordinator then tightened it to
  `0700` and logged a WARNING that it had "tightened existing .coherence
  directory", on every new workspace, about a directory this package had
  made a moment earlier. Both now create it at `0700`. An existing directory
  is left as it is, and starting the coordinator still tightens a looser one
  and warns.

- **The offline conflict report no longer reads zero for a store whose path
  contains `#` or `?`.** `ccs.diagnose.conflict_counters.read_conflict_totals`
  opened `state.db` read-only through a SQLite URI built from the path as
  written, so a `#`, `?` or `%` in the path was read as URI syntax. Under a
  directory such as `proj#1/`, SQLite opened a different file, `proj`,
  read-write and creating it if missing, and the reader reported a store
  that still held its counts as zero recorded conflicts. The path is now
  percent-encoded, so the reader opens the file it was given, read-only, and
  `:memory:` raises `FileNotFoundError` instead of reading as an empty
  store. The new foreign-write report reader opens the store the same way.

### Security

- **`requirements-diagnose.txt` pins patched dependencies and installs
  again.** It now pins `anyio` 4.15.1, `urllib3` 2.8.0, `langgraph-checkpoint`
  4.3.0 and `langgraph-sdk` 0.4.7, past the versions named in open advisories;
  `langgraph` moves to 1.2.15 and `langchain-core` to 1.6.10 because the older
  `langgraph` caps `langgraph-sdk` below 0.4. An automated update had rewritten
  pins in the file without resolving them, so on `dev`
  `pip install --require-hashes -r requirements-diagnose.txt` failed: it pinned
  `langgraph-sdk` 0.4.4 beside `langgraph` 1.1.10, and `langsmith` 0.8.18
  without the `websockets` it needs. The file is regenerated from `uv.lock`, and
  the test suite now fails any change after which the file pins a version or
  hash `uv.lock` does not record, or lists a different set of packages.
- **Dependabot is configured.** `.github/dependabot.yml` checks the Python lock,
  the TypeScript demo fixture and the GitHub Actions pins weekly. Python
  updates move pins in `uv.lock` only and never raise the lower bounds in
  `pyproject.toml`.

### Known limitations

- When all eight of the Python coordinator's handler slots are busy it
  answers `503`, and both the Python hook client and the Claude Code plugin's
  hook client turn that answer, a client timeout or a dropped connection into
  `{}`: a stale warning is lost and, in strict mode, a deny becomes an allow
  (#223).
- Eight connections that open and send nothing hold every handler slot of the
  Python coordinator until they close, because the handler sets no read
  timeout; until then every request, hook calls included, gets that `503`
  (#237).
- A `POST /handoff/transfer` holds a handler slot while it runs, about 0.1 s
  at its limit of 64 paths, and under heavy hook traffic that is enough to
  push other sessions' hook calls into the same `503` (#280).
- When a Claude Code session's caller principal is refused and claiming again
  cannot fix it (another claimant's nonce, or `.coherence/` files lost while
  the coordinator keeps the binding), both hook clients answer `{}` and write
  one line to stderr, so the session's later edits run uncoordinated and the
  model is not told; start a new session. Python coordinator only (#258).
- In strict mode a Bash or Grep deny says that retrying the same command will
  be denied again, but the identical retry is allowed; and a Read or Edit deny
  tells the model to re-read the file with the Read tool, which stays denied
  until a Bash or Grep command on the file clears it. Both coordinators
  (#242).
- Foreign-write detection misses writes when the coordinator root is not the
  top of the git work tree that holds the file: in every `claude --worktree`
  session, whose coordinator is rooted at the parent repository, and under a
  root below the repository top (`--root` on a subdirectory, or the MCP server
  started from one). The report then reads `not-coverable` with reason
  `no-git-visible-artifact`, or `instrumented-zero` when another registered
  file is visible. Detection never gates a write (#241).
- A handoff giver's shell write that the hook does not recognise, or could
  not check in time, is not reported to the successor, and foreign-write
  detection files one landing within about 10 seconds of the last coordinated
  commit as `lag_suppressed` rather than `foreign`. A successor that read the
  file before that write and then writes the whole file from its read loses
  it; Claude Code's Write tool stops such a successor with its own
  modified-since-read check (#278).
- The shell-read check in `pre-bash` does not follow a `cd` inside the
  command: `cd notes && tail plan.md` counts as a read of `plan.md` at the
  workspace root, which registers a separate artifact when `**/plan.md` is
  tracked, so a later transfer of the real file can be refused
  `handoff_not_held`. Edits through Claude Code's Edit and Write tools are
  still checked by `pre-edit` (#277).
- `pre-bash` resolves a relative path from the coordinator root, because the
  hook request carries no working directory: after a `cd` in an earlier Bash
  call, and in every `claude --worktree` session, a relative path names the
  wrong file, and the handoff giver's shell-write refusal misses that write.
  A write spelled with an absolute path is matched correctly (#282).
- `release_checkpoint` records a member `released` before it drops the S3
  legal hold, so a crash between the two steps, or a substrate error other
  than a missing version or a bucket without Object Lock, leaves the hold on
  behind a row no later call revisits. On such an error the call raises and
  logs an `ERROR` line naming the version; `CoherentObject.release_legal_hold`
  on that binding, by version, clears it (#211).
- `release_checkpoint` keeps a legal hold only while another checkpoint in the
  same registry still uses it, so it can drop a hold that another registry
  sharing the bucket, or someone who placed it by hand, still relies on; use
  one registry per bucket (#212).
- An S3 member re-declared through a different binding or key than the one
  that placed its hold is recorded `released` with a `WARNING`, while the hold
  stays on; clear it with `CoherentObject.release_legal_hold` on the original
  binding (#213).
- When a `WorkspaceVersioner` checkpoint or restore reads an out-of-band edit
  through an agent's own `CoherentVolume` within 5 seconds of that agent's
  last write to the file, the agent's next `write()` overwrites the edit
  without raising `StaleView`, even after a restore that reported `conflict`
  (#239).
- With `CoordinatedSubstrate`, a commit whose substrate write lands but whose
  coordinator bump is never recorded leaves that artifact refusing every
  agent's `read()` and `commit()` with `ViewWedged`, across coordinator
  restarts; neither re-reading nor `reacquire()` clears it, and no documented
  call recovers it yet (#240).
- While another volume's `write_cas_at` is between its confirmed commit and
  its disk write, a plain `write()` or `swg_write` from a volume with no
  current view of the file (one that never read it, read it only during that
  window, or since ended a CAS on it in `ViewWedged` or a multi-member
  `atomic_publish` in `CasVersionConflict`) is lost: both calls succeed, the
  disk ends with the compare-and-swap's bytes, the coordinator records the
  `write()`, and later compare-and-swaps on the file raise `ViewWedged` until
  a plain `write()`. It needs a slow disk write, such as a large file or a
  slow fsync (#248).
- A `CoherentVolume`'s write grant is kept alive only by its requests on
  tracked paths, not by `POST /session/heartbeat`, so a volume that writes a
  file and then makes no such request for longer than the heartbeat timeout
  (600 s by default) gets `StaleView` on its next `write()` of that file;
  `reacquire()` recovers (#256).
- Caller-principal files and `state.db` rows are never reclaimed: each Claude
  Code session leaves two small files in `.coherence/`, and each claiming
  session, volume included, one row. Remove a session's files only when no
  hook of that session can still run; deleting them earlier leaves its later
  edits uncoordinated (#244).
- MCP tools answer a transient coordinator error, such as a locked SQLite
  database, with `reason: internal_error`, `recover: none` and
  `retryable: false`, so an agent stops where a later call could succeed; a
  write's outcome is then unknown, so re-read before retrying (#259).
- The `stale-write-guard-fs` MCP server exits at startup, before its tools
  appear, when the coordinator it attaches to does not enforce its
  `SWG_MANAGED` globs (default `**`), for example one a Claude Code session
  started first; the reason goes only to the server's stderr. Let the server
  start its own coordinator, or set `SWG_MANAGED` to globs the running Python
  coordinator enforces. It cannot attach to the plugin's Node coordinator,
  which does not publish the globs it enforces (#260).
- On the Claude Code plugin's Node coordinator, untracking a strict path, or
  ignoring it under a broader pattern, still takes it out of strict mode; the
  Python coordinator refuses that untrack with HTTP `409` and keeps the path
  strict (#261, Cohexa-ai/agent-coherence-plugin#177).
- A handoff request names no record: after a decline or withdraw, handing the
  same path to the same successor again is refused `handoff_ended` until the
  path's version moves (or the ended record is evicted, 24 hours later by
  default), and a late `accept`, `decline` or `withdraw` acts on whichever
  record is live (#286).
- Two restores of different checkpoints, run at the same time from different
  versioners over a shared member, are not ordered against each other: both
  can report the member `restored` while only the last write is on disk. Run
  one restore at a time (#176).

## [0.14.1] - 2026-09-05

**Four correctness fixes to the read-generation fence and the effect gate, plus the conflict-outcome instrumentation that makes a deny countable.** Every fix in this release closes a window in which a revoked or preempted writer's work was silently admitted; the instrumentation exists so the next thirty days can say how often that happens in the wild, rather than leaving it to argument.

### Added

- **Conflict-outcome counters — a typed deny is now countable, across
  restarts.** The coordinator persists a durable per-`(artifact, agent,
  reason)` tally of the three typed refusals (`version_mismatch`,
  `other_holder`, `stale_read_generation`), so "how often does this
  actually fire in my fleet?" stops being a question answered by argument.
  `ccs.diagnose.conflict_counters.read_conflict_totals(db_path)` reads them
  back **offline** — raw read-only sqlite against a closed `state.db`, no
  coordinator import, no running daemon — so a report can be built after
  the fact from a database that has since been shut down. The honesty rules
  are load-bearing: a database predating the instrumentation has no
  `conflict_counters` table and reads as **zero recorded conflicts**, which
  is a reportable result; every *other* read failure (a locked database, a
  hot-WAL recovery failure, disk I/O) propagates rather than being mapped
  to zero, so a broken read can never masquerade as a quiet month.
  Attribution is by agent identity only — no host identifier reaches the
  commit path today, and the reader says so rather than inventing one.

- **The claim ladder — every guarantee this project claims is pinned to the
  test that would fail without it.** `ccs.testing.claim_ladder` pairs each
  guarantee's text with the exact README claim-phrases it backs and the
  tests that prove it; the suite resolves every named test at collection
  time and drift-guards the README **in both directions**, so a claim
  cannot outlive its proof and a rung cannot appear without one. This is
  the machine-checked answer to "which of these sentences is still true?"

- **Cross-process conformance + a declared durability regime.** The
  packaged substrate-conformance corpus now runs its race scenarios across
  real OS **process** boundaries — contenders are spawned processes
  rendezvoused at a barrier before the racing section, so a binding whose
  "compare-and-swap" is really a read-then-write under an in-process lock
  is caught rather than false-greened. A binding declares the durability
  regime an acknowledged write survives (`in-process` / `process-crash` /
  `os-crash`); the corpus verifies the process-crash grade locally by
  SIGKILLing a writer after its acknowledged commit and reading the store
  back. What cannot be verified locally is recorded as a **declared
  exemption with its reason**, never silently skipped.

### Changed

- A peer's `fetch` no longer emits `SHARED`→`SHARED` `"fetch"` state-log
  rows for SHARED bystanders and no longer re-stamps their
  `last_observed_version`; under that trigger only a MODIFIED/EXCLUSIVE
  holder is downgraded, and logged. Recorded logs from before this change
  still replay — the trigger set is unchanged.

### Fixed

- **A `stale_read_generation` refusal is now sticky — a peer's read no
  longer re-arms a reclaimed holder's fence.** `CoordinatorService.fetch`
  emits `trigger="fetch"` on two legs: the requester's own read, and the
  loop that moved every other non-INVALID peer to SHARED — including peers
  already SHARED. The registries' read-generation capture was keyed on the
  trigger alone, so a bystander's `read_generation` was refreshed to the
  current epoch by someone else's read. For an ex-holder the stable-grant
  sweep had reclaimed — whose `commit_cas` at the unchanged version had been
  correctly refused `stale_read_generation` — the next peer fetch rewrote
  its superseded value, and its next commit at that same version was
  admitted. The reject was correct but not sticky. Reachable in state
  through the library adapters (a deferred or asynchronous event bus, where
  a held broadcast re-grants the reclaimed writer SHARED) and the simulation
  engine; the admitted commit always carries the current bytes, so this is a
  revoked-authority violation, not a lost update. The Claude Code adapter
  never calls `fetch` and is unaffected. `fetch` now leaves already-SHARED
  peers untouched, and on both registries the trigger-armed capture also
  requires that the agent is not leaving MODIFIED/EXCLUSIVE — an agent's
  `read_generation` is written only by its own acquire or its own genuine
  read, so only the zombie's own re-read or re-acquire clears the refusal.
  Expect `stale_read_generation` to persist across peers' reads where it
  previously vanished. The backend conformance kit gains a service-driven
  fetch scenario that a re-capturing backend fails, and `Fencing.tla` pins
  the rule as the `NoUnearnedCapture` action property with a documented
  mutant (`formal/tla/README.md` recipe 18).

- **The effect gate now holds a write-preempted holder's escaping effect —
  the one revocation that moves neither comparand.** A peer's pessimistic
  write-acquire takes a holder's grant with no commit behind it yet (version
  unmoved) and no ownership-epoch bump (`trigger="write"` is deliberately
  outside `EPOCH_BUMP_TRIGGERS`), so the `(version, owner_generation)` pair
  `gate()` / `swg_gate` re-validates compared equal and the preempted
  holder's irreversible effect (a webhook, a deploy, an opened PR) fired on
  authority it no longer had. The commit path never had this hole — a
  preempted committer is refused by the M/E state check and version-CAS —
  but an escaping effect has no commit to arbitrate. The fence now also
  requires the re-validate read itself to be served under a standing grant:
  a stale-status re-read HOLDs with the new typed `grant_preempted` cause
  even though both comparands are unchanged and confirmed. The strict-mode
  leg already held (the re-read is a deny); this closes the tracked-but-not-
  strict leg, and the epoch's `"write"` exclusion is unchanged — the
  per-artifact epoch cannot see a SHARED holder's preemption and would
  needlessly fence bystanders' CAS reads, so the gate asks the grant-state
  question directly. The HOLD is **level-triggered**: the fence's re-validate
  is a verification read (`verify_only`) the coordinator does not re-grant, so
  a preempted holder stays revoked and every bare re-gate re-HOLDs until
  `reacquire()` re-mints a live grant — matching the strict leg, and matching
  the retryable-deny recovery contract. As a side effect, that verification
  read no longer consumes the victim's preemption notices or skews the
  stale-warning telemetry, which the fence discards.

- **The in-memory registry now carries the same concurrency contract as the
  durable one: thread-safe, one lock, held across every check-then-act
  sequence.** The old contract — "single-threaded, lock-free by contract, GIL
  per-access atomicity" — only ever covered a single dict access, while the
  paths above it compose multi-access sequences the GIL does not hold
  together. Racing the stable-grant sweep against a holder renewing its claim
  put the walk into the state the sweep's own comment called impossible
  ("M/E holder has no granted_at slot") and silently skipped max-hold
  enforcement; racing `fetch` against a peer `write` left two agents in a
  write state (`single_writer_violated`, 38 of 40 rounds); racing two
  optimistic committers double-applied one `expected_version`. All three
  reproduced on the SQLite arm too wherever the sequence lived in the service
  layer — per-call backend serialization cannot fix a multi-call decision.

  The capture-only `_capture_lock` is widened into `self._lock`, held by every
  public method except three named construction-time-immutable accessors;
  `abort_guard` now holds it across the caller's whole mutation exactly like
  the SQLite guard; `commit_cas` / `commit_all` decide and apply in one hold
  (the in-memory stand-in for `BEGIN IMMEDIATE`); and the service's five
  check-then-act sequences — `fetch`, `delete`, `register_artifact`, both
  sweeps — run under the guard, the sweeps holding per `(agent, artifact)`
  pair with the pair's state re-read inside the hold, never across the walk.
  Callbacks the registry accepts (`state_log`, `on_reclaim`) now run under the
  lock and carry that stated obligation. A structural test drives every
  public member of both registries against a tracking lock, with the surface
  frozen by name, so a new unlocked member fails CI by name. Uncontended
  overhead: ~168 ns per acquire, ~2.7 µs per commit cycle.

- **The read-generation fence is now an operation-class property, not a
  commit-path one — `invalidate` could both bypass it and suppress it.** The
  fence (`owner_generation` vs a committer's captured `read_generation`) was
  checked on the three commit paths and nowhere else. The other grant-revoking
  operation, `CoordinatorService.invalidate`, neither consulted it nor
  maintained it, and both halves were reachable on a single host in one process
  — the registry `RLock` serializes each mutation but not the decision to revoke
  against the revoke itself.

  *A revoke minted at one epoch could destroy a grant issued at a later one.*
  Invalidation signals are minted inside the registry lock and delivered after
  it is released, so a peer could be reclaimed, re-acquire and re-read in
  between; the stale signal then revoked the fresh grant. Reachable through
  `CoherenceAdapterCore` (the CCSStore/LangGraph base) with the concurrent
  callers it already documents, where nothing threads the A6 abort Event and
  `abort_guard` is therefore a plain lock acquire. A peer-issued invalidation is
  now pinned to the target's `last_observed_version`: a target that has already
  observed a version at least as new as the one announced is not behind the
  signal, so the signal is dropped as obsolete. The pin is deliberately narrow,
  because wrongly dropping an invalidation is far worse than wrongly applying
  one — a self-issued release (post-edit failure, session-stop, operator drain)
  is never pinned, an already-INVALID target is never pinned (its stranded
  SIA/EIA transient still needs clearing), and an absent observation is admitted
  rather than dropped, matching the commit-path fence's admit-on-absent rule.

  *A voluntary release could disarm the fence entirely.* `invalidate` moved an
  M/E holder to INVALID under a trigger outside `RECLAIM_TRIGGERS`, so the
  epoch never moved — and the sweep could not arm it later either, there being
  no M/E grant left to reclaim. Identical end-state, opposite verdict: a
  sweep-reclaimed holder's later commit at an unchanged version was rejected
  `stale_read_generation`, while an `invalidate`-released one was silently
  admitted. Epoch movement now keys on `EPOCH_BUMP_TRIGGERS` — every reclaim
  trigger plus `invalidate` — the rule being "a write claim was revoked without
  the version moving", which is the one condition version-CAS is structurally
  blind to. The version-moving peer invalidations (`write` / `commit`) are
  unchanged and still do not bump.

  Both registries; `backend_contract.py` R9 restated to match. Expect more
  `stale_read_generation` rejections where a release previously left the fence
  unarmed — that is the fix, not a regression.

  Two callers had to follow the new "decline" outcome, because `invalidate`
  could previously never be a no-op. `AgentRuntime.handle_invalidation` now asks
  the coordinator first and clamps the local cache only on a signal it actually
  applied — clamping first would drop the agent's view for a grant the
  coordinator then keeps, a split the pre-pin code could not produce.
  `AgentRuntime.handle_update` now clears the transient for the agents it grants
  SHARED, the way `fetch` already does: once an eager push has moved a peer back
  to SHARED the pin can legitimately decline the late invalidation that used to
  clear it, and a stranded transient stalls both the stable-grant sweep and that
  peer's next `commit_cas`.

  The backend conformance kit gains a MUST-MATCH release-bump scenario, so the
  epoch rule R9 now states is one a third-party backend can actually fail.

  The review of this branch then found the pin's un-fenced sibling: the eager
  UPDATE broadcast travels the same publish-after-lock boundary, and
  `handle_update` applied it unconditionally — a stale update could regress a
  recipient's view to older bytes marked valid, drop a fresher M/E claim with
  no epoch bump, and stamp `last_observed_version` with the registry's current
  version while the cache held the older body, poisoning the very comparand
  the revoke pin trusts. `handle_update` now drops a broadcast whose bytes are
  behind the world or whose recipient holds a live write claim (an update
  completes an INVALID/SHARED revalidation, never revokes M/E); only the
  transient clears survive a drop. In the same round, the in-memory read
  accessors became absent-artifact tolerant (None/{}/[] like sqlite's empty
  SELECT) so a delete landing between a sweep's snapshot and its per-pair
  hold skips the vanished pair instead of crashing the walk.

  Both defects were in the formal model too: `Fencing.tla` inherited the
  unguarded `CRInvalidateAction`, which *is* F2 encoded. `Fencing.tla` now bumps
  the epoch on a release and carries `NoSilentRevoke`; the pin and
  `NoZombieRevoke` live in a new sibling amendment, `ZombieRevoke.tla`, kept out
  of `Fencing` because its per-agent observation variable would cost every
  downstream spec (EffectGate, Retention, Snapshot) state space for a property
  none of them is about. `NoStaleApply` structurally cannot see F2 — it is
  defined relative to the very counter that fails to move — which is why the
  second invariant exists; confirmed by mutation. Both new invariants carry
  documented mutants (`formal/tla/README.md` recipes 16 and 17). `make
  tla-check` now sweeps nine specs. `MaxGen` is sized `MaxTicks + NumAgents` (mirroring `MaxVersion`): the release bump is not tick-bounded, so the old `MaxTicks` ceiling was reachable at clock 0, and a bump guard that fails DISABLES its action rather than violating anything — TLC silently stopped exploring revoke transitions while still reporting success.

## [0.14.0] - 2026-08-25

### Added

- **`swg_gate` — the effect fence on the MCP tool surface.** The
  `stale-write-guard-fs` server gains a sixth tool, closing the same
  reclaim-zombie hole for agents that speak MCP instead of Python. `gate()`
  itself cannot be a tool — its `decide`/`effect` are Python callables, while an
  MCP agent's decision and effect happen between tool calls, outside the
  process. So the agent carries the `(version, owner_generation)` pair its
  `swg_read` now returns and calls `swg_gate(path, expected_version,
  expected_generation)` immediately before anything irreversible (a webhook, a
  deploy, an opened PR, a posted message). It answers `decision: "proceed"`, or
  DENIES with the surface's existing `reason: "stale_view"` vocabulary when the
  value moved, when the grant the agent read under was reclaimed (the version
  alone cannot see that), or when either comparand is unconfirmed. The deny
  also carries a typed `hold_cause` naming WHICH class fired, so an agent
  branches on a value rather than on prose. Omitting the generation comparand
  is refused as its own typed agent error rather than a retryable deny, so a
  cooperating agent cannot loop on advice that could never clear. Same honest boundary as the
  Python gate: the verdict is true as of that call, and the dispatch after it
  is still the agent's own step. `swg_read`'s added `owner_generation` field is
  additive; every other tool is byte-unchanged.

- **Compaction-aware re-grounding — the Claude Code adapter re-anchors a
  session after context compaction.** When Claude Code compacts a session
  (auto-compaction or a manual `/compact`), the model's summary can silently
  drop what the session held and what peers changed around the boundary. The
  coordinator now answers `POST /hooks/session-start` with a bounded
  re-grounding payload: the grants the session held at compaction
  (event-anchored — "At compaction you held EXCLUSIVE on `plan.md` (v7) —
  re-acquire before writing.") and, for each artifact the session touched,
  the current coordinated version with a stale flag when a peer advanced it
  past the session's last-observed version. That comparand is durable — a
  nullable `agent_states.last_observed_version` column (registry schema v6),
  recorded in the same transaction as the grant or commit that observed it,
  with an `agent_states(agent_id)` index so the session-scoped read stays
  indexed rather than scanning. The `agent-coherence-hook-client` gains a
  `session-start` subcommand for Claude Code's `SessionStart` hook; it gates
  on `source: "compact"` client-side, so ordinary starts, resumes, and
  clears never reach the coordinator. The payload renders at the next user
  message and on `--resume`; a live autonomous loop additionally receives it
  on its next tool admit via a compact-pending flag claimed exactly once at
  the allow seam — delivery is bounded and contained: it attaches only to
  admit-shaped allow responses, and strict-mode deny bodies stay
  byte-identical and never carry it. Payload prose is byte-identical between
  the Python and Node coordinator backends, pinned by six new
  protocol-corpus fixtures; capped at three artifact lines plus an overflow
  summary; a session with no coordination state emits nothing. Fail-open by
  design: a coordinator that is down at the compact boundary emits `{}` and
  that compaction's re-grounding is lost — coordination never blocks the
  session. One benign duplicate is possible (a mid-loop delivery followed by
  the next user turn's render); the payload's closing line — a more recent
  read supersedes the notice — makes a second sighting harmless.

- **Workspace versioning & restore — `WorkspaceVersioner` checkpoint +
  restore over heterogeneous members.** Checkpoint a workspace whose members
  live in different backends — files (via the coordinator's version
  retention), S3 objects (via `CoherentObject`), and declared forward-only
  action surfaces — then bring it back with **per-member honesty** about what
  can and cannot come back. A checkpoint is a named manifest capturing, per
  member, a restore pointer (S3 versionId / file content-state version), a
  fingerprint, and an honest **restore tier** (`restorable` /
  `restorable-unpinned` / `forward_only`), taken as a **skew-declared cut**:
  the capture window `[window_min, window_max]` is recorded rather than
  hidden, and a post-capture verification pass flags any member that moved
  inside it (`dirty_during_window`). ABSENT is captured as a fact (distinct
  from present-and-empty), so restore includes **delete legs**. Restore
  drives one conditional write per member under a **termination contract**:
  every member reaches exactly one terminal outcome (`restored` /
  `converged` / `conflict` / `target_lost` / `forward_only_skipped` /
  `held_unconfirmed`), contended legs re-drive under a bounded budget (a
  sustained foreign writer wins honestly — never a livelock, never a
  clobber), progress is durable and crash-resumable, and restore is a
  *forward* commit carrying old bytes (versions strictly increase). A
  member the engine cannot drive — an unreadable path, or one that became
  a symlink, a hardlink with an outside co-owner, or a non-regular file —
  is absorbed as that member's `target_lost` so the run still concludes
  and reports honestly, instead of aborting and leaving the checkpoint
  stuck mid-restore; a re-restore of a concluded checkpoint rebuilds its
  registration answer from durable state (`refused` stays terminal, never
  re-attempted).
  Checkpoint pins are fail-closed and loud: S3 members are pinned with a
  legal hold on the captured version in *your* bucket; a bucket without
  Object Lock durably downgrades the member to `restorable-unpinned` with
  `pin_state="pin_unavailable"`; file-member pins verify the captured
  version against the bounded retention window (they cannot extend it), and
  an expired window surfaces as `target_lost`, never silently. Run it:
  `python -m examples.workspace_versioning.main` (offline, deterministic;
  `--baseline` demonstrates the loss first). Docs: guide § Workspace
  versioning & restore; security § workspace-checkpoint retention and S3
  credential posture.

- **`agent-coherence-workspace` CLI — `checkpoint` / `list` / `status` /
  `restore`.** The operator surface over the workspace engine for file and
  forward-only members, with `--root` / `--json` on every verb and a
  four-way exit-code contract: `0` clean, `1` validation error, `2` typed
  refusal (a non-UTF-8 member, an unknown checkpoint id, a persist failure,
  or a member path failing containment), `3` restore **concluded with
  absorbed outcomes** — the per-member report on stdout is the truth.
  `status` renders every member's `(restore_tier, pin_state)` pair,
  including `(restorable, unpinned)` labeled claimed-but-not-yet-backed;
  `checkpoint` output always carries the file-retention caveat. Member
  paths are re-validated on **every** read and write (restore replays paths
  persisted by an earlier invocation): a workspace escape, any symlink
  component, a hardlinked regular file with a co-owner outside the root, a
  non-regular file (FIFO, socket, device), or a `.coherence/**` self-target
  is refused — at capture as exit `2` with nothing persisted, inside a
  restore leg as that member's `target_lost`. Under `--json` every error
  path also emits a one-line JSON error envelope on stdout, so machine
  consumers never parse stderr prose. A restore that binds file members
  warns loudly when a live coordinator is serving the workspace (warn,
  never refuse — restored writes land outside its grant flow). Duplicate
  checkpoint names are disclosed with the prior ids, never refused: names
  are labels, `status`/`restore` target an id. The CLI owns its durable
  state at `<root>/.coherence/workspace.db`. S3 members ride the Python API
  (bindings carry credentials; the CLI refuses cleanly and points there).

- **Packaged conformance corpus — `ccs.testing.substrate_conformance`,
  now with a workspace family.** The substrate conformance kit moved from
  the test tree into the installable package, so foreign implementations can
  consume it as a dev dependency. New `WorkspaceConformanceBinding`
  protocol: implement it, declare capabilities honestly
  (`declares_versioned` / `declares_pinnable` /
  `declares_restart_survival`), and the suite runs **MUST-MATCH** scenarios
  every implementation must reproduce (one-winner restore arbitration,
  torn-cut detection, bounded termination, restore-as-forward-commit,
  ABSENT-is-a-fact) plus **DECLARED** scenarios pinned to the binding's own
  declarations — passing is by observable outcome, never by mimicking
  internals. The corpus imports and runs **without pytest**; the new
  `conformance` extra (`pip install "agent-coherence[conformance]"`) adds it
  so skipped scenarios report as skips under your own test runner.

- **`formal/tla/WorkspaceVersion.tla` — restore registration
  model-checked, in the CI sweep.** The seventh spec in the `tla-check`
  matrix. Models the restore-registration split (all-or-nothing commit for
  written file members; manifest-side records for deletes; the empty
  write-set path) and checks `NoPartialRestoreRegistered`,
  `NoVersionRegression`, and `ExactlyOnceRegistration` — including the
  crash-resume windows — on every push.

- **`CoherentObject` (S3) — additive version-axis extensions.** The shipped
  ETag CAS surface is unchanged; alongside it the binding now captures the
  S3 versionId from the same read/write responses (`read_versioned` /
  `cas_write_versioned`), reads a pinned historical version
  (`read_pinned`), deletes (unconditional-latest — minting a delete marker
  on a versioned bucket), and sets/queries/releases **legal holds** per
  version (`set_legal_hold` / `legal_hold_status` / `release_legal_hold`)
  with typed errors for unversioned buckets and missing Object Lock. A
  deterministic local S3-semantics fake (`ccs.testing.s3_local`) models
  exactly the verified subset for offline tests and demos.

- **Registry schema v5 — durable workspace-checkpoint tables.** New
  `workspace_checkpoints` + member tables (manifest header, per-member
  pointer/fingerprint/tier/pin/outcome state, restore progress), written in
  one transaction per registration. The v4→v5 migration runs in a single
  transaction, and the v3→v4 step now stamps with a fixed literal instead
  of the moving current-version constant — a v3-origin database walks
  v3→4→5 landing every schema at its correct stamp (regression-tested,
  including kill-mid-migration recovery).

### Changed

- **`atomic_publish`'s foreign-edit boundary is now named and test-pinned.**
  The multi-file publish path is version-OCC against the coordinator and
  never re-reads disk between the caller's read and materialization, so an
  edit that bypasses the volume entirely (a human in an editor, a formatter)
  is invisible to it and gets overwritten — while plain `write()` denies
  that same edit via the foreign-edit guards and a single-member publish
  wedges on its hash-checked comparand read. No behavior changed; the
  boundary is now stated in the API docs, the guide's scope notes, and the
  README, with a regression test pinning the asymmetry. Use `atomic_publish`
  only for file sets whose every contending writer goes through a volume.

### Fixed

- **`gate()` now HOLDs when the grant its input was read under is gone — not
  only when the version moved.** The effect-ordering wrapper's re-validation
  compared versions alone, and the version answers only "is the value still
  the one `decide` saw" — it never asks "is the grant it was read under still
  standing". A coordinator sweep that reclaims a stalled holder's grant
  advances the artifact's ownership generation **without** a version move, so
  a reclaimed (zombie) holder's escaping effect — the webhook, the deploy,
  the opened PR — fired straight through the gate on revoked authority; in
  strict mode it even fired through the deny (the deny's summary still
  carried the unchanged version, and the denied-read marker was discarded).
  This is the same distinction the v0.9.1 read-generation fence already draws
  at the commit seam, now applied at the effect boundary. `gate()` captures
  the `(version, owner_generation)` pair at decision time — one pair-atomic
  registry snapshot (`get_artifact_and_generation`, on both registry arms), so
  a concurrent sweep can never tear it — re-reads the pair at the boundary,
  and HOLDs if **either** moved. Fail-closed on both comparands: an
  unconfirmed version (`0`, degraded) or an unconfirmed generation (`None` —
  a strict deny, a degraded read, or an older coordinator daemon from before
  this fix) HOLDs loudly instead of reverting to the generation-blind check.
  `StaleView` now carries `expected_generation` / `current_generation`
  alongside the version pair (all default `None`), and the reclaim HOLD is
  recognizable: versions equal, generations apart ("grant reclaimed …
  version unchanged"), and every HOLD class carries a typed `hold_cause` so a
  caller branches on a value rather than on prose. The causes are honest about
  their own limits: five are specific and recoverable, while
  `generation_unconfirmed` is the residual bucket — retry first, and let a HOLD
  that survives a successful `reacquire()` be what points at the daemon. The pre-read response carries the pair only on the new
  `want_owner_generation` request opt-in — every shipped response shape is
  byte-unchanged for exact-shape status clients. Model-checked:
  `formal/tla/EffectGate.tla` proves `NoStaleAdmit` (the gate never admits an
  effect whose captured pair had moved as of the re-validate read — scoped to
  the re-validate point; the residual re-validate→fire window stays
  disclaimed and model-visible). Surfaced by an external practitioner running
  a step-granular bounded read fence; the v0.11.0 entry's "orders effects on
  the inputs they were computed from" was honest only about the value axis,
  never the authority axis. Run it:
  `python -m examples.gate_effect_ordering.main` (the reclaimed-lease act:
  version unchanged, authority revoked, deploy held). Docs: guide § `gate()`;
  README § Effect-ordering gate.

## [0.13.0] - 2026-07-19

### Added

- **BYO-substrate bindings — `CoherenceSubstrate` contract, `CoherentRow`
  (Postgres), `CoherentObject` (S3).** Coherence over shared state that lives in
  a store *you already run* — a Postgres row, an S3 object — instead of a store
  this library ships. The coordinator holds only coherence metadata (a monotonic
  version, per-agent MESI state, a fixed-width `content_hash`, an opaque
  substrate token); it never holds your bytes. A native conditional write
  (`UPDATE … WHERE version = ?`, S3 `If-Match`) already rejects a single lost
  update *at the moment you write* — the bindings add the cross-agent layer on
  top: a peer's commit marks your cached read **stale**, so your next
  binding-mediated read or write is denied *before* you act on state that
  already moved, and every substrate speaks the same typed conflict and the same
  `reacquire()` recovery. Ships with: the **Coherence Manifest**
  (allowlist-of-forms secret handling, resolved-address SSRF deny, tier
  visibility), **capability tiers** with a never-ship-a-store floor,
  coordinator-mediated cross-agent wiring (pull invalidation, two-part commit,
  divergence detection), offline demos (`examples/coherent_row`,
  `examples/coherent_object` — run `--baseline` first to watch the unguarded
  clobber), and a tier-honesty conformance kit. Install via the new extras:
  `pip install "agent-coherence[coherent-row]"` / `"agent-coherence[coherent-object]"`.
  Docs: [`docs/usage/byo-substrate.md`](docs/usage/byo-substrate.md), README
  § BYO substrate, guide API reference. Single-host scope unchanged.

- **Subagent identity (Claude Code adapter) — subagents as first-class
  coherence peers.** A Claude Code subagent's hook payload carries the parent
  `session_id` plus a distinct `agent_id`; folding both into the identity
  derivation gives each subagent its own coherence identity — correct
  `last_writer` attribution and sibling-collision detection, instead of every
  subagent blending into the parent session. With no `agent_id` the derivation
  is byte-identical to before, so main-thread behavior is unchanged. A new
  `subagent-stop` hook-client subcommand maps Claude Code's `SubagentStop`
  event to a scoped release of just that subagent's grants (`agent_id`
  required — absent it skips rather than stripping the parent's grants
  mid-session). The identity fold is mirrored byte-for-byte by the Node
  backend; parity is pinned by new protocol-corpus fixtures
  (sibling collision, attribution, scoped release).

- **Three lead-use-case demos** — runnable, offline, exit-0-gated:
  `examples/rag_stale_memory` (an agent caches a memory record, a peer appends
  a fact, the agent's stale write-back erases it — `broken.py` loses the
  update; `fixed.py` denies the stale write, reacquires, re-applies, and both
  facts survive), `examples/ci_merge_gate` (three clean PRs, three green CI
  runs, one broken product: a merge validated against a base SHA a peer
  already moved; `gate()` holds the merge and re-fires on the fresh base), and
  `examples/gate_effect_ordering` (a deploy planned from a base that moved
  before it fired; `gate()` holds and re-plans).

- **MCP Registry publish workflow (`.github/workflows/publish-mcp.yml`).**
  Publishes `server.json` to the Official MCP Registry via GitHub OIDC —
  repository identity, which is what grants the org namespace; the interactive
  `mcp-publisher login github` device flow cannot see org membership and only
  grants a personal namespace. Runs on `release: published` (after the PyPI
  job, so the package is live before the registry validates it) with a
  `workflow_dispatch` manual path, and syncs the manifest version from the
  release tag.

- **CCSStore read-side demo — `examples/ccsstore_read_side/`.** A three-act,
  offline, deterministic demo that makes the read/write split legible: Act 1
  shows the shipped read-side guarantee (a peer's commit invalidates the
  cached view, so the next `get()` is a fresh miss serving the new version —
  never a stale hit); Act 2 shows the documented boundary (`put()` is not
  version-CAS — a stale write-back lands, silently erasing the peer's update);
  Act 3 routes the same intent through `store.core.write_cas`, re-applying it
  against the freshly read version so nothing is lost. Runs via
  `python -m examples.ccsstore_read_side.demo` (or `uv run demo.py`
  standalone); exit 0 iff every invariant held, so it doubles as a CI gate.
  Tests: `tests/test_ccsstore_read_side_demo.py`.

### Fixed

- **MCP Registry namespace casing — `server.json` and the PyPI ownership tag.**
  Both used `io.github.cohexa-ai/…`, but the registry derives the namespace from
  GitHub's canonical organization name and grants `io.github.Cohexa-ai/*`, so
  publishing was rejected with a 403. Both now read
  `io.github.Cohexa-ai/stale-write-guard-fs`. The `mcp-name:` tag is matched
  case-sensitively against the README of the *published* PyPI package, so the
  corrected tag only takes effect for releases from this one onward.

- **Guide examples table: two broken commands.** `examples.divergent_memory`
  and `examples.shared_knowledge_base` ship `demo.py`, not `main.py`; the
  documented `python -m examples.<name>.main` commands failed. Corrected to
  `.demo`.

## [0.12.0] - 2026-07-14

Atomic multi-artifact publish (commit a *set* of files all-or-nothing), the
gate-independent slice of the cross-host TLS + networked-backend groundwork, and
the MCP Registry manifest for the `stale-write-guard-fs` server. This is the
first release published from the **`Cohexa-ai`** GitHub organization; the default
single-host path is unchanged.

### Added

- **Atomic multi-artifact publish — `atomic_publish` / `commit_all`.** Commit a
  *set* of artifacts all-or-nothing: either every member's version advances as
  one unit or none does, so a torn commit (some files updated, others not) is
  never a reachable state — the N-artifact generalization of the optimistic
  `NoLostUpdate` guarantee. Single-host, one coordinator; all-or-nothing at the
  **coordinator commit** (disk materialization is best-effort staged-rename after
  the commit, and a rename failing partway raises a typed
  `PublishMaterializationError` naming exactly which files landed). Not rollback
  of already-escaped effects, and not cross-session write-skew prevention. The
  `NoPartialPublish` property is formally specified in
  `formal/tla/AtomicPublish.tla` (that spec is held out of the CI `tla-check`
  matrix; the six other specs still run on every push). Run it:
  `python -m examples.atomic_publish.main` (offline, deterministic).
- **TLS transport guards + backend atomic-boundary contract.** The buildable,
  gate-independent slice of the cross-host work — **no networked backend is
  built**; a routed production deployment stays experimental and demand-gated.
  Adds client-side TLS with fail-closed verification (an `https://` coordinator
  URL verifies the certificate; a plaintext bearer token to a non-loopback host
  is refused with a typed `InsecureTransportRefused` unless explicitly
  acknowledged), a coordinator-side fail-closed routed-bind guard, and a
  backend-agnostic atomic-boundary contract with a Tier-1 conformance kit that
  both the in-memory and SQLite registries pass.
- **MCP Registry manifest (`server.json`).** The manifest to publish the
  `stale-write-guard-fs` MCP server to the [Official MCP
  Registry](https://registry.modelcontextprotocol.io/) — PyPI package
  `agent-coherence`, stdio transport.

### Changed

- **Repository moved to the `Cohexa-ai` GitHub organization.** All in-repo
  references now point at `Cohexa-ai/agent-coherence`, and the MCP Registry
  namespace is `io.github.cohexa-ai/stale-write-guard-fs`. Old `hipvlady/…` URLs
  301-redirect. This is the first release published from the org's Trusted
  Publisher: wheels from v0.12.0 attest `Cohexa-ai/agent-coherence` (wheels
  ≤ v0.11.0 immutably attest `hipvlady/agent-coherence`; the verification steps
  in `docs/security.md` are now version-scoped).
- **Documentation accuracy + completeness pass.** Clarified that `CCSStore` is
  read-side coherence — `put` is not version-CAS and does not deny a stale
  write-back; write-side lost-update prevention is `CoherentVolume` / `write_cas`.
  Added `.github/SECURITY.md`, a worktree/workspace-boundary note, MCP
  multi-session semantics, and "when you don't need this" guidance; scoped the
  front-page headline to single-host and marked the event-bus networked
  transports as roadmap.

### Fixed

- Synced `uv.lock` with the declared optional-dependency extras (`dev`, `all`).

## [0.11.0] - 2026-07-02

A read-side consistency layer that prevents read-skew within a coordinated
session, a builder-facing `gate()` wrapper that orders effects on the inputs they
were computed from, and a fail-closed guard that refuses to send a bearer token
over plaintext HTTP to a non-loopback host. The default single-host loopback path
is unchanged; all cross-host behavior stays gated by `CCS_REMOTE_COORDINATOR`.

### Added

- **Read-side transaction snapshots (coordinator).** A session pins a consistent
  cut of the tracked artifacts and serves reads from that cut, so an agent that
  reads several artifacts never sees a torn mix of old and new versions (read-skew)
  even while other writers advance those artifacts in the background. Reads
  (`session_read`) are non-mutating and serve **only** from the pinned cut — an
  artifact that was not in the captured read-set is refused, never silently served
  from live state. Commits (`session_commit`) validate optimistically against the
  pinned base. Pins have a bounded lifetime backed by a heartbeat lease and a
  liveness sweep: a session whose heartbeat goes stale (or that is lost to a
  coordinator restart) fails **closed** with a typed "session invalidated" signal —
  never a fall-through to live state. Exposed over HTTP session endpoints with
  per-session identity, isolation, and caps, plus a content-free audit trail. This
  prevents read-skew; it does not add write-skew prevention (concurrent writers
  still resolve through version-CAS).
- **`gate()` — builder-facing effect-ordering wrapper.** `from ccs.adapters import
  gate`. Agents don't only overwrite files — they fire *effects* (a deploy, a PR, a
  shell command) computed from inputs they read earlier. `gate(vol, path,
  decide=..., effect=...)` captures the input's version at decision time, re-reads
  at the effect boundary, and fires the effect only if the input is unchanged —
  otherwise it holds the effect (raising `StaleView`) before it runs. Plain Python,
  so the same call drops into a LangGraph node, a CrewAI task, or a raw script
  unchanged. It *orders* effects, it does not roll them back (fires pre-effect,
  single-host, cooperative). Run it: `python -m examples.effect_gate.main` (offline,
  deterministic; add `--baseline` to see the stale fire it catches).
- **Fail-closed plaintext-bearer guard (cross-host mode).** The remote transport is
  plaintext HTTP — encryption is the operator's out-of-band responsibility (a
  WireGuard tunnel or a TLS-terminating proxy). The client now refuses to send its
  bearer token to a non-loopback host unless `CCS_REMOTE_INSECURE=1` acknowledges
  the link is secured out-of-band, raising a typed `InsecureTransportRefused`
  otherwise — turning a silent plaintext-bearer footgun into an explicit opt-in.
  Loopback is byte-unchanged and the default-off `CCS_REMOTE_COORDINATOR` gating is
  unchanged. It *reduces* the silent footgun; it does not guarantee encryption. Set
  the acknowledgement **narrowly** (per-invocation / per-compose-service), never in
  a persistent global shell profile.

### Changed

- **Registry contract extracted behind a Protocol.** The coordinator's
  durable-registry surface is now defined by a `RegistryBase` / `SqliteExtended`
  Protocol pair, so an alternative backend can conform structurally without
  subclassing. Internal refactor; no user-facing API change. The durable SQLite
  state store gains a schema migration for per-session owner isolation (existing
  databases migrate on open, preserving `0600` permissions).

### Fixed

- **`gate()` holds on an unconfirmed (degraded) version.** When the coordinator
  returns a degraded/unconfirmed version at the effect boundary, `gate()` now holds
  the effect (fail-closed) rather than firing on an unverified input; the `decide`
  input is validated up front.
- **`StaleView` exposes `expected_version` / `current_version` uniformly**
  (defaulting to `None`), so callers can inspect the version mismatch consistently
  across the read and gate paths.
- **Deterministic IPv6 handling in the transport guard.** IPv4-mapped IPv6 forms
  (`::ffff:127.0.0.1`) are classified as non-loopback deterministically (independent
  of the interpreter's patch version), and `CoordinatorEndpoint.base_url` brackets
  IPv6 literals (`http://[::1]:port`) so an IPv6 host yields a valid URL.

## [0.10.1] - 2026-06-24

A fully opt-in **cross-host coordination demo** (default-off `CCS_REMOTE_COORDINATOR`)
plus a library fix to the coordinator's Host-allowlist for IPv6 binds. The default
loopback path is byte-unchanged; all cross-host behavior is gated by the flag.

### Added

- **Cross-host coordination demo (`examples/cross_host/`), default-off.** Two
  clients coordinate one centralized coordinator across a host boundary: a stale
  write is denied by version-CAS *across the boundary* and the loser recovers via
  re-read + retry (slice 1, artifact-coordination); an effect gated on `config@vN`
  fires only when the config is unchanged and is held when it advanced (slice 2,
  effect-ordering). A `--baseline` negative-control mode runs the silent-lost-update
  and stale-effect-fire failures first, so the deny/HOLD is measured against its
  absence (`broken-must-lose AND fixed-must-prevent`). Loopback smoke runs anywhere;
  a Docker two-container runner (separate network namespaces, RFC-1918 bridge) and a
  Linux netns path exercise a genuine host boundary.
- **Opt-in remote-coordinator transport (experimental, demo-grade).** Gated entirely
  by `CCS_REMOTE_COORDINATOR` (default off): `CoherentVolume(remote_endpoint=…)`
  connect-only / never-spawn mode; a file-based bearer secret (`CCS_REMOTE_SECRET_FILE`,
  read with `O_NOFOLLOW`); a typed `RemoteAuthFailed`; and an
  `agent-coherence-coordinator --bind-host` flag with explicit RFC-1918/4193 bind
  validation plus a configurable Host-allowlist. Strict-only and fail-closed (deny /
  degrade / 401 / non-2xx all raise). The default loopback path is byte-unchanged.

### Fixed

- **Host-allowlist now parses bracketed IPv6 literals.** `verify_host` previously
  split on the first `:`, mangling `[fc00::1]:port` so every IPv6 Host was rejected.
  It now extracts the bracketed literal (rejecting junk after `]`), declines to trim
  whitespace/control characters, and matches IP entries on their normalized form so
  equivalent spellings resolve to the same allowlist entry. The loopback/IPv4 path is
  byte-unchanged and DNS-rebind protection is preserved (no aliased / IPv4-mapped /
  scoped / alt-radix spelling can admit a non-allowlisted host).

## [0.10.0] - 2026-06-23

Foreign-edit coordination on both the read and the write surface, plus the
`stale-write-guard-fs` MCP server. A managed file edited out-of-band (a human, a
script, a tool not on the coordinator) is now caught when an agent re-reads it
*and* when an agent writes over it.

### Added

- **MCP-C v1 — the `stale-write-guard-fs` MCP server.** A stdio
  [Model Context Protocol](https://modelcontextprotocol.io) server
  (`pip install agent-coherence[mcp]`; `stale-write-guard-fs` console script) that
  exposes the shipped single-host `CoherentVolume` coordination to any MCP client
  over five tools: `swg_read`, `swg_write`, `swg_reacquire`, `swg_write_cas`
  (single-shot version-checked CAS), and a 3-state `swg_status` (`on` / `off` /
  `unknown`). Per-session coordinator binding; a URI→key validator that rejects
  path traversal, `.coherence` access, and symlinks resolving into `.coherence`
  (info-disclosure); a typed deny-contract mapper that renders coherence terminals
  (e.g. `stale_view`) with `recover: reacquire`; fail-closed on IO errors.
  Strict / managed-path scoped. Ships with a red→green front-door demo (with a
  negative control); the MCP suite runs in CI (skipped on installs without the
  `mcp` extra).
- **Read-time foreign-edit deny (`on_stale_read`).** A SHARED holder that re-reads
  a managed file whose on-disk bytes changed out-of-band is now denied in strict
  mode — promoting the prior fail-open `hash_differs` advisory to an enforced deny.
  Opt in client-side with `CoherentVolume(on_stale_read="raise")` to surface it as
  `StaleView`; recover via `reacquire()`. A benign self-commit→disk-write lag
  window is suppressed (`shared_foreign_lag_suppressed_total` counter) so an
  instance never denies its own just-written bytes.
- **Pre-write content-CAS (`on_stale_write`).** `CoherentVolume(on_stale_write=…)`
  denies a write that would clobber a foreign / out-of-band edit (the managed file
  on disk changed since this instance last read/wrote it), surfaced as `StaleView`;
  recover via `reacquire()`. Plumbed through `install()` / `coherent_workspace()`.
  The MCP `swg_write` tool surfaces it as a typed `stale_view` deny.
- Vendor-neutral example demos: a shared-knowledge-base lost-update demo and a
  divergent-session memory-coherence demo (`examples/`).

### Changed

- **`CoherentVolume.write()` now guards by default** (`on_stale_write="raise"`): a
  write to a managed path whose on-disk bytes changed out-of-band since the last
  read/write raises `StaleView` instead of silently overwriting. Set
  `on_stale_write="allow"` to restore the prior clobber. (`write()` already raised
  `StaleView` on the INVALID-stale pre-edit; this extends it to the foreign-edit
  case.)
- **Strict mode now enforces read-time foreign-edit detection** (server-side): the
  coordinator denies a SHARED holder's re-read of a managed file whose supplied
  content hash diverges from the canonical, where it previously only advised. A
  behavior change for strict-mode deployments only; non-strict paths are unaffected.

## [0.9.3] - 2026-06-14

### Added

- **Bounded, durable version retention + read-at-version.** The coordinator can
  retain a bounded history of committed artifact versions and serve any retained
  `(artifact, version)` through `CoordinatorService.read_at_version(...)`,
  returning a typed `VersionedContent` or a `VersionedReadRejection` over six
  wire-stable reasons. Opt in per registry with `RetentionPolicy(max_versions=K,
  max_age_seconds=T)` — **off by default**. The in-memory registry retains in
  process; `SqliteArtifactRegistry` retains durably across a coordinator restart
  for in-process embedders, behind the store's first real schema-version bump
  (v1 → v2, applied automatically and atomically; durable content storage is
  opt-in and flips no existing deployment silently). `agent-coherence-replay
  resolve --db <state.db> --artifact <path|uuid> --version <n>` reads bytes at a
  version from a stored coordinator, content-safe by default (metadata only
  unless `--include-content` / `--output-file`). Read-at-version is an
  off-protocol read — it grants no MESI state and captures no read-generation
  fence claim. Formally modelled in `formal/tla/Retention.tla`
  (`NoCollectedRead` + a versioned-read-is-a-no-op action property), wired into
  `make tla-check`.
- **Reproducible temporal-cost sweep + token/$ translation** (benchmark tooling,
  no library API change). The change-rate × answer-sensitivity sweep
  (`tools/run_cost_sweep.py`) gains `--rates/--sensitivities/--runs` so a refined
  grid reproduces from committed code; the pre-registered savings-regime verdict
  is recorded in `benchmarks/cost_preregistration.md` (PASS at n=50, crossover
  r≈0.31). `tools/cost_to_tokens.py` translates the re-fetch-avoided proxy into
  input-token + prompt-cache dollar terms under explicit, labeled assumptions.

### Changed

- **`SqliteArtifactRegistry(retain_versions=True)` is now supported** —
  previously it raised `NotImplementedError`. Callers that relied on that raise
  as a feature gate ("durable retention impossible here") no longer get the
  signal from the constructor; consult `retention_meta()` (the persisted
  `(enabled, policy)` surface) or the new `RetentionPolicy` parameter to detect
  and control durable retention. Content bytes now land in `state.db` when (and
  only when) this flag is on — see `docs/security.md` for the 0600 posture.
- **`commit_cas(..., content=None)` under retention no longer records the prior
  body under the new version.** The old behavior silently retained the STALE
  previous body as the new version's snapshot (history poisoning, observable
  only through retention reads). A `content=None` WIN now records nothing for
  the new version: `get_content_at_version(new_version)` returns `None` and
  `read_at_version(new_version)` (once it is history) rejects `not_retained`.
  Relatedly, `get_content_at_version` is now annotated `str | bytes | None` on
  both registries — bytes bodies round-trip as `bytes` (they always did on the
  in-process path; the annotation was wrong).

### Fixed

- **Watchdog late-completion phantom grant / late grant-revocation.** When
  a coordinator hook handler exceeded its 4s watchdog and returned
  `degraded: true`, its work kept running in the pool and its registry mutation
  could land afterward — the agent could be left holding an `EXCLUSIVE` grant it
  never saw (and its peers silently invalidated), or a late `session-stop`
  release could revoke a grant the registry had since handed to the next
  session. This was detection-only (`watchdog_late_completion_total`). The
  mutating handlers (`pre-edit`, `post-edit`, `post-edit-cas`, `session-stop`)
  now thread a per-request abort token into `CoordinatorService.write` /
  `invalidate` / `commit` / `commit_cas`; the watchdog sets it on timeout, and a
  new `registry.abort_guard` checks it the instant the late work wins the
  registry write lock (the reentrant `RLock` that serializes all mutations),
  raising `WatchdogAbandoned` so the mutation never lands. This closes the
  dominant case (work blocked on the lock under contention). A new
  `watchdog_late_aborts_total` counter (in `/status?detail=metrics`) records
  when the guard fires. Residual (documented): a `BEGIN IMMEDIATE` that begins
  after the check and then blocks on cross-process SQLite contention is still
  observed by `watchdog_late_completion_total`; the complete fix
  (response-and-visibility atomicity) is deferred to a fencing redesign.
- **Watchdog-degraded reads no longer silently pass as verified-fresh.**
  When a `pre-read` / `pre-bash` / `pre-grep` handler exceeded its watchdog
  (e.g. its task burned the budget waiting in the executor queue under SQLite
  contention), it returned `{status: "fresh", degraded: true}` with no
  `hookSpecificOutput` — so the staleness check that never ran was
  indistinguishable from a confirmed-fresh read, and the model saw no warning.
  The degraded read envelope now carries an advisory `additionalContext` (the
  hook client passes it straight through) stating that freshness is unverified
  and the file should be re-read if shared. `status` stays `"fresh"` for wire
  back-compat. (Unbounded handler concurrency was already bounded by the
  handler-concurrency semaphore + watchdog queue-depth gate; this addresses the
  remaining *silent* suppression. Coupling the per-request deadline to dequeue
  time, so queue wait doesn't consume the work budget, is a separate deferred
  improvement.)
- **Coordinator spawn/idle lifecycle hardening.**
  - **`rm -rf .coherence/` during coordinator construction.** The
    spawn-or-join loop revalidated the `server.pid` inode before acquiring the
    flock, but an external `rm -rf .coherence/ && recreate` landing during
    `CoordinatorHTTPServer` construction (SQLite open + TCP bind, >300ms cold)
    left the winner about to write the port into an orphaned `server.pid` that
    no concurrent reader could see — losers read the recreated, port-less file
    and degraded. The winner now re-validates the inode after construction and
    immediately before writing the port; on mismatch it tears down the
    just-bound coordinator (freeing the socket) and recovers on a fresh inode.
  - **Idle/uptime now use a monotonic clock.** `idle_seconds` and
    `uptime_s` were computed from `time.time()` deltas, so an NTP step or a
    suspend/resume could misfire idle shutdown early or defer it. Both now use
    `time.monotonic()`; `time.time()` is reserved for operator-facing absolute
    timestamps.
  - **Thundering-herd loser degrade is now observable.** When the loop
    exhausts its inode/retry budget under a cold-start herd and returns `-1`,
    a per-reason process-lifetime counter (`get_spawn_join_exhaustion_total()`
    / `_by_reason()`) records it — surfacing the otherwise-silent degrade and
    keeping the herd-exhaustion reasons distinct from the dying-coordinator
    probe failure. The retry budget itself is unchanged (a deterministic retune
    is deferred pending real-world p99 cold-start data).

## [0.9.2] — 2026-06-11

### Fixed

- **`CoherentVolume.write_cas` on-disk lost update under high same-key
  contention.** Surfaced by the concurrent-writers demo in CI (≥5 concurrent
  `write_cas` writers): the stale-deny recovery inside `write_cas` paired the
  bytes from `reacquire()` with a version comparand resolved by a *separate,
  later* read — and `reacquire()`'s read left the re-minted identity SHARED, so
  that follow-up read hit the coordinator's fresh-SHARED pre-read branch, which
  returns the version **without** re-checking the disk bytes' hash. A peer
  commit landing between the two reads paired STALE bytes with a FRESH version;
  the commit-CAS checks only the version, so `make_content` derived from the
  stale bytes and *won* — silently dropping the peer's update on disk (the
  protocol-level `NoLostUpdate` invariant held: the version-bump count was
  right, but the persisted value was wrong). Fixed by re-minting identity
  WITHOUT a read on every retry (`_remint()`), so each attempt's comparand
  `(bytes, version)` pair comes from ONE hash-checked None-state read; a
  stale-bytes/fresh-version split is now structurally unrepresentable, and a
  lagging-disk read is denied and retried rather than committed. The denied
  read no longer counts against the commit budget (`MAX_CAS_REACQUIRES` keeps
  its documented "total commit attempts" meaning); a never-clearing view is
  separately bounded by a consecutive-denied-streak limit, which also replaces
  the previous (misdiagnosed) "coordinator may be wedged" raise — that state is
  the transient disk-write-after-commit window, and now retries. Both
  terminals are typed (`CasRetriesExhausted` / `CoherenceError`); `write_cas`
  never returns success without its update landing. Regression:
  `tests/test_concurrent_writers_demo.py::test_fixed_under_higher_contention_holds_the_honest_invariant`.
- **Pre-read fresh-path `version` dropped when a preemption notice was
  surfaced** (`/hooks/pre-read`). The notice-surfacing wrapper rebuilt the
  fresh response as a literal dict, discarding the additive `version` field
  (and the new `hash_differs` field) whenever the reader had a pending
  preemption notice. An OCC writer sourcing `expected_version` from such a
  read fell back to `0` and burned one `version_mismatch` CAS round-trip
  before retrying — fail-safe, but wasteful after any preemption (a peer
  pre-edit or the stable-grant sweep). Fixed by spreading the `work()`
  payload so additive fresh-path keys survive notice attachment; the
  single-consumer notice-drain semantics are unchanged. Regression:
  `tests/test_claude_code_coordinator_server.py::test_a1_fresh_with_notice_preserves_version_field`.

### Added

- **Fresh-SHARED hash-mismatch signal** (`/hooks/pre-read`): a SHARED holder
  whose supplied `content_hash` mismatches the recorded artifact hash now gets
  an additive `hash_differs: true` field on the fresh response, and the
  coordinator bumps a new `fresh_shared_hash_mismatch_total` counter
  (`/status?detail=metrics`). Previously the fresh-SHARED fast path returned
  the version comparand with no validation — only INVALID/None-state reads
  were hash-checked. A peer commit would have left the session INVALID, so a
  mismatch implies an out-of-band write or commit→disk-write lag; the signal
  makes that observable. Warn-mode semantics unchanged: the read is still
  allowed, the key appears only when the mismatch fires, and sentinel
  recorded hashes (`""` seeds, `"f" * 64` launch-gate injection) never fire
  it.
- **Concurrent lost-update demo** (`examples/concurrent_writers/`): a true-race
  reproduction of the v0.9.1 commit-CAS write path. Two threads update a shared
  total concurrently; `broken.py` loses an update (last writer wins over a plain
  file), `fixed.py` runs the identical race through `CoherentVolume.write_cas` and
  preserves both (the loser is told `version_mismatch`, re-mints identity +
  re-reads, and re-applies on the winner's value via its `make_content` closure).
  The rung-2 (concurrent, single-host) analog of the rung-1 sequential
  `examples/coherent_volume` demo — it surfaces the race the invalidation-deny
  model cannot catch. Offline; the fixed case spawns a local coordinator
  subprocess. Run: `python -m examples.concurrent_writers.main`. Tests:
  `tests/test_concurrent_writers_demo.py`.

## [0.9.1] — 2026-06-10

Two write-correctness mechanisms land, both model-checked with TLA⁺: an
**optimistic commit-CAS write path** (`NoLostUpdate`) and a **read-generation
fence** (`NoStaleApply`).

**Optimistic concurrency (commit-CAS).** `CoordinatorService.commit_cas` and
`AgentRuntime.write_cas` commit a write only if the artifact version still
equals the version the writer read. Concurrent same-key writers resolve to one
winner; losers get a typed, retryable `ConflictDetail` (`version_mismatch` /
`other_holder`) instead of a silent lost update. The cross-process path ships
as the coordinator's `/hooks/post-edit-cas` endpoint plus
`CoherentVolume.write_cas` (bounded reacquire-and-retry, fail-closed). A caller
invalidated between its read and its CAS gets the stable
`caller_in_transient_state` reason — a lost race, not corruption. Spec:
`formal/tla/OCC.tla`.

**Read-generation fence.** Closes the reclaim-zombie window a version check
cannot see: a writer whose grant was evicted (crash-recovery sweep or the
transient-timeout fail-safe) can no longer land a commit while the version is
unchanged. Each artifact carries an `owner_generation` bumped on every
coordinator-side eviction; every claim captures a server-side
`read_generation`; both commit paths reject a superseded claim atomically with
the version persist — `StaleReadGeneration` on the pessimistic path,
`ConflictDetail` (`stale_read_generation`) on the CAS path; both retry-eligible
after a fresh read. No public write API accepts a generation argument
(CI-enforced). The SQLite schema gains the fence columns additively: pre-fence
databases upgrade in place on open, and older binaries can still open upgraded
databases. Spec: `formal/tla/Fencing.tla`.

**`CoherentVolume` fixes.** `write()` no longer skips the disk write when its
cached hash matches but the on-disk bytes diverged; and the EXCLUSIVE grant is
released on any error in the post-grant window, so an `OSError` mid-write can
no longer orphan a grant.

**Hardening and docs.** The replay recorder creates its session directory with
mode `0o700`. The README now leads with the verified guarantee set, and
`formal/tla/README.md` documents all four specs (MESI, CrashRecovery, OCC,
Fencing) with CI budgets and mutant-testing recipes.

## [0.9.0] — 2026-06-07

The first minor release since the v0.8 series. Three themes: the crash-recovery
default flips **ON**, a new **CoherentVolume** shared-workspace adapter, and a
temporal source-drift **cost benchmark**.

**Crash-recovery default flips ON.** Completes the deprecation cycle begun in
v0.8.3: `CrashRecoveryConfig().enabled` changes from `False` to `True`, so a bare
`CCSStore()` / `CoherenceAdapterCore()` now reclaims stale `MODIFIED`/`EXCLUSIVE`
grants automatically. Operators who depend on the v0.8.x default-disabled behavior
**must pass `CrashRecoveryConfig(enabled=False)` explicitly** to opt out.

### Changed

- **Breaking default — crash recovery is now ON.** `CrashRecoveryConfig.enabled`
  flipped `False` → `True`. Bare `CrashRecoveryConfig()`, `CCSStore()`, and
  `CoherenceAdapterCore()` now run the reclamation sweep. **Migration to keep
  v0.8.x behavior: pass `CrashRecoveryConfig(enabled=False)` explicitly.**
- **Default thresholds retuned** from simulation-anchored to batch-tick-realistic
  values: `heartbeat_timeout_ticks` 10 → 120, `max_hold_ticks` 1000 → 900. The old
  values remain settable explicitly. Calibrated so a bare `CCSStore` under realistic
  LLM workloads does not false-reclaim live agents. Benchmark token reductions are
  unchanged — see [`benchmarks/results/v0.9.0/attestation.md`](benchmarks/results/v0.9.0/attestation.md).
- **Migration caveat — `lease` strategy with `lease_ttl_ticks` ≥ 900.** Because the
  default is now enabled, the composition rule (`max_hold_ticks` must exceed the
  strategy's inspectable lease TTL) is enforced at construction for bare `CCSStore()`
  / `CoherenceAdapterCore()`. A `lease` strategy with `lease_ttl_ticks` ≥ 900 (the new
  default `max_hold_ticks`) now raises `ValueError` at startup where v0.8.x silently
  skipped the check. Fix: pass `CrashRecoveryConfig(max_hold_ticks=…)` above your lease
  TTL, or `CrashRecoveryConfig(enabled=False)`.
- **Breaking — state-log byte-identity inverted (direction only).** A state-log produced with
  the `crash_recovery` block omitted is now byte-identical to one with an explicit
  `{enabled: true}` block, and diverges from `{enabled: false}`. CI that gates on
  state-log byte equality against v0.8.x output must now set `enabled=False`
  explicitly. The contract itself is unchanged — only which default it maps to.

### Added

- **Rate-limited reclamation sweep wired into `CoherenceAdapterCore`.** `read()` /
  `write()` invoke a thread-safe `_maybe_sweep(now_tick)` after recording the
  heartbeat; it reclaims stale grants at most once per `heartbeat_timeout_ticks // 2`
  ticks. `CCSStore.batch()` inherits once-per-batch sweep semantics from its shared
  per-batch tick — no separate state. The sweep is best-effort: a failure is logged
  and never crashes the adapter's read/write path.
- **Per-instance reclamation diagnostic.** The first time an adapter instance
  reclaims, it logs a one-shot `WARNING` on the `ccs.adapters.base` logger with
  structured `extra` fields (`trigger`, `agent_id_short`, `artifact_id_short`,
  `reclaim_count`); a companion `DEBUG` carries full UUIDs. Field names are stable
  for the v0.9 series. See the [crash-recovery guide](docs/guide.md#crash-recovery).
- **Transitional first-use warning.** The first `CrashRecoveryConfig` construction
  per process emits a one-shot `RuntimeWarning` naming the default change — a
  migration heads-up for anyone upgrading straight from v0.8.2 who skipped the v0.8.3
  `DeprecationWarning`. Removed in v0.10.0.
- **`CoherentVolume` — sequential coherence for a shared agent workspace**
  (`ccs.adapters.CoherentVolume`, plus `coherent_workspace()` / `install()` /
  `uninstall()`). An out-of-process coordinator client that gives multiple agents on
  one host, sharing files in a workspace, a coherent `read` / `write` / `reacquire`
  surface over the shipped local-HTTP coordinator (strict-mode `INVALID`-deny over
  SQLite-WAL). `write()` acquires EXCLUSIVE or **fails closed** when a peer commit has
  invalidated the writer; `reacquire()` recovers via a fresh identity + mandatory
  fresh read; writes are atomic (`tmp → fsync → os.replace`). An opt-in `install()` /
  `coherent_workspace()` shim patches `open()` / `pathlib` for no-call-site-change
  coordination (demo-grade). Scope: prevents stale-overwrite lost updates
  (single-spawner, sequential-conflict); concurrent-write serialization and
  multi-host are out of v1. Demo: `python -m examples.coherent_volume.main`.
- **Temporal source-drift cost benchmark.** A simulation-based, cost-only measurement
  (no LLM, no correctness oracle) of how many re-fetches/re-embeds coherence-gating
  avoids when an external source changes between an agent's turns, swept over
  change-rate × answer-sensitivity. Adds a flag-gated source-mutation step to
  `SimulationEngine` (default off; byte-identical when off, dedicated RNG),
  `BlindCacheStrategy` (the never-refresh cost floor), `source_refetches` /
  `wasted_refetches` metrics, `tools/run_cost_sweep.py`, and a CI drift gate
  (`make cost-benchmark-check` against `benchmarks/expected_cost.json`).

### Removed

- The v0.8.3 deprecation machinery: the falsy `_DefaultEnabledSentinel`, the
  bare-construction `DeprecationWarning`, and the internal `_default_disabled_config`
  helper. Bare `CrashRecoveryConfig()` is safe again — it now means "enabled".

## [0.8.4.3] — 2026-06-06

A patch release completing the `ccs-diagnose` heatmap report improvements
started in v0.8.4.2. No API, core-protocol, or adapter changes.

### Changed

- **`ccs-diagnose` Per-Artifact Heatmap note now bridges the two ranking
  criteria.** When the highest-rework artifact (Section 2, "The Event That
  Matters Most") differs from the highest-coordination-signal artifact
  (Section 3, heatmap row-1), a new sentence in the heatmap note explains
  that Section 2 ranks by rework impact (`divergent_reads`) while Section 3
  ranks by multi-writer coordination signal. Prevents reader confusion when
  comparing the two panels in a shared report.
- **Sort-key secondary difference documented.** `_build_heatmap_display_rows`
  and `ownership._row_sort_key` share the multi-writer-first top bucket; the
  secondary sort keys differ intentionally (`-divergent_reads` vs
  `-total_reads`). The docstring now calls this out explicitly, and a new
  machine-checked regression test pins the shared invariant.
- **Minor template cleanup.** The writer-count display cell's redundant
  `>= 1` outer guard simplified to `> 0`.

## [0.8.4.2] — 2026-06-06

A patch release improving the `ccs-diagnose` HTML report's Per-Artifact
Heatmap. No API, core-protocol, or adapter changes.

### Changed

- **`ccs-diagnose` Per-Artifact Heatmap ranks multi-writer artifacts first.**
  The heatmap previously ranked purely by `divergent_reads`, which surfaced
  single-writer artifacts — whose high `share` is expected pipeline ordering
  (readers handed the pre-write value) — above genuine *multi-writer*
  artifacts, the actual coordination signal. Display rows are now re-ranked
  multi-writer-first (mirroring the Ownership Map), gain a `writers` column
  with a `multi-writer` / `pipeline ordering` flag, and multi-writer rows are
  highlighted. This is a presentation-only re-rank at the render layer; the
  detection-layer ordering that drives the top-event callout and
  `_pick_top_event` is unchanged. Follows up the v0.8.4.1 `share` fix.

## [0.8.4.1] — 2026-06-05

A patch release fixing a display bug in the `ccs-diagnose` HTML report. No
API, core-protocol, or adapter changes.

### Fixed

- **`ccs-diagnose` Per-Artifact Heatmap `share` could exceed 100%.** The
  heatmap counted headline divergence *events* — which are ordered read
  *pairs* (`O(n²)`) — against the read *count*, so an artifact written late
  and read by many downstream nodes rendered shares like 600%, overflowing
  the CSS bar. `HeatmapRow.divergent_reads` now counts the distinct reads
  handed a divergent version (the `later_read` of ≥1 headline event), which
  is a subset of `total_reads`, so `share` is bounded to `[0, 100%]`. The
  report template also clamps the bar width and labels the column's
  witness-quality meaning. The headline-event count is unchanged and still
  drives the Reader-Pair Matrix.

## [0.8.4] — 2026-06-02

A patch release that adds the experimental OpenAI Agents SDK integration and
two packaging/UX fixes. The OpenAI Agents adapter is **experimental (0.x)** and
tracks the SDK's own 0.x surface; it brings coherence to the SDK `Session`
cache (the consistency probe found the OpenAI and Mistral Conversations *servers*
read-after-write consistent, so the coherence value lives on the readers'
caches, not the server). No changes to the core protocol, the existing
LangGraph / CrewAI / AutoGen adapters, or the v0.8.3 crash-recovery deprecation
cycle — the v0.9.0 default flip is still the next behavioral change.

### Added

- **OpenAI Agents SDK coherence adapter (experimental, 0.x).**
  `OpenAIAgentsAdapter` (`ccs.adapters.openai_agents`, re-exported from
  `ccs.adapters`) brings coherence to the OpenAI Agents SDK. Two surfaces:
  `wrap_session(...)` composes over the SDK `Session` four-method protocol
  (`get_items` / `add_items` / `pop_item` / `clear_session`) and returns a
  drop-in `CoherenceSession` that invalidates peers on mutation and exposes
  `peer_mutated_since_read()`; `run_hooks(...)` returns a `RunHooks` that tracks
  the active agent across handoffs and refreshes coherence at agent-start /
  tool-start. Constructor parity with the other adapters (`strategy_name`,
  `core`, `crash_recovery`, `on_error`) plus `heartbeat` / `recover`; scope is
  in-process multi-agent (v1). The coherence target is the **Session cache**, not
  the Conversations server — the consistency probe found the server consistent. See the
  [user guide](docs/guide.md#openai-agents-sdk-adapter-experimental).
- **New install extras:** `openai` (Conversations client + httpx), `openai-agents`
  (the adapter; pinned `>=0.17,<0.18`, composes `openai`), and `mistral`. `[all]`
  now includes `openai-agents` and `mistral`.
- **Conversations stale-read example** (`examples/conversations_stale_read/`): a
  deterministic, offline, no-keys reproducer of client-cache staleness over a
  consistent store, plus a live consistency probe (`probe.py`). The probe
  measured the OpenAI and Mistral Conversations servers read-after-write
  consistent (0 stale over 100 + 20 trials), which is why the demo isolates the
  client cache rather than the server.
- `CoherenceTopologyWarning` (`ccs.core.exceptions`, re-exported from
  `ccs.adapters`): emitted once when a server-side `conversation_id` is combined
  with a handoff, where the SDK disables handoff-history rewriting.
- `live_api` pytest marker for the paid OpenAI/Mistral live tests; excluded from
  the default `pytest -q` run (offline and free by default).

### Fixed

- The `otel` extra now also installs `opentelemetry-sdk`. The API package alone
  no-ops without an SDK, so OpenTelemetry metrics were not actually collected or
  exported when installing only `agent-coherence[otel]`.
- `agent-coherence-status` keeps the version column inline and prints a legend,
  fixing the wrapped/ambiguous status output.

## [0.8.3] — 2026-05-30

**First behavioral default-flip in the library's history.** v0.8.3 is a
deprecation-only release: it adds a one-shot `DeprecationWarning` to bare
`CrashRecoveryConfig()` construction announcing the v0.9.0 default flip
from `enabled=False` to `enabled=True`. **No behavior changes ship in
v0.8.3.** Downstream consumers get one release cycle to surface false-
reclaim issues under their own workloads before the flip lands.

This is novel for this repo — the only prior deprecation precedent
(`coordinator_uptime_s` rename + alias in v0.8.0) was a field rename, not
a behavior default change. Operators who depend on the v0.8.x
default-disabled behavior have two clear paths to silence the warning:

- **Recommended migration**: pass `CrashRecoveryConfig(enabled=True)` to
  opt in now and surface any false-reclaim issues under your workload
  before v0.9.0 ships.
- **Preserve current behavior**: pass `CrashRecoveryConfig(enabled=False)`
  explicitly. Crash recovery stays off; the warning stays silent.

The migration lands across two releases: v0.8.3 ships this deprecation
notice; v0.9.0 will flip the default and wire the crash-recovery sweep.

### Changed

- **Behavior change preview — v0.9.0 will flip
  `CrashRecoveryConfig().enabled` from `False` to `True`.** v0.8.3
  emits `DeprecationWarning` exactly once per process on the first
  bare `CrashRecoveryConfig()` construction. The warning names both
  silence paths (`enabled=True` opt-in or `enabled=False` opt-out) and
  the target release.
- The composition rule is unaffected: explicit
  `CrashRecoveryConfig(enabled=True, max_hold_ticks=…)` continues to
  validate against the longest inspectable strategy lease TTL via
  `validate_crash_recovery_config`. v0.9.0 will additionally retune
  `heartbeat_timeout_ticks` and `max_hold_ticks` from sim-anchor values
  (10 / 1000) to batch-tick-realistic defaults (120 / 900).

### Internal

- `CrashRecoveryConfig` distinguishes bare construction from explicit
  `enabled=False` via a *falsy* module-level sentinel default and a
  `__post_init__` normalization step that uses `object.__setattr__` to
  satisfy the `frozen=True` constraint. The sentinel is deliberately
  falsy so that any path which skips normalization — `importlib.reload`
  rebinding the module sentinel (gunicorn/uvicorn `--reload`, Jupyter
  autoreload), or a subclass `__post_init__` that omits `super()` —
  still reads as disabled rather than silently activating the sweep.
- The deprecation signal fires at most once per process (a thread-safe
  emit-once guard) on **two** channels: the `warnings` system *and* a
  WARNING-level log record on the `ccs.coordinator.service` logger. The
  second channel ensures the migration signal survives CPython's default
  `DeprecationWarning` filter, which suppresses warnings raised from
  non-`__main__` importers — i.e. virtually every SDK consumer. The
  sentinel, the guard, and the dual-channel emit are all removed in
  v0.9.0.
- A library-internal helper (in `ccs.coordinator.service`) lets
  library code paths (`ccs.simulation.engine`, `ccs.adapters.base`)
  construct the v0.8.x default-disabled config object without
  surfacing the deprecation warning to users. Removed in v0.9.0.
- Architecture-level regression gate
  (`tests/test_architecture.py::test_no_bare_crash_recovery_config_construction_in_src`)
  asserts no bare `CrashRecoveryConfig()` call sites exist in `src/`.
  Catches accidental re-introduction in future patches.

## [0.8.2] — 2026-05-28

Consolidated patch release covering both the v0.2 strict-mode track
(landed earlier on dev) and the LangGraph cycle replay tooling +
review-gated cluster (shipped to dev 2026-05-27 → 2026-05-28). Both
tracks are additive: new wire fields for v0.2 strict mode AND a new
CLI surface (`agent-coherence-replay`) + new module (`src/ccs/replay/`).
The `coordinator_uptime_s` deprecation alias from `0.8.0`
stays in place through `0.8.x`; its removal continues to be
targeted for a future minor bump per the original SemVer commitment.

### Added — LangGraph cycle replay tooling (2026-05-27 → 2026-05-28 on dev)

- **`agent-coherence-replay` console script** — invariant replay CLI
  that walks a captured coordinator session and reports breaches of
  the **Core 4 invariants** (single-writer, monotonic-version,
  stale-read, lost-write). Five flags: `--json`, `--invariant <name>`
  (repeatable, choices: `single-writer` / `monotonic-version` /
  `stale-read` / `lost-write`), `--quiet`, `--include-ambiguous`,
  `--ambiguous-threshold N` (default 10). Five exit codes:
  - `0` — clean OR all SKIPPED reasons opted out via manifest `streams=`
    (also: `BrokenPipeError` — consumer closed the pipe early)
  - `1` — ≥1 CONFIRMED invariant breach
  - `2` — ≥1 SKIPPED for a stream declared but absent on disk (capture-
    side bug)
  - `3` — trace error (`ManifestMissingOrUnreadableError`,
    `MultiInstanceTraceError`, `TraceCorruptionError`,
    `SessionDirectoryNotFoundError`)
  - `4` — internal error (uncaught exception; CLI bug — file an issue)
- **`CCSStore.record_to(path, *, streams=None, **kwargs)` classmethod
  context manager** — one-line LangGraph capture. Writes
  `manifest.json` + per-stream JSONL (`state_log.jsonl`,
  `content_audit_log.jsonl`) to `path`. Mandatory `streams=` opt-out
  for compliance-constrained partners
  (`streams={'state_log'}` produces a state-log-only trace; stale-read
  invariant emits `INVARIANT SKIPPED — content_audit_log not captured`
  at replay). `manifest.json` carries `schema_version: 0` (explicitly
  unstable until the 30-day partner-feedback retro).
- **`record_callbacks(path, *, accept_unverified=False, ...)` helper**
  in `ccs.replay.recorder` — low-level entry point for direct
  `CoherenceAdapterCore` callback wiring (CrewAI / AutoGen). Raises
  `UnverifiedAdapterCaptureError` unless `accept_unverified=True` is
  passed; emits a stderr opt-in warning naming the D+1 smoke-test
  roadmap item. `CCSStore.record_to` sets the flag automatically
  (CCSStore is the verified adapter in v1).
- **`src/ccs/replay/` module** — new package: `recorder` (capture
  context manager + `RecordingSession`), `loader` (streaming JSONL
  loader + heap-merge by `(tick, stream_kind, sequence_number)`,
  detects `MULTI_INSTANCE_TRACE` and `TRACE_CORRUPTION_DUPLICATE_SEQ`),
  `predicates` (Core 4 invariant checkers + AMBIGUOUS classification
  for same-tick read/commit collisions + SKIPPED dispatch for missing
  streams), `formatters` (human + JSON emit, NDJSON schema in
  `--json` mode), and `errors` (`ReplayError` base with two-tier
  semantic split: `ReplayConfigurationError` for API misuse,
  `ReplayTraceError` for trace structural defects — `_TRACE_ERRORS`
  tuple in the CLI handler is now `(ReplayTraceError, OSError)`).
- **`CoherenceAdapterCore` public introspection** —
  `agent_names_snapshot()` and `artifact_names_snapshot()` return
  fresh `dict[UUID, str]` copies for downstream consumers
  (replay-recorder manifest finalization uses these instead of
  reaching into private attributes).
- **Capture-time safety** — `RecordingSession.__enter__` refuses if
  `session_dir/manifest.json` already exists
  (`SessionDirectoryNotEmptyError`) to prevent silent
  multi-coordinator-instance interleave; `__enter__` also wraps the
  manifest write in try/except so opened stream writers don't leak
  fds on disk-full / permission-error failures.
- **AMBIGUOUS classification for stale-read** — same-tick
  read/commit collisions emit `STALE_READ_AMBIGUOUS` (suppressed from
  per-finding output by default; count always reported in summary).
  `--include-ambiguous` opts in; `--ambiguous-threshold N` triggers a
  prominent summary callout when exceeded.
- **`--json` error envelope** — when `--json` is active and a
  trace error fires (exit 3), stdout receives one final NDJSON line:
  `{"kind":"error", "exit_code":3, "exception":"<ClassName>", "message":"..."}`.
  Keeps stdout self-contained for `--json` consumers. Stderr prose
  retained for human log tailing.
- **`docs/guide.md` §Replay (v0.8.2+)** — LangGraph quickstart +
  CLI surface reference + machine-readable output schema description.
- **Tests** — 79 new tests across `tests/test_replay_recorder.py`,
  `tests/test_replay_loader.py`, `tests/test_replay_predicates.py`,
  `tests/test_replay_errors.py`, `tests/test_cli_coherence_replay.py`,
  and `tests/integration/test_replay_e2e.py` (incl. a real-LangGraph
  fixture e2e test). Suite at dev tip: 1451 passed, 2 skipped,
  architecture check clean.

### Added — v0.2 strict mode (Python coordinator)

- **Per-artifact strict-mode opt-in** via `.coherence/strict_mode.yaml`.
  An artifact is strict iff its path matches both the
  `tracked_paths` set AND the new `strict_mode_paths` globs. Empty
  strict_mode_paths preserves v0.1.1 warn-mode for every artifact.
- **Handler decision-flip in all 4 PreToolUse handlers** (Read,
  Edit/Write, Bash, Grep) — `permissionDecision: "deny"` with the
  static reason template `STRICT_MODE_DENY_REASON_TEMPLATE`
  fires when (strict + tracked + invalidated). First-time observers
  (state None on existing artifact) fall through to warn-mode allow
  per the semantic refinement during implementation.
- **`TERMINAL_DENIAL_CLASSES` security invariant** — module-
  level `frozenset` enumerating denial classes that must never be
  converted to `permissionDecision: "allow"`. All 6 allow-emission
  call sites route through `emit_allow()` which asserts the invariant;
  AST-based meta-test grep-counts call sites in `coordinator_server.py`
  + `hook_payloads.py` so a future contributor adding a new allow
  path is forced to extend the parameter list.
- **`agent-coherence-migrate-deny` CLI** — stricter sibling
  to `agent-coherence-migrate-rules`. STDOUT-only (never writes to
  settings.json), symlink-contained (canonical-path containment check),
  never invokes an LLM, never reads files outside resolved workspace
  root. Under-emit bias: only canonical phrasings trigger.
- **Strict-mode telemetry** —
  `strict_mode_denials_total`, `strict_mode_routed_around_via_bash_total`
  (routing pattern detector with 30s window),
  `audit_log_mode_drift_total` counters surfaced via
  `/status?detail=metrics`. Minimal deny-only audit log appended as
  JSONL to `.coherence/audit.log` (mode 0o600, no schema_version, no
  command bodies, no user content).
- **Cross-implementation protocol corpus** —
  `tests/protocol_corpus/` harness + 12 warn-mode + 8 strict-mode
  fixtures + opt-in `protocol_corpus` pytest marker + new
  `protocol-corpus` CI job. Catches Python ↔ Node coordinator
  wire-shape drift before it ships. Strict-mode fixtures are
  python-only (Node coordinator doesn't ship strict mode in v0.2).

### Changed

- **Hook payload builders** (`build_stale_response`,
  `build_collision_response`) now route through `emit_allow()` per
  the `TERMINAL_DENIAL_CLASSES` structural invariant.
- **Static deny-reason text** for strict-mode replaces v0.1.1's
  per-invocation-varying warn-mode prose. Falsification testing
  inverted the original "varied text bounds retries" hypothesis on
  opus; static text byte-identical across retries is the right shape.

### Plugin compatibility

- v0.2 of the [agent-coherence-plugin](https://github.com/Cohexa-ai/agent-coherence-plugin)
  consumes this library via its broad-beta launch package.
  The Node coordinator does NOT ship strict mode in v0.2 —
  strict-mode workspaces must use `coherence.coordinator_backend = "python"`.

## [0.8.1] — 2026-05-27

Single-fix patch.

### Fixed

- **`agent-coherence-track` / `-untrack` reject absolute paths.** The CLIs
  now normalize absolute paths that fall inside the workspace root to
  workspace-relative form before applying the server-side validator.
  Previously the validator rejected absolute paths outright, requiring
  callers to strip the workspace prefix manually even for paths the
  workspace clearly owns. Tracking paths outside the workspace remains
  rejected as before. (Equivalent fix landed on dev as commit `10f1e16`
  during the v0.2 strict-mode track; this 0.8.1 release ships the
  patch from main without dragging in the strict-mode work-in-flight.)

## [0.8.0] — 2026-05-23

**Stable release of the Claude Code plugin coordinator backend.** Promotes the `0.8.0a1` alpha pre-release to a final `0.8.0` after the v0.1.1 marketplace cohort + full code-review remediation pass landed. Both the coordinator HTTP surface and the wire contract are now considered stable through the `0.8.x` minor line; breaking changes will bump to `0.9.0` per SemVer.

### Added — Marketplace cohort

- **Watchdog hardening** — `busy_timeout=1500ms` per multi-statement transaction analysis; `/hooks/pre-bash` + `/hooks/pre-grep` with shlex-based path detection (closes the model-routing-around-Read finding); handler concurrency semaphore + queue-depth gate + three saturation counters.
- **Lifecycle hardening** — inode revalidation per retry (handles `rm -rf .coherence/ && recreate` mid-spawn races); in-flight handler drain on `shutdown()` (5s deadline before SQLite close); cold-start instrumentation surfaced via `coordinator.cold_start_duration_ms`.
- **Residual risk fixes** — `_agent_names` lock + public accessors; `ensure_secret` bounded `O_EXCL` retry (fail-closed); `/status` three-tier disclosure (`minimal` / `metrics` / `full` with `Coherence-Local-Operator: true` opt-in for the elevated tier); `_append_policy_yaml` `fcntl.flock` discipline; `MAX_REQUEST_BODY_BYTES = 64 KB` cap.
- **Telemetry** — per-endpoint counters (pre_read/pre_edit/post_edit/session_stop/pre_bash/pre_grep/policy_track/policy_untrack/status_total); product-signal counters (`intra_task_acquire_release_total`, `stale_warning_emitted_total`, `stale_warning_reread_total`); free-threading-safe via `threading.Lock`. New `coordinator_uptime_seconds` field (canonical) + `coordinator_uptime_s` deprecated alias for one release. `coordinator_backend` + `coordinator_version` fields for cross-backend dashboards.
- **`--self-test` smoke** — `agent-coherence-status --self-test` runs a four-step pre-read → pre-edit → post-edit → stale pre-read scenario against a live coordinator. Exit 0 on pass, 3 with actionable diagnostic on fail. Documented as the post-install validation step.
- **`--prepare-for-migration`** — `agent-coherence-coordinator --prepare-for-migration` enters a draining state that rejects new pre-edit (HTTP 503 with structured `migration in progress` error visible to the model), waits up to 5s for in-flight chains to complete, invalidates remaining M/E grants, then schedules shutdown. Eliminates the silent data-loss race when switching Python↔Node backends.
- **`agent-coherence-migrate-rules`** — scans CLAUDE.md for prose tool-class rules ("use rg, not grep", "never sudo") and proposes `permissions.deny` entries. Flag-only by default; `--apply` writes to `.claude/settings.local.json` after confirmation.

### Added — Stable-grant sweep preemption notice

`enforce_stable_grant_timeouts` now records a preemption notice for every reclaimed agent (using a sentinel `SWEEP_RECLAMATION_PREEMPTER_ID`). When the victim's post-edit eventually arrives, the enrichment path emits "your M/E grant was reclaimed by the coordinator sweep (heartbeat timeout or max-hold ceiling)" instead of a generic `CoherenceError` — eliminates a silent data-loss class for the alpha cohort's interactive workflows.

### Changed

- **`/status?detail=metrics`** is now the canonical surface for dashboard scrapers. The metrics-tier stability contract (additive in minor, removed only in major after one-release deprecation alias) is documented on `_handle_status`.
- **`StaleResponse` / `FreshResponse` / `PolicyUntrackResponse` TypedDicts** now match the actual wire shapes.
- **`_run_or_degrade` accepts `degraded_response`** so `{ok:bool}`-shape endpoints (pre-edit, post-edit, session-stop) return `{ok:True, degraded:True}` on watchdog timeout instead of the `{status:fresh}` envelope used by pre-read shapes.
- **`coordinator_uptime_s` field renamed to `coordinator_uptime_seconds`** per the `_seconds` convention. Old name kept as a deprecated alias through `0.8.x`; removal targeted for `0.9.0`.
- **Shutdown ordering** — `_drain_in_flight` now runs BEFORE `_server.server_close()`; `_seq` rollback now fires on COMMIT failure; shutdown wall-clock can exceed `IN_FLIGHT_DRAIN_TIMEOUT_SEC` when watchdog timeouts fire (documented bound).

### Fixed

- **`resolve_or_register` re-fetch race** — concurrent `remove_artifact` between ROLLBACK and re-fetch now raises an informative `RuntimeError` chained from the original `IntegrityError` instead of an opaque "UNIQUE constraint failed" trace.
- **`artifact_names_under_prefix` TOCTOU** — combined the LIKE-prefix and exact-match queries into a single UNION under one lock.
- **Abort wedge** — added `shutdown_abort_count` on `_SpawnedEntry`; after 3 consecutive `coordinator.shutdown()` raises, escalate by releasing the flock + marking shutdown_done so a fresh spawn can proceed.
- **Hook secret rotation race** — coordinator emits operator-visible WARNING on every 401 (with 60s dedupe) plus a new `auth_401_total` counter so silent auth failures become observable.
- **Plugin `hooks.json` Bash + Grep matchers** (cross-repo P0) — the plugin now actually invokes `/hooks/pre-bash` and `/hooks/pre-grep` rather than leaving the endpoints runtime-inert (companion plugin `v0.1.1`).

### Security

- **`/status` disclosure tiers** make pasting `?detail=metrics` into bug reports safe — no absolute paths, no PIDs, no session identifiers. The `full` tier still exposes those but only with the `Coherence-Local-Operator: true` opt-in header (defense-in-depth).
- **`MAX_REQUEST_BODY_BYTES` cap** — coordinator rejects oversized request bodies before `rfile.read` so a hostile or buggy client cannot OOM the coordinator with a single oversized POST.
- **`ensure_secret` bounded retry** — fail-closed if the empty-file recovery branch can't acquire `O_EXCL` within 5 attempts, instead of silently `O_TRUNC`-overwriting a concurrent racer's valid secret.
- **`MIGRATION_DRAIN_TIMEOUT_SEC = 5.0`** — backend-switch operator path now refuses new writes during drain instead of relying on the prior 100ms scheduled-shutdown race.

### Internal

- **78 code-review findings remediated** across 12 reviewer categories (adversarial, correctness, api-contract, reliability, kieran-python, maintainability, performance, project-standards, security, testing, agent-native, learnings). Large handler / file extractions explicitly deferred with rationale documented in PR bodies.
- **`/status` batched snapshot** — `SqliteArtifactRegistry.status_snapshot()` collapses the per-artifact `2N` SELECTs into 2 SQL queries held under one lock.
- **Risk-code test prefix audit** — `test_a4_*`, `test_a6_*`, `test_a7_*`, `test_a8_*`, `test_l1_*`, `test_l2_*` all present per the invariant naming policy.

## [0.8.0a1] — 2026-05-17

**Alpha pre-release.** This is the first release containing the Claude Code
plugin work. Packaged as a pre-release
(`a1`) so existing `pip install agent-coherence` users on the 0.7.x line are
not silently upgraded to a build whose entry points target a new use case.

To install: `pip install agent-coherence>=0.8.0a1` or
`pip install agent-coherence --pre`.

### Added — Claude Code plugin (v0.1 alpha)

The plugin lives at [Cohexa-ai/agent-coherence-plugin](https://github.com/Cohexa-ai/agent-coherence-plugin)
and depends on this library for the coordinator backend. New library entry
points wired in this release:

- **`agent-coherence-coordinator`** — lazy-spawn the per-workspace HTTP
  coordinator. Forks a detached subprocess via `subprocess.Popen` with
  `start_new_session=True` so the coordinator survives the launching
  shim's exit. Used by the plugin's `SessionStart` hook.
- **`agent-coherence-status`** — print tracked artifacts × per-session
  MESI states + policy summary. Backs `/agent-coherence status`.
- **`agent-coherence-track <path>...`** / **`agent-coherence-untrack <path>...`**
  — append paths to `.coherence/tracked.yaml` / `.coherence/ignored.yaml`
  and reload the live policy. Path-traversal validation matches the
  underlying TrackedArtifactPolicy.
- **`agent-coherence-hook-client {pre-read|pre-edit|post-edit|session-stop}`**
  — command-type hook handler that reads CC's hook payload from stdin,
  resolves the coordinator port + bearer from `.coherence/`, POSTs to the
  appropriate endpoint, forwards the response to stdout. Required because
  Claude Code v2.1.131's hooks.json schema validator rejects URL templates
  containing `${COHERENCE_PORT}` at LOAD time,
  so HTTP-type hooks with templated URLs are not viable.

### Added — core library

- **`src/ccs/coordinator/sqlite_registry.py`** — `SqliteArtifactRegistry`,
  a drop-in replacement for `ArtifactRegistry` that persists state to
  SQLite-WAL across coordinator restarts. Preserves the 22-method public
  surface plus three plugin extensions: `resolve_or_register`
  (first-observation seeding), `artifacts_held_by_agent` (Stop
  release), `evict_stale_notices` (orphan-notice TTL eviction).
  Schema includes a `pending_notices` table for cross-session
  preemption surfacing.
- **`src/ccs/adapters/claude_code/`** — coordinator HTTP server,
  resolver, policy, auth, lifecycle, and hook payload contracts.
  ~2,800 lines net new, all gated by the existing architecture-layer
  rules (`tools/check_architecture.py` enforces).

### Added — tests

- `tests/test_claude_code_coordinator_server.py` — 63 tests including
  boundary validation, preemption-notice surfacing, and
  hardening regression tests.
- `tests/test_claude_code_lifecycle.py` — 15 tests including the
  load-bearing 10-process race test (multiprocessing.Pool) and the
  hardening regression tests from the adversarial review.
- `tests/test_claude_code_cli.py` — 21 tests covering all four CLI
  scripts including the detached-subprocess regression that the
  manual smoke surfaced (`8015f80`).
- `tests/test_claude_code_hook_client.py` — 12 tests for the
  command-type hook bridge.
- `tests/test_claude_code_contract.py` — 16 tests driven by real CC
  v2.1.131 stdin payloads recorded in `tests/fixtures/cc_hook_stdin/`.
  CI early-warning system for Claude Code version drift.
- `tests/test_claude_code_e2e.py` — 15 tests for bootstrap permissions,
  shared-secret auth (401/200/401), DNS-rebinding mitigation,
  state.db schema verification, coordinator-down graceful
  degradation, and subprocess-spawn integration.
- `tests/integration/test_warn_mode_behavior_change.py` + 40 scenarios —
  hard-launch-gate harness (`@pytest.mark.launch_gate`). 4 categories
  × 10 scenarios × 10 variants. Operator-runnable via
  `pytest -m launch_gate` (~$1.60, ~3 hours per N=40 run).

Total: 1101 passing, 2 skipped, 2 launch_gate deselected by default.

### Fixed — Claude Code plugin v0.1 hardening

- **Preemption notices** (`a76597a`) — Stop hook pops + surfaces
  pending notices (canonical case where X never fires another
  pre-event); orphan eviction with TTL; 10KB prose cap with
  newest-first coalescing; single-consumer pop on post-edit
  failure; UPSERT ordering uses wall-clock not commit-order.
- **Lifecycle hardening** (`e545a4a`) — self-probe budget,
  entry short-circuit, abort-on-shutdown-raise, reorder (drop
  port BEFORE coordinator.shutdown), per-coordinator shutdown mutex,
  Windows ImportError guard, retry budget bumped 30 → 60.
- **Detached coordinator** (`8015f80`) — `agent-coherence-coordinator`
  now forks a detached subprocess so the coordinator survives the
  launching shim's exit. Previously the daemon-thread coordinator died
  with the parent CLI process (caught by manual hands-on smoke; tests
  passed because they spawn + assert in the same Python process).
- **.gitignore** — `_ensure_coherence_dir()` now writes
  `.coherence/.gitignore` containing `*` on first spawn. The README
  claimed this auto-gitignored but the code never did. Idempotent:
  doesn't clobber operator customizations.

### Changed

- **`pyproject.toml`** — registered `launch_gate` and `launch_gate_pilot`
  pytest markers; default `pytest -q` runs skip them via `addopts`.

## [0.7.1] — 2026-05-13

### Added

- **`examples/refactor_demo/`** — planner-executor demo for write-side coherence. Two scripted sub-agents share a task-spec artifact through `CCSStore`; three variants (`--variant=with` / `no-invalidation` / `context-cache`) exercise the protocol against a real TypeScript fixture under `fixture_repo_ts/`. Real `tsc` runs locally turn the coherence question into an on-screen build error (TS2305 in the failure variants, clean build with coherence on). The `disable_invalidation` helper in `examples/refactor_demo/strategies.py` is the canonical pattern for suppressing peer invalidations on a live `CCSStore` — strategy hooks (`invalidates_peers_on_commit`) are consumed only by the simulation engine; the real adapter path publishes invalidations unconditionally. See the module docstring for the full rationale.
- **`tests/test_refactor_demo.py`** — 10 tests covering all three variants, MESI cache-state assertions, cache-hit/miss event-stream contracts, fresh-store-per-invocation isolation, and end-to-end real-`tsc` invocation (Node-toolchain-gated).
- **CI Node toolchain** in the `test` job: `actions/setup-node@v4` + `npm ci` inside `examples/refactor_demo/fixture_repo_ts/` so the real-`tsc` end-to-end tests actually run in CI instead of silently skipping. Previously, the `_has_tsc()` gate evaluated False on every CI run because the fixture's `node_modules/` is gitignored and no Node was installed.

### Changed

- **README and `docs/guide.md` vocabulary** — two prose edits replacing anti-list nouns: README "`freshness needs`" → "`how aggressively cached reads should refresh`" (strategy-selection sentence); `docs/guide.md` "`regardless of heartbeat freshness`" → "`regardless of how recently the holder heartbeated`" (`max_hold_ticks` parameter doc).
- **`pyproject.toml`** — pytest `pythonpath = ["src", "."]` (was `["src"]`) so tests under `tests/` can `from examples.refactor_demo import …`.

### Removed

- **`ccs-check-release` console script** is no longer exposed as a `pip install` entry point. It was a maintainer-only pre-tag-push verifier that queried this repo's GitHub admin settings (hardcoded `Cohexa-ai/agent-coherence` defaults); end users had no use case. The underlying script (`tools/check_release_readiness.py`) and its module (`ccs.hardening.release_readiness`) remain tracked — CI invokes the script directly during the release workflow preflight, and maintainers run the same path locally.

### Fixed

- **CI preflight branch-protection check** — skips gracefully on 403 in CI when `GITHUB_TOKEN` lacks `administration: read` (a fine-grained PAT scope that isn't available to Actions tokens by design). The check still PASSes/FAILs definitively when run locally via `ccs-check-release` with a properly-scoped PAT. The earlier attempt to grant the permission through `permissions:` was reverted because the permission name does not exist for Actions tokens.
- **`tools/check_readme_numbers.py`** no longer requires a `## Real-workload benchmarks` section heading to locate the benchmark table. The hook now falls back to extracting the table directly via its column-header line (`| Workload | Agents | Reads:Writes | Hit rate | Savings |`) and scans downward until the first non-table line. Works whether the README places the table at the top with no heading (current shape) or under a dedicated section heading (legacy shape).

## [0.7.0] — 2026-05-11

### Added

- **`ccs-diagnose` CLI (v0-preview)** — passive, zero-network stale-read detector for existing LangGraph graphs. Attaches a callback to your compiled graph, classifies its write pattern (`single_writer` / `shared_artifact` / `parallel_branch` / `mixed`), and reports artifacts whose reads were handed divergent versions across nodes. HTML + machine-readable JSON output. Ships under the `langgraph-v0-preview` classifier with an explicit `v1` promotion gate. Install with `pip install "agent-coherence[diagnose]"`. Full reference: [docs/ccs-diagnose.md](docs/ccs-diagnose.md).
- **Supply-chain hardening:** PyPI Trusted Publishers OIDC, PEP 740 attestations, CycloneDX SBOM attached to every GitHub Release, `requirements-diagnose.txt` hash-pinned for reproducible installs, `ccs-check-release` preflight verifier (rulesets-API-based), documented end-user trust contract at [docs/security.md](docs/security.md).
- **Console scripts:** `ccs-check-architecture`, `ccs-check-release` (plus `ccs-diagnose` and the prior `ccs-simulate`, `ccs-compare`, `ccs-benchmark`).
- New optional extras: `[diagnose]`, `[crewai]`, `[autogen]`. The `[all]` extra now covers everything including OTel + LangSmith + benchmark + diagnose.

### Changed

- **README rewritten** with vendor-neutral, framework-agnostic lead. Same library across LangGraph, CrewAI, AutoGen, and any custom orchestrator; same behavior across model providers.
- **Documentation reorganized:** `REPRODUCE.md` → `docs/reproduce.md` (tracked); `SECURITY.md` split into public trust contract at `docs/security.md` (tracked) and maintainer-only pre-release verification gate at the repo root (local-only). `reproduce.sh` → `scripts/reproduce.sh` (tracked); maintainer-only `scripts/configure-release-protections.sh` is local-only.
- `tests/conftest.py` adds a `collect_ignore_glob` guard so pytest collection succeeds when the `[diagnose]` extra is not installed.
- Tag-protection check in `release_readiness.py` migrated from the deprecated `/tags/protection` endpoint to the rulesets API.

### Fixed

- Production cal.com URL for the `ccs-diagnose` report CTA: `https://cal.com/agent-coherence`.
- `DiagnoseCallback` concurrency: `_track_namespace_step` / `_resolve_end_attribution` wrapped in `self._lock` with `RLock` for re-entry, in preparation for `AsyncDiagnoseCallback`.
- Calibration JSONL atomicity on macOS: replaced POSIX `PIPE_BUF` claim with `fcntl.flock`; added write-all loop for partial writes.
- `DEFAULT_BOOK_A_CALL_URL` / `DEFAULT_CONTACT_EMAIL` resolve from `CCS_DIAGNOSE_BOOK_A_CALL_URL` / `CCS_DIAGNOSE_CONTACT_EMAIL` env vars before falling back to hardcoded defaults. URL/email scheme allowlist still applies.

## [0.6.0] — 2026-05-10

### Added

- **Crash recovery for stale grants.** When an agent crashes (OOM-kill, segfault) or livelocks holding a `MODIFIED` or `EXCLUSIVE` grant, the coordinator reclaims the grant on a heartbeat-based sweep so other agents can proceed. Two reclaim triggers — `reclaim_heartbeat` (holder went silent) and `reclaim_max_hold` (held too long regardless of liveness) — surface in the state log. Composition fail-fast: `lease` strategy + crash recovery requires `max_hold_ticks > lease_ttl_ticks` or raises at startup. Every framework adapter — `LangGraphAdapter`, `CrewAIAdapter`, `AutoGenAdapter`, and `CCSStore` — accepts `crash_recovery=CrashRecoveryConfig(...)` and exposes `heartbeat()` / `recover()`.
- Behind feature flag (`CrashRecoveryConfig(enabled=False)` default).

## [0.5.0] — 2026-04-26

### Added

- **Per-agent content audit log.** Opt-in `content_audit_log=callback` records every content delivery (cache hit, fetch, broadcast, write, search) with SHA-256 hashes, gap-free sequence numbers, and `instance_id` cross-validated against the state log. Pairs with v0.4's `state_log` to give debuggers a complete picture: state transitions × content delivered.

## [0.4.1] — earlier 0.4 patch

### Fixed

- Misc cleanups to the v0.4 event-stream surface (see git log on `v0.4.1` tag).

## [0.4.0] — 2026-04 (initial 0.4)

### Added

- **Sequence-numbered event stream.** `sequence_number`, `instance_id`, `schema_version` on every state-log entry. `ccs.validation.validate_log` helper for gap and schema-drift detection.

## [0.3.0] — 2026-03

### Added

- **State transitions log.** Opt-in JSONL stream of every stable MESI state transition.
- **Reproducible benchmark harness.** `make benchmark` with committed baseline (`benchmarks/expected.json`).

## [0.2.0] — 2026-02

### Added

- **Inline benchmark mode.** `benchmark=True` + `print_benchmark_summary()`.
- **Telemetry.** OpenTelemetry + LangSmith adapters.
- **Graceful degradation.** `on_error="degrade"` + `CoherenceDegradedWarning`.

## [0.1.0] — initial release

### Added

- MESI-style cache coherence for shared artifacts in multi-agent LLM systems.
- Five synchronization strategies: `lazy`, `eager`, `lease`, `access_count`, `broadcast`.
- `CCSStore` (LangGraph `BaseStore` drop-in), `LangGraphAdapter`, `CrewAIAdapter`, `AutoGenAdapter`, `CoherenceAdapterCore`.
- Deterministic tick-driven simulation engine with scenario YAML loader.
- TLA+ formal model for protocol safety properties.

[0.7.0]: https://github.com/Cohexa-ai/agent-coherence/releases/tag/v0.7.0
[0.6.0]: https://github.com/Cohexa-ai/agent-coherence/releases/tag/v0.6.0
[0.5.0]: https://github.com/Cohexa-ai/agent-coherence/releases/tag/v0.5.0
[0.4.1]: https://github.com/Cohexa-ai/agent-coherence/releases/tag/v0.4.1
[0.4.0]: https://github.com/Cohexa-ai/agent-coherence/releases/tag/v0.4.0
