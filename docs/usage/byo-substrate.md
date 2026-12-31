# BYO substrate: a hands-on walkthrough

This is the task-oriented companion to the reference in
[the guide](../guide.md#byo-substrate-bindings-coherentrow-coherentobject). It
walks from the zero-setup demo to a real Postgres row and a real S3 object, and
explains — in operational terms — what happens when two agents race.

**What a BYO-substrate binding is.** Coherence over shared state that lives in a
store *you already run* — a Postgres row, an S3 object — instead of a store this
library ships. The coordinator holds only coherence metadata (a monotonic
version, per-agent MESI state, a fixed-width `content_hash`, and an opaque
substrate token); it **never holds your bytes**. The bytes stay in your
substrate. The coherence layer drops *under* it. Where the coordinator keeps
that metadata, a SQLite file by default or a Postgres store you provision, is
a separate choice, covered in
[the guide](../guide.md#keeping-coordinator-state-in-postgres).

**What it buys you over the substrate's own conditional write.** A native
`UPDATE … WHERE version = ?` or an S3 `If-Match` already rejects a single lost
update — but only *at the moment you write*, and so does a bare binding's
`cas_write`. Wrapped in `CoordinatedSubstrate`, the binding adds the
cross-agent layer on top: a peer's commit marks your cached read **stale**, so
your next commit is denied *before* it writes over state that already moved —
the thing a bare conditional write can never surface — and every substrate
speaks the **same** typed conflict and the same `reacquire()` recovery.

---

## BYO substrate: coherence over the store you already run

`CoherentVolume` puts coherence over files on disk. But shared agent state often lives in a store you already run — a Postgres row, an S3 object. **BYO-substrate bindings** bring the same coherence *over that store*, with the coordinator holding only metadata (a version, per-agent MESI, a fixed-width `content_hash`, an opaque substrate token) — **never the bytes**:

```python
from ccs.adapters.coherent_row import CoherentRow      # pip install "agent-coherence[coherent-row]"
from ccs.adapters.coherent_object import CoherentObject  # pip install "agent-coherence[coherent-object]"
from ccs.adapters.substrate import CoordinatedSubstrate, SubstrateCoordinatorSession

# each agent wraps the binding with its own coordinator session
session = SubstrateCoordinatorSession("/srv/agent-workspace", managed=("ws-*",))
row = CoordinatedSubstrate(CoherentRow(dsn=..., table="workspaces"), session)

# agent A reads a row it will edit over several steps
data, token = row.read("ws-42")
# ... meanwhile agent B commits a new version through its own CoordinatedSubstrate ...
# A's next commit is DENIED before A writes:
row.commit("ws-42", expected_token=token, new_bytes=revised)  # -> StaleView
data, token = row.reacquire("ws-42")  # fresh bytes and token; re-decide, then commit
```

The value over the substrate's own conditional write (`UPDATE … WHERE version=?`, S3 `If-Match`): a bare CAS rejects A's write *at write time*, and so does the bare binding's `cas_write`. Wrapped in `CoordinatedSubstrate`, the binding tells A its **cached view went stale before it acts** (for keys that match the `managed` globs the coordinator started with), in the **same typed vocabulary** a file (`CoherentVolume`) or a store key (`CCSStore`) uses — one coherence surface over a row, an object, or a file. A declarative [Coherence Manifest](../guide.md#byo-substrate-bindings-coherentrow-coherentobject) wires each artifact to a substrate and an honest guarantee **tier**, with credentials as references (`secret-file:` / `aws-default`, never literals) and SSRF-constrained connection targets.

**Scope, honestly.** v1 ships two `native-CAS` bindings (Postgres + S3) and a `forward-only` tier for action backends (a Slack post, a Gmail send — decision-input freshness only, no CAS). The value is **invalidation-before-act + cross-substrate uniformity**; the read-generation fence over a substrate is a documented roadmap item, **not claimed** — v1 OCC writers ride admit-on-absent + the version-CAS. Single-host and cooperative; when the substrate is itself distributed (S3, managed Postgres) the no-lost-update guarantee is the *substrate's* and identical with or without this layer. Run it: `python -m examples.coherent_row.main` / `examples.coherent_object.main` (offline, deterministic, no keys — an in-memory substrate stand-in; production points the same binding at real Postgres / S3). Full API, per-binding least-privilege, and the honest tier table: [BYO substrate bindings](../guide.md#byo-substrate-bindings-coherentrow-coherentobject).

---

## 1. Sixty seconds, offline, no credentials

Both demos run against a local coordinator with an in-memory substrate stand-in,
so the cross-agent value is visible with zero setup:

```bash
python -m examples.coherent_row.main                # the two-agent race, guarded
python -m examples.coherent_object.main --baseline  # the SAME race, unguarded — the silent clobber
```

Run the `--baseline` form first: it shows the stale write landing silently (the
lost update). The guarded form shows the second agent denied with a typed
`StaleView` before it can clobber, then recovering. That contrast is the whole
product.

---

## 2. A real Postgres row

Install the driver (an optional extra):

```bash
pip install "agent-coherence[coherent-row]"     # psycopg v3
```

The table needs an id column, a `bytea` value column and an integer version
column (by default `id`, `value` and `version`; rename them with the
constructor's `id_column`, `value_column` and `version_column`). `read()` raises
`CoherenceError` naming the table, column and type when the value column hands
back anything other than bytes. A `text`, `jsonb` or integer value column is
refused rather than read as content, and the error never includes the value.

### 2a. Provision the table once (least privilege)

The binding never runs DDL for you — it *emits* it so you (or your DBA) apply it
deliberately. `provisioning_sql()` returns a version-guard trigger, the
least-privilege role, and a one-time backfill:

```python
from ccs.adapters.coherent_row import provisioning_sql

print(provisioning_sql("workspaces").as_script())
```

What it emits, and why:

- An **owner-managed** `BEFORE INSERT/UPDATE` trigger that sets the new version
  from the *stored* prior row (`COALESCE(OLD.version, 0) + 1`) — so a client that
  supplies its own `NEW.version` cannot forge one, and a pre-existing row sitting
  at `NULL`/`0` still advances to a usable value.
- A **dedicated, non-owner, login-limited** role granted only `SELECT, UPDATE` on
  the one table — no `ALTER`, no `TRIGGER`, no `DELETE`, no re-grant — so the
  coherence role cannot disable the guard it runs under.
- A one-time **backfill** (`UPDATE … SET version = 1 WHERE version IS NULL OR
  version <= 0`) so rows that predate the version column can be onboarded — the
  binding refuses a version `<= 0` as a comparand, so without this a legacy row
  would be unreadable and therefore un-writable through the binding.

Apply the script as the table owner. The agents then connect as the limited role.

### 2b. Use it

```python
from ccs.adapters.coherent_row import CoherentRow
from ccs.adapters.substrate import CoordinatedSubstrate, SubstrateCoordinatorSession

binding = CoherentRow(dsn="postgresql://coherence_writer@db.internal/app", table="workspaces")
session = SubstrateCoordinatorSession("/srv/agent-workspace", managed=("ws-*",))
row = CoordinatedSubstrate(binding, session)

data, token = row.read("ws-42")                 # (bytes, token) from ONE read
revised = transform(data)
row.commit("ws-42", expected_token=token, new_bytes=revised)
# If a peer committed since your read, this raises StaleView — reacquire and retry:
#   data, token = row.reacquire("ws-42"); revised = transform(data); row.commit(...)
```

Each agent builds its own `SubstrateCoordinatorSession` over the same workspace
root. When no coordinator is running there and none
[runs as a service](../guide.md#running-the-coordinator-as-a-service), the session
writes its `managed` globs into the workspace's `.coherence/tracked.yaml` and
`strict_mode.yaml` and then starts one, which loads those files as it starts. A session that attaches
to a running coordinator writes no globs, so its `managed` adds nothing. A key
that matches none of the coordinator's globs gets no deny before the write: a
stale commit of it is refused only at write time, by the row's compare-and-set,
as `CasVersionConflict`. The bare `CoherentRow` has no `commit()` or
`reacquire()`: its `cas_write` returns `CasConflict` and its `write` raises
`CasVersionConflict` when the version has moved. Neither goes through the
coordinator, so a bare write that lands on a row whose key the coordinator's
globs match wedges that row for every agent in strict mode (`ViewWedged`, section 5).

A self-owned connection (constructed from a `dsn`) carries a `connect_timeout`
and a per-statement `statement_timeout` by default, so a hung database surfaces a
reconcilable error instead of blocking forever; tune them via the constructor.
An injected `connection=` is treated as caller-owned — its pool and its timeouts
are yours to manage.

---

## 3. A real S3 object

```bash
pip install "agent-coherence[coherent-object]"  # boto3
```

`CoherentObject` wraps the same way; the token is the object **ETag**, captured
from the `put_object` response (never computed client-side), and the artifact id
is the object key. The coordinator keeps one record per id under a workspace
root, so this example uses a root of its own: a row and an object both named
`ws-42` under one root would share that record, and reads through one of them
would raise `ViewWedged`.

```python
from ccs.adapters.coherent_object import CoherentObject
from ccs.adapters.substrate import CoordinatedSubstrate, SubstrateCoordinatorSession

session = SubstrateCoordinatorSession("/srv/brief-workspace", managed=("ws-*",))
obj = CoordinatedSubstrate(CoherentObject(bucket="briefs"), session)
data, token = obj.read("ws-42")
obj.commit("ws-42", expected_token=token, new_bytes=revise(data))
```

### Provision the bucket down to what the binding needs

Two functions in `ccs.adapters.coherent_object` emit (never apply) the policies.
Print both for your bucket and prefix:

```bash
python -c "import json; from ccs.adapters.coherent_object import s3_policy_docs; print(json.dumps(s3_policy_docs('my-bucket', 'coherence/*'), indent=2))"
```

- `least_privilege_iam_policy(...)` — a writer role policy scoped to the exact
  key/prefix ARN with `s3:GetObject` + `s3:PutObject` only (no `s3:*`), and
  explicit denies for `s3:DeleteObject`, `s3:DeleteObjectVersion`,
  `s3:PutBucketPolicy` and `s3:DeleteBucketPolicy`.
- `conditional_write_bucket_policy(...)` — an **owner-managed** bucket policy
  with two Deny statements that bind every principal on the covered keys.
  `CoherenceRequireConditionalWrite` refuses a whole-object write that sends
  neither `If-Match` nor `If-None-Match`. `CoherenceRefuseFormUpload` refuses
  browser-form (POST) uploads. The binding's own writes always send one of the
  two headers, so they still succeed.

These shapes follow AWS's documented condition keys and operators. The project's
tests check them against a model of AWS's condition rules, not against a live
bucket. They are for **AWS S3 only**.

**What the bucket policy refuses** on the covered keys:

- `PutObject` with neither header;
- `CompleteMultipartUpload` with neither header. This follows from AWS's
  documented condition keys; it has not been checked against a live bucket;
- copies into the covered keys. AWS documents that a copy into keys under such a
  policy fails with or without a header (403 without one, 501 with one);
- so also `aws s3 cp` / `aws s3 sync`, console uploads and S3 Batch Operations
  copies;
- other writers that send no header, such as AWS log deliveries (CloudTrail, S3
  server access logs, load-balancer logs), Terraform state, AWS Backup restores
  and DataSync;
- browser-form (POST) uploads, with or without a header.

**What it does not cover:**

- deletes of every kind (`DeleteObject`, `DeleteObjectVersion`, removing a
  delete marker, lifecycle expiration), so give writers no delete permission;
- replication into the bucket;
- another writer that sends a conditional header, such as a create of a new key
  with `If-None-Match`: refusing a write with no header is not the same as
  admitting only coordinated writes. A create that sends neither header is
  refused, as above;
- whether a header's value is right: the policy checks that a header is present,
  not what it says;
- a request for which S3 does not set `s3:ObjectCreationOperation`;
- principals allowed to change the bucket policy, and the account root: they can
  remove it;
- S3-compatible endpoints and S3 directory buckets.

**Scope it to a prefix.** Pass `prefix/*` written out, the same value your writer
IAM policy uses. `coherence/` without the `*`, or a value with a leading `/`,
covers no key. Avoid the `"*"` default on a bucket other tools also write to: it
refuses every writer listed above across the whole bucket.

**Apply it by merging.** `put-bucket-policy` replaces the whole bucket policy, so
applying the output on its own deletes every other statement (TLS-only denies,
cross-account grants, log-delivery allows):

1. `aws s3api get-bucket-policy --bucket my-bucket --query Policy --output text > policy.json`
   (an error saying no policy exists means you start from an empty `Statement` list);
2. add the two statements to its `Statement` list, replacing any statement
   with the same Sid, and remove any statement with Sid
   `RequireIfMatchOnOverwrite`, which earlier releases emitted;
3. `aws s3api put-bucket-policy --bucket my-bucket --policy file://policy.json`.

For a second prefix, give its statements their own Sids (Sids must be unique in a
policy), or list both object ARNs in one statement's `Resource`. A policy change
can take a short while to take effect.

**Check it** on a throwaway key in the covered prefix. If the bucket policy also
requires other headers on uploads, such as a server-side-encryption header, add
them to both commands.

```bash
aws s3api put-object --bucket my-bucket --key coherence/policy-check --body /dev/null
aws s3api put-object --bucket my-bucket --key coherence/policy-check --body /dev/null --if-none-match '*'
```

The first must fail with `AccessDenied`, naming an explicit deny in a
resource-based policy. The second must succeed; remove the key afterwards with a
principal that may delete. If the second fails:

- with an explicit deny in a resource-based policy, another statement in the
  bucket policy refuses the write. If it requires `If-Match` alone, such as
  AWS's require-If-Match example, remove it. If it requires other headers, add
  them to both commands and run the check again. If only this library's two
  statements remain and it still fails, report it;
- with `PreconditionFailed` (412), the key already exists, for example from a
  run made before the policy took effect. Remove it with a principal that may
  delete, or use another key, and run both commands again;
- with a message that no identity-based policy allows the action, check that the
  writer IAM policy's `Resource` ends in `/*`.

**Multipart.** A refused `CompleteMultipartUpload` leaves its uploaded parts in
the bucket, billed. Add an `AbortIncompleteMultipartUpload` lifecycle rule on the
prefix. `put-bucket-lifecycle-configuration` also replaces the whole
configuration, so merge the rule into the bucket's existing lifecycle rules.

---

## 4. Wiring several artifacts declaratively (the manifest)

Instead of constructing bindings in code, a **Coherence Manifest** binds each
artifact id to a substrate, a connection, a credential *reference*, and a tier.
It is a named trust boundary: every security decision is taken at load time,
before any driver is built.

```yaml
# see docs/examples/manifest.example.yaml for the full annotated form
artifacts:
  - id: workspace-row
    substrate: postgres
    tier: native-cas
    version_source: trigger-managed version column
    connection:
      dsn: "postgresql://coherence_writer@db.internal/app"
      credential: "secret-file:/run/secrets/pg"     # a reference, never a literal
```

```python
from ccs.adapters.substrate_manifest import load_manifest

manifest = load_manifest("coherence.yaml")   # SSRF + credential-form + TLS checks run HERE
manifest.dry_run()                            # prints each artifact's tier before anything is touched
```

Load-time guarantees (see [the security guide](../security.md#outbound-network-destinations)
for the full posture):

- **Credentials are references, never literals** — a `dsn` (or S3 `endpoint_url`)
  carrying an inline password/userinfo is refused.
- **Connection targets are SSRF-constrained** — the deny runs on the *resolved*
  address (cloud-metadata, link-local, and carrier-NAT ranges are hard-denied;
  private ranges require an explicit `CCS_SUBSTRATE_ALLOW_PRIVATE=1` opt-in).
- **Plaintext to a routable host is refused** unless you acknowledge it with
  `CCS_SUBSTRATE_INSECURE=1`.

---

## 5. What happens when two agents race

If an earlier try at the same change raised `CommitUnconfirmed`, or a `ViewWedged`
that says `the operand is absent`, follow [these steps](#after-a-commitunconfirmed)
first, whichever of these you see now.

| You see | It means | You do |
|---|---|---|
| `StaleView` | a peer committed since your read; your cached view is stale | `reacquire()` for fresh bytes, recompute, retry |
| `CasVersionConflict` | the store refused the write, and nothing of this commit was written: the stored version moved after your read, or the store could not take the write just then (on Postgres a lock or statement timeout, a deadlock or a serialization failure; on S3 a 409) | `reacquire()`, recompute, retry. If it returns the token you already had, wait a little first |
| `CommitUnconfirmed` | the store has your write, or may have it, and `commit()` could not confirm that the coordinator recorded it: an answer was lost, or the coordinator refused the record, for example because a peer's commit or write claim came first | **do not blind-retry** — follow [the steps below](#after-a-commitunconfirmed) |
| `CoordinatorUnreachable` | the coordinator gave no usable answer to a read or to the check a `commit()` makes before its substrate write: it is gone, wedged, or could not be started | this call wrote nothing. The session keeps the endpoint it started with, so build a new one once a coordinator is running. After the substrate write landed, a lost coordinator answer is `CommitUnconfirmed` instead (row above) |
| `CoordinatorFailed` | the coordinator answered a read, a `reacquire()`, or the check a `commit()` makes before its substrate write with its failure envelope (HTTP 200 `{"ok": false, "reason": "internal: <Type>"}`): something raised inside it, so the read is not confirmed as registered | this call wrote nothing. Make the same call once more after a few seconds, since a busy coordinator store clears by itself; if it fails the same way, stop and report that the coordinator is failing. After the substrate write landed, the same answer is `CommitUnconfirmed` instead (row above) |
| `ViewWedged` | the substrate moved out of band of the coordinator: a foreign edit, a writer that died between its two commit legs, or a commit whose substrate write landed but whose version bump the coordinator never recorded | `read()` once more after a moment: a peer's commit that is still being recorded looks the same and clears by itself. If it is raised again, stop and report it. Do not `reacquire()` while another client may be writing the key: its write claim looks the same too, `reacquire()` hides it, and your next commit would then land without a record. Once nobody else is writing the key, `reacquire()` and then `read()`: that clears a claim that ended without a commit, such as a failed edit. If that `read()` raises `ViewWedged` again, the store differs from the record, and no binding call clears that ([#240](https://github.com/Cohexa-ai/agent-coherence/issues/240)): every agent's `read()` of an artifact in strict mode raises `ViewWedged`, a coordinator restart does not clear it, and `reacquire()` returns the current bytes but the next `read()` or `commit()` raises `ViewWedged` again. No commit through the binding lands on stale bytes meanwhile |
| `ViewWedged` that says `the operand is absent` | the answer to your write was lost, and the row or object is not there: the write never landed, or someone deleted it afterwards | nothing is wedged. `reacquire()` raises `KeyError` while the row or object is gone, and creating it is then your decision. On S3, `commit()` with `CREATE_IF_ABSENT` as the token does it. On Postgres no binding call inserts a row, and in strict mode a row you insert yourself is a foreign edit (the row above) unless it holds the last recorded bytes. If it raises a `CoherenceError` that says `unconfirmed substrate version` or `value column`, the row is there with a version or value the binding cannot use: stop and report it. After any other error, call `reacquire()` again a little later, because the store or the coordinator may only be unreachable; if it keeps failing, stop and report it. If it returns bytes, look for your change as in [the steps below](#after-a-commitunconfirmed) |

The one rule that matters: **never blind-retry an unconfirmed write.** When the
store does not confirm the write itself, `commit()` re-reads before it returns and
compares the stored version and content fingerprint with what you intended. A
write it finds there completes the commit, with `converged=True`. If an S3 object
still has the token you committed with, the write is sent once more under it. If
the row or object is gone, `commit()` raises the `ViewWedged` of the last row above.
Anything else raises `CommitUnconfirmed`, and so does a Postgres row that does not
hold the write.

An ETag comes from the content. If a peer puts the exact old bytes back after your
write landed and before that re-read, the object looks as if your write never
landed, and the second send undoes what the peer did. A Postgres version only goes
up while the row exists, so a row does not have this case.

`converged=True` means that the store holds the bytes you intended, not that you
wrote them. A peer that wrote the same bytes looks the same: two agents that both
add one to a counter can both succeed with the counter up by one. An id of your
own in each change tells them apart.

### After a `CommitUnconfirmed`

1. If the message says `The change is made`, it is. Never make it again, even if
   you no longer see it: a later write replaced it.
2. Otherwise `reacquire()`. A Postgres row that still has the version you committed
   with has not taken the change: make it again, a counter included. If someone may
   have deleted the row and inserted it again, this does not tell, because the
   version then starts at 1 again: go on with step 3.
3. If the bytes cannot show the change (a counter that went up by one, or a line that
   was already there or that a peer may add too), stop and report it. An id of your
   own in the change avoids this, unless a peer removes it.
4. Look for your change in the bytes `reacquire()` returned. Look for the change
   itself, not for exactly the bytes you sent: a peer may have built on them. If it is
   there, it is done.
5. If it is not there, the store never took it, or a peer replaced or removed it
   afterwards. The bytes cannot tell which, so make it again only if no other writer
   can have undone it on purpose. If one can, decide again from the current bytes
   whether the change is still wanted, or stop and report it.
6. Repeat steps 2 to 5 before every further try at the same change, whatever error
   the last one raised: a write that was not confirmed can still arrive.

A `commit()` that you interrupt, with Ctrl-C for example, raises none of the errors
above and may have landed too: take steps 2 to 6 before you make the change again.

When it is the write itself that was not confirmed, the error's `__cause__` is the
last error the store or its driver gave. A store that gives the same one every time is
failing, not losing answers: stop and report it.

If `reacquire()` raises `KeyError`, the row or object is gone. Creating it is your
decision; the last row of the table above says how.

`commit()` also raises this when a re-read found your bytes in the store and the
coordinator cannot say whether it records them: it holds no content for the key,
or it does not serve that check (one older than 0.17.0, and the Claude Code
plugin's). The message then says `The change is made`.

Nothing repairs the coordinator's half. If the store has the write and the
coordinator never recorded it, the next `read()` or `commit()` of an artifact in
strict mode raises `ViewWedged`, as its row says. Under a warn policy nothing
reports it, and peers are not told of the write until a later commit is recorded.

---

## 6. Honest scope (read before you rely on it)

The full list is in [the guide](../guide.md#honest-scope); the load-bearing
points:

- **Single-host.** The cross-agent guarantee (invalidation, uniformity) is
  single-host. When the substrate is itself distributed (S3, managed Postgres),
  the no-lost-update guarantee is the *substrate's* and is identical with or
  without this layer. Do not run the S3 loop through a Multi-Region Access Point
  or a cross-Region replica, and do not place agents on two hosts against one
  distributed substrate.
- **A substrate write the coordinator never recorded wedges the artifact.** If a
  writer's substrate write lands but the coordinator never records its version
  bump (the process dies between the two commit legs, or the bump request is
  lost or refused), every agent's next `read()` of that artifact, if it is in
  strict mode, raises `ViewWedged`, and so does every `read()` or `commit()` after
  `reacquire()`, across coordinator restarts. A foreign write to the substrate does
  the same. Under a warn policy neither is reported.
  It fails closed: no commit through the binding lands on stale bytes, and the
  substrate keeps the writer's bytes. Repair is tracked in
  [#240](https://github.com/Cohexa-ai/agent-coherence/issues/240).
- **More backends are demand-gated.** A Letta vendor-memory sidecar is a post-v1
  candidate, not shipped: Letta exposes no atomic conditional-write token, so a
  binding could only *detect* a sequential stale write (via a client-held content
  shadow), not prevent a concurrent one — it would be a `detect-only` tier, and
  it lands only when a concrete need pulls it in.

---

## 7. Prove it against a real substrate

The tier-honesty conformance suite exercises both bindings against **real**
Postgres / S3 behind the `real_substrate` pytest marker (excluded from the
default run; Moto/LocalStack are deliberately excluded because they serialize and
would false-green a concurrency test):

```bash
export CCS_TEST_PG_DSN="postgresql://…"
export CCS_REAL_S3_BUCKET="…"
pytest -m real_substrate
```

With no path, that also selects the other real-substrate test files, the S3
binding's tests among them.

**What CI runs.** The **Real Postgres** job runs on every pull request. It
starts a Postgres 17 server pinned by image digest, sets only
`CCS_TEST_PG_DSN`, and runs:

```bash
pytest -m real_substrate -n 0 \
  tests/adapters/test_coherent_row.py \
  tests/conformance/test_cross_process_coordinator.py \
  tests/conformance/test_pg_epoch.py \
  tests/conformance/test_pg_epoch_compare.py \
  tests/conformance/test_pg_fan_in.py \
  tests/conformance/test_pg_generation_bump_race.py \
  tests/conformance/test_pg_lost_commit.py \
  tests/conformance/test_pg_three_leg_negative_controls.py \
  tests/conformance/test_pg_tier1.py \
  tests/conformance/test_tier_honesty.py \
  tests/coordinator/test_postgres_liveness.py \
  tests/coordinator/test_postgres_provisioning.py \
  tests/coordinator/test_postgres_registry.py \
  tests/coordinator/test_registry_parity.py \
  tests/test_registry_selection.py \
  tests/two_host/test_one_machine.py
```

Before the tests, the job puts wrappers on `PATH` that run the server's own
`pg_dump`, `pg_restore` and `psql` inside its container: the dump tests need
tools of the server's major version, and fail rather than skip without them.

Every real-substrate test skips itself when its variable is unset, so a green
pytest run could mean nothing ran. A guard (`tools/real_postgres_guard.py`)
reads the run's JUnit report and fails the job unless:

- **every test the guard lists as must-pass passed:** five `CoherentRow` tests
  that need only the owner DSN (two agents that read the same version, where the
  first write lands and the second is refused; the trigger, not the client,
  setting the version; a write from outside the binding refusing the agent's
  compare-and-set at the version it read, with the refusal naming the version
  that overtook it; a write whose outcome was unknown, reconciled by its token;
  and a check that `xmin` changes on an update, which records why the binding
  keeps its own version column rather than `xmin` but does not reproduce `xmin`
  wraparound), the native compare-and-set conformance run against Postgres,
  the checks of the provisioning script and of the registry binding that calls
  it, including the shared registry contract run against that binding, the
  selection tests (a coordinator started with its state in Postgres, its
  workspace pin and its start refusals, among them a pinned start on another
  database, another schema or the same schema provisioned again, a pinned
  start on a store upgraded from schema version 1 or 2, and a store restored
  from a plain and a custom-format dump; see
  [the guide](../guide.md#keeping-coordinator-state-in-postgres)), five
  cross-process coordinator cases run with the coordinator's state in Postgres,
  the tests of the [coordinator epoch](../guide.md#the-coordinator-epoch), the
  commits whose answer from the store is lost, before or after they landed, and the
  races on the coordinator's Postgres store, most of them between separate processes:
  commits off one version, a commit against a new write grant, a commit
  against the sweep that ends its grant, 8 and 16 sessions on one artifact, as
  many asking for one free file, a giver's write that arrives after its
  handoff, a write and a read that arrive, each on a connection of its own,
  during a commit under a write grant, a commit ended by the statement
  timeout, and a control for each check of the commit decision, of the write
  grant and of the commit under it, where a store without that check, or with
  the check in a call of its own, admits the write the real one refuses. These
  races test the store. Running more than one coordinator on a tenant is not
  supported;
- **three tests skipped, each for its own reason:** the limited-role trigger
  test, which skips without a non-owner role in `CCS_TEST_PG_LIMITED_DSN` (and
  also lacks the table fixture it would need to pass with one:
  [#660](https://github.com/Cohexa-ai/agent-coherence/issues/660)); the real S3
  arm, which needs a bucket in `CCS_REAL_S3_BUCKET`; and the password-file login
  test, which needs a server that asks for SCRAM passwords in
  `CCS_TEST_PG_SCRAM_DSN`. The job sets none of the three.

Any other outcome fails the job and names the test: a failure or an error, a
skip for another reason, a test the guard does not list, or a listed test that
did not run. The job is not a required check.

The outside-write test does not prove that the outside write is seen before the
agent writes, only that the agent's write is refused and the refusal names the
version that overtook it. Its outside writer is a separate database session in
the same process, not another process or host. It covers the binding on its
own: not a commit through `CoordinatedSubstrate`, not a write to a different
row, and not a Postgres-backed registry.
