# agent-coherence

Website: [agent-coherence.dev](https://agent-coherence.dev/?utm_source=github&utm_medium=readme&utm_campaign=agent-coherence-repo)

**`agent-coherence` stops one agent from silently clobbering another's work on a shared `plan.md`, store key, or `memory.json` — a vendor-neutral MESI + optimistic-concurrency coordinator for agent state on a single host, with the safety invariants machine-checked in TLA+.**

Two agents share an artifact — a `plan.md`, a store key, a `memory.json`. One reads it and works; meanwhile a peer commits a newer version; the first writes back anyway. Last write wins, the peer's work is silently gone, nothing errors, and every downstream decision builds on the wrong version.

**Why it goes unnoticed.** An agent system keeps two records of what happened: the one your infrastructure can verify — which version each agent held, what actually committed, what was refused — and the one the model narrates, *"task complete", "the plan is updated"*. They agree until an agent acts on a version that moved underneath it, and the narrated record is the one you read. That is why a lost update looks like a clean run and gets debugged as a model problem. `agent-coherence` tracks which version of each shared artifact each agent holds. This package's coordinator keeps that current state and a count of refusals. By default it keeps no history of each commit. (It does not verify what an agent did in the outside world — a sent email, a fired webhook — that stays your outbox and idempotency layer's job.) `agent-coherence` turns that silent clobber into a loud, typed refusal: MESI-style ownership and invalidation over shared artifacts, optimistic commit-CAS for concurrent writers, and a read-generation fence for crash-reclaimed ones — on `CoherentVolume` and the MCP tools, a write to a managed path is checked against the version its writer last read, and a stale one is denied or returned as a retryable conflict, never silently applied. The Claude Code hooks deny a stale write only in strict mode, on the files you opt in. `CCSStore` and the CrewAI, AutoGen and OpenAI Agents SDK adapters keep readers current and do not refuse a write built from an old read ([limits](docs/guide.md#limits-and-boundaries)). Same library, same protocol, across LangGraph, CrewAI, AutoGen, the OpenAI Agents SDK, plain files shared across processes (`CoherentVolume`), any MCP client (the `stale-write-guard-fs` server, via the `mcp` extra), and any custom orchestrator. Same behavior regardless of which model provider (Anthropic, OpenAI, Google, Mistral, open-source) the agents talk to.

[![CI](https://github.com/Cohexa-ai/agent-coherence/actions/workflows/ci.yml/badge.svg)](https://github.com/Cohexa-ai/agent-coherence/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/agent-coherence)](https://pypi.org/project/agent-coherence/)
[![arXiv](https://img.shields.io/badge/arXiv-2603.15183-b31b1b)](https://arxiv.org/abs/2603.15183)
[![Discussions](https://img.shields.io/github/discussions/Cohexa-ai/agent-coherence)](https://github.com/Cohexa-ai/agent-coherence/discussions)

<!-- MCP Registry — PyPI ownership tag for the stale-write-guard-fs server -->
`mcp-name: io.github.cohexa-ai/stale-write-guard-fs`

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

> The one-import swap assumes your store namespaces carry the agent identity in `namespace[0]` — a `(user_id, "memories")` shape would merge users onto one shared artifact. See the [namespace convention](docs/guide.md#namespace-convention).

```python
# Plain files shared across processes / sessions — no framework required
from ccs.adapters.coherent_volume import CoherentVolume

vol = CoherentVolume(workspace_root, managed=("plans/**",))
plan = vol.read("plans/plan.md")           # tracked read — your view is registered
vol.write("plans/plan.md", revised_plan)   # stale view? denied fail-closed → vol.reacquire() and re-derive
```

`agent-coherence-replay` — invariant-replay for any CoherenceAdapterCore-mediated agent system. LangGraph capture verified in v1 via `CCSStore.record_to(path)`; CrewAI / AutoGen wired through the same seam but unverified — file an issue if it breaks.

## What it guarantees

Each row is a safety invariant model-checked with TLA+/TLC. `make tla-check` runs ten of the eleven specs in [`formal/tla/`](formal/tla/README.md); it leaves out `AtomicPublish`, whose state space does not yet converge within the CI time budget. CI runs those ten as three parallel jobs on every pull request that changes a TLA+ input (the specs and their configs, the Makefile, the workflows, and the scripts that decide and judge the run), and on every run outside a pull request. CI checks the specs as written. Every spec but `CrashRecovery` has a mutant recipe in [`formal/tla/README.md`](formal/tla/README.md#mutant-testing) that makes TLC fail; `CrashRecovery` extends `MESI` and fails under `MESI`'s recipes. The recipes are applied by hand.

| The silent failure | What happens instead | Mechanism | Invariant |
|---|---|---|---|
| **Stale-read overwrite** — an agent acts on an old snapshot and writes over a newer version (two sessions, one `plan.md`) | the write is **denied fail-closed** by `CoherentVolume.write()` (`StaleView`) on its `managed` paths and by the MCP `swg_write` (`stale_view`), which guards the whole workspace unless `SWG_MANAGED` narrows it; the writer must `reacquire()` and read the current version. The Claude Code hooks deny it only in strict mode, on the files you opt in, and admit it by default | MESI single-writer ownership + invalidation | `SingleWriter`, `MonotonicVersion` |
| **Concurrent lost update** — two writers hit the same key and both "succeed" | exactly one wins; the loser gets a **typed conflict + bounded retry**, never a silent drop | optimistic commit-CAS (`write_cas`) | `NoLostUpdate` |
| **Reclaim-zombie write** — a stalled writer is reclaimed by crash recovery, wakes later, and lands its stale commit; the version never moved, so a version check passes | the commit is **rejected**: on the pessimistic route (`CoherentVolume.write()` and the Claude Code hooks, `/hooks/post-edit`) with `commit_not_allowed`, naming the reclaim (`reclaimed_by=reclaim_heartbeat`); on the commit-CAS route (`write_cas`, `write_cas_at`, `/hooks/post-edit-cas`) with a typed `stale_read_generation` conflict | on the pessimistic route, the grant check refuses a holder whose grant was reclaimed; the read-generation fence — reclamation bumps the artifact's ownership epoch, checked atomically at commit — rejects it on the commit-CAS route, and on the pessimistic route when the reclaim lands mid-commit | `NoStaleApply` |
| **Zombie revoke** — an invalidation is minted, and by the time it is applied the agent it names has been reclaimed, re-acquired and re-read; applying it now revokes a grant issued *after* the signal, and the target's version never moved, so a version check sees nothing | the invalidation is **dropped as obsolete** — the target is not behind what it announces, so the grant survives | a peer-issued revoke is pinned to the target's last observed version, and every revoke-class ending of a write claim — a sweep reclaim or a release — moves the ownership epoch (a peer's write-*acquire* moves neither comparand; the effect gate fences that by grant state instead) | `NoZombieRevoke`, `NoSilentRevoke` |
| **Reclaim-zombie effect** — the same reclaimed writer's *escaping* effect (a webhook, a deploy, an opened PR) fires on a decision made under the revoked grant; the version never moved, so a version-only re-check passes | the effect is **held** (`StaleView`) at the effect boundary — versions equal, ownership generations apart | `gate()` re-validates a pair-atomic `(version, ownership generation)` snapshot before firing | `NoStaleAdmit` |
| **Torn multi-artifact read (read-skew)** — an agent reads several artifacts one by one while a peer commits in between; each read was individually current, but the *combination* never coexisted | session reads serve from a **pinned consistent cut**; commits validate against the pinned base; a lapsed session **fails closed** with a typed rejection, never a silent fall-through to live state | [multi-artifact snapshot sessions](#multi-artifact-snapshot-sessions) | `NoReadSkewWithinCut`, `PinAlwaysRetained` |
| **Stale-basis commit** — an agent writes one file from several it read (an approval from a plan and a budget); a peer commits, deletes or registers again one of those inputs before the write lands, and the target's own version never moved, so its compare-and-swap passes | the write is **held** (`hold`, `rederive`) naming every moved input, and nothing is written; a check's `proceed` means every input was current at its one instant. One host, the Python coordinator only, on its in-memory and SQLite registries; inputs are compared by version and registration, and by content hash where a member names one (the hash compare is covered by tests, not by the TLA+ model; [limits](#basis-check-act-only-while-every-input-is-unchanged)) | `commit_if_basis` and `POST /basis/commit` compare every input and the target once under the coordinator's session and registry locks, then every version again inside the registry's own transaction for the target | `NoStaleBasisAdmit`, `NoMissedBasisMove` |
| **Dead owner blocks the fleet** — a crashed agent holds EXCLUSIVE forever | the heartbeat/TTL sweep reclaims the grant (on by default; best-effort, rate-limited) | crash-recovery sweep; an operator can read from `/status?detail=full` when the sweep will reclaim each write grant ([how](docs/guide.md#reading-when-the-sweep-will-reclaim-a-grant)) and which grants it reclaimed ([how](docs/guide.md#reading-a-sweep-reclaim-from-status)) | sweep invariants I3–I6 |

The table is also machine-checked against the test suite: the packaged claim ladder ([`ccs.testing.claim_ladder`](src/ccs/testing/claim_ladder.py)) pins every claim-phrase above to the tests that would fail without it — resolved at collection time and two-way drift-guarded by [`tests/conformance/test_claim_ladder.py`](tests/conformance/test_claim_ladder.py), so a claim cannot outlive its proof, and the ladder has no cross-host rung (a test fails if one is added).

**Scope, honestly:** the guarantees hold for writers that go through the coordinator, under a single coordinator (one host). Both registries hold one lock across every check-and-act sequence — the durable SQLite registry and the in-memory one carry the same concurrency contract, so an embedder may drive either from several threads. Concurrent same-key writers on one host are covered, with one gap narrowed but still open ([#248](https://github.com/Cohexa-ai/agent-coherence/issues/248)): a plain `write()` made after a peer's compare-and-swap has committed but before the peer's bytes reach disk is lost when the writing volume holds no live view of the file — it never read it, it read it only inside that window (the coordinator refuses such a read, even where `read()` hands back the old bytes under the default `on_stale_read="allow"`), or a `write_cas` / `write_cas_at` it ran ended in `ViewWedged`. A volume that read the file before the peer committed is refused instead. This package's coordinator now refuses the blind `write()` too, and the MCP `swg_write`, while the peer's bytes are still landing, for at most 60 seconds: `write()` raises `CommitLanding` and nothing is written ([details](docs/guide.md#mixing-plain-and-compare-and-swap-writers)). The loss stays possible where that refusal does not reach: a write that does not ask for it lands inside the window (a Claude Code hook edit, a client older than this release, a write the coordinator admitted without deciding it in time, or an edit made outside the coordinator), which also lifts the refusal for later writers; a second compare-and-swap of the file wins before the first one lands; the peer committed through the HTTP `/session/commit` route; the coordinator restarts inside the window; the peer's disk write takes longer than 60 seconds; the file is tracked but not in strict mode; the writer is a `remote_endpoint` volume; or the coordinator is the Claude Code plugin's Node coordinator. There both calls report success, disk keeps the peer's bytes while the coordinator records the lost write as the newest version, and every `write_cas` / `write_cas_at` on the file raises `ViewWedged` until a plain `write()` replaces it. Edits that *bypass* the coordinator entirely (a human in an editor, a formatter, a regenerating script) are caught at the `read()`/`write()` boundary by content-hash checks — the [foreign-edit guards](#foreign-edit-guards-writes-that-bypass-the-coordinator) below, enforced by tests rather than TLA+; the batch CAS path has a narrower boundary, spelled out in [Atomic multi-file publish](#atomic-multi-file-publish). Specs, the invariant ↔ implementation map, and the mutant recipes live in [`formal/tla/`](formal/tla/README.md).

**Correctness is the wedge; the token savings come with it.** In the in-process adapters (`CCSStore` and the LangGraph, CrewAI, AutoGen and OpenAI Agents SDK adapters), under the default `lazy` strategy, a write sends peers an invalidation signal instead of rebroadcasting the full artifact, so read-heavy fleets stop re-paying for state they already hold. `CoherentVolume`, MCP and Claude Code hook peers get no signal: each learns of the write at its next request to the coordinator. The table below counts no tokens for invalidation signals:

| Workload | Agents | Reads:Writes | Hit rate | Savings |
|---|---|---|---|---|
| Planning (read-heavy) | 4 | 12:1 | 75% | **69%** |
| Code review (moderate) | 3 | 15:4 | 60% | **47%** |
| High-churn (write-heavy) | 4 | 8:5 | 50% | **29%** |

*Measured on real LangGraph graphs that call a fake chat model, not a live one. Token counts are estimates of the artifact content that store reads and writes move, not tokens a model used. In the code-review and high-churn rows, Writes include the setup write that seeds the shared artifact. To run them, see [Real-workload benchmarks](docs/guide.md#real-workload-benchmarks) in the user guide.*

Those are the **spatial** savings (more agents sharing one artifact). The **temporal** dimension — a source that changes between turns — has its own pre-registered benchmark, **TC-1** (#116): a reproducible savings-regime map of how many re-fetches coherence-gating avoids as the change-rate rises. It runs four agents that write at 5% of their actions and sweeps how often the source changes, so some of the re-fetches it counts follow a peer's write, not a source change. The metric is *re-fetches-avoided* — a proxy, a regime map, **not** a token/dollar invoice. Run the full grid with the command in [docs/reproduce.md](docs/reproduce.md#temporal-cost-sweep-tc-1) (`python tools/run_cost_sweep.py` with no flags runs a smaller, faster grid); the locked verdict + numbers (PASS at n=50; savings cross 30% at r≈0.32, interpolated between the r=0.30 and r=0.35 samples) live in [`benchmarks/cost_preregistration.md`](benchmarks/cost_preregistration.md). Shipped in `v0.9.3`.

## RAG & shared agent memory

RAG corpora and agent memory are **shared mutable state**, so the stale-read→write lost update lands there too — and *a consistent store doesn't save you*: the staleness is in the **agent's cached view of a record**, not the store. Two agents read a record at v1; one writes v2; the other, still on its v1, writes an edit computed from v1 and clobbers v2. `agent-coherence` keeps the **readers** current — `CCSStore` is a drop-in for `langgraph.store` (composing with Mem0, Letta, LlamaIndex, a vector store, or a plain file underneath whatever you already use; it stores no vectors and does no ranking), so a peer's commit invalidates the stale cached view (read-side coherence). Preventing the stale **write-back** itself is the write side — route those writes through `CoherentVolume` or `write_cas`.

- **Runnable, deterministic demo** (offline, no keys): `python -m examples.coherent_volume.main` reproduces the documented lost update, then prevents it.
- **Honest scope:** writes that go through the coordinator are caught. Auto-watching an *unmanaged external source* that changes with no coordinator write (a hand-edited file, an out-of-band re-index) is the source-watcher case — **on the roadmap, demand-gated, not shipped today.**
- **Positioning + FAQ:** [agent-coherence.dev/rag](https://agent-coherence.dev/rag/).

---

- 📖 [User guide](docs/guide.md) — installation, namespace convention, strategies, observability, telemetry, examples, full API reference
- ⚠️ [Limits and boundaries](docs/guide.md#limits-and-boundaries): what the software does not do, when each guarded case holds, and when you do not need it
- 🔎 [RAG & shared memory](https://agent-coherence.dev/rag/) — coherence for retrieval corpora and agent memory stores, with the runnable lost-update demo
- 🗂️ [Coherent workspace](#coherent-workspace-the-data-plane-for-shared-files) — `CoherentVolume`, the data-plane appliance for plain files shared across processes
- 🧱 [BYO substrate](#byo-substrate-coherence-over-the-store-you-already-run) — `CoherentRow` / `CoherentObject`, the same coherence over a Postgres row or an S3 object you already run
- ⏪ [Workspace versioning & restore](#workspace-versioning--restore) — `WorkspaceVersioner`, checkpoint a mixed file + S3 workspace, name who may restore it, and bring it back with per-member honesty
- 🛡️ [Foreign-edit guards](#foreign-edit-guards-writes-that-bypass-the-coordinator) — catch out-of-band edits (a human, a formatter, a script) at the read/write boundary, and count the ones in between offline ([foreign-write detection](docs/guide.md#foreign-write-detection--who-wrote-this-behind-my-back))
- 🔌 [MCP server](#mcp-server-stale-write-guard-fs) — `stale-write-guard-fs`, the same guarantee for any MCP client, no Python integration required
- 🚦 [Effect-ordering gate](#effect-ordering-gate): `gate()` fires an agent's effect only on the input state it decided from, meaning the same value and the same grant. `swg_gate` runs the same check over MCP. Over HTTP, [`POST /hooks/effect-fence`](docs/guide.md#effect-fence-over-http) compares the content hash you send with the coordinator's record. The gate records nothing; to know after a timeout or crash whether an effect already ran, begin and settle an [effect-outcome record](docs/guide.md#effect-outcome-record), in process, over HTTP, from `CoherentVolume` or with `swg_effect_begin` and `swg_effect_settle`.
- 📸 [Multi-artifact snapshot sessions](#multi-artifact-snapshot-sessions) — read several artifacts as one consistent cut; no torn reads
- 📦 [Atomic multi-file publish](#atomic-multi-file-publish) — `atomic_publish`, land a set of files all-or-nothing; never a torn pair
- 🧾 [Basis check](#basis-check-act-only-while-every-input-is-unchanged) — a check, review or approval records the version of every input it read; later, maybe from another process, `check_basis` answers at one instant whether all are unchanged and names every one that moved, and `commit_if_basis` writes one file only while they all are. In process, on `CoherentVolume` and over HTTP; served by the Python coordinator only
- 🤝 [Targeted grant handoff](docs/guide.md#targeted-grant-handoff) — hand a file to one named session; the giver's later write is refused as `handed_off` until the version moves, the successor declines, or the giver withdraws. From Claude Code, `CoherentVolume`, MCP or HTTP; served by the Python coordinator only
- 🔒 [Acquire-or-fail on `pre-edit`](docs/guide.md#acquire-or-fail-on-pre-edit) — a `pre-edit` that sends `"if_unheld": true` is refused as `other_holder`, naming the holder, while another agent holds the file, and nothing changes hands. It holds among opted-in callers only: an ordinary pre-edit still displaces an opted-in holder. Tracked paths only, so opt in on strict-mode paths. `CoherentVolume(on_held="refuse")` sends the flag on managed paths and raises `OtherHolder`, and the MCP server started with `SWG_ON_HELD=refuse` sends it from `swg_write` and answers `other_holder`. The Claude Code hooks do not opt in unless a workspace runs `echo refuse > .coherence/hook_on_held`, which is off by default because its deny that names a holder is not yet measured with real Claude Code sessions: then the hook client opts in on each edit of a strict-mode path and denies an edit of a file another agent holds, naming the holder ([details](docs/guide.md#refusing-a-held-strict-file-in-claude-code-sessions)). Both hook clients read the setting, this package's and the Claude Code plugin's Node hook client in plugin 0.8.0 and later, with the same values and the same deny texts, and the same decisions for a file both count as strict ([where they differ](docs/guide.md#refusing-a-held-strict-file-in-claude-code-sessions)); and a refused session that had read the file is denied once more after the holder commits, then reads the file again ([#514](https://github.com/Cohexa-ai/agent-coherence/issues/514)). Served by the Python coordinator, where the request carries its caller principal, and by the Claude Code plugin's Node coordinator from plugin 0.7.0, which needs no principal, lets the request take back a grant another agent has held 30 minutes or more, and advertises the refusal in `/status`, so a refuse-mode volume attaches to it
- 🧮 [Formal verification](formal/tla/README.md) — the TLA+ specs, invariant ↔ implementation map, mutant recipes
- 🩺 [`ccs-diagnose` CLI](docs/ccs-diagnose.md) — find divergent reads in your existing LangGraph graph without changing any code
- 📊 [Conflict-outcome counters](docs/guide.md#conflict-outcome-counters--how-often-did-it-actually-fire) — count how often each typed refusal actually fired, read offline from a closed `state.db`
- 🧩 [Claude Code plugin](https://github.com/Cohexa-ai/agent-coherence-plugin) — cross-session coherence for the prose rules (CLAUDE.md, plan.md) parallel Claude Code sessions share. In strict mode, a session whose copy of a file went stale is denied once, and its next Read of the file is admitted at the current version when the bytes it reads are the recorded ones; an Edit or Write sent before that Read is still denied ([details](docs/guide.md#after-a-strict-mode-stale-deny)). `CoherentVolume`, the MCP server, the substrate session, the effect fence's re-validate read and the raw HTTP capture keep the deny until they recover their own way. A coordinator restart costs one more deny; a Read and a Write sent in one message, or a Read of part of the file, can let a whole-file write from an old copy through ([#624](https://github.com/Cohexa-ai/agent-coherence/issues/624)); and a `CoherentVolume` from 0.16.0 or earlier, reading through an upgraded coordinator such as the plugin's, recovers after two plain reads, without `reacquire()`, so a `write()` of a buffer built before a peer's commit can land: upgrade the library together with the plugin ([#629](https://github.com/Cohexa-ai/agent-coherence/issues/629)). The hook client's refusal of held strict files stays off by default
- 🔍 [Why coherence matters](docs/why-coherence-matters.md) — the gap across LangGraph, CrewAI, AutoGen, and Claude Agent SDK
- 🧭 [The MESI-derived approach](docs/agent-coherence-approach.md) — how the protocol maps each documented gap to a shipped surface, with boundaries
- 🪪 [Caller principal](docs/guide.md#caller-principal) — once a writer claims one, a request naming its session without it cannot release its grants or commit under its name; clients that never claim keep working
- 🔐 [Security & supply chain](docs/security.md) — kill switches, hash-pinned install, attestation verification, threat model
- 📜 [Changelog](CHANGELOG.md) — version history
- 📄 [Paper on arXiv (2603.15183)](https://arxiv.org/abs/2603.15183) — formal protocol, TLA+ verification, simulation results

## How it works

Each shared artifact is cached locally per agent and reads serve from the local cache when that copy is fresh. Writes commit to a coordinator. In the in-process adapters, under the default `lazy` strategy, a write then sends peers an invalidation signal instead of rebroadcasting the full artifact, so a peer's next read fetches the new version; the simulator (`ccs.simulation`) counts each signal as 12 tokens. `CoherentVolume`, MCP and Claude Code hook peers get no signal, and each learns of a write at its next request to the coordinator. Consistency is single-writer-multiple-reader per artifact with bounded staleness — peers re-fetch on next read.

Two write disciplines share the same guarantee. **Pessimistic:** acquire EXCLUSIVE, commit; a writer whose view went stale is denied and must `reacquire()`. **Optimistic:** `write_cas` — read, compute, commit-CAS; the loser of a race gets a typed conflict and bounded retry. Crash recovery composes with both: a reclaimed writer that completes later is rejected at commit even when the version is unchanged. A pessimistic commit is refused because the writer no longer holds its grant; a commit-CAS is refused by the read-generation fence, because reclaiming a stalled grant bumps the artifact's ownership epoch. On the read side, a [snapshot session](#multi-artifact-snapshot-sessions) pins a consistent cut across several artifacts, so a multi-artifact read never sees a torn mix of versions.

Five synchronization strategies ship out of the box: `lazy` (default), `eager`, `lease` (TTL-based), `access_count`, and `broadcast`. Pick the one that matches your workload's read/write ratio and how aggressively cached reads should refresh.

## Architecture

- **Protocol** (`ccs.core`, `ccs.strategies`) — coherence state machine and synchronization strategies; no framework dependencies.
- **Coordinator** (`ccs.coordinator`) — authority service tracking directory state, publishing invalidations, arbitrating commit-CAS, and reclaiming stale grants (crash recovery + read-generation fence).
- **Adapters** (`ccs.adapters`) — framework integrations for LangGraph, CrewAI, and AutoGen (~100 lines each), plus an experimental OpenAI Agents SDK adapter (`Session`-cache coherence + `RunHooks`).
- **Coherent workspace** (`ccs.adapters.coherent_volume`) — the **data-plane appliance**: an out-of-process coordinator client that brings the same guarantee to plain files on disk, no framework required. See [Coherent workspace](#coherent-workspace-the-data-plane-for-shared-files).
- **MCP server** (`ccs.mcp`) — the `stale-write-guard-fs` stdio server that exposes the coherent-workspace guarantee to any [Model Context Protocol](https://modelcontextprotocol.io) client over thirteen `swg_*` tools. See [MCP server](#mcp-server-stale-write-guard-fs).
- **Simulation** (`ccs.simulation`) — deterministic tick-driven engine for scenario benchmarks with failure injection.
- **Event bus** (`ccs.bus`) — the transport for invalidation signals; in-memory and in-process only (`InMemoryEventBus`).

Protocol safety properties — single-writer, monotonic versioning, the crash-recovery sweep invariants, the OCC no-lost-update, the reclamation fence's no-stale-apply, the effect gate's no-stale-admit, version retention's no-collected-read, the snapshot session's no-read-skew-within-cut, workspace restore's no-partial-restore-registered, and the basis check's no-stale-basis-admit — are model-checked with [TLA+/TLC](formal/tla/README.md). CI runs the ten swept specs, split across three parallel jobs, on every pull request that changes a TLA+ input (the specs and their configs, the Makefile, the workflows, and the scripts that decide and judge the run) and on every run outside a pull request.

## Coherent workspace: the data plane for shared files

The framework adapters wrap a store. `CoherentVolume` is the other half — the **data-plane appliance**, the building block that makes a shared *workspace* coherent for plain files on disk, with no framework in the loop. Architecturally it's an out-of-process coordinator *client*, not an in-process wrapper: it writes the policy, spawns (or attaches to) a local coordinator over SQLite-WAL, and routes reads and writes through it. Your content stays on the real filesystem; the coordinator holds only MESI state, a content hash, and a version per managed file. On a Linux disk that folds no file names, the coordinator can keep that state in a Postgres store you provision instead of SQLite. That is experimental and off by default: one coordinator per workspace and per Postgres tenant, on one machine, and the one Postgres primary is a single point of failure that nothing here replicates or fails over ([details](docs/guide.md#keeping-coordinator-state-in-postgres)). Point a sibling volume in another process at the same workspace and it attaches to the same coordinator, so a single-host fleet shares one coherent view. Every volume in that fleet must declare the **same** `managed` globs: an attaching volume adds nothing to a running coordinator's policy, so at attach each volume checks the globs it declared against the coordinator's strict, tracked and ignored sets and refuses, naming them, if any is not enforced. A mixed-globs fleet is unsupported; it fails closed rather than quietly. Such a volume also attaches to the Claude Code plugin's Node coordinator from plugin 0.7.0, in refuse mode too, but only to one already running whose `.coherence/tracked.yaml` and `.coherence/strict_mode.yaml` list its globs: a volume never starts the Node coordinator, and one built while no coordinator runs writes its globs and starts this package's coordinator, which refuses a store the Node coordinator created. There it gets no caller principal, has no snapshot sessions or handoffs, and `gate()` always holds ([details](docs/guide.md#a-volume-on-the-node-coordinator)).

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

**Scope, honestly.** Plain `write()` prevents the **sequential** stale-read→write lost update for a single-host fleet sharing one workspace (A reads v1, B reads v1, A commits v2, B's stale write is denied → B re-reads); **concurrent** same-key racers go through `write_cas` — one winner, the loser gets a typed conflict and re-derives, never a silent drop. Do not mix the two on one file: a compare-and-swap commit is recorded before its bytes reach disk, and on this package's coordinator a `write()` from another volume in that moment raises `CommitLanding` and writes nothing, for at most 60 seconds; wait about a second, re-read with `read_with_version()` and `write_cas_at()` at the version that read returns ([details](docs/guide.md#mixing-plain-and-compare-and-swap-writers)). A volume built with `on_held="refuse"` raises `OtherHolder` instead of taking a managed file another agent holds; that holds among refuse-mode writers only, and it needs a coordinator from 0.16.0 or the Claude Code plugin's Node coordinator from 0.7.0 ([details](docs/guide.md#refusing-a-file-another-agent-holds)). On such a coordinator, every spelling the workspace disk opens as one file (`PLAN.MD` and `plan.md` on macOS, a composed or a decomposed `é`, `./` and `//` variants) reaches that file's one record, so it meets the same holder, refusal and strict-mode rule; on a disk that folds nothing, names that differ by case or accent form stay separate files ([details](docs/guide.md#one-file-many-spellings)). A refuse-mode write through a link whose name is under `managed` to a file outside it raises `LinkOutOfManaged` instead of taking that file from its holder ([details](docs/guide.md#refusing-a-file-another-agent-holds)). Edits that bypass the volume entirely are caught at the boundary by the [foreign-edit guards](#foreign-edit-guards-writes-that-bypass-the-coordinator). It does **not** catch an agent that re-reads fresh bytes and then writes a buffer computed from older ones. A volume keeps the write grant of each file it wrote until it calls `release(path)` or `close()`, or a `with` block or `coherent_workspace()` closes it; a volume that exits without `close()` leaves its grants to the coordinator's sweep (about 10 minutes), or on the Node coordinator, which has no sweep, to an opted-in request after 30 minutes ([details](docs/guide.md#letting-go-release-and-close)). Each `write_cas` conflict or `reacquire()` gives the volume a new identity on the coordinator; the volume tells the coordinator once it no longer uses one, and at `close()` that it is done with all of them, so their per-file state, heartbeat and `/status` row leave the coordinator on this package's coordinator from 0.16.0 or the Claude Code plugin's Node coordinator from 0.7.0; an older coordinator keeps them ([details](docs/guide.md#attempts-a-volume-ends)). The `open()` shim is convenience, not the contract: it covers `open()`/`pathlib` text+binary read/write, but not raw `os.open`, subprocess redirection, `mmap`, or append/update modes — those delegate to the original `open()` unchanged. Run it yourself: `python -m examples.coherent_volume.main` (offline, deterministic, no keys), or read the [positioning + FAQ](https://agent-coherence.dev/rag/).

## Foreign-edit guards: writes that bypass the coordinator

Coordination covers writers that opt in — but real workspaces also get edited from *outside*: a human fixes a file in an editor, a formatter rewrites it, a CI script regenerates it. Without a guard, the next agent write silently buries that edit, and the next agent read silently builds on bytes the coordinator never saw. `CoherentVolume` guards both boundaries with a content-hash check:

- **Write boundary — on by default.** Before writing, the volume checks whether the managed file's on-disk bytes changed out-of-band since it last read or wrote them. If they did, the write raises `StaleView` instead of clobbering the foreign edit — recover with `reacquire()` (fresh read → re-derive → re-write). Opt out with `CoherentVolume(on_stale_write="allow")` to restore last-writer-wins.

- **Read boundary — opt-in.** With `CoherentVolume(on_stale_read="raise")`, re-reading a managed file whose bytes changed out-of-band raises `StaleView` instead of returning bytes your other state wasn't computed from; in strict mode the coordinator enforces the same check server-side. A volume does not deny its own just-written bytes once their commit is recorded — the benign commit→disk-write lag window is recognized and suppressed; bytes whose commit never reached the coordinator are refused until a `write()` records them. `on_stale_read` governs `read()` only. Whatever it says, the versioned reads — `read_with_version()`, `read_with_version_generation()` and the MCP `swg_read` — refuse a managed file whose bytes are not the coordinator's content at the version it reports, outside that same window after the volume's own commit: they raise `StaleView` whose `reason` is `split_pair`, so it can be told from other stale views (`swg_read` answers a `stale_view` deny with no version), rather than hand out a version a compare-and-swap would then be checked against.

```python
vol = CoherentVolume(workspace_root, managed=("plans/**",), on_stale_read="raise")
# a formatter rewrites plans/plan.md out-of-band …
vol.write("plans/plan.md", revised)   # StaleView — the foreign edit survives
fresh = vol.reacquire("plans/plan.md")  # recover: fresh read, re-derive, re-write
```

**Scope, honestly.** These are content-hash checks at the volume's read/write boundary — best-effort point-in-time detection, not filesystem interception. A write that never goes through the volume is *caught at the next volume read/write of that file*, not blocked as it happens; watching unmanaged external sources is on the roadmap, demand-gated. What happens before that next read or write is now observable: the Python coordinator's sweep asks git which coordinated files changed on disk and records each change it cannot account for as `foreign` — counted, never denied — and `ccs.diagnose.foreign_writes.read_foreign_write_report` reads the tally back offline from a closed `state.db` ([foreign-write detection](docs/guide.md#foreign-write-detection--who-wrote-this-behind-my-back)). It watches only files git tracks, and only when the coordinator's root is the top of its git work tree ([#241](https://github.com/Cohexa-ai/agent-coherence/issues/241)). These guards are enforced by tests, not TLA+ — the model-checked invariants cover the protocol state machine, not disk bytes. They cover `read()`/`write()` (and the MCP tools that wrap them); the CAS paths check *versions* instead — `write_cas`/`write_cas_at` still fail closed on a foreign edit (the content-checked comparand read wedges rather than clobbering), but a multi-file `atomic_publish` **does not check disk content at all** — see its [scope note](#atomic-multi-file-publish).

## MCP server: `stale-write-guard-fs`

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

| Tool | What it does |
|---|---|
| `swg_read` | Tracked read — registers the agent's view of the file. If the bytes on disk are not what the coordinator recorded, the read returns a `stale_view` deny with no version. Retry `swg_reacquire` + `swg_read` for up to about a minute first, since a peer's commit may still be reaching disk; if it stays denied past that, the bytes on disk were never recorded (an out-of-band edit, a commit whose disk write failed, or a write whose commit did not reach the coordinator), and reading again does not clear it, so `swg_write` the reacquired content to record it |
| `swg_write` | Guarded write — a stale view or a foreign edit gets a typed `stale_view` deny with `recover: reacquire`, never a silent overwrite. With `SWG_ON_HELD=refuse`, a file another agent holds gets an `other_holder` deny with `recover: wait_then_reacquire`, and nothing is written. On this package's coordinator, a write made while another session's compare-and-swap commit of the file is still reaching disk gets a `commit_landing` deny with `recover: read_then_merge`, in either mode, and nothing is written. A write keeps its write grant until `swg_release` |
| `swg_reacquire` | Recovery — clears the stale view + mandatory fresh read after a deny; drops every hold the session has |
| `swg_release` | Gives back the session's write grant on one file and keeps its other holds, so agents waiting for that file need not wait for the grant to expire |
| `swg_write_cas` | Single-shot version-checked write for concurrent same-key contention |
| `swg_gate` | Effect fence — re-checks the `(version, owner_generation)` pair from your `swg_read` right before an irreversible external action (a webhook, a deploy, an opened PR), and denies if the value moved OR the grant it was read under was reclaimed OR a peer's write-claim preempted it (which moves neither comparand — the fence also re-checks that the grant still stands) |
| `swg_status` | Three-state coordination health: `on` / `off` / `unknown`, plus this session's `session_agent_id`, the id another session names to hand it a path; the server's mode (`on_held`); the files this session holds (`held`); and who holds each tracked file for writing (`holder_agent_id`, `held_by`) |
| `swg_transfer` | Hands this session's claim on one or more paths to the session whose `session_agent_id` it names; until the handoff ends, this session's `swg_write` / `swg_write_cas` on those paths gets a typed `handed_off` deny ([Targeted grant handoff](docs/guide.md#from-the-mcp-server)) |
| `swg_accept` | As the successor, accepts a handoff without writing the path |
| `swg_decline` | As the successor, declines a handoff; the giver may write the path again |
| `swg_withdraw` | As the giver, withdraws a handoff, on the user's or host's explicit instruction only |
| `swg_effect_begin` | Records an action's key before the agent fires it, with the exact payload text, which the server hashes, and each input the decision read as `swg_read` returned it. Fire only after it answers state `unknown`; a key already begun or settled, or an input that moved since the read, gets a typed deny that says not to fire ([Effect-outcome record](docs/guide.md#effect-outcome-record)) |
| `swg_effect_settle` | Records the outcome the agent found, `confirmed` or `rejected`, with the evidence text, which the server hashes. While the workspace names a reconciler, only the reconciler settles and every call is refused `effect_reconciler_only` ([Naming a reconciler](docs/guide.md#naming-a-reconciler)) |
| `POST /hooks/effect-fence` | **Not a tool. It is the HTTP sibling of `swg_gate`.** The coordinator answers the fence question for any client that can make an HTTP request, with no MCP and no Python in the loop, and it is the only surface that can answer the no-content-claim leg. It never reads the file. It compares the content hash you send with the coordinator's record, so a change made outside the coordinator since your read still gets `proceed`. To catch it, hash the file again just before the call and compare that hash with the one you read. See [Effect fence over HTTP](docs/guide.md#effect-fence-over-http) |

The server binds one workspace per session (`SWG_ROOT`, defaulting to its working directory; the whole workspace is guarded unless `SWG_MANAGED` — a comma-separated glob list — narrows it), rejects path traversal and any access to the coordinator's own state directory, and fails closed on IO errors. `SWG_ON_HELD=refuse` is opt-in refuse mode: `swg_write` then refuses a managed file another agent holds instead of taking it, and its refusal tells the agent how to wait; unset, it takes the file as before. A refuse-mode server whose coordinator cannot refuse prints one line and exits `2` rather than start ([details](docs/guide.md#stale-write-guard-fs-mcp-server)). Denials come back as typed, machine-readable payloads — an agent can parse `recover: reacquire` and self-heal instead of retrying blindly. If the coordinator stops answering, every tool call answers `coordinator_unavailable` with `recover: stop_and_report`: the agent stops, writes nothing by another route, and reports that the server must be restarted ([details](docs/guide.md#when-the-coordinator-does-not-answer)); in refuse mode the restarted server's writes can be refused by the old run's holds for about 10 minutes, or up to 30 on the Claude Code plugin's coordinator. If it fails while answering a read, or while releasing the write grant an earlier `swg_write` left held, the call answers `coordinator_failed`: the agent tries once more, then stops and reports; a write whose commit gets that answer, or an HTTP 5xx, may have landed, so it answers `commit_unconfirmed`, with `recover: write_again` for `swg_write`, whose bytes are already on disk ([details](docs/guide.md#when-the-coordinator-answers-with-a-failure)). An agent gives a file back as soon as it finishes writing it with `swg_release`, and when the host ends the server normally, it closes its volume first, so the files it wrote are given back to other agents at once rather than after the coordinator's sweep. The first server started on a workspace with no coordinator running hosts the coordinator in its own process, so its exit, even a normal one, stops the coordinator for the other servers there. Run the red→green demo: `python -m examples.mcp_stale_write_guard.main` (offline, deterministic, no keys).

**Scope, honestly.** Same contract as the volume it wraps: single-host, managed paths, cooperative — it guards agents that route file access through the tools; it cannot see edits made around them (those are caught at the next tool call on that file by the foreign-edit guards).

## Effect-ordering gate

Agents don't only overwrite files — they fire *effects* (a deploy, a PR, a shell command) computed from inputs they read earlier. If the input moved in between, the effect fires on stale state. `gate()` narrows that window: it captures the input's `(version, ownership generation)` pair at decision time, re-reads the pair at the effect boundary, and fires only if **both** are unchanged at that re-read — otherwise it holds the effect before it runs. The two comparands catch different failures: the version catches a peer that changed the input; the generation catches a coordinator sweep that reclaimed the grant the input was read under while the bytes never moved — a stalled agent whose lease lapsed mid-decision would otherwise fire its effect on revoked authority, with the version check none the wiser. One revocation moves *neither* comparand: a peer's pessimistic write-acquire takes the holder's grant with no commit behind it yet (version unmoved) and no epoch bump (that trigger is deliberately outside the bump set). The gate closes that leg by also requiring the re-read itself to be served under a *standing* grant — a preempted holder's re-read comes back stale, and the effect holds. That re-read is a verification read the coordinator does not re-grant, so the hold is level-triggered: a bare retry holds again until the caller reacquires. This third leg is enforced by tests (the claim ladder pins it), not TLA+ — the model-checked `NoStaleAdmit` covers the comparand pair.

```python
from ccs.adapters import CoherentVolume, gate

vol = CoherentVolume(workspace_root, managed=("deploy/**",))

# fires run_deploy(plan) only if deploy/config.txt is unchanged since decide() read it;
# else raises StaleView before the deploy runs — reacquire() and re-decide.
gate(vol, "deploy/config.txt", decide=plan_deploy, effect=run_deploy)
```

It's plain Python, so the same call drops into a LangGraph node, a CrewAI task, or a raw script unchanged.

**Three surfaces, one rule.** `gate()` is the Python spelling of the fence. `swg_gate` is the MCP one, and `POST /hooks/effect-fence` is the HTTP one, for any client that speaks neither. All three ask the same question, classify it with one branch table and answer from the same hold reasons, but they do not always reach the same reason for the same input. Those reasons are a wire vocabulary, published with each one's establisher and its own recovery in the [effect-fence contract](docs/guide.md#effect-fence-over-http). One leg is not the same everywhere: only the HTTP route can report `content_claim_absent`, the case where the coordinator records no content claim for the artifact at all. The Python and MCP surfaces read a hash *comparison* rather than the coordinator's own record, so "the claim matches" and "there is no claim" reach them as one value. The inputs differ too. `gate()` and `swg_gate` read the file at the effect boundary, so they hold a change made outside the coordinator. The HTTP route never reads the file. It compares the content hash you send with the coordinator's record, so a change made outside the coordinator since your read still gets `proceed`. To catch it, hash the file again just before the call and compare that hash with the one you read. And for a tracked path the coordinator holds no record of, the HTTP route holds `input_vanished`, while the verification read behind `gate()` and `swg_gate` registers the path at version 1 with the hash of the file as it is now, so they proceed for an input captured at version 1 even when the file changed after the capture, and hold `version_moved` for a later one ([#792](https://github.com/Cohexa-ai/agent-coherence/issues/792)).

**Scope, honestly.** The gate *orders* effects, it does not roll them back: it fires pre-effect and never undoes one, so for an escaping effect there's a residual re-read→fire window it narrows but can't close. It's single-host and cooperative — the agent opts in. Both comparands are fail-closed: an unconfirmed version (degraded read) or an unconfirmed generation (a strict-mode deny, or a coordinator that reports no generation, such as one older than v0.14.0) HOLDs rather than firing. For a pure *write* effect, use `vol.write_cas_at(path, expected_version, content)` directly, which is the atomic, no-window path. Gating several mutually-consistent inputs at once is a [snapshot-session](#multi-artifact-snapshot-sessions) operation on the coordinator, not this single-input wrapper. Run it: `python -m examples.effect_gate.main` (offline, deterministic, no keys), or add `--baseline` to see the stale fire it catches; `python -m examples.gate_effect_ordering.main` adds the reclaimed-lease act (version unchanged, authority revoked, deploy held).

## Multi-artifact snapshot sessions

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

Fail-closed by construction: reading an artifact that was **not** in the pinned read-set is refused with a typed rejection — never silently served from live state. Sessions have a bounded lifetime backed by a heartbeat lease: a session whose heartbeat lapses, or that is lost to a coordinator restart, is invalidated — later reads get a typed "session invalidated" rejection telling the agent to re-establish, never a quiet fall-through to whatever is current. Model-checked: `NoReadSkewWithinCut` and `PinAlwaysRetained` ([`formal/tla/Snapshot.tla`](formal/tla/Snapshot.tla)).

**Scope, honestly.** This prevents **read-skew** — torn reads across artifacts. It does not add write-skew prevention: commits validate per-artifact against the pinned base through the same optimistic CAS as `write_cas`, so two sessions that read one cut and write *different* artifacts can still interleave. Single coordinator, single host. When the coordinator retains version bodies it serves the pinned bytes directly; otherwise it returns the pinned version and content hash as a typed signal and the caller fetches the bytes from its own data plane.

## Atomic multi-file publish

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

Either every member's version advances or none does, and a moved member holds the whole batch — a torn *commit* is never a reachable state, formally specified as the `NoPartialPublish` invariant in [`formal/tla/AtomicPublish.tla`](formal/tla/AtomicPublish.tla). `AtomicPublish.tla` is specified and semantically validated but is not in the CI sweep — it is held out pending a bounded encoding that converges within the CI time budget, so `NoPartialPublish` is not among the invariants model-checked on every push. A single-file publish takes the direct CAS path; a multi-file publish opens a [snapshot session](#multi-artifact-snapshot-sessions) so the versions it checks are captured at one point (no member read across a peer commit). Run it: `python -m examples.atomic_publish.main` (offline, deterministic, no keys), or add `--baseline` to see the file-by-file torn pair it prevents.

**Scope, honestly.** The all-or-nothing guarantee is at the **coordinator commit** — that is what `NoPartialPublish` covers. Disk materialization happens *after* the commit and is best-effort: every file is staged to a temp then renamed into place, so a disk fault fails before any rename (disk stays uniformly old) and a rename failing partway raises a typed `PublishMaterializationError` naming exactly which files landed — never a bare error implying nothing published. This shrinks, but a crash between renames can't fully eliminate, the multi-file disk window (there is no POSIX multi-file atomic rename); on that error the coordinator is ahead of disk: write each file that didn't land again with `write()`, using the bytes you published (a versioned read of such a file is refused until then). That `write()` from the publishing volume is admitted at once, since a volume's own commit never refuses its own writes; another volume's plain `write()` of such a file raises `CommitLanding` on this package's coordinator, for at most 60 seconds. It is single-host and cooperative. The multi-file path also adds a small capture→commit window (the session open); a peer winning it **holds** the publish rather than tearing it. This is all-or-nothing *publish* of a file set — not rollback of effects that already escaped, and not write-skew prevention across sessions. And the staleness it detects is *version* drift: only writes routed through a volume advance versions, so an edit that bypasses the volume entirely (a human in an editor, a formatter, a script writing a member directly) is invisible to a multi-file publish — the batch commits and overwrites it. A single-file publish and plain `write()` fail closed on that same edit via the [foreign-edit guards](#foreign-edit-guards-writes-that-bypass-the-coordinator); use `atomic_publish` only for file sets whose every contending writer goes through a volume.

## Basis check: act only while every input is unchanged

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

Every member is compared at one instant, under one hold of the coordinator's locks; the commit form compares the basis again inside the target's own compare-and-swap, so a peer's commit of an input cannot land between the compare and the write. A hold names each moved input with one reason from a closed set (`version_moved`, `input_vanished`, `basis_member_unmanaged`, `basis_member_replaced`, `basis_member_content_differs` or `content_claim_absent` when a member names a content hash, or `version_unconfirmed` when nothing could be compared in time) and a recovery class (`rederive` or `retry`); a refused target is reported apart from the inputs. The same calls exist in process (`CoordinatorService.check_basis` / `commit_if_basis`) and over HTTP (`POST /basis/check`, `POST /basis/commit`, with a strict schema: a malformed request is `400`, never a hold). Run it: `python -m examples.basis_gate.stale_check` and `python -m examples.basis_gate.stale_approval` (offline, deterministic, no keys) — a peer edits two inputs between the read and the act, and each guard is shown against it. Full contract, every answer and the HTTP tables: [Basis check](docs/guide.md#basis-check).

**Scope, honestly.** A `proceed` is true at its instant only: it does not make a later act atomic, so when the act is a file write, use `commit_if_basis`. It compares versions and registrations — a byte-identical re-save holds, a sweep's reclaim of a grant does not, and grant state is not consulted, so build the act from the bytes `read_for_basis` returned, not a later read of the disk. It compares only the inputs you pass: a retry that leaves out an input the decision read, or passes a freshly read member with work built from the old bytes, proceeds. A member can also name the SHA-256 of the bytes the work was built from, in process, over HTTP and on `CoherentVolume`, and then holds when the coordinator records another hash or none. On `/basis/commit` that member hash is what was read, while the top-level `content_hash` is the hash of the bytes written, recorded as given. A commit that passes no hash records the hash of the body it commits, so after any commit a member naming the hash of the older bytes holds. An edit made outside the coordinator moves neither the hash nor the version ([what it covers](docs/guide.md#naming-the-content-hash-of-what-you-read)). Single host, cooperative writers. Served by the Python coordinator only: the Claude Code plugin's Node coordinator answers the routes `404`, and `CoherentVolume` raises `BasisCheckAbsent` rather than answer `proceed`. The compare is model-checked in [`formal/tla/BasisGate.tla`](formal/tla/README.md) on the in-memory and SQLite registries (the Stale-basis commit row above); bytes, content hashes, the target's grant checks and the HTTP answer bodies are covered by tests.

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

The value over the substrate's own conditional write (`UPDATE … WHERE version=?`, S3 `If-Match`): a bare CAS rejects A's write *at write time*, and so does the bare binding's `cas_write`. Wrapped in `CoordinatedSubstrate`, the binding tells A its **cached view went stale before it acts** (for keys that match the `managed` globs the coordinator started with), in the **same typed vocabulary** a file (`CoherentVolume`) or a store key (`CCSStore`) uses — one coherence surface over a row, an object, or a file. A declarative [Coherence Manifest](docs/guide.md#byo-substrate-bindings-coherentrow-coherentobject) wires each artifact to a substrate and an honest guarantee **tier**, with credentials as references (`secret-file:` / `aws-default`, never literals) and SSRF-constrained connection targets.

**Scope, honestly.** v1 ships two `native-CAS` bindings (Postgres + S3) and a `forward-only` tier for action backends (a Slack post, a Gmail send — decision-input freshness only, no CAS). The value is **invalidation-before-act + cross-substrate uniformity**; the read-generation fence over a substrate is a documented roadmap item, **not claimed** — v1 OCC writers ride admit-on-absent + the version-CAS. Single-host and cooperative; when the substrate is itself distributed (S3, managed Postgres) the no-lost-update guarantee is the *substrate's* and identical with or without this layer. Run it: `python -m examples.coherent_row.main` / `examples.coherent_object.main` (offline, deterministic, no keys — an in-memory substrate stand-in; production points the same binding at real Postgres / S3). Full API, per-binding least-privilege, and the honest tier table: [BYO substrate bindings](docs/guide.md#byo-substrate-bindings-coherentrow-coherentobject).

## Workspace versioning & restore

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

**Who may restore a checkpoint, and releasing its pins.** A checkpoint records who took it, and nothing checks a restore against that: often the point is that someone else restores it. To restrict who may, name a **receiver** when you take it — `wv.checkpoint(name, receiver=<their owner id>)`, or `receiver_session_id` on `POST /workspace/checkpoint` — and any other controller is refused `not_the_receiver`. With or without a receiver, the first controller to register a restore **claims** the checkpoint: any other controller is then refused `already_registered`, the claimant's own retries stay idempotent, and the claim is never released, so if that controller stops, resume with it or take a new checkpoint (which captures the workspace as it is now). A registration is also checked against the checkpoint itself: a path it does not describe (`not_a_checkpoint_member`) or bytes other than the captured ones (`fingerprint_mismatch`) are refused before anything changes. In-process, `restore()` checks the receiver and the claim before it writes anything and raises `CheckpointRegistrationRefused`; the CLI exits `2`. `wv.release_checkpoint(checkpoint_id)` drops the pins a checkpoint holds — keeping any S3 hold another checkpoint in the same registry still relies on — and leaves its manifest in place. It is one-way and Python-only, and each S3 member must first be re-declared on that versioner through the binding and key that placed its hold. More in the guide: [who may restore a checkpoint](docs/guide.md#who-may-restore-a-checkpoint-and-what-its-registration-accepts) and [dropping a pin](docs/guide.md#the-honesty-model-restore-tiers-and-pin-states).

**Scope, honestly.** Single-host coordinator — checkpoints, pins, and restore progress live in local coordinator state and make no cross-host claims. Restore is over **artifacts, never effects**: a file or an object comes back, a sent message does not. File members are detection-only (`no-arbiter`) — only a backend with a native conditional write arbitrates a racing foreign writer — and they ride coordinator retention, which offers no per-version hold: their tier stays `restorable-unpinned`, and a version that ages out surfaces as `target_lost` rather than restoring different content. Restore is a *forward* commit carrying old bytes: versions strictly increase, history is never rewritten. And a restore is **not a merge**: a member whose content moved after the capture is put back over, the later content is gone, and nothing on this path refuses that write. What you get is the record of it — per member, the version and the digest discarded, where the leg could read them — plus `restore --exit-nonzero-on-discarded-content` to make such a run exit non-zero after the fact. Exit `0` means no member ended in an absorbed outcome; it never meant nothing was overwritten. S3 members are captured and restored through the Python API, because their bindings carry credentials the CLI never holds. Run it: `python -m examples.workspace_versioning.main` (offline, deterministic, no keys), or add `--baseline` to see the loss first; `python -m examples.session_handoff.main` runs two sessions as separate processes that hand work over through a checkpoint and a restore, including the bounded `conflict` when the first is still writing. Full honesty model — tiers, pin states, the retention caveat, the exit-code contract: [guide § Workspace versioning & restore](docs/guide.md#workspace-versioning--restore-workspaceversioner).

## Status

**`v0.17.0` released — an effect-outcome record, a basis check that writes one file only while every input is unchanged, and a plain write refused rather than lost while a compare-and-swap commit lands.** A caller that drives a payment, a deploy or a message records it under a key before it fires, so a retry after a timeout or a crash learns that the effect may already have fired instead of firing it again: in process, over HTTP, from `CoherentVolume` and over MCP (`swg_effect_begin`, `swg_effect_settle`). A basis check records the version and registration of every file a decision read, and optionally the hash of its bytes, and `commit_if_basis` writes one file only while all of them are unchanged. On this package's coordinator, a plain `write()` of a strict-mode file made while another session's compare-and-swap commit of it is still reaching disk raises `CommitLanding` and writes nothing; a `remote_endpoint` volume is not guarded. `CoherentVolume` never reads or writes a path into the coordinator's state directory that a caller names (such a path raises `WorkspacePathRefused`), and `agent-coherence-verify-evidence` checks a signed evidence export offline. A coordinator can also keep its state in a Postgres store you provision; that is experimental and off by default, takes one coordinator per workspace and per Postgres tenant, makes the one Postgres primary a single point of failure that nothing here replicates or fails over, and is refused for a workspace on a disk that folds file names (the macOS default) ([details](docs/guide.md#keeping-coordinator-state-in-postgres)). This builds on 0.16.1: a strict-mode session that can read a stale file again and keep working, and an opt-in deny for edits of a held strict file.

**Upgrading.** Back up `.coherence/` before the first start: the registry schema moves from 10 to 11, a writer of this release migrates the store, and 0.16.x then refuses it. If you stop a 0.16.1 coordinator with `--prepare-for-migration` before upgrading, check that the process named in `.coherence/server.pid` has exited, and end it if not, before you back up and upgrade; the guide's [Upgrading from 0.16.1](docs/guide.md#upgrading-from-0161) has the steps. Upgrade the coordinator and its clients together. A plain write can now raise `CommitLanding`, a path into `.coherence` raises `WorkspacePathRefused`, `**/plan.md` no longer matches `myplan.md`, and in remote coordinator mode (experimental, demo-grade and off by default) the secret and CA files must be regular files; the guide's [Upgrading from 0.16.1](docs/guide.md#upgrading-from-0161) lists the changes and the backup steps, and [CHANGELOG.md](CHANGELOG.md) has the full upgrade note. Plugin 0.7.1 works with this release; pair it with plugin 0.8.0 or later for the same `**/` matching. From 0.16.0, read the 0.16.1 upgrade note in [CHANGELOG.md](CHANGELOG.md), then [Upgrading from 0.16.1](docs/guide.md#upgrading-from-0161). From 0.15.0, read [Upgrading from 0.15.0](docs/guide.md#upgrading-from-0150) as well.


See [CHANGELOG.md](CHANGELOG.md) for the full version history and [releases](https://github.com/Cohexa-ai/agent-coherence/releases) for tagged artifacts. Alpha — APIs may change before `v1.0`.

## Paper

**Token Coherence: Adapting MESI Cache Protocols to Minimize Synchronization Overhead in Multi-Agent LLM Systems**
arXiv:[2603.15183](https://arxiv.org/abs/2603.15183)

<details>
<summary>BibTeX</summary>

```bibtex
@article{parakhin2026token,
  title   = {Token Coherence: Adapting MESI Cache Protocols to Minimize
             Synchronization Overhead in Multi-Agent LLM Systems},
  author  = {Parakhin, Vladyslav},
  journal = {arXiv preprint arXiv:2603.15183},
  year    = {2026}
}
```

</details>

## Community

Questions, war stories, and ideas welcome in [Discussions](https://github.com/Cohexa-ai/agent-coherence/discussions). If you've hit a stale-read bug in a multi-agent workflow, [open an issue](https://github.com/Cohexa-ai/agent-coherence/issues/new) — I'd like to hear about it.

## License

Apache-2.0. See [LICENSE](LICENSE).

Third-party data: `src/ccs/core/fold_data/fold_table.json` is derived from the Unicode Character Database and is distributed under the Unicode License v3, whose notice the file carries in its `license` field and [src/ccs/core/fold_data/LICENSE-UNICODE](src/ccs/core/fold_data/LICENSE-UNICODE) repeats.
