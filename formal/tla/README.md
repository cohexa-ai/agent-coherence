# TLA+ Formal Verification

TLC model checking for the MESI coherence protocol, its crash-recovery extension, the optimistic commit-CAS (OCC), the read-generation fence, the coordinator-epoch fence, the effect-ordering gate, bounded version retention with read-at-version, consistent multi-artifact snapshot sessions, atomic multi-artifact publish, workspace-restore registration, and the basis check with its commit under a basis. One spec is a design model of a protocol the package does not have: an owner lease, a takeover and a fence token for effect records.

## What is modeled

- **Stable MESI transitions** — the five coordinator operations (`fetch`, `write`, `commit`,
  `invalidate`, `release_to_reader`) and their side-effects on peer agents. Corresponds to
  `src/ccs/coordinator/service.py`.
- **Crash-recovery sweep** — heartbeat-timeout and max-hold reclamation with first-match
  trigger ordering. Corresponds to `enforce_stable_grant_timeouts` in `service.py`.
- **Heartbeat liveness** — monotonic heartbeat recording per agent.
- **Reclamation slot lifecycle** — slot preserved through I→S, cleared on I→M∪E re-acquire.
- **Optimistic commit-CAS (OCC)** — a version-checked commit (`commit_cas`) that bypasses the pessimistic acquire: an S/I writer reads the version (`ObserveAction`), then commits only if its observed version still matches and no other agent holds M∪E. Closes the concurrent lost-update. Corresponds to `commit_cas` in `src/ccs/coordinator/`.
- **Read-generation fence (Fencing)** — a per-artifact ownership epoch (`ownerGeneration`) bumped atomically on every sweep reclamation, captured into `readGeneration` when an agent establishes its write-claim (`ObserveGenAction` — deliberately decoupled so the sweep can interleave between capture and commit), and enforced by a generation-guarded commit (`FencingCommitAction`): a writer whose captured generation was superseded by a reclamation is rejected even when the version is unchanged — the reclaim-zombie write the version CAS cannot see. The capture rule itself is pinned as an action property (`NoUnearnedCapture`): a captured generation is written only by its owner's own read or acquire, never by a peer's fetch, so a refusal stays sticky until the refused agent re-reads. Corresponds to `owner_generation` / `read_generation` in `src/ccs/coordinator/`.
- **Coordinator-epoch fence (EpochFence)** — the check the Postgres store makes on a commit; SQLite and memory make none. In the model a shared store keeps one coordinator epoch, and deposing a coordinator (ending its authority over the store) moves that number and nothing else (`DeposeAction`): no version, no `ownerGeneration`, no grant. Neither the version compare nor the read-generation fence can see it. Each agent therefore captures the epoch as its token, in the same two steps as its read-generation and per artifact (`EFObserveAction`, `EFWriteAction`), and the store compares the token inside the commit (`EFCommitAction`). A token that was sent must be the current epoch. A token that was not sent is refused on the routed path (a commit sent to a coordinator on a non-loopback address) and admitted on the local one (loopback), where the version compare arbitrates. The path, and whether the writer sends its token, are chosen freely at every commit. Proves `NoStaleEpochApply`, `NoAbsentRoutedAdmit` and the action property `NoUnearnedToken`. `ZombieRevoke` carries the matching rule for signals, which is a design rule the package does not have: a peer's signal issued under a superseded coordinator epoch cannot end a write claim (an agent's own release is exempt). Left out: a token the store never issued, which the store refuses under a name of its own.
- **Effect-ordering gate (EffectGate)** — the builder-facing `gate()` wrapper modeled over the fence world: a per-artifact gate machine captures the `(version, ownerGeneration)` pair at decision time (`EffectDecideAction` — one atomic read, matching the registry's pair-atomic `get_artifact_and_generation`), re-validates it at the effect boundary (`EffectAdmitAction`, guarded on BOTH comparands), HOLDs on a moved pair (`EffectHoldAction`), and fires from an unguarded separate action (`EffectFireAction`) — the admit/fire split keeps the disclaimed re-validate→fire residual window model-visible instead of proving it away. Proves `NoStaleAdmit`: the gate never admits an effect whose captured pair had moved as of the re-validate read — in particular the reclaim case, where a sweep bumps the generation while the version never moves. Two exact abstractions keep it CI-convergent: moved-since-capture (a boolean; both comparands are monotonic, so equality-with-captured IS unchanged-since-capture — no ABA) instead of concrete captured values, and one gate machine per artifact (the admit consults only per-artifact registry state; the caller's identity never enters the check). Corresponds to `gate()` in `src/ccs/adapters/effect_gate.py`.
- **Bounded version retention + read-at-version (Retention)** — a per-artifact K-bounded history of committed versions (`history`, content abstracted as the version number), extended and garbage-collected atomically inside the fence-guarded commit (`RetentionCommitAction` — commit + retain + K-GC are one action, mirroring the same-transaction capture discipline), plus an off-protocol read-at-version request (`VersionedReadAction`) proven to be a protocol no-op. Every inherited invariant is re-checked with retention composed in — safety **preservation**, not behavioral equivalence (no refinement mapping). Corresponds to the retention capture points and `CoordinatorService.read_at_version`.
- **Consistent multi-artifact snapshot sessions (Snapshot)** — a session captures a per-artifact version-vector at ONE atomic linearization point (`BeginSessionAction`), reads a coherent cut with no cross-artifact read skew (`NoReadSkewWithinCut`), and holds its pinned versions against the K-bounded GC for its lifetime via the exemptions seam (`PinAlwaysRetained` — `SnapRetainAndCollect` keeps the newest-K window ∪ live-session pins, with session liveness the state the GC reads). Single-artifact commits only — atomic multi-artifact *publish* is modeled separately in `AtomicPublish.tla` (below). The read-skew detector lives in the commit and is vacuous under atomic capture; the split mutant gives it teeth (the `staleApply`/`collectedRead` idiom). Corresponds to `begin_session` / the read-side transaction layer.
- **Atomic multi-artifact publish (AtomicPublish)** — a write-set-quantified commit action (no other spec in the chain has one; all inherited commits are single-`(agent, artifact)`): a batch of members either all advance to their next version atomically or none do (`NoPartialPublish`), and no peer observes an INVALID for a member of a batch that did not commit (broadcast-after-commit). `EXTENDS OCC` — the write race lives in the version-CAS, which keeps the state space lighter than extending Snapshot. Corresponds to `commit_all` in `src/ccs/coordinator/`. **Held out of the `make tla-check` CI sweep:** the write-set state space (≈ 2^|Artifacts| × MaxVersion^|Artifacts|) exceeds the 5-minute CI budget on the reference machine; the spec parses and the invariant is checkable on a smaller/longer local run, with CI-budget convergence tuning tracked as a follow-up.
- **Workspace-restore registration (WorkspaceVersion)** — the coordinator-registration layer of the Workspace-Versioning restore engine, modeled as the registration code implements it: the checkpoint status marker machine (`none → in_progress → registered → concluded`, `registered` one-shot and reachable only via a committed/empty registration), the member-class partition (written file members → one `commit_all` batch; S3 members manifest-side; deletes as records; the empty write-set as a no-commit transition), the hash-equality already-registered filter, the comparand-gap HELD → bounded re-drive, the fence-terminal refusal, crash/resume at every step, and a concurrent registered-writer bump. Proves `NoPartialRestoreRegistered` (all-or-nothing registration), `NoVersionRegression` (restore-as-forward-commit — old bytes at a strictly increasing version, never a rollback), and `ExactlyOnceRegistration` (the `registered` marker ∨ the hash filter across every crash window). **STANDALONE** — deliberately not `EXTENDS AtomicPublish`: `commit_all`'s internal all-or-nothing is AtomicPublish's proven theorem (`NoPartialPublish`) and the per-leg CAS arbitration is OCC's `NoLostUpdate`, so `commit_all` enters this model as ONE atomic action, keeping the state space CI-convergent (extending AtomicPublish would inherit exactly the state space that holds it out of the sweep). Corresponds to `WorkspaceVersioner._restore_locked` / `_registration_seam` / `_drive_registration` in `src/ccs/adapters/workspace.py` and `CoordinatorService.register_workspace_restore` in `src/ccs/coordinator/service.py`.
- **Basis gate (BasisGate)** — the basis check and the commit under a basis (`CoordinatorService.check_basis` / `commit_if_basis`) on the in-memory and SQLite registries, one host, the Python coordinator only: a caller records each input's version, and its registration when it asks for one (`RecordAction`); the coordinator classifies every member and the target at one instant under one hold of its session and registry locks (`AcquireHoldAction`, `LookupAction`, `ClassifyAction`); a commit then compares every resolved id's version again inside the registry's own transaction for the target, before the compare-and-swap leg (`RegistryCommitAction`). Anonymous writers commit, rewind, delete and register a path again; in memory they wait for the hold, and on SQLite they may land at any moment outside the registry's transaction, a superset of what the single-writer lock allows. Proves `NoStaleBasisAdmit`, `NoMissedBasisMove`, `NoMovedTargetCasLeg`, `HoldMeansNothingWritten` and the action property `OnlyTargetWritten`. **STANDALONE**, like WorkspaceVersion: the member compare reads a row's version and registration and nothing else, so no grant or MESI state enters it; the target's grant refusals are OCC's and Fencing's and enter as refusals that write nothing. A change to `ClassifyAction` or `RegistryCommitAction`, or to the code they stand for, re-runs recipes 20–25: they are the reachability proofs for the branches those actions take. Corresponds to `check_basis` / `commit_if_basis` / `_commit_on_held_basis` in `src/ccs/coordinator/service.py`, `classify_member` in `src/ccs/core/basis.py`, `commit_cas_if_basis` in both registries, and the `/basis/*` handlers in `src/ccs/adapters/claude_code/coordinator_server.py`.
- **Owner lease and takeover for effect records (EffectRecord)** — a design model. The package keeps effect records (`effect_begin` / `effect_settle`), but no coordinator route, client, tool or command of it offers a lease, a takeover or a token. A worker records an effect as `unknown` under a key and gets a lease (`BeginAction`), sends one write to a destination (`SendAction`), and settles the record (`SettleAction`). Once the lease has ended, another worker takes the key over (`TakeMarkAction`, `TakeCommitAction`, `TakePublishAction`); the takeover count is its token. It raises the destination's fence for that key (`RaiseAction`), looks up whether the write was applied (`LookupAction`), and settles; after `rejected` it goes on under the next key. Workers pause and come back at any point, the answers to a begin, a takeover and a settle are lost (`SettleLostAction`), and the store restarts and forgets every expiry (`RestartAction`, `GraceAction`). Proves that the effect is applied at most once over all its keys (`NoDoubleApply`), that a `rejected` key was not applied and never will be (`NoRejectedApply`), that a `confirmed` key was applied (`ConfirmedApplied`), that a worker that runs and renews keeps its key (`NoLiveOwnerTaken`), and that nobody else settles it (`NoSettleOverLive`). `NoLiveOwnerTaken` assumes that renewals reach the store in time while it serves; with `StoreMayStall = TRUE` it fails and the others hold. The lookup is assumed to show every write that the destination has applied; where it can miss one, the effect can be applied twice (recipe 53). The invariants do not cover three checks: a renewal by a replaced holder is refused, a settle of a settled record is refused, and a raise never lowers a destination's fence. A model without one of these checks still passes; one whose destination forgets a fence does not (recipe 46). `STANDALONE` like `BasisGate`: no grant, version or MESI state enters it.

## What is deliberately out of scope

| Exclusion | Reason |
|-----------|--------|
| Transient states (ISG, IED, EIA, SIA, MWB, MSA) | Covered by `enforce_transient_timeouts`; do not interact with the crash-recovery sweep beyond the skip rule. Note the fence-coverage nuance: the implementation's `trigger="timeout"` transient eviction does **not** bump `owner_generation` — Fencing and Retention model only the sweep triggers (heartbeat / max_hold) and claim no eviction coverage beyond them |
| Coordinator restart / epoch reset | In TLA+ the model state IS the durable truth, so "lost in-memory mirror" has no analog (`Fencing.tla` restart exclusion). Retention inherits this: restart-survival of retained rows is an implementation/test property (replay-resolver restart proof), not modelable here. A coordinator epoch that a depose moves in the store is a different matter, and is modeled (`EpochFence.tla`). So is a restart that forgets only when each lease ends (`EffectRecord.tla`) |
| Network partitions | Deferred until partition-safe reclamation scheme lands |
| Agent-side caching / `ArtifactCache` | Data-plane concern; protocol model is control-plane only |
| Token-savings / cost metrics | Observability, not correctness |
| Strategy-specific behavior (lease TTL, access counts, broadcast) | Strategies compose atop the base protocol; invariants hold regardless of strategy. The owner lease of an effect record is a separate protocol, and is modeled without durations (`EffectRecord.tla`) |
| `delete` operation | Artifact deletion invalidates all holders but does not interact with the sweep. `Artifacts` is a CONSTANT throughout the chain — live-membership guards on every inherited action would be a disproportionate rewrite. Delete-drops-history (cascade) is owned by Python tests. The standalone `BasisGate.tla`, outside the chain, models a delete and a registration again, for the basis compare only |
| `register_artifact` | No register action exists anywhere in the MESI chain (`BasisGate.tla`, standalone, has one for registration identity only); Retention's initial state retains version 1, covering the trivial case. Per-capture-point coverage is owned by the Python parity suite |
| Retention policy changes across runs | `MaxRetained` (K) is a per-run CONSTANT; a re-opened store is equivalent to a fresh bounded store. Policy persistence/toggles are owned by Python tests |
| Behavioral equivalence (refinement mapping) | `Retention.tla` proves safety **preservation** — the inherited invariants re-checked with retention enabled — not behavioral equivalence to Fencing, which would need a refinement mapping |
| Cross-**session** write skew (two sessions each read a coherent cut, then each commit a *different* artifact, interleaving) | Session commits validate per-artifact against the pinned base through the inherited version-CAS; a serialization anomaly across two sessions writing disjoint artifacts is not prevented. Distinct from atomic multi-artifact *publish* (one agent committing N artifacts as a unit), which **is** modeled — see `AtomicPublish.tla` / `NoPartialPublish` above |
| Session read-serve / `session.commit` paths | The session read is a pure lookup of the pinned `snapshot[s]`; `session.commit` rides the inherited version-CAS. Neither adds protocol state, so both are owned by the Python suite; `Snapshot.tla` models the cut and its GC-safety |
| Full liveness proofs | TLC checks safety invariants; liveness is not checked (bounded models make temporal liveness checks infeasible at this scale). OCC's progress / no-starvation obligation is likewise discharged as a safety property (`NoLostUpdate` + a clean no-op conflict) plus a prose argument, not a temporal check. The Retention action property `[][...]_v` is a safety-shaped action check, not a liveness check |

## File layout

```
formal/tla/
├── MESI.tla               # base protocol actions (library, no Spec)
├── MESI_Standalone.tla     # standalone wrapper with Next + Spec
├── MESI_Standalone.cfg     # TLC config: 3 agents, 2 artifacts, MaxTicks=12
├── CrashRecovery.tla       # amendment: EXTENDS MESI, adds sweep + heartbeat
├── CrashRecovery.cfg       # TLC config: 3 agents (local deep runs)
├── CrashRecovery_CI.cfg    # TLC config: 2 agents (CI, fits 5-min budget)
├── OCC.tla                 # amendment: EXTENDS CrashRecovery, adds commit-CAS
├── OCC.cfg                 # TLC config: 3 agents (local deep runs)
├── OCC_CI.cfg              # TLC config: 2 agents (CI, fits 5-min budget)
├── Fencing.tla             # amendment: EXTENDS CrashRecovery, adds the read-generation fence
├── Fencing.cfg             # TLC config: 3 agents (local deep runs)
├── Fencing_CI.cfg          # TLC config: 2 agents (CI, fits 5-min budget)
├── ZombieRevoke.tla        # amendment: EXTENDS Fencing, pins the REVOKE (NoZombieRevoke)
├── ZombieRevoke.cfg        # TLC config: 3 agents (local deep runs)
├── ZombieRevoke_CI.cfg     # TLC config: 2 agents, MaxTicks=3 (CI, ~80s)
├── EpochFence.tla          # amendment: EXTENDS Fencing, adds the coordinator epoch, tokens and the compare at commit
├── EpochFence.cfg          # TLC config: 2 agents, MaxTicks=3, MaxEpoch=3 (local deep runs)
├── EpochFence_CI.cfg       # TLC config: 2 agents, MaxTicks=2, MaxEpoch=2 (CI, ~25s)
├── EpochFence_TwoArtifacts_CI.cfg # TLC config: 1 agent, 2 artifacts, MaxTicks=1 (CI, ~3s; one token per artifact)
├── EffectGate.tla          # amendment: EXTENDS Fencing, adds the effect-ordering gate machine
├── EffectGate.cfg          # TLC config: 3 agents (local deep runs)
├── EffectGate_CI.cfg       # TLC config: 2 agents, MaxTicks=3, HeartbeatTimeout=1 (CI; see budget notes)
├── Retention.tla           # amendment: EXTENDS Fencing, adds bounded retention + read-at-version
├── Retention.cfg           # TLC config: 3 agents (local deep runs)
├── Retention_CI.cfg        # TLC config: 2 agents, MaxRetained=2 (CI, fits 5-min budget)
├── Snapshot.tla            # amendment: EXTENDS Retention, adds consistent multi-artifact snapshot sessions
├── Snapshot.cfg            # TLC config: 2 agents, 2 artifacts (local deep runs)
├── Snapshot_CI.cfg         # TLC config: 1 agent, 2 artifacts, MaxTicks=2 (CI; cross-artifact cut needs >= 2 artifacts)
├── AtomicPublish.tla       # amendment: EXTENDS OCC, adds the write-set-quantified atomic commit (NoPartialPublish)
├── AtomicPublish.cfg       # TLC config: 2 agents, 2 artifacts (local deep runs)
├── AtomicPublish_CI.cfg    # TLC config: 2 agents, 2 artifacts (held out of make tla-check pending convergence tuning)
├── WorkspaceVersion.tla    # STANDALONE: workspace-restore registration (marker machine, hash filter, fence, crash/resume)
├── WorkspaceVersion.cfg    # TLC config: 2 members, MaxVersion=4, MaxAttempts=2 (local deep runs)
├── WorkspaceVersion_CI.cfg # TLC config: 2 members, MaxVersion=3, MaxAttempts=1 (CI, ~5s)
├── BasisGate.tla           # STANDALONE: the basis check and the commit under a basis (two compares; memory and SQLite arms)
├── BasisGate.cfg           # TLC config: 2 paths, MaxVersion=4, MaxReregistrations=2 (local deep runs)
├── BasisGate_CI.cfg        # TLC config: 2 paths, MaxVersion=3, MaxReregistrations=1 (CI, ~10s)
├── EffectRecord.tla        # STANDALONE, a design model: owner lease, takeover and fence token for effect records
├── EffectRecord.cfg        # TLC config: 3 workers, 3 keys, 3 takeovers per key (local deep runs)
├── EffectRecord_CI.cfg     # TLC config: 3 workers, 3 keys, 2 takeovers per key (CI, ~1min)
├── lib/
│   └── tla2tools.jar       # committed TLC binary (see version below)
└── README.md               # this file
```

## Running TLC

```bash
# All CI-swept specs (recommended)
make tla-check

# One of the three bins CI runs as parallel jobs (together they are tla-check)
make tla-check-1   # EffectGate, EpochFence
make tla-check-2   # Retention, Snapshot, OCC
make tla-check-3   # Fencing, ZombieRevoke, MESI_Standalone, CrashRecovery, WorkspaceVersion, BasisGate, EffectRecord

# Individual models
java -XX:+UseParallelGC -cp formal/tla/lib/tla2tools.jar tlc2.TLC \
  -config formal/tla/MESI_Standalone.cfg formal/tla/MESI_Standalone.tla -workers auto

java -XX:+UseParallelGC -cp formal/tla/lib/tla2tools.jar tlc2.TLC \
  -config formal/tla/CrashRecovery.cfg formal/tla/CrashRecovery.tla -workers auto

java -XX:+UseParallelGC -cp formal/tla/lib/tla2tools.jar tlc2.TLC \
  -config formal/tla/OCC_CI.cfg formal/tla/OCC.tla -workers auto

java -XX:+UseParallelGC -cp formal/tla/lib/tla2tools.jar tlc2.TLC \
  -config formal/tla/Fencing_CI.cfg formal/tla/Fencing.tla -workers auto

java -XX:+UseParallelGC -cp formal/tla/lib/tla2tools.jar tlc2.TLC \
  -config formal/tla/ZombieRevoke_CI.cfg formal/tla/ZombieRevoke.tla -workers auto

java -XX:+UseParallelGC -cp formal/tla/lib/tla2tools.jar tlc2.TLC \
  -config formal/tla/EpochFence_CI.cfg formal/tla/EpochFence.tla -workers auto

java -XX:+UseParallelGC -cp formal/tla/lib/tla2tools.jar tlc2.TLC \
  -config formal/tla/EpochFence_TwoArtifacts_CI.cfg formal/tla/EpochFence.tla -workers auto

java -XX:+UseParallelGC -cp formal/tla/lib/tla2tools.jar tlc2.TLC \
  -config formal/tla/Retention_CI.cfg formal/tla/Retention.tla -workers auto

java -XX:+UseParallelGC -cp formal/tla/lib/tla2tools.jar tlc2.TLC \
  -config formal/tla/Snapshot_CI.cfg formal/tla/Snapshot.tla -workers auto

java -XX:+UseParallelGC -cp formal/tla/lib/tla2tools.jar tlc2.TLC \
  -config formal/tla/WorkspaceVersion_CI.cfg formal/tla/WorkspaceVersion.tla -workers auto

java -XX:+UseParallelGC -cp formal/tla/lib/tla2tools.jar tlc2.TLC \
  -config formal/tla/BasisGate_CI.cfg formal/tla/BasisGate.tla -workers auto

java -XX:+UseParallelGC -cp formal/tla/lib/tla2tools.jar tlc2.TLC \
  -config formal/tla/EffectRecord_CI.cfg formal/tla/EffectRecord.tla -workers auto
```

Requires Java 17+. CI uses Temurin via `actions/setup-java`.

## Invariants

| ID | TLA+ Name | Checked In | Description |
|----|-----------|-----------|-------------|
| I1 | `SingleWriter` | All nine | At most one agent holds M∪E per artifact |
| I2 | `MonotonicVersion` | All nine | Artifact version never decreases (≥ 1) |
| — | `TypeOK` / `CRTypeOK` / `OCCTypeOK` / `FencingTypeOK` / `ZRTypeOK` / `EFTypeOK` / `EffectGateTypeOK` / `RetentionTypeOK` / `SnapshotTypeOK` | All nine | State variables have correct types and bounds (Retention pins the history domain ⊆ `1..MaxVersion`, row count ≤ `MaxRetained`, and the marker-is-the-version abstraction; EpochFence bounds every token by the current coordinator epoch; Snapshot relaxes the row-count bound to `MaxRetained + |Sessions|` for the exemptions seam and types the session vars) |
| I3 | `SweepExclusivity` | CrashRecovery, OCC, Fencing, ZombieRevoke, EpochFence, Retention, Snapshot | No (agent, artifact) reclaimed twice in one tick |
| I4 | `TriggerExclusivity` | CrashRecovery, OCC, Fencing, ZombieRevoke, EpochFence, Retention, Snapshot | Each reclamation has exactly one trigger |
| I5 | `TickMonotonicity` | CrashRecovery, OCC, Fencing, ZombieRevoke, EpochFence, Retention, Snapshot | `lastHeartbeat` never decreases |
| I6 | `SlotPreservedThroughSHARED` | CrashRecovery, OCC, Fencing, ZombieRevoke, EpochFence, Retention, Snapshot | Reclamation slot persists across I→S, cleared only on I→M∪E |
| — | `NoLostUpdate` | OCC | No successful `commit_cas` ever landed on a stale observed version — the concurrent lost-update is prevented |
| — | `ReadGenBounded` | Fencing, ZombieRevoke, EpochFence, EffectGate, Retention, Snapshot | A captured read-generation never exceeds the artifact's current ownership epoch |
| — | `NoStaleApply` | Fencing, ZombieRevoke, EpochFence, EffectGate, Retention, Snapshot | No commit ever applied a write whose captured read-generation was superseded by a reclamation — the reclaim-zombie write is prevented. Re-checked in Retention to prove retention preserves the fence |
| — | `NoZombieRevoke` | ZombieRevoke | No invalidation ever revoked a write claim it was not authority over — a signal minted at one epoch and applied to a claim established later, or issued under a superseded coordinator epoch (this second case is a design rule the package does not have). The dual of `NoStaleApply`: that one says a superseded claim cannot WRITE, this one says a superseded signal cannot REVOKE. Neither subsumes the other (recipes 16 and 30 give it teeth) |
| — | `NoStaleEpochApply` | EpochFence | No commit was ever applied on a token older than the coordinator epoch, on either path. No other property here sees this failure: a depose moves no version and no `ownerGeneration` (recipe 28 gives it teeth) |
| — | `NoAbsentRoutedAdmit` | EpochFence | No commit over the routed path was ever applied without a token. It is needed beside `NoStaleEpochApply`: a deposed writer that leaves its token out has nothing stale to compare (recipe 29 gives it teeth) |
| — | `NoUnearnedToken` | EpochFence (action property, cfg `PROPERTY`) | An agent's token on an artifact changes only in that agent's own read of it or its own non-M∪E→M∪E acquire, and such a step changes no other token. A depose, a heartbeat or a peer that refreshed it would let a commit through on a view from before the depose, with both invariants above still green, so it is an action property, like `NoUnearnedCapture` (recipe 31 gives it teeth) |
| — | `NoSilentRevoke` | Fencing, ZombieRevoke, EpochFence, EffectGate, Retention, Snapshot | A write claim is never revoked without the ownership epoch moving — by the sweep OR by a voluntary release, the operations that end a claim at an unchanged version. A release ends the claim whether it leaves the holder INVALID (`FencingInvalidateAction`; a handoff's move of its giver is this action under another trigger) or keeps it a reader (`FencingReleaseToReaderAction`), so both bump. `NoStaleApply` structurally cannot see this failure (it is defined *relative* to the epoch that fails to move), which is why it is stated separately (recipes 17 and 19 give it teeth) |
| — | `NoUnearnedCapture` | Fencing, ZombieRevoke, EpochFence, EffectGate, Retention, Snapshot (action property, cfg `PROPERTY`) | `[][∀ ag, art : readGeneration'[ag][art] ≠ readGeneration[ag][art] ⇒ ClaimEstablishedOrRefreshed(ag, art)]_fenceVars` — an agent's captured read-generation changes only in that agent's own claim-establishing step: its read from INVALID, its non-M∪E→M∪E acquire, or its own `ObserveGenAction`. Nothing a peer does — the fetch that downgrades it M∪E→S or re-lists it S→S, a heartbeat, a tick — may refresh it, which is what makes a `stale_read_generation` refusal sticky. A state invariant cannot see an unearned capture (the refreshed slot is extensionally identical to a legitimate `ObserveGenAction`'s result and `NoStaleApply` then stays green), so it is an action property, like `ReadAtVersionIsProtocolNoOp` (recipe 18 gives it teeth) |
| — | `NoStaleAdmit` | EffectGate | The effect gate never ADMITS an escaping effect whose captured `(version, ownerGeneration)` pair had moved as of the re-validate read — the reclaim-zombie *effect* (generation moved, version unchanged) is held. Scoped to the re-validate point; the admit→fire residual window is deliberately unguarded and model-visible (recipe 15 gives it teeth) |
| — | `PairMovedScoped` | EffectGate | Canonicalization sanity: the moved-since-capture flag is FALSE outside the decided window, so the abstraction adds no spurious state |
| — | `NoCollectedRead` | Retention, Snapshot | No versioned read ever observed a hole inside the promised K-window strictly below the current version — the GC never collects what the bounded-retention contract promises (current version included, by construction) |
| — | `ReadAtVersionIsProtocolNoOp` | Retention (action property, cfg `PROPERTY`) | `[][VersionedReadAction => UNCHANGED fenceVars]_retentionVars` — any transition satisfying the read action changes no MESI/crash-recovery/fence variable. A state invariant cannot express this: a fence-refreshing read is extensionally identical to a legitimate `ObserveGenAction`, so only an action-level check can catch it |
| — | `NoReadSkewWithinCut` | Snapshot | No commit ever interleaved a partially-captured session — every session reads a coherent multi-artifact cut. Atomic capture makes a partial cut unreachable (vacuous-TRUE in the correct spec); the split mutant (recipe 9) gives it teeth — the `staleApply`/`collectedRead` sticky-flag idiom |
| — | `PinAlwaysRetained` | Snapshot | Every version a live session pinned is still in the artifact's retained history — the K-bounded GC never collects a pin out from under its session (the exemptions seam: `SnapRetainAndCollect` keeps window ∪ live-session pins; recipe 10 gives it teeth) |
| — | `NoPartialPublish` | AtomicPublish (not in the CI sweep — see CI time budget) | No reachable state where a strict, non-empty subset of a batch's members advanced, and no peer observes an INVALID for a member of a batch that did not commit — a torn multi-artifact publish is unreachable. The split mutant (recipe 11) gives it teeth |
| — | `WVTypeOK` / `RegisteredImpliesTerminal` | WorkspaceVersion | State types + registration well-formedness: an armed batch is non-empty/unanswered/in a live run, and the `registered`/`concluded` statuses are reachable only after every member holds a terminal outcome |
| — | `NoPartialRestoreRegistered` | WorkspaceVersion | No restore registration ever landed a strict, non-empty subset of its commit batch — the WV-layer analog of `NoPartialPublish`, one level up (recipe 12 gives it teeth) |
| — | `NoVersionRegression` | WorkspaceVersion | A restored member's coordinator version strictly increases while carrying OLD bytes (restore-as-forward-commit) — never a decrement; mirrors `check_monotonic_version` defense-in-depth (recipe 14 gives it teeth) |
| — | `ExactlyOnceRegistration` | WorkspaceVersion | No registration commit ever re-bumped a member already at its manifest fingerprint — the `registered` marker ∨ the hash filter covers every crash window, incl. crash-after-commit-before-marker and crash-after-marker-before-conclude (recipe 13 gives it teeth) |
| — | `BGTypeOK` | BasisGate | State types plus well-formedness: on SQLite the registration is the row id; a recorded call has every path recorded; only a commit is admitted or writes; `committed` implies a write |
| — | `NoStaleBasisAdmit` | BasisGate | A commit under a basis never writes its target while any compared path — a member or the target — is off its recorded version, or its recorded registration when one was recorded, whatever lands between the classification and the registry's transaction. Vacuous in the correct spec; recipes 20–23 give it teeth |
| — | `NoMissedBasisMove` | BasisGate | At the classification instant every member off its record is named: a `proceed` means all were current, and a hold never names only some (recipes 24 and 25) |
| — | `NoMovedTargetCasLeg` | BasisGate | The target's compare-and-swap leg never runs on a target that moved or was removed since the classification; a move the registry's compare sees is a basis move, never a `version_mismatch` refusal (recipes 20–22 reach it). The compare-and-swap preconditions run before that transaction, so on the SQLite arm a target removed before them fails them with a missing-row error and writes nothing; the model covers that as a target refusal |
| — | `HoldMeansNothingWritten` | BasisGate | No answer that says nothing was written (`rederive`, a target refusal, the nothing-ran `version_unconfirmed`) is sent for a commit that wrote its target (recipe 26) |
| — | `OnlyTargetWritten` | BasisGate (action property, cfg `PROPERTY`) | `[][CallerStep ⇒ …]_bgVars` — a step of the call changes no row but the target's, and the target only by its one win, from the recorded version to the next. A state invariant cannot see it (recipe 27) |
| — | `ERTypeOK` | EffectRecord | State types and bounds (recipe 51) |
| — | `NoDoubleApply` | EffectRecord | The effect is applied at most once, whatever key it went under. Rests on the destination's fence, on a lookup after the raise that shows every applied write, on not sending after asking to settle, and on every worker using the same next key (recipes 37–47, 50, 52 and 53) |
| — | `NoRejectedApply` | EffectRecord | A key settled `rejected` was not applied and never will be, also when the first worker's write arrives late (recipes 37–47, 52 and 53) |
| — | `ConfirmedApplied` | EffectRecord | A key settled `confirmed` was applied (recipe 54) |
| — | `NoLiveOwnerTaken` | EffectRecord | No takeover hits a worker that runs and renews. Assumes that its renewals reach the store in time while the store serves (recipes 33–36) |
| — | `NoSettleOverLive` | EffectRecord | Nobody settles the key of another worker that runs and renews (recipes 47 and 48) |
| — | `UnknownHasLease` | EffectRecord | No key is `unknown` without the lease fields a takeover needs (recipe 32) |
| — | `NextKeyAfterReject` | EffectRecord | The keys of an effect are used in order, each only after the one before it was settled `rejected` (recipes 49 and 50) |

"All nine" above = the MESI-chain specs (`MESI_Standalone` … `Snapshot`, plus `ZombieRevoke`, `EpochFence` and `EffectGate` off the Fencing branch); `WorkspaceVersion` is a **standalone** module (see its base-choice header) with its own type/monotonicity analogs, listed separately. `BasisGate` and `EffectRecord` are standalone too, and their rows are listed separately.

I7 (FlagOffByteIdentity) is a code-level property and is not modelable in TLA+.

## Relationship to implementation

| TLA+ | Implementation |
|------|---------------|
| `FetchAction` | `CoordinatorService.fetch()` in `src/ccs/coordinator/service.py` — the requester leg (I→S/E) plus the peer loop that downgrades M∪E holders to S. The peer loop is the leg `NoUnearnedCapture` forbids from capturing: the model's fetch leaves `readGeneration` unchanged for every agent it touches, and the service's loop now downgrades only M∪E peers, never re-listing (or re-capturing) a SHARED bystander |
| `WriteAction` | `CoordinatorService.write()` / `upgrade()` |
| `CommitAction` | `CoordinatorService.commit()` |
| `InvalidateAction` | `CoordinatorService.invalidate()` |
| `ReleaseToReaderAction` | `CoordinatorService.release_to_reader()` — the holder's own release at the end of a turn, when a subagent stops, or on a failed edit: M∪E→S at the version it held. A release from SHARED, INVALID or no row changes no state the model tracks, so it has no step there |
| `SweepAction` | `CoordinatorService.enforce_stable_grant_timeouts()` |
| `HeartbeatAction` | `CoordinatorService.record_heartbeat()` |
| `ObserveAction` | the OCC read supplying `expected_version` (`ArtifactCacheEntry.local_version`) |
| `CommitCASAction` | `commit_cas()` — registry CAS + `CoordinatorService.commit_cas` |
| `States` | `MESIState` enum in `src/ccs/core/states.py` |
| `SingleWriter` | `check_single_writer()` in `src/ccs/core/invariants.py` |
| `MonotonicVersion` | `check_monotonic_version()` in `src/ccs/core/invariants.py` |
| `NoLostUpdate` | concurrent-writer test (`tests/test_occ_commit_cas.py`) |
| `ObserveGenAction` | a non-INVALID holder's genuine re-read — the `read_generation` capture in `set_agent_state` on the requester's own `"fetch"` transition, behind the registries' INVALID guard (an INVALID agent's read is the fetch grant itself, modeled by `FetchAction`). The E∪M-acquire capture arm is `FencingWriteAction` |
| `NoUnearnedCapture` | the sticky-refusal regressions in `tests/test_fetch_peer_leg_fence.py` (a peer's fetch — downgrade or SHARED→SHARED — never re-arms a refused reclaim-zombie on either registry; the requester's own re-read still captures) and the service-driven conformance-kit scenario a re-capturing backend fails |
| `FencingSweepAction` | the `owner_generation` bump on reclaim triggers in `set_agent_state` |
| `FencingCommitAction` | the generation guard in `commit_cas` + `set_artifact_and_content(fence_agent_id=…)`; on Postgres a commit under a write grant is the one call `commit_held`, which applies the same guard |
| `FencingInvalidateAction` | `service.invalidate` — the NoZombieRevoke pin (`_revoke_is_superseded`) plus the `owner_generation` bump the shared `EPOCH_BUMP_TRIGGERS` predicate now covers. Also the transfer verb's move of its giver to INVALID under the `handoff` trigger (`HANDOFF_TRIGGER`, in `EPOCH_BUMP_TRIGGERS` and not in `RECLAIM_TRIGGERS`): the action keys its bump on the M∪E→I transition, never on a trigger, so a handoff from EXCLUSIVE or MODIFIED is this action's bumping case and a handoff from SHARED is its S→I case, which leaves the generation alone. No new action models the handoff; the giver's fence while its record is live is a service-level refusal outside this model |
| `FencingReleaseToReaderAction` | `release_to_reader`'s M∪E→SHARED move under the `"invalidate"` trigger: `set_agent_state` bumps `owner_generation` on leaving M∪E for any trigger in `EPOCH_BUMP_TRIGGERS`, whatever the target state, and captures no `read_generation`. Pinned by `tests/test_self_release_reader.py` (a write claim captured before the release cannot commit after it) |
| `observedCurrent` | `agent_states.last_observed_version` (SB-10 R6/R7), abstracted to one bit per pair — see the spec header for why |
| `NoStaleApply` | dual-registry parity + regression suite (`tests/test_fencing.py`) |
| `coordinatorEpoch` and `DeposeAction` | the Postgres store's `advance_epoch` (`src/ccs/coordinator/postgres/_ddl_epoch.py`), which raises the tenant's number, records it and changes nothing else. The model's epoch rises by one, the store's by one or more. SQLite and memory keep a random label that nothing advances |
| `tokenEpoch` | the number a `CoherentVolume` over https keeps with a read and sends as `epoch_token` (`src/ccs/adapters/_epoch_tokens.py`). The model lets every acquire capture it; the volume uses an acquire's only for a file it keeps no number for (never read or committed by it, or whose last read found no file, or was denied and gave bytes not known to be the recorded content), and the kept one otherwise |
| the token compare in `EFCommitAction` | the epoch check in the Postgres store's four commit functions (`_epoch_check` in `src/ccs/coordinator/postgres/_vocab.py`), after a shared lock that `advance_epoch` takes alone. The service hands it the token as an `EpochClaim`, whose `required` is the model's `routed`: a coordinator on a non-loopback address sets it. `tests/conformance/test_pg_epoch_compare.py` forces both orders of a commit and an advance. A batch is judged against one read of the number |
| `issuedNow` in `ZRInvalidateAction` | no code: a design rule. `_revoke_is_superseded` compares versions only |
| `NoZombieRevoke` / `NoSilentRevoke` | `tests/test_zombie_revoke.py` (both defects, plus the guards that keep the pin from over-reaching) |
| `EffectDecideAction` | `gate()`'s decision read — `CoherentVolume.read_with_version_generation()` → registry `get_artifact_and_generation()` (one pair-atomic snapshot on both registry arms) |
| `EffectAdmitAction` / `EffectHoldAction` | `gate()`'s effect-boundary re-read + pair comparison; the HOLD is the raised `StaleView` carrying the version and generation drift |
| `EffectFireAction` | `effect(decision)` after the admit — the disclaimed residual re-validate→fire window (unguarded in the model on purpose) |
| `NoStaleAdmit` | the wrapper regression suite (`tests/adapters/test_effect_gate_wrapper.py`: the strict fire-through-deny leg and the warn moved-epoch leg) |
| `RetentionCommitAction` | the version-bumping registry capture points — `set_artifact_and_content` and `commit_cas` WIN — retaining + inline K-GC (`collectible_versions`) in the same transaction / apply step as the commit; `register_artifact`'s capture is the model's initial state |
| `VersionedReadAction` | `CoordinatorService.read_at_version()` — off-protocol read; never calls `set_agent_state`/`set_agent_transient`, so no fence capture and no MESI transition |
| `NoCollectedRead` | bounded-retention parity suite (`tests/test_retention.py`) |
| `ReadAtVersionIsProtocolNoOp` | fence non-capture + MESI non-interaction regression tests |
| `BeginSessionAction` | `begin_session(read_set)` — the atomic consistent-cut capture; non-mutating, mints no MESI grant |
| `EndSessionAction` | session end / heartbeat-stale release — the pin-lifetime release that re-enables collection |
| `SnapRetainAndCollect` | `collectible_versions(exemptions=…)` — the K-GC keeping the window ∪ live-session pins (the exemptions seam) |
| `NoReadSkewWithinCut` | the consistent-cut regression suite — atomic capture across peer commits |
| `PinAlwaysRetained` | the exemptions-seam + session-liveness sweep tests |
| `StartRestore/Crash/Resume` (WorkspaceVersion) | `WorkspaceVersioner._restore_locked` — the status writes, durable member rows, and the run-local `prior_run` flag read from a `registered` status at resume (`src/ccs/adapters/workspace.py`) |
| `SeamPriorRun/SeamEmpty/ReadComparands/BudgetExhausted` | `WorkspaceVersioner._registration_seam` / `_drive_registration` — the member-class partition, the seam-level EMPTY, the bounded re-drive (`MAX_RESTORE_LEG_REDRIVES`) |
| `RegisterCommitAction` | `CoordinatorService.register_workspace_restore` — the hash filter, the service-level EMPTY, ONE `commit_all` batch (WIN/HELD/fence), `check_monotonic_version` defense-in-depth |
| `NoPartialRestoreRegistered` / `ExactlyOnceRegistration` / `NoVersionRegression` | the Unit-5 registration suites — `tests/coordinator/test_workspace_registration.py` (both registries) + the crash/race scenarios in `tests/adapters/test_workspace_versioner.py` |
| `RecordAction` (BasisGate) | `CoherentVolume.read_for_basis` / `CoordinatorService.basis_member` / the HTTP pre-read: one member's version and registration, at its own time |
| `AcquireHoldAction` / `LockTimeoutAction` | `CoordinatorService._basis_hold`: the session lock, then `registry.abort_guard`. A lock not won by the deadline raises `RegistryLockTimeout`, answered as the nothing-ran hold |
| `LookupAction` | the HTTP resolver (`_basis_resolver` in `coordinator_server.py`), one lookup per member inside the hold. The in-process door finds members by registration in one statement, which the model's one door covers. On the in-memory registry a resolve hook finds no row today and holds every member as vanished ([#768](https://github.com/Cohexa-ai/agent-coherence/issues/768)); a hold writes nothing, so the safety properties still hold, though the model does not show that hold |
| `ClassifyAction` | `_resolve_basis`'s one `basis_rows` statement, `classify_member`, `_moved_members` |
| `TargetPreconditionAction` | `_admit_cas` raising before the registry is called; over HTTP `_target_precondition_hold` |
| `RegistryCommitAction` / `CasStep` | `_commit_on_held_basis` → `commit_cas_if_basis`: `_compare_basis` over the resolved ids' versions inside the lock hold (in memory) or `BEGIN IMMEDIATE` (SQLite), `ROLLBACK` + `BasisMoved` → `_moved_in_transaction`; otherwise `commit_cas`'s legs |
| `WatchdogAction` | `_run_or_degrade` with the basis answer bodies: `commit_unconfirmed` for every commit the watchdog answers (an abort set before the guard is won runs nothing; one set later may still land); a check's watchdog answer is the nothing-compared hold |
| `Writer*Action` (BasisGate) | a peer's `commit_cas`, `set_artifact_and_content`, `remove_artifact`, `register_artifact` / `resolve_or_register`; on SQLite, also a second read-write handle |
| `NoStaleBasisAdmit` / `NoMovedTargetCasLeg` | the two-handle transaction tests in `tests/test_basis_gate_service.py` and `tests/test_basis_registry.py`, the shipped-backends kit (`tests/backend_conformance/test_shipped_backends.py`), and on SQLite the statement trace that pins the compare and the compare-and-swap to one `BEGIN IMMEDIATE` (`test_sqlite_compares_the_basis_and_commits_in_one_transaction`) |
| `NoMissedBasisMove` | `tests/test_basis_gate_service.py`: every moved member named, the forced-peer check, the resolve-hook reasons |
| `HoldMeansNothingWritten` | `tests/test_basis_gate_http.py`: a commit abandoned before or inside its hold answers outcome-unknown |
| `OnlyTargetWritten` | `test_a_win_moves_only_the_target_and_invalidates_peers_only_on_it` in `tests/test_basis_gate_service.py` |

`EffectRecord` has no row above: the coordinator serves no lease, takeover or token to map it to.

The model abstracts away transient states — the implementation's
`enforce_transient_timeouts` and transient-skip rule in the sweep are not modeled.
All M∪E holders are sweep-eligible in the model, which is an over-approximation
(checks more behaviors, giving a stronger safety guarantee).

Version is bounded at `MaxVersion == MaxTicks + NumAgents` for finite model checking.
The implementation has no such bound, but the invariant (`version ≥ 1`, monotonically
non-decreasing) holds regardless of the bound.

## TLC version

`tla2tools.jar` v2026.05.04 from [tlaplus/tlaplus](https://github.com/tlaplus/tlaplus/releases).

## CI time budget

Target: **5 minutes** total across the specs run in CI (the original five measured 4min 32s sequential on the reference machine; Snapshot adds ~18s reference-equivalent on a tight 1-agent × 2-artifact config — see the Snapshot note below; WorkspaceVersion adds ~5s — its standalone base keeps the whole model two orders of magnitude below the chain specs, which is the point of the base choice; BasisGate adds ~10s — standalone like WorkspaceVersion, with a CI model of about 0.2M states; EpochFence adds ~30s over its two configs; EffectRecord adds ~1min with three workers and three keys). The budget stays snug; treat further spec additions as needing their own budget review. `AtomicPublish.tla` is deliberately **held out of this budget** — its write-set state space does not converge inside the 5-minute target on the reference machine, so `make tla-check` does not run it (convergence tuning is a tracked follow-up).

| Model | Config | Agents | Artifacts | MaxTicks | Distinct States | Wall Time |
|-------|--------|--------|-----------|----------|----------------|-----------|
| MESI_Standalone | `MESI_Standalone.cfg` | 3 | 2 | 12 | 557,037 | ~9s |
| CrashRecovery (CI) | `CrashRecovery_CI.cfg` | 2 | 1 | 6 | 258,854 | ~7s |
| CrashRecovery (local) | `CrashRecovery.cfg` | 3 | 2 | 12 | — | ~30+ min |
| OCC (CI) | `OCC_CI.cfg` | 2 | 1 | 4 | 1,678,120 | ~30s |
| OCC (local) | `OCC.cfg` | 3 | 1 | 6 | — | minutes |
| Fencing (CI) | `Fencing_CI.cfg` | 2 | 1 | 4 | 5,723,640 | ~118s |
| Fencing (local) | `Fencing.cfg` | 3 | 1 | 6 | — | minutes |
| ZombieRevoke (CI) | `ZombieRevoke_CI.cfg` | 2 | 1 | 3 | 3,853,998 | ~81s |
| ZombieRevoke (local) | `ZombieRevoke.cfg` | 3 | 1 | 6 | — | minutes |
| EpochFence (CI) | `EpochFence_CI.cfg` | 2 | 1 | 2 | 1,090,156 | ~25s |
| EpochFence (CI, two artifacts) | `EpochFence_TwoArtifacts_CI.cfg` | 1 | 2 | 1 | 89,716 | ~3s |
| EpochFence (local) | `EpochFence.cfg` | 2 | 1 | 3 | 13,953,140 | ~6min |
| EffectGate (CI) | `EffectGate_CI.cfg` | 2 | 1 | 3 | 10,036,000 | ~221s |
| EffectGate (local) | `EffectGate.cfg` | 3 | 1 | 6 | — | overnight |
| Retention (CI) | `Retention_CI.cfg` | 2 | 1 | 4 | 5,723,640 | ~161s |
| Retention (local) | `Retention.cfg` | 3 | 1 | 6 | >95M | hours |
| Snapshot (CI) | `Snapshot_CI.cfg` | 1 | 2 | 2 | 2,565,875 | ~39s |
| Snapshot (local) | `Snapshot.cfg` | 2 | 2 | 4 | — | minutes |
| WorkspaceVersion (CI) | `WorkspaceVersion_CI.cfg` | — | 2 members | MaxVersion=3 | 104,738 | ~4s |
| WorkspaceVersion (local) | `WorkspaceVersion.cfg` | — | 2 members | MaxVersion=4 | 204,216 | ~6s |
| BasisGate (CI) | `BasisGate_CI.cfg` | — | 2 paths | MaxVersion=3 | 222,332 | ~10s |
| BasisGate (local) | `BasisGate.cfg` | — | 2 paths | MaxVersion=4 | 3,643,896 | ~51s |
| EffectRecord (CI) | `EffectRecord_CI.cfg` | 3 workers | 3 keys | MaxTakeovers=2 | 2,517,739 | ~62s |
| EffectRecord (local) | `EffectRecord.cfg` | 3 workers | 3 keys | MaxTakeovers=3 | 8,889,192 | ~10min |

BasisGate's two rows were measured 2026-12-06 on an 8-core Intel Mac under load;
re-measure them on the reference machine. EpochFence's three were measured 2026-12-30
on a 4-core Intel Mac under load, with 6 TLC workers; ZombieRevoke took 96s and 119s
beside them, not the ~81s of its row. EffectRecord's two were measured 2026-12-31 on
a 4-core Intel Mac under load, the CI row with 8 TLC workers and the local row with 3.

Fencing, ZombieRevoke, EffectGate, Retention and Snapshot were remeasured 2026-08-31
(8 cores). Two changes compound here: the epoch bump on a voluntary release makes a new
generation value reachable in each of them, and `MaxGen` had to be raised from `MaxTicks`
to `MaxTicks + NumAgents`. That second one is not cosmetic. A release bump is not
tick-bounded, so acquire/release cycles reach the old ceiling at clock 0 -- and because a
failed bump guard DISABLES its action rather than violating an invariant, TLC quietly
stopped exploring revoke transitions there while still reporting success. Raising the
ceiling roughly doubles each affected space (EffectGate 3.9M -> 10.5M distinct states is
the largest). The full `make tla-check` sweep is ~11min40s, up from ~7min20s and ~5min
before the amendment. If that stops fitting the CI budget, cut the tick horizon rather
than `MaxGen` -- a low `MaxGen` buys its speed by silently not checking things.

Every row above was remeasured 2026-09-03 (8 cores, sequential, Makefile order) after
`ObserveGenAction` gained its `/= "I"` guard and `NoUnearnedCapture` joined the Fencing
configs and the four downstream CI configs. The guard is what moves the counts: an
INVALID agent can no longer capture without fetching, so Fencing loses ~4% of its
distinct states (5,954,640 → 5,723,640), ZombieRevoke ~6% (3,902,098 → 3,648,666),
EffectGate ~4% (10.5M → 10,036,000) and Snapshot ~21% (1,735,500 → 1,363,115). The
action property adds a per-transition check and no state dimension. The full
`make tla-check` sweep measured **~11min09s** (669s) on that run; the 5-minute target
above is historical.

The state counts were remeasured 2026-11-08 after the release that keeps a read
(`FencingReleaseToReaderAction`) joined `FencingNext`, and so EffectGate's next-state
relation, and `ZRNext`. Only ZombieRevoke's distinct-state count moves, by ~6%
(3,648,666 → 3,853,998), through its `observedCurrent` bit. Fencing (5,723,640),
EffectGate (10,036,000) and CrashRecovery (258,854) keep their distinct counts: every
state the new step reaches was already reachable by other steps. They generate ~3%,
~3% and ~9% more states. The wall times in the table are still the 2026-09-03 ones: the
2026-11-08 runs shared the machine with other heavy work, so their times are not
comparable. Retention, Snapshot and OCC write out their own next-state relations, and
`MESI_Standalone` assembles its own `Next`; each now includes the step too. Only
Snapshot's distinct-state count moves, by ~88% (1,363,115 → 2,565,875); it still checked
in about two minutes on the loaded machine. Retention (5,723,640), OCC (1,678,120) and
MESI_Standalone (557,037) keep theirs.

Since 2026-10, CI does not run the sweep in one job. It runs the three Makefile bins
(`tla-check-1`..`3`, same specs and configs) as parallel jobs, each capped at 20 minutes;
each took about 4.5 minutes on a slow GitHub runner when the bins were drawn. A pull
request that changes nothing under `formal/tla/`, the `Makefile`, `.github/` or the two
scripts that plan and judge the run (`tools/ci_plan.py`, `tools/ci_gate_verdict.py`) skips
them, and every other run runs all three. When a spec's time moves, rebalance the bins
so the slowest stays near the others; `make tla-check` stays the local, sequential way
to run everything. `BasisGate` joined `tla-check-3` on 2026-12-06: by the table's
times that bin goes from about 219s to about 229s, level with `tla-check-2` (about
230s) and a little above `tla-check-1` (about 221s).

`EpochFence` joined `tla-check-1` on 2026-12-30. That bin was the shortest one in two of
the three CI runs before it (171s and 181s, against 186s to 283s for the other two bins;
on a slow runner it took 309s), and the new spec takes between a quarter and a third
of ZombieRevoke's time. Its main CI config keeps the horizon short (`MaxTicks=2`,
`MaxEpoch=2`) and drops no property. The hazards stay reachable there: recipes 28, 29
and 31 fail in at most five states, and so does recipe 4's mutation made in
`EFCommitAction` (`NoStaleApply`, 251 distinct states). One hazard is not: with one
artifact, a token kept per artifact and one token per agent are the same thing.
`EpochFence_TwoArtifacts_CI.cfg` (1 agent, 2 artifacts) tells them apart in a few seconds.

`EffectRecord` joined `tla-check-3` on 2026-12-31. In the four CI runs on `dev` before it that bin took
201s to 351s, against 283s to 385s for `tla-check-1` and 215s to 372s for `tla-check-2`. The
CI config has three keys because recipe 50 needs them, and three workers so that a taker
can be replaced by a worker that is not the first one.

On 2026-12-30 ZombieRevoke gained the choice of the coordinator epoch a signal was issued
under. Its distinct-state count stays 3,853,998, since the choice is made when the signal
lands and kept in no variable.

Retention's distinct-state count **equals** Fencing's by design: the retained history is a
deterministic function of the version window (content abstracted as the version number)
and the read action is a stutter in the correct spec, so retention adds transitions and
per-transition checks (~1.4× Fencing's wall time; 56,450,797 generated vs 51,681,097)
but zero state-space dimensions. The local 3-agent config is overnight-class, not a
quick check: measured ≥95M distinct states (703M generated, queue still growing) at the
40-minute mark on 8 cores — and since the distinct space equals Fencing's, that is also
the true size of `Fencing.cfg`'s local space.

Snapshot **inverts** the usual CI shape — **1 agent × 2 artifacts** (the other CI specs are 2 agents × 1 artifact). Read skew is a cross-artifact phenomenon, so ≥ 2 artifacts is mandatory; the agent-contention re-check of the inherited fence invariants is already discharged by the other specs and by the local `Snapshot.cfg` (2 agents). The CI config also disables the sweep (`HeartbeatTimeout` > `MaxTicks`) — the session machinery is fence-uniform and adds no sweep interaction, so suppressing it keeps the run to ~18s without losing Snapshot-specific coverage. The local `Snapshot.cfg` (2 agents, `MaxTicks=4`, sweeps on) is the deep composition check and the home for the mutant recipes.

EffectGate multiplies Fencing's space by the gate machine (5 phases × the moved-flag), so its CI config **tightens the tick horizon instead of dropping coverage**: `MaxTicks=3, HeartbeatTimeout=1, MaxHoldTicks=2` keeps every hazard reachable — the mutant (recipe 15) still finds the reclaim-between-capture-and-admit trace in ~1s, which is the reachability proof — while the correct spec converges at 96,139,653 generated / 10,036,000 distinct states in ~3min41s on 8 cores (remeasured 2026-09-03; it was 3,724,900 distinct / ~1min40s before the epoch-bump amendment, and the `MaxGen` raise described above is what roughly tripled it). The naive encoding with concrete captured comparands diverges (>80M distinct, queue still growing); the moved-since-capture abstraction in the spec header is what makes the spec checkable at all. The local `EffectGate.cfg` (3 agents, `MaxTicks=6`) is overnight-class.

CI uses `CrashRecovery_CI.cfg` (2 agents, MaxTicks=6) to fit the budget.
The full 3-agent config (`CrashRecovery.cfg`) is for local deep runs:

```bash
# Full 3-agent deep run (exceeds CI budget)
java -XX:+UseParallelGC -Xmx8g -cp formal/tla/lib/tla2tools.jar tlc2.TLC \
  -config formal/tla/CrashRecovery.cfg formal/tla/CrashRecovery.tla -workers auto
```

## Mutant testing

To verify TLC catches real bugs, introduce a deliberate invariant-breaking mutation
and confirm TLC finds a counterexample:

1. **SingleWriter mutation**: In `MESI.tla`, comment out the peer invalidation
   in `WriteAction` (change `THEN "I"` to `THEN mesiState[art][peer]`). Run
   `make tla-check`. TLC should fail with a `SingleWriter` violation and print
   a counterexample trace showing two agents simultaneously in M∪E.

2. **MonotonicVersion mutation**: In `MESI.tla`, change `CommitAction`'s version
   update from `version[art] + 1` to `version[art] - 1`. Run `make tla-check`.
   TLC should fail with a `MonotonicVersion` violation.

3. **NoLostUpdate mutation**: In `OCC.tla`, remove the `/\ obs = cur` conjunct
   from `CommitCASAction`'s WIN branch (so a stale commit can win). Run
   `make tla-check`. TLC should fail with a `NoLostUpdate` violation, showing a
   trace where one writer commits on a version another writer already advanced.
   (Verified 2026-06-08: violation found in ~1s.)

4. **NoStaleApply mutation**: In `Fencing.tla`, remove the `/\ rg = og` conjunct
   from `FencingCommitAction`'s WIN branch (so a superseded writer can win). Run
   `make tla-check`. TLC should fail with a `NoStaleApply` violation, showing a
   trace where a sweep-reclaimed writer's commit lands on a bumped ownership
   epoch. (Verified 2026-06-09: violation found in <1s, 570 distinct states;
   re-verified 2026-09-03 on the `ObserveGenAction`-guarded spec: <1s, 210
   distinct states.)

5. **Retention atomicity mutation (crash window)**: In `Retention.tla`, split
   `RetentionCommitAction`'s retain from its version bump into two separately-
   interleavable actions: in the WIN branch replace the
   `LET newVer == ... IN /\ version' = ... /\ history' = RetainAndCollect(art, newVer)`
   block with `/\ version' = [version EXCEPT ![art] = version[art] + 1]`
   `/\ UNCHANGED history`, and add a standalone
   `RetainAction == \E art \in Artifacts : history' = RetainAndCollect(art, version[art]) /\ UNCHANGED <<every other variable>>`
   as a new disjunct of `RetentionNext`. Run TLC on `Retention_CI.cfg`. TLC
   should fail with a `NoCollectedRead` violation: two commits land with no
   retain between them and a versioned read observes the hole inside the
   K-window — the exact crash window the same-transaction capture discipline
   excludes. (Verified 2026-06-11: violation found in ~1s, 3,749 states
   generated.)

6. **Retention fence-refresh mutation**: In `Retention.tla`, make
   `VersionedReadAction` refresh the reader's fence: remove `readGeneration`
   from its `UNCHANGED` tuple, bind a reader (`\E ag \in Agents`), and add
   `readGeneration' = [readGeneration EXCEPT ![ag][art] = ownerGeneration[art]]`.
   Run TLC on `Retention_CI.cfg`. TLC should fail with an
   `Action property ReadAtVersionIsProtocolNoOp is violated` error. Note that
   every state INVARIANT — `NoStaleApply` included — stays green on the
   violating trace: the refreshed claim is extensionally identical to a
   legitimate `ObserveGenAction`, which is exactly why the read-no-op claim is
   checked as an action property. `NoUnearnedCapture` (recipe 18) fails on
   this mutant too (through an INVALID reader's refresh, which
   `ObserveGenAction`'s guard excludes — with `ReadAtVersionIsProtocolNoOp`
   dropped from the config it reports the violation in <1s, 225 distinct
   states), but TLC prints the first property violated. (Verified 2026-06-11:
   violation found in <1s, 1,370 states generated; re-verified 2026-09-03
   on the `ObserveGenAction`-guarded spec: <1s, 531 states generated, 216
   distinct.)

7. **Retention GC-eats-current mutation**: In `Retention.tla`, flip the GC's
   oldest-row selection in `RetainAndCollect` from
   `CHOOSE m \in dom : \A w \in dom : m <= w` to `m >= w` (the GC now drops the
   NEWEST row — the just-committed current version — once the row count
   exceeds `MaxRetained`). Run TLC on `Retention_CI.cfg`. TLC should fail with
   a `NoCollectedRead` violation once a later commit moves the current version
   past the collected one. This also demonstrates the K-eviction path is
   genuinely exercised within the CI bounds. (Verified 2026-06-11: violation
   found in ~2s, 9,892 states generated.)

8. **Retention capture-skip mutation**: In `Retention.tla`, drop the retain
   from `RetentionCommitAction`'s WIN branch
   (`history' = RetainAndCollect(art, newVer)` → `UNCHANGED history`). Run TLC
   on `Retention_CI.cfg`. TLC should fail with a `NoCollectedRead` violation:
   commits advance the version while history still holds only the initial row,
   and a read inside the K-window observes the never-retained version.
   (Verified 2026-06-11: violation found in ~2s, 4,485 states generated.)

9. **Snapshot read-skew mutation (split the atomic capture)**: In `Snapshot.tla`,
   replace `BeginSessionAction`'s one-step capture with a per-artifact capture —
   `\E s \in Sessions, art \in Artifacts : ~sessionLive[s] /\ snapshot[s][art] = None`
   `/\ snapshot' = [snapshot EXCEPT ![s][art] = version[art]] /\ sessionLive' =`
   `[sessionLive EXCEPT ![s] = (\A a \in Artifacts : a = art \/ snapshot[s][a] /= None)]`
   `/\ UNCHANGED <<retentionVars, readSkew>>`. Run TLC on `Snapshot_CI.cfg`. TLC
   should fail with a `NoReadSkewWithinCut` violation: a commit interleaves a
   partially-captured session — the exact read-skew window the atomic capture
   excludes, which no inherited invariant can see. (Verified 2026-06-28:
   violation found in ~1s, 238 distinct states.)

10. **Snapshot exemption-drop mutation (GC eats a pin)**: In `Snapshot.tla`,
   change `SnapRetainAndCollect`'s `keepDom` from
   `(DOMAIN extended) \cap (window \cup PinnedVersions(art))` to
   `(DOMAIN extended) \cap window` (the GC ignores live-session pins). Run TLC on
   `Snapshot_CI.cfg`. TLC should fail with a `PinAlwaysRetained` violation once a
   commit slides the K-window past a pinned version — the exemptions seam the
   correct GC honors. (Verified 2026-06-28: violation found in ~1s, 821 distinct
   states.)

11. **AtomicPublish torn-batch mutation (apply the passing subset)**: In
   `AtomicPublish.tla`, relax `CommitAllAction`'s WIN guard from `winners = ws`
   to `winners /= {}` and apply `winners` instead of `ws` (so a batch where only
   a strict subset of members pass still commits that subset). Run TLC directly
   on `AtomicPublish.cfg` (or `AtomicPublish_CI.cfg`). TLC should fail with a
   `NoPartialPublish` violation, showing a trace where one member of a batch
   advanced while another was held — the torn publish the atomic apply excludes.
   A companion mutant **AP-2** (delete the `observedVersion[ag][art] = version[art]`
   version-CAS line in `MemberCommits`) lets a stale member land in a batch and
   fails the inherited `NoLostUpdate`. Because `AtomicPublish` is held out of the
   CI budget (see CI time budget), run these locally rather than via
   `make tla-check`; they are not yet part of the CI-verified recipe set.

12. **WorkspaceVersion torn-registration mutation (WV-1: apply the passing
   subset)**: In `WorkspaceVersion.tla`, in `RegisterCommitAction`'s WIN
   branch, relax the guard `winners = batch` to `winners /= {}` and change
   `LET applied == batch` to `LET applied == winners` (both lines carry the
   `MUTANT WV-1` marker) — a batch where only a strict subset of members
   passes the version-CAS now commits that subset. Run TLC on
   `WorkspaceVersion_CI.cfg`. TLC should fail with a
   `NoPartialRestoreRegistered` violation: one member of the registration
   batch advanced while a peer-bumped member was held — the torn
   registration the whole-batch atomic apply excludes. (Verified
   2026-08-09: violation found in ~1s, 88,660 states generated.)

13. **WorkspaceVersion double-registration mutation (WV-2: drop the hash
   filter)**: In `WorkspaceVersion.tla`, in `ReadComparandsAction`, change
   `LET batch == { m \in FileWrites : hash[m] /= "fp" }` to
   `LET batch == FileWrites` (the `MUTANT WV-2` marker) — the
   already-at-fingerprint skip is gone, so a member whose commit already
   landed (a coordinator-connected leg, or a crash-resumed run whose prior
   `commit_all` landed before the `registered` marker) is re-committed. Run
   TLC on `WorkspaceVersion_CI.cfg`. TLC should fail with an
   `ExactlyOnceRegistration` violation — the phantom second bump the
   marker + filter pair exists to exclude. (Verified 2026-08-09: violation
   found in ~1s, 36,649 states generated.)

14. **WorkspaceVersion rollback mutation (WV-3: restore-as-rollback)**: In
   `WorkspaceVersion.tla`, in `RegisterCommitAction`'s WIN branch, change
   `ApplyV(m) == version[m] + 1` to `ApplyV(m) == 1` (the `MUTANT WV-3`
   marker) — the registration now "restores" by rolling the coordinator
   version back to the checkpoint's instead of forward-committing old bytes
   at a new version. Run TLC on `WorkspaceVersion_CI.cfg`. TLC should fail
   with a `NoVersionRegression` violation once a peer commit has moved a
   member past version 1 — the silent un-publish the forward-commit
   discipline (`check_monotonic_version`) excludes. (Verified 2026-08-09:
   violation found in ~1s, 74,767 states generated.)

15. **NoStaleAdmit mutation (admit a moved pair)**: In `EffectGate.tla`, delete
    the `/\ ~pairMoved[art]` guard conjunct from `EffectAdmitAction` (so a gate
    whose captured `(version, ownerGeneration)` pair moved can still admit).
    Run TLC on `EffectGate_CI.cfg`. TLC should fail with a `NoStaleAdmit`
    violation, showing a trace where a sweep reclamation (or a peer commit)
    lands between the decide capture and the admit and the effect is admitted
    anyway. (Verified 2026-08-20: violation found in ~1s, 879 distinct states;
    re-verified 2026-09-03 on the `ObserveGenAction`-guarded spec: ~1s, 915
    distinct states.)

16. **NoZombieRevoke mutation (apply a superseded signal)**: In
    `ZombieRevoke.tla`, replace the `~observedCurrent[ag][art]` conjunct of
    `ZRInvalidateAction`'s pin with `TRUE` (so a peer-issued invalidation can
    land on a target that has already observed a version at least as new as the
    one it announces). Run TLC on `ZombieRevoke_CI.cfg`. TLC should fail with a
    `NoZombieRevoke` violation, showing a trace where a signal minted at one
    epoch revokes a claim established later — the shipped defect this amendment
    closes. (Verified 2026-08-30; re-verified 2026-09-03 on the
    `ObserveGenAction`-guarded spec: <1s, 54 distinct states; re-verified
    2026-12-30 with `-workers 1`, after the pin gained its coordinator-epoch
    half: <1s, 13 distinct states.)

17. **NoSilentRevoke mutation (revoke without moving the epoch)**: In
    `Fencing.tla`, replace `FencingInvalidateAction`'s `ownerGeneration' = …`
    conjunct with `/\ UNCHANGED ownerGeneration` — the shipped behaviour before
    `EPOCH_BUMP_TRIGGERS`. Run TLC on `Fencing_CI.cfg`. TLC should
    fail with a `NoSilentRevoke` violation. Note that `NoStaleApply`,
    `ReadGenBounded` and `SingleWriter` all stay GREEN on that trace: the flag
    is defined relative to the very counter that fails to move, which is exactly
    why the property is stated separately rather than folded into the fence's.
    The same mutation applied to `FencingSweepAction`'s bump is caught by the
    same invariant. (Verified 2026-08-30: both variants found; re-verified
    2026-09-03 on the `ObserveGenAction`-guarded spec: <1s each, 72 distinct
    states for the release variant, 175 for the sweep variant.)

18. **NoUnearnedCapture mutation (the fetch's peer leg captures)**: In
    `Fencing.tla`, in `FencingNext`, replace the `CRFetchAction` disjunct's
    `UNCHANGED readGeneration` so that every peer that is non-INVALID both
    before and after the step captures the current epoch — the shipped
    registry's peer loop, which re-listed every non-INVALID peer under the
    `"fetch"` trigger and re-captured on each re-listing:

    ```tla
    \/ (CRFetchAction
        /\ readGeneration' = [ag \in Agents |-> [art \in Artifacts |->
             IF mesiState[art][ag] /= "I" /\ mesiState'[art][ag] /= "I"
             THEN ownerGeneration[art] ELSE readGeneration[ag][art]]]
        /\ UNCHANGED <<ownerGeneration, staleApply, silentRevoke>>)
    ```

    Run TLC on `Fencing_CI.cfg`. TLC should fail with an
    `Action property NoUnearnedCapture is violated` error. Note that every
    state INVARIANT — `NoStaleApply`, `ReadGenBounded`, `SingleWriter`, all of
    them — stays GREEN on this mutant: with the `PROPERTY` line removed from
    the config the same mutant runs to completion with no error (verified
    2026-09-03: 3,608,760 distinct states, ~59s), because a re-armed slot is
    extensionally identical to one a legitimate `ObserveGenAction` refreshed
    and the re-armed commit is, by the fence's own comparison, current. The
    failure lives in the transition, which is why the rule has to be an action
    property. On this spec shape the first counterexample TLC prints is a
    fetch-granted EXCLUSIVE holder (whose `readGeneration` is still `None`
    — the fetch grants E without capturing; see the known divergence below)
    being downgraded E→S by a peer's fetch and captured; the SHARED→SHARED
    re-listing the shipped loop performed is caught deeper in the same
    mutant (restricting the mutant to `= "S"` before and after — a SHARED
    bystander re-captured by a peer's re-fetch — is caught on its own: <1s,
    172 distinct states). A downgrade-only mutant (capture only on M∪E→S) is NOT a valid
    recipe: on this shape it fails through that same `None`-holder gap, and
    on a code-faithful model where every M∪E holder carries the current
    generation it would be vacuous. The named third disjunct of
    `ClaimEstablishedOrRefreshed` — `ObserveGenAction` itself rather than "no
    grant moved" — is what also catches a heartbeat-that-captures mutant
    (`HeartbeatAction` refreshing every non-INVALID slot: violation in <1s,
    77 distinct states). (Verified 2026-09-03: violation found in ~1s, 60
    distinct states.)

    Known divergence this recipe leans on: in `Fencing.tla` a fetch that
    grants EXCLUSIVE carries no operand (`readGeneration` stays `None`),
    while the registries capture at every M∪E entry. Reshaping the spec to
    match (a capturing fetch action plus a non-capturing adapter re-grant
    action) must add that non-capturing re-grant in the same edit and
    re-verify this recipe, which otherwise turns vacuous.

19. **NoSilentRevoke mutation (a release that keeps a read without moving the
    epoch)**: In `Fencing.tla`, replace `FencingReleaseToReaderAction`'s
    `< MaxGen` guard and `ownerGeneration' = …` conjuncts with
    `/\ UNCHANGED ownerGeneration`, keeping its `silentRevoke'` line. Run TLC on
    `Fencing_CI.cfg`. TLC should fail with a `NoSilentRevoke` violation on a
    three-state trace: an agent fetches the artifact as EXCLUSIVE, then
    releases it to SHARED and the epoch stays put. A check keyed on M∪E→I
    would miss this release: the holder ends SHARED, not INVALID, but its
    write claim is gone, so a commit on a claim captured before the release
    must meet a moved epoch. `RevokedMorE` keys on leaving M∪E, which is why
    the property sees it. (Verified 2026-11-08: violation found in <1s, 99
    distinct states.)

20. **NoStaleBasisAdmit mutation (drop the compare inside the target's
    transaction)**: In `BasisGate.tla`, replace `RegistryCommitAction`'s
    `movedTx` definition (the lines marked `MUTANT BG-1`) with `LET movedTx ==
    {}`, so an admitted commit goes straight to the compare-and-swap leg. Run
    TLC on `BasisGate_CI.cfg` with `-workers 1`. TLC should fail with a
    `NoStaleBasisAdmit` violation on a nine-state trace on the SQLite arm: the
    caller records `p1` and the target `p2`, takes the hold, looks both up, and
    the classification admits the commit; a writer outside the registry's
    transaction commits `p1`; the target's compare-and-swap then wins at its own
    unchanged version. With more workers TLC may report `NoMovedTargetCasLeg`
    first, on a trace of the same length in which the writer moves the target
    instead and the compare-and-swap leg meets the moved version. With `arm`
    restricted to `"memory"` in `BGInit` the mutant passes (122,412 distinct
    states): in memory the hold excludes every writer, so the second compare
    matters only for a writer outside the coordinator's locks, which on SQLite
    is a second read-write handle on the store. The matching code mutant, `moved
    = self._compare_basis(comparands)` replaced by `moved = {}` in both
    registries, fails
    `test_a_move_inside_the_commit_transaction_is_labelled_by_the_classifier`,
    `test_a_target_changed_inside_the_commit_transaction_holds_as_a_basis_move`,
    `test_a_changed_target_is_a_basis_move` and the shipped-backends kit's
    `test_peer_cannot_land_between_basis_compare_and_commit`. (Verified
    2026-12-06: violation found in ~9s including JVM start, 54,543 distinct
    states.)

21. **NoStaleBasisAdmit mutation (the compare and the compare-and-swap as two
    steps)**: In `BasisGate.tla`, add `"compared"` to `Phases` and to `Held`;
    replace `RegistryCommitAction`'s `ELSE CasStep` (marked `MUTANT BG-2`) with
    `ELSE /\ phase' = "compared" /\ UNCHANGED <<storeVars, recVersion,
    recRegistration, looked, foundId, answer, wrote, flagVars>>`; and add
    `CasAction == phase = "compared" /\ CasStep /\ UNCHANGED <<arm, mode>>` with
    `\/ CasAction` in `BGNext`. Run TLC on `BasisGate_CI.cfg` with `-workers 1`.
    TLC should fail with a `NoStaleBasisAdmit` violation on a ten-state trace on
    the SQLite arm: the compare inside the transaction passes, a writer commits
    `p1` before the compare-and-swap, and the compare-and-swap wins. With `arm`
    restricted to `"memory"` the mutant passes (122,844 distinct states). The
    matching code mutant ends the SQLite registry's transaction after
    `_compare_basis` and runs `_commit_cas_in_txn` in a second one. It passes
    the shipped-backends kit's window test, which waits for its peer inside
    the compare, while the first transaction still holds the peer off, and
    ends in the same state whichever side of the gap the peer lands on. It fails
    `test_sqlite_compares_the_basis_and_commits_in_one_transaction`, which reads
    the statements the call sends. (Verified 2026-12-06: violation found in ~9s,
    88,460 distinct states.)

22. **NoStaleBasisAdmit mutation (a commit trusts the compare inside the
    transaction alone)**: In `ClassifyAction`, replace `IF named /= {}` (marked
    `MUTANT BG-3`) with `IF named /= {} /\ mode = "check"`, so a commit goes on
    whatever the classification found. Run TLC on `BasisGate_CI.cfg` with
    `-workers 1`. TLC should fail with a `NoStaleBasisAdmit` violation on a
    nine-state trace on the memory arm: a writer removes `p1` after the caller
    recorded it, the lookup finds no row for it, and the version-only compare
    inside the transaction has no comparand for an id that never resolved, so
    the target wins with `p1` gone. The classification is what holds an input
    that vanished or was registered again before the hold. (Verified 2026-12-06:
    violation found in ~6s, 46,759 distinct states.)

23. **NoStaleBasisAdmit mutation (two holds in memory)**: Replace
    `WriterMayStep` (marked `MUTANT BG-4`) with `WriterMayStep == arm = "sqlite"
    \/ phase /= "looking"`, so in memory a writer may land between the
    classification and the registry's transaction. Run TLC on `BasisGate_CI.cfg`
    with `-workers 1`. TLC should fail with a `NoStaleBasisAdmit` violation on a
    nine-state trace on the memory arm: after the commit is admitted, a writer
    registers the target again under the same id, at version 1, so the
    version-only compare and the compare-and-swap both pass. The matching code
    mutant, `_commit_on_held_basis` run under a second `_basis_hold`, fails
    `test_the_basis_compare_and_the_commit_share_one_outermost_hold` on both
    registries. (Verified 2026-12-06: violation found in ~6s, 46,838 distinct
    states.)

24. **NoMissedBasisMove mutation (versions only)**: Replace
    `RegistrationDiffers` (marked `MUTANT BG-5`) with `RegistrationDiffers(p) ==
    FALSE`. Run TLC on `BasisGate_CI.cfg` with `-workers 1`. TLC should fail
    with a `NoMissedBasisMove` violation on an eight-state trace on the memory
    arm, on a check: `p2` is recorded with its registration, registered again
    under the same id at version 1 before the hold, and the check answers
    `proceed`. The matching code mutant, `classify_member`'s registration arm
    removed, fails `test_a_resolve_hook_answers_unmanaged_vanished_and_replaced`
    and
    `test_a_member_registered_again_before_a_resolved_commit_holds_replaced`.
    (Verified 2026-12-06: violation found in ~4s, 20,187 distinct states.)

25. **NoMissedBasisMove mutation (first move only)**: Replace `ClassifyAction`'s
    `named` (marked `MUTANT BG-6`) with `LET named == LET m == {p \in Paths :
    Classify(p) /= None} IN IF m = {} THEN {} ELSE {CHOOSE p \in m : TRUE}`. Run
    TLC on `BasisGate_CI.cfg` with `-workers 1`. TLC should fail with a
    `NoMissedBasisMove` violation on a nine-state trace on the memory arm, on a
    check: both members move before the hold and the hold names one. The
    matching code mutant, `_moved_members`'s result cut to its first entry,
    fails `test_two_moved_members_are_both_named_in_request_order` on both
    registries. (Verified 2026-12-06: violation found in ~5s, 38,782 distinct
    states.)

26. **HoldMeansNothingWritten mutation (the watchdog says nothing ran)**:
    Replace `WatchdogAction`'s answer (marked `MUTANT BG-7`) with `answer' =
    "version_unconfirmed"`, so a commit the watchdog answered is reported as
    having run nothing. Run TLC on `BasisGate_CI.cfg` with `-workers 1`. TLC
    should fail with a `HoldMeansNothingWritten` violation on a nine-state trace
    on the memory arm: the watchdog answers a commit while its hold looks the
    members up, and the commit then wins. The matching code mutant,
    `_BASIS_COMMIT_DEGRADED_RESPONSE` set to the nothing-ran hold body, fails
    `test_a_commit_abandoned_inside_its_hold_answers_outcome_unknown` and
    `test_a_commit_abandoned_before_its_hold_answers_outcome_unknown_and_lands_nothing`.
    (Verified 2026-12-06: violation found in ~6s, 46,522 distinct states.)

27. **OnlyTargetWritten mutation (a win rewrites the inputs)**: Replace the
    win's `version' = [version EXCEPT ![Target] = @ + 1]` (marked `MUTANT BG-8`)
    with `version' = [p \in Paths |-> IF p = Target \/ (live[p] /\ version[p] <
    MaxVersion) THEN version[p] + 1 ELSE version[p]]`. Run TLC on
    `BasisGate_CI.cfg` with `-workers 1`. TLC should fail with an `Action
    property OnlyTargetWritten is violated` error on an eight-state trace on the
    memory arm: a commit wins and moves `p1` too. With the `PROPERTY` line
    removed from the config the same mutant runs to completion with no error
    (222,280 distinct states): every state invariant reads the store before the
    step, so the failure lives in the transition. The matching code mutant,
    every other resolved member committed after the target's win, fails
    `test_a_win_moves_only_the_target_and_invalidates_peers_only_on_it` on both
    registries. (Verified 2026-12-06: violation found in ~5s, 25,118 distinct
    states.)

28. **NoStaleEpochApply mutation (drop the token compare)**: In
    `EpochFence.tla`, remove the `/\ token = coordinatorEpoch` conjunct (marked
    `MUTANT EF-1`) from `EFCommitAction`. Run TLC on `EpochFence_CI.cfg` with
    `-workers 1`. TLC should fail with a `NoStaleEpochApply` violation on a
    four-state trace: an agent acquires, the coordinator is deposed, and the
    agent's commit is applied on the old token. With `NoStaleEpochApply` removed
    from the config the same mutant runs to completion with no error (1,678,594
    distinct states): a depose moves no version and no `ownerGeneration`, so no
    other property sees the write. (Verified 2026-12-30: violation found in ~1s,
    259 distinct states.)

29. **NoAbsentRoutedAdmit mutation (admit a missing token everywhere)**: In
    `EpochFence.tla`, remove the `/\ ~routed` conjunct (marked `MUTANT EF-2`)
    from `EFCommitAction`. Run TLC on `EpochFence_CI.cfg` with `-workers 1`. TLC
    should fail with a `NoAbsentRoutedAdmit` violation on a two-state trace: a
    commit without a token is applied over the routed path. (Verified
    2026-12-30: violation found in <1s, 10 distinct states.)

30. **NoZombieRevoke mutation (apply a signal from a superseded coordinator
    epoch)**: In `ZombieRevoke.tla`, remove the
    `/\ (issuedNow \/ mesiState[art][ag] \notin MorE)` conjunct from
    `ZRInvalidateAction`'s pin. Run TLC on `ZombieRevoke_CI.cfg` with
    `-workers 1`. TLC should fail with a `NoZombieRevoke` violation on a
    six-state trace: two agents read, a commit moves the version, one of them
    acquires from SHARED while still behind, and a signal issued under a
    superseded epoch ends that claim. The trace uses a behaviour wider than the
    registries': the model does not count a write acquire from SHARED as an
    observation, while a registry records the current version on every write
    acquire, so there the version half of the pin already drops this signal.
    With the acquire counted as an observation in `ObservedCurrentNext`, the same
    mutant runs to completion with no error (3,542,278 distinct states). The
    epoch half is for what this model does not have: a store whose versions went
    backwards, or a claim with no recorded observation. (Verified 2026-12-30:
    violation found in ~1s, 1,092 distinct states.)

31. **NoUnearnedToken mutation (a depose refreshes the tokens)**: In
    `EpochFence.tla`, replace `DeposeAction`'s last conjunct (marked `MUTANT
    EF-3`) with `/\ tokenEpoch' = [ag \in Agents |-> [art \in Artifacts |-> IF
    tokenEpoch[ag][art] = None THEN None ELSE coordinatorEpoch + 1]]` and
    `/\ UNCHANGED <<fenceVars, epochFlags>>`. Run TLC on `EpochFence_CI.cfg` with
    `-workers 1`. TLC should fail with an `Action property NoUnearnedToken is
    violated` error on a three-state trace: an agent acquires, and the depose
    moves its token along. With `NoUnearnedToken` removed from the config the
    same mutant runs to completion with no error (583,536 distinct states): a
    refreshed token equals one that a read captured, so the compare passes and
    both invariants stay green. Three more breakages fail the property the same
    way: a heartbeat that refreshes its agent's token (four-state trace, 257
    distinct states; 1,148,116 with the property removed), a read that also
    refreshes a peer's token (five-state trace, 969 distinct states), and, on
    `EpochFence_TwoArtifacts_CI.cfg`, a read that refreshes the agent's tokens on
    every artifact (five-state trace, 401 distinct states; 85,900 with the
    property removed). `EpochFence_CI.cfg` cannot see that last one. (Verified
    2026-12-30: violation found in ~1s, 51 distinct states.)

Recipes 32–54 edit `EffectRecord.tla`, each on the line or lines that carry its
`MUTANT ER-n` marker, and run on `EffectRecord_CI.cfg` with `-workers 1`. "Reported"
is the first violation TLC prints with every invariant on. "Only `NoDoubleApply`" is the
same run with every other invariant but `ERTypeOK` removed from the config: where it says
"fails", the effect is applied twice, on a longer trace that the invariant under
"Reported" hides. Both columns give the states in the trace and the distinct states
searched. (Verified 2026-12-31.)

| # | Marker | Mutation | Reported | Only `NoDoubleApply` |
|---|--------|----------|----------|----------------------|
| 32 | ER-1 | **The lease fields are not in the begin's commit**: `leased' = leased` | `UnknownHasLease` (2; 2) | — |
| 33 | ER-2 | **A missing expiry counts as expired**: `lease[k] \in {"expired", "absent"}` | `NoLiveOwnerTaken` (6; 306) | — |
| 34 | ER-3 | **A takeover gives no lease**: `lease' = lease` in `TakePublishAction`'s first branch | `NoLiveOwnerTaken` (8; 1,120) | — |
| 35 | ER-4 | **A renewal is accepted while a takeover of the key is under way**: replace the conjunct with `TRUE` | `NoLiveOwnerTaken` (8; 652) | — |
| 36 | ER-5 | **The full lease after a restart starts before the store serves**: replace `serving` in `GraceAction` with `TRUE` | `NoLiveOwnerTaken` (8; 1,274) | — |
| 37 | ER-6 | **No fence**: `ApplyAction` always writes `"applied"` | `NoRejectedApply` (13; 8,454) | fails (17; 32,491) |
| 38 | ER-7 | **A write without a token always passes**: `Passes(k) == sentToken[k] = None \/ sentToken[k] >= fence[k]` | `NoRejectedApply` (13; 8,463) | fails (17; 32,572) |
| 39 | ER-8 | **The token is checked when the write is accepted, not when it is applied**: `AcceptAction` writes `IF Passes(k) THEN "accepted" ELSE "refused"`, and `ApplyAction` always writes `"applied"` | `NoRejectedApply` (13; 8,554) | fails (17; 34,331) |
| 40 | ER-9 | **The fence is raised to the old token**: `fence' = [fence EXCEPT ![k] = token[w] - 1]` | `NoRejectedApply` (13; 8,454) | fails (17; 32,535) |
| 41 | ER-10 | **The destination ignores a raise for a key it has not seen**: `fence' = [fence EXCEPT ![k] = IF write[k] \in {"none", "sent"} THEN @ ELSE token[w]]` | `NoRejectedApply` (13; 8,581) | fails (17; 35,128) |
| 42 | ER-11 | **The lookup may run before the raise**: `pc[w] \in {"taker", "raised"}` in `LookupAction` | `NoRejectedApply` (13; 8,901) | fails (17; 37,186) |
| 43 | ER-12 | **The lookup asks about the next key**: `LET k == (key[w] % MaxKey) + 1 IN` in `LookupAction` | `NoRejectedApply` (13; 8,486) | fails (17; 33,331) |
| 44 | ER-13 | **The first worker looks up after it sent, instead of waiting for the answer**: `pc[w] \in {"sent", "raised"}` in `LookupAction` | `NoRejectedApply` (7; 445) | fails (11; 6,908) |
| 45 | ER-14 | **The token is read again at the send**: `\E t \in {count[k]} :` | `NoRejectedApply` (14; 9,275) | fails (18; 35,167) |
| 46 | ER-15 | **The destination forgets a fence**: add `\/ (fence' = [fence EXCEPT ![k] = 0] /\ UNCHANGED <<storeVars, workerVars, write, sentToken, flags>>)` to the last line of `ERNext` | `NoRejectedApply` (14; 13,162) | fails (18; 59,040) |
| 47 | ER-16 | **A worker that took nothing over may settle**: in `MaySettle`, `(Holds(w, k) \/ (pc[w] = "peeked" /\ lease[k] = "live"))`, then the same with `"expired"` | `NoSettleOverLive` (4; 44), then `NoRejectedApply` (9; 1,395) | fails (11; 11,171), then (13; 13,168) |
| 48 | ER-17 | **A worker whose key was taken over may still settle**: `(pc[w] \in Holding /\ key[w] = k)` for `Holds(w, k)` in `MaySettle` | `NoSettleOverLive` (9; 1,208) | holds (complete run, 11,266,620) |
| 49 | ER-18 | **A worker goes on after a refused settle**: `ELSE IF saw[w] = "missing" THEN GoOn(w) ELSE Stop(w)` | `NextKeyAfterReject` (16; 28,902) | holds (complete run, 3,615,344) |
| 50 | ER-19 | **Each worker invents its next key**: `NextKey(w) == \E j \in Keys : j > key[w] /\ key' = [key EXCEPT ![w] = j]` | `NextKeyAfterReject` (4; 37) | fails (12; 22,143) |
| 51 | ER-20 | **A takeover past the bound**: replace the conjunct with `TRUE` | `ERTypeOK` (13; 11,104) | — |
| 52 | ER-21 | **A worker sends after a settle that got no answer**: `pc[w] \in {"owner", "asked"}` in `SendAction` | `NoRejectedApply` (6; 260) | fails (11; 8,216) |
| 53 | ER-22 | **The lookup may miss a write that was applied**: `\E x \in (IF write[k] = "applied" THEN {"applied", "missing"} ELSE {"missing"}) :` in `LookupAction` | `NoRejectedApply` (13; 8,495) | fails (17; 33,627) |
| 54 | ER-23 | **The lookup counts an accepted write as applied**: `IF write[k] \in {"accepted", "applied"} THEN "applied" ELSE "missing"` in `LookupAction` | `ConfirmedApplied` (12; 5,689) | — |

What the runs say beyond one row each:

- **Recipes 48 and 49 do not make the effect apply twice, also not together** (complete
  run, 14,016,400 distinct states). They break the record and the order of the keys, and
  nothing else would show it. With recipe 50 added to both, the effect is applied twice
  (12-state trace, 23,025 distinct states), as with recipe 50 alone.
- **Recipe 50 needs three keys.** With `MaxKey = 2` the next key is the only one left, and
  the run completes with no error (298,000 distinct states, as many as the correct spec
  has there).
- **Recipe 52 needs no takeover, pause or restart.** The first worker asks for `rejected`
  before it has sent anything, the store commits it, and the answer is lost. The fence is
  still 0, so the write it then sends passes.
- **Recipe 53 is a destination, not a coding error.** The fence works in that trace: the
  write was applied before the raise, and the lookup did not show it.
- **In recipe 54 the taker's own fence refuses the write that it has just confirmed**, if
  the run goes on past the reported state.
- **Recipes 32 and 33 together** also break `NoLiveOwnerTaken`, on recipe 33's trace.
- **The renewal assumption.** With `StoreMayStall = TRUE` and no edit, TLC reports
  `NoLiveOwnerTaken` on a 5-state trace (144 distinct states): a begin, a lease that
  ends under a running worker, a takeover. With that invariant removed the run completes
  with no error (8,102,891 distinct states).
- **Something happens.** Three predicates at the end of the module are false on purpose.
  `NeverOwnerConfirms` as an added invariant fails on a 7-state trace (358 distinct
  states): the first worker sends and settles `confirmed`. `NeverNextKeyApplied` fails on
  a 17-state trace (32,662): the first worker sends and falls silent, its key is taken over
  and rejected, its late write is refused, and the effect is applied under the next key.
  `NeverTakenAgainAfterLostAnswer` as a `PROPERTY` fails on a 9-state trace (1,977): a
  takeover's answer is lost, and the key is taken over again.

These mutations are run manually during development to validate TLC's
bug-detection capability. The mutated files are not committed. Recipes 5–10
run TLC directly on their amendment's CI config (`Retention_CI.cfg` /
`Snapshot_CI.cfg`); recipe 11 runs on `AtomicPublish.cfg`; recipes 12–14 run
on `WorkspaceVersion_CI.cfg`; recipe 15 runs on `EffectGate_CI.cfg`; recipes
16 and 30 run on `ZombieRevoke_CI.cfg`; recipes 4, 17, 18 and 19 run on
`Fencing_CI.cfg`; recipes 28, 29 and 31 run on `EpochFence_CI.cfg`
(one variant of 31 on `EpochFence_TwoArtifacts_CI.cfg`);
recipes 32–54 run on `EffectRecord_CI.cfg` with `-workers 1`;
recipes 20–27 run on `BasisGate_CI.cfg` with `-workers 1`, since with more
workers TLC may report another violated property first (recipe 20 names one),
and a `BasisGate.tla` or `EffectRecord.tla` mutant reaches no other spec, since
both modules are standalone.
Mutating one amendment cannot affect the specs upstream of it, so the full
`make tla-check` adds nothing (a `Fencing.tla` mutant does propagate to every
downstream config, which is why `NoUnearnedCapture` is listed in each of them).
