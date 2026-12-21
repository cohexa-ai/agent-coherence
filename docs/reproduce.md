# Reproducing CCS Simulation Results

Results in [Token Coherence: Adapting MESI Cache Protocols to Minimize Synchronization Overhead in Multi-Agent LLM Systems](https://arxiv.org/abs/2603.15183) §8 are reproducible from this repository.

> **Scope:** this page reproduces the **cost-proxy pipeline** — the cost/simulation axis (re-fetches avoided under coherence-gating). It does not exercise the correctness properties; for those, see [Reproducing the correctness claims](#reproducing-the-correctness-claims) below.

## Requirements

- Python 3.11+
- ~3-6 min runtime on a modern laptop

## Quick start

```bash
git clone https://github.com/Cohexa-ai/agent-coherence
cd agent-coherence
bash scripts/reproduce.sh
```

## Output files

| File | Corresponds to |
|------|----------------|
| `benchmarks/results/step5/read_heavy.json` | Table 1, §8.2 - read-heavy workload |
| `benchmarks/results/step5/write_heavy.json` | Table 1, §8.2 - write-heavy workload |
| `benchmarks/results/step5/parallel_editing.json` | Table 1, §8.2 - parallel editing |
| `benchmarks/results/step5/large_artifact_reasoning.json` | Table 1, §8.2 - large artifact workload |
| `benchmarks/results/step5/access_*.json` | §8 access semantics comparison |
| `benchmarks/results/step5/SUMMARY.md` | Full scenario summary table |
| `benchmarks/results/step_scaling.json` | §8.5 Table 4 - S-scaling |
| `benchmarks/results/artifact_scaling.json` | §8.5 Table 5 - |d|-scaling |

## Committed baseline

`benchmarks/results/step5/` contains the committed canonical baseline (see `generated_on` in `SUMMARY.md` / `manifest.json`; 10 runs per strategy, `eager` + `lazy`).

`scripts/reproduce.sh` re-runs all scenarios and verifies output against `SUMMARY.md` within ±0.5% tolerance using `tools/verify_baseline.py`.

## Real-workload benchmarks

**Correctness is the wedge; the token savings come with it.** In the in-process adapters (`CCSStore` and the LangGraph, CrewAI, AutoGen and OpenAI Agents SDK adapters), under the default `lazy` strategy, a write sends peers an invalidation signal instead of rebroadcasting the full artifact, so read-heavy fleets stop re-paying for state they already hold. `CoherentVolume`, MCP and Claude Code hook peers get no signal: each learns of the write at its next request to the coordinator. The table below counts no tokens for invalidation signals:

| Workload | Agents | Reads:Writes | Hit rate | Savings |
|---|---|---|---|---|
| Planning (read-heavy) | 4 | 12:1 | 75% | **69%** |
| Code review (moderate) | 3 | 15:4 | 60% | **47%** |
| High-churn (write-heavy) | 4 | 8:5 | 50% | **29%** |

*Measured on real LangGraph graphs that call a fake chat model, not a live one. Token counts are estimates of the artifact content that store reads and writes move, not tokens a model used. In the code-review and high-churn rows, Writes include the setup write that seeds the shared artifact. To run them, see [Real-workload benchmarks](guide.md#real-workload-benchmarks) in the user guide.*

Those are the **spatial** savings (more agents sharing one artifact). The **temporal** dimension — a source that changes between turns — has its own pre-registered benchmark, **TC-1** (#116): a reproducible savings-regime map of how many re-fetches coherence-gating avoids as the change-rate rises. It runs four agents that write at 5% of their actions and sweeps how often the source changes, so some of the re-fetches it counts follow a peer's write, not a source change. The metric is *re-fetches-avoided* — a proxy, a regime map, **not** a token/dollar invoice. Run the full grid with the command in [docs/reproduce.md](#temporal-cost-sweep-tc-1) (`python tools/run_cost_sweep.py` with no flags runs a smaller, faster grid); the locked verdict + numbers (PASS at n=50; savings cross 30% at r≈0.32, interpolated between the r=0.30 and r=0.35 samples) live in [`benchmarks/cost_preregistration.md`](../benchmarks/cost_preregistration.md). Shipped in `v0.9.3`.

## Temporal-cost sweep (TC-1)

A separate, pre-registered benchmark for the **temporal / source-drift** dimension — how many re-fetches coherence-gating avoids as the source changes between turns, versus an always-re-fetch baseline. The sweep runs four agents that write at 5% of their actions and varies how often the source changes, so some of the re-fetches it counts follow a peer's write, not a source change. Distinct from the spatial workloads above (more agents sharing one artifact); do not splice the two.

```bash
python tools/run_cost_sweep.py \
  --rates 0,0.05,0.1,0.15,0.2,0.25,0.3,0.35,0.5,0.75,1.0 \
  --sensitivities 0,0.5,1.0 --runs 50 \
  --output benchmarks/results/cost_sweep_published.json
python tools/plot_cost_sweep.py    # → benchmarks/results/cost_sweep_savings_curve.svg
python tools/cost_to_tokens.py     # token/$ translation, under stated assumptions
```

The sweep is seeded, so two runs on the same code write identical files. The code of the commit that added `benchmarks/results/cost_sweep_published.json` still reproduces it byte for byte. Later changes to how invalidations are applied, which now drop an invalidation that is already obsolete, moved the gated re-fetch counts slightly. A run on the code of 2026-12-06 therefore does not match the file byte for byte: every savings figure moved by less than 0.1 percentage points, and the verdict was unchanged. The pre-registered verdict (PASS at n=50; savings ≥ 30% across all `r ≤ 0.30`; crossover `r ≈ 0.32`, interpolated between the `r = 0.30` and `r = 0.35` samples) and the distinguisher triage live in [`../benchmarks/cost_preregistration.md`](../benchmarks/cost_preregistration.md). The metric is **re-fetches-avoided** — a proxy / regime map, **not** a token-dollar invoice; `cost_to_tokens.py`'s dollar figures are explicitly assumption-parameterized. Shipped in `v0.9.3` (#116).

## Simulation scope

The simulation models token transmission accounting, MESI state transitions, write-frequency effects, and artifact volatility.

It does not model LLM inference latency, real framework scheduler jitter, or event bus network RTT outside the configured simulator latency/loss parameters.

## Reproducing the correctness claims

The numbers above are a **cost/simulation** proxy, not a correctness proof. The coherence properties are shown by runnable examples and machine-checked models — all single-host:

| What it shows | Where |
|---------------|-------|
| A stale write-back is denied (write-side lost-update prevention) | [`examples/coherent_volume`](../examples/coherent_volume/README.md) |
| Concurrent writers to one artifact — the stale writer is rejected | [`examples/concurrent_writers`](../examples/concurrent_writers/README.md) |
| `gate()` orders side effects behind a fresh read (it orders effects; it does not roll back) | [`examples/effect_gate`](../examples/effect_gate/README.md) |
| `gate()` holds an effect whose grant was reclaimed while the version never moved (revoked authority, not changed data) | [`examples/gate_effect_ordering`](../examples/gate_effect_ordering/README.md) |
| Machine-checked TLA+ safety models (the CI-run specs and their named invariants) | [`formal/tla/`](../formal/tla/README.md) |

Enforcement is single-host (one coordinator), and no guarantee is claimed across hosts.

## Citing the paper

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
