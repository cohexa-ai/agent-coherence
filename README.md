# agent-coherence

[![CI](https://github.com/cohexa-ai/agent-coherence/actions/workflows/ci.yml/badge.svg)](https://github.com/cohexa-ai/agent-coherence/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/agent-coherence)](https://pypi.org/project/agent-coherence/)
[![Python 3.11+](https://img.shields.io/pypi/pyversions/agent-coherence)](https://pypi.org/project/agent-coherence/)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://github.com/cohexa-ai/agent-coherence/blob/v0.17.1/LICENSE)

**agent-coherence is open-source concurrency control for AI agents that share files, plans and memory on the same machine.**

On one machine, when a plan changes after an agent reads it, `commit_if_basis()` holds the write and names each tracked input that changed.

**Available today · Open-source alpha** · Python 3.11+ · One host · Apache-2.0

Use Python (`CoherentVolume`), the 13-tool `stale-write-guard-fs` MCP server or the [Claude Code plugin](https://github.com/cohexa-ai/agent-coherence-plugin). Framework adapters such as `CCSStore` refresh reads.

[Guide](https://github.com/cohexa-ai/agent-coherence/blob/v0.17.1/docs/guide.md) · [Examples](https://github.com/cohexa-ai/agent-coherence/tree/v0.17.1/examples/) · [Website](https://agent-coherence.dev/?utm_source=oss_readme&utm_medium=readme&utm_campaign=agent-coherence-repo)

## The plan changed. Should the agent still act?

An agent reviews a plan for 500 beta emails. The audience expands to all customers and the cap rises to 50,000. The approval file itself is unchanged.

Try it with Git, Python 3.11+ and a POSIX shell. No API key is needed. No email is sent.

```bash
git clone --depth 1 --branch v0.17.0 https://github.com/cohexa-ai/agent-coherence.git
cd agent-coherence
python3 -m venv .venv
.venv/bin/python -m pip install .
.venv/bin/python -m examples.basis_gate.stale_approval --runs 3
```

**Expected result.** The unguarded write records the outdated approval. `commit_if_basis()` leaves `approvals.md` untouched. With unchanged inputs, the approval succeeds.

## Use it in your project

Install with `python3 -m pip install agent-coherence` or `python3 -m pip install "agent-coherence[mcp]"`.
[Upgrading from v0.16.1? Back up `.coherence/` first.](https://github.com/cohexa-ai/agent-coherence/blob/v0.17.1/docs/guide.md#upgrading-from-0161)

Open the volume with `managed=` globs that cover the inputs and the target, for example `CoherentVolume(root, managed=("plans/**", "approvals/**"))`. `review` returns the entry bytes, or `None` to decline. The target file must exist, so start with an empty `approvals/approvals.md`.

```python
from ccs.adapters.coherent_volume import CoherentVolume

def record_approval(vol: CoherentVolume, review):
    plan, plan_ref = vol.read_for_basis("plans/plan.md")
    cap, cap_ref = vol.read_for_basis("plans/budget.md")
    target = "approvals/approvals.md"
    log, version = vol.read_with_version(target)
    entry = review(plan, cap)
    if entry is not None:
        return vol.commit_if_basis((plan_ref, cap_ref), target, version, log + entry)
```

Check for `CasCommitResult` (written) or `BasisCommitAnswer` (held). On a hold, re-read and re-derive when its `recovery` is `rederive`, and retry when it is `retry`. On `CommitUnconfirmed`, read the target again and retry when the write is absent. [Basis checks](https://github.com/cohexa-ai/agent-coherence/blob/v0.17.1/docs/guide.md#basis-check)

The coordinator runs on one machine and uses MESI-style invalidation and optimistic concurrency control (OCC). CI model-checks 10 TLA+ specifications on small bounded models.
Protection covers participating tools on one machine and the inputs you track. A local write cannot confirm an external outcome.

[What it guarantees](https://github.com/cohexa-ai/agent-coherence/blob/v0.17.1/docs/guide.md#what-it-guarantees) · [Coherent workspace](https://github.com/cohexa-ai/agent-coherence/blob/v0.17.1/docs/guide.md#coherent-workspace-coherentvolume) · [MCP tools](https://github.com/cohexa-ai/agent-coherence/blob/v0.17.1/docs/guide.md#stale-write-guard-fs-mcp-server) · [Limits](https://github.com/cohexa-ai/agent-coherence/blob/v0.17.1/docs/guide.md#limits-and-boundaries) · [Benchmarks](https://github.com/cohexa-ai/agent-coherence/blob/v0.17.1/docs/reproduce.md#real-workload-benchmarks) · [TLA+ models](https://github.com/cohexa-ai/agent-coherence/blob/v0.17.1/formal/tla/README.md) · [Security](https://github.com/cohexa-ai/agent-coherence/blob/v0.17.1/docs/security.md)

**Design preview · Proposed service, not released.** Cohexa is exploring how refunds and credits made in different tools could share one approved limit ([example](https://agent-coherence.dev/use-cases/customer-compensation/?utm_source=oss_readme&utm_medium=readme&utm_campaign=agent-coherence-repo)).

[Contribute](https://github.com/cohexa-ai/agent-coherence/blob/v0.17.1/CONTRIBUTING.md) · [Discussions](https://github.com/cohexa-ai/agent-coherence/discussions) · [Changelog](https://github.com/cohexa-ai/agent-coherence/blob/v0.17.1/CHANGELOG.md) · [Paper](https://arxiv.org/abs/2603.15183) · [Apache-2.0](https://github.com/cohexa-ai/agent-coherence/blob/v0.17.1/LICENSE) · [Unicode data notice](https://github.com/cohexa-ai/agent-coherence/blob/v0.17.1/src/ccs/core/fold_data/LICENSE-UNICODE)

<!-- MCP Registry: PyPI ownership tag for the stale-write-guard-fs server -->
`mcp-name: io.github.cohexa-ai/stale-write-guard-fs`
