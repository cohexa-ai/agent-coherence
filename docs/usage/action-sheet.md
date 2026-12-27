# Action sheet

Fill in one sheet for each action before you run
`agent-coherence-action-lookback`, step 0 of the evaluation runbook. The sheet
records what the run needs: which inputs to declare, where each one's history
lives and over what span, and what the export's times mean. Keep it with the
run's report. The guide's
[`agent-coherence-action-lookback`](../guide.md#agent-coherence-action-lookback)
section describes the command, its flags and its report.

## The action

- **Action:**
- **System it acts on:**
- **How many times a month the action fires:**
- **The cost when one action fires after an input changed** (your own estimate, in your own units):

## Inputs

One row for each input the decision depends on. Per-record inputs are
declared with `--input`, global ones with `--global-input`.

| Name in the changes export | System that holds it | Owner | Per-record or global | Change history kept? Over what span? |
|---|---|---|---|---|
| | | | | |
| | | | | |
| | | | | |

- **How many systems hold the inputs:**
- **How many owners hold the inputs:**

## Approval

- **Who approves the action:**
- **Is the approval recorded with a time?**
- **Does the export's `decided_at` hold the decision time or the approval time?**

## What runs the action

- **What runs the action:**
- **How many instances of it run at once:**
- **Do the agents read the inputs through tools that the executor serves?**
