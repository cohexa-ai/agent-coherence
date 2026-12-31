# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""MCP-C deny-contract mapper (stale-write-guard-fs, Unit 1).

Translates every fail-closed coherence terminal into a *non-ignorable* MCP tool
result — ``CallToolResult(isError=True, structuredContent={...})`` — so a client
relays the deny to the model as a business-logic error it self-corrects on,
NEVER as a success. Degrade/deny are HTTP-200 bodies inside the coordinator, so a
mapping bug here silently reintroduces the lost update: this is the load-bearing
first deliverable, built and tested before any tool binding.

Two input types (plan §"Deny reason-flow"):

- **Type A** — typed adapter exceptions, matched by EXACT ``type(exc)`` and read
  via the ``.reason`` constant carried on the exception class — or, for the
  types that carry the coordinator's reason per INSTANCE (``CasVersionConflict``,
  ``CallerPrincipalRefused``, ``CommitEpochRefused``), by that reason's exact
  membership in its vocabulary. The split-pair read refusal also carries a reason per instance
  (``split_pair``, #264), but it is the client's own name for one kind of
  ``StaleView``, not a coordinator reason, so it is answered by the class
  constant like every other ``StaleView``. The exception
  *message* stays the verbatim coordinator ``permissionDecisionReason`` (it is
  surfaced as ``detail``; the model's retry loop depends on that byte-stability,
  auto-memory ``project_cc_strict_mode_retry_hazard``). An unrecognized
  ``CoherenceError`` (a CAS corruption raise, a path escape) fails closed as
  ``internal_error`` — the mapper never lets an exception become a success.
- **Type B** — synthesized here, with no exception, when the volume is
  unattached → ``coordinator_unavailable`` with ``retry_later``. The same
  reason also arrives as Type A: an attached strict volume raises
  ``CoordinatorUnreachable`` when its coordinator gives no usable answer, and
  that row stops and reports instead.
- **Type C** — a handoff tool's typed refusal (#185), a value the volume
  returns rather than raises: mapped by exact reason through
  :data:`HANDOFF_REFUSALS`, each row not retryable and carrying a fixed
  ``next_step``; an unknown reason fails closed as ``internal_error``.
- **Type D** — an effect tool's refused begin or settle, also a value: mapped
  by exact reason through :data:`EFFECT_REFUSALS`, one row per effect reason,
  each not retryable and carrying a fixed ``next_step``.

Some tools map through their own function first. ``swg_write`` goes through
:func:`write_deny_result`, whose rows differ where a write may leave a grant
standing or its bytes on disk, or meets a refuse-mode answer or another
session's compare-and-swap still reaching disk; ``swg_write_cas`` through
:func:`write_cas_deny_result`, whose unconfirmed commit names the committer's
own way to put its bytes on disk; ``swg_read`` through
:func:`read_deny_result`, whose stale view says to wait and read again, and
then to look at who holds the file, before any reacquire;
``swg_gate`` through :func:`gate_deny_result`, whose stale view
says to read every input again before any reacquire, or, for a file with no
recorded content, to write it once; ``swg_release`` through
:func:`release_deny_result`, whose unconfirmed release is safe to send again;
the handoff tools through :func:`handoff_deny_result`; and the effect tools
through :func:`effect_deny_result`. Anything else falls to
:func:`deny_result`.

The ``reason`` token is NEVER substring-matched off the message (the
typed-signal-not-substring house rule).
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

from mcp.types import CallToolResult, TextContent

from ccs.core.exceptions import (
    CALLER_PRINCIPAL_REASONS,
    CAS_UNISSUABLE_REASON,
    COORDINATOR_UNAVAILABLE_REASON,
    EFFECT_ALREADY_CONFIRMED_REASON,
    EFFECT_ALREADY_SETTLED_REASON,
    EFFECT_BASIS_STALE_REASON,
    EFFECT_INPUT_INVALID_REASON,
    EFFECT_KEY_REJECTED_REASON,
    EFFECT_NOT_FOUND_REASON,
    EFFECT_NOT_OWNER_REASON,
    EFFECT_OUTCOME_UNKNOWN_REASON,
    EFFECT_PAYLOAD_MISMATCH_REASON,
    EFFECT_RECONCILER_INVALID_KIND,
    EFFECT_RECONCILER_ONLY_REASON,
    EFFECT_RECORD_UNSUPPORTED_REASON,
    EPOCH_REQUIRED_REASON,
    EPOCH_STALE_REASON,
    HANDOFF_ENDED_REASON,
    HANDOFF_IN_FLIGHT_REASON,
    HANDOFF_NOT_GIVER_REASON,
    HANDOFF_NOT_HELD_REASON,
    HANDOFF_NOT_LIVE_REASON,
    HANDOFF_NOT_SUCCESSOR_REASON,
    HANDOFF_OTHER_HOLDER_REASON,
    HANDOFF_SELF_REASON,
    HANDOFF_SUCCESSOR_MALFORMED_REASON,
    HANDOFF_SUCCESSOR_UNKNOWN_REASON,
    HANDOFF_TRANSFER_REFUSAL_REASONS,
    HANDOFF_VERSION_UNCONFIRMED_REASON,
    HOLD_CONTENT_CLAIM_ABSENT,
    OCC_CALLER_TRANSIENT_REASON,
    STALE_READ_GENERATION_REASON,
    VERSION_MISMATCH_REASON,
    CallerPrincipalRefused,
    CasRetriesExhausted,
    CasUnissuable,
    CasVersionConflict,
    CoherenceDirRefused,
    CoherenceError,
    CommitEpochRefused,
    CommitLanding,
    CommitPreempted,
    CommitUnconfirmed,
    CoordinatorFailed,
    CoordinatorUnreachable,
    EffectInputInvalid,
    EffectRecordUnsupported,
    GiverFenced,
    InternalConcurrencyError,
    LinkOutOfManaged,
    OtherHolder,
    RedirectRefused,
    StaleView,
    ViewWedged,
    WorkspacePathRefused,
    _epoch_fields,
    _generation_pair_fields,
)

if TYPE_CHECKING:
    from ccs.adapters.coherent_volume import OnHeld


@dataclass(frozen=True)
class _Terminal:
    """The wire shape for one deny terminal: a typed ``reason``, a ``recover``
    verb the agent can act on, and whether a bare retry is safe. ``next_step``
    is fixed text for a terminal whose verb needs words beside the verbatim
    detail; it is carried as ``next_step`` and as a second text item."""

    reason: str
    recover: str
    retryable: bool
    next_step: str | None = None


# The giver of a live handoff (#185) wrote a path it handed off. No reacquire,
# re-read or re-merge clears the fence -- it is keyed on the session -- so the
# verb is a stop, and the words say to report. They never name withdraw: the
# MCP giver's own withdraw tool is one call away, and a refusal that names the
# act that lifts it invites the agent to take it. Withdraw is the user's or
# host's call, and its tool says so.
GIVER_FENCED_RECOVER = "stop_and_report"
GIVER_FENCED_NEXT_STEP = (
    "Stop: this session handed this path off, so it can no longer write it, and "
    "no retry, reacquire or re-read changes that. Do not write it by any other "
    "route. Report to your user or host that the path was handed off to the "
    "successor named here, at the version named here."
)

# An attached strict volume got no usable answer from its coordinator. The
# volume keeps the endpoint it attached to and never reaches a coordinator
# started after this one died, so no call in this server session gets through:
# the verb is the house stop, not the unattached refusal's ``retry_later``.
# Like the giver's words, these never name a retry, since a refusal that names
# the act that lifts it invites the agent to take it. The restart is the user's
# or host's to do, so the words say to report it.
COORDINATOR_UNREACHABLE_RECOVER = GIVER_FENCED_RECOVER
COORDINATOR_UNREACHABLE_NEXT_STEP = (
    "Stop: this server got no usable answer from its coordinator, which is gone "
    "or wedged, and the server cannot recover from that by itself. Do not write "
    "the managed files by any other route. Report to your user or host that the "
    "coordinator is gone and that they must restart this MCP server. If it will "
    "not start, they first restart the workspace's coordinator service, or stop "
    "its coordinator process where it has no service."
)

# A restarted server is a new session, and only the session that began an effect
# key settles it. A coordinator that was only slow still records a settle
# sent after this refusal, so the other tools' refusals ask for one first. The
# settle tool's own refusal does not: it asks for the same settle once more, and
# only when the status answers, or the agent would go round again for the same
# key. The settle is for admitted keys
# alone: one of a key with no record answers effect_not_found, whose step
# forbids a begin that would still be admitted. The status, and no settle's
# answer, says whether the coordinator was only slow, since an agent may have
# no key to settle. A null per_path is a coordinator that answers and cannot
# read its store, which no call here gets past.
_SETTLE_BEFORE_THE_RESTART = (
    " Before you report, call swg_effect_settle once for each effect key whose begin here was "
    "admitted and that you have not settled, if you know its outcome, no answer told you not to "
    "settle it again, and no other caller of this server may hold it: a coordinator that was only "
    "slow still records it, and one that is gone changes nothing. Then, whatever those settles "
    "answer, and with no key to settle too, call swg_status: if it answers coordinator=on and a "
    "per_path that is not null, the coordinator was only slow: report that, and that no restart is "
    "needed for it, since a restart would strand the other callers' keys. Never fire under a key "
    "you settled after durable=true."
)
_KEYS_A_RESTART_STRANDS = (
    " The restarted server cannot settle an effect key this one began: name in the report each key "
    "whose begin here was admitted, was never answered, or answered that the coordinator may have "
    "recorded it, and that you have not settled, whether you fired it and what you know of its "
    "outcome. Say there too that other callers of this server may have begun keys, and that after "
    "the restart only a reconciler they name can settle such a key. Do not fire its effect, under "
    "any key, until you are told that it is settled (or, if its begin answered durable=false, "
    "that the store is fixed, or, if its begin was never admitted, that the coordinator has no "
    "record of it), and then only as a new begin of the key answers."
)
COORDINATOR_GONE_NEXT_STEP = (
    COORDINATOR_UNREACHABLE_NEXT_STEP + _SETTLE_BEFORE_THE_RESTART + _KEYS_A_RESTART_STRANDS
)
# This answer means that the settle never left, so it can be sent again. Once:
# a coordinator that answers its status and takes no settle gets no third one.
_SETTLE_ONCE_MORE_IF_SLOW = (
    " Before you report, call swg_status: if it answers coordinator=on and a per_path that is not "
    "null, the coordinator was only slow: send this settle once more, unless you already have, and "
    "follow its answer; if it is refused this way again, report the key. Report too that no restart "
    "is needed for it, since a restart would strand the keys this server began."
)
COORDINATOR_GONE_FOR_SETTLE_NEXT_STEP = (
    COORDINATOR_UNREACHABLE_NEXT_STEP + _SETTLE_ONCE_MORE_IF_SLOW + _KEYS_A_RESTART_STRANDS
)

# The coordinator answered a read, or the volume's release of an earlier write
# grant before a CAS or a reacquire (#401), with its failure envelope (#259) or
# an HTTP 5xx (#433); or a commit was refused by the volume's own earlier
# grant, which that release did not clear (#434). None of these says whether
# its cause clears by itself (the envelope names only an exception's type, a
# status names nothing), so a busy store looks the same as a fault that repeats
# on every call. The verb is the house stop, with one retry named in the words:
# an unbounded ``wait_and_retry`` would loop forever on the fault. ``retryable``
# stays false so a client that retries on that flag alone does not loop either.
# swg_write's own answers of this type have their own rows (below).
COORDINATOR_FAILED_RECOVER = GIVER_FENCED_RECOVER
COORDINATOR_FAILED_NEXT_STEP = (
    "The coordinator failed while answering this call, so nothing was confirmed. "
    "Make the same call once more after a few seconds: a busy coordinator store "
    "clears by itself. If it fails the same way again, stop and report to your "
    "user or host that the coordinator is failing; do not keep retrying."
)

# A person must replace the workspace's .coherence (#498), so the verb is the
# house stop. The row maps the refusal for library callers of deny_result: the
# server itself refuses to start before any tool runs, and its tools answer only
# from an attached volume, so no tool call carries this refusal.
COHERENCE_DIR_REFUSED_RECOVER = GIVER_FENCED_RECOVER
COHERENCE_DIR_REFUSED_NEXT_STEP = (
    "Stop: nothing was written. This workspace's .coherence is a symlink or not a "
    "directory, or holds a symlink, FIFO, socket or device directly inside it. Do not "
    "write the managed files by any other route. Report to your user or host that a "
    "person must replace it with a real directory, or mount one at .coherence, and "
    "then restart this MCP server."
)
# A start that refused the workspace's reconciler file: the same stop, but
# the fix is that file, never a link or a directory.
RECONCILER_FILE_REFUSED_NEXT_STEP = (
    "Stop: nothing was written. This workspace's .coherence/effect-reconciler.json, which "
    "names who may settle effect records, is not in the one form a start reads. Do not write "
    "the managed files by any other route. Report to your user or host that a person must fix "
    "or remove that file, and then restart this MCP server."
)


# A refuse-mode write another agent holds, from a volume that opted in. Only
# write() raises it. swg_write resends the same bytes, and once the path comes
# free a bare retry lands them over whatever the holder committed (measured), so
# the flag is false and the verb puts the wait before a reacquire that rebuilds
# from the holder's bytes. The words give the wait in order. Holds go first:
# two agents that keep theirs while each waits on the other wait out the
# 30-minute ceiling, then overwrite each other blind (measured). The poll is
# swg_status, which changes nothing, because a refused write refreshes the
# waiter's other holds. The 30 minutes end the poll because the Node
# coordinator takes back a grant that old only when a write asks for the path.
# The server never waits itself, and the words give no total bound: the
# agent's own bound ends the wait, and sizing one needs a real caller.
OTHER_HOLDER_RECOVER = "wait_then_reacquire"
OTHER_HOLDER_NEXT_STEP = (
    "Nothing was written and nothing changed hands: another agent holds this path for "
    "writing, and holder_agent_id names it. Do not send this write again as it is: once "
    "the path comes free, these bytes would land over what the holder committed. Do this "
    "in order. (1) Before you wait, call swg_release on every path swg_status lists in "
    "held, including any an earlier attempt of yours holds; if a release answers "
    "release_unconfirmed twice, or held is null because swg_status cannot tell who holds "
    "each path, call swg_reacquire on this path instead, which drops every hold you "
    "have. Two agents that "
    "keep their holds while each waits for the other wait 30 minutes and then overwrite "
    "each other's work. (2) Poll swg_status, which changes nothing, and not swg_write, "
    "whose refusal keeps your other holds alive: wait at least 4 seconds before each "
    "poll and double the wait each time up to 60 seconds, with jitter, until swg_status, "
    "with held not null, no longer shows the file the detail names, in any spelling, held_by "
    "another_agent, or 30 minutes have passed (the "
    "Claude Code plugin's coordinator takes back a "
    "grant that old only when a write asks for the path). (3) Then call swg_reacquire on "
    "the path, rebuild your content from the bytes it returns, and call swg_write once; "
    "if it is refused other_holder again, go back to step 2. A live holder can keep a "
    "path for up to 30 minutes, and the next holder starts a new clock. A holder that "
    "stopped clears in about 10 minutes on this package's coordinator and in up to 30 "
    "minutes on the Claude Code plugin's. The holder may be you: if you edited this file "
    "with your own file tools this turn, it may be your own Claude Code hooks session, "
    "which lets go when your turn ends, so waiting inside this turn does not clear it; "
    "if this server restarted in the last 30 minutes, it may be this server's previous "
    "run. If your own bound on the wait runs out, stop and report to your user or host "
    "that another agent holds the path."
)

# A refuse-mode write through a link whose name is managed to a file that is
# not, refused before anything was sent. Only write() raises it. The detail
# names the routes around the refusal (the target's own path, a volume that
# may displace), so the words forbid them and send the agent to report.
LINK_OUT_OF_MANAGED_RECOVER = GIVER_FENCED_RECOVER
LINK_OUT_OF_MANAGED_NEXT_STEP = (
    "Stop: nothing was sent or written. This path goes through a link whose name is "
    "among the managed files to a file outside them, where this server cannot keep the "
    "file from an agent that holds it. Do not write that file by any other route: not "
    "by its own path through this server, not through another server, and not with your "
    "own file tools or a shell. Report to your user or host that this link leads out of "
    "the managed files (the detail names the link and its target)."
)

# The server's answer to a path it cannot use, as its input checks give it.
INVALID_PATH_REASON = "invalid_path"
FIX_PATH_RECOVER = "fix_path"

# Compare-and-swaps of one path that kept losing. The refusal itself resets
# the count, so nothing but these words keeps the agent stopped; they end the
# stop with the person who can judge the contention, and name swg_write, which
# would get past it.
CAS_EXHAUSTED_NEXT_STEP = (
    "Stop: nothing was written. Your compare-and-swaps of this path met too many conflicts "
    "in a row: other agents keep committing or holding it, or the expected_version you send is "
    "not the one a swg_read returned. Do not send it again, and do not "
    "write the path by any other route, swg_write included. Report the path and the contention "
    "to your user or host. If they tell you to go on, start from a new swg_read and merge into "
    "what it returns."
)

# A swg_write whose grant was gone when it reported its commit. Its bytes did
# replace the file, and a peer may have committed just before that or since.
# A reacquire returns the file as it is, so this write's change found in it can
# stand over a peer's commit that no tool returns, whatever others added since:
# the words have that loss reported, then record the bytes, which heals the file
# for every reader.
COMMIT_PREEMPTED_NEXT_STEP = (
    "Your content replaced the file, but this session had lost its write grant before that was "
    "recorded, so it is no recorded version, and another agent may have written the file just "
    "before it or since. Do not send this write again yet. Call swg_reacquire on the path, which "
    "drops every hold this session has, and look for your change in what it returns. If your "
    "change is not in it, merge your change into it and swg_write that. If your change is in it, "
    "even beside newer changes, tell your user or host that another agent's change to this path at "
    "about that time may be lost, since your content may have replaced it and no tool of this "
    "server returns it; then swg_write what swg_reacquire returned once, which records it. If "
    "commit_preempted keeps coming back, stop and report that."
)

# What to do before writing over bytes the coordinator did not record. An edit
# another agent has open puts its bytes on disk before its commit, and a
# displace-mode swg_write takes the file from it: those half-done bytes become
# a commit, and the editor's own commit is refused (measured on both
# coordinators). A holder may have committed already, and nothing tells the two
# apart, so both are waited out by reading: a hold outlasts its commit. The
# wait ends in a report because the Node coordinator takes back a stopped
# agent's grant only when an opted-in write asks for the path. swg_status lists
# a file only under its own path, and a refused read names none, so the step
# says where a file read by another name is; a name that opens a different file,
# as on a disk that tells letter case apart, is not one of them. No digits: the
# commit-landing step carries these words too, and there a number reads as a
# version.
_WAIT_FOR_AN_OPEN_EDIT = (
    "call swg_status. If it shows the file, in any spelling that opens it or under the path a link "
    "leads to, held_by another_agent, or held is null, which means it cannot tell, an edit of the "
    "file may be open: do not write the file by any route, which would take it from that edit. Wait "
    "about a minute and swg_read again; while it stays refused, start again from the swg_status, and "
    "after half an hour of that, stop and report it to your user or host. If you edited the file with your "
    "own file tools this turn, the holder may be your own Claude Code session, which lets go when "
    "your turn ends: report it instead of waiting. Once held is not null and no other agent holds "
    "the file, or your user or host says that edit is over, "
)

# A compare-and-swap that could not read the file it was to compare with. It
# clears by itself while a peer's commit is landing or its edit is open; over
# bytes nobody will record, only a reacquire and a plain write clear it.
VIEW_WEDGED_NEXT_STEP = (
    "Nothing was written: the bytes on disk are not the content recorded for this path. Wait about "
    "a second and swg_read it, again for up to about a minute; once it returns content, merge your "
    "change into that and swg_write_cas at the version that read returned. If the read is still "
    "refused after that, "
    + _WAIT_FOR_AN_OPEN_EDIT
    + "call swg_reacquire, merge your change into what it returns, and swg_write "
    "that once; if that is refused, follow that refusal. If swg_write_cas answers view_wedged "
    "again, do not swg_write: start again from the swg_read, and if it keeps coming back, stop and "
    "report the path to your user or host."
)

# A compare-and-swap of a path a peer holds. Each resend counts toward
# cas_exhausted, which ends the work, while a hold can outlast that many
# resends by far; swg_status does not count.
CAS_OTHER_HOLDER_NEXT_STEP = (
    "Nothing was written: another agent holds this path for writing, and can keep it for up to 30 "
    "minutes. Do not resend every few seconds: too many of these answers in a row end in "
    "cas_exhausted, which stops you. Poll swg_status, which does not count, waiting longer each "
    "time, until swg_status, with held not null, no longer shows the file the detail names, in any "
    "spelling, held_by another_agent. Then send this call again. If 30 minutes pass first, or your "
    "own bound on the wait runs out, stop and report to your user or host that another agent holds "
    "the path, or that swg_status cannot tell."
)

# The shared row of a commit whose answer was lost. Every tool that commits
# has its own row for it, so this one is for a caller of deny_result alone.
COMMIT_UNCONFIRMED_NEXT_STEP = (
    "The commit may have been recorded, and this answer cannot tell. Do not send the same call "
    "again. Call swg_read on the path, and write your change again, built from what it returns, "
    "only if it is absent there. If swg_read is refused, follow that refusal."
)

# A commit that names a value this coordinator has no record of giving out.
CAS_UNISSUABLE_NEXT_STEP = (
    "Nothing was written. This server's view of the file did not come from the store as this "
    "coordinator serves it now, so the same call gets the same answer. Do not send it again, and do not "
    "write the path by any other route. Report the detail to your user or host, and go on only when "
    "they tell you to."
)

# A swg_write whose bytes are on disk and whose commit the coordinator refused
# over the epoch it names. The file is as after a preempted write, and nothing
# says that nobody else wrote it, so the words wait out an open edit, end that
# wait on a read that returns another agent's content, and have a loss reported
# before the bytes are recorded. A read that returns this agent's own change does
# not end it: on a path that is not enforced those bytes may be unrecorded. The
# shipped server cannot meet this: it speaks only to a coordinator on its own
# machine, which asks for no epoch.
WRITE_EPOCH_REFUSED_NEXT_STEP = (
    "Your content is in the file on disk, but the coordinator did not record it: it could not take "
    "this session's view of the file as current. Do not send this write again yet. If a swg_read in "
    "the steps below returns content without your change, merge your change into it and "
    "swg_write_cas at the version that read returned. If your change is in it, that may be your own "
    "unrecorded content: go on as if that read had been refused. First, "
    + _WAIT_FOR_AN_OPEN_EDIT
    + "call swg_reacquire on the path and look for your change in what it returns. If your change is "
    "not in it, merge your change into it and swg_write that once. If your change is in it, even "
    "beside newer changes, tell your user or host that another agent's change to this path at about "
    "that time may be lost, since your content may have replaced it; then swg_write what "
    "swg_reacquire returned once, which records it. If the same answer comes back, stop and report "
    "the detail to your user or host."
)

# The same, where the store never gave the named epoch out. A read answers from
# that store too, so no route of this server is known to be safe.
WRITE_EPOCH_UNISSUABLE_NEXT_STEP = (
    "Your content is in the file on disk, but the coordinator did not record it: this server's view "
    "of the file did not come from the store as this coordinator serves it now. It may have replaced "
    "another agent's change: say so in your report. Do not write the path again by any route. Report "
    "the detail to your user or host, and go on only when they tell you to."
)

# A failure no row recognises, on any tool: a read, a write, a transfer, an
# effect call.
INTERNAL_ERROR_NEXT_STEP = (
    "This call failed in a way this server has no recovery for. If it was a swg_read, which changes "
    "nothing, send it once more after a few seconds. If it was any other call, or that fails too, "
    "stop: unless the detail says that nothing ran, nothing confirms what the call did, so do not "
    "send it again, do not write the path by any other route, and take no external action that "
    "depended on it, until your user or host tells you to go on. Report the detail to them. If the "
    "detail of a handoff tool says that nothing ran, the path is as it was, and you may go on with "
    "your own writes of it."
)

# Type A — matched by EXACT exception type (so a future subclass cannot silently
# inherit a mapping). ``reason`` mirrors the constant carried on the exception
# class itself, save where a row says otherwise; recover/retryable are this
# layer's contract.
_TERMINALS: dict[type, _Terminal] = {
    StaleView: _Terminal(StaleView.reason, "reacquire", True),
    CommitPreempted: _Terminal(
        CommitPreempted.reason, "reacquire_and_reconcile", False, COMMIT_PREEMPTED_NEXT_STEP
    ),
    ViewWedged: _Terminal(ViewWedged.reason, "wait_or_escalate", False, VIEW_WEDGED_NEXT_STEP),
    CommitUnconfirmed: _Terminal(
        CommitUnconfirmed.reason, "read_then_retry", False, COMMIT_UNCONFIRMED_NEXT_STEP
    ),
    CasRetriesExhausted: _Terminal(CasRetriesExhausted.reason, "stop", False, CAS_EXHAUSTED_NEXT_STEP),
    CasUnissuable: _Terminal(CasUnissuable.reason, "stop", False, CAS_UNISSUABLE_NEXT_STEP),
    InternalConcurrencyError: _Terminal(
        InternalConcurrencyError.reason, "none", False, INTERNAL_ERROR_NEXT_STEP
    ),
    # Both write routes raise it (swg_write's pre-edit, swg_write_cas's commit).
    GiverFenced: _Terminal(
        GiverFenced.reason, GIVER_FENCED_RECOVER, False, GIVER_FENCED_NEXT_STEP
    ),
    OtherHolder: _Terminal(OtherHolder.reason, OTHER_HOLDER_RECOVER, False, OTHER_HOLDER_NEXT_STEP),
    LinkOutOfManaged: _Terminal(
        LinkOutOfManaged.reason,
        LINK_OUT_OF_MANAGED_RECOVER,
        False,
        LINK_OUT_OF_MANAGED_NEXT_STEP,
    ),
    CoordinatorUnreachable: _Terminal(
        CoordinatorUnreachable.reason,
        COORDINATOR_UNREACHABLE_RECOVER,
        False,
        COORDINATOR_GONE_NEXT_STEP,
    ),
    CoordinatorFailed: _Terminal(
        CoordinatorFailed.reason,
        COORDINATOR_FAILED_RECOVER,
        False,
        COORDINATOR_FAILED_NEXT_STEP,
    ),
    CoherenceDirRefused: _Terminal(
        CoherenceDirRefused.reason,
        COHERENCE_DIR_REFUSED_RECOVER,
        False,
        COHERENCE_DIR_REFUSED_NEXT_STEP,
    ),
    # The volume's own refusal of a path that resolves into the coordinator's
    # state, or that a link appeared on after the server checked it: the
    # server's input-error answer to such a path, so an agent meets one row
    # whichever of the two refused it. Not the class's reason, deliberately.
    WorkspacePathRefused: _Terminal(INVALID_PATH_REASON, FIX_PATH_RECOVER, False),
}

_RECONCILER_FILE_REFUSED = _Terminal(
    CoherenceDirRefused.reason,
    COHERENCE_DIR_REFUSED_RECOVER,
    False,
    RECONCILER_FILE_REFUSED_NEXT_STEP,
)

# A handoff verb whose answer did not settle its outcome (#276). It may have
# landed, and a transfer sent again after the path was read or written can be a
# NEW handoff at the new version, so the four handoff tools send the agent to
# the path's handoff record, never to the generic read-then-retry. Each verb
# has its own next step: what "it landed" looks like differs per verb, and only
# a transfer is unsafe to repeat (a repeated accept, decline or withdraw that
# already landed changes nothing).
HANDOFF_UNCONFIRMED_RECOVER = "check_handoff"
_LOOK_FIRST = (
    "It may have landed. Look at the path's handoff first (the handoff key of "
    "swg_read, or swg_status). "
)
# How a giver tells that a transfer it is unsure of landed. One copy, used by
# every text that gives the rule (the unconfirmed transfer, the not-held
# refusal, the transfer tool's description): a tightening that missed a copy
# would leave an agent on the old rule, and that failure is a second handoff.
HANDOFF_LANDED_TRANSFER = (
    "A handoff from you to that successor made at the version you held (its "
    "version_at_transfer), live or ended, means your transfer landed: do not "
    "transfer again, and do not withdraw to start over. "
)
HANDOFF_UNCONFIRMED_NEXT_STEPS: dict[str, str] = {
    # The version qualifier tells this transfer from an earlier round's ended
    # record between the same two sessions.
    "transfer": (
        "Do not repeat this call yet. " + _LOOK_FIRST + HANDOFF_LANDED_TRANSFER
        + "Transfer again only if no such handoff shows and "
        "the path is still at the version you held; if it was written since, or "
        "shows another session's handoff, ask your user first."
    ),
    "accept": (
        _LOOK_FIRST + "Status completed means your accept landed. If the handoff "
        "is still pending and names you as successor, call swg_accept again: a "
        "repeat changes nothing once it has landed."
    ),
    "decline": (
        _LOOK_FIRST + "Status declined means your decline landed. If the handoff "
        "is still live and names you as successor, call swg_decline again: a "
        "repeat changes nothing once it has landed."
    ),
    "withdraw": (
        _LOOK_FIRST + "Status withdrawn means your withdraw landed. If the handoff "
        "is still live and names you as giver, call swg_withdraw again, still only "
        "on your user's or host's instruction: a repeat changes nothing once it "
        "has landed."
    ),
}


# A handoff tool's refusal: a typed value the volume returns (Type C), not a
# raise. Nothing changed, so none is retryable with the same call, and every
# row has a fixed next step, because the refusals that a timer would clear do
# not exist (a live handoff and a foreign write hold have none) and the obvious
# moves are the dangerous ones: re-sending a transfer that already landed hands
# the path on a second time, and writing a path to end a handoff overtakes it.
# The successor rows say how to name a session, the not-held row sends the
# agent to the record first (a landed transfer answers exactly this), and every
# other row stops and reports.
FIX_SUCCESSOR_RECOVER = "fix_successor"
_FIX_SUCCESSOR_TAIL = (
    "Do not guess, and do not retry the same id. If you do not have the right "
    "one, ask your user or host."
)
_TWO_SESSIONS = (
    "this model's other session (a model with both the Claude Code hooks and this "
    "server is two sessions); or the server session this one replaced (a "
    "restarted server is a new session and cannot act for the old one)"
)
HANDOFF_REFUSALS: dict[str, _Terminal] = {
    HANDOFF_SELF_REASON: _Terminal(HANDOFF_SELF_REASON, FIX_SUCCESSOR_RECOVER, False, (
        "Nothing was handed off and your claims are as they were: the successor you "
        "named is this session itself (the session_agent_id this session's own "
        "swg_status reports, or an id that resolves to this session). Name the other "
        "session by the session_agent_id that session's own swg_status reports. If "
        "you do not have it, ask your user or host, and do not guess one."
    )),
    HANDOFF_SUCCESSOR_UNKNOWN_REASON: _Terminal(HANDOFF_SUCCESSOR_UNKNOWN_REASON, FIX_SUCCESSOR_RECOVER, False, (
        "Nothing was handed off and your claims are as they were: the coordinator "
        "knows no session by that id. Use the session_agent_id that the successor's "
        "own swg_status reports while it shows principal_claim: bound, not a "
        "session_id and not a subagent's id. " + _FIX_SUCCESSOR_TAIL
    )),
    HANDOFF_SUCCESSOR_MALFORMED_REASON: _Terminal(HANDOFF_SUCCESSOR_MALFORMED_REASON, FIX_SUCCESSOR_RECOVER, False, (
        "Nothing was handed off and your claims are as they were: the successor is "
        "not an agent id. A session_agent_id is a UUID, hyphenated or 32 hex digits, "
        "taken from the successor's own swg_status. Do not pass a name or a shortened "
        "id. " + _FIX_SUCCESSOR_TAIL
    )),
    HANDOFF_NOT_HELD_REASON: _Terminal(HANDOFF_NOT_HELD_REASON, HANDOFF_UNCONFIRMED_RECOVER, False, (
        "Nothing changed: this session holds no claim on this path, and a transfer of "
        "it that already landed gets exactly this answer. Look at the path's handoff "
        "in swg_status first: it lists every record, while swg_read's handoff key is "
        "best-effort, so a read without one proves nothing. " + HANDOFF_LANDED_TRANSFER
        + "Ask your user or host first if any other handoff shows, if "
        "swg_status reports the path past the version you last held, or if you have no "
        "version of your own to compare. Only if no handoff shows and swg_status "
        "reports the path at the version you last held: swg_reacquire the path to take "
        "a claim (a plain swg_read after a lost claim takes none), then transfer it "
        "again."
    )),
    HANDOFF_VERSION_UNCONFIRMED_REASON: _Terminal(HANDOFF_VERSION_UNCONFIRMED_REASON, GIVER_FENCED_RECOVER, False, (
        "Nothing changed and this session still holds its claim: the coordinator has "
        "no confirmed version for this path, so there is no version to fence a handoff "
        "on, and a retry, re-read or reacquire does not give it one. Do not write the "
        "path just to give it a version. Report to your user or host that this path "
        "could not be handed off."
    )),
    HANDOFF_IN_FLIGHT_REASON: _Terminal(HANDOFF_IN_FLIGHT_REASON, GIVER_FENCED_RECOVER, False, (
        "Nothing changed: another session's handoff of this path is live (its giver "
        "and successor are named here), and until it ends only its giver can hand the "
        "path on. It has no timer, so a retry gets the same answer until someone acts. "
        "Do not end it yourself: do not write the path, and do not call another "
        "handoff tool to make room for this transfer. Report to your user or host that "
        "the path is in another session's handoff."
    )),
    HANDOFF_OTHER_HOLDER_REASON: _Terminal(HANDOFF_OTHER_HOLDER_REASON, GIVER_FENCED_RECOVER, False, (
        "Nothing changed: another session holds this path for writing, so this "
        "transfer cannot hand it on now. That session may keep its hold for a long "
        "time, and its next write ends any claim you have on the path, so retrying "
        "will not get you through. Do not retry in a loop, and do not write the path "
        "to clear it. Report to your user or host that another session holds the "
        "path. If you are told to hand it on later, look at its handoff and version "
        "in swg_status first."
    )),
    HANDOFF_ENDED_REASON: _Terminal(HANDOFF_ENDED_REASON, GIVER_FENCED_RECOVER, False, (
        "Nothing changed: your earlier handoff of this path to this successor, at this "
        "version, has ended, as its status says: declined (the successor refused it), "
        "withdrawn, or superseded (you have since handed the path to another "
        "session). Sending it again gets the same answer. Do not send it again, do not "
        "hand the path to another session, and do not write it to get past this. "
        "Report the status to your user or host and ask what to do next."
    )),
    HANDOFF_NOT_SUCCESSOR_REASON: _Terminal(HANDOFF_NOT_SUCCESSOR_REASON, GIVER_FENCED_RECOVER, False, (
        "Nothing changed: this session is not the successor this live handoff names, "
        "so it cannot accept or decline it, and a retry gets the same answer. The "
        "handoff may name another session; " + _TWO_SESSIONS + ". Writing the path "
        "would overtake the handoff, not take it, so do not write it or transfer it to "
        "take the handoff over. Report to your user or host which session the handoff "
        "names as successor (swg_status shows it)."
    )),
    HANDOFF_NOT_GIVER_REASON: _Terminal(HANDOFF_NOT_GIVER_REASON, GIVER_FENCED_RECOVER, False, (
        "Nothing changed: this session is not the giver this live handoff names, so "
        "it cannot withdraw it, and a retry gets the same answer. The giver may be "
        "another session; " + _TWO_SESSIONS + ". Do not end the handoff another way: "
        "do not write the path, decline it, or call another handoff tool. Report to "
        "your user or host that only the giving session can withdraw it (swg_status "
        "names it)."
    )),
    HANDOFF_NOT_LIVE_REASON: _Terminal(HANDOFF_NOT_LIVE_REASON, GIVER_FENCED_RECOVER, False, (
        "Nothing changed: there is no live handoff of this path to act on, so do not "
        "repeat the call; repeating it gets the same answer. The status says how the "
        "handoff ended: declined, withdrawn, or completed or overtaken once a write "
        "moved the version. No status means the path has no handoff record. If the "
        "status is the one this call sets (completed for swg_accept, declined for "
        "swg_decline, withdrawn for swg_withdraw) and swg_status names this session as "
        "that handoff's successor (its giver, for swg_withdraw), an earlier call or "
        "write of yours already did it. Do not write the path as if it had been handed "
        "to you unless that handoff completed with this session as its successor. "
        "Report the status to your user or host."
    )),
}
"""Every handoff refusal reason a tool answers, by exact reason."""

_HANDOFF_VERB_REFUSALS: frozenset[str] = frozenset(
    {HANDOFF_NOT_SUCCESSOR_REASON, HANDOFF_NOT_GIVER_REASON, HANDOFF_NOT_LIVE_REASON}
)

# Which refused grant of a partly refused transfer speaks for the whole
# result: the most restrictive verb first, so an agent that obeys only the top
# level never takes a step riskier than some refused grant allows. A tie goes
# to the first refused grant in request order.
_RECOVER_RANK: dict[str, int] = {
    GIVER_FENCED_RECOVER: 0,
    "none": 0,  # an unrecognized grant reason fails closed with the stops
    HANDOFF_UNCONFIRMED_RECOVER: 1,
    FIX_SUCCESSOR_RECOVER: 2,
}
HANDOFF_PARTIAL_TRANSFER_LEAD = (
    "Not every path was handed off. A path listed as transferred was handed off: "
    "never send it again."
)


# A CAS refusal is six different terminals wearing one exception type. The
# recover verb is what the agent acts on, so it is keyed on the coordinator's
# reason rather than on the exception class. ``version_mismatch`` keeps its
# existing contract exactly; three others used to inherit it and send the
# caller to re-merge, which cannot make progress on any of them.
_CAS_TERMINALS: dict[str, _Terminal] = {
    VERSION_MISMATCH_REASON: _Terminal(
        VERSION_MISMATCH_REASON, "read_then_merge", False
    ),
    # The holder will release; a bounded backoff is the recovery, not a merge,
    # and a bare retry is safe because the retried CAS is checked against the
    # same expected version: if the holder committed meanwhile, the retry is
    # refused rather than landing over that commit (version_mismatch once the
    # commit reads back). A refuse-mode pre-edit's refusal has its own row, by
    # exception type: once the path comes free, a bare resend of its bytes
    # can land over what the holder committed.
    "other_holder": _Terminal("other_holder", "wait_and_retry", True, CAS_OTHER_HOLDER_NEXT_STEP),
    STALE_READ_GENERATION_REASON: _Terminal(
        STALE_READ_GENERATION_REASON, "reacquire_and_reread", False
    ),
    OCC_CALLER_TRANSIENT_REASON: _Terminal(
        OCC_CALLER_TRANSIENT_REASON, "reacquire", False
    ),
    # The commit names an old coordinator epoch, or none. A read alone does not
    # always bring a current one: once a peer has opened an edit of the path, the
    # coordinator refuses this session's read of it, and a refused read carries
    # none. After a reacquire it does, and the next commit then waits for that
    # peer instead of writing over it.
    EPOCH_STALE_REASON: _Terminal(EPOCH_STALE_REASON, "reacquire_and_reread", False),
    EPOCH_REQUIRED_REASON: _Terminal(EPOCH_REQUIRED_REASON, "reacquire_and_reread", False),
}

# A plain write refused over the epoch it names, keyed the same way.
_WRITE_EPOCH_TERMINALS: dict[str, _Terminal] = {
    EPOCH_STALE_REASON: _Terminal(
        EPOCH_STALE_REASON, "reacquire_and_reconcile", False, WRITE_EPOCH_REFUSED_NEXT_STEP
    ),
    EPOCH_REQUIRED_REASON: _Terminal(
        EPOCH_REQUIRED_REASON, "reacquire_and_reconcile", False, WRITE_EPOCH_REFUSED_NEXT_STEP
    ),
    CAS_UNISSUABLE_REASON: _Terminal(CAS_UNISSUABLE_REASON, "stop", False, WRITE_EPOCH_UNISSUABLE_NEXT_STEP),
}

# A caller-principal refusal is three terminals wearing one exception type,
# keyed like the CAS refusals on the reason the instance carries (one of
# ``CALLER_PRINCIPAL_REASONS``, matched by exact membership). One recover verb
# fits all three when the refusal is SETTLED (``exc.settled``, the default):
# the coordinator's answer is definite and durable for this server session —
# the volume presents the one principal it holds, and once its session is
# known to be bound under another nonce it claims nothing again — so no tool
# call in the session can regain coordination; a new server session claims its
# own. ``retryable`` is false for the same reason. Without this branch every
# later swg_* call read ``internal_error`` / ``none``, the shape of a
# coordinator bug, for a state that is typed and the session's own.
PRINCIPAL_REFUSED_RECOVER = "restart_session"
# The words name writes and effect calls, not reads: a session that holds no
# principal can still read. Its close cannot give a write grant back either.
PRINCIPAL_REFUSED_NEXT_STEP = (
    "Stop: the coordinator refuses this server session, so none of its writes or effect calls is "
    "recorded any more, whichever caller makes it, a swg_effect_settle included. Do not write the "
    "managed files by any other route. Report to your user or host that they must restart this MCP "
    "server." + _KEYS_A_RESTART_STRANDS + " The restart does not give back a write grant this "
    "server holds: it stays until the coordinator takes it back. If the detail says that a write's "
    "bytes are on disk, then once the server is back call swg_reacquire on that path first, build "
    "from the bytes it returns, and swg_write that, even if your change is already in them, since "
    "that records them."
)

# The refusal that is NOT settled: the request was refused, and the recovery
# claim was answered without binding (a redirect, an HTTP status, an
# unconfirmed body), so the volume adopted ``unconfirmed`` and its very next
# request claims again with the same nonce by itself — the next tool call may
# simply succeed, and ``swg_status`` reads ``principal_claim: unconfirmed``
# meanwhile. The verb is the existing one for "the state clears on its own,
# call again" (a CAS commit's ``other_holder`` uses it), ``retryable`` true.
# Answering this arm ``restart_session`` over-claimed durability: it sent the
# agent to a new session for a state the next call cures. A recovery claim
# that gets no answer at all raises ``CoordinatorUnreachable`` on the strict
# volume and takes that row's stop instead.
PRINCIPAL_UNSETTLED_RECOVER = "wait_and_retry"

# Fallback for any unrecognized exception (an unexpected ``CoherenceError`` such
# as a CAS corruption raise or a path escape): fail closed as a generic internal
# error — never a success, never a recoverable ``stale_view``.
_UNRECOGNIZED = _Terminal("internal_error", "none", False, INTERNAL_ERROR_NEXT_STEP)


def _result(terminal: _Terminal, detail: str, extra: dict | None = None) -> CallToolResult:
    """Build the non-ignorable tool result. ``detail`` is the verbatim deny prose,
    carried in BOTH ``structuredContent`` (structured clients) and the text
    content (clients that surface only the text channel still see the deny).
    ``extra`` merges terminal-specific fields (e.g. the CAS versions)."""
    structured = {
        "reason": terminal.reason,
        "recover": terminal.recover,
        "retryable": terminal.retryable,
        "detail": detail,
    }
    content = [TextContent(type="text", text=detail)]
    if terminal.next_step is not None:
        structured["next_step"] = terminal.next_step
        content.append(TextContent(type="text", text=terminal.next_step))
    if extra:
        structured.update(extra)
    return CallToolResult(isError=True, content=content, structuredContent=structured)


def _terminal_for(exc: BaseException) -> _Terminal:
    """``exc``'s row, by exact type; a refused reconciler file has its own
    next step under the ``.coherence`` refusal's reason and verb, and a write
    refused over its epoch goes by the reason it carries."""
    if type(exc) is CommitEpochRefused:
        return _WRITE_EPOCH_TERMINALS.get(exc.reason, _UNRECOGNIZED)
    if type(exc) is CoherenceDirRefused and exc.kind == EFFECT_RECONCILER_INVALID_KIND:
        return _RECONCILER_FILE_REFUSED
    return _TERMINALS.get(type(exc), _UNRECOGNIZED)


def deny_result(exc: BaseException) -> CallToolResult:
    """Map a coherence terminal (Type A) to a non-ignorable ``isError`` result,
    preserving the coordinator deny text verbatim in ``detail``."""
    if isinstance(exc, CasVersionConflict):
        # Surface both versions so the agent can re-read at current_version and
        # re-CAS without another round-trip. Typed-conflict, NOT auto-merge.
        # ``exc.reason`` is the coordinator's own refusal reason (the class
        # default when the raise site had none), never substring-matched off
        # the message. An unknown reason falls back to the version_mismatch
        # contract rather than to internal_error — it is still a real conflict.
        terminal = _CAS_TERMINALS.get(
            exc.reason, _CAS_TERMINALS[VERSION_MISMATCH_REASON]
        )
        return _result(
            terminal,
            str(exc),
            {
                "expected_version": exc.expected_version,
                "current_version": exc.current_version,
                **_generation_pair_fields(exc),
            },
        )
    if type(exc) is CallerPrincipalRefused and exc.reason in CALLER_PRINCIPAL_REASONS:
        # Exact type, like ``_TERMINALS``; the reason by exact membership, so
        # a string outside the vocabulary never rides to the model as a
        # ``reason`` (it falls to ``_UNRECOGNIZED`` below). The message is the
        # client's own prose, built from constants: no principal, no nonce.
        # Whether the refusal is settled is the typed attribute, never prose.
        if exc.settled:
            return _result(
                _Terminal(exc.reason, PRINCIPAL_REFUSED_RECOVER, False, PRINCIPAL_REFUSED_NEXT_STEP), str(exc)
            )
        return _result(_Terminal(exc.reason, PRINCIPAL_UNSETTLED_RECOVER, True), str(exc))
    terminal = _terminal_for(exc)
    # The giver terminal also carries who the path went to and at which version
    # as values the agent can report (the detail says both in prose). Only
    # through its own row: without one it fails closed like any unknown type.
    extra: dict | None = None
    if isinstance(exc, GiverFenced) and terminal is not _UNRECOGNIZED:
        extra = _giver_fields(exc)
    elif isinstance(exc, OtherHolder) and terminal is not _UNRECOGNIZED:
        extra = _other_holder_fields(exc)
    elif type(exc) in (CasRetriesExhausted, CommitPreempted):
        # The two commit terminals add the refusal's lost token beside their
        # unchanged recover verb. Diagnostic only: it changes no recovery.
        extra = _generation_pair_fields(exc)
    elif type(exc) is CommitEpochRefused:
        extra = _epoch_fields(exc)
    return _result(terminal, str(exc), extra)


def handoff_deny_result(exc: BaseException, verb: str) -> CallToolResult:
    """:func:`deny_result` for the four handoff tools, except that an
    unconfirmed ``verb`` answers ``check_handoff`` with that verb's next step
    rather than ``read_then_retry`` (exact type, like ``_TERMINALS``)."""
    if type(exc) is CommitUnconfirmed:
        terminal = _Terminal(
            CommitUnconfirmed.reason,
            HANDOFF_UNCONFIRMED_RECOVER,
            False,
            HANDOFF_UNCONFIRMED_NEXT_STEPS[verb],
        )
        return _result(terminal, str(exc))
    return deny_result(exc)


# --- swg_write's own rows -----------------------------------------------------
#
# A write differs from the tools that share the table above: it may leave a
# grant standing or its bytes on disk, and only it meets the refuse-mode
# answers. Its rows keep every detail verbatim, and their words name the tool
# for each library method a detail names, never the method.

# Each swg_write row here after which a write grant may still stand closes with
# this, except the row for a coordinator that is gone: a release reaches only
# one that was slow, so that row asks for it there, and says that otherwise the
# grant stands until the coordinator takes it back.
# The caller-principal refusals keep the answers every tool gives.
# It is safe on each row that carries it: a release of a path with no recorded
# grant sends nothing (measured).
WRITE_RELEASE_SENTENCE = (
    "If you stop here instead, call swg_release on the path first: it gives back any "
    "write grant this write may have left standing, which could otherwise keep another "
    "agent waiting."
)

# A refusal by this session's own earlier attempt, whose release did not land.
# write() starts no new attempt, so the same call gets the same answer. A
# reacquire, or a release of the path, sends that release again: each was
# measured clearing it on both coordinators. The row names the reacquire,
# which also returns the bytes to rebuild from; a stopping agent takes the
# release, which keeps its other holds.
WRITE_OWN_GRANT_RECOVER = "reacquire"
WRITE_OWN_GRANT_NEXT_STEP = (
    "Nothing was written: an earlier attempt of this server's own session still holds "
    "this path, because its release was not confirmed, and the coordinator refused this "
    "write because of it. No other agent holds the path, so do not wait for one, and do "
    "not send the same write again, which gets the same answer: call swg_reacquire on the "
    "path, which sends that release again, rebuild your content from the bytes it "
    "returns, and call swg_write once. " + WRITE_RELEASE_SENTENCE
)

# The coordinator answered the opted-in grant request with neither an admit nor
# a refusal. It is running, so no restart is named: the stop and its one retry
# are coordinator_failed's, and the request may have taken the grant.
WRITE_ANSWERED_UNUSABLE_NEXT_STEP = (
    "Nothing was written: the coordinator answered this write's grant request with "
    "neither an admit nor a refusal. It is running, so this server needs nothing done to "
    "it, but the request may have taken the write grant. Make the same swg_write once "
    "more after a few seconds. If it is answered the same way again, stop and report to "
    "your user or host that the coordinator answers grant requests with neither an admit "
    "nor a refusal; do not keep retrying. " + WRITE_RELEASE_SENTENCE
)

# The coordinator is gone. A commit that never left put its bytes on disk
# unrecorded, and its detail names the write that records them; a grant this
# run took stands until the coordinator takes it back. When it was only slow,
# no restart is reported, and only a release gives that grant back: last, as
# the write that records the bytes takes the grant again.
WRITE_GONE_NEXT_STEP = (
    COORDINATOR_GONE_NEXT_STEP + " If swg_status showed that the coordinator was only slow, "
    "call swg_release on this path last, before you report: this write may have taken its "
    "write grant, which no restart then gives back. If the detail says this write's bytes are on "
    "disk, then once the server is back call swg_reacquire on the path first and compare "
    "the bytes it returns with the ones this write sent. If they differ, another agent "
    "has written the path since: rebuild your change from the returned bytes and "
    "swg_write that. If they match, swg_write them, which records them. Never write "
    "your bytes again without that check: a restarted server has no record of what you "
    "read, so nothing else stops the write landing over another agent's commit. A "
    "write grant this server holds stays until the coordinator takes it back: "
    "swg_release cannot reach a coordinator that is gone, and a restarted server cannot "
    "release this one's grants."
)
# A restarted refuse-mode server meets those grants as another agent's: the
# Python coordinator sweeps a grant whose holder went quiet 10 minutes ago, and
# the Node one takes back a 30-minute-old grant when a write asks for it.
WRITE_GONE_REFUSE_NEXT_STEP = (
    WRITE_GONE_NEXT_STEP + " Because this server refuses to take a file another agent "
    "holds, the restarted server's writes to paths this one held can be refused "
    "other_holder until then: for about 10 minutes on this package's coordinator, and up "
    "to 30 minutes on the Claude Code plugin's."
)

# A commit that may have landed, its bytes on disk. A read refuses them until a
# write of the path is recorded, so the verb is the detail's: write again.
# ``retryable`` stays false, as on coordinator_failed, so a client that retries
# on that flag alone does not loop on a coordinator that keeps failing.
# swg_write_cas keeps read_then_retry: its unconfirmed bytes never reached disk.
WRITE_AGAIN_RECOVER = "write_again"
WRITE_AGAIN_NEXT_STEP = (
    "The write's bytes are on disk, but the coordinator may not have recorded them, and "
    "reading the path first does not help: a read refuses these bytes until a write of "
    "them is recorded. So call swg_write on the path once more, with the same content or "
    "a change built from it, which records it either way. If that write fails the same "
    "way, stop and report to your user or host that the coordinator is not confirming "
    "writes; do not keep retrying. " + WRITE_RELEASE_SENTENCE
)

# A stale write keeps the shared verb and flag: the same call is refused again,
# so the flag keeps its meaning. The words stop the two moves that defeat it.
WRITE_STALE_VIEW_NEXT_STEP = (
    "Nothing was written: the file changed since this server last read or wrote it, "
    "through another agent's commit or an edit made outside this server. To write it, "
    "call swg_reacquire on the path, rebuild your content from the bytes it returns, and "
    "swg_write that. Never send the content you just sent again: it was built on the old "
    "file and would overwrite the change. Do not re-read the file with your own file tools "
    "instead: only swg_reacquire's bytes are the version this server checks your next "
    "write against. " + WRITE_RELEASE_SENTENCE
)

# Another session's compare-and-swap commit of the file is recorded and its
# bytes have not replaced the file yet (#670, #248). Only write() raises it,
# in both modes, and the refusal took no grant, so no release sentence. A
# resend made once the bytes land is admitted and overwrites them as an
# ordinary last write, so the flag is false; the verb is the existing merge
# onto the compare-and-swap path, which also brings the agent under the
# per-session conflict bound. The words stand alone, since a text-only client
# sees only them and the detail: the read with no reacquire (the read row's
# reacquire is harmless here but drops every hold), the version only from a
# read that returned content (a version named anywhere else may be the
# unlanded one, and a compare-and-swap there races the peer's disk write),
# every other route forbidden (nothing refuses the agent's own tools, and the
# landing rename overwrites them), and the bound in words as the
# coordinator's COMMIT_LANDING_TTL_SEC, a test keeps the two in step. Past it
# the refused read may be another agent's open edit instead, and that read's own
# step hands back to this one, so this one asks who holds the file too, in the
# same words, before the plain write that records what is on disk. No number
# appears: one reads as a version.
COMMIT_LANDING_RECOVER = "read_then_merge"
COMMIT_LANDING_NEXT_STEP = (
    "Nothing was written and no write grant was taken: another session's compare-and-swap "
    "commit of this file is recorded, but its bytes have not reached disk yet, and a write "
    "made now would be overwritten when they land. Do not send this swg_write again as it "
    "is, and do not write the file with your own file tools, a shell or another server: "
    "nothing refuses those, and the landing commit overwrites them. Instead, wait about a "
    "second, then call swg_read on the path again; no swg_reacquire is needed. Until the "
    "commit lands, swg_read answers stale_view: wait about a second before each new "
    "swg_read. Once swg_read returns content, merge your change into that content, then "
    "call swg_write_cas with the version that same swg_read returned, never a version from "
    "anywhere else, such as swg_status or an earlier read. swg_write_cas drops every hold "
    "this session has, on every path, as swg_reacquire does. This refusal lasts until the "
    "commit lands, and never longer than about a minute: if swg_read still answers "
    "stale_view after about a minute of this, "
    + _WAIT_FOR_AN_OPEN_EDIT
    + "call swg_reacquire on the path, merge your change into the bytes it returns, and "
    "swg_write that once, which heals the file. The committing session can be this server's previous "
    "run, if this server restarted within the last minute: a restarted server is a new "
    "session, so its own earlier commit refuses it too, for at most about a minute."
)

# A write failure no row recognises (a 4xx, a degraded answer, an admit with a
# collision warning): nothing confirms what it did, and its grant may stand. A
# collision's detail sends a library caller to a new volume; the words forbid
# that route and name the tools that give the grant back.
WRITE_UNRECOGNIZED_NEXT_STEP = (
    "Stop: this write failed in a way this server has no recovery for, and nothing "
    "confirms what it did. Do not send it again, and do not write the path by any other "
    "route, through another server included. First call swg_release on the path, which "
    "gives back any write grant this write may have left standing; if it answers "
    "release_unconfirmed twice, call swg_reacquire on the path instead. Then report the "
    "detail to your user or host."
)

_WRITE_OWN_GRANT = _Terminal(
    CoordinatorFailed.reason, WRITE_OWN_GRANT_RECOVER, False, WRITE_OWN_GRANT_NEXT_STEP
)
_WRITE_COORDINATOR_FAILED = _Terminal(
    CoordinatorFailed.reason,
    COORDINATOR_FAILED_RECOVER,
    False,
    COORDINATOR_FAILED_NEXT_STEP + " " + WRITE_RELEASE_SENTENCE,
)
_WRITE_ANSWERED_UNUSABLE = _Terminal(
    CoordinatorUnreachable.reason, COORDINATOR_UNREACHABLE_RECOVER, False, WRITE_ANSWERED_UNUSABLE_NEXT_STEP
)
_WRITE_GONE = _Terminal(
    CoordinatorUnreachable.reason, COORDINATOR_UNREACHABLE_RECOVER, False, WRITE_GONE_NEXT_STEP
)
_WRITE_GONE_REFUSE = _Terminal(
    CoordinatorUnreachable.reason, COORDINATOR_UNREACHABLE_RECOVER, False, WRITE_GONE_REFUSE_NEXT_STEP
)
# By exact type, like ``_TERMINALS``.
_WRITE_TERMINALS: dict[type, _Terminal] = {
    CommitUnconfirmed: _Terminal(CommitUnconfirmed.reason, WRITE_AGAIN_RECOVER, False, WRITE_AGAIN_NEXT_STEP),
    StaleView: _Terminal(StaleView.reason, "reacquire", True, WRITE_STALE_VIEW_NEXT_STEP),
    # A StaleView subclass: by exact type it needs its own row, and without
    # one it fails closed rather than inheriting the retryable reacquire.
    CommitLanding: _Terminal(CommitLanding.reason, COMMIT_LANDING_RECOVER, False, COMMIT_LANDING_NEXT_STEP),
}
_WRITE_UNRECOGNIZED = _Terminal(
    _UNRECOGNIZED.reason, _UNRECOGNIZED.recover, False, WRITE_UNRECOGNIZED_NEXT_STEP
)


def write_deny_result(exc: BaseException, on_held: OnHeld) -> CallToolResult:
    """:func:`deny_result` for ``swg_write``: its own row where one differs,
    else the shared row, with the write's own next step for the generic
    ``internal_error``. ``on_held`` is the server's mode, ``"refuse"`` or
    ``"displace"``; only the row for a coordinator that is gone reads it."""
    terminal = _write_terminal(exc, on_held)
    if terminal is not None:
        return _result(terminal, str(exc))
    result = deny_result(exc)
    shared = result.structuredContent
    if isinstance(shared, dict) and shared.get("reason") == _UNRECOGNIZED.reason:
        return _result(_WRITE_UNRECOGNIZED, str(exc))
    return result


def _write_terminal(exc: BaseException, on_held: OnHeld) -> _Terminal | None:
    """swg_write's own row for ``exc``, or ``None`` where the shared row
    answers. Exact type, like ``_TERMINALS``; between two rows of one type the
    attribute that only write() sets decides, never the message."""
    if type(exc) is CoordinatorFailed:
        return _WRITE_OWN_GRANT if exc.needs_reacquire is True else _WRITE_COORDINATOR_FAILED
    if type(exc) is CoordinatorUnreachable:
        if exc.answered is True:
            return _WRITE_ANSWERED_UNUSABLE
        return _WRITE_GONE_REFUSE if on_held == "refuse" else _WRITE_GONE
    return _WRITE_TERMINALS.get(type(exc))


# --- swg_write_cas's own row --------------------------------------------------
#
# A compare-and-swap whose commit was not confirmed never put its bytes on
# disk. It may be recorded, and then every other session's plain write of the
# file is refused commit_landing for up to the bound while this session's own
# is admitted at once (#670); or it may never have reached the coordinator,
# where a peer may have committed since and nothing refuses a plain write over
# that commit. The verb and flag stay the shared row's. The words give the
# committer's branch by what a re-read shows: a refused read, or exactly the
# bytes the change was based on, means writing the sent bytes with swg_write
# from this server; any other bytes are a peer's commit to merge into.
WRITE_CAS_UNCONFIRMED_NEXT_STEP = (
    "This compare-and-swap may have been recorded without its bytes reaching disk, or may "
    "never have reached the coordinator, and this answer cannot tell which. Do not send the "
    "same swg_write_cas again. Call swg_read on the path. If it returns any content other "
    "than exactly the content your change was based on, someone else committed: merge your "
    "change into that content and call swg_write_cas with the version that swg_read "
    "returned. If it answers stale_view, or returns exactly the content your change was "
    "based on, and swg_status reports guards_commit_landing true, call swg_write on the path "
    "now with the content you sent, from this same server: your own write is not held back "
    "by your commit, and it puts your change on disk. If that swg_write answers "
    "commit_landing, another session's commit is the one still reaching disk: follow that "
    "answer's next_step instead and do not come back to this one. If guards_commit_landing "
    "is not true, wait about a second and swg_read again, for up to about a minute, before "
    "you write. Do not write the file with your own file tools, a shell or another server: "
    "nothing stops those writes landing over another session's commit."
)
_WRITE_CAS_UNCONFIRMED = _Terminal(
    CommitUnconfirmed.reason,
    _TERMINALS[CommitUnconfirmed].recover,
    _TERMINALS[CommitUnconfirmed].retryable,
    WRITE_CAS_UNCONFIRMED_NEXT_STEP,
)


# A disk error on a compare-and-swap leaves the same doubt as a lost answer: a
# failed read comes before the commit is sent, while a failed write follows a
# recorded commit, so the same recovery serves both. The attempt it starts has
# given every hold back by then either way.
WRITE_CAS_IO_ERROR_NEXT_STEP = (
    "The disk refused part of this call (the detail names the error), and every hold this session "
    "had is dropped. Where the steps below say to swg_write the content you sent, first call "
    "swg_reacquire on the path: if it returns anything but the content your change was based on, "
    "merge your change into that and swg_write it instead. "
    + WRITE_CAS_UNCONFIRMED_NEXT_STEP
    + " If the disk refuses one of these calls too, stop, and report the detail to your user or host."
)

# --- the other tools' disk errors ----------------------------------------------
#
# What each tool did before the disk refused it differs, so each has its own
# words. An unreadable file has no bytes a write could be checked against, and
# a write by rename still replaces it, so a failed read and a failed reacquire
# both forbid the write.
READ_IO_ERROR_NEXT_STEP = (
    "Nothing was read: the disk refused it (the detail names the error). Do not write the path by "
    "any route: you have not seen what it holds, and nothing may refuse that write. Report the "
    "detail to your user or host, and swg_read the path again once they have fixed it."
)
GATE_IO_ERROR_NEXT_STEP = (
    "Do not take the external action: the file could not be read (the detail names the error), so "
    "nothing confirms what you decided from. Report the detail to your user or host. Once they "
    "have fixed it, call swg_gate again before you act."
)
WRITE_IO_ERROR_NEXT_STEP = (
    "The file was not changed: the disk refused this write (the detail names the error). Do not "
    "write the path by any other route. Report the detail to your user or host. Once they have "
    "fixed it, swg_read the path, build your content from what it returns, and swg_write that. If "
    "you were creating the file and swg_read answers file_not_found, send the same swg_write again."
)
REACQUIRE_IO_ERROR_NEXT_STEP = (
    "The file could not be read (the detail names the error), and every hold this session had is "
    "dropped. Do not write the path by any route until a swg_reacquire of it succeeds, or answers "
    "file_not_found because they removed the file: nothing may refuse that write, and it can erase "
    "another agent's change. Report the detail to your user or host, and call swg_reacquire again "
    "once they have fixed it."
)

# A swg_read that returned no content. Its shared row says to reacquire, which
# drops every hold and, while a peer's commit is still landing, hands back the
# old bytes; reading again clears that case and costs nothing. An agent that
# only reads must not end another agent's edit, so the holder comes before the
# write.
READ_STALE_VIEW_NEXT_STEP = (
    "No content was returned: the bytes on disk are not the content recorded for this path. Do not "
    "write the path yet, and do not call swg_reacquire yet, which drops every hold this session "
    "has. Wait about a second and swg_read again, for up to about a minute. If it is still refused "
    "then, "
    + _WAIT_FOR_AN_OPEN_EDIT
    + "call swg_reacquire, swg_write what it returns, or your change merged into it, and swg_read "
    "again. If the next_step that sent you here names stale_view or swg_status, follow that one "
    "instead."
)


# An agent that began an effect key and then met a refused gate has recorded an
# effect it did not send. Left open, the key stays unknown for every later
# session; fired after its settle, the effect can happen twice. Both of the
# gate's steps end with these words.
_SETTLE_AN_UNFIRED_KEY = (
    " If you began an effect key for this action, its begin answered durable=true and you have not "
    "fired it, then, unless another caller of this server may hold it, settle it rejected when you "
    "stop, decide not to act, or would now send another payload. Never fire under it once settled: "
    "to act after all, begin its next retry key once that settle answers state=rejected."
)
# A swg_gate that refused. The shared row says to reacquire, which ends the
# reads of the other files this session decided from, for every caller of the
# server: two files recovered one at a time never both proceed, and two callers
# that each reacquire first refuse each other for ever. A read alone
# clears that case; after a peer's commit it gives a null generation, which one
# reacquire clears. A swg_write_cas ends those reads as a reacquire does, so an
# agent that records its decision before it gates is refused every round unless
# it reads again. The words must not name the read's own refusal or the
# status tool: the read's step hands control back to a sender that does.
GATE_STALE_VIEW_NEXT_STEP = (
    "Do not take the external action, and do not start with swg_reacquire, whatever recover and "
    "the detail say. First swg_read every file you decided from, not only this one. If a read is "
    "refused, follow its next_step; if it has none (file_not_found: no file is at that path), do "
    "not take the action, and report it. Only if a read returned owner_generation=null, call "
    "swg_reacquire once, on one of the files. After any swg_reacquire or swg_write_cas, swg_read "
    "every file again before you gate: either ends the earlier reads of the other files, for "
    "every caller of this server, so never recover the files one at a time. Then decide again "
    "from those bytes. If you still want to act, call swg_gate for each file with the version and "
    "owner_generation its last read returned, and act only when every one answers proceed. If "
    "swg_gate refuses a fourth round with this step too, stop: do not take the action, and report "
    "to your user or host which files keep being refused." + _SETTLE_AN_UNFIRED_KEY
)


def read_deny_result(exc: BaseException) -> CallToolResult:
    """:func:`deny_result` for ``swg_read``, except a stale view (exact type,
    like ``_TERMINALS``), which gets the read's own next step."""
    if type(exc) is StaleView:
        return _result(replace(_TERMINALS[StaleView], next_step=READ_STALE_VIEW_NEXT_STEP), str(exc))
    return deny_result(exc)


# A swg_gate hold on a file whose content the coordinator does not record. The
# shared row's reacquire leaves it held, and so does every new read: the read
# before the gate records content when it can, so here only a write does. The
# holder comes first because an edit begun and never committed is one way to
# such a file, and a write takes the file from it. The hold is asked again
# after the wait, not the holder: a session keeps its hold after its commit.
# The bytes are checked before the write because an outside change to such a
# file was reported by nothing. When the step above came for another file in the
# same round, this one goes first: that one opens with "do not start with
# swg_reacquire", which this one needs, and both end by reading every file.
# A read of another file that stays refused is cleared here, by name: that
# read's own step yields to any step that names swg_status, as this one does.
# So this one asks who holds that file too.
GATE_CONTENT_NOT_RECORDED_NEXT_STEP = (
    "Do not take the external action: the coordinator records no content for this file, so nothing "
    "confirms it is unchanged. Reading it again, or swg_reacquire alone, does not change that; one "
    "swg_write does. If swg_gate refused other files too, follow this step before theirs: it ends "
    "by reading every file again. First call swg_status. If it shows the file, in any spelling that "
    "opens it or under the path a link leads to, held_by another_agent, an edit of it is open and its commit "
    "records the content: do not write the file, which would take it from that edit. Wait about a "
    "minute, swg_reacquire the path and go on from the swg_read below; if this hold comes back, "
    "start again from the swg_status, and after 30 minutes of that stop and report it. If held is "
    "null, swg_status cannot tell who holds the file: treat it as held. If no other agent holds "
    "the file, go on now. "
    "Call swg_reacquire on the path and check that what it returns is what the file should hold. "
    "If it is not, if you cannot tell, if you may not write the file, or if you cannot send its "
    "whole content back unchanged, stop and report it to your user or host. Otherwise swg_write "
    "exactly what it returned, once, and swg_release the path. Then swg_read every file you "
    "decided from, decide again, and call swg_gate on each with the values that read returned; act "
    "only when every one answers proceed. If the read of this file is still refused after about a "
    "minute, start again from the swg_status. If the read of another file is, look that file up "
    "in swg_status the same way. While another agent holds it, or held is null, do not write it: "
    "wait about a minute and read it again, and after 30 minutes of that stop and report it. Once "
    "no other agent holds it, swg_reacquire that file, swg_write what it returns, or your change "
    "merged into it, and swg_read every file again. "
    "If a read is refused with no next_step (file_not_found: no file is at that path), do not take "
    "the action, and report it." + _SETTLE_AN_UNFIRED_KEY
)


def gate_deny_result(exc: BaseException) -> CallToolResult:
    """:func:`deny_result` for ``swg_gate``, except a stale view (exact type,
    like ``_TERMINALS``), which gets one of the gate's own two steps. A hold on
    a file with no recorded content gets the step that records it, and is not
    retryable: the same call answers the same. Every other hold gets the step
    that reads every input again."""
    if type(exc) is not StaleView:
        return deny_result(exc)
    row = _TERMINALS[StaleView]
    if exc.hold_cause == HOLD_CONTENT_CLAIM_ABSENT:
        return _result(replace(row, retryable=False, next_step=GATE_CONTENT_NOT_RECORDED_NEXT_STEP), str(exc))
    return _result(replace(row, next_step=GATE_STALE_VIEW_NEXT_STEP), str(exc))


def write_cas_deny_result(exc: BaseException) -> CallToolResult:
    """:func:`deny_result` for ``swg_write_cas``, except that an unconfirmed
    commit (exact type, like ``_TERMINALS``) adds the committer's next step."""
    if type(exc) is CommitUnconfirmed:
        return _result(_WRITE_CAS_UNCONFIRMED, str(exc))
    return deny_result(exc)


# --- swg_release's own rows ---------------------------------------------------
#
# A release the coordinator did not confirm: no usable answer, its failure
# envelope, an HTTP 5xx or 4xx, a watchdog-degraded answer, an answer that
# reports the grant still held, or a redirect this client refuses to follow.
# The volume keeps the path recorded in each case, so a repeat sends the
# release again, and a release of a grant already given back changes nothing:
# the flag is true and the verb is the repeat. A coordinator that keeps failing
# answers every repeat the same, so the words bound the repeats and say what
# to report, never a restart: the coordinator answered, or may answer the next.
RELEASE_UNCONFIRMED_REASON = "release_unconfirmed"
RELEASE_AGAIN_RECOVER = "release_again"
RELEASE_UNCONFIRMED_NEXT_STEP = (
    "The coordinator did not confirm this release, so this session's write grant on the "
    "path may still stand; this session's other holds are as they were. Calling "
    "swg_release on the path again is safe: it sends the release again, and a release of a "
    "grant already given back changes nothing. Try it at most twice more. If it still is "
    "not confirmed, stop and report to your user or host that this session's write grant "
    "on the path may still stand, which can keep other agents that write the path waiting. "
    "swg_reacquire on the path is the step that drops every hold this session has, this "
    "one included."
)
_RELEASE_UNCONFIRMED = _Terminal(
    RELEASE_UNCONFIRMED_REASON, RELEASE_AGAIN_RECOVER, True, RELEASE_UNCONFIRMED_NEXT_STEP
)
# By exact type, like ``_TERMINALS``: the plain ``CoherenceError`` is a 4xx, a
# degraded answer or a grant reported still held, and a subclass with a meaning
# of its own must not inherit the repeat.
_RELEASE_UNCONFIRMED_TYPES: frozenset[type] = frozenset(
    {CoordinatorUnreachable, CoordinatorFailed, CoherenceError, RedirectRefused}
)


def release_deny_result(exc: BaseException) -> CallToolResult:
    """``swg_release``'s answer to a release that raised: the
    ``release_unconfirmed`` row for each exact type a release the coordinator
    did not confirm raises, the shared rows for a caller-principal refusal,
    and ``internal_error`` for any other type."""
    if type(exc) in _RELEASE_UNCONFIRMED_TYPES:
        return _result(_RELEASE_UNCONFIRMED, str(exc))
    if type(exc) in (CallerPrincipalRefused, WorkspacePathRefused):
        return deny_result(exc)
    return _result(_UNRECOGNIZED, str(exc))


def handoff_verb_refusal_result(reason: object, detail: str, extra: dict) -> CallToolResult:
    """A refused accept, decline or withdraw: ``reason`` mapped through
    :data:`HANDOFF_REFUSALS` by exact membership in the three verb refusals,
    and anything else failing closed as ``internal_error``. ``extra`` carries
    the result's own fields (path, ok, status, counterparty); a ``reason`` in
    it is dropped, so an unvetted string cannot reach the top level."""
    terminal = _refusal_terminal(reason, _HANDOFF_VERB_REFUSALS)
    return _result(terminal, detail, {k: v for k, v in extra.items() if k != "reason"})


def _refusal_terminal(reason: object, vocabulary: frozenset[str]) -> _Terminal:
    """``reason``'s row when it is one of ``vocabulary``, the refusals the
    calling tool can answer; anything else, a vocabulary reason with no row
    included, fails closed."""
    if isinstance(reason, str) and reason in vocabulary:
        return HANDOFF_REFUSALS.get(reason, _UNRECOGNIZED)
    return _UNRECOGNIZED


def handoff_transfer_refusal_result(grants: list[dict], detail: str) -> CallToolResult:
    """A transfer with at least one refused grant. Each refused grant keeps
    every field it was answered with and adds its row's ``recover``,
    ``retryable`` and ``next_step``; the top level speaks for the most
    restrictive refused grant (:data:`_RECOVER_RANK`), and when any grant
    transferred its next step opens by saying never to send those again. The
    other refused reasons' next steps follow as text items, labelled by
    reason when more than one reason was refused."""
    rows = [
        None if grant.get("transferred")
        else _refusal_terminal(grant.get("reason"), HANDOFF_TRANSFER_REFUSAL_REASONS)
        for grant in grants
    ]
    entries = [grant if row is None else _with_row(grant, row) for grant, row in zip(grants, rows)]
    refused = [row for row in rows if row is not None]
    chosen = min(refused, key=_rank)
    lead = HANDOFF_PARTIAL_TRANSFER_LEAD if len(refused) < len(grants) else None
    next_step = " ".join(step for step in (lead, chosen.next_step) if step) or None
    result = _result(
        _Terminal(chosen.reason, chosen.recover, False, next_step), detail,
        {"ok": False, "grants": entries},
    )
    distinct = sorted({row.reason: row for row in refused}.values(), key=_rank)
    for row in distinct:
        if row is not chosen and row.next_step is not None:
            text = f"[{row.reason}] {row.next_step}" if len(distinct) > 1 else row.next_step
            result.content.append(TextContent(type="text", text=text))
    return result


def _rank(row: _Terminal) -> int:
    """A row's place in :data:`_RECOVER_RANK`; a verb with no place ranks with
    the stops, the most restrictive."""
    return _RECOVER_RANK.get(row.recover, 0)


def _with_row(grant: dict, row: _Terminal) -> dict:
    entry = {**grant, "recover": row.recover, "retryable": row.retryable}
    if row.next_step is not None:
        entry["next_step"] = row.next_step
    return entry


def _giver_fields(exc: GiverFenced) -> dict:
    """The successor (the wire string a client raises with) and the version
    at transfer, each ``None`` when the refusal did not carry it typed."""
    successor = exc.successor if isinstance(exc.successor, str) else None
    version = exc.version_at_transfer
    if isinstance(version, bool) or not isinstance(version, int):
        version = None
    return {"successor": successor, "version_at_transfer": version}


def _other_holder_fields(exc: OtherHolder) -> dict:
    """The holder as the wire string a client raises with, ``None`` otherwise: an
    in-process refusal carries a ``UUID``, which ``json.dumps`` refuses."""
    holder = exc.holder_agent_id
    return {"holder_agent_id": holder if isinstance(holder, str) else None}


def coordinator_unavailable_result(detail: str) -> CallToolResult:
    """Type B (synthesized): no adapter raised, because the volume is
    unattached. Fail closed — the write is NOT version-committed. A coordinator
    that fails an attached strict volume arrives typed instead, as
    ``CoordinatorUnreachable`` through its own row."""
    return _result(
        _Terminal(COORDINATOR_UNAVAILABLE_REASON, "retry_later", False),
        detail,
    )


def cas_exhausted_result(detail: str) -> CallToolResult:
    """Synthesized: the per-session conflict counter bounded a COOPERATING agent
    (too many consecutive version_mismatch conflicts on one path). ``retryable``
    is false so a cooperating agent stops. The no-livelock bound is scoped to
    cooperating agents — a fresh session or one that ignores ``retryable:false``
    resets it."""
    return _result(_TERMINALS[CasRetriesExhausted], detail)


# --- the effect tools' rows -----------------------------------------------------
#
# swg_effect_begin and swg_effect_settle get a refused begin or settle back as a
# value, mapped here by its exact reason. Every effect reason has its own row,
# so none reaches the agent as internal_error, the shape of a coordinator bug.
# Two of the rows arrive as raises instead: a registry that keeps no effect
# records, and an input outside its bounds. No refusal is retryable: the same
# call gets the same answer. A refusal never says to begin under a new key to
# get past it, except a key whose record says its effect did not happen.

EFFECT_RECONCILE_RECOVER = "reconcile"
EFFECT_OUTCOME_UNKNOWN_NEXT_STEP = (
    "Do not fire the effect, do not begin this key again until you are told that it is settled, "
    "and do not change the key: an earlier begin of this key may have fired, and its outcome is "
    "unknown until the key is settled. That "
    "you have not fired it does not show that nobody has: another caller of this server, or "
    "another attempt of this session, may hold the key and be firing it now. Find out from the "
    "outside system whether that effect happened. A lookup that finds nothing is no proof unless it "
    "shows every write that system has applied: with a search or a list that can lag behind, you "
    "cannot tell. A write it has only accepted or queued may still happen or fail, so record neither "
    "outcome until that system shows which, and report the key if it does not. When another caller "
    "of this server may hold the key, do not settle it, although this server would accept that "
    "settle: report the key instead. Otherwise record what you found with swg_effect_settle: confirmed if it happened, "
    "rejected only if it did not happen and cannot still happen, with the text that showed it. "
    "Only once that settle answers state=rejected, if the step should still happen, begin it "
    "under its next retry key: the effect's first key plus /2 for the first retry, then /3 (if "
    "that key is over 255 bytes, or is refused effect_input_invalid with input=key, report it and "
    "never shorten it). That "
    "settle is refused with effect_not_owner when another session began the key, which may be "
    "firing it now, and with effect_reconciler_only when the coordinator names a reconciler; "
    "then, or if you cannot tell whether it happened or may still happen, stop and report the key "
    "to your user or host, say whether you fired it, and do not fire the effect under this key or "
    "any other."
)
EFFECT_DONE_RECOVER = "effect_done"
EFFECT_ALREADY_CONFIRMED_NEXT_STEP = (
    "Do not fire the effect: the effect this key names already happened, and its record says "
    "so (state confirmed). Treat that step as done."
)
EFFECT_NEW_KEY_RECOVER = "new_key"
EFFECT_KEY_REJECTED_NEXT_STEP = (
    "Do not fire the effect under this key: its record says that effect did not happen (state "
    "rejected), and the key stays spent. If you fired it and have not found, or been told by your "
    "user or host, that it did not happen and cannot still happen (a timeout is not proof), that "
    "record may be wrong: do not fire it again under any key, and report the key to your user or "
    "host. Otherwise, if the step should still happen, begin it under a new key, its next retry "
    "key: the effect's first key plus /2 for the first retry, then /3, as in "
    "billing/invoice-0042/charge/2. If that key is over 255 bytes, or its begin is refused "
    "effect_input_invalid with input=key, do not shorten it, whatever that refusal says: report the "
    "key to your user or host. Never make up a key or count your own calls, so that two agents "
    "retrying one step reach one key. If that begin is refused in any other way, follow that "
    "refusal: only another effect_key_rejected, or that refusal's own step, moves the retry to the "
    "next number."
)
EFFECT_CHECK_KEY_RECOVER = "check_key"
EFFECT_PAYLOAD_MISMATCH_NEXT_STEP = (
    "Do not fire the effect: this key is already settled, with the state this answer carries, and "
    "was begun with another payload, for another effect or for this one in other words. Other "
    "words alone do not make it another effect. If the state is rejected, and you have the exact "
    "payload the key was begun with, for this same effect and this same date or release, begin "
    "this key again with that payload, once, and follow that answer unless it is this one again. "
    "That resend only finds the key's record: under a retry key pass the payload you decide on "
    "now, from inputs you have just read. Otherwise, if what you were about to fire repeats the "
    "step the key was begun for, it must not fire under any key: with state confirmed that step "
    "is done, and with state rejected stop and report the key to your user or host. Report it too "
    "if you cannot tell whether it repeats that step: two effects given one key by mistake answer "
    "the same, and a retry key begun for one of them is then lost to the other. Only once they "
    "say that the rejected record is of this same effect, and that it did not happen and cannot "
    "still happen, begin it under its next retry key: the effect's first key plus /2 for the "
    "first retry, then /3 (if that key is over 255 bytes, or is refused effect_input_invalid with "
    "input=key, report it and never shorten it). Only an effect that is not a repeat of that step "
    "takes a new key."
)
EFFECT_REREAD_RECOVER = "reread_and_decide"
EFFECT_BASIS_STALE_NEXT_STEP = (
    "Do not fire the effect: nothing was recorded, and the key is still unused. Each input "
    "stale_members lists has moved since your decision read it, or was passed with "
    "owner_generation null or left out, or without the registration its read returned, so nothing "
    "confirms that you read the version it names. swg_read each of those paths. If one returns "
    "owner_generation=null, call swg_reacquire on it (one call is enough for every path, and it "
    "drops every hold this session has), then swg_read every input of the basis. If a read is "
    "refused, follow its next_step, then swg_read every input again. Decide again from what those "
    "reads return, and begin again with the same key, passing each input, its registration "
    "included, exactly as its own last read returned it: do not leave one out unless your user or "
    "host says to, and do not take a number from an earlier read. If an owner_generation is still "
    "null, repeat from the swg_reacquire at most twice more. If it is null after that, or a read "
    "is refused with no next_step (file_not_found: no file is at that path) or refused again after "
    "you followed its next_step, stop: do not fire, and report the key and that path to your user "
    "or host. If a begin of this key is refused with this step a fourth time, stop too: do not "
    "fire, and report the key and the inputs that keep moving."
)
# Settle is the only effect call that answers effect_not_found, and an agent
# settles after it fired: a record lost since its begin (a durable=false record
# across a restart or crash, a store deleted or restored from an older copy)
# answers not-found for an effect that may have run, so the row never reads as
# a mistyped key alone.
EFFECT_NOT_FOUND_NEXT_STEP = (
    "Nothing changed: this coordinator has no record under this key. If it is not the exact "
    "key your swg_effect_begin of this effect admitted, settle again with that key. If it is, "
    "the record was lost (a begin that answered durable=false may not survive a restart or "
    "crash of the coordinator or of its store, and a store deleted or restored from an older "
    "copy has forgotten its keys), and "
    "the effect may already have fired: do not fire it again, do not begin this key again and "
    "do not begin it under a new key. Report the key, and what you know of its outcome, to "
    "your user or host. Only if that begin answered durable=false, and you found, or they told "
    "you, that the effect did not happen and cannot still happen, may you begin it again, from its "
    "first key, once they say that the store is fixed."
)
EFFECT_NOT_OWNER_NEXT_STEP = (
    "Nothing changed: only the session that began this key settles it, and this is another "
    "session. If the state this answer carries is confirmed or rejected, the key is settled "
    "already: if that is not the outcome you sent, do not fire its effect, and report the key and "
    "both outcomes to your user or host. If the state is unknown, do not settle the key from "
    "here, and do not fire its effect, under this key or any other, until you are told that it is "
    "settled, and then only as a new begin of the key answers: report the key, whether you fired "
    "it and what you know of its outcome to your user or host. A restarted server is another "
    "session too: if this server began the key before it restarted, say so, and that only a "
    "reconciler they name can settle it then."
)
EFFECT_RECONCILER_ONLY_NEXT_STEP = (
    "Nothing changed: this coordinator names a reconciler, and only the reconciler settles keys, "
    "the ones this session began included. Do not fire the effect, under this key or any other, "
    "and do not begin the key again until you are told that it is settled, and then fire only as "
    "that begin answers; report the key, and what you know of its outcome, to your user or host "
    "so that the reconciler settles it."
)
EFFECT_CHECK_STATE_RECOVER = "check_state"
EFFECT_ALREADY_SETTLED_NEXT_STEP = (
    "Nothing changed: this key is already settled, with the state this answer carries, and a "
    "key is settled once. If that state is the outcome you meant to record, it is recorded. If "
    "it is not, do not settle again: report the key to your user or host."
)
EFFECT_FIX_INPUT_RECOVER = "fix_input"
# A key is named by its effect: a shortened one is another key, whose begin is
# admitted beside the first. An agent sent to a retry key by a refused gate may
# have read no other text that says so.
EFFECT_INPUT_INVALID_NEXT_STEP = (
    "Nothing was recorded: the input this answer names is outside its bounds. Fix that input "
    "and send the call again, except a key that is a retry key (/2, /3) or one you were given: "
    "do not change that key, do not fire, and report it to your user or host. Fire the effect "
    "only when a begin answers state unknown and durable=true and you have not fired it yet."
)
# A basis input swg_read returned at version 0. The bounds row says to fix the
# input, but no other version is true of it, and a begin without it is admitted
# as if nothing had been left out.
EFFECT_UNMANAGED_INPUT_NEXT_STEP = (
    "Do not fire the effect: nothing was recorded. If no swg_read returned this version 0, swg_read "
    "the path, decide again from what it returns, and begin again with that. An input that swg_read "
    "returned at version 0 is not managed, so the coordinator does not check it and no begin accepts "
    "it. Do not change its version, and do not leave it out on your own: report it to your user or "
    "host, and send the begin again without it only if they say so. An empty basis is refused, so if "
    "it is your only input, ask them which managed file to swg_read and pass instead."
)
# The settle's own words for the same row: the effect has fired by then, so the
# begin's closing rule does not fit it.
EFFECT_SETTLE_INPUT_INVALID_NEXT_STEP = (
    "This settle recorded nothing: the input this answer names is outside its bounds. Do not fire "
    "the effect again. Fix that input and send the settle again: settled_as is confirmed if the "
    "effect happened, or rejected only if it did not happen and cannot still happen, and key is "
    "the exact key your swg_effect_begin admitted. If you cannot tell whether it happened, do not "
    "settle it: report the key to your user or host."
)
_EFFECT_INPUT_INVALID_NEXT_STEPS = {
    "begin": EFFECT_INPUT_INVALID_NEXT_STEP,
    "settle": EFFECT_SETTLE_INPUT_INVALID_NEXT_STEP,
}
EFFECT_RECORD_UNSUPPORTED_NEXT_STEP = (
    "Nothing was recorded: this coordinator keeps no effect records, so it cannot record a key. "
    "Do not fire an effect you meant to record; report to your user or host that the "
    "coordinator does not serve the effect record."
)

#: One row per effect reason, keyed by it.
EFFECT_REFUSALS: dict[str, _Terminal] = {
    reason: _Terminal(reason, recover, False, next_step)
    for reason, recover, next_step in (
        (EFFECT_OUTCOME_UNKNOWN_REASON, EFFECT_RECONCILE_RECOVER, EFFECT_OUTCOME_UNKNOWN_NEXT_STEP),
        (EFFECT_ALREADY_CONFIRMED_REASON, EFFECT_DONE_RECOVER, EFFECT_ALREADY_CONFIRMED_NEXT_STEP),
        (EFFECT_KEY_REJECTED_REASON, EFFECT_NEW_KEY_RECOVER, EFFECT_KEY_REJECTED_NEXT_STEP),
        (EFFECT_PAYLOAD_MISMATCH_REASON, EFFECT_CHECK_KEY_RECOVER, EFFECT_PAYLOAD_MISMATCH_NEXT_STEP),
        (EFFECT_BASIS_STALE_REASON, EFFECT_REREAD_RECOVER, EFFECT_BASIS_STALE_NEXT_STEP),
        (EFFECT_NOT_FOUND_REASON, EFFECT_CHECK_KEY_RECOVER, EFFECT_NOT_FOUND_NEXT_STEP),
        (EFFECT_NOT_OWNER_REASON, GIVER_FENCED_RECOVER, EFFECT_NOT_OWNER_NEXT_STEP),
        (EFFECT_RECONCILER_ONLY_REASON, GIVER_FENCED_RECOVER, EFFECT_RECONCILER_ONLY_NEXT_STEP),
        (EFFECT_ALREADY_SETTLED_REASON, EFFECT_CHECK_STATE_RECOVER, EFFECT_ALREADY_SETTLED_NEXT_STEP),
        (EFFECT_INPUT_INVALID_REASON, EFFECT_FIX_INPUT_RECOVER, EFFECT_INPUT_INVALID_NEXT_STEP),
        (EFFECT_RECORD_UNSUPPORTED_REASON, GIVER_FENCED_RECOVER, EFFECT_RECORD_UNSUPPORTED_NEXT_STEP),
    )
}

# A begin or settle whose answer was lost may have landed. Sending the same
# call again is safe (a recorded key answers by its record, and a settled key
# refuses a second settle), so the row is retryable, and its verb sends the
# agent to a begin of the same key, whose answer is the key's record. That
# record is the key's, not this attempt's: an effect_outcome_unknown answer
# cannot tell this begin from an earlier one that fired, so the begin step
# hands the agent to that refusal's own row and never reads it as proof. A
# probe begin that is admitted is fired on only when it answers durable=true,
# and the step states that rule itself, so it holds whatever the begin's own
# texts say.
#
# After a lost settle the same begin is a probe. A settled state it carries may
# be another caller's, since every caller of one server shares its owner, so the
# settle step has the agent compare it with the outcome it sent. Only a rejected
# outcome is held back while another caller may hold the key: a confirmed one is
# true whoever holds it. A probe that is admitted (or refused stale, which only a
# key with no record can be) means the record was lost, and the step says not to
# fire.
#
# A second lost answer stops, as a coordinator fault does. The settle step also
# stops an agent whose earlier settle of the key was lost: settles that keep
# failing leave every probe at effect_outcome_unknown.
EFFECT_BEGIN_AGAIN_RECOVER = "begin_again"
EFFECT_UNCONFIRMED_NEXT_STEPS: dict[str, str] = {
    "begin": (
        "Do not fire the effect on this answer: the coordinator may have recorded the key, and "
        "this answer cannot tell. Call swg_effect_begin again with the same key, payload and "
        "basis. If that begin is admitted (an answer with durable and no reason), this "
        "coordinator held no record of the key. Fire the effect only if that answer says "
        "durable=true and you have not fired it yet; on durable=false do not fire: look for the "
        "effect at its target first, "
        "then settle or report the key as that answer says. If it is refused, follow that "
        "refusal's own next step, effect_outcome_unknown included: a refusal that carries the "
        "key's state answers from the key's record, which cannot tell this begin from an earlier "
        "begin of the same key that may have fired the effect. If that begin answers "
        "commit_unconfirmed again, do not fire and do not call it again: report the key to your "
        "user or host."
    ),
    "settle": (
        "Do not fire the effect again: the coordinator may have recorded this outcome, and this "
        "answer cannot tell. If an earlier settle of this key also answered commit_unconfirmed, "
        "stop here: do not begin or settle the key again, and report the key and the outcome you "
        "sent to your user or host. Call swg_effect_begin with the same key, payload and basis, and "
        "follow these rules over that answer's own next step or text. If it is refused with state "
        "confirmed or rejected, a settle landed: compare that state with the outcome you sent. If "
        "they match, your outcome is recorded: a confirmed step is done, and a rejected one, if it "
        "should still happen, is begun under its next retry key: the effect's first key plus /2 for "
        "the first retry, then /3 (if that key is over 255 bytes, or is refused "
        "effect_input_invalid with input=key, report it and never shorten it). If they differ, "
        "another caller of this server or a reconciler "
        "may have settled the key: do not settle again, do not fire under this key or any other, "
        "and report the key and both outcomes to your user or host. If it is refused "
        "effect_outcome_unknown, no settle has landed yet: settle the key again with the outcome "
        "you sent, but if that outcome is rejected and another caller of this server may hold the "
        "key, report the key instead. If that begin is admitted instead, or refused "
        "effect_basis_stale, the key's record was lost: whichever outcome you sent, do not fire it "
        "again, and do not begin the key again or under a new key. Settle an admitted key with the "
        "outcome you already know, and report the key to your user or host. If that begin answers "
        "commit_unconfirmed again, do not fire and do not call it again: report the key. One rule "
        "comes before these, for a rejected outcome you sent that is recorded, or whose key's record was "
        "lost, when the begin that admitted the key before your settle answered durable=false: "
        "begin no key, a retry key included, until your user or host says that the store is fixed, "
        "and then begin the effect's first key."
    ),
}


# A shared refusal that reaches an effect tool: its row says nothing of the
# effect, so the tool puts these words before the row's own step, or before one
# of the steps below where the row has none.
_EFFECT_SHARED_LEADS = {
    "begin": (
        "Do not fire the effect: this swg_effect_begin was not admitted. Do not change the key, and "
        "name it in any report."
    ),
    "settle": (
        "Do not fire the effect again, and do not take its outcome as recorded. Name the key and its "
        "outcome in any report."
    ),
}
_EFFECT_SHARED_STEPS = {
    ("begin", "retry_later"): (
        "This server has no coordinator attached: send the same begin again later, and report it to "
        "your user or host if that persists."
    ),
    ("begin", PRINCIPAL_UNSETTLED_RECOVER): (
        "Wait a few seconds, then send the same begin again; report it to your user or host if that "
        "persists."
    ),
    ("begin", PRINCIPAL_REFUSED_RECOVER): (
        "This server session can no longer record an effect: report it to your user or host, since "
        "only a new server session can." + _KEYS_A_RESTART_STRANDS
    ),
    ("begin", FIX_PATH_RECOVER): (
        "The detail names the basis path and says what is wrong with it: pass only paths that "
        "swg_read accepted, written as you gave them to it, and send the begin again."
    ),
    ("settle", "retry_later"): (
        "This server has no coordinator attached: send the same settle again later, and report it to "
        "your user or host if that persists."
    ),
    ("settle", PRINCIPAL_UNSETTLED_RECOVER): (
        "Wait a few seconds, then send the same settle again; report it to your user or host if that "
        "persists."
    ),
    ("settle", PRINCIPAL_REFUSED_RECOVER): (
        "This server session can no longer settle the key, and a new one cannot either, since only "
        "the session that began a key settles it: report it to your user or host." + _KEYS_A_RESTART_STRANDS
    ),
}


def _effect_shared_step(verb: str, recover: str, shared: str | None) -> str:
    """``verb``'s words for a shared refusal whose own step is ``shared``: the
    step an effect tool has for its verb goes before the shared one."""
    step = _EFFECT_SHARED_STEPS.get((verb, recover), shared)
    return _EFFECT_SHARED_LEADS[verb] if step is None else f"{_EFFECT_SHARED_LEADS[verb]} {step}"


EFFECT_BEGIN_INVALID_PATH_NEXT_STEP = _effect_shared_step("begin", FIX_PATH_RECOVER, None)


def _for_effect(shared: CallToolResult, verb: str, own_step: str | None = None) -> CallToolResult:
    """``shared`` with ``verb``'s words as its next step; its other fields stay.
    ``own_step`` replaces the row's step where that one does not fit an effect call."""
    fields = dict(shared.structuredContent)
    reason, recover, retryable, detail = (fields.pop(name) for name in ("reason", "recover", "retryable", "detail"))
    row_step = fields.pop("next_step", None)
    step = _effect_shared_step(verb, recover, own_step or row_step)
    return _result(_Terminal(reason, recover, retryable, step), detail, fields)


def effect_unavailable_result(detail: str, verb: str) -> CallToolResult:
    """:func:`coordinator_unavailable_result` for the two effect tools."""
    return _for_effect(coordinator_unavailable_result(detail), verb)


def effect_refusal_result(reason: object, detail: str, extra: dict) -> CallToolResult:
    """A refused begin or settle: ``reason`` mapped through
    :data:`EFFECT_REFUSALS` by exact membership, and anything else failing
    closed as ``internal_error``. ``extra`` carries the refusal's own fields
    (the key, the record's state, the stale members); a ``reason`` in it is
    dropped, so an unvetted string cannot reach the top level."""
    terminal = EFFECT_REFUSALS.get(reason, _UNRECOGNIZED) if isinstance(reason, str) else _UNRECOGNIZED
    return _result(terminal, detail, {k: v for k, v in extra.items() if k != "reason"})


def effect_unmanaged_input_result(detail: str) -> CallToolResult:
    """A begin whose basis names an input read at version 0: the row of an
    input outside its bounds, with the step that fits this one."""
    row = replace(EFFECT_REFUSALS[EffectInputInvalid.reason], next_step=EFFECT_UNMANAGED_INPUT_NEXT_STEP)
    return _result(row, detail, {"input": "basis"})


def effect_deny_result(exc: BaseException, verb: str) -> CallToolResult:
    """:func:`deny_result` for the two effect tools, except their own raises
    (exact type, like ``_TERMINALS``): an unconfirmed ``verb`` answers
    ``begin_again`` with that verb's next step, an input outside its bounds
    answers its effect row with that verb's step, and a registry that keeps no
    effect records answers its effect row. Any other refusal is the shared
    one, with the effect tool's words before its step."""
    if type(exc) is CommitUnconfirmed:
        terminal = _Terminal(
            CommitUnconfirmed.reason, EFFECT_BEGIN_AGAIN_RECOVER, True, EFFECT_UNCONFIRMED_NEXT_STEPS[verb]
        )
        return _result(terminal, str(exc))
    if type(exc) is EffectInputInvalid:
        row = replace(
            EFFECT_REFUSALS[EffectInputInvalid.reason], next_step=_EFFECT_INPUT_INVALID_NEXT_STEPS[verb]
        )
        return _result(row, str(exc), {"input": exc.input_name})
    if type(exc) is EffectRecordUnsupported:
        return _result(EFFECT_REFUSALS[EffectRecordUnsupported.reason], str(exc))
    if type(exc) is CoordinatorUnreachable and verb == "settle":
        return _for_effect(deny_result(exc), verb, COORDINATOR_GONE_FOR_SETTLE_NEXT_STEP)
    return _for_effect(deny_result(exc), verb)
