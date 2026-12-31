# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The ``stale-write-guard-fs`` MCP server: a stdio FastMCP binding over CoherentVolume.

**stdio invariant:** NEVER write to stdout — the MCP JSON-RPC stream owns fd 1.
All logging goes to stderr; the coordinator subprocess's stdout is redirected by
``connect_or_spawn``. **Serialization:** access to the single shared volume is
guarded by an ``asyncio.Lock`` and runs on the event-loop thread (no thread
offload), so FastMCP's coroutine dispatch cannot interleave two volume ops — the
volume's A5 thread-guard only sees *different threads*, not coroutine interleave,
so we serialize in code rather than rely on it.

Tool logic lives in sync ``_do_*`` helpers (real ``volume`` + ``config`` in,
``CallToolResult`` out); the async tool wrappers are thin (lock + delegate), so
the contract is testable against a real coordinator without a FastMCP client.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
from typing import Annotated, ClassVar

from mcp.server.fastmcp import Context, FastMCP
from mcp.types import CallToolResult, TextContent, ToolAnnotations
from pydantic import Field

from ccs.adapters.claude_code.lifecycle import stop_coordinator
from ccs.adapters.claude_code.state_dir import check_coherence_dir
from ccs.adapters.coherent_volume import (
    CoherentVolume,
    HandoffTransferResult,
    HandoffVerbResult,
)
from ccs.adapters.effect_gate import check_fence
from ccs.cli._coherence_client import err, escape_nonprintable
from ccs.coordinator.fold_merge import index_key_of
from ccs.coordinator.registry_protocol import decide_effect_begin
from ccs.core.basis import EffectBasisMember
from ccs.core.effect_wire import BeginOutcome
from ccs.core.exceptions import (
    HOLD_INPUT_VANISHED,
    BackendBindRefused,
    CasVersionConflict,
    CoherenceDirRefused,
    CoherenceError,
    EffectInputInvalid,
    HandoffPathsInvalid,
    PolicyFileRefused,
    RefuseModeUnsupported,
    WorkspacePathRefused,
)
from ccs.core.types import EFFECT_SETTLED_STATES, EffectBeginRefused, EffectSettleRefused
from ccs.mcp.deny import (
    EFFECT_BEGIN_INVALID_PATH_NEXT_STEP,
    GATE_IO_ERROR_NEXT_STEP,
    HANDOFF_LANDED_TRANSFER,
    REACQUIRE_IO_ERROR_NEXT_STEP,
    READ_IO_ERROR_NEXT_STEP,
    WRITE_CAS_IO_ERROR_NEXT_STEP,
    WRITE_IO_ERROR_NEXT_STEP,
    cas_exhausted_result,
    coordinator_unavailable_result,
    deny_result,
    effect_deny_result,
    effect_refusal_result,
    effect_unavailable_result,
    effect_unmanaged_input_result,
    gate_deny_result,
    handoff_deny_result,
    handoff_transfer_refusal_result,
    handoff_verb_refusal_result,
    read_deny_result,
    release_deny_result,
    write_cas_deny_result,
    write_deny_result,
)
from ccs.mcp.session import SessionConfig, build_volume
from ccs.mcp.status import (
    build_status,
    fold_profile_of,
    handoff_from_status,
    status_text,
)
from ccs.mcp.uri import UriValidationError, resolve_link_key, validate_uri

logger = logging.getLogger(__name__)

SERVER_NAME = "stale-write-guard-fs"

# The honesty ceiling: the server-level instructions, the
# per-tool descriptions, and the deny ``structuredContent`` together bound what
# may be claimed. Annotations are untrusted hints; this prose is not. Claude
# Code cuts server instructions at 4,096 characters, 2,048 before 2.1.296, so
# the rules against a lost update or a second firing come first and each
# verb only one tool returns is explained in that tool's description.
INSTRUCTIONS = """\
stale-write-guard-fs guards a SINGLE-HOST workspace against silent lost updates
by VERSION LINEAGE through a local coordinator, and fails closed; it does NOT
merge content.

1. swg_write is DENIED (reason=stale_view, recover=reacquire) if the file
changed since you read it, by a peer's commit or an out-of-band edit. Recover
with swg_reacquire, then write FROM the bytes it returns. Right
before you swg_write an existing file, swg_read (or swg_reacquire) it and build
from that: a change since an older read may be erased unwarned.
2. swg_write_cas answers a stale compare-and-set as a TYPED CONFLICT, never an
auto-merge: read, merge, retry.
3. Right before ANY irreversible external action you decided from a swg_read,
call swg_gate with the version and owner_generation that read returned. On a
deny do not take the action: re-read every input, then re-decide. Its verdict
holds only as of that call.

EFFECT RECORD: before an irreversible action that must not happen twice,
swg_effect_begin records it under a key naming it. Fire it only when a begin
succeeds with state=unknown and durable=true and you have not fired it yet or
since settled it; then settle it with swg_effect_settle. On durable=false, look
for the effect at its target before you settle. Every caller of this server
shares one owner for its effect keys: this server's session. Settle rejected
only when the action did not happen and cannot still happen: a timeout or
missing answer is not proof, and another caller of this server, or a call already sent, may
still make it happen. When another caller of this server may hold the key, or
you cannot tell, report the key instead of settling it. Never begin under a new
key to get past a refusal unless its next_step says so.

REFUSALS carry reason, recover, retryable and detail; a next_step, when there
is one, is the procedure: follow it. retryable=true means only that sending the
identical call again at once is safe; it is not the next step. retryable=false
means do not send it again unless next_step or verb says to.

WRITE HOLDS: swg_write takes a write grant on the path it writes and keeps it
after the write; swg_release(path) gives back that one path. swg_reacquire and
swg_write_cas, of any path, drop every hold this session has, and so does this
server's normal exit. Every caller of this server shares its holds. When you
finish writing a path, swg_release it: until you do, other opted-in agents that
write it wait, for up to 30 minutes. A hold is not a lock: any writer's grant is
a hold, but only opted-in writers honour a hold (a SWG_ON_HELD=refuse server on
a managed path); the Claude Code plugin's hooks, displace-mode servers and older
volumes take the file anyway, and the holder then sees stale_view.

HANDOFF: swg_transfer fences the giver and does not reserve the path; the
giver's writes of it are denied reason=handed_off: stop and report. The fence
covers this MCP session only: a write by any other route is not refused, so
write that path by no route.

VERBS: wait_then_reacquire, reacquire_and_reconcile, read_then_retry,
wait_or_escalate, check_handoff, stop, none and stop_and_report always carry a
next_step; each tool's description explains the verbs only it returns. Shared:
read_then_merge: swg_read, merge, then swg_write_cas at that read's version.
reacquire_and_reread: swg_reacquire, then swg_read for a fresh version.
wait_and_retry: wait a few seconds, then resend the same call.
retry_later: no coordinator is attached; try later, report it if it persists.
restart_session: report it; only a new server session regains coordination.
fix_path, check_path, use_text: fix the path; the file does not exist; it is
not UTF-8 text.

OUT OF GUARANTEE, NOT detected: writers on different hosts or a synced/network
mount, divergent history, semantic correctness, server-side auto-merge. TRUST
BOUNDARY: the server checks a write against its own last view of the file, not
that you derived it from those bytes; same-uid local processes can reach the
coordinator directly (single-uid).
"""

# Appended to every tool description so the honesty floor travels with each tool
# (a client that surfaces only descriptions still sees the scope).
_SCOPE_CLAUSE = (
    " SINGLE-HOST only. Out of guarantee and NOT detected in v1: writers on "
    "different hosts or across a synced/network mount, divergent-history "
    "reconciliation, semantic correctness, server-enforced auto-merge."
)

_READ_DESC = (
    "Read a workspace text file under coherence tracking. Returns {content, "
    "version, owner_generation}. The version is the comparand you pass to "
    "swg_write_cas; KEEP BOTH version and owner_generation and pass them to "
    "swg_gate before any irreversible external action you decide from this "
    "read (owner_generation=null means the coordinator did not confirm the grant "
    "for this read; swg_gate and swg_effect_begin refuse it and say how to recover). "
    "The result also carries registration, "
    "the record the version was read from, when the coordinator reports one; pass "
    "it in a swg_effect_begin basis. A "
    "sticky-INVALID view returns fresh bytes but stays INVALID — use "
    "swg_reacquire to recover before writing. If the bytes on disk are not the "
    "current version's content, the read is DENIED (reason=stale_view, no "
    "version) or has owner_generation=null. A denial while a peer's commit reaches "
    "disk clears on its own: wait about a second and swg_read again, for up to about a minute, with no "
    "swg_reacquire, whatever recover and detail say. If it "
    "stays denied past that, call swg_status. While it shows the file, in any "
    "spelling that opens it or under the path a link leads to, held_by another_agent, or held "
    "is null, do not write the file, which would take it from an edit that may "
    "be open: wait about a minute and swg_read again, and report it after 30 "
    "minutes. Otherwise the bytes on disk were never recorded (an out-of-band "
    "edit, a commit whose disk write failed, or a write whose commit did not "
    "reach the coordinator); reading again does not clear it: swg_reacquire, "
    "swg_write what it returns (or your merge of it), then swg_read. On "
    "this package's coordinator a swg_write made sooner, while a peer's commit is "
    "still reaching disk, is refused with commit_landing and writes nothing; "
    "without that guard, as on the Claude Code plugin's coordinator (swg_status "
    "reports guards_commit_landing), it can be overwritten by that commit when it "
    "lands. When the path has a handoff record "
    "the result also carries handoff: the record as it concerns this session "
    "(role giver, successor or bystander, the two session_agent_ids, "
    "version_at_transfer, hold_shape, status, live); handoff_unknown=true "
    "instead means the read was denied and the record could not be fetched. "
    "The record is best-effort, so a result with "
    "neither does not prove there is no record; swg_status lists every "
    "record." + _SCOPE_CLAUSE
)
_GATE_DESC = (
    "Verify a file is STILL unchanged and still under the same grant. Pass BOTH "
    "comparands from your earlier swg_read — expected_version AND "
    "expected_generation (its owner_generation); both are required. "
    "expected_generation=null is refused with reason=missing_comparand, "
    "recover=reread: if the swg_read you decided from returned a number as "
    "owner_generation, call swg_gate again with both. If it returned "
    "owner_generation=null, or you no longer have its values, swg_reacquire, then "
    "swg_read every file you decided from (a reacquire of one ends the grant on the "
    "others), re-decide from those bytes, and gate each file with both comparands "
    "its read returned. If owner_generation is still null after at most two more tries "
    "from the swg_reacquire, the coordinator cannot confirm the grant: do not take the "
    "action; report it. Call this "
    "immediately BEFORE any irreversible external action you decided from that "
    "read (sending a webhook, opening a PR, running a deploy, posting a "
    "message). Returns decision=proceed, or DENIES with reason=stale_view if the "
    "file moved OR the grant you read it under was reclaimed (the version alone "
    "cannot see a reclaim) OR a peer write-claim preempted your grant (which "
    "moves neither comparand — the gate re-checks that the grant still stands) "
    "OR either comparand is unconfirmed. hold_cause=content_claim_absent means the "
    "coordinator records no content for the file: only a commit records it now, so "
    "follow the deny's next_step. On a deny: do NOT "
    "take the action — follow its next_step. A swg_reacquire or "
    "swg_write_cas by any caller of this server makes swg_gate refuse every other file "
    "until it is read again. On any refusal of this tool: if you began an effect key for "
    "this action, its begin answered durable=true and you have not fired it, then, unless another "
    "caller of this server may hold it, settle it rejected when you stop, decide not to act, or "
    "would now send another payload. Never fire under it once settled: to act after all, begin its "
    "next retry key once that settle answers state=rejected. For any other stale_view that next_step "
    "is: swg_read every file you decided from, swg_reacquire once and read them all again only if a "
    "read returned owner_generation=null, re-decide, and gate each file again. A swg_reacquire does "
    "not clear the null of a file at version 0, which is not managed, nor of any file on a "
    "coordinator from before 0.17.0 or the Claude Code plugin's, which do not report what this tool "
    "needs." + _SCOPE_CLAUSE
)
_WRITE_DESC = (
    "Write a workspace text file (acquire -> write -> commit). In either mode the "
    "write takes a write grant on the path and keeps it after the write. When you "
    "finish writing a path, swg_release it: until you do, other opted-in agents that "
    "write it wait, for up to 30 minutes. On a refuse-mode server (SWG_ON_HELD=refuse) "
    "a success also carries opted_in: true when the write asked first, false when the "
    "path is not among the managed files, so the write took the file from any agent "
    "that held it. A refusal carries reason, recover and retryable; follow its "
    "next_step when it has one. DENIED with reason=stale_view if the file changed "
    "since you read it — a peer commit OR an out-of-band edit (another tool/editor): "
    "recover with swg_reacquire, then write FROM its bytes, never the content you "
    "just sent. That check knows only what this server last read or wrote, for all its "
    "callers together, so it misses another caller's change; swg_write_cas at your read's "
    "version, if above 0, catches it. Right before you swg_write an existing file, swg_read (or "
    "swg_reacquire) it and build from what that returns, never from an older read. The write "
    "can erase another writer's change unwarned when this server has not read or written the "
    "file since it started (your own file tools and a swg_read that answered file_not_found do "
    "not count), when the file is not managed (swg_status does not list it as enforced), or "
    "when it was deleted since the read. "
    "The other reasons: other_holder (refuse mode only), another agent "
    "holds the path and nothing was written (recover=wait_then_reacquire); "
    "commit_landing (in both modes, on this package's coordinator only), another "
    "session's compare-and-swap commit of the file has not reached disk yet and "
    "nothing was written (recover=read_then_merge: until that commit lands swg_read "
    "answers stale_view, so wait about a second and swg_read again, for up to about a "
    "minute, then merge into what it returns and swg_write_cas at the version that read "
    "returned); "
    "commit_preempted, a mid-write preempt (disk may hold un-versioned bytes; "
    "reacquire_and_reconcile); commit_unconfirmed, the bytes are on disk but may be "
    "unrecorded (recover=write_again); epoch_stale, epoch_required or cas_unissuable, "
    "the bytes are on disk but the coordinator refused to record them; "
    "link_out_of_managed (refuse mode only), the "
    "path goes through a link to a file outside the managed files; handed_off, this "
    "session handed the path off; coordinator_failed, the coordinator failed while "
    "answering (recover=reacquire when an earlier attempt of this session still "
    "holds the path); coordinator_unavailable, it gave no usable answer or is not "
    "attached; caller_principal_absent, caller_principal_foreign or "
    "caller_principal_claimed, this session's caller principal was refused "
    "(swg_status shows principal_claim); internal_error, a failure with no "
    "recovery; invalid_path or io_error, a bad path or a disk failure." + _SCOPE_CLAUSE
)
_REACQUIRE_DESC = (
    "Recover from a stale_view deny: re-mint identity and return the CURRENT "
    "bytes. You MUST write FROM these exact bytes — the server enforces version "
    "lineage, NOT that your content was derived from what you read. It is also the "
    "step a swg_write refusal names with recover=reacquire or wait_then_reacquire. "
    "The re-mint drops every hold this session has: the write grant on every path, "
    "not only this one, so other agents can then write those paths. It also makes "
    "swg_gate refuse every other file read before it, by any caller of this server, "
    "until that file is read again. To give back "
    "one path and keep the others, use swg_release." + _SCOPE_CLAUSE
)
_RELEASE_DESC = (
    "Give back this session's write grant on one path and keep every other hold. "
    "swg_write takes a write grant on the path it writes and keeps it after the "
    "write. When you finish writing a path, swg_release it: until you do, other "
    "opted-in agents that write it wait, for up to 30 minutes. Answers {ok, path, "
    "released}. released=true means this session gave a grant back; it does not "
    "mean the path is free (another agent may hold it), and this session keeps a "
    "read at the version it held, so its next swg_write of the path needs no "
    "swg_reacquire unless the file changed since. released=false means this "
    "session had no write grant recorded on the path and nothing was sent, as on "
    "a repeat. A release the coordinator did not confirm answers "
    "reason=release_unconfirmed, recover=release_again, retryable=true: calling "
    "swg_release again is safe, at most twice more; if it still is not confirmed, "
    "report that this session's write grant on the path may still stand "
    "(swg_reacquire drops every hold, this one included)." + _SCOPE_CLAUSE
)
_STATUS_DESC = (
    "Report coherence state: coordinator on|off|unknown (unknown is NOT off), "
    "per-path enforced|not_registered (with handoff: the path's handoff record "
    "-- giver, successor, version_at_transfer, hold_shape, status, live -- when "
    "it has one; per_path is null, not {}, when the coordinator's /status "
    "answer carries no list of tracked paths, as a degraded answer does when "
    "its registry was busy: retry shortly and do not treat it as nothing "
    "tracked; the text result then says per_path=unavailable. With "
    "coordinator=unknown, per_path is {} and says nothing about what is "
    "tracked), "
    "the write holder on each per_path entry someone holds for writing: "
    "holder_agent_id (the holder's attempt id, in the 32-hex spelling an "
    "other_holder refusal names; ids are per attempt, so it never equals "
    "session_agent_id) and held_by (this_attempt; earlier_attempt, an earlier "
    "attempt of this session whose grant still stands, which you release; or "
    "another_agent), neither key on an entry nobody holds, and this_attempt "
    "covering another caller sharing this server, since every caller of one "
    "server process is one agent to the coordinator; "
    "on_held (this server's mode: refuse when the operator set SWG_ON_HELD=refuse, "
    "else displace), held (the sorted paths this session holds for writing, "
    "either attempt; null when the coordinator cannot say who holds each path: "
    "null means cannot tell, never that nothing is held; the text result gives "
    "on_held, held, and a line per path held_by another_agent or earlier_attempt), "
    "is_attached/is_degraded/session_id, session_agent_id (this "
    "session's id as a handoff successor: the value another session passes to "
    "swg_transfer to hand this session a path; it does not change when this "
    "session reacquires, and it names this session as a successor only while "
    "principal_claim is bound), "
    "principal_claim (this session's caller-principal state: bound; unsupported "
    "= the coordinator issues none; unconfirmed = the last claim's answer was "
    "lost and the next call claims again by itself; refused = the session is "
    "bound under another nonce, so every later call that writes, gives "
    "back a hold, begins or settles is refused, with the typed "
    "caller_principal_* deny and recover=restart_session while the coordinator "
    "stays on (a refuse-mode swg_write can answer internal_error instead), and "
    "swg_read, swg_gate and swg_reacquire get that deny too when this session "
    "holds a principal; not_attempted = nothing claimed yet), "
    "caller_principal_absent_total and caller_principal_refused_total (the "
    "coordinator's counters; null, never 0, when it is unreachable or does not "
    "report them), registry_schema_version (the schema version of the "
    "coordinator's store, an integer; an older release refuses a store at a "
    "newer version; null when the coordinator is unreachable "
    "(coordinator=unknown) or its answer carries no such field, as a "
    "coordinator built before the field does; report it to the user rather "
    "than act on it), guards_commit_landing (true: on the paths it enforces, "
    "which per_path reports as enforced, the coordinator refuses a swg_write made "
    "while another session's compare-and-swap commit of the file has not reached "
    "disk, answering commit_landing; false: it lets that write "
    "through, as the Claude Code plugin's coordinator does, and the commit "
    "overwrites it when it lands; null: cannot tell, as when this server could "
    "not read the coordinator's status as it attached; never read null as false), "
    "and heterogeneous_scope_detectable=false (a multi-host or "
    "differently-scoped setup is NOT distinguishable in v1)." + _SCOPE_CLAUSE
)

_WRITE_CAS_DESC = (
    "Concurrent same-key write via compare-and-set. You read (swg_read returns the "
    "version comparand; swg_reacquire does NOT — it is for swg_write recovery), "
    "MERGE, then call swg_write_cas(path, expected_version, "
    "new_content). Stale-write-rejected: if a peer committed since your read, the "
    "CAS is a TYPED CONFLICT (reason=version_mismatch, current_version returned) "
    "— NOT an auto-merge; re-read at current_version, re-merge, and retry. On a file that is not managed "
    "(swg_status does not list it as enforced) an outside edit is not seen, and at version 0 nothing "
    "is checked: the call replaces whatever the file holds. A "
    "win on a path with a live handoff carries handoff: outcome=completed when "
    "this session is its successor, overtaken (with counterparty) otherwise. "
    "On version_mismatch, retryable=false means only not to resend that same call. Too many conflicts in "
    "a row on one path, other_holder included, answer cas_exhausted: stop then. That bounds "
    "only a COOPERATING agent (one session that stops); it is NOT livelock-proof against a "
    "fresh session or one that goes on. A call that reaches the coordinator drops "
    "every hold this session has: it starts a new attempt, which gives back the write grant swg_write took "
    "on every path, as swg_reacquire does, and swg_gate then refuses every other file read "
    "before it until that file is read again." + _SCOPE_CLAUSE
)

# Appended to each of the four handoff tools' descriptions: what a transfer
# does to the giver and what it does not do to anyone else.
_HANDOFF_CLAUSE = (
    " A transfer fences the giver and does not reserve the path: other sessions "
    "keep reading and writing it by the ordinary rules, and the handoff only "
    "labels what they do."
)

_TRANSFER_DESC = (
    "Hand this session's claim on one or more paths -- the write grant from "
    "swg_write, or the standing read from swg_read -- to another session, the "
    "successor. Name the successor by the session_agent_id that the "
    "successor's OWN swg_status reports. Answers one grant per path, in order: "
    "transferred=true with the record (giver, successor, version_at_transfer, "
    "hold_shape, status=pending), or transferred=false with a typed reason and "
    "nothing changed (handoff_not_held: this session holds no claim on the "
    "path; handoff_successor_unknown: the coordinator does not know that id; "
    "handoff_in_flight: another session's handoff of the path is live). The "
    "result is an error unless every grant transferred, and each refused grant "
    "carries recover and retryable=false and a fixed next_step: fix_successor "
    "for a successor id that names no other session, check_handoff for "
    "handoff_not_held (a transfer that already landed answers it too), "
    "stop_and_report otherwise; the top level speaks for the most restrictive "
    "refused grant. While a handoff is "
    "live this session's swg_write and swg_write_cas on its path are denied "
    "with reason=handed_off. The fence covers this MCP session only: a write "
    "you make through any other route (your own file tools, a shell) is "
    "another session's and is not refused, so write a path you handed off by "
    "no route. If the answer is commit_unconfirmed "
    "(recover=check_handoff) the transfer may have landed: look at the path's "
    "handoff (swg_read or swg_status) first. " + HANDOFF_LANDED_TRANSFER
    + "Transfer again only if no such handoff shows; if the path "
    "was written since or shows another session's handoff, ask your user. Once the successor has written the path, a "
    "second transfer is a new handoff."
    + _HANDOFF_CLAUSE + _SCOPE_CLAUSE
)
_ACCEPT_DESC = (
    "As the successor, accept the live handoff of a path without writing it: "
    "a pending handoff becomes completed (a write of the path completes it "
    "too). The giver stays fenced until a write moves the version. If another "
    "session has acquired the path and nothing has written it since, the "
    "handoff is overtaken but live: the accept is taken but changes nothing, "
    "answers status=overtaken and names that session as counterparty. Once a "
    "write has moved the version the handoff has ended, and the accept is "
    "refused handoff_not_live with the status saying how. Refused "
    "with handoff_not_successor or handoff_not_live, as an error that changes "
    "nothing (recover=stop_and_report, retryable=false, and a fixed next_step)."
    + _HANDOFF_CLAUSE + _SCOPE_CLAUSE
)
_DECLINE_DESC = (
    "As the successor, decline the live handoff of a path: the handoff ends "
    "and its giver's fence lifts. Refused with handoff_not_successor or "
    "handoff_not_live, as an error that changes nothing (recover=stop_and_report, "
    "retryable=false, and a fixed next_step)."
    + _HANDOFF_CLAUSE + _SCOPE_CLAUSE
)
_WITHDRAW_DESC = (
    "As the giver, withdraw this session's live handoff of a path: the handoff "
    "ends and this session's fence on the path lifts. Take it only on the "
    "user's or host's explicit instruction. It is never the recovery for the "
    "handed_off refusal: when a write of a path you handed off is refused, stop "
    "and report to your user or host. Refused with handoff_not_giver or "
    "handoff_not_live, as an error that changes nothing, whose next_step says "
    "to stop and report." + _HANDOFF_CLAUSE + _SCOPE_CLAUSE
)

_EFFECT_BEGIN_DESC = (
    "Record an irreversible external effect under a key, BEFORE you fire it, "
    "so that it fires at most once under that key. The key names this one effect "
    "(billing/invoice-0042/charge), with the date or release it is for if it recurs, never you or "
    "the attempt. Every retry starts from this key: pass it on with the step, or ask for it. Every "
    "caller of this server shares one owner for its effect keys. Answers {key, state, durable}: "
    "state=unknown means the key is now recorded. When durable=true, fire the effect once, unless "
    "you already fired it (a begin sent after a lost settle) or settled this key after "
    "durable=true, then settle it with "
    "swg_effect_settle. But report the keys and do not fire a retry key (/2, /3) unless you know "
    "the key before it was settled rejected, nor an effect you fired before or began with "
    "durable=false (for this date or release if it recurs), unless you know it did not and cannot "
    "still happen. durable=false means the record does not survive a coordinator restart, and a "
    "restart may have lost an earlier attempt under this key, so do not fire: look for the effect "
    "at its target, whatever key it went under, then settle confirmed if it is there, rejected only "
    "if it did not happen and cannot still happen, and report the key if you cannot tell. If so "
    "rejected, begin no key until your user or host says the store is fixed, then the first. If a "
    "begin times out or gets no answer, do not fire and do not change the key: send it again "
    "unchanged, once; if that gets none too, report the key. Never fire on an error. Only "
    "commit_unconfirmed may have recorded the key; follow a refusal's next_step or, with none, its "
    "recover verb: effect_outcome_unknown, an earlier begin of this key may have fired, so do not "
    "fire, do not begin again and do not change the key: find out whether it happened; if you "
    "cannot tell, or it may still happen (another attempt of this session may be firing it), or "
    "another caller of this server may hold the key, report the key and do not settle it; otherwise "
    "settle it, rejected only if it did not happen "
    "(recover=reconcile); "
    "effect_already_confirmed, it happened (recover=effect_done); "
    "effect_key_rejected, it did not happen and the key is spent (recover=new_key): only once the "
    "effect's latest key is settled rejected does a retry take a new one, the first key plus /2, "
    "then /3 in its place, and a firing you found did not happen and cannot still happen no longer "
    "counts as fired; "
    "effect_payload_mismatch, the key holds another payload's effect, whose state the answer "
    "carries (recover=check_key); effect_basis_stale, an input moved, has no "
    "owner_generation or lacks the registration its read returned, as stale_members lists "
    "(recover=reread_and_decide); "
    "effect_input_invalid, an input is outside its bounds: fix it, but when input=key and that key "
    "is a retry key or one you were given, do not change it, whatever the next_step says: report "
    "it (recover=fix_input). Pass payload, the exact text you will send, which is hashed here as "
    "UTF-8 and never stored or logged, and basis, each input your decision read as swg_read "
    "returned it: path, version, owner_generation, and registration when that read returned "
    "it. A basis takes 1 to 64 inputs, each file once; a link "
    "inside the workspace names the file it links to. With no input of your own, swg_read the "
    "managed file the step depends on and pass that; if there is none, report it and ask which "
    "managed file to pass, since an empty basis is refused. An input read at version 0 is not "
    "managed: no begin accepts it and no swg_gate confirms it, so report it, whatever the next_step "
    "says, and leave it out of both only if your user or host says to; effect_record_unsupported, "
    "this coordinator keeps no effect records (recover=stop_and_report); commit_unconfirmed, the "
    "answer was lost, so do not fire: begin again with the same key and follow that answer's own "
    "next step (recover=begin_again). "
    + _SCOPE_CLAUSE
)
_EFFECT_SETTLE_DESC = (
    "Record the outcome of an effect a swg_effect_begin admitted: settled_as=confirmed if it "
    "happened, rejected only if it did not happen and cannot still happen (another caller of "
    "this server, or another attempt of this session, may hold the key and be firing it, and a "
    "timeout is not proof), and evidence, the text that showed it (a receipt, a "
    "response), which is hashed here as UTF-8 and never stored or logged. The caller whose "
    "swg_effect_begin was admitted holds the key and settles it. Every caller of this "
    "server shares one owner for its effect keys, since every caller of one server process is "
    "one agent to the coordinator: when another caller of this server may hold the key, or you "
    "cannot tell, do not settle it; report the key, and do not fire the effect under it or any "
    "other. Only the session that began the key settles it, so settle before this server stops: a "
    "restarted one is another session and cannot. Even that session settles only while the coordinator "
    "names no reconciler: a coordinator that names one refuses every session's settle with "
    "effect_reconciler_only (recover=stop_and_report), and its reconciler settles. Never fire under "
    "a key you settled after durable=true: to act after all, begin its next retry key once a "
    "settle of it answered state=rejected (after durable=false, the first key, once the store is "
    "fixed). Answers {key, state}. If a settle times out or gets no answer, send it again "
    "unchanged, once; if "
    "none again, do not fire: report the key. Only commit_unconfirmed may have recorded the outcome; "
    "follow a refusal's next_step or, with none, its recover verb: "
    "effect_not_found, no record under the key; if it is the key your begin "
    "admitted, the record was lost and the effect may have fired, so do not fire it again or "
    "begin it under any key unless its next_step allows it, and report the key (recover=check_key); "
    "effect_not_owner, another session began it (recover=stop_and_report); "
    "effect_already_settled, whose state the answer carries: if it is not the outcome you sent, "
    "report the key (recover=check_state); "
    "effect_input_invalid (recover=fix_input); effect_record_unsupported "
    "(recover=stop_and_report); commit_unconfirmed, the answer was lost, so do not fire: "
    "follow its next_step over the begin's own, since a begin of the key that is then admitted "
    "means its record was lost (recover=begin_again). A lookup that finds nothing is no proof unless "
    "it shows every write the target has applied, which a search or a list that can lag behind does "
    "not, and an effect the target has only accepted or queued may still happen or fail: do not "
    "settle the key until you can tell, and report it if you cannot." + _SCOPE_CLAUSE
)

_REACQUIRE_NOTE = "write FROM these exact bytes — the server enforces version lineage, not content derivation"

# The per-session bound on consecutive CAS conflicts for one path (the
# cooperating-agent livelock guard). Mirrors the adapter's MAX_CAS_REACQUIRES=8.
MAX_CAS_CONFLICTS = 8


@dataclass
class ServerContext:
    """Lifespan-owned session state shared by every tool.

    ``lock`` serializes access to ``volume`` — every tool acquires it for the
    duration of its volume interaction (see module docstring).
    """

    volume: CoherentVolume
    config: SessionConfig
    lock: asyncio.Lock
    # file's fold key → consecutive CAS-conflict count, the cooperating-agent
    # livelock bound for swg_write_cas (reset on a win; survives only within one
    # stdio session).
    cas_conflicts: dict[str, int] = field(default_factory=dict)


@asynccontextmanager
async def lifespan(server: FastMCP) -> AsyncIterator[ServerContext]:
    """Own the coordinator for the server's lifetime.

    Enter → construct the strict-only volume in the mode ``SWG_ON_HELD``
    names (self-spawns/attaches; raises fail-closed if it can't). A
    refuse-mode volume the coordinator cannot be relied on to honour raises
    ``RefuseModeUnsupported`` here, before anything is served, and ``main()``
    turns it into one stderr line and exit 2. Exit → close the volume, which
    gives back its write grants (a failed close is logged), then
    ``stop_coordinator``: an in-process coordinator must still answer the
    close. The coordinator is stopped whatever the close does; one this
    process started stops for every peer attached to it too. Only a normal
    end runs this; nothing handles a signal. Does NOT call
    ``connect_or_spawn`` — construction already did, so calling it again
    would double-spawn.
    """
    config = SessionConfig.from_env()
    volume = build_volume(config)  # blocking, fail-closed
    logger.info("stale-write-guard-fs attached: root=%s managed=%s", config.root, config.managed)
    ctx = ServerContext(volume=volume, config=config, lock=asyncio.Lock())
    try:
        yield ctx
    finally:
        try:
            async with ctx.lock:
                try:
                    volume.close()
                except CoherenceError as exc:
                    logger.warning("stale-write-guard-fs could not close its volume: %s", exc)
        finally:
            stop_coordinator(config.root)
            logger.info("stale-write-guard-fs coordinator stopped: root=%s", config.root)


# --- result builders ---------------------------------------------------------


def _ok_result(structured: dict, text: str) -> CallToolResult:
    return CallToolResult(
        isError=False,
        content=[TextContent(type="text", text=text)],
        structuredContent=structured,
    )


def _client_error_result(
    reason: str, recover: str, detail: str, *, next_step: str | None = None
) -> CallToolResult:
    """A non-deny client/input error (invalid path, missing file, binary). Still
    a non-ignorable isError, but NOT a coherence deny (never ``stale_view``).
    ``next_step`` rides where a deny's does, in both channels."""
    structured = {"reason": reason, "recover": recover, "retryable": False, "detail": detail}
    texts = [detail]
    if next_step is not None:
        structured["next_step"] = next_step
        texts.append(next_step)
    return CallToolResult(
        isError=True,
        content=[TextContent(type="text", text=text) for text in texts],
        structuredContent=structured,
    )


def _decode_text(data: bytes) -> str | None:
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        return None


# --- tool logic (sync, testable: real volume + config in, CallToolResult out) -


def _do_read(volume: CoherentVolume, config: SessionConfig, path: str) -> CallToolResult:
    try:
        key = validate_uri(path, root=config.root)
    except UriValidationError as exc:
        return _client_error_result("invalid_path", "fix_path", str(exc))
    if not volume.is_attached:
        return coordinator_unavailable_result(f"coordinator unattached; cannot read {path}")
    try:
        data, version, owner_generation = volume.read_with_version_generation(key, want_registration=True)
    except FileNotFoundError as exc:
        return _client_error_result("file_not_found", "check_path", str(exc))
    except CoherenceError as exc:
        return read_deny_result(exc)
    except OSError as exc:  # disk/permission failure → fail closed, never escape to FastMCP
        return _client_error_result("io_error", "none", str(exc), next_step=READ_IO_ERROR_NEXT_STEP)
    text = _decode_text(data)
    if text is None:
        return _client_error_result("binary_unsupported", "use_text", f"{key} is not UTF-8 text (v1 guards text only)")
    # owner_generation rides alongside the version as the SECOND comparand:
    # the version answers "is this value still current", the generation answers
    # "is the grant it was read under still standing". Both are what swg_gate
    # re-checks before an irreversible external action. ``null`` means the
    # coordinator did not confirm one for this read, and the bytes may not be the
    # version's content; swg_gate refuses it with missing_comparand, and
    # swg_effect_begin as a stale input.
    structured = {
        "content": text,
        "version": version,
        "owner_generation": owner_generation,
        "encoding": "utf-8",
    }
    # Only when the read has one: a key with no value would read as a
    # registration to pass in a basis. Beside a ``null`` generation it can be one
    # that names no row, which a begin refuses.
    registration = volume.last_read_registration
    if registration is not None:
        structured["registration"] = registration
    # The read's provenance (#185): the path's transfer record projected for
    # this session, only when the path has one, so a read of a path with no
    # record answers exactly what it did before. A strict deny never carries
    # the key -- its bytes stay the corpus's -- and the giver's own re-read of
    # a path it handed off is one, so after a deny the record comes from
    # /status; an omitted key must never read as "no record" when the
    # coordinator was not asked. An admitted read's key is best-effort on the
    # coordinator too, so its absence there is not proof of no record either;
    # the tool text says so.
    try:
        handoff = volume.read_handoff(key)
    except WorkspacePathRefused as exc:  # the path changed into one the volume refuses since the read
        return deny_result(exc)
    if handoff is None and volume.last_read_denied:
        known, handoff = handoff_from_status(volume, key)
        if not known:
            structured["handoff_unknown"] = True
    if handoff is not None:
        structured["handoff"] = handoff
    return _ok_result(structured, text)


def _do_gate(
    volume: CoherentVolume,
    config: SessionConfig,
    path: str,
    expected_version: int,
    expected_generation: int | None,
) -> CallToolResult:
    """Re-validate a comparand from an earlier ``swg_read`` immediately before
    the agent takes an irreversible external action.

    This is the pull-based fence for the tool surface. ``gate()`` cannot be
    exposed as a tool — its ``decide``/``effect`` are Python callables, and an
    MCP agent's decision and effect live outside this process, between tool
    calls. So the agent holds the ``(version, owner_generation)`` pair from its
    read and asks HERE, one call before dispatching. Same guarantee, same
    honest boundary: the verdict is true as of this check, and the dispatch
    that follows is still the agent's own step."""
    try:
        key = validate_uri(path, root=config.root)
    except UriValidationError as exc:
        return _client_error_result("invalid_path", "fix_path", str(exc))
    if not volume.is_attached:
        return coordinator_unavailable_result(
            f"coordinator unattached; cannot verify {path} before an effect"
        )
    if expected_generation is None:
        # An explicit null (the schema refuses an omitted argument), so there is
        # nothing to verify. A stale_view deny here would name no end: on a
        # coordinator that reports no generations a reacquire never clears it.
        # Two of those this server attaches to give null for every file: the
        # Claude Code plugin's, which reports no generations, and a Python one
        # from before 0.17.0, which does not say whether it records the file's
        # content, so the volume does not count its number as confirmed.
        # The detail names the read the agent decided from because this check
        # cannot see which read a pair came from: a newer read's pair proceeds.
        return _client_error_result(
            "missing_comparand",
            "reread",
            "swg_gate needs both comparands of the swg_read you decided from: its "
            "version and its owner_generation. If that read returned a number as "
            "owner_generation, call swg_gate again with both. If it returned "
            "owner_generation=null, or you no longer have its values, swg_reacquire, "
            "then swg_read every file you decided from (a reacquire of one ends the "
            "grant on the others), re-decide from those bytes, and gate each file with "
            "both comparands its read returned. If owner_generation is still null, the "
            "coordinator cannot confirm the grant: do not take the action; report it, and "
            "name the possible causes, which no swg_reacquire clears: the file is at version "
            "0, so it is not managed; it is not managed and was changed outside the "
            "coordinator, which one swg_write of its content, once checked, clears; or the "
            "coordinator does not report what the gate needs, as one from before 0.17.0 until "
            "it is restarted on the installed version, or the Claude Code plugin's own. Above "
            "version 0, another agent may instead have written the file again after your "
            "swg_reacquire: before you report it, repeat from the swg_reacquire, at most "
            "twice more.",
        )
    try:
        check_fence(
            volume,
            key,
            expected_version=expected_version,
            expected_generation=expected_generation,
        )
    except CoherenceError as exc:
        cause = getattr(exc, "hold_cause", None)
        if cause == HOLD_INPUT_VANISHED:
            # The input is GONE. check_fence raises this as a StaleView (a
            # HOLD), but routing it through the deny mapping would advertise
            # recover="reacquire", retryable=true — telling the agent to
            # reacquire a file that does not exist, which swg_reacquire then
            # refuses. Answer with the same shape swg_read gives for a missing
            # file, so the advice matches reality.
            return _client_error_result("file_not_found", "check_path", str(exc))
        # Every other HOLD is a StaleView, so it maps through the SAME deny path
        # (and the same reason vocabulary) as every other refusal on this
        # surface, with one of the gate's own two next steps: one for a file
        # with no recorded content, which only a commit clears, and one for
        # every other cause, where a read clears the hold, is refused, or
        # returns a null generation. Never a soft "false" (see the hold_cause table in the
        # guide).
        result = gate_deny_result(exc)
        if cause is not None and isinstance(result.structuredContent, dict):
            # WHY it held, typed: the agent branches on a value, not on prose.
            result.structuredContent["hold_cause"] = cause
        return result
    except OSError as exc:
        return _client_error_result("io_error", "none", str(exc), next_step=GATE_IO_ERROR_NEXT_STEP)
    return _ok_result(
        {
            "decision": "proceed",
            "path": key,
            "version": expected_version,
            "owner_generation": expected_generation,
        },
        f"{key} is unchanged at v{expected_version} under the same grant; proceed",
    )


def _do_write(volume: CoherentVolume, config: SessionConfig, path: str, content: str) -> CallToolResult:
    try:
        key = validate_uri(path, root=config.root)
    except UriValidationError as exc:
        return _client_error_result("invalid_path", "fix_path", str(exc))
    # is_attached re-check BEFORE the write — a mid-session endpoint loss must
    # fail closed here, never reach the adapter's best-effort unversioned write.
    if not volume.is_attached:
        return coordinator_unavailable_result(f"coordinator unattached; refusing write of {key}")
    try:
        # Judged before the write, by the volume's own rule for the path, so a
        # refuse-mode answer says whether this write asked only if nobody held
        # the file. A displace-mode server asks nothing and answers as before.
        opted_in = volume.asks_if_unheld(key) if config.on_held == "refuse" else None
        volume.write(key, content.encode("utf-8"))
    except CoherenceError as exc:
        return write_deny_result(exc, config.on_held)
    except OSError as exc:  # disk/permission failure → fail closed, never escape to FastMCP
        return _client_error_result("io_error", "none", str(exc), next_step=WRITE_IO_ERROR_NEXT_STEP)
    if opted_in is None:
        return _ok_result({"ok": True, "path": key}, f"wrote {key}")
    text = f"wrote {key}" if opted_in else (
        f"wrote {key} without asking first: it is not among the managed files, so this "
        "write takes the file from any agent that holds it"
    )
    return _ok_result({"ok": True, "path": key, "opted_in": opted_in}, text)


def _do_reacquire(volume: CoherentVolume, config: SessionConfig, path: str) -> CallToolResult:
    try:
        key = validate_uri(path, root=config.root)
    except UriValidationError as exc:
        return _client_error_result("invalid_path", "fix_path", str(exc))
    if not volume.is_attached:
        return coordinator_unavailable_result(f"coordinator unattached; cannot reacquire {key}")
    try:
        data = volume.reacquire(key)
    except FileNotFoundError as exc:
        return _client_error_result("file_not_found", "check_path", str(exc))
    except CoherenceError as exc:
        return deny_result(exc)
    except OSError as exc:  # disk/permission failure → fail closed, never escape to FastMCP
        return _client_error_result("io_error", "none", str(exc), next_step=REACQUIRE_IO_ERROR_NEXT_STEP)
    text = _decode_text(data)
    if text is None:
        return _client_error_result("binary_unsupported", "use_text", f"{key} is not UTF-8 text (v1 guards text only)")
    return _ok_result({"content": text, "encoding": "utf-8", "note": _REACQUIRE_NOTE}, text)


def _do_release(volume: CoherentVolume, config: SessionConfig, path: str) -> CallToolResult:
    try:
        key = validate_uri(path, root=config.root)
    except UriValidationError as exc:
        return _client_error_result("invalid_path", "fix_path", str(exc))
    # A volume with no endpoint sends nothing and still answers True for a
    # grant it recorded, which would report a release no coordinator saw.
    if not volume.is_attached:
        return coordinator_unavailable_result(f"coordinator unattached; cannot release {key}")
    try:
        released = volume.release(key)
    except CoherenceError as exc:
        return release_deny_result(exc)
    return _ok_result({"ok": True, "path": key, "released": released}, _release_text(key, released))


def _release_text(key: str, released: bool) -> str:
    """What a client that shows only the text channel learns of a release:
    whether a grant went back, and never that the path is free."""
    if not released:
        return f"released nothing on {key}: this session has no write grant recorded there, so nothing was sent"
    return (
        f"released this session's write grant on {key}. The path is not necessarily free: "
        "another agent may hold it. This session keeps a read of it at the version it held."
    )


def _do_status(volume: CoherentVolume, config: SessionConfig) -> CallToolResult:
    status = build_status(volume, config)
    return _ok_result(status, status_text(status))


def _do_write_cas(
    volume: CoherentVolume,
    config: SessionConfig,
    conflicts: dict[str, int],
    path: str,
    expected_version: int,
    new_content: str,
) -> CallToolResult:
    try:
        key = validate_uri(path, root=config.root)
    except UriValidationError as exc:
        return _client_error_result("invalid_path", "fix_path", str(exc))
    if not volume.is_attached:
        return coordinator_unavailable_result(f"coordinator unattached; refusing CAS of {key}")
    try:
        won = volume.write_cas_at(key, expected_version, new_content.encode("utf-8"))
    except CasVersionConflict as exc:
        # Bound a COOPERATING agent's retry loop: too many consecutive conflicts
        # on one file in this session, under any of its spellings → tell it to
        # stop (retryable=false).
        streak = _conflict_streak_key(volume, key)
        count = conflicts.get(streak, 0) + 1
        if count > MAX_CAS_CONFLICTS:
            conflicts.pop(streak, None)
            return cas_exhausted_result(
                f"{key}: {count} consecutive CAS conflicts in this session — stop"
            )
        conflicts[streak] = count
        return deny_result(exc)
    except FileNotFoundError as exc:
        return _client_error_result("file_not_found", "check_path", str(exc))
    except CoherenceError as exc:
        return write_cas_deny_result(exc)
    except OSError as exc:  # disk/permission failure → fail closed, never escape to FastMCP
        return _client_error_result("io_error", "none", str(exc), next_step=WRITE_CAS_IO_ERROR_NEXT_STEP)
    if conflicts:  # a win resets the file's conflict streak; with none open, no /status read
        conflicts.pop(_conflict_streak_key(volume, key), None)
    structured: dict = {"ok": True, "path": key}
    if won.handoff is not None:
        # What the win did to a live handoff of the path (#185): completed it
        # (this session is the successor) or overtook it (a bystander).
        structured["handoff"] = _present(asdict(won.handoff))
    return _ok_result(structured, f"committed {key}")


def _conflict_streak_key(volume: CoherentVolume, key: str) -> str:
    """The name ``key``'s consecutive CAS conflicts are counted under: its
    fold key by the profile the coordinator's default ``/status`` tier
    advertises, read each time it is needed, so two spellings the
    coordinator keys as one file share one streak. A coordinator restarted
    on a disk it classifies differently is then followed, not the profile
    of an earlier start."""
    return index_key_of(key, fold_profile_of(volume.coordinator_status()))


def _present(fields: dict) -> dict:
    """``fields`` without the ones the answer did not carry, so a result has
    the shape of the coordinator's answer (a refused grant is ``{path,
    transferred, reason}``, to which the error result then adds its
    ``recover``, ``retryable`` and ``next_step``). ``fields`` is a volume
    result's ``asdict``: its
    keys are the result's fields in declaration order, and every value is a
    str, int, bool or ``None``, so ``False`` survives and only ``None`` goes."""
    return {key: value for key, value in fields.items() if value is not None}


def _transfer_result(result: HandoffTransferResult) -> CallToolResult:
    grants = [_present(asdict(grant)) for grant in result.grants]
    lines = [
        f"{grant.path}: transferred to {grant.successor} at v{grant.version_at_transfer} "
        f"({grant.status})"
        if grant.transferred
        else f"{grant.path}: not transferred ({grant.reason})"
        for grant in result.grants
    ]
    if result.ok:
        return _ok_result({"ok": True, "grants": grants}, "\n".join(lines))
    # Not every grant moved: a non-ignorable error, so a partly refused
    # transfer never reads as done, carrying a recover verb like every other.
    return handoff_transfer_refusal_result(grants, "\n".join(lines))


def _verb_result(verb: str, result: HandoffVerbResult) -> CallToolResult:
    structured = _present(asdict(result))
    if not result.ok:
        return handoff_verb_refusal_result(
            result.reason, f"{verb} {result.path}: refused ({result.reason}); nothing changed", structured
        )
    return _ok_result(structured, f"{verb} {result.path}: taken (status={result.status})")


def _do_transfer(
    volume: CoherentVolume, config: SessionConfig, paths: list[str], successor: str
) -> CallToolResult:
    try:
        keys = [validate_uri(path, root=config.root) for path in paths]
    except UriValidationError as exc:
        return _client_error_result("invalid_path", "fix_path", str(exc))
    # The agent's own input mistake, answered like any bad path rather than
    # sent on for the coordinator's HTTP 400, which reads as an internal error.
    if not keys or len(set(keys)) != len(keys):
        return _client_error_result(
            "invalid_path", "fix_path", "paths must name at least one path, each once"
        )
    if not volume.is_attached:
        return coordinator_unavailable_result(f"coordinator unattached; cannot transfer {', '.join(keys)}")
    try:
        result = volume.transfer(keys, successor=successor)
    except HandoffPathsInvalid as exc:  # two spellings the volume resolves to one file
        return _client_error_result("invalid_path", "fix_path", str(exc))
    except CoherenceError as exc:
        return handoff_deny_result(exc, "transfer")
    return _transfer_result(result)


def _do_handoff_verb(
    volume: CoherentVolume,
    config: SessionConfig,
    verb: str,
    path: str,
) -> CallToolResult:
    """Accept, decline or withdraw ``path``'s handoff as this session. A refusal
    is the volume's typed value; only an answer that does not settle the
    outcome raises, and maps through the deny table like every terminal."""
    try:
        key = validate_uri(path, root=config.root)
    except UriValidationError as exc:
        return _client_error_result("invalid_path", "fix_path", str(exc))
    if not volume.is_attached:
        return coordinator_unavailable_result(f"coordinator unattached; cannot {verb} {key}")
    act = {"accept": volume.accept, "decline": volume.decline, "withdraw": volume.withdraw}[verb]
    try:
        result = act(key)
    except CoherenceError as exc:
        return handoff_deny_result(exc, verb)
    return _verb_result(verb, result)


def _do_accept(volume: CoherentVolume, config: SessionConfig, path: str) -> CallToolResult:
    return _do_handoff_verb(volume, config, "accept", path)


def _do_decline(volume: CoherentVolume, config: SessionConfig, path: str) -> CallToolResult:
    return _do_handoff_verb(volume, config, "decline", path)


def _do_withdraw(volume: CoherentVolume, config: SessionConfig, path: str) -> CallToolResult:
    return _do_handoff_verb(volume, config, "withdraw", path)


@dataclass(frozen=True)
class EffectBasisInput:
    """One input your decision read, as swg_read returned it: path, version
    and owner_generation, and registration when that read returned it. An
    input whose owner_generation is null or left out is refused. Any other key
    is refused, so a misspelt one never drops out of the check unseen."""

    __pydantic_config__: ClassVar[dict[str, str]] = {"extra": "forbid"}

    path: str
    version: int
    owner_generation: int | None = None
    registration: str | None = None


@dataclass(frozen=True)
class EffectBeginCall:
    """The arguments of one ``swg_effect_begin`` call."""

    key: str
    payload: str
    basis: list[EffectBasisInput]


@dataclass(frozen=True)
class EffectSettleCall:
    """The arguments of one ``swg_effect_settle`` call."""

    key: str
    settled_as: str
    evidence: str


#: How much of a refused basis path its refusal repeats.
_SHOWN_PATH_CHARS = 200


def _text_digest(input_name: str, text: str) -> str:
    """The SHA-256 hex digest of ``text``'s UTF-8 bytes. The text itself goes
    no further: it is never stored, sent or logged. A string with no UTF-8
    form (it holds a lone surrogate) is refused rather than hashed in some
    other form a reader could not reproduce."""
    try:
        data = text.encode("utf-8")
    except UnicodeEncodeError:
        raise EffectInputInvalid(
            input_name, f"the {input_name} holds a lone surrogate, so it has no UTF-8 form to hash"
        ) from None
    return hashlib.sha256(data).hexdigest()


def _basis_path(config: SessionConfig, index: int, path: str) -> tuple[str, str]:
    """A basis path as every tool checks one, then followed through any link to
    the file a swg_read of it reads. Its refusal names the path, since a basis
    can hold several: escaped, as it may be refused for what it contains, and a
    long one by its place and its start."""
    try:
        passed = validate_uri(path, root=config.root)
        return passed, resolve_link_key(passed, root=config.root)
    except UriValidationError as exc:
        shown = f"basis path {path!r}"
        if len(path) > _SHOWN_PATH_CHARS:
            shown = f"{_basis_member(index)}, whose path starts with {path[:_SHOWN_PATH_CHARS]!r}"
        raise UriValidationError(f"{shown}: {exc}") from None


def _basis_members(
    config: SessionConfig, basis: list[EffectBasisInput]
) -> tuple[tuple[EffectBasisMember, ...], dict[str, str]]:
    """``basis`` as the members the volume sends, and the path each member was
    passed as. A path that is a link names the file it links to, so the member
    reaches that file's row, not the link's. A member outside its bounds is
    refused with fixed text that never echoes a value."""
    members: list[EffectBasisMember] = []
    passed_as: dict[str, str] = {}
    for index, item in enumerate(basis):
        passed, key = _basis_path(config, index, item.path)
        try:
            members.append(EffectBasisMember(
                key, item.version, owner_generation=item.owner_generation, registration=item.registration
            ))
        except ValueError:
            if item.version == 0:
                raise _UnmanagedInput("basis", _basis_member_unmanaged(index)) from None
            raise EffectInputInvalid("basis", _basis_member_bounds(index)) from None
        passed_as[key] = passed
    return tuple(members), passed_as


def _as_passed(outcome: EffectBeginRefused, passed_as: dict[str, str]) -> EffectBeginRefused:
    """``outcome`` with each stale member named by the path the agent passed,
    which is what it reads again; a name the request did not send is kept."""
    named = tuple(
        replace(member, path=passed_as.get(member.path, member.path)) for member in outcome.stale_members
    )
    return replace(outcome, stale_members=named)


class _UnmanagedInput(EffectInputInvalid):
    """A basis input at version 0, which swg_read gives a file that is not
    managed: refused like any input outside its bounds, with its own step."""


def _basis_member(index: int) -> str:
    return f"basis member {index} (counted from 0)"


def _basis_member_unmanaged(index: int) -> str:
    return f"{_basis_member(index)} is at version 0, which swg_read gives a file that is not managed"


def _basis_member_bounds(index: int) -> str:
    return (
        f"{_basis_member(index)} is outside its bounds: its version must be a whole number from 1, "
        "its owner_generation a whole number from 0, and its registration the value "
        "swg_read returned"
    )


def _effect_refusal(tool: str, key: str, outcome: EffectBeginRefused | EffectSettleRefused) -> CallToolResult:
    """A refused begin or settle as the agent reads it: its row, the key, the
    record's state when the refusal carries a record, and each stale member as
    the agent passed it."""
    extra: dict = {"key": key}
    detail = f"{tool} refused ({outcome.reason}): nothing changed."
    if outcome.record is not None:
        extra["state"] = outcome.record.state
        detail += f" The key's record is {outcome.record.state}."
    stale = getattr(outcome, "stale_members", ())
    if stale:
        extra["stale_members"] = [
            {name: value for name, value in member.to_wire().items() if name != "name_kind"}
            for member in stale
        ]
    if any(member.owner_generation is None for member in stale):
        detail += (
            " A stale member whose owner_generation is null was passed without one, so the "
            "coordinator did not confirm that what you read is the version it names."
        )
    return effect_refusal_result(outcome.reason, detail, extra)


def _begun_text(durable: bool) -> str:
    """What an admitted begin tells the agent to do next. A record that would
    not survive a coordinator restart may have lost an earlier attempt that
    fired, so the agent does not fire under it: it looks at the target first.
    No new key is offered, since this coordinator answers every begin so. A host
    may show its model the structured result alone, so the tool's description
    says when not to fire as well."""
    if durable:
        return (
            "recorded the key as unknown: fire the effect once now, unless you already fired it "
            "under this key or already sent a settle for this key (a rejected one sent after "
            "durable=false no longer counts once your user or host says that the store is fixed), "
            "then record its outcome with swg_effect_settle. Three more cases forbid firing: in any "
            "of them, report the keys to your user or host instead. This is a retry key (/2, /3 and "
            "so on), and you do not know that the key before it was settled rejected (you know it "
            "when you settled it, its begin answered effect_key_rejected, or they told you). You "
            "fired this effect before, for this same date or release if it recurs, under another key "
            "or with no key, and you have neither found nor been told by them that it did not happen "
            "and cannot still happen. An earlier begin of it answered durable=false, and you still "
            "cannot tell whether it happened"
        )
    return (
        "recorded the key as unknown, but this record would not survive a coordinator "
        "restart (durable=false): do not fire the effect. A store that admits the key "
        "may have lost an earlier attempt under it, so look for the effect at its "
        "target first, whatever key it went under: settle it confirmed with "
        "swg_effect_settle if it is there and was applied, rejected only if the target shows it did "
        "not happen and cannot still happen (a search or a list that can lag behind does not "
        "show that), and when you cannot tell, leave the key "
        "unknown, report it to your user or host, and do not begin the effect again, on a fixed "
        "store either, until they say that it did not happen and cannot still happen. After a rejected settle, stop: "
        "tell your user or host that the effect was not fired and that this coordinator's "
        "store does not keep effect records across a restart. Begin it again only "
        "when they say that the store is fixed, and then from the effect's first key, even one you "
        "settled: the fixed store may have lost these records, and only effect_key_rejected, or "
        "a refusal's own step, moves you on to the next retry key"
    )


def _begin_or_refuse_unconfirmed(
    volume: CoherentVolume, key: str, digest: str, members: tuple[EffectBasisMember, ...]
) -> BeginOutcome:
    """The begin's outcome, except that an input with no owner generation is
    stale: its read may have returned bytes that are not the version it names,
    and the coordinator never compares a generation it was not given. Such a
    begin is not sent. The key's record still answers first, as it does at the
    coordinator, so a retry learns that an earlier attempt may have fired."""
    unconfirmed = tuple(member for member in members if member.owner_generation is None)
    if not unconfirmed:
        return volume.effect_begin(key, payload_digest=digest, basis_members=members)
    return decide_effect_begin(volume.get_effect_record(key), digest, stale_members=unconfirmed)


def _do_effect_begin(volume: CoherentVolume, config: SessionConfig, call: EffectBeginCall) -> CallToolResult:
    """Record ``call.key`` before the agent fires the effect it names. Only
    the payload's digest leaves this process."""
    try:
        members, passed_as = _basis_members(config, call.basis)
        digest = _text_digest("payload", call.payload)
    except UriValidationError as exc:
        return _client_error_result(
            "invalid_path", "fix_path", str(exc), next_step=EFFECT_BEGIN_INVALID_PATH_NEXT_STEP
        )
    except _UnmanagedInput as exc:
        return effect_unmanaged_input_result(str(exc))
    except EffectInputInvalid as exc:
        return effect_deny_result(exc, "begin")
    if not volume.is_attached:
        return effect_unavailable_result("coordinator unattached; cannot begin an effect", "begin")
    try:
        outcome = _begin_or_refuse_unconfirmed(volume, call.key, digest, members)
    except CoherenceError as exc:
        return effect_deny_result(exc, "begin")
    if isinstance(outcome, EffectBeginRefused):
        return _effect_refusal("swg_effect_begin", call.key, _as_passed(outcome, passed_as))
    structured = {"key": call.key, "state": outcome.record.state, "durable": outcome.durable}
    return _ok_result(structured, _begun_text(outcome.durable))


def _do_effect_settle(volume: CoherentVolume, call: EffectSettleCall) -> CallToolResult:
    """Record the outcome of the effect ``call.key`` names. Only the
    evidence's digest leaves this process."""
    try:
        digest = _text_digest("evidence", call.evidence)
    except EffectInputInvalid as exc:
        return effect_deny_result(exc, "settle")
    if not volume.is_attached:
        return effect_unavailable_result("coordinator unattached; cannot settle an effect", "settle")
    try:
        outcome = volume.effect_settle(call.key, settled_as=call.settled_as, evidence_digest=digest)
    except CoherenceError as exc:
        return effect_deny_result(exc, "settle")
    if isinstance(outcome, EffectSettleRefused):
        return _effect_refusal("swg_effect_settle", call.key, outcome)
    state = outcome.record.state
    return _ok_result({"key": call.key, "state": state}, f"settled the key as {state}")


# --- registration ------------------------------------------------------------

# The two values are published in the schema only: a Literal would have the
# framework answer any other value itself, in untyped text that repeats it,
# before the settle's own effect_input_invalid could.
_SettledAs = Annotated[str, Field(json_schema_extra={"enum": sorted(EFFECT_SETTLED_STATES)})]


def _server_context(ctx: Context) -> ServerContext:
    return ctx.request_context.lifespan_context


def register_tools(server: FastMCP) -> None:
    """Register the sequential ``swg_*`` tools under the serialization lock.

    ``swg_write_cas`` is the concurrent regime; ``swg_gate`` is the
    pull-based effect fence agents call before an irreversible dispatch;
    ``swg_release`` gives back this session's write grant on one path and
    keeps every other hold (#504);
    ``swg_transfer``/``swg_accept``/``swg_decline``/``swg_withdraw`` hand this
    session's own claims to another session (#185);
    ``swg_effect_begin``/``swg_effect_settle`` record an external effect under
    a key and its outcome. Both are always listed: a coordinator that names a
    reconciler refuses every session's settle, rather than this server hiding
    the tool.
    """

    @server.tool(
        name="swg_read",
        description=_READ_DESC,
        annotations=ToolAnnotations(readOnlyHint=False),  # pre-read mutates coordinator MESI state
        structured_output=False,
    )
    async def swg_read(path: str, ctx: Context) -> CallToolResult:
        sctx = _server_context(ctx)
        async with sctx.lock:
            return _do_read(sctx.volume, sctx.config, path)

    @server.tool(
        name="swg_write",
        description=_WRITE_DESC,
        annotations=ToolAnnotations(readOnlyHint=False),
        structured_output=False,
    )
    async def swg_write(path: str, content: str, ctx: Context) -> CallToolResult:
        sctx = _server_context(ctx)
        async with sctx.lock:
            return _do_write(sctx.volume, sctx.config, path, content)

    @server.tool(
        name="swg_reacquire",
        description=_REACQUIRE_DESC,
        annotations=ToolAnnotations(readOnlyHint=False),
        structured_output=False,
    )
    async def swg_reacquire(path: str, ctx: Context) -> CallToolResult:
        sctx = _server_context(ctx)
        async with sctx.lock:
            return _do_reacquire(sctx.volume, sctx.config, path)

    @server.tool(
        name="swg_release",
        description=_RELEASE_DESC,
        annotations=ToolAnnotations(readOnlyHint=False),
        structured_output=False,
    )
    async def swg_release(path: str, ctx: Context) -> CallToolResult:
        sctx = _server_context(ctx)
        async with sctx.lock:
            return _do_release(sctx.volume, sctx.config, path)

    @server.tool(
        name="swg_status",
        description=_STATUS_DESC,
        annotations=ToolAnnotations(readOnlyHint=True),
        structured_output=False,
    )
    async def swg_status(ctx: Context) -> CallToolResult:
        sctx = _server_context(ctx)
        async with sctx.lock:
            return _do_status(sctx.volume, sctx.config)

    @server.tool(
        name="swg_gate",
        description=_GATE_DESC,
        annotations=ToolAnnotations(readOnlyHint=False),  # pre-read mutates coordinator MESI state
        structured_output=False,
    )
    async def swg_gate(
        path: str,
        expected_version: int,
        expected_generation: int | None,
        ctx: Context,
    ) -> CallToolResult:
        sctx = _server_context(ctx)
        async with sctx.lock:
            return _do_gate(
                sctx.volume, sctx.config, path, expected_version, expected_generation
            )

    @server.tool(
        name="swg_write_cas",
        description=_WRITE_CAS_DESC,
        annotations=ToolAnnotations(readOnlyHint=False),
        structured_output=False,
    )
    async def swg_write_cas(path: str, expected_version: int, new_content: str, ctx: Context) -> CallToolResult:
        sctx = _server_context(ctx)
        async with sctx.lock:
            return _do_write_cas(sctx.volume, sctx.config, sctx.cas_conflicts, path, expected_version, new_content)

    @server.tool(
        name="swg_transfer",
        description=_TRANSFER_DESC,
        annotations=ToolAnnotations(readOnlyHint=False),
        structured_output=False,
    )
    async def swg_transfer(paths: list[str], successor: str, ctx: Context) -> CallToolResult:
        sctx = _server_context(ctx)
        async with sctx.lock:
            return _do_transfer(sctx.volume, sctx.config, paths, successor)

    @server.tool(
        name="swg_accept",
        description=_ACCEPT_DESC,
        annotations=ToolAnnotations(readOnlyHint=False),
        structured_output=False,
    )
    async def swg_accept(path: str, ctx: Context) -> CallToolResult:
        sctx = _server_context(ctx)
        async with sctx.lock:
            return _do_accept(sctx.volume, sctx.config, path)

    @server.tool(
        name="swg_decline",
        description=_DECLINE_DESC,
        annotations=ToolAnnotations(readOnlyHint=False),
        structured_output=False,
    )
    async def swg_decline(path: str, ctx: Context) -> CallToolResult:
        sctx = _server_context(ctx)
        async with sctx.lock:
            return _do_decline(sctx.volume, sctx.config, path)

    @server.tool(
        name="swg_withdraw",
        description=_WITHDRAW_DESC,
        annotations=ToolAnnotations(readOnlyHint=False),
        structured_output=False,
    )
    async def swg_withdraw(path: str, ctx: Context) -> CallToolResult:
        sctx = _server_context(ctx)
        async with sctx.lock:
            return _do_withdraw(sctx.volume, sctx.config, path)

    @server.tool(
        name="swg_effect_begin",
        description=_EFFECT_BEGIN_DESC,
        annotations=ToolAnnotations(readOnlyHint=False),
        structured_output=False,
    )
    async def swg_effect_begin(
        key: str, payload: str, basis: list[EffectBasisInput], ctx: Context
    ) -> CallToolResult:
        sctx = _server_context(ctx)
        async with sctx.lock:
            return _do_effect_begin(sctx.volume, sctx.config, EffectBeginCall(key, payload, basis))

    @server.tool(
        name="swg_effect_settle",
        description=_EFFECT_SETTLE_DESC,
        annotations=ToolAnnotations(readOnlyHint=False),
        structured_output=False,
    )
    async def swg_effect_settle(key: str, settled_as: _SettledAs, evidence: str, ctx: Context) -> CallToolResult:
        sctx = _server_context(ctx)
        async with sctx.lock:
            return _do_effect_settle(sctx.volume, EffectSettleCall(key, settled_as, evidence))


def build_server() -> FastMCP:
    """Build the FastMCP server (lifespan wired, tools registered)."""
    server = FastMCP(name=SERVER_NAME, instructions=INSTRUCTIONS, lifespan=lifespan)
    register_tools(server)
    return server


def _configure_stderr_logging() -> None:
    """Route all logging to stderr — stdout is the JSON-RPC channel (stdio invariant)."""
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(logging.INFO)


def _exit_if_coherence_dir_refused(root: Path) -> None:
    """Exit 2 on one stderr line when a start would refuse ``root``'s
    ``.coherence`` (#498), as the other console scripts do, before the server
    serves. The lifespan's own refusal stays the backstop for a link made after
    this check."""
    try:
        check_coherence_dir(root)
    except CoherenceDirRefused as exc:
        # A cloned repository chose the name in this text, and a host runs the
        # server unattended: escaped, it cannot drive a terminal or split a log line.
        err(f"{SERVER_NAME}: {escape_nonprintable(str(exc))}")
        raise SystemExit(2) from None


def _config_or_exit() -> SessionConfig:
    """The spawn environment's config, or exit 2 on one stderr line, before
    anything starts, when it names a value the server cannot honour (an
    ``SWG_ON_HELD`` other than ``refuse`` or ``displace``). The message shows
    the value as ``repr`` writes it, so it stays one line."""
    try:
        return SessionConfig.from_env()
    except ValueError as exc:
        err(f"{SERVER_NAME}: {exc}")
        raise SystemExit(2) from None


_REFUSE_MODE_FIX = (
    "Run a coordinator that can refuse (agent-coherence after 0.15.0, or the Claude Code "
    "plugin after 0.6.0), or unset SWG_ON_HELD to serve in displace mode."
)


def _serve_or_exit(server: FastMCP) -> None:
    """Serve over stdio. Four refusals the lifespan's attach raises before
    anything is served end on one stderr line and exit 2, as a refused
    ``.coherence`` does: a refuse-mode start the coordinator cannot honour,
    a policy file the start cannot load, lock or write (#499), whose text
    names the workspace and the file, a coordinator refused for the
    registry backend this environment selects, and a coordinator start that
    refuses ``.coherence``, its reconciler file included."""
    try:
        server.run(transport="stdio")
    except* RefuseModeUnsupported as refused:
        # The volume's reason can quote what the coordinator answered.
        reason = escape_nonprintable(str(refused.exceptions[0]))
        err(f"{SERVER_NAME}: refusing to start with SWG_ON_HELD=refuse: {reason} {_REFUSE_MODE_FIX}")
        raise SystemExit(2) from None
    except* PolicyFileRefused as refused:
        # The workspace path in this text can hold any character, and a host
        # runs the server unattended: escaped, it cannot drive a terminal or
        # split a log line.
        err(f"{SERVER_NAME}: {escape_nonprintable(str(refused.exceptions[0]))}")
        raise SystemExit(2) from None
    except* (BackendBindRefused, CoherenceDirRefused) as refused:
        # The refusal can name a path in the workspace, and a host runs the
        # server unattended: escaped, it cannot drive a terminal or split a
        # log line.
        err(f"{SERVER_NAME}: {escape_nonprintable(str(refused.exceptions[0]))}")
        raise SystemExit(2) from None


def main() -> None:
    """Console-script entrypoint: run the server over stdio."""
    _configure_stderr_logging()
    _exit_if_coherence_dir_refused(_config_or_exit().root)
    _serve_or_exit(build_server())


if __name__ == "__main__":
    main()
