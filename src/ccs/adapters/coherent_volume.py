# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""CoherentVolume — the data-plane coherent-workspace appliance (v1).

v1 prevents the **sequential stale-read→write lost update** for a single-host
agent fleet sharing files in a workspace — the OpenViktor cron shape (agent A
reads v1, agent B reads v1, A commits v2, B's stale write is denied → B
re-reads). It does **not** serialize concurrent racing writers, attach to a
coordinator it did not spawn, or detect an agent that re-reads fresh bytes then
writes a buffer computed from older bytes — those are explicit v1.1 / honest-
boundary cases (see ``docs/plans/2026-06-03-001-feat-data-plane-coherent-workspace-plan.md``
and ``docs/solutions/best-practices/coordinator-invalidation-not-mutex-honest-coherence-claims-2026-06-04.md``).

**Architecture.** CoherentVolume is a thin *out-of-process coordinator client*,
not a wrapper over the in-process :class:`~ccs.adapters.base.CoherenceAdapterCore`.
The teeth that make invalidation enforceable — the strict-mode ``INVALID``-deny —
live in the coordinator HTTP server (``ccs.adapters.claude_code``), so v1 reuses
that shipped path: it writes the policy YAML, spawns/attaches the local-HTTP
coordinator over SQLite-WAL, and routes reads/writes through the ``/hooks/*``
endpoints. Content stays on the real filesystem; the coordinator holds MESI
state + content-hash + version only.

The façade scaffolding (Unit 1) is spawn-with-strict enablement, per-instance
identity (fork-safe), and the fail-closed degrade contract. The sequential
read/write/reacquire contract (Unit 2) builds on it: :meth:`CoherentVolume.read`
registers a SHARED view, :meth:`CoherentVolume.write` acquires EXCLUSIVE (or
fails closed on a stale-view deny), and :meth:`CoherentVolume.reacquire`
recovers from the sticky strict deny. The ``install()`` shim (Unit 3) is next.

**A compare-and-swap commit lands after it is recorded (#670, #248).** A
compare-and-swap (``write_cas``, ``write_cas_at``, ``atomic_publish``,
``commit_if_basis``) is confirmed at the coordinator first and renamed over the
file afterwards. A plain :meth:`CoherentVolume.write` from another volume made
between the two would be overwritten by that rename while both calls reported
success, so every ``write()`` asks the coordinator to refuse it inside that
window. The Python coordinator refuses it, on the files it holds strict, with
:class:`~ccs.core.exceptions.CommitLanding` and nothing written, until the
commit's bytes land, a later commit moves the version, or the commit-landing
bound passes. The committer's own writes are never refused by its own commit.
The Node coordinator, and Python coordinators from before the guard, admit
such a write as before; :attr:`CoherentVolume.guards_commit_landing` says which
kind the volume attached to.
"""

from __future__ import annotations

import builtins
import contextlib
import errno
import hashlib
import io
import logging
import os
import secrets
import threading
import time
import urllib.error
import uuid
import warnings
import weakref
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass, replace
from pathlib import Path, PurePosixPath
from typing import Literal, NamedTuple, TypeVar

from ccs.adapters._epoch_tokens import EpochTokens, answered_epoch, epoch_field, lowest_epoch
from ccs.adapters.claude_code.coordinator_server import (
    parse_agent_id,
    session_to_agent_id,
    validate_path,
    write_start_policy,
)
from ccs.adapters.claude_code.epoch_wire import EPOCH_TOKEN_FIELD, WANT_EPOCH_FIELD
from ccs.adapters.claude_code.lifecycle import (
    LifecycleConfig,
    connect_or_spawn,
    running_coordinator_port,
)
from ccs.adapters.claude_code.new_files_wire import (
    FILE_IS_NEW,
    FILE_IS_RECORDED,
    FILE_IS_UNTRACKED,
    MUST_BE_NEW_FIELD,
    NEW_FILES_KEY,
)
from ccs.adapters.claude_code.policy import PolicyMatchContext, TrackedArtifactPolicy
from ccs.adapters.claude_code.regular_file import NotRegularFile
from ccs.adapters.claude_code.service_mark import runs_as_service, why_none_is_started
from ccs.adapters.claude_code.state_dir import check_coherence_dir, is_state_name
from ccs.adapters.claude_code.workspace_files import (
    read_workspace_file,
    remove_workspace_file,
    replace_workspace_file,
    stage_workspace_file,
)
from ccs.cli._coherence_client import (
    NODE_BACKEND,
    PRINCIPAL_REFUSED_AGAIN,
    CoordinatorDeparted,
    CoordinatorEndpoint,
    CoordinatorUnavailable,
    PrincipalClaim,
    PrincipalRecovery,
    RemoteCoordinatorConfig,
    caller_principal_headers,
    claim_caller_principal,
    coordinator_backend,
    decide_principal_recovery,
    escape_nonprintable,
    http_status_from_error,
    principal_refusal_message,
    principal_refusal_reason_in,
    resolve_endpoint,
)
from ccs.cli._coherence_client import (
    get as _coordinator_get,
)
from ccs.cli._coherence_client import (
    post as _coordinator_post,
)
from ccs.coordinator.backend_selection import check_joined_backend
from ccs.coordinator.fold_merge import index_key_of
from ccs.coordinator.service import BASIS_MAX_MEMBERS
from ccs.coordinator.sqlite_registry import StoreHeldError
from ccs.core.basis import (
    ANSWER_PROCEED,
    NAME_KIND_FILE,
    NAME_KIND_KEY,
    BasisCheckAnswer,
    BasisCommitAnswer,
    BasisMember,
    CommittedTarget,
    EffectBasisMember,
    TargetRefusal,
    epochs_from_wire,
)
from ccs.core.disk_spelling import native_spelling
from ccs.core.effect_wire import (
    BeginOutcome,
    SettleOutcome,
    begin_outcome_from_wire,
    record_answer_from_wire,
    settle_outcome_from_wire,
)
from ccs.core.exceptions import (
    CALLER_PRINCIPAL_CLAIMED_REASON,
    CAS_UNISSUABLE_REASON,
    COMMIT_LANDING_REASON,
    COMMIT_UNCONFIRMED_REASON,
    EFFECT_INPUT_INVALID_REASON,
    EFFECT_RECONCILER_INVALID_KIND,
    EFFECT_RECORD_UNSUPPORTED_REASON,
    EPOCH_REFUSAL_REASONS,
    GIVER_FENCED_REASON,
    HANDOFF_NOT_GIVER_REASON,
    HANDOFF_NOT_LIVE_REASON,
    HANDOFF_NOT_SUCCESSOR_REASON,
    NEW_FILE_ON_DISK_REASON,
    NEW_FILE_RECORDED_REASON,
    NEW_FILE_UNCHECKED_REASON,
    NEW_FILE_UNTRACKED_REASON,
    OCC_CALLER_TRANSIENT_REASON,
    OCC_IS_SHARED_OR_INVALID_ONLY_REASON,
    OTHER_HOLDER_REASON,
    SPLIT_PAIR_REASON,
    STALE_READ_GENERATION_REASON,
    UNAVAILABLE_REASON,
    VERSION_MISMATCH_REASON,
    VIEW_WEDGED_REASON,
    WORKSPACE_STATE_KIND,
    BackendBindRefused,
    BasisCheckAbsent,
    CallerPrincipalRefused,
    CasRetriesExhausted,
    CasUnissuable,
    CasVersionConflict,
    CoherenceDegradedWarning,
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
    HandoffPathsInvalid,
    InternalConcurrencyError,
    LinkOutOfManaged,
    OtherHolder,
    PolicyFileRefused,
    PublishMaterializationError,
    RedirectRefused,
    RefuseModeUnsupported,
    RemoteAuthFailed,
    StaleView,
    ViewWedged,
    WorkspacePathRefused,
    _is_handler_failure_reason,
)
from ccs.core.fence import confirmed_generation
from ccs.core.path_fold import FOLD_TABLE_UNICODE_VERSION, FoldProfile, tidy_path
from ccs.core.types import EffectBeginRefused, EffectRecord
from ccs.core.unconfirmed_reads import UnconfirmedReads, unconfirmed_registration

logger = logging.getLogger(__name__)

__all__ = [
    "CasCommitResult",
    "CoherentVolume",
    "HandoffGrantResult",
    "HandoffTransferResult",
    "HandoffVerbResult",
    "HandoffWinOutcome",
    "WriteResult",
    "coherent_workspace",
    "install",
    "uninstall",
]


class _ReadResult(NamedTuple):
    """What one coordinator-mediated read yields. Named rather than a bare
    tuple because two of its fields are int-shaped and adjacent
    (``version`` and ``owner_generation``), so a positional transposition would
    type-check in one direction while silently swapping a value comparand for
    an authority one."""

    data: bytes
    version: int
    stale_denied: bool
    owner_generation: int | None
    #: The pre-read classified this instance as WITHOUT a standing grant on the
    #: current version (the ``status == "stale"`` shape — a warn-mode re-grant
    #: or a strict deny). The effect fence reads this: a caller whose grant did
    #: not stand at re-validate must HOLD even when the ``(version,
    #: owner_generation)`` pair is unchanged, because a peer's write-claim
    #: acquire preempts a holder while moving NEITHER comparand.
    stale_status: bool
    #: The coordinator reported that ``data`` is NOT the content it records at
    #: ``version`` (``hash_differs``, on either response shape). Together with
    #: ``stale_denied`` this names the split pair a read inside a peer's
    #: commit→disk window produces: old bytes under the new version. ``False``
    #: also covers a coordinator holding no recorded hash to compare against:
    #: only :attr:`content_unrecorded` tells the two apart.
    content_differs: bool
    #: The answer carried a ``registration`` key. Set only on a read that asked
    #: for one (:meth:`CoherentVolume.read_for_basis`,
    #: :meth:`CoherentVolume.read_with_version_generation`); an admitted answer
    #: that reports a version without the key comes from a coordinator that does
    #: not serve the basis check.
    registration_reported: bool = False
    #: The registration the answer reported: the token of the row the version
    #: was read from, or ``None`` when it reported ``null`` (the coordinator
    #: records no content for the file) or none at all.
    registration: str | None = None
    #: The coordinator epoch the answer carried, asked for over https only.
    epoch: str | None = None
    #: ``epoch``, or its absence, is that of ``version`` with ``data`` as its
    #: content (:meth:`CoherentVolume._epoch_stands`).
    epoch_stands: bool = False
    #: The file the read opened, as the volume keys what it keeps per path. The
    #: path the caller gave can name another file by the time the answer is in.
    key: str = ""

    @property
    def split_pair(self) -> bool:
        """The coordinator refused this read AND said ``data`` is not its content
        at ``version``: a pair no caller may CAS from, so the public reads refuse
        it and the read does not advance the foreign-edit baseline (a path's
        first read still records one; see :meth:`_read_with_version`)."""
        return self.stale_denied and self.content_differs

    @property
    def content_unrecorded(self) -> bool:
        """The coordinator said it records no content for the file: a ``null``
        registration beside a generation. The generation is what shows it has a
        row; a file it has no row for also answers ``null``, and that says
        nothing. ``False`` covers "it did not say" too, so read this with
        :attr:`confirmed_generation`, which is ``None`` there."""
        return self.registration_reported and self.registration is None and self.owner_generation is not None

    @property
    def confirmed_generation(self) -> int | None:
        """``owner_generation``, but ``None`` when the answer does not say
        whether the coordinator records content for the file. A coordinator
        older than the registration never says, so a file it records nothing
        for would look like one that matches: the fence holds on ``None``."""
        return self.owner_generation if self.registration_reported else None


class _CommitNotAnswered(Exception):
    """A strict commit leg's request (see :func:`_is_commit_leg`) that got no
    usable answer, or an HTTP 5xx, which says nothing of whether the work
    behind it ran. :meth:`CoherentVolume._post` raises it in place of
    ``CoordinatorUnreachable`` or the plain error of a status, and the
    commit leg's caller turns it into its own typed error, because a commit
    that reached the coordinator may have landed. Private: it never leaves
    the volume.

    ``never_sent`` is True only when the coordinator cannot have recorded
    the commit: the client marked the request never sent, or the coordinator
    refused it for its principal and the re-claim got no answer. Anything
    else, a malformed or non-object answer and a 5xx included, counts as
    delivered. ``detail`` names the request and what failed, from the
    client's own text; ``status`` is the 5xx's code, ``None`` when there was
    no answer; ``__cause__`` is the client's error, when there was one, and
    never the ``HTTPError`` of a status."""

    def __init__(self, detail: str, *, never_sent: bool, status: int | None = None) -> None:
        super().__init__(detail)
        self.detail = detail
        self.never_sent = never_sent
        self.status = status


class _Sent(NamedTuple):
    """What one POST from :meth:`CoherentVolume._send` yielded: the 2xx body,
    or the typed reason of a caller-principal refusal left to the caller's
    recovery (R20). Both ``None`` after any other failure, which already went
    through ``on_error`` (degrade mode only — strict raised)."""

    body: dict | None
    principal_refusal: str | None


class _ReleaseFailure(NamedTuple):
    """Why a release request of :meth:`CoherentVolume.release` or
    :meth:`CoherentVolume.close` did not confirm: the error a strict volume
    raises for it, the failure that error chains to, whether the answer
    reported the grant still held, whether ``_post`` already counted a
    degradation for it (degrade mode, a request with no answer), and whether
    the volume's local coordinator is gone (the connect was refused, or the
    client sent nothing because the coordinator it attached to has exited or
    been replaced, #503) with nothing answering earlier in the same close."""

    error: type[CoherenceError]
    cause: BaseException | None = None
    held: bool = False
    already_warned: bool = False
    nobody_listening: bool = False


def _read_release_answer(resp: object) -> dict | _ReleaseFailure:
    """``resp`` when a release's answer can be read (``ok: true``, or an
    account of each grant), else why it confirms nothing. ``None`` as ``resp``
    is a degrade-mode request ``_post`` already warned about. A
    watchdog-degraded answer reads ``ok: true`` whether or not the release ran,
    so it confirms nothing."""
    if resp is None:
        return _ReleaseFailure(CoordinatorUnreachable, already_warned=True)
    if not isinstance(resp, dict) or resp.get("degraded"):
        return _ReleaseFailure(CoherenceError)
    if _is_failure_envelope(resp):
        return _ReleaseFailure(CoordinatorFailed)
    if resp.get("ok") is True or isinstance(resp.get("grants"), list):
        return resp
    return _ReleaseFailure(CoherenceError)


def _confirms_end(resp: object) -> bool:
    """Whether the answer to a session-stop carrying ``ended`` confirms that
    the attempt it named is over (#525): an answer :func:`_read_release_answer`
    can read that reports no grant still held. The coordinator keeps every
    record of an attempt that still holds a grant, so that answer ends nothing.
    A coordinator that predates the flag answers as to any stop, and its
    records stay as they always did."""
    answer = _read_release_answer(resp)
    if isinstance(answer, _ReleaseFailure):
        return False
    if answer.get("ok") is True:
        return True
    return not any(isinstance(grant, dict) and grant.get("held") is True for grant in answer["grants"])


def _is_commit_leg(endpoint_path: str, payload: dict) -> bool:
    """Whether a request is a commit leg: write()'s ``success: true``
    post-edit (not the release it sends on the same route), the
    compare-and-swap of ``write_cas`` and ``write_cas_at``,
    ``atomic_publish``'s batch commit, ``commit_if_basis``'s commit under a
    basis, or an effect begin or settle. Whether one of these reached the
    coordinator decides what a strict volume raises when it gets no answer or
    an HTTP 5xx. Classified
    here, by route, rather than by a keyword each caller passes, so every
    call keeps ``_post``'s two-argument shape, which stand-ins for ``_post``
    rely on."""
    if endpoint_path in ("/hooks/post-edit-cas", "/session/commit_all", _BASIS_COMMIT_ROUTE):
        return True
    if endpoint_path in _EFFECT_WRITE_ROUTES:
        return True
    return endpoint_path == "/hooks/post-edit" and payload.get("success") is True


# R9: the bound on write()'s best-effort release of its grant after its commit
# got no answer. Against a silent coordinator that commit already cost a full
# client timeout; the release must not cost a second one, on the caller and on
# the MCP server's event loop.
_GRANT_RELEASE_TIMEOUT_SEC = 1.0


# Plan Unit 6 (R6): client-side bound on the OCC re-mint→re-commit loop in
# :meth:`CoherentVolume.write_cas`. Mirrors ``SyncStrategy.max_cas_retries``
# (the in-process library knob) — the HTTP path runs its own bounded loop via
# ``_remint()`` + a fresh hash-checked read rather than the
# ``AgentRuntime``/``SyncStrategy`` loop (which governs only the in-process
# library path). Bounds TWO independent failure modes, both fail-closed:
#
# - Total commit (CAS POST) attempts is ``MAX_CAS_REACQUIRES + 1`` (initial +
#   retries); on exhaustion ``write_cas`` raises
#   :class:`~ccs.core.exceptions.CasRetriesExhausted` (a typed terminal, never
#   a silent drop). A stale-denied comparand read never POSTs, so it does NOT
#   consume this budget.
# - CONSECUTIVE stale-denied comparand reads are bounded at
#   ``MAX_CAS_REACQUIRES + 1``, WITH a capped-exponential wait between re-reads
#   (the transient clears on a peer's progress, so the poll yields to it — see
#   ``DENIED_READ_BACKOFF_BASE_SEC``); on exhaustion ``write_cas`` raises
#   :class:`~ccs.core.exceptions.CoherenceError` (a view that never clears —
#   wedged coordinator / perpetually lagging disk — must not spin). A clean
#   read resets the streak.
MAX_CAS_REACQUIRES = 8

# A stale-denied comparand read has two causes. One is LOCAL and clears on the
# ``_remint()`` alone (this instance is ``INVALID``). The other is a TRANSIENT that
# clears only on ANOTHER writer's progress: the window between a peer's confirmed
# CAS and its ``_atomic_write`` landing on disk. Because the second cause is the one
# a streak is made of, the denied-read retry must WAIT, not spin.
# Polling it with no delay made the streak bound a proxy for CPU scheduling luck
# rather than for a wedged view: measured, 9 undelayed re-reads burn through in
# ~37ms of wall clock, so a peer descheduled inside that window (routine on a
# loaded 2-vCPU CI runner) wedged the loser even though the view would have
# cleared moments later. Worse, the undelayed loser COMPETES for CPU with
# the very peer whose disk write unblocks it. A capped-exponential wait between
# denied re-reads yields to that peer and denominates the bound in time, so the
# streak still fails closed on a genuinely never-clearing view (foreign edit,
# wedged coordinator) without going red on scheduler jitter.
# The schedule below bounds ONE streak (8 waits, 212ms). A clean read resets the
# streak, so a single ``write_cas`` call that alternates streaks with lost CAS races
# can traverse up to ``MAX_CAS_REACQUIRES + 1`` of them — the per-call wait is
# bounded, but by ~1.9s in aggregate, not by one schedule.
DENIED_READ_BACKOFF_BASE_SEC = 0.002
DENIED_READ_BACKOFF_CAP_SEC = 0.05

PRINCIPAL_CLAIM_NOT_ATTEMPTED = "not_attempted"
"""What :attr:`CoherentVolume.principal_claim_outcome` reads while no claim
has been made for the session: before attach, after an attach that reached no
coordinator, and in a forked child until it re-attaches. The fifth arm beside
the four a claim itself can settle (``PrincipalClaim.outcome``)."""

PrincipalClaimOutcome = Literal["bound", "unsupported", "refused", "unconfirmed", "not_attempted"]
#: What :meth:`CoherentVolume.write` does to a managed file another agent holds.
OnHeld = Literal["displace", "refuse"]


def denied_read_backoff_sec(refusals: int) -> float:
    """The wait before the next read after ``refusals`` consecutive refused
    reads (counted from 1): capped-exponential from the base to the cap.

    ``write_cas`` and ``WorkspaceVersioner``'s restore leg both wait on this
    schedule for the same transient, a peer's commit still reaching disk. Each
    caller keeps its own count: ``write_cas`` resets its streak on a clean read,
    and a restore leg counts refusals across its whole budget."""
    return min(
        DENIED_READ_BACKOFF_BASE_SEC * (2 ** (refusals - 1)),
        DENIED_READ_BACKOFF_CAP_SEC,
    )


# SB-23 content-CAS deny message. Byte-stable (no path/hash interpolation) so a
# model's retry loop sees identical text each attempt (KTD-P), and distinct from
# the coordinator's INVALID-deny prose so the two are not conflated.
_STALE_WRITE_DENY_REASON = (
    "stale write blocked: the file on disk changed since this view was read "
    "(out-of-band edit). reacquire() and rebuild the write from the fresh bytes."
)

# SB-18 atomic-publish HELD message. Byte-stable (no path/version interpolation)
# so a model's retry loop sees identical text each attempt (KTD-P). The specific
# member drift travels on StaleView.expected_version / .current_version instead.
_PUBLISH_HELD_REASON = (
    "atomic publish held: a peer committed a member of this write-set since it "
    "was read, so the batch was NOT published (all-or-nothing — no file was "
    "written). reacquire() and rebuild the publish from the fresh versions."
)

#: The same hold when the coordinator refused the batch over the coordinator
#: epoch it names. No peer need have committed, and one member read again is not
#: enough: the batch names the oldest of its members' numbers.
_PUBLISH_EPOCH_HELD_REASON = (
    "atomic publish held: a member of this write-set was read under an old "
    "coordinator epoch, or this volume holds no epoch for the version the batch "
    "names, so the batch was NOT published (all-or-nothing — no file was "
    "written). reacquire() every member that is on disk and rebuild the publish "
    "from what that returns. Name version 0 for a file that must not exist yet. "
    "A file the coordinator does not track brings no epoch: have it tracked and "
    "then read it again, or leave it out."
)

#: The same hold when the member was expected to be new and somebody else was
#: quicker. There may be no file here to reacquire.
_PUBLISH_NOT_NEW_HELD_REASON = (
    "atomic publish held: a file this batch expected to be new is being written, "
    "or has been recorded, by another agent, so the batch was NOT published "
    "(all-or-nothing — no file was written). Look for the file: if it is there, "
    "read it and name the version that read returns; if it is not, publish again."
)

#: What the coordinator says of a file a batch expects to be new, as the reason
#: the batch is refused for. ``new`` is the one word that lets it go on.
_NOT_NEW_REASONS: dict[str, str] = {
    FILE_IS_RECORDED: NEW_FILE_RECORDED_REASON,
    FILE_IS_UNTRACKED: NEW_FILE_UNTRACKED_REASON,
}

# The committer's own branch of every compare-and-swap commit's
# CommitUnconfirmed (#670), the rule the MCP swg_write_cas next step gives. A
# commit recorded at the coordinator whose bytes never reached disk refuses
# other sessions' plain writes until the commit-landing bound passes, but
# never the committer's own: its plain write() of the bytes heals the file.
# The commit may instead never have reached the coordinator, which the
# committer cannot tell, and a peer may have committed since. Landed, the
# peer's bytes come back from the re-read, and nothing refuses a plain write
# over them, so they go to a merge and a compare-and-swap. Still landing, the
# peer's commit refuses the committer's write with CommitLanding on a guarding
# coordinator, whose text then applies; a coordinator that does not guard
# (the Node one, or a Python one from before the guard) admits that write and
# the peer's bytes overwrite it, so there the committer waits out the bound
# before writing. The second form is a multi-member publish's, whose members
# are each such a commit.
_OWN_CAS_UNLANDED_BRANCH = (
    "If a re-read returns bytes that are neither yours nor exactly the bytes "
    "your change was based on, someone else committed: merge your change into "
    "them and compare-and-swap at the version that read returned. If a re-read "
    "is refused, or returns exactly the bytes your change was based on, and "
    "this volume's guards_commit_landing is True, write your bytes now with a "
    "plain write() from this volume: your own commit does not hold it back. If "
    "that write() raises CommitLanding, another session's commit is landing: "
    "follow its message instead. If guards_commit_landing is not True, wait "
    "about a second between reads, for up to about a minute, before you write."
)
_OWN_PUBLISH_UNLANDED_BRANCH = (
    "If a re-read of a member returns bytes that are neither the publish's nor "
    "exactly the bytes this publish was based on for it, someone else "
    "committed: merge the publish's change into them and compare-and-swap at "
    "the version that read returned. If a re-read of a member is refused, or "
    "returns exactly the bytes this publish was based on for it, and this "
    "volume's guards_commit_landing is True, write the bytes this publish sent "
    "for it now with a plain write() from this volume: the publish's own commit "
    "does not hold it back. If that write() raises CommitLanding, another "
    "session's commit is landing: follow its message instead. If "
    "guards_commit_landing is not True, wait about a second between reads, for "
    "up to about a minute, before you write."
)

# What a multi-member atomic_publish raises (CommitUnconfirmed) when the batch
# commit is not confirmed, or is answered with nothing this client can
# classify: whether it landed at the coordinator is unknown, and CAS-first
# means no member touched disk. Built from constants — no coordinator text.
_PUBLISH_UNCONFIRMED_MESSAGE = (
    "atomic_publish commit was not confirmed (the coordinator answered that "
    "its commit is unconfirmed); whether the batch landed at the coordinator "
    "is unknown, and no file was written. Re-read every member, and retry only "
    "if the publish is absent. " + _OWN_PUBLISH_UNLANDED_BRANCH
)
_PUBLISH_UNCLASSIFIABLE_MESSAGE = (
    "atomic_publish commit was answered with no outcome this client can "
    "classify (not a win, and no reason); whether the batch landed at the "
    "coordinator is unknown, and no file was written. Re-read every member, "
    "and retry only if the publish is absent. " + _OWN_PUBLISH_UNLANDED_BRANCH
)


def _coordinator_answered(status: int | None) -> str:
    """How an unconfirmed commit's message says what the coordinator answered:
    nothing usable, or an HTTP 5xx named by its code alone."""
    return "gave no usable answer" if status is None else f"answered with HTTP {status}"


def _publish_unanswered_message(status: int | None = None) -> str:
    """What a multi-member atomic_publish raises
    (:class:`~ccs.core.exceptions.CommitUnconfirmed`) when its batch commit
    got no usable answer, or an HTTP 5xx ``status``, and may have reached the
    coordinator (strict), or degrade mode already warned about the failure:
    the outcome is unknown either way. Built from constants and the status
    code — no coordinator text."""
    return (
        f"atomic_publish commit could not be confirmed: the coordinator {_coordinator_answered(status)}, "
        "so whether the batch landed at the coordinator is unknown, and no file "
        "was written. Re-read every member, and retry only if the publish is "
        f"absent. {_OWN_PUBLISH_UNLANDED_BRANCH}"
    )


#: The snapshot-session and handoff routes, none of which the Node coordinator
#: serves. Either coordinator answers 404 only from its router, for a route it
#: does not serve, so a 404 on one of these means nothing ran.
_SESSION_AND_HANDOFF_ROUTES = frozenset({
    "/session/begin", "/session/commit_all",
    "/handoff/transfer", "/handoff/accept", "/handoff/decline", "/handoff/withdraw",
})


def _route_not_served_message(route: str) -> str:
    """What a request to ``route`` raises when the coordinator answers it 404."""
    return (
        f"the coordinator does not serve {route} (HTTP 404), so nothing ran and a retry "
        "gets the same answer. The Node coordinator has no snapshot sessions or handoffs."
    )


_BASIS_CHECK_ROUTE = "/basis/check"
_BASIS_COMMIT_ROUTE = "/basis/commit"
#: The basis routes, which only the Python coordinator serves. Kept apart from
#: the session and handoff routes: a 404 here raises
#: :class:`~ccs.core.exceptions.BasisCheckAbsent`, its own type and text.
_BASIS_ROUTES = frozenset({_BASIS_CHECK_ROUTE, _BASIS_COMMIT_ROUTE})

#: Why the basis calls refuse silence: an input nobody confirmed is never
#: taken for one that did not move.
_ONLY_PYTHON_SERVES_BASIS = (
    "Only the Python coordinator serves the basis check; the Node coordinator and "
    "older Python coordinators do not."
)


def _basis_route_not_served_message(route: str) -> str:
    """What a basis request raises (:class:`~ccs.core.exceptions.BasisCheckAbsent`)
    when the coordinator answers it 404: it does not serve the route, so
    nothing ran."""
    return (
        f"the coordinator does not serve {route} (HTTP 404), so it cannot answer for a "
        f"basis: nothing ran, and a retry gets the same answer. {_ONLY_PYTHON_SERVES_BASIS}"
    )


_EFFECT_BEGIN_ROUTE = "/hooks/effect-begin"
_EFFECT_SETTLE_ROUTE = "/hooks/effect-settle"
_EFFECT_RECORD_ROUTE = "/hooks/effect-record"
#: The routes that write an effect record: a commit leg each (see
#: :func:`_is_commit_leg`), since an answer lost after sending may follow a
#: record that landed.
_EFFECT_WRITE_ROUTES = frozenset({_EFFECT_BEGIN_ROUTE, _EFFECT_SETTLE_ROUTE})
#: The effect routes, which only the Python coordinator serves: a 404 on one
#: raises :class:`~ccs.core.exceptions.EffectRecordUnsupported`, and its 400
#: carries the refused input.
_EFFECT_ROUTES = _EFFECT_WRITE_ROUTES | {_EFFECT_RECORD_ROUTE}
_EFFECT_VERBS = {_EFFECT_BEGIN_ROUTE: "begin", _EFFECT_SETTLE_ROUTE: "settle"}


def _effect_not_served_message(route: str) -> str:
    """What an effect request raises
    (:class:`~ccs.core.exceptions.EffectRecordUnsupported`) when the
    coordinator does not serve its route or keeps no effect records."""
    return (
        f"the coordinator keeps no effect records for {route} (it does not serve the "
        "route, or its registry keeps none), so nothing ran and nothing was recorded. "
        "Only the Python coordinator serves the effect routes, on a registry that keeps "
        "effect records."
    )


def _effect_not_recorded_message(route: str, detail: str) -> str:
    """What a strict begin or settle raises
    (:class:`~ccs.core.exceptions.CoordinatorUnreachable`) when it never left
    this client. ``detail`` is the client's own text, never the coordinator's."""
    return (
        f"the effect {_EFFECT_VERBS[route]} did not land: the coordinator did not "
        f"record it ({detail}). Nothing changed; do not run the effect on this answer."
    )


def _effect_unconfirmed_message(route: str) -> str:
    """What a begin or settle raises
    (:class:`~ccs.core.exceptions.CommitUnconfirmed`) when it may have landed:
    no usable answer after the request may have arrived, an HTTP 5xx, the
    coordinator's outcome-unknown answer, or an answer this client cannot
    read. Built from constants: no coordinator text."""
    if route == _EFFECT_BEGIN_ROUTE:
        return (
            "the effect begin could not be confirmed: the coordinator may have recorded "
            "the key, so whether it is recorded is unknown. Do not run the effect on this "
            "answer. Begin again with the same key. If the key is recorded, that begin "
            "answers its record, effect_outcome_unknown for a record still unknown, and the "
            "record cannot tell this begin from an earlier begin of the key that may have "
            "run the effect: that answer never means the effect did not run."
        )
    return (
        "the effect settle could not be confirmed: the coordinator may have recorded the "
        "outcome, so whether it did is unknown. Do not run the effect under this key any "
        "more, whatever its record shows later: this settle may still land. Only once the "
        "effect's latest key is settled rejected may you begin its next retry key: its first "
        "key plus /2 for the first retry, then /3 in its place. One case differs: when the "
        "begin of that rejected key answered durable=False, begin the effect's first key "
        "instead, on a store that keeps its records. Read the key's record before settling "
        "again: a key already settled refuses a second settle."
    )


#: What a record read raises when it got no answer it can read: degrade mode
#: warned of the failure, the coordinator could not read the record in time,
#: or the answer is one this client cannot classify.
_EFFECT_RECORD_UNREAD_MESSAGE = (
    "the effect record could not be read: the coordinator gave no record this client "
    "can read, so nothing is known about the key. Nothing changed; read it again."
)


def _effect_input_refusal(body: dict | None) -> EffectInputInvalid | None:
    """The :class:`~ccs.core.exceptions.EffectInputInvalid` an effect route's
    400 carries, or ``None`` for any other 400. The coordinator's text is
    escaped: it names the refused input's bound, never its value."""
    if not isinstance(body, dict) or body.get("reason") != EFFECT_INPUT_INVALID_REASON:
        return None
    name, error = body.get("input"), body.get("error")
    if not isinstance(name, str) or not isinstance(error, str):
        return None
    return EffectInputInvalid(escape_nonprintable(name), escape_nonprintable(error))


def _effect_route_refusal(route: str, status: int, body: dict | None) -> CoherenceError | None:
    """What an effect route's HTTP refusal raises in both ``on_error`` modes:
    its 400's refused input, or its 404's unsupported store. Either way the
    coordinator answered and nothing ran. ``None`` for any other answer."""
    if route not in _EFFECT_ROUTES:
        return None
    if status == 404:
        return EffectRecordUnsupported(_effect_not_served_message(route))
    return _effect_input_refusal(body) if status == 400 else None


def _is_effect_unsupported(resp: object) -> bool:
    """Whether ``resp`` is the answer of a coordinator whose registry keeps no
    effect records."""
    return isinstance(resp, dict) and resp.get("reason") == EFFECT_RECORD_UNSUPPORTED_REASON


_Outcome = TypeVar("_Outcome", BeginOutcome, SettleOutcome)


def _effect_write_answer(decode: Callable[[object], _Outcome], resp: object, route: str) -> _Outcome:
    """The outcome a begin or settle answered. Anything else may follow a
    record that landed: the coordinator's outcome-unknown answer, its failure
    envelope, a reason outside the outcome's set, or a body this client
    cannot read, so each raises ``CommitUnconfirmed``."""
    if _is_effect_unsupported(resp):
        raise EffectRecordUnsupported(_effect_not_served_message(route))
    try:
        return decode(resp)
    except ValueError:
        raise CommitUnconfirmed(_effect_unconfirmed_message(route)) from None


def _stale_as_passed(outcome: BeginOutcome, passed_as: dict[str, EffectBasisMember]) -> BeginOutcome:
    """``outcome`` with each stale member as the caller passed it, path and
    ``name_kind`` alike, so the caller reads again the path it holds; a
    member the request did not send is kept as answered."""
    if not isinstance(outcome, EffectBeginRefused) or not outcome.stale_members:
        return outcome
    passed = tuple(passed_as.get(member.path, member) for member in outcome.stale_members)
    return replace(outcome, stale_members=passed)


def _is_link_loop(path: Path) -> bool:
    """Whether following ``path`` runs into a link that loops. From Python
    3.13 a non-strict resolve stops at such a link instead of raising, so the
    loop shows only when the result is followed."""
    try:
        os.stat(path)
    except OSError as exc:
        return exc.errno == errno.ELOOP
    return False


def _member_path_refused(index: int, why: str) -> EffectInputInvalid:
    """A basis member path no read of the volume names, refused by its place
    in the basis; the text never repeats the path."""
    return EffectInputInvalid("basis", f"basis[{index}] names a path {why}, so no read of this volume reaches it")


def _effect_record_answer(resp: object) -> EffectRecord | None:
    """The record a read answered, ``None`` for a key with no record (never
    begun, or its record lost), or the
    raise for an answer that says nothing about the key. This route's
    ``degraded`` answer covers a read the coordinator cut short and one that
    failed inside it, so it raises as the failure envelope does: nothing ran,
    and the same read may be sent once more.
    ``resp`` is ``None`` only after degrade mode warned of its failure."""
    if _is_effect_unsupported(resp):
        raise EffectRecordUnsupported(_effect_not_served_message(_EFFECT_RECORD_ROUTE))
    if _is_failure_envelope(resp) or (isinstance(resp, dict) and resp.get("degraded")):
        raise CoordinatorFailed(_EFFECT_RECORD_UNREAD_MESSAGE)
    try:
        return record_answer_from_wire(resp)
    except ValueError:
        raise CoherenceError(_EFFECT_RECORD_UNREAD_MESSAGE) from None


def _basis_detached_message(verb: str) -> str:
    """What a basis or effect call raises on a volume with no coordinator
    attached, in both ``on_error`` modes: a degrade volume's best-effort mode
    has no answer to give for a basis or an effect record."""
    return (
        f"this CoherentVolume has no coordinator attached, so it cannot {verb}: no "
        "coordinator can confirm it, and silence is never taken for unchanged. Nothing "
        "was sent."
    )


def _no_confirmed_version_message(rel: str) -> str:
    """What :meth:`CoherentVolume.read_for_basis` raises when its read
    confirmed no version: an untracked file, or an answer that confirmed
    nothing (none, degraded, a failure), which degrade mode already warned of."""
    return (
        f"cannot record a basis member for {rel}: the coordinator confirmed no version "
        "for it (it does not track the file, or its answer did not confirm the read), "
        "and a member records only a confirmed version."
    )


def _basis_read_refused_message(rel: str) -> str:
    """What :meth:`CoherentVolume.read_for_basis` raises
    (:class:`~ccs.core.exceptions.StaleView`) for a read the coordinator
    refused over bytes it does record: this volume's view is invalid."""
    return (
        f"cannot record a basis member for {rel}: the coordinator refused the read, so "
        "this volume's view of the file is not current. reacquire() and read it again."
    )


def _registration_not_reported_message(rel: str) -> str:
    """What :meth:`CoherentVolume.read_for_basis` raises
    (:class:`~ccs.core.exceptions.BasisCheckAbsent`) for an admitted read
    that reports a version but no registration."""
    return (
        f"cannot record a basis member for {rel}: the coordinator answered the read "
        "without a registration, so it does not serve the basis check. Only the Python "
        "coordinator serves it; the Node coordinator and older Python coordinators do not."
    )


def _no_content_recorded_message(rel: str) -> str:
    """What :meth:`CoherentVolume.read_for_basis` raises when the coordinator
    reports a ``null`` registration: it records no content for the file, and
    this read could not record it either (an edit was started and not committed,
    or an older coordinator records content only at a commit). Retrying alone
    never clears it, so the text names what does."""
    return (
        f"cannot record a basis member for {rel}: the coordinator holds no content for "
        "the file yet, so its version vouches for no bytes and it reports no "
        "registration to record. Reading again does not change that: a commit of the "
        "file through the coordinator (write(), write_cas or write_cas_at) records its "
        "content, and a read after that commit records the member. If another session "
        "is editing the file, wait for its commit instead of writing."
    )


#: What a basis check raises when degrade mode already warned that its request
#: got no usable answer (none, a 4xx or a 5xx).
_BASIS_CHECK_UNANSWERED_MESSAGE = (
    "the basis check got no answer this volume can use (on_error='degrade' warned "
    "of the failure), so nothing is known about the inputs and the check is not "
    "taken as unchanged. Check again once the coordinator answers."
)
#: What a basis check raises for an answer it cannot classify.
_BASIS_CHECK_UNCLASSIFIABLE_MESSAGE = (
    "the basis check was answered with nothing this client can classify (no "
    "proceed or hold it can read), so nothing is known about the inputs and the "
    "check is not taken as unchanged."
)


def _failed_basis_check_message(reason: str) -> str:
    """What a basis check raises (:class:`~ccs.core.exceptions.CoordinatorFailed`)
    when the coordinator answered it with its failure envelope. A check
    commits nothing, so one retry is safe. ``reason`` is the envelope's."""
    return (
        f"the coordinator answered the basis check with a failure ({reason}), so "
        "nothing was checked. Retry once after a short wait; if it fails the same "
        "way, report that the coordinator is failing."
    )


def _unconfirmed_proceed_message(paths: Sequence[str]) -> str:
    """What a basis check raises when a proceed does not confirm every member
    at the version recorded for it."""
    return (
        "the basis check answered proceed without confirming every member at the "
        f"version recorded for it ({', '.join(paths)}), so it is not taken as unchanged."
    )


def _unconfirmed_basis_commit_message(rel: str) -> str:
    """What a commit under a basis raises
    (:class:`~ccs.core.exceptions.CommitUnconfirmed`) when the coordinator
    answered that its outcome is unknown: the work may have won."""
    return (
        f"commit of {rel} under its basis was not confirmed (the coordinator answered "
        "that its outcome is unknown); whether it landed is unknown, and the write did "
        "not touch disk. Re-read the target, and retry only if the commit is absent. "
        f"{_OWN_CAS_UNLANDED_BRANCH}"
    )


def _unclassifiable_basis_commit_message(rel: str) -> str:
    """What a commit under a basis raises
    (:class:`~ccs.core.exceptions.CommitUnconfirmed`) for an answer it cannot
    classify: nothing says whether it landed."""
    return (
        f"commit of {rel} under its basis was answered with nothing this client can "
        "classify (no proceed or hold it can read); whether it landed is unknown, and "
        "the write did not touch disk. Re-read the target, and retry only if the "
        f"commit is absent. {_OWN_CAS_UNLANDED_BRANCH}"
    )


_DescribedMember = tuple[str, str, str | None]  # (path, door key, registration)


def _names_one_row(one: _DescribedMember, other: _DescribedMember) -> bool:
    """Whether two members reach one row as far as their descriptions show,
    by the coordinator's own repeat rule: the same path, two spellings it
    keys alike, or the same registration. One row carries one comparand."""
    (path, key, registration), (other_path, other_key, other_registration) = one, other
    return (
        path == other_path
        or key == other_key
        or (registration is not None and registration == other_registration)
    )


def _basis_target_held_for_writing_message(rel: str) -> str:
    """What a commit under a basis raises when the coordinator refused it
    because this volume's attempt holds the target for writing."""
    return (
        f"the coordinator refused the commit of {rel} under its basis: this volume's "
        f"attempt holds the file for writing ({OCC_IS_SHARED_OR_INVALID_ONLY_REASON}). "
        "Nothing was committed, and the write did not touch disk."
    )


def _publish_failed_message(reason: str) -> str:
    """What a multi-member atomic_publish raises
    (:class:`~ccs.core.exceptions.CommitUnconfirmed`) when the coordinator
    answered its batch commit with its failure envelope (#259): the work
    raised, possibly after the batch was recorded. A recorded batch moves the
    versions while the old bytes stay on disk, so the text says to judge by
    content. ``reason`` is the envelope's, an exception's type."""
    return (
        f"atomic_publish commit was answered with a coordinator failure ({reason}); "
        "whether the batch landed at the coordinator is unknown, and no file was "
        "written. Re-read every member, and retry only if the publish is absent: "
        "judge by the content read back, not the versions, which can move to this "
        f"batch while the old bytes are still on disk. {_OWN_PUBLISH_UNLANDED_BRANCH}"
    )


def _publish_not_recorded_message(detail: str) -> str:
    """What a strict multi-member atomic_publish raises
    (:class:`~ccs.core.exceptions.CoordinatorUnreachable`) when the
    coordinator cannot have recorded its batch commit. ``detail`` is the
    client's own text, never the coordinator's."""
    return (
        f"atomic_publish commit did not land: the coordinator did not record it "
        f"({detail}), and no file was written. Re-read every member before "
        "publishing again."
    )


def _unanswered_cas_message(rel: str, status: int | None = None) -> str:
    """What an OCC commit raises (:class:`~ccs.core.exceptions.CommitUnconfirmed`)
    when it got no usable answer, or an HTTP 5xx ``status``, and may have
    reached the coordinator, or, in degrade mode, when the failure already
    warned: whether it landed is unknown, and CAS-first means the bytes never
    touched disk. Built from constants and the status code — no coordinator
    text."""
    return (
        f"OCC commit of {rel} could not be confirmed: the coordinator {_coordinator_answered(status)}, "
        "so whether it landed is unknown, and the write did not touch disk. "
        f"Re-read, and retry only if it is absent. {_OWN_CAS_UNLANDED_BRANCH}"
    )


def _is_failure_envelope(resp: object) -> bool:
    """Whether ``resp`` is the coordinator's failure envelope, HTTP 200
    ``{"ok": false, "reason": "internal: <Type>"}``: what it answers when a
    route's work, or the caller-principal gate's store read, raised (#259)."""
    return (
        isinstance(resp, dict)
        and resp.get("ok") is False
        and _is_handler_failure_reason(resp.get("reason"))
    )


def _is_epoch_refusal(resp: object) -> bool:
    """Whether a commit was refused over the coordinator epoch it names. Such a
    refusal comes before any change, so a write grant the caller holds stands."""
    if not isinstance(resp, dict) or resp.get("ok") is not False:
        return False
    reason = resp.get("reason")
    return isinstance(reason, str) and (reason in EPOCH_REFUSAL_REASONS or reason == CAS_UNISSUABLE_REASON)


def _failed_cas_message(rel: str, reason: str) -> str:
    """What an OCC commit raises (:class:`~ccs.core.exceptions.CommitUnconfirmed`)
    when the coordinator answered it with its failure envelope: the work
    raised, possibly after the commit was recorded, so whether it landed is
    unknown, and CAS-first means the bytes never touched disk. A landed commit
    moves the version while the old bytes stay on disk, so the text says to
    judge by content. ``reason`` is the envelope's, an exception's type."""
    return (
        f"OCC commit of {rel} was answered with a coordinator failure ({reason}), "
        "so whether it landed is unknown, and the write did not touch disk. "
        "Re-read, and retry only if it is absent: judge by the content read back, "
        "not the version, which can move to this commit while the old bytes are "
        f"still on disk. {_OWN_CAS_UNLANDED_BRANCH}"
    )


def _failed_release_message(reason: str) -> str:
    """What a strict re-mint raises (:class:`~ccs.core.exceptions.CoordinatorFailed`)
    when the coordinator answered its release of an earlier attempt's write
    grant with its failure envelope (#401). A ``session-stop`` commits nothing
    and the re-mint raises before the operation's commit, so unlike a commit's
    envelope this is no unknown outcome, and one retry is safe. ``reason`` is
    the envelope's, an exception's type. Degrade mode warns
    :func:`_degraded_release_message` instead."""
    return (
        "coordinator answered the release of this volume's earlier write grant "
        f"with a failure ({reason}); the grant may still stand, and nothing was "
        "committed. Retry once after a short wait; if it fails the same way, "
        "report that the coordinator is failing."
    )


def _degraded_release_message(reason: str) -> str:
    """What degrade mode warns (:class:`~ccs.core.exceptions.CoherenceDegradedWarning`)
    when the coordinator answered a re-mint's release of an earlier attempt's
    write grant with its failure envelope (#401). Unlike the strict text it
    says nothing of the operation's outcome: the operation goes on after the
    warning and may commit, so "nothing was committed" would be false, and a
    caller who retried on it could apply its change twice. The attempt stays
    recorded, so the next re-mint sends the release again. ``reason`` is the
    envelope's, an exception's type."""
    return (
        "coordinator answered the release of this volume's earlier write grant "
        f"with a failure ({reason}); the grant may still stand, and the release "
        "is sent again at the next fresh attempt."
    )


#: What a refuse volume raises at attach, or in a forked child at its first read
#: or write, when the operator view does not say the coordinator refuses an
#: opted-in pre-edit. Nothing the coordinator answered reaches the text.
_IF_UNHELD_NOT_ADVERTISED_MESSAGE = (
    "on_held='refuse' needs a coordinator that refuses an opted-in pre-edit. The one "
    "running for this workspace does not advertise pre_edit_if_unheld, so it could "
    "take a file from its holder instead. Nothing was sent. Run agent-coherence-status "
    "to see its version, then upgrade it or use on_held='displace'."
)

#: What a degrade volume adds to a policy refusal (#305): the retry the refusal
#: asks for is a new volume, because this one does not attach again.
_POLICY_REFUSAL_DEGRADED_NOTE = "This volume stays detached: build a new one once the file is fixed."

#: What a degrade volume adds to a refused ``.coherence`` (#498), for the same
#: reason: the retry is a new volume.
_STATE_DIR_REFUSAL_DEGRADED_NOTE = "This volume stays detached: build a new one once .coherence is fixed."
_RECONCILER_FILE_REFUSAL_DEGRADED_NOTE = (
    "This volume stays detached: build a new one once .coherence/effect-reconciler.json is fixed or removed."
)
_STORE_HELD_DEGRADED_NOTE = "This volume stays detached: build a new one once that handle closes."
_BACKEND_REFUSAL_DEGRADED_NOTE = "This volume stays detached: build a new one once the refusal is resolved."


def _no_principal_message(rel: str, outcome: str) -> str:
    """What an opted-in :meth:`CoherentVolume.write` raises when its session holds
    no caller principal and its claim did not show that the coordinator issues
    none: a coordinator that issues principals refuses such a request, so none
    is sent."""
    return (
        f"on_held='refuse' needs a caller principal, and this session holds none "
        f"(claim outcome: {outcome}). Nothing was sent for {rel}."
    )


def _undecided_grant_message(rel: str) -> str:
    """What :class:`~ccs.core.exceptions.CoordinatorFailed` says for an opted-in
    pre-edit the coordinator could not decide in time. Work it abandoned can still
    take the grant, so giving up without a release can strand one."""
    return (
        f"the coordinator could not decide the grant request for {rel} in time. Nothing "
        "was written, but the request may still take the grant. Back off, then retry "
        "the write; if you give up instead, call release() on the path, which releases it."
    )


def _own_abandoned_grant_message(rel: str) -> str:
    """What :class:`~ccs.core.exceptions.CoordinatorFailed` says for a refusal
    naming an incarnation this volume recorded: no peer exists to wait for, and
    :meth:`CoherentVolume.write` does not re-mint, so a plain retry cannot clear
    it. Only a path this volume recorded reaches the text."""
    return (
        f"{rel} is held by this volume's own earlier write grant, whose release was not "
        "confirmed, and the coordinator refused this write because of it. Nothing was "
        "written. Call reacquire(), which sends the release again, and write from the "
        "bytes it returns."
    )


def _no_usable_admit_message(rel: str) -> str:
    """What :class:`~ccs.core.exceptions.CoordinatorUnreachable` says for an answer
    to an opted-in pre-edit that neither admits nor refuses. Nothing of the body
    reaches the text."""
    return (
        f"the coordinator answered the grant request for {rel} with neither an admit "
        "nor a refusal. Nothing was written."
    )


def _displacing_admit_message(rel: str, released: bool) -> str:
    """What an opted-in :meth:`CoherentVolume.write` raises when the answer carries
    ``collision``, which a coordinator that honours the flag never sends. Not
    :class:`~ccs.core.exceptions.OtherHolder`: something may have changed hands.
    ``released`` is whether the coordinator confirmed the release of the grant. A
    new volume is a new agent, so a grant left standing would refuse it."""
    next_move = (
        "this volume's grant was released. Build a new volume, which checks the "
        "coordinator again."
        if released
        else "the release of this volume's grant was not confirmed, so it may still "
        "stand. Call reacquire(), which sends the release again, then build a new "
        "volume, which checks the coordinator again."
    )
    return (
        f"the coordinator admitted an opted-in write of {rel} with a collision warning, "
        "so it does not honour if_unheld (it may be a build without pre_edit_if_unheld "
        "started after this volume attached), and the holder may have lost the file. No "
        f"bytes were written and {next_move}"
    )


def _check_refuse_mode(
    on_error: str, managed: Sequence[str], remote_endpoint: CoordinatorEndpoint | None
) -> None:
    """Raise :class:`ValueError` for a volume that could not honour
    ``on_held="refuse"``. Degrade mode would write best-effort when detached.
    No managed globs means nothing ever opts in, so every write would displace
    in silence. A remote coordinator's capability cannot be trusted for the
    volume's life: a local client checks before each request that the
    coordinator it attached to still runs (#503), but a remote endpoint has no
    pid file to check, so a fixed-port replacement goes unseen."""
    if on_error != "strict":
        raise ValueError("on_held='refuse' is strict-only (on_error must be 'strict')")
    if not managed:
        raise ValueError("on_held='refuse' opts in on managed paths, so it needs managed globs")
    if remote_endpoint is not None:
        raise ValueError("on_held='refuse' is not supported with remote_endpoint")


#: The ``/status`` ``fold_profile`` values a volume keys by. ``cannot_tell`` and
#: any value it does not know key as ``none``, as the coordinator keys
#: ``cannot_tell``: folding a name the coordinator keeps apart would be a guess.
_FOLD_PROFILES: dict[str, FoldProfile] = {"caseless": "caseless", "nfd": "nfd", "none": "none"}


class _FoldView(NamedTuple):
    """What an attach read of how the coordinator keys file names: the profile
    the volume keys its records by, and ``doubt``, why the volume cannot rely
    on it, which a refuse-mode attach refuses on. ``unanswered``: the read got
    no usable answer at all. ``status``: the answer itself when it is a JSON
    object, which the joined-backend check reads, else None."""

    profile: FoldProfile
    doubt: str | None = None
    unanswered: bool = False
    status: dict | None = None


def _fold_view_of(status: object) -> _FoldView:
    """Read the fold fields of a default-tier ``/status`` answer. No
    ``fold_profile`` is an older coordinator, which keys names exactly. A
    fold table of another Unicode version may key a name another way, so the
    volume keys exactly and says why."""
    if not isinstance(status, dict):
        return _FoldView("none", "the /status answer is not a JSON object")
    if "fold_profile" not in status:
        return _FoldView("none")
    table = status.get("fold_table_unicode")
    if table != FOLD_TABLE_UNICODE_VERSION:
        return _FoldView(
            "none",
            f"the coordinator folds names by the Unicode {table!r} table and this "
            f"library by Unicode {FOLD_TABLE_UNICODE_VERSION}",
        )
    profile = status.get("fold_profile")
    return _FoldView(_FOLD_PROFILES.get(profile, "none") if isinstance(profile, str) else "none")


def _guards_commit_landing_of(status: object) -> bool | None:
    """Whether a default-tier ``/status`` answer advertises the commit-landing
    refusal (#670): only a JSON ``true`` does. ``None`` for an answer that is
    not a JSON object, which says nothing either way."""
    if not isinstance(status, dict):
        return None
    return status.get("pre_edit_commit_landing") is True


#: How to make a coordinator a volume starts enforce the volume's globs.
_SPAWNED_COORDINATOR_REMEDY = (
    "Every volume on a workspace must declare the globs the coordinator was "
    "started with; an attaching volume adds none to a running coordinator's "
    "policy. Stop it, or use a dedicated workspace root."
)
#: The same for the Node coordinator, which no volume starts. A successful track
#: or untrack request reloads its policy, and a reload takes up what was added on
#: disk.
_NODE_COORDINATOR_REMEDY = (
    "The Node coordinator enforces the globs in its own policy files, and an "
    "attaching volume adds none to them: add these globs to .coherence/tracked.yaml "
    "and .coherence/strict_mode.yaml, then reload its policy (a successful track or "
    "untrack request does) or restart it, or use a dedicated workspace root."
)
#: The same for a coordinator that runs as a service, which no volume starts
#: either.
_SERVED_COORDINATOR_REMEDY = (
    "The coordinator of this workspace runs as a service and enforces the globs in "
    "its own policy files, and a volume adds none to them: add these globs to "
    ".coherence/tracked.yaml and .coherence/strict_mode.yaml, then restart the "
    "service, or use a dedicated workspace root."
)
_ENFORCEMENT_OFF_IN_DEGRADE = (
    "In degrade mode the volume operates best-effort with coherence enforcement off."
)


def _operator_view_refusal(status: int) -> str:
    """Why the operator view could not be read, from the status of the answer
    that refused it. A 501 comes from a Node coordinator of agent-coherence
    plugin 0.6.0 or earlier, which predates the view; later ones serve it."""
    if status == 501:
        return (
            "the coordinator predates the operator view (HTTP 501), as the Node "
            "coordinator of agent-coherence plugin 0.6.0 and earlier does, so "
            "upgrade the agent-coherence plugin"
        )
    return f"the operator view was refused (HTTP {status})"


def _fold_profile_refusal_message(doubt: str) -> str:
    return (
        "on_held='refuse' keys each file as the coordinator does, by the fold profile "
        f"it advertises, and cannot rely on it: {doubt}. Nothing was sent. Run this "
        "library and the coordinator from the same release, or use on_held='displace'."
    )


def _own_grant_message(rel: str, *, held: bool) -> str:
    """What a commit of ``rel`` raises
    (:class:`~ccs.core.exceptions.CoordinatorFailed`) when the coordinator
    refused it ``other_holder`` and the grant may be this volume's own: one an
    earlier attempt's write() took and no release has confirmed (#434). Told
    as such, never as another agent's grant to wait out. ``held``: the
    release's answer reported that grant still held, so the holder is that
    grant; otherwise the release went unconfirmed and may or may not have run,
    so the holder may be a peer. Byte-stable but for the path. A retry sends
    the release again; a second failure is the coordinator's to report."""
    if held:
        claim = (
            f"{rel} is held by this volume's own earlier write grant: the coordinator "
            "answered that grant's release with the grant still held, and refused this "
            "commit as another agent's."
        )
    else:
        claim = (
            f"{rel} may be held by this volume's own earlier write grant, whose release "
            "was not confirmed: the coordinator refused this commit because another "
            "write grant holds the file."
        )
    return (
        f"{claim} Nothing was committed. Retry once after a short wait, which "
        "sends the release again; if it fails again, report it to the operator."
    )


def _release_not_confirmed_message(rel: str, *, held: bool) -> str:
    """What :meth:`CoherentVolume.release` raises (strict) or warns (degrade)
    when the coordinator did not confirm the release of this volume's write
    grant on ``rel``. ``held``: its answer reported the grant still held;
    otherwise the release may or may not have run. Not the commit refusal's
    text: nothing was being committed. Byte-stable but for the path."""
    if held:
        state = (
            f"the coordinator answered the release of this volume's write grant on {rel} "
            "with the grant still held"
        )
    else:
        state = (
            f"the coordinator did not confirm the release of this volume's write grant "
            f"on {rel}, so the grant may still stand"
        )
    return f"{state}. Call release() again to send it again."


#: What every operation but close() raises on a closed volume. Nothing is sent.
_VOLUME_CLOSED_MESSAGE = "this CoherentVolume is closed. Build a new one."

#: What install() and coherent_workspace() raise while the open() shim's volume
#: is closed. Managed opens raise too, until uninstall() removes the shim.
_SHIM_VOLUME_CLOSED_MESSAGE = (
    "the open() shim's CoherentVolume is closed. Call uninstall() to remove the "
    "shim, then install it again."
)

#: What close() raises from inside another operation of the same volume, such
#: as a write_cas closure, whose commit is still in flight.
_CLOSE_INSIDE_AN_OPERATION_MESSAGE = (
    "close() was called from inside another operation of this CoherentVolume, such "
    "as a write_cas closure. Nothing was closed."
)


def _close_not_confirmed_message(rels: Sequence[str], *, held: bool) -> str:
    """What :meth:`CoherentVolume.close` raises (strict) or warns (degrade)
    when the coordinator did not confirm the release of every write grant the
    volume recorded. ``rels``: the paths still recorded, sorted. ``held``: an
    answer reported a grant still held. The volume is closed either way.
    Byte-stable but for the paths."""
    listed = ", ".join(rels)
    if held:
        state = (
            "the coordinator answered the release of this volume's write grants with a "
            f"grant still held ({listed})"
        )
    else:
        state = (
            "the coordinator did not confirm the release of every write grant this volume "
            f"holds, so these may still stand: {listed}"
        )
    return f"{state}. The volume is closed; call close() again to send what is still recorded."


def _cas_not_recorded_message(rel: str, detail: str) -> str:
    """What a strict OCC commit raises
    (:class:`~ccs.core.exceptions.CoordinatorUnreachable`) when the
    coordinator cannot have recorded it. ``detail`` is the client's own
    text, never the coordinator's."""
    return (
        f"OCC commit of {rel} did not land: the coordinator did not record it "
        f"({detail}), and the write did not touch disk. Re-read before retrying."
    )


#: What a write() whose commit certainly was not recorded says to do (#526).
#: Re-reading cannot help: the bytes on disk are not the content the
#: coordinator records, so a read that refuses stale bytes refuses them until
#: a write records them. Not "every read": a read within a few seconds of the
#: volume's own last commit, or one under on_stale_read="allow", returns them.
_UNRECORDED_WRITE_RECOVERY = (
    "Until a write() of this path is recorded, a read that refuses stale bytes "
    "refuses it, and reading again does not clear that: once the coordinator "
    "answers, write() the path again, with these bytes or a change built from "
    "them, to record it."
)

#: The same for a commit that may or may not have been recorded. A read that
#: returns proves nothing either way, and the rewrite is right in both cases:
#: if the commit landed, it commits the same content at the next version.
_MAYBE_RECORDED_WRITE_RECOVERY = (
    "If the coordinator did not record the write, a read that refuses stale "
    "bytes refuses this path until a write() of it is recorded, and reading "
    "again does not clear that; write() the path again, with these bytes or a "
    "change built from them, which records it either way."
)


def _grant_release_sentence(released: bool) -> str:
    """What became of the write grant of a write() whose commit was not
    confirmed: the release write() sent first was confirmed, or it was not
    and :meth:`CoherentVolume.release` sends it again."""
    if released:
        return "Its write grant was released."
    return "The release of its write grant was not confirmed: release() sends it again."


def _unanswered_write_message(rel: str, no_answer: _CommitNotAnswered, *, released: bool) -> str:
    """What a strict write() raises when its commit (post-edit) got no usable
    answer, or an HTTP 5xx, after its bytes reached disk (R8): that they are
    there, whether the coordinator certainly did not record the write or may
    have, what became of its grant (``released``: the release sent first was
    confirmed), and the write that records the bytes (#526). ``detail`` is the
    client's own text, never the coordinator's; a 5xx is named by its code
    alone."""
    if no_answer.never_sent:
        recorded = f"the coordinator did not record the write ({no_answer.detail})"
    elif no_answer.status is not None:
        recorded = (
            f"its commit was answered with HTTP {no_answer.status}, so the "
            "coordinator may have recorded the write"
        )
    else:
        recorded = (
            f"its commit got no usable answer ({no_answer.detail}), so the "
            "coordinator may have recorded the write"
        )
    recovery = _UNRECORDED_WRITE_RECOVERY if no_answer.never_sent else _MAYBE_RECORDED_WRITE_RECOVERY
    return (
        f"The write's bytes are on disk at {rel}, but {recorded}. "
        f"{_grant_release_sentence(released)} {recovery}"
    )


def _failed_write_message(rel: str, reason: str, *, released: bool) -> str:
    """What write() raises (:class:`~ccs.core.exceptions.CommitUnconfirmed`)
    when the coordinator answered its commit (post-edit) with its failure
    envelope: the bytes are on disk, and the work may have recorded the
    version before it raised. Worded like the unanswered commit's text,
    whose release it shares. ``reason`` is the envelope's, an exception's
    type."""
    return (
        f"The write's bytes are on disk at {rel}, but the coordinator answered its "
        f"commit with a failure ({reason}), so it may have recorded the write. "
        f"{_grant_release_sentence(released)} {_MAYBE_RECORDED_WRITE_RECOVERY}"
    )


# What write()'s grant request (pre-edit) had already done when its commit is
# refused for the caller principal after the bytes reached disk. On a path the
# coordinator tracks, an admitted EXCLUSIVE acquire invalidates every peer
# holding a copy (KTD-1), which the refusal of the commit cannot undo; on a
# path it does not track, the request takes its fast path and does neither.
# Both answer a bare {"ok": true}, and nothing the volume holds says which
# (its managed globs do not: a coordinator that predates #261 lets an
# ignored.yaml or a runtime /policy/untrack untrack a managed path; a current
# one keeps a strict path tracked for its lifetime, but the volume cannot tell
# which it attached to), so the text states both cases.
# A degraded or lost answer leaves the grant and the peers unknown.
_GRANT_REQUEST_ADMITTED = (
    "If the coordinator tracked the path when it admitted this write's grant "
    "request, that request invalidated every peer it had recorded as holding a "
    "copy and took a grant this volume has not released; if it did not track "
    "the path, the request took no grant and invalidated no peer."
)
_GRANT_REQUEST_UNCONFIRMED = (
    "The answer to this write's grant request was not confirmed, so whether it "
    "invalidated any peer, and whether it took a grant this volume now holds, "
    "is not known."
)


def _unclassifiable_cas_message(rel: str) -> str:
    """What an OCC commit reports when its answer is not a win and carries no
    string reason. The coordinator's own non-win answers always carry one, so
    this is what a proxy or gateway in front of it could send; nothing says
    whether the commit landed, so it is the unknown outcome
    (:class:`~ccs.core.exceptions.CommitUnconfirmed`) — and CAS-first means the
    bytes never touched disk. Built from constants: no coordinator text."""
    return (
        f"OCC commit of {rel} was answered with no outcome this client can "
        "classify (not a win, and no reason); whether it landed at the "
        "coordinator is unknown, and the write did not touch disk. Re-read, "
        f"and retry only if it is absent. {_OWN_CAS_UNLANDED_BRANCH}"
    )


def _unrecorded_write_state(rel: str, *, wrote: bool, grant_confirmed: bool) -> str:
    """What :meth:`CoherentVolume.write` reports, ahead of the refusal's own
    text, when its commit (post-edit) is refused for the caller principal
    after its grant request: the state the write left — the file (``wrote``:
    whether this call put the bytes there, or they were already on disk),
    the coordinator's record of this write's commit, the peers and the
    grant, each as far as this client knows it. Built from constants and the
    path — no coordinator text, so no principal or nonce.

    It says the commit was not recorded, not that no version moved: the
    grant request registers a path the coordinator has never seen (no
    version, then 1), and a peer can commit between the grant and the
    refused commit."""
    if wrote:
        disk = f"This write put its bytes on disk at {rel}."
    else:
        disk = f"{rel} already held this write's bytes on disk, so this write left the file as it was."
    grant = _GRANT_REQUEST_ADMITTED if grant_confirmed else _GRANT_REQUEST_UNCONFIRMED
    return f"{disk} The coordinator did not record this write's commit. {grant}"


# Split-pair read refusal. Byte-stable (no path/version interpolation) so a
# model's retry loop sees identical text each attempt (KTD-P).
# "About a minute" is the commit-landing bound (COMMIT_LANDING_TTL_SEC, #670),
# which a test pins: within it a peer's commit still reaching disk may yet
# land, and past it a refusal is another session's open edit or bytes no commit
# will replace. The reacquire() comes before the look at who holds the file
# because this text cannot name the caller's own agent_id, and
# agent-coherence-status marks no row as the caller's: a caller could wait on
# its own hold. The command is given the root because without one it asks about
# the git root of the current folder, and a coordinator it does not find is an
# empty list, not "nobody holds the file". After the reacquire() the file is
# always listed, but under its own path, which the table cuts in the middle to
# fit the terminal, so the text says what else the row can look like. The option
# is written as two words because the Claude Code plugin's command of the same
# name reads only that form. The last sentences give the committer's own branch,
# as _OWN_CAS_UNLANDED_BRANCH does, since a committer re-reading after a
# CommitUnconfirmed meets this refusal.
_SPLIT_READ_DENY_REASON = (
    "stale read refused: the bytes on disk are not the content the coordinator "
    "records at its current version, so no version is returned for them. A "
    "peer's commit still reaching disk clears on its own: read again, retrying "
    "with backoff for up to about a minute, with no reacquire(), which drops "
    "every hold and can return the old content. Once it has landed, a read can "
    "be refused with another message, because this volume's view is no longer "
    "current: then call reacquire() and read again. Until that commit "
    "lands, or that minute passes, a plain write() of the file is refused with "
    "CommitLanding; a coordinator without that guard admits it, and the commit "
    "overwrites it when it lands. A refusal that outlasts the minute can be "
    "another session's open edit, whose bytes reach disk before its commit, and "
    "a write() takes the file from it. Call reacquire(), which gives back this "
    "volume's own holds, then run agent-coherence-status --root ROOT, with ROOT "
    "this volume's root (for a remote_endpoint volume, run it where its "
    "coordinator runs, with that coordinator's root). It may list the file in "
    "another spelling that opens it, "
    "under the path a link leads to, or with the middle of a long path cut out. "
    "While it shows a session holding the file EXCLUSIVE or MODIFIED, or does not "
    "list the file, which means it cannot tell, wait and read again, "
    "and report it after 30 minutes. Otherwise the bytes on disk were never recorded (an "
    "out-of-band edit, a commit whose disk write failed, or a write() whose "
    "commit did not reach the coordinator), and reading again does not clear it: "
    "call reacquire(), write() the bytes it returned, or your merge of them, to "
    "record them, and read again. If your own compare-and-swap of this file "
    "raised CommitUnconfirmed, "
    "a read that returns bytes that are neither yours nor exactly the bytes "
    "your change was based on means someone else committed: merge your change "
    "into them and compare-and-swap at the version that read returned. While "
    "reads are refused, or when a read returns exactly the bytes your change "
    "was based on, write your bytes now with a plain write() from the same "
    "volume, but only if this volume's guards_commit_landing is True; if that "
    "raises CommitLanding, another session's commit is landing: follow its "
    "message instead. If guards_commit_landing is not True, wait about a "
    "second between reads, for up to about a minute, before you write."
)


def _split_pair_refusal() -> StaleView:
    """The refusal an observing read raises for a split pair: the text above,
    and the instance reason ``split_pair`` (#264, #405)."""
    refusal = StaleView(_SPLIT_READ_DENY_REASON)
    refusal.reason = SPLIT_PAIR_REASON
    return refusal


# Live volumes a forked child must reset (CoherentVolume._after_fork). One
# process-wide handler walks this set because os.register_at_fork cannot
# unregister: a per-instance registration holds its volume, even one whose
# constructor raised, for the life of the process. Weak, so a volume its caller
# drops is collected and a later fork no longer touches it.
_FORK_RESET_VOLUMES: weakref.WeakSet[CoherentVolume] = weakref.WeakSet()


def _reset_volumes_after_fork() -> None:
    # One volume's failure must not skip the rest: each volume used to have its
    # own handler, and CPython reports a failing handler and still runs the next.
    # Reset every volume, then raise what failed so the child still reports it.
    failures: list[BaseException] = []
    for volume in _FORK_RESET_VOLUMES:
        try:
            volume._after_fork()
        except BaseException as exc:
            failures.append(exc)
    if len(failures) == 1:
        raise failures[0]
    if failures:
        # CPython's default unraisable hook prints only a group's own message,
        # not its sub-exceptions, so the message names every failure.
        details = "; ".join(f"{type(exc).__name__}: {exc}" for exc in failures)
        raise BaseExceptionGroup(f"resetting volumes after fork failed: {details}", failures)


# Guarded like lifecycle's fcntl import: registering at import on a platform
# without fork would make merely importing the adapter fail.
if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_volumes_after_fork)


# --- targeted grant handoff (#185): the typed results ----------------------
#
# What the four handoff verbs and a compare-and-swap win answer, as values: a
# refusal is a typed result, never a raise. Only an answer that does not settle
# the outcome raises -- a transport failure, the coordinator's unconfirmed
# answer, or one this client cannot read -- because the verb may still land.
# Every id here is a session-level agent id, hyphenated, as the coordinator
# answers it. ``kw_only`` throughout: ``giver`` and ``successor`` are two ids
# side by side, and a positional swap points the handoff the wrong way.


@dataclass(frozen=True, kw_only=True)
class HandoffGrantResult:
    """One path's answer to :meth:`CoherentVolume.transfer`.

    ``transferred``: this volume's claim on ``path`` went to the successor (or
    a re-send found the live record it already made). The coordinator moved
    the claim to INVALID, and this session's writes to the path are refused
    while the handoff is live. Otherwise ``reason`` is the typed refusal (see
    :data:`~ccs.core.exceptions.HANDOFF_TRANSFER_REFUSAL_REASONS`; the set may
    grow, so match on the whole value) and the claim was left as it was.

    ``giver`` and ``successor`` are the pair a transferred grant names, or the
    pending pair a ``handoff_in_flight`` refusal names. ``version_at_transfer``,
    ``hold_shape`` (the claim given up: ``EXCLUSIVE``, ``MODIFIED`` or
    ``SHARED``) and ``status`` are set on a transferred grant and on a
    ``handoff_ended`` refusal. ``detail`` is the coordinator's fixed text beside
    a ``handoff_in_flight`` refusal saying what ends that handoff. A field the
    answer does not carry is ``None``.
    """

    path: str
    transferred: bool
    reason: str | None = None
    giver: str | None = None
    successor: str | None = None
    version_at_transfer: int | None = None
    hold_shape: str | None = None
    status: str | None = None
    detail: str | None = None


@dataclass(frozen=True, kw_only=True)
class HandoffTransferResult:
    """What :meth:`CoherentVolume.transfer` answered: one
    :class:`HandoffGrantResult` per path, in the order the paths were given. A
    refused grant does not stop the others."""

    grants: tuple[HandoffGrantResult, ...]

    @property
    def ok(self) -> bool:
        """True only when every grant transferred."""
        return all(grant.transferred for grant in self.grants)


@dataclass(frozen=True, kw_only=True)
class HandoffVerbResult:
    """What :meth:`CoherentVolume.accept`, :meth:`~CoherentVolume.decline` or
    :meth:`~CoherentVolume.withdraw` answered for ``path``.

    ``ok``: the verb was taken, and ``status`` is the record's status after it.
    An accept of a record a bystander overtook is taken but changes nothing: it
    answers ``overtaken``, naming that bystander as ``counterparty``. Otherwise
    ``reason`` is the typed refusal (``handoff_not_successor``,
    ``handoff_not_giver`` or ``handoff_not_live``), nothing changed, and
    ``status`` is the record's status, ``None`` when the path has no record.
    """

    path: str
    ok: bool
    reason: str | None = None
    status: str | None = None
    counterparty: str | None = None


@dataclass(frozen=True, kw_only=True)
class HandoffWinOutcome:
    """What a compare-and-swap win did to a live handoff of its path:
    ``completed`` when this volume's session is the successor, ``overtaken``
    when it is a bystander, which is then named as ``counterparty``. ``giver``,
    ``successor`` and ``version_at_transfer`` name the handoff the win
    labelled."""

    outcome: str
    giver: str
    successor: str
    version_at_transfer: int
    counterparty: str | None = None


@dataclass(frozen=True, kw_only=True)
class CasCommitResult:
    """A compare-and-swap win on ``path`` (:meth:`CoherentVolume.write_cas`,
    :meth:`~CoherentVolume.write_cas_at`): the ``version`` it committed, and
    ``handoff``, what it did to a live handoff of the path, ``None`` when it
    labelled none. ``version`` is the expected version plus one, the version a
    win commits. A path the coordinator does not track (its reads report
    version 0) takes the commit without versioning it, so there the number
    is nominal: do not use it as a comparand. ``version`` is ``None`` only from a
    degrade-mode volume with no coordinator attached, which wrote best-effort
    at no version."""

    path: str
    version: int | None
    handoff: HandoffWinOutcome | None = None


@dataclass(frozen=True, kw_only=True)
class WriteResult:
    """What a :meth:`CoherentVolume.write` of ``path`` learned from the
    coordinator (#526).

    ``disk_differs`` is ``True`` when the coordinator reported, as it admitted
    this write's grant request, that the file on disk held bytes it had not
    recorded, and this write replaced them. That can be this volume's own
    write whose commit did not reach the coordinator, which this write now
    records, or an edit made outside the coordinator, which this write
    overwrote: a path this volume never read has no baseline for its
    foreign-edit check to deny on. ``False`` says only that the coordinator
    did not report it. It does not report it on a path it does not track,
    within a few seconds of this volume's own last commit of the file, while a
    peer's write of the file is in flight, or when no coordinator answered (a
    degrade-mode volume writing best-effort). It never means that an earlier
    write is now recorded."""

    path: str
    disk_differs: bool


_HANDOFF_VERB_REFUSALS: frozenset[str] = frozenset(
    {HANDOFF_NOT_SUCCESSOR_REASON, HANDOFF_NOT_GIVER_REASON, HANDOFF_NOT_LIVE_REASON}
)
"""The refusals an accept, decline or withdraw answers as a typed result.
Matched exactly; any other ``ok: false`` (the coordinator's failure envelope)
does not settle the outcome."""


def _handoff_unsettled(verb: str, rels: Sequence[str], why: str) -> str:
    """What a handoff verb raises when its answer does not settle the outcome:
    which verb, which paths, why, and that the outcome is unknown. Built from
    constants and the paths; ``why`` relays at most the coordinator's typed
    reason."""
    return (
        f"handoff {verb} of {', '.join(rels)} was not confirmed ({why}); whether "
        "it landed is unknown. Read the path's handoff state (the handoff key on "
        "a read, or /status) before acting on it."
    )


def _wire_str(body: dict, key: str) -> str | None:
    """``body[key]`` when the answer carries it as a string, else ``None``."""
    value = body.get(key)
    return value if isinstance(value, str) else None


def _wire_int(body: dict, key: str) -> int | None:
    """``body[key]`` when the answer carries it as an integer, else ``None``.
    A bool is not one, though Python counts it an ``int``."""
    value = body.get(key)
    return value if isinstance(value, int) and not isinstance(value, bool) else None


@dataclass(frozen=True)
class ManagedGlobEnforcement:
    """What the coordinator's published policy says about a volume's managed
    globs: three answers, never collapsed into two.

    ``enforced`` are the globs the coordinator carries in both its strict set
    and its tracked set. ``unenforced`` are the declared globs it does not carry
    that way. (On a coordinator that carries #261 an ignore entry never
    untracks a strict path — strict wins — so an ignore covering a managed glob
    under another spelling is harmless there; a literal ignore of the glob is
    still reported as not enforced, which is conservative for an older one.)
    ``unavailable`` is set when the sets could not be read at all -- an older
    coordinator whose summary publishes only counts, a Node coordinator of
    plugin 0.6.0 or earlier, which predates the operator view, a coordinator
    that refuses the view, or a ``/status`` that failed -- and then
    both lists are empty and say nothing: "cannot tell" is not "not enforced",
    and it is never "enforced".
    """

    enforced: tuple[str, ...]
    unenforced: tuple[str, ...]
    unavailable: str | None

    @property
    def confirmed(self) -> bool:
        """True only when the sets were read and every declared glob is enforced."""
        return self.unavailable is None and not self.unenforced


class CoherentVolume:
    """Coherent shared workspace for a single-host agent fleet (v1).

    .. warning::

       **An instance is NOT thread-safe — one operation at a time, one instance
       per thread (A5).** ``read``/``write``/``write_cas`` read the coordinator
       identity lock-free while a re-mint (``reacquire``, the OCC retry) or
       ``_after_fork`` rotates it, so overlapping calls on a SINGLE instance
       from different threads could split an in-flight CAS across identities.
       This is misuse, and it is made LOUD: a public op
       that detects another op already in flight on the same instance raises
       :class:`~ccs.core.exceptions.CoherenceError` rather than corrupting
       silently. Each thread (and each forked child) must own its OWN instance —
       per-instance identity is exactly what makes distinct writers distinct. The
       guard is re-entrant for the same thread, so the internal
       ``write_cas`` → ``reacquire`` → ``read`` nesting is unaffected.

    The appliance **spawns** the coordinator for ``root`` and enables strict
    mode on the ``managed`` globs (by writing ``.coherence/tracked.yaml`` and
    ``.coherence/strict_mode.yaml`` before spawn — the coordinator loads policy
    once at startup, so enablement must precede the spawn). Strict mode is what
    gives invalidation teeth: a write from an ``INVALID`` holder is denied, and
    the façade surfaces that deny *fail-closed* so the caller re-reads.

    ``on_error``:

    - ``"strict"`` (default): any coherence failure — a coordinator that is
      unavailable, one already running that we cannot enable strict on, or a
      policy file the volume cannot load, lock or write before spawning one —
      raises :class:`~ccs.core.exceptions.CoherenceError`. Fail-closed. A
      request that gets no usable answer from the coordinator raises its
      subclass :class:`~ccs.core.exceptions.CoordinatorUnreachable`, except
      one that may have landed — a handoff verb, or a commit request that
      may have reached the coordinator — which raises
      :class:`~ccs.core.exceptions.CommitUnconfirmed`. So does a commit the
      coordinator answers with an HTTP 5xx, which says nothing of whether it
      ran; a 4xx keeps the plain error. A :meth:`write` whose commit gets no
      answer or a 5xx first sends one best-effort release of its grant, and
      its error says the bytes are on disk and that writing the path again
      records them. A read the coordinator answers
      with its failure envelope raises
      :class:`~ccs.core.exceptions.CoordinatorFailed`, and so does the release
      a re-mint sends for an earlier attempt's write grant, before anything is
      committed; a commit it answers that way raises ``CommitUnconfirmed`` in
      both modes, because it may have landed. Every request that commits
      nothing raises ``CoordinatorFailed`` for an HTTP 5xx too (#433). A
      ``.coherence`` that is a symlink or not a directory, or that holds a
      symlink, FIFO, socket or device, raises
      :class:`~ccs.core.exceptions.CoherenceDirRefused` before anything is
      probed or written (#498); no retry clears it. A policy file the volume
      cannot load, lock or write raises the subclass
      :class:`~ccs.core.exceptions.PolicyFileRefused`, its text naming the
      workspace and the file (#305, #499); no retry clears it either.
    - ``"degrade"``: the same conditions warn once
      (:class:`~ccs.core.exceptions.CoherenceDegradedWarning`) and the appliance
      operates best-effort (coherence may be off). Mirrors the other adapters.

    ``on_stale_read`` (read surface):

    - ``"allow"`` (default): a strict-mode foreign-edit / stale-view deny on
      :meth:`read` is swallowed — read returns the current on-disk bytes
      (back-compatible; the coordinator still detects, denies, counts, and
      audits the foreign edit).
    - ``"raise"``: that same deny surfaces as
      :class:`~ccs.core.exceptions.StaleView` so the caller can abort or
      :meth:`reacquire` instead of silently acting on the foreign bytes. A
      deny of bytes that are not the content the coordinator records (a split
      pair) raises the refusal :meth:`read_with_version` raises, reason
      ``split_pair`` (#405).
      Independent of ``on_error`` (which governs only infra failures);
      :meth:`reacquire`'s recovery read always bypasses it.

    ``on_stale_write`` (write surface — SB-23 content-CAS):

    - ``"raise"`` (default): at :meth:`write`, if the file on disk changed since
      this instance last read/wrote it (a foreign / out-of-band edit), the write
      is denied with :class:`~ccs.core.exceptions.StaleView` rather than silently
      clobbering it — :meth:`reacquire` and rebuild from the fresh bytes. The safe
      default *guards*, because a write is a data-loss surface (the inverse of
      ``on_stale_read``, where returning bytes is always safe).
    - ``"allow"``: the foreign edit is not raised; the write proceeds and clobbers
      (pre-SB-23 behavior). Adapter-local: fires for a **managed (strict) path**
      whenever a per-path baseline exists, independent of ``on_error`` / coordinator
      attachment. An unmanaged or tracked-but-non-strict path is exempt — there a
      coordinated peer change can hit the disk without an INVALID deny, so a
      mismatch is not necessarily foreign.

    ``on_held`` (what :meth:`write` does to a file another agent holds):

    - ``"displace"`` (default): take it. The holder's next write is refused.
    - ``"refuse"``: on a managed path, opt in with ``if_unheld`` and raise
      :class:`~ccs.core.exceptions.OtherHolder` while another agent holds the
      file, leaving it with its holder. Strict-only, needs ``managed`` globs,
      not available with ``remote_endpoint``. At attach the coordinator must
      advertise ``pre_edit_if_unheld``; otherwise the attach raises
      :class:`~ccs.core.exceptions.RefuseModeUnsupported` before it sends
      anything, and so does an attach that cannot rely on the coordinator's
      fold profile or finds it folding by another Unicode table (see below); a
      ``/status`` read that got no answer raises
      :class:`~ccs.core.exceptions.CoordinatorUnreachable` instead. A
      write outside ``managed`` sends no flag and still displaces. A write
      through a link whose name is under ``managed`` to a file outside it
      raises :class:`~ccs.core.exceptions.LinkOutOfManaged` before it sends
      anything, decided against the links as they stand when :meth:`write` is
      called.

    **One identity per file (#506).** At every local attach the volume reads
    the coordinator's ``fold_profile`` and ``fold_table_unicode`` from the
    default ``/status`` tier, and keys everything it records per file (grants,
    reads, hashes, read handoffs, held paths) by that profile's fold key, as
    the coordinator keys file names: on a case-insensitive disk ``DATA/x.txt``
    and ``data/x.txt`` are one file to both, and :meth:`release` of either
    releases it. Its managed checks read a name as the coordinator's policy
    does, so ``DATA/x.txt`` is under ``data/**`` there. An older coordinator
    without the fields, an unreadable ``/status``, ``cannot_tell``, a profile
    it does not know, or a table of another Unicode version all key names
    exactly (``none``). A ``remote_endpoint`` volume keys exactly too, and
    marks each path it sends a key (``name_kind``): the remote disk is not
    its own.

    **Letting go (#505).** A successful :meth:`write` keeps the file's write
    grant after it returns. :meth:`release` gives back one file's grant and
    keeps the volume's other holds; :meth:`close` gives back every grant and
    ends the volume, after which every operation but ``close()`` raises; a
    ``with`` block closes the volume on exit. Nothing closes a volume when its
    process exits or its last reference is dropped: its grants then wait for
    the coordinator's sweep.

    **Fleet requirement (hard, v1).** Every instance coordinating a given
    workspace MUST declare the **same** ``managed`` globs: an attaching instance
    adds no globs to a running coordinator's policy (only the track and untrack
    commands change it). At attach each instance checks every glob it declared
    against the glob sets the coordinator publishes in its operator view
    (:meth:`managed_glob_enforcement`) and fails closed — strict raises,
    degrade warns and runs detached — when any is not enforced (not tracked,
    not strict, or ignored), naming the globs, or when the sets cannot be read
    at all. The check runs once, at attach, and its answer holds for the
    coordinator's lifetime: the coordinator refuses to untrack a strict path
    (typed reason ``untrack_strict_path``), an ignore pattern never overrides a
    strict one, and its hot reloads never drop a strict or tracked pattern
    (#261); a strict path stops being enforced only when the coordinator
    restarts without its strict entry, and a local volume sends a restarted
    coordinator nothing, so it is checked again only by a new volume (#503).
    Before this check existed a sibling whose globs differed from the
    spawner's passed on the spawner's pattern *count*, and its stale writes
    landed with no signal (#190).
    """

    def __init__(
        self,
        root: str | os.PathLike[str],
        *,
        managed: tuple[str, ...] = (),
        on_error: Literal["strict", "degrade"] = "strict",
        on_stale_read: Literal["allow", "raise"] = "allow",
        on_stale_write: Literal["allow", "raise"] = "raise",
        config: LifecycleConfig | None = None,
        bind_host: str = "127.0.0.1",
        remote_endpoint: CoordinatorEndpoint | None = None,
        on_held: OnHeld = "displace",
    ) -> None:
        if on_error not in ("strict", "degrade"):
            raise ValueError(f"on_error must be 'strict' or 'degrade', got {on_error!r}")
        if on_stale_read not in ("allow", "raise"):
            raise ValueError(
                f"on_stale_read must be 'allow' or 'raise', got {on_stale_read!r}"
            )
        if on_stale_write not in ("allow", "raise"):
            raise ValueError(
                f"on_stale_write must be 'allow' or 'raise', got {on_stale_write!r}"
            )
        if on_held not in ("displace", "refuse"):
            raise ValueError(f"on_held must be 'displace' or 'refuse', got {on_held!r}")
        if on_held == "refuse":
            _check_refuse_mode(on_error, managed, remote_endpoint)
        if remote_endpoint is not None:
            # Cross-host demo path (R0b). Defense-in-depth: remote mode is gated by
            # the default-OFF flag, is strict-only (an unreachable coordinator must
            # fail closed, never degrade-open), and is coordinator-version-only —
            # no managed globs, because strict mode is load-once-at-spawn and cannot
            # be enabled on a coordinator this client did not spawn.
            if not RemoteCoordinatorConfig.from_env().enabled:
                raise ValueError(
                    "remote_endpoint requires the CCS_REMOTE_COORDINATOR env flag"
                )
            if on_error != "strict":
                raise ValueError(
                    "remote coordinator mode is strict-only (on_error must be 'strict')"
                )
            if managed:
                raise ValueError(
                    "remote coordinator mode is coordinator-version-only; managed globs "
                    "are not supported cross-host in v1"
                )

        self._root = Path(root).resolve()
        # Managed globs are coordinator-policy patterns (parent-repo-relative,
        # same grammar as tracked.yaml). They must be tracked AND strict for the
        # INVALID-deny to fire (is_strict_mode ⊂ is_tracked).
        self._managed: tuple[str, ...] = tuple(managed)
        # The managed globs as the coordinator's own policy reads them, built
        # once: a name is managed when any of its readings matches (as typed,
        # as the disk spells it, folded by the profile), so every spelling the
        # coordinator treats as a managed file counts here too. The volume puts
        # these globs in both the tracked and the strict set, so "strict" under
        # this policy is "managed".
        self._managed_policy = TrackedArtifactPolicy(
            coordinator_root=self._root,
            tracked_patterns=self._managed,
            strict_mode_paths=self._managed,
        )
        # How the attached coordinator keys file names, read at every local
        # attach (_attach): every per-file record below is keyed by this
        # profile's fold key, so each spelling of one file reaches one record.
        self._fold_profile: FoldProfile = "none"
        self._on_held = on_held
        # What the latest operator view said about the opted-in refusal. Only
        # refuse mode reads it, right after the view that set it.
        self._advertises_if_unheld = False
        # Whether the coordinator this volume attached to refuses a write inside
        # another session's compare-and-swap landing window (#670), from the
        # default /status every attach reads; None when that read failed.
        self._guards_commit_landing: bool | None = None
        self._on_error = on_error
        self._on_stale_read = on_stale_read
        self._on_stale_write = on_stale_write
        self._config = config
        self._bind_host = bind_host
        # Cross-host demo: when set, attach connects to THIS endpoint and never
        # spawns a local coordinator (R0b / plan C1). Preserved across fork so the
        # child re-attaches to the same remote coordinator under a fresh identity.
        self._remote_endpoint = remote_endpoint

        self._lock = threading.Lock()
        # A5: single-instance concurrency guard, SEPARATE from self._lock (which
        # protects identity mutation in reacquire and the degradation count;
        # _after_fork replaces both locks instead of taking them). A non-reentrant
        # threading.Lock here would deadlock with the reacquire-within-write_cas
        # path; instead we track the owning thread + a re-entry depth so the SAME
        # thread's nested internal calls (write_cas → reacquire → read) pass while
        # an OVERLAPPING call from a DIFFERENT thread raises. _guard_meta_lock is
        # held only for the microsecond check-then-set, never across an operation.
        self._guard_meta_lock = threading.Lock()
        self._guard_owner_ident: int | None = None
        self._guard_depth = 0
        self._degradation_count = 0
        self._endpoint: CoordinatorEndpoint | None = None
        # Set by the fork child-handler so the next read/write re-attaches (the
        # child cannot re-attach inside the fork handler — see _ensure_attached).
        self._needs_reattach = False
        # Per-path commit hashes for the Unit 2 write no-op-skip; declared here so
        # the fork handler and reacquire() can reset it.
        self._last_committed_hash: dict[str, str] = {}
        # SB-23 content-CAS baseline: the hash this instance last OBSERVED on disk
        # per path (seeded on read, advanced on its own writes). SEPARATE from
        # _last_committed_hash (own-write hashes for the no-op-skip fast path). At
        # write time a current disk hash that differs from this baseline is a
        # foreign / out-of-band edit. Cleared on remint/fork alongside the sibling.
        self._last_observed_hash: dict[str, str] = {}
        # Incarnations that write() may have left holding EXCLUSIVE/MODIFIED and
        # that no confirmed release has cleared yet, each with the paths it wrote.
        # The re-mint that abandons one releases it (see _remint); only write()
        # adds to it, because it is the only path that takes a grant a later
        # optimistic commit is refused on. The paths decide whether write_cas
        # must rotate first: a held grant refuses a commit of that file only.
        self._grant_incarnations: dict[str, set[str]] = {}
        # The paths the latest release pass's answer reported still held, grant
        # by grant (#185). A commit of one refused other_holder is refused by
        # this volume's own grant, which it then names as such (#434); any other
        # path still in the record was not released either, but whether its
        # grant still stands is unknown.
        self._release_held_paths: set[str] = set()
        # Per path, the incarnation whose read registered this volume's standing
        # SHARED view of it (#185). A re-mint moves every later request to
        # a new incarnation but leaves that view with the one that took it, so a
        # transfer of the path must present it. Written only where a read
        # registered (_read_impl, _read_with_version), never on a verification,
        # denied, failed or unanswered read; a transferred path leaves it.
        self._read_incarnations: dict[str, str] = {}
        # Per path, the ``handoff`` key the answer to this volume's latest read
        # of it carried (#185): its transfer record, projected for this
        # session. No entry when that answer carried none. Read through
        # read_handoff(), which is how the MCP read tool relays a read's
        # provenance without changing what the read calls return.
        self._read_handoffs: dict[str, dict] = {}
        # Kept across a fork: the child may hold bytes its parent read.
        self._unconfirmed_reads = UnconfirmedReads()
        # Per path, the coordinator epoch a commit of it names. Kept across a new
        # attempt, and across a fork for the reason above: an older number can
        # only have a commit refused.
        self._epochs = EpochTokens()
        # Every incarnation a request of this volume named whose end the
        # coordinator has not confirmed (#525). Each one that reached the
        # coordinator left records there; a re-mint ends those the volume no
        # longer references, and close() ends them all. An incarnation never
        # named never reached it and is never sent anything. Once its end is
        # confirmed the coordinator has forgotten it, so nothing is sent under
        # it again: a strict pre-edit would admit what it denied before.
        self._unended_incarnations: set[str] = set()
        # The agent id of every attempt this session minted, kept apart from the
        # grant records because a grant can outlive its record.
        self._minted_agent_ids: set[uuid.UUID] = set()
        # close() has run: every operation but close() raises from here on, and
        # a close the coordinator did not confirm sends what is still recorded
        # when called again. A forked child inherits it.
        self._closed = False

        self._mint_identity()
        self._attach()
        # A forked child must not share the parent's identity (single-writer
        # would conflate them) or its cached endpoint/connection. Joined only
        # once construction succeeded, so a constructor that raised leaves
        # nothing behind for a forked child to reset.
        _FORK_RESET_VOLUMES.add(self)

    # --- identity -----------------------------------------------------------

    def _mint_identity(self) -> None:
        # A v4 UUID string satisfies the coordinator's session_id regex
        # (``_SESSION_ID_RE``). Per-instance (not per-process): two volumes in
        # one process are distinct writers. The session id is stable for the
        # volume's lifetime; what a re-mint changes is the incarnation, which
        # every request carries in the subagent field, so the coordinator's
        # grant-row key ``session_to_agent_id(session_id, incarnation)`` is new
        # per attempt while the session id is not.
        self._session_id = str(uuid.uuid4())
        self._start_attempt()
        self._new_principal_claim()

    def _new_principal_claim(self) -> None:
        # The caller principal is bound to the SESSION, so it is obtained once per
        # session — at attach, and in a forked child for the child's own session —
        # and never at _remint, which keeps the session (plan KTD14). A long-lived
        # caller holds the nonce and the principal in memory and never looks a
        # principal up by the identity it names, so it cannot present another
        # identity's by accident (KTD5). That is accident-resistance, not
        # unreadability: the coordinator keeps every principal it issued in
        # ``.coherence/state.db``, which any process of the same OS user can read.
        # The nonce lives as long as the session: it is what a later claim
        # presents to re-obtain the binding after a lost answer or a refused
        # principal (R20). ``_principal`` is ``None`` until the claim at attach,
        # and for good against a coordinator that issues none.
        self._mint_nonce = secrets.token_urlsafe(32)
        self._principal: str | None = None
        # The last claim's outcome (the PrincipalClaim vocabulary): "unconfirmed"
        # is claimed again, same nonce, before the next request; "refused" (the
        # session is bound under another nonce) is never claimed again.
        self._claim_outcome: str | None = None

    @staticmethod
    def _new_incarnation() -> str:
        # 32 lowercase hex characters, inside the coordinator's subagent-id shape
        # (``^[A-Za-z0-9_-]{1,64}$``). The shape is load-bearing: the coordinator
        # reads an out-of-shape value as "no subagent", which would put every
        # attempt on the ONE parent row and bring back the sticky deny a re-mint
        # exists to shed.
        return uuid.uuid4().hex

    def _start_attempt(self) -> None:
        """Mint the incarnation every request names from now on, and keep it
        among the attempts :meth:`attempt_of` names as this volume's."""
        self._incarnation = self._new_incarnation()
        self._minted_agent_ids.add(session_to_agent_id(self._session_id, self._incarnation))

    def _after_fork(self) -> None:
        # Runs in the child after fork, where the forking thread is the only
        # thread. A lock another parent thread held at the fork stays held here
        # with nothing left to release it, and an operation it had in flight
        # never finishes, so replace the locks instead of taking them and drop
        # that operation's claim on the single-op guard.
        self._lock = threading.Lock()
        self._guard_meta_lock = threading.Lock()
        self._guard_owner_ident = None
        self._guard_depth = 0
        # Re-mint identity (a forked child is a new writer, so it gets its own
        # session id, not just a new incarnation), drop the inherited endpoint
        # (its connection/secret context belongs to the parent), and clear
        # per-path beliefs the child has not established itself. Releases
        # NOTHING, and forgets the grants write() recorded: those belong to the
        # parent's identity, which is still live in the parent. It ends none
        # of the parent's incarnations either: the parent still owns them.
        self._session_id = str(uuid.uuid4())
        self._minted_agent_ids.clear()
        self._start_attempt()
        # The parent's principal is bound to the parent's session: discard it
        # (and its nonce); the child claims for its own session when it
        # re-attaches.
        self._new_principal_claim()
        self._grant_incarnations.clear()
        self._unended_incarnations.clear()
        self._release_held_paths.clear()
        self._read_incarnations.clear()
        self._read_handoffs.clear()
        self._endpoint = None
        # What the parent's attach read; the child answers for itself once
        # it re-attaches.
        self._guards_commit_landing = None
        self._needs_reattach = True
        self._last_committed_hash.clear()
        self._last_observed_hash.clear()  # SB-23: child re-seeds its own baselines

    def _ensure_attached(self) -> None:
        """Lazily re-attach after a fork dropped the endpoint.

        ``_after_fork`` re-mints identity and clears the endpoint but cannot
        re-attach in the fork handler (the coordinator-client context is the
        parent's). The child's first ``read``/``write`` re-attaches here,
        sibling-attaching to the coordinator under the child's fresh identity.
        A no-op outside the post-fork window. Under ``on_error="strict"`` a
        failed attempt keeps that window open: every ``read``,
        ``read_with_version``, ``read_with_version_generation``, ``write``,
        ``write_cas``, ``write_cas_at``, ``atomic_publish``, ``read_for_basis``,
        ``check_basis``, ``commit_if_basis``, ``effect_begin``,
        ``effect_settle`` and ``get_effect_record`` retries until one attaches.

        The operations that send a request pass through here first, so a
        closed volume raises here, before anything is sent. :meth:`release`
        and :meth:`reacquire` check for themselves, and :meth:`close` is the
        one operation a closed volume accepts.
        """
        self._require_open()
        if self._endpoint is None and self._needs_reattach:
            # Cleared BEFORE the attempt: _attach reads .coherence/ files, and
            # under the install() shim with a managed glob that matches them each
            # of those reads re-enters here. The cleared flag stops the recursion.
            self._needs_reattach = False
            degradations_before = self._degradation_count
            try:
                self._attach()
            except BaseException as exc:
                # Detach in both modes: a failure can escape after the endpoint
                # was resolved (an interrupt during the strict check), and an
                # endpoint left set would route later ops through a coordinator
                # never confirmed to enforce our paths. Strict re-arms, so the
                # next read or write retries the re-attach instead of taking the
                # unattached branch — which skips the coordinator and its
                # invalidations for the child's whole life (the retry runs only
                # while the endpoint is None). Degrade keeps its one attempt, as
                # at construction, and so runs best-effort from here on: record
                # that, since an error _attach did not route through
                # _fail_closed_or_degrade would otherwise leave is_degraded False.
                self._endpoint = None
                if self._on_error == "strict":
                    self._needs_reattach = True
                elif self._degradation_count == degradations_before:
                    # Unchanged count: _attach did not record this failure itself
                    # (a handled one whose warning a caller escalated to an error
                    # escapes here already counted). Suppress our own escalated
                    # warning so the failure propagates as itself — an interrupt
                    # must not come back as an Exception.
                    with contextlib.suppress(CoherenceDegradedWarning):
                        self._record_degraded(f"re-attach after fork failed: {exc!r}")
                raise

    @property
    def session_id(self) -> str:
        """The per-instance coordinator session id (a v4 UUID string).

        Stable for the volume's lifetime: :meth:`reacquire` and the optimistic
        retries shed stale coordinator state without changing it. A forked child
        gets its own. The coordinator keys its grant rows on :attr:`agent_id`,
        not on this."""
        return self._session_id

    @property
    def incarnation(self) -> str:
        """The current attempt's incarnation (32 lowercase hex characters): the
        value every request this volume sends next carries in its subagent
        field (``agent_id`` in the request body).

        Read-only. A new one is minted for each new attempt: by every
        :meth:`reacquire`; by :meth:`write_cas_at` and :meth:`atomic_publish`
        before they read; by :meth:`write_cas` before a retry, and before its
        first attempt when this volume's own :meth:`write` may still hold the
        file; and in a forked child, which also gets a new :attr:`session_id`.
        Nothing else changes it, so it is stable between those points, and a
        value read after an operation returns names the attempt that operation
        finished on. :meth:`release` and :meth:`close` start no attempt.
        Several requests can name an older incarnation: the release of a write
        grant that incarnation abandoned, a :meth:`release` or :meth:`close` of
        a grant it holds, a :meth:`transfer`, whose grants each name the
        incarnation that holds this volume's claim on that path, and the end
        of one the volume no longer uses (#525).

        Each incarnation a request named leaves records at the coordinator.
        A new attempt ends every older one the volume no longer references:
        neither the current one nor one holding a read a :meth:`transfer`
        would present. :meth:`close` ends them all. The coordinator then
        forgets an ended incarnation, so its rows, heartbeat and ``/status``
        entry go, and no request names it again. An incarnation that never sent
        a request costs nothing."""
        return self._incarnation

    @property
    def agent_id(self) -> str:
        """The coordinator identity the next request is keyed on, in the form
        the coordinator's ``/status`` reports as ``sessions[].agent_id``:
        ``str(session_to_agent_id(session_id, incarnation))``.

        The coordinator records grants, read views and a commit's writer
        against this, not against :attr:`session_id`, so a caller that names
        this volume to a third party (for example a registry joined against
        ``/status``) names it by this value. Read-only and derived on each
        access from :attr:`session_id` and :attr:`incarnation`: it changes
        exactly when either does and is stable between re-mints. It is not the
        caller principal, which is bound to the session and never exposed."""
        return str(session_to_agent_id(self._session_id, self._incarnation))

    def attempt_of(self, agent_id: str) -> Literal["current", "earlier"] | None:
        """Which of this volume's attempts ``agent_id`` names, given in either
        spelling the coordinator publishes (hyphenated, as ``/status`` lists
        it, or 32 hex, as a refusal names a holder): ``"current"`` for the one
        :attr:`agent_id` names now; ``"earlier"`` for any this volume's session
        started before it, whether or not a grant under it is still recorded,
        since a grant can outlive its record; ``None`` for any other id, another
        agent's or one that does not parse. A forked child is a new session, so
        its parent's attempts are ``None`` to it. Sends nothing, never raises."""
        named = parse_agent_id(agent_id)  # None for an id that does not parse, which matches none
        if named == session_to_agent_id(self._session_id, self._incarnation):
            return "current"
        return "earlier" if named in self._minted_agent_ids else None

    @property
    def root(self) -> Path:
        """The volume's root, resolved (absolute, symlinks followed) once at
        construction. Read-only and fixed for the volume's lifetime, a forked
        child's included. Paths this volume accepts are relative to it, or
        absolute and inside it; a local coordinator (any but a
        ``remote_endpoint``) keeps its state in ``root / ".coherence"``."""
        return self._root

    @property
    def is_attached(self) -> bool:
        """True if a coordinator endpoint was resolved (strict-mode owner)."""
        return self._endpoint is not None

    @property
    def guards_commit_landing(self) -> bool | None:
        """Whether the coordinator this volume attached to refuses a
        :meth:`write` made while another session's compare-and-swap commit of
        the file has not reached disk (#670), raising
        :class:`~ccs.core.exceptions.CommitLanding`: it advertises
        ``pre_edit_commit_landing`` on its default ``/status``.

        ``True``: it does, on the files it holds strict. ``False``: it does
        not (the Node coordinator, or a Python coordinator from before the
        guard), so such a write is admitted and is overwritten when the
        commit lands. ``None``: cannot tell, because this volume's attach
        could not read that status, or it has not attached (including after a
        fork, until the child's first request attaches it again). Read at
        every attach, whatever the volume's managed globs; an attach never
        fails for it. Read-only; sends nothing.

        A ``remote_endpoint`` volume reports ``False`` once its attach reads
        the status, whatever the coordinator advertises: it sends its paths
        as keys, and the coordinator guards only writes of the files it holds,
        so neither its plain writes nor its compare-and-swap commits are part
        of the guard, even between two remote volumes."""
        return self._guards_commit_landing

    @property
    def principal_claim_outcome(self) -> PrincipalClaimOutcome:
        """What this session's last caller-principal claim settled — the
        ``PrincipalClaim`` vocabulary, plus :data:`PRINCIPAL_CLAIM_NOT_ATTEMPTED`
        while no claim has been made for the session.

        ``bound``: the session holds its principal and presents it on every
        request. ``unsupported``: the coordinator issues none, so none is
        presented. ``unconfirmed``: the last claim's answer was lost; the same
        nonce is claimed again before the next request. ``refused``: the
        session is bound under another nonce, nothing is claimed again, and
        every request a require-class route (or, for a presented principal, any
        route) refuses raises :class:`~ccs.core.exceptions.CallerPrincipalRefused`
        — durable for this session, so a reader can tell "this session lost
        coordination" from a transient ahead of its next write. Read by the
        MCP ``swg_status``. Never the principal or the nonce."""
        return self._claim_outcome or PRINCIPAL_CLAIM_NOT_ATTEMPTED

    # --- single-instance concurrency guard (A5) -----------------------------

    @contextlib.contextmanager
    def _single_op_guard(self) -> Iterator[None]:
        """Reject overlapping use of ONE instance across threads (A5).

        A :class:`CoherentVolume` instance is single-threaded by contract: one
        operation at a time. Concurrent ``read``/``write``/``write_cas`` on the
        same instance from different threads could split an in-flight CAS across
        identities (a re-mint or ``_after_fork`` rotates the coordinator identity
        while the lock-free op path reads it). This guard makes that misuse LOUD
        rather than silently corrupting: a second thread entering while another
        holds the guard raises ``InternalConcurrencyError`` (a ``CoherenceError``
        subclass).

        Re-entrant for the SAME thread so internal nesting works (``write_cas``
        calls :meth:`reacquire`, which calls :meth:`read`): the owning thread
        bumps a depth counter instead of self-deadlocking. A separate
        non-reentrant ``threading.Lock`` would deadlock that path, and silently
        serializing instead of raising would hide the misuse + risk deadlock with
        ``self._lock`` — so we detect-and-raise, never block.
        """
        ident = threading.get_ident()
        with self._guard_meta_lock:
            if self._guard_owner_ident is not None and self._guard_owner_ident != ident:
                # A server-misuse bug (the MCP server serializes tool access), not
                # an agent-recoverable deny — typed so the mapper never relays it
                # as a retryable stale view.
                raise InternalConcurrencyError(
                    "CoherentVolume is single-threaded; concurrent use detected. "
                    "One operation at a time per instance — use one instance per "
                    "thread (an in-flight read/write/write_cas can re-mint identity "
                    "via reacquire, so overlapping ops on one instance could split a "
                    "CAS across identities)."
                )
            self._guard_owner_ident = ident
            self._guard_depth += 1
        try:
            yield
        finally:
            with self._guard_meta_lock:
                self._guard_depth -= 1
                if self._guard_depth <= 0:
                    self._guard_depth = 0
                    self._guard_owner_ident = None

    # --- attach dispatch ----------------------------------------------------

    def _attach(self) -> None:
        """Dispatch attach: local spawn-with-strict, or remote connect-only.

        Remote mode (the cross-host demo) NEVER spawns a local coordinator.

        A remote coordinator's disk is not this volume's, so its records stay
        keyed exactly and its paths are sent as keys; a local attach keys them
        by the profile the coordinator advertises."""
        # Cannot tell until this attach reads the coordinator's status.
        self._guards_commit_landing = None
        if self._remote_endpoint is not None:
            self._attach_remote()
        else:
            self._attach_with_strict()

    def _attach_remote(self) -> None:
        """Connect-only attach to a REMOTE coordinator — never spawn (plan C1).

        The endpoint was supplied explicitly, so we set it directly and read
        nothing from the local ``.coherence/`` directory. We do NOT call
        ``connect_or_spawn``: a remote client with no local ``server.pid`` would
        otherwise spawn a second, LOCAL coordinator and silently split this writer
        and its peer onto different coordinators — the demo would "work" for the
        wrong reason. A remote coordinator we cannot reach fails closed (remote
        mode is strict-only). Response-body semantics (deny / degrade / 401) are
        enforced on the actual read/write ops (R2)."""
        endpoint = self._remote_endpoint
        try:
            _coordinator_get(endpoint, "/status")
        except CoordinatorUnavailable as exc:
            # Transport failure = unreachable -> fail closed (strict raises, so the
            # lines below are unreachable today). They are kept defensively: if a
            # future non-strict remote mode ever lets the failure return instead of
            # raise, we must stay DETACHED, never attached to a dead endpoint.
            self._unreachable_or_degrade(f"remote coordinator unreachable: {exc}", cause=exc)
            self._endpoint = None
            return
        except urllib.error.HTTPError as exc:
            # R2: a 401 at attach is a wrong/missing secret — fail loud + closed.
            if exc.code == 401:
                raise RemoteAuthFailed(
                    "remote coordinator rejected the bearer token (401) at attach; "
                    "the remote secret (CCS_REMOTE_SECRET_FILE) does not match the "
                    "coordinator's hook.secret"
                ) from exc
            # Any other non-2xx at attach (403 Host mismatch, 503 draining, ...)
            # fails CLOSED here rather than deferring a misconfig to the first op.
            self._fail_closed_or_degrade(
                f"remote coordinator returned HTTP {exc.code} at attach"
            )
            self._endpoint = None
            return
        self._endpoint = endpoint
        # This volume names its files as keys, and the coordinator marks and
        # checks only file-named commits, so none of its writes is guarded
        # whatever the status advertises (#670).
        self._guards_commit_landing = False
        self._claim_principal()

    # --- spawn-with-strict --------------------------------------------------

    def _attach_with_strict(self) -> None:
        coherence_dir = self._root / ".coherence"
        pid_file = coherence_dir / "server.pid"
        cfg = self._config or LifecycleConfig()

        # Before the pre-probe and the policy merge below (#498): through a link
        # in .coherence the probe reaches another workspace's port and the merge
        # writes where the link points, ahead of the start's own check.
        try:
            check_coherence_dir(self._root)
        except CoherenceDirRefused as exc:
            self._state_dir_refusal_or_degrade(exc)
            return

        # Strict mode is load-once-at-startup, so only the process that SPAWNS
        # the coordinator can enable it. Write our policy YAML only when no
        # coordinator is running yet (we are about to spawn it). If one is
        # already running we must NOT mutate its policy files: our write cannot
        # take effect (load-once), and clobbering a foreign coordinator's policy
        # is a side effect on someone else's workspace. We verify enforcement
        # after attaching instead.
        pre_existing = running_coordinator_port(pid_file, cfg, bind_host=self._bind_host) is not None
        if not pre_existing:
            # The service that serves this workspace is down, and it reads the
            # policy files at its next start: write nothing and start nothing.
            if runs_as_service(self._root):
                self._unreachable_or_degrade(why_none_is_started(self._root, self._bind_host))
                self._endpoint = None
                return
            try:
                write_start_policy(self._root, self._managed)
            except CoherenceDirRefused as exc:
                # A link made after the check above; the writer checks again.
                self._state_dir_refusal_or_degrade(exc)
                return
            except PolicyFileRefused as exc:
                # A policy file it cannot load, lock or write (#305, #499). It
                # is the user's to fix, so start nothing: the refusal names it.
                self._policy_refusal_or_degrade(exc)
                return

        # No coordinator to spawn or attach, and an endpoint that cannot be
        # resolved, are the same fact for the caller as a coordinator that is
        # gone: nothing will answer. A raw spawn error is not one of them and
        # still propagates as itself.
        try:
            port = connect_or_spawn(self._root, config=cfg, bind_host=self._bind_host)
        except CoherenceDirRefused as exc:
            # A link made after the check above; the start checks again.
            self._state_dir_refusal_or_degrade(exc)
            return
        except StoreHeldError as exc:
            self._store_held_or_degrade(exc)
            return
        except BackendBindRefused as exc:
            # The coordinator this volume started refused the store this environment selects.
            self._backend_refusal_or_degrade(exc)
            return
        if port == -1:
            self._unreachable_or_degrade(
                "coordinator unavailable (could not spawn or attach for this workspace)"
            )
            self._endpoint = None
            return

        try:
            self._endpoint = resolve_endpoint(self._root)
        except CoordinatorUnavailable as exc:
            self._unreachable_or_degrade(str(exc), cause=exc)
            self._endpoint = None
            return

        # Verify that the coordinator enforces strict mode for EVERY managed
        # glob, from the glob sets it publishes in its operator view. One
        # post-attach check covers the cases:
        #   * we spawned the coordinator      -> it loaded our YAML -> enforced
        #   * a sibling spawned it with the SAME globs -> the fleet case: enforced
        #   * a sibling spawned it with OTHER globs, a foreign coordinator
        #     (e.g. a Claude Code session), or a policy that ignores our globs
        #     -> our globs are not enforced and an attach adds none -> fail
        #     closed, naming them. The comparison is literal and taken once;
        #     the coordinator keeps the answer true for its lifetime (#261:
        #     strict wins over ignore, /policy/untrack refuses a strict path,
        #     a reload never drops a strict pattern).
        #   * the sets cannot be read (an older coordinator publishing counts
        #     only, a Node coordinator of plugin 0.6.0 or earlier, a failed
        #     /status) -> cannot tell -> fail closed, saying so; never read as
        #     enforced.
        # A pattern COUNT is not a check: the spawner's one pattern satisfied
        # every later attacher, whose untracked paths then answered every hook
        # as if enforced, so its stale writes landed with no signal (#190).
        if self._managed:
            try:
                enforcement = self._read_glob_enforcement()
            except CoordinatorUnavailable as exc:
                # The view's GET got no usable answer: detach as below, then
                # type it. Degrade warns exactly as it does for "cannot tell".
                self._endpoint = None
                self._unreachable_or_degrade(
                    self._enforcement_failure(self._unreadable_view(exc)), cause=exc
                )
                return
            if not enforcement.confirmed:
                # Detach BEFORE failing, in both modes. Do NOT keep a live
                # endpoint to a coordinator that does not enforce our paths —
                # that would route reads/writes through it while is_attached
                # reported True. Degrade falls through detached, mirroring the
                # other two degrade branches; strict raises detached rather
                # than relying on the caller to drop the endpoint.
                self._endpoint = None
                self._fail_closed_or_degrade(self._enforcement_failure(enforcement))
                return
            if self._on_held == "refuse" and not self._advertises_if_unheld:
                # Before the claim, so a coordinator that would displace a holder
                # receives nothing.
                self._endpoint = None
                raise RefuseModeUnsupported(_IF_UNHELD_NOT_ADVERTISED_MESSAGE)
        view = self._read_fold_view()
        # Before the claim, so a coordinator this volume must not join receives nothing.
        if self._refused_the_joined_backend(view.status):
            return
        self._adopt_fold_profile(view)
        self._claim_principal()

    def _refused_the_joined_backend(self, status: dict | None) -> bool:
        """Whether this volume refused the coordinator it reached: its
        environment selects Postgres, and ``status``, the coordinator's
        default ``/status`` answer, does not say it serves from Postgres or
        could not be read (None). A coordinator this volume started itself
        names the store this environment selects, so the check needs no word
        on who started it."""
        try:
            check_joined_backend(status)
        except BackendBindRefused as exc:
            self._backend_refusal_or_degrade(exc)
            return True
        return False

    def _adopt_fold_profile(self, view: _FoldView) -> None:
        """Key this volume's records as the attached coordinator keys file
        names, by ``view``, read from its ``/status``. Refuse mode, which
        promises a holder its file under every spelling, cannot rely on a
        profile it could not read or one folded by another table, so it fails
        closed, detached, before the claim, as the capability check above
        does."""
        self._fold_profile = view.profile
        if self._on_held != "refuse" or view.doubt is None:
            return
        self._endpoint = None
        refusal = CoordinatorUnreachable if view.unanswered else RefuseModeUnsupported
        raise refusal(_fold_profile_refusal_message(view.doubt))

    def _read_fold_view(self) -> _FoldView:
        """The fold fields of the default ``/status`` tier, which every
        coordinator serves; the operator tier the glob check reads is not
        served by a Node coordinator of plugin 0.6.0 or earlier. Only the
        failure's type is named, never its text. The same answer says whether
        the coordinator guards a commit's landing window
        (:attr:`guards_commit_landing`), which a volume with no managed globs,
        whose attach reads no operator view, needs too, and the view carries
        the answer for the check of the store the coordinator serves from."""
        try:
            status = _coordinator_get(self._endpoint, "/status")
        except CoordinatorUnavailable as exc:
            return _FoldView("none", f"{type(exc).__name__} reading /status", unanswered=True)
        except Exception as exc:  # any other failure to read it is "cannot tell"
            return _FoldView("none", f"{type(exc).__name__} reading /status")
        self._guards_commit_landing = _guards_commit_landing_of(status)
        return _fold_view_of(status)._replace(status=status if isinstance(status, dict) else None)

    def _enforcement_failure(self, enforcement: ManagedGlobEnforcement) -> str:
        """The message for an attach the per-glob check did not confirm: which
        globs are not enforced, or why enforcement could not be told, and how
        to make the coordinator enforce them."""
        tail = f" {self._enforcement_remedy()} {_ENFORCEMENT_OFF_IN_DEGRADE}"
        if enforcement.unavailable is not None:
            globs = ", ".join(self._managed)
            return (
                f"enforcement of managed glob(s) {globs} cannot be confirmed: "
                f"{enforcement.unavailable}; failing closed." + tail
            )
        globs = ", ".join(enforcement.unenforced)
        return (
            "attached to a coordinator whose policy does not enforce strict mode for "
            f"managed glob(s) {globs}: they are not in its strict set, not tracked, "
            "or ignored."
            + tail
        )

    def _enforcement_remedy(self) -> str:
        """How to make the attached coordinator enforce this volume's globs, by
        the backend its pid file names. The Node coordinator, which no volume
        starts, is never told to stop: the next volume would then start the
        Python coordinator on the store Node created, which refuses it."""
        if coordinator_backend(self._root) == NODE_BACKEND:
            return _NODE_COORDINATOR_REMEDY
        if runs_as_service(self._root):
            return _SERVED_COORDINATOR_REMEDY
        return _SPAWNED_COORDINATOR_REMEDY

    def _claim_principal(self) -> None:
        """Obtain this session's caller principal: once per session, at attach.

        A coordinator that answers 404 issues none (the sibling Node coordinator,
        or an older Python one) and the volume proceeds without a header, as
        before. A claim REFUSED because the session is already bound under
        another nonce routes through ``on_error`` as the typed
        :class:`~ccs.core.exceptions.CallerPrincipalRefused` and is never made
        again: a retry would present the same nonce and meet the same refusal,
        and a new nonce would be a second claimant (KTD11). The one repeat is a
        strict forked child: a refusal during its lazy re-attach leaves it
        detached (:meth:`_ensure_attached`), so each later operation re-runs the
        re-attach, presents the SAME nonce and raises again; it never runs
        without a principal. An UNCONFIRMED claim
        may have bound anyway (R20): it routes through ``on_error`` too — strict
        raises, degrade warns once — and the SAME nonce is claimed again before
        this volume's next request (:meth:`_settle_unconfirmed_claim`). Nothing
        is re-minted."""
        if self._endpoint is None:
            return
        claim = claim_caller_principal(self._endpoint, self._session_id, self._mint_nonce)
        self._adopt_claim(claim)
        if claim.outcome == "refused":
            self._refuse_principal(
                CALLER_PRINCIPAL_CLAIMED_REASON,
                f"coordinator caller principal not obtained (refused: {claim.detail})",
            )
        elif claim.outcome == "unconfirmed":
            message = (
                f"coordinator caller principal not obtained (unconfirmed: {claim.detail}); "
                "the same mint nonce is claimed again before the next request"
            )
            # Only a claim that got no answer at all is "unreachable"; an
            # answer that bound nothing (a redirect, an error status) keeps
            # the plain error, as it does for the hook client sharing the path.
            if claim.transport_failed:
                self._unreachable_or_degrade(message)
            else:
                self._fail_closed_or_degrade(message)

    def _adopt_claim(self, claim: PrincipalClaim) -> None:
        """Record ``claim``'s outcome, and the principal it settles: the bound
        one, or none when the coordinator issues none."""
        self._claim_outcome = claim.outcome
        if claim.outcome == "bound":
            self._principal = claim.principal
        elif claim.outcome == "unsupported":
            self._principal = None

    def _settle_unconfirmed_claim(self) -> None:
        """Claim again, presenting the SAME nonce, while this session's last
        claim is unconfirmed — before every request, until an answer settles it.

        A bind that landed while its answer was lost leaves the session bound
        and this volume without the principal every require-class route now
        demands; this is the recovery R20 promises, and it adds no binding (the
        nonce is the first claim's). Still unconfirmed: the request goes out
        without a principal and reports its own outcome. Refused now: routes
        through ``on_error`` as at attach."""
        if self._claim_outcome != "unconfirmed" or self._endpoint is None:
            return
        claim = claim_caller_principal(self._endpoint, self._session_id, self._mint_nonce)
        self._adopt_claim(claim)
        if claim.outcome == "refused":
            self._refuse_principal(
                CALLER_PRINCIPAL_CLAIMED_REASON,
                f"coordinator caller principal not obtained (refused: {claim.detail})",
            )

    def _refuse_principal(self, reason: str, message: str) -> None:
        """A CLAIM that did not bind, through ``on_error``: strict raises the
        typed :class:`~ccs.core.exceptions.CallerPrincipalRefused` carrying
        ``reason``; degrade warns once and counts, and the volume goes on
        without a principal — the routes that admit none still serve it, and a
        request one of them refuses raises from :meth:`_post` in both modes.
        ``message`` never carries a principal or a nonce."""
        if self._on_error == "strict":
            raise CallerPrincipalRefused(reason, message)
        self._record_degraded(message)

    # --- strict-mode verification (used by tests + callers) -----------------

    def managed_glob_enforcement(self) -> ManagedGlobEnforcement:
        """Check every managed glob against the glob sets the coordinator
        publishes in its operator view (``/status?detail=full``, the same view
        the status command reads), by the coordinator's own rule: a path is
        enforced when it is tracked (a default or user-added pattern), matches
        a strict pattern, and matches no ignored pattern. So a glob is enforced
        when the coordinator carries it in its strict set and its tracked set
        and not in its ignored set. The globs are compared as the strings this
        volume wrote to the policy files, which is what a sibling that declared
        the same globs wrote too; a coordinator that enforces the same paths
        under another spelling, or ignores them under a covering pattern, is
        not matched, so the answer is as literal as the comparison.

        The attach checks this answer once, and the coordinator keeps it true
        while it runs (#261): ``/policy/untrack`` refuses, with the typed reason
        ``untrack_strict_path`` and nothing written, an entry covering a path it
        holds in strict mode; an ignored pattern never takes a strict path off
        the tracked set, whether it was on disk at spawn or arrived later, and
        however broadly it is spelled; and the hot reload behind
        ``/policy/track`` and ``/policy/untrack`` never drops a strict or
        tracked pattern. A strict path stops being enforced only when the
        coordinator restarts without its strict entry, and a volume attaching
        to that coordinator is checked again. (A coordinator that predates the
        fix lets an untrack or a covering ignore put a managed path on the
        untracked fast path — a read reports version 0 and a CAS commit is
        accepted at any expected version — with no signal unless a caller asks
        this method again.)

        The view is read for this check only. When it cannot be read, or carries
        no glob sets, the result is ``unavailable`` with the reason, and nothing
        is concluded about the globs: the attach fails closed on it, and never
        takes a count for confirmation.
        """
        self._require_open()
        try:
            return self._read_glob_enforcement()
        except CoordinatorUnavailable as exc:
            return self._unreadable_view(exc)

    @staticmethod
    def _unreadable_view(exc: Exception) -> ManagedGlobEnforcement:
        """The "cannot tell" answer for a view whose GET raised ``exc``. Only
        the exception's type is named, never its text."""
        return ManagedGlobEnforcement((), (), f"{type(exc).__name__} reading the operator view")

    def _read_glob_enforcement(self) -> ManagedGlobEnforcement:
        """:meth:`managed_glob_enforcement`'s check, except that a GET that got
        no usable answer raises the client's ``CoordinatorUnavailable`` rather
        than answering "cannot tell": the attach types it as
        :class:`~ccs.core.exceptions.CoordinatorUnreachable`, which a string
        could not carry."""
        globs = self._managed
        if self._endpoint is None:
            return ManagedGlobEnforcement((), (), "the volume is not attached")
        try:
            status = _coordinator_get(
                self._endpoint,
                "/status?detail=full",
                extra_headers={"Coherence-Local-Operator": "true"},
            )
        except CoordinatorUnavailable:
            raise
        except urllib.error.HTTPError as exc:
            # Only the status code is relayed, never the body.
            return ManagedGlobEnforcement((), (), _operator_view_refusal(exc.code))
        except Exception as exc:  # any other failure to read the view is "cannot tell"
            return self._unreadable_view(exc)
        self._advertises_if_unheld = (
            isinstance(status, dict) and status.get("pre_edit_if_unheld") is True
        )
        summary = status.get("policy_summary") if isinstance(status, dict) else None
        sets: dict[str, set[str]] = {}
        for key in (
            "tracked_patterns", "user_added_patterns", "ignored_patterns", "strict_mode_patterns",
        ):
            value = summary.get(key) if isinstance(summary, dict) else None
            if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
                return ManagedGlobEnforcement(
                    (), (),
                    "the coordinator publishes no glob sets in its operator view "
                    "(an older coordinator, whose summary carries only counts)",
                )
            sets[key] = set(value)
        tracked = sets["tracked_patterns"] | sets["user_added_patterns"]
        ignored = sets["ignored_patterns"]
        enforced = tuple(
            g for g in globs
            if g in sets["strict_mode_patterns"] and g in tracked and g not in ignored
        )
        unenforced = tuple(g for g in globs if g not in enforced)
        return ManagedGlobEnforcement(enforced, unenforced, None)

    def strict_mode_active(self) -> bool:
        """True if the attached coordinator reports any strict-mode patterns.

        A COARSE check: it reads ``strict_mode_pattern_count > 0`` from the
        default-tier ``/status`` summary, so it says nothing about WHICH patterns
        are strict. The attach check uses :meth:`managed_glob_enforcement`, which
        compares this volume's own globs against the published sets. Returns
        False if unattached or if the status surface is unavailable.
        """
        self._require_open()
        if self._endpoint is None:
            return False
        count = self._policy_summary_value("strict_mode_pattern_count")
        return isinstance(count, int) and count > 0

    def _policy_summary_value(self, key: str) -> object | None:
        if self._endpoint is None:
            return None
        try:
            status = _coordinator_get(self._endpoint, "/status")
        except Exception:  # status is best-effort; any failure → unknown
            return None
        if not isinstance(status, dict):
            return None
        summary = status.get("policy_summary")
        if isinstance(summary, dict) and key in summary:
            return summary[key]
        return status.get(key)

    def coordinator_status(self) -> dict | None:
        """The coordinator ``/status`` document, or ``None`` if unattached or the
        status surface is unreachable.

        Best-effort (any failure → ``None``). The MCP ``swg_status`` tool uses it
        to split ``off`` (reachable, no strict patterns) from ``unknown``
        (unreachable) — a distinction :meth:`strict_mode_active` collapses to
        ``False`` — and to read the tracked-artifact versions for ``per_path``.
        """
        self._require_open()
        if self._endpoint is None:
            return None
        try:
            status = _coordinator_get(self._endpoint, "/status")
        except Exception as exc:  # best-effort; any failure → unknown
            logger.debug("coordinator_status probe failed: %s", exc)
            return None
        return status if isinstance(status, dict) else None

    # --- read / write / reacquire contract (Unit 2) -------------------------

    def read(self, path: str | os.PathLike[str]) -> bytes:
        """Read a workspace file and register a SHARED view of it.

        Always returns the current on-disk bytes. The ``pre-read`` call records
        this instance as a SHARED reader@hash on the coordinator — that is what
        makes a *later* peer write invalidate this instance (the sequential
        stale-read→write guard). Under the default ``on_stale_read="allow"`` a
        stale-read response never makes ``read()`` raise (returning current
        bytes is always safe); under ``on_stale_read="raise"`` a strict-mode
        foreign-edit / stale-view deny raises
        :class:`~ccs.core.exceptions.StaleView` instead — recover via
        :meth:`reacquire`.

        The strict deny is **sticky** (KTD-T): if this instance is already
        ``INVALID`` on a strict path, ``pre-read`` does NOT re-grant SHARED, so
        ``read()`` returns the fresh bytes yet the instance stays ``INVALID``
        and a subsequent :meth:`write` is still denied. Recovery is
        :meth:`reacquire`, not a bare ``read()``.

        Raises ``FileNotFoundError`` for a missing file (no phantom artifact is
        seeded). Under ``on_error="strict"`` a coordinator-infrastructure
        failure raises — a read whose coherence cannot be registered fails
        closed: an unavailable coordinator raises ``CoordinatorUnreachable``, a
        coordinator-side error answering the pre-read (its failure envelope)
        raises ``CoordinatorFailed``, and a watchdog timeout raises
        ``CoherenceError``.

        **Not thread-safe (A5).** Overlapping use of this instance from another
        thread raises ``CoherenceError`` (the single-op guard) — one instance per
        thread.
        """
        with self._single_op_guard():
            return self._read_impl(path)

    def _read_impl(
        self, path: str | os.PathLike[str], *, _enforce_stale: bool = True
    ) -> bytes:
        self._ensure_attached()
        abs_path, rel = self._to_relative(path)
        # Read before registering so a missing file raises rather than seeding a
        # phantom artifact in the coordinator registry.
        key = self._key_of(rel)
        try:
            data = self._read_existing(abs_path, rel)  # empty file -> b"" -> sha256(b"")
        except FileNotFoundError:
            self._epochs.forget(key)
            raise
        content_hash = self._sha256_bytes(data)
        # SB-23: a path this volume has no baseline for takes these bytes as its
        # first one even if the read is refused below. Without it a refused first
        # read leaves a later write unchecked, and a peer commit that reached disk
        # after the refusal is overwritten. setdefault never replaces an earlier
        # observation, so the refused bytes cannot absolve an edit made after one.
        self._last_observed_hash.setdefault(key, content_hash)
        # This read's answer replaces both: its handoff key and whether it was
        # a strict deny. An unanswered or failed read leaves neither set.
        self._read_handoffs.pop(key, None)
        self._last_read_denied = False
        self._last_read_split = False
        if self._endpoint is not None:
            reader = self._incarnation  # the incarnation this request names
            resp = self._post(
                "/hooks/pre-read",
                {
                    "session_id": self._session_id,
                    "path": rel,
                    "content_hash": content_hash,
                    # Marks this read as not a Claude Code hook's (#514). The
                    # coordinator admits a hook session's next Read after a
                    # strict stale deny, and without a marker this request has
                    # the hook's shape: two plain reads would heal an INVALID
                    # view, and a write() of a buffer built before the peer's
                    # commit would be admitted. The volume's recovery is
                    # reacquire(), so its deny must stay in place. The answer
                    # gains an owner_generation this method does not read.
                    "want_owner_generation": True,
                    **self._asks_for_epoch(),
                },
            )
            self._note_read_handoff(rel, resp)
            self._note_read_bytes(rel, resp, observe=True)
            hook_output = resp.get("hookSpecificOutput") if isinstance(resp, dict) else None
            denied = isinstance(hook_output, dict) and hook_output.get("permissionDecision") == "deny"
            self._last_read_denied = denied
            split = denied and self._pre_read_hash_differs(resp)
            self._last_read_split = split
            # A stale / strict-deny response is expected and changes nothing here
            # (read returns current bytes; INVALID stays sticky). Two answers
            # are infra failures that take the unanswered-request seam: a
            # watchdog timeout, and the coordinator's failure envelope.
            if isinstance(resp, dict) and resp.get("degraded"):
                self._fail_closed_or_degrade(
                    f"coordinator watchdog timeout during read of {rel}"
                )
            elif isinstance(resp, dict) and resp.get("ok") is False:
                self._failed_read_or_degrade(resp, rel)
            elif _enforce_stale and self._on_stale_read == "raise" and denied:
                # PH-A read-surface instance (opt-in): surface a strict
                # foreign-edit / stale-view deny as StaleView so the caller can
                # abort or reacquire(), instead of silently returning current
                # bytes. Default ("allow") keeps the back-compat swallow.
                # reacquire()'s recovery read passes _enforce_stale=False so
                # recovery is never blocked. A split pair raises the refusal
                # the versioned reads raise for the same answer (#405), never
                # the coordinator's text, whose "re-read" is refused again.
                if split:
                    raise _split_pair_refusal()
                raise StaleView(self._deny_reason(resp))
            if self._read_registered(resp):
                self._read_incarnations[key] = reader
            if self._epoch_stands(resp):
                self._epochs.note_read(key, self._pre_read_version(resp), answered_epoch(resp))
            else:
                # The caller has the bytes, as in _note_callers_read.
                self._epochs.forget(key)
        # SB-23: advance the foreign-edit baseline only HERE, where the bytes
        # reach the caller. Every raise above leaves the caller without them: a
        # request refused for its caller principal (raised out of _post in both
        # on_error modes), a strict-mode transport or watchdog failure, a
        # StaleView. Advancing on any of those would absolve an out-of-band edit
        # the caller never saw, and its next write() would clobber it instead of
        # being denied. (A path with no baseline yet was already given one by the
        # setdefault above.)
        self._last_observed_hash[key] = content_hash
        return data

    def write(self, path: str | os.PathLike[str], data: bytes | bytearray) -> WriteResult:
        """Write bytes to a workspace file under the single-writer guard, and
        return what the coordinator reported about the bytes it replaced
        (:class:`WriteResult`).

        Prevents the **sequential** stale-read→write lost update: if a peer
        committed a newer version since this instance last read, this instance
        is ``INVALID`` and the coordinator denies the write (``pre-edit``). The
        deny is surfaced as ``StaleView`` (pre-edit) or ``CommitPreempted``
        (post-edit preempt) — both ``CoherenceError`` subclasses — carrying the
        coordinator's byte-stable reason VERBATIM. **A deny always raises, in both
        ``on_error`` modes** — the deny is enforcement working, not an
        infrastructure failure; recover via :meth:`reacquire` and write from the
        fresh bytes. A path this volume's session handed off (:meth:`transfer`)
        raises :class:`~ccs.core.exceptions.GiverFenced` instead, while the
        handoff is live: no reacquire clears it, so stop and report.

        Under ``on_held="refuse"``, on a managed path, a write another agent holds
        raises :class:`~ccs.core.exceptions.OtherHolder`, with nothing written and
        the holder untouched. Back off, then read the file again before you write:
        once the file comes free, a write built without reading lands over whatever
        the holder committed, with no signal. A grant request the coordinator could
        not decide in time raises :class:`~ccs.core.exceptions.CoordinatorFailed`,
        and one with no usable answer raises
        :class:`~ccs.core.exceptions.CoordinatorUnreachable`, marked ``answered``
        when the coordinator answered with neither an admit nor a refusal. Neither
        writes anything, but either may leave a grant, so retry, or call
        :meth:`release` on the path if you give up. A refusal by this volume's own
        earlier attempt raises ``CoordinatorFailed`` marked ``needs_reacquire``:
        only :meth:`reacquire` sends that attempt's release again. Whether a write
        of a path asks first is :meth:`asks_if_unheld`. A successful write keeps
        its grant, across later commits, until :meth:`release` or :meth:`close`
        gives it back, or :meth:`reacquire` or another verb that starts a new
        attempt releases it.

        **Inside a peer's commit-landing window (#670).** Every write, on any
        path, asks the coordinator to refuse it while another session's
        compare-and-swap commit of the file (``write_cas``, ``write_cas_at``,
        ``atomic_publish``, ``commit_if_basis``) is recorded but its bytes have
        not replaced the file yet: written now, it would be overwritten when
        they land. The Python coordinator refuses it, on a file it holds strict,
        with :class:`~ccs.core.exceptions.CommitLanding`, a ``StaleView``, in
        both ``on_error`` modes; nothing is written and no grant is taken. A
        request the coordinator could not decide in time is answered
        ``degraded: true`` instead, which degrade mode warns about and writes
        through, so that write is not guarded. Do
        not mix plain and compare-and-swap writes on one file: wait about a
        second, then :meth:`read_with_version` and :meth:`write_cas_at` at the
        version that read returns. The refusal lifts when the commit's bytes
        land, when a later commit moves the version, or when the commit-landing
        bound (``COMMIT_LANDING_TTL_SEC``, about a minute) passes; past it a plain
        write heals a commit that never reached disk. This volume's own
        compare-and-swap commits never refuse its own writes, including after
        :meth:`reacquire`, a ``CommitUnconfirmed`` or a
        ``PublishMaterializationError``. The Node coordinator and Python
        coordinators from before the guard admit the write as before;
        :attr:`guards_commit_landing` says which this volume attached to.

        Also prevents the **foreign-edit clobber** (content-CAS, write surface):
        on a managed (strict) path, if the file on disk changed out-of-band since
        this instance last read/wrote it, the write is denied with
        :class:`~ccs.core.exceptions.StaleView` rather than silently overwriting
        it. Governed by ``on_stale_write`` (default ``"raise"`` — a write is a
        data-loss surface, so the safe default GUARDS, the inverse of
        ``on_stale_read``; ``"allow"`` opts out and restores the prior clobber).
        Fires adapter-locally, independent of ``on_error``. Recover via
        :meth:`reacquire`. (Catch as ``ccs.core.exceptions.StaleView``.) A caller
        that loops ``reacquire`` + ``write`` against a fast out-of-band editor must
        bound its OWN retries — there is no built-in cap here (unlike
        :meth:`write_cas`'s ``MAX_CAS_REACQUIRES``).

        Does NOT prevent concurrent racing writers (this is
        single-writer-by-invalidation, not a mutex, except that refuse-mode writers
        on a managed path refuse one another: an ordinary write still displaces them)
        nor a caller that ignores :meth:`reacquire`'s fresh bytes. ``on_error`` governs only
        coherence-infrastructure failures (unavailable coordinator, watchdog
        timeout): strict raises, degrade warns once and writes best-effort.
        A strict commit (post-edit) that gets no answer, or an HTTP 5xx, after
        the bytes reached disk sends one best-effort release of the grant, then
        raises :class:`~ccs.core.exceptions.CoordinatorUnreachable` when the
        commit never left (the coordinator did not record the write) or
        :class:`~ccs.core.exceptions.CommitUnconfirmed` (it may have: a 5xx
        says nothing of whether the commit ran). Re-reading does not help:
        until a write of the path is recorded, a read that refuses stale bytes
        refuses it, so write the path again, which records it either way
        (#526); the error says whether the release was confirmed, and
        :meth:`release` sends one that was not. A 4xx or a redirect takes
        ``on_error``'s path, with no release. A commit the coordinator answers
        with its failure envelope may have been recorded too, so it raises
        ``CommitUnconfirmed`` in both modes, after the same release, never the
        ``CommitPreempted`` of a post-edit preempt.

        **Not thread-safe (A5).** Overlapping use of this instance from another
        thread raises ``CoherenceError`` (the single-op guard) — one instance per
        thread.
        """
        with self._single_op_guard():
            return self._write_impl(path, data)

    def _write_impl(self, path: str | os.PathLike[str], data: bytes | bytearray) -> WriteResult:
        if not isinstance(data, (bytes, bytearray)):
            raise TypeError("CoherentVolume.write expects bytes")
        data = bytes(data)
        self._ensure_attached()
        abs_path, rel = self._to_relative(path)
        if self._on_held == "refuse":
            # Decided now, against the links as they stand, before any request.
            self._refuse_link_out_of_managed(path, rel)
        key = self._key_of(rel)

        if self._endpoint is None:
            # Unattached / degraded coordinator (strict already raised at
            # construction). Degrade mode: best-effort write, no coordinator
            # enforcement — but the SB-23 content-CAS is adapter-local, so it still
            # fires (gated by on_stale_write, independent of on_error).
            self._check_foreign_edit(rel, self._disk_hash(abs_path))
            self._atomic_write(abs_path, data)
            self._record_own_write(rel, self._sha256_bytes(data))
            return WriteResult(path=rel, disk_differs=False)

        opts_in = self._opts_in(rel)

        # Record the grant BEFORE the acquire is sent: an acquire whose answer is
        # lost, a degraded answer, and every failure after the grant (the disk
        # write, the post-edit POST) can each leave this incarnation holding
        # EXCLUSIVE with write() raising. The re-mint that abandons the incarnation
        # releases it (see _remint). Only a stale deny, the giver's handoff
        # refusal (#185), another holder's refusal or a principal refusal proves
        # no grant was taken: an ok:false with an "internal:" or "unavailable"
        # reason can follow an acquire that landed.
        # Each withdraws only what this call recorded — the same incarnation may
        # still hold a grant from an earlier write() on another path. A file the
        # coordinator does not track stays recorded too: its answer is the same
        # bare ok:true as an acquire, so the volume cannot tell that no grant was
        # taken.
        written = self._grant_incarnations.setdefault(self._incarnation, set())
        recorded_before = key in written
        written.add(key)

        def withdraw_record() -> None:
            if recorded_before:
                return
            written.discard(key)
            if not written:
                self._grant_incarnations.pop(self._incarnation, None)

        # pre-edit: acquire EXCLUSIVE, or be denied because we are INVALID. A
        # principal refusal proves no grant was taken too — the coordinator
        # refuses before any mutation — so it withdraws the record like a deny.
        # Every write asks to be refused while another session's compare-and-
        # swap of the file has not landed (#670), on any path: which paths are
        # strict is the coordinator's policy, and a coordinator that does not
        # know the key admits as before. A refusal took no grant either.
        pre_edit: dict[str, object] = {
            "session_id": self._session_id, "path": rel, "on_commit_landing": "refuse",
        }
        if opts_in:
            pre_edit["if_unheld"] = True
        pre_edit.update(self._asks_for_epoch())
        try:
            resp = self._post("/hooks/pre-edit", pre_edit)
        except CallerPrincipalRefused:
            withdraw_record()
            raise
        if isinstance(resp, dict) and resp.get("ok") is False and (
            resp.get("status") == "stale"
            or resp.get("reason") in (GIVER_FENCED_REASON, OTHER_HOLDER_REASON, COMMIT_LANDING_REASON)
        ):
            withdraw_record()
        if resp is not None:
            self._check_grant(resp, rel, phase="pre-edit")
        if opts_in:
            self._require_admit(resp, rel)
        # Past the deny check, a dict answer that is not watchdog-degraded is
        # an admitted acquire; a degraded or lost one (degrade mode only) may
        # or may not have taken the grant.
        grant_confirmed = isinstance(resp, dict) and not resp.get("degraded")

        # EXCLUSIVE grant is now held. ANY failure before the post-edit commit
        # must release it via the coordinator's tool-failure path (success:false),
        # not only an OSError from the atomic write: an unexpected error while
        # hashing the data or the on-disk file (e.g. MemoryError on a very large
        # file) would otherwise orphan the grant until the crash-recovery sweep.
        try:
            new_hash = self._sha256_bytes(data)
            # SB-23 content-CAS: re-hash disk ONCE under the held grant, deny a write
            # whose target diverged on disk since this instance last observed it (a
            # foreign edit), then reuse the same disk hash for the no-op-skip below
            # (hoisted out of the former short-circuit — one disk read, not two).
            disk_hash = self._disk_hash(abs_path)
            self._check_foreign_edit(rel, disk_hash)
            # No-op skip: skip the os.replace (and its fsync) only when the file
            # ALREADY holds these bytes. _last_committed_hash is a cheap fast-path
            # gate; the CURRENT on-disk hash is the authority (see _disk_hash).
            already_on_disk = (
                self._last_committed_hash.get(key) == new_hash
                and disk_hash == new_hash
            )
            if not already_on_disk:
                self._atomic_write(abs_path, data)
            # SB-23: advance the observed baseline as soon as the bytes are on disk
            # — BEFORE the post-edit POST — so a post-edit preempt cannot leave a
            # stale baseline that self-false-denies this instance's next write. This
            # is DELIBERATELY split from the _last_committed_hash advance below (after
            # the post-edit POST); the other own-write sites advance both caches
            # together, so do not "fix" this into a pair — the ordering is load-bearing.
            self._last_observed_hash[key] = new_hash
        except Exception:
            # Release the grant so it is not orphaned until the sweep, then
            # re-raise the original error. Best-effort release — a release failure
            # must not mask it. It names the incarnation that holds the grant: a
            # release without one addresses the session's parent row, which holds
            # nothing, and releases nothing.
            self._send_grant_release(rel)
            raise

        redirect_status: int | None = None
        epoch = self._epochs.for_write(key, answered_epoch(resp))
        try:
            post_resp = self._post(
                "/hooks/post-edit",
                {
                    "session_id": self._session_id,
                    "path": rel,
                    "success": True,
                    "content_hash": new_hash,
                    **epoch_field(epoch),
                },
            )
        except _CommitNotAnswered as no_answer:
            # Strict only, and only when the commit got no answer at all or an
            # HTTP 5xx, which says nothing of whether it ran: the bytes are on
            # disk and the grant is held, and returning would report a write
            # the coordinator may never have recorded. Release the grant
            # first, so it does not block every peer until a re-mint, then
            # say which: never sent, or delivered and maybe recorded.
            released = self._release_unconfirmed_grant(rel)
            unconfirmed = CoordinatorUnreachable if no_answer.never_sent else CommitUnconfirmed
            message = _unanswered_write_message(rel, no_answer, released=released)
            raise unconfirmed(message) from no_answer.__cause__
        except RedirectRefused as redirect:
            # A redirected commit is a failed commit like any other status
            # outside 2xx — refused, never followed — so, the bytes being on
            # disk, it takes on_error's path below, as a 4xx does, by its
            # status alone, and not the typed refusal of a request that
            # changed nothing.
            post_resp, redirect_status = None, redirect.status
        except CallerPrincipalRefused as refusal:
            # Refused AFTER the grant request: the refusal itself changed
            # nothing at the coordinator, but this write() had already put its
            # bytes on disk (unless they were there) and — on a tracked path —
            # invalidated the peers through its admitted grant request, so the
            # error says so rather than reading like a request that had no
            # effect. The grant stays recorded (nothing released it for this
            # incarnation); the observed baseline already names the bytes on
            # disk, which are this instance's own.
            state = _unrecorded_write_state(
                rel, wrote=not already_on_disk, grant_confirmed=grant_confirmed
            )
            # The re-raise keeps what the refusal typed: its reason, and
            # whether it is settled (a lost recovery answer is not).
            raise CallerPrincipalRefused(
                refusal.reason, f"{state} {refusal}", settled=refusal.settled
            ) from None
        if redirect_status is not None:
            self._fail_closed_or_degrade(
                f"coordinator request to /hooks/post-edit failed: HTTP {redirect_status}, "
                "a redirect, which this client never follows"
            )
        if _is_failure_envelope(post_resp):
            # The coordinator's failure envelope (#259): the commit's work raised,
            # and it records the version before it updates the writer, so the
            # write may have landed; never the preempt below, which says it did
            # not. In both modes, as a deny is. The grant is released first, as
            # for a commit that got no answer, so it does not block every peer
            # until a re-mint.
            released = self._release_unconfirmed_grant(rel)
            raise CommitUnconfirmed(_failed_write_message(rel, post_resp["reason"], released=released))
        if post_resp is not None:
            if _is_epoch_refusal(post_resp):
                # Refused over the number the commit names, with the grant still
                # held. Give it back, so it does not block every peer until a
                # re-mint. What the path's commits name stays as it is: a repeat
                # of this write must be refused again, until the caller reads.
                self._release_unconfirmed_grant(rel)
            # ok:false here means the grant was preempted / sweep-reclaimed mid-
            # write (a concurrent-writer case v1 does not claim to serialize);
            # fail closed so the caller knows the commit did not register.
            self._check_grant(post_resp, rel, phase="post-edit")
        self._last_committed_hash[key] = new_hash
        self._epochs.note_win(key, None, epoch)
        # Relayed, never acted on: the coordinator's note does not move the
        # observed baseline the foreign-edit check compares against.
        return WriteResult(path=rel, disk_differs=isinstance(resp, dict) and resp.get("disk_differs") is True)

    def _opts_in(self, rel: str) -> bool:
        """Whether this write asks for ``rel`` only if nobody holds it: refuse mode,
        on a managed path. Any other path takes no flag, because an untrack could
        send it through the untracked exit, around the check. A session with no
        caller principal raises, with nothing sent, because a coordinator that
        issues principals refuses the request without one. Only a claim answered
        404 (``unsupported``) shows that the coordinator issues none, as the Node
        coordinator does; that one decides the request without a principal."""
        if self._on_held != "refuse" or not self._matches_managed(rel):
            return False
        if self._principal is None and self._claim_outcome != "unsupported":
            raise CoherenceError(_no_principal_message(rel, self.principal_claim_outcome))
        return True

    def asks_if_unheld(self, path: str | os.PathLike[str]) -> bool:
        """Whether :meth:`write` of ``path`` asks for the file only if nobody
        holds it (``if_unheld``): on a refuse-mode volume, for a managed file
        (:meth:`is_managed`). ``False`` on a displacing volume, and for a write
        through a link whose name is managed to a file that is not, which raises
        :class:`~ccs.core.exceptions.LinkOutOfManaged` instead. Decided against
        the links as they stand now. Sends nothing."""
        return self._on_held == "refuse" and self.is_managed(path)

    def is_managed(self, path: str | os.PathLike[str]) -> bool:
        """Whether ``path`` reaches a file under ``managed``, judged as
        :meth:`write` judges it: resolved against the root with its links
        followed, its name read as the attached coordinator's policy reads it,
        so on a case-insensitive disk ``DATA/x.md`` is under ``data/**``. In
        either mode. ``False`` for a path Python cannot resolve, a link that
        loops on Python 3.11 and 3.12, whose write raises before it sends
        anything. A path outside the root raises
        :class:`~ccs.core.exceptions.CoherenceError`, and one with a
        ``.coherence`` component at any depth
        :class:`~ccs.core.exceptions.WorkspacePathRefused`, as every operation
        does.
        Sends nothing."""
        try:
            _abs_path, rel = self._to_relative(path)
        except RuntimeError:  # a link that loops, on Python 3.11 and 3.12
            return False
        return self._matches_managed(rel)

    def _send_grant_release(self, rel: str, **post_kwargs: object) -> object:
        """One raw ``success: false`` post-edit releasing ``rel``'s grant, naming
        the incarnation that holds it; the answer, or ``None`` when the post
        raised. Best-effort: it never raises, so it cannot mask the error its
        caller raises next. ``post_kwargs`` reach the client only when given."""
        with contextlib.suppress(Exception):
            return _coordinator_post(
                self._endpoint,
                "/hooks/post-edit",
                self._named(
                    {
                        "session_id": self._session_id,
                        "agent_id": self._incarnation,
                        "path": rel,
                        "success": False,
                    }
                ),
                extra_headers=caller_principal_headers(self._principal),
                **post_kwargs,
            )
        return None

    def _release_unconfirmed_grant(self, rel: str) -> bool:
        """write()'s one best-effort release of its grant on ``rel`` after its
        commit got no answer, an HTTP 5xx or the coordinator's failure envelope
        (R9): ``success: false`` naming the incarnation
        that holds the grant, as the release after a hash or disk error does.
        It goes out raw, not through :meth:`_post`, whose claim settlement and
        failure routing would raise over the typed error write() raises next,
        and with its own short timeout, so a silent coordinator costs one full
        timeout and one short one, not two full ones. The coordinator's
        release ends the holder's own write grant, leaving it a reader, and
        never touches the version, hash or last writer, so it cannot revert
        a commit that landed. The path leaves the grant record only on a
        confirmed release, ``ok: true`` without ``degraded`` (as in
        :meth:`_release_abandoned_grants`); otherwise the next re-mint
        releases it. Returns whether the release was confirmed."""
        incarnation = self._incarnation
        answer = self._send_grant_release(rel, timeout=_GRANT_RELEASE_TIMEOUT_SEC)
        if not (isinstance(answer, dict) and answer.get("ok") is True and not answer.get("degraded")):
            return False
        # Only this path: the incarnation may still hold grants that earlier
        # write() calls took on other paths, which this release did not touch.
        written = self._grant_incarnations.get(incarnation)
        if written is not None:
            written.discard(self._key_of(rel))
            if not written:
                del self._grant_incarnations[incarnation]
        return True

    def reacquire(self, path: str | os.PathLike[str]) -> bytes:
        """Recover from a sticky strict deny and return the current bytes.

        The strict deny is sticky: once ``INVALID``, a bare :meth:`read` does
        NOT clear it (KTD-T). Recovery requires a fresh coordinator identity AND
        a fresh read under that identity, atomically: the new identity carries
        no ``INVALID`` state, and the mandatory read registers it as
        SHARED@current. The fresh identity is a new per-attempt incarnation
        under the same :attr:`session_id`, which does not change.

        **The forced read is non-optional.** Re-minting identity *without*
        reading would merely rename the stale-buffer hole — the next write would
        be granted while the caller still holds pre-reacquire bytes. The caller
        MUST write from the bytes this method returns (or a later :meth:`read`),
        never from a buffer computed before ``reacquire()``; v1 cannot catch a
        caller that ignores them (the one fundamental, OCC-proof boundary).

        Re-minting the identity resets this instance's view of *every* path, not
        just ``path`` — other tracked paths should be re-read before writing.

        It also releases: every path this attempt holds, not only ``path``, and a
        peer can then be admitted to each. To give back one file without a new
        attempt, call :meth:`release`; to give back every file and end the volume,
        :meth:`close`. Best-effort in both directions: a return can follow a release
        the coordinator did not confirm, which the next re-mint sends again, and a
        raise can follow one it did, as on a file that was deleted.

        Always returns the current bytes without raising, even under
        ``on_stale_read="raise"`` — recovery must never be blocked by the deny
        that triggered it.
        """
        # The re-mint runs under the guard with the read: it can send a request
        # (the release of an abandoned grant), and every request this instance
        # sends is one operation's.
        with self._single_op_guard():
            self._require_open()  # the re-mint below sends before any read would check
            self._to_relative(path)  # a refused path ends here, before the re-mint sends
            self._remint()  # fresh identity -> no INVALID; has committed nothing
            # MANDATORY fresh read under the new identity -> SHARED@current.
            # Recovery bypasses on_stale_read='raise' (_enforce_stale=False) so a
            # reacquire after a foreign edit returns the current bytes rather than
            # re-raising and blocking recovery.
            return self._read_impl(path, _enforce_stale=False)

    def _remint(self) -> None:
        """Re-mint coordinator identity (shed ``INVALID`` + any invalidation
        transient) WITHOUT a read — the OCC :meth:`write_cas` retry primitive.

        Distinct from :meth:`reacquire` (re-mint **and** a read): reacquire's
        read registers the fresh identity as ``SHARED``, after which the
        ``write_cas`` loop's next :meth:`_read_with_version` hits the
        coordinator's *fresh-SHARED* pre-read branch, which returns the version
        WITHOUT re-checking the disk bytes' hash. That pairs a possibly-stale
        on-disk read with a fresh version — and because the commit-CAS checks
        only the *version*, a ``make_content()`` over the stale bytes would WIN
        and silently drop a peer's update (an on-disk lost update; the
        protocol-level ``NoLostUpdate`` still holds — the version-bump count is
        right — but the persisted value is wrong). Re-minting WITHOUT a read
        keeps the loop's next ``_read_with_version`` a **None-state, HASH-CHECKED**
        read (warn on hash match, deny on mismatch), so its ``(bytes, version)``
        comparand pair is always validated.

        What rotates is the per-attempt incarnation, not :attr:`session_id`: the
        coordinator keys a grant row on ``session_to_agent_id(session_id,
        incarnation)``, so a new incarnation is a new row with no ``INVALID``,
        no invalidation transient and no read generation — which is all the
        shedding above needs.

        The abandoned incarnation is a different agent to the coordinator, so a
        grant it still holds is FOREIGN to this volume: an EXCLUSIVE/MODIFIED
        grant left by :meth:`write` would refuse this volume's next optimistic
        commit as ``other_holder`` with equal versions, and every retry re-mints
        into the same refusal. So every incarnation :meth:`write` recorded is
        released here, one ``session-stop`` naming it, and leaves the record only
        on a confirmed release. A failed release routes through ``on_error``
        after the rotation (see :meth:`_release_abandoned_grants` for what
        counts as one): under strict the operation that re-minted raises before
        it commits anything, ``CoordinatorFailed`` for the coordinator's failure
        envelope (#401).

        The re-mint also ends every older incarnation the volume no longer
        references (#525): one a request named, that is neither the current
        one nor one holding a read a :meth:`transfer` would present. Ending it
        lets the coordinator forget its rows, heartbeat, notices and
        ``/status`` entry, which otherwise stay for good. One with a recorded
        grant carries ``ended`` on its release above, in the same request. One
        that did only reads and optimistic commits holds at most
        SHARED/INVALID and blocks nothing, so its end follows the release
        pass, and only when every release in it was confirmed; it is sent like
        :meth:`_send_grant_release`, raw and with the same short timeout as
        write()'s best-effort release, so it never raises or counts a
        degradation, and one not confirmed is logged and sent again at the
        next re-mint or :meth:`close`. An incarnation that never sent a request
        never reached the coordinator: no request is spent on it.
        """
        with self._lock:
            self._start_attempt()  # fresh row -> no INVALID
            self._last_committed_hash.clear()  # the new identity has committed nothing
            abandoned = sorted(self._grant_incarnations)
            unreferenced = self._unreferenced_incarnations()
            # SB-23: do NOT clear _last_observed_hash here. The observed-disk
            # baselines are DISK-scoped (what disk looked like when this instance
            # last read/wrote a path), not identity-scoped — a re-mint changes the
            # coordinator identity but not the disk. Clearing them would blind the
            # foreign-edit guard on every OTHER path after a write_cas conflict
            # remint (the CAS path is re-seeded once the loop's next clean read
            # reaches make_content anyway). _after_fork still clears them — a
            # forked child is a new process that must re-establish its own view.
        # The release runs OUTSIDE self._lock. That lock is a plain (non-
        # reentrant) threading.Lock guarding identity mutation, and a failed
        # request in degrade mode re-enters it (_post -> _fail_closed_or_degrade
        # -> _record_degraded takes self._lock), so holding it here would
        # deadlock on the first failed release.
        if self._release_abandoned_grants(abandoned, unreferenced):
            # The pass released every grant it holds, so what is left unended
            # of the unreferenced incarnations holds none.
            self._end_incarnations(sorted(unreferenced & self._unended_incarnations))

    def _unreferenced_incarnations(self) -> set[str]:
        """The incarnations a request named and nothing ended that this volume
        no longer references: neither the current one nor one that holds a
        read a :meth:`transfer` would present. Ending one of those would
        refuse the transfer while the volume still holds the read.

        Leaving out the current one is a guard only: :meth:`_remint` computes
        this after its rotation, when the current one has sent nothing and so
        is not yet recorded. That order is what keeps the attempt in use from
        being ended."""
        return self._unended_incarnations - {self._incarnation, *self._read_incarnations.values()}

    def _stop_body(self, incarnation: str, *, ended: bool) -> dict:
        """A ``session-stop`` naming ``incarnation``; with ``ended``, one that
        also tells the coordinator the volume is done with it (#525)."""
        body: dict[str, object] = {"session_id": self._session_id, "agent_id": incarnation}
        if ended:
            body["ended"] = True
        return body

    def _end_incarnations(self, incarnations: list[str], *, at_close: bool = False) -> None:
        """End each of ``incarnations``, which hold no recorded grant: one raw
        ``session-stop`` with ``ended`` per incarnation (:meth:`_send_end`).
        One whose end is confirmed (see :func:`_confirms_end`) leaves the
        record. The walk stops at the first that is not, so a coordinator that
        stopped answering costs one short timeout, and logs it: an end releases
        nothing, so it never raises or counts a degradation, and what is still
        recorded is ended at the next re-mint or :meth:`close`. At close, an end
        that finds the volume's local coordinator gone (see
        :meth:`_refused_at_local_endpoint`) gives the rest up instead
        (:meth:`_give_up_ends`)."""
        if self._endpoint is None:
            return
        for index, incarnation in enumerate(incarnations):
            answer = self._send_end(incarnation)
            if _confirms_end(answer):
                self._unended_incarnations.discard(incarnation)
                continue
            if at_close and self._refused_at_local_endpoint(answer):
                self._give_up_ends(incarnations[index:])
                return
            logger.warning(
                "CoherentVolume could not confirm the end of an attempt it no longer uses; "
                "the end is sent again at the next re-mint or close(): %r",
                answer,
            )
            return

    def _give_up_ends(self, incarnations: list[str]) -> None:
        """Drop ``incarnations`` from the unended record at a close that found
        the volume's local coordinator gone, and log them
        once. Nothing the caller does can end them, so the volume does not keep
        its endpoint for them and a later close() sends nothing for them; their
        records stay with the coordinator."""
        logger.warning(
            "CoherentVolume close reached no coordinator, so these attempts it no longer uses "
            "were not ended and their records stay with the coordinator: %s",
            ", ".join(incarnations),
        )
        self._unended_incarnations.difference_update(incarnations)

    def _send_end(self, incarnation: str) -> object:
        """One raw ``session-stop`` ending ``incarnation``, presenting the
        session's caller principal, with the short timeout of
        :meth:`_release_unconfirmed_grant`: the answer, or the error the post
        raised. Best-effort, as :meth:`_send_grant_release` is: it never
        raises, and the caller only reads what it returns."""
        try:
            return _coordinator_post(
                self._endpoint,
                "/hooks/session-stop",
                self._stop_body(incarnation, ended=True),
                extra_headers=caller_principal_headers(self._principal),
                timeout=_GRANT_RELEASE_TIMEOUT_SEC,
            )
        except Exception as failed:
            return failed

    def _release_abandoned_grants(self, incarnations: list[str], ending: set[str]) -> bool:
        """Release every grant each abandoned incarnation holds: one
        ``session-stop`` naming it in ``agent_id``, which releases all of that
        row's EXCLUSIVE/MODIFIED grants (every path it wrote) and nothing else.

        An incarnation leaves the record only on a confirmed release — ``ok:
        true`` without ``degraded`` (a watchdog-degraded stop answers ``ok:
        true`` whether or not the release ran). Anything else keeps it, so the
        next re-mint retries it. A stop that left a grant held answers ``ok:
        false`` with one entry per grant: that is the coordinator's account of
        each grant, so only the paths it reports released leave the record (see
        :meth:`_drop_released_paths`), and the rest are logged, not raised or
        counted. A failure — no usable answer, an HTTP error status, a
        watchdog-degraded answer, or the coordinator's failure envelope —
        routes through ``on_error`` like every other coordinator request:
        strict raises, degrade warns once and counts. For the envelope strict
        raises :class:`~ccs.core.exceptions.CoordinatorFailed` (#401): a stop
        commits nothing, so the operation that re-minted stops there with
        nothing committed, rather than carry on to be refused by its own grant
        as another agent's.
        The pass stops at the first release not confirmed — the rest would meet
        the same coordinator — so one re-mint spends at most one failed request.

        An incarnation in ``ending`` carries ``ended`` on its stop (#525), and
        leaves the unended record when the answer confirms the end (see
        :func:`_confirms_end`); the release is read as above either way.
        Returns whether the pass ran to the end with every release confirmed.
        """
        self._release_held_paths.clear()
        if self._endpoint is None:
            return False  # nothing to send it to; the record waits for an attached re-mint
        for incarnation in incarnations:
            ended = incarnation in ending
            resp = self._post("/hooks/session-stop", self._stop_body(incarnation, ended=ended))
            if ended and _confirms_end(resp):
                self._unended_incarnations.discard(incarnation)
            if not self._settle_abandoned_release(incarnation, resp):
                return False
        return True

    def _settle_abandoned_release(self, incarnation: str, resp: dict | None) -> bool:
        """Act on the answer to one stop of :meth:`_release_abandoned_grants`,
        and say whether the pass goes on: only a confirmed release lets it."""
        if isinstance(resp, dict) and resp.get("degraded"):
            self._fail_closed_or_degrade(
                "coordinator watchdog timeout releasing an abandoned write grant"
            )
            return False
        if _is_failure_envelope(resp):
            # The stop raised inside the coordinator, so the envelope reports
            # no grant: the record stays whole for the next re-mint.
            self._failed_release_or_degrade(resp["reason"])
            return False
        if not (isinstance(resp, dict) and resp.get("ok") is True):
            # None follows a degrade-mode transport failure _post already
            # warned about. A stop that left a grant held answers each grant
            # (#185): the ones it released leave the record, the rest stay.
            if isinstance(resp, dict):
                self._drop_released_paths(incarnation, resp.get("grants"))
            if resp is not None:
                logger.warning(
                    "release of an abandoned write grant was not confirmed; "
                    "it will be retried at the next re-mint: %r",
                    resp,
                )
            return False
        self._grant_incarnations.pop(incarnation, None)
        return True

    def _drop_released_paths(self, incarnation: str, grants: object) -> None:
        """Act on a release answered per grant (#185): drop from
        ``incarnation``'s record each path reported released (``held:
        false``), keep every other path, and keep the incarnation while it
        records any. An answer without a grant list drops nothing: reading a
        failure as a release would forget a grant the coordinator still
        holds, and nothing would release it."""
        written = self._grant_incarnations.get(incarnation)
        if written is None or not isinstance(grants, list):
            return
        for entry in grants:
            if not isinstance(entry, dict):
                continue
            path = entry.get("path")
            if not isinstance(path, str):
                continue
            key, held = self._key_of(path), entry.get("held")
            if held is False:
                written.discard(key)
            elif held is True and key in written:
                self._release_held_paths.add(key)
        if not written:
            del self._grant_incarnations[incarnation]

    # --- letting go ------------------------------------------------------------

    def release(self, path: str | os.PathLike[str]) -> bool:
        """Give back this volume's write grant on ``path`` and keep every other
        hold (#505), and answer whether it gave one back.

        The volume keeps a read of the version it held, so it reads and writes
        the file again with no :meth:`reacquire`, until a peer writes it; a
        refuse-mode peer is admitted to the file at once. Nothing else changes:
        no new attempt starts, and the volume's other grants stand.

        The volume decides what to release from its own record, because the
        coordinator answers a release the same way whether it released a grant
        or held nothing: one release per attempt whose :meth:`write` took a
        grant on ``path``, and none for a path no write of this volume recorded.
        A spelling the attached coordinator keys as a recorded file, such as
        another case on a case-insensitive disk, is that file (#506); on a disk
        that keeps spellings apart it is another file, and releases nothing.

        A release the coordinator does not confirm keeps the path recorded and
        goes through ``on_error``: strict raises (``CoordinatorUnreachable``
        with no usable answer, ``CoordinatorFailed`` for an HTTP 5xx or the
        coordinator's failure envelope, ``CoherenceError`` for a
        watchdog-degraded answer or a grant reported still held), degrade
        counts a degradation (warning on the volume's first). Calling
        ``release()`` again sends it again.

        Returns ``True`` when the volume recorded a grant on ``path`` and the
        coordinator confirmed every release it sent for it, or accounted for
        the grant as no longer held (handed off); the volume then holds no
        write grant there. That says nothing of whether the file is free: a
        peer that displaced the grant still holds it. Returns ``False`` when no
        write of this volume recorded a grant on ``path``, with nothing sent,
        and in degrade mode for a release that was not confirmed.
        """
        with self._single_op_guard():
            self._require_open()
            _abs_path, rel = self._to_relative(path)
            recorded = self._records_write_grant(rel)
            failure = self._release_path(rel)
            if failure is None:
                return recorded
            self._release_failure_or_degrade(_release_not_confirmed_message(rel, held=failure.held), failure)
            return False

    def _release_path(self, rel: str) -> _ReleaseFailure | None:
        """Send one ``success: false`` post-edit for each attempt that records
        ``rel``, in the order :meth:`_claim_incarnation` prefers them, and say
        what did not confirm. The walk stops at a request with no readable
        answer; an answer that reports the grant still held lets it go on,
        since the coordinator answered. The volume's read moves to the first
        attempt released: the one that held the grant, as the others were
        displaced by it, so a later transfer presents a claim that holds."""
        if self._endpoint is None:
            return None  # detached: no write of this volume recorded a grant
        key = self._key_of(rel)
        held: _ReleaseFailure | None = None
        released_first = False
        for incarnation in self._writer_incarnations(rel):
            answer = self._send_release(
                "/hooks/post-edit",
                {"session_id": self._session_id, "agent_id": incarnation, "path": rel, "success": False},
            )
            if isinstance(answer, _ReleaseFailure):
                return answer
            if self._settle_path_release(incarnation, rel, answer) and not released_first:
                self._read_incarnations[key] = incarnation
                released_first = True
            if key in self._grant_incarnations.get(incarnation, ()):
                held = _ReleaseFailure(CoherenceError, held=True)
        if not self._records_write_grant(rel):
            self._release_held_paths.discard(key)
        return held

    def _writer_incarnations(self, rel: str) -> list[str]:
        """The incarnations whose write() recorded a grant on ``rel``: the
        current one first, then the latest. The first holds the grant, since
        each later acquire took it from the earlier ones."""
        key = self._key_of(rel)
        writers = [inc for inc, written in self._grant_incarnations.items() if key in written]
        ordered = list(reversed(writers))
        if self._incarnation in ordered:
            ordered.remove(self._incarnation)
            ordered.insert(0, self._incarnation)
        return ordered

    def _send_release(self, route: str, body: dict) -> dict | _ReleaseFailure:
        """One release request through :meth:`_post`: its answer when it can
        be read, else why it confirms nothing. The typed errors a strict
        request raises when it gets no usable answer or an HTTP 5xx come back
        as a failure instead, so the caller reports the release with its own
        text and type, marked when no coordinator listens at the endpoint. Any
        other error, a principal refusal among them, propagates."""
        try:
            resp = self._post(route, body)
        except CoordinatorUnreachable as exc:
            return _ReleaseFailure(CoordinatorUnreachable, exc, nobody_listening=self._nobody_listening(exc))
        except CoordinatorFailed as exc:
            return _ReleaseFailure(CoordinatorFailed, exc)
        return _read_release_answer(resp)

    def _nobody_listening(self, exc: CoordinatorUnreachable) -> bool:
        """Whether ``exc``, raised for a request through :meth:`_post`, shows
        no coordinator listening at this volume's own local endpoint (see
        :meth:`_refused_at_local_endpoint`, which reads the client's error it
        chains to)."""
        return self._refused_at_local_endpoint(exc.__cause__)

    def _refused_at_local_endpoint(self, failure: object) -> bool:
        """Whether ``failure``, the client's error for one request, shows no
        coordinator listening at this volume's own local endpoint: the connect
        was refused, as after the coordinator shut down when idle, or the
        client sent nothing because the coordinator it resolved has exited or
        been replaced (#503). A connect that timed out, a name that did not
        resolve, or a remote endpoint may still have a live coordinator behind
        it, holding the grants."""
        if self._remote_endpoint is not None:
            return False
        if not (isinstance(failure, CoordinatorUnavailable) and failure.never_sent):
            return False
        if isinstance(failure, CoordinatorDeparted):
            return True
        return isinstance(getattr(failure.__cause__, "reason", None), ConnectionRefusedError)

    def _settle_path_release(self, incarnation: str, rel: str, answer: dict) -> bool:
        """Act on a readable answer to the release of ``rel`` under
        ``incarnation``; whether the coordinator released it to a read. ``ok:
        true`` drops the path from that attempt's record; an account of each
        grant drops what it reports released or handed off and keeps a grant
        it reports still held."""
        if answer.get("ok") is not True:
            self._drop_released_paths(incarnation, answer.get("grants"))
            return False
        written = self._grant_incarnations.get(incarnation)
        if written is not None:
            written.discard(self._key_of(rel))
            if not written:
                del self._grant_incarnations[incarnation]
        return True

    def _release_failure_or_degrade(self, message: str, failure: _ReleaseFailure) -> None:
        """A release or close the coordinator did not confirm, through
        ``on_error``: strict raises the failure's type with ``message``,
        chained to what failed; degrade counts a degradation, unless ``_post``
        already counted one for the same request."""
        if self._on_error == "strict":
            raise failure.error(message) from failure.cause
        if not failure.already_warned:
            self._record_degraded(message)

    @property
    def closed(self) -> bool:
        """Whether :meth:`close` has run on this volume."""
        return self._closed

    def _require_open(self) -> None:
        if self._closed:
            raise CoherenceError(_VOLUME_CLOSED_MESSAGE)

    def __enter__(self) -> CoherentVolume:
        self._require_open()
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        if exc_type is None:
            self.close()
        else:
            self._close_while_unwinding()

    def _close_while_unwinding(self) -> None:
        """Close while another error unwinds. That error is the one the caller
        needs, so a close that fails on top of it is logged, not raised."""
        try:
            self.close()
        except (CoherenceError, CoherenceDegradedWarning) as close_failure:
            logger.warning("CoherentVolume close failed on the way out of an error: %s", close_failure)

    def close(self) -> None:
        """Give back every write grant this volume recorded, and end the volume
        (#505).

        One ``session-stop`` per attempt whose :meth:`write` took a grant: each
        grant becomes a read, and a refuse-mode peer is admitted at once rather
        than after the coordinator's sweep. From then on every operation but
        ``close()`` raises :class:`~ccs.core.exceptions.CoherenceError` and
        sends nothing; build a new volume to go on. Properties stay readable.

        A close the coordinator does not confirm leaves the volume closed with
        the grant recorded, and goes through ``on_error`` with the types
        :meth:`release` uses: strict raises, degrade counts a degradation
        (warning on the volume's first). Calling ``close()`` again sends what
        is still recorded, and nothing once the record is empty. A grant
        reported still held does not stop the other attempts' releases; a
        request with no readable answer does, so a silent coordinator costs one
        client timeout. In strict mode, when the volume's local coordinator is
        gone (the connect was refused, or the client sent nothing because the
        coordinator it attached to has exited or been replaced, #503, as after
        it shut down when idle), only a coordinator's sweep can release the
        grants, so close() logs them and returns, unless a coordinator answered
        earlier in the same close() that a grant was still held. A coordinator
        started since, even on the same port, keeps them until its sweep.

        Every stop also ends its attempt (#525), and so does one more
        ``session-stop`` for each other attempt a request of this volume named,
        sent after the releases with a short timeout, unless a request with no
        readable answer stopped them: the coordinator then forgets each one,
        its rows, heartbeat and ``/status`` entry. An end releases nothing, so
        one the coordinator does not confirm is only logged, never raised or
        counted; the volume keeps that attempt and its endpoint, and calling
        ``close()`` again sends it again. When an end finds the volume's local
        coordinator gone, as above, the
        attempts not yet ended are logged once and given up instead, so a
        later ``close()`` sends nothing for them. An attempt that never sent a
        request costs nothing. The endpoint is dropped once nothing is left to
        release or end.

        Nothing calls this at interpreter exit: a volume that exits without
        ``close()``, or is dropped, leaves its grants to the sweep. A ``with``
        block closes the volume on exit, and when its body raised, a close
        failure is logged so the body's error propagates. Refused from inside
        another operation of this volume, such as a ``write_cas`` closure.
        """
        with self._single_op_guard():
            if self._guard_depth > 1:
                raise CoherenceError(_CLOSE_INSIDE_AN_OPERATION_MESSAGE)
            self._closed = True
            failure = self._release_every_attempt()
            if failure is None or failure.held:
                # No release went unanswered, so the ends have a coordinator to
                # reach; after one that did, they would only wait it out again.
                ending = sorted(self._unended_incarnations - self._grant_incarnations.keys())
                self._end_incarnations(ending, at_close=True)
            if not self._grant_incarnations and not self._unended_incarnations:
                self._endpoint = None
            if failure is not None:
                self._close_not_confirmed(failure)

    def _release_every_attempt(self) -> _ReleaseFailure | None:
        """One ``session-stop`` per attempt the write record lists, each ending
        its attempt, and what did not confirm. Each confirmed attempt leaves
        the record; an account of each grant drops what it reports released or
        handed off and lets the walk go on; a request with no readable answer
        stops it. An answer that confirms the end (see :func:`_confirms_end`)
        drops the attempt from the unended record."""
        if self._endpoint is None:
            return None  # detached: no write of this volume recorded a grant
        held: _ReleaseFailure | None = None
        for incarnation in sorted(self._grant_incarnations):
            answer = self._send_release("/hooks/session-stop", self._stop_body(incarnation, ended=True))
            if isinstance(answer, _ReleaseFailure):
                # A coordinator answered this close, so a refusal now does not
                # mean nothing was listening: report it, never log it away.
                return answer._replace(nobody_listening=False) if held is not None else answer
            if _confirms_end(answer):
                self._unended_incarnations.discard(incarnation)
            if answer.get("ok") is True:
                self._grant_incarnations.pop(incarnation, None)
                continue
            self._drop_released_paths(incarnation, answer.get("grants"))
            if incarnation in self._grant_incarnations:
                held = _ReleaseFailure(CoherenceError, held=True)
        return held

    def _close_not_confirmed(self, failure: _ReleaseFailure) -> None:
        """Report a close the coordinator did not confirm, through
        ``on_error``, naming the paths still recorded. In strict mode a
        request that found the volume's local coordinator gone (see
        :meth:`_refused_at_local_endpoint`), with no answer earlier in the
        walk, is logged instead: nothing the caller does can release those
        grants, and a coordinator's sweep will. Degrade mode never reaches that
        branch: the refused request already counted a degradation."""
        rels = sorted({rel for written in self._grant_incarnations.values() for rel in written})
        if failure.nobody_listening:
            logger.warning(
                "CoherentVolume close reached no coordinator; its write grants on %s "
                "are left to the next coordinator's sweep",
                ", ".join(rels),
            )
            return
        self._release_failure_or_degrade(_close_not_confirmed_message(rels, held=failure.held), failure)

    def write_cas(
        self,
        path: str | os.PathLike[str],
        make_content: Callable[[bytes], bytes | bytearray],
    ) -> CasCommitResult:
        """Optimistically commit a write that BYPASSES the EXCLUSIVE acquire.

        The OCC counterpart to :meth:`write` (plan Unit 6). Unlike ``write`` —
        which takes EXCLUSIVE via ``pre-edit`` before committing — ``write_cas``
        **never acquires EXCLUSIVE**: it reads (→ SHARED), derives the bytes via
        ``make_content(current_bytes)``, and commits through the coordinator's
        ``/hooks/post-edit-cas`` version-checked CAS. The winner is elected by
        the coordinator's serialized commit, so two concurrent OCC writers
        cannot both land the same version — the loser is told ``version_mismatch``
        and retries. The pessimistic ``write()`` path is untouched.

        Conflict recovery: on a ``version_mismatch`` / ``other_holder`` conflict
        (or a stale-read deny) the loop re-mints identity (:meth:`_remint` —
        sheds ``INVALID``, but does NOT do reacquire's read; that read would route
        the next comparand read through the coordinator's unchecked *fresh-SHARED*
        branch and re-open the lost update), then on the next attempt does ONE
        hash-checked fresh read whose ``(bytes, version)`` pair is validated,
        re-derives the bytes from that view via ``make_content``, and retries —
        bounded by :data:`MAX_CAS_REACQUIRES`. On exhaustion it raises
        :class:`~ccs.core.exceptions.CasRetriesExhausted` (a typed terminal,
        NEVER a silent drop), whose ``last_conflict_reason`` names the refusal
        that exhausted the budget. The first attempt also re-mints when this
        volume's own ``write()`` may still hold ``path``, and only then. Any re-mint,
        like :meth:`reacquire`'s, resets this instance's view of every path: a
        refusal a peer's commit left on another path is gone, so re-read other
        tracked paths before a plain ``write()`` of them. A re-mint whose
        release of a grant ``write()`` left held fails stops the call under
        ``"strict"`` before anything commits —
        :class:`~ccs.core.exceptions.CoordinatorFailed` when the coordinator
        answered it with its failure envelope (#401) or an HTTP 5xx (#433) —
        and under ``"degrade"`` warns, counts, and goes on. A commit then
        refused ``other_holder`` while that grant is still recorded, in either
        mode (a release answered with the grant still held goes on in strict
        too), is retried once, after a re-mint that sends the release again,
        which clears a one-off release failure; refused by that grant again,
        the call raises ``CoordinatorFailed`` naming this volume's own grant
        rather than spend the budget on it (#434).

        **Contention bound.** The commit budget is :data:`MAX_CAS_REACQUIRES`
        (=8 → 9 CAS attempts); each lost race (a peer winning the version)
        costs one. So does each ``other_holder`` refusal, which is not a race:
        another agent still holds the grant at an unchanged version. A
        pessimistic ``write()`` keeps that grant until the coordinator reclaims it
        (after ``grant_heartbeat_timeout_sec`` without a coordinator call, 600 s
        by default, or ``grant_max_hold_sec`` of holding, 1800 s by default) or
        the holder releases it, which a ``CoherentVolume`` holder does when it
        calls :meth:`release` on the file or :meth:`close`, or at its own next
        re-mint: a ``write_cas`` of that file or any ``write_cas`` retry,
        ``write_cas_at``, ``atomic_publish`` or :meth:`reacquire` (the re-mint
        releases what its ``write()`` left held; see :meth:`_remint`). A
        ``session-stop`` naming only its :attr:`session_id` releases nothing,
        because each attempt holds its grants under its own incarnation. A
        peer's reads and CAS attempts never release it, and a peer's ``write()``
        only takes it over.
        So the loop does not wait between those attempts:
        no wait that fits in one call could outlast the grant, it would only make
        the terminal slower. A caller that gets ``last_conflict_reason ==
        "other_holder"`` retries after the holder releases, not in a loop.
        Under very high single-host contention — more concurrent
        writers racing the SAME key than the budget — a writer can exhaust it
        and raise :class:`~ccs.core.exceptions.CasRetriesExhausted`. A
        stale-denied comparand read (the transient window where a peer's commit
        landed but its disk write hasn't) does NOT consume the commit budget;
        instead CONSECUTIVE denied reads are separately bounded (also at
        ``MAX_CAS_REACQUIRES + 1``) and raise ``ViewWedged`` (a ``CoherenceError``
        subclass) if the view never clears. That poll WAITS between re-reads
        (capped-exponential, :data:`DENIED_READ_BACKOFF_BASE_SEC` →
        :data:`DENIED_READ_BACKOFF_CAP_SEC`) rather than spinning: the transient
        clears on a PEER's progress, so the waiting writer must yield the CPU to
        it instead of racing it — an undelayed poll made this bound a proxy for
        scheduler luck (a measured ~37ms of wall clock) rather than for a wedged
        view. That schedule bounds ONE streak (212ms); a clean read resets the
        streak, so a call that alternates streaks with lost races can traverse up
        to ``MAX_CAS_REACQUIRES + 1`` of them (~1.9s in aggregate).
        Both terminals are the honest fail-closed outcome, **never** a silent
        lost update: the invariant this method guarantees is
        *final == start + every applied delta, OR a typed raise* — a successful
        return always means the update landed. It returns a
        :class:`CasCommitResult`: the version committed, and what the win did to
        a live handoff of the path. A path this volume's session handed off
        (:meth:`transfer`) raises :class:`~ccs.core.exceptions.GiverFenced` on
        its first refused commit, which is never retried.

        ``make_content`` is invoked once per attempt with the freshly-read
        current bytes and returns the bytes to commit — re-deriving the caller's
        intent against the latest state is what makes the retry an *update*
        rather than a stale overwrite. A caller that ignores its ``bytes``
        argument and returns a buffer computed from older bytes defeats the
        guard (the one fundamental OCC-proof boundary; same as :meth:`reacquire`).

        **A deny ALWAYS raises, in both ``on_error`` modes** — including the
        coordinator's fail-closed degrade body
        (``{ok: false, degraded: true, reason: "commit_unconfirmed"}``): a
        degraded CAS is unconfirmed, so it must read as failure (the client must
        never assume the write landed). The SAME fail-closed rule covers a
        mid-commit transport failure that ``degrade`` mode swallowed (``_post``
        returned ``None`` after a version was read): an unconfirmed CAS must
        never write its bytes to disk, so it raises in both modes rather than
        best-effort writing (unconfirmed bytes on disk would re-open the
        lost-update). ``on_error`` still governs whether an infra failure raises
        vs. warns *inside* ``_post`` and the genuinely-unattached
        (``_endpoint is None``) degrade branch above — but never lets an
        unconfirmed OCC commit silently land. Under ``"strict"`` a commit that
        gets no usable answer, or an HTTP 5xx, raises
        :class:`~ccs.core.exceptions.CoordinatorUnreachable` when the request
        never left (it did not land), else
        :class:`~ccs.core.exceptions.CommitUnconfirmed` (it may have: a 5xx
        says nothing of whether the commit ran; re-read before retrying);
        neither writes to disk. A 4xx keeps ``on_error``'s plain error.

        **Not thread-safe (A5).** Overlapping use of this instance from another
        thread raises ``CoherenceError`` (the single-op guard). The internal
        re-mint + re-read retries run on the SAME thread under the guard already
        held by this call — one instance per thread.
        """
        with self._single_op_guard():
            return self._write_cas_impl(path, make_content)

    def _write_cas_impl(
        self,
        path: str | os.PathLike[str],
        make_content: Callable[[bytes], bytes | bytearray],
    ) -> CasCommitResult:
        self._ensure_attached()
        _abs_path, rel = self._to_relative(path)

        if self._endpoint is None:
            # Unattached / degraded coordinator (strict already raised at
            # construction). Degrade mode: best-effort write, no enforcement —
            # there is no version to CAS against, so derive from current bytes.
            current = self._current_bytes_or_empty(_abs_path)
            data = bytes(make_content(current))
            self._atomic_write(_abs_path, data)
            self._record_own_write(rel, self._sha256_bytes(data))
            return CasCommitResult(path=rel, version=None)

        if self._records_write_grant(rel):
            # This volume's write() may still hold THIS file: under the current
            # incarnation, or under an abandoned one whose release was not
            # confirmed. The loop's comparand read must run as a None-state
            # identity (see below), and commit_cas refuses an E/M caller on the
            # file it commits, so the current incarnation's grant would refuse
            # the first attempt outright and an abandoned one's would refuse it
            # as other_holder, with no peer anywhere. Rotate first; the re-mint
            # releases every recorded incarnation. Only this file warrants it: a
            # grant on another file refuses nothing here, and a rotation drops the
            # refusal a peer's commit left on every other file, which is what
            # stops a later write() of one of them from stale bytes. An
            # optimistic-only write_cas still re-mints only on retry.
            self._remint()

        last_current_version = -1
        max_attempts = MAX_CAS_REACQUIRES + 1  # commit (CAS POST) budget
        cas_attempts = 0
        denied_streak = 0  # CONSECUTIVE stale-denied comparand reads
        own_grant_retried = False  # the one retry a refusal by our own grant gets
        while True:
            # Fresh read each attempt. _read_with_version returns the bytes, the
            # coordinator's authoritative version (the OCC comparand), and whether
            # the read was a strict-deny (stale_denied — this instance is INVALID,
            # or a re-minted identity whose disk read does not match the recorded
            # content). The comparand read ALWAYS runs under a None-state identity
            # (the first read's, or a _remint()ed one), so the coordinator
            # HASH-CHECKS it: warn (re-grant SHARED) on a hash match, deny on a
            # mismatch. That is exactly what makes (current_bytes,
            # expected_version) a VALIDATED pair — current_bytes is the content
            # the coordinator records at expected_version, so make_content()
            # derives the successor from the right state. (Re-minting WITHOUT a
            # read is the point: reacquire()'s read would leave the identity
            # SHARED and route the next comparand read through the coordinator's
            # fresh-SHARED branch, which returns the version WITHOUT a hash
            # check — see _remint() / KTD-LU.)
            result = self._read_with_version(rel, advance_baseline=False)
            current_bytes = result.data
            expected_version = result.version
            stale_denied = result.stale_denied
            if stale_denied:
                # Cannot CAS from this view: INVALID, or the disk lags a just-
                # committed version whose peer write has not landed yet
                # (hash_differs under strict). Re-mint identity (sheds INVALID +
                # the invalidation transient) and RE-READ — once the peer's disk
                # write lands, the hash-checked None-state read yields a validated
                # comparand pair. A denied read never POSTs a commit, so it does
                # NOT consume the CAS budget (max_attempts counts *commit
                # attempts*, keeping MAX_CAS_REACQUIRES' documented semantic);
                # instead the CONSECUTIVE-denied streak is bounded so a
                # never-clearing view (wedged coordinator, perpetually lagging
                # disk, a starving foreign writer) still fails closed instead of
                # spinning. A clean read resets the streak.
                last_current_version = max(last_current_version, expected_version)
                denied_streak += 1
                if denied_streak > MAX_CAS_REACQUIRES:
                    raise ViewWedged(
                        f"OCC comparand read of {rel} stayed strict-denied across "
                        f"{denied_streak} consecutive reads under re-minted "
                        "identities; cannot establish a clean (bytes, version) "
                        "view to CAS from — the on-disk content may be lagging "
                        "peer commits or the coordinator may be wedged. No write "
                        "landed (fail-closed)."
                    )
                self._remint()
                # WAIT, don't spin: yield the CPU to the peer whose disk write
                # clears this view (see DENIED_READ_BACKOFF_BASE_SEC).
                time.sleep(denied_read_backoff_sec(denied_streak))
                continue
            denied_streak = 0

            # SB-23: a clean read's bytes reach the caller HERE, through
            # make_content, so they become the foreign-edit baseline — and only
            # here: a denied read (above) was never handed to it, and seeding
            # from one would absolve the out-of-band edit that got it denied.
            self._last_observed_hash[self._key_of(rel)] = self._sha256_bytes(current_bytes)
            self._note_callers_read(result)
            # The number of this read, whatever make_content reads on its own.
            epoch = result.epoch if result.epoch_stands else None
            data = bytes(make_content(current_bytes))
            new_hash = self._sha256_bytes(data)

            # CAS FIRST, write to disk only on WIN. An OCC writer is S/I — it
            # holds no EXCLUSIVE grant, so unconfirmed bytes must NEVER touch
            # disk (a denied/degraded CAS landing on disk would be the very
            # lost-update this guards). Contrast the pessimistic write(), which
            # writes between pre-edit (EXCLUSIVE held) and post-edit.
            cas_attempts += 1
            resp = self._post_cas(rel, new_hash, expected_version, epoch)

            outcome = self._classify_cas_response(resp)
            if outcome == "win":
                # SB-23 scope (v1): write_cas is VERSION-CAS, not content-CAS, and
                # does NOT raise StaleView. It is not unguarded, though: on a strict
                # path the read-side hash deny makes the comparand read
                # (_read_with_version) fail closed on a foreign edit, so write_cas
                # WEDGES (ViewWedged) rather than clobbering. SB-23's content-CAS
                # guards only plain write(). _record_own_write still advances the
                # observed baseline so a LATER plain write() on this path is consistent.
                self._atomic_write(_abs_path, data)  # confirmed → persist
                self._record_own_commit(rel, new_hash, expected_version + 1, epoch)
                return CasCommitResult(
                    path=rel, version=expected_version + 1, handoff=self._win_outcome(resp)
                )
            if outcome == "conflict":
                # Refused by this volume's own unreleased grant (#434): the
                # re-mint below sends its release again, which clears a one-off
                # failure, so retry once; refused by it again, or out of
                # budget, stop and name it rather than re-mint into the same
                # failing release.
                own_grant = self._own_grant_refusal(rel, resp.get("reason"))
                if own_grant is not None:
                    if own_grant_retried or cas_attempts >= max_attempts:
                        raise own_grant
                    own_grant_retried = True
                last_current_version = self._cas_current_version(resp, last_current_version)
                if cas_attempts >= max_attempts:
                    # Every allowed commit attempt was refused — typed terminal,
                    # never a silent drop. (last_current_version is the latest
                    # version the loser observed.) The last refusal's reason
                    # tells a lost race (version_mismatch) from a grant another
                    # agent holds (other_holder, or caller_in_transient_state
                    # when that agent's write() landed mid-attempt).
                    raise CasRetriesExhausted(
                        artifact_id=rel,
                        attempts=cas_attempts,
                        last_current_version=last_current_version,
                        last_conflict_reason=resp.get("reason"),
                        **self._refusal_generations(resp),
                    )
                # Re-mint (NOT reacquire) before the next attempt so the next
                # comparand read is a hash-checked None-state read that sees the
                # winner's state — reacquire()'s read would route it through the
                # unchecked fresh-SHARED branch and could pair stale bytes with a
                # fresh version (the on-disk lost update; see _remint() / KTD-LU).
                self._remint()
                continue
            # outcome == "raise": a deny, corruption, or the fail-closed
            # commit_unconfirmed degrade body — ALWAYS raises in both modes.
            # Nothing was written to disk (the CAS did not win). Type the terminal
            # so the MCP deny mapper classifies by exception type, not a substring
            # of the (verbatim) coordinator prose: the unknown outcomes and the
            # giver's fence first (_raise_unsettled_cas, shared with write_cas_at),
            # then
            #  - a permission-style deny → StaleView (recoverable by reacquire);
            #  - anything else (corruption: commit_cas_corruption / expected>current)
            #    → plain CoherenceError → the mapper fails it closed as internal_error.
            self._raise_unsettled_cas(resp, rel)
            hook_output = resp.get("hookSpecificOutput")
            if isinstance(hook_output, dict) and hook_output.get("permissionDecisionReason"):
                raise StaleView(self._deny_reason(resp))
            raise CoherenceError(self._deny_reason(resp))

    def _post_cas(self, rel: str, new_hash: str, expected_version: int, epoch: str | None) -> dict:
        """Send one OCC commit of ``rel``, naming the coordinator ``epoch`` its
        view was read under when there is one, and return its answer. A commit that
        got no answer raises in BOTH ``on_error`` modes, because an OCC writer
        holds no grant (S/I): unconfirmed bytes must NEVER touch disk, or the
        very lost update this guards reopens. Strict raises by what the client
        knows of the request's delivery; degrade already warned, so whether it
        landed is unknown."""
        try:
            resp = self._post(
                "/hooks/post-edit-cas",
                {
                    "session_id": self._session_id,
                    "path": rel,
                    "success": True,
                    "content_hash": new_hash,
                    "expected_version": expected_version,
                    **epoch_field(epoch),
                },
            )
        except _CommitNotAnswered as no_answer:
            if no_answer.never_sent:
                raise CoordinatorUnreachable(
                    _cas_not_recorded_message(rel, no_answer.detail)
                ) from no_answer.__cause__
            raise CommitUnconfirmed(
                _unanswered_cas_message(rel, no_answer.status)
            ) from no_answer.__cause__
        if resp is None:
            raise CommitUnconfirmed(_unanswered_cas_message(rel))
        return resp

    def write_cas_at(
        self,
        path: str | os.PathLike[str],
        expected_version: int,
        new_content: bytes | bytearray,
    ) -> CasCommitResult:
        """Single-shot, version-checked CAS (Option A — the MCP ``swg_write_cas``).

        Commit ``new_content`` IFF the coordinator's current version ==
        ``expected_version``. Unlike :meth:`write_cas` (which auto-retries by
        re-deriving from the latest bytes), this does NOT retry and does NOT
        re-derive: a stale ``expected_version`` raises
        :class:`~ccs.core.exceptions.CasVersionConflict` carrying the current
        version — the AGENT re-reads, re-merges, and retries
        (typed-conflict, not auto-merge). This is the correct primitive for an
        agent that already merged against a specific version it read: it never
        commits content derived from version V over a peer's later V+1 (the
        split-comparand lost update; ``coherent-volume-write-cas-split-comparand``).

        The CAS commits against the AGENT's ``expected_version``, NOT a re-read
        one, so a peer winning the version between the comparand read and the
        commit is rejected as a conflict — never a silent overwrite. ``new_content``
        touches disk ONLY on a confirmed win, and the win returns a
        :class:`CasCommitResult` (the new version, and what the win did to a live
        handoff of the path). A path this volume's session handed off raises
        :class:`~ccs.core.exceptions.GiverFenced`. A commit refused
        ``other_holder`` while this volume's own earlier write grant on the path
        is still unreleased raises :class:`~ccs.core.exceptions.CoordinatorFailed`
        naming that grant, not ``CasVersionConflict`` (#434).
        """
        if not isinstance(new_content, (bytes, bytearray)):
            raise TypeError(f"new_content must be bytes, got {type(new_content).__name__}")
        with self._single_op_guard():
            return self._write_cas_at_impl(path, int(expected_version), bytes(new_content))

    def _write_cas_at_impl(
        self, path: str | os.PathLike[str], expected_version: int, new_content: bytes
    ) -> CasCommitResult:
        self._ensure_attached()
        abs_path, rel = self._to_relative(path)
        if self._endpoint is None:
            # Strict-only construction prevents this for the server; fail closed
            # rather than best-effort writing an unversioned blob.
            raise CoherenceError(
                f"cannot CAS {rel}: coordinator endpoint unavailable (fail-closed)"
            )
        # Re-mint first / read second: a hash-checked None-state read establishes
        # a VALIDATED (bytes, version) comparand under a fresh identity (do NOT
        # re-create the split-comparand hole — KTD-LU). The read's bytes are
        # discarded (the caller already holds new_content), so they must not
        # ADVANCE the foreign-edit baseline: that let a caller whose CAS lost
        # fall back to write() with older content and land it over the peer's
        # commit. It stays an observing read otherwise, and both halves matter:
        # on a path never read it records the first baseline before its request
        # (so a lost, refused or failed CAS still leaves write() one to check),
        # and it registers the fresh identity SHARED, so a peer commit that wins
        # before our CAS invalidates it and the write() fallback is refused at
        # the coordinator even while the peer's bytes are still reaching disk,
        # when the disk alone still matches the baseline. A win records its own
        # bytes below. The number its answer carries is not the caller's either:
        # the caller read that version earlier, and a store that went back can
        # reach the same version again with other bytes.
        self._remint()
        result = self._read_with_version(rel, advance_baseline=False, for_caller=False)
        current_version = result.version
        stale_denied = result.stale_denied
        if stale_denied:
            # The comparand view is INVALID / the disk lags a just-landed commit;
            # the agent must reacquire / re-read before it can CAS.
            raise ViewWedged(
                f"OCC comparand read of {rel} is strict-denied; cannot establish a "
                "clean (bytes, version) view to CAS from. reacquire() / re-read first."
            )
        if current_version != expected_version:
            # Stale expected_version → typed conflict; NO write, NO server retry.
            raise CasVersionConflict(rel, expected_version, current_version)
        new_hash = self._sha256_bytes(new_content)
        epoch = self._epochs.for_version(self._key_of(rel), expected_version)
        resp = self._post_cas(rel, new_hash, expected_version, epoch)
        outcome = self._classify_cas_response(resp)
        if outcome == "win":
            self._atomic_write(abs_path, new_content)  # confirmed → persist
            self._record_own_commit(rel, new_hash, expected_version + 1, epoch)
            # The version-CAS committed against `expected_version`, so the new
            # version is deterministically expected+1 (atomic_publish surfaces it).
            return CasCommitResult(
                path=rel, version=expected_version + 1, handoff=self._win_outcome(resp)
            )
        if outcome == "conflict":
            # A peer won the version between our read and the CAS, OR a
            # pessimistic peer holds the grant, OR the claim this read was taken
            # under was reclaimed, OR a peer invalidated us mid-window. All four
            # are conflicts; they are NOT the same conflict, so the coordinator's
            # own reason travels with the terminal rather than being relabelled,
            # except when the holder is this volume's own unreleased grant (#434).
            self._raise_if_refused_by_own_grant(rel, resp.get("reason"))
            raise CasVersionConflict(
                rel,
                expected_version,
                self._cas_current_version(resp, current_version),
                reason=resp.get("reason"),
                **self._refusal_generations(resp),
            )
        # outcome == "raise": an unknown outcome or the giver's fence
        # (_raise_unsettled_cas, shared with write_cas), else corruption.
        self._raise_unsettled_cas(resp, rel)
        raise CoherenceError(self._deny_reason(resp))

    def _raise_unsettled_cas(self, resp: dict, rel: str) -> None:
        """Raise for a non-winning OCC answer whose outcome is unknown, or that
        fences the giver of a live handoff; return for any other refusal, which
        the caller types. One copy for ``write_cas`` and ``write_cas_at``, so an
        answer added here is classified the same on both:

        - the ``commit_unconfirmed`` degrade body → ``CommitUnconfirmed`` (re-read,
          retry only if absent — the false-negative-ack window);
        - no string reason at all → the outcome is unknown → ``CommitUnconfirmed``;
        - the coordinator's failure envelope (#259) → ``CommitUnconfirmed``: the
          work raised, possibly after recording the commit. Never retried (not in
          ``_CAS_RETRY_REASONS``), since a re-drive could land the write twice;
        - the giver of a live handoff (#185) → ``GiverFenced``, a terminal no
          retry clears (not in ``_CAS_RETRY_REASONS``, so no loop re-mints into it);
        - a named coordinator epoch the store has no record of giving out →
          ``CasUnissuable``, a terminal no retry clears either.
        """
        reason = resp.get("reason")
        if reason == COMMIT_UNCONFIRMED_REASON:
            # The coordinator's own text first, verbatim, then the committer's
            # branch (#670), which no coordinator text carries.
            raise CommitUnconfirmed(f"{self._deny_reason(resp).rstrip('.')}. {_OWN_CAS_UNLANDED_BRANCH}")
        if not isinstance(reason, str):
            raise CommitUnconfirmed(_unclassifiable_cas_message(rel))
        if _is_failure_envelope(resp):
            raise CommitUnconfirmed(_failed_cas_message(rel, reason))
        if reason == GIVER_FENCED_REASON:
            raise self._giver_fenced(resp, rel)
        if reason == CAS_UNISSUABLE_REASON:
            raise CasUnissuable(rel, EPOCH_TOKEN_FIELD)

    def _own_grant_refusal(self, rel: str, reason: object) -> CoordinatorFailed | None:
        """The :class:`~ccs.core.exceptions.CoordinatorFailed` for a commit of
        ``rel`` refused ``other_holder`` while this volume still records an
        earlier attempt's write grant on ``rel`` that no release confirmed
        (#434). That grant refused it, or may have, and a caller told
        ``other_holder`` waits for a peer that does not exist; a retry instead
        sends the release again. ``None`` for any other refusal, and when no
        such grant is recorded, so a peer's refusal keeps its own answer. Only
        a path this volume recorded can match, so nothing the coordinator
        answered reaches the text."""
        if reason != "other_holder" or not self._records_write_grant(rel):
            return None
        held = self._key_of(rel) in self._release_held_paths
        return CoordinatorFailed(_own_grant_message(rel, held=held))

    def _raise_if_refused_by_own_grant(self, rel: str, reason: object) -> None:
        """Raise :meth:`_own_grant_refusal`'s error, when there is one."""
        refusal = self._own_grant_refusal(rel, reason)
        if refusal is not None:
            raise refusal

    def _raise_if_a_member_refused_by_own_grant(self, commit: dict) -> None:
        """:meth:`_raise_if_refused_by_own_grant` for each member of a batch
        commit's refusal (``per_artifact``), so a member this volume's own
        unreleased grant refused is named rather than held as a peer's
        conflict (#434)."""
        per_artifact = commit.get("per_artifact")
        if not isinstance(per_artifact, dict):
            return
        for member, detail in per_artifact.items():
            if isinstance(detail, dict):
                self._raise_if_refused_by_own_grant(member, detail.get("reason"))

    def _records_write_grant(self, rel: str) -> bool:
        """Whether this volume's record holds a write grant on ``rel`` that no
        confirmed release has cleared, under any incarnation."""
        key = self._key_of(rel)
        return any(key in written for written in self._grant_incarnations.values())

    # --- a basis: record what was read, check it, commit only while it holds ---

    def read_for_basis(self, path: str | os.PathLike[str]) -> tuple[bytes, BasisMember]:
        """Read ``path`` and record it as a member of a basis: the bytes, and a
        :class:`~ccs.core.basis.BasisMember` naming the path as this volume
        resolved it, the version the coordinator confirmed and the
        registration of the row it read, so a later :meth:`check_basis` tells
        that row from one registered in its place. The member is plain data:
        another process rebuilds it with ``BasisMember(**fields)``. A remote
        volume records its members as keys (``name_kind="key"``), every other
        volume as files.

        It never returns a member that could only hold. It raises, in both
        ``on_error`` modes, rather than record one from a read that is not
        confirmed, checked in this order:

        - no coordinator attached, no confirmed answer (none, degraded, a
          failure envelope, which degrade mode warns of first), or no version
          (an untracked file): :class:`~ccs.core.exceptions.CoherenceError`,
          or the typed error a strict read raises for the failure;
        - a strict refusal: :class:`~ccs.core.exceptions.StaleView`
          (``reacquire()`` and read again);
        - bytes the coordinator says are not its content at that version:
          the split-pair ``StaleView`` (reason ``split_pair``);
        - an answer with no registration:
          :class:`~ccs.core.exceptions.BasisCheckAbsent`, since only the
          Python coordinator serves the basis check;
        - a ``null`` registration: ``CoherenceError`` saying the coordinator
          holds no content for the file yet. Reading again does not clear it;
          a commit of the file through the coordinator does.

        The bytes become this volume's foreign-edit baseline only once every
        check passed. :meth:`read_with_version` and
        :meth:`read_with_version_generation` are unchanged by this method.
        """
        with self._single_op_guard():
            self._ensure_attached()
            if self._endpoint is None:
                raise CoherenceError(_basis_detached_message("record a basis member"))
            _abs_path, rel = self._to_relative(path)
            degradations_before = self._degradation_count
            result = self._read_with_version(rel, advance_baseline=False, want_registration=True)
            confirmed = self._degradation_count == degradations_before
            self._refuse_unconfirmed_basis_read(result, rel, confirmed=confirmed)
            member = BasisMember(
                rel, result.version, result.registration, self._basis_name_kind(), read_epoch=result.epoch
            )
            self._last_observed_hash[self._key_of(rel)] = self._sha256_bytes(result.data)
            self._note_callers_read(result)
            return result.data, member

    @staticmethod
    def _refuse_unconfirmed_basis_read(result: _ReadResult, rel: str, *, confirmed: bool) -> None:
        """Raise for a read :meth:`read_for_basis` cannot record a member
        from, in its documented order. ``confirmed`` is False when degrade mode
        warned of this read's answer, whatever the body reported."""
        if not confirmed or result.version == 0:
            raise CoherenceError(_no_confirmed_version_message(rel))
        if result.split_pair:
            raise _split_pair_refusal()
        if result.stale_denied:
            raise StaleView(_basis_read_refused_message(rel))
        if result.content_differs:
            raise _split_pair_refusal()
        if not result.registration_reported:
            raise BasisCheckAbsent(_registration_not_reported_message(rel))
        if result.registration is None:
            raise CoherenceError(_no_content_recorded_message(rel))

    def check_basis(self, basis: Iterable[BasisMember]) -> BasisCheckAnswer:
        """Ask the coordinator whether every member of ``basis`` is still the
        version (and the registration) recorded for it, at one instant.

        Returns :class:`~ccs.core.basis.BasisCheckAnswer`: ``proceed`` with
        every member's expected and current version, or ``hold`` with every
        member that moved, one reason each, and the recovery class
        (``rederive``: re-read and redo the work). A check the coordinator
        could not compare in time is a ``hold`` with ``version_unconfirmed``
        and ``retry``. The check registers, grants and changes nothing, here
        or at the coordinator; members built by hand without a registration
        are not compared on one. A member naming the hash of the bytes it
        was built from (``replace(member, content_hash=...)``) is also
        compared on the hash the coordinator records.

        Silence is never taken for unchanged. In both ``on_error`` modes a
        detached volume raises :class:`~ccs.core.exceptions.CoherenceError`;
        a coordinator without the route (the Node coordinator, an older
        Python one) raises :class:`~ccs.core.exceptions.BasisCheckAbsent`; an
        answer that confirms nothing (none, an HTTP 4xx or 5xx, the failure
        envelope, an answer this client cannot classify, a proceed that does
        not confirm every member) raises: strict as for any request
        (:class:`~ccs.core.exceptions.CoordinatorUnreachable`,
        :class:`~ccs.core.exceptions.CoordinatorFailed` or
        ``CoherenceError``), degrade after its warning.

        A basis the coordinator would refuse as malformed raises
        :class:`ValueError` before anything is sent, with the coordinator's
        own text: no member, more than the member cap, a path the
        coordinator's path check refuses, one path, file or registration
        named twice, or a member of the other kind (this volume's members
        name keys when it is remote, files otherwise).
        """
        with self._single_op_guard():
            self._ensure_attached()
            if self._endpoint is None:
                raise CoherenceError(_basis_detached_message("check a basis"))
            members = self._basis_members(basis)
            resp = self._post(
                _BASIS_CHECK_ROUTE,
                {"session_id": self._session_id, "basis": [member.to_wire() for member in members]},
            )
            return self._settle_basis_check(resp, members)

    @staticmethod
    def _settle_basis_check(resp: object, members: Sequence[BasisMember]) -> BasisCheckAnswer:
        """The answer to a check, or the raise for one that confirms nothing.
        ``resp`` is ``None`` only after degrade mode warned of its failure."""
        if resp is None:
            raise CoherenceError(_BASIS_CHECK_UNANSWERED_MESSAGE)
        if _is_failure_envelope(resp):
            raise CoordinatorFailed(_failed_basis_check_message(resp["reason"]))  # type: ignore[index]
        try:
            answer = BasisCheckAnswer.from_wire(resp)  # type: ignore[arg-type]
        except (AttributeError, KeyError, TypeError, ValueError):
            raise CoherenceError(_BASIS_CHECK_UNCLASSIFIABLE_MESSAGE) from None
        if answer.answer == ANSWER_PROCEED:
            confirmed = {(entry.path, entry.expected, entry.current) for entry in answer.checked}
            missing = [m.path for m in members if (m.path, m.version, m.version) not in confirmed]
            if missing:
                raise CoherenceError(_unconfirmed_proceed_message(missing))
        return answer

    def commit_if_basis(
        self,
        basis: Iterable[BasisMember],
        target: str | os.PathLike[str],
        expected_target_version: int,
        content: bytes | bytearray,
    ) -> CasCommitResult | BasisCommitAnswer:
        """Compare-and-swap ``target`` to ``content`` only while every member
        of ``basis`` is still what was recorded, in one hold at the
        coordinator: the basis compare and the target's compare-and-swap are
        one step, so a peer's commit of a member cannot land between them.
        Only the target is written; no member moves.

        ``target`` is a path, committed against ``expected_target_version``.
        A target that names a member of ``basis`` is that member, and
        ``expected_target_version`` must be its version; any other target is
        compared by version only (list it in ``basis`` to have its
        registration and named content hash compared too).

        Returns, on a win, the :class:`CasCommitResult` that
        :meth:`write_cas_at` returns: the committed version and what the win
        did to a live handoff of the target, with ``content`` on disk.
        Otherwise it returns the hold, a
        :class:`~ccs.core.basis.BasisCommitAnswer`, and writes nothing:

        - a member or the target moved: ``moved`` with a reason each, and
          ``rederive``;
        - the basis held and the target's own compare-and-swap was refused:
          an empty ``moved`` and the ``target`` refusal, no recovery class;
        - the coordinator could not take its locks in time: ``reason``
          ``version_unconfirmed`` and ``retry``.

        It raises, writing nothing, as :meth:`write_cas_at` does for the same
        refusals: :class:`~ccs.core.exceptions.GiverFenced` for a target this
        volume's session handed off,
        :class:`~ccs.core.exceptions.CasUnissuable` for a coordinator epoch
        the store has no record of giving out, and
        :class:`~ccs.core.exceptions.CoordinatorFailed` for a target refused
        ``other_holder`` while this volume's own earlier write grant on it is
        unreleased. An answer that may follow a landed commit (the
        coordinator's outcome-unknown hold, its failure envelope, no answer
        after the request may have arrived, an HTTP 5xx, an answer this
        client cannot classify) raises
        :class:`~ccs.core.exceptions.CommitUnconfirmed` in both ``on_error``
        modes: re-read the target, and retry only if the commit is absent. A
        strict commit that never left raises
        :class:`~ccs.core.exceptions.CoordinatorUnreachable`; a detached
        volume raises :class:`~ccs.core.exceptions.CoherenceError`; a
        coordinator without the route raises
        :class:`~ccs.core.exceptions.BasisCheckAbsent`.

        Like :meth:`write_cas_at` it starts a new attempt first, which also
        releases the write grants this volume's :meth:`write` left on other
        paths. It does not read the target first: a read would register rows
        a commit under a basis must not. A malformed basis or target raises
        :class:`ValueError` before anything is sent (see :meth:`check_basis`).
        """
        if not isinstance(content, (bytes, bytearray)):
            raise TypeError(f"content must be bytes, got {type(content).__name__}")
        with self._single_op_guard():
            return self._commit_if_basis_impl(basis, target, expected_target_version, bytes(content))

    def _commit_if_basis_impl(
        self,
        basis: Iterable[BasisMember],
        target: str | os.PathLike[str],
        expected_target_version: int,
        content: bytes,
    ) -> CasCommitResult | BasisCommitAnswer:
        self._ensure_attached()
        if self._endpoint is None:
            raise CoherenceError(_basis_detached_message("commit under a basis"))
        members = self._basis_members(basis)
        abs_path, rel = self._to_relative(target)
        described = self._basis_target(members, rel, expected_target_version)
        self._remint()
        self._seed_foreign_edit_baseline(abs_path, rel)
        new_hash = self._sha256_bytes(content)
        epoch = self._basis_epoch(members, described)
        resp = self._post_basis_commit(rel, {
            "session_id": self._session_id,
            "basis": [member.to_wire() for member in members],
            "target": described.to_wire(),
            "content_hash": new_hash,
            **epoch_field(epoch),
        })
        answer = self._settle_basis_commit(resp, rel, described)
        if answer.answer != ANSWER_PROCEED:
            return answer
        self._atomic_write(abs_path, content)  # confirmed -> persist
        assert answer.committed is not None  # a settled proceed always names it
        self._record_own_commit(rel, new_hash, answer.committed.version, epoch)
        return CasCommitResult(path=rel, version=answer.committed.version, handoff=self._win_outcome(resp))

    def _basis_epoch(self, members: tuple[BasisMember, ...], target: BasisMember) -> str | None:
        """The coordinator epoch a commit under a basis names: the lowest one of
        the views it rests on. The target's is the path's own. A member's is the
        one its read was answered with, which it carries itself: a later read of
        the same path must not lend it a newer one."""
        own = self._epochs.for_version(self._key_of(target.path), target.version)
        return lowest_epoch([own, *(member.read_epoch for member in members)])

    def _seed_foreign_edit_baseline(self, abs_path: Path, rel: str) -> None:
        """Give a path this volume never read the baseline a later ``write()``
        checks against, as ``write_cas_at``'s comparand read records one. A
        path that already has a baseline keeps it, so its disk is not read."""
        key = self._key_of(rel)
        if key in self._last_observed_hash:
            return
        disk_hash = self._disk_hash(abs_path)
        if disk_hash is not None:
            self._last_observed_hash[key] = disk_hash

    def _post_basis_commit(self, rel: str, body: dict) -> object:
        """Send one commit under a basis and return its answer, mapped as
        :meth:`_post_cas` maps an unanswered compare-and-swap: never sent ->
        ``CoordinatorUnreachable``; anything else unanswered, in either mode,
        -> ``CommitUnconfirmed``, because it may have landed. A degrade
        volume's client passes on a body that is not an object, which the
        caller settles."""
        try:
            resp = self._post(_BASIS_COMMIT_ROUTE, body)
        except _CommitNotAnswered as no_answer:
            if no_answer.never_sent:
                raise CoordinatorUnreachable(
                    _cas_not_recorded_message(rel, no_answer.detail)
                ) from no_answer.__cause__
            raise CommitUnconfirmed(
                _unanswered_cas_message(rel, no_answer.status)
            ) from no_answer.__cause__
        if resp is None:
            raise CommitUnconfirmed(_unanswered_cas_message(rel))
        return resp

    def _settle_basis_commit(self, resp: object, rel: str, target: BasisMember) -> BasisCommitAnswer:
        """The answer to a commit under a basis, or the raise for one that
        settles nothing or refuses as :meth:`write_cas_at`'s commit does. A
        proceed must name the target at the version a win commits."""
        if not isinstance(resp, dict) or "answer" not in resp:
            if _is_failure_envelope(resp):
                raise CommitUnconfirmed(_failed_cas_message(rel, resp["reason"]))  # type: ignore[index]
            raise CommitUnconfirmed(_unclassifiable_basis_commit_message(rel))
        if resp.get("degraded") or resp.get("reason") == COMMIT_UNCONFIRMED_REASON:
            raise CommitUnconfirmed(_unconfirmed_basis_commit_message(rel))
        try:
            answer = BasisCommitAnswer.from_wire(resp)
        except (AttributeError, KeyError, TypeError, ValueError):
            raise CommitUnconfirmed(_unclassifiable_basis_commit_message(rel)) from None
        if answer.answer == ANSWER_PROCEED:
            if answer.committed != CommittedTarget(target.path, target.version + 1):
                raise CommitUnconfirmed(_unclassifiable_basis_commit_message(rel))
            return answer
        if answer.target is not None:
            self._raise_for_target_refusal(answer.target, rel)
        return answer

    def _raise_for_target_refusal(self, refusal: TargetRefusal, rel: str) -> None:
        """Raise for a target refusal :meth:`write_cas_at` raises for: the
        giver's fence, a caller holding the target for writing, a coordinator
        epoch the store has no record of giving out, and a refusal by this
        volume's own unreleased grant. Return for any other refusal, which the
        caller gets as the hold."""
        if refusal.reason == GIVER_FENCED_REASON:
            raise GiverFenced(rel, refusal.successor, refusal.version_at_transfer)  # type: ignore[arg-type]
        if refusal.reason == OCC_IS_SHARED_OR_INVALID_ONLY_REASON:
            raise CoherenceError(_basis_target_held_for_writing_message(rel))
        if refusal.reason == CAS_UNISSUABLE_REASON:
            raise CasUnissuable(rel, EPOCH_TOKEN_FIELD)
        self._raise_if_refused_by_own_grant(rel, refusal.reason)

    def _basis_name_kind(self) -> str:
        """What this volume's members name: keys on a remote coordinator,
        whose disk is not this volume's, files otherwise."""
        return NAME_KIND_KEY if self._remote_endpoint is not None else NAME_KIND_FILE

    def _basis_key(self, path: str) -> str:
        """The key the coordinator finds a member's row by, as its request door
        computes it: a file tidied and folded by the attached profile, a key
        exactly as sent."""
        if self._basis_name_kind() == NAME_KIND_KEY:
            return path
        return index_key_of(tidy_path(path), self._fold_profile)

    def _basis_members(self, basis: Iterable[BasisMember]) -> tuple[BasisMember, ...]:
        """``basis`` as a tuple, refused with :class:`ValueError` (the
        coordinator's own text) where the coordinator would answer 400, so a
        caller's mistake never reaches the wire or counts a degradation."""
        members = tuple(basis)
        if not members:
            raise ValueError("basis must be a non-empty list of members")
        if len(members) > BASIS_MAX_MEMBERS:
            raise ValueError(f"basis names at most {BASIS_MAX_MEMBERS} members, got {len(members)}")
        named: list[_DescribedMember] = []
        for index, member in enumerate(members):
            self._check_basis_member(member, f"basis[{index}]")
            row = (member.path, self._basis_key(member.path), member.registration)
            if any(_names_one_row(row, earlier) for earlier in named):
                raise ValueError(f"basis[{index}]: basis names one path, file or registration twice")
            named.append(row)
        return members

    def _check_basis_member(self, member: object, what: str) -> None:
        """Refuse a member this volume cannot send: not a member, of the other
        kind, with a path the coordinator's path check refuses, or naming the
        coordinator's state directory, which no member may name."""
        if not isinstance(member, BasisMember):
            raise TypeError(f"{what} must be a BasisMember, got {type(member).__name__}")
        kind = self._basis_name_kind()
        if member.name_kind != kind:
            raise ValueError(f"{what}: this volume's members name_kind {kind!r}, got {member.name_kind!r}")
        refused = validate_path(member.path)
        if refused is not None:
            raise ValueError(f"{what}: {refused}")
        if is_state_name(tidy_path(member.path)):
            raise WorkspacePathRefused(WORKSPACE_STATE_KIND)

    def _basis_target(
        self, members: Sequence[BasisMember], rel: str, expected_target_version: int
    ) -> BasisMember:
        """The target as the commit describes it: the member ``rel`` names,
        which must be at ``expected_target_version``, else ``rel`` at that
        version. Refused with the coordinator's text where it answers 400."""
        refused = validate_path(rel)
        if refused is not None:
            raise ValueError(f"target: {refused}")
        try:
            described = BasisMember(rel, expected_target_version, None, self._basis_name_kind())
        except ValueError as exc:
            raise ValueError(f"target: {exc}") from None
        target_row = (rel, self._basis_key(rel), None)
        for member in members:
            if _names_one_row(target_row, (member.path, self._basis_key(member.path), member.registration)):
                if member.version != described.version:
                    raise ValueError(
                        "target names a basis member but disagrees with its path, version, registration"
                        " or content hash"
                    )
                return member
        return described

    def effect_begin(
        self, key: str, *, payload_digest: str, basis_members: Iterable[EffectBasisMember]
    ) -> BeginOutcome:
        """Record ``key`` at the coordinator before running the effect it names.

        ``payload_digest`` is the lowercase SHA-256 hex digest of the effect's
        payload, which never leaves this process. ``basis_members`` are the
        inputs the decision to run it read, each at the confirmed version
        read. Each member is sent named as this volume's reads name its path,
        from the volume's root and through every link, so a member built from
        the path a read was given reaches the row that read reached; and as
        what this volume's paths name (keys on a remote coordinator, files
        otherwise), whatever its own ``name_kind`` says. Links are followed
        when the begin is sent, not when the read ran: a link retargeted since
        the read names another file, which only a member carrying the
        registration it was read under tells apart (a member from
        :meth:`read_for_basis` names the file its read reached). A member
        whose read returned bytes that were not the content of the version it
        names is stale: by the registration that read reported, or, for a
        member that carries none, by what this volume remembers of its own
        reads. The coordinator records this volume's session as the owner,
        whichever attempt of it begins the key, and the record names each
        member by the row its name reached: the file's recorded name, or the
        key.

        Returns :class:`~ccs.core.types.EffectBeginAdmitted` (run the effect,
        then settle the key) or :class:`~ccs.core.types.EffectBeginRefused`
        (do not run it; its reason says why, and its ``stale_members`` hold
        each stale member as passed). Nothing is retried here, and
        ``effect_outcome_unknown`` is not a cue to begin again in a loop: the
        key stays ``unknown`` until it is settled.

        Apart from naming each member, inputs are not checked here; the
        coordinator's check is the one check. Raises, in both ``on_error``
        modes unless noted:
        :class:`~ccs.core.exceptions.EffectInputInvalid` naming an input the
        coordinator refused, nothing recorded, or naming ``basis`` for a
        member path that leaves the volume's root, runs into a link loop or
        holds a character no file name can (a NUL, a lone surrogate), which
        no read names, nothing sent;
        :class:`~ccs.core.exceptions.EffectRecordUnsupported` when the
        coordinator keeps no effect records (the Node coordinator, an older
        Python one, a registry without them);
        :class:`~ccs.core.exceptions.CommitUnconfirmed` when the begin may
        have landed (no usable answer after it may have arrived, an HTTP 5xx,
        the coordinator's outcome-unknown answer, an answer this client
        cannot read): do not run the effect, and begin again with the same
        key; strict :class:`~ccs.core.exceptions.CoordinatorUnreachable` when
        it never left; :class:`~ccs.core.exceptions.CallerPrincipalRefused`
        as any request; :class:`~ccs.core.exceptions.CoherenceError` on a
        detached volume; :class:`TypeError` for a member that is not an
        :class:`~ccs.core.basis.EffectBasisMember`.
        """
        with self._single_op_guard():
            self._require_effect_endpoint("begin an effect")
            basis, passed_as = self._effect_basis_wire(basis_members)
            body = {
                "session_id": self._session_id, "key": key, "payload_digest": payload_digest, "basis": basis,
            }
            resp = self._post_effect_write(_EFFECT_BEGIN_ROUTE, body)
            outcome = _effect_write_answer(begin_outcome_from_wire, resp, _EFFECT_BEGIN_ROUTE)
            if isinstance(outcome, EffectBeginRefused):
                for member in outcome.stale_members:
                    self._unconfirmed_reads.refused(
                        self._key_of(member.path), member.version, member.registration
                    )
            return _stale_as_passed(outcome, passed_as)

    def effect_settle(self, key: str, *, settled_as: str, evidence_digest: str) -> SettleOutcome:
        """Record the outcome of the effect ``key`` names: ``settled_as`` is
        ``confirmed`` (it happened) or ``rejected`` (it did not happen and
        cannot still happen: no thread, task or process acting as this
        volume, and no call already sent, may still fire it), and
        ``evidence_digest`` the lowercase SHA-256 hex digest of what showed
        it. A lookup that finds nothing shows it only when it shows every
        write the target has applied, which a search or a list that can lag
        behind does not. A call the target has only accepted or queued
        settles the key neither way: it can still happen, and it can still
        fail. When you cannot tell, leave the key ``unknown`` and report it.

        Once you have asked to settle a key, never run its effect under that
        key, whatever this call returns or raises and whatever a later read
        of the record shows. Only once the effect's latest key is settled
        ``rejected`` may you begin its next retry key: the first key plus
        ``/2`` for the first retry, then ``/3`` in its place. One case
        differs: when the begin of that rejected key answered ``durable``
        ``False``, begin the effect's first key instead, on a store that
        keeps its records.

        While the coordinator names no reconciler, only the session that
        began the key settles it, whichever of its attempts asks; while it
        names one, only the reconciler does, and this call is refused
        ``effect_reconciler_only``.

        Returns :class:`~ccs.core.types.EffectSettled` or
        :class:`~ccs.core.types.EffectSettleRefused`, never retried here.
        Raises as :meth:`effect_begin` does; a
        :class:`~ccs.core.exceptions.CommitUnconfirmed` here means the
        outcome may be recorded: do not run the effect, and read the key's
        record (:meth:`get_effect_record`) before settling again.
        """
        with self._single_op_guard():
            self._require_effect_endpoint("settle an effect")
            body = {
                "session_id": self._session_id, "key": key,
                "settled_as": settled_as, "evidence_digest": evidence_digest,
            }
            resp = self._post_effect_write(_EFFECT_SETTLE_ROUTE, body)
            return _effect_write_answer(settle_outcome_from_wire, resp, _EFFECT_SETTLE_ROUTE)

    def get_effect_record(self, key: str) -> EffectRecord | None:
        """The coordinator's record of ``key``, or ``None`` when it has none:
        the key was never begun, or its record was lost (a ``durable=False``
        record across a restart or crash, or a store deleted or restored from
        an older copy), which may hide an effect that ran. Reads only: any
        session may read any key.

        Raises :class:`~ccs.core.exceptions.EffectInputInvalid` and
        :class:`~ccs.core.exceptions.EffectRecordUnsupported` as
        :meth:`effect_begin` does. A read that gets no answer this client can
        use raises as any read does: strict
        :class:`~ccs.core.exceptions.CoordinatorUnreachable` or
        :class:`~ccs.core.exceptions.CoordinatorFailed` (in either mode for a
        read the coordinator cut short or failed inside), and
        :class:`~ccs.core.exceptions.CoherenceError` for an answer that says
        nothing about the key (degrade mode's warned failure, a body this
        client cannot read).
        """
        with self._single_op_guard():
            self._require_effect_endpoint("read an effect record")
            resp = self._post(_EFFECT_RECORD_ROUTE, {"session_id": self._session_id, "key": key})
            return _effect_record_answer(resp)

    def _require_effect_endpoint(self, verb: str) -> None:
        """Attach if a fork dropped the endpoint; refuse a detached volume,
        having sent nothing."""
        self._ensure_attached()
        if self._endpoint is None:
            raise CoherenceError(_basis_detached_message(verb))

    def _effect_basis_wire(
        self, basis_members: Iterable[object]
    ) -> tuple[list[dict], dict[str, EffectBasisMember]]:
        """The members on the wire, each named as this volume's reads name its
        path and marked what this volume's paths name, and the member each
        name was passed as."""
        wire: list[dict] = []
        passed_as: dict[str, EffectBasisMember] = {}
        for index, member in enumerate(basis_members):
            if not isinstance(member, EffectBasisMember):
                raise TypeError(f"basis_members must hold EffectBasisMember, got {type(member).__name__}")
            name = self._effect_member_name(member.path, index)
            sent = {**member.to_wire(), "path": name, "name_kind": self._basis_name_kind()}
            if member.registration is None and self._unconfirmed_reads.names(self._key_of(name), member.version):
                # The coordinator refuses it, after the key's own record.
                sent["registration"] = unconfirmed_registration()
            wire.append(sent)
            passed_as[name] = member
        return wire, passed_as

    def _effect_member_name(self, path: str, index: int) -> str:
        """``path`` as this volume's reads name it: from the root, through every
        link. A remote volume's reads name its own disk's files the same way
        and send the name as a key. A path that leaves the root, runs into a
        link loop or holds a character no file name can names no file a read
        reaches, so it is refused before anything is sent."""
        try:
            abs_path, name = self._to_relative(path)
        except WorkspacePathRefused:
            raise _member_path_refused(index, "in the coordinator's state directory") from None
        except CoherenceError:
            raise _member_path_refused(index, "outside this volume's root") from None
        except RuntimeError:  # before Python 3.13, a non-strict resolve raises on a loop
            raise _member_path_refused(index, "through a link that loops") from None
        except ValueError:  # a NUL or a lone surrogate, which the resolve cannot pass to the disk
            raise _member_path_refused(index, "with a character no file name can hold") from None
        if _is_link_loop(abs_path):
            raise _member_path_refused(index, "through a link that loops")
        return name

    def _post_effect_write(self, route: str, body: dict) -> object:
        """Send one begin or settle and return its answer, mapped as
        :meth:`_post_basis_commit` maps an unanswered commit: never sent ->
        ``CoordinatorUnreachable``; anything else unanswered, in either mode,
        -> ``CommitUnconfirmed``, because it may have landed. Sent once."""
        try:
            resp = self._post(route, body)
        except _CommitNotAnswered as no_answer:
            if no_answer.never_sent:
                raise CoordinatorUnreachable(
                    _effect_not_recorded_message(route, no_answer.detail)
                ) from no_answer.__cause__
            raise CommitUnconfirmed(_effect_unconfirmed_message(route)) from no_answer.__cause__
        if resp is None:
            raise CommitUnconfirmed(_effect_unconfirmed_message(route))
        return resp

    def atomic_publish(
        self,
        writes: Sequence[tuple[str | os.PathLike[str], int, bytes | bytearray | str]],
    ) -> dict[str, int]:
        """Publish a SET of artifacts ALL-OR-NOTHING (SB-18 batch OCC).

        Commit every ``(path, expected_version, content)`` as ONE unit IFF every
        member is still at its ``expected_version``; otherwise NOTHING commits and
        NO file is written. The multi-artifact generalization of
        :meth:`write_cas_at` — the primitive for an agent that merged a coherent
        SET of files against specific versions and must land them together (a plan
        + its manifest; a config split across files) with no torn intermediate
        state ever observable. Returns ``{path: new_version}`` for every member on
        success.

        **A file that must not exist yet** is named at version 0. The batch then
        lands only if there is no such file here, the coordinator tracks the path,
        and it has no content recorded for it when the batch is committed. At
        version 1, which a file read once has as well, the batch cannot tell the
        two apart, and a coordinator that requires a coordinator epoch refuses it.
        A read of a file the coordinator does not track answers 0 too: a batch of
        one with such a file on disk is committed as before, and a larger one is
        refused.

        Outcomes:
          - every member at its ``expected_version`` → the batch COMMITS at the
            coordinator as one unit, then every file is materialized to disk; new
            versions returned.
          - a member is already behind at capture →
            :class:`~ccs.core.exceptions.CasVersionConflict` (the caller's view
            was stale before the publish began); NOTHING committed, NO file written.
          - a member named at version 0 is on disk here, is recorded or is not
            tracked → ``CasVersionConflict`` too, whose ``reason`` and message
            say which and what to do; NOTHING committed, NO file written.
          - a peer commits a member in the capture→commit window →
            :class:`~ccs.core.exceptions.StaleView` (HELD; recover via
            :meth:`reacquire` + re-decide + retry); NOTHING committed, NO file written.
          - the commit is answered as unconfirmed, with the coordinator's
            failure envelope, or with no outcome this client can classify →
            :class:`~ccs.core.exceptions.CommitUnconfirmed` in both ``on_error``
            modes; whether the batch committed is unknown, NO file written —
            re-read, and retry only if the publish is absent.
          - the commit gets no usable answer, or an HTTP 5xx, which says
            nothing of whether it ran → under ``"strict"``,
            :class:`~ccs.core.exceptions.CoordinatorUnreachable` when the
            request never left (nothing committed), else ``CommitUnconfirmed``;
            under ``"degrade"``, ``CommitUnconfirmed``. NO file written.
          - a coordinator without snapshot sessions (the Node coordinator)
            answers a multi-member publish's session request 404 ->
            :class:`~ccs.core.exceptions.CoherenceError` naming the route, in
            both ``on_error`` modes, and the volume is not counted degraded;
            NOTHING committed, NO file written, and a retry gets the same.
          - the release the publish first sends for a grant an earlier
            :meth:`write` left held (see :meth:`_remint`) fails → under
            ``"strict"`` the publish raises before its commit,
            :class:`~ccs.core.exceptions.CoordinatorFailed` for the
            coordinator's failure envelope (#401) or an HTTP 5xx (#433);
            NOTHING committed, NO file written. Under ``"degrade"`` it warns
            and goes on.
          - a member that grant still holds is refused as another holder's,
            in either mode (a release answered with the grant still held goes
            on in strict too) → ``CoordinatorFailed`` naming this volume's own
            grant (#434); NOTHING committed, NO file written.

        **Atomicity boundary (read this).** The all-or-nothing guarantee is at the
        COORDINATOR commit: either every member's version advances as one unit or
        none does — a torn *commit* is never reachable (``NoPartialPublish``). Disk
        materialization happens AFTER that commit and is *best-effort*: every
        member is first staged to a durable tmp, then renamed into place, so a disk
        fault (ENOSPC, EACCES) fails BEFORE any rename with disk uniformly old, and
        a rename failing partway raises
        :class:`~ccs.core.exceptions.PublishMaterializationError` naming exactly
        which members landed. This shrinks — but a process crash between two
        renames cannot fully eliminate — the multi-file disk window (no POSIX
        multi-file atomic rename exists). On a ``PublishMaterializationError`` the
        coordinator is ahead of disk; recover by re-materializing each
        ``not_landed`` member with :meth:`write` of the bytes this publish
        committed for it (until then :meth:`read_with_version` refuses that
        member, since its disk bytes are not the content at the current
        version). Never retry the publish — it would version-mismatch.

        **Foreign-edit boundary (read this too).** The staleness this API
        detects is VERSION drift at the coordinator — and only volume-mediated
        writes advance versions. An out-of-band disk edit (a human in an
        editor, a formatter, a script writing the file directly) advances
        nothing, so a MULTI-member publish cannot see it: the session path
        never re-reads disk between the caller's read and materialization, the
        batch commits, and the foreign bytes are silently overwritten. The
        SB-23 content-CAS (``on_stale_write``) does NOT run on this path —
        the caller's own read seeds the foreign-edit baseline, but no
        publish step consults it. This is a deliberate, regression-pinned
        boundary (see test_atomic_publish.py's foreign-edit-boundary section),
        not a gap in the version check. Contrast: plain :meth:`write` denies
        the same edit with ``StaleView``, and a SINGLE-member publish takes the
        standalone CAS path, whose hash-checked comparand read fails closed
        (``ViewWedged``) on a managed path. Publish only write-sets whose every
        contending writer routes through a volume; for a file that humans or
        out-of-band tools also edit, use :meth:`write` — its foreign-edit
        guard covers exactly that case.

        **Sizing.** A single-member publish takes the standalone CAS path
        (:meth:`write_cas_at`'s primitive). A multi-member publish opens a
        consistent snapshot session over the write-set so the comparands are
        pinned at ONE linearization point (fractured-read-safe — no member is read
        across a peer commit), then commits them atomically. The session path adds
        a session-open round-trip, so its capture→commit window is WIDER than a
        single CAS's — a lost race there is HELD (``StaleView``), never a silent
        torn commit. A multi-member set requires UTF-8 text content (the session
        commit wire is text); a single-member publish accepts arbitrary bytes.
        One member named at version 0 that is not on disk goes the way of a
        larger set, here and below: the coordinator has to say that it is new.

        **Single-host, cooperative** (like the rest of the volume): recovery from
        a HELD publish is ``reacquire`` + re-read + retry; the caller must write
        from freshly re-read bytes, never a buffer computed before the hold.

        **Handing members on afterwards.** A multi-member publish commits
        through its snapshot session, so the members end up held by that
        session's commit rather than by an incarnation of this volume, and no
        :meth:`transfer` can present that. A transfer of a member right after
        the publish is refused ``handoff_not_held``: read the member first,
        then hand it on. A single-member publish's comparand read registers
        its incarnation, so its member can be handed on directly.
        """
        entries = self._normalize_publish_writes(writes)
        with self._single_op_guard():
            if len(entries) == 1 and not self._makes_a_file(entries[0]):
                return self._publish_one(entries[0])
            return self._atomic_publish_session_impl(entries)

    def _publish_one(self, entry: tuple[Path, str, int, bytes]) -> dict[str, int]:
        """Publish a file that is on disk by a single compare-and-swap. At
        version 0 it lands only if the coordinator does not track it, which is
        what a read of such a file answers. One it knows was expected to be new."""
        _abs, rel, expected_version, disk_bytes = entry
        try:
            self._write_cas_at_impl(rel, expected_version, disk_bytes)
        except (CasVersionConflict, ViewWedged) as refused:
            if expected_version != 0 or refused.reason not in (VERSION_MISMATCH_REASON, VIEW_WEDGED_REASON):
                raise
            current = getattr(refused, "current_version", -1)
            raise CasVersionConflict(rel, 0, current, reason=NEW_FILE_ON_DISK_REASON) from refused
        # The single-shot CAS committed against expected_version, so the
        # member's new version is expected_version + 1.
        return {rel: expected_version + 1}

    def _normalize_publish_writes(
        self,
        writes: Sequence[tuple[str | os.PathLike[str], int, bytes | bytearray | str]],
    ) -> list[tuple[Path, str, int, bytes]]:
        """Validate + resolve the write-set to ``[(abs_path, rel, expected_version,
        disk_bytes), ...]``. Rejects an empty set, a bad content type, a
        DUPLICATE path — a duplicate would silently collapse a member out of an
        all-or-nothing batch — or a file inside another member, so each fails
        loud before any coordinator I/O."""
        if not writes:
            raise ValueError("atomic_publish requires a non-empty write-set")
        resolved: list[tuple[Path, str, int, bytes]] = []
        seen: set[str] = set()
        for path, expected_version, content in writes:
            if isinstance(content, str):
                disk_bytes = content.encode("utf-8")
            elif isinstance(content, (bytes, bytearray)):
                disk_bytes = bytes(content)
            else:
                raise TypeError(
                    f"atomic_publish content for {path!r} must be bytes or str, "
                    f"got {type(content).__name__}"
                )
            abs_path, rel = self._to_relative(path)
            key = self._key_of(rel)
            if key in seen:
                raise ValueError(f"atomic_publish write-set has a duplicate path: {rel}")
            seen.add(key)
            resolved.append((abs_path, rel, int(expected_version), disk_bytes))
        for key in seen:
            if any(str(folder) in seen for folder in PurePosixPath(key).parents):
                raise ValueError(f"atomic_publish cannot make {key}: the write-set makes a file of a folder above it")
        return resolved

    @staticmethod
    def _makes_a_file(entry: tuple[Path, str, int, bytes]) -> bool:
        """Is this member named at version 0, with no file at its path? A place
        that cannot be looked at raises: it is not known to be free."""
        abs_path, _rel, expected_version, _bytes = entry
        if expected_version != 0:
            return False
        try:
            abs_path.lstat()
        except FileNotFoundError:
            return True
        return False

    def _refuse_new_files_on_disk(self, entries: list[tuple[Path, str, int, bytes]]) -> None:
        """Refuse a batch that expects a file to be new which is on disk here,
        before anything is sent. The coordinator may not know of the file: its
        store may have been put back from before it was made."""
        for entry in entries:
            _abs, rel, expected_version, _b = entry
            if expected_version == 0 and not self._makes_a_file(entry):
                raise CasVersionConflict(rel, 0, -1, reason=NEW_FILE_ON_DISK_REASON)

    @staticmethod
    def _refuse_stale_or_not_new(entries: list[tuple[Path, str, int, bytes]], begin: dict) -> None:
        """Hold the whole batch to what the session it opened found: every member
        still at the version the caller names, and every file expected to be new
        said to be new. Nothing is committed, no file is written."""
        cut = begin.get("cut") or {}
        said = begin.get(NEW_FILES_KEY)
        for _abs, rel, expected_version, _b in entries:
            pinned = cut.get(rel)
            current = pinned if isinstance(pinned, int) else -1
            if expected_version != 0:
                if pinned != expected_version:
                    raise CasVersionConflict(rel, expected_version, current)
                continue
            state = said.get(rel) if isinstance(said, dict) else None
            if state != FILE_IS_NEW:
                reason = _NOT_NEW_REASONS.get(state) if isinstance(state, str) else None
                raise CasVersionConflict(rel, 0, current, reason=reason or NEW_FILE_UNCHECKED_REASON)

    def _batch_epoch(self, entries: list[tuple[Path, str, int, bytes]], begin: dict) -> str | None:
        """The coordinator epoch a batch names: the lowest of its members'. A
        member that was read brings its read's, and never the session's, which
        is newer than the read. A file expected to be new was never read, and
        what is known of it is what the session found, so it brings that one."""
        opened = answered_epoch(begin) if self._names_epochs else None
        return lowest_epoch(
            opened if expected == 0 else self._epochs.for_version(self._key_of(rel), expected)
            for _abs, rel, expected, _b in entries
        )

    def _atomic_publish_session_impl(
        self, entries: list[tuple[Path, str, int, bytes]]
    ) -> dict[str, int]:
        """Multi-member publish via a consistent snapshot session (size > 1).

        Re-mint (split-comparand-safe), pin the write-set at ONE point via
        ``/session/begin``, verify each pinned version still equals the caller's
        ``expected_version`` (else the view was stale before the publish →
        ``CasVersionConflict``, nothing committed), then ``/session/commit_all``
        atomically. On a confirmed WIN write EVERY file (no same-bytes skip, so
        disk can't diverge from the coordinator's recorded hash); on a HELD
        conflict (a peer raced the window) write NONE and raise ``StaleView``;
        on an answer that does not confirm the commit — unconfirmed, or with
        no reason this client can classify — write NONE and raise
        ``CommitUnconfirmed`` in both ``on_error`` modes.
        """
        self._ensure_attached()
        if self._endpoint is None:
            raise CoherenceError(
                "cannot atomic_publish: coordinator endpoint unavailable (fail-closed)"
            )
        # Decode to the text wire BEFORE any side effect, so a non-UTF-8 member
        # fails with zero coordinator I/O rather than mid-session.
        try:
            wire = [
                {
                    "path": rel,
                    "content": disk_bytes.decode("utf-8"),
                    **({MUST_BE_NEW_FIELD: True} if expected == 0 else {}),
                }
                for _abs, rel, expected, disk_bytes in entries
            ]
        except UnicodeDecodeError as exc:
            raise ValueError(
                "atomic_publish of several files, or of a new one, requires UTF-8 text content "
                "(the snapshot-session commit wire is text); a non-UTF-8 member "
                f"cannot be batch-published ({exc})."
            ) from None

        self._refuse_new_files_on_disk(entries)
        new_files = [rel for _abs, rel, expected, _b in entries if expected == 0]
        # Re-mint first: pin the cut under a fresh, non-INVALID identity — never
        # reacquire()-then-trust (KTD-LU split-comparand hole).
        self._remint()
        begin = self._post(
            "/session/begin",
            {
                "session_id": self._session_id,
                "read_set": [rel for _a, rel, _e, _b in entries],
                **({MUST_BE_NEW_FIELD: new_files} if new_files else {}),
            },
        )
        if begin is None:
            raise CommitUnconfirmed(
                "atomic_publish could not open a snapshot session (coordinator "
                "transport failed); nothing was published. retry."
            )
        if begin.get("degraded"):
            self._fail_closed_or_degrade(
                "coordinator watchdog timeout opening the publish session"
            )
            # Degrade mode has warned. This answer names no session and no
            # version, so nothing in it says that a member moved or is not new.
            raise CommitUnconfirmed(
                "atomic_publish could not open a snapshot session (the coordinator "
                "did not answer in time); nothing was published. retry."
            )
        if not begin.get("ok"):
            raise CoherenceError(
                f"atomic_publish could not pin the write-set: {self._deny_reason(begin)}"
            )
        # Fractured-read-safe staleness gate: a member whose pinned version is not
        # the caller's was moved by a peer before the session opened, so the
        # caller's view is stale and the WHOLE publish is held.
        self._refuse_stale_or_not_new(entries, begin)
        epoch = self._batch_epoch(entries, begin)
        try:
            commit = self._post(
                "/session/commit_all",
                {
                    "session_id": self._session_id,
                    "session_token": begin.get("session_token"),
                    "writes": wire,
                    **epoch_field(epoch),
                },
            )
        except _CommitNotAnswered as no_answer:
            if no_answer.never_sent:
                raise CoordinatorUnreachable(
                    _publish_not_recorded_message(no_answer.detail)
                ) from no_answer.__cause__
            raise CommitUnconfirmed(
                _publish_unanswered_message(no_answer.status)
            ) from no_answer.__cause__
        if commit is None:
            # Degrade mode only: the failure already warned.
            raise CommitUnconfirmed(_publish_unanswered_message())
        # An unconfirmed commit — the watchdog's degrade envelope, or a non-win
        # carrying its reason — raises in BOTH on_error modes, as on the
        # single-commit paths: degrade mode must not soften it into the HELD
        # conflict below, which would say nothing was published of a batch
        # that may have landed.
        if commit.get("degraded"):
            raise CommitUnconfirmed(_PUBLISH_UNCONFIRMED_MESSAGE)
        if commit.get("ok") is True:
            versions = commit.get("versions")
            return self._materialize_publish(entries, versions if isinstance(versions, dict) else {}, epoch)
        reason = commit.get("reason")
        if reason == COMMIT_UNCONFIRMED_REASON:
            raise CommitUnconfirmed(_PUBLISH_UNCONFIRMED_MESSAGE)
        # Non-WIN with no string reason: the coordinator's own non-win answers
        # always carry one, so this is what a proxy or gateway could send, and
        # it says nothing about whether the batch landed — the unknown, as on
        # the single-commit paths; never the HELD conflict (a definite "nothing
        # committed"), and never a TypeError from the substring test below.
        if not isinstance(reason, str):
            raise CommitUnconfirmed(_PUBLISH_UNCLASSIFIABLE_MESSAGE)
        # The coordinator's failure envelope (#259): the batch's work raised,
        # and it can raise after the batch was recorded, so this is the unknown
        # too. Matched before the corruption test and the HELD conflict below,
        # which would say nothing was published of a batch that may have landed.
        if _is_failure_envelope(commit):
            raise CommitUnconfirmed(_publish_failed_message(reason))
        # The giver of a live handoff (#185): a member of this batch is a path
        # this session handed off. The same typed terminal as the single-path
        # writes, never the HELD conflict below, whose recovery (reacquire and
        # rebuild) cannot clear the fence and would loop. Nothing was committed.
        if reason == GIVER_FENCED_REASON:
            fenced = commit.get("path")
            raise self._giver_fenced(
                commit, fenced if isinstance(fenced, str) else entries[0][1]
            )
        # Non-WIN. A retry-eligible batch conflict (peer raced the window) is a
        # StaleView; a NON-retryable corruption reason must not masquerade as one
        # (mirror the size-1 CAS path, which raises CoherenceError on corruption).
        # Corruption is unreachable via the pinned cut (which guarantees
        # expected <= current), so this is defense-in-depth against a future
        # comparand source, not a currently-reachable branch.
        if "corruption" in reason:
            raise CoherenceError(
                f"atomic_publish rejected (non-retryable): {reason}"
            )
        self._raise_if_a_batch_epoch_is_unissuable(commit, entries)
        self._raise_if_a_member_refused_by_own_grant(commit)
        # A batch conflict or a session-lifecycle rejection: recover via a fresh
        # read/session, which a StaleView (reacquire + re-decide) drives. Nothing
        # was committed and NO file is written.
        raise self._publish_hold(commit, entries)

    @staticmethod
    def _raise_if_a_batch_epoch_is_unissuable(
        commit: dict, entries: list[tuple[Path, str, int, bytes]]
    ) -> None:
        """Raise :class:`~ccs.core.exceptions.CasUnissuable` for a batch refused
        over a coordinator epoch the store has no record of giving out, whether
        the answer says so of the batch or of a member. No fresh read clears it
        for the same request, so it is never the HELD conflict."""
        if commit.get("reason") == CAS_UNISSUABLE_REASON:
            raise CasUnissuable(tuple(rel for _abs, rel, _e, _b in entries), EPOCH_TOKEN_FIELD)
        per_artifact = commit.get("per_artifact")
        for rel, detail in per_artifact.items() if isinstance(per_artifact, dict) else ():
            if isinstance(detail, dict) and detail.get("reason") == CAS_UNISSUABLE_REASON:
                raise CasUnissuable(rel, EPOCH_TOKEN_FIELD)

    def _materialize_publish(
        self, entries: list[tuple[Path, str, int, bytes]], versions: dict, epoch: str | None
    ) -> dict[str, int]:
        """Materialize a coordinator-WON batch to disk, one that named the
        coordinator ``epoch``, with the smallest torn
        window: stage EVERY member's bytes to a durable tmp FIRST, then
        ``os.replace`` them all in a tight loop. Staging every tmp before any
        replace means a staging failure (e.g. ENOSPC) leaves disk UNIFORMLY OLD —
        the coordinator is ahead of disk but not torn. A replace failing partway
        tears the set (an earlier member's rename landed, a later one didn't);
        either failure raises a typed :class:`PublishMaterializationError` naming
        exactly which members landed vs not, so the caller can reconcile — never a
        bare ``OSError`` implying nothing published. This shrinks, but does not
        eliminate, the multi-file window: a process crash between two renames can
        still tear (no POSIX multi-file atomic rename exists); the coordinator
        commit is the atomic boundary, disk is best-effort materialization."""
        rels = [rel for _a, rel, _e, _b in entries]
        # ---- Stage every tmp first. A failure here means NO member is replaced. ----
        staged: list[tuple[Path, Path, str, int, bytes]] = []
        try:
            for abs_path, rel, expected_version, disk_bytes in entries:
                tmp = self._stage_tmp(abs_path, disk_bytes)
                staged.append((tmp, abs_path, rel, expected_version, disk_bytes))
        except (OSError, WorkspacePathRefused) as exc:
            for tmp, *_ in staged:
                self._discard_tmp(tmp)
            raise PublishMaterializationError(
                landed=(), not_landed=tuple(rels), cause=exc
            ) from exc
        # ---- Commit every staged tmp (tight rename loop, near-atomic per file). ----
        written: dict[str, int] = {}
        landed: list[str] = []
        for index, (tmp, abs_path, rel, expected_version, disk_bytes) in enumerate(staged):
            try:
                self._replace_tmp(tmp, abs_path)
            except (OSError, WorkspacePathRefused) as exc:
                not_landed = [r for (_t, _a, r, _e, _b) in staged[index:]]
                for (_t, _a, _r, _e, _b) in staged[index + 1:]:
                    self._discard_tmp(_t)
                raise PublishMaterializationError(
                    landed=tuple(landed), not_landed=tuple(not_landed), cause=exc
                ) from exc
            resolved_version = versions.get(rel)
            written[rel] = (
                resolved_version
                if isinstance(resolved_version, int)
                # A new file was registered at version 1 before it was committed.
                else max(expected_version, 1) + 1
            )
            self._record_own_commit(rel, self._sha256_bytes(disk_bytes), written[rel], epoch)
            landed.append(rel)
        return written

    def _publish_hold(
        self, commit: dict, entries: list[tuple[Path, str, int, bytes]]
    ) -> StaleView:
        """Build the ``StaleView`` for a HELD ``session/commit_all`` — carrying the
        first conflicting member's captured-vs-current drift (like ``gate()``) so a
        generic ``except StaleView`` reads ``expected_version`` / ``current_version``
        uniformly. Nothing is mutated on this path."""
        per_artifact = commit.get("per_artifact")
        if not isinstance(per_artifact, dict) or not per_artifact:
            return self._whole_batch_hold(self._member_reason(commit))
        rel, detail = next(iter(per_artifact.items()))
        expected_by_rel = {rel: ev for _a, rel, ev, _b in entries}
        # The per-member refusal reason: same distinction the single-artifact
        # CAS carries. The HOLD's own ``reason`` stays the batch-level
        # constant, so this rides alongside it.
        member_reason = self._member_reason(detail)
        text = _PUBLISH_HELD_REASON
        if member_reason in EPOCH_REFUSAL_REASONS:
            text = _PUBLISH_EPOCH_HELD_REASON
        elif expected_by_rel.get(rel) == 0:
            text = _PUBLISH_NOT_NEW_HELD_REASON
        held = StaleView(text)
        held.expected_version = expected_by_rel.get(rel)
        held.member_reason = member_reason
        if isinstance(detail, dict):
            current = detail.get("current_version")
            held.current_version = current if isinstance(current, int) else None
        return held

    @staticmethod
    def _whole_batch_hold(reason: str | None) -> StaleView:
        """The hold of a batch refused without a word on any member. Over the
        coordinator epoch, that is a refusal of the number the batch names, so
        it says what one that names a member says."""
        if reason not in EPOCH_REFUSAL_REASONS:
            return StaleView(_PUBLISH_HELD_REASON)
        held = StaleView(_PUBLISH_EPOCH_HELD_REASON)
        held.member_reason = reason
        return held

    def _member_reason(self, detail: object) -> str | None:
        """The reason one member's refusal gives, or ``None`` for one this
        client does not know.

        Allowlisted against the SAME set the single-artifact path matches on,
        not merely type-checked. The detail is coordinator-supplied JSON, and
        this string is destined for prose a model reads; an isinstance check
        alone would let an unrecognized reason through to whatever first
        renders it. isinstance BEFORE the membership test: ``in`` against a
        frozenset raises TypeError on an unhashable value."""
        reason = detail.get("reason") if isinstance(detail, dict) else None
        return reason if isinstance(reason, str) and reason in self._CAS_RETRY_REASONS else None

    # --- targeted grant handoff (#185) --------------------------------------

    def transfer(
        self,
        paths: str | os.PathLike[str] | Sequence[str | os.PathLike[str]],
        *,
        successor: str,
    ) -> HandoffTransferResult:
        """Hand this volume's claim on ``paths`` to the session ``successor``.

        ``successor`` is the successor's session-level agent id: the id the
        coordinator derives from its session id alone (for a volume,
        ``session_to_agent_id(volume.session_id)``). For each path the
        coordinator gives up the claim this volume holds there -- a write grant,
        or a standing read -- and records the handoff; this session's writes to
        the path are then refused (:class:`~ccs.core.exceptions.GiverFenced`)
        until the successor writes it or declines, or this volume withdraws.
        A transfer reserves nothing: other sessions keep reading and writing.

        Returns one :class:`HandoffGrantResult` per path, in order; a refused
        grant is a typed result, not a raise. Raises
        :class:`~ccs.core.exceptions.CommitUnconfirmed` when the answer does not
        settle the outcome (no answer, such as a dropped connection, a timeout
        or an HTTP 5xx, in either ``on_error`` mode; the coordinator's
        unconfirmed answer; or one this client cannot read): the transfer may
        have landed, so look at the path's record (:meth:`coordinator_status`,
        or :meth:`read_handoff` after an admitted read) before sending it again.
        A re-send answers a live record's status and moves nothing, but once
        the successor has written the path a re-send from a volume that holds
        it again is a new handoff.
        A request the coordinator refused outright (HTTP 4xx) raises
        :class:`~ccs.core.exceptions.CoherenceError` under ``on_error="strict"``;
        under ``"degrade"`` it warns and raises ``CommitUnconfirmed``, since
        degrade mode does not tell a refusal from a failure. The one exception
        is a 404, which a coordinator without handoffs (the Node coordinator)
        answers on every verb: it raises ``CoherenceError`` naming the route in
        both modes, because nothing ran.
        No path, or one path named twice (after normalising, so two spellings
        of one file count), is the caller's error:
        :class:`~ccs.core.exceptions.HandoffPathsInvalid`, a ``ValueError``,
        in both modes, as for :meth:`atomic_publish`, and nothing is sent.
        After a multi-file :meth:`atomic_publish`, read each member before
        handing it on: the publish leaves no claim this volume can present,
        so the transfer is refused ``handoff_not_held``.
        """
        targets = [paths] if isinstance(paths, (str, os.PathLike)) else list(paths)
        with self._single_op_guard():
            self._ensure_attached()
            rels = [self._to_relative(target)[1] for target in targets]
            if not rels:
                raise HandoffPathsInvalid("transfer requires at least one path")
            seen: set[str] = set()
            for rel in rels:
                key = self._key_of(rel)
                if key in seen:
                    raise HandoffPathsInvalid(f"transfer names a path more than once: {rel}")
                seen.add(key)
            self._require_attached_for("transfer", rels)
            resp = self._post(
                "/handoff/transfer",
                {
                    "session_id": self._session_id,
                    "successor": successor,
                    "grants": [
                        {"path": rel, "agent_id": self._claim_incarnation(rel)} for rel in rels
                    ],
                },
                outcome_unknown_on_failure=True,
            )
            result = self._transfer_result(resp, rels)
            for grant in result.grants:
                if grant.transferred:
                    self._forget_claim(grant.path)
            return result

    def accept(self, path: str | os.PathLike[str]) -> HandoffVerbResult:
        """Accept, as its successor, the live handoff of ``path`` without
        writing it: a pending handoff becomes completed. The giver stays fenced
        until a write moves the version. Refusals are typed results; see
        :class:`HandoffVerbResult`. Raises like :meth:`transfer` when the
        outcome is not settled."""
        return self._settle_handoff("accept", path)

    def decline(self, path: str | os.PathLike[str]) -> HandoffVerbResult:
        """Decline, as its successor, the live handoff of ``path``: the handoff
        ends and its giver's fence lifts. Refusals are typed results; raises
        like :meth:`transfer` when the outcome is not settled."""
        return self._settle_handoff("decline", path)

    def withdraw(self, path: str | os.PathLike[str]) -> HandoffVerbResult:
        """Withdraw, as its giver, the live handoff of ``path``: the handoff ends
        and this session's fence on the path lifts. Take it only on the user's or
        host's instruction; it is never the recovery for a
        :class:`~ccs.core.exceptions.GiverFenced` refusal. Refusals are typed
        results; raises like :meth:`transfer` when the outcome is not settled."""
        return self._settle_handoff("withdraw", path)

    def read_handoff(self, path: str | os.PathLike[str]) -> dict | None:
        """The ``handoff`` key the answer to this volume's latest read of
        ``path`` carried: the path's transfer record projected for this
        session (``role`` -- ``giver``, ``successor`` or ``bystander`` -- the
        two parties' session-level agent ids, ``version_at_transfer``,
        ``hold_shape``, ``status``, ``live``, and ``counterparty`` on an
        overtaken record), as the coordinator sent it.

        ``None`` when the path was never read, or that answer carried no key:
        the path has no record, the read was strict-denied, failed or went
        unanswered, or the coordinator could not read the record after the
        read landed (the key is best-effort), so ``None`` never proves the path
        has no record. Every read call sets it, :meth:`read` and
        :meth:`read_with_version` alike; it is what the MCP read tool relays
        as the read's provenance. After a strict-denied read (see
        :attr:`last_read_denied`) ``None`` says nothing about the record: a
        strict deny's bytes never carry the key."""
        self._require_open()
        _abs_path, rel = self._to_relative(path)
        handoff = self._read_handoffs.get(self._key_of(rel))
        return dict(handoff) if handoff is not None else None

    @property
    def last_read_denied(self) -> bool:
        """Whether the coordinator refused this volume's most recent read, by
        any read method (:meth:`read`, :meth:`read_with_version`,
        :meth:`read_with_version_generation`, the read :meth:`reacquire`
        takes, and a compare-and-swap's comparand read), with a strict-mode
        deny. ``False`` after an admitted read, and after one whose request
        failed or went unanswered. A read refused before it sends anything (a
        missing file, a path outside the root) leaves the flag as it was.

        A handoff's giver meets one on its own re-read of a path it handed
        off: the transfer left its claim INVALID at an unmoved version. The
        deny carries no ``handoff`` key, so a reader that must tell "no
        record" from "not told" asks ``/status`` after one, as the MCP read
        tool does."""
        return self._last_read_denied

    @property
    def last_read_registration(self) -> str | None:
        """The registration of the row the most recent
        :meth:`read_with_version_generation` read its version from, when that
        call passed ``want_registration=True`` and the coordinator reported
        one. ``None`` otherwise: a call that did not ask, an answer with no
        registration (only the Python coordinator reports one) or a ``null``
        one (it records no content for the file), and a read that raised. When
        the bytes read were not the content recorded for that version, a new
        registration that names no row, whatever the coordinator reported, so
        no basis that carries it is current. A caller that names the read in an
        effect basis passes it as the member's ``registration``."""
        return self._last_read_registration

    def _note_read_handoff(self, rel: str, resp: object) -> None:
        """Keep the ``handoff`` key a pre-read answer carried for
        :meth:`read_handoff`. The caller dropped the path's earlier one
        before sending, so an answer without a key leaves none."""
        handoff = resp.get("handoff") if isinstance(resp, dict) else None
        if isinstance(handoff, dict):
            self._read_handoffs[self._key_of(rel)] = handoff

    def _note_read_bytes(self, rel: str, resp: object, *, observe: bool) -> None:
        """Remember whether the coordinator said the bytes just read are its
        content at the version it answered, for :meth:`effect_begin`."""
        if not isinstance(resp, dict):
            return
        differs = self._pre_read_hash_differs(resp)
        self._unconfirmed_reads.note(
            self._key_of(rel), self._pre_read_version(resp), differs=differs, confirmed=observe and not differs
        )

    def _settle_handoff(
        self, verb: Literal["accept", "decline", "withdraw"], path: str | os.PathLike[str]
    ) -> HandoffVerbResult:
        with self._single_op_guard():
            self._ensure_attached()
            _abs_path, rel = self._to_relative(path)
            self._require_attached_for(verb, [rel])
            resp = self._require_answer(
                verb,
                [rel],
                self._post(
                    f"/handoff/{verb}",
                    {"session_id": self._session_id, "path": rel},
                    outcome_unknown_on_failure=True,
                ),
            )
            ok, reason = resp.get("ok"), resp.get("reason")
            if ok is not True and not (
                ok is False and isinstance(reason, str) and reason in _HANDOFF_VERB_REFUSALS
            ):
                raise CommitUnconfirmed(
                    _handoff_unsettled(verb, [rel], "no outcome this client can classify")
                )
            return HandoffVerbResult(
                path=rel,
                ok=ok,
                reason=None if ok else reason,
                status=_wire_str(resp, "status"),
                counterparty=_wire_str(resp, "counterparty"),
            )

    def _require_answer(self, verb: str, rels: Sequence[str], resp: object) -> dict:
        """``resp``, once it is an answer that can settle ``verb``'s outcome;
        raise ``CommitUnconfirmed`` when it cannot: no answer (the request
        failed), a body that is not a JSON object, or the coordinator's own
        unconfirmed answer. Whether the answer then names an outcome this
        client can classify is each verb's own check."""
        if resp is None:
            raise CommitUnconfirmed(_handoff_unsettled(verb, rels, "the request failed"))
        if not isinstance(resp, dict):
            raise CommitUnconfirmed(
                _handoff_unsettled(verb, rels, "no outcome this client can classify")
            )
        if resp.get("degraded"):
            raise CommitUnconfirmed(_handoff_unsettled(verb, rels, self._relayed_reason(resp)))
        return resp

    def _require_attached_for(self, verb: str, rels: Sequence[str]) -> None:
        """A handoff verb needs the coordinator: with none attached (a
        degrade-mode volume that never attached) it fails closed in both
        ``on_error`` modes rather than answering anything."""
        if self._endpoint is None:
            raise CoherenceError(
                f"cannot {verb} {', '.join(rels)}: coordinator endpoint unavailable "
                "(fail-closed)"
            )

    def _claim_incarnation(self, rel: str) -> str:
        """The incarnation this volume presents as the holder of its claim on
        ``rel``: the one whose write() took a grant on it -- the current
        incarnation's first, else the latest to record it, since each later
        acquire took the grant from the earlier ones -- else the one whose read
        registered the standing view, else, for a path neither written nor
        read, the current one. A presented incarnation that holds nothing is
        refused as not held, which changes nothing."""
        writers = self._writer_incarnations(rel)
        if writers:
            return writers[0]
        return self._read_incarnations.get(self._key_of(rel), self._incarnation)

    def _forget_claim(self, rel: str) -> None:
        """Drop ``rel`` from what this volume records holding, once a transfer
        handed its claim on: the coordinator moved that claim to INVALID. An
        incarnation stays in the write record while it records another path,
        which a re-mint must still release."""
        key = self._key_of(rel)
        self._read_incarnations.pop(key, None)
        for incarnation in list(self._grant_incarnations):
            written = self._grant_incarnations[incarnation]
            written.discard(key)
            if not written:
                del self._grant_incarnations[incarnation]

    def _transfer_result(
        self, resp: dict | None, rels: Sequence[str]
    ) -> HandoffTransferResult:
        """Read a transfer's answer into typed results, or raise
        ``CommitUnconfirmed`` when it does not settle the outcome: no answer,
        the coordinator's unconfirmed answer, or a grant list that is not one
        readable entry per path, in order."""
        resp = self._require_answer("transfer", rels, resp)
        unreadable = CommitUnconfirmed(
            _handoff_unsettled("transfer", rels, "no outcome this client can classify")
        )
        entries = resp.get("grants")
        if not isinstance(entries, list) or len(entries) != len(rels):
            raise unreadable
        grants: list[HandoffGrantResult] = []
        for rel, entry in zip(rels, entries):
            if not (
                isinstance(entry, dict)
                and entry.get("path") == rel
                and isinstance(entry.get("transferred"), bool)
            ):
                raise unreadable
            grants.append(
                HandoffGrantResult(
                    path=rel,
                    transferred=entry["transferred"],
                    reason=_wire_str(entry, "reason"),
                    giver=_wire_str(entry, "giver"),
                    successor=_wire_str(entry, "successor"),
                    version_at_transfer=_wire_int(entry, "version_at_transfer"),
                    hold_shape=_wire_str(entry, "hold_shape"),
                    status=_wire_str(entry, "status"),
                    detail=_wire_str(entry, "detail"),
                )
            )
        return HandoffTransferResult(grants=tuple(grants))

    @staticmethod
    def _win_outcome(resp: dict) -> HandoffWinOutcome | None:
        """What a compare-and-swap win's answer says it did to a live handoff
        of the path, from the ``outcome`` its ``handoff`` key carries; ``None``
        when the win labelled none (no record, a record that was not live, or
        a key this client cannot read)."""
        handoff = resp.get("handoff")
        if not isinstance(handoff, dict):
            return None
        outcome = _wire_str(handoff, "outcome")
        giver, successor = _wire_str(handoff, "giver"), _wire_str(handoff, "successor")
        version = _wire_int(handoff, "version_at_transfer")
        if outcome is None or giver is None or successor is None or version is None:
            return None
        return HandoffWinOutcome(
            outcome=outcome,
            giver=giver,
            successor=successor,
            version_at_transfer=version,
            counterparty=_wire_str(handoff, "counterparty"),
        )

    @staticmethod
    def _giver_fenced(resp: dict, rel: str) -> GiverFenced:
        """The giver terminal for a write the coordinator refused as
        ``handed_off`` (#185): the successor and the version at transfer as the
        answer carries them. Raised from the pre-edit check and the
        compare-and-swap ladder, and never retried."""
        return GiverFenced(rel, resp.get("successor"), resp.get("version_at_transfer"))

    @staticmethod
    def _read_registered(resp: object) -> bool:
        """Did this pre-read answer register the view for the incarnation it
        named? An admitted read does, fresh or stale (a stale read re-grants
        SHARED); a strict deny, the failure envelope, a degraded or missing
        answer does not."""
        if not isinstance(resp, dict) or resp.get("degraded") or resp.get("ok") is False:
            return False
        hook_output = resp.get("hookSpecificOutput")
        if isinstance(hook_output, dict) and hook_output.get("permissionDecision") == "deny":
            return False
        return resp.get("status") in ("fresh", "stale")

    @classmethod
    def _epoch_stands(cls, resp: object) -> bool:
        """Is the number this pre-read was answered with, or its absence, that
        of the bytes the caller now holds? An admitted read's is. A strict
        deny's is only where it says that the bytes are the content of the
        version it names. Bytes it says differ, or says nothing of, may be from
        before that version, and a commit at it would land over what they lack."""
        if cls._read_registered(resp):
            return True
        summary = resp.get("summary") if isinstance(resp, dict) else None
        same = isinstance(summary, dict) and summary.get("hash_differs") is False
        return same and answered_epoch(resp) is not None

    @staticmethod
    def _relayed_reason(resp: dict) -> str:
        reason = resp.get("reason")
        return reason if isinstance(reason, str) and reason else "unconfirmed, no reason given"

    # --- coordinator I/O helpers --------------------------------------------

    def _to_relative(self, path: str | os.PathLike[str]) -> tuple[Path, str]:
        """Resolve ``path`` to ``(absolute, workspace-relative-posix)``. Raises
        ``CoherenceError`` if it escapes the workspace root, and
        :class:`~ccs.core.exceptions.WorkspacePathRefused` if it resolves into
        the coordinator's state directory (``.coherence``, in any letter case):
        the volume never reads or writes a path there that a caller names."""
        abs_path = Path(path)
        if not abs_path.is_absolute():
            abs_path = self._root / abs_path
        abs_path = abs_path.resolve()
        try:
            rel = abs_path.relative_to(self._root).as_posix()
        except ValueError as exc:
            raise CoherenceError(
                f"path is outside the CoherentVolume root {self._root}: {abs_path}"
            ) from exc
        if is_state_name(rel):
            raise WorkspacePathRefused(WORKSPACE_STATE_KIND)
        return abs_path, rel

    def _rel_of(self, abs_path: Path) -> str:
        """The name :meth:`_to_relative` gave ``abs_path``, resolving nothing
        again: the disk helpers open that name from the root without following
        a link, so a link put on the path since the resolve is refused."""
        return abs_path.relative_to(self._root).as_posix()

    def _key_of(self, rel: str) -> str:
        """The key this volume records ``rel`` under: the one the attached
        coordinator looks the file up by, so every spelling it treats as this
        file reaches the same record, and no other file's."""
        return index_key_of(rel, self._fold_profile)

    def _matches_managed(self, rel: str) -> bool:
        """Whether ``rel``, a path :meth:`_to_relative` resolved, is managed.
        It crosses no link, so the disk's spelling of it is the same file."""
        if not self._managed:
            return False
        return self._matches_globs(rel, self._disk_spelling_of(rel))

    def _matches_globs(self, name: str, disk_spelling: str | None) -> bool:
        """Whether ``name`` matches ``managed`` by the coordinator's own readings
        of a file name under the attached profile: ``DATA/x.md`` is under
        ``data/**`` on a disk that folds case, as the coordinator holds it
        strict there."""
        context = PolicyMatchContext(self._fold_profile, "file", disk_spelling)
        return self._managed_policy.is_strict_mode(name, context)

    def _disk_spelling_of(self, rel: str) -> str | None:
        """The disk's own spelling of ``rel``, relative to the root, which only
        a folding profile reads, so the resolver is skipped otherwise. One it
        cannot find leaves the other readings, as on the coordinator: the
        shim's managed check must never raise."""
        if self._fold_profile == "none":
            return None
        try:
            return os.path.relpath(native_spelling(self._root / rel), native_spelling(self._root))
        except (OSError, ValueError):
            return None

    def _refuse_link_out_of_managed(self, path: str | os.PathLike[str], rel: str) -> None:
        """Refuse mode: raise :class:`~ccs.core.exceptions.LinkOutOfManaged`
        when ``path`` reaches ``rel``, a file outside ``managed``, through a link
        whose name, as ``path`` writes through it, is managed. The refusal of a
        held file applies to managed files only, so such a write would take
        ``rel`` from its holder under a name that promised otherwise."""
        if self._matches_managed(rel):
            return
        for link, written in self._links_on(path):
            # A name through a link has no disk spelling: the disk's is the target's.
            if self._matches_globs(written, None):
                raise LinkOutOfManaged(os.fspath(path), link, rel)

    def _links_on(self, path: str | os.PathLike[str]) -> Iterator[tuple[str, str]]:
        """Each link on ``path`` inside the root, from the root down: where it
        lies, relative to the root with the links above it followed, and the
        name ``path`` writes through it. A ``..`` step is never read as text
        before a link: each link's place comes from its resolved parent."""
        typed = Path(path)
        parts = (typed if typed.is_absolute() else self._root / typed).parts
        for depth in range(1, len(parts) + 1):
            entry = Path(*parts[:depth])
            if not entry.is_symlink():
                continue
            try:
                link = (entry.parent.resolve() / entry.name).relative_to(self._root).as_posix()
            except ValueError:
                continue  # above or outside the root: not under managed
            yield link, "/".join((link, *parts[depth:]))

    @staticmethod
    def _sha256_bytes(data: bytes) -> str:
        return hashlib.sha256(data).hexdigest()

    def _read_file_bytes(self, abs_path: Path) -> bytes:
        """Read a resolved workspace file from the root one directory at a time,
        following no link (see :mod:`ccs.adapters.claude_code.workspace_files`):
        a link that appeared on the path since it was resolved, or a directory
        that is the coordinator's state directory, raises
        :class:`~ccs.core.exceptions.WorkspacePathRefused`, and a FIFO or device
        raises an ``OSError`` without blocking. Never through
        ``builtins.open``, which the ``install()`` open()-shim patches."""
        return read_workspace_file(self._root, self._rel_of(abs_path))

    def _read_existing(self, abs_path: Path, rel: str) -> bytes:
        """The bytes of the regular file ``abs_path`` names, else
        ``FileNotFoundError`` naming ``rel``: missing, a directory, a FIFO or
        another non-file. The walk itself answers whether the file exists,
        never a stat by path, which would follow a link the walk refuses."""
        try:
            return self._read_file_bytes(abs_path)
        except (FileNotFoundError, NotADirectoryError, IsADirectoryError, NotRegularFile):
            raise FileNotFoundError(f"no such file in workspace: {rel}") from None

    def _disk_hash(self, abs_path: Path) -> str | None:
        """SHA-256 of the CURRENT on-disk bytes, or ``None`` if the file is
        absent/unreadable.

        The write no-op-skip uses this to confirm the file ALREADY holds the
        bytes being committed before skipping the ``os.replace``. A per-instance
        cached hash (``_last_committed_hash``) can be stale across a peer commit:
        on a tracked-but-non-strict glob the coordinator re-grants the write
        without a deny, so the cache still reads this instance's OWN last hash
        while disk holds the peer's bytes. The cache is therefore only a cheap
        fast-path gate; the on-disk hash is the authority for whether a write is
        truly a no-op. Reads via :meth:`_read_file_bytes`, so a refused path
        raises its refusal rather than reading as absent."""
        try:
            return self._sha256_bytes(self._read_file_bytes(abs_path))
        except OSError:
            return None

    def _check_foreign_edit(self, rel: str, disk_hash: str | None) -> None:
        """SB-23 content-CAS predicate. Given the CURRENT on-disk hash for ``rel``,
        raise :class:`StaleView` under ``on_stale_write="raise"`` if the disk diverged
        from the baseline this instance last observed (a foreign / out-of-band edit),
        so the caller :meth:`reacquire`s instead of clobbering the foreign bytes.
        ``on_stale_write="allow"`` is a no-op (proceed and clobber — pre-SB-23
        behavior). A missing baseline (never-read path) or an absent file
        (``disk_hash is None`` — a foreign delete) also no-ops.

        Gated on a **managed (strict) path** — ``rel`` matched against this volume's
        managed globs. The check is only sound there: on a strict path a peer commit
        would have DENIED at pre-edit, so reaching this check means no peer commit
        landed and a disk mismatch is genuinely foreign. On a path this volume does
        NOT manage (untracked, or tracked-but-non-strict) pre-edit re-grants over a
        peer write, so a disk mismatch could be that coordinated change — not foreign
        — and must NOT be denied (the no-op-skip handles it). The caller fetches
        ``disk_hash`` once via :meth:`_disk_hash` and reuses it for the no-op-skip."""
        baseline = self._last_observed_hash.get(self._key_of(rel))
        diverged = (
            baseline is not None and disk_hash is not None and disk_hash != baseline
        )
        # The managed check (the glob scan) is evaluated last — the cheap checks short-circuit.
        if diverged and self._on_stale_write == "raise" and self._matches_managed(rel):
            raise StaleView(_STALE_WRITE_DENY_REASON)

    def _record_own_write(self, rel: str, content_hash: str) -> None:
        """This instance just put ``content_hash`` bytes on disk for ``rel`` — advance
        BOTH per-path caches together: ``_last_committed_hash`` (the no-op-skip
        fast-path gate) and ``_last_observed_hash`` (the SB-23 foreign-edit baseline).
        Use at the own-write sites where the two advance in lockstep. The main
        :meth:`write` path advances them SEPARATELY (observed before the post-edit
        POST, committed after — see :meth:`_write_impl`), so it does NOT use this."""
        key = self._key_of(rel)
        self._last_committed_hash[key] = content_hash
        self._last_observed_hash[key] = content_hash

    def _record_own_commit(self, rel: str, content_hash: str, version: int, epoch: str | None) -> None:
        """:meth:`_record_own_write` for a commit that won ``version``, naming
        ``epoch`` or none. A later commit at that version names the same."""
        self._record_own_write(rel, content_hash)
        self._epochs.note_win(self._key_of(rel), version, epoch)

    def _stage_tmp(self, abs_path: Path, data: bytes) -> Path:
        """Durably write ``data`` to a new ``.tmp`` beside ``abs_path`` and return
        the tmp path; the caller commits it with :meth:`_replace_tmp`. Missing
        directories are made, and the tmp is created exclusively under a fresh
        random name, all reached from the root without following a link (see
        :meth:`_read_file_bytes`). On any failure the tmp is removed and nothing
        has touched ``abs_path``."""
        return abs_path.with_name(stage_workspace_file(self._root, self._rel_of(abs_path), data))

    def _replace_tmp(self, tmp: Path, abs_path: Path) -> None:
        """Atomically move a staged tmp onto ``abs_path``, walking the path from
        the root again. On an ``OSError`` the tmp is removed and the error
        re-raised (``abs_path`` keeps its old bytes for THIS member — the rename
        is near-atomic, so this is the smallest failure surface)."""
        replace_workspace_file(self._root, self._rel_of(abs_path), tmp.name)

    def _discard_tmp(self, tmp: Path) -> None:
        """Remove a staged tmp that will not be moved, if its path still reaches
        it. Never raises: a path refused since the staging leaves the tmp in the
        directory it was staged in."""
        with contextlib.suppress(OSError, WorkspacePathRefused):
            remove_workspace_file(self._root, self._rel_of(tmp))

    def _atomic_write(self, abs_path: Path, data: bytes) -> None:
        """Durable, atomic single-file write: stage a tmp then ``os.replace`` it.
        The composition of :meth:`_stage_tmp` + :meth:`_replace_tmp` used by the
        single-file write paths."""
        tmp = self._stage_tmp(abs_path, data)
        self._replace_tmp(tmp, abs_path)

    def _post(
        self, endpoint_path: str, payload: dict, *, outcome_unknown_on_failure: bool = False
    ) -> dict | None:
        """POST to the coordinator. Transport errors and non-2xx HTTP responses
        route through ``on_error`` (strict raises, degrade warns + returns
        ``None``); in strict mode a request that got no usable answer raises
        :class:`~ccs.core.exceptions.CoordinatorUnreachable`, and one answered
        with an HTTP 5xx raises :class:`~ccs.core.exceptions.CoordinatorFailed`.
        Otherwise returns the parsed 200 body.

        With ``outcome_unknown_on_failure`` (the handoff verbs), a request
        whose outcome is unknown -- no answer, or an HTTP 5xx -- returns
        ``None`` in BOTH modes, so the caller raises ``CommitUnconfirmed``
        rather than a generic error that reads as "nothing happened"; degrade
        mode still warns and counts it. A 4xx still follows ``on_error``.

        A commit leg (:func:`_is_commit_leg`) that gets no usable answer in
        strict mode raises the private :class:`_CommitNotAnswered` instead,
        saying whether the coordinator cannot have recorded it, and its
        caller raises ``CoordinatorUnreachable`` or ``CommitUnconfirmed``
        accordingly. A transport failure, an unusable 2xx or an HTTP 5xx
        takes that route — a 5xx as delivered, since it says nothing of
        whether the work behind it ran; a 4xx or a redirect keeps the path
        above.

        Every request names the current incarnation in the subagent field
        (``agent_id``), which the coordinator folds into the grant-row key; a
        body that already names one — the release of an abandoned incarnation —
        keeps its own. The incarnation named is recorded as one the coordinator
        may now keep records for, which a re-mint or :meth:`close` ends once
        nothing references it (#525). Every request presents the session's
        caller principal (header), which a require-class route checks the
        session against; an incarnation is a subagent component, so it shares
        the session's.

        A request refused for its principal (a typed ``caller_principal_*``
        reason) is recovered as R20 describes: the SAME nonce claims again, and
        a principal that differs from the one presented is adopted and the
        request retried exactly ONCE — safe, because a refused request mutated
        nothing. A 404 on that claim retries once without the header. In strict
        mode a claim that gets no answer at all raises
        :class:`~ccs.core.exceptions.CoordinatorUnreachable`. A refusal
        the claim cannot cure raises the typed
        :class:`~ccs.core.exceptions.CallerPrincipalRefused` in BOTH ``on_error``
        modes: it is the coordinator's definite answer, not an infrastructure
        failure, so degrade mode does not soften it into a ``None`` that the
        caller would read as an unanswered request (a degraded read, a
        ``CommitUnconfirmed``, bytes written to disk unrecorded)."""
        payload = self._named({"agent_id": self._incarnation, **payload})
        self._unended_incarnations.add(payload["agent_id"])
        commit_leg = _is_commit_leg(endpoint_path, payload)
        self._settle_unconfirmed_claim()
        sent = self._send(
            endpoint_path, payload,
            outcome_unknown_on_failure=outcome_unknown_on_failure, commit_leg=commit_leg,
        )
        if sent.principal_refusal is None:
            return sent.body
        reason = sent.principal_refusal
        recovery = self._recover_principal()
        detail = recovery.detail
        if self._on_error == "strict" and recovery.claim is not None and recovery.claim.transport_failed:
            # The recovery claim got no answer at all: the coordinator could
            # not be reached to settle the principal, and that is what a strict
            # caller must be told, not a principal refusal the next call may
            # cure. The claim stays unconfirmed, so the next request still
            # claims again with the same nonce. Degrade keeps the refusal below.
            # A refused commit was not recorded, so a commit leg's caller
            # reports it as one the coordinator cannot have recorded.
            message = principal_refusal_message(reason, detail)
            if commit_leg:
                raise _CommitNotAnswered(message, never_sent=True)
            raise CoordinatorUnreachable(message)
        if recovery.action == "retry":
            sent = self._send(
                endpoint_path, payload,
                outcome_unknown_on_failure=outcome_unknown_on_failure, commit_leg=commit_leg,
            )
            if sent.principal_refusal is None:
                return sent.body
            reason, detail = sent.principal_refusal, PRINCIPAL_REFUSED_AGAIN
        # ``settled`` is False only when the recovery claim did not confirm
        # (its answer lost in degrade mode, or answered without binding): the
        # volume adopted ``unconfirmed``, and its next request claims again
        # with the same nonce by itself (_settle_unconfirmed_claim) — so this
        # refusal is not the session's settled state, and a consumer must not
        # report it as one. A retry refused again follows a confirmed claim.
        raise CallerPrincipalRefused(
            reason, principal_refusal_message(reason, detail), settled=recovery.settled
        )

    def _named(self, body: dict) -> dict:
        """``body``, its ``path`` marked a key (``name_kind``) for a remote
        coordinator: its disk is not this volume's, so the volume's paths are
        names to it, never folded, tidied or merged as its own files. Only
        the hook routes read the field; the others ignore it."""
        if self._remote_endpoint is None or "path" not in body:
            return body
        return {**body, "name_kind": "key"}

    def _recover_principal(self) -> PrincipalRecovery:
        """Claim again with the session's SAME nonce after a principal refusal
        and adopt what that settles (:func:`decide_principal_recovery` says
        whether to retry). Nothing is claimed once the session is known to be
        bound under another nonce: that never changes, so a permanently refused
        session costs no round trip per request."""
        if self._claim_outcome == "refused" or self._endpoint is None:
            return PrincipalRecovery(
                "stop", None,
                detail=(
                    "the session is bound under a different mint nonce "
                    f"({CALLER_PRINCIPAL_CLAIMED_REASON}); not claiming again"
                ),
            )
        presented = self._principal
        claim = claim_caller_principal(self._endpoint, self._session_id, self._mint_nonce)
        self._adopt_claim(claim)
        return decide_principal_recovery(claim, presented)

    def _send(
        self, endpoint_path: str, payload: dict, *,
        outcome_unknown_on_failure: bool = False, commit_leg: bool = False,
    ) -> _Sent:
        """One POST presenting the current principal. A caller-principal
        refusal is returned for :meth:`_post` to recover; every other failure
        routes through ``on_error`` here, and in strict mode a request that got
        no usable answer (the client's ``CoordinatorUnavailable``, or a 2xx
        whose JSON is not an object) raises
        :class:`~ccs.core.exceptions.CoordinatorUnreachable` — except a
        ``commit_leg`` one, which raises the private :class:`_CommitNotAnswered`
        with what the client knows of its delivery, for the commit's caller to
        type. A strict ``commit_leg`` answered with an HTTP 5xx raises it too,
        as delivered, with the status: a 5xx says nothing of whether the
        commit ran. Any other strict request answered with a 5xx raises
        :class:`~ccs.core.exceptions.CoordinatorFailed`, as the coordinator's
        failure envelope does (#433). A 404 on a snapshot-session or handoff
        route raises :class:`~ccs.core.exceptions.CoherenceError` naming the
        route, in both modes: a coordinator answers 404 only for a route it
        does not serve, so nothing ran. A 404 on a basis route raises
        :class:`~ccs.core.exceptions.BasisCheckAbsent` the same way, and one on
        an effect route :class:`~ccs.core.exceptions.EffectRecordUnsupported`;
        an effect route's 400 naming a refused input raises
        :class:`~ccs.core.exceptions.EffectInputInvalid`, in both modes, before
        any principal refusal is read from it. Any other status follows
        ``on_error``.

        Every raise for a rejected request happens OUTSIDE the ``except``
        block, so the ``HTTPError`` never rides the raised error's chain: its
        text is the status line's reason phrase, which is the coordinator's,
        and a traceback or ``logger.exception`` would print it. What this
        client reports of a rejected request is its status code."""
        # The handoff verbs are not typed here: they return no answer in both
        # modes and their caller raises CommitUnconfirmed, because a verb that
        # reached the coordinator may have landed. Degrade mode keeps warning.
        typed = self._on_error == "strict" and not outcome_unknown_on_failure
        try:
            body = _coordinator_post(
                self._endpoint,
                endpoint_path,
                payload,
                extra_headers=caller_principal_headers(self._principal),
            )
        except urllib.error.HTTPError as exc:
            status = exc.code
            # Read once: an effect route's 400 is checked for its refused input
            # before the principal refusal.
            refused_body = http_status_from_error(exc) if status == 400 else None
        except CoordinatorUnavailable as exc:
            message = f"coordinator request to {endpoint_path} failed: {exc}"
            if typed and commit_leg:
                # R7: only the client's mark counts as "never sent"; every
                # other failure may have reached the coordinator.
                raise _CommitNotAnswered(message, never_sent=exc.never_sent) from exc
            if typed:
                raise CoordinatorUnreachable(message) from exc
            return self._failed_request(message, outcome_unknown=outcome_unknown_on_failure)
        else:
            # A non-object JSON body answers nothing this client can read, like
            # a malformed answer (a coordinator never sends one; a stranger on a
            # reused port could), and like one it was delivered. Nothing of the
            # body reaches the message.
            if typed and not isinstance(body, dict):
                message = (
                    f"coordinator request to {endpoint_path} failed: the coordinator "
                    "answered with JSON that is not an object"
                )
                if commit_leg:
                    raise _CommitNotAnswered(message, never_sent=False)
                raise CoordinatorUnreachable(message)
            return _Sent(body, None)
        # R2: a remote 401 is a wrong/missing secret — fail LOUD and CLOSED
        # with a distinct type, never the generic degrade path (which a
        # degrade-mode local client could swallow).
        if self._remote_endpoint is not None and status == 401:
            raise RemoteAuthFailed(
                "remote coordinator rejected the bearer token (401); the remote "
                "secret (CCS_REMOTE_SECRET_FILE) does not match the coordinator's "
                "hook.secret"
            )
        effect_refusal = _effect_route_refusal(endpoint_path, status, refused_body)
        if effect_refusal is not None:
            raise effect_refusal
        reason = principal_refusal_reason_in(refused_body)
        if reason is not None:
            return _Sent(None, reason)
        if status == 404 and endpoint_path in _SESSION_AND_HANDOFF_ROUTES:
            # The coordinator answered, and nothing ran: neither a degradation
            # nor an outcome left unknown, in either mode.
            raise CoherenceError(_route_not_served_message(endpoint_path))
        if status == 404 and endpoint_path in _BASIS_ROUTES:
            # The same, typed: a caller that needs the basis check must be
            # told the coordinator cannot give it, never a silence it could
            # read as unchanged.
            raise BasisCheckAbsent(_basis_route_not_served_message(endpoint_path))
        message = f"coordinator request to {endpoint_path} failed: HTTP {status}"
        if typed and commit_leg and status >= 500:
            # A 5xx says nothing of whether the commit ran: the coordinator's
            # dispatcher answers 500 when a handler raises after its work, and
            # a gateway answers 502-504 after forwarding. So the caller types
            # it as a delivered commit with no answer, never the plain error
            # that reads as a request that changed nothing. Every 5xx counts,
            # a local 503 too: telling one sent before any work from one sent
            # after would mean trusting that every 503 from this endpoint
            # precedes its work, which ties the client to the server's code.
            raise _CommitNotAnswered(message, never_sent=False, status=status)
        if typed and status >= 500:
            # Any other request answered with a 5xx commits nothing, but the
            # coordinator failed on it: the same answer its failure envelope
            # gives, which the reads and the release already type (#259,
            # #401, #433).
            raise CoordinatorFailed(message)
        return self._failed_request(
            message, outcome_unknown=outcome_unknown_on_failure and status >= 500
        )

    def _failed_request(self, message: str, *, outcome_unknown: bool) -> _Sent:
        """A request that got no answer to read. When its outcome is unknown (a
        lost answer, an HTTP 5xx) it yields no answer in BOTH ``on_error``
        modes and the caller raises ``CommitUnconfirmed``; degrade mode still
        warns and counts it. Otherwise strict raises and degrade warns, as on
        every route. The strict log line is the only record of the errno or
        status: the unconfirmed message is built from constants."""
        if outcome_unknown and self._on_error == "strict":
            logger.warning("CoherentVolume request outcome unknown: %s", message)
            return _Sent(None, None)
        self._fail_closed_or_degrade(message)
        return _Sent(None, None)  # reached only in degrade mode

    def read_with_version(self, path: str | os.PathLike[str]) -> tuple[bytes, int]:
        """Read current bytes + the coordinator's authoritative version.

        The version is the OCC comparand an Option-A writer (the MCP
        ``swg_write_cas`` tool) passes back as ``expected_version``. Like
        :meth:`read`, a sticky-INVALID instance still returns fresh bytes and the
        version reflects the peer's commit; the instance stays INVALID until
        :meth:`reacquire` re-mints. ``FileNotFoundError`` for a missing file.

        Raises :class:`~ccs.core.exceptions.StaleView` instead of returning a
        pair the coordinator denied because the bytes are not its content at
        that version (see :meth:`_refuse_split_pair`).
        """
        with self._single_op_guard():
            result = self._read_with_version(path)
            self._refuse_split_pair(result)
            self._note_callers_read(result)
            return result.data, result.version

    def _note_callers_read(self, result: _ReadResult) -> None:
        """Keep the coordinator epoch of a read whose bytes the caller is given
        now. Never for a read this volume sends for itself: a comparand read of
        :meth:`write_cas_at`, or a verification. A refused read that does not
        say whose content the bytes are takes away what an earlier read left:
        the coordinator can go on refusing for good, and the bytes are new."""
        if result.epoch_stands:
            self._epochs.note_read(result.key, result.version, result.epoch)
        else:
            self._epochs.forget(result.key)

    @property
    def _names_epochs(self) -> bool:
        """Whether this volume asks for the coordinator epoch and names it in its
        commits: over https only. A request over plain http does not change; one
        that reaches a coordinator on loopback through a TLS front does."""
        return self._endpoint is not None and self._endpoint.scheme == "https"

    def _asks_for_epoch(self) -> dict[str, bool]:
        """The opt-in of a read or an acquire, or nothing."""
        return {WANT_EPOCH_FIELD: True} if self._names_epochs else {}

    @staticmethod
    def _refuse_split_pair(result: _ReadResult) -> None:
        """Raise ``StaleView`` rather than hand out a split ``(bytes, version)``.

        A read that lands between a peer's confirmed CAS and that peer's disk
        write sees the OLD bytes while the coordinator already reports the NEW
        version. Strict mode denies it with ``hash_differs``, but the pair used
        to be returned anyway, and a caller that derived from those bytes and
        CASed at that version won once the peer's disk write landed: the peer's
        update was overwritten. ``write_cas_at`` cannot catch this, because its
        own comparand read runs after the disk write and compares only
        versions. The same deny also fires on an out-of-band edit; that pair is
        just as unsound.

        A deny WITHOUT ``hash_differs`` is kept: that is the sticky-INVALID read
        of bytes that match the version (the pair is sound; the instance still
        has to reacquire before a plain :meth:`write`). An admitted pair is
        returned unchanged even when it carries ``hash_differs``. On a
        tracked-but-not-strict path a mismatch is the normal state (the
        cross-host mode keeps each host's bytes on its own disk). On a strict
        path the coordinator admits a mismatch for this instance while it is
        the artifact's most recent committer, within the coordinator's short
        commit-lag window, whatever the cause: its own disk write not yet
        landed or failed, or an out-of-band edit made after it landed. Those
        split pairs are returned, not refused.

        The refusal's instance ``reason`` is ``split_pair`` (#264), so a caller
        tells it from every other stale view by value, not by its text; the
        MCP answer stays ``stale_view``.
        """
        if result.split_pair:
            raise _split_pair_refusal()

    #: Whether the most recent read, by any read method, was refused by the
    #: coordinator (strict-mode deny); the public face is
    #: :attr:`last_read_denied`. The effect fence reads it right after its own
    #: :meth:`read_with_version_generation` to name the HOLD cause precisely;
    #: per-instance and overwritten by every read.
    _last_read_denied: bool = False

    #: Whether that refusal was a split pair: the coordinator said the bytes are
    #: not its content at that version (``hash_differs``). The effect fence
    #: names its HOLD ``split_pair`` from it rather than ``read_denied`` (#405).
    #: Per-instance and overwritten by every read, like its sibling.
    _last_read_split: bool = False

    #: Whether the most recent :meth:`read_with_version_generation` came back
    #: with the STALE status shape — this instance had no standing grant on the
    #: current version at that read (a warn-mode stale re-grant, or a deny).
    #: Read by the effect fence: a grant that did not stand at re-validate
    #: HOLDs even when the ``(version, owner_generation)`` pair is unchanged,
    #: the drift a peer's write-claim preemption leaves behind (no commit, no
    #: epoch bump). Per-instance and overwritten each call, like its sibling.
    _last_read_stale: bool = False

    #: Whether the coordinator answered the most recent
    #: :meth:`read_with_version_generation` that it records no content for the
    #: file, so nothing says the bytes are the content at that version. Read by
    #: the effect fence, which HOLDs on it even when the pair is unchanged and
    #: the grant stands. Per-instance and overwritten each call, like its
    #: siblings.
    _last_read_unrecorded: bool = False

    #: The registration the most recent :meth:`read_with_version_generation`
    #: reported when its caller asked for one; the public face is
    #: :attr:`last_read_registration`. Cleared at the start of every such call.
    _last_read_registration: str | None = None

    def read_with_version_generation(
        self,
        path: str | os.PathLike[str],
        *,
        observe: bool = True,
        want_registration: bool = False,
    ) -> tuple[bytes, int, int | None]:
        """Read current bytes + the coordinator's authoritative
        ``(version, owner_generation)`` pair.

        The generation-bearing sibling of :meth:`read_with_version`, driven by
        ``adapters.effect_gate.gate()``: the version answers "is the value still
        the one the decision saw", the ownership generation answers "is the
        grant it was read under still standing" — a sweep reclamation of a
        stalled holder advances the generation WITHOUT a version move, which a
        version-only comparand cannot see. The pair is a single coordinator-side
        snapshot (never torn by a concurrent reclaim). ``owner_generation`` is
        ``None`` when the coordinator did not confirm one — a strict-mode deny,
        a degraded read, or a coordinator older than 0.17.0, which does not say
        whether it records the file's content — and callers must
        treat ``None`` as UNCONFIRMED (the gate HOLDs on it), never as "no
        movement". ``FileNotFoundError`` for a missing file.

        ``observe=False`` marks a VERIFICATION read whose bytes the caller
        discards (the effect fence re-reading to compare comparands). It leaves
        the foreign-edit baseline where it was, so checking freshness cannot
        absolve an out-of-band edit the caller never actually saw.

        An observing read raises :class:`~ccs.core.exceptions.StaleView` instead
        of returning a split pair (see :meth:`_refuse_split_pair`). A
        verification read still returns: its bytes are discarded, and the fence
        classifies it from ``_last_read_denied`` and ``_last_read_split``,
        which are set either way.

        ``want_registration=True`` makes :attr:`last_read_registration` report
        the registration of the row the version was read from, or one that names
        no row when the bytes returned are not that version's content. The
        request asks the coordinator for it either way: a ``null`` one is how it
        says it records no content for the file, which the effect fence HOLDs on.
        """
        with self._single_op_guard():
            self._last_read_registration = None
            result = self._read_with_version(path, observe=observe, want_registration=True)
            # A strict-mode deny is reported as a REFUSED read, not merely as a
            # missing generation: they need different answers (a plain deny
            # clears with reacquire; a coordinator that cannot report generations at
            # all does not), and on the strict path a sweep reclaim reaches the
            # client precisely AS a deny.
            self._last_read_denied = result.stale_denied
            # A stale-status read (warn re-grant OR deny) means the grant this
            # instance was previously read under did NOT stand at this read —
            # the re-grant, if any, is a NEW grant. The effect fence keys the
            # write-preemption HOLD on this: a peer's write-claim acquire ends
            # the caller's grant while moving neither comparand.
            self._last_read_stale = result.stale_status
            self._last_read_unrecorded = result.content_unrecorded
            if observe:
                self._refuse_split_pair(result)
                self._note_callers_read(result)
            if want_registration:
                # Never ``None`` for bytes that are not the version's content: a
                # member with no registration is one that did not ask.
                self._last_read_registration = (
                    unconfirmed_registration() if result.content_differs else result.registration
                )
            return result.data, result.version, result.confirmed_generation

    def _read_with_version(
        self,
        rel: str,
        *,
        observe: bool = True,
        advance_baseline: bool = True,
        want_registration: bool = False,
        for_caller: bool = True,
    ) -> _ReadResult:
        """OCC helper: register a SHARED view and return
        ``(bytes, version, stale_denied, owner_generation, stale_status,
        content_differs)``
        (a :class:`_ReadResult`); ``stale_status`` is True when the coordinator
        classified this read as stale (a warn re-grant or a deny), the
        standing-grant signal the effect fence keys the ``grant_preempted``
        HOLD on.

        ``advance_baseline=False`` is for a CAS comparand read, whose bytes are
        not handed to the caller as such: :meth:`write_cas` advances the
        foreign-edit baseline itself, only once a clean read's bytes reach
        ``make_content``, and :meth:`write_cas_at` never does (its caller
        supplies the content). The one exception is a path this instance has
        never observed: there the comparand read, like every observing read,
        records the first baseline before its request, and it never replaces
        one. It changes nothing on the wire, unlike ``observe=False``.

        Mirrors :meth:`read` (same pre-read call + same fail-closed degrade
        handling) but also surfaces the coordinator's authoritative ``version``
        — the comparand ``write_cas`` passes as ``expected_version`` — and
        whether this instance is INVALID (a sticky strict-deny: the pre-read
        returned a ``stale`` response and did NOT re-grant SHARED, KTD-T).
        ``read`` itself stays ``bytes``-returning (a public contract); this is
        the internal version-aware variant ``write_cas`` drives.

        A fresh pre-read carries ``{"status": "fresh", "version": N}``; a
        warn-mode stale read and a strict-deny both carry ``status == "stale"``
        with the version under ``summary.current_version``. ``stale_denied`` is
        True on the strict-deny case — an INVALID writer cannot CAS until it
        :meth:`reacquire`s. If the version cannot be resolved (older coordinator
        / degraded status surface) ``0`` is used — a CAS against
        ``expected_version=0`` on a non-empty artifact loses cleanly
        (``version_mismatch``), so the fallback never causes a silent overwrite.
        ``owner_generation`` rides the same fail-closed discipline: ``None``
        when the coordinator did not confirm one (older coordinator, deny,
        degraded), which generation-aware callers treat as UNCONFIRMED.

        ``want_registration`` asks the coordinator for the registration of the
        row the version was read from (:meth:`read_for_basis`,
        :meth:`read_with_version_generation`). Off, the request is the one every
        other read sends, unchanged.

        ``for_caller=False`` is for the comparand read of :meth:`write_cas_at`,
        which the volume makes for itself. The caller's content rests on an
        earlier read, so a file that is gone by now leaves the coordinator
        epoch of that read in place.
        """
        self._ensure_attached()
        abs_path, _rel = self._to_relative(rel)
        key = self._key_of(_rel)
        try:
            data = self._read_existing(abs_path, _rel)
        except FileNotFoundError:
            if observe and for_caller:
                self._epochs.forget(key)  # the caller learns that there is no file
            raise
        content_hash = self._sha256_bytes(data)
        # A path's FIRST observing read records what the disk held, before the
        # response can refuse or fail it (a strict deny, a request refused for
        # its caller principal, a strict transport or watchdog failure). It
        # never replaces a baseline, so it cannot absolve an edit made after an
        # earlier read; it only keeps a path whose first read was refused — or
        # whose only observing read was a CAS comparand read that lost, was
        # refused or failed — from having no baseline at all, which would let a
        # later write() land over a peer commit or an out-of-band edit unchecked.
        if observe:
            self._last_observed_hash.setdefault(key, content_hash)
        version = 0
        stale_denied = False
        stale_status = False
        content_differs = False
        owner_generation: int | None = None
        registration_reported = False
        registration: str | None = None
        epoch: str | None = None
        epoch_stands = False
        # This read's answer replaces both: its handoff key and whether it was
        # a strict deny. An unanswered or failed read leaves neither set.
        self._read_handoffs.pop(key, None)
        self._last_read_denied = False
        self._last_read_split = False
        if self._endpoint is not None:
            reader = self._incarnation  # the incarnation this request names
            request = {
                "session_id": self._session_id,
                "path": _rel,
                "content_hash": content_hash,
                # Opt-in: ask for the pair-consistent (version,
                # owner_generation). Older coordinators ignore the flag and
                # answer without the key (generation stays None).
                "want_owner_generation": True,
                # A verification read (``observe=False`` -- the effect
                # fence re-reading only to compare comparands) must not
                # MUTATE coordinator grant state: re-granting SHARED here
                # would heal the very grant loss the fence is checking, so
                # the caller stays whatever it was (INVALID after a
                # preemption), and a bare re-check re-HOLDs instead of
                # admitting. The client-side ``observe`` already keeps the
                # foreign-edit baseline still; this carries the same
                # "verification is not observation" rule to the server.
                # Older coordinators ignore it (edge-triggered fallback,
                # still fail-closed on the first check).
                "verify_only": not observe,
            }
            if want_registration:
                # Sent only when asked, so every other read's request is unchanged.
                request["want_registration"] = True
            if observe:
                # A verification hands nothing to the caller, so it has no use
                # for the number.
                request.update(self._asks_for_epoch())
            resp = self._post("/hooks/pre-read", request)
            self._note_read_handoff(_rel, resp)
            self._note_read_bytes(_rel, resp, observe=observe)
            if isinstance(resp, dict):
                if resp.get("degraded"):
                    self._fail_closed_or_degrade(
                        f"coordinator watchdog timeout during read of {_rel}"
                    )
                elif resp.get("ok") is False:
                    # Degrade mode falls through with the fail-closed
                    # comparands: no version key → 0, no generation → None.
                    self._failed_read_or_degrade(resp, _rel)
                version = self._pre_read_version(resp)
                owner_generation = self._pre_read_owner_generation(resp)
                # A strict-deny (INVALID, NOT re-granted — KTD-T) is the only
                # pre-read outcome that leaves this instance unable to CAS: it
                # stays INVALID AND keeps the invalidation transient the peer
                # commit set, which commit_cas rejects as a precondition. A
                # warn-mode stale read (permissionDecision == "allow") re-grants
                # SHARED, so it is NOT treated as denied here. The distinguisher
                # is permissionDecision == "deny" (set only by emit_strict_deny).
                hook_output = resp.get("hookSpecificOutput")
                if isinstance(hook_output, dict):
                    stale_denied = hook_output.get("permissionDecision") == "deny"
                self._last_read_denied = stale_denied
                # Any stale-status response — warn re-grant or deny alike —
                # means this instance's prior grant did not stand at this read.
                stale_status = resp.get("status") == "stale"
                content_differs = self._pre_read_hash_differs(resp)
                # The comparand read the CAS ladder takes after its re-mint
                # registers its incarnation too, so after a win this names the
                # winning incarnation. A verification read asked the
                # coordinator not to register one, so it records nothing.
                if observe and self._read_registered(resp):
                    self._read_incarnations[key] = reader
                epoch = answered_epoch(resp)
                epoch_stands = observe and self._epoch_stands(resp)
                if want_registration and "registration" in resp:
                    registration = _wire_str(resp, "registration") or None
                    # Only a ``null`` says "no content recorded". Any other
                    # value that is not a registration says nothing.
                    registration_reported = registration is not None or resp["registration"] is None
        result = _ReadResult(
            data, version, stale_denied, owner_generation, stale_status, content_differs,
            registration_reported=registration_reported, registration=registration,
            epoch=epoch, epoch_stands=epoch_stands, key=key,
        )
        self._last_read_split = result.split_pair
        # SB-23: the OCC read path also advances the foreign-edit baseline — but
        # ONLY when the caller actually OBSERVES these bytes: here, where they
        # are returned to it (a raise above — a request refused for its caller
        # principal, a strict-mode transport or watchdog failure — leaves the
        # caller without them). A verification read (``observe=False``, used by
        # the effect fence) reads the file to compare comparands and then
        # DISCARDS the bytes; a CAS comparand read (``advance_baseline=False``)
        # hands them on only if it is clean, and then write_cas advances the
        # baseline itself (write_cas_at never does: its caller supplies the
        # content). A split pair reaches no caller either (the public reads
        # refuse it and the OCC loops discard it), so it is decided AFTER the
        # response, not before: seeding first let a refused read of an
        # out-of-band edit clear the way for a write over that edit. Advancing
        # the baseline in any of these cases would silently absolve a foreign
        # edit the caller never saw, so the next write would clobber it instead
        # of denying. A fail-closed check must not have a fail-open side
        # effect. The first-read seed above still applies to every observing
        # read.
        if observe and advance_baseline and not result.split_pair:
            self._last_observed_hash[key] = content_hash
        return result

    @staticmethod
    def _pre_read_failure(resp: dict, rel: str) -> str:
        """The message for a pre-read the coordinator answered with its
        failure envelope, HTTP 200 ``{"ok": false, "reason": "internal:
        <Type>"}`` — what it answers when the caller-principal gate's store
        read or the pre-read work body raised. The gate's raise registered
        nothing; a body raise may have, since the handler's registry calls are
        separate statements and one can fail after another has recorded a
        SHARED grant. Either way the client cannot know the read's standing,
        so the answer is an unanswered request with a name: it goes through
        ``_failed_read_or_degrade`` (strict raises ``CoordinatorFailed``,
        degrade warns and counts), never through the deny arm (a deny is
        enforcement working and the read stays registered) and never through
        as a registered read. Before this arm existed a
        strict volume returned the bytes with no view recorded, so a peer's
        later commit invalidated nothing and this instance's next write
        landed over it. The pre-read handler itself never answers an ``ok``
        key, so the family is exactly the envelope.

        Only the envelope's ``reason`` is named — the coordinator's, relayed
        verbatim as ``_deny_reason`` relays a deny's, and carrying only an
        exception's type — never the rest of the body."""
        reason = resp.get("reason")
        named = reason if isinstance(reason, str) and reason else "no reason given"
        return (
            f"coordinator answered the read of {rel} with a failure ({named}); "
            "the read is not confirmed as registered"
        )

    @staticmethod
    def _pre_read_version(resp: dict) -> int:
        """Extract the coordinator version from a pre-read response (fresh or
        stale shape). Returns 0 when absent (older coordinator / degraded)."""
        v = resp.get("version")
        if isinstance(v, int) and not isinstance(v, bool):
            return v
        summary = resp.get("summary")
        if isinstance(summary, dict):
            cv = summary.get("current_version")
            if isinstance(cv, int) and not isinstance(cv, bool):
                return cv
        return 0

    @staticmethod
    def _pre_read_owner_generation(resp: dict) -> int | None:
        """Extract the ownership generation from a pre-read response. ``None``
        when absent or malformed — the fail-closed sentinel for "the coordinator
        never confirmed a generation" (older coordinator, strict deny,
        degraded); never coerced to 0, which is a REAL generation.

        ``None`` ALSO when the coordinator reports the caller's content hash
        differs from the content it records at that version (``hash_differs``,
        on either the fresh or the stale shape). The generation is the
        *authority* comparand — "is the grant these bytes were read under still
        standing" — and a hash mismatch means the coordinator cannot vouch that
        the bytes in hand ARE the content at that version. In warn mode such a
        read is a fail-open allow (a re-grant, or a `hash_differs` fresh), so the
        version comparand alone would re-validate clean at an effect boundary and
        fire a decision derived from superseded bytes. Reporting the generation
        as UNCONFIRMED makes the effect gate HOLD instead; the plain
        ``read``/``read_with_version`` paths are unaffected.

        Only the WIRE DECODING is local (which key on which response shape);
        the demotion rule itself lives in ``ccs.core.fence`` because the
        coordinator route reaching the same fence must apply the identical
        rule, and a second copy of a safety rule is the drift this split
        exists to remove."""
        return confirmed_generation(
            resp.get("owner_generation"),
            content_hash_differs=CoherentVolume._pre_read_hash_differs(resp),
        )

    @staticmethod
    def _pre_read_hash_differs(resp: dict) -> bool:
        """True when the coordinator flagged the caller's content hash as
        differing from the content it records — top-level on the fresh shape,
        under ``summary`` on the stale shape."""
        if resp.get("hash_differs") is True:
            return True
        summary = resp.get("summary")
        return isinstance(summary, dict) and summary.get("hash_differs") is True

    def _current_bytes_or_empty(self, abs_path: Path) -> bytes:
        """Degrade-path read of the on-disk bytes (b\"\" if the file is absent),
        so ``make_content`` always gets a defined current view."""
        try:
            return self._read_existing(abs_path, self._rel_of(abs_path))
        except FileNotFoundError:
            return b""

    # Retry-eligible OCC conflict reasons matched EXACTLY against the wire
    # ``reason``: the typed ``ConflictDetail`` reasons plus
    # ``caller_in_transient_state`` (AC2 — a peer invalidated us mid-window).
    # The transient literal is the SHARED constant the coordinator server emits,
    # so a reword on either side can't drift the retry classification.
    _CAS_RETRY_REASONS: frozenset[str] = frozenset(
        {
            "version_mismatch",
            "other_holder",
            OCC_CALLER_TRANSIENT_REASON,
            # Read-generation fence: a reclaimed reader's OCC commit_cas returns
            # ConflictDetail("stale_read_generation"); retry via reacquire +
            # fresh read (the next fetch captures the current generation).
            STALE_READ_GENERATION_REASON,
            # The commit names an old coordinator epoch, or none where one is
            # needed. Either way a fresh read gives the next try a current one.
            *EPOCH_REFUSAL_REASONS,
        }
    )

    def _classify_cas_response(self, resp: dict) -> Literal["win", "conflict", "raise"]:
        """Map a ``/hooks/post-edit-cas`` 200 body to an OCC outcome.

        - ``ok: true``  → ``"win"`` (the CAS committed; version bumped).
        - ``ok: false`` with a retry-eligible reason → ``"conflict"`` (reacquire
          + retry). Matched EXACTLY against :attr:`_CAS_RETRY_REASONS`: the
          typed ``ConflictDetail`` reasons (``version_mismatch`` /
          ``other_holder`` / ``stale_read_generation`` — the read-generation
          fence: the caller's captured claim was superseded by a sweep
          reclamation; a reacquire + fresh read mints a current claim),
          ``epoch_stale`` / ``epoch_required`` (the coordinator epoch the
          commit names, which that read brings anew)
          AND ``caller_in_transient_state`` — when a peer
          invalidates this instance in the window BETWEEN its fresh read and its
          CAS, the coordinator leaves an invalidation transient that
          ``commit_cas`` rejects as a precondition; that is a lost race, not
          corruption, so reacquire + retry (a fresh identity has no transient).
          The transient reason is the shared
          :data:`~ccs.core.exceptions.OCC_CALLER_TRANSIENT_REASON` the server
          emits, so the match is exact (no brittle substring) and cannot drift.
        - ``ok: false`` otherwise — true corruption (``commit_cas_corruption``,
          ``expected > current``) OR the fail-closed ``{degraded: true,
          reason: "commit_unconfirmed"}`` body → ``"raise"``. The degrade body
          deliberately reads as failure so the client never mistakes an
          unconfirmed CAS for a landed write.
        """
        if resp.get("ok") is True:
            return "win"
        reason = resp.get("reason")
        # Only a string can be a member: a list or an object here (never the
        # coordinator's own answer) is not retry-eligible, not a TypeError
        # from the frozenset membership test.
        if isinstance(reason, str) and reason in self._CAS_RETRY_REASONS:
            return "conflict"
        return "raise"

    @staticmethod
    def _cas_current_version(resp: dict, fallback: int) -> int:
        cv = resp.get("current_version")
        if isinstance(cv, int) and not isinstance(cv, bool):
            return cv
        return fallback

    @staticmethod
    def _refusal_generations(resp: dict) -> dict[str, object]:
        """A commit refusal body's pair, as the refusal exceptions take it.
        Passed through as sent: each exception keeps it only when both are
        generations, by the one rule the coordinator emits it under."""
        return {
            "captured_generation": resp.get("captured_generation"),
            "owner_generation": resp.get("owner_generation"),
        }

    def _check_grant(self, resp: dict, rel: str, *, phase: str) -> None:
        """Map a coordinator pre-/post-edit response to the fail-closed contract.

        A deny (``ok: false`` — strict-deny or collision/preempt) ALWAYS raises
        ``CoherenceError`` with the reason verbatim, in both ``on_error`` modes:
        the deny is the enforcement signal. A watchdog-timeout degrade
        (``degraded: true``) with ``ok`` not false is an infra failure and routes
        through ``on_error``. ``unavailable`` is both: an opted-in request's deny,
        so it raises here. Only an opted-in request is answered it or a pre-edit
        ``other_holder``, and refuse mode is strict-only. A pre-edit
        ``commit_landing`` raises :class:`~ccs.core.exceptions.CommitLanding`
        in both modes.
        """
        if not isinstance(resp, dict):
            return
        if resp.get("ok") is False:
            # Type the deny by phase so the MCP mapper classifies by exception
            # type, not a substring of the (verbatim) coordinator prose. A
            # pre-edit INVALID deny is a recoverable stale view; a post-edit
            # ok:false is a mid-write preempt/reclaim — the atomic write (:523)
            # already hit disk un-versioned, so it is a distinct terminal that
            # needs reconcile, not a bare retry.
            if phase == "post-edit":
                if _is_epoch_refusal(resp):
                    named, store = epochs_from_wire(resp.get("epochs"))
                    raise CommitEpochRefused(resp["reason"], named_epoch=named, store_epoch=store)
                raise CommitPreempted(self._deny_reason(resp), **self._refusal_generations(resp))
            # The giver of a live handoff (#185). Matched on the typed top-level
            # reason, never on the deny prose beside it (which _deny_reason
            # prefers): read as a StaleView it would send the caller to
            # reacquire, and no reacquire clears a fence keyed on the session.
            if resp.get("reason") == GIVER_FENCED_REASON:
                raise self._giver_fenced(resp, rel)
            # Matched by route too: on post-edit-cas this reason is a lost race and
            # takes the CAS retry, but that classification never sees this answer.
            if resp.get("reason") == OTHER_HOLDER_REASON:
                raise self._other_holder_refusal(resp, rel)
            # Another session's compare-and-swap of the file has not landed
            # (#670): typed, so a caller tells it from a stale view by value.
            if resp.get("reason") == COMMIT_LANDING_REASON:
                raise CommitLanding(
                    rel, _wire_int(resp, "committed_version"), _wire_int(resp, "expires_in_sec")
                )
            if resp.get("reason") == UNAVAILABLE_REASON:
                raise CoordinatorFailed(_undecided_grant_message(rel))
            raise StaleView(self._deny_reason(resp))
        if resp.get("degraded"):
            self._fail_closed_or_degrade(
                f"coordinator watchdog timeout on {phase} for {rel}"
            )

    def _other_holder_refusal(self, resp: dict, rel: str) -> CoherenceError:
        """The error for a pre-edit refused ``other_holder``: the typed refusal,
        unless the holder is an incarnation this volume recorded, whose release
        did not land. No peer exists then, and the record that release left is
        what lets :meth:`reacquire` send it again."""
        holder = _wire_str(resp, "holder_agent_id")
        if self._names_a_recorded_incarnation(holder):
            return CoordinatorFailed(_own_abandoned_grant_message(rel), needs_reacquire=True)
        return OtherHolder(rel, holder)

    def _names_a_recorded_incarnation(self, holder: str | None) -> bool:
        """Whether a wire holder id is this volume's own, compared as a UUID: the
        wire writes 32 hex and :attr:`agent_id` is dashed. An id that does not
        parse names nothing here. The current incarnation cannot match, because
        the coordinator admits an identity to its own grant."""
        named = parse_agent_id(holder)
        if named is None:
            return False
        return any(
            session_to_agent_id(self._session_id, incarnation) == named
            for incarnation in self._grant_incarnations
        )

    def _require_admit(self, resp: object, rel: str) -> None:
        """Stop an opted-in :meth:`write` on an answer that is not an admit.
        Only JSON ``ok: true`` admits. The refusals and a degraded answer raised in
        :meth:`_check_grant`, so anything else here answered nothing. ``collision``
        shows the coordinator ignored the flag, so the volume releases what it
        took, keeping the record unless that release is confirmed."""
        if not (isinstance(resp, dict) and resp.get("ok") is True):
            raise CoordinatorUnreachable(_no_usable_admit_message(rel), answered=True)
        if resp.get("collision"):
            released = self._release_unconfirmed_grant(rel)
            raise CoherenceError(_displacing_admit_message(rel, released))

    @staticmethod
    def _deny_reason(resp: dict) -> str:
        """Extract the coordinator's deny reason VERBATIM (regenerating it
        worsens model retries — auto memory: project_cc_strict_mode_retry_hazard)."""
        hook_output = resp.get("hookSpecificOutput")
        if isinstance(hook_output, dict):
            reason = hook_output.get("permissionDecisionReason")
            if isinstance(reason, str) and reason:
                return reason
        reason = resp.get("reason")
        if isinstance(reason, str) and reason:
            return reason
        return (
            "coherence coordinator denied the write (stale view); "
            "reacquire() and write from the fresh bytes"
        )

    # --- degrade contract ---------------------------------------------------

    @property
    def is_degraded(self) -> bool:
        return self._degradation_count > 0

    @property
    def degradation_count(self) -> int:
        return self._degradation_count

    def _fail_closed_or_degrade(self, message: str) -> None:
        """Strict → raise (fail-closed); degrade → warn once + count."""
        if self._on_error == "strict":
            raise CoherenceError(message)
        self._record_degraded(message)

    def _policy_refusal_or_degrade(self, refusal: PolicyFileRefused) -> None:
        """A policy file this volume cannot load, lock or write before it
        starts a coordinator (#305, #499), through ``on_error``. Strict raises
        the refusal itself, typed so that no retry loop catches it; degrade
        warns once and stays detached. Its text already names the workspace,
        because a caller can hold volumes over several roots."""
        if self._on_error == "strict":
            raise refusal
        # The volume prints this text itself, and the workspace path in it can
        # hold any character: escaped, it cannot drive the terminal or split
        # the line.
        self._record_degraded(f"{escape_nonprintable(str(refusal))} {_POLICY_REFUSAL_DEGRADED_NOTE}")

    def _state_dir_refusal_or_degrade(self, refusal: CoherenceDirRefused) -> None:
        """A ``.coherence`` a start refuses (#498), through ``on_error``. Strict
        raises the refusal itself, typed so that no retry loop catches it, with
        its raw path; degrade warns once and stays detached. Its text names the
        refused path, so it needs no workspace prefix."""
        self._endpoint = None
        if self._on_error == "strict":
            raise refusal
        # The volume prints this text itself, and a cloned repository chose the
        # name in it: escaped, it cannot drive the terminal or split the line.
        note = (
            _RECONCILER_FILE_REFUSAL_DEGRADED_NOTE
            if refusal.kind == EFFECT_RECONCILER_INVALID_KIND
            else _STATE_DIR_REFUSAL_DEGRADED_NOTE
        )
        self._record_degraded(f"{escape_nonprintable(str(refusal))} {note}")

    def _store_held_or_degrade(self, refusal: StoreHeldError) -> None:
        """Another read-write handle kept the workspace's store past the
        start's wait (#453), so no coordinator started. Strict raises the typed
        refusal; degrade warns once and stays detached. Its text names the
        store's path, so it is escaped like a ``.coherence`` refusal."""
        self._endpoint = None
        if self._on_error == "strict":
            raise refusal
        self._record_degraded(f"{escape_nonprintable(str(refusal))} {_STORE_HELD_DEGRADED_NOTE}")

    def _backend_refusal_or_degrade(self, refusal: BackendBindRefused) -> None:
        """A coordinator this volume must not use for the store its
        environment selects: the one it started refused to start on it, or
        the one it reached does not serve from Postgres while Postgres is
        selected. Strict raises the typed refusal; degrade warns once and
        stays detached, so it cannot say what the coordinator guards."""
        self._endpoint = None
        self._guards_commit_landing = None
        if self._on_error == "strict":
            raise refusal
        # The refusal can name a path in the workspace, which can hold any
        # character: escaped, it cannot drive the terminal or split the line.
        self._record_degraded(f"{escape_nonprintable(str(refusal))} {_BACKEND_REFUSAL_DEGRADED_NOTE}")

    def _failed_read_or_degrade(self, resp: dict, rel: str) -> None:
        """A pre-read the coordinator answered with ``ok: false``, which it does
        only with its failure envelope. Strict raises the typed
        :class:`~ccs.core.exceptions.CoordinatorFailed` for the envelope (#259),
        and the untyped fail-closed error for any other such answer; degrade
        warns once and counts, as for any infrastructure failure."""
        message = self._pre_read_failure(resp, rel)
        if self._on_error == "strict" and _is_failure_envelope(resp):
            raise CoordinatorFailed(message)
        self._fail_closed_or_degrade(message)

    def _failed_release_or_degrade(self, reason: str) -> None:
        """A release of an earlier write grant answered with the coordinator's
        failure envelope (#401). Strict raises the typed
        :class:`~ccs.core.exceptions.CoordinatorFailed` before the operation
        commits; degrade warns once and counts, as for any infrastructure
        failure, with its own text, since its operation goes on and may
        commit."""
        if self._on_error == "strict":
            raise CoordinatorFailed(_failed_release_message(reason))
        self._record_degraded(_degraded_release_message(reason))

    def _unreachable_or_degrade(self, message: str, *, cause: BaseException | None = None) -> None:
        """No usable answer from the coordinator. Strict raises the typed
        :class:`~ccs.core.exceptions.CoordinatorUnreachable`, chained to
        ``cause``, so a caller can tell "coordinator gone" from every other
        refusal without parsing prose; degrade warns once and counts, as for
        any infrastructure failure."""
        if self._on_error == "strict":
            raise CoordinatorUnreachable(message) from cause
        self._record_degraded(message)

    def _record_degraded(self, message: str) -> None:
        with self._lock:
            first = self._degradation_count == 0
            self._degradation_count += 1
        if first:
            # Log before warning: a caller that escalates the warning to an error
            # makes warn() raise, and the log line must not depend on it.
            logger.warning("CoherentVolume degraded under on_error='degrade': %s", message)
            warnings.warn(
                f"CoherentVolume degraded: {message}",
                CoherenceDegradedWarning,
                stacklevel=3,
            )


# ----------------------------------------------------------------------
# install() — opt-in builtins.open / io.open shim (Unit 3, demo-grade)
# ----------------------------------------------------------------------
#
# Routes opens of *managed* paths through a process-singleton CoherentVolume so
# existing code gets coherence without changing its open()/pathlib calls. This
# is a DEMO-GRADE convenience layer; the explicit CoherentVolume read/write/
# reacquire API is the supported primitive. Coverage matrix (single-host, one
# process + its forks):
#
#   COORDINATED   builtins.open(p, "r"|"rb"|"w"|"wb") for a managed path, and
#                 pathlib Path.open / read_text / write_text / read_bytes /
#                 write_bytes — they call io.open, which we patch ALONGSIDE
#                 builtins.open (patching builtins.open alone does NOT catch
#                 pathlib; verified empirically).
#   NOT COVERED   os.open / os.write (raw fds), subprocess / shell redirection
#                 ("echo >> p"), mmap, C-level writes, and append / update /
#                 exclusive modes ("a", "r+", "x") — all delegate to the
#                 original open() unchanged.
#
# Recovery: a managed read() through the shim registers a SHARED view, so a peer
# commit makes the next shim'd write fail closed (raises out of close()). The
# deny is STICKY — a bare re-open for read does NOT clear it; recovery uses the
# explicit volume.reacquire() (the shim deliberately keeps open() semantics
# simple rather than auto-refetching, which would defeat the guard).


class _CommitOnCloseMixin:
    """In-memory write buffer that commits through the volume on ``close()``.

    A stale-view deny raises out of ``close()`` (fail-closed), so a
    ``with open(p, "w") as f: ...`` block surfaces the lost-update guard. The
    bytes never touch disk except via the volume's atomic write.
    """

    _volume: CoherentVolume
    _rel: str
    _encoding: str | None  # None => binary mode
    _committed: bool

    def __exit__(self, exc_type, exc_val, exc_tb):  # type: ignore[override]
        # If the ``with`` body raised, DISCARD the buffered write rather than
        # commit a partial/abandoned buffer. No coordinator grant was acquired
        # (the EXCLUSIVE acquire happens inside volume.write, only on a clean
        # commit in close()), so there is nothing to release — skipping the
        # commit is sufficient and leaks nothing.
        if exc_type is not None:
            self._committed = True
        return super().__exit__(exc_type, exc_val, exc_tb)  # type: ignore[misc]

    def close(self) -> None:  # type: ignore[override]
        if self._committed or self.closed:  # type: ignore[attr-defined]
            super().close()  # type: ignore[misc]
            return
        self._committed = True
        try:
            payload = self.getvalue()  # type: ignore[attr-defined]
            if self._encoding is not None:
                payload = payload.encode(self._encoding)
            self._volume.write(self._rel, payload)
        finally:
            super().close()  # type: ignore[misc]


class _CoherentBytesWriter(_CommitOnCloseMixin, io.BytesIO):
    def __init__(self, volume: CoherentVolume, rel: str) -> None:
        io.BytesIO.__init__(self)
        self._volume = volume
        self._rel = rel
        self._encoding = None
        self._committed = False


class _CoherentTextWriter(_CommitOnCloseMixin, io.StringIO):
    def __init__(self, volume: CoherentVolume, rel: str, encoding: str) -> None:
        io.StringIO.__init__(self)
        self._volume = volume
        self._rel = rel
        self._encoding = encoding
        self._committed = False


class _ShimState:
    """Process-global state for the installed shim (one workspace per process)."""

    def __init__(self, volume: CoherentVolume, original_open: Callable) -> None:
        self.volume = volume
        self.original_open = original_open
        # Every writer the shim handed out. One still open when the volume
        # closes has nowhere to commit, so the exit names it.
        self.writers: weakref.WeakSet[_CommitOnCloseMixin] = weakref.WeakSet()

    def warn_open_writers(self) -> None:
        """Name every writer still open as the volume closes: closing it later
        raises and writes nothing."""
        pending = sorted(writer._rel for writer in self.writers if not writer._committed)
        if pending:
            logger.warning(
                "managed files still open for writing as the shim's volume closes: %s. "
                "Closing them now raises and writes nothing; close them inside the block.",
                ", ".join(pending),
            )


_shim_state: _ShimState | None = None


def _managed_rel(volume: CoherentVolume, file: object) -> str | None:
    """Return the workspace-relative posix path if ``file`` is a managed path
    under the volume root, else ``None`` (→ delegate to the original open()).

    Never raises: an fd int, a bytes path, an outside-root or unresolvable path
    all fall back to ``None`` so the original open() handles them unchanged.
    """
    if isinstance(file, int):  # raw fd — not a path
        return None
    try:
        raw = os.fspath(file)
    except TypeError:
        return None
    if not isinstance(raw, str):  # bytes path — demo-grade: delegate
        return None
    try:
        # Resolve like builtins.open (relative → against CWD), then require it be
        # under the volume root. realpath, not Path.resolve(): on Python 3.11
        # and 3.12 a non-strict resolve() raises RuntimeError on a link that
        # loops, where realpath, like 3.13's resolve(), keeps the loop's name.
        rel = Path(os.path.realpath(raw)).relative_to(volume._root).as_posix()
    except (ValueError, OSError):
        return None
    if is_state_name(rel):
        return None  # the coordinator's own files: never a volume path, whatever the globs
    # The coordinator's own readings of a name, so the shim's notion of "managed"
    # is exactly the coordinator's (``**`` segment globs, and every spelling the
    # attached profile folds onto a managed file).
    return rel if volume._matches_managed(rel) else None


def _make_open_wrapper(state: _ShimState) -> Callable:
    volume, original_open, writers = state.volume, state.original_open, state.writers

    def coherent_open(file, mode="r", *args, **kwargs):
        rel = _managed_rel(volume, file)
        if rel is None:
            return original_open(file, mode, *args, **kwargs)
        # Demo-grade: only plain read / truncating-write are mediated. Append,
        # update ("+"), and exclusive ("x") modes delegate unchanged.
        if "+" in mode or "a" in mode or "x" in mode:
            return original_open(file, mode, *args, **kwargs)
        if "w" in mode:
            if "b" in mode:
                writer: _CommitOnCloseMixin = _CoherentBytesWriter(volume, rel)
            else:
                writer = _CoherentTextWriter(volume, rel, kwargs.get("encoding") or "utf-8")
            writers.add(writer)
            return writer
        if "r" in mode:
            # Register the SHARED view (raises FileNotFoundError if missing, like
            # open()), then return a real handle over the same on-disk bytes.
            volume.read(rel)
            return original_open(file, mode, *args, **kwargs)
        return original_open(file, mode, *args, **kwargs)

    return coherent_open


def install(
    root: str | os.PathLike[str],
    *,
    managed: tuple[str, ...] = (),
    on_error: Literal["strict", "degrade"] = "strict",
    on_stale_read: Literal["allow", "raise"] = "allow",
    on_stale_write: Literal["allow", "raise"] = "raise",
    config: LifecycleConfig | None = None,
    bind_host: str = "127.0.0.1",
) -> CoherentVolume:
    """Patch ``builtins.open`` + ``io.open`` to route managed-path opens through
    a process-singleton :class:`CoherentVolume`. Idempotent — a second call
    returns the already-installed volume (one workspace per process in v1).
    When that volume was closed, by its own ``close()`` or a ``with`` block,
    this raises :class:`~ccs.core.exceptions.CoherenceError` instead, and
    managed opens keep raising, until :func:`uninstall` removes the shim: a
    replacement here would leave an enclosing :func:`coherent_workspace` with
    no shim once the replacing block ends. Reverse with :func:`uninstall`,
    which also closes the volume, or use the :func:`coherent_workspace`
    context manager. Opt-in and demo-grade — see the coverage matrix above.
    """
    global _shim_state
    if _shim_state is not None:
        if _shim_state.volume.closed:
            raise CoherenceError(_SHIM_VOLUME_CLOSED_MESSAGE)
        return _shim_state.volume
    volume = CoherentVolume(
        root, managed=managed, on_error=on_error, on_stale_read=on_stale_read,
        on_stale_write=on_stale_write, config=config, bind_host=bind_host,
    )
    original_open = builtins.open  # is io.open (same object) at install time
    state = _ShimState(volume, original_open)
    wrapper = _make_open_wrapper(state)
    builtins.open = wrapper  # type: ignore[assignment]
    io.open = wrapper  # type: ignore[assignment]  # pathlib routes here, not builtins.open
    _shim_state = state
    return volume


def _retire_shim() -> _ShimState | None:
    """Put the original ``builtins.open`` / ``io.open`` back, clear the shim and
    name every writer still open; the state it cleared, or ``None`` when no
    shim was installed. The caller closes the volume."""
    global _shim_state
    state = _shim_state
    if state is None:
        return None
    builtins.open = state.original_open  # type: ignore[assignment]
    io.open = state.original_open  # type: ignore[assignment]
    _shim_state = None
    state.warn_open_writers()
    return state


def uninstall() -> None:
    """Restore the original ``builtins.open`` / ``io.open``, then close the
    volume :func:`install` returned (see :meth:`CoherentVolume.close`), so its
    write grants are given back. Idempotent: with nothing installed it does
    nothing. ``open()`` is restored before the close, so a close that raises
    leaves no shim behind; call the volume's ``close()`` to send it again. A
    managed file still open for writing is named in a warning: closing it later
    raises and writes nothing."""
    state = _retire_shim()
    if state is not None:
        state.volume.close()


@contextlib.contextmanager
def coherent_workspace(
    root: str | os.PathLike[str],
    *,
    managed: tuple[str, ...] = (),
    on_error: Literal["strict", "degrade"] = "strict",
    on_stale_read: Literal["allow", "raise"] = "allow",
    on_stale_write: Literal["allow", "raise"] = "raise",
    config: LifecycleConfig | None = None,
    bind_host: str = "127.0.0.1",
) -> Iterator[CoherentVolume]:
    """Context manager wrapping :func:`install`/:func:`uninstall`; yields the
    process-singleton :class:`CoherentVolume`. Guarantees the ``open()`` patch is
    reversed on exit even if the body raises, and closes the volume on exit
    (see :meth:`CoherentVolume.close`), so its write grants are given back and
    using it afterwards raises. When the body raised, a close that fails is
    logged and the body's error propagates. A managed file still open for
    writing at exit is named in a warning: close such files inside the block.

    Reentrant-safe: if a shim is already installed (e.g. a nested
    ``coherent_workspace``), this yields the existing volume and neither
    uninstalls nor closes on exit — the outer context owns both. Over a shim
    whose volume was closed, entering raises, as :func:`install` does.
    """
    already_installed = _shim_state is not None
    volume = install(
        root, managed=managed, on_error=on_error, on_stale_read=on_stale_read,
        on_stale_write=on_stale_write, config=config, bind_host=bind_host,
    )
    try:
        yield volume
    except BaseException:
        if not already_installed:
            _retire_shim()
            volume._close_while_unwinding()
        raise
    else:
        if not already_installed:
            uninstall()
