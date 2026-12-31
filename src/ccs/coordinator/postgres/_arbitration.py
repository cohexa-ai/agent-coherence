# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The binding's arbitration family: the optimistic commits (one artifact,
one artifact under a basis, a batch), the pessimistic persist, and the state
transitions, each one call to one of the store's functions. A commit the store
refused fires this process's conflict callbacks once its answer is back, and the
store is asked about one whose answer was lost (``_lost_commit``). Every
commit takes the coordinator epoch it names as ``epoch_claim``; without one it
names none and none is required of it."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from typing import Any
from uuid import UUID, uuid4

from ccs.coordinator.postgres._counters import _CounterMixin
from ccs.coordinator.postgres._lost_commit import _Commit, _Landed, _LostCommitMixin
from ccs.coordinator.postgres._vocab import (
    OUTCOME_BASIS_MOVED,
    OUTCOME_CAS_UNISSUABLE,
    OUTCOME_CORRUPTION,
    OUTCOME_EPOCH_REQUIRED,
    OUTCOME_EPOCH_STALE,
    OUTCOME_NOT_HELD,
    OUTCOME_OTHER_HOLDER,
    OUTCOME_STALE_READ_GENERATION,
    OUTCOME_VERSION_MISMATCH,
    OUTCOME_WIN,
)
from ccs.coordinator.postgres._wire import _key, _require_int, _unknown_outcome
from ccs.coordinator.registry_protocol import (
    CLAIM_CAPTURE_TRIGGERS,
    COMMIT_TRIGGER,
    EPOCH_BUMP_TRIGGERS,
    SWEEP_RECLAIM_TRIGGERS,
    BasisCasResult,
    BasisMoved,
    BasisRow,
    CasResult,
    MultiCasResult,
    basis_comparands,
    refusal_with_generation_pair,
    require_basis_bindable,
)
from ccs.core.basis import canonical_registration
from ccs.core.exceptions import (
    COMMIT_UNCONFIRMED_REASON,
    STALE_READ_GENERATION_REASON,
    CasUnissuable,
    CommitNotAllowed,
    CommitUnconfirmed,
    OtherHolder,
    StaleReadGeneration,
)
from ccs.core.states import MESIState, TransientState
from ccs.core.types import (
    Artifact,
    CasCorruption,
    CommitAllEntry,
    ConflictDetail,
    EpochClaim,
    MultiCommitConflict,
    MultiCommitResult,
)

_SQL_BASIS_ROWS = (
    "SELECT artifact_id, name, version, content_hash FROM {sch}.artifacts "
    "WHERE tenant_id = %s AND (artifact_id = ANY(%s) OR name = ANY(%s))"
)

_CALL_SET_AGENT_STATE = (
    "SELECT outcome, holder, captured_generation, owner_gen "
    "FROM {sch}.set_agent_state(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
)
_CALL_SET_TRANSIENT = "SELECT {sch}.set_agent_transient(%s, %s, %s, %s, %s)"
_CALL_PERSIST = (
    "SELECT outcome, captured_generation, owner_gen "
    "FROM {sch}.persist_artifact(%s, %s, %s, %s, %s, %s, %s, %s, %s)"
)
_CALL_CLEAR_TRANSIENT = "SELECT {sch}.clear_agent_transient(%s, %s, %s)"
_CALL_COMMIT_IF_BASIS = (
    "SELECT outcome, current_version, captured_generation, owner_gen, invalidated, "
    "artifact_name, artifact_size_tokens, store_epoch, moved_ids, moved_versions "
    "FROM {sch}.commit_cas_if_basis(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
)
_CALL_COMMIT_ALL = (
    "SELECT member, outcome, current_version, captured_generation, owner_gen, invalidated, store_epoch "
    "FROM {sch}.commit_all(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
)
_CALL_COMMIT_CAS = (
    "SELECT outcome, current_version, captured_generation, owner_gen, invalidated, "
    "artifact_name, artifact_size_tokens, store_epoch "
    "FROM {sch}.commit_cas(%s, %s, %s, %s, %s, %s, %s, %s, %s)"
)

# The field a refused coordinator epoch is named by, and what is sent for a text
# the driver cannot send, which is no number either.
_EPOCH_COMPARAND = "epoch_token"
_NO_NUMBER = "not a number"


def _epoch_params(claim: EpochClaim | None) -> tuple[str | None, bool]:
    """What a commit sends for the coordinator epoch it names and for whether
    one is required. The text goes as it is: the store says what is a number,
    after its other checks."""
    if claim is None:
        return None, False
    token = claim.token
    if token is not None and not (isinstance(token, str) and token.isascii() and "\0" not in token):
        token = _NO_NUMBER
    return token, claim.required is not False


@dataclass(frozen=True)
class _CasWrite:
    """An optimistic commit's request, checked before anything is sent."""

    expected_version: int
    content_hash: str
    size_tokens: int | None
    epoch_claim: EpochClaim | None = None

    def __post_init__(self) -> None:
        _require_int("expected_version", self.expected_version)
        if self.size_tokens is not None:
            _require_int("size_tokens", self.size_tokens)
        if not isinstance(self.content_hash, str):
            raise ValueError(f"content_hash must be a string, not {self.content_hash!r}")


_EPOCH_REFUSALS = frozenset({OUTCOME_EPOCH_REQUIRED, OUTCOME_EPOCH_STALE})
_REFUSALS = _EPOCH_REFUSALS | {OUTCOME_VERSION_MISMATCH, OUTCOME_OTHER_HOLDER, OUTCOME_STALE_READ_GENERATION}


@dataclass(frozen=True)
class _Seen:
    """What the store read of an artifact when it refused a commit of it."""

    version: int
    captured_generation: int | None
    owner_generation: int
    epoch: int | None


def _conflict(outcome: str, seen: _Seen, claim: EpochClaim | None) -> ConflictDetail:
    """A refusal with the pair it was decided on and, when the coordinator
    epoch decided it, the two numbers."""
    pair = seen.captured_generation, seen.owner_generation
    refusal = refusal_with_generation_pair(outcome, seen.version, pair)
    if outcome not in _EPOCH_REFUSALS:
        return refusal
    return replace(refusal, named_epoch=claim.token if claim else None, store_epoch=str(seen.epoch))


def _cas_result(artifact_id: UUID, row: tuple[Any, ...], write: _CasWrite) -> CasResult:
    """The shipped outcome of one arbitration row: the won artifact and the
    agents it invalidated, a refusal carrying what decided it, or corruption.
    A number the store cannot have given out raises."""
    outcome, current, captured, owner, invalidated, name, size_tokens, epoch = row
    if outcome == OUTCOME_WIN:
        artifact = Artifact(
            id=UUID(hex=_key(artifact_id)),
            name=name,
            version=current,
            content_hash=write.content_hash,
            size_tokens=size_tokens,
        )
        return artifact, [UUID(hex=agent) for agent in invalidated]
    if outcome == OUTCOME_CORRUPTION:
        return CasCorruption(current)
    if outcome in _REFUSALS:
        return _conflict(outcome, _Seen(current, captured, owner, epoch), write.epoch_claim)
    if outcome == OUTCOME_CAS_UNISSUABLE:
        raise CasUnissuable(artifact_id, _EPOCH_COMPARAND)
    raise _unknown_outcome(outcome)


@dataclass(frozen=True)
class _TransitionFlags:
    """What a transition's trigger means, decided here from the shipped
    trigger sets and passed with each call, so the store keeps no copy of
    them. A sweep, a write grant and the commit under one are the exceptions:
    each is decided in the store, which holds what its own triggers mean
    (``_vocab._sweep_trigger_rows``, ``_ddl_writes``)."""

    bumps_epoch: bool
    reclaims: bool
    captures_claim: bool
    promotes_commit: bool

    @classmethod
    def for_trigger(cls, trigger: str) -> _TransitionFlags:
        return cls(
            bumps_epoch=trigger in EPOCH_BUMP_TRIGGERS,
            reclaims=trigger in SWEEP_RECLAIM_TRIGGERS,
            captures_claim=trigger in CLAIM_CAPTURE_TRIGGERS,
            promotes_commit=trigger == COMMIT_TRIGGER,
        )


def _transition_refusal(artifact_id: UUID, agent_id: UUID, row: tuple[Any, ...]) -> Exception | None:
    """The typed refusal of one transition row, or None for a win."""
    outcome, holder, _captured, _owner = row
    if outcome == OUTCOME_WIN:
        return None
    if outcome == OUTCOME_OTHER_HOLDER:
        return OtherHolder(artifact_id, UUID(hex=holder) if holder else None)
    if outcome == OUTCOME_NOT_HELD:
        # Only a commit's promotion is refused this way, and a caller that
        # commits in several calls promotes after its persist landed: "nothing
        # landed" would be false.
        return CommitUnconfirmed(
            f"{COMMIT_UNCONFIRMED_REASON} agent={agent_id} artifact={artifact_id} "
            "(the write grant changed before the promotion)"
        )
    return _unknown_outcome(outcome)


def _stale_read_generation(artifact_id: UUID, agent_id: UUID | None, pair: tuple[int, int]) -> StaleReadGeneration:
    """The fence's refusal of a commit, with the pair the store compared."""
    captured, owner = pair
    return StaleReadGeneration(
        f"{STALE_READ_GENERATION_REASON} agent={agent_id} artifact={artifact_id} "
        f"read_gen={captured} owner_gen={owner}",
        captured_generation=captured,
        owner_generation=owner,
    )


def _persist_refusal(artifact_id: UUID, agent_id: UUID | None, row: tuple[Any, ...]) -> Exception | None:
    """The typed refusal of one persist row, or None when it landed."""
    outcome, captured, owner = row
    if outcome == OUTCOME_WIN:
        return None
    if outcome == OUTCOME_STALE_READ_GENERATION:
        return _stale_read_generation(artifact_id, agent_id, (captured, owner))
    if outcome == OUTCOME_NOT_HELD:
        return CommitNotAllowed(
            f"commit_not_allowed agent={agent_id} artifact={artifact_id} (write grant revoked)",
            captured_generation=captured,
            owner_generation=owner,
        )
    return _unknown_outcome(outcome)


def _multi_result(
    members: Mapping[str, UUID], rows: list[tuple[Any, ...]], claim: EpochClaim | None
) -> MultiCasResult:
    """The shipped outcome of a batch: corruption outranks every refusal, any
    refusal refuses the batch, and otherwise every member won. A coordinator
    epoch the store cannot have given out raises, for all of them."""
    refusals = {}
    versions, invalidated = {}, {}
    for member, outcome, current, captured, owner, peers, epoch in rows:
        artifact_id = members[member]
        if outcome == OUTCOME_CORRUPTION:
            return CasCorruption(current)
        if outcome == OUTCOME_WIN:
            versions[artifact_id] = current
            if peers:
                invalidated[artifact_id] = tuple(UUID(hex=agent) for agent in peers)
        elif outcome in _REFUSALS:
            refusals[artifact_id] = _conflict(outcome, _Seen(current, captured, owner, epoch), claim)
        elif outcome == OUTCOME_CAS_UNISSUABLE:
            raise CasUnissuable(tuple(members.values()), _EPOCH_COMPARAND)
        else:
            raise _unknown_outcome(outcome)
    if refusals:
        return MultiCommitConflict(per_artifact=refusals)
    return MultiCommitResult(versions=versions, invalidated=invalidated)


def _won_row(landed: _Landed, size_tokens: int | None) -> tuple[Any, ...]:
    """The row the store answers a won compare-and-swap with, for one that
    landed unheard."""
    size = landed.size_tokens if size_tokens is None else size_tokens
    return (OUTCOME_WIN, landed.version, None, None, landed.ended, landed.name, size, None)


def _won_member(landed: _Landed) -> tuple[Any, ...]:
    """The same for one member of a batch."""
    return (landed.artifact, OUTCOME_WIN, landed.version, None, None, landed.ended, None)


class _ArbitrationMixin(_LostCommitMixin, _CounterMixin):
    """The commits, the persist and the transitions."""

    # -- commits ----------------------------------------------------------------

    def commit_cas(
        self,
        artifact_id: UUID,
        agent_id: UUID,
        *,
        expected_version: int,
        content_hash: str,
        size_tokens: int | None = None,
        content: bytes | str | None = None,
        tick: int = 0,
        trigger: str = "commit_cas",
        epoch_claim: EpochClaim | None = None,
    ) -> CasResult:
        """One optimistic commit, arbitrated by the store in one call: the
        version, another agent's write grant, the committer's fence claim and
        the coordinator epoch it names, in that order after corruption. A win
        invalidates every other copy and leaves the committer SHARED; a refusal
        carries the pair that decided it, or the two numbers. An epoch the
        store cannot have given out raises ``CasUnissuable``. The store counts
        a refusal in the same call, and the conflict callbacks fire once it is
        back. ``content``, ``tick`` and ``trigger`` are accepted and unused:
        the store keeps hashes, not bodies, and keeps no state log."""
        write = _CasWrite(expected_version, content_hash, size_tokens, epoch_claim)
        target, agent, epoch = _key(artifact_id), _key(agent_id), _epoch_params(epoch_claim)
        (row,) = self._commit(
            _Commit(
                _CALL_COMMIT_CAS, artifact_id, agent, {target: write.expected_version},
                lambda tokens: (target, agent, write.expected_version, content_hash, *tokens, size_tokens, *epoch),
                lambda landed: _won_row(landed, size_tokens),
            )
        )
        return self._fire_if_refused(artifact_id, agent_id, _cas_result(artifact_id, row, write))

    def _fire_if_refused(self, artifact_id: UUID, agent_id: UUID, result: CasResult) -> CasResult:
        """``result``, after firing this process's conflict callbacks when it is
        a refusal: one rule for the single and the basis commit."""
        if isinstance(result, ConflictDetail):
            self._fire_conflict_callbacks([(artifact_id, agent_id, result.reason)])
        return result

    def commit_cas_if_basis(
        self,
        basis: Mapping[UUID, int],
        artifact_id: UUID,
        agent_id: UUID,
        *,
        expected_version: int,
        content_hash: str,
        size_tokens: int | None = None,
        content: bytes | str | None = None,
        tick: int = 0,
        trigger: str = "commit_cas",
        epoch_claim: EpochClaim | None = None,
    ) -> BasisCasResult:
        """``commit_cas`` on the target only while every basis id, and the
        target at ``expected_version``, is unchanged, compared in the same
        call under the anchors of all of them. Any moved or vanished id
        returns ``BasisMoved`` naming every one, and nothing is written or
        counted, whatever epoch the commit names; otherwise the target's
        refusal is counted and fires the conflict callbacks as
        ``commit_cas``'s does."""
        write = _CasWrite(expected_version, content_hash, size_tokens, epoch_claim)
        comparands = basis_comparands(basis, artifact_id, write.expected_version)
        keyed = {_key(member): _require_int("basis version", version) for member, version in comparands.items()}
        target, agent = _key(artifact_id), _key(agent_id)
        basis_and_epoch = (list(keyed), list(keyed.values()), *_epoch_params(epoch_claim))
        (row,) = self._commit(
            _Commit(
                _CALL_COMMIT_IF_BASIS, artifact_id, agent, {target: write.expected_version},
                lambda tokens: (
                    target, agent, write.expected_version, content_hash, *tokens, size_tokens, *basis_and_epoch
                ),
                lambda landed: _won_row(landed, size_tokens),
            )
        )
        if row[0] == OUTCOME_BASIS_MOVED:
            return BasisMoved(moved={UUID(hex=member): version for member, version in zip(row[8], row[9])})
        return self._fire_if_refused(artifact_id, agent_id, _cas_result(artifact_id, row[:8], write))

    def basis_rows(self, registrations: Iterable[str | UUID], names: Iterable[str]) -> list[BasisRow]:
        """Every row whose registration (its id, dashed) or exact name is
        asked, each once, in one tenant-scoped read."""
        row_ids = sorted({UUID(canonical_registration(value)).hex for value in registrations})
        wanted = sorted(set(names))
        require_basis_bindable(len(row_ids) + len(wanted))
        if not row_ids and not wanted:
            return []
        rows = self._read(_SQL_BASIS_ROWS, row_ids, wanted)
        return [
            BasisRow(
                artifact_id=UUID(hex=row_id),
                name=name,
                version=version,
                registration=str(UUID(hex=row_id)),
                content_hash=content_hash or None,
            )
            for row_id, name, version, content_hash in rows
        ]

    def commit_all(
        self,
        agent_id: UUID,
        writes: Mapping[UUID, CommitAllEntry],
        *,
        tick: int = 0,
        trigger: str = "commit_all",
        epoch_claim: EpochClaim | None = None,
    ) -> MultiCasResult:
        """Commit every member or none, in one call: the store takes the
        members' anchors in one shared order, decides each member as
        ``commit_cas`` does, and applies all of them only when none was
        refused. The batch names one coordinator epoch, compared once every
        member has passed its own checks, and all of them carry that refusal.
        A refused batch counts each refused member, and fires the conflict
        callbacks for each once it is back; a corrupt one counts nothing.
        ``tick`` and ``trigger`` are accepted and unused."""
        if not writes:
            raise ValueError("commit_all needs at least one write")
        members = {_key(artifact_id): UUID(hex=_key(artifact_id)) for artifact_id in writes}
        checked = [
            _CasWrite(entry.expected_version, entry.content_hash, entry.size_tokens) for entry in writes.values()
        ]
        versions = [write.expected_version for write in checked]
        asked = (
            _key(agent_id),
            list(members),
            versions,
            [write.content_hash for write in checked],
            [write.size_tokens for write in checked],
        )
        new_and_epoch = ([bool(entry.must_be_new) for entry in writes.values()], *_epoch_params(epoch_claim))
        rows = self._commit(
            _Commit(
                _CALL_COMMIT_ALL, sorted(members.values()), agent_id, dict(zip(members, versions, strict=True)),
                lambda tokens: (*asked, tokens, *new_and_epoch),
                _won_member,
            )
        )
        result = _multi_result(members, rows, epoch_claim)
        if isinstance(result, MultiCommitConflict):
            refused = result.per_artifact.items()
            self._fire_conflict_callbacks((member, agent_id, detail.reason) for member, detail in refused)
        return result

    def set_artifact_and_content(
        self,
        artifact_id: UUID,
        artifact: Artifact,
        content: str,
        *,
        last_writer: UUID | None = None,
        fence_agent_id: UUID | None = None,
    ) -> None:
        """Persist the artifact as given, in one call. With ``fence_agent_id``
        the store first applies the read-generation fence, raising
        ``StaleReadGeneration`` with the pair it compared, then refuses an
        agent whose write grant another writer revoked with
        ``CommitNotAllowed``; neither writes anything. ``content`` is accepted
        and unused: the store keeps the hash, not the body. A missing artifact
        raises ``KeyError``."""
        size = None if artifact.size_tokens is None else _require_int("size_tokens", artifact.size_tokens)
        params = (
            _key(artifact_id),
            None if fence_agent_id is None else _key(fence_agent_id),
            artifact.name,
            _require_int("version", artifact.version),
            artifact.content_hash,
            size,
            None if last_writer is None else _key(last_writer),
            uuid4().hex,
        )
        (row,) = self._mutate(_CALL_PERSIST, artifact_id, params)
        refusal = _persist_refusal(artifact_id, fence_agent_id, row)
        if refusal is not None:
            raise refusal

    # -- transitions --------------------------------------------------------------

    def set_agent_state(
        self,
        artifact_id: UUID,
        agent_id: UUID,
        state: MESIState,
        *,
        trigger: str = "unknown",
        tick: int = 0,
        content_hash: str | None = None,
        observed: bool = True,
    ) -> None:
        """Move the agent to ``state`` in one call, with every rule the
        trigger carries applied by the store under the anchor. Raises
        ``OtherHolder`` when another agent holds the artifact for writing, and
        ``CommitUnconfirmed`` when a commit would promote an agent that no
        longer holds the artifact for writing, since the commit's persist ran
        first; neither changes anything.
        The store stamps a grant's and a reclaim's time with its own clock:
        ``tick`` is checked and not stored. ``content_hash`` is accepted and
        unused: this registry keeps no state log."""
        flags = _TransitionFlags.for_trigger(trigger)
        params = (
            _key(artifact_id),
            _key(agent_id),
            MESIState(state).name,
            trigger,
            _require_int("tick", tick),
            flags.bumps_epoch,
            flags.reclaims,
            flags.captures_claim,
            flags.promotes_commit,
            bool(observed),
        )
        (row,) = self._mutate(_CALL_SET_AGENT_STATE, artifact_id, params)
        refusal = _transition_refusal(artifact_id, agent_id, row)
        if refusal is not None:
            raise refusal

    def set_agent_transient(
        self, artifact_id: UUID, agent_id: UUID, transient_state: TransientState, *, entered_tick: int
    ) -> None:
        """Mark the agent's in-flight transition, stamped with the store's
        clock: ``entered_tick`` is checked and not stored. Creates an INVALID
        row when the agent has none. KeyError when the artifact does not
        exist."""
        name = TransientState(transient_state).name
        params = (_key(artifact_id), _key(agent_id), name, _require_int("entered_tick", entered_tick))
        self._mutate(_CALL_SET_TRANSIENT, artifact_id, params)

    def clear_agent_transient(self, artifact_id: UUID, agent_id: UUID) -> None:
        """Clear the agent's transient; a missing artifact or row changes nothing."""
        self._mutate(_CALL_CLEAR_TRANSIENT, artifact_id, (_key(artifact_id), _key(agent_id)))
