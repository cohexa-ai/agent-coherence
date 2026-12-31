# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Teeth for the three scenarios about the coordinator epoch a commit names.

No shipped registry on a file or in memory compares the number, so the stand-in
for a store that does is a SQLite registry with its number in a second file. It
holds that file's write lock from its compare to the end of its commit, which
makes the two one step, and passes all three scenarios. Each stub below it gets
one thing wrong. The scenario for that thing MUST FAIL it with a message that
names it, and the scenarios about other things still pass it.
"""

from __future__ import annotations

import sqlite3
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from uuid import UUID

import pytest

from ccs.coordinator.registry_protocol import HeldCommitRequest
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.coordinator.store_steps import StoreStepUnavailable, epoch_refusal
from ccs.core.exceptions import (
    CAS_UNISSUABLE_REASON,
    EPOCH_STALE_REASON,
    CasRetryable,
    CasUnissuable,
    EpochRefused,
)
from ccs.core.types import CommitAllEntry, EpochClaim
from ccs.testing.backend_conformance import kit


class _FileComparesTheEpoch(SqliteArtifactRegistry):
    """Compares in the step that commits, after every other check."""

    compares_coordinator_epoch = True
    one_step_operations = frozenset({"commit_held"})

    def __init__(self, path: Path) -> None:
        super().__init__(path)
        numbers = path.with_suffix(".epoch")
        self._numbers = sqlite3.connect(numbers, timeout=30, isolation_level=None, check_same_thread=False)
        self._numbers.execute("PRAGMA journal_mode = WAL")  # a reader holds no writer off
        self._numbers.execute("CREATE TABLE IF NOT EXISTS epoch (number INTEGER NOT NULL)")
        self._numbers.execute("INSERT INTO epoch SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM epoch)")

    def close(self) -> None:
        self._numbers.close()
        super().close()

    def current_epoch(self) -> str:
        return str(self._numbers.execute("SELECT number FROM epoch").fetchone()[0])

    def advance_epoch(self, reason: str) -> str:
        with self._step():
            self._numbers.execute("UPDATE epoch SET number = number + 1")
            return self.current_epoch()

    @contextmanager
    def _step(self) -> Iterator[None]:
        self._numbers.execute("BEGIN IMMEDIATE")
        try:
            yield
        finally:
            self._numbers.execute("COMMIT")

    def _why_refused(self, claim: EpochClaim, number: str) -> str | None:
        return epoch_refusal(claim, number)

    def _compare(self, claim: EpochClaim | None) -> None:
        claim, number = claim or EpochClaim(), self.current_epoch()
        reason = self._why_refused(claim, number)
        if reason == CAS_UNISSUABLE_REASON:
            raise CasUnissuable(None, "epoch_token")
        if reason is not None:
            raise EpochRefused(reason, named_epoch=claim.token, store_epoch=number)

    def _commit(self, at: tuple[UUID, int], claim: EpochClaim | None, land: Callable[[], object]) -> object:
        with self._step():
            if self.get_artifact(at[0]).version == at[1]:
                self._compare(claim)
            return land()

    def commit_cas(self, artifact_id: UUID, *args: object, epoch_claim: EpochClaim | None = None, **cas: object):
        land = partial(super().commit_cas, artifact_id, *args, **cas)
        return self._commit((artifact_id, cas["expected_version"]), epoch_claim, land)

    def commit_cas_if_basis(
        self, basis: object, artifact_id: UUID, *args: object, epoch_claim: EpochClaim | None = None, **cas: object
    ):
        land = partial(super().commit_cas_if_basis, basis, artifact_id, *args, **cas)
        return self._commit((artifact_id, cas["expected_version"]), epoch_claim, land)

    def commit_all(
        self, agent_id: UUID, writes: dict[UUID, CommitAllEntry], *, epoch_claim: EpochClaim | None = None
    ):
        ((artifact_id, entry),) = writes.items()
        land = partial(super().commit_all, agent_id, writes)
        return self._commit((artifact_id, entry.expected_version), epoch_claim, land)

    def commit_held(self, request: HeldCommitRequest, *, epoch_claim: EpochClaim | None = None):
        land = partial(
            super().commit_cas, request.artifact_id, request.agent_id,
            expected_version=request.expected_version, content_hash=request.content_hash,
        )
        return self._commit((request.artifact_id, request.expected_version), epoch_claim, land)


class _ComparesNothing(_FileComparesTheEpoch):
    """Declares the compare and lands every commit."""

    def _why_refused(self, claim: EpochClaim, number: str) -> str | None:
        return None


class _AdmitsAnOldNumber(_FileComparesTheEpoch):
    """Keeps a number that rises and never compares it for age."""

    def _why_refused(self, claim: EpochClaim, number: str) -> str | None:
        reason = super()._why_refused(claim, number)
        return None if reason == EPOCH_STALE_REASON else reason


class _AdmitsNone(_FileComparesTheEpoch):
    """Lands a commit without a number where one is required."""

    def _why_refused(self, claim: EpochClaim, number: str) -> str | None:
        return None if claim.token is None else super()._why_refused(claim, number)


class _AlwaysRequires(_FileComparesTheEpoch):
    """Refuses the commit of a client on the coordinator's own machine."""

    def _why_refused(self, claim: EpochClaim, number: str) -> str | None:
        return super()._why_refused(EpochClaim(claim.token, required=True), number)


class _AdmitsANumberAboveItsOwn(_FileComparesTheEpoch):
    def _why_refused(self, claim: EpochClaim, number: str) -> str | None:
        ahead = (claim.token or "").isdecimal() and len(claim.token or "") < 19 and int(claim.token or 0) > int(number)
        return None if ahead else super()._why_refused(claim, number)


class _CallsAnotherStoresLabelOld(_FileComparesTheEpoch):
    def _why_refused(self, claim: EpochClaim, number: str) -> str | None:
        reason = super()._why_refused(claim, number)
        return EPOCH_STALE_REASON if reason == CAS_UNISSUABLE_REASON else reason


class _ComparesBeforeItsStep(_FileComparesTheEpoch):
    """Compares in one transaction and commits in the next. A long pause
    between the two stands for a busy machine."""

    pause_sec = 0.02

    def _commit(self, at: tuple[UUID, int], claim: EpochClaim | None, land: Callable[[], object]) -> object:
        if self.get_artifact(at[0]).version == at[1]:
            self._compare(claim)
        time.sleep(self.pause_sec)
        return land()


class _DoesNotWaitForAnAdvance(_FileComparesTheEpoch):
    """Compares and commits in one transaction, which holds no advance off."""

    def _commit(self, at: tuple[UUID, int], claim: EpochClaim | None, land: Callable[[], object]) -> object:
        self._numbers.execute("BEGIN")
        try:
            if self.get_artifact(at[0]).version == at[1]:
                self._compare(claim)
            time.sleep(0.02)
            return land()
        finally:
            self._numbers.execute("COMMIT")


class _ComparesFirstInCas(_FileComparesTheEpoch):
    """Refuses over the number what is refused for its version too, in one of
    the four calls. The three below do it in one of the others."""

    def commit_cas(self, *args: object, epoch_claim: EpochClaim | None = None, **cas: object):
        self._compare(epoch_claim)
        return super().commit_cas(*args, epoch_claim=epoch_claim, **cas)


class _ComparesFirstInBasis(_FileComparesTheEpoch):
    def commit_cas_if_basis(self, *args: object, epoch_claim: EpochClaim | None = None, **cas: object):
        self._compare(epoch_claim)
        return super().commit_cas_if_basis(*args, epoch_claim=epoch_claim, **cas)


class _ComparesFirstInBatch(_FileComparesTheEpoch):
    def commit_all(self, *args: object, epoch_claim: EpochClaim | None = None):
        self._compare(epoch_claim)
        return super().commit_all(*args, epoch_claim=epoch_claim)


class _ComparesFirstWhenHeld(_FileComparesTheEpoch):
    def commit_held(self, request: HeldCommitRequest, *, epoch_claim: EpochClaim | None = None):
        self._compare(epoch_claim)
        return super().commit_held(request, epoch_claim=epoch_claim)


class _TellsTheOperatorToRepeat(_FileComparesTheEpoch):
    """Answers every other advance with "nothing changed, send it again"."""

    _asked = 0

    def advance_epoch(self, reason: str) -> str:
        self._asked += 1
        if self._asked % 2:
            raise CasRetryable(None, "55P03")
        return super().advance_epoch(reason)


class _TakesNoHeldCommit(_FileComparesTheEpoch):
    """Compares in all four calls, and does not say that it takes the fourth."""

    one_step_operations = frozenset()


class _RemembersItsNumber(_FileComparesTheEpoch):
    """Answers the number of its own bind until it advances itself."""

    _bound: str | None = None

    def current_epoch(self) -> str:
        self._bound = self._bound or super().current_epoch()
        return self._bound

    def advance_epoch(self, reason: str) -> str:
        super().advance_epoch(reason)
        self._bound = None
        return self.current_epoch()


class _LandsAndRefuses(_FileComparesTheEpoch):
    """Raises the refusal once the commit is done."""

    def _commit(self, at: tuple[UUID, int], claim: EpochClaim | None, land: Callable[[], object]) -> object:
        with self._step():
            answer = land()
            self._compare(claim)
            return answer


def _open(registry_class: type[_FileComparesTheEpoch], path: Path) -> _FileComparesTheEpoch:
    """A handle on the file from any process, beside the test's own."""
    with kit._without_the_single_writer_lock():  # noqa: SLF001 - two handles on one file
        return registry_class(path)


@dataclass
class _Store:
    """The factory of one stub class, over one file."""

    registry_class: type[_FileComparesTheEpoch]
    path: Path
    opened: list[_FileComparesTheEpoch] = field(default_factory=list)

    @property
    def open_registry(self) -> Callable[[], _FileComparesTheEpoch]:
        return partial(_open, self.registry_class, self.path)

    def __call__(self) -> _FileComparesTheEpoch:
        self.opened.append(self.open_registry())
        return self.opened[-1]


def _stale(store: _Store | kit.SqliteFactory) -> None:
    kit.assert_epoch_stale_rejected_inside_step(store, getattr(store, "open_registry", store))


_ABSENT, _UNISSUABLE = kit.assert_absent_epoch_rejected_on_routed_write, kit.assert_unissuable_comparand_is_rejected
_SCENARIOS = {"stale": _stale, "absent": _ABSENT, "unissuable": _UNISSUABLE}


@pytest.fixture
def run(tmp_path: Path) -> Iterator[Callable[[type[_FileComparesTheEpoch], str], None]]:
    """Run one scenario on one stub, its handles closed at the end."""
    opened: list[_FileComparesTheEpoch] = []

    def scenario(stub: type[_FileComparesTheEpoch], name: str) -> None:
        _SCENARIOS[name](_Store(stub, tmp_path / f"{name}.db", opened))

    yield scenario
    for registry in opened:
        registry.close()


@pytest.mark.parametrize("scenario", _SCENARIOS)
def test_a_store_that_compares_in_the_step_that_commits_passes(run: Callable[..., None], scenario: str) -> None:
    """So what fails below is what each stub gets wrong."""
    run(_FileComparesTheEpoch, scenario)


@pytest.mark.parametrize(
    ("stub", "scenario", "found"),
    [
        (_ComparesNothing, "stale", "answered 2, not .*epoch_stale"),
        (_ComparesNothing, "absent", "answered 2, not .*epoch_required"),
        (_ComparesNothing, "unissuable", "answered 2, not .*cas_unissuable"),
        (_AdmitsAnOldNumber, "stale", "answered 2, not .*epoch_stale"),
        (_ComparesBeforeItsStep, "stale", "landed after an advance it did not take into account"),
        (_DoesNotWaitForAnAdvance, "stale", "landed after an advance it did not take into account"),
        (_ComparesFirstInCas, "stale", "a commit_cas off an old version .*the epoch is compared last"),
        (_ComparesFirstInBasis, "stale", "a commit_cas_if_basis off an old version .*the epoch is compared last"),
        (_ComparesFirstInBatch, "stale", "a commit_all off an old version .*the epoch is compared last"),
        (_ComparesFirstWhenHeld, "stale", "a commit_held off an old version .*the epoch is compared last"),
        (_RemembersItsNumber, "stale", "after another process advanced the store"),
        (_LandsAndRefuses, "stale", "refused with epoch_stale changed"),
        (_AdmitsNone, "absent", "answered 2, not .*epoch_required"),
        (_AlwaysRequires, "absent", "where no number is required"),
        (_AdmitsANumberAboveItsOwn, "unissuable", "answered 2, not .*cas_unissuable"),
        (_CallsAnotherStoresLabelOld, "unissuable", "epoch_stale.*, not .*cas_unissuable"),
    ],
)
def test_a_store_that_gets_the_compare_wrong_fails_the_kit(
    run: Callable[..., None], stub: type[_FileComparesTheEpoch], scenario: str, found: str
) -> None:
    with pytest.raises(AssertionError, match=f"(?s){found}"):
        run(stub, scenario)


@pytest.mark.parametrize(
    ("stub", "scenario"),
    [
        (_AdmitsAnOldNumber, "absent"), (_AdmitsAnOldNumber, "unissuable"),
        (_ComparesBeforeItsStep, "absent"), (_DoesNotWaitForAnAdvance, "absent"),
        (_AdmitsNone, "stale"), (_AdmitsNone, "unissuable"),
        (_AlwaysRequires, "stale"), (_AlwaysRequires, "unissuable"),
        (_AdmitsANumberAboveItsOwn, "stale"), (_AdmitsANumberAboveItsOwn, "absent"),
        (_CallsAnotherStoresLabelOld, "stale"), (_CallsAnotherStoresLabelOld, "absent"),
        (_TellsTheOperatorToRepeat, "stale"),
    ],
)
def test_a_stub_passes_the_scenarios_about_what_it_gets_right(
    run: Callable[..., None], stub: type[_FileComparesTheEpoch], scenario: str
) -> None:
    run(stub, scenario)


def test_a_race_in_which_no_commit_met_an_advance_is_reported_as_one(
    run: Callable[..., None], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(kit, "_FILES_PER_CALL", 0)
    with pytest.raises(AssertionError, match="cannot tell: no commit met an advance"):
        run(_FileComparesTheEpoch, "stale")


def test_the_race_is_run_again_until_a_commit_meets_an_advance(
    run: Callable[..., None], monkeypatch: pytest.MonkeyPatch
) -> None:
    met = iter([0, 0, 1])
    monkeypatch.setattr(kit, "_commits_that_met_an_advance", lambda _commits, _open_registry: next(met))
    run(_FileComparesTheEpoch, "stale")
    assert list(met) == []


@pytest.mark.parametrize("scenario", _SCENARIOS)
def test_a_store_that_does_not_say_it_takes_a_held_commit_is_told_so(run: Callable[..., None], scenario: str) -> None:
    """The coordinator would refuse each commit under a grant on it."""
    with pytest.raises(StoreStepUnavailable, match="_TakesNoHeldCommit.*does not take commit_held in one call"):
        run(_TakesNoHeldCommit, scenario)


@pytest.mark.parametrize("scenario", _SCENARIOS)
def test_a_registry_that_does_not_declare_the_compare_is_told_so(scenario: str, tmp_path: Path) -> None:
    factory = kit.SqliteFactory(tmp_path)
    try:
        with pytest.raises(AssertionError, match="SqliteArtifactRegistry does not declare that its commits compare"):
            _SCENARIOS[scenario](factory)
    finally:
        factory.close_all()
