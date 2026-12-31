# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Teeth: a deliberately-degraded backend MUST FAIL the kit (plan Unit 5).

A conformance kit that every plausible implementation passes proves nothing. This
test builds a backend that is correct on the version-CAS leg but DROPS one leg of
the R9 atomic boundary — the grant arbitration — and asserts the kit's
single-writer-under-contention scenario CATCHES it. If the degraded stub ever
passed that scenario, the kit would be decorative; the assertion here is that it
does NOT (``pytest.raises(AssertionError)``), and that the failure message NAMES
the missing tuple element so a real backend author knows what they skipped.

The degraded stub (:class:`_GrantBlindRegistry`) wraps a real in-memory registry
and delegates EVERYTHING to it EXCEPT ``commit_cas``, which it reimplements as a
VERSION-ONLY compare-and-swap: it checks the artifact version but SKIPS the
``other_holder`` grant check that the real ``commit_cas`` performs in the same
atomic step. That is exactly the bug a naive "just do a version CAS in the
backend" implementation would ship — the version matches, so a version-only CAS
lets an OCC writer win while a pessimistic peer still holds MODIFIED, producing
TWO writers. The kit's single-writer scenario is written to isolate precisely
this leg (the OCC writer commits at the CORRECT version, so only the grant check
can stop it).

The MUST-MATCH scenarios that do NOT depend on the grant leg (pure version-CAS
arbitration, admit-on-absent, the fence staying sticky across a peer's fetch)
still PASS the stub — proving the teeth test fails the stub for the RIGHT reason
(the dropped grant leg), not because the stub is broken everywhere.

A third stub (:class:`_RearmingRegistry`) gives the peer-fetch scenario its
teeth: it delegates everything, but a requester's ``"fetch"`` set re-lists every
OTHER non-INVALID holder under the capture trigger — the effect the service's
fetch loop used to have when it rewrote peers that were already SHARED, moved
inside the backend. The kit's peer-fetch scenario MUST FAIL it.

The refusal-pair stubs give each of the kit's three refusal-pair scenarios its
teeth. Each delegates everything to a real in-memory registry and drops the
generation pair at ONE entry point (``commit_cas``, ``commit_all``, or the
fenced persist's raise), keeping the reason and version, as a binding would
that kept its pre-pair refusal constructor. A fourth fills the pair only on
``stale_read_generation``, and the other reasons' checks MUST catch it.

The INVALID-only bump stub (:class:`_InvalidOnlyBumpRegistry`) gives the
voluntary-release scenario's release-to-reader leg its teeth. It moves the
ownership epoch when a holder leaves EXCLUSIVE or MODIFIED only if the holder
lands INVALID, as a backend would that keyed the bump on the target state. It
passes the release to INVALID and MUST FAIL the release to SHARED.

The follow-up-read stub (:class:`_FollowUpReadRegistry`) gives the two
refusal-pair races their teeth. It decides every refusal on the right snapshot,
then re-reads the owner leg alone, or both legs, after a 0.5 ms window at one
entry point. The sequential scenarios cannot see that; the race for its entry
point MUST FAIL it as a snapshot violation. The per-artifact capture stub
(:class:`_PerArtifactCaptureRegistry`) gives the cut race its teeth: it builds
each cut from one read per artifact, yielding between them, and the race MUST
FAIL it as a mixed cut while the sequential session scenario still passes it.
A starving stub (:class:`_StarvedMutatorRegistry`) keeps a race's mutator from
running beside its actor, and the race MUST FAIL it as starved, not as a
violation.

The forget stub (:class:`_ForgetDroppingRegistry`) gives the forget scenario
its teeth, once per obligation: it forgets past a held write grant, deletes
the row that records a reclaim, leaves that row as a reader, deletes before
it refuses, refuses with a plain ``ValueError``, keeps the heartbeat, keeps a
transient state, miscounts the rows it removed, deletes a peer's row, or
refuses on a peer's write grant. The scenario MUST FAIL each, naming the
obligation dropped.

Six stubs give the liveness-source scenario its teeth: one keeps its callers'
ticks and declares the store's clock, one does the reverse, one declares
nothing, one declares half a record, and two stamp every heartbeat anew when
the store is opened. The scenario MUST FAIL each, and pass the stub that keeps
its own clock and says so.

The scenario that judges holders from a process whose clock is an hour out has
stubs of its own, on a SQLite file a second process can open. Two store the
ticks they are sent, one of them on a store an hour ahead of this machine. Two
sweep by the caller's clock, each wrong at one end only, and a third judges
only transient states by it. One records a reclaim at the caller's time, one
answers for the store's clock with the caller's, and one never sweeps.

The scenario that counts the commits a store decides has a stub for each call
that commits: one sends a refused commit a second time, one a commit that won.
The scenario MUST FAIL each, and pass the stub that sends each commit once.

The compare-outside-the-transaction stub (:class:`_CompareOutsideTxnRegistry`)
gives the basis window scenario its teeth. It is a real SQLite registry whose
commit under a basis runs the same named compare step and the same
compare-and-swap, but the compare in its own read and the commit in a later
transaction. A writer on a second handle lands in between, and the scenario
MUST FAIL it; the sequential basis scenarios still pass it, so the failure is
the window's, not a broken stub's.

The read-then-write stub (:class:`_ReadsThenWritesRegistry`) gives the
two-writer race its teeth: it compares the version in one transaction and
writes in the next, its own lock held throughout, so two writers on one handle
never meet. Its factory reports no ``db_path``, as a database server's would,
and says ``opens_one_store``: the race MUST open a second handle and FAIL it.
"""

from __future__ import annotations

import sqlite3
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

import pytest

from ccs.coordinator.backend_contract import BACKEND_SOURCED_LIVENESS, R18_LIVENESS_SOURCE, LivenessSource
from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.registry_protocol import (
    CLAIM_CAPTURE_TRIGGERS,
    BasisCasResult,
    BasisMoved,
    CasResult,
    LivenessThresholds,
    basis_comparands,
    forget_refusal,
)
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.core.exceptions import STALE_READ_GENERATION_REASON, CasRetryable, ForgetRefused, StaleReadGeneration
from ccs.core.states import MESIState
from ccs.core.types import CasCorruption, CommitAllEntry, ConflictDetail, MultiCommitConflict
from ccs.testing.backend_conformance import kit
from ccs.testing.backend_conformance.kit import RegistryFactory

_M_OR_E = frozenset({MESIState.MODIFIED, MESIState.EXCLUSIVE})


class _GrantBlindRegistry:
    """A degraded backend: correct version-CAS, but the grant-arbitration leg of
    the R9 boundary is DROPPED. Delegates everything to a wrapped real in-memory
    registry via ``__getattr__`` EXCEPT ``commit_cas``, which it reimplements to
    skip the ``other_holder`` check — so a version-matching OCC writer wins even
    while a pessimistic peer holds MODIFIED (single-writer violated)."""

    def __init__(self) -> None:
        self._inner = ArtifactRegistry(retain_versions=True)

    def __getattr__(self, name: str) -> object:
        # Every member except commit_cas comes straight from the real registry.
        return getattr(self._inner, name)

    def commit_cas(  # noqa: D401 - degraded on purpose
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
    ) -> CasResult:
        """Version-only CAS — the grant-arbitration leg is intentionally MISSING.

        It performs the version compare correctly (so the pure-CAS and
        admit-on-absent scenarios still pass), then WINS without checking whether a
        peer holds M/E. To win it delegates to the inner registry's real
        ``commit_cas`` AFTER neutralizing any peer M/E grant — mechanically the
        same effect as a backend that simply never consulted ``state_by_agent``:
        the peer grant does not block the write."""
        record = self._inner._records.get(artifact_id)  # noqa: SLF001 - test stub reaches in
        if record is None:
            raise KeyError(f"artifact {artifact_id} not in registry")
        current = record.artifact.version
        if expected_version > current:
            return CasCorruption(current_version=current)
        if expected_version < current:
            return ConflictDetail("version_mismatch", current)
        # THE DROPPED LEG: a correct commit_cas rejects here when a peer holds
        # M/E (ConflictDetail("other_holder")). This degraded stub does NOT —
        # it demotes every peer M/E grant so the inner real commit_cas cannot
        # see a competing holder, then wins on the version leg alone.
        for peer_id, state in list(record.state_by_agent.items()):
            if peer_id != agent_id and state in _M_OR_E:
                record.state_by_agent[peer_id] = MESIState.SHARED
        return self._inner.commit_cas(
            artifact_id,
            agent_id,
            expected_version=expected_version,
            content_hash=content_hash,
            size_tokens=size_tokens,
            content=content,
            tick=tick,
            trigger=trigger,
        )


class _DegradedFactory:
    """A :class:`RegistryFactory` minting :class:`_GrantBlindRegistry`. Single
    object per factory (the degraded stub is process-scoped, like in-memory), so
    ``db_path`` is ``None`` — the concurrency scenarios run against the one store
    object, which is all the single-writer teeth scenario needs."""

    def __init__(self) -> None:
        self._reg: _GrantBlindRegistry | None = None

    def __call__(self) -> _GrantBlindRegistry:
        if self._reg is None:
            self._reg = _GrantBlindRegistry()
        return self._reg

    def close_all(self) -> None:
        return None

    @property
    def db_path(self) -> Path | None:
        return None


class _TornPairRegistry:
    """A degraded backend whose ``get_artifact_and_generation`` is TWO reads
    instead of one atomic snapshot — the exact shortcut a BYO backend author
    would reach for, and the one the member's contract forbids. Everything else
    delegates to a real in-memory registry. The `sleep(0)` between the two reads
    just widens the interleaving window a real two-read backend has anyway."""

    def __init__(self) -> None:
        self._inner = ArtifactRegistry(retain_versions=True)

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)

    def get_artifact_and_generation(self, artifact_id: UUID):
        artifact = self._inner.get_artifact(artifact_id)
        # A real (GIL-releasing) sleep, so the mutator thread actually runs
        # between the two reads — the interleaving window every two-read
        # backend has, made wide enough to hit deterministically.
        time.sleep(0.0005)
        return artifact, self._inner.get_owner_generation(artifact_id)


class _TornPairFactory:
    """A :class:`RegistryFactory` minting one process-scoped
    :class:`_TornPairRegistry` (same shape as :class:`_DegradedFactory`)."""

    def __init__(self) -> None:
        self._reg: _TornPairRegistry | None = None

    def __call__(self) -> _TornPairRegistry:
        if self._reg is None:
            self._reg = _TornPairRegistry()
        return self._reg

    def close_all(self) -> None:
        return None

    @property
    def db_path(self) -> Path | None:
        return None


class _RearmingRegistry:
    """A degraded backend that RE-ARMS the read-generation fence on a peer's
    read. Delegates everything to a wrapped real in-memory registry via
    ``__getattr__`` EXCEPT ``set_agent_state``: after delegating the call, any
    set carrying the capture trigger toward a non-INVALID state re-lists EVERY
    other non-INVALID holder of that artifact under the same trigger. That is
    the effect the service's fetch loop used to have when it rewrote peers that
    were already SHARED, reproduced inside the backend. The registry exposes no
    setter for ``read_generation``, so the refresh IS a re-issued
    ``set_agent_state`` at the holder's current state — which the real
    predicate cannot tell from that holder's own read, so it re-captures the
    current ``owner_generation`` on a read the holder never made.

    A per-target re-capture alone would have no teeth: the fixed service never
    routes a ``"fetch"`` set to a peer that is already SHARED, so only a wrapper
    that refreshes the OTHER holders can reach the zombie."""

    def __init__(self) -> None:
        self._inner = ArtifactRegistry(retain_versions=True)

    def __getattr__(self, name: str) -> object:
        # Every member except set_agent_state comes straight from the real registry.
        return getattr(self._inner, name)

    def set_agent_state(  # noqa: D401 - degraded on purpose
        self,
        artifact_id: UUID,
        agent_id: UUID,
        state: MESIState,
        *,
        trigger: str = "unknown",
        tick: int = 0,
        content_hash: str | None = None,
    ) -> None:
        self._inner.set_agent_state(
            artifact_id, agent_id, state, trigger=trigger, tick=tick, content_hash=content_hash
        )
        if trigger not in CLAIM_CAPTURE_TRIGGERS or state == MESIState.INVALID:
            return
        # THE INJECTED BUG: one agent's read re-lists every other non-INVALID
        # holder under the capture trigger. To the inner registry each re-set is
        # that holder's own read, so its read_generation is refreshed.
        for holder, holder_state in self._inner.get_state_map(artifact_id).items():
            if holder == agent_id or holder_state == MESIState.INVALID:
                continue
            self._inner.set_agent_state(
                artifact_id, holder, holder_state, trigger=trigger, tick=tick
            )


class _RearmingFactory:
    """A :class:`RegistryFactory` minting one process-scoped
    :class:`_RearmingRegistry` (same shape as :class:`_DegradedFactory`)."""

    def __init__(self) -> None:
        self._reg: _RearmingRegistry | None = None

    def __call__(self) -> _RearmingRegistry:
        if self._reg is None:
            self._reg = _RearmingRegistry()
        return self._reg

    def close_all(self) -> None:
        return None

    @property
    def db_path(self) -> Path | None:
        return None


def test_rearming_stub_fails_peer_fetch_scenario() -> None:
    """THE TEETH for the peer-fetch scenario. A backend that refreshes every
    non-INVALID holder's ``read_generation`` whenever a requester's ``"fetch"``
    set lands MUST FAIL the kit — otherwise the scenario would bless the very
    re-arm that let a refused commit land because someone else read. The failure
    message names the peer-fetch leg and the obligation a backend author skipped."""
    factory: RegistryFactory = _RearmingFactory()
    with pytest.raises(AssertionError) as excinfo:
        kit.assert_peer_fetch_does_not_rearm_superseded_read_generation(factory)
    message = str(excinfo.value)
    assert "PEER's fetch RE-ARMED" in message
    # The wrapper refreshed the operand to the CURRENT epoch (0 → 1), which is
    # exactly the re-arm — not some unrelated corruption of the value.
    assert "moved from 0 to 1" in message
    assert "OWN acquire or OWN read" in message, (
        "the teeth failure must name the obligation a backend author skipped; "
        f"got: {message}"
    )


class _CauselessReclaimRegistry:
    """A degraded backend whose ``set_agent_state`` performs a sweep reclaim but
    records no reclamation slot, as a backend would that relied on a separate
    slot write the sweep no longer makes. Everything else is the real in-memory
    registry."""

    def __init__(self) -> None:
        self._inner = ArtifactRegistry()

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)

    def set_agent_state(self, artifact_id: UUID, agent_id: UUID, state: MESIState, **kwargs: object) -> None:
        self._inner.set_agent_state(artifact_id, agent_id, state, **kwargs)  # type: ignore[arg-type]
        # THE DROPPED OBLIGATION: the real registry recorded the slot in the
        # transition; this stub forgets it.
        self._inner._records[artifact_id].last_reclamation_by_agent.pop(agent_id, None)  # noqa: SLF001


class _CauselessReclaimFactory:
    """A :class:`RegistryFactory` minting one process-scoped
    :class:`_CauselessReclaimRegistry` (same shape as :class:`_DegradedFactory`)."""

    def __init__(self) -> None:
        self._reg: _CauselessReclaimRegistry | None = None

    def __call__(self) -> _CauselessReclaimRegistry:
        if self._reg is None:
            self._reg = _CauselessReclaimRegistry()
        return self._reg

    def close_all(self) -> None:
        return None

    @property
    def db_path(self) -> Path | None:
        return None


def test_causeless_reclaim_stub_fails_reclaim_cause_scenario() -> None:
    """THE TEETH for the reclaim-cause scenario. A backend that reclaims a grant
    without recording why MUST FAIL the kit: the sweep writes no slot of its
    own, so on that backend every reclaim would read as a release."""
    factory: RegistryFactory = _CauselessReclaimFactory()
    with pytest.raises(AssertionError) as excinfo:
        kit.assert_sweep_reclaim_records_its_cause(factory)
    message = str(excinfo.value)
    assert "reclamation slot None" in message
    assert "same write as the reclaim" in message, (
        "the teeth failure must name the obligation a backend author skipped; "
        f"got: {message}"
    )


class _OwnClockRegistry(ArtifactRegistry):
    """An in-memory registry that stamps its own clock and says so, as one
    whose store keeps the time does."""

    liveness_record = BACKEND_SOURCED_LIVENESS

    def store_clock(self) -> int:
        return int(time.time())

    def record_heartbeat(self, agent_id: UUID, now_tick: int) -> None:
        super().record_heartbeat(agent_id, self.store_clock())

    def set_agent_state(self, *args: object, tick: int = 0, **kwargs: object) -> None:
        super().set_agent_state(*args, tick=self.store_clock(), **kwargs)  # type: ignore[arg-type]

    def set_agent_transient(self, *args: object, entered_tick: int, **kwargs: object) -> None:
        super().set_agent_transient(*args, entered_tick=self.store_clock(), **kwargs)  # type: ignore[arg-type]


class _ClaimsTheStoresClock(ArtifactRegistry):
    """Keeps its callers' ticks and declares that its store keeps the time."""

    liveness_record = BACKEND_SOURCED_LIVENESS
    store_clock = _OwnClockRegistry.store_clock


class _HidesItsOwnClock(_OwnClockRegistry):
    """Stamps its own clock and declares its callers' ticks."""

    liveness_record = R18_LIVENESS_SOURCE


class _DeclaresNoClock(ArtifactRegistry):
    """A registry class written before the record was asked for."""

    liveness_record = None


class _HalfDeclaredClock(ArtifactRegistry):
    """Names its source and leaves out what the record must also state."""

    liveness_record = SimpleNamespace(source=LivenessSource.CALLER_TICKS)


@dataclass
class _OneRegistryFactory:
    """Mints ``registry_class``, once per call, with no way to reopen it."""

    registry_class: type[ArtifactRegistry]

    def __call__(self) -> ArtifactRegistry:
        return self.registry_class()

    def close_all(self) -> None:
        return None

    @property
    def db_path(self) -> Path | None:
        return None


class _RestampingFactory(_OneRegistryFactory):
    """Its store sets every heartbeat to the present as it is opened, so a
    holder that fell silent before a restart is alive again after it."""

    def reopen(self, registry: ArtifactRegistry) -> ArtifactRegistry:
        beats = registry._heartbeat_by_agent  # noqa: SLF001 - test stub reaches in
        beats.update(dict.fromkeys(beats, int(time.time())))
        return registry


def test_a_registry_that_keeps_its_own_clock_and_says_so_passes_the_liveness_scenario() -> None:
    """The stub is not broken everywhere: only a wrong declaration fails it.
    With no way to reopen it, the kit says that check does not apply."""
    reopened = kit.assert_declared_liveness_source_matches_contract(_OneRegistryFactory(_OwnClockRegistry))
    assert reopened is kit.ReopenCheck.NOT_APPLICABLE
    kit.assert_sweep_reclaim_records_its_cause(_OneRegistryFactory(_OwnClockRegistry))


@pytest.mark.parametrize("stub", [_ClaimsTheStoresClock, _HidesItsOwnClock])
def test_a_registry_that_declares_the_wrong_clock_fails_the_kit(stub: type[ArtifactRegistry]) -> None:
    """THE TEETH for the liveness-source scenario: a sweep trusts the record,
    so a wrong one ends live holders or keeps dead ones. The reclaim's own
    stamp is held to it too."""
    factory = _OneRegistryFactory(stub)
    with pytest.raises(AssertionError, match="the grant stamp reads .* declares LivenessSource"):
        kit.assert_declared_liveness_source_matches_contract(factory)
    with pytest.raises(AssertionError, match="reclamation slot"):
        kit.assert_sweep_reclaim_records_its_cause(factory)


@pytest.mark.parametrize("stub", [_DeclaresNoClock, _HalfDeclaredClock])
def test_a_registry_with_no_whole_liveness_record_is_told_what_to_declare(stub: type[ArtifactRegistry]) -> None:
    """An outside backend that passed before the record was asked for fails
    here, so the message must be enough to fix it. The explicit override is
    held to the same shape."""
    with pytest.raises(AssertionError) as undeclared:
        kit.assert_declared_liveness_source_matches_contract(_OneRegistryFactory(stub))
    with pytest.raises(AssertionError) as overridden:
        kit.assert_declared_liveness_source_matches_contract(
            _OneRegistryFactory(ArtifactRegistry), contract_record=_HalfDeclaredClock.liveness_record
        )
    for message in (str(undeclared.value), str(overridden.value)):
        for needed in (
            "liveness_record", "LivenessSource.CALLER_TICKS", "LivenessSource.BACKEND_SOURCED",
            "survives_authority_failover",
        ):
            assert needed in message, message


def test_an_explicit_record_stands_in_for_the_classs_own() -> None:
    for record in (R18_LIVENESS_SOURCE, None):
        kit.assert_declared_liveness_source_matches_contract(_OneRegistryFactory(ArtifactRegistry), contract_record=record)
    with pytest.raises(AssertionError, match="the grant stamp reads"):
        kit.assert_declared_liveness_source_matches_contract(
            _OneRegistryFactory(_ClaimsTheStoresClock), contract_record=BACKEND_SOURCED_LIVENESS
        )


@pytest.mark.parametrize("stub", [ArtifactRegistry, _OwnClockRegistry])
def test_a_store_that_stamps_anew_when_opened_fails_the_kit(stub: type[ArtifactRegistry]) -> None:
    """Under either clock. For a store that keeps its own, the kit lets a
    second pass first, or the new stamp would equal the one it replaced."""
    with pytest.raises(AssertionError, match="changed when the store was opened again"):
        kit.assert_declared_liveness_source_matches_contract(_RestampingFactory(stub))


def _machine_seconds() -> int:
    """The machine's clock, read past ``time.time``, so a process whose
    ``time.time`` is wrong still gets the right answer from this store."""
    return int(datetime.now(timezone.utc).timestamp())


class _FileKeepsTheTime(SqliteArtifactRegistry):
    """A SQLite registry that stands in for a store with a clock of its own:
    it stamps that clock whatever tick it is sent, and sweeps by it."""

    liveness_record = BACKEND_SOURCED_LIVENESS

    def store_clock(self) -> int:
        return _machine_seconds()

    def stamp(self, sent: int) -> int:
        return self.store_clock()

    def sweep_now(self) -> int:
        return self.store_clock()

    def record_heartbeat(self, agent_id: UUID, now_tick: int) -> None:
        super().record_heartbeat(agent_id, self.stamp(now_tick))

    def set_agent_state(self, *args: object, tick: int = 0, **kwargs: object) -> None:
        super().set_agent_state(*args, tick=self.stamp(tick), **kwargs)  # type: ignore[arg-type]

    def set_agent_transient(self, *args: object, entered_tick: int, **kwargs: object) -> None:
        super().set_agent_transient(*args, entered_tick=self.stamp(entered_tick), **kwargs)  # type: ignore[arg-type]

    def sweep_candidates(self, thresholds: LivenessThresholds) -> list[tuple[UUID, UUID]]:
        pairs = [(artifact, agent) for artifact in self.artifact_ids() for agent in self.get_state_map(artifact)]
        return [pair for pair in pairs if self._due(*pair, thresholds)]

    def sweep_pair(self, artifact_id: UUID, agent_id: UUID, thresholds: LivenessThresholds) -> str | None:
        if not self._due(artifact_id, agent_id, thresholds):
            return None
        self.set_agent_state(artifact_id, agent_id, MESIState.INVALID, trigger="reclaim_heartbeat")
        return "reclaim_heartbeat"

    def _due(self, artifact_id: UUID, agent_id: UUID, thresholds: LivenessThresholds) -> bool:
        if self.get_agent_state(artifact_id, agent_id) not in _M_OR_E:
            return False
        return self.sweep_now() - (self.last_heartbeat_tick(agent_id) or 0) > thresholds.heartbeat_timeout


class _FileKeepsTheTicksItIsSent(_FileKeepsTheTime):
    def stamp(self, sent: int) -> int:
        return sent


class _FileAnHourAheadKeepsTheTicksItIsSent(_FileKeepsTheTicksItIsSent):
    """A caller an hour ahead of this machine would agree with this store."""

    def store_clock(self) -> int:
        return _machine_seconds() + 3_600


class _FileSweepsByAFastCaller(_FileKeepsTheTime):
    """Wrong only for a caller whose clock runs ahead."""

    def sweep_now(self) -> int:
        return max(int(time.time()), self.store_clock())


class _FileSweepsByASlowCaller(_FileKeepsTheTime):
    """Wrong only for a caller whose clock runs behind."""

    def sweep_now(self) -> int:
        return min(int(time.time()), self.store_clock())


class _FileEndsATransientByTheCallersClock(_FileKeepsTheTime):
    """The end of a transient takes the grant with it and is no reclaim, so
    nothing is reported."""

    def sweep_candidates(self, thresholds: LivenessThresholds) -> list[tuple[UUID, UUID]]:
        for artifact, agent in [(artifact, agent) for artifact in self.artifact_ids() for agent in self.get_state_map(artifact)]:
            entered = self.get_transient_tick(artifact, agent)
            if entered is not None and int(time.time()) - entered > thresholds.transient_timeout:
                self.set_agent_state(artifact, agent, MESIState.INVALID, trigger="timeout")
        return super().sweep_candidates(thresholds)


class _FileRecordsAReclaimAtTheCallersTime(_FileKeepsTheTime):
    def set_agent_state(self, *args: object, trigger: str = "unknown", **kwargs: object) -> None:
        if trigger != "reclaim_heartbeat":
            return super().set_agent_state(*args, trigger=trigger, **kwargs)
        kwargs["tick"] = int(time.time())
        return SqliteArtifactRegistry.set_agent_state(self, *args, trigger=trigger, **kwargs)  # type: ignore[arg-type]


class _FileAnswersWithTheCallersClock(_FileKeepsTheTime):
    def store_clock(self) -> int:
        return int(time.time())


class _FileNeverSweeps(_FileKeepsTheTime):
    def sweep_candidates(self, thresholds: LivenessThresholds) -> list[tuple[UUID, UUID]]:
        return []


def _open_file_store(registry_class: type[_FileKeepsTheTime], path: Path) -> _FileKeepsTheTime:
    """A handle on the file from any process, beside the test's own."""
    with kit._without_the_single_writer_lock():  # noqa: SLF001 - two handles on one file
        return registry_class(path)


def _set_heartbeat_back(path: Path, agent_id: UUID, seconds: int) -> None:
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("UPDATE heartbeats SET last_tick = last_tick - ? WHERE agent_id = ?", (seconds, agent_id.hex))


@dataclass
class _OneFileStore:
    """The factory and the arm of one stub class, over one file."""

    registry_class: type[_FileKeepsTheTime]
    path: Path

    def check(self) -> None:
        registry = _open_file_store(self.registry_class, self.path)
        try:
            kit.assert_liveness_is_backend_sourced(lambda: registry, self.arm())
        finally:
            registry.close()

    def arm(self) -> kit.StoreClockArm:
        return kit.StoreClockArm(
            open_registry=partial(_open_file_store, self.registry_class, self.path),
            set_heartbeat_back=partial(_set_heartbeat_back, self.path),
        )


def test_a_store_that_keeps_the_time_passes_under_callers_an_hour_out(tmp_path: Path) -> None:
    """The stub is not broken everywhere, so what fails below is the clock."""
    _OneFileStore(_FileKeepsTheTime, tmp_path / "store.db").check()


@pytest.mark.parametrize(
    ("stub", "found"),
    [
        (_FileKeepsTheTicksItIsSent, "3600 seconds ahead.*the grant stamp reads"),
        (_FileAnHourAheadKeepsTheTicksItIsSent, "3600 seconds ahead.*the grant stamp reads"),
        (_FileSweepsByAFastCaller, "3600 seconds ahead.*ended the grant of the holder that had just sent"),
        (_FileEndsATransientByTheCallersClock, "3600 seconds ahead.*ended the grant of the holder that had just sent"),
        (_FileSweepsByASlowCaller, "3600 seconds behind.*left the holder that had stopped sending"),
        (_FileRecordsAReclaimAtTheCallersTime, "3600 seconds ahead.*the reclaim is recorded as"),
        (_FileAnswersWithTheCallersClock, "3600 seconds ahead.*store_clock.. answered"),
        (_FileNeverSweeps, "3600 seconds ahead.*left the holder that had stopped sending"),
    ],
)
def test_a_store_that_lets_a_callers_clock_in_fails_the_kit(
    stub: type[_FileKeepsTheTime], found: str, tmp_path: Path
) -> None:
    """THE TEETH: each lets a caller's clock decide in one place, and the
    failure says which way the caller's clock was out and what it did."""
    with pytest.raises(AssertionError, match=f"(?s){found}"):
        _OneFileStore(stub, tmp_path / "store.db").check()


def test_a_registry_that_keeps_its_callers_ticks_is_sent_to_the_scenario_for_it() -> None:
    """Judging it by a store's clock would fail it for being what it says it is."""
    arm = kit.StoreClockArm(open_registry=ArtifactRegistry, set_heartbeat_back=lambda *_args: None)
    with pytest.raises(AssertionError, match="assert_declared_liveness_source_matches_contract"):
        kit.assert_liveness_is_backend_sourced(_OneRegistryFactory(ArtifactRegistry), arm)


def test_a_run_too_slow_to_judge_is_reported_as_one_and_not_as_a_wrong_clock(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(kit, "_LONGEST_RUN_SEC", -1)
    with pytest.raises(AssertionError, match="cannot tell"):
        _OneFileStore(_FileKeepsTheTime, tmp_path / "store.db").check()


class _CountingStore:
    """A store that counts the commits it decides, behind a registry that sends
    each commit once."""

    def __init__(self) -> None:
        self._store = ArtifactRegistry()
        self.decided = 0

    def __getattr__(self, name: str) -> object:
        return getattr(self._store, name)

    def commit_cas(self, artifact_id: UUID, agent_id: UUID, **given: object) -> object:
        return self.send(partial(self._store.commit_cas, artifact_id, agent_id, **given))

    def commit_cas_if_basis(self, basis: dict[UUID, int], artifact_id: UUID, agent_id: UUID, **given: object) -> object:
        return self.send(partial(self._store.commit_cas_if_basis, basis, artifact_id, agent_id, **given))

    def commit_all(self, agent_id: UUID, entries: dict[UUID, CommitAllEntry]) -> object:
        return self.send(partial(self._store.commit_all, agent_id, entries))

    def send(self, commit: partial) -> object:
        self.decided += 1
        return commit()


@dataclass
class _SendsSomeAgain(_CountingStore):
    """Sends a commit made through ``call`` a second time when it won, or when
    it was refused."""

    call: str
    when_refused: bool

    def __post_init__(self) -> None:
        super().__init__()

    def send(self, commit: partial) -> object:
        answer = super().send(commit)
        refused = isinstance(answer, (ConflictDetail, MultiCommitConflict, BasisMoved))
        if commit.func.__name__ == self.call and refused is self.when_refused:
            super().send(commit)
        return answer


class _CountsLate(_CountingStore):
    """Counts a commit after its basis was found unmoved."""

    def send(self, commit: partial) -> object:
        answer = commit()
        self.decided += not isinstance(answer, BasisMoved)
        return answer


def _check_commits_are_decided_once(registry: _CountingStore) -> None:
    kit.assert_arbitration_path_has_zero_retries(lambda: registry, lambda: registry.decided)


def test_a_registry_that_sends_each_commit_once_passes() -> None:
    _check_commits_are_decided_once(_CountingStore())


@pytest.mark.parametrize("when_refused", [True, False], ids=["refused", "won"])
@pytest.mark.parametrize("call", ["commit_cas", "commit_cas_if_basis", "commit_all"])
def test_a_registry_that_sends_a_commit_again_by_itself_fails_the_kit(call: str, when_refused: bool) -> None:
    with pytest.raises(AssertionError, match=f"the store decided 2 commits for one {call} "):
        _check_commits_are_decided_once(_SendsSomeAgain(call, when_refused))


def test_a_count_that_leaves_a_commit_out_is_not_taken_for_a_commit_sent_again() -> None:
    with pytest.raises(AssertionError, match=r"commits_decided\(\) did not count one commit_cas_if_basis "):
        _check_commits_are_decided_once(_CountsLate())


def test_torn_pair_stub_fails_pair_atomicity_scenario() -> None:
    """THE TEETH for the pair-atomicity scenario. A backend serving
    ``get_artifact_and_generation`` as two independent reads MUST FAIL the kit —
    otherwise the scenario would bless the shortcut that reopens the
    reclaim-zombie effect hole. The failure message names the obligation."""
    factory: RegistryFactory = _TornPairFactory()
    with pytest.raises(AssertionError) as excinfo:
        kit.assert_version_and_generation_pair_is_untearable(factory)
    message = str(excinfo.value)
    assert "TORN pair" in message
    assert "ONE atomic snapshot" in message, (
        "the teeth failure must name the obligation a backend author skipped; "
        f"got: {message}"
    )


def _without_pair(detail: ConflictDetail) -> ConflictDetail:
    return ConflictDetail(detail.reason, detail.current_version)


def _strip_batch(result: object, *, keep: frozenset[str] = frozenset()) -> object:
    """``result`` with the pair dropped from every refused member whose reason
    is not in ``keep``."""
    if not isinstance(result, MultiCommitConflict):
        return result
    return MultiCommitConflict(
        per_artifact={
            art: detail if detail.reason in keep else _without_pair(detail)
            for art, detail in result.per_artifact.items()
        }
    )


class _PairlessCasRegistry:
    """A degraded backend whose ``commit_cas`` refusals carry the reason and
    version but no generation pair. Everything else is the real in-memory
    registry."""

    def __init__(self) -> None:
        self._inner = ArtifactRegistry(retain_versions=True)

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)

    def commit_cas(self, *args: object, **kwargs: object) -> CasResult:
        result = self._inner.commit_cas(*args, **kwargs)  # type: ignore[arg-type]
        return _without_pair(result) if isinstance(result, ConflictDetail) else result


class _PairlessBatchRegistry:
    """A degraded backend whose ``commit_all`` names every refused member with
    its reason and version but no generation pair."""

    def __init__(self) -> None:
        self._inner = ArtifactRegistry(retain_versions=True)

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)

    def commit_all(self, *args: object, **kwargs: object) -> object:
        return _strip_batch(self._inner.commit_all(*args, **kwargs))  # type: ignore[arg-type]


class _PairlessFenceRaiseRegistry:
    """A degraded backend whose fenced persist still raises
    :class:`StaleReadGeneration`, with the same message, but without the pair."""

    def __init__(self) -> None:
        self._inner = ArtifactRegistry(retain_versions=True)

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)

    def set_artifact_and_content(self, *args: object, **kwargs: object) -> None:
        try:
            self._inner.set_artifact_and_content(*args, **kwargs)  # type: ignore[arg-type]
        except StaleReadGeneration as exc:
            raise StaleReadGeneration(*exc.args) from None


class _FenceOnlyPairRegistry:
    """A degraded backend that reports the pair on ``stale_read_generation``
    only, at both commit entry points: the reading under which the pair is a
    fence detail rather than part of every refusal."""

    _KEEP = frozenset({STALE_READ_GENERATION_REASON})

    def __init__(self) -> None:
        self._inner = ArtifactRegistry(retain_versions=True)

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)

    def commit_cas(self, *args: object, **kwargs: object) -> CasResult:
        result = self._inner.commit_cas(*args, **kwargs)  # type: ignore[arg-type]
        if isinstance(result, ConflictDetail) and result.reason not in self._KEEP:
            return _without_pair(result)
        return result

    def commit_all(self, *args: object, **kwargs: object) -> object:
        return _strip_batch(self._inner.commit_all(*args, **kwargs), keep=self._KEEP)  # type: ignore[arg-type]


class _OneStoreFactory:
    """A :class:`RegistryFactory` minting one process-scoped instance of
    ``stub`` (the shape of :class:`_DegradedFactory`, for any stub class)."""

    def __init__(self, stub: type) -> None:
        self._stub = stub
        self._reg: object | None = None

    def __call__(self) -> object:
        if self._reg is None:
            self._reg = self._stub()
        return self._reg

    def close_all(self) -> None:
        return None

    @property
    def db_path(self) -> Path | None:
        return None


class _IgnoresMustBeNew(ArtifactRegistry):
    """Decides a batch by its versions alone, as a backend does that does not
    know the mark."""

    def commit_all(self, agent_id, writes, **kwargs):  # type: ignore[no-untyped-def]
        unmarked = {artifact_id: replace(entry, must_be_new=False) for artifact_id, entry in writes.items()}
        return super().commit_all(agent_id, unmarked, **kwargs)


def test_a_store_that_ignores_must_be_new_fails_the_scenario_for_it() -> None:
    """It would land a new file over what a peer's first read recorded."""
    with pytest.raises(AssertionError, match="a member that must be new landed over recorded content"):
        kit.assert_commit_all_refuses_a_recorded_member_that_must_be_new(_OneStoreFactory(_IgnoresMustBeNew))


def test_pairless_cas_stub_fails_commit_cas_pair_scenario() -> None:
    """THE TEETH for the ``commit_cas`` refusal-pair scenario. A binding that
    refuses the right commit with the right reason but drops the pair MUST FAIL
    the kit; the failure names the entry point, the reason and both fields."""
    with pytest.raises(AssertionError) as excinfo:
        kit.assert_commit_cas_refusals_carry_the_generation_pair(_OneStoreFactory(_PairlessCasRegistry))
    message = str(excinfo.value)
    assert "commit_cas's stale_read_generation refusal DROPPED the generation pair" in message
    assert "captured_generation=2, owner_generation=3" in message
    assert "captured_generation=None, owner_generation=None" in message


def test_pairless_batch_stub_fails_commit_all_pair_scenario() -> None:
    """THE TEETH for the ``commit_all`` refusal-pair scenario: a batch that names
    its refused members without their pairs MUST FAIL the kit."""
    with pytest.raises(AssertionError) as excinfo:
        kit.assert_commit_all_refusals_carry_each_members_generation_pair(
            _OneStoreFactory(_PairlessBatchRegistry)
        )
    message = str(excinfo.value)
    assert (
        "commit_all's stale_read_generation refusal for the fenced member DROPPED the "
        "generation pair" in message
    )
    assert "captured_generation=2, owner_generation=3" in message


def test_pairless_fence_raise_stub_fails_fenced_persist_pair_scenario() -> None:
    """THE TEETH for the fenced-persist refusal-pair scenario: a raise that keeps
    its type and message but drops the pair MUST FAIL the kit."""
    with pytest.raises(AssertionError) as excinfo:
        kit.assert_fenced_persist_raise_carries_the_generation_pair(
            _OneStoreFactory(_PairlessFenceRaiseRegistry)
        )
    message = str(excinfo.value)
    assert (
        "set_artifact_and_content's StaleReadGeneration raise DROPPED the generation pair"
        in message
    )
    assert "captured_generation=2, owner_generation=3" in message


def test_fence_only_pair_stub_fails_the_other_reasons() -> None:
    """A binding that fills the pair only on the fence reason MUST FAIL both the
    ``other_holder`` check (``commit_cas``) and the claim-holding
    ``version_mismatch`` check (``commit_all``). Each scenario checks its fence
    refusal first, so these failures also show the stub's fence leg passed:
    the kit fails it for the reasons it drops, not for the one it keeps."""
    factory: RegistryFactory = _OneStoreFactory(_FenceOnlyPairRegistry)
    with pytest.raises(AssertionError) as excinfo:
        kit.assert_commit_cas_refusals_carry_the_generation_pair(factory)
    assert "commit_cas's other_holder refusal DROPPED the generation pair" in str(excinfo.value)

    with pytest.raises(AssertionError) as excinfo:
        kit.assert_commit_all_refusals_carry_each_members_generation_pair(
            _OneStoreFactory(_FenceOnlyPairRegistry)
        )
    assert (
        "commit_all's version_mismatch refusal for the overtaken member DROPPED the "
        "generation pair" in str(excinfo.value)
    )


class _InvalidOnlyBumpRegistry:
    """A degraded backend that moves ``owner_generation`` on leaving EXCLUSIVE
    or MODIFIED under a bump trigger only when the holder lands INVALID. A
    holder that gives back its own write grant and keeps a read lands SHARED,
    so its claim is revoked with the epoch left behind. Everything else is the
    real in-memory registry."""

    def __init__(self) -> None:
        self._inner = ArtifactRegistry(retain_versions=True)

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)

    def set_agent_state(self, artifact_id: UUID, agent_id: UUID, state: MESIState, **kwargs: object) -> None:
        record = self._inner._records[artifact_id]  # noqa: SLF001 - test stub reaches in
        epoch = record.owner_generation
        self._inner.set_agent_state(artifact_id, agent_id, state, **kwargs)  # type: ignore[arg-type]
        # THE INJECTED BUG: the real registry bumped on leaving M/E whatever the
        # target; this stub takes the bump back unless the holder landed INVALID.
        if state != MESIState.INVALID:
            record.owner_generation = epoch


def test_invalid_only_bump_stub_fails_the_release_to_reader_leg() -> None:
    """THE TEETH for the release-to-reader leg. A backend that moves the epoch
    only when a released holder lands INVALID MUST FAIL the voluntary-release
    scenario: a holder that gives back its write grant and keeps a read would
    have its commit on that claim admitted at a version that never moved. The
    scenario checks the release to INVALID first, so a failure naming a
    release-to-reader route also shows the stub's INVALID leg passed: the kit
    fails it for the SHARED landing it skips, not for the one it bumps on."""
    with pytest.raises(AssertionError) as excinfo:
        kit.assert_epoch_moves_on_voluntary_release(_OneStoreFactory(_InvalidOnlyBumpRegistry))
    message = str(excinfo.value)
    assert "set_agent_state from EXCLUSIVE" in message, message
    assert "landing SHARED instead of INVALID does not exempt it" in message, message


# The gap a binding leaves when it decides a refusal, then reads the pair in a
# second step. A real (GIL-releasing) sleep, so the race's mutator runs inside
# it, as in _TornPairRegistry.
_FOLLOW_UP_WINDOW_SECONDS = 0.0005

_OWNER_LEG, _BOTH_LEGS = "owner", "both"
_CAS, _BATCH, _FENCE = "commit_cas", "commit_all", "fence"


class _FollowUpReadRegistry:
    """A degraded backend that decides every refusal on the right snapshot but
    fills the pair from a second read after it, at ONE entry point:
    ``commit_cas``, ``commit_all`` per member, or the fenced persist's raise.
    With ``legs="owner"`` only ``owner_generation`` is re-read, and the decided
    ``captured_generation`` is kept; with ``legs="both"`` both are re-read.
    Reason, version and message stay the decision's. Everything else is the
    real in-memory registry, so the sequential refusal-pair scenarios pass it:
    only a race can see the re-read."""

    def __init__(self, entry: str, legs: str) -> None:
        self._inner = ArtifactRegistry(retain_versions=True)
        self._entry, self._legs = entry, legs

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)

    def _reread(self, artifact_id: UUID, agent_id: UUID, decided: int | None) -> tuple[int | None, int | None]:
        owner = self._inner.get_owner_generation(artifact_id)
        captured = self._inner.get_read_generation(artifact_id, agent_id) if self._legs == _BOTH_LEGS else decided
        # The no-claim rule still holds on the re-read: no claim, no pair.
        return (None, None) if captured is None else (captured, owner)

    def _refill(self, detail: ConflictDetail, artifact_id: UUID, agent_id: UUID) -> ConflictDetail:
        captured, owner = self._reread(artifact_id, agent_id, detail.captured_generation)
        return ConflictDetail(
            detail.reason, detail.current_version, captured_generation=captured, owner_generation=owner
        )

    def commit_cas(self, artifact_id: UUID, agent_id: UUID, **kwargs: object) -> CasResult:
        result = self._inner.commit_cas(artifact_id, agent_id, **kwargs)  # type: ignore[arg-type]
        if self._entry != _CAS or not isinstance(result, ConflictDetail):
            return result
        time.sleep(_FOLLOW_UP_WINDOW_SECONDS)
        return self._refill(result, artifact_id, agent_id)

    def commit_all(self, agent_id: UUID, writes: object, **kwargs: object) -> object:
        result = self._inner.commit_all(agent_id, writes, **kwargs)  # type: ignore[arg-type]
        if self._entry != _BATCH or not isinstance(result, MultiCommitConflict):
            return result
        time.sleep(_FOLLOW_UP_WINDOW_SECONDS)
        return MultiCommitConflict(
            per_artifact={
                art: self._refill(detail, art, agent_id) for art, detail in result.per_artifact.items()
            }
        )

    def set_artifact_and_content(self, artifact_id: UUID, *args: object, **kwargs: object) -> None:
        try:
            self._inner.set_artifact_and_content(artifact_id, *args, **kwargs)  # type: ignore[arg-type]
        except StaleReadGeneration as exc:
            if self._entry != _FENCE:
                raise
            time.sleep(_FOLLOW_UP_WINDOW_SECONDS)
            fenced = kwargs["fence_agent_id"]
            captured, owner = self._reread(artifact_id, fenced, exc.captured_generation)  # type: ignore[arg-type]
            raise StaleReadGeneration(
                *exc.args, captured_generation=captured, owner_generation=owner
            ) from None


_CUT = "capture"

_RACES = {
    _CAS: kit.assert_commit_refusal_pairs_come_from_the_decision_snapshot,
    _BATCH: kit.assert_commit_refusal_pairs_come_from_the_decision_snapshot,
    _FENCE: kit.assert_fenced_persist_raise_pair_comes_from_the_decision_snapshot,
    _CUT: kit.assert_capture_never_mixes_a_batch,
}
_ENTRY_IN_MESSAGE = {
    _CAS: "commit_cas's",
    _BATCH: "commit_all's",
    _FENCE: "set_artifact_and_content's StaleReadGeneration raise",
}


@pytest.mark.parametrize("legs", [_OWNER_LEG, _BOTH_LEGS])
@pytest.mark.parametrize("entry", [_CAS, _BATCH, _FENCE])
def test_follow_up_read_stub_fails_its_race(entry: str, legs: str) -> None:
    """THE TEETH for the snapshot rule. A binding that refuses correctly but reads the pair
    after the decision MUST FAIL the race for its entry point (the commit race for the
    two commit routes, the fence race for the fenced persist), as a snapshot violation naming
    that entry point, never as a starved run."""
    factory: RegistryFactory = _OneStoreFactory(partial(_FollowUpReadRegistry, entry, legs))  # type: ignore[arg-type]
    with pytest.raises(AssertionError) as excinfo:
        _RACES[entry](factory)
    message = str(excinfo.value)
    assert kit.SNAPSHOT_VIOLATION in message, message
    assert _ENTRY_IN_MESSAGE[entry] in message, message
    assert kit.STARVED_RACE not in message


def test_follow_up_read_stub_passes_the_sequential_pair_scenarios() -> None:
    """The re-read is invisible without concurrency: each follow-up-read stub
    passes its entry point's sequential refusal-pair scenario, so the races
    above are what catch it."""
    sequential = {
        _CAS: kit.assert_commit_cas_refusals_carry_the_generation_pair,
        _BATCH: kit.assert_commit_all_refusals_carry_each_members_generation_pair,
        _FENCE: kit.assert_fenced_persist_raise_carries_the_generation_pair,
    }
    for entry, scenario in sequential.items():
        for legs in (_OWNER_LEG, _BOTH_LEGS):
            scenario(_OneStoreFactory(partial(_FollowUpReadRegistry, entry, legs)))  # type: ignore[arg-type]


class _PerArtifactCaptureRegistry:
    """A degraded backend whose session capture reads each artifact's version
    in its own step, yielding between them, as a binding would that built the
    cut from single-artifact reads. It records the pins and owner through the
    real in-memory registry, so every sequential session check passes it:
    only a race can see the cut it returns mix two batches."""

    def __init__(self) -> None:
        self._inner = ArtifactRegistry(retain_versions=True)

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)

    def capture_version_vector(self, read_set: object, session_token: str, **kwargs: object) -> object:
        cut: dict[UUID, int] = {}
        for artifact_id in read_set:  # type: ignore[attr-defined]
            artifact = self._inner.get_artifact(artifact_id)
            if artifact is None:
                return self._inner.capture_version_vector([artifact_id], session_token, **kwargs)  # type: ignore[arg-type]
            cut[artifact_id] = artifact.version
            time.sleep(_FOLLOW_UP_WINDOW_SECONDS)
        self._inner.capture_version_vector(cut, session_token, **kwargs)  # type: ignore[arg-type]
        return cut


def test_per_artifact_capture_stub_fails_the_cut_race() -> None:
    """THE TEETH for the cut rule: a capture read one artifact at a time MUST
    FAIL the cut race as a mixed cut, never as a starved run."""
    with pytest.raises(AssertionError) as excinfo:
        kit.assert_capture_never_mixes_a_batch(_OneStoreFactory(_PerArtifactCaptureRegistry))
    message = str(excinfo.value)
    assert kit.CUT_VIOLATION in message, message
    assert kit.STARVED_RACE not in message


def test_per_artifact_capture_stub_passes_the_sequential_session_scenario() -> None:
    """The per-artifact read is invisible without concurrency, so the race is
    what catches it."""
    kit.assert_session_fail_closed_on_foreign_and_reaped(_OneStoreFactory(_PerArtifactCaptureRegistry))


# The thread each race's actor runs in, by the name of its mutator's thread.
_ACTOR_OF_MUTATOR = {
    kit.COMMIT_RACE_MUTATOR_THREAD: kit.COMMIT_RACE_COMMITTER_THREAD,
    kit.FENCE_RACE_MUTATOR_THREAD: kit.FENCE_RACE_ZOMBIE_THREAD,
    kit.CUT_RACE_MUTATOR_THREAD: kit.CUT_RACE_CAPTURER_THREAD,
}


class _StarvedMutatorRegistry:
    """A correct backend on a runner that never schedules a race's mutator
    while the actor runs: the mutator's first move waits for the actor's
    thread to finish, so every attempt lands on the race's starting state."""

    def __init__(self) -> None:
        self._inner = ArtifactRegistry(retain_versions=True)

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)

    def _wait_for_the_actor(self) -> None:
        actor = _ACTOR_OF_MUTATOR.get(threading.current_thread().name)
        for thread in threading.enumerate():
            if thread.name == actor:
                thread.join()

    def set_agent_state(self, *args: object, **kwargs: object) -> None:
        self._wait_for_the_actor()
        self._inner.set_agent_state(*args, **kwargs)  # type: ignore[arg-type]

    def commit_all(self, *args: object, **kwargs: object) -> object:
        self._wait_for_the_actor()
        return self._inner.commit_all(*args, **kwargs)  # type: ignore[arg-type]


@pytest.mark.parametrize("race", [_CAS, _FENCE, _CUT], ids=["commit_race", "fence_race", "cut_race"])
def test_starved_race_fails_as_starved_not_as_a_snapshot_violation(race: str) -> None:
    """A run whose mutator never ran beside the actor proves nothing, so it
    must FAIL rather than pass, and with its own message: a correct backend
    reported as a snapshot violation would send its author after a bug it does not
    have."""
    with pytest.raises(AssertionError) as excinfo:
        _RACES[race](_OneStoreFactory(_StarvedMutatorRegistry))
    message = str(excinfo.value)
    assert kit.STARVED_RACE in message, message
    assert kit.SNAPSHOT_VIOLATION not in message
    assert kit.CUT_VIOLATION not in message


# Every per-identity map an in-memory record keeps: one row's worth of state.
_PER_AGENT_MAPS = (
    "state_by_agent", "transient_by_agent", "transient_tick_by_agent", "granted_at_tick_by_agent",
    "last_reclamation_by_agent", "read_generation_by_agent", "last_observed_version_by_agent",
)


def _drop_row(record: object, agent_id: UUID) -> None:
    for name in _PER_AGENT_MAPS:
        getattr(record, name).pop(agent_id, None)


def _reclaim_rows(inner: ArtifactRegistry, agent_id: UUID) -> list:
    records = inner._records.values()  # noqa: SLF001 - test stub reaches in
    return [record for record in records if agent_id in record.last_reclamation_by_agent]


def _forget_unchecked(inner: ArtifactRegistry, agent_id: UUID) -> int:
    """The delete with no checks: every row but a writer's, and the heartbeat."""
    doomed = [
        record for record in inner._records.values()  # noqa: SLF001 - test stub reaches in
        if agent_id in record.state_by_agent and record.state_by_agent[agent_id] not in _M_OR_E
    ]
    for record in doomed:
        _drop_row(record, agent_id)
    inner._heartbeat_by_agent.pop(agent_id, None)  # noqa: SLF001 - test stub reaches in
    return len(doomed)


def _forget_dropping_reclaim_rows(inner: ArtifactRegistry, agent_id: UUID) -> int:
    """Forgets correctly, then deletes the rows that record a reclaim as well."""
    reclaim_rows = _reclaim_rows(inner, agent_id)
    removed = inner.forget_agent(agent_id)
    for record in reclaim_rows:
        _drop_row(record, agent_id)
    return removed


def _forget_keeping_a_reader(inner: ArtifactRegistry, agent_id: UUID) -> int:
    """Forgets correctly, then puts back the state each kept reclaim row had,
    so an identity that read the file again stays a reader."""
    prior = [(record, record.state_by_agent.get(agent_id)) for record in _reclaim_rows(inner, agent_id)]
    removed = inner.forget_agent(agent_id)
    for record, state in prior:
        if state is not None:
            record.state_by_agent[agent_id] = state
    return removed


def _forget_after_a_partial_delete(inner: ArtifactRegistry, agent_id: UUID) -> int:
    """Refuses a writer, but only after deleting its other rows and its heartbeat."""
    try:
        return inner.forget_agent(agent_id)
    except ValueError:
        _forget_unchecked(inner, agent_id)
        raise


def _forget_refusing_untyped(inner: ArtifactRegistry, agent_id: UUID) -> int:
    """Refuses a writer in the same words, but as a plain ``ValueError``."""
    try:
        return inner.forget_agent(agent_id)
    except ForgetRefused as exc:
        raise ValueError(str(exc)) from None


def _forget_keeping_the_transient(inner: ArtifactRegistry, agent_id: UUID) -> int:
    """Forgets correctly, then puts back each transient state and its tick."""
    kept = [
        (record, record.transient_by_agent[agent_id], record.transient_tick_by_agent[agent_id])
        for record in inner._records.values()  # noqa: SLF001 - test stub reaches in
        if agent_id in record.transient_by_agent
    ]
    removed = inner.forget_agent(agent_id)
    for record, transient, tick in kept:
        record.transient_by_agent[agent_id] = transient
        record.transient_tick_by_agent[agent_id] = tick
    return removed


def _forget_keeping_the_heartbeat(inner: ArtifactRegistry, agent_id: UUID) -> int:
    """Forgets correctly, then puts the heartbeat back."""
    heartbeats = inner._heartbeat_by_agent  # noqa: SLF001 - test stub reaches in
    tick = heartbeats.get(agent_id)
    removed = inner.forget_agent(agent_id)
    if tick is not None:
        heartbeats[agent_id] = tick
    return removed


def _forget_counting_kept_rows(inner: ArtifactRegistry, agent_id: UUID) -> int:
    """Forgets correctly, but counts the reclaim rows it keeps as removed too."""
    kept = len(_reclaim_rows(inner, agent_id))
    return inner.forget_agent(agent_id) + kept


def _forget_by_file(inner: ArtifactRegistry, agent_id: UUID) -> int:
    """Forgets correctly, then deletes every other row on the files whose row
    it deleted: a delete keyed by file instead of by identity."""
    files = [
        record for record in inner._records.values()  # noqa: SLF001 - test stub reaches in
        if agent_id in record.state_by_agent and agent_id not in record.last_reclamation_by_agent
    ]
    removed = inner.forget_agent(agent_id)
    for record in files:
        for other in list(record.state_by_agent):
            _drop_row(record, other)
    return removed


def _forget_refusing_beside_a_writer(inner: ArtifactRegistry, agent_id: UUID) -> int:
    """Refuses while ANY identity holds a write grant on a file this one has a
    row on, so a peer's grant blocks the forget."""
    for artifact_id, record in inner._records.items():  # noqa: SLF001 - test stub reaches in
        if agent_id in record.state_by_agent and _M_OR_E.intersection(record.state_by_agent.values()):
            raise forget_refusal(agent_id, artifact_id)
    return inner.forget_agent(agent_id)


# Each forget variant by the obligation it drops.
_FORGET_VARIANTS = {
    "no_refusal": _forget_unchecked,
    "no_reclaim_row": _forget_dropping_reclaim_rows,
    "reader_kept": _forget_keeping_a_reader,
    "partial_refusal": _forget_after_a_partial_delete,
    "untyped_refusal": _forget_refusing_untyped,
    "heartbeat_kept": _forget_keeping_the_heartbeat,
    "transient_kept": _forget_keeping_the_transient,
    "miscounted": _forget_counting_kept_rows,
    "peer_touched": _forget_by_file,
    "peer_refused": _forget_refusing_beside_a_writer,
}


class _ForgetDroppingRegistry:
    """A degraded backend whose ``forget_agent`` drops ONE of its obligations:
    it runs the :data:`_FORGET_VARIANTS` entry named ``dropped``, whose
    docstring says which. Everything else is the real in-memory registry."""

    def __init__(self, dropped: str) -> None:
        self._inner = ArtifactRegistry(retain_versions=True)
        self._forget = _FORGET_VARIANTS[dropped]

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)

    def forget_agent(self, agent_id: UUID) -> int:
        return self._forget(self._inner, agent_id)


@pytest.mark.parametrize(
    ("dropped", "named"),
    [
        ("no_refusal", kit.FORGET_REFUSED_WHILE_WRITING),
        ("no_reclaim_row", kit.FORGET_DROPPED_RECLAIM_ROW),
        ("reader_kept", kit.FORGET_KEPT_A_READER),
        ("partial_refusal", kit.FORGET_CHANGED_WHILE_REFUSING),
        ("untyped_refusal", kit.FORGET_REFUSED_UNTYPED),
        ("heartbeat_kept", kit.FORGET_KEPT_THE_HEARTBEAT),
        ("transient_kept", kit.FORGET_KEPT_THE_TRANSIENT),
        ("miscounted", kit.FORGET_MISCOUNTED),
        ("peer_touched", kit.FORGET_TOUCHED_A_PEER),
        ("peer_refused", kit.FORGET_REFUSED_FOR_A_PEER),
    ],
)
def test_forget_dropping_stub_fails_the_forget_scenario(dropped: str, named: str) -> None:
    """THE TEETH for the forget scenario. A backend that drops any one of the
    forget's obligations MUST FAIL the kit, and the failure names the one it
    dropped: forgetting past a held write grant, deleting the row that records
    a reclaim, leaving that row as a reader, deleting before a refusal,
    refusing with a plain ``ValueError``, keeping the heartbeat, keeping a
    transient state, miscounting, touching a peer's row, or refusing on a
    peer's write grant."""
    factory: RegistryFactory = _OneStoreFactory(partial(_ForgetDroppingRegistry, dropped))  # type: ignore[arg-type]
    with pytest.raises(AssertionError) as excinfo:
        kit.assert_forget_agent_forgets_only_an_ended_identity(factory)
    assert named in str(excinfo.value), str(excinfo.value)


def test_degraded_stub_fails_single_writer_scenario() -> None:
    """THE TEETH. The kit's single-writer-under-contention scenario MUST FAIL the
    grant-blind stub — proving the kit actually discriminates a backend that drops
    the grant-arbitration leg. The failure is a raised ``AssertionError`` whose
    message NAMES the missing tuple element (grant arbitration / other_holder)."""
    factory: RegistryFactory = _DegradedFactory()
    with pytest.raises(AssertionError) as excinfo:
        kit.assert_single_writer_under_contention(factory)
    message = str(excinfo.value)
    assert "single-writer VIOLATED" in message
    assert kit.OTHER_HOLDER_REASON in message, (
        "the teeth failure must name the missing tuple element (the grant-"
        "arbitration / other_holder leg) so a backend author knows what they "
        f"skipped; got: {message}"
    )


def test_degraded_stub_still_passes_grant_independent_scenarios() -> None:
    """The stub only drops the GRANT leg — so the scenarios that do not depend on
    it (pure version-CAS arbitration, fence admit-on-absent) still PASS. This
    proves the teeth test fails the stub for the RIGHT reason (the dropped grant
    leg), not because the stub is broken across the board (which would make the
    single-writer failure uninformative)."""
    factory: RegistryFactory = _DegradedFactory()
    # Pure version-CAS: two SHARED writers, one winner, loser version_mismatch —
    # no grant leg involved, so the degraded stub is still correct here.
    kit.assert_cas_arbitration_one_winner(_DegradedFactory())
    # Admit-on-absent: a plain OCC writer with no fence claim wins — again grant-
    # independent (a fresh factory so no cross-scenario state bleed).
    kit.assert_fence_admits_absent_read_generation(factory)
    # Peer-fetch stickiness: the stub delegates set_agent_state, so a peer's
    # fetch reaches the real capture predicate and the zombie stays refused —
    # grant-independent, still correct (a fresh factory again).
    kit.assert_peer_fetch_does_not_rearm_superseded_read_generation(_DegradedFactory())


def test_degraded_stub_fence_reject_leg_still_holds() -> None:
    """The stub delegates the fence to the real inner registry, so the fence
    REJECT leg still works — the degradation is scoped to grant arbitration ONLY.
    Documents the exact blast radius of the injected bug (one leg, not the fence).
    """
    kit.assert_fence_rejects_superseded_read_generation(_DegradedFactory())


@pytest.mark.parametrize(
    ("damage", "failure"),
    [
        ("DELETE FROM session_pins", "did NOT survive a re-open"),
        ("UPDATE artifacts SET content_hash = 'other'", "not the pinned version and its hash"),
    ],
    ids=["the sessions end", "the hash changes"],
)
def test_a_store_damaged_as_its_handle_closes_fails_the_restart_scenario(
    tmp_path: Path, damage: str, failure: str
) -> None:
    """The restart closes the handle that opened the session: a second handle
    opened beside it would still find what that close loses."""
    factory = kit.SqliteFactory(tmp_path, retain_versions=False)
    reopen = factory.reopen

    def damage_and_reopen(registry: SqliteArtifactRegistry) -> SqliteArtifactRegistry:
        registry._conn.execute(damage)  # noqa: SLF001 - the degradation
        return reopen(registry)

    factory.reopen = damage_and_reopen  # type: ignore[method-assign]
    try:
        with pytest.raises(AssertionError, match=failure):
            kit.assert_declared_restart_survival(factory, kit.RestartDeclaration.SURVIVES_HASH_ONLY)
    finally:
        factory.close_all()


def test_a_store_that_keeps_bodies_cannot_declare_hash_only(tmp_path: Path) -> None:
    factory = kit.SqliteFactory(tmp_path)
    try:
        with pytest.raises(AssertionError, match="declared SURVIVES_HASH_ONLY but"):
            kit.assert_declared_restart_survival(factory, kit.RestartDeclaration.SURVIVES_HASH_ONLY)
    finally:
        factory.close_all()


class _CompareOutsideTxnRegistry(SqliteArtifactRegistry):
    """A degraded SQLite backend: the basis is compared in its own read and the
    target committed in a later transaction. Same compare step, same
    compare-and-swap, but two steps where the contract demands one. The handle's
    lock is held throughout, so only a writer on a SECOND handle can land in
    between, which is the writer the kit's window scenario starts."""

    def commit_cas_if_basis(  # type: ignore[override]
        self,
        basis: dict[UUID, int],
        artifact_id: UUID,
        agent_id: UUID,
        *,
        expected_version: int,
        **cas: object,
    ) -> BasisCasResult:
        comparands = basis_comparands(basis, artifact_id, expected_version)
        with self._lock:
            # THE DEGRADATION: no BEGIN IMMEDIATE around the compare.
            moved = self._compare_basis(comparands)
            if moved:
                return BasisMoved(moved=moved)
            return self.commit_cas(
                artifact_id, agent_id, expected_version=expected_version, **cas  # type: ignore[arg-type]
            )


class _ReadsThenWritesRegistry(SqliteArtifactRegistry):
    """A degraded SQLite backend: a commit compares the version it reads, then
    writes in a later transaction that compares nothing. The handle's lock is
    held throughout, so only a writer on a SECOND handle can meet it."""

    def commit_cas(  # type: ignore[override]
        self, artifact_id: UUID, agent_id: UUID, *, expected_version: int, content_hash: str, **_: object
    ) -> CasResult:
        with self._lock:
            current = self.get_artifact(artifact_id)
            if current.version != expected_version:
                return ConflictDetail("version_mismatch", current.version)
            time.sleep(0.05)  # the other writer reads in here
            landed = replace(current, version=expected_version + 1, content_hash=content_hash)
            self.set_artifact_and_content(artifact_id, landed, "", last_writer=agent_id)
            return landed, []


class _ServerStoreFactory:
    """Mints ``stub`` handles over one store and closes them all. It names no
    file, as the factory of a database server cannot, and says instead that
    every call opens the same store."""

    opens_one_store = True
    db_path = None

    def __init__(self, stub: Callable[[Path], SqliteArtifactRegistry], tmp_path: Path) -> None:
        self._stub, self._path = stub, tmp_path / "stub.db"
        self._handles: list[SqliteArtifactRegistry] = []

    def __call__(self) -> SqliteArtifactRegistry:
        reg = self._stub(self._path)
        self._handles.append(reg)
        return reg

    def close_all(self) -> None:
        for reg in self._handles:
            reg.close()
        self._handles.clear()


@pytest.mark.usefixtures("two_writer_store")
def test_reads_then_writes_stub_fails_the_two_writer_race(tmp_path: Path) -> None:
    """THE TEETH for the two-writer race, and for ``opens_one_store``: on one
    handle the stub's own lock would order the writers, and it would pass."""
    factory = _ServerStoreFactory(_ReadsThenWritesRegistry, tmp_path)
    try:
        with pytest.raises(AssertionError, match="must elect exactly one winner"):
            kit.assert_cas_arbitration_one_winner(factory)
    finally:
        factory.close_all()


@pytest.mark.usefixtures("two_writer_store")
def test_compare_outside_txn_stub_fails_the_basis_window_scenario(tmp_path: Path) -> None:
    """THE TEETH for the basis window: a commit whose compare runs outside its
    own transaction lets a second handle's writer land between the compare and
    the compare-and-swap, and the kit MUST FAIL it, naming that window."""
    factory = _ServerStoreFactory(_CompareOutsideTxnRegistry, tmp_path)
    try:
        with pytest.raises(AssertionError) as excinfo:
            kit.assert_peer_cannot_land_between_basis_compare_and_commit(factory)
    finally:
        factory.close_all()
    assert "landed between the basis compare and the commit" in str(excinfo.value)


@pytest.mark.usefixtures("two_writer_store")
def test_a_hold_that_keeps_every_writer_off_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Such a hold keeps the peer out of the window by itself, so the same
    broken stub would pass."""
    factory = _ServerStoreFactory(_CompareOutsideTxnRegistry, tmp_path)

    @contextmanager
    def the_whole_store(_target: UUID) -> Iterator[Callable[[], bool]]:
        with closing(sqlite3.connect(tmp_path / "stub.db", isolation_level=None)) as holder:
            holder.execute("BEGIN IMMEDIATE")
            yield lambda: True

    factory.hold_basis_write = the_whole_store  # type: ignore[attr-defined]
    monkeypatch.setattr(kit, "_BASIS_WAIT_BOUND", 1.0, raising=False)
    try:
        with pytest.raises(AssertionError, match="cannot tell: the hold keeps every writer off"):
            kit.assert_peer_cannot_land_between_basis_compare_and_commit(factory)
    finally:
        factory.close_all()


class _SlowToCommitRegistry(SqliteArtifactRegistry):
    def commit_cas_if_basis(self, *args: object, **cas: object) -> BasisCasResult:
        time.sleep(0.2)
        return super().commit_cas_if_basis(*args, **cas)  # type: ignore[arg-type]


@pytest.mark.usefixtures("two_writer_store")
def test_no_writer_outlives_a_window_scenario_that_breaks(tmp_path: Path) -> None:
    """The factory closes its handles next, so a commit still running would
    meet a closed one."""
    factory = _ServerStoreFactory(_SlowToCommitRegistry, tmp_path)

    @contextmanager
    def nobody_answers(_target: UUID) -> Iterator[Callable[[], bool]]:
        def is_stopped() -> bool:
            raise ConnectionError("the monitor is gone")

        yield is_stopped

    factory.hold_basis_write = nobody_answers  # type: ignore[attr-defined]
    before = set(threading.enumerate())
    try:
        with pytest.raises(ConnectionError, match="the monitor is gone"):
            kit.assert_peer_cannot_land_between_basis_compare_and_commit(factory)
        assert set(threading.enumerate()) <= before
    finally:
        factory.close_all()


class _RefusesOnceRegistry(SqliteArtifactRegistry):
    """Correct, but its first commit is refused before it changes anything, as
    a server refuses one that it could not order or that waited too long."""

    refused = False

    def commit_cas(self, artifact_id: UUID, *args: object, **cas: object) -> CasResult:
        if not self.refused:
            self.refused = True
            raise CasRetryable(artifact_id, "40001")
        return super().commit_cas(artifact_id, *args, **cas)  # type: ignore[arg-type]


@pytest.mark.usefixtures("two_writer_store")
def test_a_commit_the_store_asks_to_send_again_is_sent_again_in_the_two_writer_race(tmp_path: Path) -> None:
    factory = _ServerStoreFactory(_RefusesOnceRegistry, tmp_path)
    try:
        kit.assert_cas_arbitration_one_winner(factory)
    finally:
        factory.close_all()


@pytest.mark.usefixtures("two_writer_store")
def test_hash_only_survival_needs_a_factory_that_can_close_the_first_handle(tmp_path: Path) -> None:
    """A second handle beside the first would find whatever a close loses."""
    factory = _ServerStoreFactory(partial(SqliteArtifactRegistry, retain_versions=False), tmp_path)
    try:
        with pytest.raises(AssertionError, match=r"cannot tell: .* needs reopen\(registry\)"):
            kit.assert_declared_restart_survival(factory, kit.RestartDeclaration.SURVIVES_HASH_ONLY)
    finally:
        factory.close_all()


class _AFilePerCallFactory(_ServerStoreFactory):
    """It has a file to name, and still opens a new store at every call."""

    opens_one_store = False

    @property
    def db_path(self) -> Path:  # type: ignore[override]
        return self._path

    def __call__(self) -> SqliteArtifactRegistry:
        self._path = self._path.with_name(f"{len(self._handles)}.db")
        return super().__call__()


def test_a_factory_that_opens_a_new_store_at_every_call_can_declare_its_sessions_lost(tmp_path: Path) -> None:
    factory = _AFilePerCallFactory(SqliteArtifactRegistry, tmp_path)
    try:
        with pytest.raises(AssertionError, match="can only declare LOST"):
            kit.assert_declared_restart_survival(factory, kit.RestartDeclaration.SURVIVES)
        kit.assert_declared_restart_survival(factory, kit.RestartDeclaration.LOST)
    finally:
        factory.close_all()


@pytest.mark.usefixtures("two_writer_store")
def test_compare_outside_txn_stub_still_passes_the_sequential_basis_scenarios(
    tmp_path: Path,
) -> None:
    """With no writer in the window, the stub answers as a correct backend does,
    so the window scenario fails it for the window alone. One store per
    scenario, as the kit's fixture gives each."""
    for scenario in (
        kit.assert_basis_rows_find_rows_by_registration_and_name,
        kit.assert_moved_basis_reports_every_move_and_writes_nothing,
    ):
        store_dir = tmp_path / scenario.__name__
        store_dir.mkdir()
        factory = _ServerStoreFactory(_CompareOutsideTxnRegistry, store_dir)
        try:
            scenario(factory)
        finally:
            factory.close_all()
