# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Which sweep the coordinator service runs, decided by the registry's own
declaration of whose clock its stamps are on.

A registry that keeps its callers' ticks is swept by the two passes in the
service. One whose store keeps the time is swept by its store, and the two
passes refuse it. Everything here runs without a store: the store's side is a
stub, and ``tests/coordinator/test_postgres_liveness.py`` runs the real one.
"""

from __future__ import annotations

import logging
import pickle
from pathlib import Path
from uuid import UUID, uuid4

import pytest

from ccs.coordinator.backend_contract import (
    BACKEND_SOURCED_LIVENESS,
    MEMBER_CLASSIFICATION,
    R18_LIVENESS_SOURCE,
    LivenessSource,
)
from ccs.coordinator.postgres.registry import PostgresArtifactRegistry
from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.registry_protocol import (
    EPOCH_BUMP_TRIGGERS,
    FORGOTTEN_TRIGGER,
    RECLAIM_TRIGGERS,
    SWEEP_NO_GRANT_TIME,
    SWEEP_RECLAIM_TRIGGERS,
    ForeignWriteDetection,
    LivenessSweepStore,
    LivenessThresholds,
    RegistryBase,
    SqliteExtended,
)
from ccs.coordinator.service import CoordinatorService
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.core.exceptions import CoherenceError, LivenessSourceMismatch
from ccs.core.states import MESIState, TransientState
from ccs.core.types import Artifact
from ccs.testing.public_api import registry_writer_members

SWEEP_METHODS = {"sweep_candidates", "sweep_pair", "store_clock"}
_LONG_AGO, _NOW = 1, 1_000
_THRESHOLDS = LivenessThresholds(transient_timeout=5, heartbeat_timeout=10, max_hold=100)


def _seeded(registry, count: int = 1) -> tuple[UUID, list[UUID]]:
    """``count`` artifacts, each held EXCLUSIVE by one agent since long ago
    with no heartbeat, so the two passes would reclaim every one."""
    holder, artifacts = uuid4(), [uuid4() for _ in range(count)]
    for artifact in artifacts:
        registry.register_artifact(Artifact(id=artifact, name=f"{artifact.hex}.md", version=1, content_hash="h"), "")
        registry.set_agent_state(artifact, holder, MESIState.EXCLUSIVE, trigger="write", tick=_LONG_AGO)
    return holder, artifacts


class _StoreSwept(ArtifactRegistry):
    """An in-memory registry that says its store keeps the time, and answers
    the sweep from a list. It counts how deep the registry's hold is."""

    liveness_record = BACKEND_SOURCED_LIVENESS

    def __init__(self, answers: list[str | None] | None = None) -> None:
        super().__init__()
        self.answers = dict(zip([(uuid4(), uuid4()) for _ in answers or []], answers or []))
        self.calls: list[tuple] = []
        self.held = 0

    def abort_guard(self, *args, **kwargs):
        return _CountedHold(self, super().abort_guard(*args, **kwargs))

    def sweep_candidates(self, thresholds: LivenessThresholds) -> list[tuple[UUID, UUID]]:
        self.calls.append(("candidates", self.held, thresholds))
        return list(self.answers)

    def sweep_pair(self, artifact_id: UUID, agent_id: UUID, thresholds: LivenessThresholds) -> str | None:
        self.calls.append(("pair", self.held, thresholds))
        return self.answers[(artifact_id, agent_id)]

    def store_clock(self) -> int:
        return _NOW


class _CountedHold:
    def __init__(self, registry: _StoreSwept, guard) -> None:
        self._registry, self._guard = registry, guard

    def __enter__(self):
        self._guard.__enter__()
        self._registry.held += 1

    def __exit__(self, *exc):
        self._registry.held -= 1
        return self._guard.__exit__(*exc)


class _Proxy:
    """Delegates every attribute, and is an instance of nothing it wraps."""

    def __init__(self, target: object) -> None:
        self._target = target

    def __getattr__(self, name: str) -> object:
        return getattr(self._target, name)


# --- the declaration and the surface ---------------------------------------------


@pytest.mark.parametrize(
    ("registry", "record", "source"),
    [
        (ArtifactRegistry, R18_LIVENESS_SOURCE, LivenessSource.CALLER_TICKS),
        (SqliteArtifactRegistry, R18_LIVENESS_SOURCE, LivenessSource.CALLER_TICKS),
        (PostgresArtifactRegistry, BACKEND_SOURCED_LIVENESS, LivenessSource.BACKEND_SOURCED),
    ],
)
def test_each_registry_class_declares_whose_clock_its_stamps_are_on(registry, record, source) -> None:
    """Declared on the class itself, as a plain value: a reader needs no
    instance, and one backend's record is never inherited by another."""
    assert vars(registry)["liveness_record"] is record
    assert record.source is source
    assert record.survives_authority_failover is False


def test_the_sweep_methods_are_a_surface_of_their_own() -> None:
    """The coordination protocols are ``isinstance``-checked, so a sweep method
    folded into one would demote every registry that keeps caller ticks."""
    names = {name for name in dir(LivenessSweepStore) if not name.startswith("_")}
    assert names == SWEEP_METHODS
    for protocol in (RegistryBase, SqliteExtended, ForeignWriteDetection):
        assert not names & set(dir(protocol)), protocol.__name__
    assert not names & set(MEMBER_CLASSIFICATION)
    for name in sorted(names):
        assert callable(getattr(PostgresArtifactRegistry, name))
        for registry in (ArtifactRegistry, SqliteArtifactRegistry):
            assert not hasattr(registry, name), (registry.__name__, name)


def test_the_reclaiming_call_is_listed_among_the_registry_writers() -> None:
    """Tools that check who writes a registry read this list, so a sweep
    method missing from it could be called unseen."""
    src = Path(__file__).resolve().parents[1] / "src"
    assert "sweep_pair" in registry_writer_members(src)


def test_the_sweeps_own_words_are_in_no_trigger_set() -> None:
    """A forgotten agent's read ends with no epoch move and no reclaim record,
    and the skip word is an answer under which nothing is moved."""
    for word in (FORGOTTEN_TRIGGER, SWEEP_NO_GRANT_TIME):
        assert word not in EPOCH_BUMP_TRIGGERS | RECLAIM_TRIGGERS | SWEEP_RECLAIM_TRIGGERS


# --- registries that keep their callers' ticks -------------------------------------


def _passes_seen(service: CoordinatorService, monkeypatch) -> list[tuple]:
    seen: list[tuple] = []
    monkeypatch.setattr(service, "enforce_transient_timeouts", lambda **kw: seen.append(("transient", kw)) or 7)
    monkeypatch.setattr(service, "enforce_stable_grant_timeouts", lambda **kw: seen.append(("stable", kw)) or 3)
    return seen


def test_a_caller_tick_registry_runs_the_two_passes_at_the_callers_tick(monkeypatch) -> None:
    """The transient pass first, both at one tick, with the thresholds and the
    callback handed on as given; only write grants are counted."""
    service = CoordinatorService(ArtifactRegistry())
    seen = _passes_seen(service, monkeypatch)

    def on_reclaim(*_reclaim) -> None: ...

    assert service.enforce_liveness(current_tick=_NOW, thresholds=_THRESHOLDS, on_reclaim=on_reclaim) == 3
    assert seen == [
        ("transient", {"current_tick": _NOW, "timeout_ticks": 5}),
        (
            "stable",
            {"current_tick": _NOW, "heartbeat_timeout_ticks": 10, "max_hold_ticks": 100, "on_reclaim": on_reclaim},
        ),
    ]


class _Undeclared(ArtifactRegistry):
    liveness_record = None


@pytest.mark.parametrize("wrap", [lambda registry: registry, _Proxy], ids=["direct", "behind-a-proxy"])
@pytest.mark.parametrize("registry_class", [ArtifactRegistry, _Undeclared], ids=["declared", "undeclared"])
def test_the_two_passes_reclaim_on_a_registry_that_keeps_caller_ticks(registry_class, wrap) -> None:
    """A proxy answers for the registry it wraps, and a registry that declares
    nothing keeps caller ticks, as every registry did before the record."""
    registry = registry_class()
    holder, (artifact,) = _seeded(registry)
    reclaims: list[tuple] = []

    service = CoordinatorService(wrap(registry))
    count = service.enforce_liveness(
        current_tick=_NOW, thresholds=_THRESHOLDS, on_reclaim=lambda *reclaim: reclaims.append(reclaim)
    )

    assert count == 1 and reclaims == [(artifact, holder, "reclaim_heartbeat")]
    assert registry.get_agent_state(artifact, holder) is MESIState.INVALID
    assert registry.get_owner_generation(artifact) == 1


def test_an_unusable_grant_threshold_still_lets_the_transient_pass_run(tmp_path: Path) -> None:
    """The thresholds are checked by the pass that uses them, so a grant
    timeout of 0 refuses the grants and never leaves a transient stuck."""
    with SqliteArtifactRegistry(tmp_path / "state.db") as registry:
        holder, (artifact,) = _seeded(registry)
        registry.set_agent_transient(artifact, holder, TransientState.MWB, entered_tick=_LONG_AGO)
        with pytest.raises(ValueError, match="heartbeat_timeout_ticks"):
            CoordinatorService(registry).enforce_liveness(
                current_tick=_NOW, thresholds=LivenessThresholds(transient_timeout=5, heartbeat_timeout=0, max_hold=100)
            )
        assert registry.get_agent_transient(artifact, holder) is None
        assert registry.get_agent_state(artifact, holder) is MESIState.INVALID


# --- registries whose store keeps the time -----------------------------------------


@pytest.mark.parametrize("wrap", [lambda registry: registry, _Proxy], ids=["direct", "behind-a-proxy"])
def test_a_registry_whose_store_keeps_the_time_is_swept_by_its_store(wrap) -> None:
    """The store is asked once for the pairs that are due and once per pair,
    each pair under the registry's hold, with the thresholds as given. The
    grants the two passes would have reclaimed are the store's to judge."""
    registry = _StoreSwept(["reclaim_heartbeat", "reclaim_max_hold"])
    holder, (artifact,) = _seeded(registry)
    seen: list[tuple] = []

    count = CoordinatorService(wrap(registry)).enforce_liveness(
        current_tick=_NOW,
        thresholds=_THRESHOLDS,
        on_reclaim=lambda artifact_id, agent_id, trigger: seen.append((artifact_id, agent_id, trigger, registry.held)),
    )

    assert count == 2
    assert seen == [(*pair, trigger, 1) for pair, trigger in registry.answers.items()]
    assert registry.calls == [("candidates", 0, _THRESHOLDS), ("pair", 1, _THRESHOLDS), ("pair", 1, _THRESHOLDS)]
    assert registry.get_agent_state(artifact, holder) is MESIState.EXCLUSIVE


def test_only_reclaimed_write_grants_are_reported_and_counted(caplog) -> None:
    """An expired transient, a forgotten agent's read, a pair left alone and a
    grant that could not be judged reach neither the callback nor the count.
    The last is logged in the words the two passes use for it."""
    answers = ["timeout", FORGOTTEN_TRIGGER, None, SWEEP_NO_GRANT_TIME, "reclaim_max_hold"]
    registry = _StoreSwept(answers)
    seen: list[str] = []

    with caplog.at_level(logging.WARNING, logger="ccs.coordinator.service"):
        count = CoordinatorService(registry).enforce_liveness(
            current_tick=_NOW, thresholds=_THRESHOLDS, on_reclaim=lambda *reclaim: seen.append(reclaim[2])
        )

    assert (count, seen) == (1, ["reclaim_max_hold"])
    ((artifact, agent),) = (pair for pair, answer in registry.answers.items() if answer == SWEEP_NO_GRANT_TIME)
    assert [record.getMessage() for record in caplog.records] == [
        f"sweep: M/E holder has no granted_at slot; skipping max-hold check agent={agent} artifact={artifact}"
    ]


def test_a_callback_that_raises_is_logged_and_the_sweep_goes_on(caplog) -> None:
    registry = _StoreSwept(["reclaim_heartbeat", "reclaim_heartbeat"])

    def refuse(*_reclaim) -> None:
        raise RuntimeError("no notice today")

    with caplog.at_level(logging.ERROR, logger="ccs.coordinator.service"):
        assert CoordinatorService(registry).enforce_liveness(
            current_tick=_NOW, thresholds=_THRESHOLDS, on_reclaim=refuse
        ) == 2
    assert len(caplog.records) == 2 and "on_reclaim callback raised" in caplog.records[0].getMessage()


def test_a_reclaim_is_reported_before_the_one_writer_check_that_may_raise(monkeypatch) -> None:
    """The reclaim has landed by then, so a check that raises must not cost it
    its notice."""
    registry = _StoreSwept(["reclaim_heartbeat"])
    service = CoordinatorService(registry)
    order: list[str] = []

    def check(_artifact_id: UUID) -> None:
        order.append(f"checked under {registry.held} hold")
        raise CoherenceError("two writers")

    monkeypatch.setattr(service, "_validate_single_writer", check)
    with pytest.raises(CoherenceError, match="two writers"):
        service.enforce_liveness(
            current_tick=_NOW, thresholds=_THRESHOLDS, on_reclaim=lambda *_: order.append("reported")
        )
    assert order == ["reported", "checked under 1 hold"]


def test_a_failed_store_call_ends_the_tick_and_keeps_the_earlier_reports() -> None:
    registry = _StoreSwept(["reclaim_heartbeat", "reclaim_heartbeat", "reclaim_heartbeat"])
    first, second, _ = registry.answers
    del registry.answers[second]
    registry.sweep_candidates = lambda _thresholds: [first, second]
    seen: list[tuple] = []
    with pytest.raises(KeyError):
        CoordinatorService(registry).enforce_liveness(
            current_tick=_NOW, thresholds=_THRESHOLDS, on_reclaim=lambda *reclaim: seen.append(reclaim)
        )
    assert seen == [(*first, "reclaim_heartbeat")] and registry.held == 0


# --- a declaration and a surface that disagree -----------------------------------


@pytest.mark.parametrize("missing", sorted(SWEEP_METHODS))
def test_a_store_that_keeps_the_time_but_offers_no_sweep_is_refused(missing: str) -> None:
    """Falling back to the two passes would judge the store's stamps by this
    host's clock, so nothing is swept."""
    registry = _StoreSwept(["reclaim_heartbeat"])
    holder, (artifact,) = _seeded(registry)
    setattr(registry, missing, None)

    with pytest.raises(LivenessSourceMismatch, match=missing):
        CoordinatorService(registry).enforce_liveness(current_tick=_NOW, thresholds=_THRESHOLDS)
    assert registry.calls == []
    assert registry.get_agent_state(artifact, holder) is MESIState.EXCLUSIVE


def test_a_postgres_declaration_without_the_methods_is_refused() -> None:
    class _DeclaredOnly(ArtifactRegistry):
        liveness_record = PostgresArtifactRegistry.liveness_record

    registry = _DeclaredOnly()
    holder, (artifact,) = _seeded(registry)
    with pytest.raises(LivenessSourceMismatch, match="sweep_candidates, sweep_pair, store_clock missing"):
        CoordinatorService(registry).enforce_liveness(current_tick=_NOW, thresholds=_THRESHOLDS)
    assert registry.get_agent_state(artifact, holder) is MESIState.EXCLUSIVE


@pytest.mark.parametrize(
    "arguments",
    [
        ("enforce_transient_timeouts", {"timeout_ticks": 5}),
        ("enforce_transient_timeouts", {"timeout_ticks": 0}),
        ("enforce_stable_grant_timeouts", {"heartbeat_timeout_ticks": 10, "max_hold_ticks": 100}),
        ("enforce_stable_grant_timeouts", {"heartbeat_timeout_ticks": 0, "max_hold_ticks": 0}),
    ],
    ids=["transient", "transient-bad-threshold", "stable", "stable-bad-threshold"],
)
def test_the_two_passes_refuse_a_registry_whose_store_keeps_the_time(arguments) -> None:
    name, thresholds = arguments
    registry = _StoreSwept()
    holder, (artifact,) = _seeded(registry)
    registry.set_agent_transient(artifact, holder, TransientState.MWB, entered_tick=_LONG_AGO)

    with pytest.raises(LivenessSourceMismatch, match=f"{name} .*enforce_liveness"):
        getattr(CoordinatorService(registry), name)(current_tick=_NOW, **thresholds)
    assert registry.get_agent_state(artifact, holder) is MESIState.EXCLUSIVE
    assert registry.get_agent_transient(artifact, holder) is TransientState.MWB


@pytest.mark.parametrize("unreadable", ["liveness_record", "sweep_candidates", "sweep_pair", "store_clock"])
def test_a_registry_that_cannot_say_is_refused_not_guessed(unreadable: str) -> None:
    """A lookup that fails is neither yes nor no. The fault is the cause of
    the typed error, and nothing is swept."""
    registry = _StoreSwept(["reclaim_heartbeat"])

    class _Faulty(_Proxy):
        def __getattr__(self, name: str) -> object:
            if name == unreadable:
                raise ConnectionError("the store went away")
            return super().__getattr__(name)

    with pytest.raises(LivenessSourceMismatch, match=unreadable) as refused:
        CoordinatorService(_Faulty(registry)).enforce_liveness(current_tick=_NOW, thresholds=_THRESHOLDS)
    assert isinstance(refused.value.__cause__, ConnectionError)
    assert registry.calls == []


def test_the_mismatch_survives_a_process_boundary() -> None:
    error = pickle.loads(pickle.dumps(LivenessSourceMismatch("whose clock")))  # noqa: S301 - our own bytes
    assert isinstance(error, LivenessSourceMismatch) and isinstance(error, CoherenceError)
    assert str(error) == "whose clock"
