# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Whether the coordinator service takes a write grant, or commits under one,
itself or asks the registry's store to, decided by what the registry declares.

A registry that names ``acquire_write`` or ``commit_held`` in
``one_step_operations`` gets that one call. Any other gets the sequence of calls
the service always made. Everything here runs without a store: the store's side is a stub, and
``tests/coordinator/test_registry_parity.py`` runs the real one.
"""

from __future__ import annotations

import pickle
from pathlib import Path
from uuid import UUID, uuid4

import pytest

from ccs.coordinator.postgres.registry import PostgresArtifactRegistry
from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.registry_protocol import (
    INVALIDATION_MARKS,
    HeldCommitRequest,
    HeldCommitStore,
    RegistryBase,
    SqliteExtended,
    WriteAcquireStore,
    WriteGrant,
    WriteRequest,
)
from ccs.coordinator.service import CoordinatorService, LandingClaim
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.coordinator.store_steps import held_commit_store, write_acquire_store
from ccs.core.commit_landing import probe_file
from ccs.core.exceptions import (
    CasRetryable,
    CoherenceError,
    CommitLanding,
    CommitNotAllowed,
    GiverFenced,
    OtherHolder,
    StaleReadGeneration,
    StoreStepUnavailable,
)
from ccs.core.hashing import compute_content_hash
from ccs.core.states import MESIState, TransientState
from ccs.core.types import Artifact, InvalidationSignal

# What the sequence reads or changes, and a store's one call does not need.
_SEQUENCE = (
    "get_artifact", "get_state_map", "get_transfer_record", "set_agent_state", "set_agent_transient",
    "clear_agent_transient", "set_transfer_status", "get_agent_state", "set_artifact_and_content",
)


class _OneCall(ArtifactRegistry):
    """An in-memory registry that says its store takes a write whole. It
    answers from ``answer``, raising it when it is an exception, and keeps each
    request with whether the registry's hold was taken."""

    one_step_operations = frozenset({"acquire_write"})

    def __init__(self, answer: WriteGrant | Exception | None = None) -> None:
        super().__init__()
        self.answer = answer or WriteGrant(version=1, ended=())
        self.asked: list[tuple[WriteRequest, bool]] = []

    def acquire_write(self, request: WriteRequest) -> WriteGrant:
        self.asked.append((request, self._lock._is_owned()))  # noqa: SLF001
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


class _OneCommit(ArtifactRegistry):
    """An in-memory registry that says its store takes a commit under a write
    grant whole. It answers as :class:`_OneCall` does."""

    one_step_operations = frozenset({"commit_held"})

    def __init__(self, answer: tuple | Exception = ()) -> None:
        super().__init__()
        self.answer = answer
        self.asked: list[tuple[HeldCommitRequest, bool]] = []

    def commit_held(self, request: HeldCommitRequest) -> tuple:
        self.asked.append((request, self._lock._is_owned()))  # noqa: SLF001
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


def _watched(registry: ArtifactRegistry, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The sequence's calls the registry gets from now on, by name."""
    called: list[str] = []
    for name in _SEQUENCE:
        real = getattr(registry, name)
        monkeypatch.setattr(registry, name, lambda *a, _n=name, _r=real, **k: (called.append(_n), _r(*a, **k))[1])
    return called


class _Proxy:
    """Delegates every attribute, and is an instance of nothing it wraps."""

    def __init__(self, target: object) -> None:
        self._target = target

    def __getattr__(self, name: str) -> object:
        return getattr(self._target, name)


# --- the declaration ---------------------------------------------------------------


def test_only_the_postgres_registry_takes_a_write_or_its_commit_in_one_call(tmp_path: Path) -> None:
    """On the class itself, as a plain value: nothing is inherited, and a
    reader needs no store."""
    assert vars(PostgresArtifactRegistry)["one_step_operations"] == {"acquire_write", "commit_held"}
    assert callable(PostgresArtifactRegistry.acquire_write) and callable(PostgresArtifactRegistry.commit_held)
    with SqliteArtifactRegistry(tmp_path / "steps.db") as sqlite_registry:
        for shipped in (sqlite_registry, ArtifactRegistry()):
            assert (write_acquire_store(shipped), held_commit_store(shipped)) == (None, None)
            assert not isinstance(shipped, WriteAcquireStore | HeldCommitStore)


def test_the_one_call_is_a_surface_of_its_own() -> None:
    """The coordination protocols are ``isinstance``-checked, so a member added
    to one would demote every registry without it."""
    for protocol in (RegistryBase, SqliteExtended):
        assert not {"acquire_write", "commit_held", "one_step_operations"} & set(dir(protocol)), protocol.__name__


def test_each_call_is_declared_for_itself() -> None:
    """A store may take one of the two whole and leave the other to the service."""
    assert write_acquire_store(_OneCall()) is not None and held_commit_store(_OneCall()) is None
    assert held_commit_store(_OneCommit()) is not None and write_acquire_store(_OneCommit()) is None


def test_a_registry_that_wraps_another_answers_for_it() -> None:
    wrapped = _Proxy(_OneCall())
    assert write_acquire_store(wrapped) is wrapped
    assert write_acquire_store(_Proxy(ArtifactRegistry())) is None


def test_a_method_that_is_not_declared_is_not_used() -> None:
    """The declaration decides, so a registry's own method of that name is
    never taken for the store's."""

    class _Undeclared(_OneCall):
        one_step_operations = frozenset()

    registry, agent = _Undeclared(), uuid4()
    service = CoordinatorService(registry)
    path = service.register_artifact(name="a.md", content="").id
    service.write(agent_id=agent, artifact_id=path)
    assert (registry.asked, registry.get_state_map(path)) == ([], {agent: MESIState.EXCLUSIVE})


class _Declares(ArtifactRegistry):
    """Declares both calls and has neither method."""

    one_step_operations = frozenset({"acquire_write", "commit_held"})


class _Unreadable(ArtifactRegistry):
    """Its declaration cannot be read."""

    @property
    def one_step_operations(self) -> frozenset[str]:
        raise OSError("the store is gone")


@pytest.mark.parametrize(
    ("declares", "told"), [(_Declares, "does not offer it"), (_Unreadable, "reading it failed")]
)
def test_a_declaration_that_cannot_be_kept_refuses_the_call(declares: type, told: str) -> None:
    """The sequence is not a stand-in: another process's write could land in
    the middle of it, and nobody would be told."""
    service, agent = CoordinatorService(declares()), uuid4()
    path = service.register_artifact(name="a.md", content="").id
    with pytest.raises(StoreStepUnavailable, match=f"{declares.__name__}.*acquire_write.*{told}"):
        service.write(agent_id=agent, artifact_id=path)
    assert service.registry.get_state_map(path) == {}

    service.registry.set_agent_state(path, agent, MESIState.EXCLUSIVE, trigger="write", tick=1)
    with pytest.raises(StoreStepUnavailable, match=f"{declares.__name__}.*commit_held.*{told}"):
        service.commit(agent_id=agent, artifact_id=path, content="v2")
    assert service.registry.get_artifact(path).version == 1


def test_the_refusal_survives_a_process_boundary() -> None:
    error = pickle.loads(pickle.dumps(StoreStepUnavailable("no such call")))  # noqa: S301 - our own bytes
    assert isinstance(error, StoreStepUnavailable) and isinstance(error, CoherenceError)


# --- the call ----------------------------------------------------------------------


@pytest.mark.parametrize("if_unheld", [False, True])
@pytest.mark.parametrize("as_subagent", [False, True])
def test_a_write_is_one_call_under_the_registrys_hold(
    monkeypatch: pytest.MonkeyPatch, if_unheld: bool, as_subagent: bool
) -> None:
    """The store compares the handoff with the session and the holder with the
    agent, so both go with the call, and so does the tick, for the store to
    refuse one it cannot take."""
    registry = _OneCall()
    service = CoordinatorService(registry)
    path, agent, session = service.register_artifact(name="a.md", content="").id, uuid4(), uuid4()
    called = _watched(registry, monkeypatch)

    signals = service.write(
        agent_id=agent, artifact_id=path, caller=session if as_subagent else None, if_unheld=if_unheld,
        issued_at_tick=9,
    )

    identity = session if as_subagent else agent
    asked = WriteRequest(
        artifact_id=path, agent_id=agent, identity=identity, if_unheld=if_unheld, issued_at_tick=9
    )
    assert registry.asked == [(asked, True)]
    assert (signals, signals.commit_landing_expired_admit, called) == ([], False, [])


def test_each_copy_the_store_ended_is_one_signal() -> None:
    writer, held = uuid4(), uuid4()
    ended = ((uuid4(), MESIState.SHARED), (held, MESIState.MODIFIED))
    registry = _OneCall(WriteGrant(version=4, ended=ended))
    path = uuid4()

    signals = CoordinatorService(registry).write(agent_id=writer, artifact_id=path, issued_at_tick=9)

    assert signals == [
        InvalidationSignal(
            artifact_id=path, new_version=4, issued_at_tick=9, issuer_agent_id=writer,
            victim_agent_id=agent, victim_state=state,
        )
        for agent, state in ended
    ]


@pytest.mark.parametrize("refusal", [GiverFenced(uuid4(), uuid4(), 1), OtherHolder(uuid4(), uuid4())])
def test_the_stores_refusal_is_the_writes(refusal: CoherenceError) -> None:
    with pytest.raises(type(refusal)) as raised:
        CoordinatorService(_OneCall(refusal)).write(agent_id=uuid4(), artifact_id=uuid4())
    assert raised.value is refusal


def test_a_missing_artifact_reads_as_it_does_on_every_registry() -> None:
    path = uuid4()
    for registry in (ArtifactRegistry(), _OneCall(KeyError("no artifact"))):
        with pytest.raises(CoherenceError, match=f"^artifact_not_found artifact={path}$"):
            CoordinatorService(registry).write(agent_id=uuid4(), artifact_id=path)


# --- the commit under it ----------------------------------------------------------------


@pytest.mark.parametrize("as_subagent", [False, True])
def test_a_commit_is_one_read_and_one_call_under_the_registrys_hold(
    monkeypatch: pytest.MonkeyPatch, as_subagent: bool
) -> None:
    """The version read goes with the call for the store to compare, and
    nothing is read once the store has answered."""
    registry = _OneCommit()
    service = CoordinatorService(registry)
    path, agent, session = service.register_artifact(name="a.md", content="v1", size_tokens=7).id, uuid4(), uuid4()
    called = _watched(registry, monkeypatch)

    landed, signals = service.commit(
        agent_id=agent, artifact_id=path, content="", content_hash="h2", caller=session if as_subagent else None,
        issued_at_tick=9,
    )

    assert (landed, signals) == (Artifact(id=path, name="a.md", version=2, content_hash="h2", size_tokens=7), [])
    assert registry.asked == [
        (
            HeldCommitRequest(
                artifact_id=path, agent_id=agent, identity=session if as_subagent else agent,
                expected_version=1, content_hash="h2", size_tokens=7, issued_at_tick=9,
            ),
            True,
        )
    ]
    assert called == ["get_artifact"]


def test_a_commit_sends_the_hash_of_its_content_and_its_own_size() -> None:
    registry = _OneCommit()
    service = CoordinatorService(registry)
    path = service.register_artifact(name="a.md", content="v1", size_tokens=7).id
    landed, _ = service.commit(agent_id=uuid4(), artifact_id=path, content="v2", size_tokens=0)
    ((request, _),) = registry.asked
    assert (request.content_hash, request.size_tokens) == (compute_content_hash("v2"), 0)
    assert (landed.content_hash, landed.size_tokens) == (compute_content_hash("v2"), 0)


def test_each_copy_a_commit_ended_is_one_signal_naming_the_version_it_wrote() -> None:
    ended = ((uuid4(), MESIState.SHARED), (uuid4(), MESIState.SHARED))
    service, writer = CoordinatorService(_OneCommit(ended)), uuid4()
    path = service.register_artifact(name="a.md", content="v1").id

    _, signals = service.commit(agent_id=writer, artifact_id=path, content="v2", issued_at_tick=9)

    assert signals == [
        InvalidationSignal(
            artifact_id=path, new_version=2, issued_at_tick=9, issuer_agent_id=writer,
            victim_agent_id=agent, victim_state=state,
        )
        for agent, state in ended
    ]


@pytest.mark.parametrize(
    "refusal",
    [
        GiverFenced(uuid4(), uuid4(), 1),
        CommitNotAllowed("no grant"),
        StaleReadGeneration("behind"),
        CasRetryable(uuid4(), "commit_version_moved"),
    ],
    ids=lambda refusal: type(refusal).__name__,
)
def test_the_stores_refusal_is_the_commits_and_is_not_retried(refusal: CoherenceError) -> None:
    registry = _OneCommit(refusal)
    service = CoordinatorService(registry)
    path = service.register_artifact(name="a.md", content="v1").id
    with pytest.raises(type(refusal)) as raised:
        service.commit(agent_id=uuid4(), artifact_id=path, content="v2")
    assert raised.value is refusal and len(registry.asked) == 1


def test_an_artifact_removed_under_a_commit_reads_as_a_missing_one() -> None:
    """Missing at the read, and removed between the read and the call."""
    gone = CoordinatorService(_OneCommit(KeyError("no artifact")))
    path = gone.register_artifact(name="a.md", content="v1").id
    for service, artifact in ((gone, path), (CoordinatorService(_OneCommit()), uuid4())):
        with pytest.raises(CoherenceError, match=f"^artifact_not_found artifact={artifact}$"):
            service.commit(agent_id=uuid4(), artifact_id=artifact, content="v2")


# --- a commit that has not landed ----------------------------------------------------


def _landing(registry: _OneCall, tmp_path: Path) -> tuple[CoordinatorService, UUID, Path]:
    """A service that marked a commit as landing: recorded, and its bytes not
    on disk yet."""
    service, disk = CoordinatorService(registry), tmp_path / "plan.md"
    disk.write_text("v1")
    path = service.register_artifact(name="plan.md", content="v1", content_hash=compute_content_hash("v1")).id
    committer = uuid4()
    won = service.commit_cas(
        agent_id=committer, artifact_id=path, expected_version=1, content="v2",
        content_hash=compute_content_hash("v2"), caller=committer,
        landing_claim=LandingClaim(committer=committer, probe=probe_file(disk)),
    )
    assert isinstance(won, tuple), won
    return service, path, disk


def test_a_landing_commit_is_checked_before_the_store_is_asked(tmp_path: Path) -> None:
    """The mark is in this process, so the store cannot see it. Once the bytes
    are on disk the write goes on and the mark is dropped."""
    registry = _OneCall()
    service, path, disk = _landing(registry, tmp_path)

    with pytest.raises(CommitLanding):
        service.write(agent_id=uuid4(), artifact_id=path, editor_probe=probe_file(disk))
    assert registry.asked == []

    disk.write_text("v2")
    service.write(agent_id=uuid4(), artifact_id=path, editor_probe=probe_file(disk))
    assert len(registry.asked) == 1 and service._commit_landing_marks == {}  # noqa: SLF001


def test_a_write_the_store_refused_keeps_the_mark(tmp_path: Path) -> None:
    registry = _OneCall(OtherHolder(uuid4(), uuid4()))
    service, path, disk = _landing(registry, tmp_path)
    disk.write_text("v2")
    with pytest.raises(OtherHolder):
        service.write(agent_id=uuid4(), artifact_id=path, if_unheld=True, editor_probe=probe_file(disk))
    assert set(service._commit_landing_marks) == {path}  # noqa: SLF001


def test_a_giver_is_told_so_ahead_of_a_landing_commit(tmp_path: Path) -> None:
    """Both refusals apply, and the giver's comes first, as in the sequence."""
    registry = _OneCall()
    service, path, disk = _landing(registry, tmp_path)
    giver, successor = uuid4(), uuid4()
    registry.set_agent_state(path, giver, MESIState.SHARED, trigger="fetch", tick=1)
    (outcome,) = service.transfer(giver=giver, successor=successor, holders={path: giver}, successor_known=True)
    assert outcome.transferred, outcome
    with pytest.raises(GiverFenced):
        service.write(agent_id=giver, artifact_id=path, editor_probe=probe_file(disk))
    assert registry.asked == []


def test_a_copy_is_marked_by_the_state_it_had() -> None:
    assert dict(INVALIDATION_MARKS) == {
        MESIState.SHARED: TransientState.SIA,
        MESIState.EXCLUSIVE: TransientState.EIA,
        MESIState.MODIFIED: TransientState.MSA,
    }
