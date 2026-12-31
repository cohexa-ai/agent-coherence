# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""What the coordinator service does with the coordinator epoch a commit names.

It hands the claim to a registry that declares that it compares it
(``compares_coordinator_epoch``), as the ``epoch_claim`` keyword of the commit
call. The Postgres registry declares that. The in-memory and the SQLite one do
not: each gets the call it always got, so nothing suggests a comparison that
does not happen, and a commit there is admitted whatever it names.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path
from uuid import UUID, uuid4

import pytest

from ccs.coordinator.postgres.registry import PostgresArtifactRegistry
from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.registry_protocol import RegistryBase, SqliteExtended
from ccs.coordinator.service import CoordinatorService
from ccs.coordinator.sqlite_registry import SqliteArtifactRegistry
from ccs.core.basis import BasisMember
from ccs.core.exceptions import CasUnissuable, EpochRefused, StoreStepUnavailable
from ccs.core.hashing import compute_content_hash
from ccs.core.types import CommitAllEntry, ConflictDetail, EpochClaim, MultiCommitConflict

_CLAIM = EpochClaim("5", True)
_NEW = compute_content_hash("new")
_REASONS = ("epoch_stale", "epoch_required")

_Commit = Callable[[CoordinatorService, UUID, "EpochClaim | None"], object]


class _Compares(ArtifactRegistry):
    """An in-memory registry that says that it compares the coordinator epoch.
    It keeps what each commit call named, by the call's name, and answers
    ``refusal`` where one is set, raising it when it is an exception."""

    compares_coordinator_epoch = True
    one_step_operations = frozenset({"commit_held"})

    def __init__(self, refusal: object = None) -> None:
        super().__init__()
        self.refusal = refusal
        self.named: list[tuple[str, EpochClaim]] = []

    def _judge(self, call: str, claim: EpochClaim | None) -> object:
        if claim is None:
            # The in-memory basis commit ends in a compare-and-swap of its own.
            return None
        self.named.append((call, claim))
        if isinstance(self.refusal, Exception):
            raise self.refusal
        return self.refusal

    def commit_cas(self, *args, epoch_claim: EpochClaim | None = None, **kwargs):
        return self._judge("commit_cas", epoch_claim) or super().commit_cas(*args, **kwargs)

    def commit_cas_if_basis(self, *args, epoch_claim: EpochClaim, **kwargs):
        return self._judge("commit_cas_if_basis", epoch_claim) or super().commit_cas_if_basis(*args, **kwargs)

    def commit_all(self, agent_id, writes, *, epoch_claim: EpochClaim, **kwargs):
        refused = self._judge("commit_all", epoch_claim)
        if refused is not None:
            return MultiCommitConflict(per_artifact=dict.fromkeys(writes, refused))
        return super().commit_all(agent_id, writes, **kwargs)

    def commit_held(self, request, *, epoch_claim: EpochClaim) -> tuple:
        self._judge("commit_held", epoch_claim)
        return ()


def _commit(service: CoordinatorService, path: UUID, claim: EpochClaim | None) -> object:
    agent = uuid4()
    service.write(agent_id=agent, artifact_id=path)
    return service.commit(agent_id=agent, artifact_id=path, content="new", epoch_claim=claim)


def _commit_cas(service: CoordinatorService, path: UUID, claim: EpochClaim | None) -> object:
    return service.commit_cas(
        agent_id=uuid4(), artifact_id=path, expected_version=1, content_hash=_NEW, epoch_claim=claim
    )


def _commit_all(service: CoordinatorService, path: UUID, claim: EpochClaim | None) -> object:
    writes = {path: CommitAllEntry(expected_version=1, content_hash=_NEW)}
    return service.commit_all(agent_id=uuid4(), writes=writes, epoch_claim=claim)


def _session_commit(service: CoordinatorService, path: UUID, claim: EpochClaim | None) -> object:
    owner = uuid4()
    token = service.begin_session(read_set=[path], owner=owner).session_token
    return service.session_commit(token, path, "new", caller=owner, epoch_claim=claim)


def _session_commit_all(service: CoordinatorService, path: UUID, claim: EpochClaim | None) -> object:
    owner = uuid4()
    token = service.begin_session(read_set=[path], owner=owner).session_token
    return service.session_commit_all(token, {path: ("new", None)}, caller=owner, epoch_claim=claim)


def _commit_if_basis(service: CoordinatorService, path: UUID, claim: EpochClaim | None) -> object:
    target: BasisMember = service.basis_member(path).member
    return service.commit_if_basis([target], target, 1, "new", agent_id=uuid4(), epoch_claim=claim)


# Every way the service commits, and the registry call it ends in.
_COMMITS: dict[str, tuple[_Commit, str]] = {
    "commit": (_commit, "commit_held"),
    "commit_cas": (_commit_cas, "commit_cas"),
    "commit_all": (_commit_all, "commit_all"),
    "session_commit": (_session_commit, "commit_cas"),
    "session_commit_all": (_session_commit_all, "commit_all"),
    "commit_if_basis": (_commit_if_basis, "commit_cas_if_basis"),
}
_EACH_COMMIT = pytest.mark.parametrize(("commit", "call"), _COMMITS.values(), ids=_COMMITS)


@pytest.fixture(params=["memory", "sqlite"])
def shipped(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[CoordinatorService]:
    if request.param == "memory":
        yield CoordinatorService(ArtifactRegistry())
        return
    with SqliteArtifactRegistry(tmp_path / "claim.db") as registry:
        yield CoordinatorService(registry)


def _file(service: CoordinatorService) -> UUID:
    return service.register_artifact(name="a.md", content="old").id


# --- who gets the claim ------------------------------------------------------------


def test_only_the_registry_on_a_shared_store_says_that_it_compares_the_epoch(shipped: CoordinatorService) -> None:
    """As a plain class attribute, which is read without a store."""
    assert not hasattr(shipped.registry, "compares_coordinator_epoch"), shipped.registry
    assert vars(PostgresArtifactRegistry)["compares_coordinator_epoch"] is True


def test_the_declaration_is_no_part_of_the_registry_protocols() -> None:
    """They are ``isinstance``-checked, so a member added to one would demote
    every registry without it."""
    for protocol in (RegistryBase, SqliteExtended):
        members = {*dir(protocol), *protocol.__annotations__}
        assert "compares_coordinator_epoch" not in members, protocol.__name__


@_EACH_COMMIT
@pytest.mark.parametrize(
    "claim", [None, EpochClaim(), EpochClaim(None, True), _CLAIM, EpochClaim("no number", True)], ids=str
)
def test_a_commit_lands_whatever_it_names(
    shipped: CoordinatorService, commit: _Commit, call: str, claim: EpochClaim | None
) -> None:
    """Also with none where one is required. The registry's call has no such
    keyword, so a claim handed to it would fail the commit."""
    path = _file(shipped)
    commit(shipped, path, claim)
    row = shipped.registry.get_artifact(path)
    assert (row.version, row.content_hash) == (2, _NEW)


@_EACH_COMMIT
@pytest.mark.parametrize("claim", [None, EpochClaim(None, True), _CLAIM], ids=str)
def test_a_registry_that_compares_it_gets_what_the_commit_names(
    commit: _Commit, call: str, claim: EpochClaim | None
) -> None:
    """A commit made in this process names none and none is required of it."""
    registry = _Compares()
    service = CoordinatorService(registry)
    commit(service, _file(service), claim)
    assert registry.named == [(call, claim or EpochClaim(None, False))]


# --- a registry that cannot keep what it declares ------------------------------------


class _DeclaresOnly(ArtifactRegistry):
    """Declares the comparison. Its commit calls take no claim."""

    compares_coordinator_epoch = True
    one_step_operations = frozenset({"commit_held"})

    def commit_held(self, request) -> tuple:
        return ()


@_EACH_COMMIT
def test_a_declared_comparison_that_a_call_does_not_take_fails_the_commit(commit: _Commit, call: str) -> None:
    """Never a commit that lands and says nothing."""
    service = CoordinatorService(_DeclaresOnly())
    path = _file(service)
    with pytest.raises(TypeError, match=rf"{call}\(\) got an unexpected keyword argument 'epoch_claim'"):
        commit(service, path, _CLAIM)
    assert service.registry.get_artifact(path).version == 1


class _ComparesInSeveralCalls(_Compares):
    one_step_operations = frozenset()


class _Unreadable(ArtifactRegistry):
    @property
    def compares_coordinator_epoch(self) -> bool:
        raise OSError("the store is gone")


def test_a_commit_in_several_calls_cannot_compare_so_it_is_refused() -> None:
    """The version would be written by one call and the grant checked by
    another, with nothing to compare the number in between."""
    service, agent = CoordinatorService(_ComparesInSeveralCalls()), uuid4()
    path = _file(service)
    service.write(agent_id=agent, artifact_id=path)
    with pytest.raises(StoreStepUnavailable, match="_ComparesInSeveralCalls.*commit_held"):
        service.commit(agent_id=agent, artifact_id=path, content="new")
    assert service.registry.get_artifact(path).version == 1


@_EACH_COMMIT
def test_a_declaration_that_cannot_be_read_is_no_no(commit: _Commit, call: str) -> None:
    service = CoordinatorService(_Unreadable())
    path = _file(service)
    with pytest.raises(StoreStepUnavailable, match="_Unreadable.*reading it failed"):
        commit(service, path, None)
    assert service.registry.get_artifact(path).version == 1


# --- its refusals --------------------------------------------------------------------


@pytest.mark.parametrize("reason", _REASONS)
def test_each_reason_comes_back_from_every_commit_with_the_two_numbers(reason: str) -> None:
    detail = ConflictDetail(reason=reason, current_version=1, named_epoch="5", store_epoch="7")
    for name, (commit, _) in _COMMITS.items():
        if name == "commit":
            continue
        service = CoordinatorService(_Compares(detail))
        path = _file(service)
        answer = commit(service, path, _CLAIM)
        told = {
            "commit_cas": lambda a: a,
            "session_commit": lambda a: a,
            "commit_all": lambda a: a.per_artifact[path],
            "session_commit_all": lambda a: a.per_artifact[path],
            "commit_if_basis": lambda a: a.answer.target,
        }[name](answer)
        assert (told.reason, told.named_epoch, told.store_epoch) == (reason, "5", "7"), name
        assert service.registry.get_artifact(path).version == 1, name


@pytest.mark.parametrize("refusal", [*map(EpochRefused, _REASONS), CasUnissuable("a.md", "epoch_token")], ids=repr)
def test_a_refusal_the_store_raises_reaches_the_caller_as_it_is(refusal: Exception) -> None:
    for name, (commit, _) in _COMMITS.items():
        service = CoordinatorService(_Compares(refusal))
        with pytest.raises(type(refusal)) as raised:
            commit(service, _file(service), _CLAIM)
        assert raised.value is refusal, name
