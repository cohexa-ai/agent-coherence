# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The coordinator epoch a restore registers under.

A restore puts files back first and registers them last. It names the number its
own status call was answered, never the checkpoint's: a registration begun
before an advance and sent after it is refused, before it claims the checkpoint
for good. The store looks once more in the step that commits.

The routes run on a coordinator whose registry is made to compare the number,
as the Postgres one does; the store's own part is tested with a live store.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest

from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.service import CoordinatorService
from ccs.coordinator.store_steps import epoch_refusal
from ccs.core.exceptions import CasUnissuable, EpochRefused, StoreStepUnavailable
from ccs.core.types import ConflictDetail, EpochClaim, MultiCommitConflict, WorkspaceRestoreWrite
from ccs.testing.backend_conformance.kit import epochs_never_given_out
from tests.test_basis_gate_http import _desk_at
from tests.test_claude_code_coordinator_server import _bytes_hash, _PlanDesk

_PATH, _NEW_PATH = "plan.md", "docs/new.md"
_BEFORE, _RESTORED = b"before\n", b"restored\n"


# --- the table both judges are held to --------------------------------------------------


@pytest.mark.parametrize(("token", "reason"), [
    ("1", "epoch_stale"), ("9", "epoch_stale"), ("10", None), ("11", "cas_unissuable"),
])
def test_a_number_is_compared_as_a_number(token: str, reason: str | None) -> None:
    assert epoch_refusal(EpochClaim(token, True), "10") == reason
    assert epoch_refusal(EpochClaim(token, False), "10") == reason, "one that is named is always compared"


@pytest.mark.parametrize("number", [1, 7, 10**18])
def test_what_the_store_cannot_have_given_out_is_not_called_old(number: int) -> None:
    for token in epochs_never_given_out(number):
        assert epoch_refusal(EpochClaim(token), str(number)) == "cas_unissuable", ascii(token)


@pytest.mark.parametrize(("required", "reason"), [(False, None), (True, "epoch_required"), (None, "epoch_required")])
def test_a_missing_number_is_refused_unless_none_is_required(required: Any, reason: str | None) -> None:
    assert epoch_refusal(EpochClaim(None, required), "7") == reason


# --- the routes -------------------------------------------------------------------------


class _Store:
    """Makes a coordinator's registry compare the number. ``memory`` is what the
    registry last read, ``number`` what the store has."""

    def __init__(self, registry: Any) -> None:
        self.registry, self.number, self.claims = registry, "7", []
        self._commit_all = registry.commit_all
        registry.compares_coordinator_epoch = True
        registry.current_epoch = lambda: self.number
        registry._coordinator_epoch = "3"  # noqa: SLF001 - this process has not read the store since
        registry.commit_all = self._compared

    def _compared(self, agent_id: UUID, writes: dict, *, epoch_claim: EpochClaim, **kwargs: Any) -> object:
        self.claims.append(epoch_claim)
        reason = epoch_refusal(epoch_claim, self.number)
        if reason == "cas_unissuable":
            raise CasUnissuable(None, "epoch_token")
        if reason is None:
            return self._commit_all(agent_id, writes, **kwargs)
        detail = ConflictDetail(reason, 1, named_epoch=epoch_claim.token, store_epoch=self.number)
        return MultiCommitConflict(per_artifact=dict.fromkeys(writes, detail))


class _Restore:
    """One checkpoint of ``plan.md``, and the calls that restore it."""

    def __init__(self, desk: _PlanDesk, *paths: str) -> None:
        self.desk, self.sid = desk, str(uuid4())
        self.paths = paths or (_PATH,)
        members = [
            {"member_path": path, "native_token": "v1", "fingerprint": _bytes_hash(_RESTORED), "captured_at": 1.0}
            for path in self.paths
        ]
        made = self._post("checkpoint", name="before", window_min=1.0, window_max=1.0, members=members)
        self.checkpoint = made["checkpoint_id"]

    def _post(self, route: str, **fields: Any) -> dict:
        status, answer = self.desk.client.post(f"/workspace/{route}", {"session_id": self.sid, **fields})
        assert status == 200, answer
        return answer

    def status(self) -> str:
        answer = self._post("restore/status", checkpoint_id=self.checkpoint, status="in_progress")
        assert answer["ok"] is True, answer
        return answer["coordinator_epoch"]

    def register(self, **fields: Any) -> dict:
        writes = [{"member_path": path, "fingerprint": _bytes_hash(_RESTORED)} for path in self.paths]
        return self._post("restore/register", checkpoint_id=self.checkpoint, writes=writes, **fields)

    @property
    def is_claimed(self) -> bool:
        return self.desk.coordinator.registry.get_checkpoint(self.checkpoint).registered_by is not None


@pytest.fixture
def desk(tmp_path: Path) -> Iterator[_PlanDesk]:
    with _desk_at(tmp_path, strict=False) as warn_desk:
        warn_desk.read(str(uuid4()), content_hash=_bytes_hash(_BEFORE))
        yield warn_desk


@pytest.fixture
def store(desk: _PlanDesk) -> _Store:
    desk.coordinator.bind_host = "192.0.2.5"
    return _Store(desk.coordinator.registry)


def _version(desk: _PlanDesk, path: str = _PATH) -> int:
    registry = desk.coordinator.registry
    return registry.get_artifact(registry.lookup_artifact_id_by_name(path)).version


def test_a_restore_registers_under_the_number_its_status_call_was_answered(desk: _PlanDesk, store: _Store) -> None:
    """The store's number, not the one this process read last."""
    restore = _Restore(desk)
    number = restore.status()
    assert number == "7"
    answer = restore.register(epoch_token=number)
    assert (answer["status"], answer["versions"]) == ("committed", {_PATH: 2})
    assert store.claims == [EpochClaim("7", required=True)]


def test_an_advance_before_the_registration_refuses_it_and_the_checkpoint_stays_free(
    desk: _PlanDesk, store: _Store
) -> None:
    restore = _Restore(desk)
    number = restore.status()
    store.number = "8"
    refused = restore.register(epoch_token=number)
    detail = refused.pop("detail")
    assert refused == {"ok": False, "reason": "epoch_stale", "epochs": {"named": "7", "store": "8"}}
    assert "/workspace/restore/status" in detail
    assert (restore.is_claimed, _version(desk), store.claims) == (False, 1, [])

    assert restore.register(epoch_token=restore.status())["versions"] == {_PATH: 2}


def test_an_advance_after_the_first_look_is_refused_by_the_store_in_the_same_shape(
    desk: _PlanDesk, store: _Store
) -> None:
    """The checkpoint is claimed by then, and its own controller goes on."""
    restore = _Restore(desk)
    number = restore.status()
    registry = desk.coordinator.registry
    claim = registry.claim_checkpoint_registration

    def claim_then_advance(*args: object) -> object:
        claimed = claim(*args)
        store.number = "8"
        return claimed

    registry.claim_checkpoint_registration = claim_then_advance
    refused = restore.register(epoch_token=number)
    assert "/workspace/restore/status" in refused.pop("detail")
    assert refused == {"ok": False, "reason": "epoch_stale", "epochs": {"named": "7", "store": "8"}}
    assert (restore.is_claimed, _version(desk)) == (True, 1)

    answer = restore.register(epoch_token=restore.status())
    assert (answer["versions"], answer["retry_of_own_registration"]) == ({_PATH: 2}, True)


def test_a_restore_of_new_files_alone_makes_no_commit_so_only_the_first_look_judges_it(
    desk: _PlanDesk, store: _Store
) -> None:
    """An advance after that look goes unnoticed: a stated limit."""
    restore = _Restore(desk, _NEW_PATH)
    number = restore.status()
    store.number = "8"
    assert restore.register(epoch_token=number)["reason"] == "epoch_stale"
    assert desk.coordinator.registry.lookup_artifact_id_by_name(_NEW_PATH) is None

    registry = desk.coordinator.registry
    claim = registry.claim_checkpoint_registration

    def claim_then_advance(*args: object) -> object:
        store.number = "9"
        return claim(*args)

    registry.claim_checkpoint_registration = claim_then_advance
    answer = restore.register(epoch_token="8")
    assert (answer["ok"], answer["skipped"], store.claims) == (True, [_NEW_PATH], [])


def test_a_registration_that_names_none_is_refused_and_told_where_to_ask(desk: _PlanDesk, store: _Store) -> None:
    restore = _Restore(desk)
    refused = restore.register()
    detail = refused.pop("detail")
    assert refused == {"ok": False, "reason": "epoch_required", "epochs": {"named": None, "store": "7"}}
    assert "/workspace/restore/status" in detail and "epoch_token" in detail
    assert restore.is_claimed is False
    # What it says is enough to go on.
    assert restore.register(epoch_token=restore.status())["versions"] == {_PATH: 2}


def test_a_number_the_store_never_gave_out_is_refused_without_repeating_it(desk: _PlanDesk, store: _Store) -> None:
    restore = _Restore(desk)
    refused = restore.register(epoch_token="8")
    assert "/workspace/restore/status" in refused.pop("detail")
    assert refused == {"ok": False, "reason": "cas_unissuable"}
    assert (restore.is_claimed, _version(desk)) == (False, 1)


def test_another_refusal_is_told_before_the_number_is_looked_at(desk: _PlanDesk, store: _Store) -> None:
    """A checkpoint somebody else registered stays theirs under any number."""
    first = _Restore(desk)
    first.register(epoch_token="7")
    second = _Restore(desk)
    second.checkpoint = first.checkpoint
    assert second.register()["reason"] == "already_registered"


@pytest.mark.parametrize("fields", [{}, {"epoch_token": "7"}], ids=repr)
def test_on_loopback_none_is_required_and_one_that_is_named_is_compared(
    fields: dict, desk: _PlanDesk, store: _Store
) -> None:
    desk.coordinator.bind_host = "127.0.0.1"
    assert _Restore(desk).register(**fields)["versions"] == {_PATH: 2}
    store.number = "8"
    again = _Restore(desk).register(**fields)
    assert again.get("reason") == ("epoch_stale" if fields else None), again


@pytest.mark.parametrize("bind_host", ["127.0.0.1", "192.0.2.5"])
@pytest.mark.parametrize("fields", [{}, {"epoch_token": "never a number"}], ids=repr)
def test_a_registry_that_does_not_compare_registers_whatever_is_named(
    bind_host: str, fields: dict, desk: _PlanDesk
) -> None:
    desk.coordinator.bind_host = bind_host
    assert _Restore(desk).register(**fields)["versions"] == {_PATH: 2}


@pytest.mark.parametrize("token", [None, 5, True, "", "x" * 65, ["5"]], ids=repr)
def test_a_token_that_is_not_a_short_string_is_a_bad_request(token: object, desk: _PlanDesk) -> None:
    restore = _Restore(desk)
    body = {"session_id": restore.sid, "checkpoint_id": restore.checkpoint, "writes": [], "epoch_token": token}
    assert desk.client.post("/workspace/restore/register", body) == (
        400, {"error": "epoch_token must be a string of 1 to 64 characters"})
    assert restore.is_claimed is False


# --- in this process --------------------------------------------------------------------


class _Compares(ArtifactRegistry):
    compares_coordinator_epoch = True

    def __init__(self, number: Callable[[], str] | None = None) -> None:
        super().__init__()
        self.claims: list[EpochClaim] = []
        if number is not None:
            self.current_epoch = number

    def commit_all(self, *args: Any, epoch_claim: EpochClaim, **kwargs: Any) -> object:
        self.claims.append(epoch_claim)
        return super().commit_all(*args, **kwargs)


def _checkpoint(service: CoordinatorService) -> str:
    from ccs.coordinator.registry_protocol import CheckpointMember

    service.register_artifact(name=_PATH, content="before")
    member = CheckpointMember(
        member_path=_PATH, artifact_id=None, native_token="v1", fingerprint=_bytes_hash(_RESTORED), captured_at=1.0
    )
    return service.create_workspace_checkpoint(
        name="before", owner=uuid4(), members=[member], window_min=1.0, window_max=1.0
    ).checkpoint_id


def _register(service: CoordinatorService, checkpoint: str, **fields: Any) -> object:
    writes = [WorkspaceRestoreWrite(member_path=_PATH, fingerprint=_bytes_hash(_RESTORED))]
    return service.register_workspace_restore(
        checkpoint_id=checkpoint, controller=uuid4(), writes=writes, **fields)


def test_a_restore_in_this_process_names_none_and_the_store_is_not_asked() -> None:
    """The restore engine and the command line, whose store is a file."""

    def unasked() -> str:
        raise AssertionError("asked")

    registry = _Compares(unasked)
    service = CoordinatorService(registry)
    assert _register(service, _checkpoint(service)).versions == {_PATH: 2}
    assert registry.claims == [EpochClaim(None, required=False)]


def test_a_refused_number_is_raised_with_the_two_that_were_compared() -> None:
    service = CoordinatorService(_Compares(lambda: "8"))
    checkpoint = _checkpoint(service)
    with pytest.raises(EpochRefused) as refused:
        _register(service, checkpoint, epoch_claim=EpochClaim("7", True))
    assert (refused.value.reason, refused.value.named_epoch, refused.value.store_epoch) == ("epoch_stale", "7", "8")
    assert service.registry.get_checkpoint(checkpoint).registered_by is None


def test_a_registry_that_compares_and_cannot_say_its_number_registers_nothing() -> None:
    service = CoordinatorService(_Compares())
    checkpoint = _checkpoint(service)
    with pytest.raises(StoreStepUnavailable, match="_Compares.*current_epoch"):
        _register(service, checkpoint, epoch_claim=EpochClaim("7", True))
    assert service.registry.get_checkpoint(checkpoint).registered_by is None
