# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""Which coordinator epoch a volume's commits name.

Real volumes against a real coordinator serving https in this process. Every
request is recorded on its way, so a test reads what was sent. The number is
moved by hand, which stands for a store another process advanced: the
registries that can serve here keep one label for life.

The registry these coordinators keep does not compare the number; the Postgres
one does, in its store. The tests of what follows a refusal therefore have the
coordinator compare it in front of its own commit
(:meth:`_Desk.compare`), so that what it refuses has changed nothing and what
it admits lands as usual.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, NamedTuple

import pytest

import ccs.adapters.coherent_volume as coherent_volume_module
from ccs.adapters.claude_code.auth import load_secret
from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer, session_to_agent_id
from ccs.adapters.claude_code.server_tls import TlsServerConfig
from ccs.adapters.coherent_volume import CasCommitResult, CoherentVolume
from ccs.cli._coherence_client import CoordinatorEndpoint
from ccs.core.basis import BasisCommitAnswer, BasisMember
from ccs.core.exceptions import (
    CasRetriesExhausted,
    CasUnissuable,
    CasVersionConflict,
    CoherenceError,
    CommitEpochRefused,
    CommitPreempted,
    EpochRefused,
    StaleView,
)
from ccs.core.types import ConflictDetail, EpochClaim, MultiCommitConflict
from tests.coordinator_helpers import recorded_version, write_holders
from tests.tls_cert_helpers import CA_EXTENSIONS, issue, requires_openssl, server_extensions

pytestmark = requires_openssl

_A = "data/a.txt"
_B = "data/b.txt"
_OUT = "data/out.txt"
_UNTRACKED = "notes/n.txt"
_COMMIT_ROUTES = ("/hooks/post-edit", "/hooks/post-edit-cas", "/session/commit_all", "/basis/commit")
_REFUSALS = ("epoch_stale", "epoch_required", "cas_unissuable")


class _Certificates(NamedTuple):
    ca_file: str
    server: TlsServerConfig


@pytest.fixture(scope="module")
def certificates(tmp_path_factory: pytest.TempPathFactory) -> _Certificates:
    directory = tmp_path_factory.mktemp("certificates")
    ca = issue(directory, "ca", CA_EXTENSIONS)
    server = issue(directory, "server", server_extensions(), issuer=ca)
    return _Certificates(str(ca.cert), TlsServerConfig(str(server.cert), str(server.key)))


class _Request(NamedTuple):
    route: str
    body: dict
    answer: dict | None


class _Desk:
    """One coordinator, the files it tracks, and every request sent to it."""

    def __init__(self, root: Path, certificates: _Certificates | None, *, strict: bool) -> None:
        self.root = root
        coherence = root / ".coherence"
        coherence.mkdir(mode=0o700, parents=True)
        for name in ("tracked.yaml", "strict_mode.yaml") if strict else ("tracked.yaml",):
            (coherence / name).write_text("- data/**\n")
        tls = None if certificates is None else certificates.server
        self.server = CoordinatorHTTPServer(root, port=0, instance_id="test-instance", tls=tls)
        self.server.serve_in_thread()
        bearer = load_secret(self.server.coordinator_root)
        assert bearer is not None
        self.endpoint = CoordinatorEndpoint(
            port=self.server.port, bearer=bearer, host="127.0.0.1",
            scheme="http" if tls is None else "https",
            ca_file=None if certificates is None else certificates.ca_file,
        )
        self.requests: list[_Request] = []
        self.advance("5")

    def volume(self, **options: Any) -> CoherentVolume:
        return CoherentVolume(self.root, on_error="strict", remote_endpoint=self.endpoint, **options)

    def advance(self, to: str) -> None:
        self.server.registry._coordinator_epoch = to  # noqa: SLF001 - stands for a store another process advanced

    def file(self, rel: str, data: bytes = b"v1") -> str:
        path = self.root / rel
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(data)
        return rel

    def on_disk(self, rel: str) -> bytes:
        return (self.root / rel).read_bytes()

    def commits(self) -> list[dict]:
        """The body of every commit since the last call. A release goes to a
        commit's route too, and is not one."""
        bodies = [
            request.body for request in self.requests
            if request.route in _COMMIT_ROUTES and request.body.get("success") is not False
        ]
        self.requests.clear()
        return bodies

    def named(self) -> list[str | None]:
        """The number each commit since the last call named, or ``None``."""
        return [body.get("epoch_token") for body in self.commits()]

    def compare(self, *, unissuable: bool = False) -> None:
        """From now on refuse a commit that names none or an old number, before
        anything changes; with ``unissuable``, one that names any."""
        service, registry = self.server.service, self.server.registry

        def refusal(claim: EpochClaim) -> str | None:
            if unissuable:
                raise CasUnissuable(None, "epoch_token")
            if claim.token is None:
                return "epoch_required"
            return "epoch_stale" if int(claim.token) < int(registry.coordinator_epoch) else None

        def guarded(method: str, refuse: Callable[[str, dict], object]) -> None:
            commit = getattr(service, method)

            def compared(*args: Any, epoch_claim: EpochClaim, **kwargs: Any) -> object:
                reason = refusal(epoch_claim)
                if reason is None:
                    return commit(*args, epoch_claim=epoch_claim, **kwargs)
                return refuse(reason, {**kwargs, "epoch_claim": epoch_claim})

            setattr(service, method, compared)

        def detail(reason: str, artifact_id: Any) -> ConflictDetail:
            return ConflictDetail(reason=reason, current_version=registry.get_artifact(artifact_id).version)

        def raised(reason: str, kwargs: dict) -> object:
            named = kwargs["epoch_claim"].token
            raise EpochRefused(reason, named_epoch=named, store_epoch=registry.coordinator_epoch)

        guarded("commit", raised)
        guarded("commit_if_basis", raised)
        guarded("commit_cas", lambda reason, kwargs: detail(reason, kwargs["artifact_id"]))
        guarded("commit_all", lambda reason, kwargs: MultiCommitConflict(
            {artifact_id: detail(reason, artifact_id) for artifact_id in kwargs["writes"]}))


@pytest.fixture
def desks(
    tmp_path: Path, certificates: _Certificates, monkeypatch: pytest.MonkeyPatch
) -> Iterator[Callable[..., _Desk]]:
    """Makes a desk, over https and strict unless told otherwise."""
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    made: list[_Desk] = []
    real_post = coherent_volume_module._coordinator_post

    def recording(endpoint: CoordinatorEndpoint, route: str, body: dict, **kwargs: Any) -> dict:
        desk = next(desk for desk in made if desk.endpoint.port == endpoint.port)
        answer = None
        try:
            answer = real_post(endpoint, route, body, **kwargs)
        finally:
            desk.requests.append(_Request(route, dict(body), answer))
        return answer

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", recording)

    def make(*, https: bool = True, strict: bool = True) -> _Desk:
        desk = _Desk(tmp_path / f"desk{len(made)}", certificates if https else None, strict=strict)
        made.append(desk)
        return desk

    yield make
    for desk in made:
        desk.server.shutdown()


@pytest.fixture
def desk(desks: Callable[..., _Desk]) -> _Desk:
    return desks()


@pytest.fixture
def warn_desk(desks: Callable[..., _Desk]) -> _Desk:
    return desks(strict=False)


def _publish(vol: CoherentVolume, *members: tuple[str, int]) -> dict[str, int]:
    return vol.atomic_publish([(rel, version, b"mine") for rel, version in members])


def _publish_with_b(vol: CoherentVolume, rel: str, version: int) -> dict[str, int]:
    """A batch of two, for a batch of one is committed as a single file. The
    volume reads ``_B`` now, so ``rel`` is what decides the batch's number."""
    return _publish(vol, (rel, version), (_B, vol.read_with_version(_B)[1]))


def _commit_under(vol: CoherentVolume, basis: list[BasisMember], rel: str, version: int) -> object:
    return vol.commit_if_basis(basis, rel, version, b"mine")


def _commit_under_b(vol: CoherentVolume, rel: str, version: int) -> object:
    """Under a basis of ``_B``, which the volume reads now."""
    return _commit_under(vol, [vol.read_for_basis(_B)[1]], rel, version)


#: Every way to commit a file at a version the caller already has.
_AT_A_VERSION: dict[str, Callable[[CoherentVolume, str, int], object]] = {
    "write_cas_at": lambda vol, rel, version: vol.write_cas_at(rel, version, b"mine"),
    "atomic_publish": _publish_with_b,
    "atomic_publish of one": lambda vol, rel, version: _publish(vol, (rel, version)),
    "commit_if_basis": _commit_under_b,
}
_EACH_COMMIT_AT_A_VERSION = pytest.mark.parametrize("commit", _AT_A_VERSION.values(), ids=_AT_A_VERSION)
_READS: dict[str, Callable[[CoherentVolume, str], object]] = {
    "read": lambda vol, rel: vol.read(rel),
    "read_with_version": lambda vol, rel: vol.read_with_version(rel),
    "read_with_version_generation": lambda vol, rel: vol.read_with_version_generation(rel),
    "read_for_basis": lambda vol, rel: vol.read_for_basis(rel),
    "reacquire": lambda vol, rel: vol.reacquire(rel),
}
_EACH_READ = pytest.mark.parametrize("read", _READS.values(), ids=_READS)


# --- where a commit's number comes from ---------------------------------------------


@_EACH_READ
@pytest.mark.parametrize("commit", [
    lambda vol, rel, _version: vol.write(rel, b"mine"),
    _AT_A_VERSION["write_cas_at"], _AT_A_VERSION["atomic_publish"],
], ids=["write", "write_cas_at", "atomic_publish"])
def test_a_commit_names_the_number_its_file_was_read_under(read: Callable, commit: Callable, desk: _Desk) -> None:
    """Not the volume's latest: another file was read since, after the number
    moved on, and the commit itself opened a session or acquired a grant."""
    desk.file(_A)
    desk.file(_B)
    vol = desk.volume()
    read(vol, _A)
    desk.advance("6")
    vol.read(_B)
    desk.commits()
    commit(vol, _A, 1)
    assert desk.named() == ["5"]
    assert recorded_version(desk.server, _A) == 2


@_EACH_READ
def test_the_target_of_a_commit_under_a_basis_brings_its_files_number(read: Callable, desk: _Desk) -> None:
    desk.file(_A)
    desk.file(_B)
    vol = desk.volume()
    read(vol, _A)
    desk.advance("6")
    basis = [vol.read_for_basis(_B)[1]]
    desk.commits()
    assert isinstance(_commit_under(vol, basis, _A, 1), CasCommitResult)
    assert desk.named() == ["5"]


def test_a_commit_that_reads_for_itself_names_the_number_of_that_read(desk: _Desk) -> None:
    desk.file(_A)
    vol = desk.volume()
    vol.read(_A)
    desk.advance("6")
    desk.commits()
    vol.write_cas(_A, lambda current: current + b"+mine")
    assert desk.named() == ["6"]


@pytest.mark.parametrize("exists", [True, False], ids=["a file on disk", "a new file"])
def test_a_first_write_names_the_number_it_was_acquired_under(exists: bool, desk: _Desk) -> None:
    if exists:
        desk.file(_A)
    vol = desk.volume()
    vol.write(_A, b"mine")
    assert desk.named() == ["5"]


@_EACH_COMMIT_AT_A_VERSION
def test_a_version_the_volume_did_not_read_itself_brings_no_number(commit: Callable, desk: _Desk) -> None:
    """The caller has the version from another volume's read. The number moved on
    since, and this volume's own reads on the way must not lend theirs."""
    desk.file(_A)
    desk.file(_B)
    _data, version = desk.volume().read_with_version(_A)
    desk.advance("6")
    desk.commits()
    commit(desk.volume(), _A, version)
    assert desk.named() == [None]
    assert recorded_version(desk.server, _A) == 2


@_EACH_COMMIT_AT_A_VERSION
def test_a_number_read_at_another_version_is_not_lent(commit: Callable, desk: _Desk) -> None:
    desk.file(_A)
    desk.file(_B)
    vol, peer = desk.volume(), desk.volume()
    vol.read(_A)
    peer.write_cas(_A, lambda current: current + b"+peer")
    desk.commits()
    commit(vol, _A, 2)
    assert desk.named() == [None]


def test_a_new_file_in_a_batch_leaves_the_batch_without_a_number(desk: _Desk) -> None:
    desk.file(_A)
    vol = desk.volume()
    vol.read(_A)
    desk.commits()
    assert _publish(vol, (_A, 1), (_OUT, 1)) == {_A: 2, _OUT: 2}
    assert desk.named() == [None]


def test_an_untracked_file_in_a_batch_leaves_the_batch_without_a_number(desk: _Desk) -> None:
    desk.file(_A)
    desk.file(_UNTRACKED)
    vol = desk.volume()
    vol.read(_A)
    vol.read(_UNTRACKED)
    desk.commits()
    assert _publish(vol, (_A, 1), (_UNTRACKED, 1)) == {_A: 2, _UNTRACKED: 2}
    assert desk.named() == [None]


# --- a commit over several views ------------------------------------------------------


def test_a_batch_names_the_lowest_number_of_its_files(desk: _Desk) -> None:
    desk.file(_A)
    desk.file(_B)
    vol = desk.volume()
    desk.advance("9")
    vol.read(_A)
    desk.advance("10")
    vol.read(_B)
    desk.commits()
    _publish(vol, (_B, 1), (_A, 1))
    assert desk.named() == ["9"]


def test_a_member_of_a_basis_brings_the_number_of_its_own_read(desk: _Desk) -> None:
    """The file was read again since, under a newer number. The member still
    names the older one, for the bytes it was built from."""
    desk.file(_A)
    desk.file(_OUT)
    vol = desk.volume()
    _data, member = vol.read_for_basis(_A)
    desk.advance("6")
    vol.read(_A)
    vol.read(_OUT)
    desk.commits()
    assert isinstance(_commit_under(vol, [member], _OUT, 1), CasCommitResult)
    assert desk.named() == ["5"]


def test_a_member_rebuilt_from_its_fields_leaves_the_commit_without_a_number(desk: _Desk) -> None:
    desk.file(_A)
    desk.file(_OUT)
    vol = desk.volume()
    _data, member = vol.read_for_basis(_A)
    vol.read(_OUT)
    desk.commits()
    assert isinstance(_commit_under(vol, [BasisMember(**member.to_wire())], _OUT, 1), CasCommitResult)
    assert desk.named() == [None]


# --- what a win leaves ------------------------------------------------------------------


def test_a_win_is_the_next_view_under_the_number_it_was_made_with(desk: _Desk) -> None:
    desk.file(_A)
    desk.file(_B)
    vol = desk.volume()
    vol.write_cas(_A, lambda _current: b"two")
    desk.advance("6")
    desk.commits()
    vol.write_cas_at(_A, 2, b"three")
    _publish_with_b(vol, _A, 3)
    _commit_under_b(vol, _A, 4)
    vol.write_cas_at(_A, 5, b"six")
    vol.write(_A, b"seven")
    assert desk.named() == ["5"] * 5
    assert recorded_version(desk.server, _A) == 7


def test_a_batch_leaves_every_member_the_number_it_named(desk: _Desk) -> None:
    """The one it was admitted under, the lowest of its members, also for the
    member that was read under a newer one."""
    desk.file(_A)
    desk.file(_B)
    vol = desk.volume()
    vol.read(_A)
    desk.advance("6")
    _publish_with_b(vol, _A, 1)
    desk.commits()
    vol.write_cas_at(_B, 2, b"three")
    assert desk.named() == ["5"]


def test_a_win_without_a_number_leaves_none(desk: _Desk) -> None:
    desk.file(_A)
    vol = desk.volume()
    vol.write_cas_at(_A, 1, b"two")
    vol.write_cas_at(_A, 2, b"three")
    vol.write(_A, b"four")
    assert desk.named() == [None] * 3


def test_a_volume_that_only_writes_keeps_the_number_of_its_first_write(desk: _Desk) -> None:
    """It writes on from what it wrote, so it never saw the file under the
    newer number, whether its grant stands or is acquired again."""
    vol = desk.volume()
    vol.write(_A, b"one")
    desk.advance("6")
    vol.write(_A, b"two")
    vol.release(_A)
    vol.write(_A, b"three")
    assert desk.named() == ["5"] * 3


def test_a_write_answers_with_no_version_so_a_commit_that_names_one_brings_no_number(desk: _Desk) -> None:
    vol = desk.volume()
    vol.write(_A, b"one")
    vol.release(_A)
    desk.commits()
    vol.write_cas_at(_A, recorded_version(desk.server, _A), b"two")
    assert desk.named() == [None]


# --- reads and answers that change nothing, and those that forget ----------------------


def _scripted(desk: _Desk, monkeypatch: pytest.MonkeyPatch, route: str, change: Callable[[dict], dict]) -> None:
    """From now on ``route`` is answered with ``change`` of its answer."""
    post = coherent_volume_module._coordinator_post

    def answering(endpoint: CoordinatorEndpoint, asked: str, body: dict, **kwargs: Any) -> dict:
        answer = post(endpoint, asked, body, **kwargs)
        return change(answer) if asked == route else answer

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", answering)


def _without_number(answer: dict) -> dict:
    return {key: value for key, value in answer.items() if key != "coordinator_epoch"}


def test_a_read_without_a_number_leaves_none_for_the_next_write(desk: _Desk, monkeypatch: pytest.MonkeyPatch) -> None:
    desk.file(_A)
    vol = desk.volume()
    vol.read(_A)
    with monkeypatch.context() as older:
        _scripted(desk, older, "/hooks/pre-read", _without_number)
        vol.read(_A)
    desk.commits()
    vol.write(_A, b"mine")
    assert desk.named() == [None]


def test_an_acquire_without_a_number_leaves_the_reads(desk: _Desk, monkeypatch: pytest.MonkeyPatch) -> None:
    desk.file(_A)
    vol = desk.volume()
    vol.read(_A)
    _scripted(desk, monkeypatch, "/hooks/pre-edit", _without_number)
    vol.write(_A, b"mine")
    assert desk.named() == ["5"]


def test_a_verification_read_asks_for_no_number_and_changes_none(desk: _Desk) -> None:
    desk.file(_A)
    vol = desk.volume()
    vol.read(_A)
    desk.advance("6")
    desk.requests.clear()
    vol.read_with_version_generation(_A, observe=False)
    (request,) = desk.requests
    assert "want_coordinator_epoch" not in request.body
    assert "coordinator_epoch" not in request.answer
    vol.write_cas_at(_A, 1, b"mine")
    assert desk.named() == ["5"]


def test_a_verification_read_that_finds_no_file_changes_nothing(desk: _Desk) -> None:
    desk.file(_A)
    vol = desk.volume()
    vol.read(_A)
    desk.advance("6")
    (desk.root / _A).unlink()
    with pytest.raises(FileNotFoundError):
        vol.read_with_version_generation(_A, observe=False)
    desk.file(_A)
    desk.commits()
    vol.write_cas_at(_A, 1, b"mine")
    assert desk.named() == ["5"]


@pytest.mark.parametrize("name", ["read", "read_with_version", "read_with_version_generation", "read_for_basis"])
def test_a_read_refused_without_its_bytes_changes_nothing(name: str, desk: _Desk) -> None:
    """The bytes on disk are not the recorded ones, so the caller gets none."""
    desk.file(_A)
    vol, read = desk.volume(on_stale_read="raise"), _READS[name]
    vol.read(_A)
    desk.file(_A, b"by hand")
    desk.advance("6")
    with pytest.raises(StaleView):
        read(vol, _A)
    desk.file(_A)
    desk.commits()
    vol.write_cas_at(_A, 1, b"mine")
    assert desk.named() == ["5"]


def test_a_failed_read_changes_nothing(desk: _Desk, monkeypatch: pytest.MonkeyPatch) -> None:
    desk.file(_A)
    vol = desk.volume()
    vol.read(_A)
    desk.advance("6")
    with monkeypatch.context() as failing:
        _scripted(desk, failing, "/hooks/pre-read", lambda _answer: {"ok": False, "reason": "internal: OSError"})
        with pytest.raises(CoherenceError):
            vol.read(_A)
    desk.commits()
    vol.write(_A, b"mine")
    assert desk.named() == ["5"]


def _moves_link(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, link: str, to: Path
) -> None:
    """``link`` names ``to`` from the moment the next read's request is out."""

    def moved(answer: dict) -> dict:
        (desk.root / link).unlink()
        (desk.root / link).symlink_to(to)
        return answer

    _scripted(desk, monkeypatch, "/hooks/pre-read", moved)


_EACH_READ_BY_VERSION = pytest.mark.parametrize(
    "read", [_READS["read_with_version"], _READS["read_with_version_generation"]], ids=["version", "generation"]
)


@_EACH_READ_BY_VERSION
def test_a_link_moved_during_a_read_lends_its_new_file_no_number(
    read: Callable, desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The number belongs to the file that was read, not to the one its name
    means by the time the answer is in."""
    desk.file(_A)
    desk.file(_B)
    (desk.root / "data/current.txt").symlink_to(desk.root / _A)
    vol = desk.volume()
    vol.read(_B)
    desk.advance("6")
    with monkeypatch.context() as moving:
        _moves_link(desk, moving, "data/current.txt", desk.root / _B)
        read(vol, "data/current.txt")
    desk.commits()
    vol.write_cas_at(_B, 1, b"mine")
    vol.write_cas_at(_A, 1, b"mine")
    assert desk.named() == ["5", "6"]


@_EACH_READ_BY_VERSION
def test_a_link_moved_out_of_the_root_during_a_read_leaves_the_read_as_it_was(
    read: Callable, desks: Callable[..., _Desk], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    desk = desks(https=False)
    desk.file(_A)
    (tmp_path / "outside.txt").write_bytes(b"outside")
    (desk.root / "data/current.txt").symlink_to(desk.root / _A)
    vol = desk.volume()
    _moves_link(desk, monkeypatch, "data/current.txt", tmp_path / "outside.txt")
    assert read(vol, "data/current.txt")[:2] == (b"v1", 1)


@_EACH_READ
def test_a_read_that_finds_no_file_forgets_the_number(read: Callable, desk: _Desk) -> None:
    desk.file(_A)
    vol = desk.volume()
    vol.read(_A)
    desk.advance("6")
    (desk.root / _A).unlink()
    with pytest.raises(FileNotFoundError):
        read(vol, _A)
    desk.commits()
    vol.write(_A, b"mine")
    assert desk.named() == ["6"]


def test_a_commit_at_a_version_that_finds_no_file_keeps_the_number(desk: _Desk) -> None:
    """The volume looked for itself, and the caller still holds what it built on
    the read before. Its next write must not name a newer number for that."""
    desk.compare()
    desk.file(_A)
    vol = desk.volume()
    built, version = vol.read_with_version(_A)
    desk.advance("6")
    (desk.root / _A).unlink()
    with pytest.raises(FileNotFoundError):
        vol.write_cas_at(_A, version, built + b"+mine")
    desk.commits()
    with pytest.raises(CommitPreempted, match="epoch_stale"):
        vol.write(_A, built + b"+mine")
    assert desk.named() == ["5"]


def test_a_commit_that_finds_no_file_to_read_forgets_the_number(desk: _Desk) -> None:
    desk.file(_A)
    vol = desk.volume()
    vol.read(_A)
    desk.advance("6")
    (desk.root / _A).unlink()
    with pytest.raises(FileNotFoundError):
        vol.write_cas(_A, lambda current: current + b"+mine")
    desk.commits()
    vol.write(_A, b"mine")
    assert desk.named() == ["6"]


def test_a_read_refused_while_a_peer_edits_brings_the_number_it_was_answered_with(desk: _Desk) -> None:
    """The refused read hands over the bytes and their version. The commit that
    follows is refused for the peer, and not for a number it lacks."""
    desk.file(_A)
    vol, peer = desk.volume(), desk.volume()
    vol.read(_A)
    peer._post("/hooks/pre-edit", {"session_id": peer.session_id, "path": _A})  # noqa: SLF001 - an edit left open
    desk.advance("6")
    assert vol.read_with_version(_A) == (b"v1", 1)
    assert vol.last_read_denied
    desk.commits()
    with pytest.raises(CasVersionConflict, match="other_holder"):
        vol.write_cas_at(_A, 1, b"mine")
    assert desk.named() == ["6"]


@pytest.mark.parametrize("name", ["read", "read_with_version", "read_with_version_generation"])
def test_a_commit_at_the_version_of_a_denied_read_names_that_reads_number(name: str, desk: _Desk) -> None:
    """A peer committed first, so this reader's view is out of date and its read
    is denied, but it is given the peer's bytes and version."""
    desk.compare()
    desk.file(_A)
    vol, peer = desk.volume(), desk.volume()
    vol.read(_A)
    desk.advance("6")
    peer.write_cas(_A, lambda current: current + b"+peer")
    _READS[name](vol, _A)
    assert vol.last_read_denied
    desk.commits()
    vol.write_cas_at(_A, 2, desk.on_disk(_A) + b"+mine")
    assert desk.named() == ["6"]
    assert (desk.on_disk(_A), recorded_version(desk.server, _A)) == (b"v1+peer+mine", 3)


def _says_nothing_of_the_bytes(answer: dict) -> dict:
    summary = {key: value for key, value in answer["summary"].items() if key != "hash_differs"}
    return {**answer, "summary": summary}


def _says_the_bytes_differ(answer: dict) -> dict:
    return {**answer, "summary": {**answer["summary"], "hash_differs": True}}


@pytest.mark.parametrize("change", [_without_number, _says_nothing_of_the_bytes, _says_the_bytes_differ],
                         ids=lambda change: change.__name__.strip("_"))
def test_a_denied_read_that_does_not_show_whose_bytes_they_are_forgets_the_number(
    change: Callable[[dict], dict], desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    desk.file(_A)
    vol, peer = desk.volume(), desk.volume()
    vol.read(_A)
    peer.write_cas(_A, lambda current: current + b"+peer")
    _scripted(desk, monkeypatch, "/hooks/pre-read", change)
    assert vol.read(_A) == b"v1+peer"
    desk.commits()
    vol.write_cas_at(_A, 2, b"mine")
    assert desk.named() == [None]


def test_a_batch_at_the_version_of_a_denied_read_of_other_bytes_is_refused(desk: _Desk) -> None:
    """The peer's commit is recorded and its bytes are not here, so this reader
    holds the bytes from before it, and from before the advance."""
    desk.compare()
    desk.file(_A)
    desk.file(_B)
    vol, peer = desk.volume(), desk.volume()
    vol.read(_A)
    peer.write_cas(_A, lambda current: current + b"+peer")
    desk.file(_A)
    desk.advance("6")
    assert vol.read(_A) == b"v1"
    assert vol.last_read_denied
    with pytest.raises(StaleView) as held:
        _publish_with_b(vol, _A, 2)
    assert held.value.member_reason == "epoch_required"
    assert recorded_version(desk.server, _A) == 2


def test_a_new_attempt_keeps_the_number(desk: _Desk) -> None:
    desk.file(_A)
    vol = desk.volume()
    vol.read(_A)
    desk.advance("6")
    desk.commits()
    with pytest.raises(CasVersionConflict):
        vol.write_cas_at(_A, 7, b"mine")
    vol.write_cas_at(_A, 1, b"mine")
    assert desk.named()[-1] == "5"


def test_a_handoff_taken_back_keeps_the_number(warn_desk: _Desk) -> None:
    """The bytes a caller writes after it can still be those of the read before it."""
    desk = warn_desk
    desk.file(_A)
    vol, successor = desk.volume(), desk.volume()
    successor.read(_A)
    vol.read(_A)
    assert vol.transfer(_A, successor=str(session_to_agent_id(successor.session_id))).ok
    desk.advance("6")
    assert vol.withdraw(_A).ok
    desk.commits()
    vol.write(_A, b"v2")
    assert desk.named() == ["5"]


def test_a_forked_child_names_the_number_its_parent_read_under(desk: _Desk) -> None:
    desk.file(_A)
    vol = desk.volume()
    vol.read(_A)
    vol._after_fork()  # noqa: SLF001 - what a child runs; the coordinator here serves in the parent
    desk.advance("6")
    desk.commits()
    vol.write_cas_at(_A, 1, b"mine")
    assert desk.named() == ["5"]


# --- what a refusal leaves, with a coordinator that compares -----------------------------


def test_the_way_out_of_a_refused_write_is_a_read(desk: _Desk) -> None:
    """Step by step, on a strict path. The refused bytes are on disk, so the
    coordinator denies the read that follows, and it would deny every later one:
    the write that the read makes room for has to be admitted all the same."""
    desk.compare()
    desk.file(_A)
    vol = desk.volume()
    vol.read(_A)
    desk.advance("6")
    desk.commits()

    with pytest.raises(CommitPreempted, match="epoch_stale"):
        vol.write(_A, b"mine")
    assert desk.named() == ["5"]
    assert (desk.on_disk(_A), recorded_version(desk.server, _A)) == (b"mine", 1)

    with pytest.raises(CommitPreempted, match="epoch_stale"):
        vol.write(_A, b"mine")
    assert desk.named() == ["5"], "a repeat without a read is the same request"

    assert vol.read(_A) == b"mine"
    denied = desk.requests[-1].answer
    assert "deny" in str(denied), denied
    assert "coordinator_epoch" not in denied

    vol.write(_A, b"mine, on what I read")
    assert desk.named() == ["6"]
    assert (desk.on_disk(_A), recorded_version(desk.server, _A)) == (b"mine, on what I read", 2)


def test_the_read_after_a_refused_write_brings_its_own_number_where_it_is_admitted(warn_desk: _Desk) -> None:
    desk = warn_desk
    desk.compare()
    desk.file(_A)
    vol = desk.volume()
    vol.read(_A)
    desk.advance("6")
    for _ in range(2):
        with pytest.raises(CommitPreempted, match="epoch_stale"):
            vol.write(_A, b"mine")
    vol.read(_A)
    assert desk.requests[-1].answer["coordinator_epoch"] == "6"
    desk.advance("7")
    with pytest.raises(CommitPreempted, match="epoch_stale"):
        vol.write(_A, b"mine")
    assert desk.named() == ["5", "5", "6"]


def test_reacquire_is_a_way_out_of_a_refused_write_too(desk: _Desk) -> None:
    desk.compare()
    desk.file(_A)
    vol = desk.volume()
    vol.read(_A)
    desk.advance("6")
    with pytest.raises(CommitPreempted, match="epoch_stale"):
        vol.write(_A, b"mine")
    vol.reacquire(_A)
    vol.write(_A, b"mine again")
    assert desk.named() == ["5", "6"]


@pytest.mark.parametrize("reason", _REFUSALS)
def test_a_write_refused_over_its_number_gives_its_grant_back(
    reason: str, desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The refusal came before any change, so the grant would stand, and refuse
    every peer's compare-and-swap for as long as it did."""
    desk.compare(unissuable=reason == "cas_unissuable")
    desk.file(_A)
    vol = desk.volume()
    if reason == "epoch_required":
        _scripted(desk, monkeypatch, "/hooks/pre-read", _without_number)
    vol.read(_A)
    desk.advance("6")
    with pytest.raises(CommitEpochRefused) as refused:
        vol.write(_A, b"mine")
    assert write_holders(desk.server, _A) == set()
    numbers = {"epoch_stale": ("5", "6"), "epoch_required": (None, "6"), "cas_unissuable": (None, None)}
    assert (refused.value.reason, refused.value.named_epoch, refused.value.store_epoch) == (reason, *numbers[reason])


def test_a_peer_commits_after_a_write_refused_over_its_number(desk: _Desk) -> None:
    desk.compare()
    desk.file(_A)
    vol, peer = desk.volume(), desk.volume()
    vol.read(_A)
    desk.advance("6")
    with pytest.raises(CommitPreempted):
        vol.write(_A, b"mine")
    desk.file(_A)  # by hand, back to the recorded bytes
    assert peer.write_cas(_A, lambda current: current + b"+peer").version == 2


def test_a_write_preempted_by_a_peer_releases_nothing(desk: _Desk, monkeypatch: pytest.MonkeyPatch) -> None:
    """The control: that grant is gone, so there is none to give back."""
    vol = desk.volume()
    _scripted(desk, monkeypatch, "/hooks/post-edit", lambda _answer: {"ok": False, "reason": "write preempted by a peer"})
    with pytest.raises(CommitPreempted):
        vol.write(_A, b"mine")
    assert [request.body["success"] for request in desk.requests if request.route == "/hooks/post-edit"] == [True]


@pytest.mark.parametrize("epochs", [None, "6", ["5", "6"], {}, {"named": 5, "store": 6}], ids=repr)
def test_numbers_that_are_not_text_leave_the_refusal_whole(
    epochs: object, desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    vol = desk.volume()
    answer = {"ok": False, "reason": "epoch_stale", "epochs": epochs}
    _scripted(desk, monkeypatch, "/hooks/post-edit", lambda _answer: answer)
    with pytest.raises(CommitEpochRefused) as refused:
        vol.write(_A, b"mine")
    assert (refused.value.named_epoch, refused.value.store_epoch) == (None, None)


@pytest.mark.parametrize("reason", [["epoch_stale"], {"epoch_stale": 1}, None, 7], ids=repr)
def test_a_write_refused_for_a_reason_that_is_no_text_is_refused_all_the_same(
    reason: object, desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    vol = desk.volume()
    _scripted(desk, monkeypatch, "/hooks/post-edit", lambda _answer: {"ok": False, "reason": reason})
    with pytest.raises(CommitPreempted):
        vol.write(_A, b"mine")


def _held_basis(answer: object) -> None:
    assert isinstance(answer, BasisCommitAnswer) and answer.target is not None
    assert (answer.target.path, answer.target.reason, answer.moved) == (_A, "epoch_stale", ())


@pytest.mark.parametrize(
    ("commit", "refusal"),
    [("write_cas_at", CasVersionConflict), ("atomic_publish", StaleView), ("commit_if_basis", None)],
    ids=["write_cas_at", "atomic_publish", "commit_if_basis"],
)
def test_a_refused_commit_sent_again_is_refused_again(commit: str, refusal: type | None, desk: _Desk) -> None:
    """The request rests on the same read, so it names the same number, until
    the caller reads again."""
    desk.compare()
    desk.file(_A)
    desk.file(_B)
    vol = desk.volume()
    vol.read(_A)
    basis = [vol.read_for_basis(_B)[1]]
    desk.advance("6")
    desk.commits()

    def attempt() -> object:
        if commit == "commit_if_basis":
            return _commit_under(vol, basis, _A, 1)
        if commit == "atomic_publish":
            return _publish(vol, (_A, 1), (_B, 1))
        return vol.write_cas_at(_A, 1, b"mine")

    for _ in range(2):
        if refusal is None:
            _held_basis(attempt())
        else:
            with pytest.raises(refusal):
                attempt()
    assert desk.named() == ["5", "5"]
    assert (desk.on_disk(_A), recorded_version(desk.server, _A)) == (b"v1", 1)

    _data, version = vol.read_with_version(_A)
    basis = [vol.read_for_basis(_B)[1]]
    attempt()
    assert (version, desk.named()) == (1, ["6"])
    assert recorded_version(desk.server, _A) == 2


def test_a_refused_batch_says_that_every_member_is_to_be_reacquired(desk: _Desk) -> None:
    """One member is not enough: the batch names the lowest number."""
    desk.compare()
    desk.file(_A)
    desk.file(_B)
    vol = desk.volume()
    vol.read(_A)
    vol.read(_B)
    desk.advance("6")
    for reacquired in ((), (_A,)):
        for rel in reacquired:
            vol.reacquire(rel)
        with pytest.raises(StaleView, match=r"reacquire\(\) every member") as held:
            _publish(vol, (_A, 1), (_B, 1))
        assert (held.value.member_reason, held.value.current_version) == ("epoch_stale", 1)
    vol.reacquire(_B)
    assert _publish(vol, (_A, 1), (_B, 1)) == {_A: 2, _B: 2}


@pytest.mark.parametrize("reason", ["epoch_stale", "epoch_required"])
def test_a_batch_refused_as_a_whole_says_the_same(reason: str, desk: _Desk, monkeypatch: pytest.MonkeyPatch) -> None:
    """A registry may refuse the batch before it looks at a member."""

    def refuse(*_args: Any, **_kwargs: Any) -> object:
        raise EpochRefused(reason)

    monkeypatch.setattr(desk.server.service, "session_commit_all", refuse)
    desk.file(_A)
    desk.file(_B)
    vol = desk.volume()
    with pytest.raises(StaleView, match=r"reacquire\(\) every member") as held:
        _publish(vol, (_A, vol.read_with_version(_A)[1]), (_B, vol.read_with_version(_B)[1]))
    assert (held.value.member_reason, held.value.expected_version, held.value.current_version) == (reason, None, None)


@pytest.mark.parametrize("versions", [["x"], "x", 7], ids=repr)
def test_a_batch_admitted_with_versions_that_are_no_object_lands(
    versions: object, desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    desk.file(_A)
    desk.file(_B)
    vol = desk.volume()
    vol.read(_A)
    vol.read(_B)
    with monkeypatch.context() as odd:
        _scripted(desk, odd, "/session/commit_all", lambda answer: {**answer, "versions": versions})
        assert _publish(vol, (_A, 1), (_B, 1)) == {_A: 2, _B: 2}
    vol.write_cas_at(_A, 2, b"next")
    assert desk.named() == ["5", "5"]


def test_the_conflict_a_caller_gets_names_the_reason(desk: _Desk) -> None:
    desk.compare()
    desk.file(_A)
    vol = desk.volume()
    vol.read(_A)
    desk.advance("6")
    with pytest.raises(CasVersionConflict) as stale:
        vol.write_cas_at(_A, 1, b"mine")
    with pytest.raises(CasVersionConflict) as unnamed:
        desk.volume().write_cas_at(_A, 1, b"mine")
    assert [caught.value.reason for caught in (stale, unnamed)] == ["epoch_stale", "epoch_required"]


def test_a_commit_that_reads_for_itself_gets_past_a_refusal(desk: _Desk) -> None:
    """The store advances while the caller derives its content. The next try
    reads again and names what that read was answered with."""
    desk.compare()
    desk.file(_A)
    vol = desk.volume()
    seen: list[bytes] = []

    def content(current: bytes) -> bytes:
        if not seen:
            desk.advance("6")
        seen.append(current)
        return current + b"+mine"

    assert vol.write_cas(_A, content).version == 2
    assert desk.named() == ["5", "6"]
    assert seen == [b"v1", b"v1"]


def test_a_read_the_caller_makes_meanwhile_lends_that_commit_no_number(desk: _Desk) -> None:
    """The content is built on the bytes of the first read."""
    desk.file(_A)
    vol = desk.volume()

    def content(current: bytes) -> bytes:
        desk.advance("6")
        vol.read(_A)
        return current + b"+mine"

    vol.write_cas(_A, content)
    assert desk.named() == ["5"]


def test_a_commit_that_reads_for_itself_stops_at_its_limit(desk: _Desk) -> None:
    desk.compare()
    desk.file(_A)
    vol = desk.volume()
    epochs = iter(range(6, 1000))

    def content(current: bytes) -> bytes:
        desk.advance(str(next(epochs)))
        return current + b"+mine"

    with pytest.raises(CasRetriesExhausted):
        vol.write_cas(_A, content)
    assert recorded_version(desk.server, _A) == 1


@pytest.mark.parametrize(
    "commit",
    [_AT_A_VERSION["write_cas_at"], lambda vol, rel, _version: vol.write_cas(rel, lambda _current: b"mine"),
     _AT_A_VERSION["atomic_publish"], _commit_under_b],
    ids=["write_cas_at", "write_cas", "atomic_publish", "commit_if_basis"],
)
def test_a_number_the_coordinator_never_gave_out_ends_the_commit(commit: Callable, desk: _Desk) -> None:
    """No fresh read clears it for the same request, so it is no conflict, no
    stale view and no hold, and nothing is sent twice."""
    desk.compare(unissuable=True)
    desk.file(_A)
    desk.file(_B)
    vol = desk.volume()
    vol.read(_A)
    desk.commits()
    with pytest.raises(CasUnissuable, match="cas_unissuable"):
        commit(vol, _A, 1)
    assert desk.named() == ["5"]
    assert (desk.on_disk(_A), recorded_version(desk.server, _A)) == (b"v1", 1)


def test_a_member_whose_number_was_never_given_out_ends_the_batch(desk: _Desk, monkeypatch: pytest.MonkeyPatch) -> None:
    desk.file(_A)
    desk.file(_B)
    vol = desk.volume()
    _scripted(desk, monkeypatch, "/session/commit_all", lambda _answer: {
        "ok": False, "reason": "conflict",
        "per_artifact": {
            _A: {"reason": "version_mismatch", "current_version": 2},
            _B: {"reason": "cas_unissuable", "current_version": 1},
        },
    })
    with pytest.raises(CasUnissuable, match=_B):
        _publish(vol, (_A, 1), (_B, 1))


# --- the requests as sent ------------------------------------------------------------------


def _every_commit(desk: _Desk) -> list[dict]:
    """One commit of each kind and the bodies they went out with."""
    for rel in (_A, _B, _OUT):
        desk.file(rel)
    vol = desk.volume()
    for rel in (_A, _B, _OUT):
        vol.read(rel)
    vol.write(_A, b"mine")
    vol.write_cas_at(_B, 1, b"mine")
    _publish(vol, (_OUT, 1), (_B, 2))
    _commit_under(vol, [vol.read_for_basis(_B)[1]], _OUT, 2)
    return desk.commits()


def _comparable(body: dict) -> dict:
    """``body`` with what differs from run to run set to one value."""
    of_the_run = ("session_id", "session_token", "agent_id")
    fixed = {key: "…" if key in of_the_run else value for key, value in body.items()}
    if "basis" in fixed:
        fixed["basis"] = [{**member, "registration": "…"} for member in fixed["basis"]]
    return fixed


def test_over_https_a_commit_differs_by_the_number_alone(desks: Callable[..., _Desk]) -> None:
    """The keys are written out, so a local coordinator's requests are pinned
    as they were before there was a number to name."""
    local, remote = _every_commit(desks(https=False)), _every_commit(desks())
    assert len(local) == len(remote) == len(_COMMIT_ROUTES)
    assert [set(body) for body in local] == [
        {"session_id", "agent_id", "name_kind", "path", "success", "content_hash"},
        {"session_id", "agent_id", "name_kind", "path", "success", "content_hash", "expected_version"},
        {"session_id", "agent_id", "session_token", "writes"},
        {"session_id", "agent_id", "basis", "target", "content_hash"},
    ]
    assert [_comparable(body) for body in remote] == [
        {**_comparable(body), "epoch_token": "5"} for body in local
    ]


def test_over_http_nothing_is_asked_for(desks: Callable[..., _Desk]) -> None:
    desk = desks(https=False)
    desk.file(_A)
    vol = desk.volume()
    for read in _READS.values():
        read(vol, _A)
    vol.write_cas(_A, lambda current: current + b"+mine")
    vol.write(_A, b"mine")
    asked = [request for request in desk.requests if "want_coordinator_epoch" in request.body]
    answered = [request for request in desk.requests if "coordinator_epoch" in (request.answer or {})]
    assert (asked, answered) == ([], [])


def test_over_https_every_read_for_the_caller_and_every_acquire_asks(desk: _Desk) -> None:
    desk.file(_A)
    vol = desk.volume()
    for read in _READS.values():
        read(vol, _A)
    vol.write_cas(_A, lambda current: current + b"+mine")
    vol.write(_A, b"mine")
    asking = [request for request in desk.requests if request.route in ("/hooks/pre-read", "/hooks/pre-edit")]
    assert len(asking) == len(_READS) + 2
    assert all(request.body["want_coordinator_epoch"] is True for request in asking)
