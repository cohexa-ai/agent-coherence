# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A plain ``write()`` inside a peer's compare-and-swap landing window (#670, #248).

A compare-and-swap commit is confirmed at the coordinator first and renamed over
the file afterwards. A plain ``write()`` from another volume that lands between
the two is overwritten by that rename, while both calls report success and the
coordinator records the plain write as newest; every later compare-and-swap of
the file is then refused. Every ``write()`` now asks the coordinator to refuse it
inside that window (``on_commit_landing: "refuse"``), and the volume raises
:class:`~ccs.core.exceptions.CommitLanding` with nothing written.

The window is forced, never raced: the committing volume's ``_replace_tmp``, the
rename every compare-and-swap kind ends with, waits on an event the test sets.
The coordinator runs in this process so a test can read its registry and
shorten the bound.
"""

from __future__ import annotations

import contextlib
import hashlib
import pickle
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path

import pytest

import ccs.adapters.claude_code.coordinator_server as coordinator_server_module
import ccs.adapters.coherent_volume as coherent_volume_module
import ccs.core.commit_landing as commit_landing_module
from ccs.adapters.claude_code.coordinator_server import CoordinatorHTTPServer
from ccs.adapters.claude_code.disk_content import hash_regular_file
from ccs.adapters.claude_code.lifecycle import LifecycleConfig, stop_coordinator
from ccs.adapters.coherent_volume import CoherentVolume, install, uninstall
from ccs.adapters.workspace import WorkspaceVersioner
from ccs.cli._coherence_client import CoordinatorUnavailable, resolve_endpoint, resolve_remote_endpoint
from ccs.coordinator.registry import ArtifactRegistry
from ccs.coordinator.service import CoordinatorService
from ccs.core.commit_landing import COMMIT_LANDING_TTL_SEC
from ccs.core.exceptions import (
    CasVersionConflict,
    CoherenceError,
    CommitLanding,
    CommitUnconfirmed,
    PublishMaterializationError,
    StaleView,
    ViewWedged,
)
from tests.coordinator_helpers import recorded_version, serve_in_process, write_holders

_T = "data/counter.txt"
_O = "data/other.txt"
_THIRD = "data/third.txt"
_OLD = b"0"
_NEW = b"peer bytes"
_WAIT_SEC = 10.0
#: FROZEN duplicates of the typed reasons (never imported from the code under test).
_COMMIT_LANDING = "commit_landing"
_SPLIT_PAIR = "split_pair"
#: FROZEN: what a restore reports for a member its compare-and-swap restored.
_RESTORED = "restored"
#: A bound short enough to wait out, for the tests that patch it, and long
#: enough that a request sent right after a commit lands inside it.
_SHORT_BOUND_SEC = 2.0
_PRE_EDIT = "/hooks/pre-edit"
#: FROZEN: how a compare-and-swap's CommitUnconfirmed ends, the committer's
#: own branch. Its plain write is conditioned on what a re-read shows, since
#: the commit may never have reached the coordinator, and on the coordinator
#: guarding commit landing, since one that does not admits the write under a
#: peer's commit still reaching disk.
_COMMITTER_BRANCH = (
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


@pytest.fixture
def fast_cfg() -> LifecycleConfig:
    return LifecycleConfig(
        idle_shutdown_sec=0,
        sweep_interval_sec=0.1,
        notice_evict_max_age_sec=1.0,
        port_file_retry_attempts=20,
        port_file_retry_interval_sec=0.05,
        connect_retry_attempts=10,
        connect_retry_interval_sec=0.05,
    )


def _seed(root: Path, rel: str, content: bytes) -> Path:
    target = root / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(content)
    return target


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _recorded_hash(server: CoordinatorHTTPServer, rel: str) -> str | None:
    artifact_id = server.registry.lookup_artifact_id_by_name(rel)
    assert artifact_id is not None, f"control: {rel} is registered"
    return server.registry.get_artifact(artifact_id).content_hash


@dataclass
class _Desk:
    """A strict coordinator for ``data/**`` in this process, the three files on
    disk, and every volume a test built on it, closed before the coordinator
    stops."""

    root: Path
    server: CoordinatorHTTPServer
    cfg: LifecycleConfig
    built: list[CoherentVolume] = field(default_factory=list)

    def volume(self, on_error: str = "strict", managed: tuple[str, ...] = ("data/**",)) -> CoherentVolume:
        built = CoherentVolume(self.root, managed=managed, on_error=on_error, config=self.cfg)  # type: ignore[arg-type]
        self.built.append(built)
        return built

    @property
    def target(self) -> Path:
        return self.root / _T

    def version(self, rel: str = _T) -> int:
        return recorded_version(self.server, rel)


@pytest.fixture
def desk(tmp_path: Path, fast_cfg: LifecycleConfig) -> Iterator[_Desk]:
    for rel, content in ((_T, _OLD), (_O, b"o1"), (_THIRD, b"t1")):
        _seed(tmp_path, rel, content)
    server = serve_in_process(tmp_path, f"commit-landing-volume-{uuid.uuid4().hex[:8]}")
    live = _Desk(tmp_path, server, fast_cfg)
    try:
        # Registered, so the coordinator records a version for each file
        # before any test commits it.
        seeder = live.volume()
        for rel in (_T, _O, _THIRD):
            seeder.read(rel)
        yield live
    finally:
        for built in reversed(live.built):
            with contextlib.suppress(CoherenceError):
                built.close()
        server.shutdown()


class HeldRename:
    """A volume whose compare-and-swap is confirmed at the coordinator and held
    off disk until the test releases it.

    Every compare-and-swap kind (``write_cas``, ``write_cas_at``, both sizes of
    ``atomic_publish``, ``commit_if_basis``, and a restore's file leg, which is a
    ``write_cas_at``) stages its bytes and then renames them over the target
    with ``_replace_tmp``, only after its win. Holding that rename opens the
    window on demand. Only the first rename waits; later ones (a multi-member
    publish's other members) follow it once released.
    """

    def __init__(self, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch) -> None:
        self._reached = threading.Event()
        self._release = threading.Event()
        self._errors: list[BaseException] = []
        self._results: list[object] = []
        self._thread: threading.Thread | None = None
        real_replace = vol._replace_tmp

        def held_replace(tmp: Path, abs_path: Path) -> None:
            self._reached.set()
            if not self._release.wait(_WAIT_SEC):
                raise AssertionError("timed out waiting for the test to release the rename")
            real_replace(tmp, abs_path)

        monkeypatch.setattr(vol, "_replace_tmp", held_replace)

    def start(self, commit: Callable[[], object]) -> None:
        """Run ``commit`` in another thread and return once its rename waits."""

        def run() -> None:
            try:
                self._results.append(commit())
            except BaseException as exc:  # surfaced by finish()
                self._errors.append(exc)
                self._reached.set()

        self._thread = threading.Thread(target=run, name="held-rename", daemon=True)
        self._thread.start()
        assert self._reached.wait(_WAIT_SEC), "timed out waiting for the commit to reach its rename"
        assert not self._errors, f"the commit failed before its rename: {self._errors!r}"

    def finish(self) -> object:
        """Let the rename land and return what the commit returned."""
        self.abandon()
        assert not self._errors, f"the commit failed: {self._errors!r}"
        return self._results[0]

    def abandon(self) -> None:
        """Let the rename land and wait for the commit, whatever it raised."""
        self._release.set()
        if self._thread is not None:
            self._thread.join(_WAIT_SEC)
            assert not self._thread.is_alive(), "timed out waiting for the held commit to return"


# --- the peer kinds: each returns its commit, ready to run ------------------


class _ResolverFake:
    """The captured bytes a restore re-imposes, by ``(path, version)``."""

    def __init__(self) -> None:
        self._kept: dict[tuple[str, int], bytes] = {}

    def keep(self, path: str, version: int, data: bytes) -> None:
        self._kept[(path, int(version))] = data

    def content_at(self, member_path: str, version: int) -> bytes:
        return self._kept[(member_path, int(version))]


def _commit_write_cas_at(desk: _Desk, peer: CoherentVolume) -> Callable[[], object]:
    _data, version = peer.read_with_version(_T)
    return lambda: peer.write_cas_at(_T, version, _NEW)


def _commit_write_cas(desk: _Desk, peer: CoherentVolume) -> Callable[[], object]:
    return lambda: peer.write_cas(_T, lambda _current: _NEW)


def _commit_single_publish(desk: _Desk, peer: CoherentVolume) -> Callable[[], object]:
    _data, version = peer.read_with_version(_T)
    return lambda: peer.atomic_publish([(_T, version, _NEW)])


def _commit_multi_publish(desk: _Desk, peer: CoherentVolume) -> Callable[[], object]:
    _data, version = peer.read_with_version(_T)
    _other, other_version = peer.read_with_version(_O)
    # The target is staged and renamed first, so its rename is the one held.
    return lambda: peer.atomic_publish([(_T, version, _NEW), (_O, other_version, b"o2")])


def _commit_if_basis(desk: _Desk, peer: CoherentVolume) -> Callable[[], object]:
    _data, member = peer.read_for_basis(_T)
    return lambda: peer.commit_if_basis([member], _T, member.version, _NEW)


def _commit_restore(desk: _Desk, peer: CoherentVolume) -> Callable[[], object]:
    """A checkpoint captures ``_NEW``; the file goes back to ``_OLD``; the
    restore's file leg compare-and-swaps ``_NEW`` over it."""
    registry = ArtifactRegistry()
    resolver = _ResolverFake()
    versioner = WorkspaceVersioner(
        service=CoordinatorService(registry), owner=uuid.uuid4(), file_resolver=resolver
    )
    versioner.add_file_member(peer, _T)
    peer.write(_T, _NEW)
    checkpoint_id = versioner.checkpoint("captured", pin=False).record.checkpoint_id
    (captured,) = registry.get_checkpoint_members(checkpoint_id)
    assert captured.native_token is not None, "control: the checkpoint captured a version"
    resolver.keep(_T, int(captured.native_token), _NEW)
    peer.write(_T, _OLD)

    def restore() -> object:
        report = versioner.restore(checkpoint_id)
        (member,) = report.members
        assert member.outcome == _RESTORED, member
        return report

    return restore


_PEER_KINDS: dict[str, Callable[[_Desk, CoherentVolume], Callable[[], object]]] = {
    "write_cas_at": _commit_write_cas_at,
    "write_cas": _commit_write_cas,
    "single_publish": _commit_single_publish,
    "multi_publish": _commit_multi_publish,
    "commit_if_basis": _commit_if_basis,
    "restore": _commit_restore,
}


@dataclass(frozen=True)
class _Window:
    """A peer's commit, confirmed at ``version`` and held off disk."""

    peer: CoherentVolume
    held: HeldRename
    version: int


def _open_window(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, kind: str = "write_cas_at"
) -> _Window:
    peer = desk.volume()
    commit = _PEER_KINDS[kind](desk, peer)
    held = HeldRename(peer, monkeypatch)
    before = desk.version()
    held.start(commit)
    assert desk.version() == before + 1, "control: the peer's commit is recorded"
    assert desk.target.read_bytes() == _OLD, "control: the peer's bytes are not on disk"
    return _Window(peer, held, before + 1)


# --- the second writer's patterns: each returns its write, ready to run -----


def _no_read(writer: CoherentVolume, window: _Window) -> Callable[[], object]:
    return lambda: writer.write(_T, b"written without a read")


def _refused_strict_read(writer: CoherentVolume, window: _Window) -> Callable[[], object]:
    with pytest.raises(StaleView) as refused:
        writer.read_with_version(_T)
    assert refused.value.reason == _SPLIT_PAIR, "control: the read was refused as a split pair"
    return lambda: writer.write(_T, b"written after a refused read")


def _default_read(writer: CoherentVolume, window: _Window) -> Callable[[], object]:
    data = writer.read(_T)
    assert data == _OLD, "control: the read returned the bytes on disk"
    return lambda: writer.write(_T, data + b" and an edit")


def _after_wedged_write_cas_at(writer: CoherentVolume, window: _Window) -> Callable[[], object]:
    with pytest.raises(ViewWedged):
        writer.write_cas_at(_T, window.version, b"cas")
    return lambda: writer.write(_T, b"written after a wedged write_cas_at")


def _after_wedged_write_cas(writer: CoherentVolume, window: _Window) -> Callable[[], object]:
    with pytest.raises(ViewWedged):
        writer.write_cas(_T, lambda current: current + b" and an edit")
    return lambda: writer.write(_T, b"written after a wedged write_cas")


def _after_publish_conflict(writer: CoherentVolume, window: _Window) -> Callable[[], object]:
    _third, third_version = writer.read_with_version(_THIRD)
    with pytest.raises(CasVersionConflict):
        writer.atomic_publish([(_T, window.version - 1, b"t2"), (_THIRD, third_version, b"t2")])
    return lambda: writer.write(_T, b"written after a refused publish")


def _after_cas_on_another_file(writer: CoherentVolume, window: _Window) -> Callable[[], object]:
    _third, third_version = writer.read_with_version(_THIRD)
    writer.write_cas_at(_THIRD, third_version, b"t2")
    return lambda: writer.write(_T, b"written after a compare-and-swap elsewhere")


def _from_reacquired_bytes(writer: CoherentVolume, window: _Window) -> Callable[[], object]:
    data = writer.reacquire(_T)
    assert data == _OLD, "control: reacquire returned the bytes on disk"
    return lambda: writer.write(_T, data + b" and an edit")


_PATTERNS: dict[str, Callable[[CoherentVolume, _Window], Callable[[], object]]] = {
    "no_read": _no_read,
    "refused_strict_read": _refused_strict_read,
    "default_read": _default_read,
    "after_wedged_write_cas_at": _after_wedged_write_cas_at,
    "after_wedged_write_cas": _after_wedged_write_cas,
    "after_publish_conflict": _after_publish_conflict,
    "after_cas_on_another_file": _after_cas_on_another_file,
    "from_reacquired_bytes": _from_reacquired_bytes,
}


def _assert_refusal(refusal: BaseException, version: int) -> None:
    assert type(refusal) is CommitLanding, repr(refusal)
    assert refusal.reason == _COMMIT_LANDING
    assert refusal.path == _T
    assert refusal.committed_version == version
    expires = refusal.expires_in_sec
    assert type(expires) is int and 0 < expires <= COMMIT_LANDING_TTL_SEC, expires


def _assert_landed_and_casable(desk: _Desk, version: int, data: bytes = _NEW) -> None:
    """Disk holds the peer's bytes, the record agrees, and a third volume's
    compare-and-swap at the peer's version wins."""
    assert desk.target.read_bytes() == data
    assert _recorded_hash(desk.server, _T) == _sha(data)
    third = desk.volume()
    result = third.write_cas_at(_T, version, b"from a third volume")
    assert result.version == version + 1
    assert desk.target.read_bytes() == b"from a third volume"


# --- the window regression ---------------------------------------------------


@pytest.mark.parametrize("mode", ["strict", "degrade"])
@pytest.mark.parametrize("pattern", list(_PATTERNS))
@pytest.mark.parametrize("kind", list(_PEER_KINDS))
def test_a_plain_write_inside_a_peers_landing_window_is_refused_and_loses_nothing(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, kind: str, pattern: str, mode: str
) -> None:
    """The #248 reproduction. A peer's compare-and-swap is confirmed and its
    bytes are not on disk; a second volume reaches ``write()`` by any route.
    The write raises ``CommitLanding`` naming the peer's version, in both
    ``on_error`` modes, and leaves the old bytes on disk. Once the peer's bytes
    land, disk and record agree on them and a compare-and-swap at the peer's
    version wins.

    Prevents the lost write: both calls succeeded, disk ended with the peer's
    bytes while the coordinator recorded the plain write as newest, and every
    later compare-and-swap of the file was refused."""
    window = _open_window(desk, monkeypatch, kind)
    writer = desk.volume(on_error=mode)
    try:
        write = _PATTERNS[pattern](writer, window)
        with pytest.raises(CommitLanding) as refused:
            write()
        _assert_refusal(refused.value, window.version)
        assert desk.target.read_bytes() == _OLD, "the refused write touched disk"
    finally:
        window.held.abandon()
    window.held.finish()
    _assert_landed_and_casable(desk, window.version)


# --- identity and size -------------------------------------------------------


def test_a_peer_committing_the_bytes_already_on_disk_still_refuses_a_plain_write(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bytes identical to the file's: its content already matches the record
    before the rename, so only the file's replacement says the commit landed.

    Prevents a content-hash shortcut admitting a write the rename then replaces."""
    peer = desk.volume()
    _data, version = peer.read_with_version(_T)
    held = HeldRename(peer, monkeypatch)
    held.start(lambda: peer.write_cas_at(_T, version, _OLD))
    writer = desk.volume()
    try:
        with pytest.raises(CommitLanding) as refused:
            writer.write(_T, b"inside the window")
        _assert_refusal(refused.value, version + 1)
    finally:
        held.abandon()
    held.finish()
    _assert_landed_and_casable(desk, version + 1, _OLD)


def test_a_file_past_the_hash_cap_is_released_by_its_rename(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A file the coordinator does not hash (here a cap of 8 bytes) is still
    refused inside the window and admitted once the bytes land: the landing is
    told by the file's replacement, never by its hash.

    Prevents a large file being guarded for the whole bound, or not at all."""
    big = b"x" * 64
    monkeypatch.setattr(
        coordinator_server_module, "hash_regular_file", lambda path, **_kw: hash_regular_file(path, max_bytes=8)
    )
    peer = desk.volume()
    peer.write(_T, big)
    _data, version = peer.read_with_version(_T)
    held = HeldRename(peer, monkeypatch)
    held.start(lambda: peer.write_cas_at(_T, version, big + b"y"))
    writer = desk.volume()
    try:
        with pytest.raises(CommitLanding):
            writer.write(_T, b"inside the window")
    finally:
        held.abandon()
    held.finish()
    writer.write(_T, b"after the landing")
    assert desk.target.read_bytes() == b"after the landing"


# --- recovery ----------------------------------------------------------------


def test_once_the_bytes_land_another_volumes_write_is_admitted(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    window = _open_window(desk, monkeypatch)
    writer = desk.volume()
    try:
        with pytest.raises(CommitLanding):
            writer.write(_T, b"inside the window")
    finally:
        window.held.abandon()
    window.held.finish()
    writer.write(_T, b"after the landing")
    assert desk.target.read_bytes() == b"after the landing"
    assert _recorded_hash(desk.server, _T) == _sha(b"after the landing")


def test_a_writer_with_a_pre_commit_baseline_is_refused_as_stale_then_writes_after_reacquire(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A writer that read the file before the peer's commit holds a buffer of
    the old bytes. Once the commit lands that is the ordinary stale write,
    refused as such, never as a landing window, and reacquire() clears it."""
    writer = desk.volume()
    assert writer.read(_T) == _OLD
    window = _open_window(desk, monkeypatch)
    window.held.finish()
    with pytest.raises(StaleView) as refused:
        writer.write(_T, b"from the old buffer")
    assert type(refused.value) is not CommitLanding
    assert desk.target.read_bytes() == _NEW
    assert writer.reacquire(_T) == _NEW
    writer.write(_T, _NEW + b" and an edit")
    assert desk.target.read_bytes() == _NEW + b" and an edit"


def _fail_rename_once(vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch) -> None:
    """The volume's next rename fails as a full disk would, after its win."""
    real_replace = vol._replace_tmp
    failed: list[bool] = []

    def failing_replace(tmp: Path, abs_path: Path) -> None:
        if failed:
            real_replace(tmp, abs_path)
            return
        failed.append(True)
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(vol, "_replace_tmp", failing_replace)


@pytest.mark.parametrize("reacquire_first", [False, True], ids=["right-after", "after-reacquire"])
def test_the_committers_own_write_is_admitted_while_its_commit_has_not_landed(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, reacquire_first: bool
) -> None:
    """The committer's compare-and-swap won and its rename failed, so its mark
    is in force: another volume is refused. The committer's own ``write()`` is
    admitted, right away and after its own ``reacquire()``, which starts a new
    attempt of the same session.

    Prevents a guard that blocks the one writer able to put the committed
    bytes on disk."""
    committer = desk.volume()
    _data, version = committer.read_with_version(_T)
    _fail_rename_once(committer, monkeypatch)
    with pytest.raises(OSError):
        committer.write_cas_at(_T, version, _NEW)
    with pytest.raises(CommitLanding):
        desk.volume().write(_T, b"another volume")
    if reacquire_first:
        assert committer.reacquire(_T) == _OLD
    committer.write(_T, _NEW)
    assert desk.target.read_bytes() == _NEW
    assert _recorded_hash(desk.server, _T) == _sha(_NEW)


def test_the_publishers_materialization_recovery_is_admitted(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A multi-member publish won and its first rename failed: every member is
    marked and none landed. Another volume is refused; the publisher writes
    each member as the error says, and every one is admitted."""
    publisher = desk.volume()
    _data, version = publisher.read_with_version(_T)
    _other, other_version = publisher.read_with_version(_O)
    _fail_rename_once(publisher, monkeypatch)
    with pytest.raises(PublishMaterializationError) as failed:
        publisher.atomic_publish([(_T, version, _NEW), (_O, other_version, b"o2")])
    assert set(failed.value.not_landed) == {_T, _O}, "control: no member landed"
    with pytest.raises(CommitLanding):
        desk.volume().write(_O, b"another volume")
    committed = {_T: _NEW, _O: b"o2"}
    for rel in failed.value.not_landed:
        publisher.write(rel, committed[rel])
    for rel, data in committed.items():
        assert (desk.root / rel).read_bytes() == data
        assert _recorded_hash(desk.server, rel) == _sha(data)


# --- a commit that never lands ----------------------------------------------


def test_a_commit_the_registry_failed_after_recording_leaves_no_mark(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The commit's work raised after the registry recorded it: the answer is
    the failure envelope and nothing was marked, so another volume's plain
    write, the heal for a commit that never reached disk, is admitted at once."""
    committer = desk.volume()
    _data, version = committer.read_with_version(_T)
    real_commit = desk.server.registry.commit_cas

    def records_then_fails(*args: object, **kwargs: object) -> object:
        real_commit(*args, **kwargs)
        raise sqlite3.OperationalError("database is locked")

    with monkeypatch.context() as faulted:
        faulted.setattr(desk.server.registry, "commit_cas", records_then_fails)
        with pytest.raises(CommitUnconfirmed):
            committer.write_cas_at(_T, version, _NEW)
    assert desk.version() == version + 1, "control: the commit was recorded"
    healer = desk.volume()
    healer.write(_T, b"healed")
    healer.release(_T)
    data, healed_version = desk.volume().read_with_version(_T)
    assert data == b"healed"
    desk.volume().write_cas_at(_T, healed_version, b"after the heal")
    assert desk.target.read_bytes() == b"after the heal"


def _drop_answers_to(vol: CoherentVolume, route: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Deliver ``vol``'s requests to ``route`` and lose their answers, as a
    connection reset after the request went out would."""
    real_post = coherent_volume_module._coordinator_post

    def post(endpoint: object, path: str, payload: dict, **kwargs: object) -> object:
        answer = real_post(endpoint, path, payload, **kwargs)
        if path == route and payload.get("session_id") == vol.session_id:
            raise CoordinatorUnavailable("connection reset after the request was sent")
        return answer

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", post)


def _unlanded_commit(desk: _Desk, monkeypatch: pytest.MonkeyPatch) -> tuple[CoherentVolume, int, CommitUnconfirmed]:
    """A committer whose compare-and-swap was recorded and whose answer was
    lost, so its bytes never reach disk. Returns it, the committed version and
    what it raised."""
    committer = desk.volume()
    _data, version = committer.read_with_version(_T)
    with monkeypatch.context() as dropping:
        _drop_answers_to(committer, "/hooks/post-edit-cas", dropping)
        with pytest.raises(CommitUnconfirmed) as unconfirmed:
            committer.write_cas_at(_T, version, _NEW)
    assert desk.version() == version + 1, "control: the commit was recorded"
    assert desk.target.read_bytes() == _OLD, "control: its bytes never reached disk"
    return committer, version + 1, unconfirmed.value


def test_a_lost_commit_answer_refuses_others_until_the_bound_then_a_plain_write_heals(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The committer's answer was lost, so it never writes its bytes. Another
    volume is refused inside the bound and admitted once it passes, and a
    compare-and-swap after that heal wins."""
    monkeypatch.setattr(commit_landing_module, "COMMIT_LANDING_TTL_SEC", _SHORT_BOUND_SEC)
    other = desk.volume()
    _committer, version, _unconfirmed = _unlanded_commit(desk, monkeypatch)
    marked_at = time.monotonic()
    with pytest.raises(CommitLanding) as refused:
        other.write(_T, b"inside the bound")
    assert refused.value.committed_version == version
    time.sleep(max(0.0, marked_at + _SHORT_BOUND_SEC + 0.1 - time.monotonic()))
    other.write(_T, b"healed")
    other.release(_T)
    data, healed_version = desk.volume().read_with_version(_T)
    assert data == b"healed"
    desk.volume().write_cas_at(_T, healed_version, b"after the heal")
    assert desk.target.read_bytes() == b"after the heal"


def test_the_committer_whose_answer_was_lost_heals_at_once(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With the full bound: another volume is refused, and the committer's own
    plain write is admitted without waiting."""
    committer, _version, _unconfirmed = _unlanded_commit(desk, monkeypatch)
    with pytest.raises(CommitLanding):
        desk.volume().write(_T, b"another volume")
    committer.write(_T, _NEW)
    assert desk.target.read_bytes() == _NEW
    data, version = desk.volume().read_with_version(_T)
    assert data == _NEW
    assert _recorded_hash(desk.server, _T) == _sha(_NEW)


def test_a_peer_following_the_refusal_and_the_split_pair_text_heals(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A peer told ``CommitLanding`` does what its text says: wait, read with a
    version, and compare-and-swap at it. The read is refused as a split pair,
    whose text says to keep reading until the bound, and past it to reacquire,
    to look at who holds the file and, when no session does, to write the
    reacquired bytes, or a merge of them. A commit whose bytes never landed
    leaves no holder to wait for, so that write comes; it is admitted, and the
    file is coordinated again."""
    monkeypatch.setattr(commit_landing_module, "COMMIT_LANDING_TTL_SEC", _SHORT_BOUND_SEC)
    peer = desk.volume()
    _unlanded_commit(desk, monkeypatch)
    with pytest.raises(CommitLanding) as refused:
        peer.write(_T, b"merged")
    assert "read_with_version()" in str(refused.value)
    assert str(refused.value).endswith(
        "follow the message of that refusal: the bytes on disk can be another session's open edit, and a plain "
        "write() takes the file from it."
    ), "the write past the bound is the refused read's to give: it asks who holds the file first"
    told_at = time.monotonic()
    deadline = told_at + _SHORT_BOUND_SEC + _WAIT_SEC
    healed = False
    while not healed:
        assert time.monotonic() < deadline, "the heal did not come within the bound"
        time.sleep(_SHORT_BOUND_SEC / 4)
        try:
            data, version = peer.read_with_version(_T)
        except StaleView as split:
            assert split.reason == _SPLIT_PAIR
            assert "reacquire()" in str(split)
            if time.monotonic() - told_at > _SHORT_BOUND_SEC:
                reacquired = peer.reacquire(_T)
                assert write_holders(desk.server, _T) == set(), "a holder would keep the peer from the write"
                peer.write(_T, reacquired + b" merged")
                healed = True
            continue
        peer.write_cas_at(_T, version, data + b" merged")
        healed = True
    peer.release(_T)
    data, version = desk.volume().read_with_version(_T)
    assert data == _OLD + b" merged"
    desk.volume().write_cas_at(_T, version, b"after the heal")


@pytest.mark.parametrize("reacquire_first", [False, True], ids=["re-read", "reacquire-then-re-read"])
def test_the_committer_following_its_unconfirmed_text_and_the_split_pair_text_heals_at_once(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, reacquire_first: bool
) -> None:
    """The committer's ``CommitUnconfirmed`` names its own branch: when a
    re-read is refused, or returns exactly the bytes its change was based on,
    and the volume guards commit landing, write its bytes now with a plain
    ``write()``. Right after its commit the coordinator excuses the
    committer's own disk lag, so its re-read returns those pre-change bytes;
    after a ``reacquire()`` the re-read is refused as a split pair, whose
    text names the same branch. Either way the committer's write is admitted
    with the full bound still running."""
    committer, _version, unconfirmed = _unlanded_commit(desk, monkeypatch)
    text = str(unconfirmed)
    assert text.endswith(_COMMITTER_BRANCH), text
    assert committer.guards_commit_landing is True, "control: the write-now branch applies"
    if reacquire_first:
        committer.reacquire(_T)
        with pytest.raises(StaleView) as split:
            committer.read_with_version(_T)
        assert split.value.reason == _SPLIT_PAIR
        split_text = str(split.value)
        assert "guards_commit_landing is True" in split_text, split_text
        assert (
            split_text.index("CommitUnconfirmed")
            < split_text.index("While reads are refused")
            < split_text.index("raises CommitLanding")
        ), split_text
    else:
        reread, _reread_version = committer.read_with_version(_T)
        assert reread == _OLD, "control: the re-read returns the bytes the change was based on"
    committer.write(_T, _NEW)
    data, version = committer.read_with_version(_T)
    assert data == _NEW
    committer.release(_T)
    desk.volume().write_cas_at(_T, version, b"after the heal")


def _lose_commits_of(vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch) -> None:
    """``vol``'s compare-and-swap commits never reach the coordinator. Each
    fails as a connection reset does, which cannot say whether the request
    went out."""
    real_post = coherent_volume_module._coordinator_post

    def post(endpoint: object, path: str, payload: dict, **kwargs: object) -> object:
        if path == "/hooks/post-edit-cas" and payload.get("session_id") == vol.session_id:
            raise CoordinatorUnavailable("connection reset; the request may have gone out")
        return real_post(endpoint, path, payload, **kwargs)

    monkeypatch.setattr(coherent_volume_module, "_coordinator_post", post)


def test_a_committer_whose_commit_never_arrived_is_told_to_merge_into_a_peers_commit(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The committer's commit never reached the coordinator, which it cannot
    tell from a lost answer, and a peer then committed and landed. The
    committer's re-read returns the peer's bytes. Its ``CommitUnconfirmed``
    admits a plain write only for a refused re-read or the bytes its change
    was based on, and sends any other bytes to a merge and a compare-and-swap
    at the version the re-read returned. Followed, that keeps the peer's
    change.

    Prevents the committer's branch telling it to write its bytes blindly:
    nothing refuses that write, since the peer's bytes have landed, so it
    would overwrite the peer."""
    committer = desk.volume()
    base, version = committer.read_with_version(_T)
    with monkeypatch.context() as losing:
        _lose_commits_of(committer, losing)
        with pytest.raises(CommitUnconfirmed) as unconfirmed:
            committer.write_cas_at(_T, version, base + b" and the committer's edit")
    assert desk.version() == version, "control: the commit never reached the coordinator"
    desk.volume().write_cas_at(_T, version, base + b" and the peer's edit")
    reread, reread_version = committer.read_with_version(_T)
    assert reread == base + b" and the peer's edit", "control: the re-read returns the peer's bytes"
    text = str(unconfirmed.value)
    assert text.endswith(_COMMITTER_BRANCH), text
    assert "does not return your bytes" not in text, text
    committer.write_cas_at(_T, reread_version, reread + b" and the committer's edit")
    assert desk.target.read_bytes() == base + b" and the peer's edit and the committer's edit"


def test_a_committer_whose_commit_never_arrived_is_refused_while_a_peers_commit_lands(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The committer's commit never reached the coordinator, and a peer's
    compare-and-swap then won and is still reaching disk. The committer's
    reads are refused and its volume guards commit landing, so its texts say
    to write its bytes now; that write raises ``CommitLanding``, which they
    say to follow instead. Followed, the committer merges into the peer's
    bytes once they land, and both changes stay.

    Prevents the committer's branch promising that its plain write is
    admitted at once: here the commit still reaching disk is the peer's."""
    committer = desk.volume()
    base, version = committer.read_with_version(_T)
    mine = base + b" and the committer's edit"
    with monkeypatch.context() as losing:
        _lose_commits_of(committer, losing)
        with pytest.raises(CommitUnconfirmed) as unconfirmed:
            committer.write_cas_at(_T, version, mine)
    assert desk.version() == version, "control: the commit never reached the coordinator"
    text = str(unconfirmed.value)
    assert text.endswith(_COMMITTER_BRANCH), text
    assert committer.guards_commit_landing is True, "control: the write-now branch applies"
    peer = desk.volume()
    held = HeldRename(peer, monkeypatch)
    held.start(lambda: peer.write_cas_at(_T, version, base + b" and the peer's edit"))
    try:
        committer.reacquire(_T)
        with pytest.raises(StaleView) as split:
            committer.read_with_version(_T)
        assert split.value.reason == _SPLIT_PAIR, "control: the re-read is refused"
        with pytest.raises(CommitLanding) as refused:
            committer.write(_T, mine)
        _assert_refusal(refused.value, version + 1)
    finally:
        held.finish()
    reread, reread_version = committer.read_with_version(_T)
    assert reread == base + b" and the peer's edit"
    committer.write_cas_at(_T, reread_version, reread + b" and the committer's edit")
    assert desk.target.read_bytes() == base + b" and the peer's edit and the committer's edit"


# --- pinned residuals --------------------------------------------------------


def test_an_unguarded_plain_edit_inside_the_window_lifts_the_guard(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A hook-style edit (a pre-edit without the key, the file written in
    place, a post-edit) replaces the file inside the peer's window, so a
    guarded writer after it is admitted, and the peer's rename then replaces
    that writer's bytes. Pinned: the file's identity is the only landing
    signal, so an unguarded write in the window lifts the guard for everyone
    after it."""
    window = _open_window(desk, monkeypatch)
    endpoint = resolve_endpoint(desk.root)
    hook_session = str(uuid.uuid4())
    try:
        admitted = coherent_volume_module._coordinator_post(
            endpoint, _PRE_EDIT, {"session_id": hook_session, "path": _T}
        )
        assert admitted.get("ok") is True, admitted
        desk.target.write_bytes(b"hook edit")
        committed = coherent_volume_module._coordinator_post(
            endpoint, "/hooks/post-edit",
            {"session_id": hook_session, "path": _T, "success": True, "content_hash": _sha(b"hook edit")},
        )
        assert committed.get("ok") is True, committed
        desk.volume().write(_T, b"guarded writer")
    finally:
        window.held.abandon()
    window.held.finish()
    assert desk.target.read_bytes() == _NEW, "the residual: the guarded write was replaced"


def test_a_publish_stacked_on_an_unlanded_win_is_released_by_the_first_landing(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A multi-member publish whose cut is checked by version alone wins on a
    file whose earlier commit has not landed; its mark keeps the file as it
    was before either. When the earlier commit lands, that mark lifts though
    the publish has not landed, so a guarded writer is admitted inside the
    publish's window. Pinned: a newer win keeps only its own mark."""
    first = _open_window(desk, monkeypatch)
    publisher = desk.volume()
    _other, other_version = publisher.read_with_version(_O)
    stacked = HeldRename(publisher, monkeypatch)
    try:
        stacked.start(
            lambda: publisher.atomic_publish([(_T, first.version, b"stacked"), (_O, other_version, b"o2")])
        )
        assert desk.version() == first.version + 1, "control: the stacked publish won"
        first.held.finish()
        desk.volume().write(_T, b"guarded writer")
    finally:
        first.held.abandon()
        stacked.abandon()
    stacked.finish()
    assert desk.target.read_bytes() == b"stacked", "the residual: the guarded write was replaced"


def test_a_peer_held_past_the_bound_no_longer_refuses(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The bound is the guard's longest window: a peer whose rename takes
    longer no longer refuses others, and its late rename replaces what they
    wrote. Pinned, so the bound's cost stays visible."""
    monkeypatch.setattr(commit_landing_module, "COMMIT_LANDING_TTL_SEC", _SHORT_BOUND_SEC)
    window = _open_window(desk, monkeypatch)
    try:
        time.sleep(_SHORT_BOUND_SEC + 0.1)
        desk.volume().write(_T, b"past the bound")
    finally:
        window.held.abandon()
    window.held.finish()
    assert desk.target.read_bytes() == _NEW, "the overrun: the late rename replaced the write"


# --- the volume surface ------------------------------------------------------


def test_the_refusal_is_a_stale_view_pickles_and_withdraws_its_grant_record(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``except StaleView`` catches it; it survives a pickle round trip with
    its fields; and since nothing was granted, the volume records no grant on
    the file: ``release()`` answers that it gave none back.

    Prevents a refusal escaping an existing retry handler, failing to cross a
    process boundary, or leaving a grant record for a grant never taken, which
    the volume would release, report as given back, and name as its own when
    a peer's grant refuses its next commit."""
    window = _open_window(desk, monkeypatch)
    writer = desk.volume()
    caught: StaleView | None = None
    try:
        try:
            writer.write(_T, b"inside the window")
        except StaleView as exc:
            caught = exc
    finally:
        window.held.abandon()
    window.held.finish()
    assert caught is not None
    _assert_refusal(caught, window.version)
    restored = pickle.loads(pickle.dumps(caught))
    assert type(restored) is CommitLanding
    assert (restored.path, restored.committed_version, restored.expires_in_sec) == (
        caught.path, caught.committed_version, caught.expires_in_sec,
    )
    assert str(restored) == str(caught)
    assert writer.release(_T) is False, "the refusal recorded a grant it never took"


def test_a_volume_without_managed_globs_is_guarded_and_reports_the_guard(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Strictness is the coordinator's policy, not the volume's ``managed``
    set: a volume that declares no globs still asks, so its write of a file
    the coordinator holds strict is refused inside the window. It reads the
    capability from the status every attach reads."""
    window = _open_window(desk, monkeypatch)
    unmanaged = desk.volume(managed=())
    try:
        assert unmanaged.guards_commit_landing is True
        assert unmanaged.is_managed(_T) is False, "control: the path is outside its managed set"
        with pytest.raises(CommitLanding):
            unmanaged.write(_T, b"inside the window")
    finally:
        window.held.abandon()
    window.held.finish()
    assert desk.target.read_bytes() == _NEW


def _remote_volume(desk: _Desk, monkeypatch: pytest.MonkeyPatch) -> CoherentVolume:
    """A volume on ``desk``'s coordinator through ``remote_endpoint``, rooted
    at ``remote-client/``: its paths are sent as keys, never as files."""
    monkeypatch.setenv("CCS_REMOTE_COORDINATOR", "1")
    endpoint = resolve_endpoint(desk.root)
    remote = CoherentVolume(
        desk.root / "remote-client", config=desk.cfg,
        remote_endpoint=resolve_remote_endpoint("127.0.0.1", endpoint.port, endpoint.bearer),
    )
    desk.built.append(remote)
    return remote


def test_guards_commit_landing_reports_true_false_and_cannot_tell(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """True on this coordinator, with managed globs too; False from a remote
    attach to it, whose key-named writes it never guards, and for a status
    that does not advertise the guard (an older or a Node coordinator); None
    when the attach could not read its status. The attach succeeds in every
    case."""
    assert desk.volume().guards_commit_landing is True
    (desk.root / "remote-client").mkdir()
    remote = _remote_volume(desk, monkeypatch)
    assert remote.is_attached and remote.guards_commit_landing is False
    real_get = coherent_volume_module._coordinator_get

    def without_the_capability(endpoint: object, path: str, **kwargs: object) -> object:
        answer = real_get(endpoint, path, **kwargs)
        if path == "/status" and isinstance(answer, dict):
            answer.pop("pre_edit_commit_landing", None)
        return answer

    monkeypatch.setattr(coherent_volume_module, "_coordinator_get", without_the_capability)
    older = desk.volume(managed=())
    assert older.is_attached and older.guards_commit_landing is False

    def unreadable(endpoint: object, path: str, **kwargs: object) -> object:
        if path == "/status":
            raise CoordinatorUnavailable("no answer")
        return real_get(endpoint, path, **kwargs)

    monkeypatch.setattr(coherent_volume_module, "_coordinator_get", unreadable)
    unknown = desk.volume(managed=())
    assert unknown.is_attached and unknown.guards_commit_landing is None


def test_two_remote_volumes_are_not_guarded_against_each_other(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A remote volume names its files as keys, and the coordinator marks and
    checks only file-named commits. So a remote volume's plain write inside
    another remote volume's landing window is admitted, and the late rename
    replaces it: what ``guards_commit_landing`` False says. Pinned, so the
    scope of the guard stays visible."""
    _seed(desk.root / "remote-client", _T, _OLD)
    committer = _remote_volume(desk, monkeypatch)
    writer = _remote_volume(desk, monkeypatch)
    assert committer.guards_commit_landing is False and writer.guards_commit_landing is False
    _data, version = committer.read_with_version(_T)
    held = HeldRename(committer, monkeypatch)
    held.start(lambda: committer.write_cas_at(_T, version, _NEW))
    client_file = desk.root / "remote-client" / _T
    try:
        writer.write(_T, b"admitted inside the window")
        assert client_file.read_bytes() == b"admitted inside the window"
    finally:
        held.abandon()
    held.finish()
    assert client_file.read_bytes() == _NEW, "the residual: the late rename replaced the admitted write"


def test_a_forked_child_cannot_tell_until_it_attaches_again(desk: _Desk) -> None:
    """The fork handler drops the parent's endpoint, so the child's volume has
    not attached: it reports None, not the parent's answer, until its first
    request attaches it again and reads the coordinator's status.

    Prevents a child reporting what the parent read before the child has
    attached to anything."""
    vol = desk.volume()
    assert vol.guards_commit_landing is True, "control: the parent read the guard"
    vol._after_fork()  # the child-side fork handler, run directly
    assert not vol.is_attached, "control: the handler dropped the endpoint"
    assert vol.guards_commit_landing is None
    vol.read(_T)
    assert vol.is_attached and vol.guards_commit_landing is True


def test_the_split_pair_text_states_the_commit_landing_bound(desk: _Desk) -> None:
    """The split-pair refusal is byte-stable, so it states the bound in words:
    retry for up to "about a minute", the window a peer's commit may still
    land in, before writing. Pinned against the constant, so a change of the
    bound must reword the text; the text also names the refusal a plain
    write meets inside that window."""
    reader = desk.volume()
    reader.read_with_version(_T)
    desk.target.write_bytes(b"edited outside the coordinator")
    with pytest.raises(StaleView) as refused:
        reader.read_with_version(_T)
    text = str(refused.value)
    assert refused.value.reason == _SPLIT_PAIR
    assert COMMIT_LANDING_TTL_SEC == 60.0, "the bound moved: reword 'about a minute' in the split-pair text"
    assert "about a minute" in text and "few seconds" not in text, text
    assert "CommitLanding" in text, text


def test_the_open_shim_raises_the_refusal_from_close(
    tmp_path: Path, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``install()``'s writer commits through ``write()`` when it closes, so a
    write inside a peer's window raises ``CommitLanding`` out of the ``with``
    block and nothing reaches disk."""
    target = _seed(tmp_path, _T, _OLD)
    peer = CoherentVolume(tmp_path, managed=("data/**",), on_error="strict", config=fast_cfg)
    try:
        _data, version = peer.read_with_version(_T)
        held = HeldRename(peer, monkeypatch)
        held.start(lambda: peer.write_cas_at(_T, version, _NEW))
        try:
            install(tmp_path, managed=("data/**",), config=fast_cfg)
            try:
                with pytest.raises(CommitLanding):
                    with open(target, "wb") as shimmed:
                        shimmed.write(b"through the shim")
            finally:
                uninstall()
            assert target.read_bytes() == _OLD
        finally:
            held.abandon()
        held.finish()
        assert target.read_bytes() == _NEW
    finally:
        peer.close()
        stop_coordinator(tmp_path)
