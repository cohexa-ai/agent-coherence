# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""A ``CoherentVolume`` never reads, hashes, writes or names a file in the
workspace's coordinator state directory (``.coherence``), and binds that rule
to the file it actually opens.

Every path verb refuses a path whose resolved name is in the state directory,
before any request is sent. Every read, hash, staging write and replace then
opens the resolved path one component at a time from the root, following no
link, so a directory replaced by a link after the path was resolved is
refused rather than followed. Links the caller's own path spells keep
working: the resolve follows them once.
"""

from __future__ import annotations

import os
import threading
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

import ccs.adapters.claude_code.state_dir as state_dir
import ccs.adapters.claude_code.workspace_files as workspace_files
import ccs.adapters.coherent_volume as cv_module
from ccs.adapters.claude_code.lifecycle import LifecycleConfig, stop_coordinator
from ccs.adapters.coherent_volume import CoherentVolume, install, uninstall
from ccs.core.basis import BasisMember, EffectBasisMember
from ccs.core.exceptions import (
    WORKSPACE_LINK_KIND,
    WORKSPACE_PATH_REFUSED_REASON,
    WORKSPACE_STATE_FILE_LINK_KIND,
    WORKSPACE_STATE_KIND,
    EffectInputInvalid,
    PublishMaterializationError,
    WorkspacePathRefused,
)

_PROBE = b"state bytes"
_DECOY = b"workspace bytes"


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


@pytest.fixture
def root(tmp_path: Path) -> Iterator[Path]:
    """A workspace with ``data/probe.txt`` and ``data/x.md`` and, once a volume
    attaches, a ``.coherence/probe.txt`` of known bytes. The ``data`` link a
    test swaps in is undone before the coordinator stops."""
    workspace = tmp_path.resolve()
    (workspace / "data").mkdir()
    for name in ("probe.txt", "x.md"):
        (workspace / "data" / name).write_bytes(_DECOY)
    try:
        yield workspace
    finally:
        _unswap(workspace)
        stop_coordinator(workspace)


@pytest.fixture
def vol(root: Path, fast_cfg: LifecycleConfig) -> Iterator[CoherentVolume]:
    volume = CoherentVolume(root, managed=("data/**",), on_error="strict", config=fast_cfg)
    (root / ".coherence" / "probe.txt").write_bytes(_PROBE)
    try:
        yield volume
    finally:
        volume.close()


def _swap(root: Path, name: str = "data") -> None:
    """Make ``name`` a link to the state directory, its real directory kept
    aside."""
    os.rename(root / name, root / f"{name}.orig")
    os.symlink(os.path.relpath(root / ".coherence", (root / name).parent), root / name)


def _unswap(root: Path, name: str = "data") -> None:
    link = root / name
    if link.is_symlink():
        link.unlink()
        os.rename(root / f"{name}.orig", link)


def _before_call(
    monkeypatch: pytest.MonkeyPatch, owner: object, name: str, nth: int, action: Callable[[], object]
) -> None:
    """Run ``action`` once, just before the ``nth`` call of ``owner.name``."""
    real = getattr(owner, name)
    calls: list[int] = []

    def wrapper(*args: object, **kwargs: object) -> object:
        calls.append(1)
        if len(calls) == nth:
            action()
        return real(*args, **kwargs)

    monkeypatch.setattr(owner, name, wrapper)


def _after_call(
    monkeypatch: pytest.MonkeyPatch, owner: object, name: str, nth: int, action: Callable[[], object]
) -> None:
    """Run ``action`` once, just after the ``nth`` call of ``owner.name``."""
    real = getattr(owner, name)
    calls: list[int] = []

    def wrapper(*args: object, **kwargs: object) -> object:
        out = real(*args, **kwargs)
        calls.append(1)
        if len(calls) == nth:
            action()
        return out

    monkeypatch.setattr(owner, name, wrapper)


def _swap_once_around(
    monkeypatch: pytest.MonkeyPatch, owner: object, name: str, after: bool
) -> None:
    """Swap ``data`` once, just ``after`` (or just before) the first call of
    ``owner.name``, so the call before or the call itself meets the link."""
    real = getattr(owner, name)
    fired: list[bool] = []

    def wrapper(*args: object, **kwargs: object) -> object:
        if not fired and not after:
            fired.append(True)
            _swap(Path(_root_of(owner)))
        out = real(*args, **kwargs)
        if not fired and after:
            fired.append(True)
            _swap(Path(_root_of(owner)))
        return out

    monkeypatch.setattr(owner, name, wrapper)


def _root_of(owner: object) -> Path:
    return owner.root  # type: ignore[attr-defined]


def _state_unchanged(root: Path) -> bool:
    state = root / ".coherence"
    staged = [entry for entry in os.listdir(state) if entry.endswith(".tmp")]
    return (state / "probe.txt").read_bytes() == _PROBE and not staged


def _record_posts(monkeypatch: pytest.MonkeyPatch, volume: CoherentVolume) -> list[str]:
    """The text of every request body the volume sends."""
    sent: list[str] = []
    real = volume._post

    def recording(*args: object, **kwargs: object) -> object:
        sent.append(repr((args, kwargs)).lower())
        return real(*args, **kwargs)

    monkeypatch.setattr(volume, "_post", recording)
    return sent


def _assert_refused(raised: pytest.ExceptionInfo[WorkspacePathRefused], kind: str, root: Path) -> None:
    assert raised.value.kind == kind
    assert raised.value.reason == WORKSPACE_PATH_REFUSED_REASON
    text = str(raised.value)
    assert "probe" not in text and str(root) not in text and "data/" not in text


_VERBS: dict[str, Callable[[CoherentVolume, str], object]] = {
    "read": lambda v, p: v.read(p),
    "read_with_version": lambda v, p: v.read_with_version(p),
    "read_with_version_generation": lambda v, p: v.read_with_version_generation(p),
    "read_for_basis": lambda v, p: v.read_for_basis(p),
    "reacquire": lambda v, p: v.reacquire(p),
    "write": lambda v, p: v.write(p, b"new"),
    "write_cas": lambda v, p: v.write_cas(p, lambda old: old + b"!"),
    "write_cas_at": lambda v, p: v.write_cas_at(p, 1, b"new"),
    "release": lambda v, p: v.release(p),
    "read_handoff": lambda v, p: v.read_handoff(p),
    "is_managed": lambda v, p: v.is_managed(p),
    "accept": lambda v, p: v.accept(p),
    "transfer": lambda v, p: v.transfer(p, successor="other"),
}


@pytest.mark.parametrize(
    "spelling",
    [
        ".coherence/probe.txt", ".COHERENCE/probe.txt", "./.coherence/probe.txt",
        "data/.coherence/probe.txt", "data/.Coherence/x",
    ],
)
@pytest.mark.parametrize("verb", sorted(_VERBS))
def test_a_path_in_the_state_directory_is_refused_by_every_path_verb(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch, verb: str, spelling: str
) -> None:
    """Refused before anything is read, written or sent, with a fixed text
    that names neither the path nor the root."""
    sent = _record_posts(monkeypatch, vol)

    with pytest.raises(WorkspacePathRefused) as raised:
        _VERBS[verb](vol, spelling)

    _assert_refused(raised, WORKSPACE_STATE_KIND, root)
    assert _state_unchanged(root)
    assert sent == []


@pytest.mark.parametrize(
    "spelling", [".coherence/probe.txt", ".COHERENCE/state.db", "./.coherence", "data/.coherence/x"]
)
def test_a_basis_member_in_the_state_directory_is_refused_before_anything_is_sent(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch, spelling: str
) -> None:
    _data, member = vol.read_for_basis("data/x.md")
    sent = _record_posts(monkeypatch, vol)
    basis = [member, BasisMember(spelling, 1)]

    for call in (lambda: vol.check_basis(basis), lambda: vol.commit_if_basis(basis, "data/probe.txt", 1, b"new")):
        with pytest.raises(WorkspacePathRefused) as raised:
            call()
        _assert_refused(raised, WORKSPACE_STATE_KIND, root)

    assert sent == []
    assert _state_unchanged(root)


def test_a_basis_commit_whose_target_is_refused_at_the_file_sends_no_commit(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A target this volume never read is hashed for its first baseline
    before the commit is sent; a refusal there ends the commit unsent."""
    _data, member = vol.read_for_basis("data/x.md")
    _swap_once_around(monkeypatch, vol, "_remint", after=True)
    sent = _record_posts(monkeypatch, vol)

    with pytest.raises(WorkspacePathRefused) as raised:
        vol.commit_if_basis([member], "data/probe.txt", 1, b"new")

    _assert_refused(raised, WORKSPACE_LINK_KIND, root)
    assert not [body for body in sent if "basis/commit" in body]
    assert _state_unchanged(root)


def test_a_link_whose_target_is_in_the_state_directory_is_refused(root: Path, vol: CoherentVolume) -> None:
    os.symlink("../.coherence/probe.txt", root / "data" / "lnk")

    with pytest.raises(WorkspacePathRefused) as raised:
        vol.read("data/lnk")

    _assert_refused(raised, WORKSPACE_STATE_KIND, root)


@pytest.mark.parametrize("verb", ["read", "read_with_version_generation", "reacquire"])
def test_a_directory_replaced_by_a_link_after_the_path_resolved_is_never_read(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch, verb: str
) -> None:
    """``reacquire`` resolves the path once before its re-mint and again for
    its read; the link appears after the resolve its read uses."""
    resolves = 2 if verb == "reacquire" else 1
    _after_call(monkeypatch, vol, "_to_relative", resolves, lambda: _swap(root))
    sent = _record_posts(monkeypatch, vol)

    with pytest.raises(WorkspacePathRefused) as raised:
        _VERBS[verb](vol, "data/probe.txt")

    _assert_refused(raised, WORKSPACE_LINK_KIND, root)
    assert not [body for body in sent if "pre-read" in body]


@pytest.mark.parametrize("verb", ["write", "write_cas_at"])
def test_a_directory_replaced_by_a_link_after_the_path_resolved_is_never_written(
    root: Path, vol: CoherentVolume, fast_cfg: LifecycleConfig, monkeypatch: pytest.MonkeyPatch, verb: str
) -> None:
    """``write_cas_at`` resolves the path a second time for its comparand
    read, which the name rule refuses; either way nothing is written, and the
    write grant is given back, so another session writes the file next."""
    version = vol.read_with_version("data/probe.txt")[1]
    _swap_once_around(monkeypatch, vol, "_to_relative", after=True)
    write = {"write": lambda: vol.write("data/probe.txt", b"new"),
             "write_cas_at": lambda: vol.write_cas_at("data/probe.txt", version, b"new")}[verb]

    with pytest.raises(WorkspacePathRefused):
        write()

    assert _state_unchanged(root)
    _unswap(root)
    other = CoherentVolume(root, managed=("data/**",), on_error="strict", config=fast_cfg)
    try:
        other.write("data/probe.txt", b"theirs")
    finally:
        other.close()
    assert (root / "data" / "probe.txt").read_bytes() == b"theirs"


def test_a_directory_replaced_by_a_link_just_before_staging_is_never_written(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch
) -> None:
    _swap_once_around(monkeypatch, vol, "_stage_tmp", after=False)

    with pytest.raises(WorkspacePathRefused) as raised:
        vol.write("data/probe.txt", b"new")

    _assert_refused(raised, WORKSPACE_LINK_KIND, root)
    assert _state_unchanged(root)


def test_a_directory_replaced_by_a_link_just_before_the_read_open_is_never_read(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch
) -> None:
    _swap_once_around(monkeypatch, vol, "_read_file_bytes", after=False)

    with pytest.raises(WorkspacePathRefused) as raised:
        vol.read("data/probe.txt")

    _assert_refused(raised, WORKSPACE_LINK_KIND, root)


def test_a_directory_replaced_by_a_link_after_staging_is_refused_at_the_replace(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The replace walks the path again rather than trusting the staging
    walk."""
    _swap_once_around(monkeypatch, vol, "_replace_tmp", after=False)

    with pytest.raises(WorkspacePathRefused) as raised:
        vol.write("data/probe.txt", b"new")

    _assert_refused(raised, WORKSPACE_LINK_KIND, root)
    assert _state_unchanged(root)


def test_a_link_at_the_staging_name_is_never_written_through(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The staging file is created exclusively and never through a link: a
    link already at its name fails the write and changes nothing."""
    monkeypatch.setattr(workspace_files.secrets, "token_hex", lambda _size: "fixed")
    existing_link = root / "data" / "x.md.fixed.tmp"
    os.symlink("../.coherence/probe.txt", existing_link)

    with pytest.raises(FileExistsError):
        vol.write("data/x.md", b"new")

    assert _state_unchanged(root)
    assert (root / "data" / "x.md").read_bytes() == _DECOY
    assert existing_link.is_symlink()


def test_missing_parents_are_never_created_through_a_link_that_appears(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The staging walk makes each missing directory itself and enters it
    without following a link, so a link put on the way after the hash read
    is refused there."""
    _before_call(monkeypatch, vol, "_stage_tmp", 1, lambda: os.symlink("../.coherence", root / "data" / "sub"))

    with pytest.raises(WorkspacePathRefused) as raised:
        vol.write("data/sub/newsub/f.md", b"new")

    _assert_refused(raised, WORKSPACE_LINK_KIND, root)
    assert not (root / ".coherence" / "newsub").exists()


@pytest.mark.parametrize("name", ["probe.txt", "x.md"])
@pytest.mark.parametrize("verb", ["read", "read_with_version_generation"])
def test_a_link_after_the_resolve_is_refused_alike_whether_or_not_its_target_exists(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch, verb: str, name: str
) -> None:
    """The walk alone answers whether the file is there, so the answer never
    depends on what lies behind the link: ``probe.txt`` is in the state
    directory, ``x.md`` is not."""
    _swap_once_around(monkeypatch, vol, "_to_relative", after=True)

    with pytest.raises(WorkspacePathRefused) as raised:
        _VERBS[verb](vol, f"data/{name}")

    _assert_refused(raised, WORKSPACE_LINK_KIND, root)


def test_the_unattached_write_reads_a_missing_file_as_empty_and_refuses_a_link(root: Path, vol: CoherentVolume) -> None:
    """The read an unattached ``write_cas`` derives from: a missing file is
    empty, and a link on the path is refused whether or not its target
    exists."""
    assert vol._current_bytes_or_empty(root / "data" / "missing.md") == b""
    _swap(root)

    for name in ("probe.txt", "x.md"):
        with pytest.raises(WorkspacePathRefused) as raised:
            vol._current_bytes_or_empty(root / "data" / name)
        _assert_refused(raised, WORKSPACE_LINK_KIND, root)


def test_a_path_that_resolves_to_the_root_names_a_directory_not_a_file(root: Path, vol: CoherentVolume) -> None:
    os.symlink("..", root / "data" / "up")
    first = vol.read_with_version("data/x.md")[1]

    with pytest.raises(IsADirectoryError):
        vol.write("data/up", b"new")
    with pytest.raises(FileNotFoundError):
        vol.read("data/up")
    with pytest.raises(PublishMaterializationError) as raised:
        vol.atomic_publish([("data/x.md", first, b"a"), ("data/up", 1, b"b")])

    assert isinstance(raised.value.__cause__, IsADirectoryError)
    assert sorted(os.listdir(root)) == [".coherence", "data"]
    assert [entry for entry in os.listdir(root / "data") if entry.endswith(".tmp")] == []


def test_a_publish_refused_while_staging_is_a_materialization_error(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = vol.read_with_version("data/x.md")[1]
    second = vol.read_with_version("data/probe.txt")[1]
    real = vol._stage_tmp
    calls: list[int] = []

    def stage_then_swap(abs_path: Path, data: bytes) -> Path:
        calls.append(1)
        if len(calls) == 2:
            _swap(root)
        return real(abs_path, data)

    monkeypatch.setattr(vol, "_stage_tmp", stage_then_swap)

    with pytest.raises(PublishMaterializationError) as raised:
        vol.atomic_publish([("data/x.md", first, b"a"), ("data/probe.txt", second, b"b")])

    assert raised.value.landed == ()
    assert isinstance(raised.value.__cause__, WorkspacePathRefused)
    assert _state_unchanged(root)
    _unswap(root)
    assert (root / "data" / "x.md").read_bytes() == _DECOY
    assert (root / "data" / "probe.txt").read_bytes() == _DECOY


@pytest.fixture
def sub(root: Path) -> Iterator[Path]:
    """``data/sub/z.md``, for a publish whose members sit in two directories."""
    (root / "data" / "sub").mkdir()
    (root / "data" / "sub" / "z.md").write_bytes(_DECOY)
    try:
        yield root / "data" / "sub"
    finally:
        _unswap(root, "data/sub")


def _staged_in(directory: Path) -> list[str]:
    return [entry for entry in os.listdir(directory) if entry.endswith(".tmp")]


def test_a_publish_refused_while_staging_removes_what_it_staged(
    root: Path, vol: CoherentVolume, sub: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = vol.read_with_version("data/x.md")[1]
    second = vol.read_with_version("data/sub/z.md")[1]
    _before_call(monkeypatch, vol, "_stage_tmp", 2, lambda: _swap(root, "data/sub"))

    with pytest.raises(PublishMaterializationError) as raised:
        vol.atomic_publish([("data/x.md", first, b"a"), ("data/sub/z.md", second, b"b")])

    assert (raised.value.landed, raised.value.not_landed) == ((), ("data/x.md", "data/sub/z.md"))
    assert _staged_in(root / "data") == []
    assert (root / "data" / "x.md").read_bytes() == _DECOY
    assert _state_unchanged(root)


def test_a_publish_refused_at_a_replace_names_what_landed(
    root: Path, vol: CoherentVolume, sub: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = vol.read_with_version("data/x.md")[1]
    second = vol.read_with_version("data/sub/z.md")[1]
    _before_call(monkeypatch, vol, "_replace_tmp", 2, lambda: _swap(root, "data/sub"))

    with pytest.raises(PublishMaterializationError) as raised:
        vol.atomic_publish([("data/x.md", first, b"a"), ("data/sub/z.md", second, b"b")])

    assert (raised.value.landed, raised.value.not_landed) == (("data/x.md",), ("data/sub/z.md",))
    assert isinstance(raised.value.__cause__, WorkspacePathRefused)
    assert (root / "data" / "x.md").read_bytes() == b"a"
    assert _state_unchanged(root)


def test_a_fifo_put_in_place_of_the_file_reads_as_missing_without_blocking(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = vol._read_file_bytes
    fifo = root / "data" / "x.md"

    def fifo_then_read(abs_path: Path) -> bytes:
        fifo.unlink()
        os.mkfifo(fifo)
        return real(abs_path)

    monkeypatch.setattr(vol, "_read_file_bytes", fifo_then_read)
    outcome: list[BaseException] = []
    reader = threading.Thread(target=lambda: _capture(outcome, lambda: vol.read("data/x.md")), daemon=True)
    reader.start()
    reader.join(5)
    blocked = reader.is_alive()
    if blocked:
        os.close(os.open(fifo, os.O_WRONLY | os.O_NONBLOCK))  # unblock the reader before teardown

    assert not blocked
    assert len(outcome) == 1 and isinstance(outcome[0], FileNotFoundError)
    assert str(outcome[0]) == "no such file in workspace: data/x.md"


def _capture(outcome: list[BaseException], call: Callable[[], object]) -> None:
    try:
        call()
    except BaseException as exc:  # noqa: BLE001 - the test reads what was raised
        outcome.append(exc)


@pytest.mark.parametrize("link", ["file", "directory", "absolute"])
def test_links_inside_the_workspace_keep_working(root: Path, vol: CoherentVolume, link: str) -> None:
    (root / "data" / "real").mkdir()
    (root / "data" / "real" / "f.md").write_bytes(b"old")
    name = {"file": "data/f-link.md", "directory": "data/dir-link/f.md", "absolute": "data/abs-link.md"}[link]
    target = {
        "file": ("data/f-link.md", "real/f.md"),
        "directory": ("data/dir-link", "real"),
        "absolute": ("data/abs-link.md", str(root / "data" / "real" / "f.md")),
    }[link]
    os.symlink(target[1], root / target[0])

    assert vol.read(name) == b"old"
    vol.write(name, b"new")

    assert (root / "data" / "real" / "f.md").read_bytes() == b"new"
    assert (root / target[0]).is_symlink()


def test_a_dangling_link_gets_its_missing_directories_at_its_workspace_target(
    root: Path, vol: CoherentVolume
) -> None:
    os.symlink("later/f.md", root / "data" / "dangling.md")

    vol.write("data/dangling.md", b"new")

    assert (root / "data" / "later" / "f.md").read_bytes() == b"new"


@pytest.mark.parametrize("member", [".coherence/probe.txt", "data/.coherence/probe.txt"])
def test_an_effect_member_in_the_state_directory_is_refused_as_state(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch, member: str
) -> None:
    sent = _record_posts(monkeypatch, vol)

    with pytest.raises(EffectInputInvalid) as raised:
        vol.effect_begin("k1", payload_digest="0" * 64, basis_members=[EffectBasisMember(member, 1)])

    assert raised.value.input_name == "basis"
    assert "state" in str(raised.value) and "outside" not in str(raised.value)
    assert "probe" not in str(raised.value)
    assert sent == []


@pytest.mark.parametrize("name", [".coherence/probe.txt", "data/.coherence/probe.txt"])
def test_the_open_shim_hands_state_names_to_the_real_open(root: Path, fast_cfg: LifecycleConfig, name: str) -> None:
    """Under an all-paths glob the shim would route every path to the volume;
    a state name, at any depth, goes to the real ``open`` instead, as an
    unmanaged path does."""
    install(root, managed=("**",), config=fast_cfg)
    try:
        (root / name).parent.mkdir(exist_ok=True)
        (root / name).write_bytes(_PROBE)
        with open(root / name, "rb") as handle:
            assert handle.read() == _PROBE
    finally:
        uninstall()


def test_a_write_to_a_state_name_below_the_root_creates_no_directory(root: Path, vol: CoherentVolume) -> None:
    with pytest.raises(WorkspacePathRefused) as raised:
        vol.write("data/a/.coherence/x", b"new")

    _assert_refused(raised, WORKSPACE_STATE_KIND, root)
    assert not (root / "data" / "a").exists()


def test_is_managed_answers_a_name_that_only_resembles_state(vol: CoherentVolume) -> None:
    assert vol.is_managed("data/.coherence-notes/x") is True
    assert vol.is_managed("data2/.coherence-notes/x") is False


# --- another name for a state file -------------------------------------------


def _link_state_file(root: Path, name: str) -> None:
    """Make ``data/<name>`` another name for the state file ``probe.txt``."""
    target = root / "data" / name
    if target.exists():
        target.unlink()
    os.link(root / ".coherence" / "probe.txt", target)


def _no_staged_file(root: Path) -> bool:
    return not [entry for entry in os.listdir(root / "data") if entry.endswith(".tmp")]


_LINK_VERBS: dict[str, Callable[[CoherentVolume, str], object]] = {
    **{name: _VERBS[name] for name in (
        "read", "read_with_version", "read_with_version_generation", "read_for_basis", "reacquire",
        "write", "write_cas", "write_cas_at",
    )},
    "unattached_write": lambda v, p: v._current_bytes_or_empty(v.root / p),
    "commit_if_basis": lambda v, p: v.commit_if_basis([v.read_for_basis("data/x.md")[1]], p, 1, b"new"),
}


@pytest.mark.parametrize("verb", sorted(_LINK_VERBS))
def test_another_name_for_a_state_file_is_refused_by_every_verb_that_reads(
    root: Path, vol: CoherentVolume, verb: str
) -> None:
    """The file the verb opens is compared with the state directory, so its
    bytes are never read, hashed or sent, and nothing is written over it."""
    _link_state_file(root, "t.md")

    with pytest.raises(WorkspacePathRefused) as raised:
        _LINK_VERBS[verb](vol, "data/t.md")

    _assert_refused(raised, WORKSPACE_STATE_FILE_LINK_KIND, root)
    assert _state_unchanged(root)
    assert _no_staged_file(root)
    assert os.stat(root / "data" / "t.md").st_ino == os.stat(root / ".coherence" / "probe.txt").st_ino


def test_another_name_made_after_the_path_resolved_is_refused_at_the_file(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch
) -> None:
    _after_call(monkeypatch, vol, "_to_relative", 1, lambda: _link_state_file(root, "x.md"))

    with pytest.raises(WorkspacePathRefused) as raised:
        vol.read("data/x.md")

    _assert_refused(raised, WORKSPACE_STATE_FILE_LINK_KIND, root)


def _fail_state_listing(monkeypatch: pytest.MonkeyPatch) -> None:
    real = os.scandir

    def unlistable(path: object = ".") -> object:
        if isinstance(path, int):
            raise PermissionError(13, "denied")
        return real(path)  # type: ignore[arg-type]

    monkeypatch.setattr(state_dir.os, "scandir", unlistable)


def test_a_hard_linked_file_is_refused_when_the_state_directory_cannot_be_listed(
    root: Path, vol: CoherentVolume, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refused rather than answered as a read error, so a write never takes
    the file for absent and skips its check for a foreign edit."""
    os.link(root / "data" / "x.md", root / "data" / "y.md")
    _fail_state_listing(monkeypatch)

    for call in (lambda: vol.read("data/x.md"), lambda: vol.write("data/x.md", b"new")):
        with pytest.raises(WorkspacePathRefused) as raised:
            call()
        _assert_refused(raised, WORKSPACE_STATE_FILE_LINK_KIND, root)

    assert (root / "data" / "x.md").read_bytes() == _DECOY
    assert _no_staged_file(root)


def test_an_ordinary_hard_linked_file_is_read_and_written(root: Path, vol: CoherentVolume) -> None:
    os.link(root / "data" / "x.md", root / "data" / "y.md")

    assert vol.read("data/x.md") == _DECOY
    vol.write("data/x.md", b"new")

    assert (root / "data" / "x.md").read_bytes() == b"new"
    assert (root / "data" / "y.md").read_bytes() == _DECOY


def test_a_publish_over_another_name_for_a_state_file_leaves_the_state_file_alone(
    root: Path, vol: CoherentVolume
) -> None:
    """A publish of several files renames each new file over its workspace
    name without reading it; the state file keeps its bytes and its own name.
    (A publish of one file reads it first, as ``write_cas_at`` does, and is
    refused there.)"""
    versions = [vol.read_with_version(name)[1] for name in ("data/x.md", "data/probe.txt")]
    _link_state_file(root, "x.md")

    vol.atomic_publish([("data/x.md", versions[0], b"published"), ("data/probe.txt", versions[1], b"other")])

    assert (root / "data" / "x.md").read_bytes() == b"published"
    assert _state_unchanged(root)


def test_the_refusal_pickles_with_its_kind() -> None:
    import pickle

    # Bytes this test pickled itself a line earlier: the refusal crosses a
    # process boundary as the volume's other refusals do.
    refused = pickle.loads(pickle.dumps(WorkspacePathRefused(WORKSPACE_LINK_KIND)))

    assert refused.kind == WORKSPACE_LINK_KIND
    assert str(refused) == str(WorkspacePathRefused(WORKSPACE_LINK_KIND))


def test_the_volume_module_imports_the_refusal_it_raises() -> None:
    assert cv_module.WorkspacePathRefused is WorkspacePathRefused
